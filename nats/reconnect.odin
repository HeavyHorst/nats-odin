package nats

import "core:math/rand"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

Reconnect_Options :: struct {
	max_attempts: int, // Per server, per outage. Zero disables recovery after .Ready.
	wait: time.Duration, // Delay between rounds, with jitter.
	no_discovery: bool,
	retry_initial, randomize: bool,
	buffer_bytes: int, // Zero selects the default; -1 disables outage buffering.
	delay: proc(round: int, data: rawptr) -> time.Duration,
	data: rawptr,
}

@(private) MAX_SERVERS :: 32
// Reserve enough of the existing send budget for all SUBs and an outstanding CONNECT.
@(private) MAX_RECONNECT_PENDING :: MAX_PENDING - MAX_SUBSCRIPTIONS * (MAX_CONTROL + 48) - MAX_IN_CONTROL - 64
#assert(MAX_RECONNECT_PENDING > 0)

@(private)
Server_Pool :: struct {
	servers: [MAX_SERVERS]Server_Target,
	count, configured, current, attempts: int,
	advertised: []string,
	timeout: time.Duration,
	tls: Maybe(TLS_Options),
	options: Reconnect_Options,
	ready_once, recovering, retry: bool,
	last_headers, pending_headers: bool,
	pending: [dynamic]byte,
	last_max_payload, largest_pending: int,
}

@(private)
dial_target :: proc(c: ^Connection, target: Server_Target, timeout: time.Duration) {
	c.state = .Dialing
	c.lame_duck = false
	c.deadline_at = time.tick_add(time.tick_now(), timeout)
	endpoint := target.endpoint
	if c.options.resolve != nil {
		c.dialing = true // Keep the connection and target alive across the hook.
		var_ok: bool
		endpoint, var_ok = c.options.resolve(target.host, endpoint, c.options.user_data)
		c.dialing = false
		if c.state == .Closing { finish_close(c); return }
		if !var_ok { stop(c, .Dial_Failed); return }
	}
	remaining := time.tick_diff(time.tick_now(), c.deadline_at)
	if remaining <= 0 { stop(c, .Timeout); return }
	c.deadline = nbio.timeout_poly(timer_delay(remaining), c, on_timeout)
	c.server.endpoint = endpoint
	if target.ws_authority != "" {
		c.ws = new_clone(WebSocket_Transport{authority = target.ws_authority, path = target.ws_path})
		c.ws.outgoing = make([]byte, write_limit(c) + 32)
		ws_decoder_init(&c.ws.decoder, c.ws.control[:], stream = true)
	}
	if c.options.resolve == nil && endpoint.address == nil && target.host != "" {
		resolve_target(c, target.host)
		return
	}
	dial_address(c)
}

@(private)
dial_address :: proc(c: ^Connection, remaining := 1) {
	timeout := time.tick_diff(time.tick_now(), c.deadline_at)
	if timeout <= 0 { stop(c, .Timeout); return }
	// A silent address must leave time for the rest of this seed.
	timeout = max(1, timeout / time.Duration(remaining))
	endpoint := c.server.endpoint
	c.dialing = true
	if c.options.dial != nil {
		socket, err := c.options.dial(endpoint, timeout, c.options.user_data)
		dial_completed(c, socket, err)
	} else {
		nbio.dial_poly(endpoint, c, on_dial, timer_delay(timeout))
	}
}

@(private)
select_retry :: proc(c: ^Connection, why: Error) {
	pool := c.pool
	pool.retry = false
	if why == .None { return }
	if !pool.ready_once {
		pool.retry = pool.attempts + 1 < pool.count * (max(1, pool.options.max_attempts) if pool.options.retry_initial else 1)
		return
	}
	if c.state == .Ready {
		if why != .IO && why != .Disconnected && why != .Timeout && why != .TLS && why != .Authentication_Expired { return }
		pool.last_max_payload = c.max_payload
		pool.last_headers = c.headers
	}
	pool.retry = pool.attempts < pool.count * pool.options.max_attempts
	pool.recovering = pool.retry
}

@(private)
retry_delay :: proc(pool: ^Server_Pool) -> time.Duration {
	if pool.attempts % pool.count != pool.count - 1 { return time.Millisecond }
	if pool.options.delay != nil { return max(time.Nanosecond, pool.options.delay(pool.attempts / pool.count + 1, pool.options.data)) }
	jitter := time.Second if pool.tls != nil else 100 * time.Millisecond
	return pool.options.wait + time.Duration(rand.int_max(int(jitter)))
}

@(private)
on_retry :: proc(_: ^nbio.Operation, c: ^Connection) {
	assert(c.state == .Reconnecting)
	c.deadline = nil
	pool := c.pool
	pool.attempts += 1
	pool.current = (pool.current + 1) % pool.count
	c.state = .Dialing
	if options, enabled := pool.tls.?; enabled {
		transport, err := target_tls(pool.servers[pool.current], options)
		if err != .None { stop(c, err); return }
		c.tls = transport
	}
	dial_target(c, pool.servers[pool.current], pool.timeout)
}

@(private)
connected :: proc(c: ^Connection) {
	pool := c.pool
	recovered := pool != nil && pool.ready_once
	if pool != nil && pool.recovering {
		if pool.pending_headers && !c.headers { stop(c, .Unsupported_Server); return }
		if pool.largest_pending > c.max_payload { stop(c, .Payload_Too_Large); return }
		budget := len(c.pending) + len(c.in_flight) + len(pool.pending) + (14 if c.ws != nil else 0)
		for _, sub in c.subscriptions { budget += len(sub.command) + (48 if sub.limit != 0 else 0) }
		if budget > write_limit(c) {
			stop(c, .Backpressure)
			return
		}
		// Restore interest before sending publications queued during the outage.
		start := len(c.pending)
		for sid, &sub in c.subscriptions {
			if sub.command == "" { continue }
			sub.session_start = sub.delivered
			append(&c.pending, sub.command)
			sub.server_error = .None
			if sub.queue != nil && sub.queue.err == .Permission_Violation { sub.queue.err = .None }
			if sub.limit != 0 {
				buf: [48]byte
				append(&c.pending, fmt.bprintf(buf[:], "UNSUB %d %d\r\n", sid, sub.limit - sub.delivered))
			}
		}
		append(&c.pending, ..pool.pending[:])
		if c.ws != nil && len(c.pending) > start { frame_pending(c, start) }
		clear(&pool.pending)
		pool.pending_headers = false
		pool.largest_pending = 0
	}
	clear_deadline(c)
	c.state = .Ready
	c.ready_at = time.tick_now()
	c.error = .None
	if recovered { c.statistics.reconnects += 1 }
	schedule_heartbeat(c)
	discovered := false
	if pool != nil {
		discovered = update_discovered(pool)
		pool.ready_once = true
		pool.retry, pool.recovering = false, false
		pool.attempts = 0
		if len(c.pending) > 0 { start_send(c) }
	}
	if c.state == .Ready { emit_lifecycle(c, .Reconnected if recovered else .Connected) }
	if recovered && c.state == .Ready { notify_connection_waiters(c, true) }
	if c.state == .Ready && discovered { emit_lifecycle(c, .Discovered_Servers) }
	if c.state == .Ready && c.lame_duck { emit_lifecycle(c, .Lame_Duck) }
}
