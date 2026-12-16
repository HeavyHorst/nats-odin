package nats

import "core:bytes"
import "core:crypto"
import "core:encoding/json"
import "core:fmt"
import "core:math/rand"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:time"

State :: enum { Idle, Dialing, Await_Info, TLS_Handshake, Await_Pong, Ready, Reconnecting, Closing, Closed, WS_Upgrade, Await_Ready_Pong }
Error :: enum {
	None, Invalid_State, Invalid_Argument, Dial_Failed, IO, Disconnected, Timeout,
	Protocol, Server_Error, Unsupported_Server, Payload_Too_Large, Backpressure, Authentication,
	TLS,
	No_Responders, Cancelled, Permission_Violation, Max_Subscriptions, Slow_Consumer, Authentication_Expired,
	Reply_Idle_Timeout,
}
Subscription_ID :: distinct u64
Message :: struct {
	subject, reply: string,
	data: []byte,
	headers: string, // Raw NATS header block, empty for MSG.
}
Message_Handler :: #type proc(c: ^Connection, message: Message, user_data: rawptr)
Flush_Handler :: #type proc(c: ^Connection, err: Error, user_data: rawptr)

// Zero-initialize before use. Keep at a stable address through .Closed.
// All calls and callbacks belong to the thread that owns the nbio event loop.
Connection :: struct {
	state: State,
	error: Error, // Terminal reason; .None for a user-initiated close.
	max_payload: int,
	socket: net.TCP_Socket,
	socket_open, receiving, sending, dialing: bool,
	lookup: ^DNS_Lookup,
	deadline: ^nbio.Operation,
	deadline_at: time.Tick,
	ready_at: time.Tick,
	server_error_handler: Server_Error_Handler,
	server_error_data: rawptr,
	heartbeat_timer: ^nbio.Operation,
	heartbeat: Heartbeat_Options,
	heartbeat_pending: bool,
	headers: bool,
	inbox: string,
	inbox_sid: Subscription_ID,
	inbox_allocator: mem.Allocator,
	request_id: Request_ID,
	requests: map[Request_ID]^Pending_Request,
	request_retry_bytes: int,
	flushes: [64]Pending_Flush,
	flush_head, flush_count: int,
	ping_sent, pong_received, heartbeat_ping: u64,
	drain_phase: Drain_Phase,
	drain_deadline: time.Tick,
	lifecycle: Lifecycle_Handler,
	lifecycle_data: rawptr,
	waiters: ^Connection_Waiter,
	options: Client_Options,
	statistics: Statistics,
	server: Server_Info,
	lame_duck: bool,
	last_error: Error,
	auth: Auth,
	tls: ^TLS_Transport,
	ws: ^WebSocket_Transport,
	pool: ^Server_Pool,
	wipe_pending, wipe_send: bool,
	read_buffer: [16 * 1024]byte,
	input, pending, in_flight: [dynamic]byte,
	input_large_end: int, // End of the admitted frame at the front of input, or 0.
	subscriptions: map[Subscription_ID]Subscription,
	next_sid: Subscription_ID, // Never reset on connect: stale handles must not alias new subscriptions.
	reply_streams: int,
}

@(private) Subscription :: struct {
	handler: Message_Handler,
	user_data: rawptr,
	command: string,
	command_allocator: mem.Allocator,
	// Subject and group borrow from command.
	subject, group: string,
	server_error: Error,
	draining: bool,
	delivered, limit, session_start: u64,
	queue: ^Receive_Queue,
	reply_stream: ^Pending_Reply_Stream,
}
@(private) MAX_CONTROL :: 1024 // Local token and subscription command limit.
@(private) MAX_IN_CONTROL :: 64 * 1024 // INFO can include a list of cluster endpoints.
@(private) MAX_IN_PAYLOAD :: 1024 * 1024
@(private) MAX_CONFIGURED_PAYLOAD :: 64 * 1024 * 1024
@(private) MAX_IN_LARGE_REPLY :: 4 * 1024 * 1024
@(private) MAX_PENDING :: 2 * 1024 * 1024
@(private) MAX_SUBSCRIPTIONS :: 1024
@(private) PING :: "PING\r\n"
@(private) PONG :: "PONG\r\n"
#assert(MAX_PENDING >= MAX_IN_PAYLOAD + MAX_CONTROL + 2)

@(private)
write_limit :: proc(c: ^Connection) -> int {
	return max(MAX_PENDING, c.options.max_pending)
}

// A successful return starts the handshake; drive nbio until .Ready or .Closed.
// When using a server pool or reconnect, keep borrowed auth and TLS paths alive through .Closed.
// A TLS configuration never falls back to plaintext.
connect :: proc(c: ^Connection, endpoint: net.Endpoint, timeout := 5 * time.Second, auth: Auth = nil, tls: Maybe(TLS_Options) = nil, servers: []net.Endpoint = nil, reconnect: Maybe(Reconnect_Options) = nil, heartbeat := DEFAULT_HEARTBEAT, client := Client_Options{}) -> Error {
	if len(servers) >= MAX_SERVERS { return .Invalid_Argument }
	targets: [MAX_SERVERS]Server_Target
	targets[0].endpoint = endpoint
	for server, i in servers { targets[i + 1].endpoint = server }
	return connect_targets(c, targets[:1 + len(servers)], timeout, auth, tls, reconnect, heartbeat, len(servers) > 0 || reconnect != nil, client)
}

@(private)
connect_targets :: proc(c: ^Connection, targets: []Server_Target, timeout: time.Duration, auth: Auth, tls: Maybe(TLS_Options), reconnect: Maybe(Reconnect_Options), heartbeat: Heartbeat_Options, use_pool: bool, client: Client_Options) -> Error {
	if c.state != .Idle && c.state != .Closed { return .Invalid_State }
	if timeout <= 0 || heartbeat.interval < 0 || (heartbeat.interval > 0 && heartbeat.timeout <= 0) { return .Invalid_Argument }
	if len(client.name) > MAX_CONTROL || (client.inbox_prefix != "" && (len(client.inbox_prefix) > 128 || !valid_subject(client.inbox_prefix, false))) { return .Invalid_Argument }
	options := reconnect.? or_else Reconnect_Options{max_attempts = 60, wait = 2 * time.Second}
	if client.max_in_payload < 0 || client.max_in_payload > MAX_CONFIGURED_PAYLOAD ||
	   client.max_pending != 0 && (client.max_pending < MAX_PENDING || client.max_pending > 128 * 1024 * 1024) {
		return .Invalid_Argument
	}
	replay_limit := MAX_RECONNECT_PENDING + max(0, client.max_pending - MAX_PENDING)
	if options.max_attempts < 0 || options.max_attempts > max(int) / MAX_SERVERS ||
	   options.buffer_bytes < -1 || options.buffer_bytes > replay_limit ||
	   (options.max_attempts > 0 && options.delay == nil && (options.wait <= 0 || options.wait > max(time.Duration) - time.Second)) {
		return .Invalid_Argument
	}
	ordered: [MAX_SERVERS]Server_Target
	copy(ordered[:], targets)
	if options.randomize {
		for i := len(targets) - 1; i > 0; i -= 1 {
			j := rand.int_max(i + 1)
			ordered[i], ordered[j] = ordered[j], ordered[i]
		}
	}
	if options, enabled := tls.?; enabled {
		transport, err := target_tls(ordered[0], options)
		if err != .None { return err }
		c.tls = transport
	}
	c.error = .None
	c.last_error = .None
	c.options = client
	c.statistics = {}
	c.auth = auth
	c.heartbeat = heartbeat
	c.max_payload = 0
	if use_pool {
		c.pool = new(Server_Pool)
		for target in ordered[:len(targets)] { add_target(c.pool, target) }
		c.pool.configured = c.pool.count
		c.pool.timeout, c.pool.tls, c.pool.options = timeout, tls, options
		if options.max_attempts > 0 && options.buffer_bytes >= 0 {
			c.pool.pending = make([dynamic]byte, 0, MAX_RECONNECT_PENDING if options.buffer_bytes == 0 else options.buffer_bytes)
		}
	}
	// A retained partial frame can be followed by one full receive completion.
	c.input = make([dynamic]byte, 0, MAX_IN_CONTROL + 2 + MAX_IN_PAYLOAD + 2 + len(c.read_buffer))
	// Reserve room for heartbeat and server keepalive at the application queue limit.
	control_reserve := len(PING) + len(PONG) + (2 * WS_MAX_FRAME_HEADER + 131 if ordered[0].ws_authority != "" else 0)
	c.pending = make([dynamic]byte, 0, write_limit(c) + control_reserve)
	c.in_flight = make([dynamic]byte, 0, write_limit(c) + control_reserve)
	c.subscriptions = make(map[Subscription_ID]Subscription, 2 * MAX_SUBSCRIPTIONS)
	dial_target(c, c.pool.servers[0] if c.pool != nil else ordered[0], timeout)
	return .None
}

// The payload is copied before returning. A successful publish queues the frame;
// use flush before closing if you need confirmation the server processed it.
publish :: proc(c: ^Connection, subject: string, data: []byte, reply := "", headers: []Header = nil) -> Error {
	if c.drain_phase == .Writes { return .Invalid_State }
	if ws_stopping(c) { return .Disconnected }
	recovering := c.pool != nil && c.pool.recovering && (c.state != .Closing || c.pool.retry)
	if c.state != .Ready && !recovering { return .Invalid_State }
	if !valid_subject(subject, false) || (reply != "" && !valid_subject(reply, false)) {
		return .Invalid_Argument
	}
	max_payload := c.pool.last_max_payload if recovering else c.max_payload
	if len(data) > max_payload { return .Payload_Too_Large }
	block: string
	defer delete(block)
	if len(headers) != 0 {
		if !(c.pool.last_headers if recovering else c.headers) { return .Unsupported_Server }
		err: Error
		block, err = encode_headers(headers, min(max_payload - len(data), write_limit(c)))
		if err != .None { return err }
	}
	size := len(block) + len(data)
	// Both subject tokens are individually bounded by MAX_CONTROL. Even with
	// both length fields, the largest command fits the broker's default 4096.
	buf: [2 * MAX_CONTROL + 64]byte = ---
	line: string
	if block != "" {
		line = fmt.bprintf(buf[:], "HPUB %s %d %d\r\n", subject, len(block), size) if reply == "" else
			fmt.bprintf(buf[:], "HPUB %s %s %d %d\r\n", subject, reply, len(block), size)
	} else {
		line = fmt.bprintf(buf[:], "PUB %s %d\r\n", subject, size) if reply == "" else
			fmt.bprintf(buf[:], "PUB %s %s %d\r\n", subject, reply, size)
	}
	if recovering {
		pending := &c.pool.pending
		if len(line) + size + 2 > cap(pending^) - len(pending^) { return .Backpressure }
		append(pending, line)
		append(pending, block)
		append(pending, ..data)
		append(pending, "\r\n")
		c.pool.largest_pending = max(c.pool.largest_pending, size)
		c.pool.pending_headers |= block != ""
		c.statistics.out_messages += 1
		c.statistics.out_bytes += u64(size)
		return .None
	}
	err := enqueue(c, line, data, "\r\n", prefix = block)
	if err == .None {
		c.statistics.out_messages += 1
		c.statistics.out_bytes += u64(size)
	}
	return err
}

// Message fields are borrowed and only valid for the duration of the handler.
subscribe :: proc(c: ^Connection, subject: string, handler: Message_Handler, user_data: rawptr = nil, queue := "") -> (Subscription_ID, Error) {
	if c.state != .Ready || c.drain_phase != .None { return 0, .Invalid_State }
	if handler == nil || !valid_subject(subject, true) || (queue != "" && !valid_token(queue)) {
		return 0, .Invalid_Argument
	}
	if len(c.subscriptions) == MAX_SUBSCRIPTIONS || c.next_sid == max(Subscription_ID) {
		return 0, .Backpressure
	}
	sid := c.next_sid + 1
	buf: [2 * MAX_CONTROL + 64]byte = ---
	line := fmt.bprintf(buf[:], "SUB %s %d\r\n", subject, sid) if queue == "" else
		fmt.bprintf(buf[:], "SUB %s %s %d\r\n", subject, queue, sid)
	if len(line) > MAX_CONTROL { return 0, .Invalid_Argument }
	if err := enqueue(c, line); err != .None { return 0, err }
	c.next_sid = sid
	command := strings.clone(line)
	sub := Subscription{handler = handler, user_data = user_data, command = command,
		command_allocator = context.allocator, subject = command[4:][:len(subject)]}
	if queue != "" { sub.group = command[5+len(subject):][:len(queue)] }
	c.subscriptions[sid] = sub
	return sid, .None
}

unsubscribe :: proc(c: ^Connection, sid: Subscription_ID) -> Error {
	if c.state != .Ready { return .Invalid_State }
	sub, ok := c.subscriptions[sid]
	if !ok || sub.reply_stream != nil { return .Invalid_Argument }
	buf: [32]byte = ---
	if err := enqueue(c, fmt.bprintf(buf[:], "UNSUB %d\r\n", sid)); err != .None { return err }
	remove_subscription(c, sid)
	return .None
}

// No separate callback barrier is needed: subscription handlers run inline
// on the loop thread, not in background queues. A successful flush callback
// also runs after handlers for messages preceding its PONG on this socket.
// It does not wait for unread Receive_Queue messages or work handed off by a handler.
flush :: proc(c: ^Connection, handler: Flush_Handler, user_data: rawptr = nil, timeout := 5 * time.Second) -> Error {
	if timeout <= 0 { return .Invalid_Argument }
	return flush_until(c, handler, time.tick_add(time.tick_now(), timeout), user_data)
}

// Abort queued work. Keep ticking until .Closed before releasing the connection.
close :: proc(c: ^Connection) {
	stop(c, .None)
}

@(private)
stop :: proc(c: ^Connection, why: Error) {
	if c.state == .Idle || c.state == .Closed { return }
	if c.state == .Closing {
		if why == .None && c.pool != nil && c.pool.retry {
			c.pool.retry = false
			c.error = .None
		}
		return
	}
	why := c.ws.close_reason if why != .None && ws_stopping(c) else why
	was_ready := c.state == .Ready
	if c.pool != nil && c.drain_phase == .None { select_retry(c, why) }
	c.state = .Closing
	c.error = why
	if why != .None { c.last_error = why }
	c.drain_phase = .None
	c.input_large_end = 0
	clear_lookup(c)
	clear_deadline(c)
	clear_heartbeat_timer(c)
	c.heartbeat_pending = false
	if c.socket_open { net.shutdown(c.socket, .Both) }
	if was_ready && why != .None { emit_lifecycle(c, .Disconnected, why) }
	fail_flushes(c, .Disconnected if why == .None else why)
	fail_requests(c)
	fail_reply_streams(c)
	finish_close(c)
}

@(private)
finish_close :: proc(c: ^Connection) {
	if c.state != .Closing || c.receiving || c.sending || c.dialing || (c.tls != nil && c.tls.pumping) { return }
	if c.socket_open { net.close(c.socket) }
	c.socket_open = false
	if c.wipe_send { crypto.zero_explicit(raw_data(c.in_flight), len(c.in_flight)) }
	c.wipe_send = false
	if c.wipe_pending { crypto.zero_explicit(raw_data(c.pending), len(c.pending)) }
	c.wipe_pending = false
	if c.tls != nil {
		tls_destroy(c.tls)
		c.tls = nil
	}
	if c.ws != nil {
		delete(c.ws.outgoing)
		ws_end_inflate(&c.ws.inflater)
		free(c.ws)
		c.ws = nil
	}
	if c.pool != nil && c.pool.retry {
		clear_advertised(c.pool)
		clear(&c.input)
		clear(&c.pending)
		clear(&c.in_flight)
		// Stay Closing while the synchronous delay hook runs. A close from
		// that hook cancels pool.retry without recursively tearing us down.
		delay := retry_delay(c.pool)
		if c.pool.retry {
			c.state = .Reconnecting
			c.deadline = nbio.timeout_poly(timer_delay(delay), c, on_retry)
			return
		}
	}
	notify_connection_waiters(c, false)
	c.auth = nil
	c.options = {}
	clear_server_info(c)
	c.server = {}
	c.server_error_handler = nil
	c.server_error_data = nil
	if c.inbox != "" { delete(c.inbox, c.inbox_allocator) }
	c.inbox, c.inbox_sid, c.inbox_allocator = "", 0, {}
	delete(c.requests)
	c.requests = nil
	if c.pool != nil {
		clear_advertised(c.pool)
		for target in c.pool.servers[:c.pool.count] { free_target(target) }
		delete(c.pool.pending)
		free(c.pool)
		c.pool = nil
	}
	delete(c.input)
	delete(c.pending)
	delete(c.in_flight)
	for _, sub in c.subscriptions {
		if sub.command != "" { delete(sub.command, sub.command_allocator) }
		if sub.queue != nil { detach_queue(sub.queue, .Disconnected) }
	}
	delete(c.subscriptions)
	c.state = .Closed
	handler, data := c.lifecycle, c.lifecycle_data
	c.lifecycle, c.lifecycle_data = nil, nil
	if handler != nil { handler(c, .Closed, c.error, data) }
}

@(private)
on_dial :: proc(op: ^nbio.Operation, c: ^Connection) {
	err := Error.None
	if op.dial.err != nil { err = .Timeout if op.dial.err == net.Dial_Error.Timeout else .Dial_Failed }
	dial_completed(c, op.dial.socket, err)
}

@(private)
dial_completed :: proc(c: ^Connection, socket: net.TCP_Socket, err: Error) {
	c.dialing = false
	if (err == .Dial_Failed || err == .Timeout) && c.lookup != nil {
		c.lookup.last_error = err
		// A synchronous dial hook must not recurse through the address list.
		c.lookup.timer = nbio.timeout_poly(timer_delay(time.Nanosecond), c, poll_lookup)
		return
	}
	clear_lookup(c)
	if err == .None {
		c.socket = socket
		c.socket_open = true
	}
	if c.state == .Closing {
		finish_close(c)
	} else if err != .None {
		stop(c, err)
	} else if time.tick_diff(time.tick_now(), c.deadline_at) <= 0 {
		stop(c, .Timeout)
	} else if net.set_option(c.socket, .TCP_Nodelay, true) != nil {
		stop(c, .IO)
	} else {
		c.state = .Await_Info
		c.receiving = true
		if c.tls != nil && c.tls.handshake_first {
			c.state = .TLS_Handshake
			tls_pump(c)
		} else if c.ws != nil {
			start_ws_upgrade(c)
		}
		if c.state == .Closing {
			c.receiving = false
			finish_close(c)
			return
		}
		nbio.recv_poly(c.socket, {c.read_buffer[:]}, c, on_receive)
	}
}

@(private)
on_receive :: proc(op: ^nbio.Operation, c: ^Connection) {
	assert(c.receiving)
	if c.state != .Closing {
		if op.recv.err != nil {
			stop(c, .IO)
		} else if op.recv.received == 0 {
			stop(c, .Disconnected)
		} else if c.tls != nil && (c.state == .TLS_Handshake || c.tls.established) {
			tls_receive(c, c.read_buffer[:op.recv.received])
		} else {
			receive_transport(c, c.read_buffer[:op.recv.received])
			if c.state == .TLS_Handshake { tls_pump(c) }
		}
	}
	if c.state == .Closing {
		c.receiving = false
		finish_close(c)
	} else if c.ws != nil && c.ws.phase == .Echo_Close {
		c.receiving = false // Let the Close reply finish even after peer EOF.
	} else {
		nbio.recv_poly(c.socket, {c.read_buffer[:]}, c, on_receive)
	}
}

@(private)
receive_plaintext :: proc(c: ^Connection, data: []byte) {
	assert(len(data) <= cap(c.input) - len(c.input))
	append(&c.input, ..data)
	parse_input(c)
}

@(private)
enqueue :: proc(c: ^Connection, line: string, payload: []byte = nil, trailer := "", limit := 0, prefix := "", sensitive := false) -> Error {
	if ws_stopping(c) { return .Disconnected }
	limit := write_limit(c) if limit == 0 else limit
	assert(limit <= cap(c.pending))
	framed := c.ws != nil && c.ws.phase == .Open
	if len(line) + len(prefix) + len(payload) + len(trailer) + (WS_MAX_FRAME_HEADER if framed else 0) >
	   limit - len(c.pending) - len(c.in_flight) - c.reply_streams * REPLY_UNSUB_RESERVE {
		return .Backpressure
	}
	start := len(c.pending)
	append(&c.pending, line)
	append(&c.pending, prefix)
	append(&c.pending, ..payload)
	append(&c.pending, trailer)
	c.wipe_pending |= sensitive
	if framed { frame_pending(c, start) }
	was_ready := c.state == .Ready
	start_send(c)
	// TLS writes can tear down the connection inline. A callback may cancel
	// reconnect and clear c.error, but the queued command still failed.
	if c.state == .Closing || c.state == .Closed || c.state == .Reconnecting || (was_ready && c.state != .Ready) {
		return c.error if c.error != .None else .Disconnected
	}
	return .None
}

@(private)
start_send :: proc(c: ^Connection) {
	if c.tls != nil { tls_pump(c, read = false); return }
	if c.sending || len(c.pending) == 0 { return }
	assert(c.socket_open)
	assert(len(c.in_flight) == 0)
	c.in_flight, c.pending = c.pending, c.in_flight
	c.wipe_send, c.wipe_pending = c.wipe_pending, false
	c.sending = true
	nbio.send_poly(c.socket, {c.in_flight[:]}, c, on_send, all = true)
}

@(private)
on_send :: proc(op: ^nbio.Operation, c: ^Connection) {
	assert(c.sending)
	assert(len(c.in_flight) > 0)
	c.sending = false
	if c.wipe_send {
		crypto.zero_explicit(raw_data(c.in_flight), len(c.in_flight))
		c.wipe_send = false
	}
	clear(&c.in_flight)
	if c.state == .Closing {
		finish_close(c)
	} else if op.send.err != nil {
		stop(c, .IO)
	} else {
		start_send(c)
		finish_ws_close(c)
	}
}

@(private)
clear_deadline :: proc(c: ^Connection) {
	if c.deadline != nil {
		nbio.remove(c.deadline)
		c.deadline = nil
	}
}

@(private)
on_timeout :: proc(_: ^nbio.Operation, c: ^Connection) {
	c.deadline = nil
	if remaining := time.tick_diff(time.tick_now(), c.deadline_at); remaining > 0 {
		c.deadline = nbio.timeout_poly(timer_delay(remaining), c, on_timeout)
		return
	}
	stop(c, .Timeout)
}

@(private)
find_crlf :: proc(data: []byte) -> int {
	// Include the delimiter at the maximum line length, but don't search past it.
	line := data[:min(len(data), MAX_IN_CONTROL + 2)]
	for start := 0; start < len(line); {
		found := bytes.index_byte(line[start:], '\n')
		if found < 0 { break }
		index := start + found
		if index > 0 && line[index - 1] == '\r' { return index - 1 }
		start = index + 1
	}
	return -1
}

@(private)
parse_input :: proc(c: ^Connection) {
	pos := 0
	frames: for pos < len(c.input) && c.state != .Closing && c.state != .TLS_Handshake && !ws_stopping(c) {
		data := c.input[pos:]
		// Admission belongs to this frame, not to the request's remaining
		// lifetime. Don't recheck the request while the body is incomplete.
		if len(data) < c.input_large_end { break }
		line_end := find_crlf(data)
		if line_end < 0 {
			if len(data) > MAX_IN_CONTROL + 1 { stop(c, .Protocol) }
			break
		}
		line, rest := take_field(string(data[:line_end]))
		end := line_end + 2
		if c.state == .Await_Info && !strings.equal_fold(line, "INFO") && !strings.equal_fold(line, "-ERR") {
			stop(c, .Protocol)
			break
		}
		switch {
		case strings.equal_fold(line, "INFO"):
			if c.state == .Await_Info {
				receive_info(c, rest)
				if c.state != .Closing { receive_advertisement(c, rest) }
			} else if c.state == .Await_Pong || c.state == .Await_Ready_Pong || c.state == .Ready {
				receive_server_update(c, rest)
				if c.state == .Closing { break frames }
				receive_advertisement(c, rest)
			}
		case strings.equal_fold(line, "PING") && rest == "":
			if err := enqueue(c, PONG, limit = cap(c.pending)); err != .None { stop(c, err) }
		case strings.equal_fold(line, "PONG") && rest == "":
			if c.state == .Await_Pong {
				// The broker may send its effective INFO after the first PONG.
				c.state = .Await_Ready_Pong
				if err := enqueue(c, PING); err != .None { stop(c, err) }
			} else if c.state == .Await_Ready_Pong {
				connected(c)
			} else if c.state == .Ready {
				receive_pong(c)
			}
		case strings.equal_fold(line, "+OK") && rest == "":
		case strings.equal_fold(line, "-ERR"):
			receive_server_error(c, rest)
		case c.state == .Ready && (strings.equal_fold(line, "MSG") || strings.equal_fold(line, "HMSG")):
			with_headers := len(line) == 4
			msg, sid, size, header_size, ok := message_header(rest, with_headers)
			limit := c.options.max_in_payload if c.options.max_in_payload != 0 else MAX_IN_PAYLOAD
			if !ok || (size > limit && c.input_large_end == 0 && (size > MAX_IN_LARGE_REPLY || !admits_large_reply(c, sid, msg.subject))) {
				stop(c, .Protocol)
				break frames
			}
			if len(data) < end + size + 2 {
				if size > min(limit, MAX_IN_PAYLOAD) {
					c.input_large_end = end + size + 2
					// Grow only for an admitted frame, using the input's allocator.
					// Retain room for one receive completion past the pending frame.
					if c.input_large_end + len(c.read_buffer) > cap(c.input) &&
					   non_zero_reserve(&c.input, MAX_IN_CONTROL + 2 + size + 2 + len(c.read_buffer)) != nil {
						stop(c, .Backpressure)
					}
				}
				break frames
			}
			if data[end + size] != '\r' || data[end + size + 1] != '\n' { stop(c, .Protocol); break frames }
			c.input_large_end = 0
			msg.headers = string(data[end : end + header_size])
			msg.data = data[end + header_size : end + size]
			end += size + 2
			c.statistics.in_messages += 1
			c.statistics.in_bytes += u64(size)
			if sub, found := &c.subscriptions[sid]; found {
				sub.delivered += 1
				remove := sub.limit != 0 && sub.delivered >= sub.limit && !sub.draining
				handler, data := sub.handler, sub.user_data
				if remove {
					sub.limit = 0
					if sub.command != "" { delete(sub.command, sub.command_allocator) }
					sub.command, sub.subject, sub.group = "", "", ""
				}
				handler(c, msg, data)
				if remove { remove_subscription(c, sid) }
			}
		case:
			stop(c, .Protocol)
		}
		pos += end
	}
	if c.state == .TLS_Handshake && pos != len(c.input) {
		stop(c, .Protocol) // INFO-first servers wait for ClientHello before sending TLS bytes.
	}
	if c.state != .Closing && pos > 0 {
		remaining := copy(c.input[:], c.input[pos:])
		resize(&c.input, remaining)
	}
}

@(private)
receive_info :: proc(c: ^Connection, data: string) {
	info: struct {
		max_payload: Maybe(int),
		auth_required, tls_required, tls_verify, tls_available, headers, ldm: bool,
		nonce, server_id, server_name, version, cluster: string,
		client_id: u64,
	}
	scratch: mem.Dynamic_Arena
	mem.dynamic_arena_init(&scratch, block_size = 4096)
	defer mem.dynamic_arena_destroy(&scratch)
	if json.unmarshal_string(data, &info, .JSON, mem.dynamic_arena_allocator(&scratch)) != nil || (info.max_payload.? or_else -1) < 0 {
		stop(c, .Protocol)
	} else if c.tls == nil && (info.tls_required || info.tls_verify) {
		stop(c, .Unsupported_Server)
	} else if info.auth_required && c.auth == nil && c.options.credentials == nil && c.options.sign == nil {
		stop(c, .Authentication)
	} else {
		c.max_payload = info.max_payload.?
		c.headers = info.headers
		// TLS verification does not authenticate the preceding cleartext INFO.
		c.lame_duck = info.ldm && (c.tls == nil || c.tls.established)
		clear_server_info(c)
		c.server.id, c.server.name = strings.clone(info.server_id), strings.clone(info.server_name)
		c.server.version, c.server.cluster = strings.clone(info.version), strings.clone(info.cluster)
		c.server.client_id = info.client_id
		if c.tls != nil && !c.tls.established {
			if !info.tls_required && !info.tls_verify && !info.tls_available { stop(c, .TLS); return }
			c.tls.nonce = strings.clone(info.nonce)
			c.state = .TLS_Handshake
		} else {
			begin_connect(c, info.nonce)
		}
	}
}

@(private)
begin_connect :: proc(c: ^Connection, nonce: string) {
	c.state = .Await_Pong
	err := send_connect(c, nonce)
	if c.state == .Closing { return } // A credential or signing hook closed it.
	if err != .None { stop(c, err); return }
	if c.pool == nil { c.auth = nil }
}

@(private)
message_header :: proc(header: string, with_headers: bool) -> (msg: Message, sid: Subscription_ID, size, header_size: int, ok: bool) {
	fields := header
	msg.subject, fields = take_field(fields)
	id: string
	id, fields = take_field(fields)
	count, tail := take_field(fields)
	headers: u64
	if with_headers {
		next, remaining := take_field(tail)
		if remaining != "" {
			msg.reply, count, tail = count, next, remaining
		}
		headers, ok = decimal(count)
		if !ok || headers < len("NATS/1.0\r\n\r\n") { return msg, 0, 0, 0, false }
		count, tail = take_field(tail)
	} else if tail != "" {
		msg.reply = count
		count, tail = take_field(tail)
	}
	v, id_ok := decimal(id)
	n, n_ok := decimal(count)
	if msg.subject == "" || !id_ok || v == 0 || !n_ok || n > MAX_CONFIGURED_PAYLOAD || headers > n || tail != "" {
		return msg, 0, 0, 0, false
	}
	return msg, Subscription_ID(v), int(n), int(headers), true
}

@(private)
decimal :: proc(s: string) -> (u64, bool) {
	if len(s) == 0 || len(s) > 20 { return 0, false }
	value: u64
	for i in 0..<len(s) {
		if s[i] < '0' || s[i] > '9' { return 0, false }
		digit := u64(s[i] - '0')
		if value > (max(u64) - digit) / 10 { return 0, false }
		value = 10 * value + digit
	}
	return value, true
}

@(private)
take_field :: proc(line: string) -> (field, rest: string) {
	s := strings.trim_left(line, " \t")
	for i in 0..<len(s) {
		if s[i] == ' ' || s[i] == '\t' { return s[:i], strings.trim_left(s[i:], " \t") }
	}
	return s, ""
}

@(private)
valid_token :: proc(s: string) -> bool {
	if len(s) == 0 || len(s) > MAX_CONTROL { return false }
	for i in 0..<len(s) {
		if s[i] <= ' ' || s[i] == 127 { return false }
	}
	return true
}

@(private)
valid_subject :: proc(s: string, wildcards: bool) -> bool {
	if !valid_token(s) { return false }
	start := 0
	for end in 0..=len(s) {
		if end < len(s) && s[end] != '.' { continue }
		token := s[start:end]
		if token == "" { return false }
		if strings.contains_any(token, "*>") && !(wildcards && (token == "*" || (token == ">" && end == len(s)))) {
			return false
		}
		start = end + 1
	}
	return true
}
