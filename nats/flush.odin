package nats

import "core:nbio"
import "core:time"

RTT_Handler :: #type proc(c: ^Connection, duration: time.Duration, err: Error, data: rawptr)

@(private) Ping_Handler :: union { Flush_Handler, RTT_Handler }

@(private) Pending_Flush :: struct {
	connection: ^Connection,
	sequence: u64,
	start, deadline: time.Tick,
	timer: ^nbio.Operation,
	handler: Ping_Handler,
	data: rawptr,
}

// Flush and RTT share 64 slots for PONGs. A timeout does not close the socket.
flush_until :: proc(c: ^Connection, handler: Flush_Handler, deadline: time.Tick, user_data: rawptr = nil) -> Error {
	if c.state != .Ready { return .Invalid_State }
	if handler == nil { return .Invalid_Argument }
	return start_ping(c, handler, time.tick_now(), deadline, user_data)
}

// Measure elapsed time from queuing a PING to handling its PONG, including
// queued writes and event-loop delay. On callback error, duration is zero.
rtt :: proc(c: ^Connection, handler: RTT_Handler, data: rawptr = nil, timeout := 5 * time.Second) -> Error {
	if handler == nil || timeout <= 0 { return .Invalid_Argument }
	if c.state != .Ready { return .Invalid_State }
	start := time.tick_now()
	return start_ping(c, handler, start, time.tick_add(start, timeout), data)
}

// Like rtt, with an absolute monotonic deadline. Start errors do not call handler.
rtt_until :: proc(c: ^Connection, handler: RTT_Handler, deadline: time.Tick, data: rawptr = nil) -> Error {
	if handler == nil { return .Invalid_Argument }
	if c.state != .Ready { return .Invalid_State }
	return start_ping(c, handler, time.tick_now(), deadline, data)
}

@(private)
start_ping :: proc(c: ^Connection, handler: Ping_Handler, start, deadline: time.Tick, data: rawptr) -> Error {
	remaining := time.tick_diff(start, deadline)
	if remaining <= 0 { return .Timeout }
	if c.flush_count == len(c.flushes) { return .Backpressure }
	if err := enqueue(c, PING, limit = cap(c.pending) if c.drain_phase == .Writes else write_limit(c)); err != .None { return err }
	c.ping_sent += 1
	index := (c.flush_head + c.flush_count) % len(c.flushes)
	p := &c.flushes[index]
	p^ = {connection = c, sequence = c.ping_sent, start = start, deadline = deadline, handler = handler, data = data}
	c.flush_count += 1
	p.timer = nbio.timeout_poly(timer_delay(remaining), p, on_flush_timeout)
	return .None
}

@(private)
on_flush_timeout :: proc(_: ^nbio.Operation, p: ^Pending_Flush) {
	p.timer = nil
	if remaining := time.tick_diff(time.tick_now(), p.deadline); remaining > 0 {
		p.timer = nbio.timeout_poly(timer_delay(remaining), p, on_flush_timeout)
		return
	}
	// Retain the sequence until its PONG arrives, but release the caller's data.
	completed := p^
	p.handler, p.data = nil, nil
	notify_ping(completed, .Timeout)
}

@(private)
pop_flush :: proc(c: ^Connection, err: Error) {
	assert(c.flush_count > 0)
	p := &c.flushes[c.flush_head]
	if p.timer != nil { nbio.remove(p.timer) }
	completed := p^
	p^ = {}
	c.flush_head = (c.flush_head + 1) % len(c.flushes)
	c.flush_count -= 1
	notify_ping(completed, err)
}

@(private)
notify_ping :: proc(p: Pending_Flush, err: Error) {
	switch handler in p.handler {
	case Flush_Handler: handler(p.connection, err, p.data)
	case RTT_Handler: handler(p.connection, time.tick_since(p.start) if err == .None else 0, err, p.data)
	case:
	}
}

@(private)
receive_pong :: proc(c: ^Connection) {
	if c.pong_received == c.ping_sent { return }
	c.pong_received += 1
	if c.heartbeat_pending && c.heartbeat_ping == c.pong_received {
		c.heartbeat_pending = false
		clear_heartbeat_timer(c)
		schedule_heartbeat(c)
	}
	if c.flush_count > 0 && c.flushes[c.flush_head].sequence == c.pong_received {
		late := time.tick_diff(time.tick_now(), c.flushes[c.flush_head].deadline) <= 0
		pop_flush(c, .Timeout if late else .None)
	}
}

@(private)
fail_flushes :: proc(c: ^Connection, err: Error) {
	for c.flush_count > 0 { pop_flush(c, err) }
	c.ping_sent, c.pong_received = 0, 0
}
