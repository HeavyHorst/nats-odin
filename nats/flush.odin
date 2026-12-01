package nats

import "core:nbio"
import "core:time"

@(private) Pending_Flush :: struct {
	connection: ^Connection,
	sequence: u64,
	deadline: time.Tick,
	timer: ^nbio.Operation,
	handler: Flush_Handler,
	data: rawptr,
}

// Up to 64 flushes can await their PONGs. A timeout does not close the socket.
flush_until :: proc(c: ^Connection, handler: Flush_Handler, deadline: time.Tick, user_data: rawptr = nil) -> Error {
	if c.state != .Ready { return .Invalid_State }
	if handler == nil { return .Invalid_Argument }
	remaining := time.tick_diff(time.tick_now(), deadline)
	if remaining <= 0 { return .Timeout }
	if c.flush_count == len(c.flushes) { return .Backpressure }
	if err := enqueue(c, PING, limit = cap(c.pending) if c.drain_phase == .Writes else MAX_PENDING); err != .None { return err }
	c.ping_sent += 1
	index := (c.flush_head + c.flush_count) % len(c.flushes)
	p := &c.flushes[index]
	p^ = {connection = c, sequence = c.ping_sent, deadline = deadline, handler = handler, data = user_data}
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
	handler, data := p.handler, p.data
	p.handler, p.data = nil, nil
	handler(p.connection, .Timeout, data)
}

@(private)
pop_flush :: proc(c: ^Connection, err: Error) {
	assert(c.flush_count > 0)
	p := &c.flushes[c.flush_head]
	if p.timer != nil { nbio.remove(p.timer) }
	handler, data := p.handler, p.data
	p^ = {}
	c.flush_head = (c.flush_head + 1) % len(c.flushes)
	c.flush_count -= 1
	if handler != nil { handler(c, err, data) }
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
