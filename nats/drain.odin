package nats

import "core:fmt"
import "core:time"

@(private) Drain_Phase :: enum { None, Subscriptions, Writes }

// Stop subscription intake, dispatch messages already sent by the broker, then
// flush writes queued by those callbacks and close. Observe completion via .Closed.
drain :: proc(c: ^Connection, timeout := 30 * time.Second) -> Error {
	if c.state != .Ready || c.drain_phase != .None || ws_stopping(c) { return .Invalid_State }
	if timeout <= 0 { return .Invalid_Argument }
	commands: [MAX_SUBSCRIPTIONS * 32]byte = ---
	used := 0
	for sid in c.subscriptions {
		used += len(fmt.bprintf(commands[used:][:32], "UNSUB %d\r\n", sid))
	}
	if c.flush_count == len(c.flushes) || used + len(PING) + (2 * WS_MAX_FRAME_HEADER if c.ws != nil else 0) > write_limit(c) - len(c.pending) - len(c.in_flight) - c.reply_streams * REPLY_UNSUB_RESERVE { return .Backpressure }
	c.drain_phase = .Subscriptions
	c.drain_deadline = time.tick_add(time.tick_now(), timeout)
	if err := enqueue(c, string(commands[:used])); err != .None { return err }
	err := flush_until(c, on_drain_subscriptions, c.drain_deadline)
	if err != .None { stop(c, err) }
	return err
}

@(private)
on_drain_subscriptions :: proc(c: ^Connection, err: Error, _: rawptr) {
	if c.state != .Ready || ws_stopping(c) { return }
	if err != .None { stop(c, err); return }
	c.drain_phase = .Writes
	if flush_err := flush_until(c, proc(c: ^Connection, err: Error, _: rawptr) {
		if c.state == .Ready && !ws_stopping(c) { stop(c, err) }
	}, c.drain_deadline); flush_err != .None { stop(c, flush_err) }
}

// Deliver messages already sent to this subscription before removing its callback.
drain_subscription :: proc(c: ^Connection, sid: Subscription_ID, handler: Flush_Handler, user_data: rawptr = nil, timeout := 30 * time.Second) -> Error {
	if c.state != .Ready || c.drain_phase != .None { return .Invalid_State }
	sub := &c.subscriptions[sid] or_else nil
	if sub == nil || sub.reply_stream != nil || sub.draining || handler == nil || timeout <= 0 { return .Invalid_Argument }
	buf: [32]byte = ---
	command := fmt.bprintf(buf[:], "UNSUB %d\r\n", sid)
	if c.flush_count == len(c.flushes) || len(command) + len(PING) + (2 * WS_MAX_FRAME_HEADER if c.ws != nil else 0) > write_limit(c) - len(c.pending) - len(c.in_flight) - c.reply_streams * REPLY_UNSUB_RESERVE { return .Backpressure }
	if err := enqueue(c, command); err != .None { return err }
	sub.draining = true
	data := new_clone(Subscription_Drain{sid, handler, user_data})
	err := flush(c, on_subscription_drain, data, timeout)
	if err != .None {
		free(data)
		if c.state == .Ready { remove_subscription(c, sid) }
	}
	return err
}

@(private) Subscription_Drain :: struct { sid: Subscription_ID, handler: Flush_Handler, data: rawptr }

@(private)
on_subscription_drain :: proc(c: ^Connection, err: Error, data: rawptr) {
	drain := (^Subscription_Drain)(data)^
	free((^Subscription_Drain)(data))
	remove_subscription(c, drain.sid)
	drain.handler(c, err, drain.data)
}

@(private)
remove_subscription :: proc(c: ^Connection, sid: Subscription_ID) {
	if sub, ok := c.subscriptions[sid]; ok {
		if sub.command != "" { delete(sub.command, sub.command_allocator) }
		delete_key(&c.subscriptions, sid)
		if sub.queue != nil { detach_queue(sub.queue, .Disconnected) }
	}
}
