package nats

import "core:fmt"
import "core:nbio"
import "core:strings"
import "core:time"

// Stop after max_messages total deliveries, including deliveries before this call.
auto_unsubscribe :: proc(c: ^Connection, sid: Subscription_ID, max_messages: u64) -> Error {
	if c.state != .Ready || c.drain_phase != .None { return .Invalid_State }
	sub, ok := &c.subscriptions[sid]
	if !ok || sub.reply_stream != nil || max_messages == 0 || max_messages > u64(max(int)) || sub.draining { return .Invalid_Argument }
	if max_messages <= sub.delivered { return unsubscribe(c, sid) }
	buf: [48]byte
	if err := enqueue(c, fmt.bprintf(buf[:], "UNSUB %d %d\r\n", sid, max_messages - sub.session_start)); err != .None { return err }
	sub.limit = max_messages
	return .None
}

Queued_Message_Handler :: #type proc(c: ^Connection, msg: Message, err: Error, data: rawptr)

// Keep at a stable address until detached. Messages queued here are owned by
// the queue; next_message borrows a message for the duration of its callback.
Receive_Queue :: struct {
	connection: ^Connection,
	subject, group: string,
	entries: []Message,
	head, count, bytes, byte_limit: int,
	dropped: u64,
	err: Error,
	timer: ^nbio.Operation,
	deadline: time.Tick,
	waiter: Queued_Message_Handler,
	data: rawptr,
}

subscribe_queue :: proc(c: ^Connection, q: ^Receive_Queue, subject: string, group := "", message_limit := 128, byte_limit := 1024 * 1024) -> (Subscription_ID, Error) {
	if q.entries != nil || message_limit <= 0 || message_limit > 4096 || byte_limit <= 0 || byte_limit > 16 * 1024 * 1024 { return 0, .Invalid_Argument }
	sid, err := subscribe(c, subject, queue_message, q, group)
	if err != .None { return 0, err }
	q^ = {connection = c, subject = strings.clone(subject), group = strings.clone(group), entries = make([]Message, message_limit), byte_limit = byte_limit}
	sub := &c.subscriptions[sid]
	sub.queue = q
	return sid, .None
}

// Detached queues may still be read until empty. Destroy after consumption.
destroy_receive_queue :: proc(q: ^Receive_Queue) -> Error {
	if q.connection != nil { return .Invalid_State }
	for i in 0..<q.count { free_queued_message(q.entries[(q.head + i) % len(q.entries)]) }
	delete(q.entries)
	delete(q.subject)
	delete(q.group)
	q^ = {}
	return .None
}

// Counts only queued messages; delivered-to-waiter messages are not retained.
queue_stats :: proc(q: ^Receive_Queue) -> (messages, bytes: int, dropped: u64) {
	return q.count, q.bytes, q.dropped
}

next_message :: proc(q: ^Receive_Queue, handler: Queued_Message_Handler, data: rawptr = nil, timeout := 5 * time.Second) -> Error {
	if timeout <= 0 { return .Invalid_Argument }
	return next_message_until(q, handler, time.tick_add(time.tick_now(), timeout), data)
}

next_message_until :: proc(q: ^Receive_Queue, handler: Queued_Message_Handler, deadline: time.Tick, data: rawptr = nil) -> Error {
	if handler == nil || q.entries == nil { return .Invalid_Argument }
	if q.waiter != nil { return .Invalid_State }
	remaining := time.tick_diff(time.tick_now(), deadline)
	if remaining <= 0 { return .Timeout }
	if q.count != 0 {
		msg := q.entries[q.head]
		q.entries[q.head] = {}
		q.head = (q.head + 1) % len(q.entries)
		q.count -= 1
		q.bytes -= queued_size(msg)
		handler(q.connection, msg, .None, data)
		free_queued_message(msg)
		return .None
	}
	if q.err != .None { return q.err }
	if q.connection != nil && ws_stopping(q.connection) { return .Disconnected }
	q.waiter, q.data, q.deadline = handler, data, deadline
	q.timer = nbio.timeout_poly(timer_delay(remaining), q, on_queue_timeout)
	return .None
}

@(private)
on_queue_timeout :: proc(_: ^nbio.Operation, q: ^Receive_Queue) {
	q.timer = nil
	if remaining := time.tick_diff(time.tick_now(), q.deadline); remaining > 0 {
		q.timer = nbio.timeout_poly(timer_delay(remaining), q, on_queue_timeout)
		return
	}
	complete_queue_wait(q, {}, .Timeout)
}

@(private)
complete_queue_wait :: proc(q: ^Receive_Queue, msg: Message, err: Error) {
	if q.timer != nil { nbio.remove(q.timer); q.timer = nil }
	cb, data := q.waiter, q.data
	q.waiter, q.data = nil, nil
	if cb != nil { cb(q.connection, msg, err, data) }
}

@(private)
detach_queue :: proc(q: ^Receive_Queue, why: Error) {
	q.connection = nil
	if q.err == .None { q.err = why }
	complete_queue_wait(q, {}, q.err)
}

@(private) queued_size :: proc(msg: Message) -> int {
	return len(msg.subject) + len(msg.reply) + len(msg.headers) + len(msg.data)
}

@(private) free_queued_message :: proc(msg: Message) {
	delete(msg.subject)
	delete(msg.reply)
	delete(msg.headers)
	delete(msg.data)
}

@(private)
queue_message :: proc(c: ^Connection, msg: Message, data: rawptr) {
	q := (^Receive_Queue)(data)
	if q.waiter != nil && time.tick_diff(time.tick_now(), q.deadline) > 0 { complete_queue_wait(q, msg, .None); return }
	if q.err != .None { return }
	size := queued_size(msg)
	if q.count == len(q.entries) || size > q.byte_limit - q.bytes {
		q.dropped += 1
		c.last_error = .Slow_Consumer
		if c.server_error_handler != nil { c.server_error_handler(c, .Slow_Consumer, q.subject, c.server_error_data) }
		return
	}
	entry := &q.entries[(q.head + q.count) % len(q.entries)]
	entry^ = {strings.clone(msg.subject), strings.clone(msg.reply), make([]byte, len(msg.data)), strings.clone(msg.headers)}
	copy(entry.data, msg.data)
	q.count += 1
	q.bytes += size
	if q.waiter != nil { complete_queue_wait(q, {}, .Timeout) }
}
