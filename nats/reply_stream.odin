package nats

import "core:crypto"
import "core:encoding/hex"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:time"

@(private) MAX_REPLY_STREAMS :: 64
@(private) REPLY_UNSUB_RESERVE :: 32 + WS_MAX_FRAME_HEADER

@(private) Pending_Reply_Stream :: struct {
	connection: ^Connection,
	sid: Subscription_ID,
	deadline: time.Tick,
	timer: ^nbio.Operation,
	on_message: Message_Handler,
	on_done: Flush_Handler,
	data: rawptr,
	allocator: mem.Allocator,
	dispatching, ended: bool,
	reason: Error,
}

// Send a request whose replies are routed by subscription ID, not by message
// subject. The subscription exists only on this socket. Call end_reply_stream
// to complete it early; otherwise it ends at deadline or disconnect.
request_replies_until :: proc(c: ^Connection, subject: string, payload: []byte, deadline: time.Tick,
	on_message: Message_Handler, on_done: Flush_Handler, data: rawptr = nil) -> (Subscription_ID, Error) {
	if c.state != .Ready || c.drain_phase != .None { return 0, .Invalid_State }
	if on_message == nil || on_done == nil || !valid_subject(subject, false) { return 0, .Invalid_Argument }
	if len(payload) > c.max_payload { return 0, .Payload_Too_Large }
	if time.tick_diff(time.tick_now(), deadline) <= 0 { return 0, .Timeout }
	if c.reply_streams == MAX_REPLY_STREAMS || len(c.subscriptions) == MAX_SUBSCRIPTIONS || c.next_sid == max(Subscription_ID) {
		return 0, .Backpressure
	}
	sid := c.next_sid + 1
	random: [16]byte
	crypto.rand_bytes(random[:])
	encoded := hex.encode(random[:])
	defer delete(encoded)
	prefix := c.options.inbox_prefix if c.options.inbox_prefix != "" else "_INBOX"
	inbox_buf: [192]byte
	inbox := fmt.bprintf(inbox_buf[:], "%s.%s", prefix, string(encoded))
	buf: [2 * MAX_CONTROL]byte
	sub := fmt.bprintf(buf[:], "SUB %s %d\r\n", inbox, sid)
	pub := fmt.bprintf(buf[len(sub):], "PUB %s %s %d\r\n", subject, inbox, len(payload))
	if len(pub) > MAX_CONTROL { return 0, .Invalid_Argument }
	// Queue SUB and PUB together. Neither can escape on a start error.
	if err := enqueue(c, string(buf[:len(sub) + len(pub)]), payload, "\r\n", limit = MAX_PENDING - REPLY_UNSUB_RESERVE); err != .None { return 0, err }
	c.next_sid = sid
	c.reply_streams += 1
	c.statistics.out_messages += 1
	c.statistics.out_bytes += u64(len(payload))
	p := new_clone(Pending_Reply_Stream{connection = c, sid = sid, deadline = deadline, on_message = on_message,
		on_done = on_done, data = data, allocator = context.allocator})
	c.subscriptions[sid] = {handler = on_stream_reply, user_data = p, reply_stream = p}
	p.timer = nbio.timeout_poly(timer_delay(max(time.Nanosecond, time.tick_diff(time.tick_now(), deadline))), p, on_reply_stream_timeout)
	return sid, .None
}

end_reply_stream :: proc(c: ^Connection, sid: Subscription_ID, reason: Error) -> Error {
	if c.reply_streams == 0 { return .Invalid_Argument }
	sub, ok := c.subscriptions[sid]
	if !ok || sub.reply_stream == nil { return .Invalid_Argument }
	finish_reply_stream(sub.reply_stream, reason)
	return .None
}

@(private)
on_stream_reply :: proc(c: ^Connection, msg: Message, data: rawptr) {
	p := (^Pending_Reply_Stream)(data)
	if time.tick_diff(time.tick_now(), p.deadline) <= 0 { finish_reply_stream(p, .Timeout); return }
	p.dispatching = true
	p.on_message(c, msg, p.data)
	p.dispatching = false
	if p.ended { complete_reply_stream(p) }
}

@(private)
on_reply_stream_timeout :: proc(_: ^nbio.Operation, p: ^Pending_Reply_Stream) {
	p.timer = nil
	if remaining := time.tick_diff(time.tick_now(), p.deadline); remaining > 0 {
		p.timer = nbio.timeout_poly(timer_delay(remaining), p, on_reply_stream_timeout)
		return
	}
	finish_reply_stream(p, .Timeout)
}

@(private)
fail_reply_streams :: proc(c: ^Connection, cutoff: Maybe(time.Tick) = nil) {
	// At WS shutdown, fix all outcomes before a callback can close the connection again.
	deferred: [MAX_REPLY_STREAMS]^Pending_Reply_Stream
	count := 0
	for c.reply_streams != 0 {
		for _, sub in c.subscriptions {
			p := sub.reply_stream
			if p == nil { continue }
			if at, ok := cutoff.?; ok {
				detach_reply_stream(p, .Timeout if time.tick_diff(at, p.deadline) <= 0 else .Disconnected)
				if !p.dispatching {
					deferred[count] = p
					count += 1
				}
			} else { finish_reply_stream(p, .Disconnected) }
			break
		}
	}
	for p in deferred[:count] { complete_reply_stream(p) }
}

@(private)
finish_reply_stream :: proc(p: ^Pending_Reply_Stream, reason: Error) {
	detach_reply_stream(p, reason)
	if !p.dispatching { complete_reply_stream(p) }
}

@(private)
detach_reply_stream :: proc(p: ^Pending_Reply_Stream, reason: Error) {
	c, sid := p.connection, p.sid
	if p.timer != nil { nbio.remove(p.timer) }
	remove_subscription(c, sid)
	c.reply_streams -= 1
	p.ended, p.reason = true, reason
	if c.state == .Ready && !ws_stopping(c) && c.drain_phase == .None {
		buf: [32]byte
		err := enqueue(c, fmt.bprintf(buf[:], "UNSUB %d\r\n", sid), limit = cap(c.pending))
		assert(err != .Backpressure) // Released this subscription's reserved bytes.
	}
}

@(private)
complete_reply_stream :: proc(p: ^Pending_Reply_Stream) {
	value := p^
	free(p, value.allocator)
	value.on_done(value.connection, value.reason, value.data)
}
