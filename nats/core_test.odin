package nats

import "core:mem"
import "core:nbio"
import "core:testing"
import "core:time"

@(test)
test_connection_limits_rejected_before_dial :: proc(t: ^testing.T) {
	c: Connection
	for options in ([?]Client_Options{
		{max_in_payload = -1}, {max_in_payload = 64 * 1024 * 1024 + 1},
		{max_pending = 2 * 1024 * 1024 - 1}, {max_pending = 128 * 1024 * 1024 + 1},
	}) {
		testing.expect_value(t, connect(&c, {}, client = options), .Invalid_Argument)
	}
	// The reconnect buffer must leave space for subscription replay.
	reconnect := Reconnect_Options{max_attempts = 1, wait = time.Second, buffer_bytes = 3 * 1024 * 1024}
	testing.expect_value(t, connect(&c, {}, reconnect = reconnect, client = {max_pending = 4 * 1024 * 1024}), .Invalid_Argument)
	testing.expect_value(t, c.state, .Idle)
}

@(test)
test_rtt_ping_order_and_timeout :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	// Hold writes in the pending buffer and supply PONGs in a controlled order.
	c := Connection{state = .Ready, sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	Result :: struct { calls: int, duration: time.Duration, err: Error }
	handler: RTT_Handler = proc(_: ^Connection, duration: time.Duration, err: Error, data: rawptr) {
		r := (^Result)(data)
		r.calls += 1
		r.duration, r.err = duration, err
	}
	rejected, timed_out, measured: Result
	testing.expect_value(t, rtt(&c, nil), .Invalid_Argument)
	testing.expect_value(t, rtt(&c, handler, &rejected, timeout = 0), .Invalid_Argument)
	testing.expect_value(t, rtt_until(&c, handler, time.tick_now(), &rejected), .Timeout)
	testing.expect(t, rejected.calls == 0 && c.ping_sent == 0)
	assert(rtt(&c, handler, &timed_out, 10 * time.Millisecond) == .None)
	assert(nbio.run() == nil)
	testing.expect(t, timed_out == Result{1, 0, .Timeout} && c.flush_count == 1 && c.state == .Ready)

	// A late PONG and a heartbeat PONG must not satisfy a later RTT probe.
	c.ping_sent += 1
	c.heartbeat_ping, c.heartbeat_pending = c.ping_sent, true
	assert(rtt_until(&c, handler, time.tick_add(time.tick_now(), time.Second), &measured) == .None)
	receive_pong(&c)
	testing.expect(t, timed_out.calls == 1 && measured.calls == 0 && c.heartbeat_pending)
	receive_pong(&c)
	testing.expect(t, measured.calls == 0 && !c.heartbeat_pending)
	receive_pong(&c)
	testing.expect(t, measured.calls == 1 && measured.duration > 0 && measured.err == .None)

	// Ordinary flushes and RTT share the finite queue; rejection never calls back.
	flushed, interrupted: int
	assert(flush(&c, proc(_: ^Connection, err: Error, data: rawptr) {
		assert(err == .Disconnected)
		(^int)(data)^ += 1
	}, &flushed) == .None)
	for _ in 1..<len(c.flushes) {
		assert(rtt(&c, proc(_: ^Connection, duration: time.Duration, err: Error, data: rawptr) {
			assert(duration == 0 && err == .Disconnected)
			(^int)(data)^ += 1
		}, &interrupted) == .None)
	}
	testing.expect_value(t, rtt(&c, handler, &rejected), .Backpressure)
	close(&c)
	testing.expect_value(t, rtt(&c, handler, &rejected), .Invalid_State)
	assert(nbio.run() == nil)
	testing.expect(t, flushed == 1 && interrupted == len(c.flushes)-1 && rejected.calls == 0 && c.flush_count == 0 && nbio.num_waiting() == 0)
}

@(test)
test_set_queue_limits_preserves_pending_and_waiter :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c := Connection{state = .Ready, sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	q: Receive_Queue
	testing.expect_value(t, set_queue_limits(&q, 1, 1), .Invalid_State)
	sid, err := subscribe_queue(&c, &q, "q", message_limit = 3, byte_limit = 100)
	assert(err == .None)
	defer {
		remove_subscription(&c, sid)
		delete(c.subscriptions)
		assert(destroy_receive_queue(&q) == .None)
	}
	Delivery :: struct { calls: int, byte_seen: byte }
	delivery: Delivery
	handler: Queued_Message_Handler = proc(_: ^Connection, msg: Message, err: Error, data: rawptr) {
		assert(err == .None && msg.subject == "q" && msg.reply == "r" && msg.headers == "h" && len(msg.data) == 1)
		d := (^Delivery)(data)
		d.calls += 1
		d.byte_seen = msg.data[0]
	}
	for value in ([3]byte{1, 2, 3}) { queue_message(&c, {"q", "r", {value}, "h"}, &q) }
	assert(next_message(&q, handler, &delivery) == .None)
	queue_message(&c, {"q", "r", {4}, "h"}, &q) // Wrap the ring before growing it.
	assert(set_queue_limits(&q, 5, 100) == .None)
	queue_message(&c, {"q", "r", {5}, "h"}, &q)
	assert(set_queue_limits(&q, 2, 3) == .None) // Below occupancy on both axes.
	for invalid in ([4][2]int{{0, 100}, {4097, 100}, {5, -1}, {5, 16 * 1024 * 1024 + 1}}) {
		testing.expect_value(t, set_queue_limits(&q, invalid[0], invalid[1]), .Invalid_Argument)
	}
	assert(len(q.entries) == 4 && q.message_limit == 2 && q.byte_limit == 3)
	queue_message(&c, {"q", "r", {99}, "h"}, &q)
	messages, bytes, dropped := queue_stats(&q)
	testing.expect(t, messages == 4 && bytes == 16 && dropped == 1)
	for value in ([4]byte{2, 3, 4, 5}) {
		assert(next_message(&q, handler, &delivery) == .None)
		testing.expect_value(t, delivery.byte_seen, value)
	}
	queue_message(&c, {"q", "r", {99}, "h"}, &q) // Byte limit alone rejects it.
	messages, bytes, dropped = queue_stats(&q)
	testing.expect(t, messages == 0 && bytes == 0 && dropped == 2 && delivery.calls == 5)
	assert(next_message(&q, handler, &delivery) == .None)
	assert(set_queue_limits(&q, 2, 3) == .None)
	testing.expect(t, len(q.entries) == 2 && q.waiter != nil)
	queue_message(&c, {"q", "r", {6}, "h"}, &q) // Direct delivery bypasses pending limits.
	testing.expect(t, delivery == Delivery{6, 6} && q.waiter == nil && c.last_error == .Slow_Consumer)
	assert(nbio.run() == nil)
	assert(set_queue_limits(&q, 4096, 16 * 1024 * 1024) == .None)
	remove_subscription(&c, sid)
	testing.expect_value(t, set_queue_limits(&q, 2, 3), .Invalid_State)
}

@(test)
test_receive_queue_keeps_its_allocator :: proc(t: ^testing.T) {
	owner, caller: mem.Tracking_Allocator
	mem.tracking_allocator_init(&owner, context.allocator)
	mem.tracking_allocator_init(&caller, context.allocator)
	defer mem.tracking_allocator_destroy(&owner)
	defer mem.tracking_allocator_destroy(&caller)
	c := Connection{state = .Ready, sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	c.subscriptions = make(type_of(c.subscriptions), 2)
	defer delete(c.subscriptions)
	q: Receive_Queue
	sid: Subscription_ID
	{
		context.allocator = mem.tracking_allocator(&owner)
		err: Error
		sid, err = subscribe_queue(&c, &q, "q", message_limit = 1)
		assert(err == .None)
	}
	seen: byte
	{
		context.allocator = mem.tracking_allocator(&caller)
		queue_message(&c, {subject = "q", data = {42}}, &q)
		assert(set_queue_limits(&q, 2, 100) == .None)
		assert(next_message(&q, proc(_: ^Connection, msg: Message, err: Error, data: rawptr) {
			assert(err == .None && msg.subject == "q" && len(msg.data) == 1)
			(^byte)(data)^ = msg.data[0]
		}, &seen) == .None)
		queue_message(&c, {subject = "q", data = {7}}, &q)
		remove_subscription(&c, sid)
		assert(destroy_receive_queue(&q) == .None)
	}
	testing.expect_value(t, seen, 42)
	testing.expect_value(t, len(owner.allocation_map), 0)
	testing.expect_value(t, len(caller.allocation_map), 0)
}
