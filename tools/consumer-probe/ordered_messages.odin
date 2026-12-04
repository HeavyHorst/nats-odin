package main

import "../../nats"
import js "../../jetstream"
import "core:mem"
import "core:nbio"
import "core:time"

ordered_item :: proc(it: ^js.Messages, payload: string, revision, sequence: u64, synchronous := false) -> [32]byte {
	Observation :: struct { payload: string, revision, sequence: u64, name: [32]byte, r: Result }
	s := Observation{payload = payload, revision = revision, sequence = sequence}
	assert(js.messages_next(it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		check(err)
		s := (^Observation)(data)
		meta, ok := js.message_metadata(msg)
		assert(!s.r.done && string(msg.data) == s.payload && ok && meta.deliveries == 1)
		assert(meta.revision == s.revision && meta.sequence == s.sequence && len(meta.consumer) == len(s.name))
		copy(s.name[:], meta.consumer)
		s.r.done = true
	}, &s) == .None)
	if synchronous { assert(s.r.done) }
	wait(&s.r)
	return s.name
}

broker_ordered_messages :: proc(c: ^nats.Connection) {
	// This is the first operation on the connection, so no other replies can
	// contribute to the CREATE reply + two deliveries below.
	before := nats.stats(c).in_messages
	it := js.Messages{connection = c, stream = "CP_GO"}
	assert(js.ordered_messages_start(&it, options = {max_messages = 2, threshold_messages = 1}) == .None)
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for nats.stats(c).in_messages < before + 3 {
		assert(time.tick_diff(time.tick_now(), deadline) > 0 && nbio.tick(time.Millisecond) == nil)
	}
	assert(nats.stats(c).in_messages == before + 3)
	old := ordered_item(&it, "a1", 1, 1, true)
	r: Result
	_, err := js.consumer_info(c, "CP_GO", string(old[:]), proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err)
		assert(info.config.ephemeral && info.config.ack_policy == "none")
		assert(info.delivered.stream_seq == 2 && info.num_waiting == 0 && info.num_pending == 4)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)
	assert(nats.force_reconnect(c) == .None) // Queue still holds b2; no active pull.
	assert(ordered_item(&it, "b2", 2, 2, true) == old)
	replacement := ordered_item(&it, "c3", 3, 1)
	assert(replacement != old)
	r = {}
	_, err = js.consumer_delete(c, "CP_GO", string(replacement[:]), proc(_: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
		check(err)
		assert(result.success)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)
	assert(ordered_item(&it, "a4", 4, 2, true) == replacement)
	assert(ordered_item(&it, "b5", 5, 1) != replacement)
	assert(js.messages_stop(&it) == .None)
}

wire_ordered_messages :: proc(c: ^nats.Connection) {
	Size :: len("test$JS.ACK.OP_ORDERED.") + 32 + len(".1.2.1.1.0a")
	it := js.Messages{connection = c, stream = "OP_ORDERED"}
	for policy in ([3]js.Ordered_Start{.Last, .New, .Last_Per_Subject}) {
		assert(js.ordered_messages_start(&it, {start = policy}) == .Invalid_Argument && it.state == nil)
	}
	assert(js.ordered_messages_start(&it, {start_sequence = 2, stop_after = 9},
		{max_messages = 3, threshold_messages = 1, max_bytes = 3 * Size, threshold_bytes = 1}) == .None)
	assert(js.ordered_messages_start(&it) == .Invalid_State)
	barrier(c) // CREATE was confirmed; the callback sends the first pull.
	barrier(c) // All three deliveries are queued before Next.
	old := ordered_item(&it, "a", 2, 1, true)
	assert(ordered_item(&it, "b", 3, 2, true) == old)
	assert(ordered_item(&it, "c", 4, 3, true) == old)
	barrier(c) // Same consumer sends d/e and then Consumer Deleted.
	assert(ordered_item(&it, "d", 5, 4, true) == old)
	assert(nats.publish(c, "ordered.unread", nil) == .None)
	barrier(c) // The peer verifies no replacement CREATE while e is unread.
	assert(ordered_item(&it, "e", 6, 5, true) == old)
	assert(ordered_item(&it, "f", 7, 1) != old)
	barrier(c)
	assert(js.messages_next(&it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		check(err)
		assert(string(msg.data) == "g" && js.messages_drain((^js.Messages)(data)) == .None)
	}, &it) == .None)
	ordered_item(&it, "h", 9, 3, true)
	r: Result
	assert(js.messages_next(&it, ordered_cancelled, &r) == .None && r.done && it.closed)

	// A consumer-sequence gap drops the invalid delivery, but not the queued
	// valid one. StopAfter also limits the replacement pull to one message.
	it = {connection = c, stream = "OP_GAP"}
	assert(js.ordered_messages_start(&it, {start = .All, stop_after = 2}, {max_messages = 2}) == .None)
	barrier(c)
	barrier(c)
	old = ordered_item(&it, "a", 12, 1, true)
	assert(ordered_item(&it, "b", 13, 1) != old)
	r = {}
	assert(js.messages_next(&it, ordered_cancelled, &r) == .None && r.done && it.closed)

	// Stop with CREATE still pending: no pull may escape from its late reply.
	it = {connection = c, stream = "OP_ABORT"}
	assert(js.ordered_messages_start(&it) == .None)
	r = {}
	assert(js.messages_next(&it, ordered_cancelled, &r) == .None && !r.done)
	assert(js.messages_next(&it, ordered_cancelled, &r) == .Invalid_State)
	assert(js.messages_stop(&it) == .None && r.done && it.closed)
	barrier(c)

	Ordered_Lifetime :: struct { it: ^js.Messages, tracker: mem.Tracking_Allocator, r: Result }
	s := Ordered_Lifetime{it = new_clone(js.Messages{connection = c, stream = "OP_STOP"})}
	mem.tracking_allocator_init(&s.tracker, context.allocator)
	{
		context.allocator = mem.tracking_allocator(&s.tracker)
		assert(js.ordered_messages_start(s.it, options = {max_messages = 2}) == .None)
	}
	assert(js.messages_next(s.it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		check(err)
		s := (^Ordered_Lifetime)(data)
		assert(string(msg.data) == "a")
		assert(js.messages_next(s.it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
			s := (^Ordered_Lifetime)(data)
			assert(s.it == nil && !s.r.done && err == js.Error(nats.Error.Cancelled))
			assert(len(s.tracker.allocation_map) == 0)
			mem.tracking_allocator_destroy(&s.tracker)
			s.r.done = true
		}, s) == .None)
		assert(js.messages_stop(s.it) == .None && s.it.state == nil && s.it.closed && !s.r.done)
		free(s.it)
		s.it = nil
		assert(string(msg.data) == "a") // The borrowed delivery survives Stop.
	}, &s) == .None)
	wait(&s.r)

	it = {connection = c, stream = "OP_BAD"}
	assert(js.ordered_messages_start(&it) == .None)
	barrier(c) // Terminal CREATE error outlives the RPC response arena.
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		api, ok := err.(js.API_Error)
		assert(ok && api.err_code == 10059 && api.description == "scripted stream not found")
		(^Result)(data).done = true
	}, &r) == .None && r.done && it.closed)
}

ordered_cancelled :: proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
	r := (^Result)(data)
	assert(!r.done && err == js.Error(nats.Error.Cancelled))
	r.done = true
}

wire_ordered_ws :: proc(c: ^nats.Connection) {
	it := js.Messages{connection = c, stream = "OP_WS"}
	assert(js.ordered_messages_start(&it, {max_reset_attempts = 1, stop_after = 2}, {max_messages = 2}) == .None)
	// The broker sends a revision and enters the close handshake before Next.
	for _, active := nats.delivery_session(c); active; _, active = nats.delivery_session(c) {
		assert(nbio.tick(time.Millisecond) == nil)
	}
	assert(c.state == .Ready && nats.stats(c).reconnects == 0)
	old := ordered_item(&it, "x", 1, 1, true)
	assert(ordered_item(&it, "x", 2, 1) != old && nats.stats(c).reconnects == 1)
	r: Result
	assert(js.messages_next(&it, ordered_cancelled, &r) == .None && r.done && it.closed)
	barrier(c) // Let the peer observe DELETE for the replacement as well.
	nats.close(c)
	assert(nbio.run() == nil && c.state == .Closed)
}
