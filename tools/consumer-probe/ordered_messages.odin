package main

import "../../nats"
import js "../../jetstream"
import "core:mem"
import "core:nbio"
import "core:strings"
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

ordered_publish :: proc(c: ^nats.Connection, subject, payload: string, revision: u64) {
	Observation :: struct { r: Result, revision: u64 }
	s := Observation{revision = revision}
	_, err := js.publish(c, subject, transmute([]byte)payload,
		proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
			check(err)
			s := (^Observation)(data)
			assert(ack.sequence == s.revision)
			s.r.done = true
		}, &s)
	assert(err == .None); wait(&s.r)
}

broker_ordered_relative :: proc(c: ^nats.Connection) {
	Stream :: "CP_RELATIVE"
	r: Result
	_, err := js.stream_create(c, {name = Stream, subjects = {"cp.relative.*"}, storage = .Memory},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			check(err)
			(^Result)(data).done = true
		}, &r)
	assert(err == .None); wait(&r)
	ordered_publish(c, "cp.relative.a", "a1", 1)
	ordered_publish(c, "cp.relative.b", "b2", 2)
	ordered_publish(c, "cp.relative.a", "a3", 3)
	ordered_publish(c, "cp.relative.c", "c4", 4)

	it := js.Messages{connection = c, stream = Stream}
	assert(js.ordered_messages_start(&it, {start = .New, filter_subjects = {"cp.relative.a", "cp.relative.b"}, stop_after = 1},
		{max_messages = 1}, expires = 5 * time.Second, timeout = 8 * time.Second) == .None)
	// By observing the server holding the pull we know CREATE was confirmed
	// and nothing matched it yet. Delete before any new data is published.
	name := wait_for_relative_pull(c, Stream, "new", 0)
	r = {}
	_, err = js.consumer_delete(c, Stream, string(name[:]), proc(_: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
		check(err)
		assert(result.success)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)
	replacement := wait_for_relative_pull(c, Stream, "by_start_sequence", 5)
	assert(name != replacement)
	ordered_publish(c, "cp.relative.c", "c5", 5)
	ordered_publish(c, "cp.relative.b", "b6", 6)
	assert(ordered_item(&it, "b6", 6, 1) == replacement)
	ordered_terminal(&it, nats.Error.Cancelled)

	it = {connection = c, stream = Stream}
	assert(js.ordered_messages_start(&it, {start = .Last, filter_subject = "cp.relative.a", stop_after = 1},
		{max_messages = 1}) == .None)
	ordered_item(&it, "a3", 3, 1) // Last matching, not the oldest match or the stream tail.
	ordered_terminal(&it, nats.Error.Cancelled)
}

broker_ordered_per_subject :: proc(c, reset: ^nats.Connection) {
	Stream :: "CP_LPS"
	r: Result
	_, err := js.stream_create(c, {name = Stream, subjects = {"cp.lps.*"}, storage = .Memory},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			check(err)
			(^Result)(data).done = true
		}, &r)
	assert(err == .None); wait(&r)
	ordered_publish(c, "cp.lps.a", "a1", 1)
	ordered_publish(c, "cp.lps.b", "b2", 2)
	ordered_publish(c, "cp.lps.b", "b3", 3)
	ordered_publish(c, "cp.lps.b", "b4", 4)
	ordered_publish(c, "cp.lps.c", "c5", 5)

	it := js.Messages{connection = c, stream = Stream}
	assert(js.ordered_messages_start(&it, {start = .Last_Per_Subject}, {max_messages = 2}) == .None)
	name := ordered_item(&it, "a1", 1, 1)
	assert(ordered_item(&it, "b4", 4, 2) == name)
	assert(ordered_item(&it, "c5", 5, 3) == name)

	creates := 0
	route := js.route_with_client_trace({}, {
		request_sent = proc(subject: string, _: []byte, data: rawptr) {
			if strings.has_prefix(subject, "$JS.API.CONSUMER.CREATE.CP_LPS.") { (^int)(data)^ += 1 }
		}, data = &creates,
	})
	unread := js.Messages{connection = reset, stream = Stream, route = route}
	assert(js.ordered_messages_start(&unread, {start = .Last_Per_Subject}, {max_messages = 2}) == .None)
	// The separate connection has only the CREATE reply and two deliveries.
	// The full queue leaves c5 unfetched and no Next has run on this handle.
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for nats.stats(reset).in_messages < 3 {
		assert(time.tick_diff(time.tick_now(), deadline) > 0 && nbio.tick(time.Millisecond) == nil)
	}
	assert(nats.stats(reset).in_messages == 3 && creates == 1)
	ordered_publish(c, "cp.lps.b", "b6", 6)
	ordered_publish(c, "cp.lps.b", "b7", 7)
	assert(ordered_item(&it, "b6", 6, 4) == name)
	assert(ordered_item(&it, "b7", 7, 5) == name)
	assert(js.messages_stop(&it) == .None)

	assert(nats.force_reconnect(reset) == .None)
	old := ordered_item(&unread, "a1", 1, 1, true)
	assert(old != name && ordered_item(&unread, "b4", 4, 2, true) == old)
	ordered_terminal(&unread, nats.Error.Disconnected)
	deadline = time.tick_add(time.tick_now(), 2 * time.Second)
	for nats.stats(reset).reconnects == 0 {
		assert(time.tick_diff(time.tick_now(), deadline) > 0 && nbio.tick(time.Millisecond) == nil)
	}
	barrier(reset)
	assert(creates == 1)
}

wait_for_relative_pull :: proc(c: ^nats.Connection, stream, policy: string, start: u64) -> [32]byte {
	Observation :: struct { r: Result, policy: string, start: u64, name: [32]byte }
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for {
		s := Observation{policy = policy, start = start}
		_, err := js.consumer_list(c, stream, 0, proc(_: ^nats.Connection, page: js.Consumers_Page, err: js.Error, data: rawptr) {
			check(err)
			s := (^Observation)(data)
			assert(len(page.consumers) <= 1)
			if len(page.consumers) == 1 && page.consumers[0].num_waiting == 1 {
				info := page.consumers[0]
				assert(info.config.deliver_policy == s.policy && info.config.opt_start_seq == s.start)
				assert(info.delivered.consumer_seq == 0 && info.delivered.stream_seq == 4 && len(info.name) == len(s.name))
				copy(s.name[:], info.name)
			}
			s.r.done = true
		}, &s)
		assert(err == .None); wait(&s.r)
		if s.name[0] != 0 { return s.name }
		assert(time.tick_diff(time.tick_now(), deadline) > 0 && nbio.tick(time.Millisecond) == nil)
	}
}

wire_ordered_messages :: proc(c: ^nats.Connection) {
	Size :: len("test$JS.ACK.OP_ORDERED.") + 32 + len(".1.2.1.1.0a")
	it := js.Messages{connection = c, stream = "OP_ORDERED"}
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
	assert(js.ordered_messages_start(&it, {start = .Last}) == .None)
	barrier(c) // Terminal CREATE error outlives the RPC response arena.
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		api, ok := err.(js.API_Error)
		assert(ok && api.err_code == 10059 && api.description == "scripted stream not found")
		(^Result)(data).done = true
	}, &r) == .None && r.done && it.closed)
}

wire_ordered_relative :: proc(c: ^nats.Connection) {
	Case :: struct { stream: string, policy: js.Ordered_Start, payload: string, revision: u64 }
	for tc in ([3]Case{{"OP_LAST", .Last, "a", 5}, {"OP_NEW", .New, "b", 9}, {"OP_ZERO", .New, "a", 1}}) {
		Deletes :: struct { requests, replies: int }
		deletes: Deletes
		route := js.route_with_client_trace({}, {
			request_sent = proc(subject: string, _: []byte, data: rawptr) {
				if strings.has_prefix(subject, "$JS.API.CONSUMER.DELETE.") { (^Deletes)(data).requests += 1 }
			},
			response_received = proc(subject: string, _: []byte, _: string, data: rawptr) {
				if strings.has_prefix(subject, "$JS.API.CONSUMER.DELETE.") { (^Deletes)(data).replies += 1 }
			},
			data = &deletes,
		})
		it := js.Messages{connection = c, stream = tc.stream, route = route}
		assert(js.ordered_messages_start(&it, {start = tc.policy, filter_subjects = {"test.a", "test.b"}, stop_after = 1},
			{max_messages = 1}) == .None)
		// The original consumer is lost before delivering anything. The peer
		// only returns these messages when replacement CREATE uses the saved floor.
		ordered_item(&it, tc.payload, tc.revision, 1)
		ordered_terminal(&it, nats.Error.Cancelled)
		barrier(c) // Process DELETE replies after the terminal callback has returned.
		assert(deletes.requests == 2 && deletes.replies == 0)
	}
	for stream in ([2]string{"OP_NO_FLOOR", "OP_OVERFLOW"}) {
		it := js.Messages{connection = c, stream = stream}
		assert(js.ordered_messages_start(&it, {start = .New}) == .None)
		ordered_terminal(&it, js.Client_Error.Invalid_Response)
	}

	it := js.Messages{connection = c, stream = "OP_CREATE_TIMEOUT"}
	assert(js.ordered_messages_start(&it, {start = .Last}, expires = 100 * time.Millisecond, timeout = 250 * time.Millisecond) == .None)
	ordered_terminal(&it, nats.Error.Timeout)
}

wire_ordered_per_subject :: proc(c: ^nats.Connection) {
	it := js.Messages{connection = c, stream = "OP_LPS_EARLY"}
	assert(js.ordered_messages_start(&it, {start = .Last_Per_Subject}, {max_messages = 3}) == .None)
	ordered_terminal(&it, js.Status{code = 409, description = "Consumer Deleted"})

	it = {connection = c, stream = "OP_LPS_GAP"}
	assert(js.ordered_messages_start(&it, {start = .Last_Per_Subject, filter_subjects = {"test.a", "test.b"}},
		{max_messages = 3}) == .None)
	barrier(c) // CREATE confirms and sends a pull.
	barrier(c) // Two valid items and a gap arrive before the first Next.
	assert(nats.publish(c, "ordered.lps.unread", nil) == .None)
	barrier(c) // The peer checks cleanup before the application reads either item.
	old := ordered_item(&it, "a", 1, 1, true)
	assert(ordered_item(&it, "b", 4, 2, true) == old)
	ordered_terminal(&it, js.Client_Error.Invalid_Response)
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, _: js.Error, _: rawptr) {
		panic("Next on a finished iterator invoked its callback")
	}) == .Invalid_State)

	// Leave the accepted delivery unread until the heartbeat watchdog has
	// ended the pull and submitted cleanup for the original consumer.
	cleanup: Result
	it = {connection = c, stream = "OP_LPS_HEARTBEAT", route = js.route_with_client_trace({}, {
		request_sent = proc(subject: string, _: []byte, data: rawptr) {
			if strings.has_prefix(subject, "$JS.API.CONSUMER.DELETE.OP_LPS_HEARTBEAT.") {
				r := (^Result)(data)
				assert(!r.done)
				r.done = true
			}
		}, data = &cleanup,
	})}
	assert(js.ordered_messages_start(&it, {start = .Last_Per_Subject, idle_heartbeat = 80 * time.Millisecond},
		{max_messages = 3}) == .None)
	wait(&cleanup)
	ordered_item(&it, "a", 1, 1, true)
	ordered_terminal(&it, js.Client_Error.No_Heartbeat)

	it = {connection = c, stream = "OP_LPS_UNAVAILABLE"}
	assert(js.ordered_messages_start(&it, {start = .Last_Per_Subject, filter_subject = "test.*"}) == .None)
	barrier(c) // The API error must be owned after the CREATE callback returns.
	ordered_terminal(&it, js.API_Error{code = 503, err_code = 10008, description = "temporarily unavailable"})

	it = {connection = c, stream = "OP_LPS_TIMEOUT"}
	assert(js.ordered_messages_start(&it, {start = .Last_Per_Subject}, expires = 100 * time.Millisecond,
		timeout = 250 * time.Millisecond) == .None)
	ordered_terminal(&it, nats.Error.Timeout)
}

ordered_terminal :: proc(it: ^js.Messages, expected: js.Error) {
	Observation :: struct { it: ^js.Messages, expected: js.Error, r: Result }
	s := Observation{it = it, expected = expected}
	assert(js.messages_next(it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		s := (^Observation)(data)
		assert(!s.r.done && msg.subject == "" && err == s.expected && s.it.closed && s.it.state == nil)
		s.r.done = true
	}, &s) == .None)
	wait(&s.r)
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
