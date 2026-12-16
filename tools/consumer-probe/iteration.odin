package main

import "../../nats"
import js "../../jetstream"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:time"

barrier :: proc(c: ^nats.Connection) {
	r: Result
	assert(nats.flush(c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^Result)(data).done = true
	}, &r) == .None)
	wait(&r)
}

read_item :: proc(it: ^js.Messages, expected: string, synchronous := false) {
	state := struct { expected: string, done: bool }{expected, false}
	assert(js.messages_next(it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		s := (^struct { expected: string, done: bool })(data)
		check(err)
		assert(msg.subject != "" && string(msg.data) == s.expected && !s.done)
		s.done = true
	}, &state) == .None)
	if synchronous { assert(state.done) }
	assert(nbio.run_until(&state.done) == nil && state.done)
}

wait_prefetch_info :: proc(c: ^nats.Connection, revision, pending: u64) {
	// PONG confirms Core parsed the pull, not that JetStream's consumer
	// goroutine has delivered it. INFO is a snapshot, not a delivery barrier.
	Observation :: struct { r: Result, revision, pending: u64 }
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for {
		s: Observation
		_, err := js.consumer_info(c, "CP_GO", "PREFETCH", proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
			check(err)
			s := (^Observation)(data)
			s.revision, s.pending = info.delivered.stream_seq, info.num_pending
			s.r.done = true
		}, &s, timeout = 250 * time.Millisecond)
		assert(err == .None); wait(&s.r)
		if s.revision == revision && s.pending == pending { return }
		assert(s.revision <= revision && s.pending >= pending && time.tick_diff(time.tick_now(), deadline) > 0,
			fmt.tprintf("prefetch: delivered %d, pending %d; want %d/%d", s.revision, s.pending, revision, pending))
		time.sleep(5 * time.Millisecond)
	}
}

broker_prefetch :: proc(c: ^nats.Connection) {
	r: Result
	_, err := js.consumer_create(c, "CP_GO", {name = "PREFETCH", ack_policy = "none", max_waiting = 1}, consumer, &r)
	assert(err == .None); wait(&r)
	it := js.Messages{connection = c, stream = "CP_GO", consumer = "PREFETCH"}
	assert(js.messages_start(&it, {max_messages = 3, threshold_messages = 2}) == .None)
	wait_prefetch_info(c, 3, 3)
	barrier(c)
	read_item(&it, "a1", true)
	read_item(&it, "b2", true)
	wait_prefetch_info(c, 5, 1)
	barrier(c)
	assert(js.messages_drain(&it) == .None)
	for payload in ([3]string{"c3", "a4", "b5"}) { read_item(&it, payload, true) }
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Cancelled))
		(^Result)(data).done = true
	}, &r) == .None && r.done)
	assert(js.messages_stop(&it) == .None)

	// A partially filled pull holds the only broker waiting slot. Reading
	// below the water mark must not try a second request against that slot.
	it = {connection = c, stream = "CP_GO", consumer = "PREFETCH"}
	assert(js.messages_start(&it, {max_messages = 3, threshold_messages = 3}) == .None)
	read_item(&it, "a6")
	r = {}
	_, err = js.consumer_info(c, "CP_GO", "PREFETCH", proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err)
		assert(info.num_waiting == 1 && info.delivered.stream_seq == 6)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Cancelled))
		(^Result)(data).done = true
	}, &r) == .None)
	assert(js.messages_stop(&it) == .None && r.done)
}

broker_ordered_cursor :: proc(c: ^nats.Connection) {
	Cursor_Test :: struct { r: Result, expected: string, interrupt: bool }
	on_message := proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^Cursor_Test)(data)
		assert(s.r.count == 0 && string(msg.data) == s.expected)
		s.r.count += 1
		if s.interrupt { assert(nats.force_reconnect(c) == .None) }
	}
	on_done := proc(_: ^nats.Connection, res: js.Fetch_Result, data: rawptr) {
		s := (^Cursor_Test)(data)
		check(res.error)
		assert(!s.r.done && res.received == s.r.count && res.end == (.Filled if s.expected != "" else .Exhausted))
		s.r.done = true
	}
	cursor := js.Ordered_Cursor{connection = c, stream = "CP_GO",
		options = {start_sequence = 2, filter_subject = "cp.go.a", max_reset_attempts = 2}}
	s := Cursor_Test{expected = "a4", interrupt = true}
	_, err := js.ordered_cursor_fetch_no_wait(&cursor, 1, on_message, on_done, &s)
	assert(err == .None)
	_, err = js.ordered_cursor_next(&cursor, on_message, on_done, &s)
	assert(err == .Invalid_State)
	wait(&s.r)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.state == .Ready)
	s = {expected = "a6"}
	_, err = js.ordered_cursor_next(&cursor, on_message, on_done, &s)
	assert(err == .None); wait(&s.r)
	s = {}
	_, err = js.ordered_cursor_fetch_no_wait(&cursor, 2, on_message, on_done, &s)
	assert(err == .None); wait(&s.r)
	s = {}
	_, err = js.ordered_cursor_next(&cursor, on_message, proc(_: ^nats.Connection, res: js.Fetch_Result, data: rawptr) {
		assert(res.error == js.Error(nats.Error.Timeout) && res.end == .Failed && res.received == 0)
		(^Cursor_Test)(data).r.done = true
	}, &s, expires = 100 * time.Millisecond)
	assert(err == .None); wait(&s.r)
	cursor.options.start = .Last_Per_Subject
	cursor.options.start_sequence, cursor.revision = 0, nil
	id, unsupported := js.ordered_cursor_fetch_no_wait(&cursor, 1, on_message, on_done, &s)
	assert(id == 0 && unsupported == .Invalid_Argument && cursor.pending == 0)
}

wire :: proc(c: ^nats.Connection) {
	HB :: 80 * time.Millisecond
	Expiry :: time.Second
	Budget :: 2 * time.Second
	fail_message := proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("unexpected delivery") }
	r: Result
	_, err := js.fetch(c, "WIRE", "ONESHOT", 1, fail_message, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
		assert(result.error == js.Error(js.Client_Error.No_Heartbeat) && result.received == 0 && result.end == .Failed)
		(^Result)(data).done = true
	}, &r, timeout = Budget, idle_heartbeat = HB)
	assert(err == .None); wait(&r)
	r = {}
	_, err = js.consume(c, "WIRE", "CONTINUOUS", 2, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert(string(msg.data) == "a")
		(^Result)(data).count += 1
	}, done, &r, expires = Expiry, timeout = Budget, idle_heartbeat = HB, options = {stop_after = 1})
	assert(err == .None); wait(&r); assert(r.count == 1)

	it := js.Messages{connection = c, stream = "WIRE", consumer = "HEARTBEAT"}
	assert(js.messages_start(&it, {max_messages = 1}, expires = Expiry, timeout = Budget, idle_heartbeat = HB) == .None)
	read_item(&it, "a")
	assert(nats.stats(c).reconnects == 0)
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Cancelled))
		(^Result)(data).count += 1
	}, &r) == .None)
	assert(js.messages_stop(&it) == .None && r.count == 1)
	assert(js.messages_stop(&it) == .None && r.count == 1)

	it = {connection = c, stream = "WIRE", consumer = "REPORT_HB"}
	assert(js.messages_start(&it, {max_messages = 1, stop_after = 1, report_missing_heartbeat = true},
		expires = Expiry, timeout = Budget, idle_heartbeat = HB) == .None)
	Observation :: struct { iterator: ^js.Messages, errors: int, done: bool }
	report := Observation{iterator = &it}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		s := (^Observation)(data)
		assert(err == js.Error(js.Client_Error.No_Heartbeat) && msg.subject == "" && s.errors == 0)
		s.errors += 1
		assert(js.messages_next(s.iterator, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
			s := (^Observation)(data)
			assert(err == nil && string(msg.data) == "a" && !s.done)
			s.done = true
		}, s, max_wait = time.Second) == .None)
	}, &report, max_wait = time.Second) == .None)
	assert(nbio.run_until(&report.done) == nil && report.done && report.errors == 1)
	assert(js.messages_stop(&it) == .None)

	it = {connection = c, stream = "WIRE", consumer = "COUNT"}
	assert(js.messages_start(&it, {max_messages = 4, threshold_messages = 2}) == .None)
	barrier(c)
	before := nats.stats(c).out_messages
	read_item(&it, "a", true); read_item(&it, "b", true)
	assert(nats.stats(c).out_messages == before)
	read_item(&it, "c", true)
	assert(nats.stats(c).out_messages == before)
	assert(nats.publish(c, "finish.count", nil) == .None)
	before += 1
	barrier(c)
	assert(nats.stats(c).out_messages == before + 1)
	read_item(&it, "d", true)
	barrier(c)
	assert(js.messages_stop(&it) == .None)

	Size :: len("test$JS.ACK.WIRE.BYTES.1.1.1.1.0a")
	it = {connection = c, stream = "WIRE", consumer = "BYTES"}
	assert(js.messages_start(&it, {max_messages = 4, threshold_messages = 1, max_bytes = 2 * Size, threshold_bytes = Size + 1}) == .None)
	barrier(c)
	before = nats.stats(c).out_messages
	read_item(&it, "a", true)
	assert(nats.stats(c).out_messages == before + 1)
	barrier(c)
	assert(js.messages_drain(&it) == .None)
	read_item(&it, "b", true); read_item(&it, "c", true)
	assert(js.messages_stop(&it) == .None)

	it = {connection = c, stream = "WIRE", consumer = "PIN"}
	assert(js.messages_start(&it, {max_messages = 2, priority = {group = "one", id = "stale", pinned = true}}) == .None)
	read_item(&it, "a")
	assert(js.messages_stop(&it) == .None)
	wire_lifetime(c)
	wire_waiting_limit(c)
	wire_leadership(c)
	wire_recovery(c)
	wire_ordered_leadership(c)
	wire_ordered_bytes(c)
	wire_ordered_messages(c)
	wire_ordered_relative(c)
	wire_ordered_per_subject(c)
	wire_next_wait(c, false)
	wire_next_wait(c, true)
	it = {connection = c, stream = "WIRE", consumer = "STOP_AFTER"}
	assert(js.messages_start(&it, {max_messages = 2, stop_after = -1}) == .Invalid_Argument)
	assert(js.messages_start(&it, {max_messages = 2, stop_after = 3}) == .None)
	barrier(c)
	read_item(&it, "a", true); read_item(&it, "b", true)
	barrier(c)
	read_item(&it, "c", true)
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		assert(msg.subject == "" && err == js.Error(nats.Error.Cancelled))
		(^Result)(data).count += 1
	}, &r) == .None && r.count == 1)
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, _: js.Error, _: rawptr) {
		panic("Next on a finished iterator invoked its callback")
	}) == .Invalid_State)

	r = {}
	_, err = js.ordered_fetch_no_wait(c, "CAP", 1, fail_message, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
		api, ok := result.error.(js.API_Error)
		assert(ok && api.err_code == 10008 && result.received == 0)
		(^Result)(data).done = true
	}, &r, options = {max_reset_attempts = 1}, timeout = Budget)
	assert(err == .None); wait(&r)

	r = {}
	_, err = js.ordered_consume(c, "ORDERED", 2, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		meta, ok := js.message_metadata(msg)
		assert(ok && meta.sequence == 1 && meta.revision == u64(r.count + 1))
		r.count += 1
	}, done, &r, options = {max_reset_attempts = 1, idle_heartbeat = HB, stop_after = 2}, expires = Expiry, timeout = Budget)
	assert(err == .None); wait(&r); assert(r.count == 2)

	it = {connection = c, stream = "WIRE", consumer = "RECONNECT"}
	assert(js.messages_start(&it, {max_messages = 2}) == .None)
	unknown := js.Messages{connection = c, stream = "OP_CREATE_LOST"}
	assert(js.ordered_messages_start(&unknown, {start = .New}) == .None)
	per_subject := js.Messages{connection = c, stream = "OP_LPS_LOST"}
	assert(js.ordered_messages_start(&per_subject, {start = .Last_Per_Subject}) == .None)
	barrier(c)
	assert(nats.force_reconnect(c) == .None)
	ordered_terminal(&unknown, nats.Error.Disconnected) // The peer never confirmed this CREATE.
	ordered_terminal(&per_subject, nats.Error.Disconnected)
	read_item(&it, "a", true) // Old socket's queued delivery survives.
	read_item(&it, "b") // Next waits through reconnect.
	assert(nats.stats(c).reconnects == 1)
	assert(js.messages_stop(&it) == .None)

	closed_it := js.Messages{connection = c, stream = "WIRE", consumer = "CLOSED"}
	assert(js.messages_start(&closed_it, {max_messages = 1}) == .None)
	ordered_it := js.Messages{connection = c, stream = "OP_CLOSE"}
	assert(js.ordered_messages_start(&ordered_it, options = {max_messages = 1}) == .None)
	it = {connection = c, stream = "WIRE", consumer = "CLOSE"}
	assert(js.messages_start(&it, {max_messages = 1}) == .None)
	barrier(c)
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Disconnected))
		(^Result)(data).count += 1
	}, &r) == .None)
	assert(js.messages_next(&ordered_it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Disconnected))
		(^Result)(data).count += 1
	}, &r) == .None)
	barrier(c) // Ensure close hits an active ordered pull, not just CREATE.
	nats.close(c)
	assert(nbio.run() == nil && r.count == 2 && ordered_it.closed && c.state == .Closed)
	r = {}
	assert(js.messages_next(&closed_it, proc(c: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(c.state == .Closed && err == js.Error(nats.Error.Disconnected))
		free(c)
		(^Result)(data).done = true
	}, &r) == .None && r.done)
}

wire_lifetime :: proc(c: ^nats.Connection) {
	Stop_Test :: struct { it: ^js.Messages, r: Result }
	s := Stop_Test{it = new_clone(js.Messages{connection = c, stream = "WIRE", consumer = "STOP"})}
	assert(js.messages_start(s.it, {max_messages = 2}) == .None)
	assert(js.messages_next(s.it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		s := (^Stop_Test)(data)
		check(err)
		assert(string(msg.data) == "a")
		assert(js.messages_next(s.it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
			s := (^Stop_Test)(data)
			assert(err == js.Error(nats.Error.Cancelled) && s.it == nil && !s.r.done)
			s.r.done = true
		}, s) == .None)
		assert(js.messages_stop(s.it) == .None && s.it.state == nil && s.it.closed)
		free(s.it)
		s.it = nil
	}, &s) == .None)
	wait(&s.r)

	Terminal_Test :: struct { tracker: mem.Tracking_Allocator, it: ^js.Messages, r: Result }
	t: Terminal_Test
	mem.tracking_allocator_init(&t.tracker, context.allocator)
	t.it = new_clone(js.Messages{connection = c, stream = "WIRE", consumer = "TERMINAL"})
	{
		context.allocator = mem.tracking_allocator(&t.tracker)
		assert(js.messages_start(t.it, {max_messages = 1}) == .None)
	}
	assert(js.messages_next(t.it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		t := (^Terminal_Test)(data)
		assert(t.it.state == nil && t.it.closed && len(t.tracker.allocation_map) == 0)
		free(t.it)
		mem.tracking_allocator_destroy(&t.tracker)
		status, ok := err.(js.Status)
		assert(ok && status.code == 409 && status.description == "Scripted terminal status")
		t.r.done = true
	}, &t) == .None)
	wait(&t.r)
}

wire_waiting_limit :: proc(c: ^nats.Connection) {
	it := js.Messages{connection = c, stream = "WIRE", consumer = "RESTART"}
	assert(js.messages_start(&it, {max_messages = 2}) == .None)
	r: Result
	Restart :: struct { it: ^js.Messages, r: ^Result }
	s := Restart{&it, &r}
	assert(js.messages_next(&it, proc(c: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		s := (^Restart)(data)
		check(err)
		assert(string(msg.data) == "a")
		assert(js.messages_stop(s.it) == .None)
		s.it^ = {connection = c, stream = "WIRE", consumer = "RESTART"}
		assert(js.messages_start(s.it, {max_messages = 2}) == .None)
		assert(js.messages_next(s.it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
			check(err)
			assert(string(msg.data) == "b")
			(^Result)(data).done = true
		}, s.r) == .None)
	}, &s) == .None)
	wait(&r)
	assert(js.messages_stop(&it) == .None)

	for drain in ([2]bool{false, true}) {
		it = {connection = c, stream = "WIRE", consumer = "WAIT_DRAIN" if drain else "WAIT_STOP"}
		assert(js.messages_start(&it, {max_messages = 1}) == .None)
		r = {}
		assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
			assert(err == js.Error(nats.Error.Cancelled))
			(^Result)(data).done = true
		}, &r) == .None)
		barrier(c) // Peer puts the 409 before PONG, so backoff is armed.
		assert(!r.done)
		assert((js.messages_drain(&it) if drain else js.messages_stop(&it)) == .None && r.done)
	}

	it = {connection = c, stream = "WIRE", consumer = "WAIT_FULL"}
	assert(js.messages_start(&it, {max_messages = 1}, expires = 20 * time.Millisecond, timeout = 100 * time.Millisecond) == .None)
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		status, ok := err.(js.Status)
		assert(ok && status.code == 409 && status.description == "Exceeded MaxWaiting")
		(^Result)(data).done = true
	}, &r) == .None)
	wait(&r)
}

wire_leadership :: proc(c: ^nats.Connection) {
	Consume_Test :: struct { r: Result, id: js.Consume_ID, drain: bool, failure: string }
	for name in ([?]string{"C_LEAD", "C_DRAIN", "C_OTHER", "C_SHUTDOWN", "C_SHUTDOWN_OTHER"}) {
		s := Consume_Test{drain = name == "C_DRAIN"}
		switch name {
		case "C_DRAIN": s.failure = "Leadership Change"
		case "C_OTHER": s.failure = "Leadership Change pending"
		case "C_SHUTDOWN_OTHER": s.failure = "Server Shutdown pending"
		}
		id, err := js.consume(c, "WIRE", name, 2, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			s := (^Consume_Test)(data)
			assert(string(msg.data) == ("a" if s.r.count == 0 else "b"))
			s.r.count += 1
			if s.drain { assert(js.consume_drain(c, s.id) == .None) }
		}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
			s := (^Consume_Test)(data)
			status, ok := err.(js.Status)
			assert(!s.r.done)
			if s.failure == "" { check(err); assert(s.r.count == 2) }
			else { assert(ok && status.code == 409 && status.description == s.failure && s.r.count == 1) }
			s.r.done = true
		}, &s, options = {stop_after = 2})
		assert(err == .None)
		s.id = id
		wait(&s.r)
	}

	r: Result
	_, err := js.fetch(c, "WIRE", "F_LEAD", 2, proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("unexpected delivery")
	}, proc(_: ^nats.Connection, res: js.Fetch_Result, data: rawptr) {
		status, ok := res.error.(js.Status)
		assert(ok && status.code == 409 && status.description == "Leadership Change" && res.end == .Failed && res.received == 0)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)

	for name in ([?]string{"M_LEAD", "M_SHUTDOWN"}) {
		it := js.Messages{connection = c, stream = "WIRE", consumer = name}
		assert(js.messages_start(&it, {max_messages = 2, threshold_messages = 2}) == .None)
		barrier(c) // The partial batch and status arrive before PONG.
		barrier(c) // The replacement pull fills the remaining queue slot.
		assert(js.messages_drain(&it) == .None)
		read_item(&it, "a", true); read_item(&it, "b", true)
		assert(js.messages_stop(&it) == .None)
	}

	it := js.Messages{connection = c, stream = "WIRE", consumer = "M_DRAIN"}
	assert(js.messages_start(&it, {max_messages = 2}) == .None)
	assert(js.messages_next(&it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		check(err)
		assert(string(msg.data) == "a" && js.messages_drain((^js.Messages)(data)) == .None)
	}, &it) == .None)
	barrier(c)
	r = {}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Cancelled))
		(^Result)(data).done = true
	}, &r) == .None && r.done)
}

wire_recovery :: proc(c: ^nats.Connection) {
	Expiry :: 40 * time.Millisecond
	Budget :: 120 * time.Millisecond
	Trial :: struct { r: Result, expected: js.Error, delivery: bool }
	for iterator in ([2]bool{false, true}) {
		for scenario in ([?]string{"READY", "LOST", "STOP", "DRAIN", "FULL", "INITIAL", "TIMEOUT", "RESET"}) {
			name := fmt.tprintf("%s_REC_%s", "M" if iterator else "C", scenario)
			heartbeat := 15 * time.Millisecond if scenario == "READY" else time.Duration(0)
			s := Trial{delivery = scenario == "READY" || scenario == "LOST"}
			switch scenario {
			case "INITIAL", "FULL", "RESET": s.expected = nats.Error.No_Responders
			case "TIMEOUT": s.expected = nats.Error.Timeout
			case "STOP": s.expected = nats.Error.Cancelled
			case "DRAIN": if iterator { s.expected = nats.Error.Cancelled }
			}
			it := js.Messages{connection = c, stream = "WIRE", consumer = name}
			if iterator {
				assert(js.messages_start(&it, {max_messages = 2, stop_after = 1}, Expiry, Budget, heartbeat) == .None)
				assert(js.messages_next(&it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
					s := (^Trial)(data)
					assert(!s.r.done && err == s.expected && (!s.delivery || string(msg.data) == "a"))
					s.r.done = true
				}, &s) == .None)
			} else {
				err: nats.Error
				s.r.id, err = js.consume(c, "WIRE", name, 2, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
					assert(string(msg.data) == "a")
					(^Trial)(data).r.count += 1
				}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
					s := (^Trial)(data)
					assert(!s.r.done && err == s.expected && s.r.count == int(s.delivery))
					s.r.done = true
				}, &s, Expiry, Budget, idle_heartbeat = heartbeat, options = {stop_after = 1})
				assert(err == .None)
			}
			if scenario == "STOP" || scenario == "DRAIN" {
				barrier(c); barrier(c) // First 409, then the replacement's 503.
				assert(!s.r.done)
				drain := scenario == "DRAIN"
				if iterator { assert((js.messages_drain(&it) if drain else js.messages_stop(&it)) == .None) }
				else { assert((js.consume_drain(c, s.r.id) if drain else js.consume_stop(c, s.r.id)) == .None) }
				assert(s.r.done)
			} else { wait(&s.r) }
			if iterator { assert(js.messages_stop(&it) == .None) }
		}
	}
}

wire_ordered_leadership :: proc(c: ^nats.Connection) {
	Ordered_Test :: struct { r: Result, id: js.Ordered_ID, drain: bool, failure: string, revisions: [2]u64 }
	for name in ([9]string{"O_LEAD", "O_DRAIN", "O_OTHER", "O_LAST", "O_NEW", "O_LPS", "O_LPS_RESET", "O_LPS_DELETED", "O_LPS_EARLY"}) {
		per_subject := name[:5] == "O_LPS"
		start: js.Ordered_Start = .Last_Per_Subject if per_subject else .By_Start_Sequence
		s := Ordered_Test{drain = name == "O_DRAIN", revisions = {1, 3} if per_subject else {4, 7}}
		switch name {
		case "O_LAST": start, s.revisions = .Last, {5, 6}
		case "O_NEW": start, s.revisions = .New, {5, 6}
		case "O_OTHER": s.failure = "Leadership Change pending"
		case "O_DRAIN", "O_LPS_RESET": s.failure = "Leadership Change"
		case "O_LPS_DELETED": s.failure = "Consumer Deleted"
		}
		on_message := proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			s := (^Ordered_Test)(data)
			meta, ok := js.message_metadata(msg)
			assert(s.r.count < 2 && ok && meta.revision == s.revisions[s.r.count])
			assert(string(msg.data) == ("a" if s.r.count == 0 else "b"))
			s.r.count += 1
			if s.drain { assert(js.ordered_drain(c, s.id) == .None) }
		}
		on_done := proc(_: ^nats.Connection, res: js.Fetch_Result, data: rawptr) {
			s := (^Ordered_Test)(data)
			assert(!s.r.done && res.received == s.r.count)
			if s.failure == "" { check(res.error); assert(res.end == .Filled && res.received == 2) }
			else {
				status, ok := res.error.(js.Status)
				assert(ok && status.code == 409 && status.description == s.failure && res.end == .Failed && res.received == 1)
			}
			s.r.done = true
		}
		id: js.Ordered_ID
		err: nats.Error
		cursor := js.Ordered_Cursor{connection = c, stream = name}
		if name == "O_LEAD" {
			id, err = js.ordered_cursor_fetch(&cursor, 2, on_message, on_done, &s)
		} else {
			id, err = js.ordered_fetch(c, name, 2, on_message, on_done, &s, options = {start = start})
		}
		assert(err == .None)
		s.id = id
		wait(&s.r)
		if name == "O_LEAD" { assert(cursor.revision == 7 && cursor.pending == 0) }
	}
	assert(nats.stats(c).reconnects == 0)
}
