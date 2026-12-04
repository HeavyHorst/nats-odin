package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:os"
import "core:strings"
import "core:time"

Pub_Result :: struct { done: bool, err: js.Error, seq: u64 }
pub_result :: proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
	r := (^Pub_Result)(data)
	assert(!r.done)
	r^ = {true, err, ack.sequence}
}
unexpected :: proc(_: ^nats.Connection, _: js.Pub_Ack, _: js.Error, _: rawptr) { panic("unexpected publish callback") }
barrier :: proc(c: ^nats.Connection) {
	done := false
	assert(nats.flush(c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^bool)(data)^ = true
	}, &done) == .None)
	assert(nbio.run_until(&done) == nil && done)
}

create_stream :: proc(c: ^nats.Connection, name, subject: string) {
	done := false
	_, err := js.stream_create(c, {name = name, subjects = {subject}, storage = .Memory},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil, fmt.tprintf("create: %v", err))
			(^bool)(data)^ = true
		}, &done)
	assert(err == .None && nbio.run_until(&done) == nil && done)
}

test_wildcard_cas :: proc(c: ^nats.Connection) {
	create_stream(c, "PUBLISH_CAS", "publisher.cas.>")
	Target :: "publisher.cas.command"
	Sequence_Header :: "nats-expected-last-subject-sequence"
	Filter_Header :: "nats-expected-last-subject-sequence-subject"
	for invalid in ([4]js.Publish_Conditions{
		{last_subject = "publisher.cas.*"},
		{last_subject = "publisher.cas.>.event", last_subject_sequence = u64(0)},
		{last_subject = "publisher.cas.ev*", last_subject_sequence = u64(0)},
		{last_subject = "publisher.cas..*", last_subject_sequence = u64(0)},
	}) {
		id, err := js.publish(c, Target, nil, unexpected, conditions = invalid)
		assert(id == 0 && err == .Invalid_Argument)
	}
	// A typed sequence owns both headers, even without an explicit filter.
	id, err := js.publish(c, Target, nil, unexpected, headers = {{Filter_Header, "publisher.cas.*"}},
		conditions = {last_subject_sequence = u64(0)})
	assert(id == 0 && err == .Invalid_Argument)

	publish_wait := proc(c: ^nats.Connection, subject: string, conditions: js.Publish_Conditions = {},
		headers: []nats.Header = nil) -> Pub_Result {
		r: Pub_Result
		_, err := js.publish(c, subject, nil, pub_result, &r, headers = headers, conditions = conditions)
		assert(err == .None, fmt.tprintf("publish %s with filter %q: %v", subject, conditions.last_subject, err))
		assert(nbio.run_until(&r.done) == nil && r.done)
		return r
	}
	// The raw form proves the broker accepts the very same wildcard headers.
	raw := publish_wait(c, Target, headers = {{"Nats-Expected-Last-Subject-Sequence", "0"},
		{"Nats-Expected-Last-Subject-Sequence-Subject", "publisher.cas.single.*"}})
	assert(raw.err == nil && raw.seq == 1)
	group, group_err := js.publish_group_open(c, 1)
	assert(group_err == .None)
	defer assert(js.publish_group_cleanup(&group) == .None)
	for row in ([2]struct { filter, first, unrelated, matching: string }{
		{"publisher.cas.single.*", "publisher.cas.single.first", "publisher.cas.single.deep.noise", "publisher.cas.single.next"},
		{"publisher.cas.multi.>", "publisher.cas.multi.first", "publisher.cas.other.noise", "publisher.cas.multi.deep.next"},
	}) {
		first := publish_wait(c, row.first)
		unrelated := publish_wait(c, row.unrelated)
		assert(first.err == nil && unrelated.err == nil && unrelated.seq == first.seq + 1)
		conditions := js.Publish_Conditions{last_subject = row.filter, last_subject_sequence = first.seq}

		before := c.statistics.out_messages
		for header in ([2]nats.Header{{Sequence_Header, "0"}, {Filter_Header, row.first}}) {
			id, err := js.publish(c, Target, nil, unexpected, headers = {header}, conditions = conditions)
			assert(id == 0 && err == .Invalid_Argument && c.statistics.out_messages == before)
		}
		// The CAS target is outside the filter, and the unrelated message is
		// newer than the last match in the same stream.
		accepted := publish_wait(c, Target, conditions)
		assert(accepted.err == nil && accepted.seq == unrelated.seq + 1)
		matching := publish_wait(c, row.matching)
		assert(matching.err == nil && matching.seq == accepted.seq + 1)
		stale := publish_wait(c, Target, conditions)
		api, ok := stale.err.(js.API_Error)
		assert(ok && api.err_code == 10071, fmt.tprintf("stale CAS with filter %q: %v", row.filter, stale.err))

		// The updated sequence succeeds, and the rejected publish didn't write.
		conditions.last_subject_sequence = matching.seq
		r: Pub_Result
		_, err := js.publish_group_send(&group, Target, nil, pub_result, &r, conditions = conditions)
		assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
		assert(r.err == nil && r.seq == matching.seq + 1 && js.publish_group_pending(&group) == 0)
		fmt.printf("CAS %s: match=%d unrelated=%d accepted=%d new_match=%d stale_error=%d recovered=%d\n",
			row.filter, first.seq, unrelated.seq, accepted.seq, matching.seq, api.err_code, r.seq)
	}
}

test_retries :: proc(c: ^nats.Connection) {
	r: Pub_Result
	before := c.statistics.out_messages
	id, err := js.publish(c, "publisher.missing", nil, pub_result, &r, retry = {2, 15 * time.Millisecond})
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == js.Error(js.Client_Error.No_Stream_Response) && c.statistics.out_messages == before + 3)
	assert(nats.cancel_request(c, id) == .Invalid_Argument)

	r = {}; before = c.statistics.out_messages
	_, err = js.publish(c, "publisher.missing", nil, pub_result, &r, retry = {})
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == js.Error(js.Client_Error.No_Stream_Response) && c.statistics.out_messages == before + 1)
	for retry in ([2]js.Publish_Retry{{-1, time.Second}, {1, 0}}) {
		id, err = js.publish(c, "publisher.missing", nil, unexpected, retry = retry)
		assert(id == 0 && err == .Invalid_Argument)
	}

	// A deadline earlier than the next retry wins without a retransmission.
	r = {}; before = c.statistics.out_messages
	_, err = js.publish(c, "publisher.missing", nil, pub_result, &r, timeout = 60 * time.Millisecond)
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == js.Error(nats.Error.Timeout) && c.statistics.out_messages == before + 1)

	// The first attempt sees no interest; install a responder during the wait.
	// Mutating all borrowed inputs after submission must not change the retry.
	r = {}
	Subject :: "publisher.retry_safe"
	subject: [len(Subject)]byte
	copy(subject[:], Subject)
	body := [2]byte{1, 2}
	value := [2]byte{'o', 'k'}
	_, err = js.publish(c, string(subject[:]), body[:], pub_result, &r,
		headers = {{"X-Test", string(value[:])}}, msg_id = "dedupe", expected_stream = "ACKED",
		conditions = {last_sequence = u64(12)})
	assert(err == .None)
	subject[0], body[0], value[0] = 'x', 0, 'x'
	barrier(c)
	assert(!r.done)
	_, sub_err := nats.subscribe(c, Subject, proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		assert(len(msg.data) == 2 && msg.data[0] == 1 && msg.data[1] == 2)
		for pair in ([4]nats.Header{{"X-Test", "ok"}, {"Nats-Msg-Id", "dedupe"},
			{"Nats-Expected-Stream", "ACKED"}, {"Nats-Expected-Last-Sequence", "12"}}) {
			value, found := nats.header_value(msg, pair.name)
			assert(found && value == pair.value)
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"stream":"ACKED","seq":13}`)) == .None)
	})
	assert(sub_err == .None && nbio.run_until(&r.done) == nil && r.done && r.err == nil && r.seq == 13)

	// An active responder that never answers could have accepted the publish.
	seen: int
	silent_sid, silent_err := nats.subscribe(c, "publisher.silent", proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
		(^int)(data)^ += 1
	}, &seen)
	assert(silent_err == .None)
	defer assert(nats.unsubscribe(c, silent_sid) == .None)
	r = {}
	_, err = js.publish(c, "publisher.silent", nil, pub_result, &r, timeout = 100 * time.Millisecond, retry = {2, 10 * time.Millisecond})
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == js.Error(nats.Error.Timeout) && seen == 1)

	_, sub_err = nats.subscribe(c, "publisher.api_error", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"error":{"code":503,"err_code":10008}}`)) == .None)
	})
	assert(sub_err == .None)
	r = {}; before = c.statistics.out_messages
	_, err = js.publish(c, "publisher.api_error", nil, pub_result, &r)
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	api, ok := r.err.(js.API_Error)
	assert(ok && api.code == 503 && api.err_code == 10008 && c.statistics.out_messages == before + 2) // Request and reply.

	// Public cancel_request continues to work with the first ID during backoff.
	r = {}; before = c.statistics.out_messages
	id, err = js.publish(c, "publisher.missing", nil, pub_result, &r)
	assert(err == .None)
	barrier(c)
	assert(!r.done && nats.cancel_request(c, id) == .None && r.done && r.err == js.Error(nats.Error.Cancelled))
	assert(c.statistics.out_messages == before + 1)
}

test_retry_budget :: proc(c: ^nats.Connection) {
	Subject :: "publisher.budget"
	seen := 0
	sid, err := nats.subscribe(c, Subject, proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
		(^int)(data)^ += 1 // Withhold ACKs after reading all the bytes.
	}, &seen)
	assert(err == .None)
	defer assert(nats.unsubscribe(c, sid) == .None)
	payload := make([]byte, 768 * 1024)
	defer delete(payload)
	ids: [3]nats.Request_ID
	results: [3]Pub_Result
	for i in 0..<2 {
		ids[i], err = js.publish(c, Subject, payload, pub_result, &results[i])
		assert(err == .None)
		barrier(c) // Empty the output queue without releasing the retry copy.
		assert(seen == i + 1 && !results[i].done)
	}
	before := c.statistics.out_messages
	for options in ([2]struct { body: []byte, headers: []nats.Header }{
		{payload, nil}, {payload[:511 * 1024], {{"X-Retained", strings.repeat("x", 4096, context.temp_allocator)}}},
	}) {
		id, err := js.publish(c, Subject, options.body, unexpected, headers = options.headers)
		assert(id == 0 && err == .Backpressure && c.statistics.out_messages == before)
	}
	barrier(c)
	assert(seen == 2)

	// Cancelling an accepted request makes its bytes reusable. A send that
	// fails header validation after reserving bytes must not use up the space.
	assert(nats.cancel_request(c, ids[0]) == .None && results[0].done && results[0].err == js.Error(nats.Error.Cancelled))
	id, bad_err := js.publish(c, Subject, payload, unexpected, headers = {{"bad header", "value"}})
	assert(id == 0 && bad_err == .Invalid_Argument)
	ids[2], err = js.publish(c, Subject, payload, pub_result, &results[2])
	assert(err == .None)
	barrier(c)
	assert(seen == 3 && !results[1].done && !results[2].done)
	for i in 1..<len(ids) {
		assert(nats.cancel_request(c, ids[i]) == .None && results[i].done && results[i].err == js.Error(nats.Error.Cancelled))
	}
}

test_group :: proc(c: ^nats.Connection) {
	State :: struct { group: js.Publish_Group, cleaned: int, finished, idle: bool, ack: Pub_Result }
	s: State
	err: nats.Error
	s.group, err = js.publish_group_open(c, 2)
	assert(err == .None)
	result := proc(c: ^nats.Connection, _: js.Pub_Ack, err: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(err == js.Error(js.Client_Error.Publisher_Closed))
		s.cleaned += 1
		assert(js.publish_group_pending(&s.group) == 2 - s.cleaned)
		assert(js.publish_group_cleanup(&s.group) == .None) // Reentrant cleanup is a no-op.
		_, send_err := js.publish_group_send(&s.group, "publisher.record.a", nil, unexpected)
		assert(send_err == .Invalid_State)
	}
	late_reply: string
	defer delete(late_reply)
	sid, sub_err := nats.subscribe(c, "publisher.held", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		reply := (^string)(data)
		if reply^ == "" { reply^ = strings.clone(msg.reply) }
	}, &late_reply)
	assert(sub_err == .None)
	defer assert(nats.unsubscribe(c, sid) == .None)
	for subject in ([2]string{"publisher.held", "publisher.missing"}) {
		_, err = js.publish_group_send(&s.group, subject, nil, result, &s)
		assert(err == .None)
	}
	barrier(c)
	assert(s.cleaned == 0 && js.publish_group_pending(&s.group) == 2)
	core_done := false
	core_id, core_err := nats.request(c, "publisher.held", nil, proc(_: ^nats.Connection, _: nats.Message, err: nats.Error, data: rawptr) {
		assert(err == .Cancelled)
		(^bool)(data)^ = true
	}, &core_done)
	assert(core_err == .None)
	assert(js.publish_group_cleanup(&s.group) == .None && s.cleaned == 2 && js.publish_group_pending(&s.group) == 0)
	assert(!core_done && nats.cancel_request(c, core_id) == .None && core_done)
	assert(late_reply != "" && nats.publish(c, late_reply, transmute([]byte)string(`{"stream":"A_PUBLISH","seq":90}`)) == .None)
	barrier(c)
	assert(s.cleaned == 2)
	_, err = js.publish_group_send(&s.group, "publisher.record.a", nil, pub_result, &s.ack)
	assert(err == .None)
	assert(js.publish_group_when_idle(&s.group, proc(_: ^nats.Connection, data: rawptr) {
		s := (^State)(data)
		assert(!s.idle && s.ack.done && s.ack.err == nil && s.ack.seq == 1 && js.publish_group_pending(&s.group) == 0)
		s.idle = true
	}, &s) == .None)
	assert(!s.idle && nbio.run_until(&s.idle) == nil && s.idle)

	s.cleaned = 1
	_, err = js.publish_group_send(&s.group, "publisher.held", nil, result, &s)
	assert(err == .None)
	assert(js.publish_group_finish(&s.group, proc(_: ^nats.Connection, data: rawptr) {
		s := (^State)(data)
		assert(!s.finished && s.cleaned == 2 && js.publish_group_pending(&s.group) == 0)
		s.finished = true
	}, &s) == .None)
	assert(!s.finished && js.publish_group_cleanup(&s.group) == .None && s.finished)
	assert(js.publish_group_cleanup(&s.group) == .None)
}

test_group_writable :: proc(c: ^nats.Connection) {
	Held :: "publisher.writable"
	Target :: "publisher.writable.target"
	create_stream(c, "PUBLISH_WRITABLE", Target)
	State :: struct {
		group: js.Publish_Group,
		reply: string,
		seen, notices: int,
		body: [1]byte,
		first, retry, lost: Pub_Result,
		timed_out: bool,
	}
	s := State{body = {42}}
	defer delete(s.reply)
	sid, err := nats.subscribe(c, Held, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.seen += 1
		delete(s.reply)
		s.reply = strings.clone(msg.reply)
	}, &s)
	assert(err == .None)
	defer assert(nats.unsubscribe(c, sid) == .None)
	s.group, err = js.publish_group_open(c, 1)
	assert(err == .None)
	_, err = js.publish_group_send(&s.group, Held, nil, pub_result, &s.first)
	assert(err == .None)
	barrier(c)
	assert(s.seen == 1 && !s.first.done)
	before := nats.stats(c).out_messages
	id, full := js.publish_group_send(&s.group, Target, s.body[:], unexpected)
	assert(id == 0 && full == .Backpressure && nats.stats(c).out_messages == before)
	assert(js.publish_group_when_writable(&s.group, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		s := (^State)(data)
		assert(err == .None && s.notices == 0 && s.first.done && s.first.err == nil && s.first.seq == 90)
		assert(js.publish_group_pending(&s.group) == 0)
		s.notices += 1
		_, send_err := js.publish_group_send(&s.group, Target, s.body[:], pub_result, &s.retry)
		assert(send_err == .None)
	}, &s, stall_wait = time.Second) == .None)
	barrier(c)
	assert(s.seen == 1 && s.notices == 0 && nats.stats(c).out_messages == before)
	assert(nats.publish(c, s.reply, transmute([]byte)string(`{"stream":"HELD","seq":90}`)) == .None)
	assert(nbio.run_until(&s.retry.done) == nil)
	assert(s.notices == 1 && s.retry.err == nil && s.retry.seq == 1 && nats.stats(c).out_messages == before + 2)

	_, err = js.publish_group_send(&s.group, Held, nil, pub_result, &s.lost)
	assert(err == .None)
	barrier(c)
	before = nats.stats(c).out_messages
	assert(js.publish_group_when_writable(&s.group, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		s := (^State)(data)
		assert(err == .Timeout && !s.timed_out && !s.lost.done && js.publish_group_pending(&s.group) == 1)
		s.timed_out = true
	}, &s, stall_wait = 20 * time.Millisecond) == .None)
	assert(nbio.run_until(&s.timed_out) == nil && nats.stats(c).out_messages == before)
	assert(s.seen == 2 && !s.lost.done)

	assert(js.publish_group_when_writable(&s.group, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		s := (^State)(data)
		assert(err == .Disconnected && s.notices == 1 && s.lost.done && s.lost.err == js.Error(nats.Error.Disconnected))
		s.notices += 1
	}, &s, stall_wait = time.Second) == .None)
	assert(nats.force_reconnect(c) == .None && s.notices == 2)
	await_ready := time.tick_add(time.tick_now(), 3 * time.Second)
	for c.state != .Ready {
		assert(c.state != .Closed && time.tick_diff(time.tick_now(), await_ready) > 0)
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(js.publish_group_when_writable(&s.group, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		s := (^State)(data)
		assert(err == .None && s.notices == 2)
		s.notices += 1
	}, &s) == .None && s.notices == 3)
}

test_lookup :: proc(c: ^nats.Connection) {
	Result :: struct { done: bool, want: string }
	result := proc(_: ^nats.Connection, name: string, err: js.Error, data: rawptr) {
		r := (^Result)(data)
		assert(name == r.want && !r.done, fmt.tprintf("lookup %q: got %q, %v", r.want, name, err))
		if r.want == "" {
			api, ok := err.(js.API_Error)
			assert(ok && api.code == 404 && api.err_code == 10059, fmt.tprintf("missing lookup: %v", err))
		} else { assert(err == nil) }
		r.done = true
	}
	create_stream(c, "A_PUBLISH", "publisher.record.a")
	create_stream(c, "B_PUBLISH", "publisher.record.b")
	for row in ([3]struct { subject, name: string }{{"publisher.record.b", "B_PUBLISH"},
		{"publisher.record.*", "A_PUBLISH"}, {"publisher.missing", ""}}) {
		r := Result{want = row.name}
		_, err := js.stream_name_by_subject(c, row.subject, result, &r)
		assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	}
	for invalid in ([3]string{"", "a..b", ">.x"}) {
		id, err := js.stream_name_by_subject(c, invalid, result)
		assert(id == 0 && err == .Invalid_Argument)
	}
	route, route_err := js.route_prefix("publisher.custom")
	assert(route_err == .None)
	_, sub_err := nats.subscribe(c, "publisher.custom.STREAM.NAMES", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		assert(strings.contains(string(msg.data), `"publisher.lookup"`))
		assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"total":2,"offset":0,"limit":1024,"streams":["Z_FIRST","A_SECOND"]}`)) == .None)
	})
	assert(sub_err == .None)
	r := Result{want = "Z_FIRST"}
	_, err := js.stream_name_by_subject(c, "publisher.lookup", result, &r, route = route)
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
}

main :: proc() {
	assert(len(os.args) == 2, "usage: publish-probe nats://127.0.0.1:7230 (fresh JetStream server)")
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&tracker)
	defer assert(len(tracker.allocation_map) == 0, fmt.tprintf("leaked allocations: %v", tracker.allocation_map))
	context.allocator = mem.tracking_allocator(&tracker)
	c: nats.Connection
	reconnect := nats.Reconnect_Options{max_attempts = 3, wait = 10 * time.Millisecond}
	assert(nats.connect_urls(&c, {os.args[1]}, reconnect = reconnect) == .None)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.state == .Ready)
	test_lookup(&c)
	test_wildcard_cas(&c)
	test_retries(&c)
	test_retry_budget(&c)
	test_group(&c)
	test_group_writable(&c)
	// Closing the connection during backoff reports the ordinary disconnect
	// synchronously, with no timer or copy surviving the connection.
	r: Pub_Result
	_, err := js.publish(&c, "publisher.missing", nil, pub_result, &r)
	assert(err == .None)
	barrier(&c)
	assert(!r.done)
	nats.close(&c)
	assert(r.done && r.err == js.Error(nats.Error.Disconnected) && nbio.run() == nil && c.state == .Closed)
	fmt.println("JetStream publisher probe passed")
}
