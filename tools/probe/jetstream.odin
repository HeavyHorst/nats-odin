package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

JS_Stream :: "ODIN"
JS_Consumer :: "DURABLE"
JS_Subject :: "jet.odin"

JS_Result :: struct {
	done: bool,
	err: js.Error,
	api_code: int,
	count, sequence: u64,
	duplicate: bool,
}

js_stream_result :: proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
	r := (^JS_Result)(data)
	if err == nil { assert(info.config.name == JS_Stream && info.config.storage == "file" && info.config.subjects[0] == JS_Subject) }
	r.count = info.state.messages
	js_result(r, err)
}

js_consumer_result :: proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
	if err == nil { assert(info.stream_name == JS_Stream && info.name == JS_Consumer) }
	js_result(data, err)
}

js_publish_result :: proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
	r := (^JS_Result)(data)
	if err == nil { assert(ack.stream == JS_Stream) }
	r.sequence, r.duplicate = ack.sequence, ack.duplicate
	js_result(r, err)
}

js_delete_result :: proc(_: ^nats.Connection, value: js.Delete_Result, err: js.Error, data: rawptr) {
	if err == nil { assert(value.success) }
	js_result(data, err)
}

js_result :: proc(data: rawptr, err: js.Error) {
	r := (^JS_Result)(data)
	assert(!r.done)
	if api, ok := err.(js.API_Error); ok { assert(api.code != 0 && api.description != ""); r.api_code = api.err_code }
	// Callback descriptions are borrowed; don't retain them.
	if transport, ok := err.(nats.Error); ok { r.err = transport }
	else if err != nil && r.api_code == 0 { panic(fmt.aprintf("unexpected JetStream result: %v", err)) }
	r.done = true
}

js_wait :: proc(r: ^JS_Result, api_code := 0) {
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == nil && r.api_code == api_code, fmt.aprintf("JetStream error %v / API %d (wanted %d)", r.err, r.api_code, api_code))
}

JS_Batch :: struct {
	expected: []string,
	delivered, acks_pending: int,
	done: bool,
	end: js.Fetch_End,
	err: nats.Error,
	status: int,
	nak, cancel: bool,
	id: js.Fetch_ID,
}

js_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	b := (^JS_Batch)(data)
	assert(msg.subject == JS_Subject && b.delivered < len(b.expected) && string(msg.data) == b.expected[b.delivered],
		fmt.tprintf("received %q on %s at %d, expected %v", string(msg.data), msg.subject, b.delivered, b.expected))
	if len(msg.data) == 0 {
		value, found := nats.header_value(msg, "X-Probe")
		assert(found && value == "empty")
	}
	b.delivered += 1
	if b.nak {
		assert(js.nak(c, msg.reply) == .None)
	} else {
		b.acks_pending += 1
		_, err := js.ack_confirmed(c, msg.reply, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
			assert(err == nil, fmt.tprintf("ACK confirmation: %v", err))
			(^JS_Batch)(data).acks_pending -= 1
		}, b)
		assert(err == .None)
	}
	if b.cancel {
		assert(js.cancel_fetch(c, b.id) == .None)
		assert(!b.done, "completion must wait for the message callback to return")
	}
}

js_done :: proc(c: ^nats.Connection, r: js.Fetch_Result, data: rawptr) {
	b := (^JS_Batch)(data)
	assert(!b.done && r.received == b.delivered)
	assert(b.delivered == len(b.expected), fmt.tprintf("pull %v got %d, wanted %v; connection error: %v", r, b.delivered, b.expected, c.error))
	b.done, b.end = true, r.end
	if transport, ok := r.error.(nats.Error); ok { b.err = transport }
	else if status, has_status := r.error.(js.Status); has_status { b.status = status.code }
	else { assert(r.error == nil, fmt.aprintf("unexpected pull error: %v", r.error)) }
}

js_wait_batch :: proc(c: ^nats.Connection, b: ^JS_Batch, end: js.Fetch_End, err := nats.Error.None) {
	assert(nbio.run_until(&b.done) == nil && b.done)
	assert(b.end == end && b.err == err && b.status == 0, fmt.aprintf("pull result: %v", b^))
	for b.acks_pending > 0 { assert(nbio.tick(time.Millisecond) == nil) }
	flush(c)
}

js_send :: proc(c: ^nats.Connection, text: string, seq: u64, msg_id := "", duplicate := false) {
	r: JS_Result
	_, err := js.publish(c, JS_Subject, transmute([]byte)text, js_publish_result, &r,
		headers = {{"X-Probe", "empty"}} if text == "" else nil, msg_id = msg_id, expected_stream = JS_Stream)
	assert(err == .None)
	js_wait(&r)
	assert(r.sequence == seq && r.duplicate == duplicate)
}

integration_jetstream :: proc(endpoint: net.Endpoint, mode: string) {
	c: nats.Connection
	if mode == "reconnect" {
		assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 10, wait = 50 * time.Millisecond}) == .None)
		wait_for_ready(&c)
		waiting: JS_Batch
		_, start_err := js.fetch(&c, JS_Stream, JS_Consumer, 4, js_message, js_done, &waiting)
		assert(start_err == .None)
		flush(&c)
		fmt.println("PULL_WAITING")
		assert(nbio.run_until(&waiting.done) == nil && waiting.done && waiting.end == .Failed && (waiting.err == .Disconnected || waiting.status == 409),
			fmt.tprintf("interrupted pull: %v", waiting))
		// A graceful server can send the pull failure before closing the socket.
		for nats.stats(&c).reconnects == 0 {
			assert(c.state != .Closed && nbio.tick(time.Millisecond) == nil)
		}
		wait_for_ready(&c)
		waiting = {}
		_, start_err = js.next_no_wait(&c, JS_Stream, JS_Consumer, js_message, js_done, &waiting)
		assert(start_err == .None)
		js_wait_batch(&c, &waiting, .Exhausted)
		js_send(&c, "after restart", 8)
		after := JS_Batch{expected = {"after restart"}}
		_, start_err = js.next(&c, JS_Stream, JS_Consumer, js_message, js_done, &after)
		assert(start_err == .None)
		js_wait_batch(&c, &after, .Filled)
		r: JS_Result
		_, err := js.consumer_delete(&c, JS_Stream, JS_Consumer, js_delete_result, &r)
		assert(err == .None)
		js_wait(&r)
		r = {}
		_, err = js.stream_delete(&c, JS_Stream, js_delete_result, &r)
		assert(err == .None)
		js_wait(&r)
		close(&c)
		fmt.println("PASS: pending pull failed once on disconnect; File stream and durable cursor survived broker restart")
		return
	}
	connect(&c, endpoint)
	defer close(&c)
	if mode == "go-reply" {
		b := JS_Batch{expected = {"from go"}}
		_, err := js.next(&c, JS_Stream, JS_Consumer, js_message, js_done, &b)
		assert(err == .None)
		js_wait_batch(&c, &b, .Filled)
		return
	}
	assert(mode == "core")
	integration_jetstream_publish_group(&c)
	r: JS_Result
	_, err := js.stream_info(&c, JS_Stream, js_stream_result, &r)
	assert(err == .None)
	js_wait(&r, 10059) // JetStream stream not found.
	r = {}
	_, err = js.stream_create(&c, {name = JS_Stream, subjects = {JS_Subject}}, js_stream_result, &r)
	assert(err == .None)
	js_wait(&r)
	integration_jetstream_consumer_upsert(&c)
	r = {}
	_, err = js.consumer_create(&c, JS_Stream, {name = JS_Consumer, filter_subject = "jet.*"}, js_consumer_result, &r)
	assert(err == .None)
	js_wait(&r)
	before_close: JS_Batch
	stale, start_err := js.next(&c, JS_Stream, JS_Consumer, js_message, js_done, &before_close)
	assert(start_err == .None)
	close(&c)
	assert(before_close.done && before_close.end == .Failed && before_close.err == .Disconnected)
	connect(&c, endpoint)
	js_send(&c, "first", 1, "first")
	js_send(&c, "duplicate body must not replace first", 1, "first", duplicate = true)
	r = {}
	_, err = js.publish(&c, JS_Subject, nil, js_publish_result, &r, expected_stream = "WRONG")
	assert(err == .None)
	js_wait(&r, 10060)
	js_send(&c, "", 2)
	js_send(&c, "third", 3)
	r = {}
	_, err = js.stream_info(&c, JS_Stream, js_stream_result, &r)
	assert(err == .None)
	js_wait(&r)
	assert(r.count == 3)
	full := JS_Batch{expected = {"first", ""}}
	part := JS_Batch{expected = {"third"}}
	_, err = js.fetch(&c, JS_Stream, JS_Consumer, 2, js_message, js_done, &full)
	assert(err == .None)
	assert(js.cancel_fetch(&c, stale) == .Invalid_Argument, "a fetch ID from before close must not cancel a new pull")
	js_wait_batch(&c, &full, .Filled)
	_, err = js.fetch_no_wait(&c, JS_Stream, JS_Consumer, 3, js_message, js_done, &part)
	assert(err == .None)
	js_wait_batch(&c, &part, .Exhausted)
	// On the same connection, the empty response must only finish the No-Wait pull.
	waiting: JS_Batch
	_, err = js.fetch(&c, JS_Stream, JS_Consumer, 2, js_message, js_done, &waiting, timeout = time.Second)
	assert(err == .None)
	empty: JS_Batch
	_, err = js.next_no_wait(&c, JS_Stream, JS_Consumer, js_message, js_done, &empty)
	assert(err == .None)
	js_wait_batch(&c, &empty, .Exhausted)
	assert(!waiting.done)
	js_wait_batch(&c, &waiting, .Failed, .Timeout)
	js_send(&c, "redeliver", 4)
	partial_timeout := JS_Batch{expected = {"redeliver"}}
	_, err = js.fetch(&c, JS_Stream, JS_Consumer, 2, js_message, js_done, &partial_timeout, timeout = 100 * time.Millisecond)
	assert(err == .None)
	js_wait_batch(&c, &partial_timeout, .Failed, .Timeout)
	js_send(&c, "nak", 5)
	negative := JS_Batch{expected = {"nak"}, nak = true}
	_, err = js.next(&c, JS_Stream, JS_Consumer, js_message, js_done, &negative)
	assert(err == .None)
	js_wait_batch(&c, &negative, .Filled)
	redelivery := JS_Batch{expected = {"nak"}, cancel = true}
	redelivery.id, err = js.next(&c, JS_Stream, JS_Consumer, js_message, js_done, &redelivery)
	assert(err == .None)
	js_wait_batch(&c, &redelivery, .Failed, .Cancelled)
	assert(js.cancel_fetch(&c, redelivery.id) == .Invalid_Argument)
	js_send(&c, "from odin", 6)
	fmt.println("PASS: full, partial, empty and concurrent pulls; deadline, cancellation, redelivery, headers and PubAck dedup")
}

integration_jetstream_publish_group :: proc(c: ^nats.Connection) {
	Stream :: "PUBLISH_GROUP"
	Subject :: "publish.group"
	Missing :: "publish.group.unhandled"
	r: JS_Result
	_, err := js.stream_create(c, {name = Stream, subjects = {Subject}, storage = .Memory}, proc(_: ^nats.Connection, _: js.Stream_Info, e: js.Error, data: rawptr) {
		js_result(data, e)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	State :: struct {
		group: js.Publish_Group,
		cancel: nats.Request_ID,
		acked, cancelled, failed, done: bool,
	}
	s: State
	s.group, err = js.publish_group_open(c, 2)
	assert(err == .None)
	unexpected := proc(_: ^nats.Connection, _: js.Pub_Ack, _: js.Error, _: rawptr) { panic("rejected publish called back") }
	_, err = js.publish_group_send(&s.group, Subject, nil, unexpected, timeout = 0)
	assert(err == .Invalid_Argument && js.publish_group_pending(&s.group) == 0)
	// Hold a real Core reply open so the cancellation target cannot race an ACK.
	sid, sub_err := nats.subscribe(c, Missing, proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {})
	assert(sub_err == .None)
	_, err = js.publish_group_send(&s.group, Missing, nil, proc(_: ^nats.Connection, _: js.Pub_Ack, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == js.Error(nats.Error.Timeout) && !s.failed)
		s.failed = true
	}, &s, timeout = 100 * time.Millisecond)
	assert(err == .None && nbio.run_until(&s.failed) == nil && s.failed)
	assert(js.publish_group_pending(&s.group) == 0)
	_, err = js.publish_group_send(&s.group, Subject, {42}, proc(c: ^nats.Connection, ack: js.Pub_Ack, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == nil && ack.stream == Stream && ack.sequence == 1 && !s.acked)
		assert(js.publish_group_pending(&s.group) == 1)
		assert(nats.cancel_request(c, s.cancel) == .None && s.cancelled)
		assert(!s.done, "completion must also wait for the outer callback")
		s.acked = true
	}, &s, expected_stream = Stream)
	assert(err == .None)
	s.cancel, err = js.publish_group_send(&s.group, Missing, nil, proc(_: ^nats.Connection, _: js.Pub_Ack, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == js.Error(nats.Error.Cancelled) && !s.cancelled && js.publish_group_pending(&s.group) == 0)
		assert(js.publish_group_finish(&s.group, proc(_: ^nats.Connection, data: rawptr) {
			s := (^State)(data)
			assert(s.acked && s.cancelled && s.failed && !s.done && js.publish_group_pending(&s.group) == 0)
			s.done = true
		}, s) == .None)
		assert(!s.done)
		s.cancelled = true
	}, &s)
	assert(err == .None && js.publish_group_pending(&s.group) == 2)
	id, full := js.publish_group_send(&s.group, Subject, {99}, unexpected)
	assert(id == 0 && full == .Backpressure)
	assert(nbio.run_until(&s.done) == nil && s.done)
	_, err = js.publish_group_send(&s.group, Subject, nil, unexpected)
	assert(err == .Invalid_State)
	assert(js.publish_group_finish(&s.group, proc(_: ^nats.Connection, _: rawptr) { panic("group completed twice") }) == .Invalid_State)
	assert(nats.unsubscribe(c, sid) == .None)
	r = {}
	_, err = js.stream_info(c, Stream, proc(_: ^nats.Connection, v: js.Stream_Info, e: js.Error, data: rawptr) {
		assert(e == nil && v.state.messages == 1 && v.state.last_seq == 1)
		js_result(data, e)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_delete(c, Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: grouped PubAck, backpressure without sending, timeout and completion after nested cancellation")
}

integration_jetstream_consumer_upsert :: proc(c: ^nats.Connection) {
	Other_Consumer :: "UPSERT_PROBE"
	r: JS_Result
	Upsert_Subject :: "$JS.API.CONSUMER.CREATE." + JS_Stream + "." + Other_Consumer + "." + JS_Subject
	observed := 0
	sid, sub_err := nats.subscribe(c, Upsert_Subject, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert(msg.subject == Upsert_Subject && msg.reply != "")
		(^int)(data)^ += 1
	}, &observed)
	assert(sub_err == .None)
	for wait in ([2]time.Duration{2 * time.Second, 7 * time.Second}) {
		r = {}
		before := nats.stats(c).out_messages
		_, err := js.consumer_create_or_update(c, JS_Stream, {name = Other_Consumer, filter_subject = JS_Subject, ack_wait = wait}, proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
			if err == nil {
				assert(info.stream_name == JS_Stream && info.name == Other_Consumer && info.config.filter_subject == JS_Subject)
				(^JS_Result)(data).count = u64(info.config.ack_wait / time.Second)
			}
			js_result(data, err)
		}, &r)
		assert(err == .None)
		js_wait(&r)
		assert(r.count == u64(wait / time.Second) && nats.stats(c).out_messages == before + 1)
	}
	flush(c)
	assert(observed == 2 && nats.unsubscribe(c, sid) == .None)
	r = {}
	_, err := js.consumer_delete(c, JS_Stream, Other_Consumer, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: filtered consumer create and update each use one request")
}
