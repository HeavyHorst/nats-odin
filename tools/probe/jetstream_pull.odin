package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

JS_Pull_Stream :: "PULL_PROBE"
JS_Pull_Consumer :: "PULL"
JS_Pull_Subject :: "jet.pull"

JS_Pull_Probe :: struct {
	expected: []string,
	cancel_on_delivery: js.Fetch_ID,
	received: int,
	done, invalid_response: bool,
	no_heartbeat: bool,
	end: js.Fetch_End,
	err: nats.Error,
	message_bytes: i64,
	delivered_at: time.Tick,
}

js_pull_probe_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	b := (^JS_Pull_Probe)(data)
	assert(msg.subject == JS_Pull_Subject && b.received < len(b.expected) && string(msg.data) == b.expected[b.received],
		fmt.tprintf("unexpected pull delivery %q after %d of %v", string(msg.data), b.received, b.expected))
	b.received += 1
	b.delivered_at = time.tick_now()
	b.message_bytes = i64(len(msg.subject) + len(msg.reply) + len(msg.headers) + len(msg.data))
	assert(js.ack(c, msg.reply) == .None)
	if b.cancel_on_delivery != 0 {
		assert(js.cancel_fetch(c, b.cancel_on_delivery) == .None && !b.done)
	}
}

js_pull_probe_done :: proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
	b := (^JS_Pull_Probe)(data)
	assert(!b.done && b.received == len(b.expected) && result.received == b.received,
		fmt.tprintf("pull result %v, expected %v", result, b.expected))
	if err, ok := result.error.(nats.Error); ok { b.err = err }
	else if client_error, found := result.error.(js.Client_Error); found {
		b.invalid_response = client_error == .Invalid_Response
		b.no_heartbeat = client_error == .No_Heartbeat
	}
	else { assert(result.error == nil, fmt.tprintf("unexpected pull error: %v", result.error)) }
	b.done, b.end = true, result.end
}

js_wait_pull_probe :: proc(c: ^nats.Connection, b: ^JS_Pull_Probe, end: js.Fetch_End, err := nats.Error.None) {
	assert(nbio.run_until(&b.done) == nil && b.done)
	assert(b.end == end && b.err == err && !b.invalid_response, fmt.tprintf("unexpected pull completion: %v", b^))
	flush(c)
}

js_next_pull_probe :: proc(c: ^nats.Connection, b: ^JS_Pull_Probe) {
	_, err := js.next(c, JS_Pull_Stream, JS_Pull_Consumer, js_pull_probe_message, js_pull_probe_done, b)
	assert(err == .None)
	js_wait_pull_probe(c, b, .Filled)
}

js_send_pull_probe :: proc(c: ^nats.Connection, body: string) {
	r: JS_Result
	_, err := js.publish(c, JS_Pull_Subject, transmute([]byte)body, proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
		if err == nil { assert(ack.stream == JS_Pull_Stream && !ack.duplicate) }
		js_result(data, err)
	}, &r, headers = {{"X-Probe", "count these bytes"}})
	assert(err == .None)
	js_wait(&r)
}

// Call from JetStream core mode with a ready connection and a running event loop.
integration_jetstream_pull :: proc(c: ^nats.Connection) {
	r: JS_Result
	_, err := js.stream_create(c, {name = JS_Pull_Stream, subjects = {JS_Pull_Subject}, storage = .Memory},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) { js_result(data, err) }, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_create(c, JS_Pull_Stream, {name = JS_Pull_Consumer},
		proc(_: ^nats.Connection, _: js.Consumer_Info, err: js.Error, data: rawptr) { js_result(data, err) }, &r)
	assert(err == .None)
	js_wait(&r)

	// Use identical sizes (including headers and same-width ACK metadata) to
	// measure an exact broker byte budget, then cover both ways to hit a limit.
	for body in ([]string{"probe A", "probe B", "probe C", "probe D"}) { js_send_pull_probe(c, body) }
	measure := JS_Pull_Probe{expected = {"probe A"}}
	js_next_pull_probe(c, &measure)
	bytes := measure.message_bytes
	// The existing positional Route slot stays valid when callers add a byte cap.
	exact := JS_Pull_Probe{expected = {"probe B"}}
	_, err = js.fetch(c, JS_Pull_Stream, JS_Pull_Consumer, 2, js_pull_probe_message, js_pull_probe_done,
		&exact, js.DEFAULT_TIMEOUT, js.Route{}, max_bytes = bytes)
	assert(err == .None)
	js_wait_pull_probe(c, &exact, .Filled)
	assert(exact.message_bytes == bytes)
	partial := JS_Pull_Probe{expected = {"probe C"}}
	_, err = js.fetch_no_wait(c, JS_Pull_Stream, JS_Pull_Consumer, 2, js_pull_probe_message, js_pull_probe_done,
		&partial, js.DEFAULT_TIMEOUT, js.Route{}, max_bytes = bytes + 1)
	assert(err == .None)
	js_wait_pull_probe(c, &partial, .Exhausted)
	empty: JS_Pull_Probe
	deadline := time.tick_add(time.tick_now(), time.Second)
	id, invalid := js.fetch_until(c, JS_Pull_Stream, JS_Pull_Consumer, 2, deadline,
		js_pull_probe_message, js_pull_probe_done, &empty, max_bytes = -1)
	assert(id == 0 && invalid == .Invalid_Argument && !empty.done)
	_, err = js.fetch_until(c, JS_Pull_Stream, JS_Pull_Consumer, 2, deadline,
		js_pull_probe_message, js_pull_probe_done, &empty, false, js.Route{}, max_bytes = 1)
	assert(err == .None)
	js_wait_pull_probe(c, &empty, .Exhausted)
	full := JS_Pull_Probe{expected = {"probe D"}}
	_, err = js.fetch_no_wait(c, JS_Pull_Stream, JS_Pull_Consumer, 1, js_pull_probe_message, js_pull_probe_done, &full, max_bytes = 2 * bytes)
	assert(err == .None)
	js_wait_pull_probe(c, &full, .Filled)

	r = {}
	_, err = js.stream_delete(c, JS_Pull_Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: exact, partial and empty byte-limited pulls")
}

// Paired with tools/jetstream_pull_peer.py. The public pull API receives 409
// status frames ahead of application messages, as it can on an R3 consumer.
integration_jetstream_pull_script :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	for hb in ([?]time.Duration{-1, max(time.Duration)}) {
		id, err := js.fetch(&c, JS_Pull_Stream, "INVALID", 2, js_pull_probe_message, js_pull_probe_done,
			timeout = 4 * time.Second, idle_heartbeat = hb)
		assert(id == 0 && err == .Invalid_Argument)
	}
	invalid_id, bad := js.fetch_until(&c, JS_Pull_Stream, "INVALID", 2, time.tick_add(time.tick_now(), time.Second),
		js_pull_probe_message, js_pull_probe_done, no_wait = true, idle_heartbeat = 100 * time.Millisecond)
	assert(invalid_id == 0 && bad == .Invalid_Argument)
	for consumer in ([?]string{"SILENT", "SILENT_CAPPED"}) {
		quiet := JS_Pull_Probe{expected = {"", "b"}}
		_, quiet_err := js.fetch(&c, JS_Pull_Stream, consumer, 3, js_pull_probe_message, js_pull_probe_done, &quiet,
			timeout = 4 * time.Second, idle_heartbeat = 200 * time.Millisecond, max_bytes = 1024 if consumer == "SILENT_CAPPED" else 0)
		assert(quiet_err == .None)
		flush(&c)
		assert(nbio.run_until(&quiet.done) == nil && quiet.done && quiet.end == .Failed && quiet.no_heartbeat && quiet.received == 2)
		assert(time.tick_since(quiet.delivered_at) < 560 * time.Millisecond, "invalid status must not reset the watchdog")
		flush(&c)
		assert(c.state == .Ready && nats.stats(&c).reconnects == 0)
	}
	for consumer in ([?]string{"WRONG_STREAM", "WRONG_CONSUMER"}) {
		bad_ack: JS_Pull_Probe
		_, err := js.next(&c, JS_Pull_Stream, consumer, js_pull_probe_message, js_pull_probe_done, &bad_ack,
			idle_heartbeat = 200 * time.Millisecond)
		assert(err == .None)
		assert(nbio.run_until(&bad_ack.done) == nil && bad_ack.done && bad_ack.end == .Failed && bad_ack.invalid_response)
	}
	// Without heartbeats, a parseable ACK does not have to match the pull's identity.
	legacy := JS_Pull_Probe{expected = {"a"}}
	_, legacy_err := js.next(&c, JS_Pull_Stream, "LEGACY_ACK", js_pull_probe_message, js_pull_probe_done, &legacy)
	assert(legacy_err == .None)
	js_wait_pull_probe(&c, &legacy, .Filled)

	Heartbeat :: 200 * time.Millisecond
	invalid_consume, equal := js.consume(&c, JS_Pull_Stream, "ITERATOR", 1,
		proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("unexpected delivery at equality") },
		proc(_: ^nats.Connection, _: js.Error, _: rawptr) { panic("start error called back") },
		expires = 2 * Heartbeat, idle_heartbeat = Heartbeat)
	assert(invalid_consume == 0 && equal == .Invalid_Argument)
	it := js.Messages{connection = &c, stream = JS_Pull_Stream, consumer = "ITERATOR"}
	missed := false
	assert(js.messages_next(&it, proc(c: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		missed := (^bool)(data)
		assert(!missed^ && err == js.Error(js.Client_Error.No_Heartbeat) && c.state == .Ready)
		missed^ = true
	}, &missed, expires = 2 * Heartbeat + time.Nanosecond, idle_heartbeat = Heartbeat) == .None)
	assert(nbio.run_until(&missed) == nil && missed)
	flush(&c)
	assert(c.state == .Ready && nats.stats(&c).reconnects == 0)
	delivered := false
	assert(js.messages_next(&it, proc(c: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		delivered := (^bool)(data)
		assert(!delivered^ && err == nil && string(msg.data) == "a")
		assert(js.ack(c, msg.reply) == .None)
		delivered^ = true
	}, &delivered) == .None)
	assert(nbio.run_until(&delivered) == nil && delivered)
	flush(&c)
	fmt.println("PASS: Fetch ACK identity, exact heartbeat boundary, and explicit Next after watchdog expiry")
	for test in ([?]struct { consumer: string, batch: int, expected: []string, end: js.Fetch_End }{
		{"COMPLETE", 2, {"a", "b"}, .Filled},
		{"PARTIAL", 3, {"a", "b"}, .Exhausted},
		{"EXACT", 2, {"a"}, .Filled},
	}) {
		b := JS_Pull_Probe{expected = test.expected}
		cap := i64(len(JS_Pull_Subject) + len("$JS.ACK.PULL_PROBE.EXACT.1.1.1.1767225600000000000.0") + len("a")) if test.consumer == "EXACT" else 1024
		_, err := js.fetch(&c, JS_Pull_Stream, test.consumer, test.batch, js_pull_probe_message, js_pull_probe_done, &b,
			max_bytes = cap, idle_heartbeat = 100 * time.Millisecond if test.consumer == "COMPLETE" else 0)
		assert(err == .None)
		js_wait_pull_probe(&c, &b, test.end)
	}
	for consumer in ([?]string{"MISSING", "DUPLICATE", "SIGNED", "OVERFLOW", "TOO_BIG", "WRONG_ZERO", "ALREADY_DELIVERED"}) {
		b := JS_Pull_Probe{}
		if consumer == "ALREADY_DELIVERED" { b.expected = {"a"} }
		_, err := js.fetch(&c, JS_Pull_Stream, consumer, 2, js_pull_probe_message, js_pull_probe_done, &b, max_bytes = 1024)
		assert(err == .None)
		assert(nbio.run_until(&b.done) == nil && b.done && b.end == .Failed && b.invalid_response)
		flush(&c)
	}

	for consumer in ([?]string{"NO_WAIT_EMPTY", "NO_WAIT_PARTIAL"}) {
		b := JS_Pull_Probe{}
		if consumer == "NO_WAIT_PARTIAL" { b.expected = {"a"} }
		_, err := js.fetch_no_wait(&c, JS_Pull_Stream, consumer, 2, js_pull_probe_message, js_pull_probe_done, &b, max_bytes = 1024)
		assert(err == .None)
		js_wait_pull_probe(&c, &b, .Exhausted)
	}
	// If the wire 408 is ignored, the watchdog reports No_Heartbeat before the hard deadline.
	broker_timeout := JS_Pull_Probe{expected = {"a"}}
	_, broker_err := js.fetch(&c, JS_Pull_Stream, "BROKER_TIMEOUT", 2, js_pull_probe_message, js_pull_probe_done, &broker_timeout,
		idle_heartbeat = 200 * time.Millisecond, max_bytes = 1024)
	assert(broker_err == .None)
	js_wait_pull_probe(&c, &broker_timeout, .Failed, .Timeout)

	missing: JS_Pull_Probe
	_, err := js.fetch(&c, JS_Pull_Stream, "TIMEOUT", 2, js_pull_probe_message, js_pull_probe_done, &missing,
		timeout = 200 * time.Millisecond, max_bytes = 1024)
	assert(err == .None)
	js_wait_pull_probe(&c, &missing, .Failed, .Timeout)
	cancel := JS_Pull_Probe{expected = {"a"}}
	cancel.cancel_on_delivery, err = js.fetch(&c, JS_Pull_Stream, "CANCEL", 2, js_pull_probe_message, js_pull_probe_done, &cancel, max_bytes = 1024)
	assert(err == .None)
	js_wait_pull_probe(&c, &cancel, .Failed, .Cancelled)

	lost := JS_Pull_Probe{expected = {"a"}}
	_, err = js.fetch(&c, JS_Pull_Stream, "DISCONNECT", 2, js_pull_probe_message, js_pull_probe_done, &lost, max_bytes = 1024)
	assert(err == .None)
	assert(nbio.run_until(&lost.done) == nil && lost.done && lost.end == .Failed && lost.err == .Disconnected)
	for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }

	connect(&c, endpoint)
	defer close(&c)
	older := JS_Pull_Probe{expected = {"a"}}
	id, start_err := js.fetch(&c, JS_Pull_Stream, "OLD", 1, js_pull_probe_message, js_pull_probe_done, &older, max_bytes = 1024)
	assert(id == 0 && start_err == .Unsupported_Server && !older.done)
	// No version gate (and no max_bytes field) for an unlimited pull.
	_, start_err = js.next(&c, JS_Pull_Stream, "OLD", js_pull_probe_message, js_pull_probe_done, &older)
	assert(start_err == .None)
	js_wait_pull_probe(&c, &older, .Filled)
	fmt.println("PASS: byte-limited pulls: reordered statuses, exact fill, No-Wait exhaustion, broker and local timeouts, heartbeat, cancellation, disconnect and version floor")
}
