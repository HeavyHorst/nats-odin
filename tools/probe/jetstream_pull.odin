package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

JS_Pull_Stream :: "PULL_PROBE"
JS_Pull_Subject :: "jet.pull"

JS_Pull_Probe :: struct {
	expected: []string,
	received: int,
	done, invalid_response: bool,
	no_heartbeat: bool,
	end: js.Fetch_End,
	err: nats.Error,
	delivered_at: time.Tick,
}

js_pull_probe_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	b := (^JS_Pull_Probe)(data)
	assert(msg.subject == JS_Pull_Subject && b.received < len(b.expected) && string(msg.data) == b.expected[b.received],
		fmt.tprintf("unexpected pull delivery %q after %d of %v", string(msg.data), b.received, b.expected))
	b.received += 1
	b.delivered_at = time.tick_now()
	assert(js.ack(c, msg.reply) == .None)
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
	quiet := JS_Pull_Probe{expected = {"", "b"}}
	_, quiet_err := js.fetch(&c, JS_Pull_Stream, "SILENT", 3, js_pull_probe_message, js_pull_probe_done, &quiet,
		timeout = 4 * time.Second, idle_heartbeat = 200 * time.Millisecond)
	assert(quiet_err == .None)
	flush(&c)
	assert(nbio.run_until(&quiet.done) == nil && quiet.done && quiet.end == .Failed && quiet.no_heartbeat && quiet.received == 2)
	assert(time.tick_since(quiet.delivered_at) < 560 * time.Millisecond, "invalid status must not reset the watchdog")
	flush(&c)
	assert(c.state == .Ready && nats.stats(&c).reconnects == 0)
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
	close(&c)
}
