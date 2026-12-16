package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:time"

JS_Consume_Stream :: "CONSUME_PROBE"
JS_Consume_Consumer :: "CONTINUOUS"
JS_Consume_Subject :: "jet.consume"
JS_Consume_Expiry :: 300 * time.Millisecond
JS_Consume_Heartbeat :: 80 * time.Millisecond
JS_Consume_Timeout :: 3 * time.Second

JS_Consume_Probe :: struct {
	id: js.Consume_ID,
	expected: []string,
	received, completions: int,
	inside_message, done: bool,
	err: nats.Error,
}

js_consume_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^JS_Consume_Probe)(data)
	assert(!p.inside_message && !p.done && p.received < len(p.expected))
	assert(msg.subject == JS_Consume_Subject && string(msg.data) == p.expected[p.received])
	p.inside_message = true
	defer p.inside_message = false
	p.received += 1
	assert(js.ack(c, msg.reply) == .None)
	if p.received == len(p.expected) {
		assert(js.consume_stop(c, p.id) == .None)
		assert(!p.done && p.completions == 0)
		assert(js.consume_stop(c, p.id) == .Invalid_Argument)
	}
}

js_consume_done :: proc(c: ^nats.Connection, err: js.Error, data: rawptr) {
	p := (^JS_Consume_Probe)(data)
	assert(!p.inside_message && !p.done && p.completions == 0)
	assert(js.consume_stop(c, p.id) == .Invalid_Argument)
	transport, ok := err.(nats.Error)
	assert(ok, fmt.tprintf("unexpected consume completion: %v", err))
	p.err = transport
	p.completions += 1
	p.done = true
}

js_consume_setup :: proc(c: ^nats.Connection, replicas := 0) {
	r: JS_Result
	_, err := js.stream_create(c, {name = JS_Consume_Stream, subjects = {JS_Consume_Subject},
		storage = .File if replicas > 0 else .Memory, num_replicas = replicas},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) { js_result(data, err) }, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_create(c, JS_Consume_Stream, {name = JS_Consume_Consumer, num_replicas = replicas},
		proc(_: ^nats.Connection, _: js.Consumer_Info, err: js.Error, data: rawptr) { js_result(data, err) }, &r)
	assert(err == .None)
	js_wait(&r)
}

js_consume_publish :: proc(c: ^nats.Connection, body: string) {
	r: JS_Result
	_, err := js.publish(c, JS_Consume_Subject, transmute([]byte)body,
		proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
			if err == nil { assert(ack.stream == JS_Consume_Stream) }
			js_result(data, err)
		}, &r)
	assert(err == .None)
	js_wait(&r)
}

// Hook for JetStream core mode with an already-ready connection.
integration_jetstream_consume :: proc(c: ^nats.Connection) {
	p := JS_Consume_Probe{expected = {"one", "two", "three", "four", "five", "six", "seven"}}
	for batch in ([?]int{0, -1, js.MAX_BATCH + 1}) {
		id, err := js.consume(c, JS_Consume_Stream, JS_Consume_Consumer, batch, js_consume_message, js_consume_done, &p)
		assert(id == 0 && err == .Invalid_Argument && !p.done)
	}
	for expires in ([?]time.Duration{-time.Millisecond, 0, JS_Consume_Timeout, 2 * JS_Consume_Timeout}) {
		id, err := js.consume(c, JS_Consume_Stream, JS_Consume_Consumer, 2, js_consume_message, js_consume_done, &p,
			expires = expires, timeout = JS_Consume_Timeout)
		assert(id == 0 && err == .Invalid_Argument && !p.done)
	}
	wrong: nats.Connection
	id, err := js.consume(&wrong, JS_Consume_Stream, JS_Consume_Consumer, 2, js_consume_message, js_consume_done, &p)
	assert(id == 0 && err == .Invalid_State && !p.done)
	id, err = js.consume(c, JS_Consume_Stream, "bad.consumer", 2, js_consume_message, js_consume_done, &p)
	assert(id == 0 && err == .Invalid_Argument && !p.done)
	id, err = js.consume(c, JS_Consume_Stream, JS_Consume_Consumer, 2, nil, js_consume_done, &p)
	assert(id == 0 && err == .Invalid_Argument && !p.done)

	js_consume_setup(c)
	for body in p.expected[:5] { js_consume_publish(c, body) }
	tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&tracker)
	{
		context.allocator = mem.tracking_allocator(&tracker)
		p.id, err = js.consume(c, JS_Consume_Stream, JS_Consume_Consumer, 2, js_consume_message, js_consume_done, &p,
			expires = JS_Consume_Expiry, timeout = JS_Consume_Timeout, idle_heartbeat = JS_Consume_Heartbeat)
	}
	assert(p.id != 0 && err == .None && js.consume_stop(&wrong, p.id) == .Invalid_Argument)
	started := time.tick_now()
	for p.received < 5 && !p.done && time.tick_since(started) < time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(p.received == 5 && !p.done)
	idle := time.tick_now()
	for time.tick_since(idle) < 3 * JS_Consume_Expiry { assert(nbio.tick(time.Millisecond) == nil) }
	assert(p.received == 5 && !p.done)
	for body in p.expected[5:] { js_consume_publish(c, body) }
	// Require delivery well before the first idle round's local deadline.
	for !p.done && time.tick_since(started) < 2 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(p.done && p.completions == 1 && p.received == 7 && p.err == .Cancelled)
	assert(tracker.total_allocation_count > 0 && len(tracker.allocation_map) == 0)
	flush(c)
	assert(js.consume_stop(c, p.id) == .Invalid_Argument)

	// If the event loop misses a round's deadline, any queued expiry frame
	// cannot be treated as a successful idle round and start another pull.
	late: JS_Consume_Probe
	late.id, err = js.consume(c, JS_Consume_Stream, JS_Consume_Consumer, 2, js_consume_message, js_consume_done, &late,
		expires = 100 * time.Millisecond, timeout = 250 * time.Millisecond, idle_heartbeat = 30 * time.Millisecond)
	assert(late.id != 0 && err == .None)
	flush(c)
	time.sleep(300 * time.Millisecond)
	assert(nbio.run_until(&late.done) == nil && late.done && late.completions == 1 && late.err == .Timeout)

	missing: JS_Consume_Probe
	missing.id, err = js.consume(c, JS_Consume_Stream, "MISSING", 2, js_consume_message, js_consume_done, &missing)
	assert(missing.id != 0 && err == .None)
	assert(nbio.run_until(&missing.done) == nil && missing.done && missing.completions == 1 && missing.err == .No_Responders,
		fmt.tprintf("missing consumer completed with %v", missing.err))
	r: JS_Result
	_, err = js.stream_delete(c, JS_Consume_Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: continuous pull across multiple batches and idle rounds, callback stop, local timeout, broker error and invalid arguments")
}

integration_jetstream_messages_reconnect :: proc(writer: ^nats.Connection, endpoint: net.Endpoint) {
	js_consume_setup(writer)
	c: nats.Connection
	assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 2,
		delay = proc(_: int, _: rawptr) -> time.Duration { return 300 * time.Millisecond }}) == .None)
	wait_for_ready(&c)
	defer close(&c)
	State :: struct { it: js.Messages, received, cancelled: int }
	s := State{it = {connection = &c, stream = JS_Consume_Stream, consumer = JS_Consume_Consumer}}
	on_second := proc(c: ^nats.Connection, msg: nats.Message, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == nil && s.received == 1 && string(msg.data) == "two")
		assert(js.ack(c, msg.reply) == .None)
		s.received += 1
	}
	First :: struct { state: ^State, next: js.Messages_Handler }
	first := First{&s, on_second}
	assert(js.messages_next(&s.it, proc(c: ^nats.Connection, msg: nats.Message, e: js.Error, data: rawptr) {
		p := (^First)(data)
		assert(e == nil && string(msg.data) == "one" && p.state.received == 0 && nats.stats(c).reconnects == 1)
		assert(js.ack(c, msg.reply) == .None)
		p.state.received += 1
		assert(js.messages_next(&p.state.it, p.next, p.state, expires = JS_Consume_Expiry) == .None)
	}, &first, expires = JS_Consume_Expiry, idle_heartbeat = JS_Consume_Heartbeat) == .None)
	assert(js.messages_next(&s.it, on_second, &s) == .Invalid_State)
	flush(&c)
	assert(nats.force_reconnect(&c) == .None)
	started := time.tick_now()
	for nats.stats(&c).reconnects == 0 && time.tick_since(started) < 2 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nats.stats(&c).reconnects == 1 && s.received == 0)
	js_consume_publish(writer, "one")
	js_consume_publish(writer, "two")
	for s.received != 2 && time.tick_since(started) < 3 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.received == 2)

	// Prefetch claims the third message before the application calls Next.
	flush(&c)
	js_consume_publish(&c, "three")
	Prefetch :: struct { result: JS_Result, seen: bool }
	start_check := time.tick_now()
	for {
		p: Prefetch
		_, err := js.consumer_info(&c, JS_Consume_Stream, JS_Consume_Consumer,
			proc(_: ^nats.Connection, info: js.Consumer_Info, e: js.Error, data: rawptr) {
				p := (^Prefetch)(data)
				p.seen = info.num_pending == 0 && info.num_ack_pending == 1
				js_result(&p.result, e)
			}, &p)
		assert(err == .None)
		js_wait(&p.result)
		if p.seen { break }
		assert(time.tick_since(start_check) < time.Second, "expected broker-side prefetch before Next")
	}
	assert(js.messages_next(&s.it, proc(c: ^nats.Connection, msg: nats.Message, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == nil && s.received == 2 && string(msg.data) == "three")
		assert(js.ack(c, msg.reply) == .None)
		s.received += 1
	}, &s) == .None)
	started = time.tick_now()
	for s.received != 3 && time.tick_since(started) < time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.received == 3)
	assert(js.messages_next(&s.it, proc(_: ^nats.Connection, _: nats.Message, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == js.Error(nats.Error.Cancelled) && s.cancelled == 0)
		s.cancelled += 1
	}, &s, expires = JS_Consume_Expiry) == .None)
	assert(nats.force_reconnect(&c) == .None)
	assert(js.messages_stop(&s.it) == .None && s.cancelled == 1)
	started = time.tick_now()
	for nats.stats(&c).reconnects == 1 && time.tick_since(started) < 2 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nats.stats(&c).reconnects == 2 && s.cancelled == 1)
	r: JS_Result
	_, err := js.stream_delete(writer, JS_Consume_Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: pull iterator resumes after reconnect, prefetches, and supports chained Next and cancellation")
}

integration_jetstream_messages_ws_reconnect :: proc(url: string, tls: Maybe(nats.TLS_Options)) {
	c: nats.Connection
	assert(nats.connect_urls(&c, {url}, auth = nats.Token("loopback"), tls = tls,
		reconnect = nats.Reconnect_Options{max_attempts = 1, delay = proc(_: int, _: rawptr) -> time.Duration { return time.Millisecond }}) == .None)
	wait_for_ready(&c)
	it := js.Messages{connection = &c, stream = JS_Consume_Stream, consumer = JS_Consume_Consumer}
	Delivery :: struct { it: ^js.Messages, called: bool }
	delivery := Delivery{it = &it}
	assert(js.messages_start(&it, {max_messages = 1}, expires = 650 * time.Millisecond,
		timeout = 800 * time.Millisecond, idle_heartbeat = 250 * time.Millisecond) == .None)
	assert(js.messages_next(&it, proc(c: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		delivery := (^Delivery)(data)
		assert(!delivery.called && err == nil && string(msg.data) == "x" && nats.stats(c).reconnects == 1,
			fmt.tprintf("expected delivery after WebSocket reconnect, got %v", err))
		assert(js.messages_stop(delivery.it) == .None)
		delivery.called = true
	}, &delivery) == .None)
	assert(nbio.run_until(&delivery.called) == nil && delivery.called)
	flush(&c)
	close(&c)
	assert(nbio.run() == nil && nbio.num_waiting() == 0)
	fmt.println("PASS: pending pull resumes after a WebSocket shutdown longer than its old deadline")
}

integration_jetstream_consume_ws_shutdown :: proc(url: string, tls: Maybe(nats.TLS_Options)) {
	c: nats.Connection
	assert(nats.connect_urls(&c, {url}, auth = nats.Token("loopback"), tls = tls,
		reconnect = nats.Reconnect_Options{max_attempts = 1, delay = proc(_: int, _: rawptr) -> time.Duration { return time.Millisecond }}) == .None)
	wait_for_ready(&c)
	completions := 0
	id, err := js.consume(&c, JS_Consume_Stream, JS_Consume_Consumer, 1,
		proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("unexpected pull delivery") },
		proc(c: ^nats.Connection, err: js.Error, data: rawptr) {
			calls := (^int)(data)
			status, ok := err.(js.Status)
			assert(calls^ == 0 && ok && status.code == 409 && status.description == "Server Shutdown")
			assert(c.state == .Ready && nats.stats(c).reconnects == 0)
			calls^ += 1
		}, &completions, idle_heartbeat = 250 * time.Millisecond)
	assert(err == .None)
	// A draining handle must not replace its interrupted pull on either socket.
	assert(js.consume_drain(&c, id) == .None)
	started := time.tick_now()
	for nats.stats(&c).reconnects == 0 && time.tick_since(started) < 3 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nats.stats(&c).reconnects == 1 && completions == 1)
	flush(&c)
	assert(js.consume_stop(&c, id) == .Invalid_Argument)
	close(&c)
	assert(nbio.run() == nil && nbio.num_waiting() == 0 && completions == 1)
	fmt.println("PASS: drain reports 409 Server Shutdown once without pulling after reconnect")
}

// Hook for a separate disposable broker. Kill it (SIGKILL) once this probe
// prints CONSUME_WAITING so the pull is interrupted by transport loss, not by
// a status that a graceful shutdown may send first.
integration_jetstream_consume_disconnect :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	js_consume_setup(&c)
	p: JS_Consume_Probe
	err: nats.Error
	p.id, err = js.consume(&c, JS_Consume_Stream, JS_Consume_Consumer, 2, js_consume_message, js_consume_done, &p,
		expires = 5 * time.Second, timeout = 8 * time.Second)
	assert(p.id != 0 && err == .None)
	flush(&c)

	// The second connection can retry. The harness keeps the dead broker down.
	retrying: nats.Connection
	State :: struct { it: js.Messages, retries, completions: int }
	s := State{it = {connection = &retrying, stream = JS_Consume_Stream, consumer = JS_Consume_Consumer}}
	assert(nats.connect(&retrying, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 1, data = &s,
		delay = proc(_: int, data: rawptr) -> time.Duration {
			(^State)(data).retries += 1
			return time.Millisecond
		}}) == .None)
	wait_for_ready(&retrying)
	assert(js.messages_next(&s.it, proc(_: ^nats.Connection, _: nats.Message, err: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(s.retries == 1 && s.completions == 0 && err == js.Error(nats.Error.Disconnected))
		s.completions += 1
		assert(js.messages_stop(&s.it) == .None)
	}, &s, expires = 5 * time.Second, timeout = 8 * time.Second, idle_heartbeat = 2 * time.Second) == .None)
	flush(&retrying)
	fmt.println("CONSUME_WAITING")
	assert(nbio.run_until(&p.done) == nil && p.done && p.completions == 1 && p.err == .Disconnected && p.received == 0)
	for c.state != .Closed || retrying.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nbio.run() == nil && nbio.num_waiting() == 0)
	assert(s.retries == 1 && s.completions == 1 && nats.stats(&retrying).reconnects == 0)
	fmt.println("PASS: continuous pull without reconnect and pending Next with exhausted reconnect both report transport loss once")
}
