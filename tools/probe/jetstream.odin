package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:strings"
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

js_wait :: proc(r: ^JS_Result, api_code := 0, loc := #caller_location) {
	assert(nbio.run_until(&r.done) == nil && r.done, loc = loc)
	assert(r.err == nil && r.api_code == api_code, fmt.aprintf("JetStream error %v / API %d (wanted %d)", r.err, r.api_code, api_code), loc = loc)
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

// Run on a plain Core broker so the fake API responder is the only responder.
integration_jetstream_stored_wire :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&tracker)
	Probe :: struct { done: bool, response: string, request: string }
	p: Probe
	for subject in ([4]string{"$JS.API.STREAM.MSG.GET.STORED", "mgmt.STREAM.MSG.DELETE.STORED", "mgmt.STREAM.LIST", "mgmt.CONSUMER.LIST.STORED"}) {
		_, err := nats.subscribe(&c, subject, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			p := (^Probe)(data)
			if msg.subject == "mgmt.STREAM.MSG.DELETE.STORED" {
				wire: struct { seq: u64, no_erase: Maybe(bool) }
				assert(json.unmarshal(msg.data, &wire) == nil)
				no_erase, found := wire.no_erase.?
				assert(wire.seq == 42 && found && no_erase == (p.request == "delete"))
			}
			assert(nats.publish(c, msg.reply, transmute([]byte)p.response) == .None)
		}, &p)
		assert(err == .None)
	}
	flush(&c)
	route, route_err := js.route_prefix("mgmt")
	assert(route_err == .None)
	for response in ([3]string{
		`{"message":{"time":"2026-12-01T00:00:00Z","seq":42,"subject":"data.actual","data":"A"}}`,
		`{"message":{"time":"2026-12-01T00:00:00Z","seq":42,"subject":"data.actual","hdrs":"A"}}`,
		`{"message":{"time":"2026-12-01T00:00:00Z","seq":42,"subject":"unrelated.subject"}}`,
	}) {
		p = {response = response}
		{
			context.allocator = mem.tracking_allocator(&tracker)
			_, err := js.stream_get_message(&c, "STORED", proc(_: ^nats.Connection, message: js.Stored_Message, err: js.Error, data: rawptr) {
				p := (^Probe)(data)
				assert(!p.done && err == js.Error(js.Client_Error.Invalid_Response) && message.revision == 0)
				p.done = true
			}, &p, last_by_subject = "data.*")
			assert(err == .None)
		}
		assert(nbio.run_until(&p.done) == nil && p.done)
	}
	for operation in ([2]string{"delete", "erase"}) {
		p = {request = operation, response = `{"success":true}`}
		_, err := js.stream_delete_message(&c, "STORED", 42, proc(_: ^nats.Connection, value: js.Delete_Result, err: js.Error, data: rawptr) {
			p := (^Probe)(data)
			assert(!p.done && err == nil && value.success)
			p.done = true
		}, &p, erase = operation == "erase", route = route)
		assert(err == .None)
		assert(nbio.run_until(&p.done) == nil && p.done)
	}
	for response in ([5]string{`{"limit":256}`, `{"offset":0,"limit":256,"streams":[],"consumers":[]}`,
		`{"total":0,"limit":256,"streams":[],"consumers":[]}`, `{"total":0,"offset":0,"limit":256,"streams":null,"consumers":null}`,
		`{"total":0,"offset":0,"limit":256}`}) {
		p = {response = response}
		_, err := js.stream_list(&c, 0, proc(_: ^nats.Connection, _: js.Streams_Page, err: js.Error, data: rawptr) {
			assert(err == js.Error(js.Client_Error.Invalid_Response))
			(^Probe)(data).done = true
		}, &p, route = route)
		assert(err == .None && nbio.run_until(&p.done) == nil && p.done)
		p.done = false
		_, err = js.consumer_list(&c, "STORED", 0, proc(_: ^nats.Connection, _: js.Consumers_Page, err: js.Error, data: rawptr) {
			assert(err == js.Error(js.Client_Error.Invalid_Response))
			(^Probe)(data).done = true
		}, &p, route = route)
		assert(err == .None && nbio.run_until(&p.done) == nil && p.done)
	}
	p = {response = `{"total":1,"offset":0,"limit":256,"consumers":[],"missing":["C"],"offline":{"C":"unavailable"}}`}
	_, err := js.consumer_list(&c, "STORED", 0, proc(_: ^nats.Connection, page: js.Consumers_Page, err: js.Error, data: rawptr) {
		assert(err == nil && page.total == 1 && len(page.consumers) == 0)
		assert(len(page.missing) == 1 && page.missing[0] == "C" && page.offline["C"] == "unavailable")
		(^Probe)(data).done = true
	}, &p, route = route)
	assert(err == .None && nbio.run_until(&p.done) == nil && p.done)
	integration_jetstream_pause_wire(&c)
	close(&c)
	assert(tracker.total_allocation_count > 0 && len(tracker.allocation_map) == 0)
	fmt.println("PASS: routed management, malformed and partial pages, stored-message validation and delete/erase flags")
	integration_ordered_recovery_wire(endpoint)
}

integration_jetstream_pause_wire :: proc(c: ^nats.Connection) {
	Probe :: struct { response, stamp: string, remaining: i64, done: bool }
	p: Probe
	_, err := nats.subscribe(c, "mgmt.CONSUMER.PAUSE.STORED.C", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert(string(msg.data) == "{}")
		assert(nats.publish(c, msg.reply, transmute([]byte)(^Probe)(data).response) == .None)
	}, &p)
	assert(err == .None)
	flush(c)
	route, route_err := js.route_prefix("mgmt")
	assert(route_err == .None)
	STAMP :: "2028-02-29T02:03:04.123456789+01:30"
	for test in ([]Probe{
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":-17}`, stamp = STAMP, remaining = -17},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":-9223372036854775808}`, stamp = STAMP, remaining = min(i64)},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":9223372036854775807}`, stamp = STAMP, remaining = max(i64)},
		{response = `{"paused":false,"pause_until":"0001-01-01T00:00:00Z"}`, stamp = "0001-01-01T00:00:00Z"},
		{response = `{"paused":true,"pause_until":"tomorrow"}`},
		{response = `{"paused":true,"pause_until":"2027-02-29T02:03:04Z"}`},
		{response = `{"paused":true,"pause_until":"2028-02-29T02:03:04.1"}`},
		{response = `{"paused":true,"pause_until":"2028-02-29T02:03:04+01:60"}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":"123"}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":null}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":1.0}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":9223372036854775808}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":-9223372036854775809}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `","pause_remaining":01}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `",}`},
		{response = `{"paused":true,"pause_until":"` + STAMP + `"}` + "\x00junk"},
	}) {
		p = test
		_, err = js.consumer_resume(c, "STORED", "C", proc(_: ^nats.Connection, value: js.Consumer_Pause, err: js.Error, data: rawptr) {
			p := (^Probe)(data)
			assert(!p.done)
			if p.stamp == "" {
				assert(err == js.Error(js.Client_Error.Invalid_Response) && value == {})
			} else {
				assert(err == nil && value.pause_until == p.stamp && i64(value.pause_remaining) == p.remaining)
				assert(value.paused == (p.stamp != "0001-01-01T00:00:00Z"))
			}
			p.done = true
		}, &p, route = route)
		assert(err == .None && nbio.run_until(&p.done) == nil && p.done)
	}
	fmt.println("PASS: routed resume validates pause timestamps and preserves signed nanosecond durations")
}

// Plain NATS broker: control the CREATE and pull responses independently.
integration_ordered_recovery_wire :: proc(endpoint: net.Endpoint) {
	Stream :: "ORDEREDWIRE"
	State :: struct { creates, pulls, deletes, done: int, failed_create, once: bool, err: js.Error }
	peer: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	s: State
	_, err := nats.subscribe(&peer, "$JS.API.CONSUMER.CREATE." + Stream + ".*", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.creates += 1
		if !s.failed_create {
			response: string = `{"error":{"code":503,"err_code":10008,"description":"temporarily unavailable"}}`
			assert(nats.publish(c, msg.reply, transmute([]byte)response) == .None)
			return
		}
		name := msg.subject[len("$JS.API.CONSUMER.CREATE." + Stream + "."):]
		if s.once {
			assert(s.creates <= 2)
			request: struct { config: struct { deliver_policy: string, opt_start_seq: u64 } }
			assert(json.unmarshal(msg.data, &request) == nil)
			defer delete(request.config.deliver_policy)
			assert(request.config.deliver_policy == ("new" if s.creates == 1 else "by_start_sequence") &&
				request.config.opt_start_seq == (0 if s.creates == 1 else 8), string(msg.data))
		}
		response, encode_err := json.marshal(struct { stream_name, name: string, delivered: struct { stream_seq: u64 } }{Stream, name, {7}})
		assert(encode_err == nil)
		defer delete(response)
		assert(nats.publish(c, msg.reply, response) == .None)
	}, &s)
	assert(err == .None)
	_, err = nats.subscribe(&peer, "$JS.API.CONSUMER.MSG.NEXT." + Stream + ".*", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.pulls += 1
		if s.once {
			request: struct { batch: int, no_wait: bool, expires: Maybe(time.Duration) }
			assert(json.unmarshal(msg.data, &request) == nil && request.batch == 2 && request.no_wait && request.expires == nil, string(msg.data))
		}
		// Withhold pull replies so the client can reconnect or run out of time.
	}, &s)
	assert(err == .None)
	_, err = nats.subscribe(&peer, "$JS.API.CONSUMER.DELETE." + Stream + ".*", proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
		(^State)(data).deletes += 1 // Cleanup is still pending when the caller releases its allocator.
	}, &s)
	assert(err == .None)
	flush(&peer)
	message := proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("unexpected ordered message") }
	done := proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
		s := (^State)(data)
		s.done += 1
		s.err = e
	}
	for mode in 0..=3 {
		s = {}
		c: nats.Connection
		connect(&c, endpoint)
		budget :: 160 * time.Millisecond
		start := time.tick_now()
		id, start_err := js.ordered_consume(&c, Stream, 1, message, done, &s, expires = 5 * time.Millisecond, timeout = budget)
		assert(start_err == .None)
		if mode == 0 {
			assert(js.ordered_stop(&c, id) == .None && s.done == 1 && s.err == js.Error(nats.Error.Cancelled))
		} else {
			for s.creates == 0 { assert(nbio.tick(time.Millisecond) == nil) }
			flush(&peer) // The first 10008 reply has been sent.
			assert(nbio.tick(5 * time.Millisecond) == nil && s.done == 0 && s.creates == 1)
			if mode == 1 {
				close(&c)
				assert(s.done == 1 && s.err == js.Error(nats.Error.Disconnected))
				// The old retry must not observe this new session at the same address.
				connect(&c, endpoint)
				until := time.tick_add(time.tick_now(), 65 * time.Millisecond)
				for time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(5 * time.Millisecond) == nil) }
				assert(s.creates == 1 && s.done == 1)
			} else if mode == 2 {
				assert(js.ordered_stop(&c, id) == .None && s.done == 1 && s.err == js.Error(nats.Error.Cancelled))
			} else {
				s.failed_create = true
				for s.done == 0 && time.tick_since(start) < budget + 35 * time.Millisecond { assert(nbio.tick(time.Millisecond) == nil) }
				assert(s.done == 1 && s.err == js.Error(nats.Error.Timeout) && s.creates == 2 && s.pulls == 1,
					fmt.tprintf("ordered recovery: %v after %v", s, time.tick_since(start)))
			}
		}
		close(&c)
		flush(&peer)
		assert(js.ordered_stop(&c, id) == .Invalid_Argument && s.done == 1)
	}
	fmt.println("PASS: ordered CREATE cancellation, close/reuse and stop during backoff, transient 10008 and shared recovery deadline")

	for expire in ([2]bool{false, true}) {
		s = {failed_create = true, once = true}
		finite: nats.Connection
		assert(nats.connect(&finite, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 1,
			delay = proc(_: int, _: rawptr) -> time.Duration { return time.Millisecond }}) == .None)
		wait_for_ready(&finite)
		Budget :: 600 * time.Millisecond
		start := time.tick_now()
		id, start_err := js.ordered_fetch_no_wait(&finite, Stream, 2, message, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
			s := (^State)(data)
			assert(result.received == 0 && result.end == .Failed && s.done == 0)
			s.err = result.error
			s.done += 1
		}, &s, {start = .New}, timeout = Budget)
		assert(start_err == .None)
		for s.pulls == 0 && s.done == 0 { assert(nbio.tick(time.Millisecond) == nil) }
		assert(s.pulls == 1 && s.creates == 1 && s.done == 0)
		// Spend half the original budget before reconnect, then withhold the replacement reply too.
		for expire && s.done == 0 && time.tick_since(start) < Budget / 2 { assert(nbio.tick(time.Millisecond) == nil) }
		assert(s.done == 0 && nats.force_reconnect(&finite) == .None)
		for s.pulls < 2 && s.done == 0 { assert(nbio.tick(time.Millisecond) == nil) }
		assert(s.pulls == 2 && s.creates == 2 && s.done == 0 && nats.stats(&finite).reconnects == 1)
		if expire {
			latest := Budget + 150 * time.Millisecond // A reset at reconnect would allow at least 900 ms.
			for s.done == 0 && time.tick_since(start) < latest { assert(nbio.tick(time.Millisecond) == nil) }
			elapsed := time.tick_since(start)
			assert(s.done == 1 && s.err == js.Error(nats.Error.Timeout) && elapsed >= Budget && elapsed < latest,
				fmt.tprintf("one-shot Ordered deadline: %v after %v", s, elapsed))
		} else {
			assert(js.ordered_stop(&finite, id) == .None && s.done == 1 && s.err == js.Error(nats.Error.Cancelled))
		}
		assert(js.ordered_stop(&finite, id) == .Invalid_Argument)
		close(&finite)
		flush(&peer)
		assert(s.done == 1)
	}
	fmt.println("PASS: one-shot Ordered preserves the confirmed New boundary and original deadline across reconnect")

	s = {failed_create = true}
	connection_tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&connection_tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&connection_tracker)
	connection_tracker.bad_free_callback = mem.tracking_allocator_bad_free_callback_add_to_array
	context.allocator = mem.tracking_allocator(&connection_tracker)
	c: nats.Connection
	assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 1, wait = 50 * time.Millisecond}) == .None)
	wait_for_ready(&c)
	second: State
	Overlap :: struct { result: ^State, tracker: ^mem.Tracking_Allocator, other: js.Ordered_ID }
	{
		tracker: mem.Tracking_Allocator
		mem.tracking_allocator_init(&tracker, context.allocator)
		defer mem.tracking_allocator_destroy(&tracker)
		overlap := Overlap{result = &s, tracker = &tracker}
		a: js.Ordered_ID
		{
			context.allocator = mem.tracking_allocator(&tracker)
			a, err = js.ordered_consume(&c, Stream, 1, message, proc(c: ^nats.Connection, err: js.Error, data: rawptr) {
				state := (^Overlap)(data)
				assert(len(state.tracker.allocation_map) == 0, "the handle's allocator must be free before completion")
				state.result.done += 1
				state.result.err = err
				assert(js.ordered_stop(c, state.other) == .None)
			}, &overlap)
		}
		assert(err == .None)
		overlap.other, err = js.ordered_consume(&c, Stream, 1, message, done, &second)
		assert(err == .None)
		until := time.tick_add(time.tick_now(), js.DEFAULT_TIMEOUT)
		for s.pulls < 2 && time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(time.Millisecond) == nil) }
		assert(s.pulls == 2 && s.done == 0 && second.done == 0)
		{
			context.allocator = mem.tracking_allocator(&tracker)
			assert(js.ordered_stop(&c, a) == .None)
		}
		assert(s.done == 1 && s.err == js.Error(nats.Error.Cancelled))
		assert(second.done == 1 && second.err == js.Error(nats.Error.Cancelled))
	}
	flush(&c)
	flush(&peer)
	assert(s.deletes == 2 && s.done == 1 && second.done == 1)
	close(&c)
	assert(len(connection_tracker.bad_free_array) == 0, "close must not free the heap-owned inbox or SUB through the connection allocator")
	context.allocator = connection_tracker.backing
	fmt.println("PASS: reentrant Ordered completion and cross-allocator connection close")
}

integration_ordered_shutdown :: proc(endpoint: net.Endpoint) {
	Budget :: 800 * time.Millisecond
	Result :: struct { messages, done: int, err: js.Error, delivered: time.Tick }
	r: Result
	c: nats.Connection
	assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 1,
		delay = proc(_: int, _: rawptr) -> time.Duration { return 500 * time.Millisecond }}) == .None)
	wait_for_ready(&c)
	_, err := js.ordered_consume(&c, "SHUTDOWN", 2, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		assert(r.messages == 0 && string(msg.data) == "x")
		r.messages += 1
		r.delivered = time.tick_now()
	}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
		r := (^Result)(data)
		r.done += 1
		r.err = err
	}, &r, expires = 50 * time.Millisecond, timeout = Budget)
	assert(err == .None)
	start := time.tick_now()
	for r.done == 0 && time.tick_since(start) < 2 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(r.messages == 1 && r.done == 1 && r.err == js.Error(nats.Error.Timeout), fmt.tprintf("ordered shutdown: %v", r))
	elapsed := time.tick_since(r.delivered)
	// Reusing the budget ends near 800 ms; restarting it after reconnect takes at least 1300 ms.
	assert(elapsed >= Budget && elapsed < 1100 * time.Millisecond, fmt.tprintf("ordered shutdown budget: %v", elapsed))
	assert(c.state == .Ready)
	close(&c)
	assert(r.done == 1)
	fmt.println("PASS: Ordered handles 409 before disconnect and keeps the recovery deadline after reconnect")
}

integration_jetstream_replicas :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	Stream :: "REPLICATED"
	Probe :: struct { result: JS_Result, size: i64, replicas: int }
	handler := proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
		p := (^Probe)(data)
		if err == nil {
			assert(info.config.name == Stream)
			p.size, p.replicas = info.config.max_msg_size, info.config.num_replicas
		}
		js_result(&p.result, err)
	}
	config := js.Stream_Config{name = Stream, subjects = {"jet.replicated"}, max_msg_size = 2048, num_replicas = 3}
	// A follower can report the metadata election before the leader can serve
	// requests or place all three replicas. Retry only this identical CREATE
	// (safe if the previous request succeeded without a reply), within one budget.
	deadline := time.tick_add(time.tick_now(), js.DEFAULT_TIMEOUT)
	p: Probe
	for remaining := js.DEFAULT_TIMEOUT; remaining > 0; remaining = time.tick_diff(time.tick_now(), deadline) {
		p = {}
		_, err := js.stream_create(&c, config, handler, &p, timeout = min(remaining, time.Second))
		assert(err == .None, "start R3 stream create")
		assert(nbio.run_until(&p.result.done) == nil && p.result.done, "wait for R3 stream create")
		// 10005: no suitable peers. 10008: cluster temporarily unavailable.
		retry := p.result.err == .Timeout || p.result.err == .No_Responders || p.result.api_code == 10005 || p.result.api_code == 10008
		if !retry { break }
		time.sleep(min(max(time.tick_diff(time.tick_now(), deadline), 0), 50 * time.Millisecond))
	}
	js_wait(&p.result) // R3 create readiness; surface the last result if the budget expired.
	assert(p.replicas == 3 && p.size == 2048)
	p = {}
	config.num_replicas, config.max_msg_size = 0, 1024
	id, start := js.stream_update(&c, config, handler, &p)
	assert(id == 0 && start == .Invalid_Argument && !p.result.done)
	_, err := js.stream_info(&c, Stream, handler, &p)
	assert(err == .None)
	js_wait(&p.result)
	assert(p.replicas == 3 && p.size == 2048)
	config.num_replicas = p.replicas
	p = {}
	_, err = js.stream_update(&c, config, handler, &p)
	assert(err == .None)
	js_wait(&p.result)
	p = {}
	_, err = js.stream_info(&c, Stream, handler, &p)
	assert(err == .None)
	js_wait(&p.result)
	assert(p.replicas == 3 && p.size == 1024)
	fmt.println("PASS: replacing stream limits preserves explicitly selected replicas on an R3 stream")
	integration_consumer_stepdown(&c)
}

integration_jetstream :: proc(endpoint: net.Endpoint, mode: string) {
	c: nats.Connection
	if mode == "reconnect" {
		assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 10, wait = 50 * time.Millisecond}) == .None)
		wait_for_ready(&c)
		Ordered_Probe :: struct { id: js.Ordered_ID, received, completions: int, first, done: bool }
		ordered: Ordered_Probe
		ordered_err: nats.Error
		ordered.id, ordered_err = js.ordered_consume(&c, JS_Stream, 4, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			p := (^Ordered_Probe)(data)
			p.received += 1
			if p.received == 1 {
				assert(string(msg.data) == "from go" && nats.stats(c).reconnects == 0)
				p.first = true
			} else {
				assert(p.received == 2 && string(msg.data) == "after restart" && nats.stats(c).reconnects == 1)
				assert(js.ordered_stop(c, p.id) == .None && !p.done)
			}
		}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
			p := (^Ordered_Probe)(data)
			assert(p.received == 2 && !p.done && err == js.Error(nats.Error.Cancelled), fmt.tprintf("ordered shutdown completion: %v", err))
			p.completions += 1
			p.done = true
		}, &ordered, options = {start_sequence = 7}, expires = 4 * time.Second)
		assert(ordered_err == .None && nbio.run_until(&ordered.first) == nil && ordered.first)
		pulls: Failover_Pulls
		start_failover_pulls(&c, &pulls, 1)
		delete(wait_for_pulls(&c))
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
		finish_failover_pulls(&c, &pulls)
		fmt.println("PASS: consume and pending Messages Next resumed after graceful broker restart")
		waiting = {}
		_, start_err = js.next_no_wait(&c, JS_Stream, JS_Consumer, js_message, js_done, &waiting)
		assert(start_err == .None)
		js_wait_batch(&c, &waiting, .Exhausted)
		js_send(&c, "after restart", 8)
		after := JS_Batch{expected = {"after restart"}}
		_, start_err = js.next(&c, JS_Stream, JS_Consumer, js_message, js_done, &after)
		assert(start_err == .None)
		js_wait_batch(&c, &after, .Filled)
		assert(nbio.run_until(&ordered.done) == nil && ordered.done && ordered.completions == 1)
		r: JS_Result
		_, err := js.consumer_delete(&c, JS_Stream, JS_Consumer, js_delete_result, &r)
		assert(err == .None)
		js_wait(&r)
		r = {}
		_, err = js.stream_delete(&c, JS_Stream, js_delete_result, &r)
		assert(err == .None)
		js_wait(&r)
		close(&c)
		fmt.println("PASS: ordered cursor resumed after graceful broker restart without replay or extra completion")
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
	integration_jetstream_ordered(&c, endpoint)
	integration_jetstream_push(&c)
	integration_jetstream_push_reconnect(endpoint)
	integration_jetstream_pull(&c)
	integration_jetstream_consume(&c)
	integration_jetstream_messages_reconnect(&c, endpoint)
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
	id, start := js.stream_update(&c, {name = JS_Stream, subjects = {JS_Subject}, max_msg_size = 1024}, js_stream_result, &r)
	assert(id == 0 && start == .Invalid_Argument && !r.done)
	_, err = js.stream_update(&c, {name = JS_Stream, subjects = {JS_Subject}, max_msg_size = 1024, num_replicas = 1},
		proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			if err == nil { assert(info.config.name == JS_Stream && info.config.max_msg_size == 1024 && info.config.num_replicas == 1) }
			js_result(data, err)
		}, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_create(&c, JS_Stream, {name = JS_Consumer, filter_subject = "jet.*"}, js_consumer_result, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_update(&c, JS_Stream, {name = "MISSING"}, js_consumer_result, &r)
	assert(err == .None)
	js_wait(&r, 10149)
	r = {}
	_, err = js.consumer_update(&c, JS_Stream, {name = JS_Consumer, filter_subject = "jet.*", max_deliver = 10}, js_consumer_result, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_info(&c, JS_Stream, JS_Consumer, proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		if err == nil { assert(info.config.max_deliver == 10 && info.config.filter_subject == "jet.*") }
		js_result(data, err)
	}, &r)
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
	for sequence in ([2]u64{2, 0}) {
		r = {}
		_, err = js.stream_get_message(&c, JS_Stream, proc(_: ^nats.Connection, message: js.Stored_Message, err: js.Error, data: rawptr) {
			if err == nil {
				assert(message.subject == JS_Subject && message.created != "")
				if message.revision == 2 {
					header, found := nats.header_value({headers = message.headers}, "X-Probe")
					assert(len(message.value) == 0 && found && header == "empty", fmt.tprintf("stored headers: %q, value: %q", message.headers, message.value))
				}
				else { assert(message.revision == 3 && string(message.value) == "third") }
				(^JS_Result)(data).sequence = message.revision
			}
			js_result(data, err)
		}, &r, sequence = sequence, last_by_subject = JS_Subject if sequence == 0 else "")
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == (3 if sequence == 0 else sequence))
	}
	r = {}
	_, err = js.account_info(&c, proc(_: ^nats.Connection, info: js.Account_Info, err: js.Error, data: rawptr) {
		if err == nil {
			api, found := info.api.?
			assert(info.streams == 1 && info.consumers == 1 && info.storage > 0 && found && api.total > 1 && api.errors > 0)
		}
		js_result(data, err)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	integration_jetstream_management(&c)
	r = {}
	_, err = js.stream_purge(&c, JS_Stream, proc(_: ^nats.Connection, result: js.Purge_Result, err: js.Error, data: rawptr) {
		if err == nil { assert(result.success && result.purged == 0) }
		js_result(data, err)
	}, &r, filter = "jet.unused")
	assert(err == .None)
	js_wait(&r)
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
	r = {}
	_, err = js.stream_delete_message(&c, JS_Stream, 2, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_get_message(&c, JS_Stream, proc(_: ^nats.Connection, _: js.Stored_Message, err: js.Error, data: rawptr) {
		js_result(data, err)
	}, &r, sequence = 2)
	assert(err == .None)
	js_wait(&r, 10037)
	js_send(&c, "from odin", 6)
	fmt.println("PASS: full, partial, empty and concurrent pulls; deadline, cancellation, redelivery, headers and PubAck dedup")
}

integration_jetstream_ordered :: proc(c: ^nats.Connection, endpoint: net.Endpoint) {
	Stream :: "ORDERED_PROBE"
	Match :: "ordered.keep"
	Skip :: "ordered.skip"
	r: JS_Result
	_, err := js.stream_create(c, {name = Stream, subjects = {"ordered.*"}, storage = .Memory}, proc(_: ^nats.Connection, _: js.Stream_Info, e: js.Error, data: rawptr) { js_result(data, e) }, &r)
	assert(err == .None)
	js_wait(&r)
	ack := proc(_: ^nats.Connection, a: js.Pub_Ack, e: js.Error, data: rawptr) {
		assert(e == nil && a.stream == Stream)
		(^JS_Result)(data).sequence = a.sequence
		js_result(data, e)
	}
	start_time: time.Time
	for subject, i in ([4]string{Match, Match, Skip, Match}) {
		if i == 2 { start_time = time.now() }
		r = {}
		_, err = js.publish(c, subject, {byte(i+1)}, ack, &r, headers = {{"X-Ordinal", fmt.tprintf("%d", i+1)}})
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == u64(i+1))
	}
	Ordered_Batch :: struct {
		id: js.Ordered_ID,
		expected: []byte,
		count: int,
		result: js.Fetch_Result,
		done, first, cancel: bool,
	}
	message := proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		b := (^Ordered_Batch)(data)
		assert(b.count < len(b.expected) && len(msg.data) == 1 && msg.data[0] == b.expected[b.count],
			fmt.tprintf("ordered delivery %v at %d; expected %v", msg.data, b.count, b.expected))
		b.count += 1
		b.first = true
		if b.cancel { assert(js.ordered_stop(c, b.id) == .None && !b.done) }
	}
	done := proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
		b := (^Ordered_Batch)(data)
		assert(!b.done && result.received == b.count)
		b.result, b.done = result, true
	}
	for tc in ([6]struct { options: js.Ordered_Options, expected: []byte, batch: int, wait, cancel: bool }{
		{{start = .All}, {1, 2}, 2, false, false},
		{{start = .Last}, {4}, 1, false, false},
		{{start = .New}, {}, 1, false, false},
		{{start = .Last_Per_Subject}, {3, 4}, 3, false, false},
		{{start = .By_Start_Time, start_time = start_time}, {3, 4}, 3, true, false},
		{{start_sequence = 2, filter_subject = Match}, {2}, 2, false, true},
	}) {
		b := Ordered_Batch{expected = tc.expected, cancel = tc.cancel}
		if tc.wait {
			b.id, err = js.ordered_fetch(c, Stream, tc.batch, message, done, &b, tc.options, expires = 40 * time.Millisecond)
		} else {
			b.id, err = js.ordered_fetch_no_wait(c, Stream, tc.batch, message, done, &b, tc.options)
		}
		assert(err == .None && nbio.run_until(&b.done) == nil && b.done)
		expected_end := js.Fetch_End.Failed if tc.cancel else (.Filled if len(tc.expected) == tc.batch else .Exhausted)
		expected_err := js.Error(nats.Error.Cancelled) if tc.cancel else nil
		assert(b.count == len(tc.expected) && b.result.end == expected_end && b.result.error == expected_err,
			fmt.tprintf("ordered %v got %v, wanted %v with %v", tc.options.start, b.result, expected_end, tc.expected))
		assert(js.ordered_stop(c, b.id) == .Invalid_Argument)
	}
	for options in ([3]js.Ordered_Options{{start = .New, start_sequence = 1}, {start = .By_Start_Time}, {start_time = start_time}}) {
		id, invalid := js.ordered_fetch_no_wait(c, Stream, 1, message, done, options = options)
		assert(id == 0 && invalid == .Invalid_Argument)
	}
	fmt.println("PASS: ordered one-shot pulls, start policies, partial and empty results, callback cancellation")

	State :: struct { id: js.Ordered_ID, count: int, initial, done: bool }
	s: State
	s.id, err = js.ordered_consume(c, Stream, 4, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		value, found := nats.header_value(msg, "X-Ordinal")
		expected := [3]string{"2", "4", "5"}
		assert(s.count < len(expected) && found && value == expected[s.count] && msg.subject == Match && len(msg.data) == 0)
		s.count += 1
		if s.count == 2 { s.initial = true }
		if s.count == 3 {
			assert(js.ordered_stop(c, s.id) == .None)
			assert(!s.done)
		}
	}, proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(!s.done && e == js.Error(nats.Error.Cancelled) && s.count == 3, fmt.tprintf("ordered result: %v", e))
		s.done = true
	}, &s, options = {filter_subject = Match, start_sequence = 2, headers_only = true}, expires = 300 * time.Millisecond)
	assert(err == .None && nbio.run_until(&s.initial) == nil && s.count == 2)
	name: [32]byte
	r = {}
	Check :: struct { name: ^[32]byte, result: ^JS_Result }
	check := Check{&name, &r}
	_, err = js.consumer_names(c, Stream, 0, proc(_: ^nats.Connection, page: js.Names_Page, e: js.Error, data: rawptr) {
		check := (^Check)(data)
		assert(e == nil && len(page.consumers) == 1 && len(page.consumers[0]) == len(check.name))
		copy(check.name[:], page.consumers[0])
		js_result(check.result, e)
	}, &check)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_delete(c, Stream, string(name[:]), js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.publish(c, Match, {5}, ack, &r, headers = {{"X-Ordinal", "5"}})
	assert(err == .None)
	js_wait(&r)
	assert(r.sequence == 5 && nbio.run_until(&s.done) == nil && s.done)
	assert(js.ordered_stop(c, s.id) == .Invalid_Argument)
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for {
		r = {}
		_, err = js.consumer_names(c, Stream, 0, proc(_: ^nats.Connection, page: js.Names_Page, e: js.Error, data: rawptr) {
			assert(e == nil)
			(^JS_Result)(data).count = u64(page.total)
			js_result(data, e)
		}, &r)
		assert(err == .None)
		js_wait(&r)
		if r.count == 0 { break }
		assert(time.tick_diff(time.tick_now(), deadline) > 0, "ordered consumer was not deleted")
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	// Insert a competing one-message pull before the ordered pull renews.
	// The latter sees delivery sequence 3 and must replay 2 before exposing 3.
	Gap :: struct { id: js.Ordered_ID, count: int, stolen, done: bool }
	g: Gap
	g.id, err = js.ordered_consume(c, Stream, 1, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		g := (^Gap)(data)
		g.count += 1
		assert(len(msg.data) == 1 && msg.data[0] == byte(g.count))
		if g.count == 1 {
			marker :: "." + Stream + "."
			at := strings.index(msg.reply, marker)
			assert(at >= 0)
			ack_tail := msg.reply[at+len(marker):]
			reader, found := strings.split_by_byte_iterator(&ack_tail, '.')
			assert(found && reader != "")
			_, err := js.next(c, Stream, reader, proc(_: ^nats.Connection, m: nats.Message, data: rawptr) {
				assert(len(m.data) == 1 && m.data[0] == 2)
				(^Gap)(data).stolen = true
			}, proc(_: ^nats.Connection, r: js.Fetch_Result, _: rawptr) { assert(r.end == .Filled && r.error == nil) }, g)
			assert(err == .None)
		} else if g.count == 3 { assert(js.ordered_stop(c, g.id) == .None) }
	}, proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
		g := (^Gap)(data)
		assert(!g.done && g.count == 3 && g.stolen && e == js.Error(nats.Error.Cancelled))
		g.done = true
	}, &g, expires = 5 * time.Millisecond, timeout = 40 * time.Millisecond)
	assert(err == .None && nbio.run_until(&g.done) == nil && g.done)
	reader: nats.Connection
	assert(nats.connect(&reader, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 2,
		delay = proc(_: int, _: rawptr) -> time.Duration { return 250 * time.Millisecond }}) == .None)
	wait_for_ready(&reader)
	s = {}
	s.id, err = js.ordered_consume(&reader, Stream, 4, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.count += 1
		assert(s.count <= 7 && len(msg.data) == 1 && msg.data[0] == byte(s.count))
		if s.count == 5 { s.initial = true }
		if s.count == 6 { assert(nats.stats(c).reconnects == 1) }
		if s.count == 7 {
			nats.close(c) // Detaches the current pull before its callback returns.
			assert(js.ordered_stop(c, s.id) == .None)
			assert(!s.done)
		}
	}, proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
		s := (^State)(data)
		assert(!s.done && s.count == 7 && e == js.Error(nats.Error.Cancelled))
		s.done = true
	}, &s)
	assert(err == .None && nbio.run_until(&s.initial) == nil && s.count == 5)
	assert(nats.force_reconnect(&reader) == .None)
	for i in 6..=8 {
		r = {}
		_, err = js.publish(c, Match, {byte(i)}, ack, &r)
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == u64(i) && reader.state != .Ready)
	}
	assert(nbio.run_until(&s.done) == nil && s.done)
	assert(s.count == 7) // Stop suppressed the rest of the available batch.
	close(&reader)
	assert(nats.connect(&reader, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 2,
		delay = proc(_: int, _: rawptr) -> time.Duration { return 250 * time.Millisecond }}) == .None)
	wait_for_ready(&reader)
	finite := Ordered_Batch{expected = {8, 9, 10}}
	finite.id, err = js.ordered_fetch(&reader, Stream, 3, message, done, &finite, {start_sequence = 8})
	assert(err == .None && nbio.run_until(&finite.first) == nil && finite.count == 1 && !finite.done)
	assert(nats.force_reconnect(&reader) == .None)
	for i in 9..=10 {
		r = {}
		_, err = js.publish(c, Match, {byte(i)}, ack, &r)
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == u64(i) && reader.state != .Ready)
	}
	assert(nbio.run_until(&finite.done) == nil && finite.done && finite.count == 3 &&
		finite.result == js.Fetch_Result{3, .Filled, nil} && nats.stats(&reader).reconnects == 1)
	assert(js.ordered_stop(&reader, finite.id) == .Invalid_Argument)
	last := Ordered_Batch{}
	last.id, err = js.ordered_fetch(&reader, Stream, 1, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		b := (^Ordered_Batch)(data)
		assert(b.count == 0 && len(msg.data) == 1 && msg.data[0] == 10)
		b.count += 1
		assert(nats.force_reconnect(c) == .None && !b.done)
	}, done, &last, {start_sequence = 10})
	assert(err == .None && nbio.run_until(&last.done) == nil && last.done)
	assert(last.result == js.Fetch_Result{1, .Filled, nil}, fmt.tprintf("Ordered reconnect in final callback: %v", last.result))
	assert(js.ordered_stop(&reader, last.id) == .Invalid_Argument)
	wait_for_ready(&reader)
	assert(nats.stats(&reader).reconnects == 2)
	close(&reader)
	r = {}
	_, err = js.stream_delete(c, Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: continuous and one-shot ordered recovery; filtering, headers and callback stop")
}

integration_jetstream_push :: proc(c: ^nats.Connection) {
	Stream :: "PUSH_PROBE"
	Reader :: "PUSH_READER"
	Subject :: "probe.push.source"
	Deliver :: "probe.push.delivery"
	r: JS_Result
	_, err := js.stream_create(c, {name = Stream, subjects = {Subject}, storage = .Memory}, proc(_: ^nats.Connection, _: js.Stream_Info, e: js.Error, data: rawptr) { js_result(data, e) }, &r)
	assert(err == .None)
	js_wait(&r)
	State :: struct { acked, timeouts: int, bound: bool }
	s: State
	binding: js.Push_Binding
	config := js.Consumer_Config{name = Reader, deliver_subject = Deliver, flow_control = true, idle_heartbeat = 100 * time.Millisecond}
	on_message := proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert((^State)(data).bound)
		assert(len(msg.data) == 600 * 1024 && msg.data[0] == 42 && msg.data[len(msg.data)-1] == 99)
		_, ack_err := js.ack_confirmed(c, msg.reply, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^State)(data).acked += 1
		}, data)
		assert(ack_err == .None)
	}
	on_timeout := proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .Timeout)
		(^State)(data).timeouts += 1
	}
	flow_replied := false
	sid, sub_err := nats.subscribe(c, "$JS.FC.>", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert(len(msg.data) == 0 && msg.headers == "" && msg.reply == "")
		(^bool)(data)^ = true
	}, &flow_replied)
	assert(sub_err == .None)
	info := proc(_: ^nats.Connection, value: js.Consumer_Info, e: js.Error, data: rawptr) {
		assert(e == nil && value.name == Reader && value.config.deliver_subject == Deliver)
		assert(value.config.flow_control && value.config.idle_heartbeat == 100 * time.Millisecond)
		js_result(data, e)
	}
	r = {}
	_, err = js.consumer_create(c, Stream, {name = Reader, deliver_subject = "probe.*"}, info, &r)
	assert(err == .Invalid_Argument && !r.done)
	_, err = js.consumer_create(c, Stream, {name = Reader, idle_heartbeat = config.idle_heartbeat}, info, &r)
	assert(err == .Invalid_Argument && !r.done)
	_, err = js.consumer_create(c, Stream, config, info, &r)
	assert(err == .None)
	js_wait(&r)
	_, err = js.push_bind(&binding, c, Stream, Reader, "", on_message, on_timeout,
		proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
			s := (^State)(data)
			assert(e == nil && !s.bound)
			s.bound = true
		}, &s)
	assert(err == .None && nbio.run_until(&s.bound) == nil && s.bound)
	// Cross the broker's initial flow-control window.
	payload := make([]byte, 600 * 1024)
	defer delete(payload)
	payload[0], payload[len(payload)-1] = 42, 99
	for i in 1..=4 {
		payload[1] = byte(i - 1)
		r = {}
		_, err = js.publish(c, Subject, payload, proc(_: ^nats.Connection, ack: js.Pub_Ack, e: js.Error, data: rawptr) {
			assert(e == nil && ack.stream == Stream)
			(^JS_Result)(data).sequence = ack.sequence
			js_result(data, e)
		}, &r)
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == u64(i))
	}
	started := time.tick_now()
	for time.tick_since(started) < 450 * time.Millisecond { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.acked == 4 && flow_replied && s.timeouts == 0)
	assert(nats.unsubscribe(c, sid) == .None)

	probe: js.Push_Binding
	no_delivery := proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("rejected bind received data") }
	r = {}
	_, err = js.push_bind(&probe, c, Stream, Reader, "", no_delivery, nil,
		proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
			assert(e == js.Error(js.Client_Error.Push_Already_Bound))
			js_result(data, nil)
		}, &r)
	assert(err == .None)
	js_wait(&r)
	// The request inbox was warmed above. Only per-bind allocations belong to this tracker.
	tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&tracker)
	Cancel_Probe :: struct { tracker: ^mem.Tracking_Allocator, calls: int }
	cancelled := Cancel_Probe{tracker = &tracker}
	cancel_id: nats.Request_ID
	{
		context.allocator = mem.tracking_allocator(&tracker)
		cancel_id, err = js.push_bind(&probe, c, Stream, Reader, "", no_delivery, nil,
			proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
				p := (^Cancel_Probe)(data)
				p.calls += 1
				assert(e == js.Error(nats.Error.Cancelled))
				assert(len(p.tracker.allocation_map) == 0, "bind allocations must be released before callback")
			}, &cancelled)
	}
	assert(cancelled.calls == 0)
	assert(err == .None && len(tracker.allocation_map) > 0 && nats.cancel_request(c, cancel_id) == .None)
	assert(cancelled.calls == 1)
	assert(js.push_stop(&probe) == .None)

	queue := js.Consumer_Config{name = "QUEUE_READER", deliver_subject = "probe.push.queue", deliver_group = "workers"}
	queued: [5]int
	worker: [2]js.Push_Binding
	Worker_State :: struct { queued: ^[5]int, bound: bool }
	workers := [2]Worker_State{{queued = &queued}, {queued = &queued}}
	receive := proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		w := (^Worker_State)(data)
		assert(w.bound)
		id := int(msg.data[1])
		assert(id >= 0 && id < 5)
		w.queued[id] += 1
		assert(js.ack(c, msg.reply) == .None)
	}
	invalid := queue
	invalid.idle_heartbeat = config.idle_heartbeat
	assert(js.push_start(&worker[0], c, invalid, receive, nil, &workers[0]) == .Invalid_Argument)
	queue_info := proc(_: ^nats.Connection, value: js.Consumer_Info, e: js.Error, data: rawptr) {
		assert(e == nil && value.config.deliver_group == "workers")
		js_result(data, e)
	}
	r = {}
	_, err = js.consumer_create(c, Stream, invalid, queue_info, &r)
	assert(err == .Invalid_Argument && !r.done)
	_, err = js.consumer_create(c, Stream, queue, queue_info, &r)
	assert(err == .None)
	js_wait(&r)
	for group in ([2]string{"wrong-workers", ""}) {
		r = {}
		_, err = js.push_bind(&worker[0], c, Stream, queue.name, group, no_delivery, nil,
			proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
				assert(e == js.Error(js.Client_Error.Push_Group_Mismatch))
				js_result(data, nil)
			}, &r)
		assert(err == .None)
		js_wait(&r)
	}
	for &member, i in worker {
		id, start_err := js.push_bind(&member, c, Stream, queue.name, queue.deliver_group, receive, nil,
			proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
				w := (^Worker_State)(data)
				assert(e == nil && !w.bound)
				w.bound = true
			}, &workers[i])
		assert(id != 0 && start_err == .None)
		assert(js.push_start(&member, c, queue, receive, nil, &workers[i]) == .Invalid_State)
		assert(nbio.run_until(&workers[i].bound) == nil && workers[i].bound)
	}
	Updated_Ack_Wait :: 7 * time.Second
	queue.ack_wait = Updated_Ack_Wait
	r = {}
	_, err = js.consumer_update(c, Stream, queue, queue_info, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_info(c, Stream, queue.name, proc(_: ^nats.Connection, value: js.Consumer_Info, e: js.Error, data: rawptr) {
		assert(e == nil && value.config.ack_wait == Updated_Ack_Wait && value.config.deliver_group == "workers")
		js_result(data, e)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	payload[1] = 4
	r = {}
	_, err = js.publish(c, Subject, payload, proc(_: ^nats.Connection, ack: js.Pub_Ack, e: js.Error, data: rawptr) {
		assert(e == nil && ack.stream == Stream && ack.sequence == 5)
		js_result(data, e)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	started = time.tick_now()
	for time.tick_since(started) < 250 * time.Millisecond { assert(nbio.tick(time.Millisecond) == nil) }
	assert(queued == ([5]int{1, 1, 1, 1, 1}), "each message must reach one group member, including after update")
	for &member in worker { assert(js.push_stop(&member) == .None) }

	r = {}
	_, err = js.stream_delete(c, Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	started = time.tick_now()
	for time.tick_since(started) < 450 * time.Millisecond { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.timeouts == 1)
	assert(cancelled.calls == 1, "the cancelled bind must not complete again while processing broker traffic")
	assert(js.push_stop(&binding) == .None)
	fmt.println("PASS: push delivery, queue competition, confirmed ACK, flow-control reply and idle heartbeat timeout")
}

integration_jetstream_push_reconnect :: proc(endpoint: net.Endpoint) {
	Budget :: 400 * time.Millisecond
	State :: struct { binding: js.Push_Binding, fired: int, reconnected: bool, ready_at: time.Tick }
	s: State
	c: nats.Connection
	nats.set_lifecycle_handler(&c, proc(_: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
		if event != .Reconnected { return }
		s := (^State)(data)
		assert(!s.reconnected)
		s.reconnected = true
		s.ready_at = time.tick_now()
		// Hold the event loop until the new session's budget has elapsed, so the
		// first watchdog check to see Ready cannot depend on timer phase.
		time.sleep(Budget + 25 * time.Millisecond)
	}, &s)
	assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 2,
		delay = proc(_: int, _: rawptr) -> time.Duration { return 20 * time.Millisecond }}) == .None)
	wait_for_ready(&c)
	defer close(&c)
	assert(js.push_start(&s.binding, &c, {deliver_subject = "probe.push.silent", idle_heartbeat = Budget / 2},
		proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("silent delivery subject received data") },
		proc(c: ^nats.Connection, err: nats.Error, data: rawptr) {
			s := (^State)(data)
			assert(s.reconnected && c.state == .Ready && err == .Timeout)
			assert(time.tick_since(s.ready_at) >= Budget)
			s.fired += 1
			assert(js.push_stop(&s.binding) == .None)
		}, &s) == .None)
	assert(nats.force_reconnect(&c) == .None)
	started := time.tick_now()
	for !s.reconnected && time.tick_since(started) < 2 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.reconnected)
	started = time.tick_now()
	for s.fired == 0 && time.tick_since(started) < Budget / 2 { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.fired == 1, "the overdue watchdog must not start a second heartbeat budget")
	started = time.tick_now()
	for time.tick_since(started) < Budget + 50 * time.Millisecond { assert(nbio.tick(time.Millisecond) == nil) }
	assert(s.fired == 1)
	fmt.println("PASS: push watchdog measures from reconnect Ready and can stop from its timeout callback")
}

integration_jetstream_push_script :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	binding: js.Push_Binding
	received := 0
	assert(js.push_start(&binding, &c, {deliver_subject = "probe.push.wire", idle_heartbeat = 100 * time.Millisecond, flow_control = true},
		proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			assert(len(msg.data) == 0 && strings.has_prefix(msg.reply, "$JS.ACK."))
			count := (^int)(data)
			count^ += 1
			assert(count^ <= 2)
			if count^ == 2 { assert(nats.drain(c, 2 * time.Second) == .None) }
		}, proc(_: ^nats.Connection, _: nats.Error, _: rawptr) { panic("heartbeat timed out during drain") }, &received) == .None)
	started := time.tick_now()
	for c.state != .Closed && time.tick_since(started) < 3 * time.Second { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.state == .Closed && c.error == .None && received == 2)
	assert(js.push_stop(&binding) == .None, "terminal close must clear the binding")
	fmt.println("PASS: distinct direct and stalled flow-control replies, status data, slow drain and terminal cleanup")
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
	Base_Subject :: "$JS.API.CONSUMER.CREATE." + JS_Stream + "." + Other_Consumer
	subscriptions: [2]nats.Subscription_ID
	observed: [2]int
	for subject, i in ([2]string{Base_Subject, Base_Subject + "." + JS_Subject}) {
		sid, err := nats.subscribe(c, subject, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
			assert(msg.reply != "")
			(^int)(data)^ += 1
		}, &observed[i])
		assert(err == .None)
		subscriptions[i] = sid
	}
	for row in ([7]struct { send: type_of(js.consumer_create), seconds, api_code: int, opt_in, scoped: bool }{
		{js.consumer_update, 2, 10149, true, true}, // Update must not create a consumer.
		{js.consumer_create, 2, 0, true, true},
		{js.consumer_create, 3, 10148, true, true}, // Create must not replace a different config.
		{js.consumer_update, 7, 0, true, true},
		{js.consumer_create_or_update, 11, 0, false, true},
		{js.consumer_update, 13, 0, false, false},
		{js.consumer_create, 13, 0, false, false},
	}) {
		r = {}
		before := nats.stats(c).out_messages
		previous := observed
		_, err := row.send(c, JS_Stream, {name = Other_Consumer, filter_subject = JS_Subject,
			ack_wait = time.Duration(row.seconds) * time.Second, filter_endpoint = row.opt_in}, proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
			if err == nil {
				assert(info.stream_name == JS_Stream && info.name == Other_Consumer && info.config.filter_subject == JS_Subject)
				(^JS_Result)(data).count = u64(info.config.ack_wait / time.Second)
			}
			js_result(data, err)
		}, &r, 5 * time.Second, {})
		assert(err == .None)
		js_wait(&r, row.api_code)
		assert((row.api_code != 0 || r.count == u64(row.seconds)) && nats.stats(c).out_messages == before + 1)
		flush(c)
		previous[int(row.scoped)] += 1
		assert(observed == previous)
	}
	for filter in ([2]string{"", "jet.*"}) {
		id, err := js.consumer_create(c, JS_Stream, {name = Other_Consumer, filter_subject = filter, filter_endpoint = true},
			proc(_: ^nats.Connection, _: js.Consumer_Info, _: js.Error, _: rawptr) { panic("invalid filter endpoint invoked callback") })
		assert(id == 0 && err == .Invalid_Argument)
	}
	for sid in subscriptions { assert(nats.unsubscribe(c, sid) == .None) }
	r = {}
	_, err := js.consumer_delete(c, JS_Stream, Other_Consumer, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: consumer actions preserve existing endpoints, support filter-scoped opt-in, and use one request")
}

integration_jetstream_management :: proc(c: ^nats.Connection) {
	Stream :: "PURGE"
	Other_Consumer :: "Z_OTHER"
	Purge_Subject :: "purge.match"
	Other_Subject :: "purge.other"
	stream_result := proc(_: ^nats.Connection, value: js.Stream_Info, err: js.Error, data: rawptr) {
		if err == nil { assert(value.config.name == Stream); (^JS_Result)(data).count = value.state.messages }
		js_result(data, err)
	}
	purge_result := proc(_: ^nats.Connection, value: js.Purge_Result, err: js.Error, data: rawptr) {
		if err == nil { assert(value.success); (^JS_Result)(data).count = value.purged }
		js_result(data, err)
	}
	r: JS_Result
	_, err := js.stream_create(c, {name = Stream, subjects = {Purge_Subject, Other_Subject}, deny_delete = true}, stream_result, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_create(c, JS_Stream, {name = Other_Consumer}, proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		if err == nil { assert(info.stream_name == JS_Stream && info.name == Other_Consumer) }
		js_result(data, err)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	for offset in 0..=2 {
		Page_Check :: struct { result: JS_Result, offset: int, consumer: bool }
		page_result := proc(_: ^nats.Connection, page: js.Names_Page, err: js.Error, data: rawptr) {
			check := (^Page_Check)(data)
			if err == nil {
				names := page.consumers if check.consumer else page.streams
				expected := [2]string{JS_Consumer, Other_Consumer} if check.consumer else [2]string{JS_Stream, Stream}
				assert(page.total == 2 && page.offset == check.offset && page.limit > 2)
				assert(len(names) == 2 - check.offset)
				for name, i in names { assert(name == expected[check.offset+i]) }
			}
			js_result(&check.result, err)
		}
		check := Page_Check{offset = offset}
		_, err = js.stream_names(c, offset, page_result, &check)
		assert(err == .None)
		js_wait(&check.result)
		check = {offset = offset, consumer = true}
		_, err = js.consumer_names(c, JS_Stream, offset, page_result, &check)
		assert(err == .None)
		js_wait(&check.result)
	}
	r = {}
	_, err = js.stream_list(c, 0, proc(_: ^nats.Connection, page: js.Streams_Page, err: js.Error, data: rawptr) {
		if err == nil {
			assert(page.total == 1 && page.offset == 0 && page.limit > 0 && len(page.streams) == 1)
			assert(page.streams[0].config.name == Stream && len(page.streams[0].config.subjects) == 2)
		}
		js_result(data, err)
	}, &r, filter = "purge.*")
	assert(err == .None)
	js_wait(&r)
	for filter in ([2]string{"purge.*", "no.match"}) {
		Name_Check :: struct { result: JS_Result, matches: bool }
		check := Name_Check{matches = filter == "purge.*"}
		_, err = js.stream_names(c, 0, proc(_: ^nats.Connection, page: js.Names_Page, err: js.Error, data: rawptr) {
			check := (^Name_Check)(data)
			if err == nil {
				assert(page.offset == 0 && page.total == int(check.matches) && len(page.streams) == page.total)
				if check.matches { assert(page.streams[0] == Stream) }
			}
			js_result(&check.result, err)
		}, &check, filter = filter)
		assert(err == .None)
		js_wait(&check.result)
	}
	Pause_Check :: struct { result: JS_Result, until: time.Time, paused: bool }
	pause_result := proc(_: ^nats.Connection, value: js.Consumer_Pause, err: js.Error, data: rawptr) {
		check := (^Pause_Check)(data)
		if err == nil {
			assert(value.paused == check.paused)
			if check.paused {
				stamp, ok := time.time_to_rfc3339(check.until)
				defer delete(stamp)
				assert(ok && value.pause_until == stamp && value.pause_remaining > 0 && value.pause_remaining <= time.Minute)
			} else { assert(value.pause_remaining == 0 && value.pause_until == "0001-01-01T00:00:00Z") }
		}
		js_result(&check.result, err)
	}
	pause := Pause_Check{until = time.time_add(time.now(), time.Minute), paused = true}
	_, err = js.consumer_pause(c, JS_Stream, Other_Consumer, pause.until, pause_result, &pause)
	assert(err == .None)
	js_wait(&pause.result)
	pause = {}
	_, err = js.consumer_resume(c, JS_Stream, Other_Consumer, pause_result, &pause)
	assert(err == .None)
	js_wait(&pause.result)
	pause = {}
	_, err = js.consumer_resume(c, JS_Stream, "MISSING", pause_result, &pause)
	assert(err == .None)
	js_wait(&pause.result, 10014)
	r = {}
	_, err = js.consumer_list(c, JS_Stream, 1, proc(_: ^nats.Connection, page: js.Consumers_Page, err: js.Error, data: rawptr) {
		if err == nil {
			assert(page.total == 2 && page.offset == 1 && page.limit > 1 && len(page.consumers) == 1)
			assert(page.consumers[0].stream_name == JS_Stream && page.consumers[0].name == Other_Consumer)
		}
		js_result(data, err)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_list(c, 1, proc(_: ^nats.Connection, page: js.Streams_Page, err: js.Error, data: rawptr) {
		if err == nil { assert(page.total == 1 && page.offset == 1 && len(page.streams) == 0 && len(page.missing) == 0) }
		js_result(data, err)
	}, &r, filter = "purge.*")
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_list(c, JS_Stream, 2, proc(_: ^nats.Connection, page: js.Consumers_Page, err: js.Error, data: rawptr) {
		if err == nil { assert(page.total == 2 && page.offset == 2 && len(page.consumers) == 0 && len(page.missing) == 0) }
		js_result(data, err)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_delete(c, JS_Stream, Other_Consumer, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	for subject, i in ([3]string{Purge_Subject, Other_Subject, Purge_Subject}) {
		r = {}
		_, err = js.publish(c, subject, {byte(i+1)}, proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
			if err == nil { assert(ack.stream == Stream); (^JS_Result)(data).sequence = ack.sequence }
			js_result(data, err)
		}, &r)
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == u64(i+1))
	}
	r = {}
	_, err = js.stream_delete_message(c, Stream, 2, js_delete_result, &r, erase = true)
	assert(err == .None)
	js_wait(&r, 10057)
	r = {}
	_, err = js.stream_get_message(c, Stream, proc(_: ^nats.Connection, message: js.Stored_Message, err: js.Error, data: rawptr) {
		if err == nil { assert(message.subject == Other_Subject && message.revision == 2) }
		js_result(data, err)
	}, &r, last_by_subject = Other_Subject)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_purge(c, Stream, purge_result, &r, filter = Purge_Subject, keep = 1)
	assert(err == .None)
	js_wait(&r)
	assert(r.count == 1)
	for sequence in 1..=3 {
		r = {}
		_, err = js.stream_get_message(c, Stream, proc(_: ^nats.Connection, message: js.Stored_Message, err: js.Error, data: rawptr) {
			if err == nil {
				assert(len(message.value) == 1 && message.value[0] == byte(message.revision))
				assert(message.subject == (Other_Subject if message.revision == 2 else Purge_Subject))
			}
			js_result(data, err)
		}, &r, sequence = u64(sequence))
		assert(err == .None)
		js_wait(&r, 10037 if sequence == 1 else 0)
	}
	r = {}
	_, err = js.stream_purge(c, Stream, purge_result, &r)
	assert(err == .None)
	js_wait(&r)
	assert(r.count == 2)
	r = {}
	_, err = js.stream_info(c, Stream, stream_result, &r)
	assert(err == .None)
	js_wait(&r)
	assert(r.count == 0)
	r = {}
	_, err = js.stream_delete(c, Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
}
