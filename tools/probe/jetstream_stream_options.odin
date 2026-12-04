package main

import "../../nats"
import js "../../jetstream"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:time"

integration_jetstream_stream_options :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	assert(nats.connect(&c, endpoint) == .None)
	wait_for_ready(&c)
	Stream :: "PARITY_STREAM"
	Mirror :: "PARITY_MIRROR"
	Source :: "PARITY_SOURCE"
	Hit :: "parity.hit"
	Other :: "parity.other"

	Config_Check :: struct { result: JS_Result, max_msgs: i64 }
	check := Config_Check{max_msgs = 19}
	stream_check := proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
		p := (^Config_Check)(data)
		if err == nil {
			assert(info.config.name == Stream && info.config.retention == "limits")
			assert(info.config.max_msgs == p.max_msgs && info.config.max_consumers == 7)
			assert(info.config.first_seq == 41 && info.config.discard_new_per_subject)
			assert(info.config.consumer_limits.?.max_ack_pending == 23)
		}
		js_result(&p.result, err)
	}
	config := js.Stream_Config{name = Stream, subjects = {"parity.*"}, num_replicas = 1, max_msgs = 19,
		max_consumers = 7, first_seq = 41, allow_direct = true, discard_new = true, discard_new_per_subject = true,
		allow_msg_ttl = true, max_msgs_per_subject = 12, consumer_limits = js.Stream_Consumer_Limits{max_ack_pending = 23}}
	conflict := config
	conflict.deny_purge, conflict.subject_delete_marker_ttl = true, time.Second
	assert(js.stream_create_or_update(&c, conflict, stream_check, &check) == .Invalid_Argument && !check.result.done)
	assert(js.stream_create_or_update(&c, config, stream_check, &check) == .None)
	js_wait(&check.result)
	config.max_msgs = 29
	check = {max_msgs = 29}
	assert(js.stream_create_or_update(&c, config, stream_check, &check) == .None)
	js_wait(&check.result)

	r: JS_Result
	_, err := js.stream_create(&c, {name = Mirror, mirror = js.Stream_Origin{name = Stream}, mirror_direct = true},
		proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			if err == nil {
				assert(info.config.name == Mirror && info.config.mirror.?.name == Stream && info.config.mirror_direct)
				assert(len(info.config.subjects) == 0)
			}
			js_result(data, err)
		}, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_create(&c, {name = Source, storage = .Memory,
		sources = {{name = Stream, opt_start_seq = 42, subject_transforms = {{src = Hit, dest = "parity.transformed"}}}}},
		proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			if err == nil {
				assert(info.config.name == Source && len(info.config.sources) == 1)
				source := info.config.sources[0]
				assert(source.name == Stream && source.opt_start_seq == 42 && len(source.subject_transforms) == 1)
				assert(source.subject_transforms[0].src == Hit && source.subject_transforms[0].dest == "parity.transformed")
			}
			js_result(data, err)
		}, &r)
	assert(err == .None)
	js_wait(&r)
	for subject, i in ([4]string{Hit, Other, Hit, Hit}) {
		r = {}
		_, err = js.publish(&c, subject, {byte(i+1)}, proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
			if err == nil { (^JS_Result)(data).sequence = ack.sequence }
			js_result(data, err)
		}, &r, expected_stream = Stream)
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == u64(41+i))
	}
	check_message := proc(_: ^nats.Connection, msg: js.Stored_Message, err: js.Error, data: rawptr) {
		if err == nil { assert(msg.subject == Hit && msg.revision == 43 && len(msg.value) == 1 && msg.value[0] == 3) }
		js_result(data, err)
	}
	for direct in ([2]bool{false, true}) {
		r = {}
		_, err = js.stream_get_message(&c, Stream, check_message, &r, sequence = 42, next_by_subject = Hit, direct = direct)
		assert(err == .None)
		js_wait(&r)
	}
	r = {}
	_, err = js.stream_purge(&c, Stream, proc(_: ^nats.Connection, value: js.Purge_Result, err: js.Error, data: rawptr) {
		if err == nil { assert(value.success && value.purged == 1) }
		js_result(data, err)
	}, &r, filter = Hit, sequence = 43)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_get_message(&c, Stream, check_message, &r, next_by_subject = Hit)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_get_message(&c, Stream, proc(_: ^nats.Connection, msg: js.Stored_Message, err: js.Error, data: rawptr) {
		if err == nil { assert(msg.subject == Other && msg.revision == 42 && len(msg.value) == 1 && msg.value[0] == 2) }
		js_result(data, err)
	}, &r, sequence = 42)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_delete_message(&c, Stream, 43, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.stream_info(&c, Stream, proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
		if err == nil {
			assert(info.state.messages == 2 && info.state.num_subjects == 2)
			assert(len(info.state.subjects) == 1 && info.state.subjects[Hit] == 1)
			assert(len(info.state.deleted) == 1 && info.state.deleted[0] == 43)
		}
		js_result(data, err)
	}, &r, deleted_details = true, subjects_filter = Hit)
	assert(err == .None)
	js_wait(&r)
	publish_result := proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
		if err == nil {
			assert(ack.stream == Stream && !ack.duplicate)
			(^JS_Result)(data).sequence = ack.sequence
		}
		js_result(data, err)
	}
	for last_seq in ([2]u64{42, 44}) {
		r = {}
		_, err = js.publish(&c, "parity.cas", {10}, publish_result, &r, msg_id = "odin-cas", expected_stream = Stream,
			conditions = {last_sequence = last_seq, last_subject_sequence = u64(44), last_subject = Hit,
				ttl = time.Minute + 500 * time.Millisecond})
		assert(err == .None)
		if last_seq == 42 { js_wait(&r, 10071) }
		else { js_wait(&r); assert(r.sequence == 45) }
	}
	r = {}
	_, err = js.publish(&c, "parity.cas", {11}, publish_result, &r, expected_stream = Stream,
		conditions = {last_subject_sequence = u64(0)})
	assert(err == .None)
	js_wait(&r, 10071)
	group, group_err := js.publish_group_open(&c, 1)
	assert(group_err == .None)
	override := [1]nats.Header{{"nats-expected-last-subject-sequence-subject", "parity.empty"}}
	_, err = js.publish_group_send(&group, "parity.cas", {12}, publish_result, &r, headers = override[:],
		conditions = {last_subject_sequence = u64(0)})
	assert(err == .Invalid_Argument) // The next send still has the only group slot.
	for last_id in ([2]string{"not-last", "odin-cas"}) {
		r = {}
		_, err = js.publish_group_send(&group, "parity.group", {12}, publish_result, &r, expected_stream = Stream,
			conditions = {last_msg_id = last_id})
		assert(err == .None)
		if last_id == "not-last" { js_wait(&r, 10070) }
		else { js_wait(&r); assert(r.sequence == 46) }
	}
	nats.close(&c)
	assert(nbio.run() == nil)
	fmt.println("PASS: JetStream upsert, mirror configuration, stream details, Direct Get and bounded purge")
}

// Run on a Core-only broker. Observe the fallback on the wire rather than
// inferring it from the error reported to the caller.
integration_jetstream_stream_options_wire :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	Probe :: struct { result: JS_Result, reply, held: string, updates, creates: int, wait_update, silent_create: bool }
	p: Probe
	upsert_sub, err := nats.subscribe(&c, "custom.STREAM.*.WIRE", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		p := (^Probe)(data)
		if msg.subject == "custom.STREAM.UPDATE.WIRE" {
			p.updates += 1
			if p.wait_update { p.held = strings.clone(msg.reply) }
			else { assert(nats.publish(c, msg.reply, transmute([]byte)p.reply) == .None) }
		} else {
			assert(msg.subject == "custom.STREAM.CREATE.WIRE")
			p.creates += 1
			if !p.silent_create { assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"config":{"name":"WIRE"}}`)) == .None) }
		}
	}, &p)
	assert(err == .None)
	flush(&c)
	route, route_err := js.route_prefix("custom")
	assert(route_err == .None)
	Not_Found :: string(`{"type":"io.nats.jetstream.api.v1.stream_update_response","error":{"code":404,"err_code":10059}}`)
	for reply, i in ([6]string{
		`{"error":{"code":404,"err_code":"10059"}}`,
		`{"config":{"name":"FOREIGN"}}`,
		`{"type":"io.nats.jetstream.api.v1.stream_delete_response","error":{"code":404,"err_code":10059}}`,
		`{"type":17,"error":{"code":404,"err_code":10059}}`,
		`{"error":{"code":403,"err_code":10058}}`,
		Not_Found,
	}) {
		p = {reply = reply}
		assert(js.stream_create_or_update(&c, {name = "WIRE", subjects = {"wire"}, num_replicas = 1},
			proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
				r := &(^Probe)(data).result
				assert(!r.done)
				if err == nil { assert(info.config.name == "WIRE") }
				if api, ok := err.(js.API_Error); ok { r.api_code = api.err_code }
				else { r.err = err }
				r.done = true
			}, &p, route = route) == .None)
		assert(nbio.run_until(&p.result.done) == nil)
		flush(&c)
		assert(p.updates == 1 && p.creates == int(i == 5))
		if i < 4 { assert(p.result.err == js.Error(js.Client_Error.Invalid_Response)) }
		else if i == 4 { assert(p.result.api_code == 10058) }
		else { assert(p.result.err == nil) }
	}
	stream_done := proc(_: ^nats.Connection, _: js.Stream_Info, e: js.Error, data: rawptr) {
		r := (^JS_Result)(data)
		assert(!r.done)
		r.done, r.err = true, e
	}
	for release_early in ([2]bool{false, true}) {
		p = {wait_update = true, silent_create = true}
		start := time.tick_now()
		assert(js.stream_create_or_update(&c, {name = "WIRE", num_replicas = 1}, stream_done, &p.result,
			timeout = 400 * time.Millisecond, route = route) == .None)
		flush(&c)
		for p.held == "" { assert(nbio.tick(time.Millisecond) == nil && !p.result.done) }
		if release_early {
			for time.tick_since(start) < 260 * time.Millisecond { assert(nbio.tick(time.Millisecond) == nil) }
			assert(nats.publish(&c, p.held, transmute([]byte)Not_Found) == .None)
		}
		assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(nats.Error.Timeout))
		assert(time.tick_since(start) < 560 * time.Millisecond)
		if !release_early { assert(nats.publish(&c, p.held, transmute([]byte)Not_Found) == .None) }
		flush(&c)
		assert(p.creates == int(release_early))
		delete(p.held)
	}
	for reply, i in ([3]string{`{"config":{"name":"WIRE"}}`,
		`{"config":{"name":"WIRE","sources":[{"name":"SOURCE"}]}}`, Not_Found}) {
		p = {reply = reply}
		assert(js.stream_create_or_update(&c, {name = "WIRE", num_replicas = 1,
			sources = {{name = "SOURCE", subject_transforms = {{src = "a", dest = "b"}}}}}, stream_done, &p.result, route = route) == .None)
		assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(js.Client_Error.Invalid_Response))
		assert(p.creates == int(i == 2))
	}
	p = {}
	_, err = js.stream_create(&c, {name = "WIRE", subjects = {"wire"}, subject_transform = js.Stream_Subject_Transform{src = "wire", dest = "stored"}},
		stream_done, &p.result, route = route)
	assert(err == .None)
	assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(js.Client_Error.Invalid_Response))
	assert(p.creates == 1 && p.updates == 0)
	assert(nats.unsubscribe(&c, upsert_sub) == .None)
	_, err = nats.subscribe(&c, "custom.STREAM.INFO.WIRE", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		assert(strings.contains(string(msg.data), `"offset":4`) && strings.contains(string(msg.data), `"subjects_filter":">"`))
		body := `{"config":{"name":"WIRE"},"state":{"subjects":{"wire.e":19}},"offset":4,"total":5,"limit":4}`
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	})
	assert(err == .None)
	_, err = nats.subscribe(&c, "custom.INFO", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		body := `{"reserved_memory":23,"reserved_storage":42,"limits":{"max_memory":-1,"max_streams":12},"api":{"inflight":8},"tiers":{"R3":{"reserved_storage":51,"limits":{"max_storage":-1}}}}`
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	})
	assert(err == .None)
	_, err = nats.subscribe(&c, "custom.CONSUMER.CREATE.WIRE.*", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		name := msg.subject[len("custom.CONSUMER.CREATE.WIRE."):]
		assert(strings.contains(string(msg.data), `"filter_subjects":["wire.a","wire.b"]`))
		body := fmt.tprintf(`{"stream_name":"WIRE","name":"%s","config":{}}`, name)
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	})
	assert(err == .None)
	flush(&c)
	p = {}
	_, err = js.stream_info(&c, "WIRE", proc(_: ^nats.Connection, info: js.Stream_Info, e: js.Error, data: rawptr) {
		assert(e == nil && info.offset == 4 && info.total == 5 && info.limit == 4 && info.state.subjects["wire.e"] == 19)
		js_result(data, e)
	}, &p.result, route = route, subjects_filter = ">", offset = 4)
	assert(err == .None)
	js_wait(&p.result)
	p = {}
	_, err = js.account_info(&c, proc(_: ^nats.Connection, info: js.Account_Info, e: js.Error, data: rawptr) {
		assert(e == nil && info.reserved_memory == 23 && info.reserved_storage == 42 && info.limits.max_memory == -1 && info.limits.max_streams == 12)
		assert(info.api.?.inflight == 8 && info.tiers["R3"].reserved_storage == 51 && info.tiers["R3"].limits.max_storage == -1)
		js_result(data, e)
	}, &p.result, route = route)
	assert(err == .None)
	js_wait(&p.result)
	p = {}
	_, err = js.consumer_create(&c, "WIRE", {name = "MULTI", filter_subjects = {"wire.a", "wire.b"}},
		proc(_: ^nats.Connection, _: js.Consumer_Info, e: js.Error, data: rawptr) {
			r := (^JS_Result)(data)
			assert(!r.done)
			r.done, r.err = true, e
		}, &p.result, route = route)
	assert(err == .None)
	assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(js.Client_Error.Invalid_Response))
	p = {}
	_, err = js.ordered_consume(&c, "WIRE", 1, proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("unconfirmed filters must not deliver")
	}, proc(_: ^nats.Connection, e: js.Error, data: rawptr) {
		r := (^JS_Result)(data)
		assert(!r.done)
		r.done, r.err = true, e
	}, &p.result,
		options = {filter_subjects = {"wire.a", "wire.b"}}, route = route)
	assert(err == .None)
	assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(js.Client_Error.Invalid_Response))
	flush(&c)
	Direct :: struct { reads, mode: int }
	direct: Direct
	_, err = nats.subscribe(&c, "custom.>", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		p := (^Direct)(data)
		p.reads += 1
		assert(strings.contains(string(msg.data), `"seq":7`))
		if msg.subject == "custom.DIRECT.GET.WIRE" {
			assert(p.reads == 1)
			headers := [5]nats.Header{{"Nats-Stream", "MIRROR"}, {"Nats-Subject", "wire"}, {"Nats-Sequence", "7"},
				{"Nats-Time-Stamp", "2026-01-01T00:00:00.123456789Z"}, {"nats-sequence", "7"}}
			if p.mode == 2 { headers[3].value = "2026-01-01T00:00:00.1234567890Z" }
			assert(nats.publish(c, msg.reply, {255}, headers = headers[:5 if p.mode == 1 else 4]) == .None)
		} else {
			assert(msg.subject == "custom.STREAM.MSG.GET.WIRE" && p.reads == 2 && p.mode == 0)
			assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"message":{"subject":"wire","seq":7,"time":"2026-01-01T00:00:00Z","data":"cg=="}}`)) == .None)
		}
	}, &direct)
	assert(err == .None)
	flush(&c)
	for mode in 0..<3 {
		direct = {mode = mode}
		p = {}
		_, err = js.stream_get_message(&c, "WIRE", proc(_: ^nats.Connection, msg: js.Stored_Message, e: js.Error, data: rawptr) {
			if e == nil { assert(msg.revision == 7 && string(msg.value) == "r") }
			r := (^JS_Result)(data)
			assert(!r.done)
			r.done, r.err = true, e
		}, &p.result, sequence = 7, route = route, direct = true)
		assert(err == .None)
		assert(nbio.run_until(&p.result.done) == nil)
		flush(&c)
		if mode == 0 { assert(p.result.err == nil && direct.reads == 2) }
		else { assert(p.result.err == js.Error(js.Client_Error.Invalid_Response) && direct.reads == 1) }
	}
	close(&c)
	fmt.println("PASS: stream upsert types and shared deadline, source/consumer configuration confirmation, account and pagination decoding, Direct Get metadata")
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
}
