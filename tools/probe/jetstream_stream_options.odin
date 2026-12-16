package main

import "../../nats"
import js "../../jetstream"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:strconv"
import "core:strings"
import "core:time"

integration_jetstream_stream_options :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	assert(nats.connect(&c, endpoint) == .None)
	wait_for_ready(&c)
	assert(c.max_payload == 2 * 1024 * 1024, "stream options probe requires a broker with max_payload = 2 MiB")
	// A stream can subscribe to more than 128 disjoint subjects.
	{
		Many :: "PARITY_MANY_SUBJECTS"
		subjects: [130]string
		for &subject, i in subjects { subject = fmt.aprintf("parity.many.%d", i) }
		defer for subject in subjects { delete(subject) }
		Check :: struct { result: JS_Result, count: int }
		check := Check{count = 129}
		check_subjects := proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			p := (^Check)(data)
			if err == nil { assert(len(info.config.subjects) == p.count) }
			js_result(&p.result, err)
		}
		config := js.Stream_Config{name = Many, subjects = subjects[:129], storage = .Memory, num_replicas = 1}
		_, err := js.stream_create(&c, config, check_subjects, &check)
		assert(err == .None, fmt.tprintf("create with 129 subjects: %v", err))
		js_wait(&check.result)
		config.subjects = subjects[:]
		check = {count = len(subjects)}
		_, err = js.stream_update(&c, config, check_subjects, &check)
		assert(err == .None)
		js_wait(&check.result)

		// The old count limit allowed 128 subjects of 512 bytes each. Their
		// encoded configuration must still fit, including above 64 KiB.
		long_subjects: [128]string
		padding := strings.repeat("x", 496)
		defer delete(padding)
		for &subject, i in long_subjects {
			subject = fmt.aprintf("parity.long.%03d.%s", i, padding)
			assert(len(subject) == 512)
		}
		defer for subject in long_subjects { delete(subject) }
		config.subjects = long_subjects[:]
		check = {count = len(long_subjects)}
		_, err = js.stream_update(&c, config, check_subjects, &check)
		assert(err == .None, fmt.tprintf("update with 128 long subjects: %v", err))
		js_wait(&check.result)

		// Even before JSON punctuation, this fits the broker's request limit but
		// exceeds Odin's inbound limit if the broker echoes the configuration.
		Missing :: "PARITY_OVERSIZE_SUBJECTS"
		tail := strings.repeat("x", 480)
		defer delete(tail)
		oversized := make([]string, 2304)
		defer delete(oversized)
		for &subject, i in oversized { subject = fmt.aprintf("parity.large.%d.%s", i, tail) }
		defer for subject in oversized { delete(subject) }
		reject_callback := proc(_: ^nats.Connection, _: js.Stream_Info, _: js.Error, _: rawptr) {
			panic("an oversized stream config must not invoke its callback")
		}
		config.subjects = oversized
		id, start_err := js.stream_update(&c, config, reject_callback)
		assert(id == 0 && start_err == .Payload_Too_Large, fmt.tprintf("oversized update: %v", start_err))
		assert(js.stream_create_or_update(&c, config, reject_callback) == .Payload_Too_Large)
		config.name = Missing
		id, start_err = js.stream_create(&c, config, reject_callback)
		assert(id == 0 && start_err == .Payload_Too_Large)
		assert(js.stream_create_or_update(&c, config, reject_callback) == .Payload_Too_Large)
		// Raw JSON fits the budget, but the broker's escaped echo does not.
		config.subjects = long_subjects[:]
		html := strings.repeat("&", 64 * 1024)
		defer delete(html)
		config.description = html
		id, start_err = js.stream_update(&c, config, reject_callback)
		assert(id == 0 && start_err == .Payload_Too_Large)
		flush(&c)
		check = {count = len(long_subjects)}
		_, err = js.stream_info(&c, Many, check_subjects, &check)
		assert(err == .None)
		js_wait(&check.result)
		check = {}
		_, err = js.stream_info(&c, Missing, check_subjects, &check)
		assert(err == .None)
		js_wait(&check.result, 10059)

		r: JS_Result
		_, err = js.stream_delete(&c, Many, js_delete_result, &r)
		assert(err == .None)
		js_wait(&r)
	}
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
	subjects_done := proc(_: ^nats.Connection, err: js.Error, data: rawptr) { js_result(data, err) }
	for filter in ([2]string{Hit, "parity.absent"}) {
		r = {}
		assert(js.stream_list_subjects(&c, Stream, filter, proc(_: ^nats.Connection, subject: string, count: u64, data: rawptr) {
			r := (^JS_Result)(data)
			assert(!r.done && r.sequence == 0 && subject == Hit && count == 1)
			r.sequence += 1
		}, subjects_done, &r) == .None)
		js_wait(&r)
		assert(r.sequence == u64(filter == Hit))
	}
	r = {}
	assert(js.stream_list_subjects(&c, "PARITY_MISSING", ">", proc(_: ^nats.Connection, _: string, _: u64, _: rawptr) {
		panic("missing stream must not deliver subject counts")
	}, subjects_done, &r) == .None)
	js_wait(&r, 10059)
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
	fmt.println("PASS: JetStream upsert, mirror configuration, stream details and subject counts, Direct Get and bounded purge")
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
	for config in ([2]js.Stream_Config{{name = "WIRE", allow_batched = true}, {name = "WIRE", allow_msg_schedules = true}}) {
		p = {}
		_, err = js.stream_create(&c, config, stream_done, &p.result, route = route)
		assert(err == .None && nbio.run_until(&p.result.done) == nil)
		assert(p.creates == 1 && p.result.err == js.Error(js.Client_Error.Invalid_Response))
	}
	assert(nats.unsubscribe(&c, upsert_sub) == .None)
	_, err = nats.subscribe(&c, "custom.CONSUMER.RESET.WIRE.READER", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		p := (^Probe)(data)
		assert(string(msg.data) == `{}`)
		assert(nats.publish(c, msg.reply, transmute([]byte)p.reply) == .None)
	}, &p)
	assert(err == .None)
	for reply in ([?]string{
		`{"reset_seq":2}`, `{"name":"READER","stream_name":"WIRE"}`,
		`{"name":"READER","stream_name":"OTHER","reset_seq":2}`,
		`{"name":"OTHER","stream_name":"WIRE","reset_seq":2}`,
		`{"name":"READER","stream_name":"WIRE","reset_seq":"2"}`,
		`{"name":"READER","stream_name":"WIRE","reset_seq":18446744073709551616}`,
	}) {
		p = {reply = reply}
		_, err = js.consumer_reset(&c, "WIRE", "READER", proc(_: ^nats.Connection, value: js.Consumer_Reset, e: js.Error, data: rawptr) {
			assert(e == js.Error(js.Client_Error.Invalid_Response) && value.reset_seq == 0)
			(^Probe)(data).result.done = true
		}, &p, route = route)
		assert(err == .None && nbio.run_until(&p.result.done) == nil && p.result.done)
	}
	_, err = nats.subscribe(&c, "custom.STREAM.INFO.WIRE", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		assert(strings.contains(string(msg.data), `"offset":4`) && strings.contains(string(msg.data), `"subjects_filter":">"`))
		body := `{"config":{"name":"WIRE"},"state":{"subjects":{"wire.e":19}},"offset":4,"total":6,"limit":4}`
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
		assert(e == nil && info.offset == 4 && info.total == 6 && info.limit == 4 && info.state.subjects["wire.e"] == 19)
		js_result(data, e)
	}, &p.result, route = route, subjects_filter = ">", offset = 4)
	assert(err == .None)
	js_wait(&p.result)
	check_stream_subjects_wire(&c, route)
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
	fmt.println("PASS: stream upsert types and shared deadline, source/consumer configuration confirmation, subject traversal and account decoding, Direct Get metadata")
}

check_stream_subjects_wire :: proc(c: ^nats.Connection, route: js.Route) {
	First :: string(`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":2,"wire.b":3}},"offset":0,"total":4,"limit":3}`)
	Second :: string(`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":4}},"offset":2,"total":4,"limit":3}`)
	Third :: string(`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.c":18446744073709551615}},"offset":3,"total":4,"limit":3}`)
	Probe :: struct { pages: [3]string, requests, visits: int, result: JS_Result, hold_first: bool, held: string }
	p: Probe
	sub, err := nats.subscribe(c, "custom.STREAM.INFO.SUBJECTS", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		p := (^Probe)(data)
		offsets := [3]int{0, 2, 3}
		index := p.requests
		p.requests += 1
		wire: struct { offset: Maybe(int), subjects_filter: string }
		assert(json.unmarshal(msg.data, &wire, .JSON) == nil)
		defer delete(wire.subjects_filter)
		assert(index < len(offsets) && wire.offset.? == offsets[index] && wire.subjects_filter == "wire.*")
		if p.hold_first && index == 0 { p.held = strings.clone(msg.reply); return }
		if p.pages[index] != "" { assert(nats.publish(c, msg.reply, transmute([]byte)p.pages[index]) == .None) }
	}, &p)
	assert(err == .None)
	flush(c)
	on_subject := proc(_: ^nats.Connection, subject: string, count: u64, data: rawptr) {
		p := (^Probe)(data)
		assert(!p.result.done)
		switch p.visits {
		case 0, 1:
			assert(subject == "wire.a" && count == 2 || subject == "wire.b" && count == 3)
			p.result.sequence += count
		case 2: assert(subject == "wire.a" && count == 4)
		case 3: assert(subject == "wire.c" && count == max(u64))
		case: panic("unexpected subject row")
		}
		p.visits += 1
	}
	on_done := proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
		r := &(^Probe)(data).result
		assert(!r.done)
		r.done, r.err = true, err
	}
	assert(js.stream_list_subjects(c, "SUBJECTS", "", on_subject, on_done, &p, route = route) == .Invalid_Argument)
	assert(!p.result.done)
	p = {pages = {First, Second, Third}}
	assert(js.stream_list_subjects(c, "SUBJECTS", "wire.*", on_subject, on_done, &p, route = route) == .None)
	js_wait(&p.result)
	flush(c)
	assert(p.requests == 3 && p.visits == 4 && p.result.sequence == 5)
	for final_page in ([2]string{
		`{"config":{"name":"SUBJECTS"},"state":{},"offset":0,"total":0,"limit":0}`,
		`{"config":{"name":"SUBJECTS"},"state":{},"offset":2,"total":1,"limit":3}`,
	}) {
		p = {pages = {First, final_page, ""}}
		assert(js.stream_list_subjects(c, "SUBJECTS", "wire.*", on_subject, on_done, &p, route = route) == .None)
		js_wait(&p.result)
		flush(c)
		assert(p.requests == 2 && p.visits == 2 && p.result.sequence == 5)
	}
	for malformed in ([8]string{
		`{"config":{"name":"SUBJECTS"},"state":{},"offset":2,"total":4,"limit":3}`,
		`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":4}},"offset":0,"total":4,"limit":3}`,
		`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":4}},"offset":2,"total":4}`,
		`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":4,"wire.b":5}},"offset":2,"total":4,"limit":1}`,
		`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":4,"wire.b":5}},"offset":2,"total":3,"limit":3}`,
		`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":-1}},"offset":2,"total":4,"limit":3}`,
		`{"config":{"name":"SUBJECTS"},"state":{"subjects":{"wire.a":4,"wire.a":5}},"offset":2,"total":4,"limit":3}`,
		`{"config":{"name":"OTHER"},"state":{"subjects":{"wire.a":4}},"offset":2,"total":4,"limit":3}`,
	}) {
		p = {pages = {First, malformed, ""}}
		assert(js.stream_list_subjects(c, "SUBJECTS", "wire.*", on_subject, on_done, &p, route = route) == .None)
		assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(js.Client_Error.Invalid_Response))
		flush(c)
		assert(p.requests == 2 && p.visits == 2 && p.result.sequence == 5)
	}
	p = {hold_first = true}
	start := time.tick_now()
	assert(js.stream_list_subjects(c, "SUBJECTS", "wire.*", on_subject, on_done, &p, 400 * time.Millisecond, route) == .None)
	for p.held == "" || time.tick_since(start) < 260 * time.Millisecond {
		assert(nbio.tick(time.Millisecond) == nil && !p.result.done)
	}
	assert(nats.publish(c, p.held, transmute([]byte)First) == .None)
	delete(p.held)
	assert(nbio.run_until(&p.result.done) == nil && p.result.err == js.Error(nats.Error.Timeout))
	assert(time.tick_since(start) < 560 * time.Millisecond)
	flush(c)
	assert(p.requests == 2 && p.visits == 2)
	assert(nats.unsubscribe(c, sub) == .None)
}

integration_jetstream_subject_pages :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	Probe :: struct { seen: [100_001]bool, visits: int, result: JS_Result }
	p: Probe
	{
		// This is the connection's first request. Neither the input strings,
		// traversal nor the shared inbox may depend on this short-lived arena.
		arena: mem.Dynamic_Arena
		mem.dynamic_arena_init(&arena)
		defer mem.dynamic_arena_destroy(&arena)
		context.allocator = mem.dynamic_arena_allocator(&arena)
		assert(js.stream_list_subjects(&c, strings.clone("SUBJECT_PAGES"), strings.clone("paging.*"),
			proc(_: ^nats.Connection, subject: string, count: u64, data: rawptr) {
				p := (^Probe)(data)
				assert(len(subject) == len("paging.000000") && strings.has_prefix(subject, "paging.") && count == 1)
				i, ok := strconv.parse_int(subject[len("paging."):], 10)
				assert(ok && i >= 0 && i < len(p.seen) && !p.seen[i])
				p.seen[i], p.visits = true, p.visits + 1
			}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
				js_result(&(^Probe)(data).result, err)
			}, &p, timeout = 8 * time.Second) == .None)
	}
	js_wait(&p.result)
	assert(p.visits == len(p.seen) && p.seen[100_000] && c.state == .Ready)
	r: JS_Result
	_, err := js.stream_delete(&c, "SUBJECT_PAGES", proc(_: ^nats.Connection, reply: js.Delete_Result, err: js.Error, data: rawptr) {
		assert(err == nil && reply.success)
		js_result(data, err)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: 100001 broker subjects across two pages, cold inbox survives caller allocator, connection reusable")
}
