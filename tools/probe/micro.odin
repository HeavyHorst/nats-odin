package main

import "../../micro"
import "../../nats"
import "core:encoding/json"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strings"
import "core:time"

Micro_Control :: struct {
	name, id, version, type, description, started: string,
	metadata: map[string]string,
	endpoints: []struct {
		name, subject, queue_group, last_error: string,
		metadata: map[string]string,
		num_requests, num_errors, processing_time, average_processing_time: i64,
	},
}

Micro_Reply :: struct {
	done: bool,
	err: nats.Error,
	message: nats.Message,
}

micro_request :: proc(c: ^nats.Connection, subject: string, data: []byte = nil, headers: []nats.Header = nil) -> Micro_Reply {
	result: Micro_Reply
	_, err := nats.request(c, subject, data, proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
		r := (^Micro_Reply)(data)
		r.err = err
		r.message.data = slice.clone(msg.data)
		r.message.headers = strings.clone(msg.headers)
		r.done = true
	}, &result, timeout = 2 * time.Second, headers = headers)
	assert(err == .None, fmt.tprintf("request %s: %v", subject, err))
	assert(nbio.run_until(&result.done) == nil && result.done)
	return result
}

micro_free_reply :: proc(r: Micro_Reply) {
	delete(r.message.data)
	delete(r.message.headers)
}

micro_discovery :: proc(c: ^nats.Connection, verb, suffix, id: string) -> Micro_Control {
	subject := fmt.tprintf("$SRV.%s%s", verb, suffix)
	r := micro_request(c, subject)
	defer micro_free_reply(r)
	assert(r.err == .None)
	result: Micro_Control
	assert(json.unmarshal(r.message.data, &result, allocator = context.temp_allocator) == nil, string(r.message.data))
	assert(result.name == "odin-probe" && result.id == id && result.version == "1.2.3-beta.1+build.01")
	assert(result.metadata["team"] == "core")
	assert(result.type == fmt.tprintf("io.nats.micro.v1.%s_response", strings.to_lower(verb, context.temp_allocator)))
	return result
}

integration_micro :: proc(endpoint: net.Endpoint) {
	server, client: nats.Connection
	connect(&server, endpoint)
	defer close(&server)
	connect(&client, endpoint)
	defer close(&client)
	service: micro.Service
	assert(micro.stop(&service) == .None && micro.service_id(&service) == "")
	for version in ([?]string{"1.2", "01.2.3", "1.2.3-01", "1.2.3+", "1.2.3-alpha..2", "1.2.3+a+b"}) {
		assert(micro.start(&service, &server, {name = "bad_ver", version = version}) == .Invalid_Argument)
	}
	assert(micro.start(&service, &server, {name = "bad.name", version = "1.0.0"}) == .Invalid_Argument)

	metadata := make(map[string]string)
	metadata["team"] = "core"
	cfg := micro.Config{name = "odin-probe", version = "1.2.3-beta.1+build.01", description = "Odin \"micro\" probe", metadata = metadata}
	echo_calls := 0
	echo := micro.Endpoint_Config{name = "echo", subject = "micro.echo.*", user_data = &echo_calls, handler = proc(r: ^micro.Request, data: rawptr) {
		(^int)(data)^ += 1
		if r.message.reply == "" {
			assert(micro.respond(r, nil) == .Invalid_Argument)
			return
		}
		assert(r.message.subject == "micro.echo.one")
		tag, ok := nats.header_value(r.message, "X-Request")
		assert(ok && tag == "present" && len(r.message.data) == 3)
		assert(micro.respond(r, r.message.data, {{"X-Reply", "echo"}}) == .None)
	}}
	bad := echo
	bad.name, bad.subject = "bad", "micro..broken"
	assert(micro.start(&service, &server, cfg, {echo, bad}) == .Invalid_Argument)
	assert(micro.service_id(&service) == "")
	flush(&server)
	no_echo := micro_request(&client, "micro.echo.one")
	assert(no_echo.err == .No_Responders)
	micro_free_reply(no_echo)
	assert(micro.start(&service, &server, cfg, {echo}) == .None)
	metadata["team"] = "endpoint"
	assert(micro.start(&service, &server, cfg) == .Invalid_State)
	assert(micro.add_endpoint(&service, echo) == .Invalid_Argument)
	assert(micro.add_endpoint(&service, {name = "missing-handler"}) == .Invalid_Argument)
	assert(micro.add_endpoint(&service, {name = "error", subject = "micro.reject", queue_group = "rejectors", metadata = metadata,
		handler = proc(r: ^micro.Request, _: rawptr) {
			assert(micro.respond_error(r, "", "invalid") == .Invalid_Argument)
			assert(micro.respond_error(r, "422", "invalid", headers = {{"nats-service-error", "override"}}) == .Invalid_Argument)
			assert(micro.respond_error(r, "422", "not accepted", transmute([]byte)string("details"), {{"X-Reply", "error"}}) == .None)
		}}) == .None)
	delete(metadata)
	assert(micro.add_endpoint(&service, {name = "micro-json", queue_group_disabled = true, handler = proc(r: ^micro.Request, _: rawptr) {
		value := 42
		assert(micro.respond_json(r, &value) == .Invalid_Argument)
		assert(micro.respond_json(r, struct { value: int }{value}, {{"Content-Type", "application/json"}}) == .None)
	}}) == .None)
	id := strings.clone(micro.service_id(&service))
	defer delete(id)
	assert(len(id) == 32)
	flush(&server)

	for suffix in ([?]string{"", ".odin-probe", fmt.tprintf(".odin-probe.%s", id)}) {
		_ = micro_discovery(&client, "PING", suffix, id)
		info := micro_discovery(&client, "INFO", suffix, id)
		assert(info.description == "Odin \"micro\" probe" && len(info.endpoints) == 3)
		assert(info.endpoints[0].name == "echo" && info.endpoints[0].subject == "micro.echo.*" && info.endpoints[0].queue_group == "q")
		assert(info.endpoints[1].name == "error" && info.endpoints[1].subject == "micro.reject" && info.endpoints[1].queue_group == "rejectors")
		assert(info.endpoints[1].metadata["team"] == "endpoint")
		assert(info.endpoints[2].name == "micro-json" && info.endpoints[2].subject == "micro-json" && info.endpoints[2].queue_group == "")
		stats := micro_discovery(&client, "STATS", suffix, id)
		_, consumed := time.rfc3339_to_time_utc(stats.started)
		assert(consumed != 0 && consumed == len(stats.started) && len(stats.endpoints) == 3)
		for e in stats.endpoints { assert(e.num_requests == 0 && e.num_errors == 0 && e.last_error == "") }
	}

	// Same-name instances get distinct IDs and both answer global discovery.
	other: micro.Service
	assert(micro.start(&other, &server, {name = "odin-probe", version = "1.0.0", queue_group_disabled = true}) == .None)
	other_id := micro.service_id(&other)
	assert(other_id != id)
	flush(&server)
	Seen :: struct { first, second: string, count: int, done: bool }
	for subject in ([?]string{"$SRV.PING", "$SRV.PING.odin-probe"}) {
		seen := Seen{first = id, second = other_id}
		sid, stream_err := nats.request_replies_until(&client, subject, nil, time.tick_add(time.tick_now(), 2*time.Second),
			proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
				seen := (^Seen)(data)
				response: struct { id: string }
				assert(json.unmarshal(msg.data, &response) == nil)
				defer delete(response.id)
				if response.id == seen.first { seen.first = "" }
				else if response.id == seen.second { seen.second = "" }
				else { panic("unexpected discovery reply") }
				seen.count += 1
			}, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
				assert(err == .Cancelled)
				(^Seen)(data).done = true
			}, &seen)
		assert(stream_err == .None)
		deadline := time.tick_add(time.tick_now(), time.Second)
		for seen.count < 2 && time.tick_diff(time.tick_now(), deadline) > 0 { assert(nbio.tick(time.Millisecond) == nil) }
		assert(seen.count == 2 && seen.first == "" && seen.second == "")
		assert(nats.end_reply_stream(&client, sid, .Cancelled) == .None && seen.done)
	}

	echoed := micro_request(&client, "micro.echo.one", {0, 1, 255}, {{"X-Request", "present"}})
	assert(echoed.err == .None && len(echoed.message.data) == 3 && echoed.message.data[2] == 255)
	echo_header, _ := nats.header_value(echoed.message, "X-Reply")
	assert(echo_header == "echo")
	micro_free_reply(echoed)
	assert(nats.publish(&client, "micro.echo.one", nil) == .None)
	rejected := micro_request(&client, "micro.reject")
	assert(rejected.err == .None && string(rejected.message.data) == "details")
	error_header, _ := nats.header_value(rejected.message, "Nats-Service-Error")
	error_code, _ := nats.header_value(rejected.message, "Nats-Service-Error-Code")
	error_extra, _ := nats.header_value(rejected.message, "X-Reply")
	assert(error_header == "not accepted" && error_code == "422" && error_extra == "error")
	micro_free_reply(rejected)
	encoded := micro_request(&client, "micro-json")
	content_type, _ := nats.header_value(encoded.message, "Content-Type")
	assert(encoded.err == .None && content_type == "application/json")
	val: struct { value: int }
	assert(json.unmarshal(encoded.message.data, &val) == nil && val.value == 42)
	micro_free_reply(encoded)
	assert(echo_calls == 2)
	stats := micro_discovery(&client, "STATS", fmt.tprintf(".odin-probe.%s", id), id)
	assert(stats.endpoints[0].num_requests == 2 && stats.endpoints[0].num_errors == 1 && stats.endpoints[0].last_error == "Invalid_Argument")
	assert(stats.endpoints[1].num_requests == 1 && stats.endpoints[1].num_errors == 1 && stats.endpoints[1].last_error == "422:not accepted")
	assert(stats.endpoints[2].num_requests == 1 && stats.endpoints[2].num_errors == 0 && stats.endpoints[2].last_error == "")
	for e in stats.endpoints { assert(e.processing_time > 0 && e.average_processing_time == e.processing_time / e.num_requests) }

	assert(micro.stop(&service) == .None && micro.stop(&service) == .None && micro.service_id(&service) == "")
	assert(micro.add_endpoint(&service, echo) == .Invalid_State)
	flush(&server)
	for subject in ([?]string{"micro.echo.one", "micro.reject", "micro-json", fmt.tprintf("$SRV.PING.odin-probe.%s", id)}) {
		r := micro_request(&client, subject)
		assert(r.err == .No_Responders)
		micro_free_reply(r)
	}
	still_running := micro_request(&client, "$SRV.PING.odin-probe")
	assert(still_running.err == .None && strings.contains(string(still_running.message.data), other_id))
	micro_free_reply(still_running)
	assert(micro.add_endpoint(&other, {name = "micro-stop", user_data = &other, handler = proc(r: ^micro.Request, data: rawptr) {
		assert(micro.stop((^micro.Service)(data)) == .None)
		assert(micro.respond(r, nil) == .None)
	}}) == .None)
	flush(&server)
	stopped := micro_request(&client, "micro-stop")
	assert(stopped.err == .None && micro.service_id(&other) == "")
	micro_free_reply(stopped)
	flush(&server)
	stopped = micro_request(&client, "$SRV.PING.odin-probe")
	assert(stopped.err == .No_Responders)
	micro_free_reply(stopped)

	// All 16 initial endpoints fit; one more is rejected without adding a subscription.
	initial: [16]micro.Endpoint_Config
	for &item, i in initial {
		item = {name = fmt.tprintf("cap_%d", i), handler = echo.handler, user_data = &echo_calls}
	}
	bounded := micro.Config{name = "micro_bounds", version = "1.0.0", queue_group = "workers"}
	assert(micro.start(&service, &server, bounded, initial[:]) == .None)
	assert(micro.add_endpoint(&service, echo) == .Backpressure)
	flush(&server)
	cap_info := micro_request(&client, "$SRV.INFO.micro_bounds")
	bounded_info: Micro_Control
	assert(cap_info.err == .None && json.unmarshal(cap_info.message.data, &bounded_info, allocator = context.temp_allocator) == nil)
	assert(len(bounded_info.endpoints) == 16)
	for item, i in bounded_info.endpoints {
		assert(item.name == initial[i].name && item.subject == initial[i].name && item.queue_group == "workers")
	}
	micro_free_reply(cap_info)
	close(&server)
	assert(micro.stop(&service) == .None && micro.service_id(&service) == "")
	fmt.println("PASS: micro discovery, endpoints, responses, stats, and stop")
}

// Primary denies micro.secondary; the broker at primary.port+1 denies
// micro.primary. Both use the same credentials and allow control traffic.
integration_micro_permissions :: proc(primary: net.Endpoint) {
	secondary := primary
	secondary.port += 1
	auth := nats.User_Password{"limited", "test"}
	server: nats.Connection
	assert(nats.connect(&server, primary, auth = auth, servers = {secondary},
		reconnect = nats.Reconnect_Options{max_attempts = 1, wait = 100*time.Millisecond, no_discovery = true}) == .None)
	defer close(&server)
	wait_for_ready(&server)
	rejections := 0
	nats.set_server_error_handler(&server, proc(_: ^nats.Connection, err: nats.Error, detail: string, data: rawptr) {
		count := (^int)(data)
		expected := [2]string{"micro.secondary", "micro.primary"}
		assert(err == .Permission_Violation && count^ < len(expected))
		assert(strings.contains(detail, expected[count^]) && strings.contains(detail, "using queue"))
		count^ += 1
	}, &rejections)
	service: micro.Service
	handler: micro.Handler = proc(r: ^micro.Request, _: rawptr) {
		assert(micro.respond(r, transmute([]byte)r.message.subject) == .None)
	}
	assert(micro.start(&service, &server, {name = "permissions", version = "1.0.0"}, {
		{name = "primary", subject = "micro.primary", handler = handler},
		{name = "secondary", subject = "micro.secondary", handler = handler},
	}) == .None)
	defer assert(micro.stop(&service) == .None)
	id := strings.clone(micro.service_id(&service))
	defer delete(id)
	for current, i in ([2]net.Endpoint{primary, secondary}) {
		if i == 1 {
			assert(nats.force_reconnect(&server) == .None)
			wait_for_ready(&server)
		}
		flush(&server)
		assert(rejections == i + 1 && micro.service_id(&service) == id)
		client: nats.Connection
		connect(&client, current, auth = auth)
		defer close(&client)
		allowed := "micro.primary" if i == 0 else "micro.secondary"
		denied := "micro.secondary" if i == 0 else "micro.primary"
		for verb in ([?]string{"INFO", "STATS"}) {
			r := micro_request(&client, fmt.tprintf("$SRV.%s.permissions.%s", verb, id))
			defer micro_free_reply(r)
			info: Micro_Control
			assert(r.err == .None && json.unmarshal(r.message.data, &info, allocator = context.temp_allocator) == nil)
			assert(info.id == id && len(info.endpoints) == 1 && info.endpoints[0].subject == allowed)
		}
		r := micro_request(&client, allowed)
		assert(r.err == .None && string(r.message.data) == allowed)
		micro_free_reply(r)
		r = micro_request(&client, denied)
		assert(r.err == .No_Responders)
		micro_free_reply(r)
	}
	fmt.println("PASS: denied micro endpoints omitted from discovery after startup and replay; application handler retained")
}

// Run until the Go smoke client calls the stop endpoint (runner supplies a timeout).
integration_micro_go :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	service: micro.Service
	done := false
	metadata: map[string]string
	metadata["implementation"] = "odin"
	defer delete(metadata)
	assert(micro.start(&service, &c, {name = "odin-go", version = "1.0.0", description = "Go smoke test", metadata = metadata}, {
		{name = "echo", subject = "micro.go.echo", handler = proc(r: ^micro.Request, _: rawptr) {
			assert(micro.respond(r, r.message.data) == .None)
		}},
		{name = "conflict", subject = "micro.go.conflict", handler = proc(r: ^micro.Request, _: rawptr) {
			assert(micro.respond_error(r, "409", "conflict", r.message.data) == .None)
		}},
		{name = "stop", subject = "micro.go.stop", user_data = &done, handler = proc(r: ^micro.Request, data: rawptr) {
			assert(micro.respond(r, nil) == .None)
			(^bool)(data)^ = true
		}},
	}) == .None)
	flush(&c)
	fmt.println("MICRO_GO_READY")
	assert(nbio.run_until(&done) == nil && done)
	assert(micro.stop(&service) == .None)
	flush(&c)
}
