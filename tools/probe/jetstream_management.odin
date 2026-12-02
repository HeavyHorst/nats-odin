package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"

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
	close(&c)
	assert(tracker.total_allocation_count > 0 && len(tracker.allocation_map) == 0)
	fmt.println("PASS: routed management, malformed and partial pages, stored-message validation and delete/erase flags")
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
