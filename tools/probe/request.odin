package main

import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:time"

Request_Result :: struct { calls: int, err: nats.Error, expected: string }

on_request_result :: proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
	result := (^Request_Result)(data)
	result.calls += 1
	result.err = err
	if err == .None {
		assert(string(msg.data) == result.expected)
		if result.expected == "one" {
			value, found := nats.header_value(msg, "x-reply")
			assert(found && value == "ok")
		}
	}
}

integration_request :: proc(endpoint: net.Endpoint, tls: Maybe(nats.TLS_Options) = nil, auth: nats.Auth = nil) {
	requester, responder: nats.Connection
	connect(&requester, endpoint, tls, auth)
	connect(&responder, endpoint, tls, auth)
	late_reply := ""
	defer delete(late_reply)
	_, err := nats.subscribe(&responder, "request.*", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		if msg.subject == "request.silent" {
			reply := (^string)(data)
			delete(reply^)
			reply^ = strings.clone(msg.reply)
		} else if string(msg.data) == "one" {
			value, found := nats.header_value(msg, "x-tag")
			assert(found && value == "first: value")
			cursor := nats.header_fields(msg)
			first, first_ok := nats.next_header(&cursor)
			second, second_ok := nats.next_header(&cursor)
			_, extra := nats.next_header(&cursor)
			assert(first_ok && second_ok && !extra && first.name == "X-Tag" && second.name == "X-Tag" && second.value == "")
			assert(nats.publish(c, msg.reply, msg.data, headers = {{"X-Reply", "ok"}}) == .None)
		} else {
			assert(nats.publish(c, msg.reply, msg.data) == .None)
		}
	}, &late_reply)
	assert(err == .None)
	flush(&responder)
	assert(nats.publish(&requester, "request.echo", nil, headers = {{"Bad Name", "x"}}) == .Invalid_Argument)
	assert(nats.publish(&requester, "request.echo", nil, headers = {{"X", "x\r\ny"}}) == .Invalid_Argument)
	limit := make([]byte, requester.max_payload)
	defer delete(limit)
	assert(nats.publish(&requester, "request.echo", limit, headers = {{"X", "y"}}) == .Payload_Too_Large)

	first := Request_Result{expected = "one"}
	second := Request_Result{expected = "two"}
	missing, silent, cancelled: Request_Result
	_, err = nats.request(&requester, "request.echo", transmute([]byte)string("one"), on_request_result, &first,
		headers = {{"X-Tag", "first: value"}, {"X-Tag", ""}})
	assert(err == .None)
	_, err = nats.request(&requester, "request.echo", transmute([]byte)string("two"), on_request_result, &second)
	assert(err == .None)
	_, err = nats.request(&requester, "unserved.request", nil, on_request_result, &missing)
	assert(err == .None)
	id, cancel_err := nats.request(&requester, "request.echo", nil, on_request_result, &cancelled)
	assert(cancel_err == .None && nats.cancel_request(&requester, id) == .None)
	assert(cancelled.calls == 1 && cancelled.err == .Cancelled)
	_, err = nats.request_until(&requester, "request.silent", nil, time.tick_add(time.tick_now(), -time.Second), on_request_result, &silent)
	assert(err == .Timeout && silent.calls == 0)
	_, err = nats.request_until(&requester, "request.silent", nil, time.tick_add(time.tick_now(), 150 * time.Millisecond), on_request_result, &silent)
	assert(err == .None)
	for first.calls + second.calls + missing.calls + silent.calls < 4 { assert(nbio.tick(10 * time.Millisecond) == nil) }
	assert(first.err == .None && second.err == .None && missing.err == .No_Responders && silent.err == .Timeout)
	assert(late_reply != "" && nats.publish(&responder, late_reply, nil) == .None)
	flush(&responder)
	flush(&requester)
	assert(silent.calls == 1 && cancelled.calls == 1 && requester.state == .Ready)
	time.sleep(100 * time.Millisecond) // Age nbio's clock without ticking the loop.
	after_pause: Request_Result
	deadline := time.tick_add(time.tick_now(), 40 * time.Millisecond)
	_, err = nats.request_until(&requester, "request.silent", nil, deadline, on_request_result, &after_pause)
	assert(err == .None)
	for after_pause.calls == 0 { assert(nbio.tick(10 * time.Millisecond) == nil) }
	assert(after_pause.calls == 1 && after_pause.err == .Timeout && time.tick_diff(deadline, time.tick_now()) >= 0)
	closed: Request_Result
	_, err = nats.request(&requester, "request.silent", nil, on_request_result, &closed)
	assert(err == .None)
	close(&requester)
	assert(closed.calls == 1 && closed.err == .Disconnected)
	close(&responder)
	fmt.println("PASS: headers on request and reply, repeated fields, invalid and oversized headers; request deadlines, cancellation and no responders")
}
