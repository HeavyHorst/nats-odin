package jetstream

import "../nats"
import "base:runtime"
import "core:encoding/base64"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:testing"
import "core:time"

// Use an explicitly provisioned loopback NATS broker; JetStream need not
// be enabled. Core responders exercise the API and data paths on one connection.
@(private) TRACE_TEST_PORT :: #config(TRACE_TEST_PORT, 0)

@(private) Trace_Event :: struct { subject, payload, headers: string }
@(private) Trace_Test :: struct {
	events: [16]Trace_Event,
	count, done, rows: int,
}

@(private)
record_trace :: proc(s: ^Trace_Test, subject: string, payload: []byte, headers: string) {
	a := runtime.heap_allocator()
	s.events[s.count] = {strings.clone(subject, a), strings.clone(string(payload), a), strings.clone(headers, a)}
	s.count += 1
}

@(private)
trace_hooks :: proc(s: ^Trace_Test) -> Client_Trace {
	return {
		request_sent = proc(subject: string, payload: []byte, data: rawptr) { record_trace((^Trace_Test)(data), subject, payload, "") },
		response_received = proc(subject: string, payload: []byte, headers: string, data: rawptr) {
			record_trace((^Trace_Test)(data), subject, payload, headers)
		},
		data = s,
	}
}

@(private)
free_trace_events :: proc(s: ^Trace_Test) {
	a := runtime.heap_allocator()
	for e in s.events[:s.count] { delete(e.subject, a); delete(e.payload, a); delete(e.headers, a) }
}

@(private)
trace_test_connect :: proc(c: ^nats.Connection) {
	endpoint, err := net.resolve_ip4(fmt.tprintf("127.0.0.1:%d", TRACE_TEST_PORT))
	assert(err == nil && nats.connect(c, endpoint) == .None)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Second) == nil) }
	assert(c.state == .Ready)
}

@(private)
trace_test_wait :: proc(s: ^Trace_Test, done: int) {
	deadline := time.tick_add(time.tick_now(), 5 * time.Second)
	for s.done < done { assert(nbio.tick(10 * time.Millisecond) == nil && time.tick_diff(time.tick_now(), deadline) > 0) }
	assert(s.done == done)
}

@(test)
test_client_trace_routed_exchange_and_boundary :: proc(t: ^testing.T) {
	when TRACE_TEST_PORT == 0 { return }
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	s: Trace_Test
	defer free_trace_events(&s)
	c: nats.Connection
	trace_test_connect(&c)
	defer { nats.close(&c); assert(nbio.run() == nil) }
	good :: `{"success":true,"purged":2}`
	failure :: `{"error":{"code":404,"err_code":10059,"description":"missing"}}`
	fields :: "NATS/1.0\r\nX-Trace: one\r\nX-Trace: two\r\n\r\n"
	_, sub_err := nats.subscribe(&c, "trace.>", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		body := good
		switch msg.subject {
		case "trace.STREAM.PURGE.OK", "trace.STREAM.PURGE.PLAIN":
		case "trace.STREAM.DELETE.BAD": body = failure
		case "trace.STREAM.DELETE.SILENT": return
		case "trace.STREAM.PURGE.DATA": body = `{"stream":"S","seq":1}`
		case "trace.CONSUMER.MSG.NEXT.S.C": body = "delivery without broker ACK metadata"
		case: panic("unexpected subject")
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body, headers = {{"X-Trace", "one"}, {"X-Trace", "two"}}) == .None)
	})
	assert(sub_err == .None)
	plain, route_err := route_prefix("trace.")
	assert(route_err == .None)
	route := route_with_client_trace(plain, trace_hooks(&s))
	check_purge := proc(_: ^nats.Connection, value: Purge_Result, err: Error, data: rawptr) {
		s := (^Trace_Test)(data)
		assert(err == nil && value.purged == 2 && s.count == 2)
		s.done += 1
	}
	_, start := stream_purge(&c, "OK", check_purge, &s, route = route, filter = "some.*", keep = 3)
	assert(start == .None && s.count == 1 && s.done == 0)
	route = {} // The outstanding response must not borrow the caller's route.
	trace_test_wait(&s, 1)
	testing.expect_value(t, s.events[0], Trace_Event{"trace.STREAM.PURGE.OK", `{"filter":"some.*","keep":3,"seq":0}`, ""})
	testing.expect_value(t, s.events[1], Trace_Event{"trace.STREAM.PURGE.OK", good, fields})
	_, start = stream_purge(&c, "PLAIN", check_purge, &s, route = plain)
	assert(start == .None)
	trace_test_wait(&s, 2)

	route = route_with_client_trace(plain, trace_hooks(&s))
	_, start = stream_delete(&c, "BAD", proc(_: ^nats.Connection, _: Delete_Result, err: Error, data: rawptr) {
		s := (^Trace_Test)(data)
		assert(err == Error(API_Error{404, 10059, "missing"}) && s.count == 4)
		s.done += 1
	}, &s, route = route)
	assert(start == .None)
	trace_test_wait(&s, 3)
	testing.expect_value(t, s.events[3], Trace_Event{"trace.STREAM.DELETE.BAD", failure, fields})
	_, start = stream_delete(&c, "SILENT", proc(_: ^nats.Connection, _: Delete_Result, err: Error, data: rawptr) {
		assert(err == Error(nats.Error.Timeout))
		(^Trace_Test)(data).done += 1
	}, &s, timeout = 100 * time.Millisecond, route = route)
	assert(start == .None)
	trace_test_wait(&s, 4)
	testing.expect(t, s.count == 5 && s.events[4] == Trace_Event{"trace.STREAM.DELETE.SILENT", "", ""})
	_, start = nats.request(&c, "trace.STREAM.PURGE.OK", nil, proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
		assert(err == .None && string(msg.data) == good)
		(^Trace_Test)(data).done += 1
	}, &s)
	assert(start == .None)
	_, start = publish(&c, "trace.STREAM.PURGE.DATA", nil, proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		assert(err == nil && ack.sequence == 1)
		(^Trace_Test)(data).done += 1
	}, &s)
	assert(start == .None)
	_, start = fetch_no_wait(&c, "S", "C", 1, proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("accepted delivery without broker ACK metadata")
	}, proc(_: ^nats.Connection, result: Fetch_Result, data: rawptr) {
		assert(result == Fetch_Result{0, .Failed, Client_Error.Invalid_Response})
		(^Trace_Test)(data).done += 1
	}, &s, route = route)
	assert(start == .None)
	trace_test_wait(&s, 7)
	closed: nats.Connection
	_, start = stream_purge(&closed, "OK", check_purge, &s, route = route)
	assert(start == .Invalid_State && s.done == 7)
	testing.expect_value(t, s.count, 5)
	missing, missing_err := route_prefix("no-responder")
	assert(missing_err == .None)
	_, start = stream_delete(&c, "ABSENT", proc(_: ^nats.Connection, _: Delete_Result, err: Error, data: rawptr) {
		assert(err == Error(nats.Error.No_Responders))
		(^Trace_Test)(data).done += 1
	}, &s, route = route_with_client_trace(missing, trace_hooks(&s)))
	assert(start == .None)
	trace_test_wait(&s, 8)
	testing.expect_value(t, s.count, 6)
	_, start = stream_delete(&c, "SILENT", proc(_: ^nats.Connection, _: Delete_Result, err: Error, data: rawptr) {
		assert(err == Error(nats.Error.Disconnected))
		(^Trace_Test)(data).done += 1
	}, &s, route = route)
	assert(start == .None)
	nats.close(&c)
	trace_test_wait(&s, 9)
	testing.expect_value(t, s.count, 7)
}

@(test)
test_client_trace_specialized_api_paths :: proc(t: ^testing.T) {
	when TRACE_TEST_PORT == 0 { return }
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	s: Trace_Test
	defer free_trace_events(&s)
	c: nats.Connection
	trace_test_connect(&c)
	defer { nats.close(&c); assert(nbio.run() == nil) }
	_, sub_err := nats.subscribe(&c, "special.>", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		body := `{"error":{"code":400,"err_code":10000}}`
		switch msg.subject {
		case "special.STREAM.INFO.S":
			body = `{"config":{"name":"S"},"state":{"subjects":{"a":1}},"total":2,"offset":0,"limit":1}`
			if strings.contains(string(msg.data), `"offset":1`) {
				body = `{"config":{"name":"S"},"state":{"subjects":{"b":1}},"total":2,"offset":1,"limit":1}`
			}
		case "special.STREAM.INFO.KV_K", "special.STREAM.INFO.OBJ_O":
		case "special.DIRECT.GET.S":
			assert(nats.publish(c, msg.reply, transmute([]byte)string("contents"), headers = {
				{"Nats-Stream", "S"}, {"Nats-Subject", "a"}, {"Nats-Sequence", "1"}, {"Nats-Time-Stamp", "2026-01-01T00:00:00Z"},
			}) == .None)
			return
		case: panic("unexpected subject")
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	})
	assert(sub_err == .None)
	plain, route_err := route_prefix("special")
	assert(route_err == .None)
	route := route_with_client_trace(plain, trace_hooks(&s))
	assert(stream_list_subjects(&c, "S", ">", proc(_: ^nats.Connection, subject: string, count: u64, data: rawptr) {
		s := (^Trace_Test)(data)
		assert(count == 1 && subject == ("a" if s.rows == 0 else "b"))
		s.rows += 1
	}, proc(_: ^nats.Connection, err: Error, data: rawptr) {
		assert(err == nil)
		(^Trace_Test)(data).done += 1
	}, &s, route = route) == .None)
	trace_test_wait(&s, 1)
	testing.expect(t, s.rows == 2 && s.count == 4)
	for i in 0..<4 { testing.expect_value(t, s.events[i].subject, "special.STREAM.INFO.S") }
	testing.expect(t, strings.contains(s.events[2].payload, `"offset":1`))
	assert(bucket_status(&c, "K", proc(_: ^nats.Connection, _: Bucket_Status, err: Error, data: rawptr) {
		assert(err == Error(API_Error{400, 10000, ""}))
		(^Trace_Test)(data).done += 1
	}, &s, route = route) == .None)
	trace_test_wait(&s, 2)
	assert(object_bucket_seal(&c, "O", proc(_: ^nats.Connection, _: Object_Bucket, err: Object_Store_Error, data: rawptr) {
		assert(err == Object_Store_Error(Client_Error.Invalid_Response)) // Synthetic reply has no seal response type.
		(^Trace_Test)(data).done += 1
	}, &s, route = route) == .None)
	trace_test_wait(&s, 3)
	_, start := stream_get_message(&c, "S", proc(_: ^nats.Connection, msg: Stored_Message, err: Error, data: rawptr) {
		assert(err == nil && string(msg.value) == "contents")
		(^Trace_Test)(data).done += 1
	}, &s, sequence = 1, direct = true, route = route)
	assert(start == .None)
	trace_test_wait(&s, 4)
	testing.expect_value(t, s.count, 10)
	for subject, i in ([3]string{"special.STREAM.INFO.KV_K", "special.STREAM.INFO.OBJ_O", "special.DIRECT.GET.S"}) {
		testing.expect_value(t, s.events[4 + 2*i].subject, subject)
		testing.expect_value(t, s.events[5 + 2*i].subject, subject)
	}
	testing.expect_value(t, s.events[9].payload, "contents")
	testing.expect(t, strings.contains(s.events[9].headers, "Nats-Stream: S\r\n"))
}

@(test)
test_client_trace_kv_cleanup_reply_after_cancel :: proc(t: ^testing.T) {
	when TRACE_TEST_PORT == 0 { return }
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	State :: struct { trace: Trace_Test, create, cleanup: string }
	s: State
	defer { free_trace_events(&s.trace); delete(s.create); delete(s.cleanup) }
	c: nats.Connection
	trace_test_connect(&c)
	defer { nats.close(&c); assert(nbio.run() == nil) }
	_, sub_err := nats.subscribe(&c, "held.CONSUMER.>", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		if strings.has_prefix(msg.subject, "held.CONSUMER.CREATE.") {
			assert(s.create == "")
			s.create = strings.clone(msg.reply)
		} else {
			assert(strings.has_prefix(msg.subject, "held.CONSUMER.DELETE.") && s.cleanup == "")
			s.cleanup = strings.clone(msg.reply)
		}
		s.trace.done += 1
	}, &s)
	assert(sub_err == .None)
	route, err := route_prefix("held")
	assert(err == .None)
	bucket := Bucket{route = route_with_client_trace(route, trace_hooks(&s.trace))}
	bucket.name_len = copy(bucket.name_bytes[:], "K")
	id, start := kv_watch(&c, bucket, proc(_: ^nats.Connection, _: KV_Scan_Entry, _: rawptr) { panic("unexpected entry") },
		proc(_: ^nats.Connection, _: rawptr) { panic("unexpected snapshot") },
		proc(_: ^nats.Connection, err: Error, data: rawptr) {
			s := (^State)(data)
			assert(err == Error(nats.Error.Cancelled) && s.trace.done == 1 && s.trace.count == 2)
			assert(strings.has_prefix(s.trace.events[1].subject, "held.CONSUMER.DELETE.KV_K."))
			s.trace.done += 1
		}, &s)
	assert(start == .None)
	trace_test_wait(&s.trace, 1)
	assert(kv_stop(&c, id) == .None && s.trace.done == 2)
	trace_test_wait(&s.trace, 3) // Cleanup reached the broker after public completion.
	assert(nats.publish(&c, s.create, transmute([]byte)string(`{"error":{"code":404,"err_code":10059}}`)) == .None)
	assert(nats.publish(&c, s.cleanup, transmute([]byte)string(`{"success":true}`)) == .None)
	assert(nats.flush(&c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^Trace_Test)(data).done += 1
	}, &s.trace) == .None)
	trace_test_wait(&s.trace, 4)
	testing.expect_value(t, s.trace.count, 2)
}

@(test)
test_client_trace_object_create_reply_after_cancel :: proc(t: ^testing.T) {
	when TRACE_TEST_PORT == 0 { return }
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	State :: struct { trace: Trace_Test, create: string }
	s: State
	defer { free_trace_events(&s.trace); delete(s.create) }
	c: nats.Connection
	trace_test_connect(&c)
	defer { nats.close(&c); assert(nbio.run() == nil) }
	_, sub_err := nats.subscribe(&c, "objheld.>", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		switch {
		case msg.subject == "objheld.STREAM.MSG.GET.OBJ_O":
			meta :: `{"name":"item","bucket":"O","nuid":"fixture","size":1,"chunks":1,"digest":"SHA-256=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`
			encoded := base64.encode(transmute([]byte)string(meta))
			defer delete(encoded)
			body := fmt.tprintf(`%s%s%s`, `{"message":{"subject":"$O.O.M.aXRlbQ==","seq":1,"time":"2026-01-01T00:00:00Z","data":"`, encoded, `"}}`)
			assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
		case strings.has_prefix(msg.subject, "objheld.CONSUMER.CREATE.OBJ_O."):
			assert(s.create == "")
			s.create = strings.clone(msg.reply)
			s.trace.done += 1
		case strings.has_prefix(msg.subject, "objheld.CONSUMER.DELETE.OBJ_O."):
			assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"success":true}`)) == .None)
			s.trace.done += 1
		case: panic("unexpected Object Store request")
		}
	}, &s)
	assert(sub_err == .None)
	route, err := route_prefix("objheld")
	assert(err == .None)
	bucket := Object_Bucket{route = route_with_client_trace(route, trace_hooks(&s.trace))}
	bucket.length = copy(bucket.name[:], "O")
	id, start := object_get_stream_cancellable(&c, bucket, "item", proc(_: ^nats.Connection, _: []byte, _: rawptr) -> bool {
		panic("unexpected chunk")
	}, proc(_: ^nats.Connection, _: Object_Result, err: Object_Store_Error, data: rawptr) {
		s := (^State)(data)
		assert(err == Object_Store_Error(nats.Error.Cancelled) && s.trace.done == 1 && s.trace.count == 3,
			fmt.tprintf("unexpected completion: %v, events: %v", err, s.trace.events[:s.trace.count]))
		s.trace.done += 1
	}, &s)
	assert(start == .None)
	trace_test_wait(&s.trace, 1)
	assert(object_cancel(&c, id) == .None && s.trace.done == 2)
	assert(nats.publish(&c, s.create, transmute([]byte)string(`{"error":{"code":404,"err_code":10059}}`)) == .None)
	trace_test_wait(&s.trace, 3)
	assert(nats.flush(&c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^Trace_Test)(data).done += 1
	}, &s.trace) == .None)
	trace_test_wait(&s.trace, 4)
	testing.expect_value(t, s.trace.count, 3)
}
