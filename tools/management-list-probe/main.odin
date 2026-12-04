package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:os"
import "core:strings"
import "core:time"

Result :: struct {
	id: js.Management_List_ID,
	n: int,
	done, cancel_in_row, pending_cancel, cancel_between_pages, real: bool,
	prefix: string,
	expected: js.Error,
}

done :: proc(c: ^nats.Connection, err: js.Error, data: rawptr) {
	r := (^Result)(data)
	assert(!r.done)
	if want, present := r.expected.(js.API_Error); present {
		got, api := err.(js.API_Error)
		assert(api && got.code == want.code && got.err_code == want.err_code && got.description == want.description)
	} else { assert(err == r.expected, fmt.tprintf("%s after %d rows: got %v, want %v", r.prefix, r.n, err, r.expected)) }
	assert(js.management_list_cancel(c, r.id) == .Invalid_Argument)
	r.done = true
}

name :: proc(c: ^nats.Connection, item: string, data: rawptr) {
	r := (^Result)(data)
	assert(item == fmt.tprintf("%s%04d", r.prefix, r.n), item)
	r.n += 1
	if r.cancel_in_row {
		assert(js.management_list_cancel(c, r.id) == .None)
		assert(!r.done && js.management_list_cancel(c, r.id) == .Invalid_Argument)
		assert(item == "ML0000") // The borrow survives cancellation until return.
	}
	if r.cancel_between_pages {
		assert(r.n == 1)
		// The walker queues page 2 after this entry returns. The peer holds
		// its reply until the flush after completion; cancel with the same ID.
		assert(nats.flush(c, proc(c: ^nats.Connection, err: nats.Error, data: rawptr) {
			r := (^Result)(data)
			assert(err == .None && !r.done)
			assert(js.management_list_cancel(c, r.id) == .None && r.done)
		}, r) == .None)
	}
}

stream :: proc(c: ^nats.Connection, info: js.Stream_Info, data: rawptr) {
	r := (^Result)(data)
	if r.real && r.n < 256 { assert(len(info.config.description) == 4096 && strings.trim(info.config.description, "d") == "") }
	name(c, info.config.name, data)
}

consumer :: proc(c: ^nats.Connection, info: js.Consumer_Info, data: rawptr) {
	r := (^Result)(data)
	assert(info.stream_name == "CONSUMERS")
	assert(info.config.ephemeral == !r.real)
	if r.real && r.n < 256 { assert(len(info.config.description) == 4096 && strings.trim(info.config.description, "d") == "") }
	name(c, info.name, data)
}

wait :: proc(c: ^nats.Connection, r: ^Result, count: int, err: nats.Error) {
	assert(err == .None && r.id != 0)
	if r.pending_cancel {
		other: nats.Connection
		assert(js.management_list_cancel(&other, r.id) == .Invalid_Argument)
		assert(js.management_list_cancel(c, r.id) == .None && r.done)
	}
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.n == count, fmt.tprintf("got %d rows, want %d", r.n, count))
	assert(js.management_list_cancel(c, r.id) == .Invalid_Argument)
}

Reentrant :: struct { first, second: Result, route: js.Route }

restart_from_completion :: proc(c: ^nats.Connection) {
	route, route_err := js.route_prefix("wire.restart")
	assert(route_err == .None)
	r := Reentrant{first = {prefix = "ML"}, second = {prefix = "ML"}, route = route}
	err: nats.Error
	r.first.id, err = js.stream_list_names(c, proc(c: ^nats.Connection, item: string, data: rawptr) {
		name(c, item, &(^Reentrant)(data).first)
	}, proc(c: ^nats.Connection, err: js.Error, data: rawptr) {
		r := (^Reentrant)(data)
		done(c, err, &r.first)
		start_err: nats.Error
		r.second.id, start_err = js.stream_list_names(c, name, done, &r.second, filter = "ml.>", route = r.route)
		assert(start_err == .None && r.second.id != 0 && r.second.id != r.first.id)
		assert(!r.second.done && js.management_list_cancel(c, r.first.id) == .Invalid_Argument)
	}, &r, filter = "ml.>", route = route)
	wait(c, &r.first, 1, err)
	wait(c, &r.second, 1, .None)
	barrier(c) // The peer also sends duplicate replies for both walks.
}

close_walk :: proc(c: ^nats.Connection, from_row: bool) {
	r := Result{prefix = "ML", expected = nats.Error.Disconnected}
	route, route_err := js.route_prefix("wire.close_row" if from_row else "wire.close_pending")
	assert(route_err == .None)
	err: nats.Error
	r.id, err = js.stream_list_names(c, proc(c: ^nats.Connection, item: string, data: rawptr) {
		r := (^Result)(data)
		name(c, item, data)
		nats.close(c)
		assert(!r.done && item == "ML0000") // Closing does not end the active borrow.
	}, done, &r, filter = "ml.>", route = route)
	assert(err == .None)
	if !from_row {
		barrier(c) // The peer has seen but not answered the request.
		assert(!r.done)
		nats.close(c)
		assert(r.done)
	}
	wait(c, &r, 1 if from_row else 0, err)
	for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(js.management_list_cancel(c, r.id) == .Invalid_Argument)
}

barrier :: proc(c: ^nats.Connection) {
	seen := false
	assert(nats.flush(c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^bool)(data)^ = true
	}, &seen) == .None)
	assert(nbio.run_until(&seen) == nil && seen)
}

wire :: proc(c: ^nats.Connection) {
	Kind :: enum { Stream_Name, Stream_List, Consumer_Name, Consumer_List }
	for scenario in ([]struct {label: string, kind: Kind, n: int, err: js.Error}{
		{"clamp",    .Stream_Name, 2, nil},
		{"echo",     .Consumer_Name, 2, nil},
		{"cluster",  .Stream_List, 2, nil},
		{"short",    .Consumer_List, 2, nil},
		{"empty",    .Stream_Name, 0, nil},
		{"stuck",    .Consumer_Name, 1, js.Client_Error.Invalid_Response},
		{"rewind",   .Stream_Name, 1, js.Client_Error.Invalid_Response},
		{"badlimit", .Stream_Name, 0, js.Client_Error.Invalid_Response},
		{"badrow",   .Consumer_List, 0, js.Client_Error.Invalid_Response},
		{"offline",  .Stream_List, 1, js.Client_Error.Invalid_Response},
		{"apierror", .Consumer_Name, 0, js.API_Error{404, 10059, "stream not found"}},
		{"rowstop",  .Stream_Name, 1, nats.Error.Cancelled},
		{"pending",  .Consumer_List, 0, nats.Error.Cancelled},
		{"between",  .Stream_Name, 1, nats.Error.Cancelled},
		{"deadline", .Stream_Name, 1, nats.Error.Timeout},
	}) {
		route, route_err := js.route_prefix(fmt.tprintf("wire.%s", scenario.label))
		assert(route_err == .None)
		r := Result{prefix = "MC" if scenario.kind == .Consumer_Name || scenario.kind == .Consumer_List else "ML", expected = scenario.err,
			cancel_in_row = scenario.label == "rowstop", pending_cancel = scenario.label == "pending", cancel_between_pages = scenario.label == "between"}
		err: nats.Error
		switch scenario.kind {
		case .Stream_Name:
			r.id, err = js.stream_list_names(c, name, done, &r, filter = "ml.>", route = route,
				timeout = 450 * time.Millisecond if scenario.label == "deadline" else js.DEFAULT_TIMEOUT)
		case .Stream_List: r.id, err = js.stream_list_all(c, stream, done, &r, filter = "ml.>", route = route)
		case .Consumer_Name: r.id, err = js.consumer_list_names(c, "CONSUMERS", name, done, &r, route = route)
		case .Consumer_List: r.id, err = js.consumer_list_all(c, "CONSUMERS", consumer, done, &r, route = route)
		}
		wait(c, &r, scenario.n, err)
		barrier(c)
	}
	// Rejected start must not invoke callbacks; the wire peer expects no request.
	id, err := js.stream_list_names(c, name, done, nil, filter = "ml.>.bad")
	assert(id == 0 && err == .Invalid_Argument)
	unc := nats.Connection{}
	id, err = js.stream_list_names(&unc, name, done, nil)
	assert(id == 0 && err == .Invalid_State)
	fmt.println("wire: management pagination, shrink, malformed/incomplete pages, errors, cancellation and deadline passed")
	restart_from_completion(c)
	close_walk(c, true)
}

real :: proc(c: ^nats.Connection) {
	r := Result{prefix = "ML", real = true}
	err: nats.Error
	r.id, err = js.stream_list_names(c, name, done, &r, filter = "ml.>")
	wait(c, &r, 1025, err)
	fmt.println("Odin: stream names passed")
	r = {prefix = "ML", real = true}
	r.id, err = js.stream_list_all(c, stream, done, &r, filter = "ml.>")
	wait(c, &r, 1025, err)
	fmt.println("Odin: stream details passed")
	r = {prefix = "MC", real = true}
	r.id, err = js.consumer_list_names(c, "CONSUMERS", name, done, &r)
	wait(c, &r, 1025, err)
	fmt.println("Odin: consumer names passed")
	r = {prefix = "MC", real = true}
	r.id, err = js.consumer_list_all(c, "CONSUMERS", consumer, done, &r)
	wait(c, &r, 1025, err)
	fmt.println("Odin traversal: all four lists matched 1025 ordered entries")

	r = {}
	r.id, err = js.stream_list_names(c, name, done, &r, filter = "does.not.match")
	wait(c, &r, 0, err)
	r = {}
	r.id, err = js.consumer_list_all(c, "ML0000", consumer, done, &r)
	wait(c, &r, 0, err)

	// Existing page calls retain manual offsets, request IDs and page values.
	last := false
	id, page_err := js.stream_list(c, 1024, proc(_: ^nats.Connection, page: js.Streams_Page, err: js.Error, data: rawptr) {
		assert(err == nil && page.offset == 1024 && page.total == 1025 && len(page.streams) == 1)
		assert(page.streams[0].config.name == "ML1024")
		(^bool)(data)^ = true
	}, &last, filter = "ml.>")
	assert(page_err == .None && id != 0 && nbio.run_until(&last) == nil && last)
}

connect :: proc(c: ^nats.Connection) {
	assert(nats.connect_urls(c, {os.args[2]}) == .None)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.state == .Ready)
}

main :: proc() {
	assert(len(os.args) == 3)
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	connect(&c)
	defer nats.close(&c)
	if os.args[1] == "wire" {
		wire(&c)
		connect(&c)
		close_walk(&c, false)
		fmt.println("wire: close from row, close while pending and restart from completion passed")
	} else { assert(os.args[1] == "broker"); real(&c) }
}
