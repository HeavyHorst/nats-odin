package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

object_probe_route :: proc(endpoint: net.Endpoint, domain: bool) {
	c: nats.Connection
	connect(&c, endpoint, auth = nil if domain else nats.User_Password{"i", "test-i"})
	defer close(&c)
	remote, err := js.route_prefix("fromObject.")
	local: js.Route
	if domain {
		remote, err = js.route_domain("OBJECT_HUB")
		assert(err == .None)
		local, err = js.route_domain("OBJECT_LEAF")
	}
	assert(err == .None)
	missing, missing_err := js.route_prefix("missing.Object")
	assert(missing_err == .None)
	Shared :: "ROUTE_SHARED"
	Writes :: "ROUTE_WRITES"
	Mirror :: "ROUTE_MIRROR"
	Local_Only :: "ROUTE_LOCAL"
	local_bucket := object_route_open(&c, Shared, {})
	shared := object_route_open(&c, Shared, remote)
	object_route_get(&c, local_bucket, "same", {7})
	object_route_get(&c, shared, "same", {11, 12, 13})
	r: Object_Probe_Result
	assert(js.object_bucket_open(&c, Shared, object_probe_bucket, &r, timeout = 350 * time.Millisecond, route = missing) == .None)
	assert(nbio.run_until(&r.done) == nil && (r.err == js.Object_Store_Error(nats.Error.No_Responders) || r.err == js.Object_Store_Error(nats.Error.Timeout)))
	r = {}
	assert(js.object_bucket_open(&c, Local_Only, object_probe_bucket, &r, route = remote) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
	assert(object_route_open(&c, Local_Only, {}) != js.Object_Bucket{})
	object_route_scans(&c, shared, Shared)
	r = {}
	assert(js.object_get_stream(&c, shared, "same", proc(_: ^nats.Connection, chunk: []byte, _: rawptr) -> bool {
		assert(len(chunk) == 2 && chunk[0] == 11)
		return false
	}, object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Sink_Error)
	object_route_no_consumers(&c, "OBJ_ROUTE_SHARED", remote)

	r = {}
	assert(js.object_bucket_create(&c, {name = Writes, storage = .Memory}, object_probe_bucket, &r, route = remote) == .None)
	object_probe_wait(&r)
	writes := r.bucket
	object_route_failed_upload(&c, writes, remote)
	object_route_live_watch(&c, writes)
	object_route_no_consumers(&c, "OBJ_ROUTE_WRITES", remote)
	r = {}
	assert(js.object_add_link(&c, writes, "cross", {bucket = Shared, name = "same"}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	object_route_get(&c, writes, "cross", {11, 12, 13})
	r = {}
	assert(js.object_add_link(&c, writes, "local-only-link", {bucket = Local_Only, name = "same"}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_get(&c, writes, "local-only-link", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
	r = {}
	assert(js.object_add_bucket_link(&c, writes, "bucket", shared, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_get(&c, writes, "bucket", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Link)

	// Origin validation must use the same route. The mirror itself exists only remotely.
	mirror := object_route_open(&c, Mirror, remote)
	object_route_get(&c, mirror, "same", {11, 12, 13})
	object_route_scans(&c, mirror, "ROUTE_ORIGIN")
	r = {}
	assert(js.object_put(&c, mirror, "same", {44}, object_probe_value, &r) == .Invalid_Argument && !r.done)
	assert(js.object_bucket_delete(&c, Mirror, object_probe_deleted, &r, route = remote) == .None)
	object_probe_wait(&r, js.Object_Error.Bad_Bucket)
	object_route_no_consumers(&c, "OBJ_ROUTE_MIRROR", remote)
	object_route_no_consumers(&c, "OBJ_ROUTE_SHARED", remote)

	object_route_management(&c, remote, local)
	object_route_get(&c, local_bucket, "same", {7})
	fmt.println("PASS: Object route management, metadata and chunk reads, list/watch, links, local mirror and cleanup", "domain" if domain else "service prefix")
}

object_route_open :: proc(c: ^nats.Connection, name: string, route: js.Route) -> js.Object_Bucket {
	r: Object_Probe_Result
	assert(js.object_bucket_open(c, name, object_probe_bucket, &r, route = route) == .None)
	object_probe_wait(&r)
	return r.bucket
}

object_route_get :: proc(c: ^nats.Connection, b: js.Object_Bucket, name: string, value: []byte) {
	r := Object_Probe_Result{want = value, check_value = true}
	assert(js.object_get(c, b, name, object_probe_value, &r) == .None)
	object_probe_wait(&r)
}

object_route_scans :: proc(c: ^nats.Connection, b: js.Object_Bucket, metadata_bucket: string) {
	State :: struct { scan: Object_Scan_Probe, bucket: string }
	entry :: proc(_: ^nats.Connection, e: js.Object_Scan_Entry, data: rawptr) {
		s := (^State)(data)
		assert(e.info.bucket == s.bucket && e.info.name == ("same" if s.scan.entries == 0 else "remote-only"))
		s.scan.entries += 1
	}
	done :: proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
		object_scan_done(c, err, &(^State)(data).scan)
	}
	s := State{bucket = metadata_bucket}
	_, err := js.object_list(c, b, entry, done, &s)
	assert(err == .None && nbio.run_until(&s.scan.done) == nil)
	assert(s.scan.err == nil && s.scan.entries == 2)
	s = {bucket = metadata_bucket}
	id, watch_err := js.object_watch(c, b, entry, proc(c: ^nats.Connection, data: rawptr) {
		object_scan_snapshot(c, &(^State)(data).scan)
	}, done, &s)
	assert(watch_err == .None && nbio.run_until(&s.scan.snapshot) == nil && s.scan.entries == 2)
	assert(js.object_scan_stop(c, id) == .None && nbio.run_until(&s.scan.done) == nil)
	assert(s.scan.err == js.Object_Store_Error(nats.Error.Cancelled))
}

object_route_no_consumers :: proc(c: ^nats.Connection, stream: string, route: js.Route) {
	// Cleanup is asynchronous; bound polling well below the inactivity timeout.
	deadline := time.tick_add(time.tick_now(), time.Second)
	for {
		r: struct { done: bool, total: int }
		_, err := js.consumer_names(c, stream, 0, proc(_: ^nats.Connection, page: js.Names_Page, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^struct { done: bool, total: int })(data)^ = {true, page.total}
		}, &r, route = route)
		assert(err == .None && nbio.run_until(&r.done) == nil)
		if r.total == 0 { return }
		assert(time.tick_diff(time.tick_now(), deadline) > 0, stream)
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
}

object_route_live_watch :: proc(c: ^nats.Connection, writes: js.Object_Bucket) {
	State :: struct { scan: Object_Scan_Probe, live: bool }
	s: State
	id, err := js.object_watch(c, writes, proc(_: ^nats.Connection, e: js.Object_Scan_Entry, data: rawptr) {
		s := (^State)(data)
		assert(s.scan.snapshot && !s.live && e.info.bucket == "ROUTE_WRITES" && e.info.name == "odin" && e.info.chunks == 2)
		s.live = true
	}, proc(c: ^nats.Connection, data: rawptr) {
		object_scan_snapshot(c, &(^State)(data).scan)
	}, proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
		object_scan_done(c, err, &(^State)(data).scan)
	}, &s, options = {updates_only = true})
	assert(err == .None && nbio.run_until(&s.scan.snapshot) == nil)
	r: Object_Probe_Result
	assert(js.object_put(c, writes, "odin", {21, 22, 23}, object_probe_value, &r, chunk_size = 2) == .None)
	object_probe_wait(&r)
	assert(r.chunks == 2)
	deadline := time.tick_add(time.tick_now(), time.Second)
	for !s.live {
		assert(!s.scan.done && time.tick_diff(time.tick_now(), deadline) > 0)
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(js.object_scan_stop(c, id) == .None && nbio.run_until(&s.scan.done) == nil)
	assert(s.scan.err == js.Object_Store_Error(nats.Error.Cancelled))
}

object_route_failed_upload :: proc(c: ^nats.Connection, writes: js.Object_Bucket, route: js.Route) {
	State :: struct { r: Object_Probe_Result, calls: int }
	s: State
	assert(js.object_put_stream(c, writes, {name = "partial"}, proc(_: ^nats.Connection, buf: []byte, data: rawptr) -> (int, bool, bool) {
		s := (^State)(data)
		s.calls += 1
		if s.calls == 1 { buf[0] = 42; return 1, false, true }
		return 0, false, false
	}, proc(c: ^nats.Connection, r: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
		object_probe_value(c, r, err, &(^State)(data).r)
	}, &s) == .None)
	object_probe_wait(&s.r, js.Object_Error.Source_Error)
	assert(s.calls == 2)
	deadline := time.tick_add(time.tick_now(), time.Second)
	for {
		state: struct { done: bool, messages: u64 }
		_, err := js.stream_info(c, "OBJ_ROUTE_WRITES", proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^struct { done: bool, messages: u64 })(data)^ = {true, info.state.messages}
		}, &state, route = route)
		assert(err == .None && nbio.run_until(&state.done) == nil)
		if state.messages == 0 { return }
		assert(time.tick_diff(time.tick_now(), deadline) > 0, "routed partial upload was not purged")
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
}

object_route_management :: proc(c: ^nats.Connection, remote, local: js.Route) {
	Temp :: "ROUTE_MANAGEMENT"
	r: Object_Probe_Result
	assert(js.object_bucket_create(c, {name = Temp, description = "local"}, object_probe_bucket, &r, route = local) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_create_or_update(c, {name = Temp, description = "remote"}, object_probe_bucket, &r, route = remote) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_update(c, {name = Temp, description = "updated"}, object_probe_bucket, &r, route = remote) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_seal(c, Temp, object_probe_bucket, &r, route = remote) == .None)
	object_probe_wait(&r)
	for route in ([2]js.Route{remote, {}}) {
		s := struct { r: Object_Probe_Result, remote: bool }{remote = route == remote}
		assert(js.object_bucket_status(c, Temp, proc(c: ^nats.Connection, v: js.Object_Bucket_Status, err: js.Object_Store_Error, data: rawptr) {
			s := (^struct { r: Object_Probe_Result, remote: bool })(data)
			assert(err == nil && v.sealed == s.remote && v.description == ("updated" if s.remote else "local"))
			object_probe_deleted(c, err, &s.r)
		}, &s, route = route) == .None)
		object_probe_wait(&s.r)
	}
	Listing :: struct { r: Object_Probe_Result, count: int }
	done :: proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) { object_probe_deleted(c, err, &(^Listing)(data).r) }
	s: Listing
	assert(js.object_bucket_list_names(c, proc(_: ^nats.Connection, name: string, data: rawptr) {
		assert(name == "ROUTE_SHARED" || name == "ROUTE_ORIGIN" || name == "ROUTE_WRITES" || name == Temp, name)
		(^Listing)(data).count += 1
	}, done, &s, route = remote) == .None)
	object_probe_wait(&s.r)
	assert(s.count == 4)
	s = {}
	assert(js.object_bucket_list(c, proc(_: ^nats.Connection, status: js.Object_Bucket_Status, data: rawptr) {
		assert(status.name == "ROUTE_SHARED" || status.name == "ROUTE_ORIGIN" || status.name == "ROUTE_WRITES" || status.name == Temp, status.name)
		if status.name == Temp { assert(status.description == "updated" && status.sealed) }
		(^Listing)(data).count += 1
	}, done, &s, route = remote) == .None)
	object_probe_wait(&s.r)
	assert(s.count == 4)
	for route in ([2]js.Route{local, remote}) {
		r = {}
		assert(js.object_bucket_create(c, {name = "ROUTE_DELETE"}, object_probe_bucket, &r, route = route) == .None)
		object_probe_wait(&r)
	}
	r = {}
	assert(js.object_bucket_delete(c, "ROUTE_DELETE", object_probe_deleted, &r, route = remote) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_open(c, "ROUTE_DELETE", object_probe_bucket, &r, route = remote) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
	assert(object_route_open(c, "ROUTE_DELETE", {}) != js.Object_Bucket{})
}
