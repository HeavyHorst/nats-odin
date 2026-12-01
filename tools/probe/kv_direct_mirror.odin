package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"

// The broker maps the origin's Direct Get to the mirror's Direct Get. This
// forces the two possible mirror replies instead of relying on queue selection.
kv_direct_mirror_paths :: proc(c: ^nats.Connection) {
	done := false
	_, err := js.stream_create(c, {name = "KV_DIRECT_ORIGIN", subjects = {"$KV.DIRECT_ORIGIN.>"}, storage = .Memory,
		max_msgs_per_subject = 4, max_msg_size = -1, allow_rollup = true, allow_direct = true, deny_delete = true},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil, fmt.tprintf("create origin: %v", err))
			(^bool)(data)^ = true
		}, &done)
	assert(err == .None && nbio.run_until(&done) == nil && done)
	r: KV_Result
	assert(js.bucket_open(c, "DIRECT_ORIGIN", kv_opened, &r) == .None)
	kv_wait(&r)
	origin := r.bucket
	kv_scan_put(c, origin, "skipped", 1)
	kv_scan_put(c, origin, "copied", 2)
	r = {}
	assert(js.bucket_create(c, {name = "DIRECT_MIRROR", storage = .Memory, mirror = js.KV_Origin{
		bucket = "DIRECT_ORIGIN", start_revision = 2}}, kv_opened, &r) == .None)
	kv_wait(&r)
	mirror := r.bucket
	kv_wait_visible(c, mirror, "copied", {2})
	kv_check(c, origin, "copied", {2}, revision = 2)
	kv_check(c, origin, "skipped", {1}, revision = 1)
	kv_check(c, origin, "missing", err = js.KV_Error.Key_Not_Found)
	kv_scan_put(c, origin, "copied", 3)
	r = {}
	assert(js.update(c, mirror, "copied", {4}, 2, kv_written, &r) == .None)
	kv_wait(&r, js.KV_Error.Revision_Mismatch)
	r = {}
	assert(js.purge(c, mirror, "copied", kv_written, &r, revision = 2) == .None)
	kv_wait(&r, js.KV_Error.Revision_Mismatch)
	assert(kv_check(c, origin, "copied", {3}) == 3)
	fmt.println("PASS: origin recovered from both mirror Direct Get replies and false misses")
}
