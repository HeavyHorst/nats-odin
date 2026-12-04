package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:time"

kv_ttl_paths :: proc(c: ^nats.Connection) {
	r: KV_Result
	assert(js.bucket_create(c, {name = "TTL_DISABLED", storage = .Memory}, kv_opened, &r) == .None)
	kv_wait(&r)
	disabled := r.bucket
	r = {}
	assert(js.create(c, disabled, "timed", {1}, kv_written, &r, ttl = time.Second) == .Invalid_Argument && !r.done)
	assert(js.purge(c, disabled, "timed", kv_written, &r, ttl = time.Second) == .Invalid_Argument && !r.done)
	assert(js.bucket_create(c, {name = "SMALL", storage = .Memory, allow_msg_ttl = true, max_value_size = 320}, kv_opened, &r) == .None)
	kv_wait(&r)
	small := r.bucket
	r = {}
	value: [223]byte
	assert(js.create(c, small, "limit", value[:], kv_written, &r, ttl = 5 * time.Second) == .None)
	kv_wait(&r)
	assert(kv_check(c, small, "limit", value[:]) == r.revision)
	r = {}
	assert(js.bucket_create(c, {name = "TTL_ENABLED", storage = .Memory, history = 2, limit_marker_ttl = 2 * time.Second}, kv_opened, &r) == .None)
	kv_wait(&r)
	b := r.bucket
	r = {}
	assert(js.bucket_open(c, "TTL_ENABLED", kv_opened, &r) == .None)
	kv_wait(&r)
	b = r.bucket
	r = {}
	invalid_durations := [?]time.Duration{-time.Second, time.Millisecond, time.Second - time.Nanosecond}
	for invalid in invalid_durations {
		assert(js.create(c, b, "timed", {1}, kv_written, &r, ttl = invalid) == .Invalid_Argument && !r.done)
	}
	assert(js.delete_key(c, b, "recreated", kv_written, &r) == .None)
	kv_wait(&r)
	tombstone := r.revision
	r = {}
	assert(js.create(c, b, "recreated", {2}, kv_written, &r, ttl = 1500 * time.Millisecond) == .None)
	kv_wait(&r)
	assert(r.revision > tombstone && kv_check(c, b, "recreated", {2}) == r.revision)
	recreated := r.revision
	r = {}
	assert(js.create(c, b, "timed", {3}, kv_written, &r, ttl = 1500 * time.Millisecond) == .None)
	kv_wait(&r)
	timed := kv_check(c, b, "timed", {3})
	watch: KV_Scan_Probe
	defer kv_scan_reset(&watch)
	watch.stop_count = 1
	watch.id, _ = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &watch,
		filters = {"timed"}, options = {updates_only = true})
	assert(watch.id != 0 && nbio.run_until(&watch.snapshot) == nil && watch.snapshot)
	r = {}
	assert(js.bucket_create(c, {name = "TTL_PURGE", storage = .Memory, allow_msg_ttl = true}, kv_opened, &r) == .None)
	kv_wait(&r)
	purge_bucket := r.bucket
	r = {}
	assert(js.put(c, purge_bucket, "untimed", {4}, kv_written, &r) == .None)
	kv_wait(&r)
	prior := r.revision
	r = {}
	assert(js.purge(c, purge_bucket, "untimed", kv_written, &r, revision = prior, ttl = 1500 * time.Millisecond) == .None)
	kv_wait(&r)
	assert(kv_check(c, purge_bucket, "untimed", err = js.KV_Error.Key_Deleted, operation = .Purge) == r.revision)
	kv_check(c, purge_bucket, "untimed", err = js.KV_Error.Key_Not_Found, revision = prior)
	// The recreated revision must expire even though it used the second CAS path.
	// Its earlier DEL can be retained by history; check the timed revision directly.
	deadline := time.tick_add(time.tick_now(), 4 * time.Second)
	for !watch.done && time.tick_diff(time.tick_now(), deadline) > 0 { assert(nbio.tick(20 * time.Millisecond) == nil) }
	assert(watch.done && watch.err == js.Error(nats.Error.Cancelled) && len(watch.ops) == 1 && watch.ops[0] == .Purge)
	assert(watch.revisions[0] > timed && watch.keys[0] == "timed")
	kv_check(c, b, "recreated", err = js.KV_Error.Key_Not_Found, revision = recreated)
	assert(kv_check(c, b, "timed", err = js.KV_Error.Key_Deleted, operation = .Purge) == watch.revisions[0])
	listed: KV_Scan_Probe
	defer kv_scan_reset(&listed)
	_, err := js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &listed, filters = {"timed"})
	assert(err == .None)
	kv_scan_wait(&listed)
	assert(len(listed.keys) == 0)
	bulk: KV_Bulk_Result
	assert(js.kv_purge_deletes(c, b, kv_bulk_done, &bulk, older_than = -1) == .None)
	kv_bulk_wait(&bulk)
	kv_check(c, b, "timed", err = js.KV_Error.Key_Not_Found, revision = watch.revisions[0])
	kv_check(c, purge_bucket, "untimed", err = js.KV_Error.Key_Not_Found, revision = r.revision)
	fmt.println("PASS: KV TTL on initial create, tombstone CAS and purge; broker expiry markers")
}
