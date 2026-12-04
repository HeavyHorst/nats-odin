package main

import js "../../jetstream"
import "../../nats"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:testing"
import hgl "nrc:hegel"

// Run against a disposable JetStream broker; see the KV section in README.
@(test)
test_kv_retained_revision_model :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	endpoint, err := net.resolve_ip4(#config(KV_HEGEL_ENDPOINT, "127.0.0.1:5210"))
	assert(err == nil)
	c: nats.Connection
	assert(nats.connect(&c, endpoint) == .None)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick() == nil) }
	assert(c.state == .Ready)
	defer close(&c)
	result, hgl_err := hgl.run(property_kv_retained_revision_model, &c, {
		test_cases = 100, seed = 470, disable_database = true,
	})
	testing.expectf(t, hgl_err == nil && result.passed && result.executed_test_cases >= 100,
		"Hegel KV: err=%v, result=%v", hgl_err, result)
}

property_kv_retained_revision_model :: proc(tc: ^hgl.Test_Case, data: rawptr) -> hgl.Body_Result {
	// Generate complete programs before touching the broker so an aborted draw
	// cannot leave a bucket behind. This model stores only the last H operations
	// per key, with PURGE replacing all earlier revisions of that key.
	history, e1 := hgl.draw_i64(tc, 1, 8)
	count, e2 := hgl.draw_i64(tc, 1, 24)
	floor, e3 := hgl.draw_i64(tc, 0, count + 2)
	all_history, e4 := hgl.draw_bool(tc)
	filtered, e5 := hgl.draw_bool(tc)
	ignore_deletes, e6 := hgl.draw_bool(tc)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil || e6 != nil { return hgl.abort() }
	program: [24]struct { key, op: int }
	for &step in program[:count] {
		key, ke := hgl.draw_i64(tc, 0, 3)
		op, oe := hgl.draw_i64(tc, 0, 2)
		if ke != nil || oe != nil { return hgl.abort() }
		step = {int(key), int(op)}
	}
	c := (^nats.Connection)(data)
	r: KV_Result
	assert(js.bucket_create(c, {name = "HEGEL_KV", storage = .Memory, history = int(history)}, kv_opened, &r) == .None)
	kv_wait(&r)
	b := r.bucket
	defer {
		done := false
		assert(js.bucket_delete(c, "HEGEL_KV", proc(_: ^nats.Connection, _: js.Delete_Result, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^bool)(data)^ = true
		}, &done) == .None)
		assert(nbio.run_until(&done) == nil && done)
	}
	Record :: struct { revision: u64, op: js.KV_Operation }
	retained: [4][8]Record
	sizes: [4]int
	keys := [4]string{"key.0", "key.1", "key.2", "key.3"}
	for step, i in program[:count] {
		r = {}
		op := js.KV_Operation(step.op)
		switch op {
		case .Put: assert(js.put(c, b, keys[step.key], {byte(i + 1)}, kv_written, &r) == .None)
		case .Delete: assert(js.delete_key(c, b, keys[step.key], kv_written, &r) == .None)
		case .Purge:
			assert(js.purge(c, b, keys[step.key], kv_written, &r) == .None)
			sizes[step.key] = 0
		}
		kv_wait(&r)
		assert(r.revision == u64(i + 1))
		n := &sizes[step.key]
		if n^ == int(history) {
			for j in 1..<n^ { retained[step.key][j - 1] = retained[step.key][j] }
			n^ -= 1
		}
		retained[step.key][n^] = {r.revision, op}
		n^ += 1
	}
	// Compute expectations from the retained log, independent of consumer
	// pending counts and delivery policies returned by the implementation.
	want_keys: [dynamic]string
	want_revisions: [dynamic]u64
	want_values: [dynamic]int
	defer delete(want_keys)
	defer delete(want_revisions)
	defer delete(want_values)
	listed: [4]bool
	for revision in 1..=u64(count) {
		for &records, key in retained {
			if filtered && key != 1 && key != 3 { continue }
			for record, index in records[:sizes[key]] {
				if record.revision != revision || floor > 0 && revision < u64(floor) { continue }
				if floor == 0 && !all_history && index != sizes[key] - 1 { continue }
				if record.op == .Put && !listed[key] { append(&want_keys, keys[key]); listed[key] = true }
				if ignore_deletes && record.op != .Put { continue }
				append(&want_revisions, revision)
				append(&want_values, int(revision) if record.op == .Put else -1)
			}
		}
	}
	filters: []string
	if filtered { filters = {"key.1", "key.3"} }
	scan: KV_Scan_Probe
	defer kv_scan_reset(&scan)
	_, err := js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &scan, filters = filters,
		options = {include_history = all_history, resume_from_revision = u64(floor)})
	assert(err == .None)
	kv_scan_wait(&scan)
	if !slice.equal(scan.keys[:], want_keys[:]) { return hgl.interesting("listed keys differ from retained log") }
	kv_scan_reset(&scan)
	scan.stop_snapshot = true
	scan.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &scan, filters = filters,
		options = {include_history = all_history, resume_from_revision = u64(floor), ignore_deletes = ignore_deletes})
	assert(err == .None)
	kv_scan_wait(&scan, nats.Error.Cancelled)
	if !scan.snapshot || !slice.equal(scan.revisions[:], want_revisions[:]) || !slice.equal(scan.values[:], want_values[:]) {
		return hgl.interesting("watch revisions or values differ from retained log")
	}
	return hgl.valid()
}
