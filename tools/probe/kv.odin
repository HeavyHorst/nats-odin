package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:time"

KV_Result :: struct {
	done: bool,
	err: js.Error,
	bucket: js.Bucket,
	revision: u64,
	operation: js.KV_Operation,
	want: []byte,
}

kv_opened :: proc(_: ^nats.Connection, bucket: js.Bucket, err: js.Error, data: rawptr) {
	r := (^KV_Result)(data)
	assert(!r.done)
	r.done, r.bucket, r.err = true, bucket, err
}

kv_written :: proc(_: ^nats.Connection, revision: u64, err: js.Error, data: rawptr) {
	r := (^KV_Result)(data)
	assert(!r.done)
	r.done, r.revision, r.err = true, revision, err
	assert((revision != 0) == (err == nil))
}

kv_read :: proc(_: ^nats.Connection, entry: js.KV_Entry, err: js.Error, data: rawptr) {
	r := (^KV_Result)(data)
	assert(!r.done)
	if err == nil || err == js.Error(js.KV_Error.Key_Deleted) {
		assert(entry.revision != 0 && entry.created != "" && slice.equal(entry.value, r.want),
			fmt.tprintf("unexpected KV entry at revision %d: value length %d, wanted %d", entry.revision, len(entry.value), len(r.want)))
	} else { assert(entry.revision == 0 && len(entry.value) == 0) }
	r.done, r.revision, r.operation, r.err = true, entry.revision, entry.operation, err
}

kv_wait :: proc(r: ^KV_Result, err: js.Error = nil) {
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == err, fmt.tprintf("KV: got %v, expected %v", r.err, err))
}

kv_check :: proc(c: ^nats.Connection, bucket: js.Bucket, key: string, expect: []byte = nil,
	err: js.Error = nil, revision: u64 = 0, operation := js.KV_Operation.Put) -> u64 {
	r := KV_Result{want = expect}
	assert((js.get(c, bucket, key, kv_read, &r) if revision == 0 else js.get_revision(c, bucket, key, revision, kv_read, &r)) == .None)
	kv_wait(&r, err)
	assert(r.operation == operation)
	if revision != 0 && err == nil { assert(r.revision == revision) }
	return r.revision
}

integration_kv :: proc(endpoint: net.Endpoint, mode: string) {
	if mode == "errors" { kv_error_paths(endpoint); return }
	if mode == "scan-script" { kv_scripted_scans(endpoint); return }
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	r: KV_Result
	if mode == "after-restart" {
		assert(js.bucket_open(&c, "ODIN_KV", kv_opened, &r) == .None)
		kv_wait(&r)
		b := r.bucket
		assert(kv_check(&c, b, "persist", transmute([]byte)string("updated by Go")) > 1)
		kv_check(&c, b, "go-delete", err = js.KV_Error.Key_Deleted, operation = .Delete)
		kv_check(&c, b, "go-purge", err = js.KV_Error.Key_Deleted, operation = .Purge)
		r = {}
		assert(js.bucket_delete(&c, "ODIN_KV", proc(_: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
			r := (^KV_Result)(data)
			assert(!r.done && result.success)
			r.done, r.err = true, err
		}, &r) == .None)
		kv_wait(&r)
		r = {}
		assert(js.bucket_open(&c, "ODIN_KV", kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bucket_Not_Found)
		fmt.println("PASS: KV values, revisions and Go tombstones survived broker restart; bucket delete verified")
		return
	}
	assert(mode == "core")
	assert(js.bucket_open(&c, "GO.KV", kv_opened, &r) == .Invalid_Argument && !r.done)
	_, stream_err := js.stream_create(&c, {name = "KV_FOREIGN", subjects = {"not.kv"}},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^bool)(data)^ = true
		}, &r.done)
	assert(stream_err == .None && nbio.run_until(&r.done) == nil && r.done)
	for name in ([3]string{"FOREIGN", "TINY_GO", "TRANSFORMED"}) {
		r = {}
		assert(js.bucket_open(&c, name, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
	}
	r = {}
	assert(js.bucket_open(&c, "GO_KV", kv_opened, &r) == .None)
	kv_wait(&r)
	g := r.bucket
	assert(kv_check(&c, g, "from.go", {0, 255, 13, 10}) == 1)
	kv_check(&c, g, "none", err = js.KV_Error.Key_Not_Found)
	kv_check(&c, g, "from.go", err = js.KV_Error.Key_Not_Found, revision = 2)
	kv_check(&c, g, "large", err = nats.Error.Payload_Too_Large)
	kv_check(&c, g, "deleted", err = js.KV_Error.Key_Deleted, operation = .Delete)
	for revision in ([2]u64{4, 5}) {
		kv_check(&c, g, "from.go", err = js.Client_Error.Invalid_Response, revision = revision)
	}
	r = {}
	assert(js.update(&c, g, "from.go", nil, 1, kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == 6)
	assert(kv_check(&c, g, "from.go") == 6)
	kv_check(&c, g, "from.go", {0, 255, 13, 10}, revision = 1)
	r = {}
	_, pub_err := js.publish(&c, "$KV.GO_KV.other", {88}, proc(c: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
		kv_written(c, ack.sequence, err, data)
	}, &r, headers = {{"nAtS-sUbJeCt", "$KV.GO_KV.from.go"}}, expected_stream = "KV_GO_KV")
	assert(pub_err == .None)
	kv_wait(&r)
	kv_check(&c, g, "from.go", err = js.Client_Error.Invalid_Response, revision = r.revision)

	r = {}
	assert(js.bucket_create(&c, {name = "TINY", max_value_size = 1}, kv_opened, &r) == .Invalid_Argument && !r.done)
	assert(js.bucket_create(&c, {name = "ODIN_KV", history = 2}, kv_opened, &r) == .None)
	kv_wait(&r)
	b := r.bucket
	r = {}
	assert(js.bucket_create(&c, {name = "ODIN_KV", history = 3}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bucket_Exists)
	kv_check(&c, b, "none", err = js.KV_Error.Key_Not_Found)
	r = {}
	assert(js.get(&c, b, "a..b", kv_read, &r) == .Invalid_Argument && !r.done)
	assert(js.create(&c, b, "persist", {10, 0, 255}, kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == 1)
	r = {}
	assert(js.create(&c, b, "persist", {99}, kv_written, &r) == .None)
	kv_wait(&r, js.KV_Error.Key_Exists)

	d: nats.Connection
	connect(&d, endpoint)
	defer close(&d)
	r = {}
	assert(js.put(&c, b, "race", {1}, kv_written, &r) == .None)
	kv_wait(&r)
	original := r.revision
	left, right: KV_Result
	assert(js.update(&c, b, "race", {2}, original, kv_written, &left) == .None)
	assert(js.update(&d, b, "race", {3}, original, kv_written, &right) == .None)
	assert(nbio.run_until(&left.done) == nil && nbio.run_until(&right.done) == nil)
	winner, winner_revision := kv_race(&left, &right, .Revision_Mismatch)
	assert(kv_check(&c, b, "race", {winner}) == winner_revision)
	kv_check(&c, b, "race", {1}, revision = original)
	kv_check(&c, b, "persist", err = js.KV_Error.Key_Not_Found, revision = original)
	for op in ([2]js.KV_Operation{.Delete, .Purge}) {
		r = {}
		assert(js.delete_key(&c, b, "race", kv_written, &r, revision = original) == .None)
		kv_wait(&r, js.KV_Error.Revision_Mismatch)
		r = {}
		if op == .Delete { assert(js.delete_key(&c, b, "race", kv_written, &r, revision = winner_revision) == .None) }
		else { assert(js.purge(&c, b, "race", kv_written, &r, revision = winner_revision) == .None) }
		kv_wait(&r)
		assert(kv_check(&c, b, "race", err = js.KV_Error.Key_Deleted, operation = op) == r.revision)
		if op == .Delete { kv_check(&c, b, "race", {winner}, revision = winner_revision) }
		else { kv_check(&c, b, "race", err = js.KV_Error.Key_Not_Found, revision = winner_revision) }
		kv_check(&c, b, "race", err = js.KV_Error.Key_Not_Found, revision = original)
		left, right = {}, {}
		assert(js.create(&c, b, "race", {2}, kv_written, &left) == .None)
		assert(js.create(&d, b, "race", {3}, kv_written, &right) == .None)
		assert(nbio.run_until(&left.done) == nil && nbio.run_until(&right.done) == nil)
		winner, winner_revision = kv_race(&left, &right, .Key_Exists, .Revision_Mismatch)
		assert(kv_check(&c, b, "race", {winner}) == winner_revision)
	}
	assert(kv_check(&c, b, "persist", {10, 0, 255}) == 1)
	r = {}
	assert(js.delete_key(&c, b, "delete-for-go", kv_written, &r) == .None)
	kv_wait(&r)
	r = {}
	assert(js.purge(&c, b, "purge-for-go", kv_written, &r) == .None)
	kv_wait(&r)

	r = {}
	assert(js.bucket_create(&c, {name = "TEMP", storage = .Memory, ttl = 250 * time.Millisecond}, kv_opened, &r) == .None)
	kv_wait(&r)
	temp := r.bucket
	r = {}
	assert(js.put(&c, temp, "expiring", {42}, kv_written, &r) == .None)
	kv_wait(&r)
	kv_check(&c, temp, "expiring", {42})
	time.sleep(500 * time.Millisecond)
	kv_check(&c, temp, "expiring", err = js.KV_Error.Key_Not_Found)

	large := make([]byte, js.KV_MAX_VALUE + 1)
	defer delete(large)
	large[0], large[js.KV_MAX_VALUE - 1] = 255, 1
	r = {}
	assert(js.put(&c, b, "bound", large, kv_written, &r) == .Payload_Too_Large && !r.done)
	assert(js.put(&c, b, "bound", large[:js.KV_MAX_VALUE], kv_written, &r) == .None)
	kv_wait(&r)
	kv_check(&c, b, "bound", large[:js.KV_MAX_VALUE])
	fmt.println("PASS: Go KV read/write, CAS races, tombstone races, revision isolation, purge, history, TTL and size limits")
	kv_scan_paths(&c, &d, g, endpoint)
}

KV_Scan_Probe :: struct {
	id: js.KV_Scan_ID,
	keys: [dynamic]string,
	ops: [dynamic]js.KV_Operation,
	revisions: [dynamic]u64,
	values: [dynamic]int,
	snapshot, done, in_callback, stop_snapshot: bool,
	close_callback: bool,
	slow_scan: bool,
	snapshot_count, stop_count: int,
	err: js.Error,
}

kv_scan_entry :: proc(c: ^nats.Connection, entry: js.KV_Scan_Entry, data: rawptr) {
	r := (^KV_Scan_Probe)(data)
	assert(!r.done && entry.created_unix_ns > 0 && entry.revision > 0)
	r.in_callback = true
	kv_scan_key(c, entry.key, data)
	append(&r.ops, entry.operation)
	append(&r.revisions, entry.revision)
	append(&r.values, int(entry.value[0]) if len(entry.value) != 0 else -1)
	if r.close_callback { nats.close(c); assert(!r.done) }
	if len(r.keys) == r.stop_count { assert(js.kv_stop(c, r.id) == .None && !r.done) }
	r.in_callback = false
}

kv_scan_key :: proc(_: ^nats.Connection, key: string, data: rawptr) {
	r := (^KV_Scan_Probe)(data)
	assert(!r.done)
	append(&r.keys, strings.clone(key))
	if r.slow_scan && (len(r.keys) == 1 || len(r.keys) == 17) { time.sleep(170 * time.Millisecond) }
}

kv_scan_snapshot :: proc(c: ^nats.Connection, data: rawptr) {
	r := (^KV_Scan_Probe)(data)
	assert(!r.done && !r.snapshot)
	r.in_callback, r.snapshot, r.snapshot_count = true, true, len(r.keys)
	if r.close_callback { nats.close(c); assert(!r.done) }
	if r.stop_snapshot { assert(js.kv_stop(c, r.id) == .None && !r.done) }
	r.in_callback = false
}

kv_scan_done :: proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
	r := (^KV_Scan_Probe)(data)
	assert(!r.done && !r.in_callback)
	if api, ok := err.(js.API_Error); ok { panic(fmt.tprintf("unexpected scan API error: %v", api)) }
	if status, ok := err.(js.Status); ok { panic(fmt.tprintf("unexpected scan status: %v", status)) }
	r.done, r.err = true, err
}

kv_scan_reset :: proc(r: ^KV_Scan_Probe) {
	for key in r.keys { delete(key) }
	delete(r.keys)
	delete(r.ops)
	delete(r.revisions)
	delete(r.values)
	r^ = {}
}

kv_scan_wait :: proc(r: ^KV_Scan_Probe, expected: js.Error = nil) {
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == expected, fmt.tprintf("scan: got %v, expected %v", r.err, expected))
}

kv_scan_put :: proc(c: ^nats.Connection, b: js.Bucket, key: string, value: byte) {
	r: KV_Result
	assert(js.put(c, b, key, {value}, kv_written, &r) == .None)
	kv_wait(&r)
}

kv_scan_paths :: proc(c, writer: ^nats.Connection, go_bucket: js.Bucket, endpoint: net.Endpoint) {
	bucket: KV_Result
	assert(js.bucket_create(c, {name = "SCAN", history = 4}, kv_opened, &bucket) == .None)
	kv_wait(&bucket)
	b := bucket.bucket
	r: KV_Scan_Probe
	defer kv_scan_reset(&r)
	id: js.KV_Scan_ID
	err: nats.Error

	// Stop from setup notification, and stop before the create response is dispatched.
	r.stop_snapshot = true
	r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r)
	assert(err == .None)
	kv_scan_wait(&r, nats.Error.Cancelled)
	assert(r.snapshot && r.snapshot_count == 0)
	id = r.id
	kv_scan_reset(&r)
	r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r)
	assert(err == .None && js.kv_stop(c, id) == .Invalid_Argument && js.kv_stop(writer, r.id) == .Invalid_Argument)
	assert(js.kv_stop(c, r.id) == .None)
	kv_scan_wait(&r, nats.Error.Cancelled)
	assert(!r.snapshot && len(r.keys) == 0)
	flush(c)
	kv_scan_reset(&r)

	// Watch a Go-created bucket, but filter out unrelated records.
	r.stop_count = 1
	r.id, err = js.kv_watch(c, go_bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r, filters = {"deleted"})
	assert(err == .None)
	kv_scan_wait(&r, nats.Error.Cancelled)
	assert(!r.snapshot && slice.equal(r.keys[:], []string{"deleted"}) && r.ops[0] == .Delete)
	kv_scan_reset(&r)

	kv_scan_put(writer, b, "versions", 1)
	kv_scan_put(writer, b, "versions", 2)
	mutation: KV_Result
	assert(js.delete_key(writer, b, "versions", kv_written, &mutation) == .None)
	kv_wait(&mutation)
	for i in 0..<35 { kv_scan_put(writer, b, fmt.tprintf("key.%02d", i), byte(i)) }

	_, err = js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &r, filters = {"key.>", "key.*"})
	assert(err == .Invalid_Argument && !r.done)
	_, err = js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &r, filters = {"versions", "key.*"})
	assert(err == .None)
	kv_scan_wait(&r)
	assert(len(r.keys) == 35)
	seen: [35]bool
	for key in r.keys {
		i, ok := strconv.parse_int(key[4:], 10)
		assert(strings.has_prefix(key, "key.") && ok && i >= 0 && i < len(seen) && !seen[i])
		seen[i] = true
	}
	kv_scan_reset(&r)
	r.slow_scan = true
	_, err = js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &r, filters = {"key.*"}, timeout = 300 * time.Millisecond)
	assert(err == .None)
	kv_scan_wait(&r, nats.Error.Timeout)
	assert(len(r.keys) == 17) // The second delay is in the next broker-capped batch.
	kv_scan_reset(&r)
	r.slow_scan = true
	_, err = js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &r, filters = {"key.00"}, timeout = 100 * time.Millisecond)
	assert(err == .None)
	kv_scan_wait(&r)
	assert(slice.equal(r.keys[:], []string{"key.00"})) // The final callback was dispatched in time.
	kv_scan_reset(&r)
	_, err = js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &r, filters = {"versions"})
	assert(err == .None)
	kv_scan_wait(&r)
	assert(len(r.keys) == 0)
	kv_scan_reset(&r)

	_, err = js.kv_history(c, b, "versions", kv_scan_entry, kv_scan_done, &r)
	assert(err == .None)
	kv_scan_wait(&r)
	assert(slice.equal(r.values[:], []int{1, 2, -1}) && r.ops[2] == .Delete && r.revisions[0] < r.revisions[1] && r.revisions[1] < r.revisions[2])
	kv_scan_reset(&r)
	mutation = {}
	assert(js.purge(writer, b, "versions", kv_written, &mutation) == .None)
	kv_wait(&mutation)
	_, err = js.kv_history(c, b, "versions", kv_scan_entry, kv_scan_done, &r)
	assert(err == .None)
	kv_scan_wait(&r)
	assert(len(r.keys) == 1 && r.ops[0] == .Purge && r.revisions[0] == mutation.revision)
	kv_scan_reset(&r)
	_, err = js.kv_history(c, b, "missing", kv_scan_entry, kv_scan_done, &r)
	assert(err == .None)
	kv_scan_wait(&r, js.KV_Error.Key_Not_Found)
	kv_scan_reset(&r)
	long_key_bytes: [js.KV_MAX_KEY]byte
	for &b in long_key_bytes { b = 'a' }
	long_key := string(long_key_bytes[:])
	kv_scan_put(writer, b, long_key, 7)
	_, err = js.kv_history(c, b, long_key, kv_scan_entry, kv_scan_done, &r)
	assert(err == .None)
	kv_scan_wait(&r)
	assert(len(r.keys) == 1 && r.keys[0] == long_key && r.values[0] == 7)
	kv_scan_reset(&r)

	r.stop_snapshot = true
	r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r, filters = {"versions"},
		options = {include_history = true, ignore_deletes = true, headers_only = true})
	assert(err == .None)
	kv_scan_wait(&r, nats.Error.Cancelled)
	assert(r.snapshot && r.snapshot_count == 0)
	kv_scan_reset(&r)

	for updates_only in ([2]bool{false, true}) {
		r.stop_count = 2 if updates_only else 3
		r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r, filters = {"versions"}, options = {updates_only = updates_only})
		assert(err == .None && nbio.run_until(&r.snapshot) == nil)
		assert(!r.done && r.snapshot_count == (0 if updates_only else 1))
		until := time.tick_add(time.tick_now(), 1200 * time.Millisecond)
		for time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(50 * time.Millisecond) == nil) }
		assert(!r.done)
		kv_scan_put(writer, b, "versions", 3)
		kv_scan_put(writer, b, "versions", 4)
		kv_scan_wait(&r, nats.Error.Cancelled)
		assert(slice.equal(r.values[r.snapshot_count:], []int{3, 4}))
		kv_scan_reset(&r)
	}
	r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r, options = {updates_only = true})
	assert(err == .None && nbio.run_until(&r.snapshot) == nil && !r.done)
	assert(js.kv_stop(c, r.id) == .None)
	kv_scan_wait(&r, nats.Error.Cancelled)
	kv_scan_reset(&r)

	// The watch callback reports disconnect once and retires the ID.
	r.id, err = js.kv_watch(writer, go_bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r, options = {updates_only = true})
	assert(err == .None && nbio.run_until(&r.snapshot) == nil && !r.done)
	close(writer)
	kv_scan_wait(&r, nats.Error.Disconnected)
	assert(js.kv_stop(writer, r.id) == .Invalid_Argument && len(r.keys) == 0)
	flush(c)
	for updates_only in ([2]bool{false, true}) {
		kv_scan_reset(&r)
		r.close_callback = true
		watcher: nats.Connection
		connect(&watcher, endpoint)
		r.id, err = js.kv_watch(&watcher, go_bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r,
			filters = {"deleted"}, options = {updates_only = updates_only})
		assert(err == .None)
		kv_scan_wait(&r, nats.Error.Disconnected)
		assert(r.snapshot == updates_only && len(r.keys) == (0 if updates_only else 1))
		close(&watcher)
	}
	fmt.println("PASS: KV watch catch-up and idle renewal, filtered multibatch listing, history, stop and Go bucket interoperability")
}

kv_scripted_scans :: proc(endpoint: net.Endpoint) {
	for mode in ([6]string{"watch", "legacy", "bad-count", "keys", "history", "timeout"}) {
		c: nats.Connection
		connect(&c, endpoint)
		bucket: KV_Result
		assert(js.bucket_open(&c, "SCRIPT", kv_opened, &bucket) == .None)
		kv_wait(&bucket)
		r: KV_Scan_Probe
		err: nats.Error
		switch mode {
		case "watch", "legacy", "bad-count", "timeout":
			if mode == "watch" || mode == "legacy" { r.stop_count = 3 }
			r.id, err = js.kv_watch(&c, bucket.bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r)
			assert(err == .None)
			if mode != "timeout" {
				for !r.done && len(r.keys) < 2 { assert(nbio.tick(50 * time.Millisecond) == nil) }
				assert(!r.done && r.snapshot && r.snapshot_count == 1 && slice.equal(r.values[:], []int{1, 2}))
				// The peer releases the end status only once this PING reaches it.
				flush(&c)
				if mode == "bad-count" {
					kv_scan_wait(&r, nats.Error.Timeout)
					assert(slice.equal(r.values[:], []int{1, 2}))
				} else {
					kv_scan_wait(&r, nats.Error.Cancelled)
					assert(slice.equal(r.values[:], []int{1, 2, 3}))
				}
			} else {
				kv_scan_wait(&r, nats.Error.Timeout)
				assert(r.snapshot && r.snapshot_count == 1 && slice.equal(r.values[:], []int{1}))
			}
		case "keys":
			_, err = js.kv_list_keys(&c, bucket.bucket, kv_scan_key, kv_scan_done, &r)
			assert(err == .None)
			kv_scan_wait(&r)
			assert(slice.equal(r.keys[:], []string{"key"}))
		case "history":
			_, err = js.kv_history(&c, bucket.bucket, "key", kv_scan_entry, kv_scan_done, &r)
			assert(err == .None)
			kv_scan_wait(&r)
			assert(slice.equal(r.values[:], []int{1}))
		}
		flush(&c) // Let the peer verify cleanup and the exact pull count.
		close(&c)
		kv_scan_reset(&r)
	}
	fmt.println("PASS: KV same-pull live tail, finite scan boundary and no renewal after local timeout")
}

kv_race :: proc(left, right: ^KV_Result, failure: js.KV_Error, alternate: Maybe(js.KV_Error) = nil) -> (byte, u64) {
	assert(left.done && right.done)
	winner, loser := left, right
	value: byte = 2
	if left.err != nil { winner, loser, value = right, left, 3 }
	other, has_alternate := alternate.?
	assert(winner.err == nil && (loser.err == js.Error(failure) || (has_alternate && loser.err == js.Error(other))))
	return value, winner.revision
}

// A local Core broker routes scripted replies without a JetStream API handler.
kv_error_paths :: proc(endpoint: net.Endpoint) {
	auth := nats.User_Password{"probe", "probe"}
	c, peer: nats.Connection
	connect(&c, endpoint, auth = auth)
	connect(&peer, endpoint, auth = auth)
	defer close(&peer)
	Scenario :: enum { Invalid_Base64, Invalid_Header, Late_Marker, In_Flight, Missing_Marker, Replaced_Marker }
	Reply_Script :: struct { scenario: Scenario, steps, writes: int }
	script: Reply_Script
	respond :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		script := (^Reply_Script)(data)
		WRONG_REVISION :: `{"error":{"code":400,"err_code":10071,"description":"wrong last sequence"}}`
		TOMBSTONE :: `{"message":{"subject":"$KV.SCRIPT.key","seq":7,"time":"2026-01-01T00:00:00Z","hdrs":"TkFUUy8xLjANCktWLU9wZXJhdGlvbjogREVMDQoNCg=="}}`
		body: string
		switch msg.subject {
		case "$JS.API.STREAM.INFO.KV_SCRIPT":
			body = `{"config":{"name":"KV_SCRIPT","subjects":["$KV.SCRIPT.>"],"retention":"limits","allow_rollup_hdrs":true,"max_msgs_per_subject":1,"max_msg_size":1024}}`
		case "$JS.API.STREAM.MSG.GET.KV_SCRIPT":
			switch script.scenario {
			case .Invalid_Base64:
				body = `{"message":{"subject":"$KV.SCRIPT.key","seq":7,"time":"2026-01-01T00:00:00Z","data":"!!!"}}`
			case .Invalid_Header:
				// The decoded block has a field with no colon.
				body = `{"message":{"subject":"$KV.SCRIPT.key","seq":7,"time":"2026-01-01T00:00:00Z","hdrs":"TkFUUy8xLjANCkludmFsaWQgZmllbGQNCg0K"}}`
			case .Late_Marker:
				assert(script.steps == 1)
				script.steps += 1
				body = TOMBSTONE
				time.sleep(200 * time.Millisecond)
			case .Missing_Marker:
				body = `{"error":{"code":404,"err_code":10037,"description":"no message found"}}`
			case .Replaced_Marker: body = TOMBSTONE
			case .In_Flight: unreachable()
			}
		case "$KV.SCRIPT.key":
			script.writes += 1
			switch script.scenario {
			case .Late_Marker:
				body = WRONG_REVISION
				if script.steps == 0 { script.steps += 1; time.sleep(200 * time.Millisecond) }
			case .In_Flight:
				body = `{"error":{"code":400,"err_code":10164,"description":"concurrent conditional write"}}`
			case .Missing_Marker, .Replaced_Marker:
				revision, _ := nats.header_value(msg, "Nats-Expected-Last-Subject-Sequence")
				assert(revision == ("0" if script.writes == 1 else "7"))
				body = WRONG_REVISION
			case .Invalid_Base64, .Invalid_Header: unreachable()
			}
		case: unreachable()
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	}
	for subject in ([3]string{"$JS.API.STREAM.INFO.KV_SCRIPT", "$JS.API.STREAM.MSG.GET.KV_SCRIPT", "$KV.SCRIPT.key"}) {
		_, err := nats.subscribe(&peer, subject, respond, &script)
		assert(err == .None)
	}
	flush(&peer)
	r: KV_Result
	assert(js.bucket_open(&c, "SCRIPT", kv_opened, &r) == .None)
	kv_wait(&r)
	b := r.bucket
	kv_check(&c, b, "key", err = js.Client_Error.Invalid_Response)
	script.scenario = .Invalid_Header
	kv_check(&c, b, "key", err = js.Client_Error.Invalid_Response)
	script.scenario = .Late_Marker
	r = {}
	assert(js.create(&c, b, "key", {1}, kv_written, &r, timeout = 300 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	// Route the late reply, let the client process it, then fence any writes it queued.
	flush(&peer)
	flush(&c)
	flush(&c)
	flush(&peer)
	assert(script.steps == 2 && script.writes == 1, "the expired create must not publish a retry")
	for scenario in ([3]Scenario{.In_Flight, .Missing_Marker, .Replaced_Marker}) {
		script = {scenario = scenario}
		r = {}
		assert(js.create(&c, b, "key", {1}, kv_written, &r) == .None)
		kv_wait(&r, js.KV_Error.Revision_Mismatch)
		assert(script.writes == (2 if scenario == .Replaced_Marker else 1))
	}
	r = {}
	assert(js.bucket_open(&c, "DENIED", kv_opened, &r, timeout = 100 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	assert(nats.last_error(&c) == .Permission_Violation && c.state == .Ready)
	r = {}
	assert(js.get(&c, b, "key", kv_read, &r) == .None)
	close(&c)
	assert(r.done && r.err == js.Error(nats.Error.Disconnected))
	fmt.println("PASS: malformed replies, Create marker conflicts and deadline, permission reporting and disconnect")
}
