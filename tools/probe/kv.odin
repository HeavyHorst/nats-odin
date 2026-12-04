package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/json"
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
	if mode == "topology-script" { kv_scripted_topology_management(endpoint); return }
	if mode == "recover" { integration_kv_recover(endpoint); return }
	if mode == "config" { integration_kv_config(endpoint); return }
	if mode == "config-replicas" { integration_kv_config(endpoint, "odin-replica-probe", "kv-eligible"); return }
	if mode == "bulk" { integration_kv_bulk(endpoint); return }
	if mode == "bulk-race" { integration_kv_bulk_race(endpoint); return }
	if mode == "topology-account" || mode == "topology-domain" { kv_topology_external(endpoint, mode == "topology-account"); return }
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	if mode == "parity" { kv_parity_paths(&c); return }
	if mode == "ttl" { kv_ttl_paths(&c); return }
	if mode == "topology" { kv_topology_paths(&c); return }
	if mode == "topology-go" { kv_topology_go(&c); return }
	if mode == "direct-mirror" { kv_direct_mirror_paths(&c); return }
	if mode == "management" || mode == "management-replicas" {
		kv_management_paths(&c, 3 if mode == "management-replicas" else 1)
		return
	}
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
	kv_management_paths(&c, 1)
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
	assert(js.put_string(&c, b, "string-for-go", "Grüße\x00Ω", kv_written, &r) == .None)
	kv_wait(&r)
	kv_check(&c, b, "string-for-go", {'G', 'r', 0xc3, 0xbc, 0xc3, 0x9f, 'e', 0, 0xce, 0xa9}, revision = r.revision)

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
	assert(js.put_string(&c, b, "bound", transmute(string)large, kv_written, &r) == .Payload_Too_Large && !r.done)
	assert(js.put_string(&c, b, "bound", transmute(string)large[:js.KV_MAX_VALUE], kv_written, &r) == .None)
	kv_wait(&r)
	kv_check(&c, b, "bound", large[:js.KV_MAX_VALUE])
	fmt.println("PASS: Go KV read/write, CAS races, tombstone races, revision isolation, purge, history, TTL and size limits")
	kv_scan_paths(&c, &d, g, endpoint)
}

KV_Status_Result :: struct {
	done: bool,
	err: js.Error,
	want: js.Bucket_Status,
}

// Leave space for the stored _nats.req.level, but not the two INFO-only fields.
KV_METADATA_PADDING :: 128 * 1024 - 16 - len("owner") - len("test \"Ω\"") - len("padding")

kv_status_checked :: proc(_: ^nats.Connection, got: js.Bucket_Status, err: js.Error, data: rawptr) {
	r := (^KV_Status_Result)(data)
	assert(!r.done)
	r.done, r.err = true, err
	if err != nil { assert(got.name == "" && got.metadata == nil); return }
	w := r.want
	assert(got.name == w.name && got.backing_store == "JetStream" && got.history == w.history && got.ttl == w.ttl &&
		got.limit_marker_ttl == w.limit_marker_ttl && got.compressed == w.compressed && got.num_replicas == w.num_replicas,
		fmt.tprintf("unexpected KV status: %v, wanted %v", got, w))
	assert(got.values == w.values && (got.bytes > 0) == (w.values > 0))
	if w.compressed {
		assert(got.metadata["owner"] == "test \"Ω\"")
		assert(len(got.metadata["padding"]) == KV_METADATA_PADDING)
		for b in transmute([]byte)got.metadata["padding"] { assert(b == 'x') }
		assert(got.metadata["_nats.ver"] != "" && got.metadata["_nats.level"] != "")
	}
}

kv_status_check :: proc(c: ^nats.Connection, name: string, want: js.Bucket_Status = {}, err: js.Error = nil) {
	r := KV_Status_Result{want = want}
	assert(js.bucket_status(c, name, kv_status_checked, &r) == .None)
	assert(nbio.run_until(&r.done) == nil && r.done && r.err == err,
		fmt.tprintf("KV status %s: got %v, wanted %v", name, r.err, err))
}

kv_management_paths :: proc(c: ^nats.Connection, replicas: int) {
	// Neither Stream_Config nor Bucket_Config exposes these fixture settings.
	first: u64 = 9007199254740993 if replicas == 1 else 1
	padding := strings.repeat("x", KV_METADATA_PADDING)
	defer delete(padding)
	seed := fmt.aprintf("%s%d%s%s%s%d%s", `{"name":"KV_MANAGED","subjects":["$KV.MANAGED.>"],"num_replicas":`, replicas, `,
		"description":"keep me", "allow_rollup_hdrs":true,"allow_direct":true,"deny_delete":true,
		"discard":"new","max_msgs":200,"max_msgs_per_subject":3,"max_msg_size":1024,"compression":"s2",
		"duplicate_window":45000000000,"allow_msg_ttl":true,"subject_delete_marker_ttl":5000000000,
		"metadata":{"owner":"test \"Ω\"","padding":"`, padding, `"},"first_seq":`, first, `,"consumer_limits":{"max_ack_pending":9}}`)
	defer delete(seed)
	done := false
	_, err := nats.request(c, "$JS.API.STREAM.CREATE.KV_MANAGED", transmute([]byte)seed,
		proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
			assert(err == .None && strings.contains(string(msg.data), `"name":"KV_MANAGED"`) &&
				!strings.contains(string(msg.data), `"error":`), fmt.tprintf("seed stream: %v %s", err, string(msg.data)))
			(^bool)(data)^ = true
		}, &done)
	assert(err == .None && nbio.run_until(&done) == nil && done)
	status := js.Bucket_Status{name = "MANAGED", history = 3, limit_marker_ttl = 5 * time.Second, compressed = true,
		num_replicas = replicas}
	kv_status_check(c, "MANAGED", status)
	kv_status_check(c, "NO_BUCKET", err = js.KV_Error.Bucket_Not_Found)
	pending: KV_Status_Result
	assert(js.bucket_status(c, "bad.name", kv_status_checked, &pending) == .Invalid_Argument && !pending.done)

	r: KV_Result
	assert(js.bucket_update(c, {name = "NO_BUCKET"}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bucket_Not_Found)
	r = {}
	assert(js.bucket_update(c, {name = "MANAGED", history = 65}, kv_opened, &r) == .Invalid_Argument && !r.done)
	assert(js.bucket_open(c, "MANAGED", kv_opened, &r) == .None)
	kv_wait(&r)
	managed := r.bucket
	kv_scan_put(c, managed, "key", 1)
	kv_scan_put(c, managed, "key", 2)
	r = {}
	assert(js.delete_key(c, managed, "key", kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == first + 2)
	status.values = 3
	kv_status_check(c, "MANAGED", status)

	r = {}
	assert(js.bucket_update(c, {name = "MANAGED", history = 4, ttl = 60 * time.Second, max_bytes = 65536,
		max_value_size = 512}, kv_opened, &r) == .None)
	kv_wait(&r)
	managed = r.bucket
	status.history, status.ttl = 4, 60 * time.Second
	kv_status_check(c, "MANAGED", status)
	kv_managed_config_check(c, first, 45 * time.Second, 65536)
	kv_check(c, managed, "key", {1}, revision = first)
	kv_check(c, managed, "key", err = js.KV_Error.Key_Deleted, operation = .Delete)
	r = {}
	too_large: [513]byte
	assert(js.put(c, managed, "key", too_large[:], kv_written, &r) == .Payload_Too_Large && !r.done)

	assert(js.bucket_create_or_update(c, {name = "MANAGED", history = 5, ttl = 30 * time.Second}, kv_opened, &r) == .None)
	kv_wait(&r)
	status.history, status.ttl = 5, 30 * time.Second
	kv_status_check(c, "MANAGED", status)
	kv_managed_config_check(c, first, 30 * time.Second, -1)
	r = {}
	assert(js.bucket_create_or_update(c, {name = "MANAGED", history = 5}, kv_opened, &r) == .None)
	kv_wait(&r)
	status.ttl = 0
	kv_status_check(c, "MANAGED", status)
	kv_managed_config_check(c, first, 30 * time.Second, -1)

	r = {}
	assert(js.bucket_create_or_update(c, {name = "UPSERT_NEW", storage = .Memory, history = 2}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_scan_put(c, r.bucket, "first", 1)
	kv_status_check(c, "UPSERT_NEW", {name = "UPSERT_NEW", history = 2, values = 1, num_replicas = 1})

	done = false
	_, err = js.stream_create(c, {name = "KV_MANAGEMENT_FOREIGN", subjects = {"foreign"}},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^bool)(data)^ = true
		}, &done)
	assert(err == .None && nbio.run_until(&done) == nil && done)
	kv_status_check(c, "MANAGEMENT_FOREIGN", err = js.KV_Error.Bad_Bucket)
	r = {}
	assert(js.bucket_update(c, {name = "MANAGEMENT_FOREIGN"}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bad_Bucket)
	r = {}
	assert(js.bucket_create_or_update(c, {name = "MANAGEMENT_FOREIGN"}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bad_Bucket)
	fmt.printf("PASS: KV status, update, create-or-update and preserved stream options (R%d)\n", replicas)
}

kv_managed_config_check :: proc(c: ^nats.Connection, first: u64, window: time.Duration, max_bytes: i64) {
	Expected :: struct { done: bool, first: u64, window, max_bytes: i64 }
	checked := Expected{false, first, i64(window), max_bytes}
	_, err := nats.request(c, "$JS.API.STREAM.INFO.KV_MANAGED", nil,
		proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
			info: struct { config: struct {
				description, discard: string,
				first_seq: u64,
				max_msgs, max_bytes, duplicate_window: i64,
				allow_msg_ttl, allow_direct, deny_delete: bool,
				consumer_limits: struct { max_ack_pending: int },
			} }
			assert(err == .None && json.unmarshal(msg.data, &info, .JSON) == nil)
			defer { delete(info.config.description); delete(info.config.discard) }
			w := info.config
			checked := (^Expected)(data)
			assert(w.description == "keep me" && w.discard == "new" && w.first_seq == checked.first &&
				w.max_msgs == 200 && w.max_bytes == checked.max_bytes && w.duplicate_window == checked.window &&
				w.allow_msg_ttl && w.allow_direct && w.deny_delete && w.consumer_limits.max_ack_pending == 9,
				fmt.tprintf("unexpected stream config: %v", w))
			checked.done = true
		}, &checked)
	assert(err == .None && nbio.run_until(&checked.done) == nil && checked.done)
}

KV_Scan_Probe :: struct {
	id: js.KV_Scan_ID,
	keys: [dynamic]string,
	ops: [dynamic]js.KV_Operation,
	revisions, deltas: [dynamic]u64,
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
	append(&r.deltas, entry.delta)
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
	delete(r.deltas)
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

	// Resume takes precedence over history/new, just as Go's StartSequence.
	for updates_only in ([]bool{false, true}) {
		r.stop_snapshot = true
		r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r, filters = {"versions"},
			options = {resume_from_revision = mutation.revision - 1, include_history = !updates_only, updates_only = updates_only,
				auto_recover = true})
		assert(err == .None)
		kv_scan_wait(&r, nats.Error.Cancelled)
		assert(r.snapshot_count == 2 && slice.equal(r.revisions[:], []u64{mutation.revision - 1, mutation.revision}))
		kv_scan_reset(&r)
	}
	r.stop_snapshot = true
	r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r,
		filters = {"versions"}, options = {resume_from_revision = mutation.revision - 1})
	assert(err == .None)
	kv_scan_wait(&r, nats.Error.Cancelled)
	assert(r.snapshot && r.snapshot_count == 2 && slice.equal(r.revisions[:], []u64{mutation.revision - 1, mutation.revision}))
	assert(r.ops[0] == .Put && r.ops[1] == .Delete && slice.equal(r.values[:], []int{2, -1}))
	kv_scan_reset(&r)

	start_revision := kv_check(c, b, "key.34", {34}) + 2
	r.stop_count = 1
	r.id, err = js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r,
		filters = {"resume"}, options = {resume_from_revision = start_revision})
	assert(err == .None && nbio.run_until(&r.snapshot) == nil && r.snapshot_count == 0)
	kv_scan_put(writer, b, "resume", 1) // One revision before the starting sequence.
	kv_scan_put(writer, b, "resume", 2)
	kv_scan_wait(&r, nats.Error.Cancelled)
	assert(slice.equal(r.revisions[:], []u64{start_revision}) && slice.equal(r.values[:], []int{2}))
	kv_scan_reset(&r)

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
	// Historical live values remain discoverable behind the current tombstone.
	// Two retained puts still emit one key, and a resume at the tombstone emits none.
	for floor in ([]u64{0, mutation.revision - 1, mutation.revision}) {
		_, err = js.kv_list_keys(c, b, kv_scan_key, kv_scan_done, &r, filters = {"versions"},
			options = {include_history = true, resume_from_revision = floor})
		assert(err == .None)
		kv_scan_wait(&r)
		if floor == mutation.revision { assert(len(r.keys) == 0) }
		else { assert(slice.equal(r.keys[:], []string{"versions"})) }
		kv_scan_reset(&r)
	}

	_, err = js.kv_history(c, b, "versions", kv_scan_entry, kv_scan_done, &r)
	assert(err == .None)
	kv_scan_wait(&r)
	assert(slice.equal(r.values[:], []int{1, 2, -1}) && r.ops[2] == .Delete && r.revisions[0] < r.revisions[1] && r.revisions[1] < r.revisions[2])
	assert(slice.equal(r.deltas[:], []u64{2, 1, 0}))
	kv_scan_reset(&r)
	_, err = js.kv_history(c, b, "versions", kv_scan_entry, kv_scan_done, &r,
		options = {headers_only = true, ignore_deletes = true, resume_from_revision = mutation.revision - 1})
	assert(err == .None)
	kv_scan_wait(&r)
	assert(slice.equal(r.revisions[:], []u64{mutation.revision - 1}) && slice.equal(r.ops[:], []js.KV_Operation{.Put}) &&
		slice.equal(r.values[:], []int{-1}) && slice.equal(r.deltas[:], []u64{1}))
	kv_scan_reset(&r)
	_, err = js.kv_history(c, b, "versions", kv_scan_entry, kv_scan_done, &r,
		options = {ignore_deletes = true, resume_from_revision = mutation.revision})
	assert(err == .None)
	kv_scan_wait(&r, js.KV_Error.Key_Not_Found)
	assert(len(r.revisions) == 0)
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
	for mode in ([]string{"watch", "legacy", "bad-count", "keys", "history", "timeout", "keys-repeat",
		"leadership", "leadership-default", "unrelated-conflict"}) {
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
			r.id, err = js.kv_watch(&c, bucket.bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &r,
				options = {auto_recover = mode == "timeout" || mode == "bad-count"})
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
					assert(slice.equal(r.deltas[:], []u64{1, 0, 0}))
				}
			} else {
				kv_scan_wait(&r, nats.Error.Timeout)
				assert(r.snapshot && r.snapshot_count == 1 && slice.equal(r.values[:], []int{1}))
			}
		case "keys", "keys-repeat":
			_, err = js.kv_list_keys(&c, bucket.bucket, kv_scan_key, kv_scan_done, &r)
			assert(err == .None)
			kv_scan_wait(&r)
			want := []string{"key", "other", "last"} if mode == "keys-repeat" else []string{"key"}
			assert(slice.equal(r.keys[:], want), fmt.tprintf("%s: got %v, wanted %v", mode, r.keys, want))
		case "history":
			_, err = js.kv_history(&c, bucket.bucket, "key", kv_scan_entry, kv_scan_done, &r)
			assert(err == .None)
			kv_scan_wait(&r)
			assert(slice.equal(r.values[:], []int{1}))
		case "leadership", "leadership-default", "unrelated-conflict":
			kv_scripted_conflict(&c, bucket.bucket, mode)
		}
		flush(&c) // Let the peer verify cleanup and the exact pull count.
		close(&c)
		kv_scan_reset(&r)
	}
	fmt.println("PASS: KV pull boundaries, key uniqueness, and opt-in recovery only for the exact leadership conflict (not unrelated conflicts or ambiguous timeouts)")
}

kv_scripted_conflict :: proc(c: ^nats.Connection, b: js.Bucket, mode: string) {
	Conflict_Probe :: struct {
		using scan: KV_Scan_Probe,
		description: string,
	}
	p: Conflict_Probe
	defer kv_scan_reset(&p.scan)
	switch mode {
	case "leadership": p.stop_count = 2
	case "leadership-default": p.description = "Leadership Change"
	case "unrelated-conflict": p.description = "Leadership Change Rejected"
	}
	id, err := js.kv_watch(c, b, kv_scan_entry, kv_scan_snapshot, proc(c: ^nats.Connection, err: js.Error, data: rawptr) {
		p := (^Conflict_Probe)(data)
		if p.description != "" {
			status, ok := err.(js.Status)
			assert(ok && status.code == 409 && status.description == p.description)
			kv_scan_done(c, nil, &p.scan)
		} else { kv_scan_done(c, err, &p.scan) }
	}, &p, options = {auto_recover = mode != "leadership-default"})
	p.id = id
	assert(err == .None)
	if mode == "leadership" {
		kv_scan_wait(&p.scan, nats.Error.Cancelled)
		assert(slice.equal(p.revisions[:], []u64{41, 42}))
	} else {
		kv_scan_wait(&p.scan)
		assert(slice.equal(p.revisions[:], []u64{41}))
	}
	assert(c.state == .Ready && p.snapshot && p.snapshot_count == 1)
	assert(js.kv_stop(c, p.id) == .Invalid_Argument)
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
