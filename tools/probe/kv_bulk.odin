package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strings"
import "core:time"

KV_Bulk_Result :: struct {
	done: bool,
	err: js.Error,
	names: [dynamic]string,
}

kv_bulk_name :: proc(_: ^nats.Connection, name: string, data: rawptr) {
	r := (^KV_Bulk_Result)(data)
	assert(!r.done)
	append(&r.names, strings.clone(name))
}

kv_bulk_done :: proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
	r := (^KV_Bulk_Result)(data)
	assert(!r.done)
	r.done, r.err = true, err
}

kv_bulk_wait :: proc(r: ^KV_Bulk_Result, err: js.Error = nil) {
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == err, fmt.tprintf("KV bulk: got %v, wanted %v", r.err, err))
}

kv_bulk_create :: proc(c: ^nats.Connection, name: string, storage := js.Storage.Memory) -> js.Bucket {
	r: KV_Result
	assert(js.bucket_create(c, {name = name, storage = storage, history = 8, ttl = time.Hour}, kv_opened, &r) == .None)
	kv_wait(&r)
	return r.bucket
}

kv_bulk_marker :: proc(c: ^nats.Connection, b: js.Bucket, key: string, purge := false) -> u64 {
	r: KV_Result
	assert((js.purge(c, b, key, kv_written, &r) if purge else js.delete_key(c, b, key, kv_written, &r)) == .None)
	kv_wait(&r)
	return r.revision
}

// Run on a fresh standalone JetStream broker.
integration_kv_bulk :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	r: KV_Bulk_Result
	assert(js.bucket_list_names(&c, nil, kv_bulk_done, &r) == .Invalid_Argument && !r.done)
	assert(js.bucket_list_names(&c, kv_bulk_name, kv_bulk_done, &r) == .None)
	kv_bulk_wait(&r)
	assert(len(r.names) == 0)

	// A names page holds 1024 rows. The first page contains no compatible
	// bucket; aggregating just its large metadata fields would exceed 1 MiB.
	large: [120 * 1024]byte
	for &b in large { b = 'x' }
	foreign_metadata := make(map[string]string)
	defer delete(foreign_metadata)
	foreign_metadata["large"] = string(large[:])
	for i in 0..<1024 {
		done := false
		_, err := js.stream_create(&c, {name = fmt.tprintf("A%04d", i) if i < 1023 else "KV_A_FOREIGN",
			subjects = {fmt.tprintf("foreign.s%d", i)}, storage = .Memory,
			metadata = foreign_metadata if i < 9 else nil},
			proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
				assert(err == nil, fmt.tprintf("create foreign stream: %v", err))
				(^bool)(data)^ = true
			}, &done)
		assert(err == .None && nbio.run_until(&done) == nil && done)
	}
	metadata := make(map[string]string)
	defer delete(metadata)
	metadata["owner"] = "bulk fixture"
	opened: KV_Result
	assert(js.bucket_create(&c, {name = "Z_BULK", history = 8, ttl = time.Hour,
		description = "pagination fixture", metadata = metadata, compression = true,
		limit_marker_ttl = time.Second}, kv_opened, &opened) == .None)
	kv_wait(&opened)
	b := opened.bucket
	first := kv_bulk_marker(&c, b, "first")
	assert(first == 1)
	kv_scan_put(&c, b, "deleted", 10)
	old := kv_check(&c, b, "deleted", {10})
	marker := kv_bulk_marker(&c, b, "deleted")
	kv_scan_put(&c, b, "purged", 11)
	purged := kv_bulk_marker(&c, b, "purged", purge = true)
	kv_scan_put(&c, b, "live", 12)
	live := kv_check(&c, b, "live", {12})
	kv_scan_put(&c, b, "live", 13)

	for statuses in ([2]bool{false, true}) {
		r = {}
		defer { for name in r.names { delete(name) }; delete(r.names) }
		if statuses {
			assert(js.bucket_list(&c, proc(c: ^nats.Connection, status: js.Bucket_Status, data: rawptr) {
				assert(status.backing_store == "JetStream" && status.values == 6 && status.bytes > 0 &&
					status.history == 8 && status.ttl == time.Hour && status.num_replicas == 1 && status.compressed &&
					status.allow_msg_ttl && status.limit_marker_ttl == time.Second &&
					status.description == "pagination fixture" && status.metadata["owner"] == "bulk fixture")
				kv_bulk_name(c, status.name, data)
			}, kv_bulk_done, &r) == .None)
		} else { assert(js.bucket_list_names(&c, kv_bulk_name, kv_bulk_done, &r) == .None) }
		kv_bulk_wait(&r)
		assert(c.state == .Ready && slice.equal(r.names[:], []string{"Z_BULK"}))
	}

	for age in ([3]time.Duration{0, time.Nanosecond, -1}) {
		r = {}
		assert(js.kv_purge_deletes(&c, b, kv_bulk_done, &r, older_than = age) == .None)
		kv_bulk_wait(&r)
		kv_check(&c, b, "deleted", err = js.KV_Error.Key_Not_Found, revision = old)
		if age == 0 {
			assert(kv_check(&c, b, "first", err = js.KV_Error.Key_Deleted, operation = .Delete) == first)
			assert(kv_check(&c, b, "deleted", err = js.KV_Error.Key_Deleted, operation = .Delete) == marker)
			assert(kv_check(&c, b, "purged", err = js.KV_Error.Key_Deleted, operation = .Purge) == purged)
		} else {
			for key in ([3]string{"first", "deleted", "purged"}) { kv_check(&c, b, key, err = js.KV_Error.Key_Not_Found) }
		}
		kv_check(&c, b, "live", {13})
		kv_check(&c, b, "live", {12}, revision = live)
	}
	opened = {}
	assert(js.bucket_create(&c, {name = "Z_MIRROR", mirror = js.KV_Origin{bucket = "Z_BULK"}, history = 8}, kv_opened, &opened) == .None)
	kv_wait(&opened)
	mirror := opened.bucket
	r = {}
	assert(js.bucket_list_names(&c, kv_bulk_name, kv_bulk_done, &r) == .None)
	kv_bulk_wait(&r)
	assert(slice.equal(r.names[:], []string{"Z_BULK", "Z_MIRROR"}))
	for name in r.names { delete(name) }
	delete(r.names)
	marker = kv_bulk_marker(&c, b, "mirror-del")
	// A later revision observed on the mirror fences the replicated marker.
	kv_scan_put(&c, b, "mirror-fence", 14)
	kv_wait_visible(&c, mirror, "mirror-fence", {14})
	assert(kv_check(&c, mirror, "mirror-del", err = js.KV_Error.Key_Deleted, operation = .Delete) == marker)
	r = {}
	assert(js.kv_purge_deletes(&c, mirror, kv_bulk_done, &r, older_than = -1) == .None)
	kv_bulk_wait(&r)
	kv_check(&c, mirror, "mirror-del", err = js.KV_Error.Key_Not_Found)
	assert(kv_check(&c, b, "mirror-del", err = js.KV_Error.Key_Deleted, operation = .Delete) == marker)
	fmt.println("PASS: KV bulk names/status across an all-foreign page, threshold cleanup, live histories, and mirror-local purge")
}

KV_Bulk_Gate :: struct {
	ready: bool,
	reply: string,
	payload: []byte,
}

// Run on standalone JetStream with domain BULK and subject mapping
// "$JS.API.STREAM.PURGE.KV_BULK_RACE" -> "bulk.purge.gate".
// The domain alias bypasses that mapping when the gate releases the request.
integration_kv_bulk_race :: proc(endpoint: net.Endpoint) {
	c, writer: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	connect(&writer, endpoint)
	defer close(&writer)
	gate: KV_Bulk_Gate
	_, err := nats.subscribe(&writer, "bulk.purge.gate", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		g := (^KV_Bulk_Gate)(data)
		assert(!g.ready && msg.reply != "")
		g.ready, g.reply, g.payload = true, strings.clone(msg.reply), slice.clone(msg.data)
	}, &gate)
	assert(err == .None)
	flush(&writer)
	for storage in ([2]js.Storage{.Memory, .File}) {
		b := kv_bulk_create(&c, "BULK_RACE", storage)
		for age in ([2]time.Duration{-1, 0}) {
			old: u64
			if age == 0 {
				kv_scan_put(&writer, b, "key", 9)
				old = kv_check(&c, b, "key", {9})
			}
			marker := kv_bulk_marker(&c, b, "key")
			if age < 0 { assert(marker == 1) }
			r: KV_Bulk_Result
			assert(js.kv_purge_deletes(&c, b, kv_bulk_done, &r, older_than = age) == .None)
			assert(nbio.run_until(&gate.ready) == nil && gate.ready && !r.done)
			arena: mem.Dynamic_Arena
			mem.dynamic_arena_init(&arena)
			defer mem.dynamic_arena_destroy(&arena)
			wire: struct { filter: string, seq, keep: u64 }
			assert(json.unmarshal(gate.payload, &wire, allocator = mem.dynamic_arena_allocator(&arena)) == nil)
			assert(wire.filter == "$KV.BULK_RACE.key" && wire.keep == 0 && wire.seq == marker + (1 if age < 0 else 0))
			// The purge request is held, so both writes have been committed by
			// the broker before it executes the revision-bounded purge.
			kv_scan_put(&writer, b, "key", 1)
			rev := kv_check(&c, b, "key", {1})
			kv_scan_put(&writer, b, "key", 2)
			assert(nats.publish(&writer, "$JS.BULK.API.STREAM.PURGE.KV_BULK_RACE", gate.payload, gate.reply) == .None)
			delete(gate.reply)
			delete(gate.payload)
			gate = {}
			kv_bulk_wait(&r)
			kv_check(&c, b, "key", {1}, revision = rev)
			kv_check(&c, b, "key", {2})
			if age < 0 { kv_check(&c, b, "key", err = js.KV_Error.Key_Not_Found, revision = marker) }
			else {
				kv_check(&c, b, "key", err = js.KV_Error.Key_Not_Found, revision = old)
				kv_check(&c, b, "key", err = js.KV_Error.Key_Deleted, revision = marker, operation = .Delete)
			}
		}
		r: KV_Bulk_Result
		marker := kv_bulk_marker(&c, b, "unanswered")
		assert(js.kv_purge_deletes(&c, b, kv_bulk_done, &r, older_than = -1, timeout = 300 * time.Millisecond) == .None)
		assert(nbio.run_until(&gate.ready) == nil && gate.ready && !r.done)
		kv_bulk_wait(&r, nats.Error.Timeout)
		assert(kv_check(&c, b, "unanswered", err = js.KV_Error.Key_Deleted, operation = .Delete) == marker)
		// Release the timed-out request. The broker can still act; its late
		// reply must not invoke the terminal callback a second time.
		assert(nats.publish(&writer, "$JS.BULK.API.STREAM.PURGE.KV_BULK_RACE", gate.payload, gate.reply) == .None)
		delete(gate.reply)
		delete(gate.payload)
		gate = {}
		deadline := time.tick_add(time.tick_now(), 2 * time.Second)
		for {
			read: KV_Result
			assert(js.get(&c, b, "unanswered", kv_read, &read) == .None)
			assert(nbio.run_until(&read.done) == nil)
			if read.err == js.Error(js.KV_Error.Key_Not_Found) { break }
			assert(read.err == js.Error(js.KV_Error.Key_Deleted) && time.tick_diff(time.tick_now(), deadline) > 0)
		}
		r = {}
		assert(js.bucket_delete(&c, "BULK_RACE", proc(c: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
			assert(result.success)
			kv_bulk_done(c, err, data)
		}, &r) == .None)
		kv_bulk_wait(&r)
	}
	fmt.println("PASS: held KV purge preserves both newer revisions on memory and file; revision 1 removable; timeout callback once")
}
