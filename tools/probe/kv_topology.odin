package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:slice"
import "core:strings"
import "core:time"

kv_topology_paths :: proc(c: ^nats.Connection) {
	r: KV_Result
	assert(js.bucket_create(c, {name = "TOPO_ORIGIN", storage = .Memory, history = 4}, kv_opened, &r) == .None)
	kv_wait(&r)
	origin := r.bucket
	kv_scan_put(c, origin, "selected.old", 1)
	kv_scan_put(c, origin, "unselected", 2)
	kv_scan_put(c, origin, "selected.new", 3)
	r = {}
	assert(js.bucket_create(c, {name = "TOPO_MIRROR", storage = .Memory, history = 4,
		mirror = js.KV_Origin{bucket = "TOPO_ORIGIN", start_revision = 2}}, kv_opened, &r) == .None)
	kv_wait(&r)
	mirror := r.bucket
	kv_wait_visible(c, mirror, "selected.new", {3})
	kv_check(c, mirror, "selected.old", err = js.KV_Error.Key_Not_Found)
	kv_check(c, mirror, "selected.new", {3}, revision = 3)
	r = {}
	assert(js.delete_key(c, origin, "selected.new", kv_written, &r) == .None)
	kv_wait(&r)
	r = {}
	assert(js.create(c, mirror, "selected.new", {4}, kv_written, &r) == .None)
	kv_wait(&r)
	assert(kv_check(c, origin, "selected.new", {4}) == r.revision)
	kv_wait_visible(c, mirror, "selected.new", {4})
	scan: KV_Scan_Probe
	defer kv_scan_reset(&scan)
	_, err := js.kv_history(c, mirror, "selected.new", kv_scan_entry, kv_scan_done, &scan)
	assert(err == .None)
	kv_scan_wait(&scan)
	assert(slice.equal(scan.revisions[:], []u64{3, 4, 5}) && slice.equal(scan.ops[:], []js.KV_Operation{.Put, .Delete, .Put}))

	r = {}
	assert(js.bucket_create(c, {name = "TOPO_SECOND", storage = .Memory}, kv_opened, &r) == .None)
	kv_wait(&r)
	second := r.bucket
	kv_scan_put(c, second, "selected.excluded", 7)
	kv_scan_put(c, second, "extra.initial", 8)
	r = {}
	assert(js.bucket_create(c, {name = "TOPO_SOURCE", storage = .Memory, history = 4,
		sources = {js.KV_Origin{bucket = "TOPO_ORIGIN", start_revision = 2, filter = "selected.*"},
			js.KV_Origin{bucket = "TOPO_SECOND", filter = "extra.>"}}}, kv_opened, &r) == .None)
	kv_wait(&r)
	dest := r.bucket
	kv_wait_visible(c, dest, "selected.new", {4})
	kv_wait_visible(c, dest, "extra.initial", {8})
	kv_check(c, dest, "selected.old", err = js.KV_Error.Key_Not_Found)
	kv_check(c, dest, "unselected", err = js.KV_Error.Key_Not_Found)
	kv_check(c, dest, "selected.excluded", err = js.KV_Error.Key_Not_Found)
	kv_scan_put(c, dest, "local", 5)
	kv_check(c, dest, "local", {5})
	kv_check(c, origin, "local", err = js.KV_Error.Key_Not_Found)
	r = {}
	assert(js.bucket_update(c, {name = "TOPO_SOURCE", storage = .Memory, history = 4}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_scan_put(c, origin, "selected.later", 6)
	kv_scan_put(c, second, "extra.later.deep", 9)
	kv_wait_visible(c, r.bucket, "selected.later", {6})
	kv_wait_visible(c, r.bucket, "extra.later.deep", {9})
	fmt.println("PASS: local KV mirror reads, history and origin CAS; two filtered sources survive update")
	kv_topology_rejections(c)

	listed: KV_Bulk_Result
	defer { for name in listed.names { delete(name) }; delete(listed.names) }
	assert(js.bucket_list_names(c, kv_bulk_name, kv_bulk_done, &listed) == .None)
	kv_bulk_wait(&listed)
	for name in ([3]string{"TOPO_MIRROR", "TOPO_ORIGIN", "TOPO_SOURCE"}) {
		assert(slice.contains(listed.names[:], name), name)
	}
	for name in ([4]string{"TOPO_RAW", "TOPO_RENAME", "TOPO_MIRROR_CHAIN", "TOPO_SOURCE_CHAIN"}) {
		assert(!slice.contains(listed.names[:], name), name)
	}
	kv_topology_durable_rejections(c)
}

kv_topology_durable_rejections :: proc(c: ^nats.Connection) {
	Level :: struct { done: bool, level: int }
	level: Level
	_, err := js.account_info(c, proc(_: ^nats.Connection, info: js.Account_Info, err: js.Error, data: rawptr) {
		assert(err == nil)
		(^Level)(data)^ = {true, info.api.?.level}
	}, &level)
	assert(err == .None && nbio.run_until(&level.done) == nil && level.done)
	if level.level < 5 { return }
	kv_topology_raw_create(c, "TOPO_DURABLE_MIRROR", `"mirror":{"name":"KV_TOPO_ORIGIN","consumer":{"name":"not-managed-by-kv","deliver_subject":"topo.mirror.feed"}}`)
	kv_topology_raw_create(c, "TOPO_DURABLE_SOURCE", `"subjects":["$KV.TOPO_DURABLE_SOURCE.>"],"sources":[{"name":"KV_TOPO_ORIGIN","consumer":{"name":"not-managed-by-kv","deliver_subject":"topo.source.feed"},"subject_transforms":[{"src":"$KV.TOPO_ORIGIN.>","dest":"$KV.TOPO_DURABLE_SOURCE.>"}]}]`)
	for name in ([2]string{"TOPO_DURABLE_MIRROR", "TOPO_DURABLE_SOURCE"}) {
		r: KV_Result
		assert(js.bucket_open(c, name, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
		kv_status_check(c, name, err = js.KV_Error.Bad_Bucket)
	}
	fmt.println("PASS: KV rejects broker topologies backed by named origin consumers")
}

kv_topology_rejections :: proc(c: ^nats.Connection) {
	// This stream has ordinary KV limits and subjects but copies the origin's
	// subjects as-is. Confirm the broker actually stored an unreadable KV key.
	kv_topology_raw_create(c, "TOPO_RAW", `"subjects":["$KV.TOPO_RAW.>"],"sources":[{"name":"KV_TOPO_ORIGIN"}]`)
	deadline := time.tick_add(time.tick_now(), 4 * time.Second)
	for {
		r: KV_Result
		_, err := js.stream_get_message(c, "KV_TOPO_RAW", proc(_: ^nats.Connection, message: js.Stored_Message, err: js.Error, data: rawptr) {
			r := (^KV_Result)(data)
			if err == nil { assert(message.subject == "$KV.TOPO_ORIGIN.selected.old" && slice.equal(message.value, []byte{1})) }
			r.done, r.err = true, err
		}, &r, last_by_subject = "$KV.TOPO_ORIGIN.selected.old")
		assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
		if r.err == nil { break }
		assert(r.err.(js.API_Error).err_code == 10037 && time.tick_diff(time.tick_now(), deadline) > 0)
		time.sleep(15 * time.Millisecond)
	}
	// A transform must also preserve the key suffix, not just its namespace.
	kv_topology_raw_create(c, "TOPO_RENAME", `"subjects":["$KV.TOPO_RENAME.>"],"sources":[{"name":"KV_TOPO_ORIGIN","subject_transforms":[{"src":"$KV.TOPO_ORIGIN.selected.*","dest":"$KV.TOPO_RENAME.renamed.$1"}]}]`)

	// The broker allows these chains through its generic API. A mirror's
	// origin name need not be the namespace written or retained by that origin.
	kv_topology_raw_create(c, "TOPO_MIRROR_CHAIN", `"mirror":{"name":"KV_TOPO_MIRROR"}`)
	kv_topology_raw_create(c, "TOPO_SOURCE_CHAIN", `"subjects":["$KV.TOPO_SOURCE_CHAIN.>"],"sources":[{"name":"KV_TOPO_SOURCE","subject_transforms":[{"src":"$KV.TOPO_SOURCE.>","dest":"$KV.TOPO_SOURCE_CHAIN.>"}]}]`)
	for name in ([4]string{"TOPO_RAW", "TOPO_RENAME", "TOPO_MIRROR_CHAIN", "TOPO_SOURCE_CHAIN"}) {
		r: KV_Result
		assert(js.bucket_open(c, name, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
		kv_status_check(c, name, err = js.KV_Error.Bad_Bucket)
		r = {}
		assert(js.bucket_update(c, {name = name, storage = .Memory, history = 4}, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
	}

	// All four outer/inner combinations are rejected before STREAM.CREATE.
	for origin in ([2]string{"TOPO_MIRROR", "TOPO_SOURCE"}) {
		for mirror in ([2]bool{true, false}) {
			name := fmt.tprintf("%s_BAD_%v", origin, mirror)
			config := js.Bucket_Config{name = name, storage = .Memory}
			sources := [2]js.KV_Origin{{bucket = "TOPO_ORIGIN"}, {bucket = origin}}
			if mirror { config.mirror = sources[1] } else { config.sources = sources[:] }
			r: KV_Result
			assert(js.bucket_create(c, config, kv_opened, &r) == .None)
			kv_wait(&r, js.KV_Error.Bad_Bucket)
			r = {}
			assert(js.bucket_open(c, name, kv_opened, &r) == .None)
			kv_wait(&r, js.KV_Error.Bucket_Not_Found)
		}
	}
	fmt.println("PASS: raw untransformed and key-renaming sources, raw topology chains, and chain create preflights")
}

kv_topology_raw_create :: proc(c: ^nats.Connection, bucket, topology: string) {
	seed := fmt.aprintf("%s%s%s%s}", `{"name":"KV_`, bucket,
		`","storage":"memory","allow_rollup_hdrs":true,"max_msgs_per_subject":4,"allow_direct":true,`, topology)
	defer delete(seed)
	done := false
	_, err := nats.request(c, fmt.tprintf("$JS.API.STREAM.CREATE.KV_%s", bucket), transmute([]byte)seed,
		proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
			body := string(msg.data)
			assert(err == .None && strings.contains(body, `"name":"KV_TOPO_`) && !strings.contains(body, `"error":`),
				fmt.tprintf("raw topology create: %v %s", err, body))
			(^bool)(data)^ = true
		}, &done)
	assert(err == .None && nbio.run_until(&done) == nil && done)
}

kv_wait_visible :: proc(c: ^nats.Connection, bucket: js.Bucket, key: string, want: []byte) {
	deadline := time.tick_add(time.tick_now(), 4 * time.Second)
	for time.tick_diff(time.tick_now(), deadline) > 0 {
		r := KV_Result{want = want}
		assert(js.get(c, bucket, key, proc(c: ^nats.Connection, entry: js.KV_Entry, err: js.Error, data: rawptr) {
			r := (^KV_Result)(data)
			if err == js.Error(js.KV_Error.Key_Deleted) { r.done, r.err = true, js.KV_Error.Key_Not_Found; return }
			if err == nil && !slice.equal(entry.value, r.want) { r.done, r.err = true, js.KV_Error.Key_Not_Found; return }
			kv_read(c, entry, err, data)
		}, &r) == .None)
		assert(nbio.run_until(&r.done) == nil && r.done)
		if r.err == nil { return }
		assert(r.err == js.Error(js.KV_Error.Key_Not_Found), fmt.tprintf("%s: %v", key, r.err))
		time.sleep(15 * time.Millisecond)
	}
	panic(fmt.tprintf("replication did not deliver %s", key))
}
