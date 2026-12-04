package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/json"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strings"
import "core:time"

kv_topology_go :: proc(c: ^nats.Connection) {
	r: KV_Result
	assert(js.bucket_open(c, "GO_TOPO_FILTERED", kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(c, r.bucket, "one.first", {31})
	kv_wait_visible(c, r.bucket, "two.next.deep", {32})
	kv_check(c, r.bucket, "outside", err = js.KV_Error.Key_Not_Found)
	watch := KV_Scan_Probe{stop_snapshot = true}
	defer kv_scan_reset(&watch)
	err: nats.Error
	watch.id, err = js.kv_watch(c, r.bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &watch)
	assert(err == .None)
	kv_scan_wait(&watch, nats.Error.Cancelled)
	assert(watch.snapshot && slice.equal(watch.keys[:], []string{"one.first", "two.next.deep"}) &&
		slice.equal(watch.values[:], []int{31, 32}))
	fmt.println("PASS: Odin read and watched Go's filter-only mirror under the origin namespace")

	r = {}
	assert(js.bucket_open(c, "GO_TOPO_MIRROR", kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(c, r.bucket, "one.first", {31})
	kv_wait_visible(c, r.bucket, "two.next.deep", {32})
	kv_check(c, r.bucket, "outside", err = js.KV_Error.Key_Not_Found)
	kv_scan_put(c, r.bucket, "one.first", 34)
	r = {}
	assert(js.bucket_create(c, {name = "ODIN_GO_TRANSFORM", storage = .Memory,
		mirror = js.KV_Origin{bucket = "GO_TOPO_ORIGIN", rewrite_subjects = true}}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(c, r.bucket, "one.first", {34})
	fmt.println("PASS: Odin opened and wrote through Go's multi-transform mirror")
}

kv_topology_external :: proc(endpoint: net.Endpoint, account: bool) {
	c: nats.Connection
	auth: nats.Auth
	if account { auth = nats.User_Password{"target", "test"} }
	connect(&c, endpoint, auth = auth)
	defer close(&c)
	r: KV_Result
	for name in ([2]string{"REMOTE_SOURCE", "GO_EXTERNAL_MIRROR"}) {
		r = {}
		assert(js.bucket_open(&c, name, kv_opened, &r) == .None)
		kv_wait(&r)
		kv_wait_visible(&c, r.bucket, "seed", {21})
	}
	remote := js.KV_Origin{bucket = "REMOTE"}
	if account { remote.external = js.Stream_External{api = "ORIGIN.API", deliver = "deliver.kv"} }
	else { remote.domain = "HUB" }
	same_name := remote
	same_name.bucket = "REMOTE_SOURCE"
	r = {}
	assert(js.bucket_update(&c, {name = same_name.bucket, storage = .Memory, sources = {same_name}}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_check(&c, r.bucket, "seed", {21})
	r = {}
	assert(js.bucket_create(&c, {name = "REMOTE", storage = .Memory, history = 4, mirror = remote}, kv_opened, &r) == .None)
	kv_wait(&r)
	mirror := r.bucket
	kv_wait_visible(&c, mirror, "seed", {21})
	r = {}
	assert(js.create(&c, mirror, "marker", {23}, kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == 4)
	kv_wait_visible(&c, mirror, "marker", {23})
	r = {}
	assert(js.bucket_create(&c, {name = "ODIN_REMOTE_CHAIN", storage = .Memory,
		mirror = js.KV_Origin{bucket = "REMOTE", rewrite_subjects = true}}, kv_opened, &r) == .None)
	kv_wait(&r)
	chain := r.bucket
	kv_wait_visible(&c, chain, "marker", {23})
	kv_scan_put(&c, chain, "chained", 26)
	kv_wait_visible(&c, mirror, "chained", {26})
	kv_wait_visible(&c, chain, "chained", {26})
	r = {}
	assert(js.bucket_create_or_update(&c, {name = "ODIN_EXTERNAL_SOURCE", storage = .Memory,
		sources = {remote}}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(&c, r.bucket, "marker", {23})
	kv_scan_put(&c, r.bucket, "local", 24)
	kv_check(&c, r.bucket, "local", {24})
	if account { kv_topology_permission(endpoint, &c, remote) }
	else { kv_topology_local_alias(&c) }
	fmt.println("PASS: Go external mirror/source, Odin same-name external mirror CAS, transformed chain and writable external source")
}

kv_topology_local_alias :: proc(c: ^nats.Connection) {
	config := js.Bucket_Config{name = "ALIAS_TARGET", storage = .Memory, description = "original"}
	r: KV_Result
	assert(js.bucket_create(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	target := r.bucket
	kv_scan_put(c, target, "local", 61)
	before := kv_topology_config_snapshot(c, config.name)
	defer delete(before)
	alias := js.KV_Origin{bucket = config.name, domain = "LEAF"}
	r = {}
	assert(js.bucket_create(c, {name = "ALIAS_HOP", storage = .Memory, sources = {alias}}, kv_opened, &r) == .None)
	kv_wait(&r)
	for edge in ([2]js.KV_Origin{alias, {bucket = "ALIAS_HOP"}}) {
		r = {}
		config.description, config.sources = "must not be written", {edge}
		assert(js.bucket_update(c, config, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
		after := kv_topology_config_snapshot(c, config.name)
		defer delete(after)
		assert(slice.equal(before, after), string(after))
	}
	kv_check(c, target, "local", {61})
	fmt.println("PASS: direct and chained local-domain aliases rejected without changing stored config")
}

kv_topology_config_snapshot :: proc(c: ^nats.Connection, bucket: string) -> []byte {
	result: struct { done: bool, config: []byte }
	_, err := js.stream_info(c, fmt.tprintf("KV_%s", bucket), proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
		result := (^struct { done: bool, config: []byte })(data)
		assert(err == nil)
		marshal_err: json.Marshal_Error
		result.config, marshal_err = json.marshal(info.config, {sort_maps_by_key = true})
		assert(marshal_err == nil)
		result.done = true
	}, &result)
	assert(err == .None && nbio.run_until(&result.done) == nil && result.done)
	return result.config
}

kv_topology_permission :: proc(endpoint: net.Endpoint, admin: ^nats.Connection, origin: js.KV_Origin) {
	c: nats.Connection
	connect(&c, endpoint, auth = nats.User_Password{"limited", "test"})
	defer close(&c)
	r: KV_Result
	assert(js.bucket_open(&c, "REMOTE", kv_opened, &r, timeout = 150 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	assert(nats.last_error(&c) == .Permission_Violation && c.state == .Ready)
	r = {}
	assert(js.bucket_create_or_update(&c, {name = "FORBIDDEN", storage = .Memory, mirror = origin}, kv_opened, &r,
		timeout = 150 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	r = {}
	assert(js.bucket_open(admin, "FORBIDDEN", kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bucket_Not_Found)
	reader: nats.Connection
	connect(&reader, endpoint, auth = nats.User_Password{"reader", "test"})
	defer close(&reader)
	r = {}
	assert(js.bucket_open(&reader, "REMOTE", kv_opened, &r) == .None)
	kv_wait(&r)
	mirror := r.bucket
	kv_check(&reader, mirror, "seed", {21})
	r = {}
	assert(js.put(&reader, mirror, "local", {25}, kv_written, &r, timeout = 150 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	assert(nats.last_error(&reader) == .Permission_Violation && reader.state == .Ready)
	fmt.println("PASS: denied external STREAM.INFO leaves no destination; denied origin publish does not prevent mirror reads")
}

kv_topology_paths :: proc(c: ^nats.Connection) {
	r: KV_Result
	assert(js.bucket_create(c, {name = "TOPO_ORIGIN", storage = .Memory, history = 4}, kv_opened, &r) == .None)
	kv_wait(&r)
	origin := r.bucket
	kv_topology_empty_api(c)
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
	kv_topology_chains(c, origin, mirror, dest)
	kv_topology_rejections(c)

	listed: KV_Bulk_Result
	defer { for name in listed.names { delete(name) }; delete(listed.names) }
	assert(js.bucket_list_names(c, kv_bulk_name, kv_bulk_done, &listed) == .None)
	kv_bulk_wait(&listed)
	for name in ([7]string{"TOPO_MIRROR", "TOPO_ORIGIN", "TOPO_SOURCE", "TOPO_MIRROR_CHAIN", "TOPO_SOURCE_CHAIN", "TOPO_MIRROR_SOURCE", "TOPO_SOURCE_MIRROR"}) {
		assert(slice.contains(listed.names[:], name), name)
	}
	for name in ([5]string{"TOPO_RAW", "TOPO_RENAME", "TOPO_MIRROR_RENAME", "TOPO_WRONG_NAMESPACE", "TOPO_MIXED_MIRROR"}) {
		assert(!slice.contains(listed.names[:], name), name)
	}
	kv_topology_durable_rejections(c)
	kv_source_management_paths(c, origin, second)
	kv_source_purge_replay(c, origin)
}

kv_source_purge_replay :: proc(c: ^nats.Connection, origin: js.Bucket) {
	config := js.Bucket_Config{name = "TOPO_ROLLUP", storage = .Memory, history = 4}
	r: KV_Result
	assert(js.bucket_create(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	dest := r.bucket
	kv_scan_put(c, dest, "rollup.key", 51)
	first := kv_check(c, dest, "rollup.key", {51})
	kv_scan_put(c, dest, "rollup.key", 52)
	second := kv_check(c, dest, "rollup.key", {52})
	kv_scan_put(c, dest, "local", 53)
	local_revision := kv_check(c, dest, "local", {53})

	kv_scan_put(c, origin, "rollup.key", 54)
	r = {}
	assert(js.purge(c, origin, "rollup.key", kv_written, &r) == .None)
	kv_wait(&r)
	kv_scan_put(c, origin, "rollup.after", 55)
	r = {}
	config.sources = {js.KV_Origin{bucket = "TOPO_ORIGIN", filter = "rollup.>"}}
	assert(js.bucket_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(c, r.bucket, "rollup.after", {55})
	kv_check(c, r.bucket, "rollup.key", err = js.KV_Error.Key_Deleted, operation = .Purge)
	for revision in ([2]u64{first, second}) {
		kv_check(c, r.bucket, "rollup.key", err = js.KV_Error.Key_Not_Found, revision = revision)
	}
	kv_check(c, r.bucket, "local", {53}, revision = local_revision)
	fmt.println("PASS: source replay of a KV PURGE rolls up same-key local revisions only")
}

kv_source_management_paths :: proc(c: ^nats.Connection, origin, second: js.Bucket) {
	first_edge := js.KV_Origin{bucket = "TOPO_ORIGIN", filter = "managed.>"}
	second_edge := js.KV_Origin{bucket = "TOPO_SECOND", filter = "extra.>"}
	config := js.Bucket_Config{name = "TOPO_MANAGED", storage = .Memory, history = 4, sources = {first_edge}}
	r: KV_Result
	kv_scan_put(c, origin, "managed.initial", 40)
	assert(js.bucket_create_or_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	dest := r.bucket
	kv_wait_visible(c, dest, "managed.initial", {40})
	first_revision := kv_check(c, dest, "managed.initial", {40})
	kv_scan_put(c, dest, "local", 41)
	local_revision := kv_check(c, dest, "local", {41})

	r = {}
	config.sources = {first_edge, second_edge}
	assert(js.bucket_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(c, r.bucket, "extra.initial", {8})
	second_revision := kv_check(c, r.bucket, "extra.initial", {8})
	kv_scan_put(c, origin, "managed.after.add", 42)
	kv_wait_visible(c, r.bucket, "managed.after.add", {42})

	r = {}
	config.sources = {second_edge}
	assert(js.bucket_create_or_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_scan_put(c, origin, "managed.after.remove", 43)
	kv_scan_put(c, second, "extra.after.remove", 44)
	kv_wait_visible(c, r.bucket, "extra.after.remove", {44})
	kv_check(c, r.bucket, "managed.after.remove", err = js.KV_Error.Key_Not_Found)

	r = {}
	config.sources = nil
	assert(js.bucket_create_or_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_scan_put(c, second, "extra.after.omit", 45)
	kv_wait_visible(c, r.bucket, "extra.after.omit", {45})

	r = {}
	config.clear_sources = true
	assert(js.bucket_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	dest = r.bucket
	kv_scan_put(c, second, "extra.after.clear", 46)
	kv_scan_put(c, dest, "local.after.clear", 47)
	kv_check(c, dest, "extra.after.clear", err = js.KV_Error.Key_Not_Found)
	kv_check(c, dest, "local.after.clear", {47})
	kv_check(c, dest, "local", {41}, revision = local_revision)
	kv_check(c, dest, "managed.initial", {40}, revision = first_revision)
	kv_check(c, dest, "extra.initial", {8}, revision = second_revision)

	r = {}
	assert(js.bucket_create_or_update(c, {name = "TOPO_MANAGED_MIRROR", storage = .Memory, history = 4,
		mirror = first_edge}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_wait_visible(c, r.bucket, "managed.initial", {40})
	for invalid in ([]js.Bucket_Config{
		{name = "TOPO_MANAGED_MIRROR", mirror = second_edge},
		{name = "TOPO_MANAGED_MIRROR", sources = {first_edge}},
		{name = "TOPO_MANAGED_MIRROR", clear_sources = true},
		{name = config.name, mirror = first_edge},
	}) {
		r = {}
		assert(js.bucket_create_or_update(c, invalid, kv_opened, &r) == .None)
		kv_wait(&r, nats.Error.Invalid_Argument)
	}
	r = {}
	assert(js.bucket_update(c, {name = "TOPO_MANAGED_MIRROR", storage = .Memory, history = 4}, kv_opened, &r) == .None)
	kv_wait(&r)
	kv_scan_put(c, r.bucket, "managed.via.mirror", 48)
	kv_wait_visible(c, r.bucket, "managed.via.mirror", {48})
	kv_check(c, origin, "managed.via.mirror", {48})

	// The proposed edge TOPO_ORIGIN -> TOPO_MANAGED_MIRROR would close a cycle.
	r = {}
	assert(js.bucket_update(c, {name = "TOPO_ORIGIN", storage = .Memory, history = 4,
		sources = {js.KV_Origin{bucket = "TOPO_MANAGED_MIRROR"}}}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bad_Bucket)
	before_missing := kv_topology_config_snapshot(c, config.name)
	defer delete(before_missing)
	r = {}
	config.clear_sources, config.sources = false, {js.KV_Origin{bucket = "TOPO_NOT_FOUND"}}
	assert(js.bucket_update(c, config, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bad_Bucket)
	after_missing := kv_topology_config_snapshot(c, config.name)
	defer delete(after_missing)
	assert(slice.equal(before_missing, after_missing), string(after_missing))
	kv_check(c, dest, "local", {41}, revision = local_revision)
	fmt.println("PASS: KV topology upsert, source add/remove/omit/clear, preserved revisions, immutable mirrors and validation")
}

kv_topology_empty_api :: proc(c: ^nats.Connection) {
	// An omitted external is local; an explicit external requires an API
	// prefix even when the delivery prefix is set.
	for deliver in ([2]string{"", "deliver.invalid"}) {
		origin := js.KV_Origin{bucket = "TOPO_ORIGIN", external = js.Stream_External{deliver = deliver}}
		for config in ([2]js.Bucket_Config{
			{name = "EMPTY_API_MIRROR", storage = .Memory, mirror = origin},
			{name = "EMPTY_API_SOURCE", storage = .Memory, sources = {origin}},
		}) {
			r: KV_Result
			assert(js.bucket_create(c, config, kv_opened, &r) == .Invalid_Argument && !r.done)
			// Use Stream Info, not bucket_open: an invalid stream would fail
			// KV validation even if the broker had actually created it.
			_, err := js.stream_info(c, fmt.tprintf("KV_%s", config.name), proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
				api, ok := err.(js.API_Error)
				assert(ok && api.err_code == 10059, fmt.tprintf("expected stream not found, got %v", err))
				(^bool)(data)^ = true
			}, &r.done)
			assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
		}
	}
	fmt.println("PASS: explicit external origins without an API prefix are rejected before creating streams")
}

kv_topology_chains :: proc(c: ^nats.Connection, origin, mirror, source: js.Bucket) {
	r: KV_Result
	assert(js.bucket_create(c, {name = "TOPO_MIRROR_CHAIN", storage = .Memory, history = 4,
		mirror = js.KV_Origin{bucket = "TOPO_MIRROR", filter = "selected.*", rewrite_subjects = true}}, kv_opened, &r) == .None)
	kv_wait(&r)
	chain := r.bucket
	kv_wait_visible(c, chain, "selected.new", {4})
	kv_check(c, chain, "unselected", err = js.KV_Error.Key_Not_Found)
	assert(kv_check(c, chain, "selected.new", {4}, revision = 5) == 5)
	r = {}
	assert(js.update(c, chain, "selected.new", {10}, 4, kv_written, &r) == .None)
	kv_wait(&r, js.KV_Error.Revision_Mismatch)
	r = {}
	assert(js.delete_key(c, origin, "selected.new", kv_written, &r) == .None)
	kv_wait(&r)
	r = {}
	assert(js.create(c, chain, "selected.new", {10}, kv_written, &r) == .None)
	kv_wait(&r)
	assert(kv_check(c, origin, "selected.new", {10}) == r.revision)
	kv_wait_visible(c, mirror, "selected.new", {10})
	kv_wait_visible(c, chain, "selected.new", {10})
	scan: KV_Scan_Probe
	defer kv_scan_reset(&scan)
	_, err := js.kv_history(c, chain, "selected.new", kv_scan_entry, kv_scan_done, &scan)
	assert(err == .None)
	kv_scan_wait(&scan)
	assert(slice.equal(scan.ops[:], []js.KV_Operation{.Delete, .Put, .Delete, .Put}))

	// Each combination uses the origin's actual stored namespace, even when
	// the stream name names an untransformed mirror.
	for config in ([3]js.Bucket_Config{
		{name = "TOPO_SOURCE_CHAIN", storage = .Memory, sources = {js.KV_Origin{bucket = "TOPO_SOURCE"}}},
		{name = "TOPO_SOURCE_MIRROR", storage = .Memory, sources = {js.KV_Origin{bucket = "TOPO_MIRROR", filter = "selected.*"}}},
		{name = "TOPO_MIRROR_SOURCE", storage = .Memory, mirror = js.KV_Origin{bucket = "TOPO_SOURCE", filter = "selected.*"}},
	}) {
		r = {}
		assert(js.bucket_create(c, config, kv_opened, &r) == .None)
		kv_wait(&r)
		kv_wait_visible(c, r.bucket, "selected.new", {10})
		if config.mirror != nil {
			kv_scan_put(c, r.bucket, "selected.sourced", 11)
			kv_check(c, source, "selected.sourced", {11})
			kv_check(c, origin, "selected.sourced", err = js.KV_Error.Key_Not_Found)
		}
	}
	fmt.println("PASS: four chain combinations, transformed mirror history and CAS to the first writable origin")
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

	kv_topology_raw_create(c, "TOPO_MIRROR_RENAME", `"mirror":{"name":"KV_TOPO_ORIGIN","subject_transforms":[{"src":"$KV.TOPO_ORIGIN.selected.*","dest":"$KV.TOPO_MIRROR_RENAME.renamed.$1"}]}`)
	// The stream name of an untransformed mirror is not its stored namespace.
	kv_topology_raw_create(c, "TOPO_WRONG_NAMESPACE", `"subjects":["$KV.TOPO_WRONG_NAMESPACE.>"],"sources":[{"name":"KV_TOPO_MIRROR","subject_transforms":[{"src":"$KV.TOPO_MIRROR.>","dest":"$KV.TOPO_WRONG_NAMESPACE.>"}]}]`)
	kv_topology_raw_create(c, "TOPO_MIXED_MIRROR", `"mirror":{"name":"KV_TOPO_ORIGIN","subject_transforms":[{"src":"$KV.TOPO_ORIGIN.selected.*","dest":"$KV.TOPO_MIXED_MIRROR.selected.$1"},{"src":"$KV.TOPO_ORIGIN.unselected"}]}`)
	for name in ([5]string{"TOPO_RAW", "TOPO_RENAME", "TOPO_MIRROR_RENAME", "TOPO_WRONG_NAMESPACE", "TOPO_MIXED_MIRROR"}) {
		r: KV_Result
		assert(js.bucket_open(c, name, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
		kv_status_check(c, name, err = js.KV_Error.Bad_Bucket)
		r = {}
		assert(js.bucket_update(c, {name = name, storage = .Memory, history = 4}, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
	}

	r: KV_Result
	assert(js.bucket_create(c, {name = "TOPO_BAD_CHILD", storage = .Memory,
		mirror = js.KV_Origin{bucket = "TOPO_RAW"}}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bad_Bucket)
	r = {}
	assert(js.bucket_open(c, "TOPO_BAD_CHILD", kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bucket_Not_Found)
	fmt.println("PASS: rejects unreadable sources, key renames, mixed mirror namespaces, invalid chains and unsafe descendants")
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
