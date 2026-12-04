package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:slice"
import "core:strings"
import "core:time"

// Runs against the broker seeded by the Go Object fixture.
object_probe_mirror :: proc(c: ^nats.Connection) {
	Source :: "GO_SOURCE"
	Mirror :: "GO_OBJECT_MIRROR"
	Item :: "path/世界"
	r: Object_Probe_Result
	assert(js.object_bucket_open(c, Mirror, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	mirror := r.bucket
	r = {}
	assert(js.object_info(c, mirror, Item, proc(c: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
		assert(err == nil && result.info.bucket == Source && result.info.name == Item && result.info.mtime != "")
		object_probe_value(c, result, err, data)
	}, &r) == .None)
	object_probe_wait(&r)
	assert(r.size == 3 && r.chunks == 2)
	revision := r.revision
	r = {want = {97, 98, 99}, check_value = true}
	assert(js.object_get(c, mirror, Item, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.revision == revision)
	r = {}
	assert(js.object_get(c, mirror, "absent", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	object_probe_mirror_links(c, mirror)

	on_entry := proc(c: ^nats.Connection, e: js.Object_Scan_Entry, data: rawptr) {
		p := (^Object_Scan_Probe)(data)
		assert(e.info.bucket == Source)
		if p.snapshot { assert(e.info.name == "live") }
		else if p.entries == 0 { assert(e.info.name == Item) }
		else { assert(p.entries == 1 && e.info.name == "copied-alias" && e.info.options.?.link.?.bucket == Source) }
		object_scan_entry(c, e, data)
	}
	list, watch: Object_Scan_Probe
	_, err := js.object_list(c, mirror, on_entry, object_scan_done, &list)
	assert(err == .None && nbio.run_until(&list.done) == nil && list.err == nil && list.entries == 2 && list.revisions[0] == revision)
	watch.id, err = js.object_watch(c, mirror, on_entry, object_scan_snapshot, object_scan_done, &watch)
	assert(err == .None && nbio.run_until(&watch.snapshot) == nil && watch.entries == 2 && watch.revisions[0] == revision)
	r = {}
	assert(js.object_bucket_open(c, Source, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	source := r.bucket
	r = {}
	assert(js.object_put(c, source, "live", {42}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	limit := time.tick_add(time.tick_now(), js.DEFAULT_TIMEOUT)
	for watch.entries < 3 && time.tick_diff(time.tick_now(), limit) > 0 {
		assert(!watch.done && nbio.tick(5 * time.Millisecond) == nil)
	}
	assert(watch.entries == 3 && watch.revisions[2] == r.revision)
	assert(js.object_scan_stop(c, watch.id) == .None && nbio.run_until(&watch.done) == nil)
	assert(watch.err == js.Object_Store_Error(nats.Error.Cancelled))

	r = {}
	assert(js.object_put(c, mirror, Item, {42}, object_probe_value, &r) == .Invalid_Argument)
	assert(js.object_delete(c, mirror, Item, object_probe_deleted, &r) == .Invalid_Argument)
	assert(js.object_update_meta(c, mirror, Item, {name = "rename"},
		proc(_: ^nats.Connection, _: js.Object_Meta_Result, _: js.Object_Store_Error, _: rawptr) { assert(false) }) == .Invalid_Argument)
	assert(js.object_add_bucket_link(c, mirror, "alias", source, object_probe_value, &r) == .Invalid_Argument)
	assert(!r.done)
	assert(js.object_bucket_update(c, {name = Mirror}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bad_Bucket)
	r = {}
	assert(js.object_bucket_seal(c, Mirror, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bad_Bucket)
	r = {}
	assert(js.object_bucket_delete(c, Mirror, object_probe_deleted, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bad_Bucket)

	for name in ([8]string{"GO_NO_REWRITE", "GO_PARTIAL", "GO_SPLIT", "GO_START_SEQ", "GO_EXTERNAL", "GO_CHAIN", "GO_BAD_ORIGIN", "GO_EVICTING"}) {
		r = {}
		assert(js.object_bucket_open(c, name, object_probe_bucket, &r) == .None)
		assert(nbio.run_until(&r.done) == nil && r.err == js.Object_Store_Error(js.Object_Error.Bad_Bucket), fmt.tprintf("%s: %v", name, r.err))
	}
	r = {}
	assert(js.object_bucket_open(c, "GO_BAD_METADATA_MIRROR", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bad := r.bucket
	r = {}
	assert(js.object_info(c, bad, "forged", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bad_Object)
	list = {}
	_, err = js.object_list(c, bad, object_scan_entry, object_scan_done, &list)
	assert(err == .None && nbio.run_until(&list.done) == nil && list.entries == 0)
	assert(list.err == js.Object_Store_Error(js.Object_Error.Bad_Object))
	fmt.println("PASS: Object mirror Info/Get/List/Watch, live delivery, read-only operations, and invalid shapes and metadata")
}

object_probe_mirror_links :: proc(c: ^nats.Connection, mirror: js.Object_Bucket) {
	State :: struct {
		result: Object_Probe_Result,
		stream: string,
		creates, calls, offset: int,
		bytes: [3]byte,
	}
	p: State
	// The bytes and metadata are identical in both streams. Observe the
	// actual consumer target to distinguish reading the origin from the mirror.
	sub, err := nats.subscribe(c, "$JS.API.CONSUMER.CREATE.*.*", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		p := (^State)(data)
		assert(strings.has_prefix(msg.subject, fmt.tprintf("$JS.API.CONSUMER.CREATE.%s.", p.stream)))
		p.creates += 1
	}, &p)
	assert(err == .None)
	defer assert(nats.unsubscribe(c, sub) == .None)
	r: Object_Probe_Result
	assert(js.object_bucket_open(c, "GO_MIRROR_LINKS", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	for name, i in ([3]string{"path/世界", "to-mirror", "copied-alias"}) {
		p = {stream = "OBJ_GO_SOURCE" if i == 2 else "OBJ_GO_OBJECT_MIRROR"}
		assert(js.object_get_stream(c, r.bucket if i == 1 else mirror, name, proc(_: ^nats.Connection, chunk: []byte, data: rawptr) -> bool {
			p := (^State)(data)
			assert(p.offset + len(chunk) <= len(p.bytes) && len(chunk) == (2 if p.calls == 0 else 1))
			p.offset += copy(p.bytes[p.offset:], chunk)
			p.calls += 1
			return true
		}, proc(c: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
			assert(err == nil && result.info.name == "path/世界" && result.info.bucket == "GO_SOURCE" && result.info.mtime != "")
			object_probe_value(c, result, err, &(^State)(data).result)
		}, &p) == .None)
		object_probe_wait(&p.result)
		flush(c)
		assert(p.creates == 1 && p.calls == 2 && p.offset == 3 && slice.equal(p.bytes[:], []byte{97, 98, 99}))
	}
	fmt.println("PASS: Object streaming Get reads ordered chunks through the mirror and both link directions")
}
