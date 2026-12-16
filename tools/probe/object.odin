package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/base64"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strings"
import "core:time"

OBJECT_PROBE_WIRE_KEY :: "key\x00\"\\\U0010FFFF"

Object_Probe_Result :: struct {
	done, deleted: bool,
	err: js.Object_Store_Error,
	bucket: js.Object_Bucket,
	revision, size: u64,
	chunks: u32,
	want: []byte,
	check_value, check_metadata: bool,
	want_description: string,
}

object_probe_bucket :: proc(_: ^nats.Connection, bucket: js.Object_Bucket, err: js.Object_Store_Error, data: rawptr) {
	r := (^Object_Probe_Result)(data)
	assert(!r.done)
	r.done, r.bucket, r.err = true, bucket, err
}

object_probe_value :: proc(_: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
	r := (^Object_Probe_Result)(data)
	assert(!r.done)
	if err == nil {
		assert(result.info.name != "" && result.info.bucket != "" && result.info.nuid != "" && result.revision > 0)
		if r.check_value { assert(result.info.mtime != "" && slice.equal(result.value, r.want)) }
		else { assert(len(result.value) == 0) }
		if r.check_metadata {
			object_probe_check_go_metadata(result.info)
		}
		if r.want_description != "" { assert(result.info.description == r.want_description) }
	} else { assert(result.revision == 0 && result.info.name == "" && len(result.value) == 0) }
	r.done, r.err, r.revision, r.size, r.chunks, r.deleted = true, err, result.revision, result.info.size, result.info.chunks, result.info.deleted
}

object_probe_check_go_metadata :: proc(info: js.Object_Info) {
	assert(info.description == "Go metadata" && len(info.metadata) == 6 && len(info.headers) == 7)
	assert(info.metadata[""] == "empty key" && slice.equal(info.headers[""], []string{"empty key"}))
	assert(info.metadata["side"] == "Go" && info.metadata["key\a"] == "control" && info.metadata["key🔑"] == "non-BMP")
	assert(info.metadata["key\x00🔑"] == "Go\x00🔑" && slice.equal(info.headers["key\x00🔑"], []string{"Go\x00🔑"}))
	assert(slice.equal(info.headers["X-From"], []string{"Go", "second"}))
	assert(slice.equal(info.headers["key\a"], []string{"control", "second"}))
	assert(slice.equal(info.headers["key🔑"], []string{"non-BMP"}))
	assert("X-Null" in info.headers && len(info.headers["X-Null"]) == 0)
	assert("X-Empty" in info.headers && len(info.headers["X-Empty"]) == 0)
}

object_probe_deleted :: proc(_: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
	r := (^Object_Probe_Result)(data)
	assert(!r.done)
	r.done, r.err = true, err
}

object_probe_wait :: proc(r: ^Object_Probe_Result, err: js.Object_Store_Error = nil) {
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == err, fmt.tprintf("Object Store: got %v, expected %v", r.err, err))
}

object_probe_payload :: proc() -> []byte {
	value := make([]byte, 3 * js.OBJECT_DEFAULT_CHUNK + 17)
	for &b, i in value { b = byte((i * 37 + 9) % 251) }
	return value
}

// Both modes use disposable bucket names. For "go", use the pinned nats.go to
// create default GO_OBJ, then seed:
// - "path/é.世界 >": object_probe_payload's bytes, default chunk size, description
//   "Go metadata", with ordinary, control and non-BMP map keys in both maps.
// - "empty": Put(ObjectMeta{Name: "empty"}, nil); "link": AddLink to the path.
// - "missing-chunk": PutBytes of the same payload, then purge its chunk subject.
// - "bad-digest": PutBytes of the same payload, then roll up its metadata with
//   a valid SHA-256 digest of different bytes and the original NUID/size/count.
// - "over-chunk": one 650 KiB chunk of zeros, using ChunkSize = 650 * 1024.
// - "revive": tombstone with NUID old-revive-id and its old chunk left stored.
// - "alias-replace" and "alias-delete": each has another live name pointing
//   at the same NUID, as can happen during a Go rename.
// After "go", use Go GetBytes on ODIN_OBJ's path, "race" and "empty"; use
// GetObjectInfoShowDeleted on ODIN_OBJ's "remove" and GO_OBJ's path. Verify
// "revive" and both aliases are still readable and former chunks are retained.
integration_object :: proc(endpoint: net.Endpoint, mode: string) {
	if mode == "go-rename" {
		c: nats.Connection
		connect(&c, endpoint)
		defer close(&c)
		r: Object_Probe_Result
		assert(js.object_bucket_open(&c, "GO_OBJ", object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		bucket := r.bucket
		value := object_probe_payload()
		defer delete(value)
		r = {want = value, check_value = true, want_description = "Go rename"}
		assert(js.object_get(&c, bucket, "Go renamed 世界", object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.chunks == 4)
		r = {}
		assert(js.object_info(&c, bucket, "odin-source", object_probe_value, &r, show_deleted = true) == .None)
		object_probe_wait(&r, js.Object_Error.Not_Found)
		fmt.println("PASS: Odin reads the Go rename of an Odin object")
		return
	}
	if mode == "race" {
		object_probe_stream_interrupt(endpoint)
		object_probe_link_wire(endpoint)
		object_probe_read_race(endpoint)
		object_probe_bucket_pages(endpoint)
		object_probe_bucket_upsert_wire(endpoint)
		object_probe_meta_wire(endpoint)
		object_probe_seal_wire(endpoint)
		return
	}
	if mode == "lost-ack" { object_probe_lost_ack(endpoint); return }
	if mode == "watch" { object_probe_watch(endpoint); return }
	if mode == "scan-script" { object_probe_scan_script(endpoint); return }
	if mode == "route-domain" || mode == "route-prefix" { object_probe_route(endpoint, mode == "route-domain"); return }
	if mode == "parity" { object_probe_parity(endpoint); return }
	if mode == "delete-permissions" { object_probe_delete_permissions(endpoint); return }
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	value := object_probe_payload()
	defer delete(value)
	r: Object_Probe_Result
	if mode == "go" {
		object_probe_mirror(&c)
		object_probe_seal(&c, value)
		object_probe_management(&c)
		assert(js.object_bucket_open(&c, "GO_OBJ", object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		go_bucket := r.bucket
		object_probe_go_listing(&c, go_bucket)
		r = {want = value, check_value = true, check_metadata = true}
		assert(js.object_get(&c, go_bucket, "path/é.世界 >", object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.size == u64(len(value)) && r.chunks == 4)
		r = {want = value, check_value = true, check_metadata = true}
		assert(js.object_get(&c, go_bucket, "link", object_probe_value, &r) == .None)
		object_probe_wait(&r)
		for name in ([3]string{"missing-chunk", "bad-digest", "over-chunk"}) {
			r = {}
			assert(js.object_get(&c, go_bucket, name, object_probe_value, &r) == .None)
			object_probe_wait(&r, js.Object_Error.Bad_Object)
		}
		r = {check_value = true}
		assert(js.object_get(&c, go_bucket, "empty", object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.size == 0 && r.chunks == 0)
		r = {}
		assert(js.object_delete(&c, go_bucket, "path/é.世界 >", object_probe_deleted, &r) == .None)
		object_probe_wait(&r)
		r = {check_metadata = true}
		assert(js.object_info(&c, go_bucket, "path/é.世界 >", object_probe_value, &r, show_deleted = true) == .None)
		object_probe_wait(&r)
		assert(r.deleted)
		object_probe_go_listing(&c, go_bucket, path_deleted = true)
		object_probe_meta_interop(&c, go_bucket, value)
		r = {}
		assert(js.object_put(&c, go_bucket, "revive", {9, 8}, object_probe_value, &r) == .None)
		object_probe_wait(&r)
		r = {}
		assert(js.object_put(&c, go_bucket, "alias-replace", {6, 7}, object_probe_value, &r) == .None)
		object_probe_wait(&r)
		r = {}
		assert(js.object_delete(&c, go_bucket, "alias-delete", object_probe_deleted, &r) == .None)
		object_probe_wait(&r)
	}
	assert(mode == "local" || mode == "go")
	r = {}
	assert(js.object_bucket_create(&c, {name = "bad.name"}, object_probe_bucket, &r) == .Invalid_Argument && !r.done)
	assert(js.object_bucket_create(&c, {name = "ODIN_OBJ", description = "Odin bucket"}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bucket := r.bucket
	r = {}
	assert(js.object_bucket_create(&c, {name = "ODIN_OBJ", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Exists)
	r = {}
	assert(js.object_bucket_open(&c, "ODIN_OBJ", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bucket = r.bucket
	r = {}
	assert(js.object_get(&c, bucket, "", object_probe_value, &r) == .Invalid_Argument && !r.done)
	assert(js.object_put(&c, bucket, "too many chunks", value, object_probe_value, &r, chunk_size = 1) == .Payload_Too_Large && !r.done)
	assert(js.object_delete(&c, bucket, "absent", object_probe_deleted, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	name :: "path/é.世界 >"
	key :: OBJECT_PROBE_WIRE_KEY
	metadata := make(map[string]string)
	defer delete(metadata)
	headers := make(map[string][]string)
	defer delete(headers)
	r = {}
	metadata["\xff"] = "invalid key"
	assert(js.object_put(&c, bucket, name, value, object_probe_value, &r, meta = {metadata = metadata}) == .Invalid_Argument && !r.done)
	delete_key(&metadata, "\xff")
	metadata[key] = "Put\x00🔑"
	headers[key] = {"Put\x00🔑", "second"}
	assert(js.object_put(&c, bucket, name, value, object_probe_value, &r, meta = {headers = headers, metadata = metadata}) == .None)
	value[0] = 0 // The submitted data must be owned by Put before it returns.
	object_probe_wait(&r)
	assert(r.size == u64(len(value)) && r.chunks == 4)
	v := r.revision
	value[0] = 9
	r = {}
	assert(js.object_info(&c, bucket, name, proc(c: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
		assert(err == nil && len(result.info.metadata) == 1 && len(result.info.headers) == 1)
		assert(result.info.metadata[key] == "Put\x00🔑" && slice.equal(result.info.headers[key], []string{"Put\x00🔑", "second"}))
		object_probe_value(c, result, err, data)
	}, &r) == .None)
	object_probe_wait(&r)
	assert(r.revision == v && r.size == u64(len(value)) && r.chunks == 4)
	r = {want = value, check_value = true}
	assert(js.object_get(&c, bucket, name, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.revision == v)
	r = {}
	assert(js.object_put(&c, bucket, "empty", nil, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {check_value = true}
	assert(js.object_get(&c, bucket, "empty", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.size == 0 && r.chunks == 0)

	// Two replacements must not both commit against the same metadata revision.
	a, b: Object_Probe_Result
	assert(js.object_put(&c, bucket, "race", value, object_probe_value, &a) == .None)
	assert(js.object_put(&c, bucket, "race", value, object_probe_value, &b) == .None)
	assert(nbio.run_until(&a.done) == nil && nbio.run_until(&b.done) == nil && a.done && b.done)
	assert((a.err == nil && b.err == js.Object_Store_Error(js.Object_Error.Conflict)) ||
	       (b.err == nil && a.err == js.Object_Store_Error(js.Object_Error.Conflict)))
	r = {want = value, check_value = true}
	assert(js.object_get(&c, bucket, "race", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	for v in ([2]byte{42, 43}) {
		r = {}
		assert(js.object_put(&c, bucket, "replace", {v}, object_probe_value, &r) == .None)
		object_probe_wait(&r)
	}
	r = {want = {43}, check_value = true}
	assert(js.object_get(&c, bucket, "replace", object_probe_value, &r) == .None)
	object_probe_wait(&r)

	// TTL is record expiry, including chunks, matching Go's stream setting.
	done := false
	_, ttl_err := js.stream_create(&c, {name = "OBJ_TTL_OBJ", subjects = {"$O.TTL_OBJ.C.>", "$O.TTL_OBJ.M.>"},
		max_age = time.Hour, discard_new = true, allow_rollup = true, allow_direct = true},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^bool)(data)^ = true
		}, &done)
	assert(ttl_err == .None && nbio.run_until(&done) == nil && done)
	r = {}
	assert(js.object_bucket_open(&c, "TTL_OBJ", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_delete(&c, "TTL_OBJ", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)

	// A broker limit that admits the first chunk but rejects the second must
	// not install a partial object or replace an earlier complete version.
	r = {}
	assert(js.object_bucket_create(&c, {name = "LIMIT_OBJ", storage = .Memory, max_bytes = 10_000}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	limited := r.bucket
	// The chunk fits, but the metadata doesn't. The sequence proves the
	// chunk was stored; zero messages proves it was cleaned up on rejection.
	r = {}
	assert(js.object_put(&c, limited, "metadata-limit", value[:9_800], object_probe_value, &r) == .None)
	assert(nbio.run_until(&r.done) == nil && r.done)
	capacity_error, rejected := r.err.(js.API_Error)
	assert(rejected && capacity_error.err_code == 10077 && capacity_error.description == "maximum bytes exceeded")
	object_probe_empty_stream(&c, "OBJ_LIMIT_OBJ")

	// This stream admits the tiny chunk but rejects the metadata with 10054.
	done = false
	_, size_err := js.stream_create(&c, {name = "OBJ_SIZE_OBJ", subjects = {"$O.SIZE_OBJ.C.>", "$O.SIZE_OBJ.M.>"},
		storage = .Memory, max_msg_size = 256, discard_new = true, allow_rollup = true},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^bool)(data)^ = true
		}, &done)
	assert(size_err == .None && nbio.run_until(&done) == nil && done)
	r = {}
	assert(js.object_bucket_open(&c, "SIZE_OBJ", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	sized := r.bucket
	long_name :: "metadata-size-limit-" + "0123456789012345678901234567890123456789012345678901234567890123456789"
	r = {}
	assert(js.object_put(&c, sized, long_name, {1}, object_probe_value, &r) == .None)
	assert(nbio.run_until(&r.done) == nil && r.done)
	size_error, too_large := r.err.(js.API_Error)
	assert(too_large && size_error.err_code == 10054, fmt.tprintf("expected metadata size rejection, got %v", r.err))
	r = {}
	assert(js.object_info(&c, sized, long_name, object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	object_probe_empty_stream(&c, "OBJ_SIZE_OBJ")
	r = {}
	assert(js.object_bucket_delete(&c, "SIZE_OBJ", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)

	r = {}
	assert(js.object_put(&c, limited, "existing", {1, 2, 3}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	for key in ([2]string{"new", "existing"}) {
		r = {}
		assert(js.object_put(&c, limited, key, value[:14_000], object_probe_value, &r, chunk_size = 7_000) == .None)
		assert(nbio.run_until(&r.done) == nil && r.done)
		api, ok := r.err.(js.API_Error)
		assert(ok && api.err_code == 10077, fmt.tprintf("expected stream byte limit, got %v", r.err))
	}
	r = {}
	assert(js.object_get(&c, limited, "new", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	r = {want = {1, 2, 3}, check_value = true}
	assert(js.object_get(&c, limited, "existing", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_delete(&c, "LIMIT_OBJ", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_open(&c, "LIMIT_OBJ", object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
	r = {}
	assert(js.object_bucket_delete(&c, "LIMIT_OBJ", object_probe_deleted, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)

	r = {}
	assert(js.object_put(&c, bucket, "remove", {255, 0, 13, 10}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_delete(&c, bucket, "remove", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_info(&c, bucket, "remove", object_probe_value, &r, show_deleted = true) == .None)
	object_probe_wait(&r)
	assert(r.deleted && r.size == 0 && r.chunks == 0)
	r = {}
	assert(js.object_get(&c, bucket, "remove", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	object_probe_allocators(&c)
	if mode == "local" {
		object_probe_delete_invalid_metadata(&c, bucket)
		r = {}
		assert(js.object_bucket_delete(&c, "ODIN_OBJ", object_probe_deleted, &r) == .None)
		object_probe_wait(&r)
	}
	fmt.println("PASS: Object Store buckets, chunked and empty objects, metadata, tombstones, CAS and partial-write rejection")
}

object_probe_delete_invalid_metadata :: proc(c: ^nats.Connection, bucket: js.Object_Bucket) {
	Subject :: "$O.ODIN_OBJ.M.aW52YWxpZA==" // invalid
	Prefix :: `{"name":"invalid","bucket":"ODIN_OBJ","nuid":"original",`
	for tail in ([]string{
		`"headers":{"X-Test":["value",]}}`,
		`"headers":{"X-Test":42}}`,
		`"headers":{"X-Test":["first"],"\u0058-Test":["second"]}}`,
		`"metadata":{"":"first","":"second"}}`,
		`"size":"0"}`,
		`"size":18446744073709551616}`,
		`"chunks":4294967296}`,
		`"chunks":-1}`,
		`"deleted":"false"}`,
		`"mtime":0}`,
		`"options":{"max_chunk_size":"0"}}`,
		`"options":{"max_chunk_size":4294967296}}`,
	}) {
		body := transmute([]byte)fmt.tprintf("%s%s", Prefix, tail)
		sequence: u64
		_, err := js.publish(c, Subject, body, proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
			assert(err == nil && ack.sequence > 0)
			(^u64)(data)^ = ack.sequence
		}, &sequence, headers = {{"Nats-Rollup", "sub"}}, expected_stream = "OBJ_ODIN_OBJ")
		assert(err == .None)
		for sequence == 0 { assert(nbio.tick(time.Millisecond) == nil) }

		r: Object_Probe_Result
		assert(js.object_delete(c, bucket, "invalid", object_probe_deleted, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Bad_Object)
		check := struct { done: bool, body: []byte, revision: u64 }{false, body, sequence}
		_, err = js.stream_get_message(c, "OBJ_ODIN_OBJ", proc(_: ^nats.Connection, msg: js.Stored_Message, err: js.Error, data: rawptr) {
			check := (^struct { done: bool, body: []byte, revision: u64 })(data)
			assert(err == nil && msg.revision == check.revision && slice.equal(msg.value, check.body))
			check.done = true
		}, &check, last_by_subject = Subject)
		assert(err == .None && nbio.run_until(&check.done) == nil && check.done)
	}
	fmt.println("PASS: Object Delete rejects invalid metadata without replacing it")
}

Object_Probe_Meta :: struct {
	result: Object_Probe_Result,
	target, source: js.Object_Meta_Write,
	target_revision, source_revision: u64,
}

object_probe_meta_done :: proc(c: ^nats.Connection, r: js.Object_Meta_Result, err: js.Object_Store_Error, data: rawptr) {
	s := (^Object_Probe_Meta)(data)
	s.target, s.source = r.target, r.source
	s.target_revision, s.source_revision = r.target_revision, r.source_revision
	if r.target == .Confirmed { assert(r.info.nuid != "" && r.target_revision > 0) }
	object_probe_deleted(c, err, &s.result)
}

object_probe_meta_interop :: proc(c: ^nats.Connection, bucket: js.Object_Bucket, value: []byte) {
	Source :: "go-source"
	Key :: OBJECT_PROBE_WIRE_KEY
	r: Object_Probe_Result
	assert(js.object_put(c, bucket, "odin-source", value, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	Snapshot :: struct { done, updated: bool, revision, size: u64, chunks: u32, nuid, digest: string }
	read :: proc(c: ^nats.Connection, bucket: js.Object_Bucket, state: ^Snapshot) {
		state.done = false
		assert(js.object_info(c, bucket, Source, proc(_: ^nats.Connection, r: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
			s := (^Snapshot)(data)
			assert(!s.done && err == nil)
			i := r.info
			if s.updated {
				assert(r.revision > s.revision && i.size == s.size && i.chunks == s.chunks && i.nuid == s.nuid && i.digest == s.digest)
				assert(i.description == "" && len(i.metadata) == 1 && i.metadata[Key] == "Update\x00🔑")
				assert(len(i.headers) == 1 && slice.equal(i.headers[Key], []string{"Update\x00🔑", "second"}))
			} else if s.nuid == "" {
				s.nuid, s.digest = strings.clone(i.nuid), strings.clone(i.digest)
				s.revision, s.size, s.chunks = r.revision, i.size, i.chunks
			} else {
				assert(r.revision == s.revision && i.description == "remove me" && i.metadata["old"] == "value")
			}
			s.done = true
		}, state) == .None)
		assert(nbio.run_until(&state.done) == nil && state.done)
	}
	before: Snapshot
	read(c, bucket, &before)
	defer delete(before.nuid)
	defer delete(before.digest)
	bad_header := make(map[string][]string)
	bad_header["X-Bad"] = {"\xff"}
	defer delete(bad_header)
	bad_key := make(map[string]string)
	defer delete(bad_key)
	unreachable_callback :: proc(_: ^nats.Connection, _: js.Object_Meta_Result, _: js.Object_Store_Error, _: rawptr) {
		panic("invalid metadata must fail to start")
	}
	assert(js.object_update_meta(c, bucket, Source, {name = Source, description = "\xff"}, unreachable_callback) == .Invalid_Argument)
	assert(js.object_update_meta(c, bucket, Source, {name = Source, headers = bad_header}, unreachable_callback) == .Invalid_Argument)
	bad_key["\xff"] = "value"
	assert(js.object_update_meta(c, bucket, Source, {name = Source, metadata = bad_key}, unreachable_callback) == .Invalid_Argument)
	delete_key(&bad_header, "X-Bad")
	bad_header["\xff"] = {"value"}
	assert(js.object_update_meta(c, bucket, Source, {name = Source, headers = bad_header}, unreachable_callback) == .Invalid_Argument)
	read(c, bucket, &before)
	metadata := make(map[string]string)
	defer delete(metadata)
	for target, i in ([2]string{Source, "Odin renamed 世界"}) {
		meta: Object_Probe_Meta
		values := [2]string{"Update\x00🔑", "second"}
		headers := make(map[string][]string)
		headers[Key] = values[:]
		metadata[Key] = "Update\x00🔑"
		assert(js.object_update_meta(c, bucket, Source, {name = target, headers = headers, metadata = metadata}, object_probe_meta_done, &meta) == .None)
		headers[Key][0] = "changed after start"
		metadata[Key] = "changed after start"
		delete(headers)
		object_probe_wait(&meta.result)
		assert(meta.target == .Confirmed && meta.target_revision > 0)
		assert(meta.source == (.Not_Sent if i == 0 else js.Object_Meta_Write.Confirmed))
		if i == 0 {
			before.updated = true
			read(c, bucket, &before)
		}
	}
}

object_probe_meta_wire :: proc(endpoint: net.Endpoint) {
	Source :: "$O.META_WIRE.M.b2xk"
	Target :: "$O.META_WIRE.M.bmV3"
	Conflict : string : `{"error":{"code":400,"err_code":10071}}`
	Case :: enum {
		In_Place_Conflict, Occupied, Missing_Source, Deleted_Source, Target_Conflict,
		Tombstone_Target, Source_Conflict, Target_Timeout, Source_Timeout, Sealed, Store_Failed,
		Resource_Limit, Other_503, Expected_Stream_Mismatch,
		Quoted_Seq, Negative_Seq, Overflow_Seq, Wrong_Stream, Duplicate, Stale_Seq, Malformed_Rejection,
		Invalid_Escape, Invalid_Error_Stream, Invalid_Error_Description, Null_Error_Description, Invalid_Domain,
	}
	State :: struct { scenario: Case, reads, writes: int }
	state: State
	peer, c: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	connect(&c, endpoint)
	defer close(&c)
	for subject in ([2]string{"$JS.API.>", "$O.META_WIRE.>"}) {
		_, e := nats.subscribe(&peer, subject, proc(peer: ^nats.Connection, msg: nats.Message, data: rawptr) {
			s := (^State)(data)
			body: string
			buf: [512]byte
			switch msg.subject {
			case "$JS.API.STREAM.INFO.OBJ_META_WIRE":
				body = `{"config":{"name":"OBJ_META_WIRE","subjects":["$O.META_WIRE.C.>","$O.META_WIRE.M.>"],"retention":"limits","discard":"new","max_msgs":-1,"max_msgs_per_subject":-1,"allow_rollup_hdrs":true}}`
			case "$JS.API.STREAM.MSG.GET.OBJ_META_WIRE":
				s.reads += 1
				req: struct { last_by_subj: string }
				assert(json.unmarshal(msg.data, &req) == nil)
				assert(req.last_by_subj == (Source if s.reads == 1 else Target) && s.reads <= 2)
				if s.reads == 1 && s.scenario == .Missing_Source || s.reads == 2 && s.scenario != .Tombstone_Target && s.scenario != .Occupied {
					body = `{"error":{"code":404,"err_code":10037}}`
				} else {
					info := js.Object_Info{name = "old" if s.reads == 1 else "new", bucket = "META_WIRE", nuid = "original",
						deleted = s.scenario == .Deleted_Source || s.scenario == .Tombstone_Target && s.reads == 2}
					wire, je := json.marshal(info)
					assert(je == nil)
					defer delete(wire)
					encoded_buf: [384]byte
					encoded, ee := base64.encode_into_buf(encoded_buf[:], wire)
					assert(ee == nil)
					reply, re := json.marshal(struct { message: struct { subject, time, data: string, seq: u64 } }{
						{req.last_by_subj, "2026-01-01T00:00:00Z", string(encoded), 7 if s.reads == 1 else 9}})
					assert(re == nil && len(reply) <= len(buf))
					body = string(buf[:copy(buf[:], reply)])
					delete(reply)
				}
			case Source, Target:
				s.writes += 1
				in_place := s.scenario == .In_Place_Conflict
				cleanup := s.writes == 2
				assert(s.writes <= 2 && msg.subject == (Source if cleanup || in_place else Target))
				assert(s.reads == (1 if in_place else 2))
				expected := "7" if cleanup || in_place else "9" if s.scenario == .Tombstone_Target else "0"
				sequence, _ := nats.header_value(msg, "Nats-Expected-Last-Subject-Sequence")
				rollup, _ := nats.header_value(msg, "Nats-Rollup")
				stream, _ := nats.header_value(msg, "Nats-Expected-Stream")
				assert(sequence == expected && rollup == "sub" && stream == "OBJ_META_WIRE")
				info: js.Object_Info
				assert(json.unmarshal(msg.data, &info) == nil)
				assert(info.deleted == cleanup && info.name == ("old" if cleanup || in_place else "new"))
				assert((info.nuid != "original" && info.nuid != "") if cleanup else info.nuid == "original")
				if s.scenario == .Target_Timeout || cleanup && s.scenario == .Source_Timeout { return }
				#partial switch s.scenario {
				case .Sealed: body = `{"stream":"OBJ_META_WIRE","seq":0,"error":{"code":400,"err_code":10109}}`
				case .Store_Failed: body = `{"stream":"OBJ_META_WIRE","seq":0,"error":{"code":503,"err_code":10077}}`
				case .Resource_Limit: body = `{"stream":"OBJ_META_WIRE","seq":0,"error":{"code":503,"err_code":10023}}`
				case .Other_503: body = `{"error":{"code":503,"err_code":10008}}`
				case .Expected_Stream_Mismatch: body = `{"stream":"OBJ_OTHER","seq":0,"error":{"code":400,"err_code":10060}}`
				case .Quoted_Seq: body = `{"stream":"OBJ_META_WIRE","seq":"11"}`
				case .Negative_Seq: body = `{"stream":"OBJ_META_WIRE","seq":-1}`
				case .Overflow_Seq: body = `{"stream":"OBJ_META_WIRE","seq":18446744073709551627}`
				case .Wrong_Stream: body = `{"stream":"OBJ_OTHER","seq":11}`
				case .Duplicate: body = `{"stream":"OBJ_META_WIRE","seq":11,"duplicate":true}`
				case .Stale_Seq: body = `{"stream":"OBJ_META_WIRE","seq":7}`
				case .Malformed_Rejection: body = `{"error":{"code":400,"err_code":"10109"}}`
				case .Invalid_Escape: body = `{"stream":"OBJ_META_WIRE","seq":11,"domain":"bad\'escape"}`
				case .Invalid_Error_Stream: body = `{"stream":false,"seq":0,"error":{"code":400,"err_code":10109}}`
				case .Invalid_Error_Description: body = `{"error":{"code":400,"err_code":10109,"description":42}}`
				case .Null_Error_Description: body = `{"error":{"code":400,"err_code":10109,"description":null}}`
				case .Invalid_Domain: body = `{"stream":"OBJ_META_WIRE","seq":11,"domain":false}`
				case:
					if in_place || s.scenario == .Target_Conflict || cleanup && s.scenario == .Source_Conflict { body = Conflict }
					else { body = `{"stream":"OBJ_META_WIRE","seq":12}` if cleanup else `{"stream":"OBJ_META_WIRE","seq":11}` }
				}
			case: panic("unexpected metadata-only operation")
			}
			assert(nats.publish(peer, msg.reply, transmute([]byte)body) == .None)
		}, &state)
		assert(e == .None)
	}
	flush(&peer)
	opened: Object_Probe_Result
	assert(js.object_bucket_open(&c, "META_WIRE", object_probe_bucket, &opened) == .None)
	object_probe_wait(&opened)
	for scenario in Case {
		state = {scenario = scenario}
		r: Object_Probe_Meta
		assert(js.object_update_meta(&c, opened.bucket, "old", {name = "old" if scenario == .In_Place_Conflict else "new"},
			object_probe_meta_done, &r, 400 * time.Millisecond) == .None)
		switch scenario {
		case .In_Place_Conflict, .Target_Conflict:
			object_probe_wait(&r.result, js.Object_Error.Conflict)
			assert(r.target == .Rejected && r.source == .Not_Sent && state.writes == 1)
		case .Occupied, .Missing_Source, .Deleted_Source:
			object_probe_wait(&r.result, js.Object_Error.Name_Exists if scenario == .Occupied else js.Object_Error.Not_Found)
			assert(r.target == .Not_Sent && r.source == .Not_Sent && state.writes == 0)
		case .Tombstone_Target:
			object_probe_wait(&r.result)
			assert(r.target == .Confirmed && r.source == .Confirmed && r.target_revision == 11 && r.source_revision == 12)
		case .Source_Conflict, .Source_Timeout:
			expected: js.Object_Store_Error = js.Object_Error.Conflict
			if scenario == .Source_Timeout { expected = nats.Error.Timeout }
			object_probe_wait(&r.result, expected)
			assert(r.target == .Confirmed && r.target_revision == 11 && r.source_revision == 0 && state.writes == 2)
			assert(r.source == (.Rejected if scenario == .Source_Conflict else js.Object_Meta_Write.Unconfirmed))
		case .Target_Timeout:
			object_probe_wait(&r.result, nats.Error.Timeout)
			assert(r.target == .Unconfirmed && r.source == .Not_Sent && r.target_revision == 0 && state.writes == 1)
		case .Sealed, .Store_Failed, .Resource_Limit, .Other_503, .Expected_Stream_Mismatch:
			expected := js.API_Error{400, 10109, ""}
			#partial switch scenario {
			case .Store_Failed: expected = {503, 10077, ""}
			case .Resource_Limit: expected = {503, 10023, ""}
			case .Other_503: expected = {503, 10008, ""}
			case .Expected_Stream_Mismatch: expected = {400, 10060, ""}
			}
			object_probe_wait(&r.result, expected)
			assert(r.target == (.Unconfirmed if scenario == .Other_503 else js.Object_Meta_Write.Rejected))
			assert(r.source == .Not_Sent && r.target_revision == 0 && state.writes == 1)
		case .Quoted_Seq, .Negative_Seq, .Overflow_Seq, .Wrong_Stream, .Duplicate, .Stale_Seq, .Malformed_Rejection,
		     .Invalid_Escape, .Invalid_Error_Stream, .Invalid_Error_Description, .Null_Error_Description, .Invalid_Domain:
			object_probe_wait(&r.result, js.Client_Error.Invalid_Response)
			assert(r.target == .Unconfirmed && r.source == .Not_Sent && r.target_revision == 0 && state.writes == 1)
		}
		writes := state.writes
		flush(&c)
		flush(&peer)
		assert(state.writes == writes)
	}
	fmt.println("PASS: Object metadata CAS, target occupancy and separate rename acknowledgement outcomes")
}

object_probe_seal :: proc(c: ^nats.Connection, value: []byte) {
	config := js.Object_Bucket_Config{name = "ODIN_SEAL", description = "Odin sealed", max_bytes = 2_000_000}
	metadata := make(map[string]string)
	defer delete(metadata)
	metadata["owner"] = "Odin"
	config.metadata = metadata
	r: Object_Probe_Result
	assert(js.object_bucket_create(c, config, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	old := r.bucket
	r = {}
	assert(js.object_put(c, old, "item", value, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	sequence := r.revision
	watch: Object_Scan_Probe
	err: nats.Error
	watch.id, err = js.object_watch(c, old, object_scan_entry, object_scan_snapshot, object_scan_done, &watch)
	assert(err == .None && nbio.run_until(&watch.snapshot) == nil && watch.snapshot && watch.entries == 1)
	for _ in 0..<2 {
		r = {}
		assert(js.object_bucket_seal(c, config.name, object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
	}
	assert(!watch.done && watch.entries == 1 && js.object_scan_stop(c, watch.id) == .None)
	assert(nbio.run_until(&watch.done) == nil && watch.done && watch.err == js.Object_Store_Error(nats.Error.Cancelled))
	sealed :: js.API_Error{400, 10109, "invalid operation on sealed stream"}
	for bytes in ([2][]byte{nil, {1}}) {
		r = {}
		assert(js.object_put(c, old, "item", bytes, object_probe_value, &r) == .None)
		object_probe_wait(&r, sealed)
	}
	r = {}
	assert(js.object_delete(c, old, "item", object_probe_deleted, &r) == .None)
	object_probe_wait(&r, sealed)
	for name in ([2]string{"item", "renamed"}) {
		m: Object_Probe_Meta
		assert(js.object_update_meta(c, old, "item", {name = name}, object_probe_meta_done, &m) == .None)
		object_probe_wait(&m.result, sealed)
		assert(m.target == .Rejected && m.source == .Not_Sent)
	}
	r = {}
	assert(js.object_info(c, old, "renamed", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	for update in ([2]proc(^nats.Connection, js.Object_Bucket_Config, js.Object_Bucket_Handler, rawptr, time.Duration, js.Route) -> nats.Error{js.object_bucket_update, js.object_bucket_create_or_update}) {
		r = {}
		assert(update(c, {name = config.name, description = "must not change"}, object_probe_bucket, &r, js.DEFAULT_TIMEOUT, {}) == .None)
		object_probe_wait(&r, js.Object_Error.Bad_Bucket)
	}
	for name in ([2]string{"GO_SEAL", "ODIN_SEAL"}) {
		r = {}
		assert(js.object_bucket_status(c, name, proc(c: ^nats.Connection, s: js.Object_Bucket_Status, e: js.Object_Store_Error, data: rawptr) {
			assert(e == nil && s.sealed)
			if s.name == "ODIN_SEAL" { assert(s.description == "Odin sealed" && s.max_bytes == 2_000_000 && s.metadata["owner"] == "Odin") }
			object_probe_deleted(c, e, data)
		}, &r) == .None)
		object_probe_wait(&r)
		r = {}
		assert(js.object_bucket_open(c, name, object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		b := r.bucket
		r = {want = value, check_value = true, want_description = "Go sealed" if name == "GO_SEAL" else ""}
		assert(js.object_get(c, b, "item", object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.chunks == 4 && (name == "GO_SEAL" || r.revision == sequence))
		list: Object_Scan_Probe
		_, err = js.object_list(c, b, object_scan_entry, object_scan_done, &list)
		assert(err == .None && nbio.run_until(&list.done) == nil && list.done && list.err == nil && list.entries == 1)
		watch = {}
		watch.id, err = js.object_watch(c, b, object_scan_entry, object_scan_snapshot, object_scan_done, &watch)
		assert(err == .None && nbio.run_until(&watch.snapshot) == nil && watch.snapshot && !watch.done && watch.entries == 1)
		assert(js.object_scan_stop(c, watch.id) == .None && nbio.run_until(&watch.done) == nil && watch.done)
		assert(watch.err == js.Object_Store_Error(nats.Error.Cancelled))
	}
	for detailed in ([2]bool{false, true}) {
		Scan :: struct { done: bool, found: int }
		s: Scan
		done :: proc(_: ^nats.Connection, e: js.Object_Store_Error, data: rawptr) {
			assert(e == nil && !(^Scan)(data).done)
			(^Scan)(data).done = true
		}
		if detailed {
			assert(js.object_bucket_list(c, proc(_: ^nats.Connection, s: js.Object_Bucket_Status, data: rawptr) {
				if s.name == "GO_SEAL" || s.name == "ODIN_SEAL" { assert(s.sealed); (^Scan)(data).found += 1 }
			}, done, &s) == .None)
		} else {
			assert(js.object_bucket_list_names(c, proc(_: ^nats.Connection, name: string, data: rawptr) {
				if name == "GO_SEAL" || name == "ODIN_SEAL" { (^Scan)(data).found += 1 }
			}, done, &s) == .None)
		}
		assert(nbio.run_until(&s.done) == nil && s.done && s.found == 2)
	}
	r = {}
	assert(js.object_bucket_delete(c, "GO_SEAL", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_open(c, "GO_SEAL", object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
	fmt.println("PASS: Go/Odin seal interoperability, watch lifecycle and broker write rejection")
}

object_probe_seal_wire :: proc(endpoint: net.Endpoint) {
	Info :: `{"type":"io.nats.jetstream.api.v1.stream_info_response",`
	Update :: `{"type":"io.nats.jetstream.api.v1.stream_update_response",`
	Identity :: `"config":{"name":"OBJ_SEAL_WIRE","subjects":["$O.SEAL_WIRE.C.>","$O.SEAL_WIRE.M.>"],`
	Common :: `"retention":"limits","discard":"new","max_msgs":-1,"max_msgs_per_subject":-1,"max_age":0,"num_replicas":1,"storage":"file","compression":"none","consumer_limits":{},"allow_direct":true,"mirror_direct":false,"allow_msg_ttl":false,"future_field":{"limit":9007199254740993},`
	Limits :: `"max_bytes":1000,"max_msg_size":512,"max_consumers":-2,`
	Config :: Identity + Common + Limits
	Legacy_Config :: Identity + Common + `"max_bytes":1000,"max_msg_size":-2,"max_consumers":-2,`
	Writable :: `"sealed":false,"deny_delete":false,"deny_purge":false,"allow_rollup_hdrs":true},"state":{"bytes":23}}`
	Sealed :: `"sealed":true,"deny_delete":true,"deny_purge":true,"allow_rollup_hdrs":false},"state":{"bytes":23}}`
	Case :: enum { Success, Legacy, Already, Sealed_Update, Sealed_Upsert, Missing, Missing_Max_Bytes, Zero_Max_Bytes, Missing_Max_Msg_Size, Zero_Max_Msg_Size, Overflow_Max_Msg_Size, Underflow_Max_Msg_Size, Zero_Max_Consumers, Overflow_Max_Consumers, Alias, Unicode_Alias, Bad_Bool, Wrong_Type, Unsealed_Reply, Wrong_Name, Bad_Flags, Mixed, Info_Timeout, Shared_Timeout, Disconnect }
	State :: struct { scenario: Case, infos, updates: int, info_seen, update_seen: bool, inbox: [128]byte, length: int }
	peer, c: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	connect(&c, endpoint)
	defer close(&c)
	s: State
	_, err := nats.subscribe(&peer, "$JS.API.STREAM.*.OBJ_SEAL_WIRE", proc(peer: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		body: string
		switch msg.subject {
		case "$JS.API.STREAM.INFO.OBJ_SEAL_WIRE":
			s.infos += 1
			s.info_seen = true
			assert(s.infos == 1)
			#partial switch s.scenario {
			case .Legacy: body = Info + Legacy_Config + Writable
			case .Already, .Sealed_Update, .Sealed_Upsert: body = Info + Config + Sealed
			case .Missing: body = Info + `"error":{"code":404,"err_code":10059}}`
			case .Missing_Max_Bytes: body = Info + Identity + Common + `"max_msg_size":512,"max_consumers":-2,` + Writable
			case .Zero_Max_Bytes: body = Info + Identity + Common + `"max_bytes":0,"max_msg_size":512,"max_consumers":-2,` + Writable
			case .Missing_Max_Msg_Size: body = Info + Identity + Common + `"max_bytes":1000,"max_consumers":-2,` + Writable
			case .Zero_Max_Msg_Size: body = Info + Identity + Common + `"max_bytes":1000,"max_msg_size":0,"max_consumers":-2,` + Writable
			case .Overflow_Max_Msg_Size: body = Info + Identity + Common + `"max_bytes":1000,"max_msg_size":2147483648,"max_consumers":-2,` + Writable
			case .Underflow_Max_Msg_Size: body = Info + Identity + Common + `"max_bytes":1000,"max_msg_size":-2147483649,"max_consumers":-2,` + Writable
			case .Zero_Max_Consumers: body = Info + Identity + Common + `"max_bytes":1000,"max_msg_size":512,"max_consumers":0,` + Writable
			case .Overflow_Max_Consumers: body = Info + Identity + Common + `"max_bytes":1000,"max_msg_size":512,"max_consumers":-9223372036854775809,` + Writable
			case .Alias: body = Info + Config + `"Sealed":false,` + Writable
			case .Unicode_Alias: body = Info + Config + `"ſealed":false,` + Writable
			case .Bad_Bool: body = Info + Config + `"no_ack":null,` + Writable
			case .Wrong_Type: body = Update + Config + Writable
			case .Info_Timeout, .Shared_Timeout:
				s.length = copy(s.inbox[:], msg.reply)
				return
			case: body = Info + Config + Writable
			}
		case "$JS.API.STREAM.UPDATE.OBJ_SEAL_WIRE":
			s.updates += 1
			s.update_seen = true
			assert(s.updates == 1 && s.infos == 1)
			patch: struct { name: string, sealed, allow_rollup_hdrs: bool, max_bytes, max_msg_size, max_consumers: i64, future_field: struct { limit: u64 } }
			assert(json.unmarshal(msg.data, &patch) == nil && patch.name == "OBJ_SEAL_WIRE" && patch.sealed && patch.allow_rollup_hdrs)
			expected_size: i64 = -2 if s.scenario == .Legacy else 512
			assert(patch.max_bytes == 1000 && patch.max_msg_size == expected_size && patch.max_consumers == -2 && patch.future_field.limit == 9007199254740993)
			if s.scenario == .Legacy {
				wire, err := json.parse(msg.data, .JSON, parse_integers = true)
				assert(err == nil)
				defer json.destroy_value(wire)
				size, integer := wire.(json.Object)["max_msg_size"].(json.Integer)
				assert(integer && size == -2)
			}
			#partial switch s.scenario {
			case .Success: body = Update + Config + Sealed
			case .Legacy: body = Update + Legacy_Config + Sealed
			case .Unsealed_Reply: body = Update + Config + Writable
			case .Wrong_Name: body = Update + `"config":{"name":"OBJ_OTHER","subjects":["$O.OTHER.C.>","$O.OTHER.M.>"],` + Common + Limits + Sealed
			case .Bad_Flags: body = Update + Config + `"sealed":true,"deny_delete":true,"deny_purge":true,"allow_rollup_hdrs":null},"state":{"bytes":23}}`
			case .Mixed: body = Update + `"error":{"code":400,"err_code":10109},` + Config + Sealed
			case .Shared_Timeout, .Disconnect:
				s.length = copy(s.inbox[:], msg.reply)
				return
			case: panic("unexpected Seal UPDATE")
			}
		case: panic("Seal must not CREATE")
		}
		assert(nats.publish(peer, msg.reply, transmute([]byte)body) == .None)
	}, &s)
	assert(err == .None)
	flush(&peer)
	for scenario in Case {
		s = {scenario = scenario}
		r: Object_Probe_Result
		started := time.tick_now()
		budget := 800 * time.Millisecond if scenario == .Shared_Timeout else 400 * time.Millisecond
		if scenario == .Success {
			// The first request must not leave its inbox or pending state in the caller's allocator.
			track: mem.Tracking_Allocator
			mem.tracking_allocator_init(&track, context.allocator)
			{
				context.allocator = mem.tracking_allocator(&track)
				assert(js.object_bucket_seal(&c, "SEAL_WIRE", object_probe_bucket, &r, budget) == .None)
			}
			assert(len(track.allocation_map) == 0)
			mem.tracking_allocator_destroy(&track)
		} else if scenario == .Sealed_Update {
			assert(js.object_bucket_update(&c, {name = "SEAL_WIRE"}, object_probe_bucket, &r, budget) == .None)
		} else if scenario == .Sealed_Upsert {
			assert(js.object_bucket_create_or_update(&c, {name = "SEAL_WIRE"}, object_probe_bucket, &r, budget) == .None)
		} else {
			assert(js.object_bucket_seal(&c, "SEAL_WIRE", object_probe_bucket, &r, budget) == .None)
		}
		if scenario == .Shared_Timeout {
			assert(nbio.run_until(&s.info_seen) == nil && s.info_seen)
			for time.tick_since(started) < 500 * time.Millisecond { assert(nbio.tick(5 * time.Millisecond) == nil && !r.done) }
			assert(nats.publish(&peer, string(s.inbox[:s.length]), transmute([]byte)string(Info + Config + Writable)) == .None)
			assert(nbio.run_until(&s.update_seen) == nil && s.update_seen && !r.done)
		}
		if scenario == .Disconnect {
			assert(nbio.run_until(&s.update_seen) == nil && s.update_seen && !r.done)
			close(&c)
		}
		switch scenario {
		case .Success, .Legacy, .Already: object_probe_wait(&r)
		case .Missing: object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
		case .Missing_Max_Bytes, .Zero_Max_Bytes, .Missing_Max_Msg_Size, .Zero_Max_Msg_Size, .Overflow_Max_Msg_Size, .Underflow_Max_Msg_Size,
		     .Zero_Max_Consumers, .Overflow_Max_Consumers, .Alias, .Unicode_Alias, .Bad_Bool, .Wrong_Type, .Unsealed_Reply, .Mixed, .Bad_Flags:
			object_probe_wait(&r, js.Client_Error.Invalid_Response)
		case .Wrong_Name, .Sealed_Update, .Sealed_Upsert: object_probe_wait(&r, js.Object_Error.Bad_Bucket)
		case .Info_Timeout, .Shared_Timeout: object_probe_wait(&r, nats.Error.Timeout)
		case .Disconnect: object_probe_wait(&r, nats.Error.Disconnected)
		}
		if scenario == .Shared_Timeout {
			assert(time.tick_since(started) < budget + 250 * time.Millisecond, "Seal UPDATE reset the deadline")
		}
		if scenario == .Info_Timeout || scenario == .Shared_Timeout || scenario == .Disconnect {
			body := Info + Config + Writable if scenario == .Info_Timeout else Update + Config + Sealed
			assert(nats.publish(&peer, string(s.inbox[:s.length]), transmute([]byte)body) == .None)
		}
		flush(&peer)
		if scenario != .Disconnect { flush(&c); flush(&peer) }
		mutates := scenario == .Success || scenario == .Legacy || scenario == .Unsealed_Reply || scenario == .Wrong_Name || scenario == .Bad_Flags ||
			scenario == .Mixed || scenario == .Shared_Timeout || scenario == .Disconnect
		assert(s.infos == 1 && s.updates == int(mutates))
	}
	fmt.println("PASS: Seal wire preflight, confirmation, shared deadline and late-reply handling")
}

object_probe_management :: proc(c: ^nats.Connection) {
	Bad :: "OBJ_BAD_MGMT"
	Missing :: "NEW_MGMT"
	r: Object_Probe_Result
	assert(js.object_bucket_update(c, {name = Missing}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
	r = {}
	assert(js.object_bucket_create_or_update(c, {name = Missing, storage = .Memory, max_bytes = 70123}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_update(c, {name = Missing}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, nats.Error.Invalid_Argument)
	bad: JS_Result
	_, err := js.stream_create(c, {name = Bad, subjects = {"$O.BAD_MGMT.C.>"}},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) { js_result(data, err) }, &bad)
	assert(err == .None)
	js_wait(&bad)
	r = {}
	assert(js.object_bucket_create_or_update(c, {name = "BAD_MGMT"}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Bad_Bucket)
	r = {}
	assert(js.object_bucket_update(c, {name = "GO_OBJ", max_bytes = 1}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r, nats.Error.Invalid_Argument)
	r = {}
	assert(js.object_bucket_update(c, {name = "GO_OBJ", description = "Updated by Odin"}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_create_or_update(c, {name = Missing, storage = .Memory, description = "Updated existing bucket"}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_bucket_status(c, "GO_OBJ", proc(_: ^nats.Connection, s: js.Object_Bucket_Status, err: js.Object_Store_Error, data: rawptr) {
		assert(err == nil && s.name == "GO_OBJ" && s.description == "Updated by Odin" && s.bytes > 0 && s.max_bytes == 8_000_123 &&
			s.storage == .File && s.num_replicas == 1 && s.compressed && s.metadata["fixture"] == "Go", fmt.tprintf("Go bucket status: %v / %v", s, err))
		object_probe_deleted(nil, err, data)
	}, &r) == .None)
	object_probe_wait(&r)
	Listing :: struct { result: Object_Probe_Result, go, fresh: int }
	finish := proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
		object_probe_deleted(c, err, &(^Listing)(data).result)
	}
	listed: Listing
	assert(js.object_bucket_list_names(c, proc(_: ^nats.Connection, name: string, data: rawptr) {
		l := (^Listing)(data)
		assert(name != "BAD_MGMT")
		if name == "GO_OBJ" { l.go += 1 }
		if name == Missing { l.fresh += 1 }
	}, finish, &listed) == .None)
	object_probe_wait(&listed.result)
	assert(listed.go == 1 && listed.fresh == 1)
	listed = {}
	assert(js.object_bucket_list(c, proc(_: ^nats.Connection, status: js.Object_Bucket_Status, data: rawptr) {
		l := (^Listing)(data)
		assert(status.name != "BAD_MGMT")
		if status.name == "GO_OBJ" { assert(status.metadata["fixture"] == "Go"); l.go += 1 }
		if status.name == Missing {
			assert(status.description == "Updated existing bucket" && status.max_bytes == 70123 && status.storage == .Memory && status.bytes == 0)
			l.fresh += 1
		}
	}, finish, &listed) == .None)
	object_probe_wait(&listed.result)
	assert(listed.go == 1 && listed.fresh == 1)
	fmt.println("PASS: Object Store bucket status, name/status listing, update and upsert on Go and Odin buckets")
}

object_probe_bucket_pages :: proc(endpoint: net.Endpoint) {
	First_Page : string : `{"total":2,"offset":0,"limit":1,"streams":["OBJ_SKIP"]}`
	Skip_Info : string : `{"config":{"name":"OBJ_SKIP"}}`
	Budget :: 1200 * time.Millisecond
	State :: struct {
		result: Object_Probe_Result,
		pages, infos, names, scenario: int,
		page_reply, info_reply: [128]byte,
		page_reply_len, info_reply_len: int,
	}
	peer, c: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	connect(&c, endpoint)
	defer close(&c)
	s: State
	_, err := nats.subscribe(&peer, "$JS.API.STREAM.NAMES", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		request: struct { offset: int, subject: string }
		decode_err := json.unmarshal(msg.data, &request)
		assert(decode_err == nil && request.subject == "$O.*.C.>" && request.offset == s.pages && s.pages < 2,
			fmt.tprintf("bucket list request %q, decoded offset %d, expected %d, error %v", string(msg.data), request.offset, s.pages, decode_err))
		s.pages += 1
		if s.scenario == 6 || s.scenario == 7 {
			if s.pages == 1 {
				assert(len(msg.reply) > 0 && len(msg.reply) <= len(s.page_reply))
				s.page_reply_len = copy(s.page_reply[:], msg.reply)
			} else { assert(s.scenario == 7 && s.infos == 1) }
			return
		}
		body := First_Page
		if s.scenario == 4 { body = `{"total":0,"offset":0,"limit":1024}` }
		if s.scenario == 5 { body = `{"total":3,"offset":0,"limit":2,"streams":["OBJ_SKIP"]}` }
		if s.scenario == 8 { body = `{"offset":0,"limit":1,"streams":[]}` }
		if s.scenario == 9 { body = `{"total":1,"offset":null,"limit":1,"streams":["OBJ_SKIP"]}` }
		if s.scenario == 10 { body = `{"total":1,"offset":0,"limit":0,"streams":[]}` }
		if s.scenario == 11 { body = `{"total":"2","offset":0,"limit":1,"streams":["OBJ_SKIP"]}` }
		if s.scenario == 12 { body = `{"total":1,"offset":0,"limit":18446744073709551617,"streams":["OBJ_SKIP"]}` }
		if s.pages == 2 {
			switch s.scenario {
			case 0: body = `{"total":2,"offset":1,"limit":1,"streams":["OBJ_KEEP"]}`
			case 1: body = `{"total":2,"offset":1,"limit":1,"streams":[]}`
			case 2: body = `{"total":2,"offset":1,"limit":1,"streams":["OBJ_KEEP"],"missing":["OBJ_OTHER"]}`
			case 3: body = `{"total":2,"offset":1,"limit":1,"streams":["OBJ_KEEP"],"offline":{"OBJ_OTHER":"offline"}}`
			}
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	}, &s)
	assert(err == .None)
	_, err = nats.subscribe(&peer, "$JS.API.STREAM.INFO.*", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.infos += 1
		assert(s.infos == s.pages)
		body := Skip_Info
		if s.infos == 2 {
			assert(s.scenario == 0 && strings.has_suffix(msg.subject, ".OBJ_KEEP"))
			body = `{"config":{"name":"OBJ_KEEP","subjects":["$O.KEEP.C.>","$O.KEEP.M.>"],"retention":"limits","discard":"new","max_msgs":-1,"max_msgs_per_subject":-1,"max_bytes":-1,"storage":"file","num_replicas":1,"allow_rollup_hdrs":true},"state":{"bytes":0}}`
		} else {
			assert(strings.has_suffix(msg.subject, ".OBJ_SKIP"))
			if s.scenario == 6 || s.scenario == 7 {
				assert(len(msg.reply) > 0 && len(msg.reply) <= len(s.info_reply))
				s.info_reply_len = copy(s.info_reply[:], msg.reply)
				return
			}
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	}, &s)
	assert(err == .None)
	flush(&peer)
	for scenario in 0..=12 {
		s = {scenario = scenario}
		started := time.tick_now()
		assert(js.object_bucket_list_names(&c, proc(_: ^nats.Connection, name: string, data: rawptr) {
			assert(name == "KEEP")
			(^State)(data).names += 1
		}, proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
			object_probe_deleted(c, err, &(^State)(data).result)
		}, &s, Budget) == .None)
		if scenario == 6 || scenario == 7 {
			// Withhold INFO in one run; release it but withhold the next NAMES
			// in the other. A reset at either transition must fail on its own.
			for time.tick_since(started) < 450 * time.Millisecond { assert(nbio.tick(5 * time.Millisecond) == nil) }
			assert(s.pages == 1 && s.infos == 0 && !s.result.done)
			assert(nats.publish(&peer, string(s.page_reply[:s.page_reply_len]), transmute([]byte)First_Page) == .None)
			if scenario == 7 {
				for time.tick_since(started) < 850 * time.Millisecond { assert(nbio.tick(5 * time.Millisecond) == nil) }
				assert(s.pages == 1 && s.infos == 1 && !s.result.done)
				assert(nats.publish(&peer, string(s.info_reply[:s.info_reply_len]), transmute([]byte)Skip_Info) == .None)
			}
			object_probe_wait(&s.result, nats.Error.Timeout)
			assert(time.tick_since(started) < Budget + 225 * time.Millisecond, "listing reset the original deadline")
			assert(s.pages == (2 if scenario == 7 else 1) && s.infos == 1 && s.names == 0)
		} else if scenario >= 5 {
			object_probe_wait(&s.result, js.Client_Error.Invalid_Response)
			flush(&c)
			flush(&peer)
			assert(s.pages == 1 && s.infos == 0 && s.names == 0)
		} else if scenario == 4 {
			object_probe_wait(&s.result)
			assert(s.pages == 1 && s.infos == 0 && s.names == 0)
		} else {
			object_probe_wait(&s.result, nil if scenario == 0 else js.Object_Store_Error(js.Client_Error.Invalid_Response))
			assert(s.pages == 2 && s.infos == (2 if scenario == 0 else 1) && s.names == (1 if scenario == 0 else 0))
		}
	}
	fmt.println("PASS: Object bucket listing skips foreign buckets, rejects incomplete pages and shares one NAMES/INFO deadline")
}

object_probe_bucket_upsert_wire :: proc(endpoint: net.Endpoint) {
	Missing :: `{"error":{"code":404,"err_code":10059,"description":"stream not found"}}`
	Denied :: `{"error":{"code":503,"err_code":10008,"description":"no responders available for request"}}`
	Info_Prefix :: `{"config":{"name":"OBJ_WIRE_MGMT","subjects":["$O.WIRE_MGMT.C.>","$O.WIRE_MGMT.M.>"],"retention":"limits","discard":"new","max_msgs":-1,"max_msgs_per_subject":-1,"max_bytes":-1,"storage":"file","allow_rollup_hdrs":true,`
	Scenario :: enum {
		Silent, Malformed, Missing_Code, Wrong_Code, Float_Code, Trailing_Data, Nested_Trailing_Comma,
		Invalid_Whitespace, Quoted_Bytes, Negative_Bytes, Overflow_Bytes, Fractional_Replicas, Other_Error, Other_404,
		Create_Conflict, Create_Deadline, Update_Deadline,
	}
	State :: struct {
		result: Object_Probe_Result,
		scenario: Scenario,
		infos, creates, updates: int,
		info_seen, info_released: bool,
		reply: [128]byte,
		reply_len: int,
	}
	peer, c: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	connect(&c, endpoint)
	defer close(&c)
	s: State
	_, err := nats.subscribe(&peer, "$JS.API.STREAM.*.OBJ_WIRE_MGMT", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		body: string
		switch msg.subject {
		case "$JS.API.STREAM.INFO.OBJ_WIRE_MGMT":
			s.infos += 1
			assert(s.infos == 1 && len(msg.reply) > 0 && len(msg.reply) <= len(s.reply))
			s.reply_len = copy(s.reply[:], msg.reply)
			s.info_seen = true
			switch s.scenario {
			case .Silent, .Create_Deadline, .Update_Deadline: return
			case .Malformed: body = `{"config":`
			case .Missing_Code: body = `{"error":{"err_code":10059}}`
			case .Wrong_Code: body = `{"error":{"code":503,"err_code":10059}}`
			case .Float_Code: body = `{"error":{"code":404.0,"err_code":10059}}`
			case .Trailing_Data: body = Missing + ` {}`
			case .Nested_Trailing_Comma: body = `{"details":{"items":[true,]},"error":{"code":404,"err_code":10059}}`
			case .Invalid_Whitespace: body = "{\v" + `"error":{"code":404,"err_code":10059}}`
			case .Quoted_Bytes: body = Info_Prefix + `"num_replicas":1},"state":{"bytes":"0"}}`
			case .Negative_Bytes: body = Info_Prefix + `"num_replicas":1},"state":{"bytes":-1}}`
			case .Overflow_Bytes: body = Info_Prefix + `"num_replicas":1},"state":{"bytes":18446744073709551616}}`
			case .Fractional_Replicas: body = Info_Prefix + `"num_replicas":1.0},"state":{"bytes":0}}`
			case .Other_Error: body = Denied
			case .Other_404: body = `{"error":{"code":404,"err_code":10037,"description":"no message found"}}`
			case .Create_Conflict: body = Missing
			}
			s.info_released = true
		case "$JS.API.STREAM.CREATE.OBJ_WIRE_MGMT":
			s.creates += 1
			assert(s.info_released && s.creates == 1 && (s.scenario == .Create_Conflict || s.scenario == .Create_Deadline))
			if s.scenario == .Create_Deadline { return }
			body = `{"error":{"code":400,"err_code":10058,"description":"stream name already in use"}}`
		case "$JS.API.STREAM.UPDATE.OBJ_WIRE_MGMT":
			s.updates += 1
			assert(s.info_released && s.updates == 1 && s.scenario == .Update_Deadline)
			return
		case: panic("unexpected Object Store upsert request")
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	}, &s)
	assert(err == .None)
	flush(&peer)
	for scenario in Scenario {
		s = {scenario = scenario}
		two_phase := scenario == .Create_Deadline || scenario == .Update_Deadline
		budget := 800 * time.Millisecond if two_phase else 250 * time.Millisecond
		started := time.tick_now()
		assert(js.object_bucket_create_or_update(&c, {name = "WIRE_MGMT"}, proc(c: ^nats.Connection, bucket: js.Object_Bucket, err: js.Object_Store_Error, data: rawptr) {
			s := (^State)(data)
			result := err
			if s.scenario == .Other_Error || s.scenario == .Other_404 {
				api, ok := err.(js.API_Error)
				assert(ok)
				if s.scenario == .Other_404 { assert(api.description == "no message found") }
				api.description = "" // Borrowed from the INFO response.
				result = api
			}
			object_probe_bucket(c, bucket, result, &s.result)
		}, &s, budget) == .None)
		if two_phase {
			assert(nbio.run_until(&s.info_seen) == nil && s.info_seen && !s.result.done)
			// Release INFO after spending most of the budget; the mutation never replies.
			for time.tick_since(started) < 500 * time.Millisecond { assert(nbio.tick(5 * time.Millisecond) == nil && !s.result.done) }
			body := Missing
			if scenario == .Update_Deadline {
				body = Info_Prefix + `"num_replicas":1},"state":{"bytes":0}}`
			}
			assert(nats.publish(&peer, string(s.reply[:s.reply_len]), transmute([]byte)body) == .None)
			s.info_released = true
		}
		switch scenario {
		case .Silent, .Create_Deadline, .Update_Deadline: object_probe_wait(&s.result, nats.Error.Timeout)
		case .Malformed, .Missing_Code, .Wrong_Code, .Float_Code, .Trailing_Data, .Nested_Trailing_Comma, .Invalid_Whitespace,
		     .Quoted_Bytes, .Negative_Bytes, .Overflow_Bytes, .Fractional_Replicas:
			object_probe_wait(&s.result, js.Client_Error.Invalid_Response)
		case .Other_Error: object_probe_wait(&s.result, js.API_Error{code = 503, err_code = 10008})
		case .Other_404: object_probe_wait(&s.result, js.API_Error{code = 404, err_code = 10037})
		case .Create_Conflict: object_probe_wait(&s.result, js.Object_Error.Bucket_Exists)
		}
		if two_phase { assert(time.tick_diff(started, time.tick_now()) < budget + 250 * time.Millisecond, "mutation reset the Upsert deadline") }
		flush(&c)
		flush(&peer)
		assert(s.infos == 1 && s.creates == (1 if scenario == .Create_Conflict || scenario == .Create_Deadline else 0) &&
			s.updates == (1 if scenario == .Update_Deadline else 0))
	}
	fmt.println("PASS: Object bucket upsert mutates only after a valid lookup, never retries a CREATE conflict, and shares its deadline")
}

object_probe_empty_stream :: proc(c: ^nats.Connection, stream: string) {
	State :: struct { done: bool, messages, last_seq: u64 }
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for {
		state: State
		_, err := js.stream_info(c, stream, proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^State)(data)^ = {true, info.state.messages, info.state.last_seq}
		}, &state)
		assert(err == .None && nbio.run_until(&state.done) == nil && state.done)
		assert(state.last_seq == 1, "expected precisely the chunk to have been stored")
		if state.messages == 0 { return }
		assert(time.tick_diff(time.tick_now(), deadline) > 0, fmt.tprintf("%s: rejected metadata left a stored chunk", stream))
	}
}

object_probe_put_delete :: proc(c: ^nats.Connection) {
	r: Object_Probe_Result
	assert(js.object_bucket_create(c, {name = "CAS_OBJ", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bucket := r.bucket
	r = {}
	assert(js.object_put(c, bucket, "item", {43}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.revision == 2)

	// The relay captures both lookups at revision 2 and holds Delete's
	// reply until the broker acknowledges the replacement.
	put, tombstone: Object_Probe_Result
	assert(js.object_put(c, bucket, "item", {44}, object_probe_value, &put) == .None)
	assert(js.object_delete(c, bucket, "item", object_probe_deleted, &tombstone) == .None)
	object_probe_wait(&put)
	object_probe_wait(&tombstone, js.Object_Error.Conflict)
	r = {want = {44}, check_value = true}
	assert(js.object_get(c, bucket, "item", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.revision == put.revision && r.revision > 2)
	fmt.println("PASS: Put wins at a shared revision; stale Delete conflicts and the replacement remains readable")
}

object_probe_rename_races :: proc(c: ^nats.Connection) {
	for bucket_name in ([3]string{"RENAME_CAS", "RENAME_ACK", "RENAME_SRC"}) {
		r: Object_Probe_Result
		assert(js.object_bucket_create(c, {name = bucket_name, storage = .Memory}, object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		bucket := r.bucket
		value := []byte{5, 2, 7}
		r = {}
		assert(js.object_put(c, bucket, "old", value, object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.revision == 2)

		rename, update: Object_Probe_Meta
		assert(js.object_update_meta(c, bucket, "old", {name = "new"}, object_probe_meta_done, &rename, time.Second) == .None)
		conflict := bucket_name == "RENAME_CAS"
		if conflict {
			// The relay holds Rename's revision-2 lookup until UpdateMeta commits revision 3.
			assert(js.object_update_meta(c, bucket, "old", {name = "old", description = "winner"}, object_probe_meta_done, &update) == .None)
			object_probe_wait(&update.result)
			object_probe_wait(&rename.result, js.Object_Error.Conflict)
			assert(update.target_revision == 3 && rename.target_revision == 4)
			assert(rename.target == .Confirmed && rename.source == .Rejected)
		} else if bucket_name == "RENAME_ACK" {
			// The relay drops the target PubAck after the broker commits revision 3.
			object_probe_wait(&rename.result, nats.Error.Timeout)
			assert(rename.target == .Unconfirmed && rename.source == .Not_Sent && rename.target_revision == 0)
		} else {
			object_probe_wait(&rename.result, nats.Error.Timeout)
			assert(rename.target == .Confirmed && rename.source == .Unconfirmed && rename.target_revision == 3)
		}
		assert(rename.source_revision == 0)
		for name in ([2]string{"old", "new"}) {
			if bucket_name == "RENAME_SRC" && name == "old" {
				r = {}
				assert(js.object_info(c, bucket, name, object_probe_value, &r, show_deleted = true) == .None)
				object_probe_wait(&r)
				assert(r.deleted && r.revision == 4)
				continue
			}
			r = {want = value, check_value = true}
			assert(js.object_get(c, bucket, name, object_probe_value, &r) == .None)
			object_probe_wait(&r)
			expected: u64 = 2 if name == "old" else 3
			if conflict { expected += 1 }
			assert(r.revision == expected)
		}
	}
	fmt.println("PASS: rename readback after stale source CAS, lost target PubAck, or lost source PubAck")
}

object_probe_lost_ack :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	object_probe_put_delete(&c)
	object_probe_rename_races(&c)
	object_probe_cancel_real_ack(&c)
	r: Object_Probe_Result
	assert(js.object_bucket_create(&c, {name = "ACK_STREAM", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	value := []byte{9, 46, 83}
	p := Object_Stream_Probe{total = len(value)}
	assert(js.object_put_stream(&c, r.bucket, {name = "item"}, object_stream_source, object_stream_done, &p, timeout = time.Second) == .None)
	object_probe_wait(&p.result, nats.Error.Timeout)
	flush(&c)
	stream_read := Object_Probe_Result{want = value, check_value = true}
	assert(js.object_get(&c, r.bucket, "item", object_probe_value, &stream_read) == .None)
	object_probe_wait(&stream_read)
	assert(stream_read.revision == 2 && stream_read.chunks == 1)

	r = {}
	assert(js.object_bucket_create(&c, {name = "ACK_OBJ", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bucket := r.bucket
	value = {3, 1, 4}
	r = {}
	assert(js.object_put(&c, bucket, "item", value, object_probe_value, &r, timeout = time.Second) == .None)
	object_probe_wait(&r, nats.Error.Timeout)
	flush(&c)
	read := Object_Probe_Result{want = value, check_value = true}
	assert(js.object_get(&c, bucket, "item", object_probe_value, &read) == .None)
	object_probe_wait(&read)
	assert(read.revision == 2 && read.chunks == 1)

	// The proxy now drops the socket at the next pull, after Get has read
	// metadata and created its consumer. No partial result may escape.
	read = {}
	assert(js.object_get(&c, bucket, "item", object_probe_value, &read) == .None)
	object_probe_wait(&read, nats.Error.Disconnected)
	assert(nbio.run() == nil && c.state == .Closed && p.completions == 1 && p.calls == 1 && r.done && read.done)
	fmt.println("PASS: committed buffered and streaming Puts remain readable after lost metadata PubAcks; disconnect during Get completes once without data")
}

// Start requests with a tracking allocator, then deliver callbacks under the
// normal loop allocator. The connection already owns its shared request inbox.
object_probe_allocators :: proc(c: ^nats.Connection) {
	track: mem.Tracking_Allocator
	mem.tracking_allocator_init(&track, context.allocator)
	defer mem.tracking_allocator_destroy(&track)
	a := mem.tracking_allocator(&track)
	r: Object_Probe_Result
	{
		context.allocator = a
		assert(js.object_bucket_create(c, {name = "ALLOC_OBJ", storage = .Memory}, object_probe_bucket, &r) == .None)
	}
	object_probe_wait(&r)
	assert(len(track.allocation_map) == 0)
	bucket := r.bucket
	r = {}
	{
		context.allocator = a
		assert(js.object_put(c, bucket, "allocator", {2, 3, 5}, object_probe_value, &r) == .None)
	}
	object_probe_wait(&r)
	assert(len(track.allocation_map) == 0)
	r = {}
	{
		context.allocator = a
		assert(js.object_bucket_delete(c, "ALLOC_OBJ", object_probe_deleted, &r) == .None)
	}
	object_probe_wait(&r)
	assert(len(track.allocation_map) == 0)
}

Object_Probe_Race :: struct { reads: int, result: js.Object_Error }

// Run on a Core-only broker: the second client acts as the JS API responder.
// Get reads revision 10, then sees that all old chunks have disappeared.
// Script the current metadata to be a replacement, a tombstone, or unchanged.
object_probe_read_race :: proc(endpoint: net.Endpoint) {
	c, peer: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	connect(&peer, endpoint)
	defer close(&peer)
	fixture: Object_Probe_Race
	_, err := nats.subscribe(&peer, "$JS.API.>", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		fixture := (^Object_Probe_Race)(data)
		response: string
		buf: [512]byte
		switch {
		case msg.subject == "$JS.API.STREAM.INFO.OBJ_RACE_OBJ":
			response = `{"config":{"name":"OBJ_RACE_OBJ","retention":"limits","discard":"new","subjects":["$O.RACE_OBJ.C.>","$O.RACE_OBJ.M.>"],"max_msgs":-1,"max_msgs_per_subject":-1,"allow_rollup_hdrs":true}}`
		case msg.subject == "$JS.API.STREAM.MSG.GET.OBJ_RACE_OBJ":
			fixture.reads += 1
			assert(fixture.reads <= 2)
			info: js.Object_Info = {name = "item", bucket = "RACE_OBJ", nuid = "original", size = 1, chunks = 1,
				digest = "SHA-256=ypeBEsobvcr6wjGzmiPcTaeG7_gUfE5yuYB3ha_uSLs="}
			seq := 10
			if fixture.reads == 2 {
				#partial switch fixture.result {
				case .Conflict: seq, info.nuid = 12, "replacement"
				case .Not_Found: seq, info.deleted, info.size, info.chunks, info.digest = 11, true, 0, 0, ""
				case: assert(fixture.result == .Bad_Object)
				}
			}
			wire, json_err := json.marshal(info)
			assert(json_err == nil)
			defer delete(wire)
			enc_buf: [384]byte
			encoded, enc_err := base64.encode_into_buf(enc_buf[:], wire)
			assert(enc_err == nil)
			response = fmt.bprintf(buf[:], "%s%d%s%s%s", `{"message":{"subject":"$O.RACE_OBJ.M.aXRlbQ==","seq":`, seq,
				`,"time":"2026-01-01T00:00:00Z","data":"`, string(encoded), `"}}`)
		case strings.has_prefix(msg.subject, "$JS.API.CONSUMER.CREATE.OBJ_RACE_OBJ."):
			assert(fixture.reads == 1)
			name := msg.subject[len("$JS.API.CONSUMER.CREATE.OBJ_RACE_OBJ."):]
			response = fmt.bprintf(buf[:], "%s%s%s%s%s", `{"stream_name":"OBJ_RACE_OBJ","name":"`, name,
				`","num_pending":0,"delivered":{"consumer_seq":0},"config":{"name":"`, name,
				`","deliver_policy":"all","ack_policy":"none","filter_subject":"$O.RACE_OBJ.C.original","inactive_threshold":30000000000}}`)
		case strings.has_prefix(msg.subject, "$JS.API.CONSUMER.DELETE.OBJ_RACE_OBJ."):
			response = `{"success":true}`
		case: panic("unexpected scripted JetStream request")
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)response) == .None)
	}, &fixture)
	assert(err == .None)
	flush(&peer)
	r: Object_Probe_Result
	assert(js.object_bucket_open(&c, "RACE_OBJ", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bucket := r.bucket
	for result in ([3]js.Object_Error{.Conflict, .Not_Found, .Bad_Object}) {
		fixture = {result = result}
		r = {}
		assert(js.object_get(&c, bucket, "item", object_probe_value, &r) == .None)
		object_probe_wait(&r, result)
		assert(fixture.reads == 2)
	}
	fmt.println("PASS: Object Store rereads metadata on a changed chunk count; replacement, deletion and corruption are distinct")
}
