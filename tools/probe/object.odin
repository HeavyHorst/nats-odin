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

Object_Probe_Result :: struct {
	done, deleted: bool,
	err: js.Object_Store_Error,
	bucket: js.Object_Bucket,
	revision, size: u64,
	chunks: u32,
	want: []byte,
	check_value, check_metadata: bool,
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
			assert(result.info.description == "Go metadata" && result.info.metadata["side"] == "Go")
			assert(slice.equal(result.info.headers["X-From"], []string{"Go", "second"}))
		}
	} else { assert(result.revision == 0 && result.info.name == "" && len(result.value) == 0) }
	r.done, r.err, r.revision, r.size, r.chunks, r.deleted = true, err, result.revision, result.info.size, result.info.chunks, result.info.deleted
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

// Both modes use disposable bucket names. For "go", use nats.go v1.47.0 to
// create default GO_OBJ, then seed:
// - "path/é.世界 >": object_probe_payload's bytes, default chunk size, description
//   "Go metadata", metadata {"side":"Go"}, header X-From values "Go", "second".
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
	if mode == "race" { object_probe_read_race(endpoint); return }
	if mode == "lost-ack" { object_probe_lost_ack(endpoint); return }
	if mode == "watch" { object_probe_watch(endpoint); return }
	if mode == "scan-script" { object_probe_scan_script(endpoint); return }
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	value := object_probe_payload()
	defer delete(value)
	r: Object_Probe_Result
	if mode == "go" {
		assert(js.object_bucket_open(&c, "GO_OBJ", object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		go_bucket := r.bucket
		object_probe_go_listing(&c, go_bucket)
		r = {want = value, check_value = true, check_metadata = true}
		assert(js.object_get(&c, go_bucket, "path/é.世界 >", object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.size == u64(len(value)) && r.chunks == 4)
		for name, i in ([4]string{"missing-chunk", "bad-digest", "over-chunk", "link"}) {
			r = {}
			assert(js.object_get(&c, go_bucket, name, object_probe_value, &r) == .None)
			object_probe_wait(&r, js.Object_Error.Bad_Object if i < 3 else js.Object_Error.Unsupported_Link)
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
	r = {}
	assert(js.object_put(&c, bucket, name, value, object_probe_value, &r) == .None)
	value[0] = 0 // The submitted data must be owned by Put before it returns.
	object_probe_wait(&r)
	assert(r.size == u64(len(value)) && r.chunks == 4)
	v := r.revision
	value[0] = 9
	r = {}
	assert(js.object_info(&c, bucket, name, object_probe_value, &r) == .None)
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

	// A Go-style bucket with TTL can expire a chunk before Put commits.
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
	object_probe_wait(&r, js.Object_Error.Bad_Bucket)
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
		r = {}
		assert(js.object_bucket_delete(&c, "ODIN_OBJ", object_probe_deleted, &r) == .None)
		object_probe_wait(&r)
	}
	fmt.println("PASS: Object Store buckets, chunked and empty objects, metadata, tombstones, CAS and partial-write rejection")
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

object_probe_lost_ack :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	object_probe_put_delete(&c)
	r: Object_Probe_Result
	assert(js.object_bucket_create(&c, {name = "ACK_OBJ", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	bucket := r.bucket
	value := []byte{3, 1, 4}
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
	assert(nbio.run() == nil && c.state == .Closed && r.done && read.done)
	fmt.println("PASS: stored metadata survives lost PubAck; disconnect during Get completes once without data")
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
