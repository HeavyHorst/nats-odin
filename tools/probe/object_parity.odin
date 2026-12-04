package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/base64"
import "core:encoding/json"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:sys/posix"
import "core:time"

Object_Stream_Probe :: struct {
	result: Object_Probe_Result,
	offset, total, calls, completions: int,
	fail, empty_eof, no_progress: bool,
}

object_stream_source :: proc(_: ^nats.Connection, buf: []byte, data: rawptr) -> (int, bool, bool) {
	p := (^Object_Stream_Probe)(data)
	p.calls += 1
	if p.no_progress { return 0, false, true }
	if p.fail && p.calls == 2 { return 0, false, false }
	n := min(max(1, len(buf) - p.calls % 31), p.total - p.offset)
	for &b, i in buf[:n] { b = byte(((p.offset + i) * 37 + 9) % 251) }
	p.offset += n
	return n, p.offset == p.total && (!p.empty_eof || n == 0), true
}

object_stream_sink :: proc(_: ^nats.Connection, buf: []byte, data: rawptr) -> bool {
	p := (^Object_Stream_Probe)(data)
	assert(len(buf) > 0 && p.offset + len(buf) <= p.total)
	for b, i in buf { assert(b == byte(((p.offset + i) * 37 + 9) % 251)) }
	p.offset += len(buf)
	p.calls += 1
	return !p.fail
}

object_stream_done :: proc(c: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
	p := (^Object_Stream_Probe)(data)
	p.completions += 1
	assert(len(result.value) == 0)
	object_probe_value(c, result, err, &p.result)
}

// The Object operation arena explicitly uses the runtime heap, so replacing
// context.allocator would miss the chunk buffer and any accidental buffering.
// With the preload fixture, measure peak live native heap growth separately
// for Put and Get, excluding the connection's fixed, preallocated buffers.
OBJECT_PROBE_PEAK :: #config(OBJECT_PROBE_PEAK, false)
Object_Probe_Heap_Reset :: #type proc "c" ()
Object_Probe_Heap_Peak :: #type proc "c" () -> i64

object_probe_parity :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	r: Object_Probe_Result
	assert(js.object_bucket_create(&c, {name = "ODIN_PARITY", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	b := r.bucket
	headers := make(map[string][]string)
	metadata := make(map[string]string)
	headers["X-From"] = {"Odin", "second"}
	metadata["side"] = "Odin"
	heap_reset: Object_Probe_Heap_Reset
	heap_peak: Object_Probe_Heap_Peak
	when OBJECT_PROBE_PEAK {
		heap_reset = transmute(Object_Probe_Heap_Reset)posix.dlsym(nil, "object_probe_heap_reset")
		heap_peak = transmute(Object_Probe_Heap_Peak)posix.dlsym(nil, "object_probe_heap_peak")
		assert(heap_reset != nil && heap_peak != nil, "preload tools/object_heap_probe.c (compiled as a shared library)")
	}
	// Both EOF conventions and short reads; the large object exceeds the
	// buffered API's bound and must never be accumulated in the implementation.
	for total, i in ([5]int{0, 1, 128 * 1024 + 17, js.OBJECT_MAX_SIZE + 137, 1025}) {
		name := fmt.tprintf("stream-%d", i)
		p := Object_Stream_Probe{total = total, empty_eof = i % 2 == 0}
		measure := OBJECT_PROBE_PEAK && total > js.OBJECT_MAX_SIZE
		if measure { heap_reset() }
		assert(js.object_put_stream(&c, b, {name = name, description = "stream metadata",
			headers = headers, metadata = metadata},
			object_stream_source, object_stream_done, &p, chunk_size = 1 if i == 4 else js.OBJECT_DEFAULT_CHUNK) == .None)
		object_probe_wait(&p.result)
		assert(p.result.size == u64(total) && p.offset == total)
		if measure { object_probe_check_heap("Put", heap_peak()) }
		p = {total = total}
		if measure { heap_reset() }
		assert(js.object_get_stream(&c, b, name, object_stream_sink, object_stream_done, &p) == .None)
		object_probe_wait(&p.result)
		assert(p.offset == total && (total == 0 || p.calls > 0))
		if measure { object_probe_check_heap("Get", heap_peak()) }
		if total > js.OBJECT_MAX_SIZE || i == 4 {
			r = {}
			assert(js.object_get(&c, b, name, object_probe_value, &r) == .None)
			object_probe_wait(&r, nats.Error.Payload_Too_Large)
		}
	}
	// Failed source leaves the predecessor intact and never commits metadata.
	p := Object_Stream_Probe{total = 300_000, fail = true}
	assert(js.object_put_stream(&c, b, {name = "stream-1"}, object_stream_source, object_stream_done, &p) == .None)
	object_probe_wait(&p.result, js.Object_Error.Source_Error)
	p = {no_progress = true}
	assert(js.object_put_stream(&c, b, {name = "stream-1"}, object_stream_source, object_stream_done, &p) == .None)
	object_probe_wait(&p.result, js.Object_Error.Source_Error)
	assert(p.calls == 1)
	r = {want = {9}, check_value = true}
	assert(js.object_get(&c, b, "stream-1", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	p = {total = 128 * 1024 + 17, fail = true}
	assert(js.object_get_stream(&c, b, "stream-2", object_stream_sink, object_stream_done, &p) == .None)
	object_probe_wait(&p.result, js.Object_Error.Sink_Error)
	assert(p.calls == 1)
	// Buffered Put accepts and owns metadata before its first asynchronous read.
	r = {}
	assert(js.object_put(&c, b, "target/世界 >", {9}, object_probe_value, &r,
		meta = {description = "put metadata", headers = headers, metadata = metadata}) == .None)
	delete(headers)
	delete(metadata)
	object_probe_wait(&r)
	target := js.Object_Info{name = "target/世界 >", bucket = "ODIN_PARITY"}
	for name in ([2]string{"same-link", "deleted-link"}) {
		r = {}
		assert(js.object_add_link(&c, b, name, target, object_probe_value, &r) == .None)
		object_probe_wait(&r)
		assert(r.size == 0 && r.chunks == 0)
	}
	r = {}
	assert(js.object_delete(&c, b, "deleted-link", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_add_link(&c, b, "deleted-link", target, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_add_link(&c, b, "target/世界 >", target, object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Name_Exists)
	r = {}
	assert(js.object_put(&c, b, "tombstone", nil, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_delete(&c, b, "tombstone", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	r = {check_value = true}
	assert(js.object_get(&c, b, "tombstone", object_probe_value, &r, show_deleted = true) == .None)
	object_probe_wait(&r)
	assert(r.deleted)
	p = {}
	assert(js.object_get_stream(&c, b, "tombstone", object_stream_sink, object_stream_done, &p, show_deleted = true) == .None)
	object_probe_wait(&p.result)
	assert(p.calls == 0 && p.result.deleted)
	r = {}
	assert(js.object_add_link(&c, b, "tombstone", target, object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Name_Exists)
	for invalid in ([2]js.Object_Info{{name = "x", bucket = "ODIN_PARITY", deleted = true},
		{name = "x", bucket = "ODIN_PARITY", options = js.Object_Options{link = js.Object_Link{bucket = "ODIN_PARITY", name = "x"}}}}) {
		r = {}
		assert(js.object_add_link(&c, b, "invalid", invalid, object_probe_value, &r) == .Invalid_Argument && !r.done)
	}
	// Link replacement follows names, not the original NUID, and Delete only
	// tombstones the alias, including cross-bucket and bucket links.
	r = {}
	assert(js.object_bucket_open(&c, "GO_PARITY", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	gb := r.bucket
	p = {total = js.OBJECT_MAX_SIZE + 137}
	assert(js.object_get_stream(&c, gb, "go-large", object_stream_sink, object_stream_done, &p) == .None)
	object_probe_wait(&p.result)
	assert(p.offset == p.total)
	r = {}
	assert(js.object_bucket_open(&c, "GO_OBJ", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	p = {total = 3 * js.OBJECT_DEFAULT_CHUNK + 17}
	assert(js.object_get_stream(&c, r.bucket, "bad-digest", object_stream_sink, object_stream_done, &p) == .None)
	object_probe_wait(&p.result, js.Object_Error.Bad_Object)
	assert(p.offset == p.total, "streaming checksum failure must be reported after delivery, not success")
	object_probe_files(&c, b, gb, r.bucket)
	object_probe_cancel_io(&c, b)
	for name in ([2]string{"cross-link", "delete-cross"}) {
		r = {}
		assert(js.object_add_link(&c, b, name, {bucket = "GO_PARITY", name = "go-target"}, object_probe_value, &r) == .None)
		object_probe_wait(&r)
	}
	r = {}
	assert(js.object_delete(&c, b, "delete-cross", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	for entry in ([3]struct { bucket: js.Object_Bucket, name: string }{{b, "cross-link"}, {gb, "go-link"}, {gb, "go-cross"}}) {
		r = {want = {9}, check_value = true}
		assert(js.object_get(&c, entry.bucket, entry.name, object_probe_value, &r) == .None)
		object_probe_wait(&r)
	}
	r = {}
	assert(js.object_add_bucket_link(&c, b, "bucket-link", gb, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_add_bucket_link(&c, b, "bucket-link", gb, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	for name in ([2]string{"target/世界 >", "tombstone"}) {
		r = {}
		assert(js.object_add_bucket_link(&c, b, name, gb, object_probe_value, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Name_Exists)
	}
	for entry in ([2]struct { bucket: js.Object_Bucket, name: string }{{b, "bucket-link"}, {gb, "go-bucket"}}) {
		r = {}
		assert(js.object_get(&c, entry.bucket, entry.name, object_probe_value, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Bucket_Link)
	}
	// Rename/update of a link preserves options and never reads chunks.
	m: Object_Probe_Meta
	assert(js.object_update_meta(&c, b, "same-link", {name = "renamed-link", description = "link metadata"}, object_probe_meta_done, &m) == .None)
	object_probe_wait(&m.result)
	r = {want = {9}, check_value = true}
	assert(js.object_get(&c, b, "renamed-link", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_get(&c, b, "same-link", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	r = {}
	assert(js.object_add_bucket_link(&c, b, "same-link", gb, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	// Cycle created with stale snapshots is legal input to Go's AddLink.
	r = {}
	assert(js.object_add_link(&c, b, "cycle-a", {bucket = "ODIN_PARITY", name = "cycle-b"}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_add_link(&c, b, "cycle-b", {bucket = "ODIN_PARITY", name = "cycle-a"}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_get(&c, b, "cycle-a", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Link_Limit)
	// The depth limit is inclusive: 16 references resolve, 17 do not.
	for i in 0..<17 {
		r = {}
		next := fmt.tprintf("chain-%d", i + 1) if i < 16 else "target/世界 >"
		assert(js.object_add_link(&c, b, fmt.tprintf("chain-%d", i), {bucket = "ODIN_PARITY", name = next}, object_probe_value, &r) == .None)
		object_probe_wait(&r)
	}
	r = {want = {9}, check_value = true}
	assert(js.object_get(&c, b, "chain-1", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_get(&c, b, "chain-0", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Link_Limit)
	// Get follows a later replacement and then reports deletion of its target.
	r = {}
	assert(js.object_put(&c, b, "moving-target", {1}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_add_link(&c, b, "moving-link", {bucket = "ODIN_PARITY", name = "moving-target"}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_put(&c, b, "moving-target", {2, 3}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {want = {2, 3}, check_value = true}
	assert(js.object_get(&c, b, "moving-link", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_delete(&c, b, "moving-target", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_get(&c, b, "moving-link", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	r = {}
	assert(js.object_get(&c, b, "moving-link", object_probe_value, &r, show_deleted = true) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	object_probe_ttl(&c)
	fmt.println("PASS: Object links, collision/tombstone/delete rules, bounded cycles, streaming >8 MiB, source/sink failure, Put metadata, memory storage and TTL")
}

object_probe_check_heap :: proc(operation: string, peak: i64) {
	limit :: 8 * js.OBJECT_DEFAULT_CHUNK
	assert(0 < peak && peak <= limit, fmt.tprintf("Object Stream %s peak heap growth: %d bytes (limit %d)", operation, peak, limit))
	fmt.printf("PASS: Object Stream %s peak heap growth %d bytes (limit %d)\n", operation, peak, limit)
}

// A Core-only peer holds a specific PubAck and records every write and purge.
// Exercise timeout, disconnect, and cancellation with a request pending.
object_probe_stream_interrupt :: proc(endpoint: net.Endpoint) {
	Interrupt :: enum { Timeout, Disconnect, Cancel_Ack, Cancel_Rejected }
	State :: struct {
		metadata: bool,
		p: Object_Stream_Probe,
		held: bool,
		reply: [192]byte,
		reply_len: int,
		chunk: [192]byte,
		chunk_len, lookups, chunks, commits, purges: int,
	}
	peer: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	s: State
	_, err := nats.subscribe(&peer, "$JS.API.STREAM.MSG.GET.OBJ_STREAM_WIRE", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.lookups += 1
		assert(s.lookups == 1 && string(msg.data) == `{"last_by_subj":"$O.STREAM_WIRE.M.aXRlbQ=="}`)
		assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"error":{"code":404,"err_code":10037}}`)) == .None)
	}, &s)
	assert(err == .None)
	_, err = nats.subscribe(&peer, "$O.STREAM_WIRE.>", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		assert(!s.held && !s.p.result.done && s.p.calls == 1)
		if strings.has_prefix(msg.subject, "$O.STREAM_WIRE.C.") {
			s.chunks += 1
			assert(s.chunks == 1 && len(msg.data) == 7)
			s.chunk_len = copy(s.chunk[:], msg.subject)
			if s.metadata {
				assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"stream":"OBJ_STREAM_WIRE","seq":1}`)) == .None)
				return
			}
		} else {
			s.commits += 1
			assert(s.metadata && s.chunks == 1 && s.commits == 1 && msg.subject == "$O.STREAM_WIRE.M.aXRlbQ==")
		}
		assert(len(msg.reply) > 0 && len(msg.reply) <= len(s.reply))
		s.reply_len = copy(s.reply[:], msg.reply)
		s.held = true
	}, &s)
	assert(err == .None)
	_, err = nats.subscribe(&peer, "$JS.API.STREAM.PURGE.OBJ_STREAM_WIRE", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.purges += 1
		assert(s.held && s.purges == 1)
		filter: struct { filter: string }
		assert(json.unmarshal(msg.data, &filter) == nil)
		defer delete(filter.filter)
		assert(filter.filter == string(s.chunk[:s.chunk_len]))
		assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"success":true,"purged":1}`)) == .None)
	}, &s)
	assert(err == .None)
	flush(&peer)
	b: js.Object_Bucket
	b.length = copy(b.name[:], "STREAM_WIRE")
	for metadata in ([2]bool{false, true}) {
		for action in Interrupt {
			disconnect := action == .Disconnect
			cancel := action == .Cancel_Ack || action == .Cancel_Rejected
			c: nats.Connection
			connect(&c, endpoint)
			defer close(&c)
			// At the chunk hold there are bytes still to request. At the
			// metadata hold the first source call must already have signaled EOF.
			s = {metadata = metadata, p = {total = 7 if metadata else 20}}
			id, start_err := js.object_put_stream_cancellable(&c, b, {name = "item"}, object_stream_source, object_stream_done, &s.p,
				timeout = (3 * time.Second if cancel else 600 * time.Millisecond), chunk_size = 8)
			assert(start_err == .None && id != 0)
			for !s.held && !s.p.result.done { assert(nbio.tick(10 * time.Millisecond) == nil) }
			assert(s.held && !s.p.result.done && s.p.calls == 1 && s.p.offset == 7)
			if disconnect { nats.close(&c) }
			if cancel {
				assert(js.object_cancel(&peer, id) == .Invalid_Argument)
				assert(js.object_cancel(&c, id) == .None && s.p.result.done && s.purges == 0)
				assert(js.object_cancel(&c, id) == .Invalid_Argument)
			}
			object_probe_wait(&s.p.result, nats.Error.Cancelled if cancel else nats.Error.Disconnected if disconnect else nats.Error.Timeout)
			if disconnect { close(&c) }
			// Release the stale ack only after completion. On the live
			// connection a following marker proves it traversed the socket.
			late_seen := false
			if !disconnect {
				_, e := nats.subscribe(&c, "object.stream.wire.barrier", proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
					(^bool)(data)^ = true
				}, &late_seen)
				assert(e == .None)
				flush(&c)
			}
			ack := `{"stream":"OBJ_STREAM_WIRE","seq":2}` if metadata else `{"stream":"OBJ_STREAM_WIRE","seq":1}`
			if action == .Cancel_Rejected { ack = `{"error":{"code":400,"err_code":10071}}` }
			assert(nats.publish(&peer, string(s.reply[:s.reply_len]), transmute([]byte)ack) == .None)
			if !disconnect {
				assert(nats.publish(&peer, "object.stream.wire.barrier", nil) == .None)
				assert(nbio.run_until(&late_seen) == nil && late_seen)
				flush(&c)
			}
			flush(&peer)
			assert(s.p.completions == 1 && s.p.calls == 1 && s.lookups == 1 && s.chunks == 1)
			want_purge := action == .Cancel_Rejected || action == .Cancel_Ack && !metadata
			assert(s.commits == (1 if metadata else 0) && s.purges == (1 if want_purge else 0))
		}
	}
	fmt.println("PASS: Object Stream timeout, disconnect, and cancellation at held chunk/metadata PubAcks; one completion, one source call, only safe purge")
}

// The proxy withholds a real JetStream PubAck until the release marker.
object_probe_cancel_real_ack :: proc(c: ^nats.Connection) {
	for metadata in ([2]bool{false, true}) {
		suffix := "META" if metadata else "CHUNK"
		bucket_name := fmt.tprintf("CANCEL_%s", suffix)
		stream := fmt.tprintf("OBJ_%s", bucket_name)
		marker := fmt.tprintf("object.cancel.release.%s", suffix)
		r: Object_Probe_Result
		assert(js.object_bucket_create(c, {name = bucket_name, storage = .Memory}, object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		b := r.bucket
		seen := false
		sid, err := nats.subscribe(c, marker, proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
			(^bool)(data)^ = true
		}, &seen)
		assert(err == .None)
		p := Object_Stream_Probe{total = 7 if metadata else 20}
		id, start := js.object_put_stream_cancellable(c, b, {name = "item"}, object_stream_source, object_stream_done, &p, chunk_size = 8)
		assert(start == .None)
		State :: struct { done: bool, messages: u64 }
		deadline := time.tick_add(time.tick_now(), 2 * time.Second)
		for {
			state: State
			_, info_err := js.stream_info(c, stream, proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
				assert(err == nil)
				(^State)(data)^ = {true, info.state.messages}
			}, &state)
			assert(info_err == .None && nbio.run_until(&state.done) == nil && !p.result.done)
			if state.messages == (2 if metadata else 1) { break }
			assert(time.tick_diff(time.tick_now(), deadline) > 0)
		}
		assert(js.object_cancel(c, id) == .None && p.result.done && p.result.err == js.Object_Store_Error(nats.Error.Cancelled))
		assert(nats.publish(c, marker, nil) == .None)
		assert(nbio.run_until(&seen) == nil && seen)
		assert(nats.unsubscribe(c, sid) == .None)
		if metadata { object_probe_cancel_real_create(c, b, stream) }
		else { object_probe_empty_stream(c, stream) }
		assert(p.calls == 1 && p.completions == 1)
	}
	fmt.println("PASS: actual canceled late JetStream PubAcks: chunk purged, committed object remains readable")
}

object_probe_cancel_real_create :: proc(c: ^nats.Connection, b: js.Object_Bucket, stream: string) {
	// First verify the canceled metadata publish committed without opening a consumer.
	r: Object_Probe_Result
	assert(js.object_info(c, b, "item", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.size == 7 && r.chunks == 1)
	pulls := 0
	watch_sid, watch_err := nats.subscribe(c, "$JS.API.CONSUMER.MSG.NEXT.OBJ_CANCEL_META.>", proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
		(^int)(data)^ += 1
	}, &pulls)
	assert(watch_err == .None)
	p: Object_Stream_Probe
	id, start := js.object_get_stream_cancellable(c, b, "item", object_stream_sink, object_stream_done, &p)
	assert(start == .None)
	State :: struct { done: bool, count: u64 }
	read_count :: proc(c: ^nats.Connection, stream: string) -> u64 {
		s: State
		_, err := js.stream_info(c, stream, proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^State)(data)^ = {true, info.state.consumer_count}
		}, &s)
		assert(err == .None && nbio.run_until(&s.done) == nil)
		return s.count
	}
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for read_count(c, stream) != 1 { assert(time.tick_diff(time.tick_now(), deadline) > 0 && !p.result.done) }
	assert(js.object_cancel(c, id) == .None)
	object_probe_wait(&p.result, nats.Error.Cancelled)
	assert(read_count(c, stream) == 1, "cleanup must wait for the create reply")
	seen := false
	marker :: "object.cancel.release.CREATE"
	sid, err := nats.subscribe(c, marker, proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
		(^bool)(data)^ = true
	}, &seen)
	assert(err == .None)
	assert(nats.publish(c, marker, nil) == .None)
	assert(nbio.run_until(&seen) == nil && nats.unsubscribe(c, sid) == .None)
	deadline = time.tick_add(time.tick_now(), 2 * time.Second)
	for read_count(c, stream) != 0 { assert(time.tick_diff(time.tick_now(), deadline) > 0) }
	flush(c)
	assert(p.completions == 1 && p.calls == 0 && pulls == 0)
	// The relay holds only the first create reply; verify committed bytes now.
	p = {total = 7}
	assert(js.object_get_stream(c, b, "item", object_stream_sink, object_stream_done, &p) == .None)
	object_probe_wait(&p.result)
	flush(c)
	assert(p.offset == 7 && pulls == 1 && nats.unsubscribe(c, watch_sid) == .None)
	fmt.println("PASS: canceled Get during real consumer CREATE; one completion, no pull or sink, consumer deleted")
}

object_probe_ttl :: proc(c: ^nats.Connection) {
	r: Object_Probe_Result
	assert(js.object_bucket_create(c, {name = "ODIN_TTL", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	b := r.bucket
	r = {}
	assert(js.object_put(c, b, "expires", {1, 2}, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	// Omission retains TTL, explicit zero disables it, positive replaces it.
	for ttl in ([5]Maybe(time.Duration){5 * time.Second, time.Second, nil, time.Duration(0), time.Second}) {
		r = {}
		assert(js.object_bucket_update(c, {name = "ODIN_TTL", storage = .Memory, ttl = ttl}, object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		r = {}
		assert(js.object_bucket_status(c, "ODIN_TTL", proc(c: ^nats.Connection, s: js.Object_Bucket_Status, e: js.Object_Store_Error, data: rawptr) {
			assert(e == nil && s.storage == .Memory)
			p := (^Object_Probe_Result)(data)
			assert(s.ttl == time.Duration(p.size))
			object_probe_deleted(c, e, p)
		}, &r) == .None)
		r.size = u64(ttl.? or_else time.Second)
		object_probe_wait(&r)
	}
	until := time.tick_add(time.tick_now(), 1300 * time.Millisecond)
	for time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(5 * time.Millisecond) == nil) }
	r = {}
	assert(js.object_get(c, b, "expires", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
}

// Scripted JetStream replies over Core: inspect every lookup/publish and
// withhold replies to distinguish a shared deadline from per-hop timeouts.
object_probe_link_wire :: proc(endpoint: net.Endpoint) {
	State :: struct { result: Object_Probe_Result, lookups, writes: int, scenario: int, reply: [128]byte, length: int }
	peer, c: nats.Connection
	connect(&peer, endpoint)
	defer close(&peer)
	connect(&c, endpoint)
	defer close(&c)
	s: State
	_, err := nats.subscribe(&peer, "$JS.API.STREAM.MSG.GET.OBJ_LINK_WIRE", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.lookups += 1
		if s.scenario == 2 {
			s.length = copy(s.reply[:], msg.reply)
			return
		}
		assert(s.lookups == 1)
		assert(string(msg.data) == `{"last_by_subj":"$O.LINK_WIRE.M.bGluaw=="}`)
		if s.scenario == 0 { assert(nats.publish(c, msg.reply, transmute([]byte)string(`{"error":{"code":404,"err_code":10037}}`)) == .None) }
		else {
			info := js.Object_Info{name = "link", bucket = "LINK_WIRE", nuid = "old", options = js.Object_Options{link = js.Object_Link{bucket = "LINK_WIRE", name = "target"}}}
			wire, _ := json.marshal(info)
			defer delete(wire)
			encoded := base64.encode(wire)
			defer delete(encoded)
			body, _ := json.marshal(struct { message: struct { subject, time, data: string, seq: u64 } }{
				{"$O.LINK_WIRE.M.bGluaw==", "2026-01-01T00:00:00Z", encoded, 7}})
			defer delete(body)
			assert(nats.publish(c, msg.reply, body) == .None)
		}
	}, &s)
	assert(err == .None)
	_, err = nats.subscribe(&peer, "$O.LINK_WIRE.>", proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		s := (^State)(data)
		s.writes += 1
		assert(s.writes == 1 && msg.subject == "$O.LINK_WIRE.M.bGluaw==") // No chunk writes.
		seq, _ := nats.header_value(msg, "Nats-Expected-Last-Subject-Sequence")
		rollup, _ := nats.header_value(msg, "Nats-Rollup")
		assert(rollup == "sub" && seq == ("0" if s.scenario == 0 else "7"))
		info: js.Object_Info
		assert(json.unmarshal(msg.data, &info) == nil)
		assert(info.name == "link" && info.bucket == "LINK_WIRE" && info.size == 0 && info.chunks == 0 && info.digest == "")
		assert(info.options.?.link.?.bucket == "DEST" && info.options.?.link.?.name == "relative/世界 >")
		body := `{"stream":"OBJ_LINK_WIRE","seq":8}` if s.scenario == 0 else `{"error":{"code":400,"err_code":10071}}`
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	}, &s)
	assert(err == .None)
	flush(&peer)
	b: js.Object_Bucket
	b.length = copy(b.name[:], "LINK_WIRE")
	for scenario in 0..<2 {
		s = {scenario = scenario}
		assert(js.object_add_link(&c, b, "link", {bucket = "DEST", name = "relative/世界 >"}, object_probe_value, &s.result) == .None)
		assert(nbio.run_until(&s.result.done) == nil && s.result.done)
		assert(s.result.err == (nil if scenario == 0 else js.Object_Store_Error(js.Object_Error.Conflict)), fmt.tprintf("link wire scenario %d: %v, reads %d writes %d", scenario, s.result.err, s.lookups, s.writes))
		assert(s.lookups == 1 && s.writes == 1)
	}
	s = {scenario = 2}
	start := time.tick_now()
	assert(js.object_get(&c, b, "a", object_probe_value, &s.result, timeout = 700 * time.Millisecond) == .None)
	for time.tick_since(start) < 400 * time.Millisecond { assert(nbio.tick(5 * time.Millisecond) == nil) }
	assert(s.lookups == 1 && s.writes == 0 && !s.result.done)
	info := js.Object_Info{name = "a", bucket = "LINK_WIRE", nuid = "link-id", options = js.Object_Options{link = js.Object_Link{bucket = "LINK_WIRE", name = "b"}}}
	wire, _ := json.marshal(info)
	defer delete(wire)
	encoded := base64.encode(wire)
	defer delete(encoded)
	body, _ := json.marshal(struct { message: struct { subject, time, data: string, seq: u64 } }{
		{"$O.LINK_WIRE.M.YQ==", "2026-01-01T00:00:00Z", encoded, 1}})
	defer delete(body)
	assert(nats.publish(&peer, string(s.reply[:s.length]), body) == .None)
	object_probe_wait(&s.result, nats.Error.Timeout)
	assert(s.lookups == 2 && time.tick_since(start) < 950 * time.Millisecond)
	fmt.println("PASS: Object link wire layout, metadata-only publish, CAS conflict and one resolution deadline")
}
