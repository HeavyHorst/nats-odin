package jetstream

import "../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:strings"
import "core:time"

// Removes history for keys whose latest observed entry was DEL or PURGE.
// Zero uses Go's 30-minute threshold; a negative duration removes all observed
// markers. A recent marker is retained. Writes newer than an observed marker
// are not purged, even for the same key. Do not delete/recreate the bucket or
// replace the underlying stream during this operation.
//
// One deadline covers discovery and all requests. Purges are not atomic as a
// group: earlier ones may have succeeded on error, or an in-flight purge may
// still complete after a timeout. This requires broker support for filtered,
// exclusive-sequence purges, including seq=2 when removing revision 1.
kv_purge_deletes :: proc(c: ^nats.Connection, bucket: Bucket, on_done: KV_Scan_Done, data: rawptr = nil,
	older_than: time.Duration = 0, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if bucket.name_len == 0 || on_done == nil || timeout <= 0 { return .Invalid_Argument }
	age := 30 * time.Minute if older_than == 0 else older_than
	p := new_clone(KV_Purge_Deletes{bucket = bucket, on_done = on_done, data = data, allocator = context.allocator,
		deadline = time.tick_add(time.tick_now(), timeout),
		cutoff = time.to_unix_nanoseconds(time.now()) - i64(age) if age > 0 else max(i64)})
	remaining := time.tick_diff(time.tick_now(), p.deadline)
	if remaining <= 0 { free(p, p.allocator); return .Timeout }
	err: nats.Error
	p.scan, err = kv_watch(c, bucket, on_kv_purge_marker, on_kv_purge_snapshot, on_kv_purge_scan_done, p,
		options = {headers_only = true}, timeout = remaining)
	if err != .None { free(p, p.allocator); return err }
	// Watch setup is bounded, but its individual pulls use a renewal timeout.
	p.c = c
	p.timer = nbio.timeout_poly(max(time.Nanosecond, time.tick_diff(time.tick_now(), p.deadline)), p, on_kv_purge_timeout)
	return err
}

@(private) KV_Purge_Marker :: struct { key: string, before: u64 }
@(private) KV_Purge_Deletes :: struct {
	c: ^nats.Connection,
	bucket: Bucket,
	on_done: KV_Scan_Done,
	data: rawptr,
	allocator: mem.Allocator,
	deadline: time.Tick,
	cutoff: i64,
	scan: KV_Scan_ID,
	timer: ^nbio.Operation,
	snapshot, overflow, timed_out: bool,
	markers: [dynamic]KV_Purge_Marker,
	next: int,
}

@(private)
on_kv_purge_timeout :: proc(_: ^nbio.Operation, p: ^KV_Purge_Deletes) {
	if remaining := time.tick_diff(time.tick_now(), p.deadline); remaining > 0 {
		p.timer = nbio.timeout_poly(remaining, p, on_kv_purge_timeout)
		return
	}
	p.timer = nil
	p.timed_out = true
	_ = kv_stop(p.c, p.scan)
}

@(private)
on_kv_purge_marker :: proc(_: ^nats.Connection, entry: KV_Scan_Entry, data: rawptr) {
	if entry.operation == .Put { return }
	p := (^KV_Purge_Deletes)(data)
	before := entry.revision
	if entry.created_unix_ns <= p.cutoff {
		if before == max(u64) { p.overflow = true; return }
		before += 1
	}
	if before == 1 { return } // No history can precede the first revision.
	context.allocator = p.allocator
	append(&p.markers, KV_Purge_Marker{strings.clone(entry.key), before})
}

@(private)
on_kv_purge_snapshot :: proc(c: ^nats.Connection, data: rawptr) {
	p := (^KV_Purge_Deletes)(data)
	p.snapshot = true
	_ = kv_stop(c, p.scan)
}

@(private)
on_kv_purge_scan_done :: proc(c: ^nats.Connection, err: Error, data: rawptr) {
	p := (^KV_Purge_Deletes)(data)
	if p.timer != nil { nbio.remove(p.timer); p.timer = nil }
	if p.timed_out || time.tick_diff(time.tick_now(), p.deadline) <= 0 {
		finish_kv_purge_deletes(c, p, nats.Error.Timeout)
		return
	}
	if !p.snapshot || err != Error(nats.Error.Cancelled) { finish_kv_purge_deletes(c, p, kv_error(err)); return }
	if p.overflow { finish_kv_purge_deletes(c, p, Client_Error.Invalid_Response); return }
	next_kv_marker_purge(c, p)
}

@(private)
next_kv_marker_purge :: proc(c: ^nats.Connection, p: ^KV_Purge_Deletes) {
	if p.next == len(p.markers) { finish_kv_purge_deletes(c, p, nil); return }
	name := string(p.bucket.name_bytes[:p.bucket.name_len])
	marker := p.markers[p.next]
	filter_buf: [KV_MAX_BUCKET + KV_MAX_KEY + 5]byte
	subject_name := string(p.bucket.mirror_name[:p.bucket.mirror_len]) if p.bucket.mirror_len != 0 else name
	filter := fmt.bprintf(filter_buf[:], "$KV.%s.%s", subject_name, marker.key)
	payload, err := json.marshal(struct { filter: string, seq: u64 }{filter, marker.before})
	if err != nil { finish_kv_purge_deletes(c, p, Client_Error.Invalid_Response); return }
	defer delete(payload)
	_, start_err := rpc_until(Purge_Result, c, api_subject(&Routed_Subject_Buffer{}, p.bucket.route, "STREAM.PURGE.KV_%s", name), payload,
		on_kv_marker_purged, p, p.deadline)
	if start_err != .None { finish_kv_purge_deletes(c, p, start_err) }
}

@(private)
on_kv_marker_purged :: proc(c: ^nats.Connection, _: Purge_Result, err: Error, data: rawptr) {
	p := (^KV_Purge_Deletes)(data)
	if err != nil { finish_kv_purge_deletes(c, p, kv_error(err)); return }
	p.next += 1
	next_kv_marker_purge(c, p)
}

@(private)
finish_kv_purge_deletes :: proc(c: ^nats.Connection, p: ^KV_Purge_Deletes, err: Error) {
	done, data := p.on_done, p.data
	for marker in p.markers { delete(marker.key, p.allocator) }
	delete(p.markers)
	free(p, p.allocator)
	done(c, err, data)
}
