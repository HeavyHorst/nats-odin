package jetstream

import "../nats"
import "base:runtime"
import "core:crypto/sha2"
import "core:encoding/base64"
import "core:mem"
import "core:strings"
import "core:time"

// Source fills the borrowed buffer and returns (bytes, EOF, success). Short
// reads are supported; zero bytes without EOF fails instead of busy looping.
// Source and sink run on the connection loop, must not block or tick it, and
// share the completion handler's data. They cannot outlive the operation.
Object_Source :: #type proc(^nats.Connection, []byte, rawptr) -> (int, bool, bool)
Object_Sink :: #type proc(^nats.Connection, []byte, rawptr) -> bool

// String helpers use the buffered API's size and chunk limits. Strings
// contain raw bytes (not necessarily UTF-8). Get's value borrows storage
// until the callback returns and is empty on failure.
Object_String_Handler :: #type proc(^nats.Connection, Object_Info, string, u64, Object_Store_Error, rawptr)

object_put_string :: proc(c: ^nats.Connection, bucket: Object_Bucket, name, value: string, handler: Object_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK, meta := Object_Meta{}) -> nats.Error {
	return object_put(c, bucket, name, transmute([]byte)value, handler, data, timeout, chunk_size, meta)
}

object_get_string :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, handler: Object_String_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> nats.Error {
	if handler == nil { return .Invalid_Argument }
	Pending :: struct { handler: Object_String_Handler, data: rawptr }
	p := new_clone(Pending{handler, data}, runtime.heap_allocator())
	err := object_get(c, bucket, name, proc(c: ^nats.Connection, result: Object_Result, err: Object_Store_Error, data: rawptr) {
		p := (^Pending)(data)
		defer free(p, runtime.heap_allocator())
		p.handler(c, result.info, string(result.value), result.revision, err, p.data)
	}, p, timeout, show_deleted)
	if err != .None { free(p, runtime.heap_allocator()) }
	return err
}

// Streams one acknowledged chunk at a time with bounded memory. Metadata
// commits only after EOF. Total size is limited by the platform's int and the
// wire's u32 chunk count, not the buffered API's 8 MiB/1024 chunk limits.
object_put_stream :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, source: Object_Source,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK) -> nats.Error {
	return start_object_put_stream(c, bucket, meta, source, handler, data, timeout, chunk_size)
}

// Like object_put_stream, but returns a handle for object_cancel.
object_put_stream_cancellable :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, source: Object_Source,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK) -> (Object_Operation_ID, nats.Error) {
	id: Object_Operation_ID
	err := start_object_put_stream(c, bucket, meta, source, handler, data, timeout, chunk_size, &id)
	return id, err
}

@(private)
start_object_put_stream :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, source: Object_Source,
	handler: Object_Handler, data: rawptr, timeout: time.Duration, chunk_size: int,
	id: ^Object_Operation_ID = nil) -> nats.Error {
	if source == nil || !valid_object_meta(meta) || chunk_size <= 0 || chunk_size > OBJECT_MAX_CHUNK { return .Invalid_Argument }
	return start_object(c, bucket, meta.name, {mode = .Put, handler = handler, data = data,
		source = source, chunk_size = chunk_size, meta_update = {meta = meta}}, timeout, id = id)
}

// Delivers borrowed, unverified chunks. Only successful completion confirms
// size/count/digest; a failing read may already have delivered bytes. Use a
// temporary destination and commit it on completion if atomic output is needed.
object_get_stream :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, sink: Object_Sink,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> nats.Error {
	if sink == nil { return .Invalid_Argument }
	return start_object(c, bucket, name, {mode = .Get, handler = handler, data = data, sink = sink, show_deleted = show_deleted}, timeout)
}

// Like object_get_stream, but returns a handle for object_cancel.
object_get_stream_cancellable :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, sink: Object_Sink,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> (Object_Operation_ID, nats.Error) {
	if sink == nil { return 0, .Invalid_Argument }
	id: Object_Operation_ID
	err := start_object(c, bucket, name, {mode = .Get, handler = handler, data = data, sink = sink, show_deleted = show_deleted}, timeout, id = &id)
	return id, err
}

Object_Operation_ID :: distinct u64
@(private, thread_local) object_operations: map[Object_Operation_ID]^Object_Operation
@(private, thread_local) object_serial: Object_Operation_ID

// Call only on the connection's event-loop thread. Completion reports
// Cancelled once; it may run inline, but never inside this object's source or
// sink. Unknown, completed, or foreign handles return Invalid_Argument.
// Broker cleanup may outlive completion. Cancellation does not roll back a
// sent metadata publish. Check object_info before retrying; an unconfirmed
// publish may also leave unreferenced chunks. File workers can outlive
// completion, and an already claimed destination rename is not rolled back.
object_cancel :: proc(c: ^nats.Connection, id: Object_Operation_ID) -> nats.Error {
	p, found := object_operations[id]
	if !found || p.c != c || p.cancelled { return .Invalid_Argument }
	p.cancelled = true
	if p.in_object_io { return .None }
	if p.await_side_effect {
		// Keep observing the broker up to the original deadline. Cleanup is
		// independent of (and must not retain) the user's handler and data.
		notify_object(p, nats.Error.Cancelled)
	} else if p.pull != 0 { _ = cancel_fetch(c, p.pull) }
	else if p.request != 0 { _ = nats.cancel_request(c, p.request) }
	else if p.file_timer != nil { cancel_object_file_job(p) }
	return .None
}

@(private)
finish_object_digest :: proc(p: ^Object_Operation) -> string {
	digest: [32]byte
	sha2.final(&p.digest_context, digest[:])
	buf: [44]byte
	base64.encode_into_buf(buf[:], digest[:], base64.ENC_URL_TABLE)
	return strings.concatenate({OBJECT_DIGEST_PREFIX, string(buf[:])}, mem.dynamic_arena_allocator(&p.arena))
}

@(private)
put_object_source_chunk :: proc(p: ^Object_Operation) {
	if time.tick_diff(time.tick_now(), p.deadline) <= 0 { finish_object(p, nats.Error.Timeout); return }
	if p.source_done {
		p.info.digest = finish_object_digest(p)
		start_object_commit(p)
		return
	}
	if p.disk != nil {
		p.disk.buffer = p.value
		submit_object_file(p, .Read)
		return
	}
	p.in_object_io = true
	n, eof, ok := p.source(p.c, p.value, p.data)
	p.in_object_io = false
	if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
	send_object_source_chunk(p, n, eof, ok)
}

@(private)
send_object_source_chunk :: proc(p: ^Object_Operation, n: int, eof, ok: bool) {
	context.allocator = runtime.heap_allocator()
	if !ok || n < 0 || n > len(p.value) || n == 0 && !eof { finish_object(p, Object_Error.Source_Error); return }
	p.source_done = eof
	if n == 0 { put_object_source_chunk(p); return }
	if p.info.chunks == max(u32) || u64(n) > u64(max(int)) - p.info.size { finish_object(p, nats.Error.Payload_Too_Large); return }
	sha2.update(&p.digest_context, p.value[:n])
	p.info.size += u64(n)
	p.info.chunks += 1
	_, err := publish_until(p.c, p.chunk_subject, p.value[:n], proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^Object_Operation)(data)
		p.await_side_effect = false
		// A timed-out or otherwise inconclusive PubAck is not a fence: the
		// publish might be applied after a purge. Only purge when settled.
		p.chunk_unconfirmed = err != nil && !object_publish_rejected(err)
		if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
		if err != nil { finish_object(p, object_error(err)); return }
		if ack.duplicate || ack.sequence <= p.last_chunk_revision { finish_object(p, Client_Error.Invalid_Response); return }
		p.last_chunk_revision = ack.sequence
		put_object_source_chunk(p)
	}, p, p.deadline, nil, "", p.stream)
	if err != .None { finish_object(p, err); return }
	p.chunk_sent = true
	p.await_side_effect = true
	if p.cancelled { notify_object(p, nats.Error.Cancelled) }
}
