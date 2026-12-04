package jetstream

import "../nats"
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

// Streams one acknowledged chunk at a time with bounded memory. Metadata
// commits only after EOF. Total size is limited by the platform's int and the
// wire's u32 chunk count, not the buffered API's 8 MiB/1024 chunk limits.
object_put_stream :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, source: Object_Source,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK) -> nats.Error {
	if source == nil || !valid_object_meta(meta) || chunk_size <= 0 || chunk_size > OBJECT_MAX_CHUNK { return .Invalid_Argument }
	return start_object(c, bucket, meta.name, {mode = .Put, handler = handler, data = data,
		source = source, chunk_size = chunk_size, meta_update = {meta = meta}}, timeout)
}

// Delivers borrowed, unverified chunks. Only successful completion confirms
// size/count/digest; a failing read may already have delivered bytes. Use a
// temporary destination and commit it on completion if atomic output is needed.
object_get_stream :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, sink: Object_Sink,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> nats.Error {
	if sink == nil { return .Invalid_Argument }
	return start_object(c, bucket, name, {mode = .Get, handler = handler, data = data, sink = sink, show_deleted = show_deleted}, timeout)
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
	n, eof, ok := p.source(p.c, p.value, p.data)
	if !ok || n < 0 || n > len(p.value) || n == 0 && !eof { finish_object(p, Object_Error.Source_Error); return }
	p.source_done = eof
	if n == 0 { put_object_source_chunk(p); return }
	if p.info.chunks == max(u32) || u64(n) > u64(max(int)) - p.info.size { finish_object(p, nats.Error.Payload_Too_Large); return }
	sha2.update(&p.digest_context, p.value[:n])
	p.info.size += u64(n)
	p.info.chunks += 1
	_, err := publish_until(p.c, p.chunk_subject, p.value[:n], proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^Object_Operation)(data)
		if err != nil { finish_object(p, object_error(err)); return }
		if ack.duplicate || ack.sequence <= p.last_chunk_revision { finish_object(p, Client_Error.Invalid_Response); return }
		p.last_chunk_revision = ack.sequence
		put_object_source_chunk(p)
	}, p, p.deadline, nil, "", p.stream)
	if err != .None { finish_object(p, err); return }
	p.chunk_sent = true
}
