package jetstream

import "../nats"
import "core:crypto"
import "core:encoding/hex"
import "core:encoding/json"
import "core:fmt"
import "core:io"
import "core:mem"
import "core:strings"
import "core:unicode/utf8"

Object_Meta :: struct {
	name, description: string,
	headers: map[string][]string,
	metadata: map[string]string,
}
Object_Meta_Write :: enum {
	Not_Sent,     // The publish was not submitted.
	Unconfirmed,  // Submitted, but no valid reply establishes the outcome.
	Rejected,     // The broker explicitly refused the write.
	Confirmed,    // A valid PubAck confirmed the write, regardless of later changes.
}
Object_Meta_Result :: struct {
	target, source: Object_Meta_Write,
	target_revision, source_revision: u64, // Nonzero only for an acknowledged write.
	info: Object_Info, // Confirmed target metadata, borrowed until the callback returns.
}
Object_Meta_Handler :: #type proc(^nats.Connection, Object_Meta_Result, Object_Store_Error, rawptr)

// Replaces user metadata without writing chunks. A different name first
// commits the target, then conditionally tombstones the source. The two
// commits are not atomic; after partial completion read both names before retrying.
object_update_meta :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, meta: Object_Meta,
	handler: Object_Meta_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if handler == nil || len(meta.name) == 0 || !valid_object_meta(meta) { return .Invalid_Argument }
	return start_object(c, bucket, name, {mode = .Update_Meta, data = data, meta_update = {handler = handler, meta = meta}}, timeout)
}

@(private)
valid_object_meta :: proc(meta: Object_Meta) -> bool {
	if len(meta.name) > OBJECT_MAX_NAME || !utf8.valid_string(meta.name) || !utf8.valid_string(meta.description) { return false }
	for key, values in meta.headers {
		if !utf8.valid_string(key) { return false }
		for value in values { if !utf8.valid_string(value) { return false } }
	}
	for key, value in meta.metadata {
		if !utf8.valid_string(key) || !utf8.valid_string(value) { return false }
	}
	return true
}

@(private) Object_Delete_Maps :: struct { headers, metadata: string }

// Validate types the generic decoder can coerce. Go accepts null for these
// fields (leaving their zero values), so treat it like omission here.
@(private)
parse_object_delete_maps :: proc(body: string, a: mem.Allocator) -> (Object_Delete_Maps, bool) {
	if !strict_json_tokens(body) { return {}, false }
	fields, valid := raw_json_fields(body, a)
	if !valid { return {}, false }
	for name, field in fields {
		value := field.value
		if value == "null" { continue }
		switch name {
		case "name", "bucket", "nuid", "mtime", "description", "digest":
			if value[0] != '"' { return {}, false }
		case "size":
			if !valid_object_wire_uint(value, max(u64)) { return {}, false }
		case "chunks":
			if !valid_object_wire_uint(value, u64(max(u32))) { return {}, false }
		case "deleted":
			if value != "true" && value != "false" { return {}, false }
		case "headers", "metadata":
			// Parse members explicitly: the generic JSON value parser does
			// not store empty keys, so it can miss duplicate empty keys.
			if _, ok := raw_json_fields(value, a); !ok { return {}, false }
		case "options":
			options, ok := raw_json_fields(value, a)
			if !ok { return {}, false }
			if chunk_size, present := options["max_chunk_size"]; present && chunk_size.value != "null" &&
			   !valid_object_wire_uint(chunk_size.value, u64(max(u32))) { return {}, false }
			if link, present := options["link"]; present && link.value != "null" {
				link_fields, link_ok := raw_json_fields(link.value, a)
				if !link_ok { return {}, false }
				for key in ([2]string{"bucket", "name"}) {
					if field, found := link_fields[key]; found && field.value != "null" && field.value[0] != '"' { return {}, false }
				}
			}
		}
	}
	// These members borrow body; keep only their bytes in the operation arena.
	return {strings.clone(fields["headers"].member, a), strings.clone(fields["metadata"].member, a)}, true
}

@(private)
marshal_object_info :: proc(info: Object_Info, delete_maps: ^Object_Delete_Maps = nil) -> (payload: []byte, err: json.Marshal_Error) {
	wire := info
	wire.headers, wire.metadata = nil, nil
	b := strings.builder_make()
	defer if err != nil { strings.builder_destroy(&b) }
	opt: json.Marshal_Options
	json.marshal_to_builder(&b, wire, &opt) or_return
	if delete_maps == nil && len(info.headers) == 0 && len(info.metadata) == 0 { return b.buf[:], nil }
	_ = pop(&b.buf) // Replace the closing brace.
	w := strings.to_writer(&b)
	if delete_maps != nil {
		// Copy validated map members verbatim. A typed round trip can conflate null with [].
		for member in ([2]string{delete_maps.headers, delete_maps.metadata}) {
			if member == "" { continue }
			io.write_byte(w, ',') or_return
			io.write_string(w, member) or_return
		}
	} else {
		write_object_info_map(&b, "headers", info.headers, &opt) or_return
		write_object_info_map(&b, "metadata", info.metadata, &opt) or_return
	}
	io.write_byte(w, '}') or_return
	return b.buf[:], nil
}

@(private)
write_object_info_map :: proc(b: ^strings.Builder, field: string, entries: map[string]$T, opt: ^json.Marshal_Options) -> (err: json.Marshal_Error) {
	if len(entries) == 0 { return nil }
	w := strings.to_writer(b)
	io.write_string(w, `,"`) or_return
	io.write_string(w, field) or_return
	io.write_string(w, `":{`) or_return
	first := true
	for key, value in entries {
		if !first { io.write_byte(w, ',') or_return }
		first = false
		write_object_info_key(w, key) or_return
		io.write_byte(w, ':') or_return
		json.marshal_to_builder(b, value, opt) or_return
	}
	io.write_byte(w, '}') or_return
	return nil
}

// Odin's generic map writer uses non-JSON escapes for some keys. The keys
// here are already validated UTF-8; leave non-ASCII bytes intact so a long
// key does not inflate past the wire limit. The standard decoder handles them.
@(private)
write_object_info_key :: proc(w: io.Writer, key: string) -> (err: io.Error) {
	io.write_byte(w, '"') or_return
	start := 0
	for c, i in transmute([]byte)key {
		if c >= ' ' && c != '"' && c != '\\' { continue }
		io.write_string(w, key[start:i]) or_return
		start = i + 1
		switch c {
		case '"': io.write_string(w, `\"`) or_return
		case '\\': io.write_string(w, `\\`) or_return
		case '\b': io.write_string(w, `\b`) or_return
		case '\f': io.write_string(w, `\f`) or_return
		case '\n': io.write_string(w, `\n`) or_return
		case '\r': io.write_string(w, `\r`) or_return
		case '\t': io.write_string(w, `\t`) or_return
		case:
			hex_digits := "0123456789abcdef"
			escape := [6]byte{'\\', 'u', '0', '0', hex_digits[c >> 4], hex_digits[c & 15]}
			io.write(w, escape[:]) or_return
		}
	}
	io.write_string(w, key[start:]) or_return
	return io.write_byte(w, '"')
}

@(private) Object_Meta_Update :: struct {
	handler: Object_Meta_Handler,
	meta: Object_Meta,
	target_subject: string,
	target_previous: u64,
	result: Object_Meta_Result,
}

@(private)
prepare_object_meta_update :: proc(p: ^Object_Operation, a: mem.Allocator) {
	m := &p.meta_update.meta
	m.name = strings.clone(m.name, a)
	m.description = strings.clone(m.description, a)
	headers := make(map[string][]string, len(m.headers), a)
	for key, values in m.headers {
		cloned := make([]string, len(values), a)
		for value, i in values { cloned[i] = strings.clone(value, a) }
		headers[strings.clone(key, a)] = cloned
	}
	metadata := make(map[string]string, len(m.metadata), a)
	for key, value in m.metadata { metadata[strings.clone(key, a)] = strings.clone(value, a) }
	m.headers, m.metadata = headers, metadata
	p.meta_update.target_subject = object_meta_subject(p.bucket, m.name, a)
}

@(private)
start_object_meta_update :: proc(p: ^Object_Operation) {
	m := p.meta_update.meta
	p.info.name, p.info.description, p.info.headers, p.info.metadata = m.name, m.description, m.headers, m.metadata
	if m.name == p.name { publish_object_meta_update(p, p.info, p.meta_subject, p.revision, false); return }
	err := request_object_meta(p, on_object_meta_target, p.meta_update.target_subject)
	if err != .None { finish_object(p, err) }
}

@(private)
on_object_meta_target :: proc(_: ^nats.Connection, reply: Stored_KV_Response, err: Error, data: rawptr) {
	p := (^Object_Operation)(data)
	revision: u64
	if err == nil {
		target: Object_Info
		if invalid := parse_object_meta(p, reply, &target, p.meta_update.target_subject, p.meta_update.meta.name); invalid != nil {
			finish_object(p, invalid); return
		}
		if !target.deleted { finish_object(p, Object_Error.Name_Exists); return }
		revision = reply.message.seq
	} else if api, ok := err.(API_Error); !ok || api.code != 404 || api.err_code != 10037 {
		finish_object(p, object_error(err)); return
	}
	p.meta_update.target_previous = revision
	publish_object_meta_update(p, p.info, p.meta_update.target_subject, revision, false)
}

@(private)
publish_object_meta_update :: proc(p: ^Object_Operation, info: Object_Info, subject: string, expected: u64, source: bool) {
	info := info
	info.mtime = OBJECT_ZERO_TIME
	wire, json_err := marshal_object_info(info)
	defer delete(wire)
	if json_err != nil { finish_object(p, Object_Error.Bad_Object); return }
	if len(wire) > OBJECT_MAX_META { finish_object(p, nats.Error.Payload_Too_Large); return }
	seq_buf: [20]byte
	seq := fmt.bprintf(seq_buf[:], "%d", expected)
	callback := on_object_meta_target_ack
	if source { callback = on_object_meta_source_ack }
	_, err := publish_until(p.c, subject, wire, callback, p, p.deadline,
		{{"Nats-Rollup", "sub"}, {"Nats-Expected-Last-Subject-Sequence", seq}}, "", p.stream)
	if err != .None { finish_object(p, err); return }
	if source { p.meta_update.result.source = .Unconfirmed }
	else { p.meta_update.result.target = .Unconfirmed }
}

@(private)
check_object_meta_ack :: proc(p: ^Object_Operation, ack: Pub_Ack, err: Error, state: ^Object_Meta_Write) -> Object_Store_Error {
	if err != nil {
		// These 503s explicitly report a resource check or store refusal.
		if api, ok := err.(API_Error); ok && (api.code < 500 || api.code == 503 && (api.err_code == 10023 || api.err_code == 10077)) {
			state^ = .Rejected
		}
		return object_error(err)
	}
	if ack.duplicate || ack.sequence <= max(p.revision, p.meta_update.target_previous, p.meta_update.result.target_revision) { return Client_Error.Invalid_Response }
	state^ = .Confirmed
	return nil
}

@(private)
on_object_meta_target_ack :: proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
	p := (^Object_Operation)(data)
	r := &p.meta_update.result
	if failure := check_object_meta_ack(p, ack, err, &r.target); failure != nil { finish_object(p, failure); return }
	r.target_revision = ack.sequence
	r.info = p.info
	r.info.mtime = "" // The broker timestamp is available on readback.
	if p.name == p.info.name { finish_object(p, nil); return }
	// Go can purge chunks referenced by a tombstone when deleting the old name.
	random: [16]byte
	crypto.rand_bytes(random[:])
	nuid := string(hex.encode(random[:], allocator = mem.dynamic_arena_allocator(&p.arena)))
	options: Maybe(Object_Options)
	if current, present := p.info.options.?; present && current.link != nil { options = current }
	publish_object_meta_update(p, {name = p.name, bucket = p.bucket, nuid = nuid, deleted = true, options = options}, p.meta_subject, p.revision, true)
}

@(private)
on_object_meta_source_ack :: proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
	p := (^Object_Operation)(data)
	r := &p.meta_update.result
	if failure := check_object_meta_ack(p, ack, err, &r.source); failure != nil { finish_object(p, failure); return }
	r.source_revision = ack.sequence
	finish_object(p, nil)
}
