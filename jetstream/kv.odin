package jetstream

import "../nats"
import "core:encoding/base64"
import "core:encoding/json"
import "core:fmt"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:time"

KV_MAX_VALUE :: 512 * 1024
KV_MAX_KEY :: 512
@(private) KV_MAX_BUCKET :: 125 // KV_ prefix fits the stream-name limit.
@(private) KV_HEADER_ROOM :: 320 // Expected stream, CAS and marker headers, even at maximum name/sequence lengths.
@(private) KV_MAX_STORED :: KV_MAX_VALUE + KV_HEADER_ROOM

KV_Error :: enum { Bucket_Not_Found, Bucket_Exists, Bad_Bucket, Key_Not_Found, Key_Deleted, Key_Exists, Revision_Mismatch }
Bucket_Config :: struct {
	name: string,
	storage: Storage,
	history: int,
	ttl: time.Duration,
	max_bytes, max_value_size: i64,
}

// Copyable handle; owns its name and does not retain a Connection.
Bucket :: distinct Bucket_State
@(private) Bucket_State :: struct {
	name_bytes: [KV_MAX_BUCKET]byte,
	name_len: int,
	max_value: int,
	direct: bool,
}

KV_Operation :: enum { Put, Delete, Purge }
KV_Entry :: struct {
	value: []byte,
	revision: u64,
	created: string, // RFC3339 timestamp from the broker.
	operation: KV_Operation,
}

Bucket_Handler :: #type proc(c: ^nats.Connection, bucket: Bucket, err: Error, data: rawptr)
KV_Get_Handler :: #type proc(c: ^nats.Connection, entry: KV_Entry, err: Error, data: rawptr)
KV_Write_Handler :: #type proc(c: ^nats.Connection, revision: u64, err: Error, data: rawptr)

bucket_create :: proc(c: ^nats.Connection, config: Bucket_Config, handler: Bucket_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if !valid_kv_name(config.name, true) || config.history < 0 || config.history > 64 || config.ttl < 0 ||
	   config.max_bytes < -1 || config.max_value_size > KV_MAX_VALUE ||
	   (config.max_value_size != 0 && config.max_value_size < KV_HEADER_ROOM) ||
	   handler == nil || timeout <= 0 { return .Invalid_Argument }
	buf: [256]byte
	subject_buf: [256]byte
	stream := fmt.bprintf(buf[:], "KV_%s", config.name)
	filter := fmt.bprintf(subject_buf[:], "$KV.%s.>", config.name)
	p := new_clone(Bucket_Open{handler = handler, data = data})
	p.name_len = copy(p.name[:], config.name)
	_, err := stream_create(c, {name = stream, subjects = {filter}, storage = config.storage,
		max_bytes = config.max_bytes, max_age = config.ttl, max_msgs_per_subject = i64(max(1, config.history)),
		max_msg_size = config.max_value_size if config.max_value_size != 0 else KV_MAX_STORED,
		duplicate_window = min(config.ttl, 2 * time.Minute), discard_new = true, allow_rollup = true,
		deny_delete = true, allow_direct = true}, on_bucket_info, p, timeout)
	if err != .None { free(p) }
	return err
}

bucket_open :: proc(c: ^nats.Connection, name: string, handler: Bucket_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if !valid_kv_name(name, true) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	buf: [256]byte
	p := new_clone(Bucket_Open{handler = handler, data = data})
	p.name_len = copy(p.name[:], name)
	_, err := stream_info(c, fmt.bprintf(buf[:], "KV_%s", name), on_bucket_info, p, timeout)
	if err != .None { free(p) }
	return err
}

bucket_delete :: proc(c: ^nats.Connection, name: string, handler: Delete_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if !valid_kv_name(name, true) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	buf: [256]byte
	p := new_clone(struct { handler: Delete_Handler, data: rawptr }{handler, data})
	_, err := stream_delete(c, fmt.bprintf(buf[:], "KV_%s", name), proc(c: ^nats.Connection, result: Delete_Result, err: Error, data: rawptr) {
		p := (^struct { handler: Delete_Handler, data: rawptr })(data)
		defer free(p)
		p.handler(c, result, kv_error(err), p.data)
	}, p, timeout)
	if err != .None { free(p) }
	return err
}

@(private) Bucket_Open :: struct {
	name: [KV_MAX_BUCKET]byte,
	name_len: int,
	handler: Bucket_Handler,
	data: rawptr,
}

@(private)
on_bucket_info :: proc(c: ^nats.Connection, info: Stream_Info, err: Error, data: rawptr) {
	p := (^Bucket_Open)(data)
	defer free(p)
	if err != nil { p.handler(c, {}, kv_error(err), p.data); return }
	name := string(p.name[:p.name_len])
	buf, filter_buf: [256]byte
	w := info.config
	bounded := w.max_msg_size > 0 && w.max_msg_size <= KV_MAX_STORED
	if w.name != fmt.bprintf(buf[:], "KV_%s", name) || len(w.subjects) != 1 ||
	   w.subjects[0] != fmt.bprintf(filter_buf[:], "$KV.%s.>", name) || w.retention != "limits" ||
	   w.max_msgs_per_subject < 1 || w.max_msgs_per_subject > 64 || !w.allow_rollup_hdrs || w.sealed || w.no_ack ||
	   w.mirror != nil || len(w.sources) != 0 || w.subject_transform != nil ||
	   (bounded && w.max_msg_size < KV_HEADER_ROOM) || (!bounded && !w.allow_direct) {
		p.handler(c, {}, KV_Error.Bad_Bucket, p.data)
		return
	}
	p.handler(c, {p.name, p.name_len, min(int(w.max_msg_size), KV_MAX_VALUE) if bounded else KV_MAX_VALUE, !bounded}, nil, p.data)
}

get :: proc(c: ^nats.Connection, bucket: Bucket, key: string, handler: KV_Get_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if timeout <= 0 { return .Invalid_Argument }
	return kv_get(c, bucket, key, 0, handler, data, time.tick_add(time.tick_now(), timeout))
}

get_revision :: proc(c: ^nats.Connection, bucket: Bucket, key: string, revision: u64, handler: KV_Get_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if revision == 0 || timeout <= 0 { return .Invalid_Argument }
	return kv_get(c, bucket, key, revision, handler, data, time.tick_add(time.tick_now(), timeout))
}

@(private) Stored_KV_Response :: struct {
	message: struct { subject, data, hdrs, time: string, seq: u64 },
}
@(private) KV_Read :: struct {
	handler: KV_Get_Handler,
	data: rawptr,
	subject, stream: string,
	revision: u64,
}

@(private)
kv_get :: proc(c: ^nats.Connection, bucket: Bucket, key: string, revision: u64, handler: KV_Get_Handler,
	data: rawptr, deadline: time.Tick) -> nats.Error {
	if bucket.name_len == 0 || !valid_kv_name(key, false) || handler == nil { return .Invalid_Argument }
	b := bucket
	name := string(b.name_bytes[:b.name_len])
	buf: [256]byte
	target := fmt.bprintf(buf[:], "$JS.API.%s.KV_%s", "DIRECT.GET" if bucket.direct else "STREAM.MSG.GET", name)
	p := new_clone(KV_Read{handler, data, fmt.aprintf("$KV.%s.%s", name, key), fmt.aprintf("KV_%s", name), revision})
	payload, json_err := json.marshal(struct {
		last_by_subj: string `json:",omitempty"`,
		seq: u64 `json:",omitempty"`,
	}{p.subject if revision == 0 else "", revision})
	defer delete(payload)
	if json_err != nil { free_kv_read(p); return .Invalid_Argument }
	err: nats.Error
	if bucket.direct {
		_, err = nats.request_until(c, target, payload, deadline, on_kv_direct, p)
	} else {
		_, err = rpc_until(Stored_KV_Response, c, target, payload, on_kv_stored, p, deadline)
	}
	if err != .None { free_kv_read(p) }
	return err
}

@(private)
free_kv_read :: proc(p: ^KV_Read) {
	delete(p.subject)
	delete(p.stream)
	free(p)
}

@(private)
on_kv_stored :: proc(c: ^nats.Connection, response: Stored_KV_Response, err: Error, data: rawptr) {
	p := (^KV_Read)(data)
	defer free_kv_read(p)
	if err != nil { p.handler(c, {}, kv_error(err), p.data); return }
	m := response.message
	value, value_err := base64.decode(m.data)
	defer delete(value)
	fields, fields_err := base64.decode(m.hdrs)
	defer delete(fields)
	msg := nats.Message{data = value, headers = string(fields)}
	if value_err != nil || fields_err != nil || !valid_kv_headers(msg) {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		return
	}
	finish_kv_read(c, p, m.subject, m.seq, m.time, msg)
}

@(private)
valid_kv_headers :: proc(msg: nats.Message) -> bool {
	if msg.headers == "" { return true }
	if !strings.has_prefix(msg.headers, "NATS/1.0\r\n") { return false }
	cursor := nats.header_fields(msg)
	for cursor != "\r\n" {
		if _, ok := next_kv_header(&cursor); !ok { return false }
	}
	return true
}

@(private)
next_kv_header :: proc(cursor: ^string) -> (nats.Header, bool) {
	field, ok := nats.next_header(cursor)
	return field, ok && !strings.contains_any(field.name, " \t\r\n") && !strings.contains_any(field.value, "\r\n")
}

@(private)
on_kv_direct :: proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
	p := (^KV_Read)(data)
	defer free_kv_read(p)
	if err != .None { p.handler(c, {}, err, p.data); return }
	if status, found := wire_status(msg); found {
		if status.code == 404 && (status.description == "No Messages" || status.description == "Message Not Found") {
			p.handler(c, {}, KV_Error.Key_Not_Found, p.data)
		}
		else { p.handler(c, {}, status, p.data) }
		return
	}
	// Stored headers and broker metadata share the same block. Never accept
	// metadata from a partial block or an ambiguous sequence or subject.
	stream, subject, sequence, created: string
	fields := nats.header_fields(msg)
	invalid := !strings.has_prefix(msg.headers, "NATS/1.0\r\n")
	for !invalid && fields != "\r\n" {
		field, ok := next_kv_header(&fields)
		if !ok {
			invalid = true
			break
		}
		field_value: ^string
		switch {
		case strings.equal_fold(field.name, "Nats-Stream"): field_value = &stream
		case strings.equal_fold(field.name, "Nats-Subject"): field_value = &subject
		case strings.equal_fold(field.name, "Nats-Sequence"): field_value = &sequence
		case strings.equal_fold(field.name, "Nats-Time-Stamp"): field_value = &created
		}
		if field_value == nil { continue }
		if field_value^ != "" || field.value == "" { invalid = true; break }
		field_value^ = field.value
	}
	revision, ok := strconv.parse_u64(sequence, 10)
	buf: [20]byte
	if invalid || stream != p.stream || !ok || sequence != fmt.bprintf(buf[:], "%d", revision) {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		return
	}
	finish_kv_read(c, p, subject, revision, created, msg)
}

@(private)
finish_kv_read :: proc(c: ^nats.Connection, p: ^KV_Read, subject: string, revision: u64, created: string, msg: nats.Message) {
	if subject == "" || revision == 0 || created == "" || (p.revision != 0 && revision != p.revision) {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		return
	}
	if subject != p.subject {
		err := Error(KV_Error.Key_Not_Found) if p.revision != 0 else Error(Client_Error.Invalid_Response)
		p.handler(c, {}, err, p.data)
		return
	}
	if len(msg.data) > KV_MAX_VALUE { p.handler(c, {}, nats.Error.Payload_Too_Large, p.data); return }
	operation, valid := kv_operation(msg)
	if !valid { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
	entry := KV_Entry{msg.data, revision, created, operation}
	if operation != .Put { p.handler(c, entry, KV_Error.Key_Deleted, p.data) }
	else { p.handler(c, entry, nil, p.data) }
}

@(private)
kv_operation :: proc(msg: nats.Message) -> (KV_Operation, bool) {
	if marker, found := nats.header_value(msg, "KV-Operation"); found {
		switch marker {
		case "DEL": return .Delete, true
		case "PURGE": return .Purge, true
		case: return .Put, false
		}
	} else if reason, has_reason := nats.header_value(msg, "Nats-Marker-Reason"); has_reason {
		switch reason {
		case "MaxAge", "Purge": return .Purge, true
		case "Remove": return .Delete, true
		}
	}
	return .Put, true
}

put :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	return kv_mutate(c, bucket, key, value, .Put, nil, handler, data, timeout)
}

update :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, revision: u64, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if revision == 0 { return .Invalid_Argument }
	return kv_mutate(c, bucket, key, value, .Put, revision, handler, data, timeout)
}

delete_key :: proc(c: ^nats.Connection, bucket: Bucket, key: string, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, revision: Maybe(u64) = nil) -> nats.Error {
	return kv_mutate(c, bucket, key, nil, .Delete, revision, handler, data, timeout)
}

purge :: proc(c: ^nats.Connection, bucket: Bucket, key: string, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, revision: Maybe(u64) = nil) -> nats.Error {
	return kv_mutate(c, bucket, key, nil, .Purge, revision, handler, data, timeout)
}

@(private)
kv_mutate :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, operation: KV_Operation,
	revision: Maybe(u64), handler: KV_Write_Handler, data: rawptr, timeout: time.Duration) -> nats.Error {
	if timeout <= 0 || handler == nil { return .Invalid_Argument }
	p := new_clone(struct { handler: KV_Write_Handler, data: rawptr }{handler, data})
	err := kv_publish(c, bucket, key, value, operation, revision, proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^struct { handler: KV_Write_Handler, data: rawptr })(data)
		defer free(p)
		p.handler(c, ack.sequence, kv_error(err), p.data)
	}, p, time.tick_add(time.tick_now(), timeout))
	if err != .None { free(p) }
	return err
}

@(private)
kv_publish :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, operation: KV_Operation,
	revision: Maybe(u64), handler: Publish_Handler, data: rawptr, deadline: time.Tick) -> nats.Error {
	if bucket.name_len == 0 || !valid_kv_name(key, false) { return .Invalid_Argument }
	if len(value) > bucket.max_value { return .Payload_Too_Large }
	headers: [3]nats.Header
	n := 0
	if operation != .Put { headers[n] = {"KV-Operation", "DEL" if operation == .Delete else "PURGE"}; n += 1 }
	if operation == .Purge { headers[n] = {"Nats-Rollup", "sub"}; n += 1 }
	seq_buf: [32]byte
	if seq, has_seq := revision.?; has_seq {
		headers[n] = {"Nats-Expected-Last-Subject-Sequence", fmt.bprintf(seq_buf[:], "%d", seq)}
		n += 1
	}
	b := bucket
	name := string(b.name_bytes[:b.name_len])
	stream_buf: [128]byte
	subject_buf: [KV_MAX_BUCKET + KV_MAX_KEY + 5]byte
	_, err := publish_until(c, fmt.bprintf(subject_buf[:], "$KV.%s.%s", name, key), value, handler, data, deadline,
		headers[:n], "", fmt.bprintf(stream_buf[:], "KV_%s", name))
	return err
}

@(private) KV_Create :: struct {
	bucket: Bucket,
	key: string,
	value: []byte,
	deadline: time.Tick,
	handler: KV_Write_Handler,
	data: rawptr,
}

create :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if timeout <= 0 || handler == nil || bucket.name_len == 0 || !valid_kv_name(key, false) { return .Invalid_Argument }
	if len(value) > bucket.max_value { return .Payload_Too_Large }
	deadline := time.tick_add(time.tick_now(), timeout)
	p := new_clone(KV_Create{bucket, strings.clone(key), slice.clone(value), deadline, handler, data})
	err := kv_publish(c, bucket, key, value, .Put, u64(0), proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^KV_Create)(data)
		api, ok := err.(API_Error)
		// 10164 is an in-flight CAS, not a committed revision to look up.
		if !ok || api.err_code != 10071 { finish_kv_create(c, p, ack.sequence, kv_error(err)); return }
		start_err := kv_get(c, p.bucket, p.key, 0, on_create_lookup, p, p.deadline)
		if start_err != .None { finish_kv_create(c, p, 0, start_err) }
	}, p, p.deadline)
	if err != .None { free_kv_create(p) }
	return err
}

@(private)
on_create_lookup :: proc(c: ^nats.Connection, entry: KV_Entry, err: Error, data: rawptr) {
	p := (^KV_Create)(data)
	if err != Error(KV_Error.Key_Deleted) {
		result := err
		if err == nil { result = KV_Error.Key_Exists }
		else if err == Error(KV_Error.Key_Not_Found) { result = KV_Error.Revision_Mismatch }
		finish_kv_create(c, p, 0, result)
		return
	}
	start_err := kv_publish(c, p.bucket, p.key, p.value, .Put, entry.revision, proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		finish_kv_create(c, (^KV_Create)(data), ack.sequence, kv_error(err))
	}, p, p.deadline)
	if start_err != .None { finish_kv_create(c, p, 0, start_err) }
}

@(private)
finish_kv_create :: proc(c: ^nats.Connection, p: ^KV_Create, revision: u64, err: Error) {
	defer free_kv_create(p)
	p.handler(c, revision, err, p.data)
}

@(private)
free_kv_create :: proc(p: ^KV_Create) {
	delete(p.key)
	delete(p.value)
	free(p)
}

@(private)
kv_error :: proc(err: Error) -> Error {
	if api, ok := err.(API_Error); ok {
		switch api.err_code {
		case 10037: return KV_Error.Key_Not_Found
		case 10058: return KV_Error.Bucket_Exists
		case 10059: return KV_Error.Bucket_Not_Found
		case 10071, 10164: return KV_Error.Revision_Mismatch
		}
	}
	return err
}

@(private)
valid_kv_name :: proc(s: string, bucket: bool) -> bool {
	if len(s) == 0 || len(s) > (KV_MAX_BUCKET if bucket else KV_MAX_KEY) { return false }
	for i in 0..<len(s) {
		switch s[i] {
		case 'a'..='z', 'A'..='Z', '0'..='9', '-', '_':
		case '/', '=': if bucket { return false }
		case '.': if bucket || i == 0 || i == len(s) - 1 || s[i - 1] == '.' { return false }
		case: return false
		}
	}
	return true
}
