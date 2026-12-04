package jetstream

import "../nats"
import "core:encoding/base64"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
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
	num_replicas: int, // Zero defaults to one on create and retains the current count on update.
	// Unset options retain their current values on update.
	description: Maybe(string),
	placement: Maybe(Stream_Placement), // Local cluster/tags; an empty value clears placement.
	republish: Maybe(Stream_Republish), // An empty value disables republishing.
	compression: Maybe(bool), // S2 when true.
	metadata: Maybe(map[string]string), // Replaces application metadata; an empty map clears it.
	limit_marker_ttl: Maybe(time.Duration), // Positive enables message TTLs; zero clears just the marker TTL.
	allow_msg_ttl: Maybe(bool), // Explicit opt-in without markers; once enabled, cannot be disabled.
	mirror: Maybe(KV_Origin), // Creation only. Writes issued through the mirror target its origin.
	sources: []KV_Origin, // Creation only. Source messages are rewritten to this bucket's key subjects.
}

// Copyable handle; owns its name and does not retain a Connection.
Bucket :: distinct Bucket_State
@(private) Bucket_State :: struct {
	name_bytes: [KV_MAX_BUCKET]byte,
	name_len: int,
	max_value: int,
	direct, allow_ttl: bool,
	read_name, write_name: [KV_MAX_BUCKET]byte,
	read_len, write_len: int,
	route: Route,
	write_route: Route,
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

// A topology requires STREAM.INFO access to each origin. Serialize topology
// changes and deletion/recreation; origin validation is not a broker transaction.
bucket_create :: proc(c: ^nats.Connection, config: Bucket_Config, handler: Bucket_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_bucket_config(config) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	deadline := time.tick_add(time.tick_now(), timeout)
	p := Bucket_Open{handler = handler, data = data, allocator = context.allocator, route = route}
	p.name_len = copy(p.name[:], config.name)
	wire := bucket_config_wire(config)
	topology := kv_topology_config(config)
	payload, err := bucket_create_payload(wire, config.name, topology.mirror != nil)
	if err != nil { return .Invalid_Argument }
	check_ttl := wire.allow_msg_ttl.? or_else false
	if topology.mirror == nil && len(topology.sources) == 0 {
		defer delete(payload)
		return start_bucket_config_request(c, p, payload, deadline, "CREATE", check_ttl)
	}
	Pending :: struct { target: Bucket_Open, payload: []byte, deadline: time.Tick, check_ttl: bool }
	pending := new_clone(Pending{p, payload, deadline, check_ttl})
	start_err := check_kv_origins(c, Bucket{name_bytes = p.name, name_len = p.name_len, route = route}, topology, deadline,
		proc(c: ^nats.Connection, _: Bucket, topology: KV_Topology, err: Error, data: rawptr) {
		p := (^Pending)(data)
		defer free(p, p.target.allocator)
		defer delete(p.payload, p.target.allocator)
		result := err
		if result == nil {
			fields, marshal_err := json.marshal(topology)
			defer delete(fields)
			if marshal_err != nil { result = nats.Error.Invalid_Argument }
			else {
				payload := fmt.aprintf("%s,%s", string(p.payload[:len(p.payload) - 1]), string(fields[1:]))
				defer delete(payload)
				if next := start_bucket_config_request(c, p.target, transmute([]byte)payload, p.deadline, "CREATE", p.check_ttl); next != .None { result = next }
			}
		}
		if result != nil { p.target.handler(c, {}, result, p.target.data) }
	}, pending, build = true)
	if start_err == nil { return .None }
	delete(payload)
	free(pending)
	if err, ok := start_err.(nats.Error); ok { return err }
	return .Invalid_Argument
}

@(private)
valid_bucket_config :: proc(config: Bucket_Config) -> bool {
	return valid_kv_name(config.name, true) && config.history >= 0 && config.history <= 64 && config.ttl >= 0 &&
		config.max_bytes >= -1 && config.max_value_size <= KV_MAX_VALUE &&
		(config.max_value_size == 0 || config.max_value_size >= KV_HEADER_ROOM) &&
		config.num_replicas >= 0 && config.num_replicas <= 5 &&
		valid_stream_options(config.republish, config.allow_msg_ttl, config.limit_marker_ttl) && valid_kv_origins(config)
}

bucket_open :: proc(c: ^nats.Connection, name: string, handler: Bucket_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_kv_name(name, true) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	p := new_clone(Bucket_Open{handler = handler, data = data, allocator = context.allocator,
		deadline = time.tick_add(time.tick_now(), timeout), route = route})
	p.name_len = copy(p.name[:], name)
	_, err := rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.INFO.KV_%s", name), nil, on_bucket_info, p, p.deadline)
	if err != .None { free(p) }
	return err
}

bucket_delete :: proc(c: ^nats.Connection, name: string, handler: Delete_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_kv_name(name, true) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	buf: [256]byte
	p := new_clone(struct { handler: Delete_Handler, data: rawptr }{handler, data})
	_, err := stream_delete(c, fmt.bprintf(buf[:], "KV_%s", name), proc(c: ^nats.Connection, result: Delete_Result, err: Error, data: rawptr) {
		p := (^struct { handler: Delete_Handler, data: rawptr })(data)
		defer free(p)
		p.handler(c, result, kv_error(err), p.data)
	}, p, timeout, route)
	if err != .None { free(p) }
	return err
}

@(private) Bucket_Open :: struct {
	name: [KV_MAX_BUCKET]byte,
	name_len: int,
	handler: Bucket_Handler,
	data: rawptr,
	allocator: mem.Allocator,
	deadline: time.Tick,
	bucket: Bucket,
	route: Route,
}

@(private)
on_bucket_info :: proc(c: ^nats.Connection, info: Stream_Info, err: Error, data: rawptr) {
	p := (^Bucket_Open)(data)
	if err != nil { finish_bucket_open(c, kv_error(err), p); return }
	bucket, valid := bucket_from_info(info, p.name, p.name_len)
	if !valid { finish_bucket_open(c, KV_Error.Bad_Bucket, p); return }
	p.bucket = bucket
	p.bucket.route = p.route
	if info.config.mirror != nil || len(info.config.sources) != 0 {
		if start_err := check_kv_origins(c, p.bucket, {info.config.mirror, info.config.sources}, p.deadline,
			proc(c: ^nats.Connection, bucket: Bucket, _: KV_Topology, err: Error, data: rawptr) {
				p := (^Bucket_Open)(data)
				p.bucket = bucket
				finish_bucket_open(c, err, p)
			}, p); start_err != nil {
			finish_bucket_open(c, start_err, p)
		}
		return
	}
	finish_bucket_open(c, nil, p)
}

@(private)
finish_bucket_open :: proc(c: ^nats.Connection, err: Error, data: rawptr) {
	p := (^Bucket_Open)(data)
	defer free(p, p.allocator)
	bucket := p.bucket if err == nil else Bucket{}
	p.handler(c, bucket, err, p.data)
}

@(private)
bucket_from_info :: proc(info: Stream_Info, name_bytes: [KV_MAX_BUCKET]byte, name_len: int) -> (Bucket, bool) {
	bytes := name_bytes
	name := string(bytes[:name_len])
	buf, filter_buf: [256]byte
	w := info.config
	bounded := w.max_msg_size > 0 && w.max_msg_size <= KV_MAX_STORED
	if w.name != fmt.bprintf(buf[:], "KV_%s", name) || w.retention != "limits" ||
	   w.max_msgs_per_subject < 1 || w.max_msgs_per_subject > 64 || !w.allow_rollup_hdrs || w.sealed || w.no_ack ||
	   w.subject_transform != nil || w.allow_msg_counter ||
	   (bounded && w.max_msg_size < KV_HEADER_ROOM) || (!bounded && !w.allow_direct) {
		return {}, false
	}
	bucket := Bucket{name_bytes = name_bytes, name_len = name_len, allow_ttl = w.allow_msg_ttl,
		max_value = min(int(w.max_msg_size), KV_MAX_VALUE) if bounded else KV_MAX_VALUE, direct = !bounded}
	if mirror, ok := w.mirror.?; ok {
		origin, valid := kv_origin_bucket(mirror)
		if !valid || !valid_kv_edge_name(mirror, origin, name) || len(w.subjects) != 0 || len(w.sources) != 0 { return {}, false }
	} else {
		if len(w.subjects) != 1 || w.subjects[0] != fmt.bprintf(filter_buf[:], "$KV.%s.>", name) { return {}, false }
		for source in w.sources {
			origin, valid := kv_origin_bucket(source)
			if !valid || !valid_kv_edge_name(source, origin, name) { return {}, false }
		}
	}
	return bucket, true
}

@(private)
kv_read_namespace :: proc(b: ^Bucket) -> string {
	return string(b.read_name[:b.read_len]) if b.read_len != 0 else string(b.name_bytes[:b.name_len])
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
	deadline: time.Tick,
	route: Route,
}

@(private)
kv_get :: proc(c: ^nats.Connection, bucket: Bucket, key: string, revision: u64, handler: KV_Get_Handler,
	data: rawptr, deadline: time.Tick, lookup_origin := false) -> nats.Error {
	if bucket.name_len == 0 || !valid_kv_name(key, false) || handler == nil { return .Invalid_Argument }
	b := bucket
	name := string(b.name_bytes[:b.name_len])
	subject_name := kv_read_namespace(&b)
	direct := b.direct
	route := b.route
	if lookup_origin && b.write_len != 0 {
		name = string(b.write_name[:b.write_len])
		subject_name, direct, route = name, false, b.write_route
	}
	p := new_clone(KV_Read{handler, data, fmt.aprintf("$KV.%s.%s", subject_name, key), fmt.aprintf("KV_%s", name), revision, deadline, route})
	err := start_kv_read(c, p, direct)
	if err != .None { free_kv_read(p) }
	return err
}

@(private)
start_kv_read :: proc(c: ^nats.Connection, p: ^KV_Read, direct: bool) -> nats.Error {
	target := api_subject(&Routed_Subject_Buffer{}, p.route, "%s.%s", "DIRECT.GET" if direct else "STREAM.MSG.GET", p.stream)
	payload, json_err := json.marshal(struct {
		last_by_subj: string `json:",omitempty"`,
		seq: u64 `json:",omitempty"`,
	}{p.subject if p.revision == 0 else "", p.revision})
	defer delete(payload)
	if json_err != nil { return .Invalid_Argument }
	err: nats.Error
	if direct { _, err = nats.request_until(c, target, payload, p.deadline, on_kv_direct, p) }
	else { _, err = rpc_until(Stored_KV_Response, c, target, payload, on_kv_stored, p, p.deadline) }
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
	owned := true
	defer { if owned { free_kv_read(p) } }
	if err != .None { p.handler(c, {}, err, p.data); return }
	if status, found := wire_status(msg); found {
		if status.code == 404 && (status.description == "No Messages" || status.description == "Message Not Found") {
			// A mirror can answer the origin's Direct Get and report a false miss.
			start_err := start_kv_read(c, p, false)
			if start_err == .None { owned = false } else { p.handler(c, {}, start_err, p.data) }
		}
		else { p.handler(c, {}, status, p.data) }
		return
	}
	stream, subject, revision, created, valid := direct_message_metadata(msg)
	if !valid { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
	if stream != p.stream {
		start_err := start_kv_read(c, p, false)
		if start_err == .None { owned = false } else { p.handler(c, {}, start_err, p.data) }
		return
	}
	finish_kv_read(c, p, subject, revision, created, msg)
}

@(private)
direct_message_metadata :: proc(msg: nats.Message) -> (stream, subject: string, revision: u64, created: string, valid: bool) {
	// Stored headers and broker metadata share the same block. Never accept
	// metadata from a partial block or an ambiguous sequence or subject.
	sequence: string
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
	var_ok: bool
	revision, var_ok = strconv.parse_u64(sequence, 10)
	buf: [20]byte
	valid = !invalid && stream != "" && var_ok && sequence == fmt.bprintf(buf[:], "%d", revision) && valid_rfc3339_nano(created)
	return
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
	return kv_mutate(c, bucket, key, value, .Put, revision, handler, data, timeout)
}

delete_key :: proc(c: ^nats.Connection, bucket: Bucket, key: string, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, revision: Maybe(u64) = nil) -> nats.Error {
	return kv_mutate(c, bucket, key, nil, .Delete, revision, handler, data, timeout)
}

purge :: proc(c: ^nats.Connection, bucket: Bucket, key: string, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, revision: Maybe(u64) = nil, ttl: time.Duration = 0) -> nats.Error {
	return kv_mutate(c, bucket, key, nil, .Purge, revision, handler, data, timeout, ttl)
}

@(private)
kv_mutate :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, operation: KV_Operation,
	revision: Maybe(u64), handler: KV_Write_Handler, data: rawptr, timeout: time.Duration, ttl: time.Duration = 0) -> nats.Error {
	if timeout <= 0 || handler == nil { return .Invalid_Argument }
	p := new_clone(struct { handler: KV_Write_Handler, data: rawptr }{handler, data})
	err := kv_publish(c, bucket, key, value, operation, revision, proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^struct { handler: KV_Write_Handler, data: rawptr })(data)
		defer free(p)
		p.handler(c, ack.sequence, kv_error(err), p.data)
	}, p, time.tick_add(time.tick_now(), timeout), ttl)
	if err != .None { free(p) }
	return err
}

@(private)
kv_publish :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, operation: KV_Operation,
	revision: Maybe(u64), handler: Publish_Handler, data: rawptr, deadline: time.Tick, ttl: time.Duration = 0) -> nats.Error {
	if bucket.name_len == 0 || !valid_kv_name(key, false) { return .Invalid_Argument }
	if ttl != 0 && (ttl < time.Second || !bucket.allow_ttl) { return .Invalid_Argument }
	if len(value) > bucket.max_value { return .Payload_Too_Large }
	headers: [4]nats.Header
	n := 0
	if operation != .Put { headers[n] = {"KV-Operation", "DEL" if operation == .Delete else "PURGE"}; n += 1 }
	if operation == .Purge { headers[n] = {"Nats-Rollup", "sub"}; n += 1 }
	seq_buf: [32]byte
	if seq, has_seq := revision.?; has_seq {
		headers[n] = {"Nats-Expected-Last-Subject-Sequence", fmt.bprintf(seq_buf[:], "%d", seq)}
		n += 1
	}
	ttl_buf: [24]byte
	if ttl != 0 {
		// Keep the compact legacy encoding for whole seconds: headers count
		// toward the broker's message size limit.
		ttl_text := fmt.bprintf(ttl_buf[:], "%d", i64(ttl / time.Second)) if ttl % time.Second == 0 else
			fmt.bprintf(ttl_buf[:], "%dns", i64(ttl))
		headers[n] = {"Nats-TTL", ttl_text}
		n += 1
	}
	b := bucket
	name := string(b.name_bytes[:b.name_len])
	route := b.route
	if b.write_len != 0 { name, route = string(b.write_name[:b.write_len]), b.write_route }
	stream_buf: [128]byte
	subject_buf: Routed_Subject_Buffer
	subject := api_subject(&subject_buf, route, "$KV.%s.%s", name, key) if route.length != 0 else
		fmt.bprintf(subject_buf[:], "$KV.%s.%s", name, key)
	_, err := publish_until(c, subject, value, handler, data, deadline,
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
	ttl: time.Duration,
}

create :: proc(c: ^nats.Connection, bucket: Bucket, key: string, value: []byte, handler: KV_Write_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, ttl: time.Duration = 0) -> nats.Error {
	if timeout <= 0 || handler == nil || bucket.name_len == 0 || !valid_kv_name(key, false) { return .Invalid_Argument }
	if len(value) > bucket.max_value { return .Payload_Too_Large }
	deadline := time.tick_add(time.tick_now(), timeout)
	p := new_clone(KV_Create{bucket, strings.clone(key), slice.clone(value), deadline, handler, data, ttl})
	err := kv_publish(c, bucket, key, value, .Put, u64(0), proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^KV_Create)(data)
		api, ok := err.(API_Error)
		// 10164 is an in-flight CAS, not a committed revision to look up.
		if !ok || api.err_code != 10071 { finish_kv_create(c, p, ack.sequence, kv_error(err)); return }
		start_err := kv_get(c, p.bucket, p.key, 0, on_create_lookup, p, p.deadline, lookup_origin = true)
		if start_err != .None { finish_kv_create(c, p, 0, start_err) }
	}, p, p.deadline, p.ttl)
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
	}, p, p.deadline, p.ttl)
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
