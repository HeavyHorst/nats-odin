package jetstream

import "../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:time"

// A nil Error means success. Descriptions and response fields are borrowed
// until the callback returns. Start errors never invoke a callback.
Error :: union { nats.Error, API_Error, Status, Client_Error, KV_Error }
API_Error :: struct { code, err_code: int, description: string }
Status :: struct { code: int, description: string }
Client_Error :: enum { Invalid_Response }
DEFAULT_TIMEOUT :: 5 * time.Second

Storage :: enum { File, Memory }
Stream_Config :: struct {
	name: string,
	subjects: []string,
	storage: Storage,
	max_msgs, max_bytes: i64,
	max_age, duplicate_window: time.Duration,
	max_msgs_per_subject, max_msg_size: i64,
	discard_new, allow_rollup, deny_delete, allow_direct: bool,
}
Stream_Info :: struct {
	config: struct {
		name, storage, retention: string,
		subjects: []string,
		max_msgs_per_subject, max_msg_size: i64,
		allow_direct, allow_rollup_hdrs, sealed, no_ack: bool,
		mirror: Maybe(struct { name: string }),
		sources: []struct { name: string },
		subject_transform: Maybe(struct { src, dest: string }),
	},
	state: struct { messages, bytes, first_seq, last_seq: u64 },
}
Consumer_Config :: struct {
	name, filter_subject: string,
	ack_wait: time.Duration,
	max_deliver: int,
}
Consumer_Info :: struct {
	stream_name, name: string,
	num_ack_pending, num_pending, num_redelivered: u64,
}
Pub_Ack :: struct {
	stream: string,
	sequence: u64 `json:"seq"`,
	duplicate: bool,
}
Delete_Result :: struct { success: bool }

Stream_Handler :: #type proc(c: ^nats.Connection, value: Stream_Info, err: Error, data: rawptr)
Consumer_Handler :: #type proc(c: ^nats.Connection, value: Consumer_Info, err: Error, data: rawptr)
Publish_Handler :: #type proc(c: ^nats.Connection, value: Pub_Ack, err: Error, data: rawptr)
Delete_Handler :: #type proc(c: ^nats.Connection, value: Delete_Result, err: Error, data: rawptr)

stream_create :: proc(c: ^nats.Connection, config: Stream_Config, handler: Stream_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_name(config.name) || len(config.subjects) == 0 || len(config.subjects) > 128 ||
	   config.max_msgs < -1 || config.max_bytes < -1 || config.max_age < 0 || config.duplicate_window < 0 ||
	   config.max_msgs_per_subject < -1 || config.max_msg_size < -1 || config.max_msg_size > i64(max(i32)) { return 0, .Invalid_Argument }
	for subject in config.subjects { if !valid_filter(subject) { return 0, .Invalid_Argument } }
	wire: struct {
		name, storage: string,
		subjects: []string,
		max_msgs: i64 `json:",omitempty"`,
		max_bytes: i64 `json:",omitempty"`,
		max_age: i64 `json:",omitempty"`,
		duplicate_window: i64 `json:",omitempty"`,
		num_replicas: int,
		max_msgs_per_subject, max_msg_size: i64 `json:",omitempty"`,
		discard: string `json:",omitempty"`,
		allow_rollup_hdrs, deny_delete, allow_direct: bool `json:",omitempty"`,
	} = {config.name, "memory" if config.storage == .Memory else "file", config.subjects,
	     config.max_msgs, config.max_bytes, i64(config.max_age), i64(config.duplicate_window), 1,
	     config.max_msgs_per_subject, config.max_msg_size, "new" if config.discard_new else "",
	     config.allow_rollup, config.deny_delete, config.allow_direct}
	buf: [256]byte
	return control(Stream_Info, c, fmt.bprintf(buf[:], "$JS.API.STREAM.CREATE.%s", config.name), wire, handler, data, timeout)
}

stream_info :: proc(c: ^nats.Connection, stream: string, handler: Stream_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) { return 0, .Invalid_Argument }
	buf: [256]byte
	return rpc(Stream_Info, c, fmt.bprintf(buf[:], "$JS.API.STREAM.INFO.%s", stream), nil, handler, data, timeout)
}

stream_delete :: proc(c: ^nats.Connection, stream: string, handler: Delete_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) { return 0, .Invalid_Argument }
	buf: [256]byte
	return rpc(Delete_Result, c, fmt.bprintf(buf[:], "$JS.API.STREAM.DELETE.%s", stream), nil, handler, data, timeout)
}

consumer_create :: proc(c: ^nats.Connection, stream: string, config: Consumer_Config, handler: Consumer_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(config.name) || config.ack_wait < 0 || config.max_deliver < -1 ||
	   (config.filter_subject != "" && !valid_filter(config.filter_subject)) { return 0, .Invalid_Argument }
	wire: struct {
		stream_name, action: string,
		config: struct {
			name, durable_name, ack_policy: string,
			filter_subject: string `json:",omitempty"`,
			ack_wait: i64 `json:",omitempty"`,
			max_deliver: int `json:",omitempty"`,
		},
	} = {stream, "create", {config.name, config.name, "explicit", config.filter_subject, i64(config.ack_wait), config.max_deliver}}
	buf: [320]byte
	subject := fmt.bprintf(buf[:], "$JS.API.CONSUMER.CREATE.%s.%s", stream, config.name)
	return control(Consumer_Info, c, subject, wire, handler, data, timeout)
}

consumer_info :: proc(c: ^nats.Connection, stream, consumer: string, handler: Consumer_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	buf: [320]byte
	return rpc(Consumer_Info, c, fmt.bprintf(buf[:], "$JS.API.CONSUMER.INFO.%s.%s", stream, consumer), nil, handler, data, timeout)
}

consumer_delete :: proc(c: ^nats.Connection, stream, consumer: string, handler: Delete_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	buf: [320]byte
	return rpc(Delete_Result, c, fmt.bprintf(buf[:], "$JS.API.CONSUMER.DELETE.%s.%s", stream, consumer), nil, handler, data, timeout)
}

publish :: proc(c: ^nats.Connection, subject: string, payload: []byte, handler: Publish_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, headers: []nats.Header = nil, msg_id := "", expected_stream := "") -> (nats.Request_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return publish_until(c, subject, payload, handler, data, time.tick_add(time.tick_now(), timeout), headers, msg_id, expected_stream)
}

@(private)
publish_until :: proc(c: ^nats.Connection, subject: string, payload: []byte, handler: Publish_Handler,
	data: rawptr, deadline: time.Tick, headers: []nats.Header, msg_id, expected_stream: string) -> (nats.Request_ID, nats.Error) {
	if len(headers) > 128 || (expected_stream != "" && !valid_name(expected_stream)) { return 0, .Invalid_Argument }
	fields: [130]nats.Header
	n := copy(fields[:], headers)
	for header in headers {
		if strings.equal_fold(header.name, "Nats-Msg-Id") || strings.equal_fold(header.name, "Nats-Expected-Stream") { return 0, .Invalid_Argument }
	}
	if msg_id != "" { fields[n] = {"Nats-Msg-Id", msg_id}; n += 1 }
	if expected_stream != "" { fields[n] = {"Nats-Expected-Stream", expected_stream}; n += 1 }
	return rpc_until(Pub_Ack, c, subject, payload, handler, data, deadline, fields[:n], expected_stream)
}

@(private)
RPC :: struct($T: typeid) {
	handler: proc(^nats.Connection, T, Error, rawptr),
	data: rawptr,
	expected_stream: string,
}

@(private)
control :: proc($T: typeid, c: ^nats.Connection, subject: string, value: any,
	handler: proc(^nats.Connection, T, Error, rawptr), data: rawptr, timeout: time.Duration) -> (nats.Request_ID, nats.Error) {
	payload, err := json.marshal(value)
	if err != nil { return 0, .Invalid_Argument }
	defer delete(payload)
	return rpc(T, c, subject, payload, handler, data, timeout)
}

@(private)
rpc :: proc($T: typeid, c: ^nats.Connection, subject: string, payload: []byte,
	handler: proc(^nats.Connection, T, Error, rawptr), data: rawptr, timeout: time.Duration,
	headers: []nats.Header = nil, expected_stream := "") -> (nats.Request_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return rpc_until(T, c, subject, payload, handler, data, time.tick_add(time.tick_now(), timeout), headers, expected_stream)
}

@(private)
rpc_until :: proc($T: typeid, c: ^nats.Connection, subject: string, payload: []byte,
	handler: proc(^nats.Connection, T, Error, rawptr), data: rawptr, deadline: time.Tick,
	headers: []nats.Header = nil, expected_stream := "") -> (nats.Request_ID, nats.Error) {
	if handler == nil { return 0, .Invalid_Argument }
	p := new_clone(RPC(T){handler, data, strings.clone(expected_stream)})
	id, err := nats.request_until(c, subject, payload, deadline, proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
		p := (^RPC(T))(data)^
		free((^RPC(T))(data))
		defer delete(p.expected_stream)
		if err != .None { p.handler(c, {}, err, p.data); return }
		if status, found := wire_status(msg); found { p.handler(c, {}, status, p.data); return }
		arena: mem.Dynamic_Arena
		mem.dynamic_arena_init(&arena, block_size = 4096)
		defer mem.dynamic_arena_destroy(&arena)
		response: struct { error: Maybe(API_Error) }
		value: T
		if json.unmarshal(msg.data, &response, .JSON, mem.dynamic_arena_allocator(&arena)) != nil {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		} else if api_error, found := response.error.?; found {
			p.handler(c, {}, api_error, p.data)
		} else if json.unmarshal(msg.data, &value, .JSON, mem.dynamic_arena_allocator(&arena)) != nil || !valid_response(value, p.expected_stream) {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		} else {
			p.handler(c, value, nil, p.data)
		}
	}, p, headers)
	if err != .None { delete(p.expected_stream); free(p) }
	return id, err
}

@(private)
valid_response :: proc(value: $T, expected_stream: string) -> bool {
	when T == Pub_Ack { return value.stream != "" && value.sequence != 0 && (expected_stream == "" || value.stream == expected_stream) }
	else when T == Stream_Info { return value.config.name != "" }
	else when T == Consumer_Info { return value.stream_name != "" && value.name != "" }
	else when T == KV_Scan_Info { return value.stream_name != "" && value.name != "" }
	else when T == Delete_Result { return value.success }
	else when T == Stored_KV_Response { return value.message.subject != "" && value.message.seq != 0 }
}

@(private)
valid_name :: proc(name: string) -> bool {
	if len(name) == 0 || len(name) > 128 { return false }
	for b in transmute([]byte)name {
		if b <= ' ' || b >= 127 || strings.index_byte(".*>/\\", b) >= 0 { return false }
	}
	return true
}

@(private)
valid_filter :: proc(subject: string) -> bool {
	if len(subject) == 0 || len(subject) > 512 { return false }
	for b in transmute([]byte)subject { if b <= ' ' || b == 127 { return false } }
	rest := subject
	for token in strings.split_by_byte_iterator(&rest, '.') {
		if token == "" || (strings.contains_any(token, "*>") && token != "*" && !(token == ">" && rest == "")) { return false }
	}
	return subject[len(subject)-1] != '.'
}

@(private)
wire_status :: proc(msg: nats.Message) -> (Status, bool) {
	if len(msg.data) != 0 || !strings.has_prefix(msg.headers, "NATS/1.0 ") || !strings.has_suffix(msg.headers, "\r\n\r\n") { return {}, false }
	end := strings.index(msg.headers, "\r\n")
	if end < 12 { return {}, false }
	line := msg.headers[9:end]
	code := 0
	for b in transmute([]byte)line[:3] {
		if b < '0' || b > '9' { return {}, false }
		code = code * 10 + int(b - '0')
	}
	if len(line) == 3 { return {code, ""}, true }
	if line[3] != ' ' { return {}, false }
	return {code, line[4:]}, true
}
