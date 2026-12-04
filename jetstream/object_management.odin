package jetstream

import "../nats"
import "base:runtime"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:strconv"
import "core:strings"
import "core:time"

Object_Bucket_Status :: struct {
	name, description: string,
	storage: Storage,
	bytes: u64, // Broker stream bytes, including chunk and metadata records.
	max_bytes: i64,
	num_replicas: int,
	placement: Maybe(Stream_Placement),
	compressed: bool, // Configured S2 compression, not necessarily active in the open file store.
	metadata: map[string]string,
	sealed: bool,
	ttl: time.Duration,
}
Object_Bucket_Status_Handler :: #type proc(^nats.Connection, Object_Bucket_Status, Object_Store_Error, rawptr)
Object_Bucket_List_Handler :: #type proc(^nats.Connection, Object_Bucket_Status, rawptr)

@(private) Object_Bucket_Info :: struct {
	config: struct {
		name, description, storage, compression, retention, discard: string,
		subjects: []string,
		max_age, max_msgs, max_msgs_per_subject, max_bytes: i64,
		num_replicas: int,
		placement: Maybe(Stream_Placement),
		metadata: map[string]string,
		allow_rollup_hdrs, sealed, no_ack, deny_delete, deny_purge, allow_msg_ttl, allow_msg_counter: bool,
		mirror: Maybe(Stream_Origin),
		sources: []Stream_Origin,
		subject_transform: Maybe(Stream_Subject_Transform),
	},
	state: Maybe(struct { bytes: Maybe(u64) }),
}

@(private)
compatible_object_bucket :: proc(info: Object_Bucket_Info, name: string) -> bool {
	name_buf, chunk_buf, meta_buf: [160]byte
	chunk := fmt.bprintf(chunk_buf[:], "$O.%s.C.>", name)
	meta := fmt.bprintf(meta_buf[:], "$O.%s.M.>", name)
	w := info.config
	// TTL is stream-record expiry, as in Go; an upload can outlive its chunks.
	// Other eviction settings remain unsupported.
	return w.name == fmt.bprintf(name_buf[:], "OBJ_%s", name) && len(w.subjects) == 2 &&
		((w.subjects[0] == chunk && w.subjects[1] == meta) || (w.subjects[1] == chunk && w.subjects[0] == meta)) &&
		w.retention == "limits" && w.discard == "new" && w.max_age >= 0 && w.max_msgs == -1 && w.max_msgs_per_subject == -1 &&
		(!w.allow_rollup_hdrs && w.deny_delete && w.deny_purge if w.sealed else w.allow_rollup_hdrs && !w.deny_purge) &&
		!w.no_ack && !w.allow_msg_ttl && !w.allow_msg_counter &&
		w.mirror == nil && len(w.sources) == 0 && w.subject_transform == nil
}

// nats.go's Object Store mirror rewrites both chunk and metadata subjects
// by replacing exactly the bucket token; it leaves the JSON bytes intact.
@(private)
object_mirror_origin :: proc(info: Object_Bucket_Info, name: string) -> string {
	w := info.config
	m, mirrored := w.mirror.?
	if !mirrored || len(m.name) <= 4 || !strings.has_prefix(m.name, "OBJ_") { return "" }
	origin := m.name[4:]
	if origin == name || !valid_object_bucket(origin) || m.external != nil || m.consumer != nil ||
	   m.opt_start_seq != 0 || m.opt_start_time != "" || m.filter_subject != "" || len(m.subject_transforms) != 1 { return "" }
	name_buf, source_buf, dest_buf: [160]byte
	if w.name != fmt.bprintf(name_buf[:], "OBJ_%s", name) || len(w.subjects) != 0 || len(w.sources) != 0 || w.subject_transform != nil ||
	   w.retention != "limits" || (w.discard != "old" && w.discard != "new") || w.max_age < 0 ||
	   (w.discard == "old" && w.max_bytes != -1) ||
	   w.max_msgs != -1 || w.max_msgs_per_subject != -1 || !w.allow_rollup_hdrs || w.sealed ||
	   w.no_ack || w.allow_msg_ttl || w.allow_msg_counter { return "" }
	t := m.subject_transforms[0]
	if t.src != fmt.bprintf(source_buf[:], "$O.%s.>", origin) || t.dest != fmt.bprintf(dest_buf[:], "$O.%s.>", name) { return "" }
	return origin
}

@(private)
object_status_from_info :: proc(info: Object_Bucket_Info, name: string) -> (Object_Bucket_Status, Object_Store_Error) {
	if !compatible_object_bucket(info, name) { return {}, Object_Error.Bad_Bucket }
	state, has_state := info.state.?
	bytes, has_bytes := state.bytes.?
	w := info.config
	if !has_state || !has_bytes || w.num_replicas < 1 || w.max_bytes < -1 || (w.storage != "file" && w.storage != "memory") {
		return {}, Client_Error.Invalid_Response
	}
	return {name, w.description, .Memory if w.storage == "memory" else .File, bytes, w.max_bytes, w.num_replicas,
		w.placement, w.compression == "s2", w.metadata, w.sealed, time.Duration(w.max_age)}, nil
}

// Status is fresh broker readback for a compatible bucket. Variable-length
// fields, including placement and metadata, are borrowed until handler returns.
object_bucket_status :: proc(c: ^nats.Connection, name: string, handler: Object_Bucket_Status_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_object_bucket(name) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	Pending :: struct { bucket: Object_Bucket, handler: Object_Bucket_Status_Handler, data: rawptr }
	context.allocator = runtime.heap_allocator()
	p := new_clone(Pending{handler = handler, data = data})
	p.bucket.length = copy(p.bucket.name[:], name)
	_, err := rpc(Object_Bucket_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.INFO.OBJ_%s", name), nil,
		proc(c: ^nats.Connection, info: Object_Bucket_Info, err: Error, data: rawptr) {
			p := (^Pending)(data)
			defer free(p, runtime.heap_allocator())
			status: Object_Bucket_Status
			result := object_error(err)
			if err == nil { status, result = object_status_from_info(info, string(p.bucket.name[:p.bucket.length])) }
			p.handler(c, status, result, p.data)
		}, p, timeout)
	if err != .None { free(p) }
	return err
}

// Pass the existing storage type. Omitted limit/replica and advanced settings
// are preserved. Serialize same-bucket mutations across clients and with object I/O.
object_bucket_update :: proc(c: ^nats.Connection, config: Object_Bucket_Config, handler: Object_Bucket_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	return start_object_bucket_update(c, config, handler, data, timeout, false, route)
}

// Create only on explicit Stream Not Found. A conflicting CREATE is not
// retried as an UPDATE. One deadline covers the lookup and mutation.
object_bucket_create_or_update :: proc(c: ^nats.Connection, config: Object_Bucket_Config, handler: Object_Bucket_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	return start_object_bucket_update(c, config, handler, data, timeout, true, route)
}

// Seal is irreversible. Quiesce writers and serialize bucket mutations first.
// If UPDATE's outcome is unknown, read fresh status before proceeding.
object_bucket_seal :: proc(c: ^nats.Connection, name: string, handler: Object_Bucket_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_object_bucket(name) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	return request_object_bucket_update(c, name, {handler = handler, data = data, seal = true,
		deadline = time.tick_add(time.tick_now(), timeout), bucket = {route = route}})
}

@(private) Object_Bucket_Update :: struct {
	bucket: Object_Bucket,
	handler: Object_Bucket_Handler,
	data: rawptr,
	deadline: time.Tick,
	storage: Storage,
	max_bytes: i64,
	ttl: time.Duration,
	changes, create_payload: []byte,
	seal, confirming_seal: bool,
}

@(private)
start_object_bucket_update :: proc(c: ^nats.Connection, config: Object_Bucket_Config, handler: Object_Bucket_Handler,
	data: rawptr, timeout: time.Duration, upsert: bool, route: Route) -> nats.Error {
	if !valid_object_bucket_config(config) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	context.allocator = runtime.heap_allocator()
	deadline := time.tick_add(time.tick_now(), timeout)
	changes, patch_err := json.marshal(object_bucket_settings(config))
	defer delete(changes)
	if patch_err != nil { return .Invalid_Argument }
	create_payload: []byte
	defer delete(create_payload)
	if upsert {
		create_payload, patch_err = object_bucket_create_payload(config)
		if patch_err != nil { return .Invalid_Argument }
	}
	err := request_object_bucket_update(c, config.name, {handler = handler, data = data, deadline = deadline,
		storage = config.storage, max_bytes = config.max_bytes, ttl = config.ttl.? or_else 0,
		changes = changes, create_payload = create_payload, bucket = {route = route}})
	if err == .None { changes, create_payload = nil, nil }
	return err
}

@(private)
request_object_bucket_update :: proc(c: ^nats.Connection, name: string, update: Object_Bucket_Update, payload: []byte = nil) -> nats.Error {
	context.allocator = runtime.heap_allocator()
	p := new_clone(update)
	p.bucket.length = copy(p.bucket.name[:], name)
	action := "UPDATE" if update.confirming_seal else "INFO"
	_, err := nats.request_until(c, api_subject(&Routed_Subject_Buffer{}, p.bucket.route, "STREAM.%s.OBJ_%s", action, name), payload,
		update.deadline, on_object_bucket_update_reply, p)
	if err != .None { free(p, runtime.heap_allocator()) }
	return err
}

@(private)
on_object_bucket_update_reply :: proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
	context.allocator = runtime.heap_allocator()
	p := (^Object_Bucket_Update)(data)^
	free((^Object_Bucket_Update)(data))
	defer delete(p.changes)
	defer delete(p.create_payload)
	if err != .None { p.handler(c, {}, err, p.data); return }
	if status, found := wire_status(msg); found { p.handler(c, {}, status, p.data); return }
	arena: mem.Dynamic_Arena
	mem.dynamic_arena_init(&arena, block_size = 4096)
	defer mem.dynamic_arena_destroy(&arena)
	allocator := mem.dynamic_arena_allocator(&arena)
	if !strict_json_tokens(string(msg.data)) {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
	}
	fields, valid_response := raw_json_fields(string(msg.data), allocator)
	if !valid_response {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
	}
	name := string(p.bucket.name[:p.bucket.length])
	if p.seal {
		expected := `"io.nats.jetstream.api.v1.stream_update_response"` if p.confirming_seal else `"io.nats.jetstream.api.v1.stream_info_response"`
		if fields["type"].value != expected {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
		}
	}
	if field, found := fields["error"]; found && field.value != "null" {
		error_fields, valid_error := raw_json_fields(field.value, allocator)
		api: API_Error
		if !valid_error || p.seal && ("config" in fields || "state" in fields ||
		   !valid_object_wire_uint(error_fields["code"].value, 599) || !valid_object_wire_uint(error_fields["err_code"].value, u64(max(int)))) ||
		   json.unmarshal(transmute([]byte)field.value, &api, .JSON, allocator) != nil ||
		   api.code < 400 || api.code > 599 ||
		   api.err_code == 10059 && (error_fields["code"].value != "404" || error_fields["err_code"].value != "10059") {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
		}
		if api.err_code == 10059 && p.create_payload != nil {
			if start_err := object_bucket_request_until(c, name, "CREATE", p.create_payload, p.handler, p.data, p.deadline, p.bucket.route); start_err != .None {
				p.handler(c, {}, start_err, p.data)
			}
		} else if api.code == 404 && api.err_code != 10059 {
			p.handler(c, {}, api, p.data)
		} else { p.handler(c, {}, object_error(api), p.data) }
		return
	}
	config, valid_config := raw_json_fields(fields["config"].value, allocator)
	if !valid_config { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
	if p.seal {
		// Go folds even non-ASCII aliases when decoding the forwarded config.
		for key in config {
			if key == "" { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
			for b in transmute([]byte)key {
				if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_') {
					p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
				}
			}
		}
		for key in ([6]string{"name", "retention", "discard", "storage", "compression", "description"}) {
			if field, present := config[key]; (present || key != "description") && !strings.has_prefix(field.value, `"`) {
				p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
			}
		}
		if !strings.has_prefix(config["consumer_limits"].value, "{") {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
		}
		for key in ([9]string{"sealed", "allow_rollup_hdrs", "deny_delete", "deny_purge", "allow_msg_ttl", "allow_direct", "mirror_direct", "no_ack", "allow_msg_counter"}) {
			if field, present := config[key]; (present || key != "no_ack" && key != "allow_msg_counter") && field.value != "true" && field.value != "false" {
				p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
			}
		}
		// Zero and omitted limits can be normalized to unlimited by UPDATE.
		// Preserve legacy negative limits rather than replacing them with -1.
		if config["max_bytes"].value == "0" ||
		   !valid_object_wire_nonzero_int(config["max_msg_size"].value, u64(max(i32))) ||
		   !valid_object_wire_nonzero_int(config["max_consumers"].value, u64(max(int))) {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
		}
	}
	// Check the numbers that decide compatibility and whether the update can
	// proceed before the typed decoder can coerce or wrap them.
	for key in ([5]string{"max_age", "max_msgs", "max_msgs_per_subject", "max_bytes", "num_replicas"}) {
		field, present := config[key]
		bound := u64(max(int)) if key == "num_replicas" else u64(max(i64))
		allow_unlimited := key != "max_age" && key != "num_replicas"
		if (present || p.seal) && !(allow_unlimited && field.value == "-1") && !valid_object_wire_uint(field.value, bound) {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
		}
	}
	info: Object_Bucket_Info
	if !decode_response(msg.data, &info, "", allocator) { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
	status, result := object_status_from_info(info, name)
	if result != nil { p.handler(c, {}, result, p.data); return }
	state, valid_state := raw_json_fields(fields["state"].value, allocator)
	if !valid_state || !valid_object_wire_uint(state["bytes"].value, max(u64)) {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
	}
	if p.seal && (status.sealed || p.confirming_seal) {
		if !status.sealed { p.handler(c, {}, Client_Error.Invalid_Response, p.data) }
		else { p.handler(c, p.bucket, nil, p.data) }
		return
	}
	if status.sealed { p.handler(c, {}, Object_Error.Bad_Bucket, p.data); return }
	if p.seal {
		payload, valid := merge_stream_config(string(msg.data), `{"sealed":true}`, allocator)
		if !valid { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
		p.confirming_seal = true
		if start_err := request_object_bucket_update(c, name, p, payload); start_err != .None { p.handler(c, {}, start_err, p.data) }
		return
	}
	// Do not set a cap that the current bucket usage already exceeds.
	if status.storage != p.storage || p.max_bytes > 0 && u64(p.max_bytes) < status.bytes {
		p.handler(c, {}, nats.Error.Invalid_Argument, p.data); return
	}
	window: Maybe(time.Duration)
	if field, present := config["duplicate_window"]; p.ttl > 0 && present {
		if !valid_object_wire_uint(field.value, u64(max(i64))) {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
		}
		current, _ := strconv.parse_i64(field.value, 10)
		if time.Duration(current) > p.ttl { window = p.ttl }
	}
	payload, valid := merge_stream_config(string(msg.data), string(p.changes), allocator, window)
	if !valid { p.handler(c, {}, Client_Error.Invalid_Response, p.data); return }
	if start_err := object_bucket_request_until(c, name, "UPDATE", payload, p.handler, p.data, p.deadline, p.bucket.route); start_err != .None {
		p.handler(c, {}, start_err, p.data)
	}
}

@(private)
valid_object_wire_uint :: proc(text: string, bound: u64) -> bool {
	if text == "" || len(text) > 1 && text[0] == '0' { return false }
	value: u64
	for b in transmute([]byte)text {
		if b < '0' || b > '9' { return false }
		digit := u64(b - '0')
		if value > bound / 10 || value == bound / 10 && digit > bound % 10 { return false }
		value = value * 10 + digit
	}
	return true
}

@(private)
valid_object_wire_nonzero_int :: proc(text: string, positive_max: u64) -> bool {
	magnitude := strings.trim_prefix(text, "-")
	return magnitude != "0" && valid_object_wire_uint(magnitude, positive_max + u64(magnitude != text))
}

// The parser checks structure and EOF, but Odin's JSON tokenizer and
// parser allow some non-JSON whitespace, string escapes and trailing commas.
@(private)
strict_json_tokens :: proc(body: string) -> bool {
	t := json.make_tokenizer(body, .JSON)
	end := 0
	prev: json.Token_Kind
	for {
		token, err := json.get_token(&t)
		if strings.trim(body[end:token.offset], " \t\r\n") != "" { return false }
		if err == .EOF { return token.offset == len(body) }
		if err != nil || prev == .Comma && (token.kind == .Close_Brace || token.kind == .Close_Bracket) { return false }
		if token.kind == .String {
			for i := 1; i < len(token.text) - 1; i += 1 {
				if token.text[i] != '\\' { continue }
				i += 1
				switch token.text[i] {
				case '\'': return false
				case 'u':
					for digit in transmute([]byte)token.text[i+1:i+5] {
						switch digit {
						case '0'..='9', 'a'..='f', 'A'..='F':
						case: return false
						}
					}
					i += 4
				}
			}
		}
		prev, end = token.kind, json.token_end_pos(token).offset
	}
}

// Streams names of compatible buckets; names are borrowed during on_name.
object_bucket_list_names :: proc(c: ^nats.Connection, on_name: Bucket_Name_Handler, on_done: Object_Delete_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if on_name == nil { return .Invalid_Argument }
	return start_object_bucket_list(c, {on_name = on_name, done = on_done, data = data, route = route}, timeout)
}

// Streams compatible bucket statuses across broker pages under one deadline.
// Entries are borrowed; the listing is not a snapshot.
object_bucket_list :: proc(c: ^nats.Connection, on_bucket: Object_Bucket_List_Handler, on_done: Object_Delete_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if on_bucket == nil { return .Invalid_Argument }
	return start_object_bucket_list(c, {on_bucket = on_bucket, done = on_done, data = data, route = route}, timeout)
}

@(private) Object_Bucket_Names_Page :: struct {
	total, offset, limit: int,
	streams: []string,
	missing: []string,
	offline: map[string]string,
}

@(private) Object_Bucket_List :: struct {
	on_name: Bucket_Name_Handler,
	on_bucket: Object_Bucket_List_Handler,
	done: Object_Delete_Handler,
	data: rawptr,
	deadline: time.Tick,
	route: Route,
	offset: int,
	candidates: [dynamic]string,
	next: int,
	last_page: bool,
}

@(private)
start_object_bucket_list :: proc(c: ^nats.Connection, list: Object_Bucket_List, timeout: time.Duration) -> nats.Error {
	if list.done == nil || timeout <= 0 { return .Invalid_Argument }
	p := new_clone(list, runtime.heap_allocator())
	p.deadline = time.tick_add(time.tick_now(), timeout)
	err := request_object_bucket_page(c, p)
	if err != .None { free(p, runtime.heap_allocator()) }
	return err
}

@(private)
request_object_bucket_page :: proc(c: ^nats.Connection, p: ^Object_Bucket_List) -> nats.Error {
	context.allocator = runtime.heap_allocator()
	payload, encode_err := json.marshal(struct { offset: int, subject: string }{p.offset, "$O.*.C.>"})
	defer delete(payload)
	if encode_err != nil { return .Invalid_Argument }
	// Detailed LIST pages can exceed Core's receive limit even for valid buckets.
	_, err := rpc_until(Object_Bucket_Names_Page, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.NAMES"), payload, on_object_bucket_page, p, p.deadline)
	return err
}

@(private)
on_object_bucket_page :: proc(c: ^nats.Connection, page: Object_Bucket_Names_Page, err: Error, data: rawptr) {
	p := (^Object_Bucket_List)(data)
	if err != nil { finish_object_bucket_list(c, p, object_error(err)); return }
	total, offset, limit := page.total, page.offset, page.limit
	count := len(page.streams)
	if offset != p.offset || total < offset || count != min(limit, total - offset) ||
	   len(page.missing) != 0 || len(page.offline) != 0 {
		finish_object_bucket_list(c, p, Client_Error.Invalid_Response); return
	}
	context.allocator = runtime.heap_allocator()
	for stream in page.streams {
		if stream == "" { finish_object_bucket_list(c, p, Client_Error.Invalid_Response); return }
		if strings.has_prefix(stream, "OBJ_") && valid_object_bucket(stream[4:]) {
			append(&p.candidates, strings.clone(stream))
		}
	}
	p.offset += count
	p.last_page = p.offset == total
	next_object_bucket_candidate(c, p)
}

@(private)
next_object_bucket_candidate :: proc(c: ^nats.Connection, p: ^Object_Bucket_List) {
	if c.state != .Ready { finish_object_bucket_list(c, p, nats.Error.Disconnected); return }
	context.allocator = runtime.heap_allocator()
	if p.next == len(p.candidates) {
		if p.last_page { finish_object_bucket_list(c, p, nil); return }
		for stream in p.candidates { delete(stream) }
		clear(&p.candidates)
		p.next = 0
		if err := request_object_bucket_page(c, p); err != .None { finish_object_bucket_list(c, p, err) }
		return
	}
	subject := api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.INFO.%s", p.candidates[p.next])
	_, err := rpc_until(Object_Bucket_Info, c, subject, nil, proc(c: ^nats.Connection, info: Object_Bucket_Info, err: Error, data: rawptr) {
		p := (^Object_Bucket_List)(data)
		name := p.candidates[p.next][4:]
		status: Object_Bucket_Status
		result := object_error(err)
		if err == nil { status, result = object_status_from_info(info, name) }
		if result == nil {
			if p.on_name != nil { p.on_name(c, name, p.data) }
			else { p.on_bucket(c, status, p.data) }
		} else if result != Object_Store_Error(Object_Error.Bad_Bucket) && result != Object_Store_Error(Object_Error.Bucket_Not_Found) {
			finish_object_bucket_list(c, p, result); return
		}
		p.next += 1
		next_object_bucket_candidate(c, p)
	}, p, p.deadline)
	if err != .None { finish_object_bucket_list(c, p, err) }
}

@(private)
finish_object_bucket_list :: proc(c: ^nats.Connection, p: ^Object_Bucket_List, result: Object_Store_Error) {
	done, user := p.done, p.data
	for stream in p.candidates { delete(stream, runtime.heap_allocator()) }
	delete(p.candidates)
	free(p, runtime.heap_allocator())
	done(c, result, user)
}
