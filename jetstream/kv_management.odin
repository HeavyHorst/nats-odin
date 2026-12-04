package jetstream

import "../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:slice"
import "core:strings"
import "core:time"

Bucket_Status :: struct {
	name, backing_store, description, storage: string,
	values, bytes: u64, // Values counts history and tombstones, not distinct live keys.
	history, max_bytes, max_value_size: i64, // Limits as reported by the broker, including headers for max_value_size.
	ttl, limit_marker_ttl: time.Duration,
	compressed, allow_msg_ttl: bool,
	placement: Maybe(Stream_Placement),
	republish: Maybe(Stream_Republish),
	metadata: map[string]string,
	num_replicas: int,
}
Bucket_Status_Handler :: #type proc(c: ^nats.Connection, status: Bucket_Status, err: Error, data: rawptr)

// Fetch fresh status for a KV bucket. Strings and metadata are borrowed
// until the callback returns. An invalid name fails without invoking the callback.
bucket_status :: proc(c: ^nats.Connection, name: string, handler: Bucket_Status_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if handler == nil { return .Invalid_Argument }
	return start_bucket_management(c, {name = name}, nil, handler, data, timeout, false, route)
}

// Replace the settings exposed by Bucket_Config, using bucket_create defaults
// for omitted limits. Storage is immutable: pass the bucket's existing storage
// type. Lowering limits can remove stored revisions. Unset advanced options
// and unexposed stream settings are retained. A positive TTL can shorten the duplicate window.
// A nonempty source list replaces the old list; clear_sources stops all sources.
// Changing source links does not purge directly, but incoming replication can
// trigger retention limits or roll up a key's history. Omitting both keeps the existing topology.
// A same-named ancestor reached by another API prefix must have a distinct
// broker creation timestamp; ambiguous identities fail with Bad_Bucket.
// Mirrors cannot be added, replaced or cleared by update.
// Use the returned handle or reopen the bucket; older handles retain their
// cached value-size limit, read mode and message TTL opt-in. Serialize stream configuration changes
// and deletion/recreation: the broker does not provide a conditional UPDATE.
bucket_update :: proc(c: ^nats.Connection, config: Bucket_Config, handler: Bucket_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if handler == nil || config.mirror != nil { return .Invalid_Argument }
	return start_bucket_management(c, config, handler, nil, data, timeout, false, route)
}

// As bucket_update, but create with bucket_create defaults and topology on Stream Not Found.
// A conflicting concurrent create is reported, not retried as a replacement.
bucket_create_or_update :: proc(c: ^nats.Connection, config: Bucket_Config, handler: Bucket_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if handler == nil { return .Invalid_Argument }
	return start_bucket_management(c, config, handler, nil, data, timeout, true, route)
}

@(private) Bucket_Management :: struct {
	target: Bucket_Open,
	status: Bucket_Status_Handler,
	changes, create_payload: []byte,
	topology: KV_Topology,
	replace_sources: bool,
	ttl: time.Duration,
	allow_msg_ttl: Maybe(bool),
	deadline: time.Tick,
	arena: mem.Dynamic_Arena,
	info: Stream_Info,
	body: []byte,
}

@(private)
bucket_config_wire :: proc(config: Bucket_Config) -> Stream_Config_Wire {
	return stream_config_wire({storage = config.storage, num_replicas = config.num_replicas,
		max_bytes = config.max_bytes if config.max_bytes != 0 else -1, max_age = config.ttl,
		max_msgs_per_subject = i64(max(1, config.history)),
		max_msg_size = config.max_value_size if config.max_value_size != 0 else KV_MAX_STORED,
		description = config.description, placement = config.placement, republish = config.republish,
		compression = config.compression, metadata = config.metadata, allow_msg_ttl = config.allow_msg_ttl,
		subject_delete_marker_ttl = config.limit_marker_ttl})
}

@(private)
bucket_create_payload :: proc(options: Stream_Config_Wire, name: string, mirror := false) -> ([]byte, json.Marshal_Error) {
	wire := options
	name_buf, subject_buf: [256]byte
	wire.name = fmt.bprintf(name_buf[:], "KV_%s", name)
	if !mirror { wire.subjects = {fmt.bprintf(subject_buf[:], "$KV.%s.>", name)} }
	if wire.num_replicas == nil { wire.num_replicas = 1 }
	if wire.max_age > 0 { wire.duplicate_window = min(wire.max_age, 2 * time.Minute) }
	wire.discard, wire.allow_rollup_hdrs, wire.deny_delete, wire.allow_direct = "new", true, true, true
	return json.marshal(wire)
}

@(private)
start_bucket_create_request :: proc(c: ^nats.Connection, target: Bucket_Open, payload: []byte, topology: KV_Topology,
	deadline: time.Tick, check_ttl: bool) -> Error {
	if topology.mirror == nil && len(topology.sources) == 0 {
		err := start_bucket_config_request(c, target, payload, deadline, "CREATE", check_ttl)
		return err if err != .None else nil
	}
	Pending :: struct { target: Bucket_Open, payload: []byte, deadline: time.Tick, check_ttl: bool }
	p := new_clone(Pending{target, slice.clone(payload), deadline, check_ttl})
	start_err := check_kv_origins(c, Bucket{name_bytes = target.name, name_len = target.name_len, route = target.route}, topology, deadline,
		proc(c: ^nats.Connection, _: Bucket, topology: KV_Topology, err: Error, data: rawptr) {
			p := (^Pending)(data)
			defer free(p, p.target.allocator)
			defer delete(p.payload, p.target.allocator)
			result := err
			if result == nil {
				payload, marshal_err := bucket_add_topology(p.payload, topology)
				defer delete(payload)
				if marshal_err != nil { result = nats.Error.Invalid_Argument }
				else if next := start_bucket_config_request(c, p.target, payload, p.deadline, "CREATE", p.check_ttl); next != .None { result = next }
			}
			if result != nil { p.target.handler(c, {}, result, p.target.data) }
		}, p, build = true)
	if start_err != nil { delete(p.payload); free(p) }
	return start_err
}

@(private)
bucket_add_topology :: proc(base: []byte, topology: any, allocator := context.allocator) -> ([]byte, json.Marshal_Error) {
	fields, err := json.marshal(topology)
	defer delete(fields)
	if err != nil { return nil, err }
	return transmute([]byte)fmt.aprintf("%s,%s", string(base[:len(base) - 1]), string(fields[1:]), allocator = allocator), nil
}

// Older brokers ignore unknown fields. Probe the JetStream API level before
// enabling TTLs, rather than inferring the capability from the connected peer.
@(private)
start_bucket_config_request :: proc(c: ^nats.Connection, target: Bucket_Open, payload: []byte,
	deadline: time.Tick, action: string, check_ttl: bool) -> nats.Error {
	if !check_ttl {
		p := new_clone(target)
		p.allocator = context.allocator
		p.deadline = deadline
		name := string(p.name[:p.name_len])
		_, err := rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.%s.KV_%s", action, name),
			payload, on_bucket_info, p, deadline)
		if err != .None { free(p) }
		return err
	}
	Pending :: struct { target: Bucket_Open, payload: []byte, deadline: time.Tick, action: string }
	p := new_clone(Pending{target, slice.clone(payload), deadline, action})
	p.target.allocator = context.allocator
	_, err := rpc_until(Account_Info, c, api_subject(&Routed_Subject_Buffer{}, p.target.route, "INFO"), nil,
		proc(c: ^nats.Connection, info: Account_Info, err: Error, data: rawptr) {
			p := (^Pending)(data)
			defer free(p, p.target.allocator)
			defer delete(p.payload, p.target.allocator)
			result := err
			if result == nil {
				if info.api.?.level < 1 { result = Client_Error.Message_TTL_Not_Supported }
				else if start_err := start_bucket_config_request(c, p.target, p.payload, p.deadline, p.action, false); start_err != .None {
					result = start_err
				}
			}
			if result != nil { p.target.handler(c, {}, result, p.target.data) }
		}, p, deadline)
	if err != .None { delete(p.payload); free(p) }
	return err
}

@(private)
start_bucket_management :: proc(c: ^nats.Connection, config: Bucket_Config, handler: Bucket_Handler,
	status: Bucket_Status_Handler, data: rawptr, timeout: time.Duration, create_missing: bool, route: Route) -> nats.Error {
	if !valid_bucket_config(config) || timeout <= 0 { return .Invalid_Argument }
	pending := Bucket_Management{target = {handler = handler, data = data, allocator = context.allocator, route = route}, status = status,
		deadline = time.tick_add(time.tick_now(), timeout), ttl = config.ttl}
	pending.target.name_len = copy(pending.target.name[:], config.name)
	if status == nil {
		wire := bucket_config_wire(config)
		pending.allow_msg_ttl = wire.allow_msg_ttl
		marshal_err: json.Marshal_Error
		pending.changes, marshal_err = json.marshal(wire)
		if marshal_err != nil { return .Invalid_Argument }
		if create_missing {
			pending.create_payload, marshal_err = bucket_create_payload(wire, config.name, config.mirror != nil)
			if marshal_err != nil { delete(pending.changes); return .Invalid_Argument }
		}
	}
	p := new_clone(pending)
	mem.dynamic_arena_init(&p.arena, block_size = 4096)
	p.topology = kv_topology_config(config, mem.dynamic_arena_allocator(&p.arena))
	p.replace_sources = len(config.sources) != 0 || config.clear_sources
	_, err := nats.request_until(c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.INFO.KV_%s", config.name), nil,
		p.deadline, on_bucket_management_info, p)
	if err != .None { free_bucket_management(p) }
	return err
}

@(private)
free_bucket_management :: proc(p: ^Bucket_Management) {
	mem.dynamic_arena_destroy(&p.arena)
	delete(p.changes, p.target.allocator)
	delete(p.create_payload, p.target.allocator)
	free(p, p.target.allocator)
}

@(private)
on_bucket_management_info :: proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
	p := (^Bucket_Management)(data)
	handed_off := false
	defer if !handed_off { free_bucket_management(p) }
	if err != .None { fail_bucket_management(c, p, err); return }
	if status, found := wire_status(msg); found { fail_bucket_management(c, p, status); return }

	allocator := mem.dynamic_arena_allocator(&p.arena)
	response: struct { error: Maybe(API_Error) }
	if json.unmarshal(msg.data, &response, .JSON, allocator) != nil {
		fail_bucket_management(c, p, Client_Error.Invalid_Response)
		return
	}
	if api, found := response.error.?; found {
		if api.err_code == 10059 && p.create_payload != nil {
			start_err := start_bucket_create_request(c, p.target, p.create_payload, p.topology, p.deadline, p.allow_msg_ttl.? or_else false)
			if start_err != nil { fail_bucket_management(c, p, start_err) }
		} else { fail_bucket_management(c, p, kv_error(api)) }
		return
	}
	info: Stream_Info
	if json.unmarshal(msg.data, &info, .JSON, allocator) != nil || info.config.name == "" || info.config.num_replicas < 1 {
		fail_bucket_management(c, p, Client_Error.Invalid_Response)
		return
	}
	bucket, valid := bucket_from_info(info, p.target.name, p.target.name_len)
	if !valid {
		fail_bucket_management(c, p, KV_Error.Bad_Bucket)
		return
	}
	if p.topology.mirror != nil || (p.replace_sources && info.config.mirror != nil) {
		fail_bucket_management(c, p, nats.Error.Invalid_Argument)
		return
	}
	topology := KV_Topology{info.config.mirror, info.config.sources}
	// Check the topology that will remain. Removing an edge must not depend
	// on INFO access to an origin that may already have been deleted.
	if p.replace_sources { topology = p.topology }
	if topology.mirror != nil || len(topology.sources) != 0 {
		bucket.route = p.target.route
		p.info = info
		p.body = slice.clone(msg.data, allocator)
		if start_err := check_kv_origins(c, bucket, topology, p.deadline,
			proc(c: ^nats.Connection, _: Bucket, topology: KV_Topology, err: Error, data: rawptr) {
				p := (^Bucket_Management)(data)
				defer free_bucket_management(p)
				if err != nil { fail_bucket_management(c, p, err); return }
				finish_bucket_management_info(c, p, p.info, p.body, topology.sources)
			}, p, build = p.replace_sources, created = info.created); start_err != nil { fail_bucket_management(c, p, start_err) }
		else { handed_off = true }
		return
	}
	finish_bucket_management_info(c, p, info, msg.data)
}

@(private)
finish_bucket_management_info :: proc(c: ^nats.Connection, p: ^Bucket_Management, info: Stream_Info, body: []byte,
	sources: []Stream_Origin = nil) {
	allocator := mem.dynamic_arena_allocator(&p.arena)
	name := string(p.target.name[:p.target.name_len])
	w := info.config
	if p.status != nil {
		response: struct { state: Maybe(struct { messages, bytes: u64 }) }
		if json.unmarshal(body, &response, .JSON, allocator) != nil || response.state == nil ||
		   w.max_age < 0 || w.subject_delete_marker_ttl < 0 {
			fail_bucket_management(c, p, Client_Error.Invalid_Response)
			return
		}
		p.status(c, {name = name, backing_store = "JetStream", values = info.state.messages, bytes = info.state.bytes,
			history = w.max_msgs_per_subject, ttl = w.max_age, limit_marker_ttl = w.subject_delete_marker_ttl,
			storage = w.storage, max_bytes = w.max_bytes, max_value_size = w.max_msg_size,
			compressed = w.compression != "none" && w.compression != "", allow_msg_ttl = w.allow_msg_ttl,
			description = w.description, placement = w.placement, republish = w.republish, metadata = w.metadata,
			num_replicas = w.num_replicas}, nil, p.target.data)
		return
	}
	if w.deny_purge || w.allow_msg_counter { fail_bucket_management(c, p, KV_Error.Bad_Bucket); return }
	if allow_ttl, set := p.allow_msg_ttl.?; set && !allow_ttl && w.allow_msg_ttl {
		fail_bucket_management(c, p, nats.Error.Invalid_Argument)
		return
	}
	if w.duplicate_window < 0 { fail_bucket_management(c, p, Client_Error.Invalid_Response); return }
	window := min(w.duplicate_window, p.ttl) if p.ttl > 0 else w.duplicate_window
	changes := p.changes
	if p.replace_sources {
		// No omitempty: an empty array replaces the old list rather than
		// letting the merge carry it forward from INFO.
		marshal_err: json.Marshal_Error
		changes, marshal_err = bucket_add_topology(changes, struct { sources: []Stream_Origin }{sources}, allocator)
		if marshal_err != nil { fail_bucket_management(c, p, nats.Error.Invalid_Argument); return }
	}
	payload, valid := merge_stream_config(string(body), string(changes), allocator, window)
	if !valid { fail_bucket_management(c, p, Client_Error.Invalid_Response); return }
	check_ttl := !w.allow_msg_ttl && (p.allow_msg_ttl.? or_else false)
	start_err := start_bucket_config_request(c, p.target, payload, p.deadline, "UPDATE", check_ttl)
	if start_err != .None { fail_bucket_management(c, p, start_err) }
}

@(private)
fail_bucket_management :: proc(c: ^nats.Connection, p: ^Bucket_Management, err: Error) {
	if p.status != nil { p.status(c, {}, err, p.target.data) }
	else { p.target.handler(c, {}, err, p.target.data) }
}

@(private)
merge_stream_config :: proc(body, changes: string, allocator: mem.Allocator, duplicate_window: Maybe(time.Duration) = nil) -> ([]byte, bool) {
	// Carry through every field not represented by the update, including
	// unknown extensions, without converting numbers or re-encoding values.
	response, ok := raw_json_fields(body, allocator)
	if !ok { return nil, false }
	fields, found := response["config"]
	if !found { return nil, false }
	stream, valid := raw_json_fields(fields.value, allocator)
	if !valid { return nil, false }
	patch, patch_ok := raw_json_fields(changes, allocator)
	if !patch_ok { return nil, false }
	b := strings.builder_make_len_cap(0, len(fields.value) + len(changes), allocator)
	strings.write_string(&b, changes[:len(changes) - 1])
	if window, set := duplicate_window.?; set { fmt.sbprintf(&b, `,"duplicate_window":%d`, i64(window)) }
	for name, field in stream {
		if name in patch || name == "duplicate_window" && duplicate_window != nil { continue }
		if name == "metadata" && field.value != "null" {
			metadata, metadata_valid := raw_json_fields(field.value, allocator)
			if !metadata_valid { return nil, false }
			// The broker adds these to INFO responses, but they count against
			// the request metadata limit if sent back to UPDATE.
			first := true
			strings.write_string(&b, `,"metadata":{`)
			for key, entry in metadata {
				if key == "_nats.ver" || key == "_nats.level" { continue }
				if !first { strings.write_byte(&b, ',') }
				strings.write_string(&b, entry.member)
				first = false
			}
			strings.write_byte(&b, '}')
			continue
		}
		strings.write_byte(&b, ',')
		strings.write_string(&b, field.member)
	}
	strings.write_byte(&b, '}')
	return transmute([]byte)strings.to_string(b), true
}

@(private) Bucket_Raw_Field :: struct { member, value: string }

@(private)
raw_json_fields :: proc(body: string, allocator: mem.Allocator) -> (map[string]Bucket_Raw_Field, bool) {
	// parse_value uses the ambient allocator when destroying temporary values.
	context.allocator = allocator
	p := json.make_parser(body, .JSON, allocator = allocator)
	if json.expect_token(&p, .Open_Brace) != nil { return nil, false }
	fields := make(map[string]Bucket_Raw_Field, allocator)
	for p.curr_token.kind != .Close_Brace {
		key := p.curr_token
		if json.expect_token(&p, .String) != nil || json.expect_token(&p, .Colon) != nil { return nil, false }
		name, err := json.unquote_string(key, .JSON, allocator)
		if err != nil || name in fields { return nil, false }
		start := p.curr_token.offset
		if _, parse_err := json.parse_value(&p); parse_err != nil { return nil, false }
		end := json.token_end_pos(p.prev_token).offset
		fields[name] = {body[key.offset:end], body[start:end]}
		if !json.allow_token(&p, .Comma) { break }
		if p.curr_token.kind == .Close_Brace { return nil, false }
	}
	if json.expect_token(&p, .Close_Brace) != nil || p.curr_token.kind != .EOF { return nil, false }
	// The tokenizer can report EOF on a NUL byte. Check the actual tail.
	if strings.trim(body[json.token_end_pos(p.prev_token).offset:], " \t\r\n") != "" { return nil, false }
	return fields, true
}
