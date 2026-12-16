package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:encoding/base64"
import "core:encoding/hex"
import "core:encoding/json"
import "core:fmt"
import "core:io"
import "core:mem"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:time"

// A nil Error means success. Descriptions and response fields are borrowed
// until the callback returns. Start errors never invoke a callback.
Error :: union { nats.Error, API_Error, Status, Client_Error, KV_Error }
API_Error :: struct { code, err_code: int, description: string }
Status :: struct { code: int, description: string }
Client_Error :: enum { Invalid_Response, Message_TTL_Not_Supported, Not_Push_Durable, Push_Group_Mismatch, Push_Already_Bound, No_Heartbeat, No_Stream_Response, Publisher_Closed }
DEFAULT_TIMEOUT :: 5 * time.Second

Storage :: enum { File, Memory }
Stream_Retention :: enum { Limits, Interest, Work_Queue }
Stream_Placement :: struct {
	cluster: string,
	tags: []string `json:",omitempty"`,
}
Stream_Republish :: struct {
	src: string `json:",omitempty"`,
	dest: string,
	headers_only: bool `json:",omitempty"`,
}
Stream_Consumer_Limits :: struct {
	inactive_threshold: time.Duration `json:",omitempty"`,
	max_ack_pending: int `json:",omitempty"`,
}
Stream_Config :: struct {
	name: string,
	subjects: []string,
	storage: Storage,
	max_msgs, max_bytes: i64,
	max_age, duplicate_window: time.Duration,
	max_msgs_per_subject, max_msg_size: i64,
	discard_new, allow_rollup, deny_delete, allow_direct: bool,
	num_replicas: int, // Zero defaults to one for creation only.
	description: Maybe(string),
	placement: Maybe(Stream_Placement),
	republish: Maybe(Stream_Republish),
	compression: Maybe(bool), // S2 when true.
	metadata: Maybe(map[string]string),
	allow_msg_ttl: Maybe(bool),
	subject_delete_marker_ttl: Maybe(time.Duration),
	retention: Stream_Retention,
	max_consumers: int,
	discard_new_per_subject, deny_purge, no_ack, sealed, mirror_direct: bool,
	first_seq: u64,
	mirror: Maybe(Stream_Origin),
	sources: []Stream_Origin,
	subject_transform: Maybe(Stream_Subject_Transform),
	consumer_limits: Maybe(Stream_Consumer_Limits),
	allow_msg_counter, allow_atomic, allow_msg_schedules, async_persist, allow_batched: bool,
}
Stream_Origin_Info :: struct {
	name, filter_subject: string,
	lag: u64,
	active: time.Duration,
	subject_transforms: []Stream_Subject_Transform,
}
Cluster_Info :: struct {
	name, leader, raft_group, leader_since, traffic_account: string,
	system_account: bool,
	replicas: []struct {
		name: string,
		current, offline: bool,
		active: time.Duration,
		lag: u64,
	},
}
Stream_Info :: struct {
	config: struct {
		name, storage, retention: string,
		subjects: []string,
		num_replicas: int,
		description, compression: string,
		placement: Maybe(Stream_Placement),
		republish: Maybe(Stream_Republish),
		metadata: map[string]string,
		max_age, duplicate_window, subject_delete_marker_ttl: time.Duration,
		allow_msg_ttl, deny_purge, allow_msg_counter: bool,
		max_msgs_per_subject, max_msg_size: i64,
		allow_direct, allow_rollup_hdrs, sealed, no_ack: bool,
		mirror: Maybe(Stream_Origin),
		sources: []Stream_Origin,
		subject_transform: Maybe(Stream_Subject_Transform),
		discard: string,
		max_consumers: int,
		max_msgs, max_bytes: i64,
		first_seq: u64,
		discard_new_per_subject, deny_delete, mirror_direct: bool,
		consumer_limits: Maybe(Stream_Consumer_Limits),
		allow_atomic, allow_msg_schedules, allow_batched: bool,
		persist_mode: string,
	},
	state: struct {
		messages, bytes, first_seq, last_seq, num_subjects, num_deleted, consumer_count: u64,
		first_ts, last_ts: string,
		deleted: []u64,
		subjects: map[string]u64,
	},
	created: string,
	cluster: Maybe(Cluster_Info),
	mirror: Maybe(Stream_Origin_Info),
	sources: []Stream_Origin_Info,
	total, offset, limit: int, // Page coordinates when requesting per-subject counts.
}
Consumer_Config :: struct {
	name: string `json:",omitempty"`,
	filter_subject: string `json:",omitempty"`,
	ack_wait: time.Duration `json:",omitempty"`,
	max_deliver: int `json:",omitempty"`,
	deliver_subject: string `json:",omitempty"`, // Empty selects pull.
	deliver_group: string `json:",omitempty"`,
	flow_control: bool `json:",omitempty"`,
	idle_heartbeat: time.Duration `json:",omitempty"`,
	durable_name: string `json:",omitempty"`, // Defaults to name unless ephemeral.
	ephemeral: bool `json:"-"`, // Named ephemeral consumer; no durable_name sent.
	description: string `json:",omitempty"`,
	deliver_policy: string `json:",omitempty"`, // all (default), last, new, by_start_sequence, by_start_time, last_per_subject.
	opt_start_seq: u64 `json:",omitempty"`,
	opt_start_time: string `json:",omitempty"`, // RFC3339.
	ack_policy: string `json:",omitempty"`, // explicit (default), all, none.
	backoff: []time.Duration `json:",omitempty"`,
	replay_policy: string `json:",omitempty"`, // instant (default), original.
	rate_limit_bps: u64 `json:",omitempty"`,
	sample_freq: string `json:",omitempty"`,
	max_waiting, max_ack_pending: int `json:",omitempty"`,
	headers_only: bool `json:",omitempty"`,
	max_batch, max_bytes: int `json:",omitempty"`,
	max_expires, inactive_threshold: time.Duration `json:",omitempty"`,
	num_replicas: int `json:",omitempty"`,
	mem_storage: bool `json:",omitempty"`,
	filter_subjects: []string `json:",omitempty"`,
	metadata: map[string]string `json:",omitempty"`,
	pause_until: string `json:",omitempty"`, // RFC3339.
	priority_policy: string `json:",omitempty"`, // Empty (default), pinned_client, overflow, prioritized.
	priority_timeout: time.Duration `json:",omitempty"`,
	priority_groups: []string `json:",omitempty"`,
	filter_endpoint: bool `json:"-"`, // Require the filter-scoped API subject; needs a literal filter_subject.
}
Consumer_Sequence :: struct { consumer_seq, stream_seq: u64, last_active: string }
Consumer_Priority_Group :: struct { group, pinned_client_id, pinned_ts: string }
@(private) Consumer_Unpin_Result :: struct {}
Consumer_Info :: struct {
	stream_name, name: string,
	num_ack_pending, num_pending, num_redelivered: u64,
	config: Consumer_Config,
	push_bound: bool,
	created, ts: string,
	delivered, ack_floor: Consumer_Sequence,
	num_waiting: int,
	paused: bool,
	pause_remaining: time.Duration,
	priority_groups: []Consumer_Priority_Group,
	cluster: Maybe(struct {
		name, leader: string,
		replicas: []struct { name: string, current, offline: bool, active: time.Duration, lag: u64 },
	}),
}
Consumer_Reset :: struct {
	info: Consumer_Info,
	reset_seq: u64,
}
Consumer_Pause :: struct {
	paused: bool,
	pause_until: string, // RFC3339, borrowed until the callback returns.
	pause_remaining: time.Duration,
}
Pub_Ack :: struct {
	stream: string,
	sequence: u64 `json:"seq"`,
	duplicate: bool,
	domain: string,
	value: string `json:"val"`,
}
Publish_Schedule :: struct {
	trigger: union { time.Time, time.Duration, string }, // UTC instant, interval, or cron expression.
	target, source, time_zone: string,
	ttl: time.Duration, // Applies to generated messages, not the schedule itself.
	ttl_never, rollup: bool,
}
Publish_Conditions :: struct {
	last_sequence, last_subject_sequence: Maybe(u64), // Explicit zero asserts no previous message.
	last_subject: string, // Optional subject filter (including wildcards) for last_subject_sequence; defaults to the publish subject.
	last_msg_id: string,
	ttl: time.Duration, // At least one second; zero omits the header.
	schedule: Maybe(Publish_Schedule),
}
Publish_Retry :: struct {
	attempts: int, // Additional sends after protocol 503; zero disables retries.
	wait: time.Duration, // Must be positive when attempts is positive.
}
DEFAULT_PUBLISH_RETRY :: Publish_Retry{2, 250 * time.Millisecond}
Delete_Result :: struct { success: bool }
Purge_Result :: struct { success: bool, purged: u64 }
Account_Limits :: struct {
	max_memory, max_storage: i64,
	max_streams, max_consumers, max_ack_pending: int,
	memory_max_stream_bytes, storage_max_stream_bytes: i64,
	max_bytes_required: bool,
}
Account_Tier :: struct {
	memory, storage, streams, consumers, reserved_memory, reserved_storage: u64,
	limits: Account_Limits,
}
Account_Info :: struct {
	memory, storage, streams, consumers, reserved_memory, reserved_storage: u64,
	limits: Account_Limits,
	domain: string,
	api: Maybe(struct { total, errors, inflight: u64, level: int }),
	tiers: map[string]Account_Tier,
}
Names_Page :: struct {
	total, offset, limit: int,
	streams, consumers: []string,
}
Streams_Page :: struct {
	total, offset, limit: int,
	streams: []Stream_Info,
	missing: []string,
	offline: map[string]string,
}
Consumers_Page :: struct {
	total, offset, limit: int,
	consumers: []Consumer_Info,
	missing: []string,
	offline: map[string]string,
}
Stored_Message :: struct {
	subject, created: string,
	revision: u64,
	value: []byte,
	headers: string,
}
Stored_Message_Handler :: #type proc(^nats.Connection, Stored_Message, Error, rawptr)

Stream_Handler :: #type proc(c: ^nats.Connection, value: Stream_Info, err: Error, data: rawptr)
Consumer_Handler :: #type proc(c: ^nats.Connection, value: Consumer_Info, err: Error, data: rawptr)
Reset_Handler :: #type proc(c: ^nats.Connection, value: Consumer_Reset, err: Error, data: rawptr)
Pause_Handler :: #type proc(c: ^nats.Connection, value: Consumer_Pause, err: Error, data: rawptr)
Publish_Handler :: #type proc(c: ^nats.Connection, value: Pub_Ack, err: Error, data: rawptr)
Delete_Handler :: #type proc(c: ^nats.Connection, value: Delete_Result, err: Error, data: rawptr)
Purge_Handler :: #type proc(c: ^nats.Connection, value: Purge_Result, err: Error, data: rawptr)
Account_Handler :: #type proc(c: ^nats.Connection, value: Account_Info, err: Error, data: rawptr)
Names_Handler :: #type proc(c: ^nats.Connection, value: Names_Page, err: Error, data: rawptr)
Stream_Name_Handler :: #type proc(c: ^nats.Connection, name: string, err: Error, data: rawptr)
Streams_Handler :: #type proc(c: ^nats.Connection, value: Streams_Page, err: Error, data: rawptr)
Consumers_Handler :: #type proc(c: ^nats.Connection, value: Consumers_Page, err: Error, data: rawptr)

account_info :: proc(c: ^nats.Connection, handler: Account_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	return rpc(Account_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "INFO"), nil, handler, data, timeout)
}

// Names are borrowed; use the returned offset and actual count for the next page.
// A subject filter selects streams with intersecting subjects, as in stream_list.
stream_names :: proc(c: ^nats.Connection, offset: int, handler: Names_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}, filter := "") -> (nats.Request_ID, nats.Error) {
	if offset < 0 || (filter != "" && !valid_filter(filter)) { return 0, .Invalid_Argument }
	return control(Names_Page, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.NAMES"),
		struct { offset: int, subject: string `json:",omitempty"` }{offset, filter}, handler, data, timeout)
}

// Return the first name in broker order for an intersecting subject filter.
// No match reports API_Error 404/10059. The name is borrowed.
stream_name_by_subject :: proc(c: ^nats.Connection, subject: string, handler: Stream_Name_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if handler == nil || !valid_filter(subject) || timeout <= 0 { return 0, .Invalid_Argument }
	Pending :: struct { handler: Stream_Name_Handler, data: rawptr, allocator: mem.Allocator }
	p := new_clone(Pending{handler, data, context.allocator})
	id, err := stream_names(c, 0, proc(c: ^nats.Connection, page: Names_Page, err: Error, data: rawptr) {
		p := (^Pending)(data)^
		free(data, p.allocator)
		if err != nil { p.handler(c, "", err, p.data) }
		else if len(page.streams) == 0 { p.handler(c, "", API_Error{404, 10059, "stream not found"}, p.data) }
		else if page.streams[0] == "" { p.handler(c, "", Client_Error.Invalid_Response, p.data) }
		else { p.handler(c, page.streams[0], nil, p.data) }
	}, p, timeout, route, filter = subject)
	if err != .None { free(p, p.allocator) }
	return id, err
}

// List detailed stream information. A subject filter selects streams whose
// subjects intersect the filter. All page contents are borrowed.
stream_list :: proc(c: ^nats.Connection, offset: int, handler: Streams_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, filter := "", route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if offset < 0 || (filter != "" && !valid_filter(filter)) { return 0, .Invalid_Argument }
	return control(Streams_Page, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.LIST"), struct { offset: int, subject: string }{offset, filter}, handler, data, timeout)
}

consumer_names :: proc(c: ^nats.Connection, stream: string, offset: int, handler: Names_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || offset < 0 { return 0, .Invalid_Argument }
	return control(Names_Page, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.NAMES.%s", stream), struct { offset: int }{offset}, handler, data, timeout)
}

consumer_list :: proc(c: ^nats.Connection, stream: string, offset: int, handler: Consumers_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || offset < 0 { return 0, .Invalid_Argument }
	return control(Consumers_Page, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.LIST.%s", stream), struct { offset: int }{offset}, handler, data, timeout)
}

// Create, update and upsert reject configs that exceed the reply-size budget before sending.
stream_create :: proc(c: ^nats.Connection, config: Stream_Config, handler: Stream_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	return stream_configure(c, config, handler, data, timeout, "CREATE", route)
}

// Replaces the configuration, including defaults for omitted fields. Use only
// for streams whose required settings are represented by Stream_Config.
// Set num_replicas explicitly; read it from stream_info to retain it.
stream_update :: proc(c: ^nats.Connection, config: Stream_Config, handler: Stream_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if config.num_replicas == 0 { return 0, .Invalid_Argument }
	return stream_configure(c, config, handler, data, timeout, "UPDATE", route)
}

// Like stream_update, this replaces the configuration. Create is attempted
// only after an explicit stream-not-found reply and shares the same deadline.
stream_create_or_update :: proc(c: ^nats.Connection, config: Stream_Config, handler: Stream_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	context.allocator = runtime.heap_allocator()
	if timeout <= 0 || handler == nil || config.num_replicas == 0 { return .Invalid_Argument }
	deadline := time.tick_add(time.tick_now(), timeout)
	payload, encode_err := encode_stream_config(config)
	if encode_err != .None { return encode_err }
	Pending :: struct {
		handler: Stream_Handler,
		data: rawptr,
		payload: []byte,
		name: string,
		route: Route,
		deadline: time.Tick,
		sealed, confirm_config: bool,
	}
	confirm_config := needs_stream_confirmation(config)
	p := new_clone(Pending{handler, data, payload, strings.clone(config.name), route,
		deadline, config.sealed, confirm_config})
	_, err := rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.UPDATE.%s", config.name), payload,
		proc(c: ^nats.Connection, info: Stream_Info, err: Error, data: rawptr) {
			context.allocator = runtime.heap_allocator()
			p := (^Pending)(data)
			defer { delete(p.name); delete(p.payload); free(p) }
			if api, ok := err.(API_Error); ok && api.code == 404 && api.err_code == 10059 && !p.sealed {
				_, start_err := rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.CREATE.%s", p.name),
					p.payload, p.handler, p.data, p.deadline,
					expected_stream = p.name, confirm_config = p.confirm_config)
				if start_err != .None { p.handler(c, {}, start_err, p.data) }
			} else { p.handler(c, info, err, p.data) }
		}, p, deadline, expected_stream = config.name, confirm_config = confirm_config, upsert_update = true)
	if err != .None { delete(p.name); delete(p.payload); free(p) }
	return err
}

@(private)
stream_configure :: proc(c: ^nats.Connection, config: Stream_Config, handler: Stream_Handler, data: rawptr, timeout: time.Duration, action: string, route: Route) -> (nats.Request_ID, nats.Error) {
	if timeout <= 0 || handler == nil || (action == "CREATE" && config.sealed) { return 0, .Invalid_Argument }
	payload, err := encode_stream_config(config)
	if err != .None { return 0, err }
	defer delete(payload)
	return rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.%s.%s", action, config.name),
		payload, handler, data, time.tick_add(time.tick_now(), timeout), expected_stream = config.name,
		confirm_config = needs_stream_confirmation(config))
}

@(private)
needs_stream_confirmation :: proc(config: Stream_Config) -> bool {
	return config.subject_transform != nil || len(config.sources) != 0 || config.allow_batched || config.allow_msg_schedules
}

// Budget for two copies of the config (including normalized source/mirror
// fields) under Core's 1 MiB inbound limit, leaving 256 KiB for the envelope.
// This bounds the caller's contribution, not dynamic broker reply fields.
@(private) MAX_STREAM_CONFIG_ECHO :: 384 * 1024

@(private)
encode_stream_config :: proc(config: Stream_Config) -> ([]byte, nats.Error) {
	wire, ok := checked_stream_wire(config)
	if !ok { return nil, .Invalid_Argument }
	output: struct { payload: [dynamic]byte, remaining: int } = {nil, MAX_STREAM_CONFIG_ECHO}
	writer := io.Writer{proc(data: rawptr, mode: io.Stream_Mode, p: []byte, _: i64, _: io.Seek_From) -> (i64, io.Error) {
		if mode != .Write { return 0, .Unsupported }
		out := (^struct { payload: [dynamic]byte, remaining: int })(data)
		if len(p) > out.remaining { return 0, .Buffer_Full }
		remaining := out.remaining - len(p)
		for b in p {
			// Go can expand HTML characters to six bytes, and may escape
			// Unicode separators or replace invalid UTF-8 in the echo.
			if b == '<' || b == '>' || b == '&' { remaining -= 5 }
			else if b >= 128 { remaining -= 2 }
			if remaining < 0 { return 0, .Buffer_Full }
		}
		out.remaining = remaining
		n, err := append(&out.payload, ..p)
		return i64(n), .None if err == .None else .Unknown
	}, &output}
	err := json.marshal_to_writer(writer, wire, &json.Marshal_Options{})
	if err != nil {
		delete(output.payload)
		if err == json.Marshal_Error(io.Error.Buffer_Full) { return nil, .Payload_Too_Large }
		return nil, .Invalid_Argument
	}
	return output.payload[:], .None
}

@(private)
checked_stream_wire :: proc(config: Stream_Config) -> (Stream_Config_Wire, bool) {
	if !valid_name(config.name) ||
	   config.max_msgs < -1 || config.max_bytes < -1 || config.max_age < 0 || config.duplicate_window < 0 ||
	   config.num_replicas < 0 || config.num_replicas > 5 || config.max_consumers < -1 ||
	   (config.mirror != nil && (len(config.subjects) != 0 || len(config.sources) != 0)) ||
	   (config.discard_new_per_subject && (!config.discard_new || config.max_msgs_per_subject <= 0)) ||
	   (config.deny_purge && (config.subject_delete_marker_ttl.? or_else 0) > 0) ||
	   config.max_msgs_per_subject < -1 || config.max_msg_size < -1 || config.max_msg_size > i64(max(i32)) ||
	   !valid_stream_options(config.republish, config.allow_msg_ttl, config.subject_delete_marker_ttl) { return {}, false }
	for subject in config.subjects { if !valid_filter(subject) { return {}, false } }
	if mirror, present := config.mirror.?; present && !valid_stream_origin(mirror, config.name) { return {}, false }
	for source in config.sources { if !valid_stream_origin(source, config.name) { return {}, false } }
	if transform, present := config.subject_transform.?; present && !valid_stream_transform(transform) { return {}, false }
	wire := stream_config_wire(config)
	wire.num_replicas = max(config.num_replicas, 1)
	return wire, true
}

@(private)
valid_stream_origin :: proc(origin: Stream_Origin, target: string) -> bool {
	if !valid_name(origin.name) || (origin.external == nil && origin.name == target) ||
	   (origin.filter_subject != "" && (!valid_filter(origin.filter_subject) || len(origin.subject_transforms) != 0)) ||
	   (origin.opt_start_time != "" && (origin.opt_start_seq != 0 || !valid_rfc3339_nano(origin.opt_start_time))) { return false }
	for transform in origin.subject_transforms { if !valid_stream_transform(transform) { return false } }
	return true
}

@(private)
valid_stream_transform :: proc(transform: Stream_Subject_Transform) -> bool {
	// The destination accepts broker-specific transform functions, not just NATS filters.
	return transform.dest != "" && (transform.src == "" || valid_filter(transform.src))
}

@(private) Stream_Config_Wire :: struct {
	name: string `json:",omitempty"`,
	storage: string,
	subjects: []string `json:",omitempty"`,
	mirror: Maybe(Stream_Origin) `json:",omitempty"`,
	sources: []Stream_Origin `json:",omitempty"`,
	max_msgs: Maybe(i64) `json:",omitempty"`,
	max_bytes, max_msgs_per_subject, max_msg_size: i64,
	max_age: time.Duration,
	duplicate_window: Maybe(time.Duration) `json:",omitempty"`,
	num_replicas: Maybe(int) `json:",omitempty"`,
	discard: string `json:",omitempty"`,
	allow_rollup_hdrs, deny_delete, allow_direct: Maybe(bool) `json:",omitempty"`,
	description: Maybe(string) `json:",omitempty"`,
	placement: Maybe(Stream_Placement) `json:",omitempty"`,
	republish: union { Stream_Republish, json.Null } `json:",omitempty"`,
	compression: Maybe(string) `json:",omitempty"`,
	metadata: Maybe(map[string]string) `json:",omitempty"`,
	allow_msg_ttl: Maybe(bool) `json:",omitempty"`,
	subject_delete_marker_ttl: Maybe(time.Duration) `json:",omitempty"`,
	retention: string `json:",omitempty"`,
	max_consumers: Maybe(int) `json:",omitempty"`,
	discard_new_per_subject, deny_purge, no_ack, sealed, mirror_direct: Maybe(bool) `json:",omitempty"`,
	first_seq: Maybe(u64) `json:",omitempty"`,
	subject_transform: Maybe(Stream_Subject_Transform) `json:",omitempty"`,
	consumer_limits: Maybe(Stream_Consumer_Limits) `json:",omitempty"`,
	allow_msg_counter, allow_atomic, allow_msg_schedules, allow_batched: Maybe(bool) `json:",omitempty"`,
	persist_mode: string `json:",omitempty"`,
}

@(private)
valid_stream_options :: proc(republish: Maybe(Stream_Republish), allow_ttl: Maybe(bool), marker_ttl: Maybe(time.Duration)) -> bool {
	if rp, present := republish.?; present {
		if rp.dest == "" {
			if rp.src != "" || rp.headers_only { return false }
		} else if rp.src != "" && !valid_filter(rp.src) { return false }
		// Destination transforms have a different grammar from subject filters.
	}
	if ttl, present := marker_ttl.?; present && ttl != 0 {
		return ttl >= time.Second && !(allow_ttl != nil && !allow_ttl.?)
	}
	return true
}

@(private)
stream_config_wire :: proc(config: Stream_Config) -> Stream_Config_Wire {
	wire := Stream_Config_Wire{
		name = config.name, storage = "memory" if config.storage == .Memory else "file", subjects = config.subjects,
		max_bytes = config.max_bytes, max_age = config.max_age,
		max_msgs_per_subject = config.max_msgs_per_subject, max_msg_size = config.max_msg_size,
		discard = "new" if config.discard_new else "",
		description = config.description, placement = config.placement, metadata = config.metadata,
		allow_msg_ttl = config.allow_msg_ttl, subject_delete_marker_ttl = config.subject_delete_marker_ttl,
		mirror = config.mirror, sources = config.sources, subject_transform = config.subject_transform,
		consumer_limits = config.consumer_limits,
		persist_mode = "async" if config.async_persist else "",
	}
	if config.max_consumers != 0 { wire.max_consumers = config.max_consumers }
	if config.first_seq != 0 { wire.first_seq = config.first_seq }
	if config.discard_new_per_subject { wire.discard_new_per_subject = true }
	if config.deny_purge { wire.deny_purge = true }
	if config.no_ack { wire.no_ack = true }
	if config.sealed { wire.sealed = true }
	if config.mirror_direct { wire.mirror_direct = true }
	if config.allow_msg_counter { wire.allow_msg_counter = true }
	if config.allow_atomic { wire.allow_atomic = true }
	if config.allow_batched { wire.allow_batched = true }
	if config.allow_msg_schedules { wire.allow_msg_schedules = true }
	switch config.retention {
	case .Limits: // Default on the broker.
	case .Interest: wire.retention = "interest"
	case .Work_Queue: wire.retention = "workqueue"
	}
	if config.max_msgs != 0 { wire.max_msgs = config.max_msgs }
	if config.allow_rollup { wire.allow_rollup_hdrs = true }
	if config.deny_delete { wire.deny_delete = true }
	if config.allow_direct { wire.allow_direct = true }
	if config.num_replicas != 0 { wire.num_replicas = config.num_replicas }
	if config.duplicate_window != 0 { wire.duplicate_window = config.duplicate_window }
	if rp, ok := config.republish.?; ok {
		if rp.dest != "" { wire.republish = rp }
		else { wire.republish = json.Null(nil) }
	}
	if compressed, ok := config.compression.?; ok { wire.compression = "s2" if compressed else "none" }
	if ttl, ok := config.subject_delete_marker_ttl.?; ok && ttl > 0 { wire.allow_msg_ttl = true }
	return wire
}

// Request optional deleted sequences and a single page of per-subject counts.
// The reply is borrowed until handler returns. Use stream_list_subjects to
// traverse all subject pages, or pass offset + len(info.state.subjects) manually.
stream_info :: proc(c: ^nats.Connection, stream: string, handler: Stream_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, route: Route = {}, deleted_details := false, subjects_filter := "", offset := 0) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || offset < 0 || (subjects_filter == "" && offset != 0) ||
	   (subjects_filter != "" && !valid_filter(subjects_filter)) { return 0, .Invalid_Argument }
	subject := api_subject(&Routed_Subject_Buffer{}, route, "STREAM.INFO.%s", stream)
	if !deleted_details && subjects_filter == "" { return rpc(Stream_Info, c, subject, nil, handler, data, timeout, expected_stream = stream) }
	wire := struct { deleted_details: bool, subjects_filter: string, offset: int }{deleted_details, subjects_filter, offset}
	return control(Stream_Info, c, subject, wire, handler, data, timeout, expected_stream = stream)
}

stream_delete :: proc(c: ^nats.Connection, stream: string, handler: Delete_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) { return 0, .Invalid_Argument }
	return rpc(Delete_Result, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.DELETE.%s", stream), nil, handler, data, timeout)
}

// An empty filter selects the entire stream. A sequence is exclusive and
// cannot be combined with keep. With neither set, remove all matches.
stream_purge :: proc(c: ^nats.Connection, stream: string, handler: Purge_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, filter := "", keep: u64 = 0, route: Route = {}, sequence: u64 = 0) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || (filter != "" && !valid_filter(filter)) || (keep != 0 && sequence != 0) { return 0, .Invalid_Argument }
	wire := struct { filter: string, keep: u64, seq: u64 `json:",omitempty"` }{filter, keep, sequence}
	return control(Purge_Result, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.PURGE.%s", stream), wire, handler, data, timeout)
}

// Select by exact sequence, last matching subject, or first matching subject
// at or after sequence (zero starts at the beginning).
// Set direct for a replica-served read from a stream with AllowDirect.
// Direct replies include the broker's metadata headers and can be stale.
// Direct selectors use DIRECT.GET.<stream> with a JSON body. If a mirror
// answers for the origin, the fallback needs STREAM.MSG.GET permission as
// well. The returned Request_ID applies to the initial request only.
stream_get_message :: proc(c: ^nats.Connection, stream: string, handler: Stored_Message_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT, sequence: u64 = 0, last_by_subject := "", route: Route = {}, next_by_subject := "",
	direct := false) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || handler == nil || timeout <= 0 ||
	   (last_by_subject != "" && (sequence != 0 || next_by_subject != "" || !valid_filter(last_by_subject))) ||
	   (next_by_subject != "" && !valid_filter(next_by_subject)) ||
	   (sequence == 0 && last_by_subject == "" && next_by_subject == "") { return 0, .Invalid_Argument }
	if direct { context.allocator = runtime.heap_allocator() }
	wire := struct {
		seq: u64 `json:",omitempty"`,
		last_by_subj, next_by_subj: string `json:",omitempty"`,
	}{sequence, last_by_subject, next_by_subject}
	deadline := time.tick_add(time.tick_now(), timeout)
	payload, marshal_err := json.marshal(wire)
	if marshal_err != nil { return 0, .Invalid_Argument }
	defer delete(payload)
	heap := runtime.heap_allocator()
	p := new_clone(Stored_Message_Request{handler = handler, data = data, sequence = sequence,
		filter = strings.clone(next_by_subject if next_by_subject != "" else last_by_subject, heap),
		stream = strings.clone(stream, heap) if direct else "", next = next_by_subject != ""}, heap)
	id: nats.Request_ID
	err: nats.Error
	if direct {
		p.route, p.deadline = route, deadline
		p.payload = slice.clone(payload, heap)
		id, err = api_request_until(c, api_subject(&Routed_Subject_Buffer{}, route, "DIRECT.GET.%s", stream), payload, deadline,
			proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
				p := (^Stored_Message_Request)(data)
				forwarded := false
				defer if !forwarded { free_stored_message_request(p) }
				if err != .None { p.handler(c, {}, err, p.data); return }
				if status, found := wire_status(msg); found { p.handler(c, {}, status, p.data); return }
				stream, subject, revision, created, valid := direct_message_metadata(msg)
				if !valid || !valid_stored_message_selection(p, subject, revision, created) {
					p.handler(c, {}, Client_Error.Invalid_Response, p.data)
					return
				}
				if stream != p.stream {
					// A MirrorDirect replica can answer for the origin under its own name.
					context.allocator = runtime.heap_allocator()
					_, start_err := rpc_until(Stored_KV_Response, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.MSG.GET.%s", p.stream),
						p.payload, on_stored_message, p, p.deadline)
					if start_err == .None { forwarded = true }
					else { p.handler(c, {}, start_err, p.data) }
					return
				}
				p.handler(c, {subject, created, revision, msg.data, msg.headers}, nil, p.data)
			}, p)
	} else {
		id, err = rpc_until(Stored_KV_Response, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.MSG.GET.%s", stream), payload,
			on_stored_message, p, deadline)
	}
	if err != .None { free_stored_message_request(p) }
	return id, err
}

@(private) Stored_Message_Request :: struct {
	handler: Stored_Message_Handler,
	data: rawptr,
	sequence: u64,
	filter, stream: string,
	next: bool,
	route: Route,
	deadline: time.Tick,
	payload: []byte,
}

@(private)
on_stored_message :: proc(c: ^nats.Connection, response: Stored_KV_Response, err: Error, data: rawptr) {
	p := (^Stored_Message_Request)(data)
	defer free_stored_message_request(p)
	if err != nil { p.handler(c, {}, err, p.data); return }
	m := response.message
	value, value_err := base64.decode(m.data, options = {.Strict})
	defer delete(value)
	headers, headers_err := base64.decode(m.hdrs, options = {.Strict})
	defer delete(headers)
	if value_err != nil || headers_err != nil || !valid_stored_message_selection(p, m.subject, m.seq, m.time) {
		p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		return
	}
	p.handler(c, {m.subject, m.time, m.seq, value, string(headers)}, nil, p.data)
}

@(private)
free_stored_message_request :: proc(p: ^Stored_Message_Request) {
	heap := runtime.heap_allocator()
	delete(p.filter, heap)
	delete(p.stream, heap)
	delete(p.payload, heap)
	free(p, heap)
}

@(private)
valid_stored_message_selection :: proc(p: ^Stored_Message_Request, subject: string, sequence: u64, created: string) -> bool {
	return subject != "" && sequence > 0 && created != "" &&
		(sequence >= p.sequence if p.next else p.sequence == 0 || sequence == p.sequence) &&
		(p.filter == "" || matches_filter(subject, p.filter))
}

stream_delete_message :: proc(c: ^nats.Connection, stream: string, sequence: u64, handler: Delete_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, erase := false, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || sequence == 0 { return 0, .Invalid_Argument }
	return control(Delete_Result, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.MSG.DELETE.%s", stream),
		struct { seq: u64, no_erase: bool }{sequence, !erase}, handler, data, timeout)
}

// Opt into the filter-scoped endpoint with config.filter_endpoint.
consumer_create :: proc(c: ^nats.Connection, stream: string, config: Consumer_Config, handler: Consumer_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	return consumer_configure(c, stream, config, handler, data, timeout, "create", route)
}

// Replaces the supported consumer configuration, not a field
// patch. Omitted filter and ACK settings are not carried forward. Opt into
// the filter-scoped endpoint with config.filter_endpoint.
consumer_update :: proc(c: ^nats.Connection, stream: string, config: Consumer_Config, handler: Consumer_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	return consumer_configure(c, stream, config, handler, data, timeout, "update", route)
}

// Create or replace the supported consumer configuration in one
// broker request. This is not a field patch.
consumer_create_or_update :: proc(c: ^nats.Connection, stream: string, config: Consumer_Config, handler: Consumer_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	return consumer_configure(c, stream, config, handler, data, timeout, "", route)
}

@(private)
consumer_configure :: proc(c: ^nats.Connection, stream: string, config: Consumer_Config, handler: Consumer_Handler, data: rawptr, timeout: time.Duration, action: string, route: Route) -> (nats.Request_ID, nats.Error) {
	config := config
	literal_filter := config.filter_subject != "" && !strings.contains_any(config.filter_subject, "*>")
	if config.filter_endpoint && !literal_filter { return 0, .Invalid_Argument }
	if config.name == "" { config.name = config.durable_name }
	generated: []byte
	defer delete(generated)
	if config.name == "" && action != "update" {
		random: [16]byte
		crypto.rand_bytes(random[:])
		generated = hex.encode(random[:])
		config.name, config.ephemeral = string(generated), true
	}
	if !valid_name(stream) || !valid_name(config.name) || config.ack_wait < 0 || config.max_deliver < -1 ||
	   (config.filter_subject != "" && !valid_filter(config.filter_subject)) ||
	   (config.filter_subject != "" && len(config.filter_subjects) != 0) ||
	   (config.durable_name != "" && (config.durable_name != config.name || config.ephemeral)) ||
	   !valid_push_config(config) {
		return 0, .Invalid_Argument
	}
	for filter in config.filter_subjects { if !valid_filter(filter) { return 0, .Invalid_Argument } }
	if !config.ephemeral { config.durable_name = config.name }
	if config.ack_policy == "" { config.ack_policy = "explicit" }
	wire: struct {
		stream_name: string,
		action: string `json:",omitempty"`,
		config: Consumer_Config,
	} = {stream, action, config}
	buf: Routed_Subject_Buffer
	subject: RPC_Target
	if literal_filter && (config.filter_endpoint || action == "") {
		subject = api_subject(&buf, route, "CONSUMER.CREATE.%s.%s.%s", stream, config.name, config.filter_subject)
	} else {
		subject = api_subject(&buf, route, "CONSUMER.CREATE.%s.%s", stream, config.name)
	}
	return control(Consumer_Info, c, subject, wire, handler, data, timeout, confirm_config = len(config.filter_subjects) != 0)
}

consumer_info :: proc(c: ^nats.Connection, stream, consumer: string, handler: Consumer_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	return rpc(Consumer_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.INFO.%s.%s", stream, consumer), nil, handler, data, timeout)
}

consumer_delete :: proc(c: ^nats.Connection, stream, consumer: string, handler: Delete_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	return rpc(Delete_Result, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.DELETE.%s.%s", stream, consumer), nil, handler, data, timeout)
}

// Reset delivery to the broker's default (normally the first unacknowledged
// message), or pass an inclusive stream sequence. Stop active pulls first.
consumer_reset :: proc(c: ^nats.Connection, stream, consumer: string, handler: Reset_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}, sequence: u64 = 0) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	request: struct { seq: Maybe(u64) `json:",omitempty"` }
	if sequence != 0 { request.seq = sequence }
	return control(Consumer_Reset, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.RESET.%s.%s", stream, consumer),
		request, handler, data, timeout, expected_stream = stream, expected_consumer = consumer)
}

// Pause delivery until an absolute broker wall-clock time, without replacing
// the consumer configuration. Use consumer_resume to clear the pause.
consumer_pause :: proc(c: ^nats.Connection, stream, consumer: string, until: time.Time, handler: Pause_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	stamp, ok := time.time_to_rfc3339(until)
	defer delete(stamp)
	if !ok { return 0, .Invalid_Argument }
	return control(Consumer_Pause, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.PAUSE.%s.%s", stream, consumer),
		struct { pause_until: string }{stamp}, handler, data, timeout)
}

consumer_resume :: proc(c: ^nats.Connection, stream, consumer: string, handler: Pause_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) { return 0, .Invalid_Argument }
	return rpc(Consumer_Pause, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.PAUSE.%s.%s", stream, consumer),
		transmute([]byte)string("{}"), handler, data, timeout)
}

// Release the pinned client of a priority group. The broker validates the group.
consumer_unpin :: proc(c: ^nats.Connection, stream, consumer, group: string, handler: Ack_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) || group == "" || handler == nil { return 0, .Invalid_Argument }
	Pending :: struct { handler: Ack_Handler, data: rawptr, allocator: mem.Allocator }
	p := new_clone(Pending{handler, data, context.allocator})
	id, err := control(Consumer_Unpin_Result, c, api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.UNPIN.%s.%s", stream, consumer),
		struct { group: string }{group}, proc(c: ^nats.Connection, _: Consumer_Unpin_Result, err: Error, data: rawptr) {
		p := (^Pending)(data)^
		free((^Pending)(data), p.allocator)
		p.handler(c, err, p.data)
	}, p, timeout)
	if err != .None { free(p) }
	return id, err
}

// Retry only explicit no-responders replies. Every attempt shares the same
// deadline and Request_ID; a timeout can mean the original message was stored.
publish :: proc(c: ^nats.Connection, subject: string, payload: []byte, handler: Publish_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, headers: []nats.Header = nil, msg_id := "", expected_stream := "",
	conditions: Publish_Conditions = {}, retry := DEFAULT_PUBLISH_RETRY) -> (nats.Request_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return publish_until(c, subject, payload, handler, data, time.tick_add(time.tick_now(), timeout), headers, msg_id, expected_stream, conditions, retry)
}

@(private)
publish_until :: proc(c: ^nats.Connection, subject: string, payload: []byte, handler: Publish_Handler,
	data: rawptr, deadline: time.Tick, headers: []nats.Header, msg_id, expected_stream: string,
	conditions: Publish_Conditions = {}, retry: Maybe(Publish_Retry) = nil) -> (nats.Request_ID, nats.Error) {
	if len(headers) > 128 || (expected_stream != "" && !valid_name(expected_stream)) ||
	   (conditions.last_subject != "" && (conditions.last_subject_sequence == nil || !valid_filter(conditions.last_subject))) ||
	   (conditions.ttl != 0 && conditions.ttl < time.Second) { return 0, .Invalid_Argument }
	fields: [128 + 7 + 6]nats.Header // Caller fields, publish conditions, schedule.
	n := copy(fields[:], headers)
	for header in headers {
		if strings.equal_fold(header.name, "Nats-Msg-Id") || strings.equal_fold(header.name, "Nats-Expected-Stream") { return 0, .Invalid_Argument }
		if conditions.schedule != nil && len(header.name) >= len("Nats-Schedule") &&
		   strings.equal_fold(header.name[:len("Nats-Schedule")], "Nats-Schedule") &&
		   (len(header.name) == len("Nats-Schedule") || header.name[len("Nats-Schedule")] == '-') { return 0, .Invalid_Argument }
		if conditions.last_subject_sequence != nil && strings.equal_fold(header.name, "Nats-Expected-Last-Subject-Sequence-Subject") {
			return 0, .Invalid_Argument
		}
	}
	if msg_id != "" { fields[n] = {"Nats-Msg-Id", msg_id}; n += 1 }
	if expected_stream != "" { fields[n] = {"Nats-Expected-Stream", expected_stream}; n += 1 }
	start := n
	seq_buf, subject_seq_buf: [20]byte
	ttl_buf: [24]byte
	if seq, present := conditions.last_sequence.?; present {
		fields[n] = {"Nats-Expected-Last-Sequence", fmt.bprintf(seq_buf[:], "%d", seq)}; n += 1
	}
	if seq, present := conditions.last_subject_sequence.?; present {
		fields[n] = {"Nats-Expected-Last-Subject-Sequence", fmt.bprintf(subject_seq_buf[:], "%d", seq)}; n += 1
	}
	if conditions.last_subject != "" { fields[n] = {"Nats-Expected-Last-Subject-Sequence-Subject", conditions.last_subject}; n += 1 }
	if conditions.last_msg_id != "" { fields[n] = {"Nats-Expected-Last-Msg-Id", conditions.last_msg_id}; n += 1 }
	if conditions.ttl != 0 { fields[n] = {"Nats-TTL", fmt.bprintf(ttl_buf[:], "%dns", i64(conditions.ttl))}; n += 1 }
	for header in headers {
		for option in fields[start:n] { if strings.equal_fold(header.name, option.name) { return 0, .Invalid_Argument } }
	}
	trigger_buf: [40]byte
	schedule_ttl_buf: [24]byte
	if s, present := conditions.schedule.?; present {
		if !valid_filter(s.target) || strings.contains_any(s.target, "*>") || s.target == subject ||
		   (s.source != "" && (!valid_filter(s.source) || strings.contains_any(s.source, "*>"))) ||
		   s.ttl < 0 || (s.ttl_never && s.ttl != 0) { return 0, .Invalid_Argument }
		trigger: string
		switch v in s.trigger {
		case time.Time:
			stamp, ok := time.time_to_rfc3339(v, include_nanos = false)
			defer delete(stamp)
			if !ok || s.time_zone != "" { return 0, .Invalid_Argument }
			trigger = fmt.bprintf(trigger_buf[:], "@at %s", stamp)
		case time.Duration:
			if v < time.Second || s.time_zone != "" { return 0, .Invalid_Argument }
			trigger = fmt.bprintf(trigger_buf[:], "@every %dns", i64(v))
		case string:
			trigger = strings.trim_space(v)
			if trigger == "" || strings.has_prefix(trigger, "@at ") || strings.has_prefix(trigger, "@every ") { return 0, .Invalid_Argument }
		case nil: return 0, .Invalid_Argument
		}
		fields[n] = {"Nats-Schedule", trigger}; n += 1
		fields[n] = {"Nats-Schedule-Target", s.target}; n += 1
		if s.source != "" { fields[n] = {"Nats-Schedule-Source", s.source}; n += 1 }
		if s.time_zone != "" { fields[n] = {"Nats-Schedule-Time-Zone", s.time_zone}; n += 1 }
		if s.rollup { fields[n] = {"Nats-Schedule-Rollup", "sub"}; n += 1 }
		if s.ttl_never || s.ttl != 0 {
			fields[n] = {"Nats-Schedule-TTL", "never" if s.ttl_never else fmt.bprintf(schedule_ttl_buf[:], "%dns", i64(s.ttl))}; n += 1
		}
	}
	return rpc_until(Pub_Ack, c, {subject = subject}, payload, handler, data, deadline, fields[:n], expected_stream, publish_retry = retry)
}

@(private)
RPC :: struct($T: typeid) {
	handler: proc(^nats.Connection, T, Error, rawptr),
	data: rawptr,
	expected_stream, expected_consumer: string,
	allocator: mem.Allocator,
	config_payload: []byte,
	confirm_config, upsert_update, publish_response: bool,
}

@(private)
control :: proc($T: typeid, c: ^nats.Connection, subject: RPC_Target, value: any,
	handler: proc(^nats.Connection, T, Error, rawptr), data: rawptr, timeout: time.Duration,
	expected_stream := "", confirm_config := false, expected_consumer := "") -> (nats.Request_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	payload, err := json.marshal(value)
	if err != nil { return 0, .Invalid_Argument }
	defer delete(payload)
	return rpc_until(T, c, subject, payload, handler, data, time.tick_add(time.tick_now(), timeout),
		expected_stream = expected_stream, confirm_config = confirm_config, expected_consumer = expected_consumer)
}

@(private)
rpc :: proc($T: typeid, c: ^nats.Connection, subject: RPC_Target, payload: []byte,
	handler: proc(^nats.Connection, T, Error, rawptr), data: rawptr, timeout: time.Duration,
	headers: []nats.Header = nil, expected_stream := "") -> (nats.Request_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return rpc_until(T, c, subject, payload, handler, data, time.tick_add(time.tick_now(), timeout), headers, expected_stream)
}

@(private)
rpc_until :: proc($T: typeid, c: ^nats.Connection, target: RPC_Target, payload: []byte,
	handler: proc(^nats.Connection, T, Error, rawptr), data: rawptr, deadline: time.Tick,
	headers: []nats.Header = nil, expected_stream := "", confirm_config := false, upsert_update := false,
	publish_retry: Maybe(Publish_Retry) = nil, expected_consumer := "") -> (nats.Request_ID, nats.Error) {
	if handler == nil { return 0, .Invalid_Argument }
	p := new_clone(RPC(T){handler = handler, data = data, expected_stream = strings.clone(expected_stream),
		allocator = context.allocator, confirm_config = confirm_config, upsert_update = upsert_update})
	when T == Consumer_Reset { p.expected_consumer = strings.clone(expected_consumer) }
	when T == Pub_Ack { p.publish_response = publish_retry != nil }
	when T == Stream_Info { if confirm_config { p.config_payload = slice.clone(payload) } }
	on_reply := proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
		p := (^RPC(T))(data)^
		free((^RPC(T))(data), p.allocator)
		defer delete(p.expected_stream, p.allocator)
		defer delete(p.expected_consumer, p.allocator)
		defer delete(p.config_payload, p.allocator)
		when T == Pub_Ack {
			if err == .No_Responders && p.publish_response { p.handler(c, {}, Client_Error.No_Stream_Response, p.data); return }
		}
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
			when T == Pub_Ack {
				a := mem.dynamic_arena_allocator(&arena)
				fields, ok := pub_ack_fields(string(msg.data), a)
				failure, valid := raw_json_fields(fields["error"].value, a)
				if !ok || !valid || api_error.code < 400 || api_error.err_code <= 0 ||
				   !valid_object_wire_uint(failure["code"].value, 599) ||
				   !valid_object_wire_uint(failure["err_code"].value, u64(max(int))) ||
				   ("description" in failure && !strings.has_prefix(failure["description"].value, `"`)) ||
				   ("seq" in fields && fields["seq"].value != "0") {
					p.handler(c, {}, Client_Error.Invalid_Response, p.data)
					return
				}
			}
			when T == Stream_Info || T == Stream_Subjects_Page {
				// A stream-not-found response can trigger CREATE in an upsert.
				if p.expected_stream != "" && api_error.err_code == 10059 {
					a := mem.dynamic_arena_allocator(&arena)
					fields, valid := raw_json_fields(string(msg.data), a)
					failure, has_error := raw_json_fields(fields["error"].value, a)
					if !strict_json_tokens(string(msg.data)) || !valid || !has_error || "config" in fields ||
					   (p.upsert_update && "type" in fields && fields["type"].value != `"io.nats.jetstream.api.v1.stream_update_response"`) ||
					   failure["code"].value != "404" || failure["err_code"].value != "10059" {
						p.handler(c, {}, Client_Error.Invalid_Response, p.data)
						return
					}
				}
			}
			p.handler(c, {}, api_error, p.data)
		} else if !decode_response(msg.data, &value, p.expected_stream, mem.dynamic_arena_allocator(&arena), p.expected_consumer) {
			p.handler(c, {}, Client_Error.Invalid_Response, p.data)
		} else {
			when T == Consumer_Info {
				if p.confirm_config && len(value.config.filter_subjects) == 0 {
					p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
				}
			} else when T == Stream_Info {
				if p.confirm_config && !stream_config_confirmed(p.config_payload, value, mem.dynamic_arena_allocator(&arena)) {
					p.handler(c, {}, Client_Error.Invalid_Response, p.data); return
				}
			}
			p.handler(c, value, nil, p.data)
		}
	}
	id: nats.Request_ID
	err: nats.Error
	when T == Pub_Ack {
		retry := publish_retry.? or_else Publish_Retry{}
		id, err = nats.request_until_with_retry(c, target.subject, payload, deadline, {retry.attempts, retry.wait}, on_reply, p, headers)
	} else {
		id, err = api_request_until(c, target, payload, deadline, on_reply, p, headers, large_reply = T == Stream_Subjects_Page)
	}
	if err != .None { delete(p.expected_stream); delete(p.expected_consumer); delete(p.config_payload); free(p) }
	return id, err
}

@(private)
stream_config_confirmed :: proc(payload: []byte, info: Stream_Info, a: mem.Allocator) -> bool {
	requested: struct {
		subject_transform: Maybe(Stream_Subject_Transform), sources: []Stream_Origin,
		allow_batched, allow_msg_schedules: bool,
	}
	if json.unmarshal(payload, &requested, .JSON, a) != nil ||
	   (requested.allow_batched && !info.config.allow_batched) ||
	   (requested.allow_msg_schedules && !info.config.allow_msg_schedules) ||
	   (requested.subject_transform != nil && info.config.subject_transform == nil) { return false }
	if len(requested.sources) == 0 { return true }
	if len(requested.sources) != len(info.config.sources) { return false }
	counts := make(map[int]int, allocator = a)
	for source in requested.sources { counts[len(source.subject_transforms)] += 1 }
	for source in info.config.sources {
		n := len(source.subject_transforms)
		if counts[n] == 0 { return false }
		counts[n] -= 1
	}
	return true
}

@(private)
pub_ack_fields :: proc(body: string, allocator: mem.Allocator) -> (map[string]Bucket_Raw_Field, bool) {
	if !strict_json_tokens(body) { return nil, false }
	fields, ok := raw_json_fields(body, allocator)
	if !ok { return nil, false }
	for key in ([4]string{"stream", "domain", "val", "batch"}) {
		if field, present := fields[key]; present && !strings.has_prefix(field.value, `"`) { return nil, false }
	}
	if field, present := fields["duplicate"]; present && field.value != "true" && field.value != "false" { return nil, false }
	if field, present := fields["count"]; present && !valid_object_wire_uint(field.value, max(u64)) { return nil, false }
	return fields, true
}

@(private)
decode_response :: proc(data: []byte, value: ^$T, expected_stream: string, allocator: mem.Allocator, expected_consumer := "") -> bool {
	when T == Stream_Subjects_Page {
		return decode_stream_subjects_page(data, value, expected_stream, allocator)
	} else when T == Streams_Page || T == Consumers_Page {
		// Zero is a legitimate offset or total. Maybe distinguishes a missing
		// field (or null) from an explicit zero or empty array.
		wire: struct {
			total, offset, limit: Maybe(int),
			streams: Maybe([]Stream_Info),
			consumers: Maybe([]Consumer_Info),
			missing: []string,
			offline: map[string]string,
		}
		if json.unmarshal(data, &wire, .JSON, allocator) != nil { return false }
		total, has_total := wire.total.?
		offset, has_offset := wire.offset.?
		limit, has_limit := wire.limit.?
		if !has_total || !has_offset || !has_limit || total < 0 || offset < 0 || limit <= 0 { return false }
		when T == Streams_Page { rows, has_rows := wire.streams.? }
		else { rows, has_rows := wire.consumers.? }
		if !has_rows { return false }
		when T == Consumers_Page {
			for &row in rows { row.config.ephemeral = row.config.durable_name == "" }
		}
		value^ = {total, offset, limit, rows, wire.missing, wire.offline}
		return true
	} else when T == Consumer_Reset {
		fields, ok := raw_json_fields(string(data), allocator)
		if !ok || !valid_object_wire_uint(fields["reset_seq"].value, max(u64)) { return false }
		value.reset_seq, ok = strconv.parse_u64(fields["reset_seq"].value, 10)
		return ok && value.reset_seq != 0 && decode_response(data, &value.info, expected_stream, allocator) &&
		       value.info.stream_name == expected_stream && value.info.name == expected_consumer
	} else when T == Consumer_Info {
		if json.unmarshal(data, value, .JSON, allocator) != nil { return false }
		value.config.ephemeral = value.config.durable_name == ""
		return valid_response(value^, expected_stream)
	} else when T == Object_Bucket_Names_Page {
		fields, ok := raw_json_fields(string(data), allocator)
		if !ok { return false }
		for key in ([3]string{"total", "offset", "limit"}) {
			if !valid_object_wire_uint(fields[key].value, u64(max(int))) { return false }
		}
		return json.unmarshal(data, value, .JSON, allocator) == nil && value.limit > 0
	} else when T == Pub_Ack {
		// Validate before decoding: Odin accepts quoted integers and can wrap unsigned values.
		fields, ok := pub_ack_fields(string(data), allocator)
		if !ok || "error" in fields || !valid_object_wire_uint(fields["seq"].value, max(u64)) { return false }
		return json.unmarshal(data, value, .JSON, allocator) == nil && valid_response(value^, expected_stream)
	} else when T == Ordered_Create_Info {
		return decode_ordered_create_info(data, value, allocator)
	} else when T == Consumer_Pause {
		fields, ok := raw_json_fields(string(data), allocator)
		if !ok { return false }
		paused := fields["paused"].value
		if paused != "true" && paused != "false" { return false }
		stamp := fields["pause_until"].value
		until: string
		if !strings.has_prefix(stamp, `"`) || json.unmarshal(transmute([]byte)stamp, &until, .JSON, allocator) != nil ||
		   !valid_rfc3339_nano(until) { return false }
		remaining: i64
		if field, present := fields["pause_remaining"]; present {
			digits := strings.trim_prefix(field.value, "-")
			limit := "9223372036854775807" if len(digits) == len(field.value) else "9223372036854775808"
			if digits == "" || len(digits) > len(limit) || len(digits) == len(limit) && digits > limit { return false }
			if len(digits) > 1 && digits[0] == '0' { return false }
			for b in transmute([]byte)digits { if b < '0' || b > '9' { return false } }
			remaining, ok = strconv.parse_i64(field.value, 10)
			if !ok { return false }
		}
		value^ = {paused == "true", until, time.Duration(remaining)}
		return true
	} else {
		return json.unmarshal(data, value, .JSON, allocator) == nil && valid_response(value^, expected_stream)
	}
}

@(private)
valid_rfc3339_nano :: proc(stamp: string) -> bool {
	if len(stamp) < 20 || stamp[10] != 'T' { return false }
	// Validate calendar components without converting to time.Time (year 0001
	// is the broker's resume sentinel). Odin's parser only reads two fractional digits.
	base: [20]byte
	copy(base[:19], stamp[:19])
	base[19] = 'Z'
	_, _, leap, consumed := time.rfc3339_to_components(string(base[:]))
	if consumed != len(base) || leap { return false }
	zone := 19
	if stamp[zone] == '.' {
		zone += 1
		start := zone
		for zone < len(stamp) && '0' <= stamp[zone] && stamp[zone] <= '9' { zone += 1 }
		if zone == start || zone - start > 9 { return false }
	}
	suffix := stamp[zone:]
	if suffix == "Z" { return true }
	if len(suffix) != 6 || (suffix[0] != '+' && suffix[0] != '-') || suffix[3] != ':' { return false }
	for i in ([4]int{1, 2, 4, 5}) { if suffix[i] < '0' || suffix[i] > '9' { return false } }
	return suffix[1:3] < "24" && suffix[4:6] < "60"
}

@(private)
valid_response :: proc(value: $T, expected_stream: string) -> bool {
	when T == Pub_Ack { return value.stream != "" && value.sequence != 0 && (expected_stream == "" || value.stream == expected_stream) }
	else when T == Stream_Info || T == Object_Bucket_Info { return value.config.name != "" && (expected_stream == "" || value.config.name == expected_stream) }
	else when T == Consumer_Info { return value.stream_name != "" && value.name != "" }
	else when T == Consumer_Unpin_Result { return true }
	else when T == KV_Scan_Info { return value.stream_name != "" && value.name != "" }
	else when T == Delete_Result { return value.success }
	else when T == Purge_Result { return value.success }
	else when T == Account_Info { return value.api != nil }
	else when T == Names_Page { return value.total >= 0 && value.offset >= 0 && value.limit > 0 }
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
matches_filter :: proc(subject, filter: string) -> bool {
	if !valid_filter(subject) || strings.contains_any(subject, "*>") { return false }
	left, pattern := subject, filter
	for token in strings.split_by_byte_iterator(&pattern, '.') {
		part, found := strings.split_by_byte_iterator(&left, '.')
		if !found { return false }
		if token == ">" { return true } // At least one token must remain.
		if token != "*" && token != part { return false }
	}
	return left == ""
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
