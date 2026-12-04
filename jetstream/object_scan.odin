package jetstream

import "../nats"
import "base:runtime"
import "core:encoding/base64"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:time"
import "core:unicode/utf8"

Object_Scan_ID :: distinct u64
Object_Scan_Entry :: struct {
	info: Object_Info, // Borrowed; mtime is empty. Use modified_unix_ns.
	revision: u64,
	modified_unix_ns: i64,
}
Object_Watch_Options :: struct {
	updates_only, include_history, ignore_deletes, auto_recover: bool,
	resume_from_revision: u64, // Inclusive; nonzero overrides the history or updates-only start policy.
}
Object_Scan_Handler :: #type proc(^nats.Connection, Object_Scan_Entry, rawptr)
Object_Snapshot_Handler :: #type proc(^nats.Connection, rawptr)
Object_Scan_Done :: #type proc(^nats.Connection, Object_Store_Error, rawptr)

// Observe retained metadata, then live updates. on_snapshot fires once, even
// when no retained metadata matches the start rule. Recovery resumes after the last observed
// revision (including ignored tombstones), and cannot replay removed metadata.
// timeout bounds creation and recovery setup; each pull has its own deadline.
// Keep c alive and do not reuse it until on_done. All callbacks run on its loop.
object_watch :: proc(c: ^nats.Connection, bucket: Object_Bucket, on_entry: Object_Scan_Handler,
	on_snapshot: Object_Snapshot_Handler, on_done: Object_Scan_Done, data: rawptr = nil,
	options: Object_Watch_Options = {}, timeout := DEFAULT_TIMEOUT) -> (Object_Scan_ID, nats.Error) {
	if on_snapshot == nil || options.updates_only && options.include_history { return 0, .Invalid_Argument }
	return start_object_scan(c, bucket, {on_entry, on_snapshot, on_done, data, options.ignore_deletes, {}, nil}, options, timeout)
}

// Enumerate latest metadata under one deadline, at most once per name.
// Empty listings succeed. Concurrent writes can change which entries appear.
object_list :: proc(c: ^nats.Connection, bucket: Object_Bucket, on_entry: Object_Scan_Handler,
	on_done: Object_Scan_Done, data: rawptr = nil, show_deleted := false,
	timeout := DEFAULT_TIMEOUT) -> (Object_Scan_ID, nats.Error) {
	return start_object_scan(c, bucket, {on_entry, nil, on_done, data, !show_deleted, {}, nil}, {}, timeout)
}

// Stops local delivery. The terminal callback reports Cancelled exactly once.
// If CREATE is pending, completion waits for its reply, deadline, or connection
// loss. Cleanup is best effort and requires a ready connection; an unknown
// CREATE outcome can leave a consumer until its inactivity timeout.
object_scan_stop :: proc(c: ^nats.Connection, id: Object_Scan_ID) -> nats.Error {
	p, found := kv_scans[KV_Scan_ID(id)]
	if !found || p.on_raw == nil { return .Invalid_Argument }
	return stop_kv_scan(c, p)
}

@(private) Object_Scan :: struct {
	on_entry: Object_Scan_Handler,
	on_snapshot: Object_Snapshot_Handler,
	on_done: Object_Scan_Done,
	data: rawptr,
	ignore_deletes: bool,
	bucket: Object_Bucket,
	failure: Object_Store_Error,
}

@(private)
start_object_scan :: proc(c: ^nats.Connection, bucket: Object_Bucket, scan: Object_Scan,
	options: Object_Watch_Options, timeout: time.Duration) -> (Object_Scan_ID, nats.Error) {
	if c == nil || bucket.length <= 0 || bucket.length > len(bucket.name) ||
	   scan.on_entry == nil || scan.on_done == nil || timeout <= 0 { return 0, .Invalid_Argument }
	if c.state != .Ready { return 0, .Invalid_State }
	if kv_scan_serial == max(KV_Scan_ID) { return 0, .Backpressure }
	b := bucket
	name := string(b.name[:b.length])
	if !valid_object_bucket(name) { return 0, .Invalid_Argument }
	context.allocator = runtime.heap_allocator()
	s := new_clone(scan)
	s.bucket = bucket
	p := new_clone(KV_Scan{c = c, data = s, allocator = context.allocator,
		mode = .Watch if s.on_snapshot != nil else .Keys, timeout = timeout,
		deadline = time.tick_add(time.tick_now(), timeout), stream = fmt.aprintf("OBJ_%s", name),
		route = b.route, prefix = fmt.aprintf("$O.%s.M.", name), on_raw = on_object_scan_entry,
		options = {auto_recover = options.auto_recover, resume_from_revision = options.resume_from_revision},
		on_snapshot = proc(c: ^nats.Connection, data: rawptr) {
			s := (^Object_Scan)(data)
			s.on_snapshot(c, s.data)
		}, on_done = proc(c: ^nats.Connection, err: Error, data: rawptr) {
			s := (^Object_Scan)(data)^
			free(data, runtime.heap_allocator())
			s.on_done(c, s.failure if s.failure != nil else object_error(err), s.data)
		}})
	p.config = {ack_policy = "none", filter_subject = fmt.aprintf("%s>", p.prefix),
		deliver_policy = "new" if options.updates_only else "all" if options.include_history else "last_per_subject"}
	if options.resume_from_revision != 0 {
		p.config.deliver_policy = "by_start_sequence"
		p.config.opt_start_seq = options.resume_from_revision
	}
	id, err := register_kv_scan(p)
	if err != .None { free(s) }
	return Object_Scan_ID(id), err
}

@(private)
on_object_scan_entry :: proc(p: ^KV_Scan, msg: nats.Message, meta: Pull_Metadata) -> Error {
	s := (^Object_Scan)(p.data)
	if len(msg.data) > OBJECT_MAX_META { return nats.Error.Payload_Too_Large }
	arena: mem.Dynamic_Arena
	mem.dynamic_arena_init(&arena, block_size = 4096)
	defer mem.dynamic_arena_destroy(&arena)
	a := mem.dynamic_arena_allocator(&arena)
	info: Object_Info
	if json.unmarshal(msg.data, &info, .JSON, a) != nil || info.name == "" ||
	   len(info.name) > OBJECT_MAX_NAME || !utf8.valid_string(info.name) || !valid_object_info(info, object_metadata_bucket(&s.bucket), a) {
		s.failure = Object_Error.Bad_Object
		return Client_Error.Invalid_Response
	}
	encoded_buf: [((OBJECT_MAX_NAME + 2) / 3) * 4]byte
	encoded, _ := base64.encode_into_buf(encoded_buf[:], transmute([]byte)info.name, base64.ENC_URL_TABLE)
	if !strings.has_prefix(msg.subject, p.prefix) || msg.subject[len(p.prefix):] != string(encoded) { return Client_Error.Invalid_Response }
	info.mtime = ""
	if (!info.deleted || !s.ignore_deletes) && (p.mode == .Watch || remember_scan_name(p, info.name)) {
		s.on_entry(p.c, {info, meta.revision, i64(meta.timestamp)}, s.data)
	}
	return nil
}
