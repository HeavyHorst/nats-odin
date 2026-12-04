package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:encoding/hex"
import "core:encoding/json"
import "core:fmt"
import "core:nbio"
import "core:strings"
import "core:time"

KV_Scan_ID :: distinct u64
KV_Scan_Entry :: struct {
	key: string,
	value: []byte,
	revision: u64,
	created_unix_ns: i64,
	operation: KV_Operation,
	delta: u64, // Broker-reported pending entries, before client-side filtering.
}
KV_Watch_Options :: struct {
	updates_only, include_history, ignore_deletes, headers_only: bool,
	resume_from_revision: u64, // Inclusive; nonzero overrides history/updates-only delivery, zero uses their policy.
	auto_recover: bool, // Recreate the consumer after disconnect, consumer loss or pull leadership change.
}
KV_History_Options :: struct {
	ignore_deletes, headers_only: bool,
	resume_from_revision: u64, // Inclusive; zero starts at the earliest retained revision.
}
KV_Key_Options :: struct {
	include_history: bool, // Include retained live revisions, even behind a delete marker.
	resume_from_revision: u64, // Inclusive; takes precedence over include_history.
}
KV_Scan_Handler :: #type proc(^nats.Connection, KV_Scan_Entry, rawptr)
KV_Key_Handler :: #type proc(^nats.Connection, string, rawptr)
KV_Snapshot_Handler :: #type proc(^nats.Connection, rawptr)
KV_Scan_Done :: #type proc(^nats.Connection, Error, rawptr)

// Callbacks run on the connection's event-loop thread and borrow entries.
// on_snapshot runs once on catch-up (or at setup for updates_only without resume), unless stopped first.
// With auto_recover, timeout also bounds each recovery episode. Keep c alive
// and do not reuse it until the terminal callback, even if Core closes first.
// Recovery delivers only retained revisions. After delivery, a replacement starts
// at the next stream revision, not another last-per-subject snapshot. Before any
// cursor is established, a replacement uses the original delivery policy.
kv_watch :: proc(c: ^nats.Connection, bucket: Bucket, on_entry: KV_Scan_Handler,
	on_snapshot: KV_Snapshot_Handler, on_done: KV_Scan_Done, data: rawptr = nil,
	filters: []string = nil, options: KV_Watch_Options = {}, timeout := DEFAULT_TIMEOUT) -> (KV_Scan_ID, nats.Error) {
	if on_entry == nil || on_snapshot == nil || options.updates_only && options.include_history { return 0, .Invalid_Argument }
	return start_kv_scan(c, bucket, filters, {mode = .Watch, options = options, on_entry = on_entry,
		on_snapshot = on_snapshot, on_done = on_done, data = data}, timeout)
}

// Calls on_key at most once per key per listing. This is not a snapshot:
// concurrent writes or expiration can change which keys appear.
kv_list_keys :: proc(c: ^nats.Connection, bucket: Bucket, on_key: KV_Key_Handler,
	on_done: KV_Scan_Done, data: rawptr = nil, filters: []string = nil, timeout := DEFAULT_TIMEOUT,
	options: KV_Key_Options = {}) -> (KV_Scan_ID, nats.Error) {
	if on_key == nil { return 0, .Invalid_Argument }
	return start_kv_scan(c, bucket, filters, {mode = .Keys, options = {ignore_deletes = true, headers_only = true,
		include_history = options.include_history, resume_from_revision = options.resume_from_revision},
		on_key = on_key, on_done = on_done, data = data}, timeout)
}

kv_history :: proc(c: ^nats.Connection, bucket: Bucket, key: string, on_entry: KV_Scan_Handler,
	on_done: KV_Scan_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT,
	options: KV_History_Options = {}) -> (KV_Scan_ID, nats.Error) {
	if on_entry == nil || !valid_kv_name(key, false) { return 0, .Invalid_Argument }
	return start_kv_scan(c, bucket, {key}, {mode = .History, options = {include_history = true,
		ignore_deletes = options.ignore_deletes, headers_only = options.headers_only, resume_from_revision = options.resume_from_revision},
		on_entry = on_entry, on_done = on_done, data = data}, timeout)
}

// Stops local delivery; the broker consumer may outlive the terminal callback.
kv_stop :: proc(c: ^nats.Connection, id: KV_Scan_ID) -> nats.Error {
	p, found := kv_scans[id]
	if !found || p.on_raw != nil { return .Invalid_Argument }
	return stop_kv_scan(c, p)
}

@(private)
stop_kv_scan :: proc(c: ^nats.Connection, p: ^KV_Scan) -> nats.Error {
	if p.c != c || p.stopped { return .Invalid_Argument }
	p.stopped = true
	if p.pull != 0 { _ = cancel_fetch(c, p.pull) }
	else if p.create != 0 {
		// Object scans wait for CREATE before attempting DELETE.
		if p.on_raw == nil { _ = nats.cancel_request(c, p.create) }
	}
	else if p.retry != nil { finish_kv_scan(p, nats.Error.Cancelled) }
	return .None
}

@(private) KV_Scan_Mode :: enum { Watch, Keys, History }
@(private) KV_Scan_Config :: struct {
	name, deliver_policy, ack_policy: string,
	durable_name, deliver_subject: string `json:",omitempty"`,
	filter_subject: string `json:",omitempty"`,
	filter_subjects: []string `json:",omitempty"`,
	headers_only: bool,
	inactive_threshold: i64 `json:",omitempty"`,
	max_batch: int `json:",omitempty"`,
	opt_start_seq: u64 `json:",omitempty"`,
}
@(private) KV_Scan_Info :: struct {
	stream_name, name: string,
	config: KV_Scan_Config,
	num_pending: Maybe(u64),
	delivered: struct { consumer_seq, stream_seq: Maybe(u64) },
}
@(private) KV_Scan :: struct {
	c: ^nats.Connection,
	id: KV_Scan_ID,
	mode: KV_Scan_Mode,
	options: KV_Watch_Options,
	on_entry: KV_Scan_Handler,
	on_key: KV_Key_Handler,
	on_snapshot: KV_Snapshot_Handler,
	on_done: KV_Scan_Done,
	on_raw: proc(^KV_Scan, nats.Message, Pull_Metadata) -> Error,
	data: rawptr,
	stream, prefix: string,
	route: Route,
	listed_keys: map[string]struct{},
	config: KV_Scan_Config,
	deadline: time.Tick,
	timeout: time.Duration,
	retry: ^nbio.Operation,
	create: nats.Request_ID,
	pull: Fetch_ID,
	batch: int,
	sequence, revision, initial, start_floor: u64,
	stopped, caught_up, no_wait, recovering, emitted_entry: bool,
	allocator: runtime.Allocator,
	failure: Error,
}

@(private, thread_local) kv_scans: map[KV_Scan_ID]^KV_Scan
@(private, thread_local) kv_scan_serial: KV_Scan_ID

@(private)
start_kv_scan :: proc(c: ^nats.Connection, bucket: Bucket, relative_filters: []string, scan: KV_Scan,
	timeout: time.Duration) -> (KV_Scan_ID, nats.Error) {
	if bucket.name_len == 0 || scan.on_done == nil || timeout <= 0 { return 0, .Invalid_Argument }
	if kv_scan_serial == max(KV_Scan_ID) { return 0, .Backpressure }
	all := [1]string{">"}
	filters := all[:] if len(relative_filters) == 0 else relative_filters
	for filter, i in filters {
		if !valid_filter(filter) { return 0, .Invalid_Argument }
		remaining := filter
		for token in strings.split_by_byte_iterator(&remaining, '.') {
			if token != "*" && token != ">" && !valid_kv_name(token, false) { return 0, .Invalid_Argument }
		}
		for other in filters[:i] {
			if overlapping_kv_filters(filter, other) { return 0, .Invalid_Argument }
		}
	}
	b := bucket
	name := string(b.name_bytes[:b.name_len])
	p := new_clone(scan)
	p.c = c
	p.route = b.route
	p.allocator = context.allocator
	p.timeout = timeout
	p.deadline = time.tick_add(time.tick_now(), timeout)
	p.stream = fmt.aprintf("KV_%s", name)
	p.prefix = fmt.aprintf("$KV.%s.", kv_read_namespace(&b))
	p.config.ack_policy = "none"
	p.config.deliver_policy = "new" if scan.options.updates_only else "all" if scan.options.include_history else "last_per_subject"
	if scan.options.resume_from_revision != 0 {
		p.config.deliver_policy = "by_start_sequence"
		p.config.opt_start_seq = scan.options.resume_from_revision
	}
	p.config.headers_only = scan.options.headers_only
	if len(filters) == 1 { p.config.filter_subject = fmt.aprintf("%s%s", p.prefix, filters[0]) }
	else {
		p.config.filter_subjects = make([]string, len(filters))
		for filter, i in filters { p.config.filter_subjects[i] = fmt.aprintf("%s%s", p.prefix, filter) }
	}
	return register_kv_scan(p)
}

@(private)
register_kv_scan :: proc(p: ^KV_Scan) -> (KV_Scan_ID, nats.Error) {
	err := create_kv_scan(p)
	if err != .None { free_kv_scan(p); return 0, err }
	kv_scan_serial += 1
	p.id = kv_scan_serial
	if kv_scans == nil { kv_scans = make(map[KV_Scan_ID]^KV_Scan, runtime.heap_allocator()) }
	kv_scans[p.id] = p
	return p.id, .None
}

@(private)
create_kv_scan :: proc(p: ^KV_Scan) -> nats.Error {
	context.allocator = p.allocator
	delete(p.config.name)
	random: [16]byte
	crypto.rand_bytes(random[:])
	p.config.name = string(hex.encode(random[:]))
	payload, json_err := json.marshal(struct { stream_name, action: string, config: KV_Scan_Config }{p.stream, "create", p.config})
	defer delete(payload)
	if json_err != nil { return .Invalid_Argument }
	subject := api_subject(&Routed_Subject_Buffer{}, p.route, "CONSUMER.CREATE.%s.%s", p.stream, p.config.name)
	err: nats.Error
	p.create, err = rpc_until(KV_Scan_Info, p.c, subject, payload, on_kv_scan_create, p, p.deadline)
	return err
}

@(private)
overlapping_kv_filters :: proc(a, b: string) -> bool {
	left, right := a, b
	for left != "" && right != "" {
		x, _ := strings.split_by_byte_iterator(&left, '.')
		y, _ := strings.split_by_byte_iterator(&right, '.')
		if x == ">" || y == ">" { return true }
		if x != y && x != "*" && y != "*" { return false }
	}
	return left == "" && right == ""
}

@(private)
on_kv_scan_create :: proc(c: ^nats.Connection, info: KV_Scan_Info, err: Error, data: rawptr) {
	p := (^KV_Scan)(data)
	p.create = 0
	if p.stopped { finish_kv_scan(p, err); return }
	if err != nil {
		if err == Error(nats.Error.Disconnected) || p.recovering && err == Error(nats.Error.No_Responders) {
			recover_kv_scan(p, err)
		} else { finish_kv_scan(p, err) }
		return
	}
	want, got := p.config, info.config
	seq, has_seq := info.delivered.consumer_seq.?
	pending, has_pending := info.num_pending.?
	if info.stream_name != p.stream || info.name != want.name || got.name != want.name || got.durable_name != "" ||
	   got.deliver_subject != "" || got.deliver_policy != want.deliver_policy || got.ack_policy != want.ack_policy ||
	   got.headers_only != want.headers_only || got.inactive_threshold <= 0 || got.max_batch < 0 || got.opt_start_seq != want.opt_start_seq ||
	   got.filter_subject != want.filter_subject || len(got.filter_subjects) != len(want.filter_subjects) ||
	   !has_seq || seq != 0 || !has_pending {
		finish_kv_scan(p, Client_Error.Invalid_Response)
		return
	}
	for filter, i in want.filter_subjects {
		if filter != got.filter_subjects[i] { finish_kv_scan(p, Client_Error.Invalid_Response); return }
	}
	// Before the first delivery, an empty/updates-only watch needs the broker's
	// creation cursor. Running DeliverNew again would miss writes during the gap.
	if p.options.auto_recover && !p.caught_up && (pending == 0 || p.config.deliver_policy == "new") {
		floor, present := info.delivered.stream_seq.?
		if !present { finish_kv_scan(p, Client_Error.Invalid_Response); return }
		p.start_floor = max(p.start_floor, floor)
	}
	p.recovering = false
	p.initial = pending
	p.batch = min(32, got.max_batch) if got.max_batch > 0 else 32
	// A streaming service import can close its reply mapping on an empty
	// headerless value. Metadata-only deliveries always have headers.
	if p.route.length != 0 && !p.route.domain && !p.options.headers_only { p.batch = 1 }
	if !p.caught_up && (pending == 0 || p.config.deliver_policy == "new") { catch_up_kv_scan(p) }
	if p.stopped || p.mode != .Watch && p.caught_up { finish_kv_scan(p, nil); return }
	start_kv_pull(p)
}

@(private)
start_kv_pull :: proc(p: ^KV_Scan) {
	if p.c.state != .Ready { recover_kv_scan(p, nats.Error.Disconnected); return }
	p.no_wait = !p.caught_up
	context.allocator = p.allocator if p.on_raw != nil else context.allocator
	deadline := time.tick_add(time.tick_now(), 3 * time.Second) if p.mode == .Watch else p.deadline
	pull, err := fetch_batch(p.c, p.stream, p.config.name, p.batch, deadline, on_kv_scan_entry, on_kv_pull_done,
		p, p.no_wait, broker_expiry = time.Second, confirmed_end = true, route = p.route)
	if err != .None { finish_kv_scan(p, err); return }
	p.pull = pull
}

@(private)
on_kv_scan_entry :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^KV_Scan)(data)
	if p.stopped { return }
	meta, ok := pull_metadata(msg.reply)
	from_bucket := strings.has_prefix(msg.subject, p.prefix)
	valid_delivery := ok && meta.stream == p.stream && meta.consumer == p.config.name && meta.deliveries == 1 &&
		meta.sequence == p.sequence + 1 && meta.revision > max(p.revision, p.start_floor) &&
		meta.revision >= p.config.opt_start_seq && meta.timestamp > 0 && meta.timestamp <= u64(max(i64)) && from_bucket
	if p.on_raw != nil {
		if !valid_delivery {
			p.failure = Client_Error.Invalid_Response
		} else {
			p.sequence, p.revision = meta.sequence, meta.revision
			p.failure = p.on_raw(p, msg, meta)
		}
		if p.failure != nil { _ = cancel_fetch(c, p.pull); return }
		advance_kv_snapshot(p, meta.pending)
		return
	}
	key := msg.subject[len(p.prefix):] if from_bucket else ""
	if !valid_kv_headers(msg) { p.failure = Client_Error.Invalid_Response; _ = cancel_fetch(c, p.pull); return }
	op, valid_op := kv_operation(msg)
	if !valid_delivery || !valid_kv_name(key, false) || !valid_op ||
	   p.mode == .History && msg.subject != p.config.filter_subject {
		p.failure = Client_Error.Invalid_Response
	} else if len(msg.data) > KV_MAX_VALUE {
		p.failure = nats.Error.Payload_Too_Large
	}
	if p.failure != nil { _ = cancel_fetch(c, p.pull); return }
	p.sequence, p.revision = meta.sequence, meta.revision
	if !p.options.ignore_deletes || op == .Put {
		if p.mode == .Keys {
			if remember_scan_name(p, key) { p.on_key(c, key, p.data) }
		} else {
			p.emitted_entry = true
			p.on_entry(c, {key, msg.data, meta.revision, i64(meta.timestamp), op, meta.pending}, p.data)
		}
	}
	advance_kv_snapshot(p, meta.pending)
}

@(private)
remember_scan_name :: proc(p: ^KV_Scan, name: string) -> bool {
	if name in p.listed_keys { return false }
	if p.listed_keys == nil { p.listed_keys = make(map[string]struct{}, p.allocator) }
	p.listed_keys[strings.clone(name, p.allocator)] = {}
	return true
}

@(private)
advance_kv_snapshot :: proc(p: ^KV_Scan, pending: u64) {
	if p.stopped || p.caught_up || p.c.state != .Ready { return }
	if p.sequence >= p.initial || pending == 0 {
		catch_up_kv_scan(p)
		// Watch must drain this AckNone pull before asking for live updates.
		if p.mode != .Watch { _ = cancel_fetch(p.c, p.pull) }
	}
}

@(private)
on_kv_pull_done :: proc(_: ^nats.Connection, result: Fetch_Result, data: rawptr) {
	p := (^KV_Scan)(data)
	p.pull = 0
	if p.stopped || p.failure != nil { finish_kv_scan(p, p.failure); return }
	if p.mode != .Watch && p.caught_up && result.error == Error(nats.Error.Cancelled) { finish_kv_scan(p, nil); return }
	if result.error != nil {
		status, has_status := result.error.(Status)
		if result.error == Error(nats.Error.Disconnected) || result.error == Error(nats.Error.No_Responders) ||
		   pull_leadership_changed(result.error) ||
		   has_status && (status.code == 409 && (status.description == "Consumer Deleted" || p.on_raw != nil && status.description == "Server Shutdown") ||
		                  status.code == 404 && status.description == "Consumer Not Found") {
			recover_kv_scan(p, result.error)
		} else { finish_kv_scan(p, result.error) }
		return
	}
	if !p.caught_up && p.no_wait && result.end == .Exhausted { catch_up_kv_scan(p) }
	if p.stopped || p.mode != .Watch && p.caught_up { finish_kv_scan(p, nil); return }
	start_kv_pull(p)
}

@(private)
recover_kv_scan :: proc(p: ^KV_Scan, err: Error) {
	if !p.options.auto_recover || p.c.state == .Closed { finish_kv_scan(p, err); return }
	if !p.recovering {
		p.recovering = true
		p.deadline = time.tick_add(time.tick_now(), p.timeout)
	}
	remaining := time.tick_diff(time.tick_now(), p.deadline)
	if remaining <= 0 { finish_kv_scan(p, nats.Error.Timeout); return }
	// Core has one application-owned lifecycle callback. Poll only while a
	// watch is recovering, never while a request or pull holds its state.
	delay := min(remaining, 50 * time.Millisecond)
	when ODIN_OS == .Linux {
		// nbio bases absolute timers on the last tick's cached wall time.
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	p.retry = nbio.timeout_poly(delay, p, on_kv_scan_retry)
}

@(private)
on_kv_scan_retry :: proc(_: ^nbio.Operation, p: ^KV_Scan) {
	p.retry = nil
	if p.c.state == .Closed { finish_kv_scan(p, nats.Error.Disconnected); return }
	if time.tick_diff(time.tick_now(), p.deadline) <= 0 { finish_kv_scan(p, nats.Error.Timeout); return }
	if p.c.state != .Ready { recover_kv_scan(p, nats.Error.Disconnected); return }
	cursor := max(p.revision, p.start_floor)
	if cursor == max(u64) { finish_kv_scan(p, Client_Error.Invalid_Response); return }
	if p.caught_up || cursor != 0 {
		p.config.deliver_policy = "by_start_sequence"
		p.config.opt_start_seq = max(cursor + 1, p.options.resume_from_revision)
	}
	delete_kv_consumer(p)
	p.sequence = 0
	if err := create_kv_scan(p); err != .None { finish_kv_scan(p, err) }
}

@(private)
catch_up_kv_scan :: proc(p: ^KV_Scan) {
	p.caught_up = true
	if p.mode == .Watch { p.on_snapshot(p.c, p.data) }
}

@(private)
delete_kv_consumer :: proc(p: ^KV_Scan) {
	if p.c.state == .Ready {
		context.allocator = p.allocator if p.on_raw != nil else context.allocator
		_, _ = consumer_delete(p.c, p.stream, p.config.name, proc(_: ^nats.Connection, _: Delete_Result, _: Error, _: rawptr) {},
			timeout = time.Second, route = route_without_response_trace(p.route))
	}
}

@(private)
finish_kv_scan :: proc(p: ^KV_Scan, err: Error) {
	if p.retry != nil { nbio.remove(p.retry); p.retry = nil }
	delete_kv_consumer(p)
	result := err
	if p.stopped { result = nats.Error.Cancelled }
	else if err == nil && p.mode == .History && !p.emitted_entry { result = KV_Error.Key_Not_Found }
	runtime.delete_key(&kv_scans, p.id)
	if len(kv_scans) == 0 { delete(kv_scans); kv_scans = nil }
	p.on_done(p.c, result, p.data)
	free_kv_scan(p)
}

@(private)
free_kv_scan :: proc(p: ^KV_Scan) {
	for key in p.listed_keys { delete(key, p.allocator) }
	delete(p.listed_keys)
	delete(p.config.name, p.allocator)
	delete(p.config.filter_subject, p.allocator)
	for filter in p.config.filter_subjects { delete(filter, p.allocator) }
	delete(p.config.filter_subjects, p.allocator)
	delete(p.prefix, p.allocator)
	delete(p.stream, p.allocator)
	free(p, p.allocator)
}
