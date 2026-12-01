package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:encoding/hex"
import "core:encoding/json"
import "core:fmt"
import "core:strings"
import "core:time"

KV_Scan_ID :: distinct u64
KV_Scan_Entry :: struct {
	key: string,
	value: []byte,
	revision: u64,
	created_unix_ns: i64,
	operation: KV_Operation,
}
KV_Watch_Options :: struct {
	updates_only, include_history, ignore_deletes, headers_only: bool,
}
KV_Scan_Handler :: #type proc(^nats.Connection, KV_Scan_Entry, rawptr)
KV_Key_Handler :: #type proc(^nats.Connection, string, rawptr)
KV_Snapshot_Handler :: #type proc(^nats.Connection, rawptr)
KV_Scan_Done :: #type proc(^nats.Connection, Error, rawptr)

// Callbacks run on the connection's event-loop thread and borrow entries.
// on_snapshot runs once on catch-up (or at setup for updates_only), unless stopped first.
kv_watch :: proc(c: ^nats.Connection, bucket: Bucket, on_entry: KV_Scan_Handler,
	on_snapshot: KV_Snapshot_Handler, on_done: KV_Scan_Done, data: rawptr = nil,
	filters: []string = nil, options: KV_Watch_Options = {}, timeout := DEFAULT_TIMEOUT) -> (KV_Scan_ID, nats.Error) {
	if on_entry == nil || on_snapshot == nil || options.updates_only && options.include_history { return 0, .Invalid_Argument }
	return start_kv_scan(c, bucket, filters, {mode = .Watch, options = options, on_entry = on_entry,
		on_snapshot = on_snapshot, on_done = on_done, data = data}, timeout)
}

kv_list_keys :: proc(c: ^nats.Connection, bucket: Bucket, on_key: KV_Key_Handler,
	on_done: KV_Scan_Done, data: rawptr = nil, filters: []string = nil, timeout := DEFAULT_TIMEOUT) -> (KV_Scan_ID, nats.Error) {
	if on_key == nil { return 0, .Invalid_Argument }
	return start_kv_scan(c, bucket, filters, {mode = .Keys, options = {ignore_deletes = true, headers_only = true},
		on_key = on_key, on_done = on_done, data = data}, timeout)
}

kv_history :: proc(c: ^nats.Connection, bucket: Bucket, key: string, on_entry: KV_Scan_Handler,
	on_done: KV_Scan_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> (KV_Scan_ID, nats.Error) {
	if on_entry == nil || !valid_kv_name(key, false) { return 0, .Invalid_Argument }
	return start_kv_scan(c, bucket, {key}, {mode = .History, options = {include_history = true},
		on_entry = on_entry, on_done = on_done, data = data}, timeout)
}

// Stops local delivery; the broker consumer may outlive the terminal callback.
kv_stop :: proc(c: ^nats.Connection, id: KV_Scan_ID) -> nats.Error {
	p, found := kv_scans[id]
	if !found || p.c != c || p.stopped { return .Invalid_Argument }
	p.stopped = true
	if p.pull != 0 { _ = cancel_fetch(c, p.pull) }
	else if p.creating { notify_kv_scan(p, nats.Error.Cancelled) }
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
}
@(private) KV_Scan_Info :: struct {
	stream_name, name: string,
	config: KV_Scan_Config,
	num_pending: Maybe(u64),
	delivered: struct { consumer_seq: Maybe(u64) },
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
	data: rawptr,
	stream, prefix: string,
	config: KV_Scan_Config,
	deadline: time.Tick,
	pull: Fetch_ID,
	batch: int,
	sequence, revision, initial: u64,
	creating, stopped, caught_up, no_wait: bool,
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
	p.deadline = time.tick_add(time.tick_now(), timeout)
	p.stream = fmt.aprintf("KV_%s", name)
	p.prefix = fmt.aprintf("$KV.%s.", name)
	random: [16]byte
	crypto.rand_bytes(random[:])
	p.config.name = string(hex.encode(random[:]))
	p.config.ack_policy = "none"
	p.config.deliver_policy = "new" if scan.options.updates_only else "all" if scan.options.include_history else "last_per_subject"
	p.config.headers_only = scan.options.headers_only
	if len(filters) == 1 { p.config.filter_subject = fmt.aprintf("%s%s", p.prefix, filters[0]) }
	else {
		p.config.filter_subjects = make([]string, len(filters))
		for filter, i in filters { p.config.filter_subjects[i] = fmt.aprintf("%s%s", p.prefix, filter) }
	}
	payload, json_err := json.marshal(struct { stream_name, action: string, config: KV_Scan_Config }{p.stream, "create", p.config})
	defer delete(payload)
	if json_err != nil { free_kv_scan(p); return 0, .Invalid_Argument }
	buf: [320]byte
	subject := fmt.bprintf(buf[:], "$JS.API.CONSUMER.CREATE.%s.%s", p.stream, p.config.name)
	_, err := rpc_until(KV_Scan_Info, c, subject, payload, on_kv_scan_create, p, p.deadline)
	if err != .None { free_kv_scan(p); return 0, err }
	kv_scan_serial += 1
	p.id, p.creating = kv_scan_serial, true
	kv_scans[p.id] = p
	return p.id, .None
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
	p.creating = false
	if p.stopped || err != nil { finish_kv_scan(p, err); return }
	want, got := p.config, info.config
	seq, has_seq := info.delivered.consumer_seq.?
	pending, has_pending := info.num_pending.?
	if info.stream_name != p.stream || info.name != want.name || got.name != want.name || got.durable_name != "" ||
	   got.deliver_subject != "" || got.deliver_policy != want.deliver_policy || got.ack_policy != want.ack_policy ||
	   got.headers_only != want.headers_only || got.inactive_threshold <= 0 || got.max_batch < 0 ||
	   got.filter_subject != want.filter_subject || len(got.filter_subjects) != len(want.filter_subjects) ||
	   !has_seq || seq != 0 || !has_pending {
		finish_kv_scan(p, Client_Error.Invalid_Response)
		return
	}
	for filter, i in want.filter_subjects {
		if filter != got.filter_subjects[i] { finish_kv_scan(p, Client_Error.Invalid_Response); return }
	}
	p.initial = pending
	p.batch = min(32, got.max_batch) if got.max_batch > 0 else 32
	if pending == 0 || p.options.updates_only { catch_up_kv_scan(p) }
	if p.stopped || p.mode != .Watch && p.caught_up { finish_kv_scan(p, nil); return }
	start_kv_pull(p)
}

@(private)
start_kv_pull :: proc(p: ^KV_Scan) {
	if p.c.state != .Ready { finish_kv_scan(p, nats.Error.Disconnected); return }
	p.no_wait = !p.caught_up
	deadline := time.tick_add(time.tick_now(), 3 * time.Second) if p.mode == .Watch else p.deadline
	pull, err := fetch_batch(p.c, p.stream, p.config.name, p.batch, deadline, on_kv_scan_entry, on_kv_pull_done,
		p, p.no_wait, broker_expiry = time.Second, confirmed_end = true)
	if err != .None { finish_kv_scan(p, err); return }
	p.pull = pull
}

@(private)
on_kv_scan_entry :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^KV_Scan)(data)
	if p.stopped { return }
	meta, ok := pull_metadata(msg.reply)
	from_bucket := strings.has_prefix(msg.subject, p.prefix)
	key := msg.subject[len(p.prefix):] if from_bucket else ""
	if !valid_kv_headers(msg) { p.failure = Client_Error.Invalid_Response; _ = cancel_fetch(c, p.pull); return }
	op, valid_op := kv_operation(msg)
	if !ok || meta.stream != p.stream || meta.consumer != p.config.name || meta.deliveries != 1 ||
	   meta.sequence != p.sequence + 1 || meta.revision <= p.revision || meta.timestamp == 0 || meta.timestamp > u64(max(i64)) ||
	   !from_bucket || !valid_kv_name(key, false) || !valid_op ||
	   p.mode == .History && msg.subject != p.config.filter_subject {
		p.failure = Client_Error.Invalid_Response
	} else if len(msg.data) > KV_MAX_VALUE {
		p.failure = nats.Error.Payload_Too_Large
	}
	if p.failure != nil { _ = cancel_fetch(c, p.pull); return }
	p.sequence, p.revision = meta.sequence, meta.revision
	if !p.options.ignore_deletes || op == .Put {
		if p.mode == .Keys { p.on_key(c, key, p.data) }
		else { p.on_entry(c, {key, msg.data, meta.revision, i64(meta.timestamp), op}, p.data) }
	}
	if p.stopped || p.caught_up || c.state != .Ready { return }
	if p.sequence >= p.initial || meta.pending == 0 {
		catch_up_kv_scan(p)
		// Watch must drain this AckNone pull before asking for live updates.
		if p.mode != .Watch { _ = cancel_fetch(c, p.pull) }
	}
}

@(private)
on_kv_pull_done :: proc(_: ^nats.Connection, result: Fetch_Result, data: rawptr) {
	p := (^KV_Scan)(data)
	p.pull = 0
	if p.stopped || p.failure != nil { finish_kv_scan(p, p.failure); return }
	if p.mode != .Watch && p.caught_up && result.error == Error(nats.Error.Cancelled) { finish_kv_scan(p, nil); return }
	if result.error != nil { finish_kv_scan(p, result.error); return }
	if !p.caught_up && p.no_wait && result.end == .Exhausted { catch_up_kv_scan(p) }
	if p.stopped || p.mode != .Watch && p.caught_up { finish_kv_scan(p, nil); return }
	start_kv_pull(p)
}

@(private)
catch_up_kv_scan :: proc(p: ^KV_Scan) {
	p.caught_up = true
	if p.mode == .Watch { p.on_snapshot(p.c, p.data) }
}

@(private)
finish_kv_scan :: proc(p: ^KV_Scan, err: Error) {
	if p.c.state == .Ready {
		_, _ = consumer_delete(p.c, p.stream, p.config.name, proc(_: ^nats.Connection, _: Delete_Result, _: Error, _: rawptr) {}, timeout = time.Second)
	}
	result := err
	if p.stopped { result = nats.Error.Cancelled }
	else if err == nil && p.mode == .History && p.sequence == 0 { result = KV_Error.Key_Not_Found }
	notify_kv_scan(p, result)
	free_kv_scan(p)
}

@(private)
notify_kv_scan :: proc(p: ^KV_Scan, err: Error) {
	if p.id == 0 { return }
	runtime.delete_key(&kv_scans, p.id)
	if len(kv_scans) == 0 { delete(kv_scans); kv_scans = nil }
	p.id = 0
	p.on_done(p.c, err, p.data)
}

@(private)
free_kv_scan :: proc(p: ^KV_Scan) {
	delete(p.config.name)
	delete(p.config.filter_subject)
	for filter in p.config.filter_subjects { delete(filter) }
	delete(p.config.filter_subjects)
	delete(p.prefix)
	delete(p.stream)
	free(p)
}
