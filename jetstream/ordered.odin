package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:encoding/hex"
import "core:encoding/json"
import "core:mem"
import "core:nbio"
import "core:strconv"
import "core:strings"
import "core:time"

Ordered_ID :: distinct u64
Ordered_Start :: enum u8 { By_Start_Sequence, All, Last, New, Last_Per_Subject, By_Start_Time }
Ordered_Options :: struct {
	filter_subject: string,
	start_sequence: u64, // Inclusive with .By_Start_Sequence; zero starts at the first available message.
	headers_only: bool,
	start: Ordered_Start,
	start_time: Maybe(time.Time), // Inclusive; required with .By_Start_Time.
	filter_subjects: []string, // Exclusive with filter_subject.
	replay_original: bool,
	inactive_threshold: time.Duration, // Zero uses five minutes.
	stop_after: int, // Continuous consume and Messages; zero is unlimited.
	idle_heartbeat: time.Duration, // Zero disables monitoring.
	max_reset_attempts: int, // Consecutive recreation attempts without delivery; zero is unlimited.
}

// Reuse this handle across Fetch and Next calls. Keep it and the options' filter
// strings alive, and do not change or copy it while an operation is pending.
// Each operation creates its own ephemeral consumer at the saved position.
// Last_Per_Subject is not supported: recreating at a sequence cannot resume
// the broker's initial per-subject selection without including older values.
Ordered_Cursor :: struct {
	connection: ^nats.Connection,
	stream: string,
	options: Ordered_Options,
	route: Route,
	pending: Ordered_ID,
	revision: Maybe(u64), // Last delivered revision (or confirmed initial boundary).
}

ordered_cursor_fetch :: proc(cursor: ^Ordered_Cursor, batch: int, on_message: Fetch_Handler,
	on_done: Fetch_Done, data: rawptr = nil, expires := time.Second, timeout := DEFAULT_TIMEOUT, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	return ordered_cursor_start(cursor, batch, on_message, on_done, data, expires, timeout, false, max_bytes = max_bytes)
}

ordered_cursor_fetch_no_wait :: proc(cursor: ^Ordered_Cursor, batch: int, on_message: Fetch_Handler,
	on_done: Fetch_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	return ordered_cursor_start(cursor, batch, on_message, on_done, data, 0, timeout, true, max_bytes = max_bytes)
}

// Unlike a batch Fetch, Next reports Timeout if the broker round ends empty.
ordered_cursor_next :: proc(cursor: ^Ordered_Cursor, on_message: Fetch_Handler,
	on_done: Fetch_Done, data: rawptr = nil, expires := time.Second, timeout := DEFAULT_TIMEOUT) -> (Ordered_ID, nats.Error) {
	return ordered_cursor_start(cursor, 1, on_message, on_done, data, expires, timeout, false, require_message = true)
}

@(private)
ordered_cursor_start :: proc(cursor: ^Ordered_Cursor, batch: int, on_message: Fetch_Handler,
	on_done: Fetch_Done, data: rawptr, expires, timeout: time.Duration, no_wait: bool, require_message := false, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	if cursor == nil || on_done == nil || cursor.options.start == .Last_Per_Subject { return 0, .Invalid_Argument }
	if cursor.pending != 0 { return 0, .Invalid_State }
	options := cursor.options
	if floor, have_floor := cursor.revision.?; have_floor {
		if floor == max(u64) { return 0, .Invalid_State }
		options.start, options.start_sequence, options.start_time = .By_Start_Sequence, floor + 1, nil
	}
	return ordered_start(cursor.connection, cursor.stream, batch, on_message, nil, on_done, data,
		options, expires, timeout, no_wait, cursor.route, cursor, require_message, max_bytes)
}

// Deliver an ordered, continuous pull using a client-owned ephemeral consumer.
// Deliveries are borrowed and need no ACK. A consumer sequence gap, lost
// consumer, or leadership change triggers recreation from the last delivered
// stream sequence + 1. Last_Per_Subject cannot be recreated after delivery;
// the original recovery error is reported instead.
// Core reconnect, if configured, shares the same timeout budget as recreation.
// Stream revisions need not be contiguous (filters, retention, and deletion).
ordered_consume :: proc(c: ^nats.Connection, stream: string, batch: int,
	on_message: Fetch_Handler, on_done: Consume_Done, data: rawptr = nil,
	options: Ordered_Options = {}, expires := time.Second, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Ordered_ID, nats.Error) {
	return ordered_start(c, stream, batch, on_message, on_done, nil, data, options, expires, timeout, false, route)
}

// Fetch up to batch ordered messages, then complete and delete the temporary
// consumer. CREATE, delivery and recovery share timeout. A broker expiry ends
// a partial batch normally; a local deadline fails it. Use batch = 1 for Next.
// A positive max_bytes applies the same wire-byte limit as fetch, including
// across recovery. Exact fill is Filled; a message that won't fit is left
// pending and ends the operation as Exhausted. Zero means count-only.
// The same Last_Per_Subject recovery limit applies as in ordered_consume.
ordered_fetch :: proc(c: ^nats.Connection, stream: string, batch: int,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil,
	options: Ordered_Options = {}, expires := time.Second, timeout := DEFAULT_TIMEOUT, route: Route = {}, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	return ordered_start(c, stream, batch, on_message, nil, on_done, data, options, expires, timeout, false, route, max_bytes = max_bytes)
}

// Fetch only currently available messages, with the same lifecycle as ordered_fetch.
ordered_fetch_no_wait :: proc(c: ^nats.Connection, stream: string, batch: int,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil,
	options: Ordered_Options = {}, timeout := DEFAULT_TIMEOUT, route: Route = {}, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	return ordered_start(c, stream, batch, on_message, nil, on_done, data, options, 0, timeout, true, route, max_bytes = max_bytes)
}

// Start a persistent ordered prefetch iterator. Initialize Messages with a
// connection, stream and optional route, leaving consumer empty. Use the
// usual messages_next, messages_stop and messages_drain after a successful start.
// Last and New keep the stream boundary from the initial CREATE reply. If
// that outcome is unknown, Next reports the CREATE error without recreating
// at a later boundary. Last_Per_Subject never recreates: Next returns buffered
// messages, then the failure. Start a new handle to select a fresh set.
ordered_messages_start :: proc(it: ^Messages, ordered: Ordered_Options = {}, options: Messages_Options = {},
	expires := time.Second, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if it == nil || it.connection == nil || !valid_name(it.stream) || it.consumer != "" ||
	   !ordered_options_valid(ordered, expires, false) || timeout <= expires || options.priority != {} { return .Invalid_Argument }
	if it.state != nil || it.closed || it.connection.state != .Ready { return .Invalid_State }
	p := ordered_new(it.connection, it.stream, ordered, expires, timeout, it.route)
	if p == nil { return .Invalid_Argument }
	err := messages_start_prefetch(it, options, expires, timeout, ordered.idle_heartbeat, p)
	if err != .None { ordered_free(p) }
	return err
}

@(private)
ordered_options_valid :: proc(options: Ordered_Options, expires: time.Duration, no_wait: bool) -> bool {
	if (!no_wait && expires <= 0) || options.start > .By_Start_Time ||
	   (options.start_time != nil) != (options.start == .By_Start_Time) ||
	   (options.start != .By_Start_Sequence && options.start_sequence != 0) ||
	   options.inactive_threshold < 0 || options.stop_after < 0 ||
	   options.max_reset_attempts < 0 || options.idle_heartbeat < 0 ||
	   (!no_wait && options.idle_heartbeat > (expires - 1) / 2) ||
	   (options.filter_subject != "" && len(options.filter_subjects) > 0) ||
	   (options.filter_subject != "" && !valid_filter(options.filter_subject)) { return false }
	for filter in options.filter_subjects { if !valid_filter(filter) { return false } }
	return true
}

@(private)
ordered_start :: proc(c: ^nats.Connection, stream: string, batch: int, on_message: Fetch_Handler,
	on_done: Consume_Done, on_fetched: Fetch_Done, data: rawptr, options: Ordered_Options,
	expires, timeout: time.Duration, no_wait: bool, route: Route, cursor: ^Ordered_Cursor = nil, require_message := false, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	if c == nil || !valid_name(stream) || batch <= 0 || batch > MAX_BATCH || max_bytes < 0 || on_message == nil ||
	   (on_done == nil && on_fetched == nil) || timeout <= expires || !ordered_options_valid(options, expires, no_wait) ||
	   (options.stop_after != 0 && on_fetched != nil) { return 0, .Invalid_Argument }
	if c.state != .Ready { return 0, .Invalid_State }
	if max_bytes > 0 && !supports_pull_bytes(nats.server_info(c).version) { return 0, .Unsupported_Server }
	if ordered_serial == max(Ordered_ID) { return 0, .Backpressure }
	p := ordered_new(c, stream, options, expires, timeout, route)
	if p == nil { return 0, .Invalid_Argument }
	ordered_serial += 1
	p.id, p.batch, p.no_wait = ordered_serial, batch, no_wait
	p.on_message, p.on_done, p.on_fetched, p.data = on_message, on_done, on_fetched, data
	p.cursor, p.require_message = cursor, require_message
	if max_bytes > 0 { p.bytes_left = max_bytes }
	if err := ordered_create(p); err != .None { ordered_free(p); return 0, err }
	if ordered_active == nil { ordered_active = make(map[Ordered_ID]^Ordered_State, runtime.heap_allocator()) }
	ordered_active[p.id] = p
	if cursor != nil { cursor.pending = p.id }
	return p.id, .None
}

@(private)
ordered_new :: proc(c: ^nats.Connection, stream: string, options: Ordered_Options,
	expires, timeout: time.Duration, route: Route) -> ^Ordered_State {
	stamp: string
	if start_time, has_time := options.start_time.?; has_time {
		ok: bool
		stamp, ok = time.time_to_rfc3339(start_time)
		if !ok { return nil }
	}
	filter := ">" if options.start == .Last_Per_Subject && options.filter_subject == "" && len(options.filter_subjects) == 0 else options.filter_subject
	p := new_clone(Ordered_State{c = c, stream = strings.clone(stream),
		filter = strings.clone(filter), headers_only = options.headers_only, start = options.start, stamp = stamp,
		revision = max(1, options.start_sequence) - 1,
		expires = expires, timeout = timeout, deadline = time.tick_add(time.tick_now(), timeout), route = route,
		allocator = context.allocator,
		replay_original = options.replay_original, stop_after = options.stop_after,
		max_reset_attempts = options.max_reset_attempts, heartbeat = options.idle_heartbeat,
		inactive_threshold = options.inactive_threshold if options.inactive_threshold > 0 else 5 * time.Minute})
	p.filters = make([]string, len(options.filter_subjects))
	for filter, i in options.filter_subjects { p.filters[i] = strings.clone(filter) }
	return p
}

// After a successful start, on_done runs exactly once. A stop from inside a
// delivery callback completes only after that callback returns.
ordered_stop :: proc(c: ^nats.Connection, id: Ordered_ID) -> nats.Error {
	p, ok := ordered_active[id]
	if !ok || p.c != c || p.stopped { return .Invalid_Argument }
	p.stopped = true
	switch p.phase {
	case .Starting: return .None
	case .Creating: return nats.cancel_request(c, p.create)
	case .Pulling:
		// Core may have detached the pull during the delivery callback. Its
		// deferred completion still observes stopped and reports Cancelled.
		_ = cancel_fetch(c, p.pull)
		return .None
	case .Waiting: ordered_finish(p, nats.Error.Cancelled); return .None
	}
	unreachable()
}

// Complete the active round without another pull or recovery attempt.
ordered_drain :: proc(c: ^nats.Connection, id: Ordered_ID) -> nats.Error {
	p, ok := ordered_active[id]
	if !ok || p.c != c { return .Invalid_Argument }
	p.draining = true
	if p.phase == .Waiting { ordered_finish(p, nil) }
	return .None
}

@(private) Ordered_Phase :: enum { Starting, Creating, Pulling, Waiting }
@(private) Ordered_State :: struct {
	c: ^nats.Connection,
	id: Ordered_ID,
	stream, filter: string,
	name: [32]byte,
	batch, received: int,
	bytes_left: Maybe(i64), // Nil is unlimited; zero is an exact fill.
	revision, sequence: u64,
	start: Ordered_Start,
	stamp: string,
	expires, timeout: time.Duration,
	deadline: time.Tick,
	route: Route,
	create: nats.Request_ID,
	pull: Fetch_ID,
	retry: ^nbio.Operation,
	waiter: nats.Connection_Waiter,
	on_message: Fetch_Handler,
	on_done: Consume_Done,
	on_fetched: Fetch_Done,
	data: rawptr,
	allocator: runtime.Allocator,
	phase: Ordered_Phase,
	headers_only, stopped, recovering, gap, invalid, no_wait, draining: bool,
	filters: []string,
	replay_original: bool,
	inactive_threshold: time.Duration,
	stop_after: int,
	cursor: ^Ordered_Cursor,
	iterator: ^Messages_State,
	require_message: bool,
	heartbeat: time.Duration,
	max_reset_attempts, reset_attempts: int,
}

@(private) Ordered_Create_Info :: struct {
	stream_name, name: string,
	config: struct { filter_subjects: []string },
	initial_floor: Maybe(u64) `json:"-"`,
}

@(private)
decode_ordered_create_info :: proc(data: []byte, info: ^Ordered_Create_Info, allocator: mem.Allocator) -> bool {
	if json.unmarshal(data, info, .JSON, allocator) != nil || info.stream_name == "" || info.name == "" { return false }
	// Typed JSON decoding can silently truncate an oversized u64. Keep a
	// missing or invalid boundary unset; zero is a valid confirmed floor.
	body, ok := raw_json_fields(string(data), allocator)
	if !ok { return false }
	delivered, valid := raw_json_fields(body["delivered"].value, allocator)
	if valid {
		seq := delivered["stream_seq"].value
		if valid_object_wire_uint(seq, max(u64)) {
			if floor, parsed := strconv.parse_u64(seq, 10); parsed { info.initial_floor = floor }
		}
	}
	return true
}

@(private, thread_local) ordered_serial: Ordered_ID
@(private, thread_local) ordered_active: map[Ordered_ID]^Ordered_State

@(private)
ordered_create :: proc(p: ^Ordered_State) -> nats.Error {
	remaining := time.tick_diff(time.tick_now(), p.deadline)
	if remaining <= 0 { return .Timeout }
	// The first CREATE may initialize a Core inbox that outlives this handle.
	context.allocator = runtime.heap_allocator()
	random: [16]byte
	crypto.rand_bytes(random[:])
	encoded := hex.encode(random[:])
	copy(p.name[:], encoded)
	delete(encoded)
	name := string(p.name[:])
	policies := [Ordered_Start]string{
		.By_Start_Sequence = "by_start_sequence", .All = "all", .Last = "last", .New = "new",
		.Last_Per_Subject = "last_per_subject", .By_Start_Time = "by_start_time",
	}
	config := struct {
		name, deliver_policy, ack_policy: string,
		opt_start_seq: u64 `json:",omitempty"`,
		opt_start_time: string `json:",omitempty"`,
		filter_subject: string `json:",omitempty"`,
		filter_subjects: []string `json:",omitempty"`,
		replay_policy: string,
		mem_storage, headers_only: bool,
		num_replicas: int,
		inactive_threshold: time.Duration,
	}{name, policies[p.start], "none", p.revision + 1 if p.start == .By_Start_Sequence else 0,
	  p.stamp if p.start == .By_Start_Time else "", p.filter, p.filters, "original" if p.replay_original else "instant",
	  true, p.headers_only, 1, p.inactive_threshold}
	payload, json_err := json.marshal(struct { stream_name, action: string, config: type_of(config) }{p.stream, "create", config})
	if json_err != nil { return .Invalid_Argument }
	defer delete(payload)
	err: nats.Error
	p.create, err = rpc_until(Ordered_Create_Info, p.c, api_subject(&Routed_Subject_Buffer{}, p.route, "CONSUMER.CREATE.%s.%s", p.stream, name),
		payload, on_ordered_create, p, p.deadline)
	if err == .None { p.phase = .Creating }
	return err
}

@(private)
on_ordered_create :: proc(_: ^nats.Connection, info: Ordered_Create_Info, err: Error, data: rawptr) {
	p := (^Ordered_State)(data)
	p.create = 0
	p.phase = .Starting
	if p.iterator != nil && p.iterator.ended { messages_drive(p.iterator); return }
	if ordered_iterator_disconnected(p) { ordered_finish(p, nats.Error.Disconnected); return }
	if p.stopped { ordered_finish(p, err); return }
	if api, ok := err.(API_Error); ok && api.err_code == 10008 {
		p.recovering = true // Retry against the current CREATE deadline.
		ordered_recover(p, err)
		return
	}
	// A disconnect while the initial relative CREATE is in flight can lose
	// only the reply. Starting another consumer could silently skip messages.
	if err == Error(nats.Error.Disconnected) && p.iterator != nil && (p.start == .New || p.start == .Last) {
		ordered_finish(p, err)
		return
	}
	if err == Error(nats.Error.Disconnected) || p.recovering && err == Error(nats.Error.No_Responders) { ordered_recover(p, err); return }
	if err != nil { ordered_finish(p, err); return }
	if info.stream_name != p.stream || info.name != string(p.name[:]) ||
	   (len(p.filters) != 0 && len(info.config.filter_subjects) == 0) {
		ordered_finish(p, Client_Error.Invalid_Response); return
	}
	if p.draining { ordered_finish(p, nil); return }
	if p.start == .New || p.start == .Last {
		// Do not move a confirmed initial boundary if recovery precedes the first delivery.
		floor, ok := info.initial_floor.?
		if !ok { ordered_finish(p, Client_Error.Invalid_Response); return }
		p.revision, p.start = floor, .By_Start_Sequence
		if p.cursor != nil { p.cursor.revision = floor }
	}
	p.sequence = 0
	if p.iterator != nil {
		p.iterator.session, _ = nats.delivery_session(p.c)
		messages_drive(p.iterator)
	} else { ordered_pull(p) }
}

@(private)
ordered_pull :: proc(p: ^Ordered_State) {
	now := time.tick_now()
	bounded := p.on_fetched != nil || p.recovering
	deadline := p.deadline if bounded else time.tick_add(now, p.timeout)
	remaining := time.tick_diff(now, deadline)
	if remaining <= 1 { ordered_finish(p, nats.Error.Timeout); return }
	err: nats.Error
	p.phase = .Starting
	expires := min(p.expires, remaining / 2) if p.recovering && p.on_fetched == nil else p.expires
	heartbeat := min(p.heartbeat, (expires - 1) / 2) if !p.no_wait else 0
	batch := p.batch - p.received
	if p.on_fetched == nil {
		batch = p.batch
		if p.stop_after > 0 { batch = min(batch, p.stop_after - p.received) }
	}
	// A streaming service import can close the reply mapping on an empty payload.
	if p.route.length != 0 && !p.route.domain { batch = 1 }
	context.allocator = runtime.heap_allocator()
	max_bytes := p.bytes_left.? or_else 0
	p.pull, err = fetch_batch(p.c, p.stream, string(p.name[:]), batch, deadline,
		on_ordered_message, on_ordered_pull_done, p, p.no_wait, expires, confirmed_end = true, max_bytes = max_bytes,
		route = p.route, idle_heartbeat = heartbeat)
	if err == .None { p.phase = .Pulling }
	if p.stopped {
		if p.pull != 0 { _ = cancel_fetch(p.c, p.pull) }
		else { ordered_finish(p, err) }
		return
	}
	if err != .None {
		if err == .Disconnected || !ordered_delivery_active(p) { ordered_recover(p, nats.Error.Disconnected) }
		else { ordered_finish(p, err) }
	}
}

@(private)
on_ordered_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Ordered_State)(data)
	meta, ok := pull_metadata(msg.reply)
	p.invalid = !ok || meta.stream != p.stream || meta.consumer != string(p.name[:]) || meta.deliveries != 1
	p.gap = !p.invalid && (meta.sequence != p.sequence + 1 || meta.revision <= p.revision)
	if p.invalid || p.gap { _ = cancel_fetch(c, p.pull); return }
	p.sequence, p.revision = meta.sequence, meta.revision
	if p.start != .Last_Per_Subject { p.start = .By_Start_Sequence }
	p.reset_attempts = 0
	if p.heartbeat > 0 { nats.set_reply_stream_idle(c, nats.Subscription_ID(p.pull), true) }
	if p.cursor != nil { p.cursor.revision = meta.revision }
	if p.on_fetched != nil || p.stop_after > 0 { p.received += 1 }
	if left, limited := p.bytes_left.?; limited { p.bytes_left = left - pull_message_size(msg, false) }
	p.recovering = false
	p.on_message(c, msg, p.data)
}

@(private)
on_ordered_pull_done :: proc(_: ^nats.Connection, result: Fetch_Result, data: rawptr) {
	p := (^Ordered_State)(data)
	p.pull = 0
	p.phase = .Starting
	if p.stopped { ordered_finish(p, result.error); return }
	if p.invalid { ordered_finish(p, Client_Error.Invalid_Response); return }
	// The final delivery callback can disconnect after either limit was filled.
	if p.on_fetched != nil && (p.received == p.batch || p.bytes_left == 0) { ordered_finish(p, nil); return }
	if p.stop_after > 0 && p.received == p.stop_after && (result.error == nil || result.error == Error(nats.Error.Disconnected)) {
		ordered_finish(p, nil); return
	}
	if p.draining { ordered_finish(p, result.error); return }
	if p.gap || ordered_recoverable_pull(result.error) ||
	   (p.on_fetched == nil && result.error == Error(Client_Error.No_Heartbeat)) {
		ordered_recover(p, Client_Error.Invalid_Response if p.gap else result.error)
	} else if result.error != nil { ordered_finish(p, result.error) }
	else if p.on_fetched != nil && result.end == .Exhausted {
		ordered_finish(p, Error(nats.Error.Timeout) if p.require_message else nil)
	}
	else {
		p.recovering = false
		ordered_pull(p)
	}
}

@(private)
ordered_recoverable_pull :: proc(err: Error) -> bool {
	status, has_status := err.(Status)
	return err == Error(nats.Error.Disconnected) || err == Error(nats.Error.No_Responders) || pull_leadership_changed(err) ||
	       has_status && (status.code == 409 && (status.description == "Consumer Deleted" || status.description == "Server Shutdown") ||
	                      status.code == 404 && status.description == "Consumer Not Found")
}

@(private)
ordered_recover :: proc(p: ^Ordered_State, err: Error) {
	if p.draining { ordered_finish(p, err); return }
	// Only the original consumer knows which older per-subject values to skip.
	// Standalone calls can still pick a fresh selection before their first delivery.
	if p.start == .Last_Per_Subject && (p.iterator != nil || p.sequence != 0) { ordered_finish(p, err); return }
	if p.c.state == .Closed || p.revision == max(u64) { ordered_finish(p, err); return }
	if p.max_reset_attempts > 0 && p.reset_attempts >= p.max_reset_attempts { ordered_finish(p, err); return }
	first := !p.recovering
	if !p.recovering {
		p.recovering = true
		if p.on_fetched == nil { p.deadline = time.tick_add(time.tick_now(), p.timeout) }
	}
	remaining := time.tick_diff(time.tick_now(), p.deadline)
	if remaining <= 0 { ordered_finish(p, nats.Error.Timeout); return }
	delay := remaining
	if _, active := nats.delivery_session(p.c); active {
		delay = time.Nanosecond if first else min(remaining / 2 + 1, 50 * time.Millisecond)
	}
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	p.waiter = {handler = proc(_: ^nats.Connection, ready: bool, data: rawptr) {
		p := (^Ordered_State)(data)
		// A Reconnected callback can already have started Core drain. Do
		// not relink this waiter from a Ready notification in that case.
		if ready && !ordered_delivery_active(p) { return }
		nbio.remove(p.retry)
		p.retry = nil
		if ready { ordered_retry(p) }
		else { ordered_finish(p, nats.Error.Disconnected) }
	}, data = p}
	nats.add_connection_waiter(p.c, &p.waiter)
	p.phase = .Waiting
	p.retry = nbio.timeout_poly(delay, p, proc(_: ^nbio.Operation, p: ^Ordered_State) {
		p.retry = nil
		nats.remove_connection_waiter(p.c, &p.waiter)
		ordered_retry(p)
	})
}

@(private)
ordered_retry :: proc(p: ^Ordered_State) {
	p.phase = .Starting
	if ordered_iterator_disconnected(p) { ordered_finish(p, nats.Error.Disconnected); return }
	if time.tick_diff(time.tick_now(), p.deadline) <= 0 { ordered_finish(p, nats.Error.Timeout); return }
	if !ordered_delivery_active(p) { ordered_recover(p, nats.Error.Disconnected); return }
	// Core can report a TLS send failure inline. Stop/Drain can mark the
	// iterator ended there, but must not free either state until both sends
	// have returned and any new request ID is installed.
	it := p.iterator
	if it != nil { assert(!it.busy); it.busy = true }
	ordered_delete(p)
	p.gap = false
	err := nats.Error.Disconnected
	if !p.stopped && !p.draining && !(it != nil && it.ended) && ordered_delivery_active(p) {
		err = ordered_create(p)
		if err == .None && p.max_reset_attempts > 0 { p.reset_attempts += 1 }
	}
	if it != nil {
		it.busy = false
		if it.ended { messages_drive(it); return }
	}
	if p.draining && p.create == 0 { ordered_finish(p, nil); return }
	if p.stopped && p.create != 0 { _ = nats.cancel_request(p.c, p.create) }
	else if !p.stopped && err != .None && (err == .Disconnected || !ordered_delivery_active(p)) { ordered_recover(p, nats.Error.Disconnected) }
	else if err != .None { ordered_finish(p, err) }
}

@(private)
ordered_delivery_active :: proc(p: ^Ordered_State) -> bool {
	_, active := nats.delivery_session(p.c)
	return active
}

@(private)
ordered_iterator_disconnected :: proc(p: ^Ordered_State) -> bool {
	if p.iterator == nil || !p.iterator.options.stop_on_disconnect { return false }
	session, active := nats.delivery_session(p.c)
	return !active || session != p.iterator.session
}

@(private)
ordered_delete :: proc(p: ^Ordered_State) {
	if ordered_delivery_active(p) {
		// The DELETE can complete after terminal callbacks release the allocator
		// and trace data. Only the inline request hook is safe here.
		context.allocator = runtime.heap_allocator()
		_, _ = consumer_delete(p.c, p.stream, string(p.name[:]), proc(_: ^nats.Connection, _: Delete_Result, _: Error, _: rawptr) {},
			timeout = time.Second, route = route_without_response_trace(p.route))
	}
}

@(private)
ordered_finish :: proc(p: ^Ordered_State, err: Error) {
	if p.iterator != nil {
		p.phase = .Starting
		messages_end(p.iterator, err)
		messages_drive(p.iterator)
		return
	}
	runtime.delete_key(&ordered_active, p.id)
	if len(ordered_active) == 0 { delete(ordered_active); ordered_active = nil }
	if p.retry != nil {
		nats.remove_connection_waiter(p.c, &p.waiter)
		nbio.remove(p.retry)
	}
	ordered_delete(p)
	c, done, data, stopped := p.c, p.on_done, p.data, p.stopped
	fetched, received, filled := p.on_fetched, p.received, p.received == p.batch || p.bytes_left == 0
	if p.cursor != nil { p.cursor.pending = 0 }
	ordered_free(p)
	final_err := Error(nats.Error.Cancelled) if stopped else err
	if fetched != nil {
		fetched(c, {received, .Failed if final_err != nil else (.Filled if filled else .Exhausted), final_err}, data)
	} else { done(c, final_err, data) }
}

@(private)
ordered_free :: proc(p: ^Ordered_State) {
	delete(p.stream, p.allocator)
	delete(p.filter, p.allocator)
	delete(p.stamp, p.allocator)
	for filter in p.filters { delete(filter, p.allocator) }
	delete(p.filters, p.allocator)
	free(p, p.allocator)
}
