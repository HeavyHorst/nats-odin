package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:encoding/hex"
import "core:encoding/json"
import "core:nbio"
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
	stop_after: int, // Continuous consumption only; zero is unlimited.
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

@(private)
ordered_start :: proc(c: ^nats.Connection, stream: string, batch: int, on_message: Fetch_Handler,
	on_done: Consume_Done, on_fetched: Fetch_Done, data: rawptr, options: Ordered_Options,
	expires, timeout: time.Duration, no_wait: bool, route: Route, cursor: ^Ordered_Cursor = nil, require_message := false, max_bytes: i64 = 0) -> (Ordered_ID, nats.Error) {
	start_time, has_time := options.start_time.?
	if c == nil || !valid_name(stream) || batch <= 0 || batch > MAX_BATCH || max_bytes < 0 || on_message == nil ||
	   (on_done == nil && on_fetched == nil) || (!no_wait && expires <= 0) || timeout <= expires ||
	   options.start > .By_Start_Time || has_time != (options.start == .By_Start_Time) ||
	   (options.start != .By_Start_Sequence && options.start_sequence != 0) ||
	   options.inactive_threshold < 0 || options.stop_after < 0 ||
	   options.max_reset_attempts < 0 || options.idle_heartbeat < 0 ||
	   (!no_wait && options.idle_heartbeat > (expires - 1) / 2) ||
	   (options.stop_after != 0 && on_fetched != nil) ||
	   (options.filter_subject != "" && len(options.filter_subjects) > 0) ||
	   (options.filter_subject != "" && !valid_filter(options.filter_subject)) { return 0, .Invalid_Argument }
	for filter in options.filter_subjects { if !valid_filter(filter) { return 0, .Invalid_Argument } }
	if c.state != .Ready { return 0, .Invalid_State }
	if max_bytes > 0 && !supports_pull_bytes(nats.server_info(c).version) { return 0, .Unsupported_Server }
	if ordered_serial == max(Ordered_ID) { return 0, .Backpressure }
	stamp: string
	if has_time {
		ok: bool
		stamp, ok = time.time_to_rfc3339(start_time)
		if !ok { return 0, .Invalid_Argument }
	}
	filter := ">" if options.start == .Last_Per_Subject && options.filter_subject == "" && len(options.filter_subjects) == 0 else options.filter_subject
	ordered_serial += 1
	p := new_clone(Ordered_State{c = c, id = ordered_serial, stream = strings.clone(stream),
		filter = strings.clone(filter), headers_only = options.headers_only, start = options.start, stamp = stamp,
		revision = max(1, options.start_sequence) - 1, batch = batch, no_wait = no_wait,
		expires = expires, timeout = timeout, deadline = time.tick_add(time.tick_now(), timeout), route = route,
		on_message = on_message, on_done = on_done, on_fetched = on_fetched, data = data, allocator = context.allocator,
		replay_original = options.replay_original, stop_after = options.stop_after,
		cursor = cursor, require_message = require_message, max_reset_attempts = options.max_reset_attempts, heartbeat = options.idle_heartbeat,
		inactive_threshold = options.inactive_threshold if options.inactive_threshold > 0 else 5 * time.Minute})
	if max_bytes > 0 { p.bytes_left = max_bytes }
	p.filters = make([]string, len(options.filter_subjects))
	for filter, i in options.filter_subjects { p.filters[i] = strings.clone(filter) }
	if err := ordered_create(p); err != .None { ordered_free(p); return 0, err }
	if ordered_active == nil { ordered_active = make(map[Ordered_ID]^Ordered_State, runtime.heap_allocator()) }
	ordered_active[p.id] = p
	if cursor != nil { cursor.pending = p.id }
	return p.id, .None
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
	require_message: bool,
	heartbeat: time.Duration,
	max_reset_attempts, reset_attempts: int,
}

@(private) Ordered_Create_Info :: struct {
	stream_name, name: string,
	config: struct { filter_subjects: []string },
	delivered: struct { stream_seq: Maybe(u64) },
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
	if p.stopped { ordered_finish(p, err); return }
	if api, ok := err.(API_Error); ok && api.err_code == 10008 {
		p.recovering = true // Retry against the current CREATE deadline.
		ordered_recover(p, err)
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
		floor, ok := info.delivered.stream_seq.?
		if !ok { ordered_finish(p, Client_Error.Invalid_Response); return }
		p.revision, p.start = floor, .By_Start_Sequence
		if p.cursor != nil { p.cursor.revision = floor }
	}
	p.sequence = 0
	ordered_pull(p)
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
		if err == .Disconnected || p.c.state != .Ready { ordered_recover(p, nats.Error.Disconnected) }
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
	status, has_status := result.error.(Status)
	if p.gap || result.error == Error(nats.Error.Disconnected) || result.error == Error(nats.Error.No_Responders) ||
	   pull_leadership_changed(result.error) ||
	   (p.on_fetched == nil && result.error == Error(Client_Error.No_Heartbeat)) ||
	   has_status && (status.code == 409 && (status.description == "Consumer Deleted" || status.description == "Server Shutdown") ||
	                  status.code == 404 && status.description == "Consumer Not Found") {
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
ordered_recover :: proc(p: ^Ordered_State, err: Error) {
	if p.draining { ordered_finish(p, err); return }
	// Only the original consumer knows which older per-subject values to skip.
	if p.start == .Last_Per_Subject && p.sequence != 0 { ordered_finish(p, err); return }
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
	if p.c.state == .Ready { delay = time.Nanosecond if first else min(remaining / 2 + 1, 50 * time.Millisecond) }
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	p.waiter = {handler = proc(_: ^nats.Connection, ready: bool, data: rawptr) {
		p := (^Ordered_State)(data)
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
	if time.tick_diff(time.tick_now(), p.deadline) <= 0 { ordered_finish(p, nats.Error.Timeout); return }
	if p.c.state != .Ready { ordered_recover(p, nats.Error.Disconnected); return }
	ordered_delete(p)
	p.gap = false
	if p.max_reset_attempts > 0 { p.reset_attempts += 1 }
	err := nats.Error.Cancelled if p.stopped else (ordered_create(p) if p.c.state == .Ready else nats.Error.Disconnected)
	if p.stopped && p.create != 0 { _ = nats.cancel_request(p.c, p.create) }
	else if !p.stopped && (err == .Disconnected || p.c.state != .Ready) { ordered_recover(p, nats.Error.Disconnected) }
	else if err != .None { ordered_finish(p, err) }
}

@(private)
ordered_delete :: proc(p: ^Ordered_State) {
	if p.c.state == .Ready {
		// This RPC can complete after on_done releases the caller's allocator.
		context.allocator = runtime.heap_allocator()
		_, _ = consumer_delete(p.c, p.stream, string(p.name[:]), proc(_: ^nats.Connection, _: Delete_Result, _: Error, _: rawptr) {}, timeout = time.Second, route = p.route)
	}
}

@(private)
ordered_finish :: proc(p: ^Ordered_State, err: Error) {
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
