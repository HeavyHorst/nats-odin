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
Ordered_Options :: struct {
	filter_subject: string,
	start_sequence: u64, // Inclusive; zero starts at the first available message.
	headers_only: bool,
}

// Deliver an ordered, continuous pull using a client-owned ephemeral consumer.
// Deliveries are borrowed and need no ACK. A consumer sequence gap or lost
// consumer triggers recreation from the last delivered stream sequence + 1.
// Core reconnect, if configured, shares the same timeout budget as recreation.
// Stream revisions need not be contiguous (filters, retention, and deletion).
ordered_consume :: proc(c: ^nats.Connection, stream: string, batch: int,
	on_message: Fetch_Handler, on_done: Consume_Done, data: rawptr = nil,
	options: Ordered_Options = {}, expires := time.Second, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Ordered_ID, nats.Error) {
	if c == nil || !valid_name(stream) || batch <= 0 || batch > MAX_BATCH || on_message == nil || on_done == nil ||
	   expires <= 0 || timeout <= expires || (options.filter_subject != "" && !valid_filter(options.filter_subject)) { return 0, .Invalid_Argument }
	if c.state != .Ready { return 0, .Invalid_State }
	if ordered_serial == max(Ordered_ID) { return 0, .Backpressure }
	ordered_serial += 1
	p := new_clone(Ordered_State{c = c, id = ordered_serial, stream = strings.clone(stream),
		filter = strings.clone(options.filter_subject), headers_only = options.headers_only,
		revision = max(1, options.start_sequence) - 1, batch = 1 if route.length != 0 && !route.domain else batch,
		expires = expires, timeout = timeout, deadline = time.tick_add(time.tick_now(), timeout), route = route,
		on_message = on_message, on_done = on_done, data = data, allocator = context.allocator})
	if err := ordered_create(p); err != .None { ordered_free(p); return 0, err }
	if ordered_active == nil { ordered_active = make(map[Ordered_ID]^Ordered_State, runtime.heap_allocator()) }
	ordered_active[p.id] = p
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

@(private) Ordered_Phase :: enum { Starting, Creating, Pulling, Waiting }
@(private) Ordered_State :: struct {
	c: ^nats.Connection,
	id: Ordered_ID,
	stream, filter: string,
	name: [32]byte,
	batch: int,
	revision, sequence: u64,
	expires, timeout: time.Duration,
	deadline: time.Tick,
	route: Route,
	create: nats.Request_ID,
	pull: Fetch_ID,
	retry: ^nbio.Operation,
	waiter: nats.Connection_Waiter,
	on_message: Fetch_Handler,
	on_done: Consume_Done,
	data: rawptr,
	allocator: runtime.Allocator,
	phase: Ordered_Phase,
	headers_only, stopped, recovering, gap, invalid: bool,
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
	config := struct {
		name, deliver_policy, ack_policy: string,
		opt_start_seq: u64,
		filter_subject: string `json:",omitempty"`,
		mem_storage, headers_only: bool,
		num_replicas: int,
		inactive_threshold: time.Duration,
	}{name, "by_start_sequence", "none", p.revision + 1, p.filter, true, p.headers_only, 1, 5 * time.Minute}
	payload, json_err := json.marshal(struct { stream_name, action: string, config: type_of(config) }{p.stream, "create", config})
	if json_err != nil { return .Invalid_Argument }
	defer delete(payload)
	err: nats.Error
	p.create, err = rpc_until(Consumer_Info, p.c, api_subject(&Routed_Subject_Buffer{}, p.route, "CONSUMER.CREATE.%s.%s", p.stream, name),
		payload, on_ordered_create, p, p.deadline)
	if err == .None { p.phase = .Creating }
	return err
}

@(private)
on_ordered_create :: proc(_: ^nats.Connection, info: Consumer_Info, err: Error, data: rawptr) {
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
	if info.stream_name != p.stream || info.name != string(p.name[:]) { ordered_finish(p, Client_Error.Invalid_Response); return }
	p.sequence = 0
	ordered_pull(p)
}

@(private)
ordered_pull :: proc(p: ^Ordered_State) {
	now := time.tick_now()
	deadline := p.deadline if p.recovering else time.tick_add(now, p.timeout)
	remaining := time.tick_diff(now, deadline)
	if remaining <= 1 { ordered_finish(p, nats.Error.Timeout); return }
	err: nats.Error
	p.phase = .Starting
	expires := min(p.expires, remaining / 2) if p.recovering else p.expires
	p.pull, err = fetch_batch(p.c, p.stream, string(p.name[:]), p.batch, deadline,
		on_ordered_message, on_ordered_pull_done, p, false, expires, confirmed_end = true, route = p.route)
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
	status, has_status := result.error.(Status)
	if p.gap || result.error == Error(nats.Error.Disconnected) || result.error == Error(nats.Error.No_Responders) ||
	   has_status && (status.code == 409 && (status.description == "Consumer Deleted" || status.description == "Server Shutdown") ||
	                  status.code == 404 && status.description == "Consumer Not Found") {
		ordered_recover(p, Client_Error.Invalid_Response if p.gap else result.error)
	} else if result.error != nil { ordered_finish(p, result.error) }
	else {
		p.recovering = false
		ordered_pull(p)
	}
}

@(private)
ordered_recover :: proc(p: ^Ordered_State, err: Error) {
	if p.c.state == .Closed || p.revision == max(u64) { ordered_finish(p, err); return }
	first := !p.recovering
	if !p.recovering {
		p.recovering = true
		p.deadline = time.tick_add(time.tick_now(), p.timeout)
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
	ordered_free(p)
	done(c, nats.Error.Cancelled if stopped else err, data)
}

@(private)
ordered_free :: proc(p: ^Ordered_State) {
	delete(p.stream, p.allocator)
	delete(p.filter, p.allocator)
	free(p, p.allocator)
}
