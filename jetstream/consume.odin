package jetstream

import "../nats"
import "base:runtime"
import "core:nbio"
import "core:strings"
import "core:time"

Consume_ID :: distinct u64
Consume_Done :: #type proc(c: ^nats.Connection, err: Error, data: rawptr)

Consume_Options :: struct {
	max_bytes: i64, // Per pull round; zero is unlimited.
	stop_after: int, // Total deliveries; zero is unlimited. Completion is success.
	stop_on_disconnect: bool, // Default follows Core reconnect.
	priority: Pull_Priority,
}

// Repeatedly pull at most batch messages from an existing pull consumer. On the
// connection's nbio thread, on_message borrows each delivery; the caller owns
// acknowledgement. Only one pull per handle is outstanding at a time.
//
// expires is the broker's limit for each round. timeout is that round's local
// deadline, measured from submission on a monotonic clock, and must be longer
// than expires. A confirmed broker expiry renews the pull. On transport loss,
// consumption resumes with a fresh pull if Core reconnects, or completes with
// Disconnected if the connection closes. An ordinary local timeout or terminal
// broker status ends consumption without retry. A missing opt-in heartbeat,
// 409 Leadership Change or 409 Server Shutdown replaces the pull unless draining.
// After either 409, transient replacement failures get bounded retries.
// Start errors are returned without callbacks. After a successful start,
// on_done runs exactly once, with nats.Error.Cancelled on an explicit stop.
// Any description in the callback's error is borrowed for that call.
consume :: proc(c: ^nats.Connection, stream, consumer: string, batch: int,
	on_message: Fetch_Handler, on_done: Consume_Done, data: rawptr = nil,
	expires := time.Second, timeout := DEFAULT_TIMEOUT, route: Route = {}, idle_heartbeat: time.Duration = 0,
	options: Consume_Options = {}) -> (Consume_ID, nats.Error) {
	if c == nil || !valid_name(stream) || !valid_name(consumer) || batch <= 0 || batch > MAX_BATCH ||
		on_message == nil || on_done == nil || expires <= 0 || timeout <= expires ||
		options.stop_after < 0 || options.max_bytes < 0 { return 0, .Invalid_Argument }
	if c.state != .Ready { return 0, .Invalid_State }
	if consume_serial == max(Consume_ID) { return 0, .Backpressure }
	p := new_clone(Consume_State{c = c, stream = strings.clone(stream), consumer = strings.clone(consumer),
		batch = batch, expires = expires, timeout = timeout, idle_heartbeat = idle_heartbeat, on_message = on_message, on_done = on_done,
		data = data, allocator = context.allocator, route = route, options = options})
	p.options.priority.group = strings.clone(options.priority.group)
	p.options.priority.id = strings.clone(options.priority.id)
	if err := start_consume_round(p); err != .None { free_consume(p); return 0, err }
	consume_serial += 1
	p.id = consume_serial
	consumes[p.id] = p
	return p.id, .None
}

// Stop local delivery without draining or deleting the broker consumer. Inside
// on_message, completion is deferred until that callback returns. Otherwise
// on_done may run before consume_stop returns. Use only on the event-loop thread.
consume_stop :: proc(c: ^nats.Connection, id: Consume_ID) -> nats.Error {
	p, found := consumes[id]
	if !found || p.c != c { return .Invalid_Argument }
	switch p.phase {
	case .Pulling: return cancel_fetch(c, p.pull)
	case .Waiting:
		nats.remove_connection_waiter(c, &p.waiter)
		finish_consume(p, nats.Error.Cancelled)
	case .Starting:
		if p.stopped { return .Invalid_Argument }
		p.stopped = true
	}
	return .None
}

// Finish the current broker pull, delivering its remaining messages, then stop
// without issuing a replacement. This can wait until expires; there is no
// client prefetch queue to drain. A disconnect during drain is terminal.
consume_drain :: proc(c: ^nats.Connection, id: Consume_ID) -> nats.Error {
	p, found := consumes[id]
	if !found || p.c != c { return .Invalid_Argument }
	p.draining = true
	if p.phase == .Waiting {
		nats.remove_connection_waiter(c, &p.waiter)
		finish_consume(p, nil)
	}
	return .None
}

@(private) Consume_Phase :: enum { Starting, Pulling, Waiting }
@(private) Consume_State :: struct {
	c: ^nats.Connection,
	id: Consume_ID,
	stream, consumer: string,
	route: Route,
	batch: int,
	expires, timeout, idle_heartbeat: time.Duration,
	on_message: Fetch_Handler,
	on_done: Consume_Done,
	data: rawptr,
	allocator: runtime.Allocator,
	pull: Fetch_ID,
	phase: Consume_Phase,
	waiter: nats.Connection_Waiter,
	recovery: Pull_Recovery,
	retry: ^nbio.Operation,
	session: time.Tick,
	invalid_response, stopped, draining: bool,
	options: Consume_Options,
	delivered: int,
}

@(private, thread_local) consumes: map[Consume_ID]^Consume_State
@(private, thread_local) consume_serial: Consume_ID

@(private)
start_consume_round :: proc(p: ^Consume_State) -> nats.Error {
	p.phase = .Starting
	deadline := time.tick_add(time.tick_now(), p.timeout)
	batch := p.batch
	if p.options.stop_after > 0 { batch = min(batch, p.options.stop_after - p.delivered) }
	pull, err := fetch_batch(p.c, p.stream, p.consumer, batch, deadline, on_consume_message, on_consume_round_done,
		p, no_wait = false, broker_expiry = p.expires, confirmed_end = true, route = p.route, idle_heartbeat = p.idle_heartbeat,
		max_bytes = p.options.max_bytes, priority = p.options.priority)
	p.pull = pull
	if err == .None { p.phase = .Pulling }
	return err
}

@(private)
on_consume_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Consume_State)(data)
	// confirmed_end accepts the broker's expiry frame but leaves ACK validation
	// to the caller of fetch_batch.
	meta, ok := pull_metadata(msg.reply)
	if !ok || meta.stream != p.stream || meta.consumer != p.consumer {
		p.invalid_response = true
		_ = cancel_fetch(c, p.pull)
		return
	}
	p.recovery = {}
	if p.idle_heartbeat > 0 { nats.set_reply_stream_idle(c, nats.Subscription_ID(p.pull), true) }
	if p.options.priority.pinned {
		pin, _ := pull_pin_header(msg)
		if pin != "" {
			delete(p.options.priority.id, p.allocator)
			p.options.priority.id = strings.clone(pin, p.allocator)
		}
	}
	if p.options.stop_after > 0 { p.delivered += 1 }
	p.on_message(c, msg, p.data)
}

@(private)
on_consume_round_done :: proc(c: ^nats.Connection, result: Fetch_Result, data: rawptr) {
	p := (^Consume_State)(data)
	p.pull = 0
	err := result.error
	if p.stopped { finish_consume(p, nats.Error.Cancelled); return }
	if p.invalid_response { err = Client_Error.Invalid_Response }
	if p.options.stop_after > 0 && p.delivered == p.options.stop_after && (err == nil || err == Error(nats.Error.Disconnected)) ||
	   p.draining && err == nil {
		finish_consume(p, nil)
		return
	}
	if status, is_status := err.(Status); is_status && status.code == 423 && !p.draining && p.options.priority.pinned && p.options.priority.id != "" {
		delete(p.options.priority.id, p.allocator)
		p.options.priority.id = ""
		err = nil
	}
	if !p.draining {
		if retry, delay := pull_replacement(&p.recovery, err, p.timeout, p.idle_heartbeat); retry {
			if delay > 0 {
				p.phase = .Waiting
				p.session, _ = nats.delivery_session(c)
				p.waiter = {terminal_only = true, data = p, handler = proc(_: ^nats.Connection, _: bool, data: rawptr) {
					finish_consume((^Consume_State)(data), nats.Error.Disconnected)
				}}
				nats.add_connection_waiter(c, &p.waiter)
				p.retry = nbio.timeout_poly(delay, p, proc(_: ^nbio.Operation, p: ^Consume_State) {
					p.retry = nil
					nats.remove_connection_waiter(p.c, &p.waiter)
					if session, _ := nats.delivery_session(p.c); p.options.stop_on_disconnect && session != p.session {
						finish_consume(p, nats.Error.Disconnected)
						return
					}
					resume_consume(p, nil)
				})
				return
			}
			err = nil
		}
	}
	resume_consume(p, err)
}

@(private)
resume_consume :: proc(p: ^Consume_State, err: Error) {
	c, err := p.c, err
	if err == nil {
		// The completed round was removed before starting its replacement.
		// For a waiting pull with no byte limit, Exhausted means broker expiry.
		if _, active := nats.delivery_session(c); active {
			err = start_consume_round(p)
			if p.stopped {
				if err == nats.Error.None { _ = cancel_fetch(c, p.pull) }
				else { finish_consume(p, nats.Error.Cancelled) }
				return
			}
			if err == nats.Error.None { return }
		} else { err = nats.Error.Disconnected }
	}
	_, active := nats.delivery_session(c)
	if err == nats.Error.Disconnected && !active && c.state != .Closed && !p.draining && !p.options.stop_on_disconnect {
		p.phase = .Waiting
		p.waiter = {data = p, handler = proc(c: ^nats.Connection, ready: bool, data: rawptr) {
			p := (^Consume_State)(data)
			if !ready { finish_consume(p, nats.Error.Disconnected); return }
			err := start_consume_round(p)
			if p.stopped {
				if err == .None { _ = cancel_fetch(c, p.pull) }
				else { finish_consume(p, nats.Error.Cancelled) }
			} else if err != .None { finish_consume(p, err) }
		}}
		nats.add_connection_waiter(c, &p.waiter)
		return
	}
	finish_consume(p, err)
}

@(private)
finish_consume :: proc(p: ^Consume_State, err: Error) {
	if p.retry != nil { nbio.remove(p.retry) }
	runtime.delete_key(&consumes, p.id)
	if len(consumes) == 0 { delete(consumes); consumes = nil }
	c, on_done, user_data := p.c, p.on_done, p.data
	free_consume(p)
	on_done(c, err, user_data)
}

@(private)
free_consume :: proc(p: ^Consume_State) {
	delete(p.stream, p.allocator)
	delete(p.consumer, p.allocator)
	delete(p.options.priority.group, p.allocator)
	delete(p.options.priority.id, p.allocator)
	free(p, p.allocator)
}
