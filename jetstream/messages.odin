package jetstream

import "../nats"
import "base:runtime"
import "core:mem"
import "core:nbio"
import "core:slice"
import "core:strings"
import "core:time"

Messages_Handler :: #type proc(c: ^nats.Connection, msg: nats.Message, err: Error, data: rawptr)

// Keep the handle at a stable address on the connection's event-loop thread.
// Stop or fully drain it before releasing the handle. If stopped inside a
// delivery, keep the allocator alive until that callback returns and any
// pending Next completes.
Messages :: struct {
	connection: ^nats.Connection,
	stream, consumer: string,
	route: Route,
	state: ^Messages_State,
	closed: bool,
}

Messages_Options :: struct {
	max_messages: int, // Zero defaults to 500; capped by MAX_BATCH.
	max_bytes: i64, // Total buffered + reserved wire bytes; zero is unlimited.
	threshold_messages: int, // Refill below this count; zero defaults to half, rounded up.
	threshold_bytes: i64, // Refill below this budget; zero defaults to half, rounded up.
	priority: Pull_Priority,
	stop_on_disconnect: bool,
}

// Start prefetching even without a pending Next. The iterator owns copies of
// the names, priority strings and queued messages. A failed start is reusable.
messages_start :: proc(it: ^Messages, options: Messages_Options = {}, expires := time.Second,
	timeout := DEFAULT_TIMEOUT, idle_heartbeat: time.Duration = 0) -> nats.Error {
	if it == nil || it.connection == nil { return .Invalid_Argument }
	if it.state != nil || it.closed || it.connection.state != .Ready { return .Invalid_State }
	opts := options
	if opts.max_messages == 0 { opts.max_messages = 500 }
	if opts.max_messages < 0 || opts.max_messages > MAX_BATCH || opts.max_bytes < 0 ||
		opts.threshold_messages < 0 || opts.threshold_messages > opts.max_messages ||
		opts.threshold_bytes < 0 || opts.threshold_bytes > opts.max_bytes || expires <= 0 || timeout <= expires {
		return .Invalid_Argument
	}
	if opts.threshold_messages == 0 { opts.threshold_messages = (opts.max_messages + 1) / 2 }
	if opts.threshold_bytes == 0 { opts.threshold_bytes = opts.max_bytes / 2 + opts.max_bytes % 2 }
	session, _ := nats.delivery_session(it.connection)
	p := new_clone(Messages_State{it = it, c = it.connection, stream = strings.clone(it.stream),
		consumer = strings.clone(it.consumer), route = it.route, options = opts, allocator = context.allocator,
		expires = expires, timeout = timeout, heartbeat = idle_heartbeat, session = session,
		queue = make([]Messages_Entry, opts.max_messages)})
	p.options.priority.group = strings.clone(opts.priority.group)
	p.options.priority.id = strings.clone(opts.priority.id)
	if err := messages_refill(p); err != .None { messages_free(p); return err }
	it.state = p
	p.close_waiter = {terminal_only = true, data = p, handler = proc(_: ^nats.Connection, _: bool, data: rawptr) {
		p := (^Messages_State)(data)
		messages_end(p, nats.Error.Disconnected)
		messages_drive(p)
	}}
	nats.add_connection_waiter(p.c, &p.close_waiter)
	return .None
}

// Deliver one borrowed message or an error. A buffered message can be
// delivered inline. Only one Next may be pending; the callback may request
// another. Optional pull parameters are used only for the first (lazy) start;
// use messages_start for custom prefetch counts and refill thresholds.
messages_next :: proc(it: ^Messages, handler: Messages_Handler, data: rawptr = nil,
	expires := time.Second, timeout := DEFAULT_TIMEOUT, idle_heartbeat: time.Duration = 0,
	max_bytes: i64 = 0, priority: Pull_Priority = {}, stop_on_disconnect := false) -> nats.Error {
	if it == nil || handler == nil { return .Invalid_Argument }
	if it.closed { return .Invalid_State }
	if it.state == nil {
		err := messages_start(it, {max_bytes = max_bytes, priority = priority, stop_on_disconnect = stop_on_disconnect},
			expires, timeout, idle_heartbeat)
		if err != .None { return err }
	}
	p := it.state
	if p.handler != nil { return .Invalid_State }
	p.handler, p.data = handler, data
	messages_drive(p)
	return .None
}

// Stop immediately, discard buffered messages, and cancel a pending Next.
messages_stop :: proc(it: ^Messages) -> nats.Error {
	if it == nil { return .Invalid_Argument }
	if p := it.state; p != nil {
		// The caller can release or reuse the handle as soon as Stop returns,
		// even if an in-flight delivery defers freeing the internal state.
		messages_detach(p)
		p.discard = true
		messages_end(p, nats.Error.Cancelled, replace = true)
		messages_drive(p)
	}
	return .None
}

// Detach outstanding pulls and let Next read only messages already buffered.
// After the final message, Next reports Cancelled (or the earlier failure).
messages_drain :: proc(it: ^Messages) -> nats.Error {
	if it == nil { return .Invalid_Argument }
	if p := it.state; p != nil {
		messages_end(p, nats.Error.Cancelled)
		messages_drive(p)
	}
	return .None
}

@(private) Messages_Entry :: struct { msg: nats.Message, size: i64 }
@(private) Messages_State :: struct {
	it: ^Messages,
	c: ^nats.Connection,
	stream, consumer: string,
	route: Route,
	options: Messages_Options,
	allocator: mem.Allocator,
	expires, timeout, heartbeat: time.Duration,
	session: time.Tick,
	queue: []Messages_Entry,
	head, count: int,
	queued_bytes: i64,
	pull: Fetch_ID,
	pull_bytes: i64,
	waiting_retry: ^nbio.Operation,
	waiting_deadline: time.Tick,
	waiting_delay: time.Duration,
	cancelling, byte_rejected: bool,
	handler: Messages_Handler,
	data: rawptr,
	close_waiter, reconnect_waiter: nats.Connection_Waiter,
	waiting, busy, ended, discard, byte_blocked: bool,
	err: Error,
}

@(private)
messages_refill :: proc(p: ^Messages_State) -> nats.Error {
	// Wait for the current round to release its broker waiting slot, even
	// when the queue crosses a refill threshold mid-round (MaxWaiting can be 1).
	count, bytes := p.count, p.queued_bytes
	if p.pull != 0 || p.waiting_retry != nil || p.byte_blocked || count >= p.options.max_messages ||
		(count >= p.options.threshold_messages && (p.options.max_bytes == 0 || bytes >= p.options.threshold_bytes)) {
		return .None
	}
	available_bytes := p.options.max_bytes - bytes
	if p.options.max_bytes > 0 && available_bytes == 0 { return .None }
	batch := p.options.max_messages - count
	if p.route.length != 0 && !p.route.domain { batch = 1 }
	p.pull_bytes, p.byte_rejected = available_bytes, false
	deadline := time.tick_add(time.tick_now(), p.timeout)
	err: nats.Error
	p.pull, err = fetch_batch(p.c, p.stream, p.consumer, batch, deadline, on_messages_message, on_messages_done,
		p, false, p.expires, confirmed_end = true, max_bytes = available_bytes, route = p.route, idle_heartbeat = p.heartbeat,
		priority = p.options.priority, byte_rejected = &p.byte_rejected)
	return err
}

@(private)
on_messages_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Messages_State)(data)
	if p.ended { return }
	meta, ok := pull_metadata(msg.reply)
	if !ok || meta.stream != p.stream || meta.consumer != p.consumer {
		messages_end(p, Client_Error.Invalid_Response)
		messages_drive(p)
		return
	}
	nats.set_reply_stream_idle(c, nats.Subscription_ID(p.pull), true)
	if p.options.priority.pinned {
		pin, _ := pull_pin_header(msg)
		if pin != "" && pin != p.options.priority.id {
			delete(p.options.priority.id, p.allocator)
			p.options.priority.id = strings.clone(pin, p.allocator)
		}
	}
	size := pull_message_size(msg, p.options.priority.pinned) if p.options.max_bytes > 0 else 0
	index := (p.head + p.count) % len(p.queue)
	p.queue[index] = {{strings.clone(msg.subject, p.allocator), strings.clone(msg.reply, p.allocator),
		slice.clone(msg.data, p.allocator), strings.clone(msg.headers, p.allocator)}, size}
	p.queued_bytes += size
	p.count += 1
	messages_drive(p)
}

@(private)
on_messages_done :: proc(_: ^nats.Connection, result: Fetch_Result, data: rawptr) {
	p := (^Messages_State)(data)
	p.pull = 0
	err := result.error
	if !p.ended {
		status, is_status := err.(Status)
		if is_status && status.code == 409 && status.description == "Exceeded MaxWaiting" {
			messages_wait_for_slot(p, status)
			messages_drive(p)
			return
		}
		p.waiting_delay = 0
		p.byte_blocked = false
		switch {
		case err == nil:
			if p.byte_rejected {
				if p.pull_bytes == p.options.max_bytes && result.received == 0 {
					messages_end(p, Status{code = 409, description = "Message Size Exceeds MaxBytes"})
				} else { p.byte_blocked = p.count != 0 }
			}
		case err == Error(Client_Error.No_Heartbeat) || pull_leadership_changed(err): // Replace this round's unused credit.
		case err == Error(nats.Error.Disconnected) && !p.options.stop_on_disconnect:
		case:
			if is_status && status.code == 423 && p.options.priority.pinned && p.options.priority.id != "" {
				delete(p.options.priority.id, p.allocator)
				p.options.priority.id = ""
			} else { messages_end(p, err) }
		}
	}
	messages_drive(p)
}

@(private)
messages_wait_for_slot :: proc(p: ^Messages_State, status: Status) {
	// UNSUB is local cancellation, not confirmation that the broker removed
	// its waiting request. A newly started iterator can temporarily hit that slot.
	now := time.tick_now()
	if p.waiting_delay == 0 {
		p.waiting_deadline = time.tick_add(now, p.timeout)
		p.waiting_delay = 20 * time.Millisecond
	} else { p.waiting_delay = min(2 * p.waiting_delay, 250 * time.Millisecond) }
	remaining := time.tick_diff(now, p.waiting_deadline)
	if remaining <= 0 { messages_end(p, status); return }
	delay := min(remaining, p.waiting_delay)
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	p.waiting_retry = nbio.timeout_poly(delay, p, proc(_: ^nbio.Operation, p: ^Messages_State) {
		p.waiting_retry = nil
		// Core can still be finishing socket I/O after close has started.
		// Let the connection settle before reporting a broker waiting limit.
		_, active := nats.delivery_session(p.c)
		if active && time.tick_diff(time.tick_now(), p.waiting_deadline) <= 0 {
			messages_end(p, Status{code = 409, description = "Exceeded MaxWaiting"})
		}
		messages_drive(p)
	})
}

@(private)
messages_end :: proc(p: ^Messages_State, err: Error, replace := false) {
	if p.ended && !replace { return }
	if p.waiting_retry != nil {
		nbio.remove(p.waiting_retry)
		p.waiting_retry = nil
	}
	if status, ok := p.err.(Status); ok { delete(status.description, runtime.heap_allocator()) }
	p.ended, p.err = true, err
	if status, ok := err.(Status); ok {
		// A terminal callback can destroy the iterator allocator while still
		// borrowing this error. Keep the status independent of that allocator.
		status.description = strings.clone(status.description, runtime.heap_allocator())
		p.err = status
	}
}

@(private)
messages_drive :: proc(p: ^Messages_State) {
	if p.busy { return }
	p.busy = true
	for {
		session, active := nats.delivery_session(p.c)
		if !p.ended && p.options.stop_on_disconnect && (!active || session != p.session) {
			messages_end(p, nats.Error.Disconnected)
		}
		if p.ended && p.pull != 0 && !p.cancelling {
			p.cancelling = true
			_ = cancel_fetch(p.c, p.pull)
		}
		if p.count > 0 && (p.discard || p.handler != nil) {
			entry := p.queue[p.head]
			p.queue[p.head] = {}
			p.head = (p.head + 1) % len(p.queue)
			p.count -= 1
			p.queued_bytes -= entry.size
			p.byte_blocked = false
			if !p.discard {
				handler, data := p.handler, p.data
				p.handler, p.data = nil, nil
				handler(p.c, entry.msg, nil, data)
			}
			delete(entry.msg.subject, p.allocator)
			delete(entry.msg.reply, p.allocator)
			delete(entry.msg.data, p.allocator)
			delete(entry.msg.headers, p.allocator)
			continue
		}
		if p.ended {
			if p.pull == 0 && p.count == 0 && (p.handler != nil || p.discard) {
				messages_detach(p)
				c, handler, err, data := p.c, p.handler, p.err, p.data
				messages_free(p)
				if handler != nil { handler(c, {}, err, data) }
				if status, ok := err.(Status); ok { delete(status.description, runtime.heap_allocator()) }
				return
			}
		} else if active {
			if err := messages_refill(p); err != .None { messages_end(p, err); continue }
		} else if p.c.state == .Closed {
			messages_end(p, nats.Error.Disconnected)
			continue
		} else if !p.waiting {
			p.waiting = true
			p.reconnect_waiter = {data = p, handler = proc(_: ^nats.Connection, ready: bool, data: rawptr) {
				p := (^Messages_State)(data)
				p.waiting = false
				if !ready { messages_end(p, nats.Error.Disconnected) }
				messages_drive(p)
			}}
			nats.add_connection_waiter(p.c, &p.reconnect_waiter)
		}
		break
	}
	p.busy = false
}

@(private)
messages_detach :: proc(p: ^Messages_State) {
	if p.it == nil { return }
	p.it.state, p.it.closed = nil, true
	p.it = nil
}

@(private)
messages_free :: proc(p: ^Messages_State) {
	nats.remove_connection_waiter(p.c, &p.close_waiter)
	if p.waiting { nats.remove_connection_waiter(p.c, &p.reconnect_waiter) }
	delete(p.queue, p.allocator)
	delete(p.stream, p.allocator)
	delete(p.consumer, p.allocator)
	delete(p.options.priority.group, p.allocator)
	delete(p.options.priority.id, p.allocator)
	free(p, p.allocator)
}
