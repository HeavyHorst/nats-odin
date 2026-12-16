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
	stop_after: int, // Limit accepted deliveries (including buffered ones); zero is unlimited.
	report_missing_heartbeat: bool, // Standard Messages only: notify a waiting Next without stopping prefetch.
}

// Start prefetching even without a pending Next. The iterator owns copies of
// the names, priority strings and queued messages. A failed start is reusable.
messages_start :: proc(it: ^Messages, options: Messages_Options = {}, expires := time.Second,
	timeout := DEFAULT_TIMEOUT, idle_heartbeat: time.Duration = 0) -> nats.Error {
	return messages_start_prefetch(it, options, expires, timeout, idle_heartbeat)
}

@(private)
messages_start_prefetch :: proc(it: ^Messages, options: Messages_Options, expires, timeout, idle_heartbeat: time.Duration,
	ordered: ^Ordered_State = nil) -> nats.Error {
	if it == nil || it.connection == nil { return .Invalid_Argument }
	if it.state != nil || it.closed || it.connection.state != .Ready { return .Invalid_State }
	opts := options
	if opts.max_messages == 0 { opts.max_messages = 500 }
	if opts.max_messages < 0 || opts.max_messages > MAX_BATCH || opts.max_bytes < 0 || opts.stop_after < 0 ||
		opts.threshold_messages < 0 || opts.threshold_messages > opts.max_messages ||
		opts.threshold_bytes < 0 || opts.threshold_bytes > opts.max_bytes || expires <= 0 || timeout <= expires {
		return .Invalid_Argument
	}
	if ordered != nil && opts.report_missing_heartbeat { return .Invalid_Argument }
	if ordered != nil && ordered.stop_after != 0 {
		if opts.stop_after != 0 { return .Invalid_Argument }
		opts.stop_after = ordered.stop_after
	}
	if ordered != nil && opts.max_bytes > 0 && !supports_pull_bytes(nats.server_info(it.connection).version) {
		return .Unsupported_Server
	}
	if opts.threshold_messages == 0 { opts.threshold_messages = (opts.max_messages + 1) / 2 }
	if opts.threshold_bytes == 0 { opts.threshold_bytes = opts.max_bytes / 2 + opts.max_bytes % 2 }
	session, _ := nats.delivery_session(it.connection)
	p := new_clone(Messages_State{it = it, c = it.connection, stream = strings.clone(it.stream),
		consumer = strings.clone(it.consumer), route = it.route, options = opts, allocator = context.allocator,
		expires = expires, timeout = timeout, heartbeat = idle_heartbeat, session = session,
		queue = make([]Messages_Entry, opts.max_messages), stop_remaining = opts.stop_after})
	p.options.priority.group = strings.clone(opts.priority.group)
	p.options.priority.id = strings.clone(opts.priority.id)
	err := ordered_create(ordered) if ordered != nil else messages_refill(p)
	if err != .None { messages_free(p); return err }
	p.ordered = ordered
	if ordered != nil { ordered.iterator = p }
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
// A positive max_wait limits this Next only; Timeout leaves prefetch running.
// Zero waits indefinitely for a message or iterator termination.
messages_next :: proc(it: ^Messages, handler: Messages_Handler, data: rawptr = nil,
	expires := time.Second, timeout := DEFAULT_TIMEOUT, idle_heartbeat: time.Duration = 0,
	max_bytes: i64 = 0, priority: Pull_Priority = {}, stop_on_disconnect := false,
	max_wait: time.Duration = 0) -> nats.Error {
	if it == nil || handler == nil || max_wait < 0 { return .Invalid_Argument }
	if it.closed { return .Invalid_State }
	if it.state == nil {
		err := messages_start(it, {max_bytes = max_bytes, priority = priority, stop_on_disconnect = stop_on_disconnect},
			expires, timeout, idle_heartbeat)
		if err != .None { return err }
	}
	p := it.state
	if p.handler != nil { return .Invalid_State }
	p.handler, p.data = handler, data
	if max_wait > 0 && p.count == 0 {
		p.next_deadline = time.tick_add(time.tick_now(), max_wait)
		messages_schedule_next_timeout(p, max_wait)
	}
	messages_drive(p)
	return .None
}

@(private)
messages_schedule_next_timeout :: proc(p: ^Messages_State, delay: time.Duration) {
	// nbio may add the delay to an absolute clock. Schedule long waits in
	// slices and keep next_deadline as the source of truth.
	delay := min(delay, 24 * time.Hour)
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	p.next_timer = nbio.timeout_poly(delay, p, proc(_: ^nbio.Operation, p: ^Messages_State) {
		p.next_timer = nil
		if remaining := time.tick_diff(time.tick_now(), p.next_deadline); remaining > 0 {
			messages_schedule_next_timeout(p, remaining)
			return
		}
		messages_complete_next(p, nats.Error.Timeout)
	})
}

@(private)
messages_complete_next :: proc(p: ^Messages_State, err: Error) {
	messages_cancel_next_timeout(p)
	p.missing_heartbeat = false // A deferred notice belongs to this Next, not its replacement.
	handler, data := p.handler, p.data
	p.handler, p.data = nil, nil
	handler(p.c, {}, err, data)
}

@(private)
messages_cancel_next_timeout :: proc(p: ^Messages_State) {
	if p.next_timer == nil { return }
	nbio.remove(p.next_timer)
	p.next_timer = nil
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
	ordered: ^Ordered_State,
	allocator: mem.Allocator,
	expires, timeout, heartbeat: time.Duration,
	session: time.Tick,
	queue: []Messages_Entry,
	head, count: int,
	stop_remaining: int,
	queued_bytes: i64,
	pull: Fetch_ID,
	pull_bytes: i64,
	recovery: Pull_Recovery,
	waiting_retry: ^nbio.Operation,
	waiting_deadline: time.Tick,
	waiting_delay: time.Duration,
	cancelling, byte_rejected: bool,
	handler: Messages_Handler,
	data: rawptr,
	next_timer: ^nbio.Operation,
	next_deadline: time.Tick,
	close_waiter, reconnect_waiter: nats.Connection_Waiter,
	waiting, busy, ended, discard, byte_blocked: bool,
	missing_heartbeat: bool,
	err: Error, // Terminal if ended; otherwise an ordered reset waiting for the queue to empty.
}

@(private)
messages_consumer :: proc(p: ^Messages_State) -> string {
	return string(p.ordered.name[:]) if p.ordered != nil else p.consumer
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
	if p.ordered != nil {
		if p.ordered.phase != .Starting || p.err != nil { return .None }
	}
	if p.options.stop_after > 0 { batch = min(batch, p.stop_remaining) }
	if p.route.length != 0 && !p.route.domain { batch = 1 }
	p.pull_bytes, p.byte_rejected = available_bytes, false
	deadline := time.tick_add(time.tick_now(), p.timeout)
	err: nats.Error
	// An ordered refill can run inline on Next, with an allocator unrelated to Core's transport.
	context.allocator = runtime.heap_allocator() if p.ordered != nil else context.allocator
	p.pull, err = fetch_batch(p.c, p.stream, messages_consumer(p), batch, deadline, on_messages_message, on_messages_done,
		p, false, p.expires, confirmed_end = true, max_bytes = available_bytes, route = p.route, idle_heartbeat = p.heartbeat,
		priority = p.options.priority, byte_rejected = &p.byte_rejected)
	return err
}

@(private)
on_messages_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Messages_State)(data)
	if p.ended { return }
	meta, ok := pull_metadata(msg.reply)
	ordered := p.ordered
	if !ok || meta.stream != p.stream || meta.consumer != messages_consumer(p) || ordered != nil && meta.deliveries != 1 {
		messages_end(p, Client_Error.Invalid_Response)
		messages_drive(p)
		return
	}
	if ordered != nil {
		if meta.sequence != ordered.sequence + 1 || meta.revision <= ordered.revision {
			messages_set_error(p, Client_Error.Invalid_Response)
			_ = cancel_fetch(c, p.pull)
			return
		}
		// Recovery is deferred until the queue is handed to Next, so this
		// high-water mark never advances the restart past an unread message.
		ordered.sequence, ordered.revision = meta.sequence, meta.revision
		if ordered.start != .Last_Per_Subject { ordered.start = .By_Start_Sequence }
		ordered.recovering, ordered.reset_attempts = false, 0
	}
	p.recovery = {}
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
	if p.options.stop_after > 0 {
		p.stop_remaining -= 1
		if p.stop_remaining == 0 { messages_end(p, nats.Error.Cancelled) }
	}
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
		retry, delay := false, time.Duration(0)
		if p.ordered == nil { retry, delay = pull_replacement(&p.recovery, err, p.timeout, p.heartbeat) }
		switch {
		case err == nil:
			if p.ordered != nil { p.ordered.recovering = false }
			if p.byte_rejected {
				if p.pull_bytes == p.options.max_bytes && result.received == 0 {
					messages_end(p, Status{code = 409, description = "Message Size Exceeds MaxBytes"})
				} else { p.byte_blocked = p.count != 0 }
			}
		case p.ordered != nil && p.err != nil: // A delivery gap cancelled this round; keep its cause.
		case p.ordered != nil && (ordered_recoverable_pull(err) || err == Error(Client_Error.No_Heartbeat)):
			messages_set_error(p, err)
		case retry:
			if err == Error(Client_Error.No_Heartbeat) {
				p.missing_heartbeat = p.options.report_missing_heartbeat && p.handler != nil && p.count == 0
			}
			if delay > 0 {
				p.waiting_retry = nbio.timeout_poly(delay, p, proc(_: ^nbio.Operation, p: ^Messages_State) {
					p.waiting_retry = nil
					messages_drive(p)
				})
			}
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
	p.ended = true
	messages_set_error(p, err)
}

@(private)
messages_set_error :: proc(p: ^Messages_State, err: Error) {
	messages_free_error(p.err)
	p.err = err
	// RPC responses and status frames borrow their descriptions. A terminal
	// callback can also destroy the allocator the iterator was started with.
	#partial switch e in err {
	case Status:
		p.err = Status{e.code, strings.clone(e.description, runtime.heap_allocator())}
	case API_Error:
		p.err = API_Error{e.code, e.err_code, strings.clone(e.description, runtime.heap_allocator())}
	case:
	}
}

@(private)
messages_free_error :: proc(err: Error) {
	#partial switch e in err {
	case Status: delete(e.description, runtime.heap_allocator())
	case API_Error: delete(e.description, runtime.heap_allocator())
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
		if p.missing_heartbeat {
			p.missing_heartbeat = false
			if !p.ended && p.handler != nil && p.count == 0 {
				err := Error(Client_Error.No_Heartbeat)
				if p.next_timer != nil && time.tick_diff(time.tick_now(), p.next_deadline) <= 0 { err = nats.Error.Timeout }
				messages_complete_next(p, err)
				continue
			}
		}
		if p.ended && p.pull != 0 && !p.cancelling {
			p.cancelling = true
			_ = cancel_fetch(p.c, p.pull)
		}
		if ordered := p.ordered; p.ended && ordered != nil && p.pull == 0 {
			if ordered.create != 0 { _ = nats.cancel_request(p.c, ordered.create) }
			if ordered.create == 0 {
				if ordered.retry != nil {
					nats.remove_connection_waiter(p.c, &ordered.waiter)
					nbio.remove(ordered.retry)
				}
				ordered_delete(ordered)
				ordered_free(ordered)
				p.ordered = nil
			}
		}
		if p.count > 0 && (p.discard || p.handler != nil) {
			// A receive completion can run before a due timer. Keep the
			// entry for the next call rather than delivering past the deadline.
			if !p.discard && p.next_timer != nil && time.tick_diff(time.tick_now(), p.next_deadline) <= 0 {
				messages_complete_next(p, nats.Error.Timeout)
				continue
			}
			entry := p.queue[p.head]
			p.queue[p.head] = {}
			p.head = (p.head + 1) % len(p.queue)
			p.count -= 1
			p.queued_bytes -= entry.size
			p.byte_blocked = false
			if !p.discard {
				messages_cancel_next_timeout(p)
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
			if p.pull == 0 && p.ordered == nil && p.count == 0 && (p.handler != nil || p.discard) {
				messages_detach(p)
				c, handler, err, data := p.c, p.handler, p.err, p.data
				messages_free(p)
				if handler != nil { handler(c, {}, err, data) }
				messages_free_error(err)
				return
			}
		} else if p.ordered != nil {
			ordered := p.ordered
			if ordered.phase == .Starting && p.pull == 0 {
				if (!active || session != p.session) && p.err == nil { messages_set_error(p, nats.Error.Disconnected) }
				if p.err != nil {
					if p.waiting_retry != nil { nbio.remove(p.waiting_retry); p.waiting_retry = nil }
					p.waiting_delay = 0
					// Last_Per_Subject can clean up now: it won't replace the
					// consumer, and the terminal path keeps the queue readable.
					if p.count == 0 || ordered.start == .Last_Per_Subject {
						err := p.err
						p.err = nil
						ordered_recover(ordered, err)
						messages_free_error(err)
						if p.ended { continue }
					}
				} else if active {
					if err := messages_refill(p); err != .None || p.ended {
						if !p.ended {
							if err == .Disconnected || !ordered_delivery_active(ordered) {
								messages_set_error(p, nats.Error.Disconnected)
							} else { messages_end(p, err) }
						}
						continue
					}
				}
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
	messages_cancel_next_timeout(p)
	nats.remove_connection_waiter(p.c, &p.close_waiter)
	if p.waiting { nats.remove_connection_waiter(p.c, &p.reconnect_waiter) }
	delete(p.queue, p.allocator)
	delete(p.stream, p.allocator)
	delete(p.consumer, p.allocator)
	delete(p.options.priority.group, p.allocator)
	delete(p.options.priority.id, p.allocator)
	free(p, p.allocator)
}
