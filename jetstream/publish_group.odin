package jetstream

import "../nats"
import "core:mem"
import "core:nbio"
import "core:time"

Publish_Group_Done :: #type proc(c: ^nats.Connection, data: rawptr)
Publish_Group_Writable :: #type proc(c: ^nats.Connection, err: nats.Error, data: rawptr)

// Caller-owned. Keep it at a stable address until no sends or notifications
// remain, and use it only on the connection's event loop.
Publish_Group :: struct {
	connection: ^nats.Connection,
	limit, pending, notifying, submitting: int,
	first: ^Group_Publish,
	sealed, cleaning: bool,
	on_done: Publish_Group_Done,
	done_data: rawptr,
	writable: Group_Writable_Wait,
}

publish_group_open :: proc(c: ^nats.Connection, max_pending: int) -> (Publish_Group, nats.Error) {
	if c == nil || max_pending <= 0 { return {}, .Invalid_Argument }
	return {connection = c, limit = max_pending}, .None
}

publish_group_pending :: proc(group: ^Publish_Group) -> int { return group.pending }

// Submit one confirmed publish. A full group returns .Backpressure without
// sending; a slot is released before its result callback. Use cancel_request
// with the returned ID to stop waiting for one ACK, not to undo the publish.
publish_group_send :: proc(group: ^Publish_Group, subject: string, payload: []byte, handler: Publish_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, headers: []nats.Header = nil, msg_id := "", expected_stream := "",
	conditions: Publish_Conditions = {}, retry := DEFAULT_PUBLISH_RETRY) -> (nats.Request_ID, nats.Error) {
	if group.connection == nil || group.sealed || group.cleaning { return 0, .Invalid_State }
	if handler == nil { return 0, .Invalid_Argument }
	if group.pending == group.limit { return 0, .Backpressure }
	p := new_clone(Group_Publish{group = group, handler = handler, data = data, allocator = context.allocator})
	// A synchronous transport failure can run other result callbacks here.
	// Keep the group alive until this submission's outcome is known.
	group.pending += 1
	group.submitting += 1
	id, err := publish(group.connection, subject, payload, proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^Group_Publish)(data)^
		g := p.group
		if p.prev == nil { g.first = p.next } else { p.prev.next = p.next }
		if p.next != nil { p.next.prev = p.prev }
		free(data, p.allocator)
		g.pending -= 1
		// Remember session loss before a result callback can call finish or cleanup.
		if g.writable.handler != nil && !publish_group_same_session(g) {
			publish_group_end_wait(g, .Disconnected)
		}
		g.notifying += 1
		if g.cleaning { p.handler(c, {}, Client_Error.Publisher_Closed, p.data) }
		else { p.handler(c, ack, err, p.data) }
		g.notifying -= 1
		publish_group_drive(g)
	}, p, timeout, headers, msg_id, expected_stream, conditions, retry)
	if err != .None {
		free(p, p.allocator)
		group.pending -= 1
	} else {
		p.id, p.next = id, group.first
		if p.next != nil { p.next.prev = p }
		group.first = p
	}
	group.submitting -= 1
	publish_group_drive(group)
	return id, err
}

// Stop waiting for every outstanding publish in this group. Result callbacks
// run inline with Publisher_Closed; messages already sent may still be stored.
// Cancel any pending writable notification with .Cancelled.
// The group is reusable after cleanup unless explicitly sealed with finish.
// The connection's shared request inbox and other requests are not affected.
publish_group_cleanup :: proc(group: ^Publish_Group) -> nats.Error {
	if group.connection == nil { return .Invalid_State }
	if group.cleaning { return .None }
	group.cleaning = true
	publish_group_end_wait(group, .Cancelled)
	for group.first != nil {
		// The result callback unlinks the entry and can cancel other entries.
		err := nats.cancel_request(group.connection, group.first.id)
		assert(err == .None)
	}
	group.cleaning = false
	publish_group_drive(group)
	return .None
}

// Notify once when the group has room for another publish, or with .Timeout,
// .Cancelled (finish or cleanup), or .Disconnected (delivery session ended).
// .None is advisory: other connection limits may still reject a send. No slot
// is reserved and no message bytes are retained. Result callbacks can refill
// the group before this notification. The callback may run inline.
// A second pending waiter, an unopened, sealed or cleaning group, or an
// inactive delivery session returns .Invalid_State without calling the handler.
publish_group_when_writable :: proc(group: ^Publish_Group, handler: Publish_Group_Writable,
	data: rawptr = nil, stall_wait := 200 * time.Millisecond) -> nats.Error {
	if handler == nil || stall_wait <= 0 { return .Invalid_Argument }
	if group.connection == nil || group.sealed || group.cleaning || group.writable.handler != nil { return .Invalid_State }
	session, active := nats.delivery_session(group.connection)
	if !active { return .Invalid_State }
	group.writable = {handler = handler, data = data, session = session}
	if group.pending == group.limit || group.notifying != 0 || group.submitting != 0 {
		group.writable.deadline = time.tick_add(time.tick_now(), stall_wait)
		publish_group_arm_wait(group, stall_wait)
	}
	publish_group_drive(group)
	return .None
}

// Notify once when no publishes are pending, all result callbacks have
// returned, and no cleanup is in progress. The callback can run inline and
// does not seal the group. A nil callback returns .Invalid_Argument; an
// unopened or sealed group or a second pending waiter returns .Invalid_State.
publish_group_when_idle :: proc(group: ^Publish_Group, on_idle: Publish_Group_Done, data: rawptr = nil) -> nats.Error {
	if on_idle == nil { return .Invalid_Argument }
	if group.connection == nil || group.sealed || group.on_done != nil { return .Invalid_State }
	group.on_done, group.done_data = on_idle, data
	publish_group_drive(group)
	return .None
}

// Seal the group. The callback runs once after all accepted publishes have
// reported their results, including failures. It runs inline if already idle.
// If an idle waiter is pending, return .Invalid_State without sealing or
// replacing it. The idle callback may call finish after its waiter is removed.
publish_group_finish :: proc(group: ^Publish_Group, on_done: Publish_Group_Done, data: rawptr = nil) -> nats.Error {
	if on_done == nil { return .Invalid_Argument }
	if group.connection == nil || group.sealed || group.on_done != nil { return .Invalid_State }
	group.sealed = true
	group.on_done, group.done_data = on_done, data
	publish_group_end_wait(group, .Cancelled)
	publish_group_drive(group)
	return .None
}

@(private)
Group_Publish :: struct {
	group: ^Publish_Group,
	prev, next: ^Group_Publish,
	id: nats.Request_ID,
	handler: Publish_Handler,
	data: rawptr,
	allocator: mem.Allocator,
}

@(private)
Group_Writable_Wait :: struct {
	handler: Publish_Group_Writable,
	data: rawptr,
	session, deadline: time.Tick,
	timer: ^nbio.Operation,
	err: nats.Error,
}

@(private)
publish_group_same_session :: proc(group: ^Publish_Group) -> bool {
	session, active := nats.delivery_session(group.connection)
	return active && session == group.writable.session
}

@(private)
publish_group_end_wait :: proc(group: ^Publish_Group, err: nats.Error) {
	w := &group.writable
	if w.handler != nil && w.err == .None {
		// The disconnect lifecycle callback runs before Core fails pending requests.
		w.err = .Disconnected if !publish_group_same_session(group) else err
	}
}

@(private)
publish_group_arm_wait :: proc(group: ^Publish_Group, remaining: time.Duration) {
	// nbio may base its timer on cached wall time, not the monotonic deadline.
	delay := min(remaining, 24 * time.Hour)
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	group.writable.timer = nbio.timeout_poly(delay, group, proc(_: ^nbio.Operation, g: ^Publish_Group) {
		g.writable.timer = nil
		if remaining := time.tick_diff(time.tick_now(), g.writable.deadline); remaining > 0 {
			publish_group_arm_wait(g, remaining)
			return
		}
		publish_group_drive(g)
	})
}

@(private)
publish_group_drive :: proc(group: ^Publish_Group) {
	if group.notifying != 0 || group.cleaning || group.submitting != 0 { return }
	for group.writable.handler != nil {
		w := group.writable
		if w.err == .None {
			if !publish_group_same_session(group) { w.err = .Disconnected }
			else if w.deadline != {} && time.tick_diff(time.tick_now(), w.deadline) <= 0 { w.err = .Timeout }
			else if group.pending == group.limit { break }
		}
		if w.timer != nil { nbio.remove(w.timer) }
		group.writable = {}
		group.notifying += 1
		w.handler(group.connection, w.err, w.data)
		group.notifying -= 1
	}
	if group.on_done != nil && group.pending == 0 {
		on_done, data := group.on_done, group.done_data
		group.on_done, group.done_data = nil, nil
		// The callback can register another notification or release the group.
		on_done(group.connection, data)
	}
}
