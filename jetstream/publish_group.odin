package jetstream

import "../nats"
import "core:mem"

Publish_Group_Done :: #type proc(c: ^nats.Connection, data: rawptr)

// Caller-owned. Keep it at a stable address from the first submission until
// no sends or callbacks remain, and use it only on the connection's event loop.
Publish_Group :: struct {
	connection: ^nats.Connection,
	limit, pending, notifying: int,
	first: ^Group_Publish,
	sealed, cleaning: bool,
	on_done: Publish_Group_Done,
	done_data: rawptr,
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
	id, err := publish(group.connection, subject, payload, proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^Group_Publish)(data)^
		g := p.group
		if p.prev == nil { g.first = p.next } else { p.prev.next = p.next }
		if p.next != nil { p.next.prev = p.prev }
		free(data, p.allocator)
		g.pending -= 1
		g.notifying += 1
		if g.cleaning { p.handler(c, {}, Client_Error.Publisher_Closed, p.data) }
		else { p.handler(c, ack, err, p.data) }
		g.notifying -= 1
		publish_group_maybe_done(g)
	}, p, timeout, headers, msg_id, expected_stream, conditions, retry)
	if err != .None {
		free(p, p.allocator)
		group.pending -= 1
		publish_group_maybe_done(group)
	} else {
		p.id, p.next = id, group.first
		if p.next != nil { p.next.prev = p }
		group.first = p
	}
	return id, err
}

// Stop waiting for every outstanding publish in this group. Result callbacks
// run inline with Publisher_Closed; messages already sent may still be stored.
// The group is reusable after cleanup unless explicitly sealed with finish.
// The connection's shared request inbox and other requests are not affected.
publish_group_cleanup :: proc(group: ^Publish_Group) -> nats.Error {
	if group.connection == nil { return .Invalid_State }
	if group.cleaning { return .None }
	group.cleaning = true
	for group.first != nil {
		// The result callback unlinks the entry and can cancel other entries.
		err := nats.cancel_request(group.connection, group.first.id)
		assert(err == .None)
	}
	group.cleaning = false
	publish_group_maybe_done(group)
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
	publish_group_maybe_done(group)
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
	publish_group_maybe_done(group)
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
publish_group_maybe_done :: proc(group: ^Publish_Group) {
	if group.on_done != nil && group.pending == 0 && group.notifying == 0 && !group.cleaning {
		on_done, data := group.on_done, group.done_data
		group.on_done, group.done_data = nil, nil
		// The callback can register another notification or release the group.
		on_done(group.connection, data)
	}
}
