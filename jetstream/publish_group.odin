package jetstream

import "../nats"
import "core:mem"

Publish_Group_Done :: #type proc(c: ^nats.Connection, data: rawptr)

// Caller-owned. Keep it at a stable address from the first submission until
// the completion callback, and use it only on the connection's event loop.
Publish_Group :: struct {
	connection: ^nats.Connection,
	limit, pending, notifying: int,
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
	conditions: Publish_Conditions = {}) -> (nats.Request_ID, nats.Error) {
	if group.connection == nil || group.on_done != nil { return 0, .Invalid_State }
	if handler == nil { return 0, .Invalid_Argument }
	if group.pending == group.limit { return 0, .Backpressure }
	p := new_clone(Group_Publish{group, handler, data, context.allocator})
	// A synchronous transport failure can run other result callbacks here.
	// Keep the group alive until this submission's outcome is known.
	group.pending += 1
	id, err := publish(group.connection, subject, payload, proc(c: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^Group_Publish)(data)^
		free(data, p.allocator)
		g := p.group
		g.pending -= 1
		g.notifying += 1
		p.handler(c, ack, err, p.data)
		g.notifying -= 1
		publish_group_maybe_done(g)
	}, p, timeout, headers, msg_id, expected_stream, conditions)
	if err != .None {
		free(p)
		group.pending -= 1
		publish_group_maybe_done(group)
	}
	return id, err
}

// Seal the group. The callback runs once after all accepted publishes have
// reported their results, including failures. It runs inline if already idle.
publish_group_finish :: proc(group: ^Publish_Group, on_done: Publish_Group_Done, data: rawptr = nil) -> nats.Error {
	if on_done == nil { return .Invalid_Argument }
	if group.connection == nil || group.on_done != nil { return .Invalid_State }
	group.on_done, group.done_data = on_done, data
	publish_group_maybe_done(group)
	return .None
}

@(private)
Group_Publish :: struct {
	group: ^Publish_Group,
	handler: Publish_Handler,
	data: rawptr,
	allocator: mem.Allocator,
}

@(private)
publish_group_maybe_done :: proc(group: ^Publish_Group) {
	if group.on_done != nil && group.pending == 0 && group.notifying == 0 {
		group.on_done(group.connection, group.done_data)
	}
}
