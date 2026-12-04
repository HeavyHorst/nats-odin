package jetstream

import "../nats"
import "core:mem"
import "core:time"

Messages_Handler :: #type proc(c: ^nats.Connection, msg: nats.Message, err: Error, data: rawptr)

// Demand-driven pull iterator. Initialize with a ready connection and keep
// the handle and names alive while in use. Do not copy an active iterator.
Messages :: struct {
	connection: ^nats.Connection,
	stream, consumer: string,
	route: Route,
	pending: Consume_ID,
}

// Deliver one borrowed message or an error. Only one Next may be pending;
// another may be started from the callback. Idle broker rounds are renewed,
// and a pull interrupted by transport loss resumes if Core reconnects. A
// terminal broker status is returned as an error, not retried. timeout is per
// pull round, not an overall deadline. No messages are prefetched between calls.
messages_next :: proc(it: ^Messages, handler: Messages_Handler, data: rawptr = nil,
	expires := time.Second, timeout := DEFAULT_TIMEOUT, idle_heartbeat: time.Duration = 0,
	max_bytes: i64 = 0, priority: Pull_Priority = {}, stop_on_disconnect := false) -> nats.Error {
	if it.pending != 0 { return .Invalid_State }
	if handler == nil { return .Invalid_Argument }
	Pending :: struct {
		it: ^Messages,
		handler: Messages_Handler,
		data: rawptr,
		allocator: mem.Allocator,
		delivered: bool,
	}
	p := new_clone(Pending{it, handler, data, context.allocator, false})
	id, err := consume(it.connection, it.stream, it.consumer, 1, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		p := (^Pending)(data)
		id := p.it.pending
		p.it.pending = 0
		p.delivered = true
		// Detach the old pull before the callback can request the next item.
		_ = consume_stop(c, id)
		p.handler(c, msg, nil, p.data)
	}, proc(c: ^nats.Connection, err: Error, data: rawptr) {
		p := (^Pending)(data)^
		free((^Pending)(data), p.allocator)
		if p.delivered { return }
		p.it.pending = 0
		p.handler(c, {}, err, p.data)
	}, p, expires, timeout, it.route, idle_heartbeat,
		{max_bytes = max_bytes, priority = priority, stop_on_disconnect = stop_on_disconnect})
	if err != .None { free(p); return err }
	it.pending = id
	return .None
}

// Cancel an outstanding Next, if any, without deleting the consumer.
messages_stop :: proc(it: ^Messages) -> nats.Error {
	if it.pending == 0 { return .None }
	return consume_stop(it.connection, it.pending)
}
