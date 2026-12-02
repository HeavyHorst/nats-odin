package nats

import "core:crypto"
import "core:encoding/hex"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:strings"
import "core:time"

Request_ID :: distinct u64
Request_Handler :: #type proc(c: ^Connection, message: Message, err: Error, user_data: rawptr)

@(private) MAX_REQUESTS :: 1024
@(private) Pending_Request :: struct {
	connection: ^Connection,
	id: Request_ID,
	handler: Request_Handler,
	user_data: rawptr,
	timer: ^nbio.Operation,
	deadline: time.Tick,
	allocator: mem.Allocator,
}

// Wait for one reply, up to timeout. The callback borrows the reply for its duration.
// The allocator used to initialize the shared inbox must remain valid through .Closed.
request :: proc(c: ^Connection, subject: string, data: []byte, handler: Request_Handler, user_data: rawptr = nil, timeout := 5 * time.Second, headers: []Header = nil) -> (Request_ID, Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return request_until(c, subject, data, time.tick_add(time.tick_now(), timeout), handler, user_data, headers)
}

// An expired deadline returns .Timeout without sending anything or running the callback.
// The allocator used to initialize the shared inbox must remain valid through .Closed.
request_until :: proc(c: ^Connection, subject: string, data: []byte, deadline: time.Tick, handler: Request_Handler, user_data: rawptr = nil, headers: []Header = nil) -> (Request_ID, Error) {
	if c.state != .Ready || c.drain_phase != .None { return 0, .Invalid_State }
	if handler == nil || !valid_subject(subject, false) { return 0, .Invalid_Argument }
	if len(data) > c.max_payload { return 0, .Payload_Too_Large }
	if time.tick_diff(time.tick_now(), deadline) <= 0 { return 0, .Timeout }
	if len(c.requests) >= MAX_REQUESTS || c.request_id == max(Request_ID) { return 0, .Backpressure }
	if c.inbox == "" {
		random: [16]byte
		crypto.rand_bytes(random[:])
		encoded := hex.encode(random[:])
		defer delete(encoded)
		prefix := c.options.inbox_prefix if c.options.inbox_prefix != "" else "_INBOX"
		inbox := fmt.aprintf("%s.%s.", prefix, string(encoded))
		wildcard := fmt.aprintf("%s*", inbox)
		defer delete(wildcard)
		if _, err := subscribe(c, wildcard, on_request_reply); err != .None {
			delete(inbox)
			return 0, err
		}
		c.inbox, c.inbox_allocator = inbox, context.allocator
		c.requests = make(map[Request_ID]^Pending_Request)
	}
	remaining := time.tick_diff(time.tick_now(), deadline)
	if remaining <= 0 { return 0, .Timeout }
	id := c.request_id + 1
	buf: [192]byte
	reply := fmt.bprintf(buf[:], "%s%d", c.inbox, id)
	if err := publish(c, subject, data, reply, headers); err != .None { return 0, err }
	c.request_id = id
	pending := new_clone(Pending_Request{connection = c, id = id, handler = handler, user_data = user_data,
		deadline = deadline, allocator = context.allocator})
	c.requests[id] = pending
	pending.timer = nbio.timeout_poly(timer_delay(max(time.Nanosecond, time.tick_diff(time.tick_now(), deadline))), pending, on_request_timeout)
	return id, .None
}

// Cancellation only stops waiting locally; the responder may already be working.
cancel_request :: proc(c: ^Connection, id: Request_ID) -> Error {
	pending, found := c.requests[id]
	if !found { return .Invalid_Argument }
	complete_request(pending, {}, .Cancelled)
	return .None
}

@(private)
on_request_reply :: proc(c: ^Connection, msg: Message, _: rawptr) {
	if !strings.has_prefix(msg.subject, c.inbox) { return }
	value, ok := decimal(msg.subject[len(c.inbox):])
	if !ok { return }
	pending, found := c.requests[Request_ID(value)]
	if !found { return } // Late or duplicate reply.
	if time.tick_diff(time.tick_now(), pending.deadline) <= 0 {
		complete_request(pending, {}, .Timeout)
		return
	}
	if len(msg.data) == 0 && (strings.has_prefix(msg.headers, "NATS/1.0 503 ") || strings.has_prefix(msg.headers, "NATS/1.0 503\r\n")) {
		complete_request(pending, {}, .No_Responders)
		return
	}
	complete_request(pending, msg, .None)
}

@(private)
on_request_timeout :: proc(_: ^nbio.Operation, pending: ^Pending_Request) {
	pending.timer = nil
	if remaining := time.tick_diff(time.tick_now(), pending.deadline); remaining > 0 {
		pending.timer = nbio.timeout_poly(timer_delay(remaining), pending, on_request_timeout)
		return
	}
	complete_request(pending, {}, .Timeout)
}

@(private)
complete_request :: proc(pending: ^Pending_Request, msg: Message, err: Error) {
	c := pending.connection
	delete_key(&c.requests, pending.id)
	if pending.timer != nil { nbio.remove(pending.timer) }
	handler, user_data := pending.handler, pending.user_data
	free(pending, pending.allocator)
	handler(c, msg, err, user_data)
}

@(private)
fail_requests :: proc(c: ^Connection) {
	for len(c.requests) > 0 {
		for _, pending in c.requests {
			complete_request(pending, {}, .Disconnected)
			break // Callback may also cancel other requests.
		}
	}
}
