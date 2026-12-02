package jetstream

import "../nats"
import "core:fmt"
import "core:mem"
import "core:strconv"
import "core:strings"
import "core:time"

MAX_BATCH :: 1024
Fetch_ID :: distinct nats.Subscription_ID
Fetch_End :: enum { Filled, Exhausted, Failed }
Fetch_Result :: struct { received: int, end: Fetch_End, error: Error }
Fetch_Handler :: #type proc(c: ^nats.Connection, msg: nats.Message, data: rawptr)
Fetch_Done :: #type proc(c: ^nats.Connection, result: Fetch_Result, data: rawptr)

@(private) Pull :: struct {
	sid: nats.Subscription_ID,
	batch: int,
	no_wait, confirmed_end: bool,
	on_message: Fetch_Handler,
	on_done: Fetch_Done,
	data: rawptr,
	allocator: mem.Allocator,
	result: Fetch_Result,
}

// Each callback borrows the message. Every accepted pull completes exactly
// once, even if a message callback cancels the pull or closes the connection.
fetch :: proc(c: ^nats.Connection, stream, consumer: string, batch: int,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Fetch_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return fetch_until(c, stream, consumer, batch, time.tick_add(time.tick_now(), timeout), on_message, on_done, data, route = route)
}

fetch_no_wait :: proc(c: ^nats.Connection, stream, consumer: string, batch: int,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Fetch_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return fetch_until(c, stream, consumer, batch, time.tick_add(time.tick_now(), timeout), on_message, on_done, data, no_wait = true, route = route)
}

fetch_until :: proc(c: ^nats.Connection, stream, consumer: string, batch: int, deadline: time.Tick,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil, no_wait := false, route: Route = {}) -> (Fetch_ID, nats.Error) {
	return fetch_batch(c, stream, consumer, batch, deadline, on_message, on_done, data, no_wait, route = route)
}

@(private)
fetch_batch :: proc(c: ^nats.Connection, stream, consumer: string, batch: int, deadline: time.Tick,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr, no_wait: bool, broker_expiry: time.Duration = 0,
	confirmed_end := false, route: Route = {}) -> (Fetch_ID, nats.Error) {
	if !valid_name(stream) || !valid_name(consumer) || batch <= 0 || batch > MAX_BATCH || on_message == nil || on_done == nil { return 0, .Invalid_Argument }
	remaining := time.tick_diff(time.tick_now(), deadline)
	if remaining <= 0 { return 0, .Timeout }
	expiry := remaining if broker_expiry == 0 else broker_expiry
	subject := api_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.MSG.NEXT.%s.%s", stream, consumer)
	payload_buf: [80]byte
	payload := fmt.bprintf(payload_buf[:], `%s%d,"no_wait":true%s`, `{"batch":`, batch, "}") if no_wait else
		fmt.bprintf(payload_buf[:], `%s%d,"expires":%d%s`, `{"batch":`, batch, i64(expiry), "}")
	p := new_clone(Pull{batch = batch, no_wait = no_wait, confirmed_end = confirmed_end,
		on_message = on_message, on_done = on_done, data = data, allocator = context.allocator})
	sid, err := nats.request_replies_until(c, subject, transmute([]byte)payload, deadline, on_pull_message, on_pull_done, p)
	if err != .None { free(p); return 0, err }
	p.sid = sid
	return Fetch_ID(sid), .None
}

next :: proc(c: ^nats.Connection, stream, consumer: string, on_message: Fetch_Handler, on_done: Fetch_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Fetch_ID, nats.Error) {
	return fetch(c, stream, consumer, 1, on_message, on_done, data, timeout, route = route)
}

next_no_wait :: proc(c: ^nats.Connection, stream, consumer: string, on_message: Fetch_Handler, on_done: Fetch_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Fetch_ID, nats.Error) {
	return fetch_no_wait(c, stream, consumer, 1, on_message, on_done, data, timeout, route = route)
}

cancel_fetch :: proc(c: ^nats.Connection, id: Fetch_ID) -> nats.Error {
	return nats.end_reply_stream(c, nats.Subscription_ID(id), .Cancelled)
}

@(private)
on_pull_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Pull)(data)
	if status, found := wire_status(msg); msg.reply == "" && found {
		switch {
		case status.code == 100: return // Informational frame, not a delivery.
		case p.no_wait && status.code == 404 && status.description == "No Messages":
			p.result.end = .Exhausted
		case status.code == 408 && status.description == "Request Timeout":
			// Older brokers end a partial No-Wait batch with 408 and its unfilled count.
			pending, _ := nats.header_value(msg, "Nats-Pending-Messages")
			buf: [20]byte
			legacy_end := p.result.received > 0 && pending == fmt.bprintf(buf[:], "%d", p.batch - p.result.received)
			if p.no_wait && (!p.confirmed_end || legacy_end) || p.confirmed_end && !p.no_wait { p.result.end = .Exhausted }
			else { p.result.error = nats.Error.Timeout }
		case status.code == 503: p.result.error = nats.Error.No_Responders
		case: p.result.error = status
		}
		_ = nats.end_reply_stream(c, p.sid, .None)
		return
	}
	if !p.confirmed_end && !valid_ack(msg.reply) {
		p.result.error = Client_Error.Invalid_Response
		_ = nats.end_reply_stream(c, p.sid, .None)
		return
	}
	p.result.received += 1
	p.on_message(c, msg, p.data)
	if p.result.received == p.batch { _ = nats.end_reply_stream(c, p.sid, .None) }
}

@(private)
on_pull_done :: proc(c: ^nats.Connection, err: nats.Error, data: rawptr) {
	p := (^Pull)(data)^
	free((^Pull)(data), p.allocator)
	if err != .None { p.result.error = err }
	if p.result.error != nil { p.result.end = .Failed }
	p.on_done(c, p.result, p.data)
}

@(private)
valid_ack :: proc(subject: string) -> bool {
	_, ok := pull_metadata(subject)
	return ok
}

@(private) Pull_Metadata :: struct {
	stream, consumer: string,
	deliveries, revision, sequence, timestamp, pending: u64,
}

@(private)
pull_metadata :: proc(subject: string) -> (meta: Pull_Metadata, ok: bool) {
	prefix :: "$JS.ACK."
	if !strings.has_prefix(subject, prefix) || strings.has_suffix(subject, ".") { return }
	rest := subject[len(prefix):]
	tokens: [10]string
	n := 0
	for token in strings.split_by_byte_iterator(&rest, '.') {
		if n == len(tokens) { return }
		tokens[n] = token
		n += 1
	}
	if n != 7 && n != 9 && n != 10 { return }
	start := 2 if n == 7 else 4
	for token, i in tokens[:n] {
		if !(valid_domain_token(token) if start == 4 && i == 0 else valid_name(token)) { return }
	}
	values: [5]u64
	for token, i in tokens[start:start+5] {
		for b in transmute([]byte)token { if b < '0' || b > '9' { return } }
		value, parsed := strconv.parse_u64(token, 10)
		if !parsed { return }
		values[i] = value
	}
	return {tokens[start-2], tokens[start-1], values[0], values[1], values[2], values[3], values[4]}, true
}

ack :: proc(c: ^nats.Connection, ack_subject: string) -> nats.Error {
	if !valid_ack(ack_subject) { return .Invalid_Argument }
	if c.state != .Ready { return .Invalid_State }
	return nats.publish(c, ack_subject, transmute([]byte)string("+ACK"))
}

nak :: proc(c: ^nats.Connection, ack_subject: string) -> nats.Error {
	if !valid_ack(ack_subject) { return .Invalid_Argument }
	if c.state != .Ready { return .Invalid_State }
	return nats.publish(c, ack_subject, transmute([]byte)string("-NAK"))
}

Ack_Handler :: #type proc(c: ^nats.Connection, err: Error, data: rawptr)

ack_confirmed :: proc(c: ^nats.Connection, ack_subject: string, handler: Ack_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_ack(ack_subject) || handler == nil { return 0, .Invalid_Argument }
	Pending_Ack :: struct { handler: Ack_Handler, data: rawptr }
	p := new_clone(Pending_Ack{handler, data})
	id, err := nats.request(c, ack_subject, transmute([]byte)string("+ACK"), proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
		p := (^Pending_Ack)(data)^
		free((^Pending_Ack)(data))
		if err != .None { p.handler(c, err, p.data); return }
		if status, found := wire_status(msg); found { p.handler(c, status, p.data); return }
		if len(msg.data) != 0 || msg.headers != "" || msg.reply != "" { p.handler(c, Client_Error.Invalid_Response, p.data); return }
		p.handler(c, nil, p.data)
	}, p, timeout)
	if err != .None { free(p) }
	return id, err
}
