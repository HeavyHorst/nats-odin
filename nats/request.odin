package nats

import "core:crypto"
import "core:encoding/hex"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:slice"
import "core:strings"
import "core:time"

Request_ID :: distinct u64
Request_Handler :: #type proc(c: ^Connection, message: Message, err: Error, user_data: rawptr)

// Optional retransmission only after a protocol 503, never after a timeout.
Request_Retry :: struct { attempts: int, wait: time.Duration }

@(private) MAX_REQUESTS :: 1024
// Retry copies survive writes and are bounded separately from queued output.
@(private) MAX_REQUEST_RETRY_BYTES :: MAX_PENDING
@(private) Pending_Request :: struct {
	connection: ^Connection,
	id: Request_ID,
	handler: Request_Handler,
	user_data: rawptr,
	timer: ^nbio.Operation,
	deadline: time.Tick,
	allocator: mem.Allocator,
	retry: ^Pending_Request_Retry,
	large_reply: bool,
}

@(private) Pending_Request_Retry :: struct {
	subject: string,
	payload: []byte,
	headers: []Header,
	bytes: int,
	attempt, remaining: int,
	wait: time.Duration,
	wake_at: time.Tick,
	waiting: bool,
}

// Wait for one reply, up to timeout. The callback borrows the reply for its duration.
// The allocator used to initialize the shared inbox must remain valid through .Closed.
request :: proc(c: ^Connection, subject: string, data: []byte, handler: Request_Handler, user_data: rawptr = nil, timeout := 5 * time.Second, headers: []Header = nil) -> (Request_ID, Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return request_until(c, subject, data, time.tick_add(time.tick_now(), timeout), handler, user_data, headers)
}

// An expired deadline returns .Timeout without sending anything or running the callback.
// The allocator used to initialize the shared inbox must remain valid through .Closed.
request_until :: proc(c: ^Connection, subject: string, data: []byte, deadline: time.Tick, handler: Request_Handler,
	user_data: rawptr = nil, headers: []Header = nil) -> (Request_ID, Error) {
	return start_request(c, subject, data, deadline, {}, handler, user_data, headers)
}

// Like request_until, without retries, but allows up to 4 MiB of headers and
// payload combined for this active request's exact reply on the shared inbox SID.
// Other frames retain the 1 MiB limit. Exceeding the applicable limit closes
// the connection with .Protocol and fails pending requests with .Disconnected.
// If the deadline expires after the frame header was accepted, the body is
// consumed without delivering a late reply.
request_until_large_reply :: proc(c: ^Connection, subject: string, data: []byte, deadline: time.Tick, handler: Request_Handler,
	user_data: rawptr = nil, headers: []Header = nil) -> (Request_ID, Error) {
	return start_request(c, subject, data, deadline, {}, handler, user_data, headers, large_reply = true)
}

// Like request_until, but retry explicit no-responders replies. A retry keeps
// the original deadline, callback and cancellation ID. Retained input copies
// have a 2 MiB budget per connection; exceeding it returns .Backpressure before sending.
request_until_with_retry :: proc(c: ^Connection, subject: string, data: []byte, deadline: time.Tick,
	retry: Request_Retry, handler: Request_Handler, user_data: rawptr = nil, headers: []Header = nil) -> (Request_ID, Error) {
	return start_request(c, subject, data, deadline, retry, handler, user_data, headers)
}

@(private)
start_request :: proc(c: ^Connection, subject: string, data: []byte, deadline: time.Tick,
	retry: Request_Retry, handler: Request_Handler, user_data: rawptr, headers: []Header, large_reply := false) -> (Request_ID, Error) {
	if c.state != .Ready || c.drain_phase != .None { return 0, .Invalid_State }
	if handler == nil || !valid_subject(subject, false) || retry.attempts < 0 || retry.wait < 0 ||
	   (retry.attempts > 0 && retry.wait == 0) { return 0, .Invalid_Argument }
	if len(data) > c.max_payload { return 0, .Payload_Too_Large }
	if time.tick_diff(time.tick_now(), deadline) <= 0 { return 0, .Timeout }
	if len(c.requests) >= MAX_REQUESTS || c.request_id == max(Request_ID) { return 0, .Backpressure }
	reserved := 0
	if retry.attempts > 0 {
		available := MAX_REQUEST_RETRY_BYTES - c.request_retry_bytes - size_of(Pending_Request_Retry) - len(subject)
		if available < len(data) { return 0, .Backpressure }
		available -= len(data)
		if len(headers) > available / size_of(Header) { return 0, .Backpressure }
		available -= len(headers) * size_of(Header)
		for header in headers {
			if len(header.name) > available { return 0, .Backpressure }
			available -= len(header.name)
			if len(header.value) > available { return 0, .Backpressure }
			available -= len(header.value)
		}
		reserved = MAX_REQUEST_RETRY_BYTES - c.request_retry_bytes - available
		c.request_retry_bytes += reserved
	}
	// Start failures do not install a pending request. Roll back their reservation.
	defer c.request_retry_bytes -= reserved
	if c.inbox == "" {
		random: [16]byte
		crypto.rand_bytes(random[:])
		encoded := hex.encode(random[:])
		defer delete(encoded)
		prefix := c.options.inbox_prefix if c.options.inbox_prefix != "" else "_INBOX"
		inbox := fmt.aprintf("%s.%s.", prefix, string(encoded))
		wildcard := fmt.aprintf("%s*", inbox)
		defer delete(wildcard)
		sid, err := subscribe(c, wildcard, on_request_reply)
		if err != .None {
			delete(inbox)
			return 0, err
		}
		c.inbox, c.inbox_allocator = inbox, context.allocator
		c.inbox_sid = sid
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
		deadline = deadline, allocator = context.allocator, large_reply = large_reply})
	if retry.attempts > 0 {
		pending.retry = new_clone(Pending_Request_Retry{subject = strings.clone(subject), payload = slice.clone(data),
			headers = make([]Header, len(headers)), bytes = reserved, remaining = retry.attempts, wait = retry.wait})
		for header, i in headers { pending.retry.headers[i] = {strings.clone(header.name), strings.clone(header.value)} }
		reserved = 0 // Ownership transferred to complete_request.
	}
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
admits_large_reply :: proc(c: ^Connection, sid: Subscription_ID, subject: string) -> bool {
	if sid != c.inbox_sid || sid not_in c.subscriptions || !strings.has_prefix(subject, c.inbox) { return false }
	// Only the exact subject printed by start_request. In particular, an alias
	// with leading zeros must not inherit the request's larger receive limit.
	suffix := subject[len(c.inbox):]
	if len(suffix) == 0 || suffix[0] == '0' { return false }
	id, ok := decimal(suffix)
	if !ok { return false }
	pending := c.requests[Request_ID(id)] or_else nil
	return pending != nil && pending.large_reply && time.tick_diff(time.tick_now(), pending.deadline) > 0
}

@(private)
on_request_reply :: proc(c: ^Connection, msg: Message, _: rawptr) {
	if !strings.has_prefix(msg.subject, c.inbox) { return }
	id_text, separator, attempt_text := strings.partition(msg.subject[len(c.inbox):], "-")
	has_attempt := separator != ""
	value, ok := decimal(id_text)
	if !ok { return }
	pending, found := c.requests[Request_ID(value)]
	if !found { return } // Late or duplicate reply.
	if retry := pending.retry; retry != nil {
		if retry.waiting || has_attempt != (retry.attempt != 0) { return }
		if has_attempt {
			attempt, valid := decimal(attempt_text)
			if !valid || attempt != u64(retry.attempt) { return }
		}
	} else if has_attempt { return }
	now := time.tick_now()
	remaining := time.tick_diff(now, pending.deadline)
	if remaining <= 0 {
		complete_request(pending, {}, .Timeout)
		return
	}
	if len(msg.data) == 0 && (strings.has_prefix(msg.headers, "NATS/1.0 503 ") || strings.has_prefix(msg.headers, "NATS/1.0 503\r\n")) {
		if retry := pending.retry; retry != nil && retry.remaining > 0 && c.drain_phase == .None && !ws_stopping(c) {
			wait := min(retry.wait, remaining)
			retry.waiting, retry.wake_at = true, time.tick_add(now, wait)
			nbio.remove(pending.timer)
			pending.timer = nbio.timeout_poly(timer_delay(wait), pending, on_request_timeout)
			return
		}
		complete_request(pending, {}, .No_Responders)
		return
	}
	complete_request(pending, msg, .None)
}

@(private)
on_request_timeout :: proc(_: ^nbio.Operation, pending: ^Pending_Request) {
	pending.timer = nil
	now := time.tick_now()
	remaining := time.tick_diff(now, pending.deadline)
	if remaining <= 0 { complete_request(pending, {}, .Timeout); return }
	if retry := pending.retry; retry != nil && retry.waiting {
		if wait := time.tick_diff(now, retry.wake_at); wait > 0 {
			pending.timer = nbio.timeout_poly(timer_delay(min(wait, remaining)), pending, on_request_timeout)
			return
		}
		c, id := pending.connection, pending.id
		if c.state != .Ready || c.drain_phase != .None || ws_stopping(c) {
			complete_request(pending, {}, .Disconnected)
			return
		}
		retry.waiting = false
		retry.attempt += 1
		retry.remaining -= 1
		buf: [192]byte
		reply := fmt.bprintf(buf[:], "%s%d-%d", c.inbox, id, retry.attempt)
		err := publish(c, retry.subject, retry.payload, reply, retry.headers)
		// A synchronous transport failure may already have completed this request.
		if id not_in c.requests { return }
		if err != .None { complete_request(pending, {}, err); return }
		remaining = max(time.Nanosecond, time.tick_diff(time.tick_now(), pending.deadline))
	}
	pending.timer = nbio.timeout_poly(timer_delay(remaining), pending, on_request_timeout)
}

@(private)
complete_request :: proc(pending: ^Pending_Request, msg: Message, err: Error) {
	c := pending.connection
	delete_key(&c.requests, pending.id)
	if pending.timer != nil { nbio.remove(pending.timer) }
	handler, user_data := pending.handler, pending.user_data
	if retry := pending.retry; retry != nil {
		c.request_retry_bytes -= retry.bytes
		a := pending.allocator
		for header in retry.headers { delete(header.name, a); delete(header.value, a) }
		delete(retry.headers, a)
		delete(retry.subject, a)
		delete(retry.payload, a)
		free(retry, a)
	}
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
