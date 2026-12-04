package jetstream

import "../nats"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:time"

MAX_BATCH :: 1024
Fetch_ID :: distinct nats.Subscription_ID
Fetch_End :: enum { Filled, Exhausted, Failed }
Fetch_Result :: struct { received: int, end: Fetch_End, error: Error }
Fetch_Handler :: #type proc(c: ^nats.Connection, msg: nats.Message, data: rawptr)
Fetch_Done :: #type proc(c: ^nats.Connection, result: Fetch_Result, data: rawptr)

// Priority group parameters are checked by the broker against its configuration.
// Reuse Nats-Pin-Id from deliveries as id for subsequent pinned pulls.
Pull_Priority :: struct {
	group: string `json:",omitempty"`,
	id: string `json:",omitempty"`,
	min_pending, min_ack_pending: i64 `json:",omitempty"`,
	priority: u8 `json:",omitempty"`,
	pinned: bool `json:"-"`, // The named group uses the pinned_client policy.
}

@(private) Pull :: struct {
	sid: nats.Subscription_ID,
	stream, consumer: string, // Owned only for heartbeat-enabled one-shot pulls.
	batch: int,
	bytes_left: i64,
	terminal_count: Maybe(int),
	no_wait, confirmed_end: bool,
	pinned: bool,
	byte_rejected: ^bool, // Optional feedback for a prefetch round.
	on_message: Fetch_Handler,
	on_done: Fetch_Done,
	data: rawptr,
	allocator: mem.Allocator,
	result: Fetch_Result,
}

// Each callback borrows the message. Every accepted pull completes exactly
// once, even if a message callback cancels the pull or closes the connection.
// max_bytes = 0 means no byte limit. The broker counts the subject, ACK
// subject, headers and body. Hitting either limit exactly is Filled; if the
// next message won't fit, the pull is Exhausted and leaves that message pending.
// This client supports positive max_bytes on NATS Server releases 2.11.9 and
// newer. It checks the Core peer's INFO version; any JetStream nodes serving
// routed pulls must also meet that support floor.
// A positive idle_heartbeat must be less than half the broker expiry. Two
// silent intervals fail the pull with .No_Heartbeat; zero disables monitoring.
fetch :: proc(c: ^nats.Connection, stream, consumer: string, batch: int,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {},
	idle_heartbeat: time.Duration = 0, max_bytes: i64 = 0, priority: Pull_Priority = {}) -> (Fetch_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return fetch_until(c, stream, consumer, batch, time.tick_add(time.tick_now(), timeout), on_message, on_done, data,
		max_bytes = max_bytes, route = route, idle_heartbeat = idle_heartbeat, priority = priority)
}

fetch_no_wait :: proc(c: ^nats.Connection, stream, consumer: string, batch: int,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {},
	max_bytes: i64 = 0, priority: Pull_Priority = {}) -> (Fetch_ID, nats.Error) {
	if timeout <= 0 { return 0, .Invalid_Argument }
	return fetch_until(c, stream, consumer, batch, time.tick_add(time.tick_now(), timeout), on_message, on_done, data,
		no_wait = true, max_bytes = max_bytes, route = route, priority = priority)
}

fetch_until :: proc(c: ^nats.Connection, stream, consumer: string, batch: int, deadline: time.Tick,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr = nil, no_wait := false, route: Route = {},
	idle_heartbeat: time.Duration = 0, max_bytes: i64 = 0, priority: Pull_Priority = {}) -> (Fetch_ID, nats.Error) {
	return fetch_batch(c, stream, consumer, batch, deadline, on_message, on_done, data, no_wait,
		max_bytes = max_bytes, route = route, idle_heartbeat = idle_heartbeat, priority = priority)
}

@(private)
fetch_batch :: proc(c: ^nats.Connection, stream, consumer: string, batch: int, deadline: time.Tick,
	on_message: Fetch_Handler, on_done: Fetch_Done, data: rawptr, no_wait: bool, broker_expiry: time.Duration = 0,
	confirmed_end := false, max_bytes: i64 = 0, route: Route = {}, idle_heartbeat: time.Duration = 0,
	priority: Pull_Priority = {}, byte_rejected: ^bool = nil) -> (Fetch_ID, nats.Error) {
	if c == nil || !valid_name(stream) || !valid_name(consumer) || batch <= 0 || batch > MAX_BATCH || max_bytes < 0 ||
		priority.min_pending < 0 || priority.min_ack_pending < 0 || priority.pinned && priority.group == "" ||
		on_message == nil || on_done == nil { return 0, .Invalid_Argument }
	remaining := time.tick_diff(time.tick_now(), deadline)
	if remaining <= 0 { return 0, .Timeout }
	expiry := remaining if broker_expiry == 0 else broker_expiry
	if idle_heartbeat < 0 || (idle_heartbeat > 0 && (no_wait || idle_heartbeat > (expiry - 1) / 2)) {
		return 0, .Invalid_Argument
	}
	if max_bytes > 0 {
		if c.state != .Ready { return 0, .Invalid_State }
		if !supports_pull_bytes(nats.server_info(c).version) { return 0, .Unsupported_Server }
	}
	subject := routed_subject(&Routed_Subject_Buffer{}, route, "CONSUMER.MSG.NEXT.%s.%s", stream, consumer)
	request := struct {
		batch: int,
		max_bytes: Maybe(i64) `json:",omitempty"`,
		expires, idle_heartbeat: Maybe(time.Duration) `json:",omitempty"`,
		no_wait: Maybe(bool) `json:",omitempty"`,
		group, id: string `json:",omitempty"`,
		min_pending, min_ack_pending: Maybe(i64) `json:",omitempty"`,
		priority: Maybe(u8) `json:",omitempty"`,
	}{batch = batch, group = priority.group, id = priority.id}
	if priority.min_pending > 0 { request.min_pending = priority.min_pending }
	if priority.min_ack_pending > 0 { request.min_ack_pending = priority.min_ack_pending }
	if priority.priority > 0 { request.priority = priority.priority }
	if max_bytes > 0 { request.max_bytes = max_bytes }
	if no_wait { request.no_wait = true } else { request.expires = expiry }
	if idle_heartbeat > 0 { request.idle_heartbeat = idle_heartbeat }
	payload, encode_err := json.marshal(request)
	if encode_err != nil { return 0, .Invalid_Argument }
	defer delete(payload)
	p := new_clone(Pull{batch = batch, bytes_left = max_bytes, no_wait = no_wait, confirmed_end = confirmed_end, pinned = priority.pinned,
		on_message = on_message, on_done = on_done, data = data, allocator = context.allocator, byte_rejected = byte_rejected})
	if idle_heartbeat > 0 && !confirmed_end {
		p.stream, p.consumer = strings.clone(stream), strings.clone(consumer)
	}
	sid, err := nats.request_replies_until(c, subject, payload, deadline, on_pull_message, on_pull_done, p,
		idle_timeout = 2 * idle_heartbeat)
	if err != .None { free_pull(p); return 0, err }
	p.sid = sid
	return Fetch_ID(sid), .None
}

next :: proc(c: ^nats.Connection, stream, consumer: string, on_message: Fetch_Handler, on_done: Fetch_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}, idle_heartbeat: time.Duration = 0,
	priority: Pull_Priority = {}) -> (Fetch_ID, nats.Error) {
	return fetch(c, stream, consumer, 1, on_message, on_done, data, timeout, route = route, idle_heartbeat = idle_heartbeat, priority = priority)
}

next_no_wait :: proc(c: ^nats.Connection, stream, consumer: string, on_message: Fetch_Handler, on_done: Fetch_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}, priority: Pull_Priority = {}) -> (Fetch_ID, nats.Error) {
	return fetch_no_wait(c, stream, consumer, 1, on_message, on_done, data, timeout, route = route, priority = priority)
}

cancel_fetch :: proc(c: ^nats.Connection, id: Fetch_ID) -> nats.Error {
	return nats.end_reply_stream(c, nats.Subscription_ID(id), .Cancelled)
}

@(private)
supports_pull_bytes :: proc(advertised: string) -> bool {
	// Require a released major.minor.patch version (optionally with build metadata).
	version := strings.trim_prefix(advertised, "v")
	if build := strings.index_byte(version, '+'); build >= 0 {
		if build == len(version) - 1 { return false }
		version = version[:build]
	}
	parts: [3]u64
	for &part, i in parts {
		end := strings.index_byte(version, '.')
		if (end < 0) != (i == len(parts) - 1) { return false }
		if end < 0 { end = len(version) }
		value, ok := pull_decimal(version[:end])
		if !ok { return false }
		part = value
		if end < len(version) { version = version[end + 1:] }
	}
	return parts[0] > 2 || parts[0] == 2 && (parts[1] > 11 || parts[1] == 11 && parts[2] >= 9)
}

@(private)
pull_decimal :: proc(text: string) -> (value: u64, ok: bool) {
	if text == "" { return 0, false }
	for ch in transmute([]byte)text {
		if ch < '0' || ch > '9' { return 0, false }
		digit := u64(ch - '0')
		if value > (max(u64) - digit) / 10 { return 0, false }
		value = 10 * value + digit
	}
	return value, true
}

@(private)
pull_pending_messages :: proc(msg: nats.Message) -> (pending: u64, ok: bool) {
	fields := nats.header_fields(msg)
	for fields != "\r\n" {
		field, valid := nats.next_header(&fields)
		if !valid { return 0, false }
		if !strings.equal_fold(field.name, "Nats-Pending-Messages") { continue }
		if ok { return 0, false }
		pending, ok = pull_decimal(field.value)
		if !ok { return }
	}
	return
}

@(private)
on_pull_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Pull)(data)
	terminal_count, have_count := p.terminal_count.(int)
	if status, found := wire_status(msg); msg.reply == "" && found {
		switch {
		case status.code == 100:
			if status.description == "Idle Heartbeat" && valid_pull_heartbeat_fields(nats.header_fields(msg)) {
				nats.set_reply_stream_idle(c, p.sid, true)
			}
			return // Informational frame, not a delivery.
		case !have_count && p.no_wait && status.code == 404 && status.description == "No Messages":
			p.result.end = .Exhausted
		case status.code == 408 && status.description == "Request Timeout":
			// Older brokers and replicated deliveries can end a partial No-Wait
			// batch with 408 and its unfilled count.
			pending, _ := nats.header_value(msg, "Nats-Pending-Messages")
			buf: [20]byte
			legacy_end := p.result.received > 0 && pending == fmt.bprintf(buf[:], "%d", p.batch - p.result.received)
			if !have_count && (p.no_wait && (!p.confirmed_end || legacy_end) || p.confirmed_end && !p.no_wait) { p.result.end = .Exhausted }
			else { p.result.error = nats.Error.Timeout }
		case p.bytes_left > 0 && status.code == 409 &&
			(status.description == "Batch Completed" || status.description == "Message Size Exceeds MaxBytes"):
			// An R3 consumer may send the terminal status before Raft releases
			// the deliveries already charged against this request's batch.
			pending, ok := pull_pending_messages(msg)
			batch_completed := status.description == "Batch Completed"
			if have_count || !ok || pending > u64(p.batch - p.result.received) || (pending == 0) != batch_completed {
				p.result.error = Client_Error.Invalid_Response
			} else {
				if p.byte_rejected != nil { p.byte_rejected^ = !batch_completed }
				p.result.end = .Filled if batch_completed else .Exhausted
				target := p.batch - int(pending)
				if p.result.received < target {
					p.terminal_count = target
					nats.set_reply_stream_idle(c, p.sid, false)
					return
				}
			}
		case status.code == 503: p.result.error = nats.Error.No_Responders
		case: p.result.error = status
		}
		_ = nats.end_reply_stream(c, p.sid, .None)
		return
	}
	if !p.confirmed_end {
		meta, ok := pull_metadata(msg.reply)
		if !ok || (p.stream != "" && (meta.stream != p.stream || meta.consumer != p.consumer)) {
			p.result.error = Client_Error.Invalid_Response
			_ = nats.end_reply_stream(c, p.sid, .None)
			return
		}
	}
	filled := p.result.received + 1 == p.batch
	if p.bytes_left > 0 {
		size := pull_message_size(msg, p.pinned)
		if size > p.bytes_left {
			p.result.error = Client_Error.Invalid_Response
			_ = nats.end_reply_stream(c, p.sid, .None)
			return
		}
		p.bytes_left -= size
		if have_count && p.bytes_left == 0 {
			// Both 409 statuses imply a positive byte remainder. An exact
			// byte fill cannot precede or accompany either terminal status.
			p.result.error = Client_Error.Invalid_Response
			_ = nats.end_reply_stream(c, p.sid, .None)
			return
		}
		// When a message fits exactly, the broker ends the pull without a status.
		filled = filled || p.bytes_left == 0
	}
	p.result.received += 1
	if !p.confirmed_end { nats.set_reply_stream_idle(c, p.sid, true) }
	p.on_message(c, msg, p.data)
	if filled || have_count && p.result.received == terminal_count { _ = nats.end_reply_stream(c, p.sid, .None) }
}

@(private)
pull_message_size :: proc(msg: nats.Message, pinned: bool) -> i64 {
	added := 0
	if pinned { _, added = pull_pin_header(msg) }
	return i64(len(msg.subject)) + i64(len(msg.reply)) + i64(len(msg.headers) - added) + i64(len(msg.data))
}

// The broker appends its pin after the stored headers, after charging the pull.
@(private)
pull_pin_header :: proc(msg: nats.Message) -> (pin: string, added: int) {
	fields := nats.header_fields(msg)
	initial := len(fields)
	for len(fields) > 2 {
		before := len(fields)
		field, ok := nats.next_header(&fields)
		if !ok { break }
		if fields == "\r\n" && strings.equal_fold(field.name, "Nats-Pin-Id") {
			return field.value, len(msg.headers) if before == initial else before - len(fields)
		}
	}
	return "", 0
}

@(private)
on_pull_done :: proc(c: ^nats.Connection, err: nats.Error, data: rawptr) {
	p := (^Pull)(data)^
	free_pull((^Pull)(data))
	if err == .Reply_Idle_Timeout { p.result.error = Client_Error.No_Heartbeat }
	else if err != .None { p.result.error = err }
	if p.result.error != nil { p.result.end = .Failed }
	p.on_done(c, p.result, p.data)
}

@(private)
free_pull :: proc(p: ^Pull) {
	delete(p.stream, p.allocator)
	delete(p.consumer, p.allocator)
	free(p, p.allocator)
}

@(private)
valid_pull_heartbeat_fields :: proc(fields: string) -> bool {
	fields := fields
	for fields != "\r\n" {
		field, ok := nats.next_header(&fields)
		if !ok { return false }
		for ch in transmute([]byte)field.name {
			switch ch {
			case 'a'..='z', 'A'..='Z', '0'..='9', '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			case: return false
			}
		}
		for ch in transmute([]byte)field.value {
			if (ch < ' ' && ch != '\t') || ch == 127 { return false }
		}
	}
	return true
}

@(private)
valid_ack :: proc(subject: string) -> bool {
	_, ok := pull_metadata(subject)
	return ok
}

// Strings borrow the message's ACK subject. timestamp is Unix nanoseconds;
// revision is the stream sequence, sequence the consumer sequence.
Message_Metadata :: struct {
	stream, consumer: string,
	deliveries, revision, sequence, timestamp, pending: u64,
	domain: string,
}
@(private) Pull_Metadata :: Message_Metadata

message_metadata :: proc(msg: nats.Message) -> (Message_Metadata, bool) {
	return pull_metadata(msg.reply)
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
		value, parsed := pull_decimal(token)
		if !parsed { return }
		values[i] = value
	}
	domain := tokens[0] if start == 4 && tokens[0] != "_" else ""
	return {tokens[start-2], tokens[start-1], values[0], values[1], values[2], values[3], values[4], domain}, true
}

ack :: proc(c: ^nats.Connection, ack_subject: string) -> nats.Error {
	return publish_ack(c, ack_subject, "+ACK")
}

nak :: proc(c: ^nats.Connection, ack_subject: string) -> nats.Error {
	return publish_ack(c, ack_subject, "-NAK")
}

// Schedules redelivery after a positive delay instead of immediately.
nak_with_delay :: proc(c: ^nats.Connection, ack_subject: string, delay: time.Duration) -> nats.Error {
	if delay <= 0 { return .Invalid_Argument }
	buf: [48]byte
	return publish_ack(c, ack_subject, fmt.bprintf(buf[:], `%s%d}`, `-NAK {"delay":`, i64(delay)))
}

// Resets the broker's acknowledgement timer without settling the message.
in_progress :: proc(c: ^nats.Connection, ack_subject: string) -> nats.Error {
	return publish_ack(c, ack_subject, "+WPI")
}

// Tells this consumer to stop redelivering the message.
term :: proc(c: ^nats.Connection, ack_subject: string) -> nats.Error {
	return publish_ack(c, ack_subject, "+TERM")
}

// Server 2.10.4+ includes this reason in the termination advisory.
term_with_reason :: proc(c: ^nats.Connection, ack_subject, reason: string) -> nats.Error {
	payload := strings.concatenate({"+TERM ", reason})
	defer delete(payload)
	return publish_ack(c, ack_subject, payload)
}

@(private)
publish_ack :: proc(c: ^nats.Connection, ack_subject, payload: string) -> nats.Error {
	if !valid_ack(ack_subject) { return .Invalid_Argument }
	if c.state != .Ready { return .Invalid_State }
	return nats.publish(c, ack_subject, transmute([]byte)payload)
}

Ack_Handler :: #type proc(c: ^nats.Connection, err: Error, data: rawptr)

ack_confirmed :: proc(c: ^nats.Connection, ack_subject: string, handler: Ack_Handler, data: rawptr = nil,
	timeout := DEFAULT_TIMEOUT) -> (nats.Request_ID, nats.Error) {
	if !valid_ack(ack_subject) || handler == nil { return 0, .Invalid_Argument }
	Pending_Ack :: struct { handler: Ack_Handler, data: rawptr, allocator: mem.Allocator }
	p := new_clone(Pending_Ack{handler, data, context.allocator})
	id, err := nats.request(c, ack_subject, transmute([]byte)string("+ACK"), proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
		p := (^Pending_Ack)(data)^
		free((^Pending_Ack)(data), p.allocator)
		if err != .None { p.handler(c, err, p.data); return }
		if status, found := wire_status(msg); found { p.handler(c, status, p.data); return }
		if len(msg.data) != 0 || msg.headers != "" || msg.reply != "" { p.handler(c, Client_Error.Invalid_Response, p.data); return }
		p.handler(c, nil, p.data)
	}, p, timeout)
	if err != .None { free(p) }
	return id, err
}
