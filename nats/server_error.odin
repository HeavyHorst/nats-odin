package nats

import "core:strconv"
import "core:strings"

// Runs on the connection's event loop for nonfatal broker rejections. Detail is
// valid only during the callback. A successful publish or subscribe return
// means only that the command was queued.
Server_Error_Handler :: #type proc(c: ^Connection, err: Error, detail: string, user_data: rawptr)

set_server_error_handler :: proc(c: ^Connection, handler: Server_Error_Handler, user_data: rawptr = nil) {
	c.server_error_handler = handler
	c.server_error_data = user_data
}

// Last correlated subscription rejection on the current socket. A replayed
// SUB starts fresh on reconnect. .None is not an acknowledgement: flush on
// the owning connection to process pending rejections, and use the connection
// handler for broker errors without subscription identifiers (e.g. limits).
// .Invalid_Argument means the subscription is no longer present or unknown.
subscription_error :: proc(c: ^Connection, sid: Subscription_ID) -> Error {
	sub, found := &c.subscriptions[sid]
	return sub.server_error if found else .Invalid_Argument
}

@(private)
receive_server_error :: proc(c: ^Connection, wire: string) {
	detail := strings.trim(strings.trim_space(wire), "'")
	if strings.equal_fold(detail, "Stale Connection") {
		stop_from_broker(c, .Disconnected)
		return
	}
	if strings.equal_fold(detail, "User Authentication Expired") || strings.equal_fold(detail, "Account Authentication Expired") {
		stop_from_broker(c, .Authentication_Expired)
		return
	}
	if c.state == .Ready {
		kind: Error
		if strings.equal_fold(detail[:min(len(detail), len("Permissions Violation"))], "Permissions Violation") {
			kind = .Permission_Violation
		} else if strings.equal_fold(detail[:min(len(detail), len("Maximum Subscriptions Exceeded"))], "Maximum Subscriptions Exceeded") {
			kind = .Max_Subscriptions
		}
		if kind != .None {
			c.last_error = kind
			if kind == .Permission_Violation { report_subscription_permission(c, detail) }
			if c.server_error_handler != nil { c.server_error_handler(c, kind, detail, c.server_error_data) }
			return
		}
	}
	handshake := c.state == .Await_Pong || c.state == .Await_Ready_Pong
	stop_from_broker(c, .Authentication if handshake && strings.has_prefix(detail, "Authorization ") else .Server_Error)
}

@(private)
stop_from_broker :: proc(c: ^Connection, reason: Error) {
	if c.ws != nil && c.ws.phase == .Open { ws_await_close(c, reason) }
	else { stop(c, reason) }
}

@(private)
report_subscription_permission :: proc(c: ^Connection, detail: string) {
	prefix :: "permissions violation for subscription to "
	if len(detail) < len(prefix) || !strings.equal_fold(detail[:len(prefix)], prefix) { return }
	subject, tail, allocated, ok := take_quoted(detail[len(prefix):])
	if !ok { return }
	defer if allocated { delete(subject) }
	group := ""
	group_allocated := false
	defer if group_allocated { delete(group) }
	sid_filter: Subscription_ID
	any_group := false
	has_group := strings.has_prefix(tail, ` using queue "`)
	if has_group {
		group, tail, group_allocated, ok = take_quoted(tail[len(" using queue "):])
		if !ok { return }
	}
	if strings.has_prefix(tail, ` (sid "`) && strings.has_suffix(tail, `")`) {
		sid, valid := strconv.parse_u64(tail[len(` (sid "`):len(tail)-2])
		if !valid || sid == 0 { return }
		sid_filter = Subscription_ID(sid)
		any_group = !has_group
	} else if !has_group && tail == ", too many tokens" {
		any_group = true // Broker omits the queue for token-limit rejections.
	} else if tail != "" {
		return
	}
	// Mark matches before invoking a callback that may alter the subscription map.
	matches: [MAX_SUBSCRIPTIONS]Subscription_ID
	count := 0
	for sid, &sub in c.subscriptions {
		if sub.subject != subject || (!any_group && sub.group != group) || (sid_filter != 0 && sid != sid_filter) { continue }
		sub.server_error = .Permission_Violation
		if sub.queue != nil {
			sub.queue.err = .Permission_Violation
			matches[count] = sid
			count += 1
		}
	}
	for sid in matches[:count] {
		if c.state != .Ready { break }
		if sub, found := c.subscriptions[sid]; found && sub.queue != nil { complete_queue_wait(sub.queue, {}, .Permission_Violation) }
	}
}

@(private)
take_quoted :: proc(s: string) -> (value, rest: string, allocated, ok: bool) {
	if len(s) < 2 || s[0] != '"' { return }
	i := 1
	for i < len(s) {
		switch s[i] {
		case '\\': i += 2
		case '"':
			value, allocated, ok = strconv.unquote_string(s[:i+1])
			return value, s[i+1:], allocated, ok
		case: i += 1
		}
	}
	return
}
