package nats

import "core:strings"

// Runs on the connection's event loop for nonfatal broker rejections. Detail is
// valid only during the callback. A successful publish or subscribe return
// means only that the command was queued.
Server_Error_Handler :: #type proc(c: ^Connection, err: Error, detail: string, user_data: rawptr)

set_server_error_handler :: proc(c: ^Connection, handler: Server_Error_Handler, user_data: rawptr = nil) {
	c.server_error_handler = handler
	c.server_error_data = user_data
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
	prefix :: `permissions violation for subscription to "`
	if len(detail) < len(prefix) || !strings.equal_fold(detail[:len(prefix)], prefix) { return }
	tail := detail[len(prefix):]
	end := strings.index_byte(tail, '"')
	if end < 0 { return }
	subject := tail[:end]
	tail = tail[end+1:]
	group := ""
	if strings.has_prefix(tail, ` using queue "`) {
		tail = tail[len(` using queue "`):]
		end = strings.index_byte(tail, '"')
		if end < 0 { return }
		group = tail[:end]
	}
	// Mark matches before invoking a callback that may alter the subscription map.
	matches: [MAX_SUBSCRIPTIONS]Subscription_ID
	count := 0
	for sid, sub in c.subscriptions {
		q := sub.queue
		if q != nil && q.subject == subject && q.group == group {
			q.err = .Permission_Violation
			matches[count] = sid
			count += 1
		}
	}
	for sid in matches[:count] {
		if c.state != .Ready { break }
		if sub, found := c.subscriptions[sid]; found && sub.queue != nil { complete_queue_wait(sub.queue, {}, .Permission_Violation) }
	}
}
