package jetstream

import "../nats"
import "base:runtime"
import "core:strings"
import "core:time"

// Optional observers of JetStream API exchanges, including stored-message
// reads. Core traffic, publishes, pulls and acknowledgments are not traced.
// Both hooks run inline on the connection's event-loop thread. Keep them
// short, and do not call back into the client or drive the event loop.
// Subject, payload, and headers are read-only borrows until the hook returns;
// copy them to retain them. Each hook can be nil.
Client_Trace :: struct {
	// Fires once after Core accepts each request for sending (including later
	// pages and follow-up requests), not on start errors. This does not imply
	// the server received the request.
	request_sent: proc(subject: string, payload: []byte, data: rawptr),
	// Fires before decoding an accepted reply, even for a JetStream API
	// error. Headers are the raw NATS header block (empty for MSG). The
	// subject is the request target, not the reply inbox. Transport failures
	// (including no responders, timeout and cancellation) have no reply hook.
	// Best-effort cleanup may outlive completion, so only its request is traced
	// and only if it is submitted before the public operation completes.
	response_received: proc(subject: string, payload: []byte, headers: string, data: rawptr),
	data: rawptr,
}

// Returns a route with a copy of trace. Use {} for the default endpoint or
// as trace to disable tracing on the returned route. In-flight operations
// and buckets retain their own route copies; keep trace.data valid for as
// long as those copies can invoke a hook. Use ordinary API result callbacks
// for follow-up calls and closing the connection.
route_with_client_trace :: proc(route: Route, trace: Client_Trace) -> Route {
	r := route
	r.trace = trace
	return r
}

// A best-effort cleanup request can complete after the caller has released
// trace.data. Observe submission inline but do not retain a response hook.
@(private)
route_without_response_trace :: proc(route: Route) -> Route {
	r := route
	r.trace.response_received = nil
	return r
}

@(private)
api_request_until :: proc(c: ^nats.Connection, target: RPC_Target, payload: []byte, deadline: time.Tick,
	handler: nats.Request_Handler, data: rawptr, headers: []nats.Header = nil, large_reply := false) -> (nats.Request_ID, nats.Error) {
	trace := target.trace
	start := nats.request_until_large_reply if large_reply else nats.request_until
	if trace.request_sent == nil && trace.response_received == nil {
		return start(c, target.subject, payload, deadline, handler, data, headers)
	}
	Pending :: struct { trace: Client_Trace, subject: string, handler: nats.Request_Handler, data: rawptr }
	a := runtime.heap_allocator()
	p: ^Pending
	reply, user_data := handler, data
	if trace.response_received != nil {
		p = new_clone(Pending{trace, strings.clone(target.subject, a), handler, data}, a)
		user_data = p
		reply = proc(c: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
			p := (^Pending)(data)^
			free((^Pending)(data), runtime.heap_allocator())
			if err == .None { p.trace.response_received(p.subject, msg.data, msg.headers, p.trace.data) }
			delete(p.subject, runtime.heap_allocator())
			p.handler(c, msg, err, p.data)
		}
	}
	id, err := start(c, target.subject, payload, deadline, reply, user_data, headers)
	if err != .None {
		if p != nil { delete(p.subject, a); free(p, a) }
	} else if trace.request_sent != nil {
		trace.request_sent(target.subject, payload, trace.data)
	}
	return id, err
}
