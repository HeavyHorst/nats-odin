package main

import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:time"

integration_core :: proc(endpoint: net.Endpoint, args: []string) {
	c, peer: nats.Connection
	options := nats.Client_Options{name = "odin-core", no_echo = true, inbox_prefix = "odin.inbox"}
	seen: [dynamic]nats.Lifecycle_Event
	defer delete(seen)
	nats.set_lifecycle_handler(&c, proc(_: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
		append((^[dynamic]nats.Lifecycle_Event)(data), event)
	}, &seen)
	if len(args) > 0 {
		tls: Maybe(nats.TLS_Options)
		if len(args) == 2 { tls = nats.TLS_Options{ca_file = args[1]} }
		assert(nats.connect_urls(&c, {args[0]}, tls = tls, client = options) == .None)
		assert(nats.connect_urls(&peer, {args[0]}, tls = tls) == .None)
	} else {
		reconnect := nats.Reconnect_Options{max_attempts = 2, wait = time.Millisecond, delay = proc(_: int, _: rawptr) -> time.Duration { return time.Millisecond }}
		options.dial = proc(endpoint: net.Endpoint, _: time.Duration, _: rawptr) -> (net.TCP_Socket, nats.Error) {
			socket, err := net.dial_tcp(endpoint) // Loopback only in this probe.
			return socket, .None if err == nil else .Dial_Failed
		}
		assert(nats.connect(&c, endpoint, reconnect = reconnect, client = options) == .None)
		assert(nats.connect(&peer, endpoint) == .None)
	}
	for c.state != .Ready || peer.state != .Ready {
		assert(c.state != .Closed && peer.state != .Closed, fmt.aprintf("connect failed: %v / %v", c.error, peer.error))
		assert(nbio.tick(time.Millisecond) == nil)
	}
	assert(len(seen) == 1 && seen[0] == .Connected && nats.server_info(&c).id != "")
	_, request_sub_err := nats.subscribe(&peer, "core.request", proc(c: ^nats.Connection, msg: nats.Message, _: rawptr) {
		assert(strings.has_prefix(msg.reply, "odin.inbox."))
		assert(nats.publish(c, msg.reply, msg.data) == .None)
	})
	assert(request_sub_err == .None)
	flush(&peer)
	response := Request_Result{expected = "round trip"}
	_, request_err := nats.request(&c, "core.request", transmute([]byte)string(response.expected), on_request_result, &response)
	assert(request_err == .None)
	for response.calls == 0 { assert(nbio.tick(time.Millisecond) == nil) }
	assert(response.calls == 1 && response.err == .None)

	q: nats.Receive_Queue
	sid, err := nats.subscribe_queue(&c, &q, "core.queue", message_limit = 1)
	assert(err == .None && nats.auto_unsubscribe(&c, sid, 2) == .None)
	flush(&c)
	assert(nats.publish(&c, "core.queue", nil) == .None)
	flush(&c)
	assert(q.count == 0) // NoEcho must work on TCP, ws and wss.
	assert(nats.publish(&peer, "core.queue", transmute([]byte)string("first")) == .None)
	assert(nats.publish(&peer, "core.queue", transmute([]byte)string("second")) == .None)
	assert(nats.publish(&peer, "core.queue", transmute([]byte)string("third")) == .None)
	flush(&peer)
	for q.connection != nil { assert(nbio.tick(time.Millisecond) == nil) }
	assert(q.count == 1 && q.dropped == 1 && nats.last_error(&c) == .Slow_Consumer)
	assert(nats.next_message(&q, proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, _: rawptr) {
		assert(err == .None && string(msg.data) == "first")
	}) == .None)
	assert(nats.destroy_receive_queue(&q) == .None)

	count := 0
	flushed :: proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^int)(data)^ += 1
	}
	assert(nats.flush(&c, flushed, &count) == .None)
	assert(nats.flush(&c, flushed, &count) == .None)
	assert(nats.rtt(&c, proc(_: ^nats.Connection, duration: time.Duration, err: nats.Error, data: rawptr) {
		assert(err == .None && duration > 0)
		(^int)(data)^ += 1
	}, &count) == .None)
	for count != 3 { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nats.force_reconnect(&c) == .None)
	for c.state != .Ready {
		assert(c.state != .Closed)
		assert(nbio.tick(time.Millisecond) == nil)
	}
	assert(len(seen) == 3 && seen[1] == .Disconnected && seen[2] == .Reconnected && nats.stats(&c).reconnects == 1)
	sub_deliveries := 0
	sub_id, sub_err := nats.subscribe(&c, "reply.odin", on_reply, &sub_deliveries)
	assert(sub_err == .None)
	flush(&c)
	assert(nats.publish(&peer, "reply.odin", nil) == .None)
	flush(&peer)
	drained := 0
	assert(nats.drain_subscription(&c, sub_id, flushed, &drained) == .None)
	for drained == 0 { assert(nbio.tick(time.Millisecond) == nil) }
	assert(sub_deliveries == 1 && c.state == .Ready)
	assert(nats.publish(&peer, "reply.odin", nil) == .None)
	flush(&peer)
	flush(&c)
	assert(sub_deliveries == 1)

	deliveries := 0
	_, err = nats.subscribe(&c, "reply.odin", on_reply, &deliveries)
	assert(err == .None)
	flush(&c)
	_, err = nats.subscribe(&peer, "core.drain", proc(c: ^nats.Connection, _: nats.Message, _: rawptr) {
		assert(nats.publish(c, "reply.odin", nil) == .None)
	})
	assert(err == .None)
	flush(&peer)
	// Order PUB before UNSUB on the same socket with no loop tick in between.
	assert(nats.publish(&peer, "core.drain", nil) == .None)
	assert(nats.drain(&peer) == .None)
	for peer.state != .Closed || deliveries == 0 { assert(nbio.tick(time.Millisecond) == nil) }
	assert(peer.error == .None && deliveries == 1)
	assert(nats.drain(&c) == .None)
	for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.error == .None && len(seen) == 4 && seen[3] == .Closed)
	fmt.println("PASS: lifecycle, reconnect, NoEcho, bounded queue, auto-unsubscribe, concurrent flush, RTT and drain")
}
