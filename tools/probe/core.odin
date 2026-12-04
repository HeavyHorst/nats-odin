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
	sid, err := nats.subscribe_queue(&c, &q, "core.queue", message_limit = 2)
	assert(err == .None && nats.auto_unsubscribe(&c, sid, 2) == .None)
	flush(&c)
	assert(nats.publish(&c, "core.queue", nil) == .None)
	flush(&c)
	assert(q.count == 0) // NoEcho must work on TCP, ws and wss.
	assert(nats.publish(&peer, "core.queue", transmute([]byte)string("first")) == .None)
	for q.count == 0 { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nats.set_queue_limits(&q, 1, 1) == .None) // Keep the first message, despite its size.
	assert(nats.publish(&peer, "core.queue", transmute([]byte)string("second")) == .None)
	assert(nats.publish(&peer, "core.queue", transmute([]byte)string("third")) == .None)
	flush(&peer)
	for q.connection != nil { assert(nbio.tick(time.Millisecond) == nil) }
	assert(q.count == 1 && q.dropped == 1 && nats.last_error(&c) == .Slow_Consumer)
	assert(nats.next_message(&q, proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, _: rawptr) {
		assert(err == .None && string(msg.data) == "first")
	}) == .None)
	assert(nats.destroy_receive_queue(&q) == .None)
	check_queue_resize(&c, &peer)

	flushed :: proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^int)(data)^ += 1
	}
	// PUB and PING share this socket, so the self-echo handler runs before the
	// first flush callback. RTT completes only after both earlier flushes.
	order := 0
	_, err = nats.subscribe(&peer, "core.barrier", proc(_: ^nats.Connection, _: nats.Message, data: rawptr) {
		assert((^int)(data)^ == 0)
		(^int)(data)^ = 1
	}, &order)
	assert(err == .None && nats.publish(&peer, "core.barrier", nil) == .None)
	assert(nats.flush(&peer, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None && (^int)(data)^ == 1)
		(^int)(data)^ = 2
	}, &order) == .None)
	assert(nats.flush(&peer, flushed, &order) == .None)
	assert(nats.rtt_until(&peer, proc(_: ^nats.Connection, duration: time.Duration, err: nats.Error, data: rawptr) {
		assert(err == .None && duration > 0 && (^int)(data)^ == 3)
		(^int)(data)^ = 4
	}, time.tick_add(time.tick_now(), time.Second), &order) == .None)
	for order != 4 { assert(nbio.tick(time.Millisecond) == nil) }

	// Queue both PINGs without ticking so neither PONG can complete them before
	// the old socket is stopped. Neither callback may run again on the new socket.
	failed_flushes, failed_rtts: int
	assert(nats.flush(&c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		calls := (^int)(data)
		assert(err == .Disconnected && calls^ == 0)
		calls^ += 1
	}, &failed_flushes) == .None)
	assert(nats.rtt(&c, proc(_: ^nats.Connection, duration: time.Duration, err: nats.Error, data: rawptr) {
		calls := (^int)(data)
		assert(err == .Disconnected && duration == 0 && calls^ == 0)
		calls^ += 1
	}, &failed_rtts) == .None)
	assert(failed_flushes == 0 && failed_rtts == 0)
	assert(nats.force_reconnect(&c) == .None)
	assert(failed_flushes == 1 && failed_rtts == 1)
	for c.state != .Ready {
		assert(c.state != .Closed)
		assert(nbio.tick(time.Millisecond) == nil)
	}
	assert(len(seen) == 3 && seen[1] == .Disconnected && seen[2] == .Reconnected && nats.stats(&c).reconnects == 1)
	fresh_rtts := 0
	assert(nats.rtt(&c, proc(_: ^nats.Connection, duration: time.Duration, err: nats.Error, data: rawptr) {
		calls := (^int)(data)
		assert(err == .None && duration > 0 && calls^ == 0)
		calls^ += 1
	}, &fresh_rtts) == .None)
	for fresh_rtts == 0 { assert(nbio.tick(time.Millisecond) == nil) }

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
	assert(failed_flushes == 1 && failed_rtts == 1 && fresh_rtts == 1)
	fmt.println("PASS: lifecycle, flush/RTT across reconnect, NoEcho, queue wrap and shrink, auto-unsubscribe, callback ordering and drain")
}

check_queue_resize :: proc(c, peer: ^nats.Connection) {
	subject :: "core.resize"
	q: nats.Receive_Queue
	sid, err := nats.subscribe_queue(c, &q, subject, message_limit = 4)
	assert(err == .None)
	flush(c)
	read :: proc(q: ^nats.Receive_Queue, expected: byte) {
		// A buffered read is synchronous; do not pass stack-backed data to a waiter.
		count, _, _ := nats.queue_stats(q)
		assert(count > 0)
		want := expected
		assert(nats.next_message(q, proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
			assert(err == .None && len(msg.data) == 1 && msg.data[0] == (^byte)(data)^)
		}, &want) == .None)
	}
	for value in ([4]byte{1, 2, 3, 4}) { assert(nats.publish(peer, subject, {value}) == .None) }
	flush(peer)
	flush(c)
	read(&q, 1)
	read(&q, 2)
	assert(nats.publish(peer, subject, {5}) == .None) // Pending ring now wraps: 3, 4, 5.
	flush(peer)
	flush(c)
	count, bytes, dropped := nats.queue_stats(&q)
	assert(count == 3 && bytes == 3 * (len(subject) + 1) && dropped == 0)
	assert(nats.set_queue_limits(&q, 1, 1024) == .None)
	assert(nats.publish(peer, subject, {6}) == .None)
	flush(peer)
	flush(c)
	count, bytes, dropped = nats.queue_stats(&q)
	assert(count == 3 && bytes == 3 * (len(subject) + 1) && dropped == 1)
	for value in ([3]byte{3, 4, 5}) { read(&q, value) }

	// Without resizing again or resubscribing, the queue accepts exactly one new message.
	assert(nats.publish(peer, subject, {7}) == .None)
	assert(nats.publish(peer, subject, {8}) == .None)
	flush(peer)
	flush(c)
	count, bytes, dropped = nats.queue_stats(&q)
	assert(count == 1 && bytes == len(subject) + 1 && dropped == 2)
	read(&q, 7)
	assert(nats.unsubscribe(c, sid) == .None)
	assert(nats.destroy_receive_queue(&q) == .None)
}
