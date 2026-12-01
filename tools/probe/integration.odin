package main

import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:time"

Delivery :: struct { expected: []byte, count: int }

integration :: proc(endpoint: net.Endpoint, tls: Maybe(nats.TLS_Options) = nil, auth: nats.Auth = nil) {
	publisher, subscriber: nats.Connection
	connect(&publisher, endpoint, tls, auth)
	connect(&subscriber, endpoint, tls, auth)
	assert(publisher.max_payload == 1024 * 1024)
	payload: [65_539]byte
	for &b, i in payload { b = byte(i % 251) }
	delivery := Delivery{payload[:], 0}
	sid, err := nats.subscribe(&subscriber, "odin.*", on_message, &delivery, queue = "workers")
	assert(err == .None)
	replies := 0
	_, err = nats.subscribe(&publisher, "reply.odin", on_reply, &replies)
	assert(err == .None)
	flush(&subscriber)
	flush(&publisher)

	assert(nats.publish(&publisher, "odin.*", nil) == .Invalid_Argument)
	assert(nats.publish(&publisher, "odin.bad\r\nPING", nil) == .Invalid_Argument)
	oversize := make([]byte, publisher.max_payload + 1)
	defer delete(oversize)
	assert(nats.publish(&publisher, "odin.test", oversize) == .Payload_Too_Large)
	assert(nats.publish(&publisher, "pressure.odin", oversize[:publisher.max_payload]) == .None)
	assert(nats.publish(&publisher, "pressure.odin", oversize[:publisher.max_payload]) == .Backpressure)
	flush(&publisher)
	assert(nats.publish(&publisher, "pressure.odin", oversize[:publisher.max_payload]) == .None)
	outgoing := payload
	assert(nats.publish(&publisher, "odin.test", outgoing[:], reply = "reply.odin") == .None)
	outgoing[1] = 0 // The publication must not borrow this buffer.
	flush(&publisher)
	start := time.tick_now()
	for replies == 0 && time.tick_since(start) < 5 * time.Second {
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(replies == 1)
	assert(delivery.count == 1)

	assert(nats.unsubscribe(&subscriber, sid) == .None)
	flush(&subscriber)
	assert(nats.publish(&publisher, "odin.test", nil) == .None)
	flush(&publisher)
	flush(&subscriber)
	assert(delivery.count == 1)
	// The test server will close an idle connection that misses its PONG.
	idle := time.tick_now()
	for time.tick_since(idle) < 400 * time.Millisecond {
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	flush(&subscriber)
	close(&subscriber)
	close(&publisher)
	connect(&subscriber, endpoint, tls, auth)
	close(&subscriber)
	assert(nbio.run() == nil)
	assert(nbio.num_waiting() == 0)
	fmt.println("PASS: handshake, binary payload ownership, queue subscription, reply, flush, backpressure, unsubscribe, keepalive, close, reuse")
}

on_message :: proc(connection: ^nats.Connection, message: nats.Message, data: rawptr) {
	delivery := (^Delivery)(data)
	assert(message.subject == "odin.test")
	assert(message.reply == "reply.odin")
	assert(slice.equal(message.data, delivery.expected))
	delivery.count += 1
	assert(nats.publish(connection, message.reply, nil) == .None)
}

on_reply :: proc(_: ^nats.Connection, message: nats.Message, data: rawptr) {
	assert(message.subject == "reply.odin")
	assert(message.reply == "")
	assert(len(message.data) == 0)
	(^int)(data)^ += 1
}

disconnect :: proc(endpoint: net.Endpoint) {
	connection: nats.Connection
	connect(&connection, endpoint)
	fmt.println("READY")
	start := time.tick_now()
	for connection.state != .Closed && time.tick_since(start) < 5 * time.Second {
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(connection.state == .Closed)
	assert(connection.error == .Disconnected)
	fmt.println("PASS: server shutdown produced EOF and closed the connection")
}
