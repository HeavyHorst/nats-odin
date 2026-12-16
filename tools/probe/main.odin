package main

import "../../nats"
import js "../../jetstream"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:os"
import "core:time"

main :: proc() {
	assert(len(os.args) >= 3, "usage: probe {test|disconnect|bench|auth|tls|reconnect|discovery|heartbeat} HOST:PORT [mode-specific arguments]")
	endpoint, err := net.resolve_ip4(os.args[2])
	assert(err == nil, fmt.aprintf("resolve: %v", err))
	assert(nbio.acquire_thread_event_loop() == nil, "acquire nbio event loop")
	defer nbio.release_thread_event_loop()
	switch os.args[1] {
	case "test":
		integration(endpoint)
		integration_request(endpoint)
	case "disconnect": disconnect(endpoint)
	case "permissions": integration_permissions(endpoint)
	case "core": integration_core(endpoint, os.args[3:])
	case "dns": integration_dns(endpoint.port, os.args[3], os.args[4])
	case "limits":
		assert(len(os.args) == 5 || len(os.args) == 6)
		if len(os.args) == 5 {
			integration_limits(os.args[3], os.args[4])
		} else if os.args[5] == "compression" {
			integration_limits(os.args[3], os.args[4], compression = true)
		} else {
			integration_limits(os.args[3], os.args[4], tls = nats.TLS_Options{server_name = "localhost", ca_file = os.args[5]})
		}
	case "jetstream": integration_jetstream(endpoint, os.args[3])
	case "jetstream-replicas": integration_jetstream_replicas(endpoint)
	case "jetstream-stored-wire": integration_jetstream_stored_wire(endpoint)
	case "jetstream-stream-options": integration_jetstream_stream_options(endpoint)
	case "jetstream-schedules": integration_schedules(endpoint)
	case "jetstream-stream-options-wire": integration_jetstream_stream_options_wire(endpoint)
	case "jetstream-subject-pages": integration_jetstream_subject_pages(endpoint)
	case "jetstream-pull-script": integration_jetstream_pull_script(endpoint)
	case "jetstream-push-script": integration_jetstream_push_script(endpoint)
	case "jetstream-ordered-shutdown": integration_ordered_shutdown(endpoint)
	case "jetstream-consume-disconnect": integration_jetstream_consume_disconnect(endpoint)
	case "jetstream-route": integration_jetstream_route(endpoint, os.args[3], os.args[4])
	case "kv": integration_kv(endpoint, os.args[3])
	case "object": integration_object(endpoint, os.args[3])
	case "wss-group":
		assert(len(os.args) == 6 && (os.args[5] == "X25519MLKEM768" || os.args[5] == "X25519"))
		integration_wss_group(os.args[3], os.args[4], os.args[5] == "X25519MLKEM768")
	case "ws-close":
		assert(len(os.args) == 4 || len(os.args) == 5)
		tls: Maybe(nats.TLS_Options)
		if len(os.args) == 5 { tls = nats.TLS_Options{ca_file = os.args[4]} }
		for expected, i in ([5]nats.Error{.Disconnected, .Authentication_Expired, .Authentication_Expired, .Authentication_Expired, .Authentication_Expired}) {
			c: nats.Connection
			ready_events := 0
			nats.set_lifecycle_handler(&c, proc(c: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
				events := (^int)(data)
				if event == .Connected {
					assert(events^ == 0)
					events^ += 1
					assert(c.max_payload == 0)
					assert(nats.publish(c, "test", {1}) == .Payload_Too_Large)
				} else if event == .Lame_Duck {
					assert(c.state == .Ready && events^ == 1)
					events^ += 1
				}
			}, &ready_events)
			assert(nats.connect_urls(&c, {os.args[3]}, auth = nats.Token("loopback"), tls = tls, reconnect = nats.Reconnect_Options{}) == .None)
			wait_for_ready(&c)
			assert(ready_events == 2)
			binding: js.Push_Binding
			if i == 2 {
				assert(js.push_start(&binding, &c, {deliver_subject = "probe.push.ws", idle_heartbeat = 100 * time.Millisecond},
					proc(_: ^nats.Connection, _: nats.Message, _: rawptr) { panic("unexpected push data") },
					proc(_: ^nats.Connection, _: nats.Error, _: rawptr) { panic("push heartbeat timed out while waiting for WebSocket Close") }) == .None)
			}
			flush(&c)
			if i >= 3 { assert(nats.drain(&c, 350 * time.Millisecond) == .None) }
			for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
			assert(c.error == expected, fmt.aprintf("close reason: expected %v, got %v", expected, c.error))
			assert(js.push_stop(&binding) == .None)
			assert(nbio.run() == nil && nbio.num_waiting() == 0)
		}
		fmt.println("PASS: handshake payload barrier and WebSocket close reasons")
		integration_jetstream_messages_ws_reconnect(os.args[3], tls)
		integration_jetstream_consume_ws_shutdown(os.args[3], tls)
	case "bench": benchmark(endpoint)
	case "pq-migration": integration_pq_migration(endpoint, os.args[3], os.args[4])
	case "pq-rotate": integration_pq_rotation(endpoint, os.args[3])
	case "auth":
		assert(len(os.args) == 5 || len(os.args) == 6)
		tls: Maybe(nats.TLS_Options)
		if len(os.args) == 6 { tls = nats.TLS_Options{server_name = "localhost", ca_file = os.args[5], require_x25519_mlkem768 = true} }
		integration_auth(endpoint, os.args[3], os.args[4], tls)
	case "tls":
		assert(len(os.args) == 5)
		integration_tls(endpoint, os.args[3], os.args[4])
	case "tls-info-ldm":
		assert(len(os.args) == 4)
		integration_tls_info_ldm(endpoint, os.args[3])
	case "reconnect":
		assert(len(os.args) == 3 || len(os.args) == 4)
		if len(os.args) == 4 {
			integration_reconnect(endpoint, nats.TLS_Options{ca_file = os.args[3]}, TLS_TEST_TOKEN)
		} else {
			integration_reconnect(endpoint)
		}
	case "discovery":
		assert(len(os.args) == 3 || len(os.args) == 5)
		if len(os.args) == 5 { integration_discovery(endpoint, os.args[3], nats.TLS_Options{ca_file = os.args[4]}) }
		else { integration_discovery(endpoint) }
	case "heartbeat":
		assert(len(os.args) == 4)
		integration_heartbeat(endpoint, os.args[3])
	case: panic("unknown mode")
	}
	assert(nbio.run() == nil)
}

connect :: proc(connection: ^nats.Connection, endpoint: net.Endpoint, tls: Maybe(nats.TLS_Options) = nil, auth: nats.Auth = nil) {
	assert(nats.connect(connection, endpoint, tls = tls, auth = auth) == .None)
	for connection.state != .Ready && connection.state != .Closed {
		assert(nbio.tick(time.Second) == nil)
	}
	assert(connection.state == .Ready, fmt.aprintf("connect: %v", connection.error))
}

close :: proc(connection: ^nats.Connection) {
	nats.close(connection)
	for connection.state != .Closed { assert(nbio.tick(time.Second) == nil) }
	assert(connection.error == .None)
}

flush :: proc(connection: ^nats.Connection) {
	done := false
	assert(nats.flush(connection, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None, "flush failed")
		(^bool)(data)^ = true
	}, &done) == .None)
	assert(nbio.run_until(&done) == nil)
	assert(done)
}
