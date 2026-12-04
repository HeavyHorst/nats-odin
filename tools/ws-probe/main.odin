package main

import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:os"
import "core:time"

main :: proc() {
	assert(len(os.args) >= 3 && len(os.args) <= 5, "usage: ws-probe MODE URL [PROXY_PATH [CA_FILE]]")
	mode, url := os.args[1], os.args[2]
	client := nats.Client_Options{compression = mode != "plain"}
	if len(os.args) >= 4 { client.proxy_path = os.args[3] }
	tls: Maybe(nats.TLS_Options)
	if len(os.args) == 5 { tls = nats.TLS_Options{ca_file = os.args[4]} }
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	assert(nats.connect_urls(&c, {url}, reconnect = nats.Reconnect_Options{}, client = client, tls = tls) == .None)
	if mode == "protocol" {
		for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
		assert(nats.last_error(&c) == .Protocol, fmt.tprintf("expected .Protocol, got %v", nats.last_error(&c)))
	} else {
		for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
		assert(c.state == .Ready, fmt.tprintf("handshake: %v", nats.last_error(&c)))
		if mode == "peer" {
			for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
			assert(nats.last_error(&c) == .Disconnected)
		} else {
			seen := 0
			_, err := nats.subscribe(&c, "ws.probe", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
				assert(len(msg.data) == 1024 * 1024)
				seen := (^int)(data)
				for b in msg.data { assert(b == byte('A' + seen^)) }
				seen^ += 1
			}, &seen)
			assert(err == .None)
			if mode == "burst" {
				wait_deliveries(&c, &seen, 2)
			} else {
				payload := make([]byte, 1024 * 1024)
				defer delete(payload)
				for i in 0..<2 {
					for &b in payload { b = byte('A' + i) }
					assert(nats.publish(&c, "ws.probe", payload) == .None)
					wait_deliveries(&c, &seen, i + 1)
				}
			}
			nats.close(&c)
			for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
		}
	}
	assert(nbio.run() == nil && nbio.num_waiting() == 0)
	fmt.printf("PASS: %s %s\n", mode, url)
}

wait_deliveries :: proc(c: ^nats.Connection, seen: ^int, want: int) {
	flushed := false
	assert(nats.flush(c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None, fmt.tprintf("flush: %v", err))
		(^bool)(data)^ = true
	}, &flushed) == .None)
	for !flushed && c.state == .Ready { assert(nbio.tick(time.Millisecond) == nil) }
	assert(flushed && seen^ == want)
}
