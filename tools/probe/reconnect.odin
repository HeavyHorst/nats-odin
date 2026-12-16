package main

import "../../nats"
import "core:fmt"
import "core:math/rand"
import "core:nbio"
import "core:net"
import "core:time"

integration_reconnect :: proc(primary: net.Endpoint, tls: Maybe(nats.TLS_Options) = nil, auth: nats.Auth = nil) {
	secondary, absent := primary, primary
	secondary.port += 1
	absent.port += 2
	options := nats.Reconnect_Options{max_attempts = 1, wait = 150 * time.Millisecond}
	connection, cancel: nats.Connection
	fallback := [2]net.Endpoint{absent, primary}
	assert(nats.connect(&connection, absent, tls = tls, auth = auth, servers = fallback[:], reconnect = options) == .None)
	wait_for_ready(&connection)
	close(&connection)
	primary_url := fmt.aprintf("%s://localhost:%d", "tls" if tls != nil else "nats", primary.port)
	defer delete(primary_url)
	secondary_url := fmt.aprintf("127.0.0.1:%d/", secondary.port)
	defer delete(secondary_url)
	client: nats.Client_Options
	if tls == nil {
		// Exercise both initial choices deterministically without changing the caller's RNG.
		state := rand.create_u64(42)
		context.random_generator = rand.default_random_generator(&state)
		seen: [2]bool
		shuffled := options
		shuffled.randomize = true
		for i in 0..<16 {
			assert(nats.connect_urls(&connection, {primary_url, secondary_url}, reconnect = shuffled) == .None)
			wait_for_ready(&connection)
			assert(nats.server_count(&connection) == 2 && nats.stats(&connection).reconnects == 0)
			seen[nats.server_info(&connection).endpoint.port - primary.port] = true
			close(&connection)
			if seen[0] && seen[1] { break }
		}
		assert(seen[0] && seen[1])
		fmt.println("PASS: randomized seed selection reached both brokers before reconnect")
		client.max_pending = 4 * 1024 * 1024
		options.buffer_bytes = 2 * 1024 * 1024
	}
	assert(nats.connect_urls(&connection, {primary_url, secondary_url}, tls = tls, auth = auth, reconnect = options, client = client) == .None)
	wait_for_ready(&connection)
	assert(nats.connect(&cancel, secondary, tls = tls, auth = auth, reconnect = options, client = client) == .None)
	wait_for_ready(&cancel)
	assert(nats.server_info(&connection).id != nats.server_info(&cancel).id)
	count := 0
	sid, err := nats.subscribe(&connection, "restore.*", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		count := (^int)(data)
		assert(msg.subject == "restore.test")
		expected := [2]string{"first", "second"}
		assert(count^ < len(expected) && string(msg.data) == expected[count^])
		value, has_header := nats.header_value(msg, "X-Replay")
		assert((has_header && value == "buffered") if count^ == 0 else !has_header)
		count^ += 1
	}, &count, queue = "workers")
	assert(err == .None)
	removed, remove_err := nats.subscribe(&connection, "restore.test", proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("unsubscribed interest was replayed")
	})
	assert(remove_err == .None && nats.unsubscribe(&connection, removed) == .None)
	flush(&connection)
	fmt.println("PRIMARY_READY")
	for connection.state == .Ready { assert(nbio.tick(50 * time.Millisecond) == nil) }
	assert(connection.state == .Reconnecting)
	first := [5]byte{'f', 'i', 'r', 's', 't'}
	assert(nats.publish(&connection, "restore.test", first[:], headers = {{"X-Replay", "buffered"}}) == .None)
	first[0] = 'X'
	assert(nats.publish(&connection, "restore.test", transmute([]byte)string("second")) == .None)
	fill := make([]byte, 900_000)
	defer delete(fill)
	assert(nats.publish(&connection, "restore.pressure.extra", fill) == .None)
	if tls == nil { assert(nats.publish(&connection, "restore.pressure.extra", fill) == .None) }
	assert(nats.publish(&connection, "restore.pressure.extra", fill) == .Backpressure)
	wait_for_ready(&connection)
	assert(nats.server_info(&connection).id == nats.server_info(&cancel).id)
	flush(&connection)
	assert(count == 2)
	assert(nats.unsubscribe(&connection, sid) == .None)
	fmt.println("SECONDARY_READY")
	for cancel.state == .Ready { assert(nbio.tick(50 * time.Millisecond) == nil) }
	assert(cancel.state == .Reconnecting)
	close(&cancel)
	for connection.state != .Closed { assert(nbio.tick(100 * time.Millisecond) == nil) }
	assert(connection.error == .Dial_Failed)
	assert(nbio.run() == nil)
	assert(nbio.num_waiting() == 0)
	fmt.println("PASS: initial fallback, failover, subscription replay, ordered bounded buffering, close, retry exhaustion")
}

wait_for_ready :: proc(c: ^nats.Connection) {
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(50 * time.Millisecond) == nil) }
	assert(c.state == .Ready && c.error == .None)
}

integration_discovery :: proc(primary: net.Endpoint, url := "", tls: Maybe(nats.TLS_Options) = nil) {
	connection, late: nats.Connection
	invalid_urls := []string{"ws://localhost/#fragment", "nats://localhost:65536", "nats://[::1]:0", "nats://:4222", "nats://localhost?", "nats://token@localhost"}
	for invalid in invalid_urls {
		assert(nats.connect_urls(&connection, {invalid}) == .Invalid_Argument)
	}
	seed := fmt.aprintf("nats://127.0.0.1:%d", primary.port)
	defer delete(seed)
	seed_url := url if url != "" else seed
	assert(nats.connect_urls(&connection, {seed_url}, tls = tls) == .None)
	wait_for_ready(&connection)
	assert(nats.server_count(&connection) == 1)
	fmt.println("DISCOVERY_READY")
	for nats.server_count(&connection) < 2 { assert(nbio.tick(50 * time.Millisecond) == nil) }
	assert(nats.connect_urls(&late, {seed_url}, tls = tls) == .None)
	wait_for_ready(&late)
	assert(nats.server_count(&late) >= 2)
	close(&late)
	count := 0
	_, err := nats.subscribe(&connection, "reply.odin", on_reply, &count)
	assert(err == .None)
	flush(&connection)
	fmt.println("DISCOVERY_LEARNED")
	for connection.state == .Ready { assert(nbio.tick(50 * time.Millisecond) == nil) }
	wait_for_ready(&connection)
	assert(nats.publish(&connection, "reply.odin", nil) == .None)
	flush(&connection)
	assert(count == 1)
	close(&connection)
	fmt.println("PASS: cluster INFO discovery on startup and asynchronously, then failover to an unconfigured server")
}
