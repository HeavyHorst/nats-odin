package main

import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

TLS_TEST_TOKEN :: nats.Token("local-tls-test")

integration_tls :: proc(endpoint: net.Endpoint, mode, directory: string) {
	ca := fmt.aprintf("%s/ca.pem", directory)
	defer delete(ca)
	options := nats.TLS_Options{server_name = "localhost", ca_file = ca, handshake_first = mode == "first"}
	if mode == "legacy-openssl" {
		c: nats.Connection
		options.require_x25519_mlkem768 = true
		assert(nats.connect(&c, endpoint, tls = options, auth = TLS_TEST_TOKEN) == .TLS)
		assert(c.state == .Idle && nbio.num_waiting() == 0)
		options.require_x25519_mlkem768 = false
		connect(&c, endpoint, options, TLS_TEST_TOKEN)
		flush(&c)
		close(&c)
		fmt.println("PASS: local OpenSSL rejected hybrid TLS before dialing; default TLS still works")
		return
	}
	if mode == "classical" {
		strict := options
		strict.require_x25519_mlkem768 = true
		assert_tls_error(endpoint, strict, .TLS)
		integration(endpoint, options, TLS_TEST_TOKEN)
		fmt.println("PASS: X25519-only broker rejected in hybrid mode and accepted by default")
		return
	}
	options.require_x25519_mlkem768 = mode == "hybrid"
	if mode == "plain" {
		assert_tls_error(endpoint, options, .TLS)
		fmt.println("PASS: TLS client did not fall back to plaintext")
		return
	}
	if mode == "mutual" {
		assert_tls_error(endpoint, options, .TLS)
		options.certificate_file = fmt.aprintf("%s/client.pem", directory)
		options.private_key_file = fmt.aprintf("%s/client.key", directory)
		defer delete(options.certificate_file)
		defer delete(options.private_key_file)
		integration(endpoint, options, TLS_TEST_TOKEN)
	} else {
		wrong_name := options
		wrong_name.server_name = "wrong.invalid"
		assert_tls_error(endpoint, wrong_name, .TLS)
		untrusted := options
		untrusted.ca_file = ""
		assert_tls_error(endpoint, untrusted, .TLS)
		if mode == "info" {
			assert_tls_error(endpoint, nil, .Unsupported_Server)
			ip := options
			ip.server_name = "127.0.0.1"
			connection: nats.Connection
			connect(&connection, endpoint, ip, TLS_TEST_TOKEN)
			close(&connection)
		}
		integration(endpoint, options, TLS_TEST_TOKEN)
		if mode == "info" { integration_request(endpoint, options, TLS_TEST_TOKEN) }
	}
	fmt.printf("PASS: TLS %s accepted the valid identity and rejected invalid peers\n", mode)
}

integration_wss_group :: proc(url, ca: string, hybrid: bool) {
	c: nats.Connection
	options := nats.TLS_Options{ca_file = ca, require_x25519_mlkem768 = true}
	assert(nats.connect_urls(&c, {url}, tls = options, reconnect = nats.Reconnect_Options{}) == .None)
	if !hybrid {
		for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Second) == nil) }
		assert(c.state == .Closed && c.error == .TLS)
		options.require_x25519_mlkem768 = false
		assert(nats.connect_urls(&c, {url}, tls = options, reconnect = nats.Reconnect_Options{}) == .None)
	}
	wait_for_ready(&c)
	flush(&c)
	close(&c)
	fmt.println("PASS: strict WSS accepted X25519MLKEM768" if hybrid else "PASS: X25519-only WSS rejected in strict mode and accepted by default")
}

integration_tls_info_ldm :: proc(endpoint: net.Endpoint, ca: string) {
	connection: nats.Connection
	events := 0
	nats.set_lifecycle_handler(&connection, proc(c: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
		if event == .Lame_Duck {
			assert(c.state == .Ready)
			(^int)(data)^ += 1
		}
	}, &events)
	connect(&connection, endpoint, nats.TLS_Options{ca_file = ca})
	assert(events == 0, "cleartext INFO must not trigger Lame Duck after TLS")
	flush(&connection)
	assert(events == 1, "verified INFO must trigger Lame Duck exactly once")
	close(&connection)
	fmt.println("PASS: INFO-first TLS ignores cleartext ldm and accepts verified ldm once")
}

assert_tls_error :: proc(endpoint: net.Endpoint, tls: Maybe(nats.TLS_Options), expected: nats.Error) {
	connection: nats.Connection
	assert(nats.connect(&connection, endpoint, tls = tls, auth = TLS_TEST_TOKEN) == .None)
	for connection.state != .Ready && connection.state != .Closed {
		assert(nbio.tick(time.Second) == nil)
	}
	assert(connection.state == .Closed)
	if connection.error != expected { panic(fmt.aprintf("expected %v, got %v", expected, connection.error)) }
}
