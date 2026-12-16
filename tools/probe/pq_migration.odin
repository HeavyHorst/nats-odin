package main

import "../../nats"
import "core:crypto"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:strconv"
import "core:time"

integration_pq_migration :: proc(endpoint: net.Endpoint, directory, stage: string) {
	step, ok := strconv.parse_int(stage)
	assert(ok && 0 <= step && step <= 8)
	ca := fmt.aprintf("%s/ca.pem", directory)
	defer delete(ca)
	tls := nats.TLS_Options{server_name = "localhost", ca_file = ca, require_x25519_mlkem768 = true}
	for user in ([2]string{"u", "s"}) {
		// Check the deployed credentials as well as each earlier generation.
		for generation in ([3]int{0, 5, 6}) {
			if generation > step { break }
			name := fmt.aprintf("%d-%s.creds", generation, user)
			defer delete(name)
			secret := read_fixture(directory, name)
			defer delete(secret)
			defer crypto.zero_explicit(raw_data(secret), len(secret))
			valid := generation == 6 || (generation == 5 && step < 8) || (generation == 0 && step < 7)
			fmt.printf("step %d: %s expect %s\n", step, name, "accept" if valid else "reject")
			assert_auth(endpoint, nats.Credentials(string(secret)), valid, tls, scoped = user == "s")
		}
	}
	fmt.printf("PASS: migration step %d, regular and scoped users\n", step)
}

integration_pq_rotation :: proc(endpoint: net.Endpoint, directory: string) {
	ca := fmt.aprintf("%s/ca.pem", directory)
	defer delete(ca)
	tls := nats.TLS_Options{server_name = "localhost", ca_file = ca, require_x25519_mlkem768 = true}
	Source :: struct { directory: string, secret: []byte, calls: int }
	source := Source{directory = directory}
	defer delete(source.secret)
	defer crypto.zero_explicit(raw_data(source.secret), len(source.secret))
	client := nats.Client_Options{user_data = &source, credentials = proc(data: rawptr) -> nats.Auth {
		s := (^Source)(data)
		if len(s.secret) > 0 {
			crypto.zero_explicit(raw_data(s.secret), len(s.secret))
			delete(s.secret)
		}
		s.secret = read_fixture(s.directory, "current.creds")
		s.calls += 1
		return nats.Credentials(string(s.secret))
	}}
	c: nats.Connection
	reconnect := nats.Reconnect_Options{max_attempts = 40, wait = 100 * time.Millisecond}
	assert(nats.connect(&c, endpoint, tls = tls, client = client, reconnect = reconnect) == .None)
	wait_for_ready(&c)
	assert(source.calls == 1)
	replies := 0
	_, err := nats.subscribe(&c, "reply.odin", on_reply, &replies)
	assert(err == .None)
	flush(&c)
	fmt.println("ROTATION_READY")
	for c.state == .Ready { assert(nbio.tick(50 * time.Millisecond) == nil) }
	wait_for_ready(&c)
	assert(source.calls == 2)
	assert(nats.publish(&c, "reply.odin", nil) == .None)
	flush(&c)
	assert(replies == 1)
	close(&c)
	fmt.println("PASS: credentials callback switched from Ed25519 to ML-DSA on reconnect and restored the subscription")
}
