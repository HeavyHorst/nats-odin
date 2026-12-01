package main

import "../../nats"
import "core:crypto"
import "core:crypto/ed25519"
import "core:encoding/base32"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:os"
import "core:time"

integration_auth :: proc(endpoint: net.Endpoint, mode, fixtures: string) {
	auth, wrong: nats.Auth
	secret, other: []byte
	defer {
		if len(secret) > 0 { crypto.zero_explicit(raw_data(secret), len(secret)); delete(secret) }
		if len(other) > 0 { crypto.zero_explicit(raw_data(other), len(other)); delete(other) }
	}
	switch mode {
	case "user":
		auth = nats.User_Password{"odin", "test\"with\\escape"}
		wrong = nats.User_Password{"odin", "wrong"}
	case "token":
		auth = nats.Token("test\"with\\escape")
		wrong = nats.Token("wrong")
	case "nkey":
		secret = read_fixture(fixtures, "user.seed")
		other = read_fixture(fixtures, "other.seed")
		auth = nats.NKey(string(secret))
		wrong = nats.NKey(string(other))
	case "creds":
		secret = read_fixture(fixtures, "user.creds")
		other = read_fixture(fixtures, "wrong.creds")
		auth = nats.Credentials(string(secret))
		wrong = nats.Credentials(string(other))
	case "jwt":
		secret = read_fixture(fixtures, "user.seed")
		other = read_fixture(fixtures, "user.jwt")
		auth = nats.User_JWT{string(other), string(secret)}
		bad_seed := [58]byte{}
		assert(copy(bad_seed[:], secret) == len(bad_seed))
		bad_seed[32] = 'A' if bad_seed[32] != 'A' else 'B'
		assert_auth(endpoint, nats.User_JWT{string(other), string(bad_seed[:])}, false)
		crypto.zero_explicit(&bad_seed, size_of(bad_seed))
		wrong = nats.User_JWT{"not-a-jwt", string(secret)}
	case: panic("unknown auth mode")
	}
	assert_auth(endpoint, nil, false)
	assert_auth(endpoint, wrong, false)
	assert_auth(endpoint, auth, true)
	if mode == "token" {
		assert_auth(endpoint, nil, true, nats.Client_Options{credentials = proc(data: rawptr) -> nats.Auth {
			return (^nats.Auth)(data)^
		}, user_data = &auth})
	}
	if mode == "jwt" {
		padded: [64]byte
		assert(len(secret) == 58)
		copy(padded[:], secret)
		for i in len(secret)..<len(padded) { padded[i] = '=' }
		seed, decode_err := base32.decode(string(padded[:]))
		assert(decode_err == .None && len(seed) == 36)
		defer delete(seed)
		defer crypto.zero_explicit(raw_data(seed), len(seed))
		defer crypto.zero_explicit(&padded, size_of(padded))
		signer := Test_Signer{jwt = string(other)}
		assert(ed25519.private_key_set_bytes(&signer.key, seed[2:34]))
		defer ed25519.private_key_clear(&signer.key)
		assert_auth(endpoint, nil, true, nats.Client_Options{sign = proc(nonce: string, output: ^[64]byte, data: rawptr) -> (string, string, bool) {
			key := (^Test_Signer)(data)
			ed25519.sign(&key.key, transmute([]byte)nonce, output[:])
			return "", key.jwt, true
		}, user_data = &signer})
	}
	fmt.printf("PASS: %s accepted valid auth and rejected missing and invalid auth\n", mode)
}

Test_Signer :: struct { jwt: string, key: ed25519.Private_Key }

read_fixture :: proc(directory, name: string) -> []byte {
	path := fmt.aprintf("%s/%s", directory, name)
	defer delete(path)
	data, err := os.read_entire_file(path, context.allocator)
	assert(err == nil)
	return data
}

assert_auth :: proc(endpoint: net.Endpoint, auth: nats.Auth, valid: bool, client := nats.Client_Options{}) {
	connection: nats.Connection
	assert(nats.connect(&connection, endpoint, auth = auth, client = client) == .None)
	for connection.state != .Ready && connection.state != .Closed {
		assert(nbio.tick(time.Second) == nil)
	}
	if valid {
		if connection.state != .Ready { panic(fmt.aprintf("auth failed: %v", connection.error)) }
		assert(nats.publish(&connection, "auth.test", nil) == .None)
		flush(&connection)
		close(&connection)
	} else {
		assert(connection.state == .Closed)
		if connection.error != .Authentication { panic(fmt.aprintf("unexpected rejection: %v", connection.error)) }
	}
}
