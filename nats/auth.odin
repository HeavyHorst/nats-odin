package nats

import "core:crypto"
import "core:crypto/ed25519"
import "core:crypto/mldsa"
import "core:encoding/base32"
import "core:encoding/base64"
import "core:encoding/json"
import "core:strings"

Auth :: union { User_Password, Token, NKey, User_JWT, Credentials }
User_Password :: struct { user, password: string }
Token :: distinct string
NKey :: distinct string // Encoded user seed, not the public key.
User_JWT :: struct { jwt, seed: string }
Credentials :: distinct string // Contents of an nsc-generated .creds file.

@(private)
Connect_Fields :: struct {
	verbose, pedantic, tls_required: bool,
	headers, no_responders: bool `json:",omitempty"`,
	lang: string,
	name: string `json:",omitempty"`,
	echo: bool,
	protocol: int,
	user: string `json:",omitempty"`,
	pass: string `json:",omitempty"`,
	auth_token: string `json:",omitempty"`,
	nkey: string `json:",omitempty"`,
	jwt: string `json:",omitempty"`,
	sig: string `json:",omitempty"`,
}

@(private)
send_connect :: proc(connection: ^Connection, nonce: string) -> Error {
	fields := Connect_Fields{lang = "odin", name = connection.options.name, echo = !connection.options.no_echo, tls_required = connection.tls != nil}
	fields.headers, fields.no_responders = connection.headers, connection.headers
	fields.protocol = 1 // Updated limits are independent of server discovery.
	auth_value := connection.auth
	if connection.options.credentials != nil {
		auth_value = connection.options.credentials(connection.options.user_data)
		if connection.state == .Closing { return .Cancelled }
	}
	allocated_key: string
	defer delete(allocated_key)
	seed: string
	signature: string
	defer delete(signature)
	switch auth in auth_value {
	case User_Password:
		if auth.user == "" || len(auth.user) + len(auth.password) > MAX_IN_CONTROL { return .Authentication }
		fields.user, fields.pass = auth.user, auth.password
	case Token:
		if auth == "" || len(auth) > MAX_IN_CONTROL { return .Authentication }
		fields.auth_token = string(auth)
	case NKey:
		seed = string(auth)
		if seed == "" { return .Authentication }
	case User_JWT:
		fields.jwt, seed = auth.jwt, auth.seed
		if fields.jwt == "" || seed == "" { return .Authentication }
	case Credentials:
		fields.jwt, seed = credential_fields(string(auth))
		if fields.jwt == "" || seed == "" { return .Authentication }
	case:
	}
	if connection.options.sign != nil {
		if nonce == "" { return .Authentication }
		raw_signature: [64]byte
		key, jwt, ok := connection.options.sign(nonce, &raw_signature, connection.options.user_data)
		if connection.state == .Closing { return .Cancelled }
		if !ok || (key == "" && jwt == "") || len(key) > MAX_CONTROL || len(jwt) > MAX_IN_CONTROL { return .Authentication }
		fields.nkey, fields.jwt = key, jwt
		signature = base64.encode(raw_signature[:], base64.ENC_URL_TABLE, options = {.No_Padding})
	} else if seed != "" {
		if nonce == "" || len(fields.jwt) > MAX_IN_CONTROL { return .Authentication }
		allocated_key, signature = sign_nonce(seed, nonce, fields.jwt == "")
		if signature == "" { return .Authentication }
		fields.nkey = strings.trim_right(allocated_key, "=")
	}
	fields.sig = signature
	encoded, err := json.marshal(fields)
	if err != nil { return .IO }
	authenticated := auth_value != nil || connection.options.sign != nil
	defer delete(encoded)
	defer if authenticated { crypto.zero_explicit(raw_data(encoded), len(encoded)) }
	if len(encoded) > MAX_IN_CONTROL { return .Authentication }
	return enqueue(connection, "CONNECT ", encoded, "\r\nPING\r\n", sensitive = authenticated)
}

@(private)
credential_fields :: proc(contents: string) -> (jwt, seed: string) {
	if len(contents) > MAX_IN_CONTROL * 2 { return }
	lines := contents
	for line in strings.split_lines_iterator(&lines) {
		marker := strings.trim_space(line)
		if marker != "-----BEGIN NATS USER JWT-----" && marker != "-----BEGIN USER NKEY SEED-----" { continue }
		value, present := strings.split_lines_iterator(&lines)
		end, ended := strings.split_lines_iterator(&lines)
		if !present || !ended { return "", "" }
		if marker == "-----BEGIN NATS USER JWT-----" {
			if jwt != "" || strings.trim_space(end) != "------END NATS USER JWT------" { return "", "" }
			jwt = strings.trim_space(value)
		} else {
			if seed != "" || strings.trim_space(end) != "------END USER NKEY SEED------" { return "", "" }
			seed = strings.trim_space(value)
		}
	}
	return
}

@(private)
sign_nonce :: proc(seed, nonce: string, include_key: bool) -> (public_key, signature: string) {
	// User seeds contain a 2- or 4-byte header, 32 seed bytes and a LE CRC.
	if len(seed) != 58 && len(seed) != 61 { return }
	padded: [64]byte
	defer crypto.zero_explicit(&padded, size_of(padded))
	copy(padded[:], seed)
	for index in len(seed)..<len(padded) { padded[index] = '=' }
	raw, err := base32.decode(string(padded[:]))
	if err != .None { return }
	defer delete(raw)
	defer crypto.zero_explicit(raw_data(raw), len(raw))
	if len(raw) != len(seed) * 5 / 8 { return }
	// Reject nonzero spare bits in the final unpadded Base32 character.
	spare := uint(len(seed) * 5 % 8)
	if base32.DEC_TABLE[seed[len(seed)-1]] & ((1 << spare) - 1) != 0 { return }
	n := len(raw) - 2
	if nkey_checksum(raw[:n]) != (u16(raw[n]) | u16(raw[n+1]) << 8) { return }
	msg := transmute([]byte)nonce
	if len(raw) == 36 {
		if raw[0] != 0x95 || raw[1] != 0 { return }
		key: ed25519.Private_Key
		defer ed25519.private_key_clear(&key)
		if !ed25519.private_key_set_bytes(&key, raw[2:n]) { return }
		sig: [ed25519.SIGNATURE_SIZE]byte
		ed25519.sign(&key, msg, sig[:])
		signature = base64.encode(sig[:], base64.ENC_URL_TABLE, options = {.No_Padding})
		if include_key {
			pub: [ed25519.PUBLIC_KEY_SIZE + 3]byte
			pub[0] = 20 << 3
			ed25519.private_key_public_bytes(&key, pub[1:33])
			public_key = encode_public_key(pub[:])
		}
		return
	}
	// SUPQ<parameter> occupies 25 bits; the remaining seven must be zero.
	if raw[0] != 0x95 || raw[1] != 0x1f || raw[2] > 15 || raw[3] & 0x7f != 0 { return }
	param := raw[2] << 1 | raw[3] >> 7
	params: mldsa.Parameters
	switch param {
	case 26: params = .ML_DSA_44 // SUPQ2
	case 27: params = .ML_DSA_65 // SUPQ3
	case 29: params = .ML_DSA_87 // SUPQ5
	case: return
	}
	key: mldsa.Private_Key
	defer mldsa.private_key_clear(&key)
	if !mldsa.private_key_set_bytes(&key, params, raw[4:n]) { return }
	sig := make([]byte, mldsa.signature_size(&key))
	defer delete(sig)
	ctx := "NATS client auth nonce v1"
	if !mldsa.sign(&key, transmute([]byte)ctx, msg, sig) { return }
	signature = base64.encode(sig, base64.ENC_URL_TABLE, options = {.No_Padding})
	if include_key {
		pub := make([]byte, 3 + mldsa.PUBLIC_KEY_SIZES[params] + 2)
		defer delete(pub)
		pub[0], pub[1], pub[2] = 0xa3, 0xe1, param << 4 // UPQ<parameter>, full key.
		mldsa.private_key_public_bytes(&key, pub[3:len(pub)-2])
		public_key = encode_public_key(pub)
	}
	return
}

@(private)
encode_public_key :: proc(pub: []byte) -> string {
	n := len(pub) - 2
	checksum := nkey_checksum(pub[:n])
	pub[n], pub[n+1] = byte(checksum), byte(checksum >> 8)
	return base32.encode(pub)
}

@(private)
nkey_checksum :: proc(data: []byte) -> u16 {
	// CRC-16/XMODEM, polynomial 0x1021, initial value zero.
	crc: u16
	for value in data {
		crc ~= u16(value) << 8
		for _ in 0..<8 { crc = (crc << 1) ~ (0x1021 if crc & 0x8000 != 0 else 0) }
	}
	return crc
}
