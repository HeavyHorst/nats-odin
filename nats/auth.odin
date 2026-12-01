package nats

import "core:crypto"
import "core:crypto/ed25519"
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
	signature: [88]byte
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
		encoded, err := base64.encode_into_buf(signature[:], raw_signature[:], base64.ENC_URL_TABLE, {.No_Padding})
		if err != nil { return .Authentication }
		fields.sig = string(encoded)
	} else if seed != "" {
		if nonce == "" || len(fields.jwt) > MAX_IN_CONTROL { return .Authentication }
		public_key: [ed25519.PUBLIC_KEY_SIZE + 3]byte
		if !sign_nonce(seed, nonce, &public_key, signature[:]) { return .Authentication }
		fields.sig = string(signature[:86]) // Unpadded base64url of a 64-byte signature.
		if fields.jwt == "" {
			allocated_key = base32.encode(public_key[:]) // 35 bytes encode without padding.
			fields.nkey = allocated_key
		}
	}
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
sign_nonce :: proc(seed, nonce: string, public_key: ^[35]byte, output: []byte) -> bool {
	// An encoded user seed has two prefix bytes, 32 seed bytes, and a LE CRC.
	if len(seed) != 58 { return false }
	padded: [64]byte
	defer crypto.zero_explicit(&padded, size_of(padded))
	copy(padded[:], seed)
	for index in len(seed)..<len(padded) { padded[index] = '=' }
	raw, err := base32.decode(string(padded[:]))
	if err != .None { return false }
	defer delete(raw)
	defer crypto.zero_explicit(raw_data(raw), len(raw))
	if len(raw) != 36 || raw[0] != 0x95 || raw[1] != 0 { return false }
	if nkey_checksum(raw[:34]) != (u16(raw[34]) | u16(raw[35]) << 8) { return false }
	private_key: ed25519.Private_Key
	defer ed25519.private_key_clear(&private_key)
	if !ed25519.private_key_set_bytes(&private_key, raw[2:34]) { return false }
	public_key[0] = 20 << 3 // NKey user public prefix.
	ed25519.private_key_public_bytes(&private_key, public_key[1:33])
	checksum := nkey_checksum(public_key[:33])
	public_key[33], public_key[34] = byte(checksum), byte(checksum >> 8)
	signature: [ed25519.SIGNATURE_SIZE]byte
	ed25519.sign(&private_key, transmute([]byte)nonce, signature[:])
	encoded, encoding_error := base64.encode_into_buf(output, signature[:], base64.ENC_URL_TABLE, {.No_Padding})
	return encoding_error == nil && len(encoded) == 86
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
