package nats

import wire "wswire"
import "core:crypto"
import "core:crypto/legacy/sha1"
import "core:encoding/base64"
import "core:strings"
import "core:unicode/utf8"

WS_MAX_UPGRADE :: 8 * 1024
WS_MAX_FRAME_PAYLOAD :: 2 * 1024 * 1024
WS_MAX_FRAME_HEADER :: 14 // Includes the four-byte client mask.
@(private) WS_DEFLATE_OFFER :: "permessage-deflate; server_no_context_takeover; client_no_context_takeover"

// The HTTP upgrade is independent of TCP/TLS. Start a new upgrade for each socket.
WS_Upgrade :: struct {
	phase: enum { Idle, Waiting, Done, Failed },
	expected: [28]byte,
	header: [WS_MAX_UPGRADE]byte,
	used: int,
	offered_compression, compression: bool,
}

// Build an HTTP/1.1 upgrade in dst, with a fresh challenge. authority is the
// Host header (including any port); target is the escaped path and optional
// query, or empty for "/". No subprotocols are offered.
ws_upgrade_request :: proc(upgrade: ^WS_Upgrade, dst: []byte, authority: string, target := "", compression := false) -> ([]byte, Error) {
	start :: "GET "
	host :: " HTTP/1.1\r\nHost: "
	key_header :: "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: "
	ending :: "\r\n\r\n"
	extension := "\r\nSec-WebSocket-Extensions: " + WS_DEFLATE_OFFER if compression else ""
	key_size :: 24
	target := "/" if target == "" else target
	if len(authority) == 0 || len(authority) > WS_MAX_UPGRADE || len(target) > WS_MAX_UPGRADE || target[0] != '/' {
		return nil, .Invalid_Argument
	}
	for i in 0..<len(authority) {
		b := authority[i]
		if !ws_uri_unreserved(b) && strings.index_byte(":[]%", b) < 0 { return nil, .Invalid_Argument }
	}
	for i in 0..<len(target) {
		b := target[i]
		if !ws_uri_unreserved(b) && strings.index_byte("!$&'()*+,;=:@/?%", b) < 0 { return nil, .Invalid_Argument }
	}
	size := len(start) + len(target) + len(host) + len(authority) + len(key_header) + key_size + len(extension) + len(ending)
	if size > WS_MAX_UPGRADE { return nil, .Invalid_Argument }
	if len(dst) < size { return nil, .Backpressure }
	challenge: [16]byte
	key: [key_size]byte
	crypto.rand_bytes(challenge[:])
	_, err := base64.encode_into_buf(key[:], challenge[:])
	assert(err == nil)
	upgrade.used, upgrade.phase = 0, .Waiting
	upgrade.offered_compression, upgrade.compression = compression, false
	ws_accept_key(&upgrade.expected, key[:])
	offset := 0
	parts := [?]string{start, target, host, authority, key_header, string(key[:]), extension, ending}
	for part in parts {
		offset += copy(dst[offset:], part)
	}
	return dst[:size], .None
}

@(private)
ws_uri_unreserved :: proc(b: byte) -> bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || strings.index_byte("-._~", b) >= 0
}

@(private)
ws_accept_key :: proc(dst: ^[28]byte, key: []byte) {
	guid: string : "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	ctx: sha1.Context
	digest: [sha1.DIGEST_SIZE]byte
	sha1.init(&ctx)
	sha1.update(&ctx, key)
	sha1.update(&ctx, transmute([]byte)guid)
	sha1.final(&ctx, digest[:])
	_, err := base64.encode_into_buf(dst[:], digest[:])
	assert(err == nil)
}

// Consume at most the HTTP response header. On success feed input[consumed:]
// to the frame decoder. done=false without an error means more bytes are needed.
ws_upgrade_consume :: proc(upgrade: ^WS_Upgrade, input: []byte) -> (consumed: int, done: bool, err: Error) {
	if upgrade.phase != .Waiting { return 0, false, .Invalid_State }
	for b, i in input {
		upgrade.header[upgrade.used] = b
		upgrade.used += 1
		if upgrade.used >= 4 && string(upgrade.header[upgrade.used-4:upgrade.used]) == "\r\n\r\n" {
			if !ws_valid_upgrade(upgrade, string(upgrade.header[:upgrade.used-2])) {
				upgrade.phase = .Failed
				return i + 1, false, .Protocol
			}
			upgrade.phase = .Done
			return i + 1, true, .None
		}
		if upgrade.used == len(upgrade.header) {
			upgrade.phase = .Failed
			return i + 1, false, .Protocol
		}
	}
	return len(input), false, .None
}

@(private)
ws_valid_upgrade :: proc(state: ^WS_Upgrade, header: string) -> bool {
	header := header
	status, ok := strings.split_iterator(&header, "\r\n")
	if !ok || !strings.has_prefix(status, "HTTP/1.1 101 ") || !ws_valid_field_value(status) { return false }
	upgrade, connection, accept, compression: bool
	for line in strings.split_iterator(&header, "\r\n") {
		colon := strings.index_byte(line, ':')
		if colon <= 0 { return false }
		name, value := line[:colon], line[colon+1:]
		for i in 0..<len(name) {
			b := name[i]
			if !ws_uri_unreserved(b) && strings.index_byte("!#$%&'*+^`|", b) < 0 { return false }
		}
		if !ws_valid_field_value(value) { return false }
		switch {
		case strings.equal_fold(name, "Upgrade"):
			upgrade |= ws_has_token(value, "websocket")
		case strings.equal_fold(name, "Connection"):
			connection |= ws_has_token(value, "upgrade")
		case strings.equal_fold(name, "Sec-WebSocket-Accept"):
			if accept || strings.trim(value, " \t") != string(state.expected[:]) { return false }
			accept = true
		case strings.equal_fold(name, "Sec-WebSocket-Extensions"):
			if !state.offered_compression || compression || !ws_valid_deflate_response(value) { return false }
			compression = true
		case strings.equal_fold(name, "Sec-WebSocket-Protocol"):
			return false
		}
	}
	if !upgrade || !connection || !accept { return false }
	state.compression = compression
	return true
}

@(private)
ws_valid_deflate_response :: proc(value: string) -> bool {
	value := value
	name, ok := strings.split_by_byte_iterator(&value, ';')
	if !ok || !strings.equal_fold(strings.trim(name, " \t"), "permessage-deflate") { return false }
	server, client, window: bool
	// Split explicitly so an empty or trailing parameter is also rejected.
	for {
		end := strings.index_byte(value, ';')
		param := strings.trim(value[:len(value) if end < 0 else end], " \t")
		switch {
		case !server && strings.equal_fold(param, "server_no_context_takeover"): server = true
		case !client && strings.equal_fold(param, "client_no_context_takeover"): client = true
		case !window:
			equal := strings.index_byte(param, '=')
			if equal < 0 || !strings.equal_fold(strings.trim(param[:equal], " \t"), "server_max_window_bits") { return false }
			if !ws_valid_window_bits(strings.trim(param[equal+1:], " \t")) { return false }
			// RFC 7692 allows keeping the full 32 KiB receive window.
			window = true
		case:
			return false
		}
		if end < 0 { break }
		value = value[end+1:]
	}
	return server
}

@(private)
ws_valid_window_bits :: proc(value: string) -> bool {
	quoted := len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"'
	digits := value[1:len(value)-1] if quoted else value
	// HTTP quoted-pairs remove a backslash before the escaped byte. After
	// unescaping, only one or two decimal digits with no leading zero are legal.
	bits, count := 0, 0
	for i := 0; i < len(digits); i += 1 {
		if quoted && digits[i] == '\\' { i += 1 }
		if i == len(digits) || digits[i] < '0' || digits[i] > '9' || count == 2 { return false }
		if count == 0 && digits[i] == '0' { return false }
		bits = bits * 10 + int(digits[i] - '0')
		count += 1
	}
	return bits >= 8 && bits <= 15
}

@(private)
ws_valid_field_value :: proc(s: string) -> bool {
	for i in 0..<len(s) {
		if s[i] < ' ' && s[i] != '\t' || s[i] == 0x7f { return false }
	}
	return true
}

@(private)
ws_has_token :: proc(value, token: string) -> bool {
	value := value
	for item in strings.split_by_byte_iterator(&value, ',') {
		part := strings.trim(item, " \t")
		if len(part) != len(token) { continue }
		i := 0
		for i < len(token) {
			b := part[i]
			if b >= 'A' && b <= 'Z' { b += 'a' - 'A' }
			if b != token[i] { break }
			i += 1
		}
		if i == len(token) { return true }
	}
	return false
}

WS_Opcode :: enum byte { Continuation = 0, Binary = 2, Close = 8, Ping = 9, Pong = 10 }
WS_Frame :: struct {
	opcode: WS_Opcode,
	final, compressed: bool,
	payload: []byte,
	close_code: u16, // Zero for non-close frames or when no code is present.
}

// Each call emits one final, masked client frame (Binary/Ping/Pong/Close).
// Payload may be staged at dst[WS_MAX_FRAME_HEADER:] for in-place framing.
ws_encode_frame :: proc(dst, payload: []byte, opcode := WS_Opcode.Binary, compressed := false, limit := WS_MAX_FRAME_PAYLOAD) -> ([]byte, Error) {
	if compressed && opcode != .Binary { return nil, .Invalid_Argument }
	#partial switch opcode {
	case .Binary:
		if len(payload) > limit { return nil, .Payload_Too_Large }
	case .Ping, .Pong, .Close:
		if len(payload) > 125 || opcode == .Close && !ws_valid_close(payload) { return nil, .Invalid_Argument }
	case:
		return nil, .Invalid_Argument
	}
	size := len(payload)
	header_size := 2 if size <= 125 else 4 if size <= 65535 else 10
	if len(dst) < header_size + 4 + size { return nil, .Backpressure }
	key: [4]byte
	crypto.rand_bytes(key[:])
	mask_key := transmute(u32)key
	header, used := wire.writeFrameHeader({fin = true, rsv1 = compressed, opcode = wire.opcode(opcode), mask = true, payloadLength = u64(size), maskKey = u32(key[0]) | u32(key[1]) << 8 | u32(key[2]) << 16 | u32(key[3]) << 24})
	copy(dst[:used], header[:used])
	copy(dst[used:used+size], payload)
	when ODIN_ENDIAN == .Little { wire.mask(dst[used:used+size], mask_key) }
	else { wire.maskSimple(dst[used:used+size], 0, key) }
	return dst[:used + size], .None
}

WS_Decoder :: struct {
	buffer: []byte,
	header: [10]byte,
	header_used: int,
	payload_used, payload_size: u64,
	header_ready, fragmented, stopped, stream: bool,
	compression, compressed_message: bool,
}

// Borrow scratch for the lifetime of the decoder. Its length sets the frame
// limit, capped at WS_MAX_FRAME_PAYLOAD. Reinitialize on a new socket.
ws_decoder_init :: proc(decoder: ^WS_Decoder, scratch: []byte, stream := false) {
	decoder^ = {buffer = scratch[:min(len(scratch), WS_MAX_FRAME_PAYLOAD)], stream = stream}
}

// Consume at most one server frame. Iterate over input[consumed:] after each
// complete frame; when incomplete all input was consumed. Frame payloads
// borrow scratch until the next decode call; scratch must not overlap input.
// In stream mode, done also marks a borrowed binary chunk, and final marks
// the last chunk of a final frame. Only control payloads use scratch.
// When compression is negotiated, compressed marks wire bytes (including
// continuation chunks) that share one inflate state through final.
// Answer Ping with Pong carrying the same payload. Echo Close (unless already
// sent) and shut down. A returned Close or a decode error ends this decoder.
ws_decode_frame :: proc(decoder: ^WS_Decoder, input: []byte) -> (consumed: int, frame: WS_Frame, done: bool, err: Error) {
	if decoder.stopped { return 0, {}, false, .Invalid_State }
	defer if err != .None { decoder.stopped = true }
	if !decoder.header_ready {
		if decoder.header_used < 2 {
			consumed = copy(decoder.header[decoder.header_used:2], input)
			decoder.header_used += consumed
			if decoder.header_used < 2 { return }
		}
		b0, b1 := decoder.header[0], decoder.header[1]
		if b0 & 0x30 != 0 || b1 & 0x80 != 0 { return consumed, {}, false, .Protocol }
		opcode, final := WS_Opcode(b0 & 0x0f), b0 & 0x80 != 0
		rsv1 := b0 & 0x40 != 0
		if rsv1 && (opcode != .Binary || !decoder.compression) { return consumed, {}, false, .Protocol }
		size := u64(b1)
		switch opcode {
		case .Binary:
			if decoder.fragmented { return consumed, {}, false, .Protocol }
		case .Continuation:
			if !decoder.fragmented { return consumed, {}, false, .Protocol }
		case .Close, .Ping, .Pong:
			if !final || size > 125 || opcode == .Close && size == 1 { return consumed, {}, false, .Protocol }
		case:
			return consumed, {}, false, .Protocol
		}
		header_size := 2
		if size >= 126 {
			header_size = 4 if size == 126 else 10
			n := copy(decoder.header[decoder.header_used:header_size], input[consumed:])
			decoder.header_used += n
			consumed += n
			if decoder.header_used < header_size { return }
		}
		header, _, header_err := wire.readFrameHeader(decoder.header[:header_size])
		if header_err != .None { return consumed, {}, false, .Protocol }
		size = header.payloadLength
		if opcode == .Binary { decoder.compressed_message = rsv1 }
		if (!decoder.stream || opcode >= .Close) && size > u64(len(decoder.buffer)) { return consumed, {}, false, .Payload_Too_Large }
		decoder.payload_size = size
		decoder.header_ready = true
	}
	b0 := decoder.header[0]
	opcode := WS_Opcode(b0 & 0x0f)
	n := int(min(u64(len(input) - consumed), decoder.payload_size - decoder.payload_used))
	chunk := input[consumed:consumed+n]
	stream := decoder.stream && opcode < .Close
	compressed := opcode < .Close && decoder.compressed_message
	if !stream { copy(decoder.buffer[int(decoder.payload_used):], chunk) }
	decoder.payload_used += u64(n)
	consumed += n
	if decoder.payload_used < decoder.payload_size {
		if stream && n != 0 { return consumed, {opcode = opcode, payload = chunk, compressed = compressed}, true, .None }
		return
	}
	frame = {opcode = opcode, final = b0 & 0x80 != 0, compressed = compressed, payload = chunk if stream else decoder.buffer[:int(decoder.payload_size)]}
	switch frame.opcode {
	case .Binary, .Continuation:
		decoder.fragmented = !frame.final
	case .Close:
		if !ws_valid_close(frame.payload) { return consumed, {}, false, .Protocol }
		if len(frame.payload) >= 2 { frame.close_code = u16(frame.payload[0]) << 8 | u16(frame.payload[1]) }
		decoder.stopped = true
	case .Ping, .Pong:
	}
	decoder.header_used, decoder.payload_used, decoder.header_ready = 0, 0, false
	return consumed, frame, true, .None
}

@(private)
ws_valid_close :: proc(payload: []byte) -> bool {
	if len(payload) == 0 { return true }
	if len(payload) == 1 { return false }
	code := u16(payload[0]) << 8 | u16(payload[1])
	if !(code >= 1000 && code <= 1003 || code >= 1007 && code <= 1014 || code >= 3000 && code <= 4999) { return false }
	return utf8.valid_string(string(payload[2:]))
}
