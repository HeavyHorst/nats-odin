package nats

import "core:encoding/base64"
import "core:fmt"
import "core:strings"
import "core:testing"

@(test)
test_ws_upgrade :: proc(t: ^testing.T) {
	sample_key: string : "dGhlIHNhbXBsZSBub25jZQ=="
	sample_accept :: "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
	expected: [28]byte
	ws_accept_key(&expected, transmute([]byte)sample_key)
	testing.expect_value(t, string(expected[:]), sample_accept)

	upgrade: WS_Upgrade
	dst: [512]byte
	_, err := ws_upgrade_request(&upgrade, dst[:], "example.test\r\nX: y")
	testing.expect_value(t, err, .Invalid_Argument)
	_, err = ws_upgrade_request(&upgrade, dst[:], "example.test", "/hello#fragment")
	testing.expect_value(t, err, .Invalid_Argument)
	_, err = ws_upgrade_request(&upgrade, dst[:4], "example.test")
	testing.expect_value(t, err, .Backpressure)
	request, request_err := ws_upgrade_request(&upgrade, dst[:], "[::1]:443", "/proxy%20path?q=x")
	if !testing.expect_value(t, request_err, .None) { return }
	prefix :: "GET /proxy%20path?q=x HTTP/1.1\r\nHost: [::1]:443\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: "
	if !testing.expect(t, strings.has_prefix(string(request), prefix) && strings.has_suffix(string(request), "\r\n\r\n")) { return }
	key := request[len(prefix):len(request)-4]
	testing.expect_value(t, len(key), 24)
	nonce, decode_err := base64.decode(string(key))
	defer delete(nonce)
	testing.expect(t, decode_err == nil && len(nonce) == 16)
	ws_accept_key(&expected, key)
	response_buf: [512]byte
	response := fmt.bprintf(response_buf[:], "HTTP/1.1 101 Switching Protocols\r\nuPgRaDe: WebSocket\r\nConnection: Keep-Alive, upGRADE\r\nSec-WebSocket-Accept: \t%s \r\n\r\n\x82\x00", string(expected[:]))
	bytes := transmute([]byte)response
	for split in 0..<len(bytes)-2 {
		upgrade.phase, upgrade.used = .Waiting, 0
		n, done, consume_err := ws_upgrade_consume(&upgrade, bytes[:split])
		testing.expect(t, n == split && !done && consume_err == .None)
		n, done, consume_err = ws_upgrade_consume(&upgrade, bytes[split:])
		testing.expect(t, n == len(bytes)-2-split && done && consume_err == .None)
	}
}

@(test)
test_ws_bad_upgrade :: proc(t: ^testing.T) {
	status :: "HTTP/1.1 101 Switching Protocols\r\n"
	headers :: "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"
	cases := [?]string{
		"HTTP/1.1 200 OK\r\n" + headers + "\r\n",
		"HTTP/1.0 101 Switching Protocols\r\n" + headers + "\r\n",
		status + "Upgrade: not-websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n",
		status + "Upgrade: webſocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n",
		status + "Upgrade: websocket\r\nConnection: not-upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n",
		status + "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n",
		status + headers + "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n",
		status + headers + "Sec-WebSocket-Protocol: nats\r\n\r\n",
		status + headers + "Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n",
		status + headers + " x: folded\r\n\r\n",
		status + headers + "X : bad field name\r\n\r\n",
		status + headers + "X: bare\nline feed\r\n\r\n",
	}
	upgrade: WS_Upgrade
	copy(upgrade.expected[:], "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
	for response in cases {
		upgrade.phase, upgrade.used = .Waiting, 0
		_, done, err := ws_upgrade_consume(&upgrade, transmute([]byte)response)
		testing.expect(t, !done && err == .Protocol, response)
		_, _, err = ws_upgrade_consume(&upgrade, nil)
		testing.expect_value(t, err, .Invalid_State)
	}
	too_long: [WS_MAX_UPGRADE+1]byte
	upgrade.phase, upgrade.used = .Waiting, 0
	n, done, err := ws_upgrade_consume(&upgrade, too_long[:])
	testing.expect(t, n == WS_MAX_UPGRADE && !done && err == .Protocol)
}

@(test)
test_ws_deflate_negotiation :: proc(t: ^testing.T) {
	response_start :: "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
	extension :: "Sec-WebSocket-Extensions: "
	cases := [?]struct { offer: bool, headers: string, err: Error, compressed: bool } {
		{true, "", .None, false},
		{true, extension + WS_DEFLATE_OFFER + "\r\n", .None, true},
		{true, extension + "PerMessage-Deflate; CLIENT_NO_CONTEXT_TAKEOVER ; server_no_context_takeover\r\n", .None, true},
		{false, extension + WS_DEFLATE_OFFER + "\r\n", .Protocol, false},
		{true, extension + "permessage-deflate; server_no_context_takeover\r\n", .None, true},
		{true, extension + "permessage-deflate; client_no_context_takeover\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; client_no_context_takeover\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=8\r\n", .None, true},
		{true, extension + WS_DEFLATE_OFFER + "; SERVER_MAX_WINDOW_BITS=\"15\"\r\n", .None, true},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=\"1\\2\"\r\n", .None, true},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=\"1\\6\"\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=\"8\\\"\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=1\\2\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=07\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=16\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; server_max_window_bits=9; server_max_window_bits=9\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "; client_max_window_bits=12\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + ", unknown\r\n", .Protocol, false},
		{true, extension + WS_DEFLATE_OFFER + "\r\n" + extension + WS_DEFLATE_OFFER + "\r\n", .Protocol, false},
	}
	for tc in cases {
		upgrade: WS_Upgrade
		request_buf, response_buf: [512]byte
		request, err := ws_upgrade_request(&upgrade, request_buf[:], "example.test", compression = tc.offer)
		if !testing.expect_value(t, err, .None) { return }
		testing.expect_value(t, strings.contains(string(request), extension + WS_DEFLATE_OFFER + "\r\n"), tc.offer)
		response := fmt.bprintf(response_buf[:], "%sSec-WebSocket-Accept: %s\r\n%s\r\n", response_start, string(upgrade.expected[:]), tc.headers)
		_, done, consume_err := ws_upgrade_consume(&upgrade, transmute([]byte)response)
		testing.expect(t, consume_err == tc.err && done == (tc.err == .None) && upgrade.compression == tc.compressed, tc.headers)
	}
}

@(test)
test_ws_deflate_rfc_vectors :: proc(t: ^testing.T) {
	sync :: "\xf2\x48\xcd\xc9\xc9\x07\x00" // RFC 7692 §7.2.3.1
	last :: "\xf3\x48\xcd\xc9\xc9\x07\x00" // §7.2.3.4, before its empty stored block
	cases := [?]struct { data, want: string, err: Error } {
		{sync, "Hello", .None}, {last + "\x00", "Hello", .None},
		{last + last + "\x00", "HelloHello", .None}, {last + sync, "HelloHello", .None},
		{"\x00", "", .None},
		{last, "", .Protocol}, {last + "\xff", "", .Protocol}, {last + "\x00\xff", "", .Protocol},
		{last[:6] + "\x80\x00", "", .Protocol}, // Nonzero padding after BFINAL.
		{sync[:6], "", .Protocol}, {"\xff\xff", "", .Protocol},
	}
	for tc in cases {
		for split in 0..=len(tc.data) {
			inflater: WS_Inflater
			defer ws_end_inflate(&inflater)
			dst: [1]byte
			output: [dynamic]byte
			defer delete(output)
			emit :: proc(data: []byte, arg: rawptr) -> bool {
				append((^[dynamic]byte)(arg), ..data)
				return true
			}
			data := transmute([]byte)tc.data
			err := ws_inflate(&inflater, dst[:], data[:split], false, emit, &output)
			if err == .None { err = ws_inflate(&inflater, dst[:], data[split:], true, emit, &output) }
			testing.expect(t, err == tc.err && (err != .None || string(output[:]) == tc.want), fmt.tprintf("wire %q split %d: %v %q", tc.data, split, err, string(output[:])))
		}
	}
}

@(test)
test_ws_bad_compressed_frames :: proc(t: ^testing.T) {
	scratch: [125]byte
	cases := [?]string{"\xc9\x00", "\xca\x00", "\xc8\x00", "\xe2\x00", "\xd2\x00", "\xc1\x00", "\xc2\x80", "\xc0\x00", "\xc2\x00"}
	for wire in cases {
		decoder: WS_Decoder
		ws_decoder_init(&decoder, scratch[:], stream = true)
		decoder.compression = true
		_, frame, done, err := ws_decode_frame(&decoder, {0x42, 0})
		testing.expect(t, err == .None && done && frame.compressed && !frame.final)
		_, _, done, err = ws_decode_frame(&decoder, transmute([]byte)wire)
		testing.expect(t, !done && err == .Protocol, fmt.tprintf("wire: %q", wire))
	}
	decoder: WS_Decoder
	ws_decoder_init(&decoder, scratch[:], stream = true)
	decoder.compression = true
	_, _, done, err := ws_decode_frame(&decoder, {0xc2, 127, 0, 0, 0, 0, 0, 32, 0, 1})
	testing.expect(t, !done && err == .None) // Streaming header larger than the buffered/outgoing limit.
}

@(test)
test_ws_frame_length_boundaries :: proc(t: ^testing.T) {
	payload: [65536]byte
	wire: [len(payload)+WS_MAX_FRAME_HEADER]byte
	scratch: [len(payload)]byte
	for &b, i in payload { b = byte(i * 13) }
	cases := [?]struct{size: int, header: string}{
		{0, "\x82\x00"}, {1, "\x82\x01"}, {125, "\x82\x7d"}, {126, "\x82\x7e\x00\x7e"},
		{65535, "\x82\x7e\xff\xff"}, {65536, "\x82\x7f\x00\x00\x00\x00\x00\x01\x00\x00"},
	}
	for c in cases {
		encoded, enc_err := ws_encode_frame(wire[:], payload[:c.size])
		h := len(c.header)
		if !testing.expect(t, enc_err == .None && len(encoded) == h + 4 + c.size) { return }
		testing.expect(t, encoded[0] == 0x82 && encoded[1] == c.header[1] | 0x80 && string(encoded[2:h]) == c.header[2:])
		mask: [4]byte
		copy(mask[:], encoded[h:h+4])
		for b, i in encoded[h+4:] { encoded[h+i] = b ~ mask[i&3] }
		copy(encoded[:h], c.header)
		decoder: WS_Decoder
		ws_decoder_init(&decoder, scratch[:])
		for i in 0..<h-1 {
			n, _, done, err := ws_decode_frame(&decoder, encoded[i:i+1])
			testing.expect(t, n == 1 && !done && err == .None)
		}
		mid := h + c.size / 2
		n, frame, done, err := ws_decode_frame(&decoder, encoded[h-1:mid])
		testing.expect(t, n == mid-h+1 && err == .None && done == (c.size == 0))
		if c.size > 0 {
			n, frame, done, err = ws_decode_frame(&decoder, encoded[mid:h+c.size])
			testing.expect(t, n == h+c.size-mid && err == .None && done)
		}
		testing.expect(t, frame.opcode == .Binary && frame.final && string(frame.payload) == string(payload[:c.size]))
	}
}

@(test)
test_ws_fragmentation_and_controls :: proc(t: ^testing.T) {
	wire: string : "\x02\x01x\x89\x02hi\x00\x01y\x8a\x00\x80\x01z\x88\x05\x03\xe8bye\x82\x01q"
	input := transmute([]byte)wire
	decoder: WS_Decoder
	scratch: [125]byte
	ws_decoder_init(&decoder, scratch[:])
	cases := [?]struct{opcode: WS_Opcode, final: bool, payload: string}{
		{.Binary, false, "x"}, {.Ping, true, "hi"}, {.Continuation, false, "y"}, {.Pong, true, ""},
		{.Continuation, true, "z"}, {.Close, true, "\x03\xe8bye"},
	}
	for c in cases {
		n, frame, done, err := ws_decode_frame(&decoder, input)
		if !testing.expect(t, n == 2 + len(c.payload) && done && err == .None) { return }
		testing.expect(t, frame.opcode == c.opcode && frame.final == c.final && string(frame.payload) == c.payload)
		testing.expect_value(t, frame.close_code, u16(1000 if c.opcode == .Close else 0))
		if c.opcode == .Ping || c.opcode == .Close {
			answer: [131]byte
			opcode := WS_Opcode.Pong if c.opcode == .Ping else WS_Opcode.Close
			encoded, encode_err := ws_encode_frame(answer[:], frame.payload, opcode)
			if !testing.expect(t, encode_err == .None && len(encoded) == 6 + len(c.payload)) { return }
			testing.expect(t, encoded[0] == 0x80 | byte(opcode) && encoded[1] == 0x80 | byte(len(c.payload)))
			for b, i in encoded[6:] { testing.expect_value(t, b ~ encoded[2+i%4], c.payload[i]) }
		}
		input = input[n:]
	}
	n, _, done, err := ws_decode_frame(&decoder, input)
	testing.expect(t, n == 0 && !done && err == .Invalid_State)
	ws_decoder_init(&decoder, scratch[:])
	frame: WS_Frame
	n, frame, done, err = ws_decode_frame(&decoder, transmute([]byte)string("\x88\x00"))
	testing.expect(t, n == 2 && done && err == .None && frame.opcode == .Close && frame.close_code == 0 && len(frame.payload) == 0)
}

@(test)
test_ws_reject_malformed_frames :: proc(t: ^testing.T) {
	decoder: WS_Decoder
	scratch: [256]byte
	cases := [?]struct{wire: string, err: Error}{
		{"\xc2\x00", .Protocol}, {"\x82\x80", .Protocol}, {"\x81\x00", .Protocol}, {"\x8f\x00", .Protocol},
		{"\x80\x00", .Protocol}, {"\x09\x00", .Protocol}, {"\x89\x7e", .Protocol},
		{"\x82\x7e\x00\x7d", .Protocol}, {"\x82\x7f\x00\x00\x00\x00\x00\x00\xff\xff", .Protocol},
		{"\x82\x7f\x80\x00\x00\x00\x00\x00\x00\x00", .Protocol},
		{"\x82\x7e\x01\x01", .Payload_Too_Large}, {"\x82\x7f\x7f\xff\xff\xff\xff\xff\xff\xff", .Payload_Too_Large},
		{"\x88\x01", .Protocol}, {"\x88\x02\x03\xed", .Protocol}, {"\x88\x03\x03\xe8\xff", .Protocol},
	}
	for c in cases {
		ws_decoder_init(&decoder, scratch[:])
		n, _, done, err := ws_decode_frame(&decoder, transmute([]byte)c.wire)
		testing.expect(t, n == len(c.wire) && !done && err == c.err, fmt.tprintf("wire: %q", c.wire))
	}
	ws_decoder_init(&decoder, scratch[:])
	_, _, done, err := ws_decode_frame(&decoder, transmute([]byte)string("\x02\x00"))
	testing.expect(t, done && err == .None)
	_, _, done, err = ws_decode_frame(&decoder, transmute([]byte)string("\x82\x00"))
	testing.expect(t, !done && err == .Protocol)
	_, err = ws_encode_frame(scratch[:], nil, .Continuation)
	testing.expect_value(t, err, .Invalid_Argument)
	_, err = ws_encode_frame(scratch[:5], nil)
	testing.expect_value(t, err, .Backpressure)
	payload: [126]byte
	_, err = ws_encode_frame(scratch[:], payload[:], .Ping)
	testing.expect_value(t, err, .Invalid_Argument)
	_, err = ws_encode_frame(scratch[:], payload[:1], .Close)
	testing.expect_value(t, err, .Invalid_Argument)
}
