package nats

import z "vendor:zlib"

// RFC 7692 removes the length and one's-complement fields of the empty
// stored block emitted by Z_SYNC_FLUSH. The block header stays on the wire.
@(private) WS_DEFLATE_TAIL :: "\x00\x00\xff\xff"

@(private)
ws_deflate :: proc(dst, payload: []byte) -> []byte {
	// An uncompressed message is always legal. Use it if compression does
	// not save space, so existing send and reconnect budgets still apply.
	if len(payload) == 0 { return nil }
	dst := dst[:min(len(dst), len(payload) + len(WS_DEFLATE_TAIL))]
	if len(dst) <= len(WS_DEFLATE_TAIL) { return nil }
	s: z.z_stream
	if z.deflateInit2(&s, z.BEST_SPEED, z.DEFLATED, -15, 8, z.DEFAULT_STRATEGY) != z.OK { return nil }
	defer z.deflateEnd(&s)
	s.next_in, s.avail_in = raw_data(payload), z.uInt(len(payload))
	s.next_out, s.avail_out = raw_data(dst), z.uInt(len(dst))
	if z.deflate(&s, z.SYNC_FLUSH) != z.OK || s.avail_in != 0 || s.avail_out == 0 { return nil }
	n := int(s.total_out) - len(WS_DEFLATE_TAIL)
	if n <= 0 || n >= len(payload) || string(dst[n:int(s.total_out)]) != WS_DEFLATE_TAIL { return nil }
	return dst[:n]
}

@(private) WS_Inflater :: struct {
	stream: z.z_stream,
	last_byte: byte,
}

// Each chunk borrows socket input; inflate keeps only its window between
// calls. The output is consumed as NATS stream data, not buffered per frame.
@(private)
ws_inflate :: proc(inflater: ^WS_Inflater, dst, payload: []byte, final: bool, emit: proc(data: []byte, user_data: rawptr) -> bool, user_data: rawptr) -> Error {
	s := &inflater.stream
	if s.state == nil && z.inflateInit2(s, -15) != z.OK { return .IO }
	payload := payload
	drain := false
	for len(payload) != 0 || drain {
		s.next_in, s.avail_in = raw_data(payload), z.uInt(len(payload))
		s.next_out, s.avail_out = raw_data(dst), z.uInt(len(dst))
		status := z.inflate(s, z.BLOCK)
		consumed, produced := len(payload) - int(s.avail_in), len(dst) - int(s.avail_out)
		// A block boundary can leave the next block's header in zlib's
		// bit buffer, even if all socket bytes and output are drained.
		drain = s.avail_out == 0 || s.data_type & 128 != 0
		s.next_in, s.next_out = nil, nil
		if status != z.OK && status != z.BUF_ERROR { return .Protocol }
		if consumed != 0 { inflater.last_byte = payload[consumed-1] }
		payload = payload[consumed:]
		// At the boundary after a BFINAL block, verify RFC 7692's zero
		// padding and start a new raw stream at the following byte. The
		// remainder must still end at the required empty stored block.
		if s.data_type & 192 == 192 {
			unused := uint(s.data_type & 7)
			if unused != 0 && inflater.last_byte >> (8-unused) != 0 { return .Protocol }
			if z.inflateReset(s) != z.OK { return .IO }
		} else if consumed == 0 && produced == 0 && s.data_type & 128 == 0 {
			if len(payload) != 0 { return .Protocol }
			break
		}
		// A NATS callback can stop/close the transport. Do not touch the
		// inflater after it asks us to stop, even to clear the stream.
		if produced != 0 && !emit(dst[:produced], user_data) { return .None }
	}
	if !final { return .None }
	if z.inflateSyncPoint(s) != 1 { return .Protocol }
	tail := transmute([]byte)string(WS_DEFLATE_TAIL)
	s.next_in, s.avail_in = raw_data(tail), z.uInt(len(tail))
	s.next_out, s.avail_out = raw_data(dst), z.uInt(len(dst))
	// Z_BLOCK's bit 7 reports that inflate stopped exactly at a block boundary.
	status := z.inflate(s, z.BLOCK)
	s.next_in, s.next_out = nil, nil
	if status != z.OK || s.avail_in != 0 || int(s.avail_out) != len(dst) || s.data_type & 128 == 0 { return .Protocol }
	if z.inflateReset(s) != z.OK { return .IO }
	return .None
}

@(private)
ws_end_inflate :: proc(inflater: ^WS_Inflater) {
	if inflater.stream.state != nil { _ = z.inflateEnd(&inflater.stream) }
}
