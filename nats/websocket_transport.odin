package nats

import "core:crypto"
import "core:nbio"
import "core:time"

@(private) WebSocket_Transport :: struct {
	authority, path: string,
	upgrade: WS_Upgrade,
	decoder: WS_Decoder,
	control: [125]byte,
	outgoing: []byte,
	inflater: WS_Inflater,
	phase: enum { Upgrade, Open, Await_Close, Echo_Close },
	close_reason: Error,
}

@(private)
start_ws_upgrade :: proc(c: ^Connection) {
	c.state = .WS_Upgrade
	request, err := ws_upgrade_request(&c.ws.upgrade, c.ws.outgoing, c.ws.authority, c.ws.path, c.options.compression)
	if err != .None { stop(c, err); return }
	if send_err := enqueue(c, string(request)); send_err != .None { stop(c, send_err) }
}

@(private)
frame_pending :: proc(c: ^Connection, start: int) {
	payload := c.pending[start:]
	compressed := false
	// Keep credentials out of zlib's internal workspace and preserve the
	// existing explicit wipe on the temporary and queued CONNECT frame.
	if c.ws.upgrade.compression && !c.wipe_pending {
		if data := ws_deflate(c.ws.outgoing[WS_MAX_FRAME_HEADER:], payload); data != nil {
			payload, compressed = data, true
		}
	}
	frame, err := ws_encode_frame(c.ws.outgoing, payload, compressed = compressed, limit = write_limit(c))
	assert(err == .None)
	resize(&c.pending, start + len(frame))
	copy(c.pending[start:], frame)
	if c.wipe_pending { crypto.zero_explicit(raw_data(frame), len(frame)) }
}

@(private)
receive_transport :: proc(c: ^Connection, input: []byte) {
	if c.ws == nil { receive_plaintext(c, input); return }
	if c.ws.phase == .Echo_Close { return }
	input := input
	if c.ws.phase == .Upgrade {
		n, done, err := ws_upgrade_consume(&c.ws.upgrade, input)
		if err != .None { stop(c, err); return }
		if !done { return }
		c.ws.phase = .Open
		c.ws.decoder.compression = c.ws.upgrade.compression
		c.state = .Await_Info
		input = input[n:]
	}
	for len(input) != 0 && c.state != .Closing {
		n, frame, done, err := ws_decode_frame(&c.ws.decoder, input)
		if err != .None { stop(c, err); return }
		if !done { return }
		input = input[n:]
		switch frame.opcode {
		case .Binary, .Continuation:
			if c.ws.phase != .Open { continue }
			if frame.compressed {
				inflated: [len(c.read_buffer)]byte = ---
				err = ws_inflate(&c.ws.inflater, inflated[:], frame.payload, frame.final, proc(data: []byte, arg: rawptr) -> bool {
					c := (^Connection)(arg)
					receive_plaintext(c, data)
					return c.state != .Closing && c.ws != nil && c.ws.phase == .Open
				}, c)
				if err != .None { stop(c, err); return }
				if c.ws == nil { return }
				continue
			}
			payload := frame.payload
			for i := 0; i < len(payload) && c.state != .Closing && c.ws.phase == .Open; i += len(c.read_buffer) {
				receive_plaintext(c, payload[i:min(i + len(c.read_buffer), len(payload))])
			}
		case .Ping, .Close:
			// Enqueue control frames raw, without wrapping them in a binary frame.
			closing := frame.opcode == .Close
			if closing && c.ws.phase == .Open {
				ws_await_close(c, .Disconnected)
				if c.state == .Closing || c.ws == nil { return }
			}
			pong, encode_err := ws_encode_frame(c.ws.outgoing, frame.payload, .Close if closing else .Pong)
			assert(encode_err == .None)
			if closing {
				c.ws.phase = .Echo_Close
			} else if len(pong) > cap(c.pending) - len(c.pending) - len(c.in_flight) - c.reply_streams * REPLY_UNSUB_RESERVE { stop(c, .Backpressure); return }
			append(&c.pending, ..pong)
			start_send(c)
			if closing { return }
		case .Pong:
		}
	}
}

@(private)
ws_stopping :: proc(c: ^Connection) -> bool {
	return c.ws != nil && (c.ws.phase == .Await_Close || c.ws.phase == .Echo_Close)
}

@(private)
ws_await_close :: proc(c: ^Connection, reason: Error) {
	assert(c.ws.phase == .Open && reason != .None)
	cutoff := time.tick_now()
	c.ws.phase, c.ws.close_reason = .Await_Close, reason
	c.input_large_end = 0
	// Preserve any partially sent frame, but do not send queued application data.
	if c.wipe_pending { crypto.zero_explicit(raw_data(c.pending), len(c.pending)) }
	c.wipe_pending = false
	clear(&c.pending)
	clear_deadline(c)
	clear_heartbeat_timer(c)
	c.deadline_at = time.tick_add(cutoff, time.Second)
	c.deadline = nbio.timeout_poly(timer_delay(time.Second), c, on_timeout)
	// No more NATS deliveries can arrive on this socket. A pull whose local
	// deadline already expired still times out; otherwise the transport won.
	fail_reply_streams(c, cutoff)
}

@(private)
finish_ws_close :: proc(c: ^Connection) {
	if c.ws != nil && c.ws.phase == .Echo_Close && !c.sending && len(c.pending) == 0 && len(c.in_flight) == 0 { stop(c, c.ws.close_reason) }
}
