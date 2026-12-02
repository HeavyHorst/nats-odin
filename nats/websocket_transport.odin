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
	phase: enum { Upgrade, Open, Await_Close, Echo_Close },
	close_reason: Error,
}

@(private)
start_ws_upgrade :: proc(c: ^Connection) {
	c.state = .WS_Upgrade
	request, err := ws_upgrade_request(&c.ws.upgrade, c.ws.outgoing, c.ws.authority, c.ws.path)
	if err != .None { stop(c, err); return }
	if send_err := enqueue(c, string(request)); send_err != .None { stop(c, send_err) }
}

@(private)
frame_pending :: proc(c: ^Connection, start: int) {
	frame, err := ws_encode_frame(c.ws.outgoing, c.pending[start:])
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
			for i := 0; i < len(frame.payload) && c.state != .Closing && c.ws.phase == .Open; i += len(c.read_buffer) {
				receive_plaintext(c, frame.payload[i:min(i + len(c.read_buffer), len(frame.payload))])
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
