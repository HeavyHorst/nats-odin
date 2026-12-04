package nats

import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:testing"
import "core:time"

@(private)
test_large_reply_connection :: proc(input_allocator := context.allocator) -> Connection {
	c := Connection{state = .Ready, receiving = true, sending = true, max_payload = MAX_IN_PAYLOAD,
		pending = make([dynamic]byte, 0, MAX_PENDING), subscriptions = make(map[Subscription_ID]Subscription)}
	c.input = make([dynamic]byte, 0, MAX_IN_CONTROL + 2 + MAX_IN_PAYLOAD + 2 + len(c.read_buffer), input_allocator)
	return c
}

@(test)
test_large_reply_receive :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { calls: int, reason: Error }
	headers :: "NATS/1.0\r\n\r\n"
	for expire in ([2]bool{false, true}) {
		tracker: mem.Tracking_Allocator
		mem.tracking_allocator_init(&tracker, context.allocator)
		defer mem.tracking_allocator_destroy(&tracker)
		c := test_large_reply_connection(mem.tracking_allocator(&tracker))
		result: Result
		id, err := request_until_large_reply(&c, "request", nil, time.tick_add(time.tick_now(), 5 * time.Second),
			proc(_: ^Connection, msg: Message, err: Error, data: rawptr) {
				if err == .None {
					assert(msg.headers == headers && msg.reply == "reply")
					assert(len(msg.data) == MAX_IN_LARGE_REPLY - len(headers) && msg.data[0] == 'x' && msg.data[len(msg.data)-1] == 'y')
				}
				r := (^Result)(data)
				r.calls += 1
				r.reason = err
			}, &result)
		assert(err == .None)
		ordinary := 0
		sid, sub_err := subscribe(&c, "ordinary", proc(_: ^Connection, msg: Message, data: rawptr) {
			assert(string(msg.data) == "ok")
			(^int)(data)^ += 1
		}, &ordinary)
		assert(sub_err == .None)
		line_buf, tail_buf: [256]byte
		line := fmt.bprintf(line_buf[:], "+OK\r\nHMSG %s%d %d reply %d %d\r\n", c.inbox, id, c.inbox_sid, len(headers), MAX_IN_LARGE_REPLY)
		tail := fmt.bprintf(tail_buf[:], "\r\nMSG ordinary %d 2\r\nok\r\n", sid)
		if !expire {
			// The successful reply also covers the WS streaming path with a frame larger than its scratch buffer.
			c.ws = new_clone(WebSocket_Transport{phase = .Open})
			ws_decoder_init(&c.ws.decoder, c.ws.control[:], stream = true)
			wire_header: [10]byte
			wire_header[0], wire_header[1] = 0x82, 127
			size := u64(len(line) + MAX_IN_LARGE_REPLY + len(tail))
			for i in 2..<len(wire_header) { wire_header[i] = byte(size >> uint(8 * (9 - i))) }
			receive_transport(&c, wire_header[:])
		}
		initial_cap := cap(c.input)
		receive_transport(&c, line_buf[:len(line)-1])
		testing.expect(t, c.input_large_end == 0 && cap(c.input) == initial_cap)
		receive_transport(&c, line_buf[len(line)-1:len(line)])
		testing.expect(t, c.input_large_end > MAX_IN_LARGE_REPLY)
		testing.expect_value(t, cap(c.input), MAX_IN_CONTROL + 2 + MAX_IN_LARGE_REPLY + 2 + len(c.read_buffer))
		chunk: [len(c.read_buffer)]byte
		copy(chunk[:], headers)
		chunk[len(headers)] = 'x'
		receive_transport(&c, chunk[:])
		if expire {
			// Expire the request after the complete header and a partial body.
			pending := c.requests[id]
			nbio.remove(pending.timer)
			pending.deadline = time.tick_now()
			pending.timer = nbio.timeout_poly(timer_delay(time.Millisecond), pending, on_request_timeout)
			assert(nbio.run() == nil)
			testing.expect(t, result == Result{1, .Timeout} && id not_in c.requests && c.state == .Ready)
		}
		chunk = {}
		for pos := len(chunk); pos < MAX_IN_LARGE_REPLY; pos += len(chunk) {
			if pos + len(chunk) == MAX_IN_LARGE_REPLY { chunk[len(chunk)-1] = 'y' }
			receive_transport(&c, chunk[:])
		}
		receive_transport(&c, tail_buf[:len(tail)])
		testing.expect_value(t, result, Result{1, .Timeout if expire else .None})
		testing.expect(t, c.state == .Ready && c.input_large_end == 0 && len(c.input) == 0 && ordinary == 1)
		testing.expect(t, c.statistics.in_messages == 2 && c.statistics.in_bytes == MAX_IN_LARGE_REPLY + 2)
		close(&c)
		c.receiving, c.sending = false, false
		finish_close(&c)
		assert(nbio.run() == nil)
		testing.expect_value(t, len(tracker.allocation_map), 0)
	}
}

@(test)
test_large_reply_rejects_unadmitted_header :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	for reason in ([?]string{"other-subject", "other-sid", "unknown-id", "alias", "ordinary-request", "expired", "above-cap"}) {
		c := test_large_reply_connection()
		deadline := time.tick_add(time.tick_now(), 5 * time.Second)
		handler: Request_Handler = proc(_: ^Connection, _: Message, err: Error, _: rawptr) { assert(err == .Disconnected) }
		id, err := request_until_large_reply(&c, "request", nil, deadline, handler)
		assert(err == .None)
		normal, normal_err := request_until(&c, "request", nil, deadline, handler)
		assert(normal_err == .None)
		subject_buf, line_buf: [256]byte
		subject := fmt.bprintf(subject_buf[:], "%s%d", c.inbox, id)
		sid, size := c.inbox_sid, MAX_IN_PAYLOAD + 1
		switch reason {
		case "other-subject": subject = "unrelated"
		case "other-sid":
			sid, err = subscribe(&c, subject, proc(_: ^Connection, _: Message, _: rawptr) { panic("unexpected message") })
			assert(err == .None)
		case "unknown-id": subject = fmt.bprintf(subject_buf[:], "%s%d", c.inbox, normal + 1)
		case "alias": subject = fmt.bprintf(subject_buf[:], "%s0%d", c.inbox, id)
		case "ordinary-request": subject = fmt.bprintf(subject_buf[:], "%s%d", c.inbox, normal)
		case "expired": c.requests[id].deadline = time.tick_now()
		case "above-cap": size = MAX_IN_LARGE_REPLY + 1
		}
		line := fmt.bprintf(line_buf[:], "MSG %s %d %d\r\n", subject, sid, size)
		initial_cap := cap(c.input)
		receive_plaintext(&c, line_buf[:len(line)])
		testing.expect(t, c.state == .Closing && c.error == .Protocol, reason)
		testing.expect(t, cap(c.input) == initial_cap && c.input_large_end == 0 && c.statistics.in_messages == 0, reason)
		c.receiving, c.sending = false, false
		finish_close(&c)
		assert(nbio.run() == nil)
	}
}

@(test)
test_large_reply_admission_cleared_on_disconnect :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	for reconnect in ([2]bool{false, true}) {
		c := test_large_reply_connection()
		if reconnect {
			c.pool = new_clone(Server_Pool{count = 1, ready_once = true, options = {max_attempts = 1, wait = time.Second}})
		}
		id, err := request_until_large_reply(&c, "request", nil, time.tick_add(time.tick_now(), time.Second),
			proc(_: ^Connection, _: Message, err: Error, _: rawptr) { assert(err == .Disconnected) })
		assert(err == .None)
		buf: [256]byte
		line := fmt.bprintf(buf[:], "MSG %s%d %d %d\r\n", c.inbox, id, c.inbox_sid, MAX_IN_LARGE_REPLY)
		receive_plaintext(&c, buf[:len(line)])
		testing.expect(t, c.input_large_end > 0)
		if reconnect { assert(force_reconnect(&c) == .None) }
		else { close(&c) }
		testing.expect(t, c.state == .Closing && c.input_large_end == 0)
		c.receiving, c.sending = false, false
		finish_close(&c)
		if reconnect {
			testing.expect(t, c.state == .Reconnecting && len(c.input) == 0)
			close(&c)
		}
		testing.expect(t, c.state == .Closed && c.inbox_sid == 0)
		assert(nbio.run() == nil)
	}
}
