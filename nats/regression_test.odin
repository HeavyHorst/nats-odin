package nats

import "core:mem"
import "core:nbio"
import "core:net"
import "core:fmt"
import "core:testing"
import "core:time"

when ODIN_TEST {
	// The caller holds the TLS pump while it starts the requests to be failed.
	// The next send after releasing it fails synchronously in SSL_write.
	test_setup_tls_write_failure :: proc(c: ^Connection, receiving := false) {
		ctx := SSL_CTX_new(TLS_client_method())
		assert(ctx != nil)
		defer SSL_CTX_free(ctx)
		session := SSL_new(ctx) // No SSL connect state is set.
		assert(session != nil)
		internal, network: rawptr
		assert(BIO_new_bio_pair(&internal, 4096, &network, 4096) == 1)
		SSL_set_bio(session, internal, internal)
		c^ = Connection{state = .Ready, receiving = receiving, max_payload = 1024,
			pool = new_clone(Server_Pool{count = 1, ready_once = true, options = {max_attempts = 1}}),
			tls = new_clone(TLS_Transport{session = session, network = network, established = true, pumping = true}),
			pending = make([dynamic]byte, 0, MAX_PENDING)}
	}
}

@(test)
test_tls_send_failure_does_not_register_request :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	for receiving in ([2]bool{true, false}) {
		c: Connection
		when ODIN_TEST { test_setup_tls_write_failure(&c, receiving) }
		calls := 0
		_, first := request(&c, "held", nil, proc(c: ^Connection, _: Message, err: Error, data: rawptr) {
			assert(err == .Disconnected && c.pool.retry && c.error == .TLS)
			close(c) // Cancels retry and clears the terminal error inline.
			(^int)(data)^ += 1
		}, &calls)
		assert(first == .None)
		c.tls.pumping = false
		id, err := request(&c, "held", nil, proc(_: ^Connection, _: Message, _: Error, _: rawptr) {
			panic("failed request start dispatched a result")
		})
		testing.expect(t, id == 0 && err == .Disconnected)
		testing.expect(t, calls == 1 && len(c.requests) == 0)
		testing.expect(t, c.state == (.Closing if receiving else .Closed))
		c.receiving = false
		finish_close(&c)
		testing.expect(t, c.state == .Closed && c.error == .None)
		assert(nbio.run() == nil) // Drain the cancelled timer's completion.
		testing.expect(t, calls == 1)
	}
}

@(test)
test_timer_after_tick_pause :: proc(t: ^testing.T) {
	if !testing.expect(t, nbio.acquire_thread_event_loop() == nil) { return }
	defer nbio.release_thread_event_loop()
	assert(nbio.tick(time.Millisecond) == nil)
	time.sleep(100 * time.Millisecond)
	done := false
	start := time.tick_now()
	nbio.timeout_poly(timer_delay(40 * time.Millisecond), &done, proc(_: ^nbio.Operation, result: ^bool) {
		result^ = true
	})
	assert(nbio.run() == nil)
	testing.expect(t, done && time.tick_since(start) >= 40 * time.Millisecond)
}

@(test)
test_info_duplicate_fields :: proc(t: ^testing.T) {
	pool := Server_Pool{count = 1, configured = 1}
	c := Connection{state = .Ready, pool = &pool}
	// The test runner checks that all allocations are returned, including overwritten fields.
	for _ in 0..<100 {
		receive_advertisement(&c, `{"connect_urls":["127.0.0.1:5001"],"connect_urls":["127.0.0.1:5002"]}`)
		testing.expect(t, pool.count == 2 && pool.servers[1].endpoint.port == 5002)
	}
	for target in pool.servers[:pool.count] { free_target(target) }
	// Reject invalid initial INFO after decoding both nonces, freeing both allocations.
	initial := Connection{state = .Await_Info, receiving = true}
	receive_info(&initial, `{"nonce":"first","nonce":"second","max_payload":-1}`)
	testing.expect(t, initial.error == .Protocol)
}

@(test)
test_stale_connection_is_retryable :: proc(t: ^testing.T) {
	pool := Server_Pool{count = 2, ready_once = true, options = {max_attempts = 1}}
	// Keep the receive in flight, as in parse_input, to inspect the retry before teardown.
	c := Connection{state = .Ready, receiving = true, pool = &pool}
	c.input = make([dynamic]byte)
	defer delete(c.input)
	append(&c.input, "-ERR 'Stale Connection'\r\n")
	parse_input(&c)
	testing.expect(t, c.state == .Closing && c.error == .Disconnected && pool.retry)
}

@(test)
test_close_from_connect_hooks :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	for retry in ([2]bool{false, true}) {
		c: Connection
		closed := 0
		set_lifecycle_handler(&c, proc(_: ^Connection, event: Lifecycle_Event, err: Error, data: rawptr) {
			assert(event == .Closed && err == .None)
			(^int)(data)^ += 1
		}, &closed)
		options := Client_Options{user_data = &c, resolve = proc(_: string, endpoint: net.Endpoint, data: rawptr) -> (net.Endpoint, bool) {
			close((^Connection)(data))
			return endpoint, true
		}}
		reconnect: Maybe(Reconnect_Options)
		if retry {
			options.resolve = proc(_: string, _: net.Endpoint, _: rawptr) -> (net.Endpoint, bool) { return {}, false }
			reconnect = Reconnect_Options{max_attempts = 2, retry_initial = true, data = &c, delay = proc(_: int, data: rawptr) -> time.Duration {
				close((^Connection)(data))
				return time.Millisecond
			}}
		}
		assert(connect(&c, {}, reconnect = reconnect, client = options) == .None)
		testing.expect(t, c.state == .Closed && closed == 1 && nbio.num_waiting() == 0)
	}
}

@(test)
test_info_limit_during_handshake :: proc(t: ^testing.T) {
	c := Connection{state = .Await_Pong, max_payload = 1024}
	append(&c.input, "INFO {\"max_payload\":3}\r\nINFO {}\r\n")
	defer delete(c.input)
	parse_input(&c)
	testing.expect(t, c.state == .Await_Pong && c.max_payload == 3)
	c.state = .Ready
	testing.expect_value(t, publish(&c, "x", {1,2,3,4}), .Payload_Too_Large)
	_, err := request(&c, "x", {1,2,3,4}, proc(_: ^Connection, _: Message, _: Error, _: rawptr) {})
	testing.expect_value(t, err, .Payload_Too_Large)
	for inbox in ([2]string{"", "_INBOX.fake."}) {
		c.inbox, c.drain_phase = inbox, .Subscriptions
		_, err = request(&c, "x", nil, proc(_: ^Connection, _: Message, _: Error, _: rawptr) {})
		testing.expect_value(t, err, .Invalid_State)
	}
}

@(test)
test_auth_expiry_is_retryable :: proc(t: ^testing.T) {
	for detail in ([2]string{"'User Authentication Expired'", "'Account Authentication Expired'"}) {
		pool := Server_Pool{count = 1, ready_once = true, options = {max_attempts = 1}}
		c := Connection{state = .Ready, receiving = true, pool = &pool}
		receive_server_error(&c, detail)
		testing.expect(t, c.state == .Closing && c.error == .Authentication_Expired && pool.retry)
	}
}

@(test)
test_ws_discovery_from_client_info :: proc(t: ^testing.T) {
	pool := Server_Pool{configured = 2, tls = TLS_Options{}}
	seed, _ := parse_target("seed.test:443")
	seed.ws_authority, seed.ws_path = "seed.test:443", "/nats"
	add_target(&pool, seed)
	ip_seed, _ := parse_target("127.0.0.1:443")
	ip_seed.ws_authority, ip_seed.ws_path = "127.0.0.1:443", "/nats"
	add_target(&pool, ip_seed)
	defer { for target in pool.servers[:pool.count] { free_target(target) } }
	tls := TLS_Transport{established = true}
	ws: WebSocket_Transport
	c := Connection{state = .Ready, pool = &pool, tls = &tls, ws = &ws}
	receive_advertisement(&c, `{"connect_urls":["127.0.0.3:8443","127.0.0.2:8443"]}`)
	testing.expect(t, pool.count == 4 && pool.servers[3].tls_name == "seed.test")
	// Refresh from an IP seed. Keep the still-advertised target's original DNS identity.
	pool.current = 1
	receive_advertisement(&c, `{"connect_urls":["127.0.0.2:8443"]}`)
	testing.expect(t, pool.count == 3 && pool.current == 1)
	peer := pool.servers[2]
	testing.expect(t, peer.host == "127.0.0.2" && peer.ws_authority == "127.0.0.2:8443" && peer.ws_path == "/nats" && peer.tls_name == "seed.test")

	// A different peer is learned from the IP seed before a DNS identity is available.
	info :: `{"connect_urls":["127.0.0.2:8443","127.0.0.4:8443"]}`
	receive_advertisement(&c, info)
	testing.expect(t, pool.count == 4 && pool.servers[3].host == "127.0.0.4" && pool.servers[3].tls_name == "")
	pool.current = 0
	receive_advertisement(&c, info)
	testing.expect(t, pool.count == 4 && pool.servers[3].host == "127.0.0.4" && pool.servers[3].tls_name == "seed.test")
}

@(test)
test_queue_reads_buffered_messages_during_ws_shutdown :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	ws: WebSocket_Transport
	c := Connection{state = .Ready, ws = &ws}
	for phase in ([2]type_of(ws.phase){.Await_Close, .Echo_Close}) {
		entries: [1]Message
		q := Receive_Queue{connection = &c, allocator = context.allocator, entries = entries[:], message_limit = len(entries), byte_limit = 16}
		queue_message(&c, {subject = "test", data = {42}}, &q)
		ws.phase = phase
		delivered := 0
		handler: Queued_Message_Handler = proc(_: ^Connection, msg: Message, err: Error, data: rawptr) {
			assert(err == .None && msg.subject == "test" && len(msg.data) == 1 && msg.data[0] == 42)
			(^int)(data)^ += 1
		}
		testing.expect_value(t, next_message(&q, handler, &delivered), .None)
		testing.expect_value(t, next_message(&q, handler, &delivered), .Disconnected)
		testing.expect(t, delivered == 1)
		if q.timer != nil { nbio.remove(q.timer) }
		assert(nbio.run() == nil)
	}
}

@(test)
test_ws_aggregate_binary_frame :: proc(t: ^testing.T) {
	count := 0
	c := Connection{state = .Ready}
	c.input = make([dynamic]byte, 0, MAX_IN_PAYLOAD + MAX_IN_CONTROL + 2 + len(c.read_buffer) + 2)
	defer delete(c.input)
	c.subscriptions = make(map[Subscription_ID]Subscription)
	defer delete(c.subscriptions)
	c.subscriptions[1] = {user_data = &count, handler = proc(_: ^Connection, msg: Message, data: rawptr) {
		index := (^int)(data)
		assert(len(msg.data) == MAX_IN_PAYLOAD && msg.data[0] == byte(index^) && msg.data[len(msg.data)-1] == byte(index^))
		index^ += 1
	}}
	ws := WebSocket_Transport{phase = .Open}
	ws_decoder_init(&ws.decoder, ws.control[:], stream = true)
	c.ws = &ws
	line_buffer: [64]byte
	line := fmt.bprintf(line_buffer[:], "MSG topic 1 %d\r\n", MAX_IN_PAYLOAD)
	size := u64(3 * (len(line) + MAX_IN_PAYLOAD + 2))
	frame_header: [10]byte
	frame_header[0], frame_header[1] = 0x82, 127
	for i in 2..<len(frame_header) { frame_header[i] = byte(size >> uint(8*(9-i))) }
	for i in 0..<len(frame_header) { receive_transport(&c, frame_header[i:i+1]) }
	data := make([]byte, MAX_IN_PAYLOAD)
	defer delete(data)
	for i in 0..<3 {
		data[0], data[len(data)-1] = byte(i), byte(i)
		receive_transport(&c, transmute([]byte)line)
		receive_transport(&c, data)
		receive_transport(&c, {13, 10})
		testing.expect(t, c.state == .Ready && count == i + 1)
	}
	testing.expect(t, len(c.input) == 0 && c.statistics.in_messages == 3)
}

@(test)
test_request_inbox_and_subscription_commands_keep_their_allocator :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c := Connection{state = .Ready, receiving = true, sending = true, max_payload = MAX_IN_PAYLOAD,
		pool = new_clone(Server_Pool{options = {max_attempts = 1}}),
		pending = make([dynamic]byte, 0, MAX_PENDING), input = make([dynamic]byte, 0, 128),
		subscriptions = make(map[Subscription_ID]Subscription)}
	tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&tracker)
	explicit, automatic: Subscription_ID
	delivered := 0
	{
		context.allocator = mem.tracking_allocator(&tracker)
		id, err := request(&c, "request", nil, proc(_: ^Connection, _: Message, err: Error, _: rawptr) {
			assert(err == .Cancelled)
		})
		assert(err == .None && cancel_request(&c, id) == .None)
		handler := proc(_: ^Connection, _: Message, data: rawptr) { (^int)(data)^ += 1 }
		explicit, err = subscribe(&c, "explicit", handler, &delivered)
		assert(err == .None)
		automatic, err = subscribe(&c, "automatic", handler, &delivered)
		assert(err == .None)
	}
	assert(unsubscribe(&c, explicit) == .None)
	assert(auto_unsubscribe(&c, automatic, 1) == .None)
	append(&c.input, fmt.tprintf("MSG automatic %d 1\r\nx\r\n", automatic))
	parse_input(&c)
	testing.expect_value(t, delivered, 1)
	close(&c)
	c.receiving, c.sending = false, false
	finish_close(&c)
	assert(nbio.run() == nil)
	testing.expect_value(t, c.state, State.Closed)
	testing.expect_value(t, len(tracker.allocation_map), 0)
}

@(test)
test_reply_stream_callback_lifetime :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Case :: struct { sid: Subscription_ID, closing, returned: bool, completions: int, reason: Error }
	for closing in ([2]bool{false, true}) {
		c := Connection{state = .Ready, receiving = true, sending = true, max_payload = MAX_IN_PAYLOAD}
		c.pending = make([dynamic]byte, 0, MAX_PENDING)
		c.input = make([dynamic]byte, 0, 128)
		c.subscriptions = make(map[Subscription_ID]Subscription)
		data := Case{closing = closing}
		data.sid, data.reason = request_replies_until(&c, "request", nil, time.tick_add(time.tick_now(), time.Second),
			proc(c: ^Connection, msg: Message, ptr: rawptr) {
				data := (^Case)(ptr)
				assert(msg.subject == "original" && string(msg.data) == "x")
				if data.closing { close(c) }
				else { assert(end_reply_stream(c, data.sid, .Cancelled) == .None) }
				assert(data.completions == 0)
				data.returned = true
			},
			proc(_: ^Connection, reason: Error, ptr: rawptr) {
				data := (^Case)(ptr)
				assert(data.returned)
				data.completions += 1
				data.reason = reason
			}, &data)
		assert(data.reason == .None && data.sid == 1)
		// Fill up to the application limit while retaining the UNSUB reservation.
		resize(&c.pending, MAX_PENDING - REPLY_UNSUB_RESERVE)
		append(&c.input, "MSG original 1 1\r\nx\r\nMSG original 1 1\r\ny\r\n")
		parse_input(&c)
		testing.expect(t, data.completions == 1 && data.reason == (.Disconnected if closing else .Cancelled))
		if !closing { close(&c) }
		c.receiving, c.sending = false, false
		finish_close(&c)
		testing.expect(t, c.state == .Closed && end_reply_stream(&c, data.sid, .Cancelled) == .Invalid_Argument)
		assert(nbio.run() == nil)
	}
}

@(test)
test_ws_close_reply_deadlines_survive_reentrant_close :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c := Connection{state = .Ready, receiving = true, sending = true, max_payload = MAX_IN_PAYLOAD}
	c.ws = new_clone(WebSocket_Transport{phase = .Open, outgoing = make([]byte, MAX_PENDING)})
	c.pending = make([dynamic]byte, 0, MAX_PENDING)
	Result :: struct { calls: int, reason: Error }
	results: [2]Result
	for &result in results {
		sid, err := request_replies_until(&c, "request", nil, time.tick_add(time.tick_now(), time.Second),
			proc(_: ^Connection, _: Message, _: rawptr) { panic("unexpected reply") },
			proc(c: ^Connection, reason: Error, data: rawptr) {
				r := (^Result)(data)
				r.calls += 1
				r.reason = reason
				close(c)
			}, &result)
		assert(err == .None)
		// Model an expired deadline whose timer callback has not run yet.
		c.subscriptions[sid].reply_stream.deadline = time.tick_now()
	}
	receive_transport(&c, {0x88, 0}) // Peer Close, no payload.
	c.receiving, c.sending = false, false
	finish_close(&c)
	assert(nbio.run() == nil)
	testing.expect(t, c.state == .Closed && nbio.num_waiting() == 0)
	for result in results { testing.expect_value(t, result, Result{1, .Timeout}) }
}

@(test)
test_reply_stream_idle_cutoff_and_drain :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	for expected in ([?]Error{.Reply_Idle_Timeout, .Timeout, .Cancelled}) {
		c := Connection{state = .Ready, receiving = true, sending = true, max_payload = MAX_IN_PAYLOAD}
		c.pending = make([dynamic]byte, 0, MAX_PENDING)
		Result :: struct { calls, delivered: int, reason: Error }
		r: Result
		sid, err := request_replies_until(&c, "request", nil, time.tick_add(time.tick_now(), time.Second),
			proc(c: ^Connection, _: Message, data: rawptr) {
				result := (^Result)(data)
				result.delivered += 1
				assert(end_reply_stream(c, 1, .Cancelled) == .None && result.calls == 0)
			}, proc(_: ^Connection, reason: Error, data: rawptr) {
				result := (^Result)(data)
				result.calls += 1
				result.reason = reason
			}, &r, idle_timeout = 100 * time.Millisecond)
		assert(err == .None && sid == 1)
		p := c.subscriptions[sid].reply_stream
		p.idle_at = time.tick_now()
		if expected == .Timeout { p.deadline = p.idle_at }
		if expected == .Cancelled { assert(drain(&c) == .None) }
		// Dispatch a frame before running the expired timer. Only drain still delivers it.
		on_stream_reply(&c, {subject = "reply"}, p)
		close(&c)
		c.receiving, c.sending = false, false
		finish_close(&c)
		assert(nbio.run() == nil && nbio.num_waiting() == 0)
		testing.expect_value(t, r, Result{1, 1 if expected == .Cancelled else 0, expected})
	}
}
