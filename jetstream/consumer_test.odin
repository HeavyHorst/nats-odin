package jetstream

import "../nats"
import "base:runtime"
import "core:nbio"
import "core:strings"
import "core:testing"
import "core:time"

@(test)
test_message_metadata_numeric_boundaries :: proc(t: ^testing.T) {
	meta, ok := message_metadata({reply = "$JS.ACK.HUB.ACC.S.C.7.18446744073709551615.19.1767225600000000000.23"})
	testing.expect(t, ok && meta.domain == "HUB" && meta.stream == "S" && meta.consumer == "C" &&
		meta.deliveries == 7 && meta.revision == max(u64) && meta.sequence == 19 &&
		meta.timestamp == 1767225600000000000 && meta.pending == 23)
	for invalid in ([]string{
		"$JS.ACK.S.C.1.18446744073709551616.2.3.4",
		"$JS.ACK.HUB.ACC.S.C.18446744073709551616.1.2.3.4",
		"$JS.ACK.S.C.1.-1.2.3.4", "$JS.ACK.S.C.1.1.2.3.",
	}) {
		_, accepted := message_metadata({reply = invalid})
		testing.expectf(t, !accepted, "invalid ACK subject accepted: %s", invalid)
	}
	meta, ok = message_metadata({reply = "$JS.ACK._.ACC.S.C.1.2.3.4.0.extra"})
	testing.expect(t, ok && meta.domain == "" && meta.revision == 2 && meta.pending == 0)
}

@(test)
test_pull_pinned_header_size :: proc(t: ^testing.T) {
	added_line :: "Nats-Pin-Id: broker\r\n"
	no_stored_headers :: "NATS/1.0\r\n" + added_line + "\r\n"
	pin, added := pull_pin_header({headers = no_stored_headers})
	testing.expect(t, pin == "broker" && added == len(no_stored_headers))
	pin, added = pull_pin_header({headers = "NATS/1.0\r\nNats-Pin-Id: stored\r\nX: y\r\n" + added_line + "\r\n"})
	testing.expect(t, pin == "broker" && added == len(added_line))
}

@(test)
test_messages_waiting_deadline_during_close :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { calls: int, err: Error }
	r: Result
	c := nats.Connection{state = .Ready, receiving = true}
	it := Messages{connection = &c}
	p := new_clone(Messages_State{it = &it, c = &c, allocator = context.allocator,
		timeout = time.Millisecond})
	it.state = p
	messages_wait_for_slot(p, {code = 409, description = "Exceeded MaxWaiting"})
	assert(p.waiting_retry != nil)
	nats.close(&c)
	assert(c.state == .Closing) // Neither the socket completion nor its waiter has run.
	assert(messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: Error, data: rawptr) {
		r := (^Result)(data)
		r.calls += 1
		r.err = err
	}, &r) == .None)
	assert(nbio.run() == nil)
	testing.expect(t, r.calls == 0, "the retry deadline must not finish Next during close")
	// Model socket completion after the timer has run.
	c.state, c.receiving = .Closed, false
	if it.state != nil { messages_drive(it.state) }
	testing.expect(t, r.calls == 1 && r.err == Error(nats.Error.Disconnected) && it.closed)
}

@(test)
test_messages_stop_and_drain_cancel_next_timer :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { calls: int, err: Error }
	for drain in ([2]bool{true, false}) {
		r: Result
		c := nats.Connection{state = .Reconnecting}
		it := Messages{connection = &c}
		it.state = new_clone(Messages_State{it = &it, c = &c, allocator = context.allocator})
		assert(messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: Error, data: rawptr) {
			r := (^Result)(data)
			r.calls += 1
			r.err = err
		}, &r, max_wait = max(time.Duration)) == .None)
		// Submit the timer before cancellation; the largest delay must not
		// overflow nbio's absolute timer or complete this Next immediately.
		assert(nbio.tick(time.Millisecond) == nil)
		testing.expect(t, r.calls == 0)
		assert((messages_drain(&it) if drain else messages_stop(&it)) == .None)
		assert(nbio.run() == nil)
		testing.expect(t, r.calls == 1 && r.err == Error(nats.Error.Cancelled) && it.closed)
	}
}

@(test)
test_messages_next_deadline_precedes_late_delivery :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { calls: int, err: Error, saw_message: bool }
	r: Result
	c := nats.Connection{state = .Reconnecting}
	it := Messages{connection = &c}
	p := new_clone(Messages_State{it = &it, c = &c, allocator = context.allocator,
		queue = make([]Messages_Entry, 1)})
	it.state = p
	handler: Messages_Handler = proc(_: ^nats.Connection, msg: nats.Message, err: Error, data: rawptr) {
		r := (^Result)(data)
		r.calls += 1
		r.err = err
		r.saw_message = msg.subject == "late"
	}
	assert(messages_next(&it, handler, &r, max_wait = time.Millisecond) == .None)
	// Let the deadline pass, but drive the queued delivery before polling timers.
	time.sleep(2 * time.Millisecond)
	p.queue[0].msg.subject = strings.clone("late")
	p.count = 1
	messages_drive(p)
	testing.expect(t, r.calls == 1 && r.err == Error(nats.Error.Timeout) && !r.saw_message)
	assert(messages_next(&it, handler, &r, max_wait = time.Nanosecond) == .None)
	testing.expect(t, r.calls == 2 && r.err == nil && r.saw_message)
	assert(messages_stop(&it) == .None && nbio.run() == nil)
	testing.expect(t, r.calls == 2)
}

@(test)
test_messages_next_timeout_discards_deferred_heartbeat :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { it: ^Messages, timed_out: bool, calls: int, err: Error }
	c := nats.Connection{state = .Reconnecting}
	it := Messages{connection = &c}
	p := new_clone(Messages_State{it = &it, c = &c, allocator = context.allocator,
		options = {report_missing_heartbeat = true}, busy = true})
	it.state = p
	r := Result{it = &it}
	assert(messages_next(&it, proc(_: ^nats.Connection, _: nats.Message, err: Error, data: rawptr) {
		r := (^Result)(data)
		assert(err == Error(nats.Error.Timeout) && !r.timed_out)
		r.timed_out = true
		assert(messages_next(r.it, proc(_: ^nats.Connection, _: nats.Message, err: Error, data: rawptr) {
			r := (^Result)(data)
			r.calls += 1
			r.err = err
		}, r) == .None)
	}, &r, max_wait = time.Millisecond) == .None)
	// Model completion of a silent pull while a delivery callback is on stack.
	on_messages_done(&c, {error = Client_Error.No_Heartbeat}, p)
	assert(nbio.run_until(&r.timed_out) == nil && r.timed_out)
	p.busy = false
	messages_drive(p)
	testing.expect(t, r.calls == 0)
	assert(messages_stop(&it) == .None && nbio.run() == nil)
	testing.expect(t, r.calls == 1 && r.err == Error(nats.Error.Cancelled))
}

@(test)
test_ordered_retry_send_reentrant_teardown :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { it: ^Messages, state: ^Ordered_State, drain: bool, disconnects, callbacks: int }
	for fail_delete in ([2]bool{true, false}) {
		for drain in ([2]bool{true, false}) {
			c: nats.Connection
			when ODIN_TEST {
				context.allocator = runtime.heap_allocator()
				nats.test_setup_tls_write_failure(&c)
				id, err := nats.request(&c, "held", nil, proc(_: ^nats.Connection, _: nats.Message, err: nats.Error, _: rawptr) {
					assert(err == .Cancelled)
				})
				assert(err == .None && nats.cancel_request(&c, id) == .None)
			}
			it := Messages{connection = &c, stream = "ORDERED"}
			ordered := ordered_new(&c, it.stream, {}, time.Second, DEFAULT_TIMEOUT, {})
			if fail_delete { copy(ordered.name[:], "0123456789abcdef0123456789abcdef") }
			// No name means DELETE is rejected before reaching TLS, so in the
			// second case the send that fails is the CREATE publish.
			p := new_clone(Messages_State{it = &it, c = &c, ordered = ordered, allocator = context.allocator})
			it.state, ordered.iterator = p, p
			r := Result{it = &it, state = ordered, drain = drain}
			p.handler = proc(_: ^nats.Connection, _: nats.Message, err: Error, data: rawptr) {
				r := (^Result)(data)
				assert(r.disconnects == 1 && r.it.closed && r.it.state == nil && err == Error(nats.Error.Cancelled))
				r.callbacks += 1
			}
			p.data = &r
			nats.set_lifecycle_handler(&c, proc(c: ^nats.Connection, event: nats.Lifecycle_Event, err: nats.Error, data: rawptr) {
				if event != .Disconnected { return }
				r := (^Result)(data)
				p := r.it.state
				assert(err == .TLS && p.ordered == r.state)
				assert((messages_drain(r.it) if r.drain else messages_stop(r.it)) == .None)
				assert(p.ordered == r.state && p.ended && r.callbacks == 0)
				r.disconnects += 1
				nats.close(c) // Cancel Core retry; the test does not have a network peer.
			}, &r)
			c.tls.pumping = false
			ordered_retry(ordered)
			assert(nbio.run() == nil)
			testing.expect(t, c.state == .Closed && c.request_id == 1 && r.callbacks == 1)
		}
	}
}

@(test)
test_ordered_refill_tls_failure_waits_for_reconnect :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	when ODIN_TEST {
		context.allocator = runtime.heap_allocator()
		nats.test_setup_tls_write_failure(&c)
	}
	it := Messages{connection = &c, stream = "ORDERED"}
	ordered := ordered_new(&c, it.stream, {max_reset_attempts = 1}, time.Second, DEFAULT_TIMEOUT, {})
	copy(ordered.name[:], "0123456789abcdef0123456789abcdef")
	// Model a confirmed CREATE without a pull yet; the refill hits SSL_write.
	p := new_clone(Messages_State{it = &it, c = &c, ordered = ordered, allocator = context.allocator,
		stream = strings.clone(it.stream), options = {max_messages = 1, threshold_messages = 1}, expires = time.Second, timeout = DEFAULT_TIMEOUT})
	it.state, ordered.iterator = p, p
	c.tls.pumping = false
	messages_drive(p)
	assert(c.state == .Reconnecting && ordered.phase == .Waiting && ordered.reset_attempts == 0 && !p.ended)
	assert(messages_stop(&it) == .None)
	{
		context.allocator = runtime.heap_allocator()
		nats.close(&c)
	}
	testing.expect(t, nbio.run() == nil && c.state == .Closed && it.closed)
}
