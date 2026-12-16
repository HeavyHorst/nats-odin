package jetstream

import "../nats"
import "core:nbio"
import "core:testing"
import "core:time"

@(test)
test_scheduled_publish_rejects_invalid_options_before_send :: proc(t: ^testing.T) {
	c: nats.Connection
	group, err := publish_group_open(&c, 1)
	assert(err == .None)
	unexpected := proc(_: ^nats.Connection, _: Pub_Ack, _: Error, _: rawptr) { panic("unexpected publish callback") }
	for schedule in ([?]Publish_Schedule{
		{target = "out"}, {trigger = time.Second}, {trigger = time.Second, target = "in"},
		{trigger = time.Second - 1, target = "out"}, {trigger = " ", target = "out"},
		{trigger = time.Second, target = "out.*"}, {trigger = time.Second, target = "out", source = "bad..name"},
		{trigger = time.Second, target = "out", time_zone = "UTC"},
		{trigger = time.now(), target = "out", time_zone = "UTC"},
		{trigger = "@hourly", target = "out", ttl = -1},
		{trigger = "@hourly", target = "out", ttl_never = true, ttl = time.Second},
	}) {
		id, start_err := publish_group_send(&group, "in", nil, unexpected, conditions = {schedule = schedule})
		testing.expect(t, id == 0 && start_err == .Invalid_Argument && publish_group_pending(&group) == 0)
	}
	for name in ([3]string{"nats-SCHEDULE", "Nats-Schedule-Target", "Nats-Schedule-Time-Zone"}) {
		id, start_err := publish(&c, "in", nil, unexpected, headers = {{name, "conflict"}},
			conditions = {schedule = Publish_Schedule{trigger = time.Second, target = "out"}})
		testing.expect(t, id == 0 && start_err == .Invalid_Argument)
	}
}

@(test)
test_publish_group_finish_during_failed_tls_send :: proc(t: ^testing.T) {
	test_publish_group_completion_during_failed_tls_send(t, publish_group_finish)
}

@(test)
test_publish_group_when_idle_during_failed_tls_send :: proc(t: ^testing.T) {
	test_publish_group_completion_during_failed_tls_send(t, publish_group_when_idle)
}

@(private)
test_publish_group_completion_during_failed_tls_send :: proc(t: ^testing.T,
	register: proc(^Publish_Group, Publish_Group_Done, rawptr) -> nats.Error) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
	State :: struct {
		group: ^Publish_Group,
		register: proc(^Publish_Group, Publish_Group_Done, rawptr) -> nats.Error,
		pending_at_registration, pending_at_done, completed, disconnected: int,
	}
	group, open_err := publish_group_open(&c, 2)
	assert(open_err == .None)
	s := State{group = new_clone(group), register = register}
	_, first_err := publish_group_send(s.group, "held", nil, proc(c: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
		s := (^State)(data)
		assert(e == Error(nats.Error.Disconnected) && c.error == .TLS)
		nats.close(c)
		assert(s.disconnected == 0)
		assert(s.register(s.group, proc(_: ^nats.Connection, data: rawptr) {
			s := (^State)(data)
			assert(s.disconnected == 1)
			s.pending_at_done = publish_group_pending(s.group)
			s.completed += 1
			free(s.group)
			s.group = nil
		}, s) == .None)
		s.pending_at_registration = publish_group_pending(s.group)
	}, &s)
	assert(first_err == .None)
	// Park on a full group, then give a second send room to fail synchronously.
	// That send must roll back before either notification uses or frees the group.
	s.group.limit = 1
	assert(publish_group_when_writable(s.group, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		s := (^State)(data)
		assert(err == .Disconnected && s.disconnected == 0 && publish_group_pending(s.group) == 0)
		s.disconnected += 1
	}, &s) == .None)
	s.group.limit = 2
	c.tls.pumping = false
	id, start_err := publish_group_send(s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, _: Error, _: rawptr) {
		panic("failed send dispatched a result")
	})
	testing.expect(t, id == 0 && start_err == .Disconnected)
	testing.expect(t, s.pending_at_registration == 1 && s.pending_at_done == 0 && s.group == nil)
	assert(nbio.run() == nil)
	testing.expect(t, s.completed == 1)
}

@(test)
test_publish_group_when_idle_reentrant_and_cleanup :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
	State :: struct {
		group: Publish_Group,
		idle, cleaned, finished: int,
	}
	s: State
	open_err: nats.Error
	s.group, open_err = publish_group_open(&c, 1)
	assert(open_err == .None)
	defer {
		c.tls.pumping = false
		nats.close(&c)
	}
	count := proc(_: ^nats.Connection, data: rawptr) { (^int)(data)^ += 1 }
	unopened: Publish_Group
	assert(publish_group_when_idle(&unopened, count, &s.idle) == .Invalid_State)
	assert(publish_group_when_idle(&s.group, nil) == .Invalid_Argument)
	assert(publish_group_when_idle(&s.group, count, &s.idle) == .None && s.idle == 1)

	id, err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
		s := (^State)(data)
		assert(e == Error(nats.Error.Cancelled) && publish_group_pending(&s.group) == 0)
		assert(publish_group_when_idle(&s.group, proc(_: ^nats.Connection, data: rawptr) {
			s := (^State)(data)
			assert(s.cleaned == 1 && publish_group_pending(&s.group) == 0)
			s.idle += 1
			// The waiter is removed and cleanup is over before this callback.
			_, err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
				assert(e == Error(Client_Error.Publisher_Closed))
				(^State)(data).cleaned += 1
			}, s)
			assert(err == .None)
		}, s) == .None)
		assert(s.idle == 1) // The current result callback has not returned.
		_, err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
			s := (^State)(data)
			assert(e == Error(Client_Error.Publisher_Closed) && s.idle == 1)
			s.cleaned += 1
		}, s)
		assert(err == .None)
	}, &s)
	assert(err == .None && nats.cancel_request(&c, id) == .None)
	assert(s.idle == 1 && publish_group_pending(&s.group) == 1)
	assert(publish_group_when_idle(&s.group, count, &s.idle) == .Invalid_State)
	assert(publish_group_finish(&s.group, count, &s.finished) == .Invalid_State)
	assert(publish_group_cleanup(&s.group) == .None)
	testing.expect(t, s.idle == 2 && s.cleaned == 1 && s.finished == 0 && publish_group_pending(&s.group) == 1)

	assert(publish_group_finish(&s.group, count, &s.finished) == .None)
	assert(publish_group_when_idle(&s.group, count, &s.idle) == .Invalid_State)
	assert(publish_group_cleanup(&s.group) == .None)
	assert(nbio.run() == nil)
	testing.expect(t, s.idle == 2 && s.cleaned == 2 && s.finished == 1 && publish_group_pending(&s.group) == 0)
}

@(test)
test_publish_group_when_writable_timeout :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
	defer { c.tls.pumping = false; nats.close(&c) }
	g, open_err := publish_group_open(&c, 1)
	assert(open_err == .None)
	Wait :: struct { err: nats.Error, calls: int, done: bool }
	w: Wait
	on_wait := proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		w := (^Wait)(data)
		w.err, w.calls, w.done = err, w.calls + 1, true
	}
	unopened: Publish_Group
	assert(publish_group_when_writable(&unopened, on_wait, &w) == .Invalid_State)
	assert(publish_group_when_writable(&g, nil) == .Invalid_Argument)
	assert(publish_group_when_writable(&g, on_wait, &w, stall_wait = 0) == .Invalid_Argument)
	assert(publish_group_when_writable(&g, on_wait, &w, stall_wait = -time.Millisecond) == .Invalid_Argument)
	assert(w.calls == 0)
	assert(publish_group_when_writable(&g, on_wait, &w, stall_wait = time.Nanosecond) == .None)
	assert(w.calls == 1 && w.err == .None)
	id, err := publish_group_send(&g, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, _: rawptr) {
		assert(e == Error(nats.Error.Cancelled))
	})
	assert(err == .None)
	Wait_Duration :: 10 * time.Millisecond
	w = {}
	time.sleep(2 * Wait_Duration) // Let nbio's cached clock age before registration.
	start := time.tick_now()
	assert(publish_group_when_writable(&g, on_wait, &w, stall_wait = Wait_Duration) == .None)
	assert(!w.done && publish_group_when_writable(&g, on_wait, &w) == .Invalid_State)
	assert(nbio.run_until(&w.done) == nil)
	testing.expect(t, w.calls == 1 && w.err == .Timeout && publish_group_pending(&g) == 1)
	testing.expect(t, time.tick_diff(start, time.tick_now()) >= Wait_Duration)

	w = {}
	assert(publish_group_when_writable(&g, on_wait, &w, stall_wait = Wait_Duration) == .None)
	// Deadline already passed when the slot opens, but the timer has not run.
	time.sleep(2 * Wait_Duration)
	assert(nats.cancel_request(&c, id) == .None)
	testing.expect(t, w.calls == 1 && w.err == .Timeout && publish_group_pending(&g) == 0)
	assert(nbio.run() == nil)
	testing.expect(t, w.calls == 1)
}

@(test)
test_publish_group_when_writable_reentrant_refill :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
	defer { c.tls.pumping = false; nats.close(&c) }
	State :: struct { group: Publish_Group, next: nats.Request_ID, results, ready, idle: int }
	s: State
	open_err: nats.Error
	s.group, open_err = publish_group_open(&c, 1)
	assert(open_err == .None)
	id, err := publish_group_send(&s.group, "held", nil, proc(c: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
		s := (^State)(data)
		assert(e == Error(nats.Error.Cancelled) && publish_group_pending(&s.group) == 0 && s.ready == 0)
		id, err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
			s := (^State)(data)
			assert(e == Error(nats.Error.Cancelled) && s.ready == 0)
			s.results += 1
		}, s)
		assert(err == .None && s.ready == 0)
		s.next = id
		s.results += 1
	}, &s)
	assert(err == .None)
	assert(publish_group_when_writable(&s.group, proc(_: ^nats.Connection, e: nats.Error, data: rawptr) {
		s := (^State)(data)
		assert(e == .None && s.results == 2 && s.idle == 0)
		s.ready += 1
		_, err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
			assert(e == Error(Client_Error.Publisher_Closed))
			(^State)(data).results += 1
		}, s)
		assert(err == .None)
	}, &s, stall_wait = time.Second) == .None)
	assert(publish_group_when_idle(&s.group, proc(_: ^nats.Connection, data: rawptr) {
		s := (^State)(data)
		assert(s.ready == 1 && s.results == 3)
		s.idle += 1
	}, &s) == .None)
	assert(publish_group_finish(&s.group, proc(_: ^nats.Connection, _: rawptr) { panic("unexpected finish") }) == .Invalid_State)
	assert(nats.cancel_request(&c, id) == .None && s.results == 1 && s.ready == 0)
	assert(nats.cancel_request(&c, s.next) == .None && s.ready == 1 && s.idle == 0)
	assert(publish_group_cleanup(&s.group) == .None && s.idle == 1)
	assert(nbio.run() == nil)
	testing.expect(t, s.ready == 1 && s.idle == 1)
}

@(test)
test_publish_group_when_writable_reentrant_teardown :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	for seal in ([2]bool{false, true}) {
		c: nats.Connection
		when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
		defer { c.tls.pumping = false; nats.close(&c) }
		State :: struct { group: Publish_Group, seal, result_returning: bool, notified, finished: int }
		s := State{seal = seal}
		open_err: nats.Error
		s.group, open_err = publish_group_open(&c, 1)
		assert(open_err == .None)
		id, err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
			s := (^State)(data)
			assert(e == Error(nats.Error.Cancelled))
			if s.seal {
				assert(publish_group_finish(&s.group, proc(_: ^nats.Connection, data: rawptr) {
					s := (^State)(data)
					assert(s.notified == 1 && s.result_returning)
					s.finished += 1
				}, s) == .None)
			} else {
				assert(publish_group_cleanup(&s.group) == .None)
			}
			assert(s.notified == 0 && s.finished == 0)
			s.result_returning = true
		}, &s)
		assert(err == .None)
		on_wait := proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
			s := (^State)(data)
			assert(err == .Cancelled && s.result_returning && s.finished == 0)
			s.notified += 1
		}
		assert(publish_group_when_writable(&s.group, on_wait, &s) == .None)
		assert(nats.cancel_request(&c, id) == .None && s.notified == 1 && s.finished == int(seal))
		assert(nbio.run() == nil)
		testing.expect(t, s.notified == 1 && s.finished == int(seal))
		if seal { assert(publish_group_when_writable(&s.group, on_wait, &s) == .Invalid_State) }
	}
}

@(test)
test_publish_group_writable_teardown_from_disconnect :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	State :: struct { group: Publish_Group, seal: bool, lifecycle, results, notices, finished: int, err: nats.Error }
	for seal in ([2]bool{false, true}) {
		c: nats.Connection
		when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
		s := State{seal = seal}
		open_err: nats.Error
		s.group, open_err = publish_group_open(&c, 1)
		assert(open_err == .None)
		_, send_err := publish_group_send(&s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, err: Error, data: rawptr) {
			s := (^State)(data)
			assert(s.lifecycle == 1 && s.notices == 0 && s.results == 0)
			assert(err == (Error(nats.Error.Disconnected) if s.seal else Error(Client_Error.Publisher_Closed)))
			s.results += 1
		}, &s)
		assert(send_err == .None)
		assert(publish_group_when_writable(&s.group, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
			s := (^State)(data)
			assert(s.lifecycle == 1 && s.results == 1 && s.finished == 0)
			s.notices += 1
			s.err = err
		}, &s) == .None)
		nats.set_lifecycle_handler(&c, proc(c: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
			if event != .Disconnected { return }
			s := (^State)(data)
			assert(s.results == 0 && s.lifecycle == 0)
			s.lifecycle += 1
			if s.seal {
				assert(publish_group_finish(&s.group, proc(_: ^nats.Connection, data: rawptr) {
					s := (^State)(data)
					assert(s.notices == 1)
					s.finished += 1
				}, s) == .None)
			} else { assert(publish_group_cleanup(&s.group) == .None) }
			nats.close(c)
		}, &s)
		// Make room for a second send solely to trigger an inline TLS disconnect.
		s.group.limit = 2
		c.tls.pumping = false
		id, failure := publish_group_send(&s.group, "trigger", nil, proc(_: ^nats.Connection, _: Pub_Ack, _: Error, _: rawptr) {
			panic("failed send dispatched a result")
		})
		assert(id == 0 && failure == .Disconnected && nbio.run() == nil)
		testing.expect_value(t, s.err, nats.Error.Disconnected)
		testing.expect(t, s.notices == 1 && s.finished == int(seal))
	}
}
