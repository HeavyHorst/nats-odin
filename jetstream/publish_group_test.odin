package jetstream

import "../nats"
import "core:nbio"
import "core:testing"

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
		pending_at_registration, pending_at_done, completed: int,
	}
	group, open_err := publish_group_open(&c, 2)
	assert(open_err == .None)
	s := State{group = new_clone(group), register = register}
	_, first_err := publish_group_send(s.group, "held", nil, proc(c: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
		s := (^State)(data)
		assert(e == Error(nats.Error.Disconnected) && c.error == .TLS)
		nats.close(c)
		assert(s.register(s.group, proc(_: ^nats.Connection, data: rawptr) {
			s := (^State)(data)
			s.pending_at_done = publish_group_pending(s.group)
			s.completed += 1
			free(s.group)
			s.group = nil
		}, s) == .None)
		s.pending_at_registration = publish_group_pending(s.group)
	}, &s)
	assert(first_err == .None)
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
