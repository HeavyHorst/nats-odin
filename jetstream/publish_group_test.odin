package jetstream

import "../nats"
import "core:nbio"
import "core:testing"

@(test)
test_publish_group_finish_during_failed_tls_send :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	c: nats.Connection
	when ODIN_TEST { nats.test_setup_tls_write_failure(&c) }
	State :: struct {
		group: ^Publish_Group,
		pending_at_seal, pending_at_done, completed: int,
	}
	group, open_err := publish_group_open(&c, 2)
	assert(open_err == .None)
	s := State{group = new_clone(group)}
	_, first_err := publish_group_send(s.group, "held", nil, proc(c: ^nats.Connection, _: Pub_Ack, e: Error, data: rawptr) {
		s := (^State)(data)
		assert(e == Error(nats.Error.Disconnected) && c.error == .TLS)
		nats.close(c)
		assert(publish_group_finish(s.group, proc(_: ^nats.Connection, data: rawptr) {
			s := (^State)(data)
			s.pending_at_done = publish_group_pending(s.group)
			s.completed += 1
			free(s.group)
			s.group = nil
		}, s) == .None)
		s.pending_at_seal = publish_group_pending(s.group)
	}, &s)
	assert(first_err == .None)
	c.tls.pumping = false
	id, start_err := publish_group_send(s.group, "held", nil, proc(_: ^nats.Connection, _: Pub_Ack, _: Error, _: rawptr) {
		panic("failed send dispatched a result")
	})
	testing.expect(t, id == 0 && start_err == .Disconnected)
	testing.expect(t, s.pending_at_seal == 1 && s.pending_at_done == 0 && s.group == nil)
	assert(nbio.run() == nil)
	testing.expect(t, s.completed == 1)
}
