package jetstream

import "../nats"
import "core:nbio"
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
