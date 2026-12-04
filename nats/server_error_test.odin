package nats

import "core:strings"
import "core:testing"

@(test)
test_subscription_revocation_matches_subject_queue_and_sid :: proc(t: ^testing.T) {
	c := Connection{state = .Ready, sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	defer delete(c.subscriptions)
	q: Receive_Queue
	target, err := subscribe_queue(&c, &q, "work", group = "workers")
	assert(err == .None)
	defer {
		remove_subscription(&c, target)
		assert(destroy_receive_queue(&q) == .None)
	}
	handler := proc(_: ^Connection, _: Message, _: rawptr) {}
	duplicate := subscribe(&c, "work", handler, queue = "workers") or_else 0
	other_group := subscribe(&c, "work", handler, queue = "other") or_else 0
	other_subject := subscribe(&c, "other", handler, queue = "workers") or_else 0
	assert(duplicate != 0 && other_group != 0 && other_subject != 0)
	defer remove_subscription(&c, duplicate)
	defer remove_subscription(&c, other_group)
	defer remove_subscription(&c, other_subject)
	assert(target == 1 && other_group == 3 && other_subject == 4)

	for detail in ([?]string{
		`Permissions Violation for Subscription to "work" using queue "workers" (sid "3")`,
		`Permissions Violation for Subscription to "work" using queue "workers" (sid "4")`,
		`Permissions Violation for Subscription to "work" using queue "workers" (sid "x")`,
	}) { report_subscription_permission(&c, detail) }
	for sid in ([?]Subscription_ID{target, duplicate, other_group, other_subject}) {
		testing.expect_value(t, subscription_error(&c, sid), .None)
	}
	receive_server_error(&c, `'Permissions Violation for Subscription to "work" using queue "workers" (sid "1")'`)
	testing.expect_value(t, subscription_error(&c, target), .Permission_Violation)
	testing.expect_value(t, q.err, .Permission_Violation)
	for sid in ([?]Subscription_ID{duplicate, other_group, other_subject}) {
		testing.expect_value(t, subscription_error(&c, sid), .None)
	}
}

@(test)
test_receive_queue_accepts_messages_after_replaying_denied_subscription :: proc(t: ^testing.T) {
	pool := Server_Pool{ready_once = true, recovering = true}
	c := Connection{state = .Ready, pool = &pool, sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	defer delete(c.subscriptions)
	q: Receive_Queue
	sid, err := subscribe_queue(&c, &q, "work", group = "workers")
	assert(err == .None)
	defer {
		remove_subscription(&c, sid)
		assert(destroy_receive_queue(&q) == .None)
	}
	receive_server_error(&c, `'Permissions Violation for Subscription to "work" using queue "workers"'`)
	testing.expect_value(t, q.err, .Permission_Violation)
	testing.expect_value(t, subscription_error(&c, sid), .Permission_Violation)

	// Simulate the handshake completing on a new socket, keeping sends in the
	// pending buffer. Then feed a delivery through the regular message parser.
	clear(&c.pending)
	c.state = .Await_Ready_Pong
	connected(&c)
	testing.expect(t, c.state == .Ready && strings.has_prefix(string(c.pending[:]), "SUB work workers 1\r\n"))
	testing.expect_value(t, subscription_error(&c, sid), .None)
	testing.expect_value(t, q.err, .None)
	c.input = make([dynamic]byte, 0, 1024)
	defer delete(c.input)
	append(&c.input, "MSG work 1 2\r\nok\r\n")
	parse_input(&c)
	testing.expect_value(t, q.count, 1)
	if q.count == 1 { testing.expect_value(t, string(q.entries[q.head].data), "ok") }
}
