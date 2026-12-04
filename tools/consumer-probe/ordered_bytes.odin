package main

import "../../nats"
import js "../../jetstream"

Ordered_Bytes_Test :: struct {
	r: Result,
	first: u64,
	received: int,
	end: js.Fetch_End,
	reconnect: bool,
}

ordered_bytes_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	s := (^Ordered_Bytes_Test)(data)
	meta, ok := js.message_metadata(msg)
	assert(s.r.count == 0 && ok && meta.revision == s.first && meta.sequence == 1)
	s.r.count += 1
	s.r.byte_limit = i64(len(msg.subject) + len(msg.reply) + len(msg.headers) + len(msg.data))
	if s.reconnect { assert(nats.force_reconnect(c) == .None) }
}

ordered_bytes_done :: proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
	s := (^Ordered_Bytes_Test)(data)
	check(result.error)
	assert(!s.r.done && result.end == s.end && result.received == s.received && result.received == s.r.count)
	s.r.done = true
}

broker_ordered_bytes :: proc(c: ^nats.Connection) {
	// a1@1 and a4@4 have the same wire size: fixed-length ephemeral names,
	// equal subject/body length and single-digit sequence and pending fields.
	options := js.Ordered_Options{filter_subject = "cp.go.a", headers_only = true}
	s := Ordered_Bytes_Test{first = 1, received = 1, end = .Filled}
	_, err := js.ordered_fetch_no_wait(c, "CP_GO", 1, ordered_bytes_message, ordered_bytes_done, &s, options = options)
	assert(err == .None); wait(&s.r)
	size := s.r.byte_limit

	// An ample byte budget must not raise the count limit.
	s = {first = 1, received = 1, end = .Filled}
	_, err = js.ordered_fetch_no_wait(c, "CP_GO", 1, ordered_bytes_message, ordered_bytes_done, &s, options = options, max_bytes = 3 * size)
	assert(err == .None); wait(&s.r)

	// Count is deliberately larger than the delivered count. An exact byte
	// fill ends the operation as Filled without waiting for the count limit.
	s = {first = 1, received = 1, end = .Filled}
	_, err = js.ordered_fetch(c, "CP_GO", 3, ordered_bytes_message, ordered_bytes_done, &s, options = options, max_bytes = size)
	assert(err == .None); wait(&s.r)

	// Explicit stop wins even when the delivery fills the byte budget exactly.
	stopped := js.Ordered_Cursor{connection = c, stream = "CP_GO", options = options}
	s = {first = 1}
	s.r.ordered, err = js.ordered_cursor_fetch(&stopped, 3, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		ordered_bytes_message(c, msg, data)
		s := (^Ordered_Bytes_Test)(data)
		assert(js.ordered_stop(c, s.r.ordered) == .None)
		assert(!s.r.done, "stop must defer completion until the delivery callback returns")
	}, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
		s := (^Ordered_Bytes_Test)(data)
		assert(!s.r.done && s.r.count == 1 && result.received == 1)
		assert(result.end == .Failed && result.error == js.Error(nats.Error.Cancelled))
		s.r.done = true
	}, &s, max_bytes = size)
	assert(err == .None); wait(&s.r)
	barrier(c)
	assert(s.r.byte_limit == size && stopped.revision == 1 && stopped.pending == 0)

	for reconnect in ([2]bool{false, true}) {
		cursor := js.Ordered_Cursor{connection = c, stream = "CP_GO", options = options}
		before := nats.stats(c).reconnects
		s = {first = 1, received = 1, end = .Exhausted, reconnect = reconnect}
		_, err = js.ordered_cursor_fetch(&cursor, 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = 2 * size - 1)
		assert(err == .None); wait(&s.r)
		assert(cursor.revision == 1 && cursor.pending == 0)
		assert(nats.stats(c).reconnects == before + u64(1 if reconnect else 0))

		// No room for even the first delivery: the position must not advance.
		s = {end = .Exhausted}
		_, err = js.ordered_cursor_fetch_no_wait(&cursor, 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = size - 1)
		assert(err == .None); wait(&s.r)
		assert(cursor.revision == 1 && cursor.pending == 0)
		s = {first = 4, received = 1, end = .Filled}
		_, err = js.ordered_cursor_fetch_no_wait(&cursor, 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = size)
		assert(err == .None); wait(&s.r)
		assert(cursor.revision == 4 && cursor.pending == 0)
	}
}

wire_ordered_bytes :: proc(c: ^nats.Connection) {
	// The peer uses a fixed-length ACK subject, including the generated name.
	Size :: i64(len("test$JS.ACK.O_BYTES.00000000000000000000000000000000.1.4.1.1.0a"))
	cursor := js.Ordered_Cursor{connection = c, stream = "O_BYTES"}
	s: Ordered_Bytes_Test
	id, err := js.ordered_cursor_fetch(&cursor, 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = -1)
	assert(id == 0 && err == .Invalid_Argument && cursor.pending == 0)
	id, err = js.ordered_fetch_no_wait(c, "O_BYTES", js.MAX_BATCH + 1, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = Size)
	assert(id == 0 && err == .Invalid_Argument)

	s = {first = 4, received = 1, end = .Filled}
	_, err = js.ordered_fetch_no_wait(c, "O_BYTES", 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = Size)
	assert(err == .None); wait(&s.r)

	s = {first = 4, received = 1, end = .Exhausted}
	_, err = js.ordered_cursor_fetch(&cursor, 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = 2 * Size - 1)
	assert(err == .None); wait(&s.r)
	assert(cursor.revision == 4 && cursor.pending == 0)

	s = {first = 7, received = 1, end = .Filled}
	_, err = js.ordered_cursor_fetch_no_wait(&cursor, 3, ordered_bytes_message, ordered_bytes_done, &s, max_bytes = Size)
	assert(err == .None); wait(&s.r)
	assert(cursor.revision == 7 && cursor.pending == 0)
}
