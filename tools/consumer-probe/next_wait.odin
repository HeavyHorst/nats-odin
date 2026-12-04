package main

import "../../nats"
import js "../../jetstream"
import "core:nbio"
import "core:time"

wire_next_wait :: proc(c: ^nats.Connection, ordered: bool) {
	First_Wait :: 80 * time.Millisecond
	Replacement_Wait :: time.Second
	Expiry :: 5 * time.Second
	Budget :: 8 * time.Second
	Observation :: struct {
		it: ^js.Messages,
		started, stale_after: time.Tick,
		timed_out, delivered, done: Result,
	}
	it := js.Messages{connection = c, stream = "OP_NEXT_WAIT" if ordered else "WIRE"}
	if ordered {
		assert(js.ordered_messages_start(&it, options = {max_messages = 3}, expires = Expiry, timeout = Budget) == .None)
		barrier(c) // CREATE was confirmed; the callback sends the pull.
	} else {
		it.consumer = "NEXT_WAIT"
		assert(js.messages_start(&it, {max_messages = 3}, expires = Expiry, timeout = Budget) == .None)
	}
	barrier(c) // The peer holds this one pull open and delivers only on request.
	s := Observation{it = &it, started = time.tick_now()}
	assert(js.messages_next(&it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		s := (^Observation)(data)
		assert(!s.timed_out.done && err == js.Error(nats.Error.Timeout) && msg.subject == "")
		assert(time.tick_diff(s.started, time.tick_now()) >= First_Wait / 2)
		s.timed_out.done = true
		assert(js.messages_next(s.it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
			s := (^Observation)(data)
			check(err)
			assert(!s.delivered.done && string(msg.data) == "a")
			s.delivered.done = true
			assert(js.messages_next(s.it, proc(_: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
				s := (^Observation)(data)
				check(err)
				assert(!s.done.done && string(msg.data) == "b")
				s.done.done = true
			}, s, max_wait = 0) == .None)
		}, s, max_wait = Replacement_Wait) == .None)
		// Measure from after registration, so this is safely past its deadline.
		s.stale_after = time.tick_add(time.tick_now(), Replacement_Wait + 100 * time.Millisecond)
	}, &s, max_wait = First_Wait) == .None && !s.timed_out.done)
	// Fail before the pull itself can time out if Next never fires.
	deadline := time.tick_add(s.started, 2 * time.Second)
	for !s.timed_out.done {
		assert(time.tick_diff(time.tick_now(), deadline) > 0, "empty Next did not time out")
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(!s.delivered.done && nats.publish(c, "next.wait.a", nil) == .None)
	wait(&s.delivered)
	// Keep the zero-wait Next pending across the successful Next's old deadline.
	for time.tick_diff(time.tick_now(), s.stale_after) > 0 {
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(!s.done.done && nats.publish(c, "next.wait.b", nil) == .None)
	wait(&s.done)
	assert(js.messages_stop(&it) == .None)
	barrier(c)
}
