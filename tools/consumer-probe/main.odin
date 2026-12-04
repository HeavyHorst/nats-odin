package main

import "../../nats"
import js "../../jetstream"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:os"
import "core:strings"
import "core:time"

Result :: struct { done: bool, count: int, id: js.Consume_ID, ordered: js.Ordered_ID, pin: string, byte_limit: i64 }

wait :: proc(r: ^Result) {
	assert(nbio.run_until(&r.done) == nil && r.done)
}
check :: proc(err: js.Error) { assert(err == nil, fmt.tprintf("JetStream: %v", err)) }
consumer :: proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
	check(err)
	assert(info.name != "" && info.created != "")
	(^Result)(data).done = true
}
done :: proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
	check(err)
	r := (^Result)(data)
	assert(!r.done)
	r.done = true
}

main :: proc() {
	assert(len(os.args) == 2 || len(os.args) == 3 && (os.args[2] == "wire" || os.args[2] == "ordered-ws"))
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	tracker: mem.Tracking_Allocator
	mem.tracking_allocator_init(&tracker, context.allocator)
	defer mem.tracking_allocator_destroy(&tracker)
	defer assert(len(tracker.allocation_map) == 0, fmt.tprintf("leaked allocations: %v", tracker.allocation_map))
	context.allocator = mem.tracking_allocator(&tracker)
	connect := proc(c: ^nats.Connection, url: string, reconnect: Maybe(nats.Reconnect_Options) = nil) {
		assert(nats.connect_urls(c, {url}, reconnect = reconnect) == .None)
		for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
		assert(c.state == .Ready)
	}
	if len(os.args) == 3 {
		c := new(nats.Connection)
		connect(c, os.args[1])
		if os.args[2] == "wire" {
			wire(c) // Releases the closed connection from its final Next callback.
		} else {
			wire_ordered_ws(c)
			free(c)
		}
		return
	}
	c: nats.Connection
	connect(&c, os.args[1])
	broker_ordered_messages(&c)
	broker_ordered_relative(&c)
	{
		reset: nats.Connection
		connect(&reset, os.args[1], nats.Reconnect_Options{max_attempts = 1, wait = time.Millisecond})
		broker_ordered_per_subject(&c, &reset)
		nats.close(&reset)
		for reset.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	}
	r: Result
	_, err := js.consumer_info(&c, "CP_GO", "GO_CONFIG", proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err)
		cfg := info.config
		assert(cfg.description == "from Go" && cfg.ack_policy == "all" && cfg.deliver_policy == "by_start_sequence")
		assert(cfg.opt_start_seq == 2 && len(cfg.filter_subjects) == 2 && cfg.filter_subjects[1] == "cp.go.b")
		assert(cfg.max_ack_pending == 7 && cfg.max_waiting == 9 && cfg.max_batch == 3 && cfg.max_expires == time.Second)
		assert(cfg.max_bytes == 4096 && cfg.mem_storage && cfg.num_replicas == 1 && cfg.sample_freq == "25%")
		assert(cfg.metadata["owner"] == "go" && len(cfg.backoff) == 2 && cfg.backoff[1] == 3 * time.Second)
		assert(info.num_pending == 4 && info.num_waiting == 0 && info.delivered.stream_seq == 1)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)

	// StopAfter spans two rounds and must shrink the final request from 2 to 1.
	r = {}
	r.id, err = js.consume(&c, "CP_GO", "GO_CONFIG", 2, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		expected := [3]string{"b2", "a4", "b5"}
		revisions := [3]u64{2, 4, 5}
		assert(string(msg.data) == expected[r.count])
		meta, ok := js.message_metadata(msg)
		assert(ok && meta.revision == revisions[r.count] && meta.sequence == u64(r.count + 1))
		assert(js.ack(c, msg.reply) == .None)
		r.count += 1
	}, done, &r, expires = 200 * time.Millisecond, options = {stop_after = 3, max_bytes = 256})
	assert(err == .None); wait(&r); assert(r.count == 3)
	assert(js.consume_stop(&c, r.id) == .Invalid_Argument)

	// Keep the pull within this broker consumer's MaxRequestBatch.
	r = {}
	reason_seen := false
	_, err = nats.subscribe(&c, "$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.CP_GO.GO_CONFIG",
		proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
			advisory: struct { reason: string, stream_seq: u64 }
			assert(json.unmarshal(msg.data, &advisory, allocator = context.temp_allocator) == nil)
			assert(advisory.reason == "consumer parity" && advisory.stream_seq == 6)
			(^bool)(data)^ = true
		}, &reason_seen)
	assert(err == .None)
	it := js.Messages{connection = &c, stream = "CP_GO", consumer = "GO_CONFIG"}
	assert(js.messages_start(&it, {max_messages = 3}, expires = 200 * time.Millisecond) == .None)
	assert(js.messages_next(&it, proc(c: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		check(err)
		assert(string(msg.data) == "a6")
		assert(js.term_with_reason(c, msg.reply, "consumer parity") == .None)
		(^Result)(data).done = true
	}, &r) == .None)
	wait(&r)
	assert(js.messages_stop(&it) == .None)
	assert(nbio.run_until(&reason_seen) == nil && reason_seen)
	r = {}
	_, err = js.next_no_wait(&c, "CP_GO", "GO_CONFIG", proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("StopAfter/Next left unexpected delivery")
	}, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
		check(result.error)
		assert(result.end == .Exhausted && result.received == 0)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)

	// Config sent by Odin is independently read and checked by nats.go.
	r = {}
	metadata := make(map[string]string)
	defer delete(metadata)
	metadata["owner"] = "odin"
	_, err = js.consumer_create(&c, "CP_GO", {
		name = "ODIN_CONFIG", description = "from Odin", ack_policy = "none",
		deliver_policy = "last_per_subject", filter_subjects = {"cp.go.a", "cp.go.c"},
		replay_policy = "instant", headers_only = true, inactive_threshold = time.Minute,
		max_waiting = 11, max_batch = 4, max_expires = 2 * time.Second, max_bytes = 8192,
		num_replicas = 1, mem_storage = true, metadata = metadata,
	}, consumer, &r)
	assert(err == .None); wait(&r)
	r = {}
	_, err = js.consumer_create(&c, "CP_GO", {name = "EPHEMERAL", ephemeral = true, ack_policy = "none", inactive_threshold = time.Minute},
		proc(c: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
			check(err); assert(info.config.durable_name == "" && info.config.ephemeral)
			config := info.config
			config.description = "updated ephemeral"
			_, start := js.consumer_update(c, "CP_GO", config, proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
				check(err)
				assert(info.config.ephemeral && info.config.description == "updated ephemeral")
				(^Result)(data).done = true
			}, data)
			assert(start == .None)
		}, &r)
	assert(err == .None); wait(&r)
	r = {}
	_, err = js.consumer_create(&c, "CP_GO", {ack_policy = "none"}, proc(c: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err); assert(info.config.ephemeral && len(info.name) == 32)
		_, start := js.consumer_delete(c, "CP_GO", info.name, proc(_: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
			check(err); assert(result.success)
			(^Result)(data).done = true
		}, data)
		assert(start == .None)
	}, &r)
	assert(err == .None); wait(&r)

	// Draining from a callback delivers the rest of this batch, but never
	// renews it; Stop would discard that second delivery.
	r = {}
	_, err = js.consumer_create(&c, "CP_GO", {name = "DRAIN"}, consumer, &r)
	assert(err == .None); wait(&r); r = {}
	r.id, err = js.consume(&c, "CP_GO", "DRAIN", 2, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		expected := [2]string{"a1", "b2"}
		assert(string(msg.data) == expected[r.count])
		if r.count == 0 { assert(js.consume_drain(c, r.id) == .None) }
		r.count += 1
		assert(js.ack(c, msg.reply) == .None)
	}, done, &r, expires = 200 * time.Millisecond)
	assert(err == .None); wait(&r); assert(r.count == 2)
	r = {}
	_, err = js.consumer_info(&c, "CP_GO", "DRAIN", proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err); assert(info.num_pending == 4 && info.delivered.stream_seq == 2)
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)

	// Multi-filter ordered recovery uses the same options on recreated consumers.
	r = {}
	r.ordered, err = js.ordered_consume(&c, "CP_GO", 1, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		expected := [3]string{"c3", "a4", "a6"}
		assert(string(msg.data) == expected[r.count])
		r.count += 1
		if r.count == 1 || r.count == 3 { assert(nats.force_reconnect(c) == .None) }
	}, done, &r, options = {start_sequence = 2, filter_subjects = {"cp.go.a", "cp.go.c"}, stop_after = 3,
		replay_original = true, inactive_threshold = time.Minute}, expires = 200 * time.Millisecond)
	assert(err == .None); wait(&r); assert(r.count == 3)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.state == .Ready)
	r = {}
	r.ordered, err = js.ordered_consume(&c, "CP_GO", 2, proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("drain during CREATE must not start a pull")
	}, done, &r, options = {filter_subject = "cp.go.a"})
	assert(err == .None && js.ordered_drain(&c, r.ordered) == .None)
	wait(&r)
	r = {}
	r.ordered, err = js.ordered_consume(&c, "CP_GO", 2, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		expected := [2]string{"a1", "a4"}
		assert(string(msg.data) == expected[r.count])
		if r.count == 0 { assert(js.ordered_drain(c, r.ordered) == .None) }
		r.count += 1
	}, done, &r, options = {filter_subject = "cp.go.a"}, expires = 200 * time.Millisecond)
	assert(err == .None); wait(&r); assert(r.count == 2)
	broker_prefetch(&c)
	broker_ordered_cursor(&c)
	broker_ordered_bytes(&c)
	priority(&c)
	r = {}
	_, err = js.consumer_create(&c, "CP_GO", {name = "QUOTA"}, consumer, &r)
	assert(err == .None); wait(&r)
	r = {}
	_, err = js.consume(&c, "CP_GO", "QUOTA", 3, proc(c: ^nats.Connection, _: nats.Message, data: rawptr) {
		(^Result)(data).count += 1
		assert(nats.force_reconnect(c) == .None)
	}, done, &r, options = {stop_after = 1})
	assert(err == .None); wait(&r); assert(r.count == 1)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(c.state == .Ready)

	// Opt out of resuming a continuous pull while Core itself reconnects.
	r = {}
	r.id, err = js.consume(&c, "CP_GO", "DRAIN", 1, proc(_: ^nats.Connection, _: nats.Message, _: rawptr) {
		panic("message arrived before forced disconnect")
	}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Disconnected))
		(^Result)(data).done = true
	}, &r, options = {stop_on_disconnect = true})
	assert(err == .None && nats.force_reconnect(&c) == .None)
	wait(&r)
	nats.close(&c)
	for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
	assert(nbio.run() == nil)
	fmt.println("PASS: Go config/ACK/Next, StopAfter, byte budgets, Messages and Ordered prefetch/drain, ordered cursor and multi-filter recovery, priority, reconnect opt-out")
}

priority :: proc(c: ^nats.Connection) {
	r: Result
	_, err := js.consumer_create(c, "CP_GO", {name = "PINNED", priority_policy = "pinned_client",
		priority_timeout = time.Minute, priority_groups = {"blue"}}, consumer, &r)
	assert(err == .None); wait(&r); r = {}
	for i in 0..<2 {
		r.done = false
		_, err = js.fetch(c, "CP_GO", "PINNED", i + 1, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			r := (^Result)(data)
			pin, found := nats.header_value(msg, "Nats-Pin-Id")
			assert(found && pin != "")
			if r.pin == "" { r.pin = strings.clone(pin) } else { assert(r.pin == pin) }
			expected := [2]string{"a1", "b2"}
			assert(string(msg.data) == expected[r.count])
			// The fixture stores no headers on these messages. The next
			// subject, ACK subject and two-byte body have the same lengths.
			r.byte_limit = i64(len(msg.subject) + len(msg.reply) + len(msg.data))
			r.count += 1
			assert(js.ack(c, msg.reply) == .None)
		}, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
			check(result.error); assert(result.received == 1 && result.end == .Filled)
			(^Result)(data).done = true
		}, &r, timeout = time.Second, max_bytes = r.byte_limit, priority = {group = "blue", id = r.pin, pinned = true})
		assert(err == .None); wait(&r)
	}
	stale_pin := r.pin
	defer delete(stale_pin)
	r = {}
	_, err = js.consumer_info(c, "CP_GO", "PINNED", proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err)
		assert(len(info.priority_groups) == 1 && info.priority_groups[0].pinned_client_id != "")
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r); r = {}
	_, err = js.consumer_unpin(c, "CP_GO", "PINNED", "blue", done, &r)
	assert(err == .None); wait(&r); r = {}
	_, err = js.consumer_info(c, "CP_GO", "PINNED", proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
		check(err)
		assert(len(info.priority_groups) == 0 || info.priority_groups[0].pinned_client_id == "")
		(^Result)(data).done = true
	}, &r)
	assert(err == .None); wait(&r)
	r = {}
	r.id, err = js.consume(c, "CP_GO", "PINNED", 1, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Result)(data)
		pin, _ := nats.header_value(msg, "Nats-Pin-Id")
		assert(pin != "")
		if r.pin == "" { r.pin = strings.clone(pin) } else { assert(r.pin == pin) }
		expected := [2]string{"c3", "a4"}
		assert(string(msg.data) == expected[r.count])
		r.count += 1
		assert(js.ack(c, msg.reply) == .None)
	}, done, &r, expires = 200 * time.Millisecond, options = {stop_after = 2, priority = {group = "blue", pinned = true, id = stale_pin}})
	assert(err == .None); wait(&r); assert(r.count == 2)
	assert(r.pin != stale_pin)
	delete(r.pin)
	r = {}
	_, err = js.consumer_create(c, "CP_GO", {name = "OVERFLOW", priority_policy = "overflow", priority_groups = {"blue"}}, consumer, &r)
	assert(err == .None); wait(&r)
	for threshold, i in ([3]i64{7, 6, 0}) {
		r = {count = i}
		_, err = js.fetch(c, "CP_GO", "OVERFLOW", 1, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
			r := (^Result)(data)
			expected := [3]string{"never", "a1", "b2"}
			assert(string(msg.data) == expected[r.count])
		}, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
			r := (^Result)(data)
			if r.count == 0 { assert(result.error == js.Error(nats.Error.Timeout)) }
			else { check(result.error) }
			assert(result.received == (0 if r.count == 0 else 1))
			r.done = true
		}, &r, timeout = 200 * time.Millisecond,
			priority = {group = "blue", min_pending = threshold, min_ack_pending = 1 if i == 2 else 0})
		assert(err == .None); wait(&r)
	}
}
