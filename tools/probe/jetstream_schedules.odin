package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:net"
import "core:time"

// The Go peer reads the schedules and the repositioned durable after we close.
integration_schedules :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	Stream :: "SCHEDULES"
	r: JS_Result
	config := js.Stream_Config{name = Stream, subjects = {"sched.>"}, num_replicas = 1,
		allow_batched = true, allow_msg_schedules = true, allow_msg_ttl = true, allow_rollup = true}
	check := proc(_: ^nats.Connection, info: js.Stream_Info, err: js.Error, data: rawptr) {
		if err == nil { assert(info.config.allow_batched && info.config.allow_msg_schedules) }
		js_result(data, err)
	}
	assert(js.stream_create_or_update(&c, config, check, &r) == .None)
	js_wait(&r)
	r = {}
	config.description = "updated"
	_, err := js.stream_update(&c, config, check, &r)
	assert(err == .None)
	js_wait(&r)
	ack := proc(_: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
		assert(err == nil && ack.stream == Stream, fmt.tprintf("publish: %v", err))
		js_result(data, err)
	}
	for value in ([4]byte{1, 2, 3, 4}) {
		r = {}
		_, err = js.publish(&c, "sched.input", {value}, ack, &r)
		assert(err == .None)
		js_wait(&r)
	}
	r = {}
	_, err = js.consumer_create(&c, Stream, {name = "READER", filter_subject = "sched.input"},
		proc(_: ^nats.Connection, _: js.Consumer_Info, err: js.Error, data: rawptr) { js_result(data, err) }, &r)
	assert(err == .None)
	js_wait(&r)
	reset := proc(_: ^nats.Connection, result: js.Consumer_Reset, err: js.Error, data: rawptr) {
		assert(err == nil && result.info.name == "READER" && result.info.num_ack_pending == 0, fmt.tprintf("reset: %v", err))
		(^JS_Result)(data).sequence = result.reset_seq
		js_result(data, err)
	}
	for sequence in ([2]u64{0, 4}) {
		// Leave the first delivery unacknowledged. A default reset must replay it.
		b := JS_Batch{expected = {"\x01"}}
		_, err = js.next(&c, Stream, "READER", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
			assert(string(msg.data) == "\x01")
			(^JS_Batch)(data).delivered += 1
		}, js_done, &b)
		assert(err == .None)
		js_wait_batch(&c, &b, .Filled)
		r = {}
		_, err = js.consumer_reset(&c, Stream, "READER", reset, &r, sequence = sequence)
		assert(err == .None)
		js_wait(&r)
		assert(r.sequence == max(1, sequence))
	}
	r = {}
	_, err = js.publish(&c, "sched.cron", nil, ack, &r, conditions = {schedule = js.Publish_Schedule{
		trigger = "0 0 9 * * *", target = "sched.daily", time_zone = "Europe/Berlin", ttl_never = true}})
	assert(err == .None)
	js_wait(&r)
	group, open_err := js.publish_group_open(&c, 1)
	assert(open_err == .None)
	r = {}
	_, err = js.publish_group_send(&group, "sched.every", nil, ack, &r, conditions = {schedule = js.Publish_Schedule{
		trigger = time.Second, target = "sched.sample", source = "sched.input", ttl = 30 * time.Second, rollup = true}})
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.publish(&c, "sched.once", {42}, ack, &r, conditions = {schedule = js.Publish_Schedule{
		trigger = time.time_add(time.now(), 2 * time.Second), target = "sched.output"}})
	assert(err == .None)
	js_wait(&r)
	fmt.println("PASS: stream upsert/update, unacknowledged replay, explicit reset, cron, interval and one-time schedule ACKs")
}
