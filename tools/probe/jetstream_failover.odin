package main

import js "../../jetstream"
import "../../nats"
import "core:encoding/json"
import "core:fmt"
import "core:nbio"
import "core:strings"
import "core:time"

// Both clients share one durable. Each has one credit so neither can take
// the other's message, regardless of which pull the new leader sees first.
Failover_Pulls :: struct {
	it: js.Messages,
	consumed, iterated, done: bool,
}

start_failover_pulls :: proc(c: ^nats.Connection, p: ^Failover_Pulls, replicas: int) {
	js_consume_setup(c, replicas)
	// Exercise the election without heartbeat recovery, and the restart with it.
	heartbeat := 250 * time.Millisecond if replicas == 1 else time.Duration(0)
	_, err := js.consume(c, JS_Consume_Stream, JS_Consume_Consumer, 1,
		proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
			p := (^Failover_Pulls)(data)
			assert(!p.consumed && string(msg.data) == "resumed" && js.ack(c, msg.reply) == .None)
			p.consumed = true
		}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
			p := (^Failover_Pulls)(data)
			assert(err == nil && p.consumed && !p.done, fmt.tprintf("consume failover: %v", err))
			p.done = true
		}, p, expires = 4 * time.Second, timeout = 6 * time.Second, idle_heartbeat = heartbeat, options = {stop_after = 1})
	assert(err == .None)
	p.it = {connection = c, stream = JS_Consume_Stream, consumer = JS_Consume_Consumer}
	assert(js.messages_start(&p.it, {max_messages = 1, stop_after = 1}, expires = 4 * time.Second,
		timeout = 6 * time.Second, idle_heartbeat = heartbeat) == .None)
	assert(js.messages_next(&p.it, proc(c: ^nats.Connection, msg: nats.Message, err: js.Error, data: rawptr) {
		p := (^Failover_Pulls)(data)
		assert(err == nil && !p.iterated && string(msg.data) == "resumed", fmt.tprintf("iterator failover: %v", err))
		assert(js.ack(c, msg.reply) == .None)
		p.iterated = true
	}, p) == .None)
}

finish_failover_pulls :: proc(c: ^nats.Connection, p: ^Failover_Pulls) {
	js_consume_publish(c, "resumed")
	js_consume_publish(c, "resumed")
	assert(nbio.run_until(&p.done) == nil && p.done && p.consumed)
	assert(nbio.run_until(&p.iterated) == nil && p.iterated)
	assert(js.messages_stop(&p.it) == .None)
	r: JS_Result
	_, err := js.stream_delete(c, JS_Consume_Stream, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
}

// Confirm broker-side waiting credit, not just a local flush. INFO can be
// temporarily unavailable between the stepdown and the new leader's election.
wait_for_pulls :: proc(c: ^nats.Connection, previous := "") -> string {
	Info :: struct { result: JS_Result, leader: string, waiting: int }
	start := time.tick_now()
	for {
		p: Info
		_, err := js.consumer_info(c, JS_Consume_Stream, JS_Consume_Consumer,
			proc(_: ^nats.Connection, info: js.Consumer_Info, err: js.Error, data: rawptr) {
				p := (^Info)(data)
				p.waiting = info.num_waiting
				if cluster, ok := info.cluster.?; ok { p.leader = strings.clone(cluster.leader) }
				js_result(&p.result, err)
			}, &p, timeout = 400 * time.Millisecond)
		assert(err == .None && nbio.run_until(&p.result.done) == nil && p.result.done)
		if p.waiting == 2 && (previous == "" || p.leader != "" && p.leader != previous) { return p.leader }
		// A lost replacement can take a full six-second round to time out.
		assert(time.tick_since(start) < 8 * time.Second, fmt.tprintf("waiting for pulls: %v", p))
		delete(p.leader)
		assert(nbio.tick(25 * time.Millisecond) == nil)
	}
}

integration_consumer_stepdown :: proc(c: ^nats.Connection) {
	p: Failover_Pulls
	start_failover_pulls(c, &p, 3)
	before := wait_for_pulls(c)
	defer delete(before)
	assert(before != "")
	done := false
	_, err := nats.request(c, "$JS.API.CONSUMER.LEADER.STEPDOWN." + JS_Consume_Stream + "." + JS_Consume_Consumer, nil,
		proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
			reply: struct { success: bool }
			assert(err == .None && json.unmarshal(msg.data, &reply) == nil && reply.success, string(msg.data))
			(^bool)(data)^ = true
		}, &done)
	assert(err == .None && nbio.run_until(&done) == nil && done)
	after := wait_for_pulls(c, before)
	defer delete(after)
	finish_failover_pulls(c, &p)
	assert(nats.stats(c).reconnects == 0)
	fmt.println("PASS: consume and Messages resumed across R3 consumer election without Core reconnect:", before, "->", after)
}
