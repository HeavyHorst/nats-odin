package main

import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:os"
import "core:time"

integration_heartbeat :: proc(primary: net.Endpoint, scratch: string) {
	secondary := primary
	secondary.port += 1
	c: nats.Connection
	options := nats.Heartbeat_Options{interval = 200 * time.Millisecond, timeout = time.Second}
	assert(nats.connect(&c, primary, servers = {secondary}, heartbeat = options) == .None)
	wait_for_ready(&c)
	count := 0
	_, err := nats.subscribe(&c, "reply.odin", on_reply, &count)
	assert(err == .None)
	flush(&c)
	fmt.println("PRIMARY_READY")

	// The proxy holds the first heartbeat PONG so a flush can overlap it.
	held := fmt.aprintf("%s/held", scratch)
	defer delete(held)
	for !os.exists(held) { assert(nbio.tick(10 * time.Millisecond) == nil) }
	expired := false
	assert(nats.flush(&c, proc(c: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .Timeout && c.state == .Ready)
		(^bool)(data)^ = true
	}, &expired, 25 * time.Millisecond) == .None)
	done := false
	assert(nats.flush(&c, proc(_: ^nats.Connection, err: nats.Error, data: rawptr) {
		assert(err == .None)
		(^bool)(data)^ = true
	}, &done) == .None)
	first_pong := fmt.aprintf("%s/first-pong", scratch)
	defer delete(first_pong)
	for !os.exists(first_pong) { assert(nbio.tick(10 * time.Millisecond) == nil) }
	for _ in 0..<5 { assert(nbio.tick(10 * time.Millisecond) == nil) }
	assert(!done && c.state == .Ready)
	fmt.println("HEARTBEAT_PONG: flush is still pending")
	late_pong := fmt.aprintf("%s/late-pong", scratch)
	defer delete(late_pong)
	for !os.exists(late_pong) { assert(nbio.tick(10 * time.Millisecond) == nil) }
	for _ in 0..<3 { assert(nbio.tick(10 * time.Millisecond) == nil) }
	assert(expired && !done && c.state == .Ready)
	fmt.println("LATE_PONG: timed-out flush did not complete its successor")
	assert(nbio.run_until(&done) == nil && done)
	fmt.println("FLUSH_PONG: flush completed")

	start := time.tick_now()
	for c.state == .Ready { assert(nbio.tick(20 * time.Millisecond) == nil) }
	assert(c.error == .Timeout)
	fmt.printf("HEARTBEAT_TIMEOUT after %v\n", time.tick_since(start))
	wait_for_ready(&c)
	assert(nats.publish(&c, "reply.odin", nil) == .None)
	flush(&c)
	assert(count == 1)
	fmt.printf("RECOVERED: secondary flush and restored subscription after %v\n", time.tick_since(start))
	close(&c)
	assert(nbio.run() == nil && nbio.num_waiting() == 0)
}
