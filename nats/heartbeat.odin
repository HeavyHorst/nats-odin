package nats

import "core:nbio"
import "core:time"

Heartbeat_Options :: struct {
	interval: time.Duration, // Zero disables client-initiated heartbeats.
	timeout: time.Duration, // Maximum time for the heartbeat PONG.
}

DEFAULT_HEARTBEAT :: Heartbeat_Options{interval = 30 * time.Second, timeout = 5 * time.Second}

@(private)
schedule_heartbeat :: proc(c: ^Connection) {
	assert(c.heartbeat_timer == nil)
	if c.heartbeat.interval > 0 {
		c.heartbeat_timer = nbio.timeout_poly(timer_delay(c.heartbeat.interval), c, on_heartbeat)
	}
}

@(private)
clear_heartbeat_timer :: proc(c: ^Connection) {
	if c.heartbeat_timer != nil {
		nbio.remove(c.heartbeat_timer)
		c.heartbeat_timer = nil
	}
}

@(private)
on_heartbeat :: proc(_: ^nbio.Operation, c: ^Connection) {
	c.heartbeat_timer = nil
	assert(c.state == .Ready)
	if c.heartbeat_pending {
		stop(c, .Timeout)
		return
	}
	err := enqueue(c, PING, limit = cap(c.pending))
	if err == .Backpressure {
		// A busy transport is not necessarily stale. Retry on the next interval.
		schedule_heartbeat(c)
		return
	}
	if err != .None { return } // Transport is already closing.
	c.ping_sent += 1
	c.heartbeat_ping = c.ping_sent
	c.heartbeat_pending = true
	c.heartbeat_timer = nbio.timeout_poly(timer_delay(c.heartbeat.timeout), c, on_heartbeat)
}
