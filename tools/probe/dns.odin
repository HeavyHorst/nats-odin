package main

import "../../nats"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:time"

integration_dns :: proc(port: int, hosts, resolv_conf: string) {
	// Isolate resolver settings in this process. Unlisted records go to a
	// silent loopback nameserver with a one-second DNS receive timeout.
	net.dns_configuration.hosts_file = hosts
	net.dns_configuration.resolv_conf = resolv_conf
	c: nats.Connection
	for cancel in ([2]bool{true, false}) {
		tracker: mem.Tracking_Allocator
		mem.tracking_allocator_init(&tracker, context.allocator)
		defer mem.tracking_allocator_destroy(&tracker)
		context.allocator = mem.tracking_allocator(&tracker)
		assert(nats.connect_urls(&c, {"silent.test"}, timeout = 100 * time.Millisecond, reconnect = nats.Reconnect_Options{}) == .None)
		if cancel { close(&c) }
		else {
			for c.state != .Closed { assert(nbio.tick(time.Millisecond) == nil) }
			assert(c.error == .Timeout)
		}
		assert(len(tracker.allocation_map) == 0, "DNS worker retained the connection allocator after Closed")
	}
	// A is local, but AAAA cannot finish before the shared deadline.
	url := fmt.aprintf("ipv4.test:%d", port)
	defer delete(url)
	assert(nats.connect_urls(&c, {url}, timeout = 500 * time.Millisecond, reconnect = nats.Reconnect_Options{}) == .None)
	wait_for_ready(&c)
	flush(&c)
	close(&c)

	// Exhaust both IPv4 addresses, then fall back to the IPv6 result.
	attempts := 0
	options := nats.Client_Options{user_data = &attempts, dial = proc(ep: net.Endpoint, _: time.Duration, data: rawptr) -> (net.TCP_Socket, nats.Error) {
		n := (^int)(data)
		n^ += 1
		assert(net.family_from_address(ep.address) == (.IP4 if n^ <= 2 else .IP6))
		return {}, .Timeout if n^ == 1 else .Dial_Failed
	}}
	assert(nats.connect_urls(&c, {"failover.test"}, client = options, reconnect = nats.Reconnect_Options{}) == .None)
	assert(nbio.run() == nil && c.state == .Closed && c.error == .Dial_Failed && attempts == 3)
	fmt.println("PASS: DNS allocator lifetime on cancel/timeout, IPv4 before AAAA, IPv6 fallback")
}
