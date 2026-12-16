package nats

import "base:runtime"
import "core:nbio"
import "core:net"
import "core:strings"
import "core:sync"
import "core:thread"
import "core:time"

// The worker may outlive a timeout, close, or reuse of the Connection. Only
// the event loop owns the timer and cursor; the worker owns no client data.
@(private) DNS_Lookup :: struct {
	host: string,
	addresses: [2][dynamic]net.Address,
	ready, refs: int,
	family, next: int,
	last_error: Error,
	timer: ^nbio.Operation,
}

@(private)
release_lookup :: proc(job: ^DNS_Lookup) {
	if sync.atomic_sub(&job.refs, 1) != 1 { return }
	for addresses in job.addresses { delete(addresses) }
	delete(job.host, runtime.heap_allocator())
	free(job, runtime.heap_allocator())
}

@(private)
clear_lookup :: proc(c: ^Connection) {
	if c.lookup == nil { return }
	if c.lookup.timer != nil { nbio.remove(c.lookup.timer) }
	release_lookup(c.lookup)
	c.lookup = nil
}

@(private)
resolve_target :: proc(c: ^Connection, host: string) {
	a := runtime.heap_allocator()
	c.lookup = new_clone(DNS_Lookup{host = strings.clone(host, a), refs = 2, last_error = .Dial_Failed}, a)
	started: bool
	{
		// The self-cleaning Thread itself can outlive the caller's allocator.
		context.allocator = a
		started = thread.create_and_start_with_poly_data(c.lookup, lookup_worker, self_cleanup = true) != nil
	}
	if !started {
		release_lookup(c.lookup)
		stop(c, .Dial_Failed)
		return
	}
	c.lookup.timer = nbio.timeout_poly(timer_delay(time.Millisecond), c, poll_lookup)
}

@(private)
lookup_worker :: proc(job: ^DNS_Lookup) {
	context.allocator = runtime.heap_allocator()
	for family, i in ([2]net.DNS_Record_Type{.IP4, .IP6}) {
		records: []net.DNS_Record
		if ODIN_OS != .Windows && strings.has_suffix(job.host, ".local") {
			server := net.IP4_mDNS_Broadcast if family == .IP4 else net.IP6_mDNS_Broadcast
			records, _ = net.get_dns_records_from_nameservers(job.host, family, {server}, nil, context.temp_allocator)
		} else {
			records, _ = net.get_dns_records_from_os(job.host, family, context.temp_allocator)
		}
		for record in records {
			#partial switch r in record {
			case net.DNS_Record_IP4: append(&job.addresses[i], net.Address(r.address))
			case net.DNS_Record_IP6: append(&job.addresses[i], net.Address(r.address))
			}
		}
		// Each published list is immutable. TCP can start while AAAA is pending.
		sync.atomic_store(&job.ready, i + 1)
	}
	release_lookup(job)
}

@(private)
poll_lookup :: proc(_: ^nbio.Operation, c: ^Connection) {
	job := c.lookup
	job.timer = nil
	ready := sync.atomic_load(&job.ready)
	for job.family < ready {
		addresses := job.addresses[job.family]
		if job.next == len(addresses) {
			job.family += 1
			job.next = 0
			continue
		}
		// Reserve one attempt for IPv6 until its address count is known.
		remaining := len(addresses) - job.next
		if job.family == 0 { remaining += len(job.addresses[1]) if ready == 2 else 1 }
		c.server.endpoint.address = addresses[job.next]
		job.next += 1
		dial_address(c, remaining)
		return
	}
	if ready == len(job.addresses) { stop(c, job.last_error); return }
	job.timer = nbio.timeout_poly(timer_delay(time.Millisecond), c, poll_lookup)
}
