package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strings"
import "core:time"

// Run against a fresh JetStream broker. A separate connection keeps writing
// while force_reconnect holds the watcher off the broker.
integration_kv_recover :: proc(endpoint: net.Endpoint) {
	watcher, writer: nats.Connection
	connect(&writer, endpoint)
	defer close(&writer)
	lifecycle: [nats.Lifecycle_Event]int
	nats.set_lifecycle_handler(&watcher, proc(_: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
		counts := (^[nats.Lifecycle_Event]int)(data)
		counts[event] += 1
	}, &lifecycle)
	assert(nats.connect(&watcher, endpoint, reconnect = nats.Reconnect_Options{
		max_attempts = 2, delay = proc(_: int, _: rawptr) -> time.Duration { return 700 * time.Millisecond },
	}) == .None)
	wait_for_ready(&watcher)
	bucket: KV_Result
	assert(js.bucket_create(&writer, {name = "WATCH_RECOVERY", storage = .Memory, history = 8}, kv_opened, &bucket) == .None)
	kv_wait(&bucket)
	b := bucket.bucket
	kv_scan_put(&writer, b, "key", 1)

	recovered, updates, cancelled, terminal, expired: KV_Scan_Probe
	defer {
		kv_scan_reset(&recovered)
		kv_scan_reset(&updates)
		kv_scan_reset(&cancelled)
		kv_scan_reset(&terminal)
		kv_scan_reset(&expired)
	}
	err: nats.Error
	for r in ([5]^KV_Scan_Probe{&recovered, &updates, &cancelled, &terminal, &expired}) {
		r.id, err = js.kv_watch(&watcher, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, r,
			options = {auto_recover = r != &terminal, updates_only = r != &recovered},
			timeout = 200 * time.Millisecond if r == &expired else js.DEFAULT_TIMEOUT)
		assert(err == .None && nbio.run_until(&r.snapshot) == nil && r.snapshot && !r.done)
	}
	assert(slice.equal(recovered.revisions[:], []u64{1}) && len(updates.revisions) == 0)
	assert(nats.force_reconnect(&watcher) == .None)
	for watcher.state != .Reconnecting { assert(nbio.tick(10 * time.Millisecond) == nil) }
	assert(!recovered.done && !updates.done && !cancelled.done)
	assert(terminal.done && terminal.err == js.Error(nats.Error.Disconnected))
	assert(js.kv_stop(&watcher, terminal.id) == .Invalid_Argument)
	assert(js.kv_stop(&watcher, cancelled.id) == .None)
	assert(cancelled.done && cancelled.err == js.Error(nats.Error.Cancelled))
	assert(js.kv_stop(&watcher, cancelled.id) == .Invalid_Argument)
	kv_scan_put(&writer, b, "key", 2)
	kv_scan_put(&writer, b, "key", 3)
	assert(watcher.state == .Reconnecting && lifecycle[.Disconnected] == 1 && lifecycle[.Reconnected] == 0)
	kv_scan_wait(&expired, nats.Error.Timeout)
	assert(watcher.state == .Reconnecting && js.kv_stop(&watcher, expired.id) == .Invalid_Argument)
	wait_for_ready(&watcher)
	kv_scan_put(&writer, b, "key", 4)
	kv_recover_wait_entries(&recovered, 4)
	kv_recover_wait_entries(&updates, 3)
	assert(slice.equal(recovered.revisions[:], []u64{1, 2, 3, 4}) && recovered.snapshot_count == 1)
	assert(slice.equal(updates.revisions[:], []u64{2, 3, 4}) && updates.snapshot_count == 0)
	assert(len(cancelled.revisions) == 0 && len(terminal.revisions) == 0 && len(expired.revisions) == 0)
	assert(lifecycle[.Connected] == 1 && lifecycle[.Reconnected] == 1)
	for r in ([2]^KV_Scan_Probe{&recovered, &updates}) {
		assert(js.kv_stop(&watcher, r.id) == .None)
		kv_scan_wait(r, nats.Error.Cancelled)
	}
	fmt.println("PASS: KV gap writes in order without duplicates; snapshot and app lifecycle preserved; cancel, timeout, and default disconnect terminate")

	// Use its own bucket so the consumer name is unambiguous. Deletion happens
	// on a live socket and invalidates the current pull; Core must stay Ready.
	stream :: "KV_WATCH_CONSUMER_LOSS"
	bucket = {}
	assert(js.bucket_create(&writer, {name = "WATCH_CONSUMER_LOSS", storage = .Memory, history = 8}, kv_opened, &bucket) == .None)
	kv_wait(&bucket)
	b = bucket.bucket
	kv_scan_put(&writer, b, "key", 1)
	kv_scan_reset(&recovered)
	recovered.id, err = js.kv_watch(&watcher, b, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &recovered,
		options = {auto_recover = true, resume_from_revision = 4})
	assert(err == .None && nbio.run_until(&recovered.snapshot) == nil && recovered.snapshot)
	assert(recovered.snapshot_count == 0 && len(recovered.revisions) == 0 && !recovered.done)
	consumer := kv_recover_consumer_name(&writer, stream)
	defer delete(consumer)
	kv_recover_delete_consumer(&writer, stream, consumer)
	// Losing the consumer before the first entry must keep the original floor.
	kv_scan_put(&writer, b, "key", 2)
	kv_scan_put(&writer, b, "key", 3)
	kv_scan_put(&writer, b, "key", 4)
	kv_scan_put(&writer, b, "key", 5)
	kv_recover_wait_entries(&recovered, 2)
	replacement := kv_recover_consumer_name(&writer, stream)
	defer delete(replacement)
	assert(consumer != replacement && slice.equal(recovered.revisions[:], []u64{4, 5}))

	// After callbacks have advanced the cursor, another deletion must resume
	// after revision 5, not replay the still-retained entries at 4 and 5.
	kv_recover_delete_consumer(&writer, stream, replacement)
	kv_scan_put(&writer, b, "key", 6)
	kv_scan_put(&writer, b, "key", 7)
	kv_recover_wait_entries(&recovered, 4)
	latest := kv_recover_consumer_name(&writer, stream)
	defer delete(latest)
	assert(latest != consumer && latest != replacement)
	assert(slice.equal(recovered.revisions[:], []u64{4, 5, 6, 7}) && !recovered.done && recovered.snapshot_count == 0)
	assert(watcher.state == .Ready && lifecycle[.Disconnected] == 1 && lifecycle[.Reconnected] == 1)
	close(&watcher)
	kv_scan_wait(&recovered, nats.Error.Disconnected)
	assert(lifecycle[.Closed] == 1 && js.kv_stop(&watcher, recovered.id) == .Invalid_Argument)
	fmt.println("PASS: KV resume floor survived consumer loss before delivery; second loss resumed after the last revision without duplicates or a Core reconnect")
}

kv_recover_delete_consumer :: proc(c: ^nats.Connection, stream, consumer: string) {
	removed := false
	_, err := js.consumer_delete(c, stream, consumer,
		proc(_: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
			assert(err == nil && result.success)
			(^bool)(data)^ = true
		}, &removed)
	assert(err == .None && nbio.run_until(&removed) == nil && removed)
}

kv_recover_wait_entries :: proc(r: ^KV_Scan_Probe, count: int) {
	deadline := time.tick_add(time.tick_now(), 4 * time.Second)
	for !r.done && len(r.revisions) < count && time.tick_diff(time.tick_now(), deadline) > 0 {
		assert(nbio.tick(20 * time.Millisecond) == nil)
	}
	assert(!r.done && len(r.revisions) == count, fmt.tprintf("watch: revisions %v, terminal error %v", r.revisions, r.err))
}

kv_recover_consumer_name :: proc(c: ^nats.Connection, stream: string) -> string {
	name: string
	_, err := js.consumer_names(c, stream, 0,
		proc(_: ^nats.Connection, page: js.Names_Page, err: js.Error, data: rawptr) {
			assert(err == nil && page.total == 1 && len(page.consumers) == 1)
			(^string)(data)^ = strings.clone(page.consumers[0])
		}, &name)
	assert(err == .None)
	for name == "" { assert(nbio.tick(20 * time.Millisecond) == nil) }
	return name
}
