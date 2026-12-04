package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:time"

Object_Scan_Probe :: struct {
	id: js.Object_Scan_ID,
	done, snapshot: bool,
	err: js.Object_Store_Error,
	entries, deleted, go_header, go_link: int,
	revisions: [16]u64,
}

object_scan_entry :: proc(_: ^nats.Connection, e: js.Object_Scan_Entry, data: rawptr) {
	p := (^Object_Scan_Probe)(data)
	assert(!p.done && e.modified_unix_ns > 0 && e.revision > 0)
	assert(p.entries == 0 || e.revision > p.revisions[p.entries - 1])
	p.revisions[p.entries] = e.revision
	p.entries += 1
	if e.info.deleted { p.deleted += 1 }
	if e.info.name == "path/é.世界 >" {
		object_probe_check_go_metadata(e.info)
		p.go_header += 1
	}
	if e.info.name == "link" {
		assert(e.info.options != nil && e.info.options.?.link != nil)
		p.go_link += 1
	}
}

object_scan_snapshot :: proc(_: ^nats.Connection, data: rawptr) {
	p := (^Object_Scan_Probe)(data)
	assert(!p.snapshot && !p.done)
	p.snapshot = true
}

object_scan_done :: proc(_: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
	p := (^Object_Scan_Probe)(data)
	assert(!p.done)
	p.done, p.err = true, err
}

object_probe_go_listing :: proc(c: ^nats.Connection, b: js.Object_Bucket, path_deleted := false) {
	for show in ([2]bool{false, true}) {
		p: Object_Scan_Probe
		_, err := js.object_list(c, b, object_scan_entry, object_scan_done, &p, show_deleted = show)
		assert(err == .None && nbio.run_until(&p.done) == nil && p.done && p.err == nil)
		deleted := int(show) * (1 + int(path_deleted))
		assert(p.entries == (12 if show else 11 - int(path_deleted)) && p.deleted == deleted &&
			p.go_header == int(show || !path_deleted) && p.go_link == 1,
			fmt.tprintf("Go inventory: %v", p))
	}
	fmt.println("PASS: Odin lists Go metadata, Unicode names, links and optional tombstones without reading chunks")
}

object_probe_watch :: proc(endpoint: net.Endpoint) {
	writer, watcher: nats.Connection
	connect(&writer, endpoint)
	defer close(&writer)
	assert(nats.connect(&watcher, endpoint, reconnect = nats.Reconnect_Options{
		max_attempts = 2, delay = proc(_: int, _: rawptr) -> time.Duration { return 700 * time.Millisecond },
	}) == .None)
	wait_for_ready(&watcher)
	defer close(&watcher)
	r: Object_Probe_Result
	assert(js.object_bucket_create(&writer, {name = "WATCH_OBJ", storage = .Memory}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	b := r.bucket
	empty: Object_Scan_Probe
	_, err := js.object_list(&watcher, b, object_scan_entry, object_scan_done, &empty)
	assert(err == .None && nbio.run_until(&empty.done) == nil && empty.done && empty.err == nil && empty.entries == 0)
	empty = {}
	empty.id, err = js.object_watch(&watcher, b, object_scan_entry, proc(c: ^nats.Connection, data: rawptr) {
		object_scan_snapshot(c, data)
		assert(js.object_scan_stop(c, (^Object_Scan_Probe)(data).id) == .None)
	}, object_scan_done, &empty)
	assert(err == .None && nbio.run_until(&empty.done) == nil && empty.done && empty.snapshot && empty.entries == 0)
	assert(empty.err == js.Object_Store_Error(nats.Error.Cancelled))
	put := proc(c: ^nats.Connection, b: js.Object_Bucket, name: string) -> u64 {
		r: Object_Probe_Result
		assert(js.object_put(c, b, name, {7}, object_probe_value, &r) == .None)
		object_probe_wait(&r)
		return r.revision
	}
	seed := put(&writer, b, "seed")
	watch, updates, terminal, resumed: Object_Scan_Probe
	for p in ([3]^Object_Scan_Probe{&watch, &updates, &terminal}) {
		p.id, err = js.object_watch(&watcher, b, object_scan_entry, object_scan_snapshot, object_scan_done, p,
			options = {auto_recover = p != &terminal, updates_only = p == &updates, ignore_deletes = p == &updates})
		assert(err == .None && nbio.run_until(&p.snapshot) == nil && p.snapshot && !p.done)
	}
	assert(watch.entries == 1 && watch.revisions[0] == seed && updates.entries == 0)
	resumed.id, err = js.object_watch(&watcher, b, object_scan_entry, object_scan_snapshot, object_scan_done, &resumed,
		options = {resume_from_revision = seed + 1, auto_recover = true, include_history = true})
	assert(err == .None && nbio.run_until(&resumed.snapshot) == nil && resumed.entries == 0 && !resumed.done)
	assert(nats.force_reconnect(&watcher) == .None)
	for watcher.state != .Reconnecting { assert(nbio.tick(5 * time.Millisecond) == nil) }
	assert(terminal.done && terminal.err == js.Object_Store_Error(nats.Error.Disconnected))
	r = {}
	assert(js.object_delete(&writer, b, "seed", object_probe_deleted, &r) == .None)
	object_probe_wait(&r)
	gap := put(&writer, b, "gap")
	assert(watcher.state == .Reconnecting && !watch.done && !updates.done)
	wait_for_ready(&watcher)
	live := put(&writer, b, "live")
	limit := time.tick_add(time.tick_now(), js.DEFAULT_TIMEOUT)
	for (watch.entries < 4 || updates.entries < 2 || resumed.entries < 3) && time.tick_diff(time.tick_now(), limit) > 0 {
		assert(!watch.done && !updates.done && !resumed.done && nbio.tick(5 * time.Millisecond) == nil)
	}
	assert(watch.entries == 4 && watch.deleted == 1 && slice.equal(watch.revisions[:4], []u64{seed, seed + 1, gap, live}))
	assert(updates.entries == 2 && updates.deleted == 0 && slice.equal(updates.revisions[:2], []u64{gap, live}))
	assert(resumed.entries == 3 && resumed.deleted == 1 && slice.equal(resumed.revisions[:3], []u64{seed + 1, gap, live}))
	retained: Object_Scan_Probe
	retained.id, err = js.object_watch(&watcher, b, object_scan_entry, object_scan_snapshot, object_scan_done, &retained,
		options = {resume_from_revision = gap, updates_only = true})
	assert(err == .None && nbio.run_until(&retained.snapshot) == nil && !retained.done)
	assert(retained.entries == 2 && slice.equal(retained.revisions[:2], []u64{gap, live}))
	for p in ([4]^Object_Scan_Probe{&watch, &updates, &resumed, &retained}) {
		assert(js.object_scan_stop(&watcher, p.id) == .None)
		assert(nbio.run_until(&p.done) == nil && p.done && p.err == js.Object_Store_Error(nats.Error.Cancelled))
		assert(js.object_scan_stop(&watcher, p.id) == .Invalid_Argument)
	}
	fmt.println("PASS: Object Watch resumes inclusively, replays reconnect gaps once, filters tombstones and stops exactly once")
}

object_probe_scan_script :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	assert(nats.connect(&c, endpoint, reconnect = nats.Reconnect_Options{max_attempts = 2, wait = 50 * time.Millisecond}) == .None)
	wait_for_ready(&c)
	defer close(&c)
	r: Object_Probe_Result
	assert(js.object_bucket_open(&c, "SCRIPT", object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	b := r.bucket
	p: Object_Scan_Probe
	err: nats.Error
	p.id, err = js.object_watch(&c, b, object_scan_entry, object_scan_snapshot, object_scan_done, &p)
	assert(err == .None && js.object_scan_stop(&c, p.id) == .None)
	// The peer answers PING but withholds CREATE until explicitly released.
	flush(&c)
	assert(!p.done && !p.snapshot && p.entries == 0)
	assert(nats.publish(&c, "object.test.release", nil) == .None)
	assert(nbio.run_until(&p.done) == nil && p.done && !p.snapshot && p.entries == 0)
	assert(p.err == js.Object_Store_Error(nats.Error.Cancelled))
	flush(&c)

	for show in ([2]bool{false, true}) {
		p = {}
		p.id, err = js.object_list(&c, b, object_scan_entry, object_scan_done, &p, show_deleted = show)
		assert(err == .None && nbio.run_until(&p.done) == nil && p.done && p.err == nil)
		// A repeats across pulls. B's tombstone reserves its name only when shown.
		assert(p.entries == 2 && p.deleted == int(show))
		assert(slice.equal(p.revisions[:2], []u64{1, 2} if show else []u64{2, 4}))
		flush(&c)
	}

	p = {}
	p.id, err = js.object_watch(&c, b, proc(c: ^nats.Connection, e: js.Object_Scan_Entry, data: rawptr) {
		object_scan_entry(c, e, data)
		p := (^Object_Scan_Probe)(data)
		if p.entries == 2 {
			assert(js.object_scan_stop(c, p.id) == .None)
			assert(!p.done, "stop must defer completion until the entry callback returns")
		}
	}, object_scan_snapshot, object_scan_done, &p,
		options = {updates_only = true})
	assert(err == .None)
	tick_with_scratch := proc() {
		storage: [64 * 1024]byte
		a: mem.Arena
		mem.arena_init(&a, storage[:])
		context.allocator = mem.arena_allocator(&a)
		assert(nbio.tick(5 * time.Millisecond) == nil)
		// Invalidate scratch from this tick before the peer releases another delivery.
		mem.zero_slice(storage[:])
	}
	for !p.snapshot && !p.done { tick_with_scratch() }
	assert(p.snapshot && !p.done && p.entries == 0)
	for want := 1; want <= 2; want += 1 {
		assert(nats.publish(&c, "object.test.release", nil) == .None)
		for p.entries < want && !p.done { tick_with_scratch() }
		assert(p.done == (want == 2) && p.entries == want)
	}
	assert(slice.equal(p.revisions[:2], []u64{1, 2}))
	assert(p.err == js.Object_Store_Error(nats.Error.Cancelled))
	// The peer holds the DELETE reply until the tick scratch has been reset.
	assert(nats.publish(&c, "object.test.release", nil) == .None)
	flush(&c)

	Create_Deadline_Probe :: struct {
		using scan: Object_Scan_Probe,
		started: time.Tick,
	}
	CREATE_TIMEOUT :: time.Second
	deadline_probe := Create_Deadline_Probe{started = time.tick_now()}
	deadline_probe.id, err = js.object_watch(&c, b, object_scan_entry, object_scan_snapshot,
		proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
			probe := (^Create_Deadline_Probe)(data)
			assert(time.tick_since(probe.started) >= CREATE_TIMEOUT, "stop completed before CREATE deadline")
			object_scan_done(c, err, &probe.scan)
		}, &deadline_probe, timeout = CREATE_TIMEOUT)
	assert(err == .None && js.object_scan_stop(&c, deadline_probe.id) == .None)
	// The peer must see this barrier while CREATE is still pending and before DELETE.
	assert(nats.publish(&c, "object.test.before-deadline", nil) == .None)
	flush(&c)
	assert(!deadline_probe.done && time.tick_since(deadline_probe.started) < CREATE_TIMEOUT)
	assert(nbio.run_until(&deadline_probe.done) == nil && deadline_probe.done)
	assert(deadline_probe.err == js.Object_Store_Error(nats.Error.Cancelled))
	// Release the CREATE reply only after on_done. The peer requires DELETE first.
	assert(nats.publish(&c, "object.test.release", nil) == .None)
	flush(&c)
	assert(!deadline_probe.snapshot && deadline_probe.entries == 0)
	assert(js.object_scan_stop(&c, deadline_probe.id) == .Invalid_Argument)

	p = {}
	p.id, err = js.object_watch(&c, b, proc(c: ^nats.Connection, e: js.Object_Scan_Entry, data: rawptr) {
		object_scan_entry(c, e, data)
		p := (^Object_Scan_Probe)(data)
		if p.entries == 2 {
			assert(p.snapshot && js.object_scan_stop(c, p.id) == .None)
		}
	}, proc(c: ^nats.Connection, data: rawptr) {
		assert((^Object_Scan_Probe)(data).entries == 1)
		object_scan_snapshot(c, data)
	}, object_scan_done, &p, options = {auto_recover = true})
	assert(err == .None && nbio.run_until(&p.done) == nil && p.done)
	assert(p.err == js.Object_Store_Error(nats.Error.Cancelled), fmt.tprintf("Object leadership watch: %v", p.err))
	assert(c.state == .Ready && p.entries == 2 && slice.equal(p.revisions[:2], []u64{51, 52}))
	assert(js.object_scan_stop(&c, p.id) == .Invalid_Argument)
	flush(&c)

	p = {}
	p.id, err = js.object_watch(&c, b, object_scan_entry, object_scan_snapshot, proc(c: ^nats.Connection, err: js.Object_Store_Error, data: rawptr) {
		assert(c.state != .Ready, "pending stop must complete during the disconnect, not after reconnect")
		object_scan_done(c, err, data)
	}, &p,
		options = {auto_recover = true})
	assert(err == .None && js.object_scan_stop(&c, p.id) == .None)
	flush(&c)
	assert(!p.done)
	assert(nats.publish(&c, "object.test.release", nil) == .None)
	assert(nbio.run_until(&p.done) == nil && p.done && !p.snapshot && p.entries == 0)
	assert(p.err == js.Object_Store_Error(nats.Error.Cancelled))
	wait_for_ready(&c)
	// Run longer than the scan recovery poll interval. The peer rejects any CREATE.
	until := time.tick_add(time.tick_now(), 150 * time.Millisecond)
	for time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(5 * time.Millisecond) == nil) }
	flush(&c)
	assert(js.object_scan_stop(&c, p.id) == .Invalid_Argument)
	fmt.println("PASS: Object scan stop during CREATE reply/deadline/disconnect, List deduplication with and without tombstones, and Watch pull/cleanup across scratch resets")
	fmt.println("PASS: Object watch recovered from leadership change on the same socket, after the last revision and without repeating the snapshot")
}
