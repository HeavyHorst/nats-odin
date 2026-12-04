package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:strings"
import "core:time"

Route_Hub_Domain :: "Québec/eu"

integration_jetstream_route :: proc(endpoint: net.Endpoint, owner_addr, mode: string) {
	domain := mode != "prefix"
	owner_endpoint, resolve_err := net.resolve_ip4(owner_addr)
	assert(resolve_err == nil)
	c, owner: nats.Connection
	connect(&c, endpoint, auth = nil if domain else nats.User_Password{"i", "test-i"})
	defer close(&c)
	connect(&owner, owner_endpoint, auth = nil if domain else nats.User_Password{"a", "test-a"})
	defer close(&owner)
	remote, err := js.route_prefix("fromA.")
	if domain { remote, err = js.route_domain(Route_Hub_Domain) }
	assert(err == .None)
	for bad in ([]string{"", ".", ".fromA", "fromA..", "foo.>", "a b", "a.*", "a..b"}) {
		_, bad_err := js.route_prefix(bad)
		assert(bad_err == .Invalid_Argument)
	}
	for bad in ([]string{"", "foo.bar", "foo bar", "foo.*", "foo>", "ACK", "FC", "SNAPSHOT", "EVENT"}) {
		_, bad_err := js.route_domain(bad)
		assert(bad_err == .Invalid_Argument)
	}
	default_route, default_err := js.route_prefix("$JS.API.")
	assert(default_err == .None && default_route == js.Route{})
	if domain {
		for label, i in ([2]string{"LEAF", Route_Hub_Domain}) {
			info := struct { done: bool, want: string }{want = label}
			_, info_err := js.account_info(&c, proc(_: ^nats.Connection, v: js.Account_Info, e: js.Error, data: rawptr) {
				r := (^struct { done: bool, want: string })(data)
				assert(e == nil && v.domain == r.want)
				r.done = true
			}, &info, route = remote if i == 1 else default_route)
			assert(info_err == .None && nbio.run_until(&info.done) == nil)
		}
	}
	wrong, wrong_err := js.route_prefix("missing.Alias")
	assert(wrong_err == .None)
	local_write := js.Route{}
	if domain {
		local_write, err = js.route_domain("LEAF")
		assert(err == .None)
	}

	// A same-named bucket exists at the default endpoint throughout the probe.
	config := js.Bucket_Config{name = "Route", history = 4, storage = .Memory}
	r: KV_Result
	assert(js.bucket_create(&c, config, kv_opened, &r, route = local_write) == .None)
	kv_wait(&r)
	kv_scan_put(&c, r.bucket, "same", 19)
	r = {}
	assert(js.bucket_open(&c, config.name, kv_opened, &r, route = default_route) == .None)
	kv_wait(&r)
	local := r.bucket
	assert(kv_check(&c, local, "same", {19}) == 1)
	r = {}
	assert(js.bucket_open(&c, config.name, kv_opened, &r, timeout = 350 * time.Millisecond, route = wrong) == .None)
	assert(nbio.run_until(&r.done) == nil && (r.err == js.Error(nats.Error.No_Responders) || r.err == js.Error(nats.Error.Timeout)))
	r = {}
	assert(js.bucket_create_or_update(&c, config, kv_opened, &r, route = remote) == .None)
	kv_wait(&r)
	bucket := r.bucket
	r = {}
	assert(js.bucket_open(&owner, config.name, kv_opened, &r) == .None)
	kv_wait(&r)
	origin := r.bucket
	kv_scan_put(&c, bucket, "same", 31)
	assert(kv_check(&owner, origin, "same", {31}) == 1)
	assert(kv_check(&c, local, "same", {19}) == 1)
	assert(kv_check(&c, bucket, "same", {31}) == 1)
	r = {}
	assert(js.update(&c, bucket, "same", {32}, 1, kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == 2 && kv_check(&owner, origin, "same", {32}) == 2)
	kv_scan_put(&c, bucket, "other", 33)
	route_bucket_listing(&c, remote)
	if !domain {
		route_long_kv(&c, &owner)
		route_long_consumer_upsert(endpoint, &owner)
		read_only, read_err := js.route_prefix("fromRead")
		assert(read_err == .None)
		r = {}
		assert(js.bucket_open(&c, config.name, kv_opened, &r, route = read_only) == .None)
		kv_wait(&r)
		assert(kv_check(&c, r.bucket, "same", {32}) == 2)
		read_bucket := r.bucket
		r = {}
		assert(js.put(&c, read_bucket, "same", {99}, kv_written, &r, timeout = 350 * time.Millisecond) == .None)
		assert(nbio.run_until(&r.done) == nil && r.err != nil)
		assert(kv_check(&c, local, "same", {19}) == 1 && kv_check(&owner, origin, "same", {32}) == 2)
	}

	scan: KV_Scan_Probe
	_, err = js.kv_history(&c, bucket, "same", kv_scan_entry, kv_scan_done, &scan)
	assert(err == .None)
	kv_scan_wait(&scan)
	assert(slice.equal(scan.values[:], []int{31, 32}))
	kv_scan_reset(&scan)
	_, err = js.kv_list_keys(&c, bucket, kv_scan_key, kv_scan_done, &scan)
	assert(err == .None)
	kv_scan_wait(&scan)
	assert(slice.equal(scan.keys[:], []string{"same", "other"}))
	kv_scan_reset(&scan)
	scan.stop_count = 3
	scan.id, err = js.kv_watch(&c, bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &scan)
	assert(err == .None)
	assert(nbio.run_until(&scan.snapshot) == nil && scan.snapshot_count == 2)
	until := time.tick_add(time.tick_now(), 1200 * time.Millisecond)
	for time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(20 * time.Millisecond) == nil && !scan.done) }
	kv_scan_put(&c, bucket, "live", 34)
	kv_scan_wait(&scan, nats.Error.Cancelled)
	assert(slice.equal(scan.values[:], []int{32, 33, 34}))
	kv_scan_reset(&scan)
	// A Core flush does not wait for asynchronous cleanup on a remote server.
	cleanup_deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for {
		Remaining :: struct { done: bool, count: int }
		remaining: Remaining
		_, err = js.consumer_names(&owner, "KV_Route", 0, proc(_: ^nats.Connection, v: js.Names_Page, e: js.Error, data: rawptr) {
			assert(e == nil)
			r := (^Remaining)(data)
			r.count, r.done = v.total, true
		}, &remaining, timeout = 500 * time.Millisecond)
		assert(err == .None && nbio.run_until(&remaining.done) == nil)
		if remaining.count == 0 { break }
		assert(time.tick_diff(time.tick_now(), cleanup_deadline) > 0, "remote KV consumer cleanup did not finish")
		assert(nbio.tick(20 * time.Millisecond) == nil)
	}

	route_pull(&c, &owner, remote, imported = !domain, ack_v2 = mode == "domain-v2")
	r = {}
	assert(js.delete_key(&c, bucket, "same", kv_written, &r) == .None)
	kv_wait(&r)
	assert(kv_check(&owner, origin, "same", err = js.KV_Error.Key_Deleted, operation = .Delete) == r.revision)
	assert(kv_check(&c, local, "same", {19}) == 1)
	if domain { route_watch_recovery(&c, &owner, bucket) }
	else {
		// An empty Put has no header to keep the broker's reply mapping open.
		r = {}
		assert(js.put(&owner, origin, "empty-first", nil, kv_written, &r) == .None)
		kv_wait(&r)
		kv_scan_put(&owner, origin, "empty-first", 76)
		_, err = js.kv_history(&c, bucket, "empty-first", kv_scan_entry, kv_scan_done, &scan)
		assert(err == .None)
		kv_scan_wait(&scan)
		assert(slice.equal(scan.values[:], []int{-1, 76}) && slice.equal(scan.deltas[:], []u64{1, 0}))
		kv_scan_reset(&scan)
		scan.stop_snapshot = true
		scan.id, err = js.kv_watch(&c, bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &scan,
			filters = {"empty-first"}, options = {include_history = true})
		assert(err == .None)
		kv_scan_wait(&scan, nats.Error.Cancelled)
		assert(scan.snapshot_count == 2 && slice.equal(scan.values[:], []int{-1, 76}))
		kv_scan_reset(&scan)
	}
	fmt.println("PASS: Odin route isolation, batch/ACK, consume renewal, bucket status listing, KV CAS, history and watch", mode)
}

route_watch_recovery :: proc(c, owner: ^nats.Connection, bucket: js.Bucket) {
	scan: KV_Scan_Probe
	id, err := js.kv_watch(c, bucket, kv_scan_entry, kv_scan_snapshot, kv_scan_done, &scan,
		filters = {"recovery"}, options = {auto_recover = true})
	assert(err == .None && nbio.run_until(&scan.snapshot) == nil && scan.snapshot_count == 0)
	kv_scan_put(owner, bucket, "recovery", 41)
	kv_recover_wait_entries(&scan, 1)
	before := kv_recover_consumer_name(owner, "KV_Route")
	defer delete(before)
	r: JS_Result
	_, err = js.consumer_delete(owner, "KV_Route", before, js_delete_result, &r)
	assert(err == .None)
	js_wait(&r)
	kv_scan_put(c, bucket, "recovery", 42)
	kv_recover_wait_entries(&scan, 2)
	after := kv_recover_consumer_name(owner, "KV_Route")
	defer delete(after)
	assert(before != after && c.state == .Ready && slice.equal(scan.values[:], []int{41, 42}))
	assert(js.kv_stop(c, id) == .None)
	kv_scan_wait(&scan, nats.Error.Cancelled)
	kv_scan_reset(&scan)
}

route_long_kv :: proc(c, owner: ^nats.Connection) {
	prefix: [129]byte
	for &b in prefix { b = '0' }
	_, too_long := js.route_prefix(string(prefix[:]))
	assert(too_long == .Invalid_Argument)
	long, err := js.route_prefix(string(prefix[:128]))
	assert(err == .None)
	for &b in prefix { b = 'a' } // The route must own the original bytes.
	name_bytes: [125]byte
	key_bytes: [512]byte
	for &b in name_bytes { b = 'B' }
	for &b in key_bytes { b = 'k' }
	name, key := string(name_bytes[:]), string(key_bytes[:])
	r: KV_Result
	assert(js.bucket_create(c, {name = name, storage = .Memory}, kv_opened, &r, route = long) == .None)
	kv_wait(&r)
	kv_scan_put(c, r.bucket, key, 75)
	r = {}
	assert(js.bucket_open(owner, name, kv_opened, &r) == .None)
	kv_wait(&r)
	assert(kv_check(owner, r.bucket, key, {75}) == 1)
}

route_long_consumer_upsert :: proc(endpoint: net.Endpoint, owner: ^nats.Connection) {
	prefix, inbox, stream, consumer: [128]byte
	filter: [512]byte
	for &b in prefix { b = '0' } // Matches the service import in verify-route.sh.
	for &b in inbox { b = 'i' }
	for &b in stream { b = 'S' }
	for &b in consumer { b = 'C' }
	for &b in filter { b = 'f' }
	name, reader, subject := string(stream[:]), string(consumer[:]), string(filter[:])
	route, route_err := js.route_prefix(string(prefix[:]))
	assert(route_err == .None)
	r: JS_Result
	_, err := js.stream_create(owner, {name = name, subjects = {subject}, storage = .Memory}, proc(_: ^nats.Connection, _: js.Stream_Info, e: js.Error, data: rawptr) {
		js_result(data, e)
	}, &r)
	assert(err == .None)
	js_wait(&r)

	c: nats.Connection
	assert(nats.connect(&c, endpoint, auth = nats.User_Password{"i", "test-i"}, client = {inbox_prefix = string(inbox[:])}) == .None)
	wait_for_ready(&c)
	defer close(&c)

	Check :: struct { result: JS_Result, stream, reader, filter: string }
	check := Check{stream = name, reader = reader, filter = subject}
	endpoint_subject := fmt.tprintf("%s.CONSUMER.CREATE.%s.%s.%s", string(prefix[:]), name, reader, subject)
	seen := false
	_, sub_err := nats.subscribe(&c, endpoint_subject, proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert(len(msg.subject) + len(msg.reply) > 1024 && !(^bool)(data)^)
		(^bool)(data)^ = true
	}, &seen)
	assert(sub_err == .None)
	_, err = js.consumer_create_or_update(&c, name, {name = reader, filter_subject = subject}, proc(_: ^nats.Connection, info: js.Consumer_Info, e: js.Error, data: rawptr) {
		r := (^Check)(data)
		if e == nil { assert(info.stream_name == r.stream && info.name == r.reader && info.config.filter_subject == r.filter) }
		js_result(&r.result, e)
	}, &check, route = route)
	assert(err == .None, fmt.tprintf("long upsert start: %v", err))
	js_wait(&check.result)
	flush(&c)
	assert(seen, "upsert must retain its complete filter suffix")
	fmt.println("PASS: long filtered upsert over an API import with a long reply inbox")
}

route_pull :: proc(c, owner: ^nats.Connection, route: js.Route, imported, ack_v2: bool) {
	r: JS_Result
	_, err := js.stream_create(c, {name = JS_Stream, subjects = {JS_Subject}, storage = .Memory}, proc(_: ^nats.Connection, _: js.Stream_Info, e: js.Error, data: rawptr) {
		js_result(data, e)
	}, &r, route = route)
	assert(err == .None)
	js_wait(&r)
	r = {}
	_, err = js.consumer_create(c, JS_Stream, {name = "target_reader"}, proc(_: ^nats.Connection, _: js.Consumer_Info, e: js.Error, data: rawptr) {
		js_result(data, e)
	}, &r, route = route)
	assert(err == .None)
	js_wait(&r)
	js_send(owner, "first", 1)
	js_send(owner, "second", 2)
	batch := JS_Batch{expected = {"first", "second"}}
	_, err = js.fetch(c, JS_Stream, "target_reader", 2, js_message, js_done, &batch, route = route)
	assert(err == .None)
	js_wait_batch(c, &batch, .Filled)
	r = {}
	_, err = js.consumer_info(owner, JS_Stream, "target_reader", proc(_: ^nats.Connection, v: js.Consumer_Info, e: js.Error, data: rawptr) {
		assert(e == nil && v.num_ack_pending == 0)
		js_result(data, e)
	}, &r)
	assert(err == .None)
	js_wait(&r)
	route_consume(c, owner, route, ack_v2)
	if imported {
		r = {}
		_, err = js.publish(owner, JS_Subject, nil, js_publish_result, &r)
		assert(err == .None)
		js_wait(&r)
		js_send(owner, "after-empty", 6)
		Empty_Batch :: struct { done: bool, seen: int }
		empty: Empty_Batch
		_, err = js.fetch(c, JS_Stream, "target_reader", 2,
			proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
				b := (^Empty_Batch)(data)
				assert(msg.subject == JS_Subject && b.seen < 2)
				assert(string(msg.data) == ("" if b.seen == 0 else "after-empty"))
				b.seen += 1
				assert(js.ack(c, msg.reply) == .None)
			}, proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
				b := (^Empty_Batch)(data)
				assert(result.received == b.seen)
				assert((b.seen == 2 && result.end == .Filled) ||
					(b.seen == 1 && result.error == js.Error(nats.Error.Timeout)))
				b.done = true
			}, &empty, timeout = 500 * time.Millisecond, route = route)
		assert(err == .None && nbio.run_until(&empty.done) == nil)
		fmt.println("Imported batch with a headerless empty delivery:", empty.seen, "of 2 messages")
		js_send(owner, "does-not-fit", 7)
		route_ordered_bytes(c, route)
	}
}

route_ordered_bytes :: proc(c: ^nats.Connection, route: js.Route) {
	Round :: struct {
		done: bool,
		first: u64,
		end: js.Fetch_End,
		want, seen: int,
		sizes: [3]i64,
	}
	on_message := proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Round)(data)
		meta, ok := js.message_metadata(msg)
		assert(ok && r.seen < r.want && meta.revision == r.first + u64(r.seen))
		expected := [3]string{"", "after-empty", "does-not-fit"}
		assert(msg.subject == JS_Subject && string(msg.data) == expected[meta.revision - 5])
		assert(meta.revision != 5 || msg.headers == "") // The import may close this empty reply mapping.
		r.sizes[r.seen] = i64(len(msg.subject) + len(msg.reply) + len(msg.headers) + len(msg.data))
		r.seen += 1
	}
	on_done := proc(_: ^nats.Connection, result: js.Fetch_Result, data: rawptr) {
		r := (^Round)(data)
		assert(!r.done && result.error == nil && result.end == r.end && result.received == r.want && r.seen == r.want,
			fmt.tprintf("imported Ordered fetch: %v, saw %d of %d", result, r.seen, r.want))
		r.done = true
	}
	initial := js.Ordered_Cursor{connection = c, stream = JS_Stream, route = route, options = {start_sequence = 5}}
	cursor := initial
	r := Round{first = 5, end = .Filled, want = 3}
	_, err := js.ordered_cursor_fetch_no_wait(&cursor, 3, on_message, on_done, &r)
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	budget := r.sizes[0] + r.sizes[1] + r.sizes[2] - 1
	last_size := r.sizes[2]

	// The positive budget covers two single-message service-import rounds.
	// Only the third round is one byte short, so it must leave revision 7 pending.
	cursor = initial
	r = {first = 5, end = .Exhausted, want = 2}
	_, err = js.ordered_cursor_fetch_no_wait(&cursor, 3, on_message, on_done, &r, max_bytes = budget)
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	assert(cursor.revision == 6 && cursor.pending == 0)
	r = {first = 7, end = .Filled, want = 1}
	_, err = js.ordered_cursor_fetch_no_wait(&cursor, 3, on_message, on_done, &r, max_bytes = last_size)
	assert(err == .None && nbio.run_until(&r.done) == nil && r.done)
	assert(cursor.revision == 7 && cursor.pending == 0)
	fmt.println("PASS: Ordered byte budget spans multiple single-message service-import rounds")
}

route_bucket_listing :: proc(c: ^nats.Connection, remote: js.Route) {
	for route, i in ([2]js.Route{{}, remote}) {
		r: KV_Result
		name := "LocalOnly" if i == 0 else "RemoteOnly"
		assert(js.bucket_create(c, {name = name, history = i + 1, storage = .Memory}, kv_opened, &r, route = route) == .None)
		kv_wait(&r)
	}
	List_Result :: struct { done, common, exclusive, remote: bool }
	for route, i in ([2]js.Route{{}, remote}) {
		result := List_Result{remote = i == 1}
		assert(js.bucket_list(c, proc(_: ^nats.Connection, status: js.Bucket_Status, data: rawptr) {
			r := (^List_Result)(data)
			if status.name == "Route" {
				assert(!r.common)
				r.common = true
			} else {
				assert(!r.exclusive && status.name == ("RemoteOnly" if r.remote else "LocalOnly"))
				assert(status.history == (2 if r.remote else 1))
				r.exclusive = true
			}
		}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^List_Result)(data).done = true
		}, &result, route = route) == .None)
		assert(nbio.run_until(&result.done) == nil && result.common && result.exclusive)
	}
}

route_consume :: proc(c, owner: ^nats.Connection, route: js.Route, ack_v2: bool) {
	// Keep the stopped consume's outstanding broker pull separate from later fetches.
	Reader :: "renewing_reader"
	setup: JS_Result
	_, setup_err := js.consumer_create(c, JS_Stream, {name = Reader}, proc(_: ^nats.Connection, _: js.Consumer_Info, e: js.Error, data: rawptr) {
		js_result(data, e)
	}, &setup, route = route)
	assert(setup_err == .None)
	js_wait(&setup)
	// Drain the two messages already stored before starting the renewal check.
	previous := JS_Batch{expected = {"first", "second"}}
	_, setup_err = js.fetch(c, JS_Stream, Reader, 2, js_message, js_done, &previous, route = route)
	assert(setup_err == .None)
	js_wait_batch(c, &previous, .Filled)
	Round :: struct { id: js.Consume_ID, first, done, ack_v2: bool }
	r := Round{ack_v2 = ack_v2}
	err: nats.Error
	expiry :: 350 * time.Millisecond
	r.id, err = js.consume(c, JS_Stream, Reader, 2, proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		r := (^Round)(data)
		assert(msg.subject == JS_Subject && string(msg.data) == ("after-renew" if r.first else "before-renew"))
		if r.ack_v2 { assert(strings.has_prefix(msg.reply, "$JS.ACK." + Route_Hub_Domain + "."), msg.reply) }
		assert(js.ack(c, msg.reply) == .None)
		if r.first { assert(js.consume_stop(c, r.id) == .None) }
		else { r.first = true }
	}, proc(_: ^nats.Connection, err: js.Error, data: rawptr) {
		assert(err == js.Error(nats.Error.Cancelled), fmt.tprintf("routed consume: %v", err))
		(^Round)(data).done = true
	}, &r, expires = expiry, route = route)
	assert(err == .None)
	js_send(owner, "before-renew", 3)
	assert(nbio.run_until(&r.first) == nil && r.first && !r.done)
	until := time.tick_add(time.tick_now(), 2 * expiry)
	for time.tick_diff(time.tick_now(), until) > 0 { assert(nbio.tick(20 * time.Millisecond) == nil && !r.done) }
	js_send(owner, "after-renew", 4)
	assert(nbio.run_until(&r.done) == nil && r.done)
	// Advance the independent fetch consumer past the two renewal-test messages.
	previous = {expected = {"before-renew", "after-renew"}}
	_, setup_err = js.fetch(c, JS_Stream, "target_reader", 2, js_message, js_done, &previous, route = route)
	assert(setup_err == .None)
	js_wait_batch(c, &previous, .Filled)
}
