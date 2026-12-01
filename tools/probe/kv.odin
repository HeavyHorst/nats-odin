package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:slice"
import "core:time"

KV_Result :: struct {
	done: bool,
	err: js.Error,
	bucket: js.Bucket,
	revision: u64,
	operation: js.KV_Operation,
	want: []byte,
}

kv_opened :: proc(_: ^nats.Connection, bucket: js.Bucket, err: js.Error, data: rawptr) {
	r := (^KV_Result)(data)
	assert(!r.done)
	r.done, r.bucket, r.err = true, bucket, err
}

kv_written :: proc(_: ^nats.Connection, revision: u64, err: js.Error, data: rawptr) {
	r := (^KV_Result)(data)
	assert(!r.done)
	r.done, r.revision, r.err = true, revision, err
	assert((revision != 0) == (err == nil))
}

kv_read :: proc(_: ^nats.Connection, entry: js.KV_Entry, err: js.Error, data: rawptr) {
	r := (^KV_Result)(data)
	assert(!r.done)
	if err == nil || err == js.Error(js.KV_Error.Key_Deleted) {
		assert(entry.revision != 0 && entry.created != "" && slice.equal(entry.value, r.want),
			fmt.tprintf("unexpected KV entry at revision %d: value length %d, wanted %d", entry.revision, len(entry.value), len(r.want)))
	} else { assert(entry.revision == 0 && len(entry.value) == 0) }
	r.done, r.revision, r.operation, r.err = true, entry.revision, entry.operation, err
}

kv_wait :: proc(r: ^KV_Result, err: js.Error = nil) {
	assert(nbio.run_until(&r.done) == nil && r.done)
	assert(r.err == err, fmt.tprintf("KV: got %v, expected %v", r.err, err))
}

kv_check :: proc(c: ^nats.Connection, bucket: js.Bucket, key: string, expect: []byte = nil,
	err: js.Error = nil, revision: u64 = 0, operation := js.KV_Operation.Put) -> u64 {
	r := KV_Result{want = expect}
	assert((js.get(c, bucket, key, kv_read, &r) if revision == 0 else js.get_revision(c, bucket, key, revision, kv_read, &r)) == .None)
	kv_wait(&r, err)
	assert(r.operation == operation)
	if revision != 0 && err == nil { assert(r.revision == revision) }
	return r.revision
}

integration_kv :: proc(endpoint: net.Endpoint, mode: string) {
	if mode == "errors" { kv_error_paths(endpoint); return }
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	r: KV_Result
	if mode == "after-restart" {
		assert(js.bucket_open(&c, "ODIN_KV", kv_opened, &r) == .None)
		kv_wait(&r)
		b := r.bucket
		assert(kv_check(&c, b, "persist", transmute([]byte)string("updated by Go")) > 1)
		kv_check(&c, b, "go-delete", err = js.KV_Error.Key_Deleted, operation = .Delete)
		kv_check(&c, b, "go-purge", err = js.KV_Error.Key_Deleted, operation = .Purge)
		r = {}
		assert(js.bucket_delete(&c, "ODIN_KV", proc(_: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
			r := (^KV_Result)(data)
			assert(!r.done && result.success)
			r.done, r.err = true, err
		}, &r) == .None)
		kv_wait(&r)
		r = {}
		assert(js.bucket_open(&c, "ODIN_KV", kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bucket_Not_Found)
		fmt.println("PASS: KV values, revisions and Go tombstones survived broker restart; bucket delete verified")
		return
	}
	assert(mode == "core")
	assert(js.bucket_open(&c, "GO.KV", kv_opened, &r) == .Invalid_Argument && !r.done)
	_, stream_err := js.stream_create(&c, {name = "KV_FOREIGN", subjects = {"not.kv"}},
		proc(_: ^nats.Connection, _: js.Stream_Info, err: js.Error, data: rawptr) {
			assert(err == nil)
			(^bool)(data)^ = true
		}, &r.done)
	assert(stream_err == .None && nbio.run_until(&r.done) == nil && r.done)
	for name in ([3]string{"FOREIGN", "TINY_GO", "TRANSFORMED"}) {
		r = {}
		assert(js.bucket_open(&c, name, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
	}
	r = {}
	assert(js.bucket_open(&c, "GO_KV", kv_opened, &r) == .None)
	kv_wait(&r)
	g := r.bucket
	assert(kv_check(&c, g, "from.go", {0, 255, 13, 10}) == 1)
	kv_check(&c, g, "none", err = js.KV_Error.Key_Not_Found)
	kv_check(&c, g, "from.go", err = js.KV_Error.Key_Not_Found, revision = 2)
	kv_check(&c, g, "large", err = nats.Error.Payload_Too_Large)
	kv_check(&c, g, "deleted", err = js.KV_Error.Key_Deleted, operation = .Delete)
	for revision in ([2]u64{4, 5}) {
		kv_check(&c, g, "from.go", err = js.Client_Error.Invalid_Response, revision = revision)
	}
	r = {}
	assert(js.update(&c, g, "from.go", nil, 1, kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == 6)
	assert(kv_check(&c, g, "from.go") == 6)
	kv_check(&c, g, "from.go", {0, 255, 13, 10}, revision = 1)
	r = {}
	_, pub_err := js.publish(&c, "$KV.GO_KV.other", {88}, proc(c: ^nats.Connection, ack: js.Pub_Ack, err: js.Error, data: rawptr) {
		kv_written(c, ack.sequence, err, data)
	}, &r, headers = {{"nAtS-sUbJeCt", "$KV.GO_KV.from.go"}}, expected_stream = "KV_GO_KV")
	assert(pub_err == .None)
	kv_wait(&r)
	kv_check(&c, g, "from.go", err = js.Client_Error.Invalid_Response, revision = r.revision)

	r = {}
	assert(js.bucket_create(&c, {name = "TINY", max_value_size = 1}, kv_opened, &r) == .Invalid_Argument && !r.done)
	assert(js.bucket_create(&c, {name = "ODIN_KV", history = 2}, kv_opened, &r) == .None)
	kv_wait(&r)
	b := r.bucket
	r = {}
	assert(js.bucket_create(&c, {name = "ODIN_KV", history = 3}, kv_opened, &r) == .None)
	kv_wait(&r, js.KV_Error.Bucket_Exists)
	kv_check(&c, b, "none", err = js.KV_Error.Key_Not_Found)
	r = {}
	assert(js.get(&c, b, "a..b", kv_read, &r) == .Invalid_Argument && !r.done)
	assert(js.create(&c, b, "persist", {10, 0, 255}, kv_written, &r) == .None)
	kv_wait(&r)
	assert(r.revision == 1)
	r = {}
	assert(js.create(&c, b, "persist", {99}, kv_written, &r) == .None)
	kv_wait(&r, js.KV_Error.Key_Exists)

	d: nats.Connection
	connect(&d, endpoint)
	defer close(&d)
	r = {}
	assert(js.put(&c, b, "race", {1}, kv_written, &r) == .None)
	kv_wait(&r)
	original := r.revision
	left, right: KV_Result
	assert(js.update(&c, b, "race", {2}, original, kv_written, &left) == .None)
	assert(js.update(&d, b, "race", {3}, original, kv_written, &right) == .None)
	assert(nbio.run_until(&left.done) == nil && nbio.run_until(&right.done) == nil)
	winner, winner_revision := kv_race(&left, &right, .Revision_Mismatch)
	assert(kv_check(&c, b, "race", {winner}) == winner_revision)
	kv_check(&c, b, "race", {1}, revision = original)
	kv_check(&c, b, "persist", err = js.KV_Error.Key_Not_Found, revision = original)
	for op in ([2]js.KV_Operation{.Delete, .Purge}) {
		r = {}
		assert(js.delete_key(&c, b, "race", kv_written, &r, revision = original) == .None)
		kv_wait(&r, js.KV_Error.Revision_Mismatch)
		r = {}
		if op == .Delete { assert(js.delete_key(&c, b, "race", kv_written, &r, revision = winner_revision) == .None) }
		else { assert(js.purge(&c, b, "race", kv_written, &r, revision = winner_revision) == .None) }
		kv_wait(&r)
		assert(kv_check(&c, b, "race", err = js.KV_Error.Key_Deleted, operation = op) == r.revision)
		if op == .Delete { kv_check(&c, b, "race", {winner}, revision = winner_revision) }
		else { kv_check(&c, b, "race", err = js.KV_Error.Key_Not_Found, revision = winner_revision) }
		kv_check(&c, b, "race", err = js.KV_Error.Key_Not_Found, revision = original)
		left, right = {}, {}
		assert(js.create(&c, b, "race", {2}, kv_written, &left) == .None)
		assert(js.create(&d, b, "race", {3}, kv_written, &right) == .None)
		assert(nbio.run_until(&left.done) == nil && nbio.run_until(&right.done) == nil)
		winner, winner_revision = kv_race(&left, &right, .Key_Exists, .Revision_Mismatch)
		assert(kv_check(&c, b, "race", {winner}) == winner_revision)
	}
	assert(kv_check(&c, b, "persist", {10, 0, 255}) == 1)
	r = {}
	assert(js.delete_key(&c, b, "delete-for-go", kv_written, &r) == .None)
	kv_wait(&r)
	r = {}
	assert(js.purge(&c, b, "purge-for-go", kv_written, &r) == .None)
	kv_wait(&r)

	r = {}
	assert(js.bucket_create(&c, {name = "TEMP", storage = .Memory, ttl = 250 * time.Millisecond}, kv_opened, &r) == .None)
	kv_wait(&r)
	temp := r.bucket
	r = {}
	assert(js.put(&c, temp, "expiring", {42}, kv_written, &r) == .None)
	kv_wait(&r)
	kv_check(&c, temp, "expiring", {42})
	time.sleep(500 * time.Millisecond)
	kv_check(&c, temp, "expiring", err = js.KV_Error.Key_Not_Found)

	large := make([]byte, js.KV_MAX_VALUE + 1)
	defer delete(large)
	large[0], large[js.KV_MAX_VALUE - 1] = 255, 1
	r = {}
	assert(js.put(&c, b, "bound", large, kv_written, &r) == .Payload_Too_Large && !r.done)
	assert(js.put(&c, b, "bound", large[:js.KV_MAX_VALUE], kv_written, &r) == .None)
	kv_wait(&r)
	kv_check(&c, b, "bound", large[:js.KV_MAX_VALUE])
	fmt.println("PASS: Go KV read/write, CAS races, tombstone races, revision isolation, purge, history, TTL and size limits")
}

kv_race :: proc(left, right: ^KV_Result, failure: js.KV_Error, alternate: Maybe(js.KV_Error) = nil) -> (byte, u64) {
	assert(left.done && right.done)
	winner, loser := left, right
	value: byte = 2
	if left.err != nil { winner, loser, value = right, left, 3 }
	other, has_alternate := alternate.?
	assert(winner.err == nil && (loser.err == js.Error(failure) || (has_alternate && loser.err == js.Error(other))))
	return value, winner.revision
}

// A local Core broker routes scripted replies without a JetStream API handler.
kv_error_paths :: proc(endpoint: net.Endpoint) {
	auth := nats.User_Password{"probe", "probe"}
	c, peer: nats.Connection
	connect(&c, endpoint, auth = auth)
	connect(&peer, endpoint, auth = auth)
	defer close(&peer)
	Scenario :: enum { Invalid_Base64, Invalid_Header, Late_Marker, In_Flight, Missing_Marker, Replaced_Marker }
	Reply_Script :: struct { scenario: Scenario, steps, writes: int }
	script: Reply_Script
	respond :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
		script := (^Reply_Script)(data)
		WRONG_REVISION :: `{"error":{"code":400,"err_code":10071,"description":"wrong last sequence"}}`
		TOMBSTONE :: `{"message":{"subject":"$KV.SCRIPT.key","seq":7,"time":"2026-01-01T00:00:00Z","hdrs":"TkFUUy8xLjANCktWLU9wZXJhdGlvbjogREVMDQoNCg=="}}`
		body: string
		switch msg.subject {
		case "$JS.API.STREAM.INFO.KV_SCRIPT":
			body = `{"config":{"name":"KV_SCRIPT","subjects":["$KV.SCRIPT.>"],"retention":"limits","allow_rollup_hdrs":true,"max_msgs_per_subject":1,"max_msg_size":1024}}`
		case "$JS.API.STREAM.MSG.GET.KV_SCRIPT":
			switch script.scenario {
			case .Invalid_Base64:
				body = `{"message":{"subject":"$KV.SCRIPT.key","seq":7,"time":"2026-01-01T00:00:00Z","data":"!!!"}}`
			case .Invalid_Header:
				// The decoded block has a field with no colon.
				body = `{"message":{"subject":"$KV.SCRIPT.key","seq":7,"time":"2026-01-01T00:00:00Z","hdrs":"TkFUUy8xLjANCkludmFsaWQgZmllbGQNCg0K"}}`
			case .Late_Marker:
				assert(script.steps == 1)
				script.steps += 1
				body = TOMBSTONE
				time.sleep(200 * time.Millisecond)
			case .Missing_Marker:
				body = `{"error":{"code":404,"err_code":10037,"description":"no message found"}}`
			case .Replaced_Marker: body = TOMBSTONE
			case .In_Flight: unreachable()
			}
		case "$KV.SCRIPT.key":
			script.writes += 1
			switch script.scenario {
			case .Late_Marker:
				body = WRONG_REVISION
				if script.steps == 0 { script.steps += 1; time.sleep(200 * time.Millisecond) }
			case .In_Flight:
				body = `{"error":{"code":400,"err_code":10164,"description":"concurrent conditional write"}}`
			case .Missing_Marker, .Replaced_Marker:
				revision, _ := nats.header_value(msg, "Nats-Expected-Last-Subject-Sequence")
				assert(revision == ("0" if script.writes == 1 else "7"))
				body = WRONG_REVISION
			case .Invalid_Base64, .Invalid_Header: unreachable()
			}
		case: unreachable()
		}
		assert(nats.publish(c, msg.reply, transmute([]byte)body) == .None)
	}
	for subject in ([3]string{"$JS.API.STREAM.INFO.KV_SCRIPT", "$JS.API.STREAM.MSG.GET.KV_SCRIPT", "$KV.SCRIPT.key"}) {
		_, err := nats.subscribe(&peer, subject, respond, &script)
		assert(err == .None)
	}
	flush(&peer)
	r: KV_Result
	assert(js.bucket_open(&c, "SCRIPT", kv_opened, &r) == .None)
	kv_wait(&r)
	b := r.bucket
	kv_check(&c, b, "key", err = js.Client_Error.Invalid_Response)
	script.scenario = .Invalid_Header
	kv_check(&c, b, "key", err = js.Client_Error.Invalid_Response)
	script.scenario = .Late_Marker
	r = {}
	assert(js.create(&c, b, "key", {1}, kv_written, &r, timeout = 300 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	// Route the late reply, let the client process it, then fence any writes it queued.
	flush(&peer)
	flush(&c)
	flush(&c)
	flush(&peer)
	assert(script.steps == 2 && script.writes == 1, "the expired create must not publish a retry")
	for scenario in ([3]Scenario{.In_Flight, .Missing_Marker, .Replaced_Marker}) {
		script = {scenario = scenario}
		r = {}
		assert(js.create(&c, b, "key", {1}, kv_written, &r) == .None)
		kv_wait(&r, js.KV_Error.Revision_Mismatch)
		assert(script.writes == (2 if scenario == .Replaced_Marker else 1))
	}
	r = {}
	assert(js.bucket_open(&c, "DENIED", kv_opened, &r, timeout = 100 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	assert(nats.last_error(&c) == .Permission_Violation && c.state == .Ready)
	r = {}
	assert(js.get(&c, b, "key", kv_read, &r) == .None)
	close(&c)
	assert(r.done && r.err == js.Error(nats.Error.Disconnected))
	fmt.println("PASS: malformed replies, Create marker conflicts and deadline, permission reporting and disconnect")
}
