package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

KV_Config_Expected :: struct {
	done: bool,
	description, owner, cluster, tag, destination: string,
	compressed, allow_ttl: bool,
	marker_ttl: time.Duration,
	replicas: int,
}

kv_config_check :: proc(c: ^nats.Connection, expected: KV_Config_Expected) {
	want := expected
	assert(js.bucket_status(c, "ADVANCED", proc(_: ^nats.Connection, s: js.Bucket_Status, err: js.Error, data: rawptr) {
		want := (^KV_Config_Expected)(data)
		assert(err == nil, fmt.tprintf("bucket status: %v", err))
		assert(s.description == want.description && s.compressed == want.compressed && s.metadata["owner"] == want.owner &&
			s.allow_msg_ttl == want.allow_ttl && s.limit_marker_ttl == want.marker_ttl && s.num_replicas == want.replicas,
			fmt.tprintf("unexpected bucket status: %v", s))
		if want.cluster == "" { assert(s.placement == nil) }
		else {
			assert(s.placement.?.cluster == want.cluster)
			if want.tag != "" { assert(len(s.placement.?.tags) == 1 && s.placement.?.tags[0] == want.tag) }
		}
		if want.destination == "" { assert(s.republish == nil) }
		else { assert(s.republish.?.src == "$KV.ADVANCED.>" && s.republish.?.dest == want.destination && !s.republish.?.headers_only) }
		want.done = true
	}, &want) == .None)
	assert(nbio.run_until(&want.done) == nil && want.done)
}

// Pass a local cluster name (and optionally a tag on all peers) on the
// three-node broker fixture; omit both for the standalone broker.
integration_kv_config :: proc(endpoint: net.Endpoint, cluster := "", tag := "") {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	metadata := make(map[string]string)
	defer delete(metadata)
	metadata["owner"] = "test \"Ω\""
	placement: Maybe(js.Stream_Placement)
	if cluster != "" {
		tags: []string
		if tag != "" { tags = {tag} }
		placement = js.Stream_Placement{cluster, tags}
	}
	want := KV_Config_Expected{description = "initial", owner = metadata["owner"], cluster = cluster, tag = tag,
		destination = "kv.advanced.>", compressed = true, replicas = 3 if cluster != "" else 1}
	r: KV_Result
	assert(js.bucket_create(&c, {name = "ADVANCED", description = want.description, num_replicas = want.replicas,
		placement = placement, republish = js.Stream_Republish{src = "$KV.ADVANCED.>", dest = want.destination},
		compression = true, metadata = metadata}, kv_opened, &r) == .None)
	kv_wait(&r)
	old_bucket := r.bucket
	kv_config_check(&c, want)
	r = {}
	assert(js.create(&c, old_bucket, "key", {42}, kv_written, &r, ttl = time.Second) == .Invalid_Argument && !r.done)
	assert(js.bucket_update(&c, {name = "ADVANCED", limit_marker_ttl = time.Millisecond}, kv_opened, &r) == .Invalid_Argument && !r.done)
	assert(js.bucket_update(&c, {name = "ADVANCED", limit_marker_ttl = time.Second, allow_msg_ttl = false}, kv_opened, &r) == .Invalid_Argument && !r.done)

	seen := false
	_, sub_err := nats.subscribe(&c, "kv.advanced.key", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		assert(msg.subject == "kv.advanced.key" && len(msg.data) == 1 && msg.data[0] == 42)
		(^bool)(data)^ = true
	}, &seen)
	assert(sub_err == .None)
	flush(&c)
	assert(js.put(&c, old_bucket, "key", {42}, kv_written, &r) == .None)
	kv_wait(&r)
	deadline := time.tick_add(time.tick_now(), time.Second)
	for !seen && time.tick_diff(time.tick_now(), deadline) > 0 { assert(nbio.tick(20 * time.Millisecond) == nil) }
	assert(seen, "stored write was not republished")

	// The asynchronous update owns its input; changing the caller map after
	// the request starts must not change what goes on the wire.
	metadata["owner"] = "updated"
	want.description, want.owner, want.allow_ttl, want.marker_ttl = "updated", "updated", true, 2 * time.Second
	r = {}
	assert(js.bucket_update(&c, {name = "ADVANCED", description = want.description,
		metadata = metadata, limit_marker_ttl = want.marker_ttl}, kv_opened, &r) == .None)
	metadata["owner"] = "mutated after start"
	kv_wait(&r)
	kv_config_check(&c, want)
	b := r.bucket
	r = {}
	assert(js.create(&c, old_bucket, "ttl", {1}, kv_written, &r, ttl = time.Second) == .Invalid_Argument && !r.done)
	assert(js.create(&c, b, "ttl", {1}, kv_written, &r, ttl = time.Second) == .None)
	kv_wait(&r)

	// Zero/empty/false reset the settings that the broker allows us to reset.
	clear(&metadata)
	r = {}
	assert(js.bucket_create_or_update(&c, {name = "ADVANCED", description = "", compression = false,
		republish = js.Stream_Republish{}, metadata = metadata, limit_marker_ttl = time.Duration(0)}, kv_opened, &r) == .None)
	kv_wait(&r)
	want.description, want.owner, want.destination, want.compressed, want.marker_ttl = "", "", "", false, 0
	kv_config_check(&c, want)
	r = {}
	assert(js.bucket_update(&c, {name = "ADVANCED", allow_msg_ttl = false}, kv_opened, &r) == .None)
	kv_wait(&r, nats.Error.Invalid_Argument)

	r = {}
	assert(js.bucket_create_or_update(&c, {name = "TTL_ONLY", allow_msg_ttl = true}, kv_opened, &r) == .None)
	kv_wait(&r)
	r = {}
	assert(js.bucket_open(&c, "TTL_ONLY", kv_opened, &r) == .None)
	kv_wait(&r)
	b = r.bucket
	r = {}
	assert(js.create(&c, b, "ttl", {1}, kv_written, &r, ttl = time.Second) == .None)
	kv_wait(&r)
	if cluster != "" {
		// Change replicas last; scaling can re-elect the stream leader.
		r = {}
		assert(js.bucket_update(&c, {name = "ADVANCED", num_replicas = 1, placement = js.Stream_Placement{}}, kv_opened, &r) == .None)
		kv_wait(&r)
		want.replicas, want.cluster = 1, ""
		kv_config_check(&c, want)
	}
	fmt.println("PASS: advanced KV create/update/readback, republish, metadata, resets and TTL opt-in")
}
