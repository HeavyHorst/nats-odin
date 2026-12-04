package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:net"
import "core:time"

kv_scripted_topology_management :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint)
	defer close(&c)
	r: KV_Result
	filter := [6]byte{'k', 'e', 'y', 's', '.', '*'}
	origins := [1]js.KV_Origin{{bucket = "ORIGIN", filter = string(filter[:]), start_revision = 7}}
	config := js.Bucket_Config{name = "WIRE", storage = .Memory, sources = origins[:]}
	assert(js.bucket_create_or_update(&c, config, kv_opened, &r) == .None)
	// The INFO response has not arrived; the pending upsert owns its topology.
	filter[0] = 'X'
	origins[0] = {}
	kv_wait(&r)

	r = {}
	origins[0] = {bucket = "MIRROR", filter = "keys.*"}
	assert(js.bucket_update(&c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	r = {}
	config.sources = nil
	assert(js.bucket_update(&c, config, kv_opened, &r) == .None)
	kv_wait(&r)
	r = {}
	config.clear_sources = true
	assert(js.bucket_create_or_update(&c, config, kv_opened, &r) == .None)
	kv_wait(&r)

	r = {}
	assert(js.bucket_update(&c, {name = "MIRROR", clear_sources = true}, kv_opened, &r) == .None)
	kv_wait(&r, nats.Error.Invalid_Argument)
	r = {}
	assert(js.bucket_create_or_update(&c, {name = "MIRROR", mirror = js.KV_Origin{bucket = "OTHER"}}, kv_opened, &r) == .None)
	kv_wait(&r, nats.Error.Invalid_Argument)
	r = {}
	assert(js.bucket_update(&c, {name = "WIRE", clear_sources = true, sources = origins[:]}, kv_opened, &r) == .Invalid_Argument && !r.done)
	assert(js.bucket_update(&c, {name = "WIRE", sources = {js.KV_Origin{bucket = "WIRE"}}}, kv_opened, &r) == .Invalid_Argument && !r.done)
	route, err := js.route_prefix("TARGET.API")
	assert(err == .None)
	assert(js.bucket_update(&c, {name = "WIRE", sources = {js.KV_Origin{bucket = "OTHER", domain = "ORIGIN"}}},
		kv_opened, &r, route = route) == .None)
	kv_wait(&r, js.KV_Error.Bad_Bucket)

	for name in ([3]string{"ALIAS", "UNKNOWN_ID", "ANCESTOR"}) {
		r = {}
		origin := js.KV_Origin{bucket = name, domain = "LOCAL"}
		if name == "ANCESTOR" { origin = {bucket = "HOP"} }
		assert(js.bucket_update(&c, {name = name, sources = {origin}}, kv_opened, &r) == .None)
		kv_wait(&r, js.KV_Error.Bad_Bucket)
	}

	r = {}
	assert(js.bucket_create_or_update(&c, {name = "SLOW", sources = {js.KV_Origin{bucket = "ORIGIN"}}},
		kv_opened, &r, timeout = 500 * time.Millisecond) == .None)
	kv_wait(&r, nats.Error.Timeout)
	fmt.println("PASS: KV topology management request order, payloads, validation and shared deadline")
}
