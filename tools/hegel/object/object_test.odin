package object_property

import js "../../../jetstream"
import "../../../nats"
import "core:crypto/sha2"
import "core:encoding/base64"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:os"
import "core:slice"
import "core:testing"
import "core:time"
import hgl "nrc:hegel"

State :: struct {
	c: ^nats.Connection,
	bucket: js.Object_Bucket,
	bytes: []byte,
	digest: string,
	offset, read_size: int,
	chunk_size, nonempty, multipart: int,
	separate_eof, done, valid: bool,
	err: js.Object_Store_Error,
}

@(test)
test_stream_chunk_boundaries :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	endpoint_buf: [128]byte
	endpoint, resolve_err := net.resolve_ip4(os.get_env(endpoint_buf[:], "NATS_ENDPOINT"))
	assert(resolve_err == nil)
	c: nats.Connection
	assert(nats.connect(&c, endpoint) == .None)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Second) == nil) }
	assert(c.state == .Ready)
	defer {
		nats.close(&c)
		for c.state != .Closed { assert(nbio.tick(time.Second) == nil) }
		assert(nbio.run() == nil)
	}
	s := State{c = &c}
	assert(js.object_bucket_create(&c, {name = "HEGEL_OBJECT", storage = .Memory},
		proc(_: ^nats.Connection, b: js.Object_Bucket, err: js.Object_Store_Error, data: rawptr) {
			s := (^State)(data)
			s.done, s.bucket, s.err = true, b, err
		}, &s) == .None)
	assert(nbio.run_until(&s.done) == nil && s.err == nil)
	result, err := hgl.run(property_stream_boundaries, &s, {test_cases = 100, seed = 4700, disable_database = true})
	testing.expectf(t, err == nil && result.passed && result.executed_test_cases >= 100,
		"Object streaming Hegel: %v / %v", err, result)
	testing.expect(t, s.nonempty > 0 && s.multipart > 0)
	fmt.printf("Hegel Object Store: %d cases, %d nonempty, %d multipart\n", result.executed_test_cases, s.nonempty, s.multipart)
}

property_stream_boundaries :: proc(tc: ^hgl.Test_Case, data: rawptr) -> hgl.Body_Result {
	payload, pe := hgl.draw_bytes(tc, 0, 2048)
	if pe == .Stop_Test { return hgl.abort() }
	if pe != nil { return hgl.interesting("draw bytes") }
	defer delete(payload)
	read_size, re := hgl.draw_i64(tc, 1, 257)
	if re == .Stop_Test { return hgl.abort() }
	if re != nil { return hgl.interesting("draw short read size") }
	chunk_size, ce := hgl.draw_i64(tc, 1, 511)
	if ce == .Stop_Test { return hgl.abort() }
	if ce != nil { return hgl.interesting("draw chunk size") }
	separate_eof, ee := hgl.draw_bool(tc)
	if ee == .Stop_Test { return hgl.abort() }
	if ee != nil { return hgl.interesting("draw EOF convention") }
	s := (^State)(data)
	s.bytes, s.offset, s.read_size, s.separate_eof = payload, 0, int(read_size), separate_eof
	s.chunk_size = int(chunk_size)
	if len(payload) > 0 { s.nonempty += 1 }
	if len(payload) > min(s.read_size, s.chunk_size) { s.multipart += 1 }
	s.done, s.valid, s.err = false, true, nil
	// Independent one-shot hashing, not the streaming implementation's digest.
	hash: sha2.Context_256
	sum: [32]byte
	sha2.init_256(&hash)
	sha2.update(&hash, payload)
	sha2.final(&hash, sum[:])
	encoded := base64.encode(sum[:], base64.ENC_URL_TABLE)
	defer delete(encoded)
	s.digest = fmt.aprintf("SHA-256=%s", encoded)
	defer delete(s.digest)
	err := js.object_put_stream(s.c, s.bucket, {name = "relative/世界 >"},
		proc(_: ^nats.Connection, dst: []byte, data: rawptr) -> (int, bool, bool) {
			s := (^State)(data)
			n := min(len(dst), s.read_size, len(s.bytes) - s.offset)
			copy(dst[:n], s.bytes[s.offset:s.offset+n])
			s.offset += n
			return n, s.offset == len(s.bytes) && (!s.separate_eof || n == 0), true
		}, property_done, s, chunk_size = int(chunk_size))
	if err != .None { return hgl.interesting("Put start") }
	if nbio.run_until(&s.done) != nil || s.err != nil || !s.valid || s.offset != len(payload) {
		return hgl.interesting("Put size, count or digest depends on read boundaries")
	}
	// Replacing a prior case exercises the metadata CAS path too.
	s.offset, s.done = 0, false
	err = js.object_get_stream(s.c, s.bucket, "relative/世界 >",
		proc(_: ^nats.Connection, bytes: []byte, data: rawptr) -> bool {
			s := (^State)(data)
			if len(bytes) > len(s.bytes) - s.offset { s.valid = false; return false }
			s.valid &= slice.equal(bytes, s.bytes[s.offset:s.offset+len(bytes)])
			s.offset += len(bytes)
			return s.valid
		}, property_done, s)
	if err != .None { return hgl.interesting("Get start") }
	if nbio.run_until(&s.done) != nil || s.err != nil || !s.valid || s.offset != len(payload) {
		return hgl.interesting("Get bytes depend on source fragmentation")
	}
	return hgl.valid()
}

property_done :: proc(_: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
	s := (^State)(data)
	s.done, s.err = true, err
	width := min(s.read_size, s.chunk_size)
	s.valid &= result.info.name == "relative/世界 >" && result.info.size == u64(len(s.bytes)) &&
		result.info.digest == s.digest && len(result.value) == 0 &&
		result.info.chunks == u32((len(s.bytes) + width - 1) / width)
}
