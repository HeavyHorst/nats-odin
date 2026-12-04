package jetstream

import "../nats"
import "base:runtime"
import "core:fmt"
import "core:io"
import "core:mem"
import "core:nbio"
import "core:net"
import "core:os"
import "core:strings"
import "core:sync"
import "core:testing"
import "core:time"

// Enables the live test with an explicitly provisioned loopback broker.
OBJECT_FILE_TEST_PORT :: #config(OBJECT_FILE_TEST_PORT, 0)

@(test)
test_object_file_finish_owns_error_descriptions :: proc(t: ^testing.T) {
	p: Object_Operation
	mem.dynamic_arena_init(&p.arena)
	defer mem.dynamic_arena_destroy(&p.arena)
	borrowed := [3]byte{'b', 'a', 'd'}
	api := clone_object_file_error(&p, API_Error{400, 10077, string(borrowed[:])})
	status := clone_object_file_error(&p, Status{409, string(borrowed[:])})
	borrowed[0] = 'm'
	testing.expect(t, api == Object_Store_Error(API_Error{400, 10077, "bad"}))
	testing.expect(t, status == Object_Store_Error(Status{409, "bad"}))
}

@(test)
test_object_file_held_job_close_and_reuse :: proc(t: ^testing.T) {
	when OBJECT_FILE_TEST_PORT == 0 { return }
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	endpoint, resolve_err := net.resolve_ip4(fmt.tprintf("127.0.0.1:%d", OBJECT_FILE_TEST_PORT))
	assert(resolve_err == nil)
	State :: struct { entered: bool, release: sync.Sema, closed: bool, calls: int }
	s: State
	c: nats.Connection
	nats.set_lifecycle_handler(&c, proc(_: ^nats.Connection, event: nats.Lifecycle_Event, _: nats.Error, data: rawptr) {
		s := (^State)(data)
		if event == .Closed { assert(s.calls == 1); s.closed = true }
	}, &s)
	assert(nats.connect(&c, endpoint) == .None)
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Second) == nil) }
	assert(c.state == .Ready)
	dir, err := os.make_directory_temp(".amp/in", "nats-object-held-*", context.allocator)
	assert(err == nil)
	defer delete(dir)
	defer assert(os.remove_all(dir) == nil)
	path := fmt.tprintf("%s/target", dir)
	assert(os.write_entire_file(path, "original") == nil)
	// Exercise the production write and detach paths, replacing only the
	// filesystem write with a stream that cannot return until the test says so.
	heap := runtime.heap_allocator()
	p := new(Object_Operation, heap)
	mem.dynamic_arena_init(&p.arena, heap, heap)
	p.c, p.mode, p.data = &c, .Get, &s
	p.file_session, _ = nats.delivery_session(&c)
	p.handler = proc(_: ^nats.Connection, result: Object_Result, err: Object_Store_Error, data: rawptr) {
		s := (^State)(data)
		assert(!s.closed && err == Object_Store_Error(nats.Error.Disconnected) && result.revision == 0)
		s.calls += 1
	}
	absolute, ok := resolve_object_file_path(path)
	assert(ok)
	f := new_clone(Object_File{path = absolute, refs = 2}, heap) // One extra test reference.
	defer unref_object_file(f)
	p.disk = f
	{
		context.allocator = heap // Match the worker allocator for this temporary path.
		assert(object_file_open_output(f) && os.close(f.file) == nil)
	}
	temporary := strings.clone(f.temporary)
	defer delete(temporary)
	stream := os.File{impl = &s, stream = {procedure = proc(ptr: rawptr, mode: os.File_Stream_Mode, p: []byte, _: i64, _: io.Seek_From,
		_: runtime.Allocator) -> (i64, os.Error) {
		s := (^State)((^os.File)(ptr).impl)
		if mode == .Close { return 0, nil }
		assert(mode == .Write && string(p) == "unverified")
		sync.atomic_store(&s.entered, true)
		sync.sema_wait(&s.release)
		assert(string(p) == "unverified") // The detached worker still owns the chunk.
		return i64(len(p)), nil
	}}}
	f.file = &stream
	f.buffer = allocate_object_file_buffer(f, len("unverified"))
	copy(f.buffer, "unverified")
	submit_object_file(p, .Write)
	deadline := time.tick_add(time.tick_now(), 2 * time.Second)
	for !sync.atomic_load(&s.entered) { assert(nbio.tick(time.Millisecond) == nil && time.tick_diff(time.tick_now(), deadline) > 0) }
	nats.close(&c)
	assert(nbio.run_until(&s.closed) == nil && s.closed && c.state == .Closed && s.calls == 1)
	assert(os.exists(temporary)) // The worker hasn't been allowed to finish.
	assert(nats.connect(&c, endpoint) == .None) // Reuse the same address before releasing the worker.
	for c.state != .Ready && c.state != .Closed { assert(nbio.tick(time.Second) == nil) }
	assert(c.state == .Ready)
	sync.sema_post(&s.release)
	deadline = time.tick_add(time.tick_now(), 2 * time.Second)
	for sync.atomic_load(&f.refs) != 1 { assert(nbio.tick(time.Millisecond) == nil && time.tick_diff(time.tick_now(), deadline) > 0) }
	value, read_err := os.read_entire_file(path, context.allocator)
	defer delete(value)
	testing.expect(t, read_err == nil && string(value) == "original" && !os.exists(temporary) && s.calls == 1 && c.state == .Ready)
	nats.close(&c)
	assert(nbio.run() == nil && c.state == .Closed)
}
