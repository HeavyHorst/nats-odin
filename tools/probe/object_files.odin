package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:nbio"
import "core:os"

object_probe_files :: proc(c: ^nats.Connection, b, go_large, go_bad: js.Object_Bucket) {
	dir, dir_err := os.make_directory_temp(".amp/in", "nats-object-probe-*", context.allocator)
	assert(dir_err == nil)
	defer delete(dir)
	defer assert(os.remove_all(dir) == nil)
	path := fmt.tprintf("%s/output", dir)
	object_probe_file_cwd(c, b, go_bad, dir)
	r: Object_Probe_Result
	assert(os.write_entire_file(path, "old content") == nil)
	object_probe_cancel_files(c, b, go_large, path)
	for name in ([3]string{"bad-digest", "missing-chunk", "does-not-exist"}) {
		r = {}
		assert(js.object_get_file(c, go_bad, name, path, object_probe_value, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Not_Found if name == "does-not-exist" else js.Object_Error.Bad_Object)
		data, err := os.read_entire_file(path, context.allocator)
		assert(err == nil && string(data) == "old content")
		delete(data)
	}
	r = {}
	assert(js.object_get_file(c, go_large, "go-large", path, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	value, read_err := os.read_entire_file(path, context.allocator)
	assert(read_err == nil && len(value) == js.OBJECT_MAX_SIZE + 137 && r.size == u64(len(value)))
	defer delete(value)
	for ch, i in value { assert(ch == byte((i * 37 + 9) % 251)) }
	r = {}
	assert(js.object_bucket_create(c, {name = "FILE_LIMIT", storage = .Memory, max_bytes = 10_000}, object_probe_bucket, &r) == .None)
	object_probe_wait(&r)
	limit := r.bucket
	input := fmt.tprintf("%s/capacity", dir)
	assert(os.write_entire_file(input, value[:9_800]) == nil)
	done := false
	assert(js.object_put_file(c, limit, {name = "metadata-limit"}, input, proc(_: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
		api, ok := err.(js.API_Error)
		assert(ok && api.err_code == 10077 && api.description == "maximum bytes exceeded" && result.revision == 0)
		assert(!(^bool)(data)^)
		(^bool)(data)^ = true
	}, &done) == .None)
	assert(nbio.run_until(&done) == nil && done)
	object_probe_empty_stream(c, "OBJ_FILE_LIMIT")
	assert(os.remove(input) == nil)
	r = {}
	assert(js.object_put_file(c, b, {name = "file-large"}, path, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.size == u64(len(value)))
	r = {}
	assert(js.object_put_file(c, b, {name = "file-missing"}, fmt.tprintf("%s/missing", dir), object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Source_Error)
	r = {}
	assert(js.object_info(c, b, "file-missing", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	for bad_path in ([2]string{dir, fmt.tprintf("%s/missing/output", dir)}) {
		r = {}
		assert(js.object_get_file(c, go_bad, "empty", bad_path, object_probe_value, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Sink_Error)
	}
	r = {}
	assert(js.object_get_file(c, go_bad, "empty", path, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	r = {}
	assert(js.object_put_file(c, b, {name = "file-empty"}, path, object_probe_value, &r) == .None)
	object_probe_wait(&r)
	assert(r.size == 0 && r.chunks == 0)
	files, list_err := os.read_all_directory_by_path(dir, context.allocator)
	defer os.file_info_slice_delete(files, context.allocator)
	assert(list_err == nil && len(files) == 1 && files[0].name == "output" && files[0].size == 0)
	r = {}
	assert(js.object_put_string(c, b, "string-odin", "Odin 世界\x00\xff", object_probe_value, &r, chunk_size = 3) == .None)
	object_probe_wait(&r)
	for name in ([2]string{"string-go", "absent"}) {
		r = {}
		assert(js.object_get_string(c, go_large, name, proc(_: ^nats.Connection, info: js.Object_Info, value: string,
			revision: u64, err: js.Object_Store_Error, data: rawptr) {
			if err == nil { assert(value == "Go 世界\x00\xff" && info.name == "string-go" && revision > 0) }
			else { assert(value == "" && info.name == "" && revision == 0) }
			r := (^Object_Probe_Result)(data)
			r.done, r.err = true, err
		}, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Not_Found if name == "absent" else nil)
	}
	assert(js.object_get_file(c, b, "stream-2", "bad\x00path", object_probe_value, &r) == .Invalid_Argument)
	fmt.println("PASS: bounded files >8 MiB; empty files, atomic overwrite, checksum/missing/open/rename errors; binary strings")
}

object_probe_cancel_files :: proc(c: ^nats.Connection, b, go_large: js.Object_Bucket, path: string) {
	State :: struct { id: js.Object_Operation_ID, calls: int }
	on_cancel :: proc(c: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
		s := (^State)(data)
		assert(s.calls == 0 && err == js.Object_Store_Error(nats.Error.Cancelled))
		assert(result.info.name == "" && result.revision == 0 && len(result.value) == 0)
		assert(js.object_cancel(c, s.id) == .Invalid_Argument)
		s.calls += 1
	}
	put, get: State
	id, err := js.object_put_file_cancellable(c, b, {name = "cancel-file"}, path, on_cancel, &put, chunk_size = 0)
	assert(id == 0 && err == .Invalid_Argument)
	id, err = js.object_get_file_cancellable(c, go_large, "go-large", "bad\x00path", on_cancel, &get)
	assert(id == 0 && err == .Invalid_Argument)
	put.id, err = js.object_put_file_cancellable(c, b, {name = "cancel-file"}, path, on_cancel, &put)
	assert(err == .None && put.id != 0)
	get.id, err = js.object_get_file_cancellable(c, go_large, "go-large", path, on_cancel, &get)
	assert(err == .None && get.id != 0 && get.id != put.id)
	other: nats.Connection
	assert(js.object_cancel(&other, get.id) == .Invalid_Argument)
	assert(js.object_cancel(c, get.id) == .None && js.object_cancel(c, put.id) == .None)
	flush(c)
	assert(get.calls == 1 && put.calls == 1)
	value, read_err := os.read_entire_file(path, context.allocator)
	defer delete(value)
	assert(read_err == nil && string(value) == "old content")
	r: Object_Probe_Result
	assert(js.object_info(c, b, "cancel-file", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	assert(get.calls == 1 && put.calls == 1)
	fmt.println("PASS: file cancellation before metadata completes exactly once and preserves the destination")
}

object_probe_file_cwd :: proc(c: ^nats.Connection, b, go_bad: js.Object_Bucket, dir: string) {
	cwd, err := os.get_working_directory(context.allocator)
	assert(err == nil)
	defer delete(cwd)
	a := fmt.tprintf("%s/%s/a", cwd, dir)
	z := fmt.tprintf("%s/%s/z", cwd, dir)
	assert(os.make_directory(a) == nil && os.make_directory(z) == nil)
	defer assert(os.remove_all(a) == nil && os.remove_all(z) == nil)
	defer assert(os.set_working_directory(cwd) == nil)
	for path, i in ([2]string{a, z}) {
		assert(os.write_entire_file(fmt.tprintf("%s/item", path), "original" if i == 0 else "wrong-cwd") == nil)
	}
	r: Object_Probe_Result
	assert(os.set_working_directory(a) == nil)
	assert(js.object_put_file(c, b, {name = "cwd"}, "item", object_probe_value, &r) == .None)
	assert(os.set_working_directory(z) == nil)
	object_probe_wait(&r)
	r = {want = transmute([]byte)string("original"), check_value = true}
	assert(js.object_get(c, b, "cwd", object_probe_value, &r) == .None)
	object_probe_wait(&r)
	for name in ([2]string{"bad-digest", "cwd"}) {
		assert(os.set_working_directory(a) == nil)
		r = {}
		assert(js.object_get_file(c, go_bad if name == "bad-digest" else b, name, "new", object_probe_value, &r) == .None)
		assert(os.set_working_directory(z) == nil)
		object_probe_wait(&r, js.Object_Error.Bad_Object if name == "bad-digest" else nil)
		assert(!os.exists("new"))
		if name == "bad-digest" {
			files, err := os.read_all_directory_by_path(a, context.allocator)
			defer os.file_info_slice_delete(files, context.allocator)
			assert(err == nil && len(files) == 1 && files[0].name == "item")
		}
	}
	value, read_err := os.read_entire_file(fmt.tprintf("%s/new", a), context.allocator)
	defer delete(value)
	assert(read_err == nil && string(value) == "original")
	fmt.println("PASS: relative Object file paths stay bound to submission cwd across open, rename and cleanup")
}

object_probe_cancel_io :: proc(c: ^nats.Connection, b: js.Object_Bucket) {
	State :: struct { id: js.Object_Operation_ID, calls, completed: int, in_io, done: bool }
	done :: proc(c: ^nats.Connection, result: js.Object_Result, err: js.Object_Store_Error, data: rawptr) {
		s := (^State)(data)
		assert(!s.in_io && err == js.Object_Store_Error(nats.Error.Cancelled) && result.info.name == "" && len(result.value) == 0)
		assert(js.object_cancel(c, s.id) == .Invalid_Argument)
		s.completed += 1
		s.done = true
	}
	s: State
	start: nats.Error
	sink :: proc(c: ^nats.Connection, bytes: []byte, data: rawptr) -> bool {
		s := (^State)(data)
		s.calls += 1
		s.in_io = true
		assert(js.object_cancel(c, s.id) == .None && !s.done && len(bytes) > 0)
		s.in_io = false
		return false // Cancellation wins over sink failure.
	}
	for before_metadata in ([2]bool{true, false}) {
		s = {}
		s.id, start = js.object_get_stream_cancellable(c, b, "stream-2", sink, done, &s)
		assert(start == .None)
		if before_metadata { assert(js.object_cancel(c, s.id) == .None && s.done) }
		else { assert(nbio.run_until(&s.done) == nil && s.done) }
		flush(c)
		assert(s.completed == 1 && s.calls == (0 if before_metadata else 1))
	}
	s = {}
	s.id, start = js.object_put_stream_cancellable(c, b, {name = "cancel-in-source"},
		proc(c: ^nats.Connection, bytes: []byte, data: rawptr) -> (int, bool, bool) {
			s := (^State)(data)
			s.in_io = true
			s.calls += 1
			assert(js.object_cancel(c, s.id) == .None && !s.done)
			bytes[0] = 1
			s.in_io = false
			return 1, true, true
		}, done, &s)
	assert(start == .None)
	assert(nbio.run_until(&s.done) == nil && s.done)
	flush(c)
	assert(s.completed == 1 && s.calls == 1)
	r: Object_Probe_Result
	assert(js.object_info(c, b, "cancel-in-source", object_probe_value, &r) == .None)
	object_probe_wait(&r, js.Object_Error.Not_Found)
	fmt.println("PASS: explicit Get cancellation before metadata and inside sink, Put cancellation inside source")
}
