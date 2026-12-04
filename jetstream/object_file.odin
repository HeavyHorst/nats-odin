package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:encoding/hex"
import "core:mem"
import "core:nbio"
import "core:os"
import "core:strings"
import "core:sync"
import "core:thread"
import "core:time"

// Put a regular file with bounded memory. The path is resolved relative to
// the working directory at submission and metadata is copied. File I/O runs
// on a worker, never on the connection loop. Like streaming Put, an error
// after metadata was sent may mean the commit is unknown.
object_put_file :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, path: string,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK) -> nats.Error {
	return start_object_put_file(c, bucket, meta, path, handler, data, timeout, chunk_size)
}

// Like object_put_file, but returns a handle for object_cancel. Cancellation
// may leave a file worker finishing a syscall or a metadata publish committed.
object_put_file_cancellable :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, path: string,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK) -> (Object_Operation_ID, nats.Error) {
	id: Object_Operation_ID
	err := start_object_put_file(c, bucket, meta, path, handler, data, timeout, chunk_size, &id)
	return id, err
}

@(private)
start_object_put_file :: proc(c: ^nats.Connection, bucket: Object_Bucket, meta: Object_Meta, path: string,
	handler: Object_Handler, data: rawptr, timeout: time.Duration, chunk_size: int, id: ^Object_Operation_ID = nil) -> nats.Error {
	if !valid_object_file_path(path) || !valid_object_meta(meta) || chunk_size <= 0 || chunk_size > OBJECT_MAX_CHUNK {
		return .Invalid_Argument
	}
	return start_object(c, bucket, meta.name, {mode = .Put, handler = handler, data = data,
		chunk_size = chunk_size, meta_update = {meta = meta}}, timeout, id = id, file_path = path)
}

// Get with bounded memory. A private sibling temporary file is renamed over
// path only after count/size/digest verification and a successful close. On
// verification or I/O failure the existing destination is left alone. No
// bytes are returned in Object_Result.value. This is not a crash-durability
// guarantee (no fsync).
// Relative paths are bound to the working directory at submission. Closing
// the connection detaches outstanding disk work and reports Disconnected.
// A verified rename already begun can finish after disconnect. Otherwise a
// blocked filesystem syscall may delay the deadline notification.
object_get_file :: proc(c: ^nats.Connection, bucket: Object_Bucket, name, path: string,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> nats.Error {
	return start_object_get_file(c, bucket, name, path, handler, data, timeout, show_deleted)
}

// Like object_get_file, but returns a handle for object_cancel. Cancellation
// before the worker claims the verified rename leaves the destination alone.
// Once claimed, the rename may still take effect even if completion reports
// Cancelled. A detached worker may remove its temporary file after completion.
object_get_file_cancellable :: proc(c: ^nats.Connection, bucket: Object_Bucket, name, path: string,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> (Object_Operation_ID, nats.Error) {
	id: Object_Operation_ID
	err := start_object_get_file(c, bucket, name, path, handler, data, timeout, show_deleted, &id)
	return id, err
}

@(private)
start_object_get_file :: proc(c: ^nats.Connection, bucket: Object_Bucket, name, path: string,
	handler: Object_Handler, data: rawptr, timeout: time.Duration, show_deleted: bool, id: ^Object_Operation_ID = nil) -> nats.Error {
	if !valid_object_file_path(path) { return .Invalid_Argument }
	return start_object(c, bucket, name, {mode = .Get, handler = handler, data = data,
		show_deleted = show_deleted}, timeout, id = id, file_path = path)
}

@(private)
valid_object_file_path :: proc(path: string) -> bool {
	return path != "" && os.base(path) != "" && strings.index_byte(path, 0) < 0
}

@(private)
resolve_object_file_path :: proc(path: string) -> (string, bool) {
	a := runtime.heap_allocator()
	if os.is_absolute_path(path) { return strings.clone(path, a), true }
	cwd, err := os.get_working_directory(a)
	if err != nil { return "", false }
	defer delete(cwd, a)
	// Don't normalize ".." across a symlink, and don't require an existing path.
	sep := "" if os.is_path_separator(cwd[len(cwd)-1]) else os.Path_Separator_String
	return strings.concatenate({cwd, sep, path}, a), true
}

@(private)
clone_object_file_error :: proc(p: ^Object_Operation, err: Object_Store_Error) -> Object_Store_Error {
	a := mem.dynamic_arena_allocator(&p.arena)
	#partial switch e in err {
	case API_Error: return API_Error{e.code, e.err_code, strings.clone(e.description, a)}
	case Status: return Status{e.code, strings.clone(e.description, a)}
	case: return err
	}
	return err
}

@(private) Object_File_Job :: enum { Read, Write, Finish }
// Ready means the worker has handed the job back and can be woken for the
// next one. Renaming is the worker's point of no return for verified output.
@(private) Object_File_State :: enum { Idle, Busy, Renaming, Ready, Detached }
@(private) Object_File :: struct {
	path, temporary: string,
	file: ^os.File,
	deadline: time.Tick,
	started, commit_output: bool,
	state: Object_File_State,
	refs: int,
	work: sync.Sema,
	job: Object_File_Job,
	storage, buffer: []byte,
	n: int,
	eof: bool,
	result: Object_Store_Error,
}

@(private)
allocate_object_file_buffer :: proc(f: ^Object_File, size: int) -> []byte {
	f.storage = make([]byte, size, runtime.heap_allocator())
	return f.storage
}

@(private)
unref_object_file :: proc(f: ^Object_File) {
	if sync.atomic_sub(&f.refs, 1) != 1 { return }
	a := runtime.heap_allocator()
	delete(f.path, a)
	delete(f.storage, a)
	free(f, a)
}

// The worker owns its path and buffer independently of the Object operation.
// Wake an idle worker; a busy worker observes Detached when its job returns.
// This exchange also races with the worker's Busy -> Renaming claim. If
// Detached wins, the worker discards the temporary file instead of renaming.
@(private)
release_object_file :: proc(f: ^Object_File) {
	if f.started {
		state := sync.atomic_exchange(&f.state, .Detached)
		if state == .Ready { sync.sema_post(&f.work) }
	}
	unref_object_file(f)
}

@(private)
object_file_session_live :: proc(p: ^Object_Operation) -> bool {
	session, ready := nats.delivery_session(p.c)
	return ready && session == p.file_session
}

// One work item and one chunk in flight. Core watches the operation only
// between network callbacks, and notifies it before delivering Closed.
@(private)
submit_object_file :: proc(p: ^Object_Operation, job: Object_File_Job) {
	f := p.disk
	if !f.started {
		context.allocator = runtime.heap_allocator()
		f.refs += 1
		if thread.create_and_start_with_poly_data(f, object_file_worker, self_cleanup = true) == nil {
			unref_object_file(f)
			err := p.file_error
			if err == nil { err = Object_Store_Error(Object_Error.Source_Error if p.mode == .Put else Object_Error.Sink_Error) }
			complete_object(p, err)
			return
		}
		f.started = true
	}
	f.job = job
	sync.atomic_store(&f.state, .Busy)
	p.file_waiter = {handler = on_object_file_session_end, data = p}
	nats.add_connection_waiter(p.c, &p.file_waiter)
	sync.sema_post(&f.work)
	poll_object_file(p)
}

@(private)
on_object_file_session_end :: proc(_: ^nats.Connection, _: bool, data: rawptr) {
	p := (^Object_Operation)(data)
	detach_object_file(p)
	complete_object(p, nats.Error.Disconnected)
}

@(private)
detach_object_file :: proc(p: ^Object_Operation) {
	if p.file_timer != nil { nbio.remove(p.file_timer) }
	p.file_timer = nil
	// Detach before the callback. It may release its data as soon as it returns.
	release_object_file(p.disk)
	p.disk = nil
}

@(private)
cancel_object_file_job :: proc(p: ^Object_Operation) {
	finishing := p.disk.job == .Finish
	nats.remove_connection_waiter(p.c, &p.file_waiter)
	detach_object_file(p)
	// Finish already scheduled broker cleanup. Do not schedule it twice.
	if finishing { complete_object(p, nats.Error.Cancelled) }
	else { finish_object(p, nats.Error.Cancelled) }
}

@(private)
poll_object_file :: proc(p: ^Object_Operation) {
	delay := time.Millisecond
	if nbio.now() != {} { delay += max(0, time.diff(nbio.now(), time.now())) }
	p.file_timer = nbio.timeout_poly(delay, p, proc(_: ^nbio.Operation, p: ^Object_Operation) {
		p.file_timer = nil
		f := p.disk
		if sync.atomic_load(&f.state) != .Ready { poll_object_file(p); return }
		nats.remove_connection_waiter(p.c, &p.file_waiter)
		if !object_file_session_live(p) { complete_object(p, nats.Error.Disconnected); return }
		if f.job == .Finish { complete_object(p, p.file_error if p.file_error != nil else f.result); return }
		if f.result != nil { finish_object(p, f.result); return }
		if time.tick_diff(time.tick_now(), p.deadline) <= 0 { finish_object(p, nats.Error.Timeout); return }
		if f.job == .Read { send_object_source_chunk(p, f.n, f.eof, true) }
		else { advance_object_get(p) }
	})
}

@(private)
object_file_worker :: proc(f: ^Object_File) {
	defer unref_object_file(f)
	defer object_file_discard(f)
	for {
		sync.sema_wait(&f.work)
		if sync.atomic_load(&f.state) == .Detached { return }
		switch f.job {
		case .Read: object_file_read(f)
		case .Write: object_file_write(f)
		case .Finish: object_file_finish(f)
		}
		state := sync.atomic_load(&f.state)
		if state == .Detached { return }
		if _, ok := sync.atomic_compare_exchange_strong(&f.state, state, .Ready); !ok { return }
	}
}

@(private)
object_file_read :: proc(f: ^Object_File) {
	if f.file == nil {
		err: os.Error
		f.file, err = os.open(f.path, {.Read, .Non_Blocking})
		if err != nil { f.result = Object_Error.Source_Error; return }
		info, stat_err := os.fstat(f.file, context.allocator)
		defer os.file_info_delete(info, context.allocator)
		if stat_err != nil || info.type != .Regular { f.result = Object_Error.Source_Error; return }
	}
	err: os.Error
	f.n, err = os.read(f.file, f.buffer)
	f.eof = err == .EOF
	if err != nil && !f.eof { f.result = Object_Error.Source_Error }
	if f.eof {
		if os.close(f.file) != nil { f.result = Object_Error.Source_Error }
		f.file = nil
	}
}

@(private)
object_file_open_output :: proc(f: ^Object_File) -> bool {
	if f.file != nil { return true }
	dir, _ := os.split_path(f.path)
	sep := os.Path_Separator_String if dir != "" && !os.is_path_separator(dir[len(dir)-1]) else ""
	for _ in 0..<8 {
		random: [16]byte
		crypto.rand_bytes(random[:])
		encoded := hex.encode(random[:])
		path := strings.concatenate({dir, sep, ".nats-object-", string(encoded)})
		delete(encoded)
		err: os.Error
		f.file, err = os.open(path, {.Write, .Create, .Excl}, {.Read_User, .Write_User})
		if err == nil { f.temporary = path; return true }
		delete(path)
		if err != .Exist { break }
	}
	f.result = Object_Error.Sink_Error
	return false
}

@(private)
object_file_write :: proc(f: ^Object_File) {
	if !object_file_open_output(f) { return }
	remaining := f.buffer
	for len(remaining) > 0 {
		n, err := os.write(f.file, remaining)
		if n <= 0 || err != nil { f.result = Object_Error.Sink_Error; return }
		remaining = remaining[n:]
	}
}

@(private)
object_file_finish :: proc(f: ^Object_File) {
	// Successful file Put has already closed its input at EOF and never uses
	// this path to publish any local output.
	if f.commit_output && f.result == nil && f.temporary == "" {
		_ = object_file_open_output(f) // Empty Get.
	}
	if f.file != nil {
		if os.close(f.file) != nil && f.result == nil { f.result = Object_Error.Sink_Error }
		f.file = nil
	}
	if f.temporary == "" { return }
	if f.commit_output && f.result == nil {
		if time.tick_diff(time.tick_now(), f.deadline) <= 0 { f.result = nats.Error.Timeout }
		else if _, commit := sync.atomic_compare_exchange_strong(&f.state, .Busy, .Renaming); commit {
			if os.rename(f.temporary, f.path) != nil { f.result = Object_Error.Sink_Error }
			else { delete(f.temporary); f.temporary = "" }
		}
	}
	object_file_discard(f)
}

@(private)
object_file_discard :: proc(f: ^Object_File) {
	if f.file != nil { _ = os.close(f.file); f.file = nil }
	if f.temporary != "" {
		_ = os.remove(f.temporary)
		delete(f.temporary)
		f.temporary = ""
	}
}
