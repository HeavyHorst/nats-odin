package jetstream

import "../nats"
import "base:runtime"
import "core:crypto"
import "core:crypto/sha2"
import "core:encoding/base64"
import "core:encoding/hex"
import "core:encoding/json"
import "core:fmt"
import "core:mem"
import "core:nbio"
import "core:slice"
import "core:strings"
import "core:time"
import "core:unicode/utf8"

OBJECT_MAX_SIZE :: 8 * 1024 * 1024
OBJECT_MAX_CHUNKS :: 1024
OBJECT_MAX_CHUNK :: 512 * 1024
OBJECT_DEFAULT_CHUNK :: 128 * 1024
OBJECT_MAX_NAME :: 256 // Padded base64 plus the longest bucket fits a NATS subject.
@(private) OBJECT_MAX_BUCKET :: 124
@(private) OBJECT_MAX_META :: 64 * 1024
@(private) OBJECT_ZERO_TIME :: "0001-01-01T00:00:00Z"
@(private) OBJECT_DIGEST_PREFIX :: "SHA-256="

// Object callbacks borrow all variable-length fields until they return. A
// successful start calls back once on the connection's loop; a start error
// never calls back. One deadline covers the entire operation (except cleanup).
Object_Error :: enum { Bucket_Not_Found, Bucket_Exists, Bad_Bucket, Not_Found, Conflict, Bad_Object, Unsupported_Link, Name_Exists, Bucket_Link, Link_Limit, Source_Error, Sink_Error }
Object_Store_Error :: union { nats.Error, API_Error, Status, Client_Error, Object_Error }
Object_Bucket_Config :: struct {
	name, description: string,
	storage: Storage,
	max_bytes: i64,
	num_replicas: int,
	placement: Maybe(Stream_Placement),
	compression: Maybe(bool),
	metadata: Maybe(map[string]string),
	ttl: Maybe(time.Duration),
}
// A copyable handle with no connection or allocator ownership. Callers must
// serialize bucket deletion, recreation and destructive stream changes with
// object operations, including those by other clients. Reopen after recreation.
// Its route selects JetStream API endpoints, not the $O data subjects. For
// writes, configure the broker so those subjects reach the intended bucket.
Object_Bucket :: distinct Object_Bucket_State
@(private) Object_Bucket_State :: struct {
	name: [OBJECT_MAX_BUCKET]byte, length: int, // Local stream and subject namespace.
	origin: [OBJECT_MAX_BUCKET]byte, origin_length: int, // Metadata identity for a read-only mirror.
	route: Route,
}

@(private)
object_metadata_bucket :: proc(bucket: ^Object_Bucket) -> string {
	return string(bucket.origin[:bucket.origin_length]) if bucket.origin_length != 0 else string(bucket.name[:bucket.length])
}
Object_Link :: struct {
	bucket: string,
	name: string `json:",omitempty"`,
}
Object_Options :: struct {
	link: Maybe(Object_Link) `json:",omitempty"`,
	max_chunk_size: u32 `json:",omitempty"`,
}
Object_Info :: struct {
	name, bucket, nuid, mtime: string,
	description: string `json:",omitempty"`,
	headers: map[string][]string `json:",omitempty"`,
	metadata: map[string]string `json:",omitempty"`,
	options: Maybe(Object_Options) `json:",omitempty"`,
	size: u64,
	chunks: u32,
	digest: string `json:",omitempty"`,
	deleted: bool `json:",omitempty"`,
}
Object_Result :: struct { info: Object_Info, value: []byte, revision: u64 }
Object_Bucket_Handler :: #type proc(^nats.Connection, Object_Bucket, Object_Store_Error, rawptr)
Object_Handler :: #type proc(^nats.Connection, Object_Result, Object_Store_Error, rawptr)
Object_Delete_Handler :: #type proc(^nats.Connection, Object_Store_Error, rawptr)

object_bucket_create :: proc(c: ^nats.Connection, config: Object_Bucket_Config, handler: Object_Bucket_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_object_bucket_config(config) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	payload, err := object_bucket_create_payload(config)
	defer delete(payload)
	if err != nil { return .Invalid_Argument }
	return object_bucket_request_until(c, config.name, "CREATE", payload, handler, data, time.tick_add(time.tick_now(), timeout), route)
}

@(private)
valid_object_bucket_config :: proc(config: Object_Bucket_Config) -> bool {
	if ttl, set := config.ttl.?; set && ttl < 0 { return false }
	return valid_object_bucket(config.name) && config.max_bytes >= -1 && config.num_replicas >= 0 && config.num_replicas <= 5 &&
		len(config.description) <= 4096 && utf8.valid_string(config.description)
}

@(private)
Object_Bucket_Settings :: struct {
	description, storage: string,
	name, discard: string `json:",omitempty"`,
	subjects: []string `json:",omitempty"`,
	allow_rollup_hdrs, allow_direct: Maybe(bool) `json:",omitempty"`,
	max_bytes: Maybe(i64) `json:",omitempty"`,
	num_replicas: Maybe(int) `json:",omitempty"`,
	placement: Maybe(Stream_Placement) `json:",omitempty"`,
	compression: Maybe(string) `json:",omitempty"`,
	metadata: Maybe(map[string]string) `json:",omitempty"`,
	max_age: Maybe(i64) `json:",omitempty"`,
}

@(private)
object_bucket_settings :: proc(config: Object_Bucket_Config) -> Object_Bucket_Settings {
	w := Object_Bucket_Settings{description = config.description, storage = "memory" if config.storage == .Memory else "file",
		placement = config.placement, metadata = config.metadata}
	if ttl, set := config.ttl.?; set { w.max_age = i64(ttl) }
	if config.max_bytes != 0 { w.max_bytes = config.max_bytes }
	if config.num_replicas != 0 { w.num_replicas = config.num_replicas }
	if compressed, set := config.compression.?; set { w.compression = "s2" if compressed else "none" }
	return w
}

@(private)
object_bucket_create_payload :: proc(config: Object_Bucket_Config) -> ([]byte, json.Marshal_Error) {
	stream_buf, chunk_buf, meta_buf: [160]byte
	stream := fmt.bprintf(stream_buf[:], "OBJ_%s", config.name)
	chunk := fmt.bprintf(chunk_buf[:], "$O.%s.C.>", config.name)
	meta := fmt.bprintf(meta_buf[:], "$O.%s.M.>", config.name)
	w := object_bucket_settings(config)
	w.max_bytes = config.max_bytes if config.max_bytes != 0 else -1
	w.num_replicas = max(1, config.num_replicas)
	w.name, w.discard = stream, "new"
	w.subjects = {chunk, meta}
	w.allow_rollup_hdrs, w.allow_direct = true, true
	return json.marshal(w)
}

// Opens ordinary buckets and local, single-hop Object mirrors that rewrite
// only the bucket token. Opening a mirror also checks the origin's stream
// configuration. A mirror handle cannot be used to write objects.
object_bucket_open :: proc(c: ^nats.Connection, name: string, handler: Object_Bucket_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_object_bucket(name) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	return object_bucket_request_until(c, name, "INFO", nil, handler, data, time.tick_add(time.tick_now(), timeout), route)
}

// Permanently removes the OBJ_<name> stream. Mirrors are read-only; use the
// Stream API to remove one. Wait for in-flight operations before deletion.
object_bucket_delete :: proc(c: ^nats.Connection, name: string, handler: Object_Delete_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_object_bucket(name) || handler == nil || timeout <= 0 { return .Invalid_Argument }
	Pending :: struct { handler: Object_Delete_Handler, data: rawptr, deadline: time.Tick, route: Route }
	p := new_clone(Pending{handler, data, time.tick_add(time.tick_now(), timeout), route}, runtime.heap_allocator())
	stream_buf: [160]byte
	stream := fmt.bprintf(stream_buf[:], "OBJ_%s", name)
	_, err := rpc_until(Object_Bucket_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.INFO.%s", stream), nil,
		proc(c: ^nats.Connection, info: Object_Bucket_Info, err: Error, data: rawptr) {
		p := (^Pending)(data)
		result := object_error(err)
		if err == nil {
			if info.config.mirror != nil { result = Object_Error.Bad_Bucket }
			else {
				_, start_err := rpc_until(Delete_Result, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.DELETE.%s", info.config.name), nil,
					proc(c: ^nats.Connection, _: Delete_Result, err: Error, data: rawptr) {
						p := (^Pending)(data)
						defer free(p, runtime.heap_allocator())
						p.handler(c, object_error(err), p.data)
					}, p, p.deadline)
				if start_err == .None { return }
				result = start_err
			}
		}
		defer free(p, runtime.heap_allocator())
		p.handler(c, result, p.data)
	}, p, p.deadline, expected_stream = stream)
	if err != .None { free(p, runtime.heap_allocator()) }
	return err
}

@(private)
valid_object_bucket :: proc(name: string) -> bool {
	if len(name) == 0 || len(name) > OBJECT_MAX_BUCKET { return false }
	for b in transmute([]byte)name {
		if !('a' <= b && b <= 'z' || 'A' <= b && b <= 'Z' || '0' <= b && b <= '9' || b == '-' || b == '_') { return false }
	}
	return true
}

@(private)
object_bucket_request_until :: proc(c: ^nats.Connection, name, action: string, payload: []byte,
	handler: Object_Bucket_Handler, data: rawptr, deadline: time.Tick, route: Route, request: ^nats.Request_ID = nil) -> nats.Error {
	p := new_clone(Object_Bucket_Request{handler = handler, data = data, writable = action != "INFO",
		deadline = deadline, request = request}, runtime.heap_allocator())
	p.bucket.route = route
	p.bucket.length = copy(p.bucket.name[:], name)
	err := send_object_bucket_request(c, p, name, action, payload)
	if err != .None { free(p, runtime.heap_allocator()) }
	return err
}

@(private) Object_Bucket_Request :: struct {
	bucket: Object_Bucket,
	handler: Object_Bucket_Handler,
	data: rawptr,
	writable: bool,
	deadline: time.Tick,
	request: ^nats.Request_ID,
}

@(private)
send_object_bucket_request :: proc(c: ^nats.Connection, p: ^Object_Bucket_Request, name, action: string,
	payload: []byte) -> nats.Error {
	subject := api_subject(&Routed_Subject_Buffer{}, p.bucket.route, "STREAM.%s.OBJ_%s", action, name)
	id, err := rpc_until(Object_Bucket_Info, c, subject, payload, on_object_bucket_reply, p, p.deadline)
	if p.request != nil { p.request^ = id }
	return err
}

@(private)
on_object_bucket_reply :: proc(c: ^nats.Connection, info: Object_Bucket_Info, err: Error, data: rawptr) {
	p := (^Object_Bucket_Request)(data)
	result := object_error(err)
	checking_origin := p.bucket.origin_length != 0
	if err == nil {
		name := object_metadata_bucket(&p.bucket)
		if compatible_object_bucket(info, name) && !(p.writable && info.config.sealed) {
			p.handler(c, p.bucket, nil, p.data)
			free(p, runtime.heap_allocator())
			return
		}
		result = Object_Error.Bad_Bucket
		if !checking_origin && !p.writable {
			if origin := object_mirror_origin(info, name); origin != "" {
				p.bucket.origin_length = copy(p.bucket.origin[:], origin)
				// A prefixed stream name alone doesn't establish the source's
				// metadata identity. Require an ordinary Object Store at the origin.
				if start_err := send_object_bucket_request(c, p, origin, "INFO", nil); start_err == .None { return }
				else { result = start_err }
			}
		}
	} else if checking_origin && result == Object_Store_Error(Object_Error.Bucket_Not_Found) {
		result = Object_Error.Bad_Bucket
	}
	p.handler(c, {}, result, p.data)
	free(p, runtime.heap_allocator())
}

// Put owns a copy of value for the duration of the operation. It waits for
// every chunk's PubAck before publishing metadata. Put's mtime is empty: use
// object_info or object_get for the broker's timestamp. An error after sending
// metadata can mean the commit is unknown; check object_info before retrying.
// Committed predecessor chunks are retained: Go metadata renames can leave
// another name pointing to the same NUID, and CAS only protects this name.
// Only chunks from this operation that never committed are cleaned up.
object_put :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, value: []byte, handler: Object_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, chunk_size := OBJECT_DEFAULT_CHUNK, meta := Object_Meta{}) -> nats.Error {
	if chunk_size <= 0 || chunk_size > OBJECT_MAX_CHUNK { return .Invalid_Argument }
	if !valid_object_meta(meta) || meta.name != "" && meta.name != name { return .Invalid_Argument }
	if len(value) > OBJECT_MAX_SIZE || (len(value) + chunk_size - 1) / chunk_size > OBJECT_MAX_CHUNKS { return .Payload_Too_Large }
	return start_object(c, bucket, name, {mode = .Put, handler = handler, data = data, chunk_size = chunk_size, meta_update = {meta = meta}}, timeout, value)
}

// Get returns no bytes or metadata on failure. Success requires every chunk,
// in stream order, to match the advertised count, size and SHA-256 digest.
// A concurrent replacement or deletion may purge the chunks being read.
// Non-empty Get requires byte-limited pulls (NATS Server 2.11.9 or newer).
object_get :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, handler: Object_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> nats.Error {
	return start_object(c, bucket, name, {mode = .Get, handler = handler, data = data, show_deleted = show_deleted}, timeout)
}

// Info reads and validates the metadata, not the underlying chunks.
object_info :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, handler: Object_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, show_deleted := false) -> nats.Error {
	return start_object(c, bucket, name, {mode = .Info, handler = handler, data = data, show_deleted = show_deleted}, timeout)
}

// Delete commits a Go-compatible tombstone. It does not reclaim committed
// chunks, which other names may still reference. Replacements and deletions
// can eventually fill MaxBytes; deleting the bucket reclaims all its storage.
// An absent object returns Object_Error.Not_Found.
object_delete :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, handler: Object_Delete_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	return start_object(c, bucket, name, {mode = .Delete, delete_handler = handler, data = data}, timeout)
}

@(private) Object_Mode :: enum { Put, Get, Info, Delete, Update_Meta, Link }
@(private) Object_Operation :: struct {
	c: ^nats.Connection,
	mode: Object_Mode,
	handler: Object_Handler,
	delete_handler: Object_Delete_Handler,
	meta_update: Object_Meta_Update,
	data: rawptr,
	deadline: time.Tick,
	show_deleted: bool,
	name, stream, meta_subject, chunk_subject, consumer: string,
	bucket, metadata_bucket: string, // Subject namespace and expected JSON bucket, respectively.
	route: Route,
	chunk_size, offset: int,
	count: u32,
	revision, last_chunk_revision: u64,
	info: Object_Info,
	delete_maps: Object_Delete_Maps,
	value: []byte,
	arena: mem.Dynamic_Arena,
	bad_chunk, changed_count: bool,
	// A positively acknowledged metadata publish or an ambiguous outcome must
	// never trigger cleanup of the new chunks.
	meta_sent: bool,
	chunk_sent, chunk_unconfirmed: bool,
	id: Object_Operation_ID,
	request: nats.Request_ID,
	pull: Fetch_ID,
	cancelled, in_object_io, await_side_effect: bool,
	link: Object_Link,
	link_depth: int,
	source: Object_Source,
	sink: Object_Sink,
	digest_context: sha2.Context_256,
	source_done, sink_failed: bool,
	disk: ^Object_File,
	file_session: time.Tick,
	file_waiter: nats.Connection_Waiter,
	file_timer: ^nbio.Operation,
	file_error: Object_Store_Error,
}

@(private)
start_object :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, initial: Object_Operation,
	timeout: time.Duration, value: []byte = nil, id: ^Object_Operation_ID = nil,
	file_path: string = "") -> nats.Error {
	if bucket.length <= 0 || bucket.length > len(bucket.name) || len(name) == 0 || len(name) > OBJECT_MAX_NAME ||
	   !utf8.valid_string(name) || timeout <= 0 || (initial.handler == nil && initial.delete_handler == nil && initial.meta_update.handler == nil) { return .Invalid_Argument }
	if c == nil || c.state != .Ready { return .Invalid_State }
	if bucket.origin_length != 0 && initial.mode != .Get && initial.mode != .Info { return .Invalid_Argument }
	if id != nil && object_serial == max(Object_Operation_ID) { return .Backpressure }
	b := bucket
	bucket_name := string(b.name[:b.length])
	if !valid_object_bucket(bucket_name) { return .Invalid_Argument }
	heap := runtime.heap_allocator()
	p := new_clone(initial, heap)
	p.c = c
	p.route = b.route
	p.deadline = time.tick_add(time.tick_now(), timeout)
	mem.dynamic_arena_init(&p.arena, heap, heap, block_size = 4096)
	a := mem.dynamic_arena_allocator(&p.arena)
	p.name = strings.clone(name, a)
	p.bucket = strings.clone(bucket_name, a)
	p.metadata_bucket = p.bucket
	if b.origin_length != 0 { p.metadata_bucket = strings.clone(object_metadata_bucket(&b), a) }
	p.stream = fmt.aprintf("OBJ_%s", bucket_name, allocator = a)
	p.meta_subject = object_meta_subject(bucket_name, name, a)
	if p.mode == .Put { p.value = slice.clone(value, a) }
	if file_path != "" {
		path, ok := resolve_object_file_path(file_path)
		if !ok { free_object(p); return .Invalid_Argument }
		p.disk = new_clone(Object_File{path = path, deadline = p.deadline, refs = 1}, heap)
		p.file_session, _ = nats.delivery_session(c)
	}
	if p.mode == .Update_Meta || p.mode == .Put { prepare_object_meta_update(p, a) }
	if p.mode == .Link {
		p.link.bucket = strings.clone(p.link.bucket, a)
		p.link.name = strings.clone(p.link.name, a)
	}
	if id != nil { object_serial += 1; p.id = object_serial }
	err := request_object_meta(p, on_object_meta)
	if err != .None { free_object(p); return err }
	if id != nil {
		id^ = p.id
		if object_operations == nil { object_operations = make(map[Object_Operation_ID]^Object_Operation, allocator = heap) }
		object_operations[p.id] = p
	}
	return err
}

@(private)
object_meta_subject :: proc(bucket, name: string, allocator: mem.Allocator) -> string {
	buf: [((OBJECT_MAX_NAME + 2) / 3) * 4]byte
	encoded, _ := base64.encode_into_buf(buf[:], transmute([]byte)name, base64.ENC_URL_TABLE)
	return fmt.aprintf("$O.%s.M.%s", bucket, string(encoded), allocator = allocator)
}

@(private)
request_object_meta :: proc(p: ^Object_Operation, handler: proc(^nats.Connection, Stored_KV_Response, Error, rawptr), subject := "") -> nats.Error {
	payload, json_err := json.marshal(struct { last_by_subj: string }{p.meta_subject if subject == "" else subject})
	defer delete(payload)
	if json_err != nil { return .Invalid_Argument }
	err: nats.Error
	p.request, err = rpc_until(Stored_KV_Response, p.c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.MSG.GET.%s", p.stream),
		payload, handler, p, p.deadline)
	return err
}

@(private)
on_object_meta :: proc(_: ^nats.Connection, reply: Stored_KV_Response, err: Error, data: rawptr) {
	p := (^Object_Operation)(data)
	p.request = 0
	if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
	if err != nil {
		mapped := object_error(err)
		if p.mode == .Put && mapped == Object_Store_Error(Object_Error.Not_Found) { start_object_put(p) }
		else if p.mode == .Link && mapped == Object_Store_Error(Object_Error.Not_Found) { start_object_link(p) }
		else { finish_object(p, mapped) }
		return
	}
	delete_maps := &p.delete_maps if p.mode == .Delete else nil
	if parse_err := parse_object_meta(p, reply, &p.info, delete_maps = delete_maps); parse_err != nil { finish_object(p, parse_err); return }
	p.revision = reply.message.seq
	if p.info.deleted && p.mode != .Put && p.mode != .Delete && p.mode != .Link && !p.show_deleted { finish_object(p, Object_Error.Not_Found); return }
	switch p.mode {
	case .Info: finish_object(p, nil)
	case .Put: start_object_put(p)
	case .Get: start_object_get(p)
	case .Update_Meta: start_object_meta_update(p)
	case .Link:
		if opts, ok := p.info.options.?; !ok || opts.link == nil { finish_object(p, Object_Error.Name_Exists); return }
		start_object_link(p)
	case .Delete:
		p.info.deleted = true
		p.info.size, p.info.chunks, p.info.digest = 0, 0, ""
		start_object_commit(p)
	}
}

@(private)
parse_object_meta :: proc(p: ^Object_Operation, reply: Stored_KV_Response, info: ^Object_Info, subject := "", name := "",
	delete_maps: ^Object_Delete_Maps = nil) -> Object_Store_Error {
	m := reply.message
	if m.subject != (p.meta_subject if subject == "" else subject) || m.time == "" { return Client_Error.Invalid_Response }
	if len(m.data) > ((OBJECT_MAX_META + 2) / 3) * 4 { return nats.Error.Payload_Too_Large }
	payload, decode_err := base64.decode(m.data)
	defer delete(payload)
	if len(payload) > OBJECT_MAX_META { return nats.Error.Payload_Too_Large }
	if decode_err != nil { return Object_Error.Bad_Object }
	a := mem.dynamic_arena_allocator(&p.arena)
	if delete_maps != nil {
		maps, valid := parse_object_delete_maps(string(payload), a)
		if !valid { return Object_Error.Bad_Object }
		delete_maps^ = maps
	}
	if json.unmarshal(payload, info, .JSON, a) != nil || info.name != (p.name if name == "" else name) || !valid_object_info(info^, p.metadata_bucket, a) {
		return Object_Error.Bad_Object
	}
	info.mtime = strings.clone(m.time, a)
	return nil
}

@(private)
valid_object_info :: proc(i: Object_Info, bucket: string, allocator: mem.Allocator) -> bool {
	// Treat NUID as one literal token; in particular never allow a purge filter.
	if i.bucket != bucket || !valid_object_bucket(i.nuid) { return false }
	if opts, ok := i.options.?; ok {
		if link, is_link := opts.link.?; is_link {
			if !valid_object_bucket(link.bucket) || len(link.name) > OBJECT_MAX_NAME || !utf8.valid_string(link.name) ||
			   i.size != 0 || i.chunks != 0 || i.digest != "" { return false }
		}
	}
	if i.deleted { return i.size == 0 && i.chunks == 0 && i.digest == "" }
	if i.size == 0 { return i.chunks == 0 && (i.digest == "" || i.digest == object_digest(nil, allocator)) }
	if i.chunks == 0 || u64(i.chunks) > i.size || len(i.digest) != len(OBJECT_DIGEST_PREFIX) + 44 ||
	   !strings.has_prefix(i.digest, OBJECT_DIGEST_PREFIX) || !strings.has_suffix(i.digest, "=") { return false }
	buf: [32]byte
	decoded, err := base64.decode_into_buf(buf[:], i.digest[len(OBJECT_DIGEST_PREFIX):], base64.DEC_URL_TABLE)
	return err == nil && len(decoded) == len(buf)
}

@(private)
object_digest :: proc(value: []byte, allocator: mem.Allocator) -> string {
	ctx: sha2.Context_256
	digest: [32]byte
	sha2.init_256(&ctx)
	sha2.update(&ctx, value)
	sha2.final(&ctx, digest[:])
	buf: [len(OBJECT_DIGEST_PREFIX) + 44]byte
	copy(buf[:], OBJECT_DIGEST_PREFIX)
	base64.encode_into_buf(buf[len(OBJECT_DIGEST_PREFIX):], digest[:], base64.ENC_URL_TABLE)
	return strings.clone(string(buf[:]), allocator)
}

@(private)
start_object_put :: proc(p: ^Object_Operation) {
	a := mem.dynamic_arena_allocator(&p.arena)
	random: [16]byte
	crypto.rand_bytes(random[:])
	nuid := string(hex.encode(random[:], allocator = a))
	p.info = {name = p.name, bucket = p.bucket, nuid = nuid, size = u64(len(p.value)),
		chunks = u32((len(p.value) + p.chunk_size - 1) / p.chunk_size), digest = object_digest(p.value, a),
		options = Object_Options{max_chunk_size = u32(p.chunk_size)}}
	m := p.meta_update.meta
	p.info.description, p.info.headers, p.info.metadata = m.description, m.headers, m.metadata
	if p.source != nil || p.disk != nil {
		if p.disk != nil { p.value = allocate_object_file_buffer(p.disk, p.chunk_size) }
		else { p.value = make([]byte, p.chunk_size, a) }
		p.info.size, p.info.chunks, p.info.digest = 0, 0, ""
		sha2.init_256(&p.digest_context)
	}
	p.chunk_subject = fmt.aprintf("$O.%s.C.%s", p.bucket, nuid, allocator = a)
	put_object_chunk(p)
}

@(private)
put_object_chunk :: proc(p: ^Object_Operation) {
	if p.source != nil || p.disk != nil { put_object_source_chunk(p); return }
	if p.offset == len(p.value) { start_object_commit(p); return }
	end := min(p.offset + p.chunk_size, len(p.value))
	_, err := publish_until(p.c, p.chunk_subject, p.value[p.offset:end], proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
		p := (^Object_Operation)(data)
		if err != nil { finish_object(p, object_error(err)); return }
		if ack.duplicate || ack.sequence <= p.last_chunk_revision { finish_object(p, Client_Error.Invalid_Response); return }
		p.last_chunk_revision = ack.sequence
		p.offset = min(p.offset + p.chunk_size, len(p.value))
		put_object_chunk(p)
	}, p, p.deadline, nil, "", p.stream)
	if err != .None { finish_object(p, err); return }
	p.chunk_sent = true
}

@(private)
start_object_commit :: proc(p: ^Object_Operation) {
	p.info.mtime = OBJECT_ZERO_TIME
	delete_maps := &p.delete_maps if p.mode == .Delete else nil
	payload, json_err := marshal_object_info(p.info, delete_maps)
	defer delete(payload)
	if json_err != nil { finish_object(p, Object_Error.Bad_Object); return }
	if len(payload) > OBJECT_MAX_META { finish_object(p, nats.Error.Payload_Too_Large); return }
	seq_buf: [20]byte
	seq := fmt.bprintf(seq_buf[:], "%d", p.revision)
	err: nats.Error
	{
		// The request can outlive the user's completion context on cancellation.
		context.allocator = runtime.heap_allocator()
		_, err = publish_until(p.c, p.meta_subject, payload, on_object_commit, p, p.deadline,
			{{"Nats-Rollup", "sub"}, {"Nats-Expected-Last-Subject-Sequence", seq}}, "", p.stream)
	}
	if err != .None { finish_object(p, err); return }
	p.meta_sent = true
	p.await_side_effect = true
	if p.cancelled { notify_object(p, nats.Error.Cancelled) }
}

// These replies prove the publish was not stored. In particular 10077 wraps
// storage failures, so match the definite capacity rejection only.
@(private)
object_publish_rejected :: proc(err: Error) -> bool {
	api, ok := err.(API_Error)
	return ok && (api.err_code == 10071 || api.err_code == 10164 || api.err_code == 10054 ||
		api.err_code == 10077 && api.description == "maximum bytes exceeded")
}

@(private)
on_object_commit :: proc(_: ^nats.Connection, ack: Pub_Ack, err: Error, data: rawptr) {
	p := (^Object_Operation)(data)
	p.await_side_effect = false
	if err != nil {
		if object_publish_rejected(err) { p.meta_sent = false }
		finish_object(p, object_error(err))
		return
	}
	if ack.duplicate || ack.sequence <= max(p.revision, p.last_chunk_revision) { finish_object(p, Client_Error.Invalid_Response); return }
	p.revision = ack.sequence
	p.info.mtime = ""
	finish_object(p, nil)
}

@(private)
start_object_get :: proc(p: ^Object_Operation) {
	if opts, found := p.info.options.?; found {
		if link, is_link := opts.link.?; is_link { resolve_object_link(p, link); return }
	}
	if p.info.size == 0 { finish_object(p, nil); return }
	if p.info.size > u64(max(int)) { finish_object(p, nats.Error.Payload_Too_Large); return }
	if p.sink == nil && p.disk == nil && (p.info.size > OBJECT_MAX_SIZE || p.info.chunks > OBJECT_MAX_CHUNKS) { finish_object(p, nats.Error.Payload_Too_Large); return }
	sha2.init_256(&p.digest_context)
	a := mem.dynamic_arena_allocator(&p.arena)
	p.chunk_subject = fmt.aprintf("$O.%s.C.%s", p.bucket, p.info.nuid, allocator = a)
	random: [16]byte
	crypto.rand_bytes(random[:])
	p.consumer = string(hex.encode(random[:], allocator = a))
	config := KV_Scan_Config{name = p.consumer, filter_subject = p.chunk_subject, deliver_policy = "all", ack_policy = "none",
		inactive_threshold = i64(30 * time.Second), max_batch = 1}
	context.allocator = runtime.heap_allocator()
	payload, json_err := json.marshal(struct { stream_name, action: string, config: KV_Scan_Config }{p.stream, "create", config})
	defer delete(payload)
	if json_err != nil { finish_object(p, Object_Error.Bad_Object); return }
	subject := api_subject(&Routed_Subject_Buffer{}, p.route, "CONSUMER.CREATE.%s.%s", p.stream, p.consumer)
	// Cancel may notify the user before CREATE settles, so consult the
	// operation's live trace state rather than retaining its user data here.
	if subject.trace.response_received != nil {
		subject.trace.data = p
		if subject.trace.request_sent != nil {
			subject.trace.request_sent = proc(subject: string, payload: []byte, data: rawptr) {
				trace := (^Object_Operation)(data).route.trace
				if trace.request_sent != nil { trace.request_sent(subject, payload, trace.data) }
			}
		}
		subject.trace.response_received = proc(subject: string, payload: []byte, headers: string, data: rawptr) {
			trace := (^Object_Operation)(data).route.trace
			if trace.response_received != nil { trace.response_received(subject, payload, headers, trace.data) }
		}
	}
	_, err := rpc_until(KV_Scan_Info, p.c, subject, payload, proc(_: ^nats.Connection, info: KV_Scan_Info, err: Error, data: rawptr) {
		p := (^Object_Operation)(data)
		p.await_side_effect = false
		if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
		if err != nil { finish_object(p, object_error(err)); return }
		cfg := info.config
		if info.stream_name != p.stream || info.name != p.consumer || cfg.name != p.consumer || cfg.durable_name != "" ||
		   cfg.deliver_subject != "" || cfg.deliver_policy != "all" || cfg.ack_policy != "none" || cfg.headers_only ||
		   cfg.filter_subject != p.chunk_subject || len(cfg.filter_subjects) != 0 || cfg.inactive_threshold <= 0 ||
		   info.delivered.consumer_seq != Maybe(u64)(0) { finish_object(p, Client_Error.Invalid_Response); return }
		pending, has_pending := info.num_pending.?
		if !has_pending { finish_object(p, Client_Error.Invalid_Response); return }
		if pending != u64(p.info.chunks) { recheck_object_revision(p); return }
		if p.disk != nil { p.value = allocate_object_file_buffer(p.disk, OBJECT_MAX_CHUNK) }
		else if p.sink == nil { p.value = make([]byte, int(p.info.size), mem.dynamic_arena_allocator(&p.arena)) }
		get_object_chunk(p)
	}, p, p.deadline)
	if err != .None { finish_object(p, err); return }
	p.await_side_effect = true
	if p.cancelled { notify_object(p, nats.Error.Cancelled) }
}

@(private)
get_object_chunk :: proc(p: ^Object_Operation) {
	// Pull one message and cap its wire byte count. The allowance covers the
	// subject and JetStream ACK subject while remaining below the core frame limit.
	err: nats.Error
	p.pull, err = fetch_until(p.c, p.stream, p.consumer, 1, p.deadline, on_object_chunk, on_object_chunk_done,
		p, no_wait = true, max_bytes = OBJECT_MAX_CHUNK + 1024, route = p.route)
	if err != .None { finish_object(p, err); return }
	if p.cancelled { _ = cancel_fetch(p.c, p.pull) }
}

@(private)
on_object_chunk :: proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
	p := (^Object_Operation)(data)
	if p.cancelled { return }
	m, ok := pull_metadata(msg.reply)
	chunk_limit := OBJECT_MAX_CHUNK
	if opts, found := p.info.options.?; found && opts.max_chunk_size > 0 { chunk_limit = min(chunk_limit, int(opts.max_chunk_size)) }
	if !ok || msg.subject != p.chunk_subject || m.stream != p.stream || m.consumer != p.consumer ||
	   m.deliveries != 1 || m.sequence != u64(p.count) + 1 || m.revision <= p.last_chunk_revision || m.revision >= p.revision ||
	   len(msg.data) == 0 || len(msg.data) > chunk_limit ||
	   u64(len(msg.data)) > p.info.size - u64(p.offset) {
		p.bad_chunk = true
		return
	}
	if m.pending != u64(p.info.chunks - p.count - 1) { p.changed_count = true; return }
	p.last_chunk_revision = m.revision
	p.count += 1
	sha2.update(&p.digest_context, msg.data)
	if p.disk != nil {
		p.disk.buffer = p.value[:copy(p.value, msg.data)]
		p.offset += len(msg.data)
	} else if p.sink != nil {
		p.in_object_io = true
		if !p.sink(p.c, msg.data, p.data) { p.sink_failed = true }
		p.in_object_io = false
		p.offset += len(msg.data)
	} else { p.offset += copy(p.value[p.offset:], msg.data) }
}

@(private)
on_object_chunk_done :: proc(_: ^nats.Connection, result: Fetch_Result, data: rawptr) {
	p := (^Object_Operation)(data)
	p.pull = 0
	if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
	if result.error != nil { finish_object(p, object_error(result.error)); return }
	if p.bad_chunk { finish_object(p, Object_Error.Bad_Object); return }
	if p.sink_failed { finish_object(p, Object_Error.Sink_Error); return }
	if p.changed_count || result.end != .Filled || result.received != 1 { recheck_object_revision(p); return }
	if p.disk != nil { submit_object_file(p, .Write); return }
	advance_object_get(p)
}

@(private)
advance_object_get :: proc(p: ^Object_Operation) {
	if p.count < p.info.chunks { get_object_chunk(p); return }
	if u64(p.offset) != p.info.size || p.info.digest != finish_object_digest(p) {
		finish_object(p, Object_Error.Bad_Object)
		return
	}
	finish_object(p, nil)
}

// A replacement or a delete can purge the original chunks after the first
// metadata read. Check the leader against the original revision before
// blaming the stored object, using the same deadline and no partial result.
@(private)
recheck_object_revision :: proc(p: ^Object_Operation) {
	err := request_object_meta(p, proc(_: ^nats.Connection, reply: Stored_KV_Response, err: Error, data: rawptr) {
		p := (^Object_Operation)(data)
		p.request = 0
		if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
		if err != nil { finish_object(p, object_error(err)); return }
		latest: Object_Info
		if parse_err := parse_object_meta(p, reply, &latest); parse_err != nil { finish_object(p, parse_err); return }
		if latest.deleted { finish_object(p, Object_Error.Not_Found); return }
		finish_object(p, Object_Error.Conflict if reply.message.seq != p.revision else Object_Error.Bad_Object)
	})
	if err != .None { finish_object(p, err) }
}

@(private)
finish_object :: proc(p: ^Object_Operation, failure: Object_Store_Error) {
	if p.disk == nil || p.cancelled { unregister_object(p) }
	cleanup_object(p, failure != nil || p.cancelled)
	err := Object_Store_Error(nats.Error.Cancelled) if p.cancelled else failure
	if p.disk != nil {
		if p.cancelled { detach_object_file(p) }
		else if object_file_session_live(p) && (p.disk.started || err == nil && p.mode == .Get) {
			// Keep the handle live while close and any verified rename are pending.
			p.file_error = clone_object_file_error(p, err)
			p.disk.commit_output = p.mode == .Get && err == nil
			submit_object_file(p, .Finish)
			return
		}
	}
	complete_object(p, err)
}

@(private)
cleanup_object :: proc(p: ^Object_Operation, failed: bool) {
	if p.c.state != .Ready { return }
	context.allocator = runtime.heap_allocator()
	route := route_without_response_trace(p.route)
	if p.consumer != "" {
		_, _ = consumer_delete(p.c, p.stream, p.consumer, proc(_: ^nats.Connection, _: Delete_Result, _: Error, _: rawptr) {}, timeout = time.Second, route = route)
	}
	if p.mode == .Put && failed && p.chunk_sent && !p.meta_sent && !p.chunk_unconfirmed {
		_, _ = stream_purge(p.c, p.stream, proc(_: ^nats.Connection, _: Purge_Result, _: Error, _: rawptr) {},
			timeout = time.Second, filter = p.chunk_subject, route = route)
	}
}

@(private)
complete_object :: proc(p: ^Object_Operation, err: Object_Store_Error) {
	defer free_object(p)
	notify_object(p, err)
}

@(private)
unregister_object :: proc(p: ^Object_Operation) {
	if p.id == 0 { return }
	runtime.delete_key(&object_operations, p.id)
	p.id = 0
	if len(object_operations) == 0 { delete(object_operations); object_operations = nil }
}

@(private)
notify_object :: proc(p: ^Object_Operation, err: Object_Store_Error) {
	unregister_object(p)
	p.route.trace = {} // A cancelled operation can still owe broker cleanup.
	if p.mode == .Update_Meta { p.meta_update.handler(p.c, p.meta_update.result, err, p.data) }
	else if p.mode == .Delete { p.delete_handler(p.c, err, p.data) }
	else if p.handler != nil {
		handler, data := p.handler, p.data
		p.handler, p.data = nil, nil
		if err != nil { handler(p.c, {}, err, data) }
		else { handler(p.c, {p.info, p.value if p.mode == .Get && p.disk == nil else nil, p.revision}, nil, data) }
	}
}

@(private)
free_object :: proc(p: ^Object_Operation) {
	if p.disk != nil { release_object_file(p.disk) }
	mem.dynamic_arena_destroy(&p.arena)
	free(p, runtime.heap_allocator())
}

@(private)
object_error :: proc(err: Error) -> Object_Store_Error {
	switch val in err {
	case API_Error:
		switch val.err_code {
		case 10037: return Object_Error.Not_Found
		case 10058: return Object_Error.Bucket_Exists
		case 10059: return Object_Error.Bucket_Not_Found
		case 10071, 10164: return Object_Error.Conflict
		}
		return val
	case nats.Error: return val
	case Status: return val
	case Client_Error: return val
	case KV_Error: return Client_Error.Invalid_Response
	case: return nil
	}
	return nil
}
