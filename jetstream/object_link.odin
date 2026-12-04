package jetstream

import "../nats"
import "core:crypto"
import "core:encoding/hex"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:unicode/utf8"

OBJECT_MAX_LINK_DEPTH :: 16

// Like Go AddLink, target is a metadata snapshot, not a pinned revision.
// Get follows its bucket-relative name and therefore sees later replacements.
// Links do not encode a route; targets are resolved on the linking bucket's route.
object_add_link :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, target: Object_Info,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if target.deleted || len(target.name) == 0 || len(target.name) > OBJECT_MAX_NAME ||
	   !utf8.valid_string(target.name) || !valid_object_bucket(target.bucket) { return .Invalid_Argument }
	if opts, ok := target.options.?; ok && opts.link != nil { return .Invalid_Argument }
	return start_object(c, bucket, name, {mode = .Link, handler = handler, data = data,
		link = {bucket = target.bucket, name = target.name}}, timeout)
}

// Creates metadata only. Get on a bucket link returns Bucket_Link; open the
// referenced bucket explicitly on the linking bucket's route to access its objects.
object_add_bucket_link :: proc(c: ^nats.Connection, bucket: Object_Bucket, name: string, target: Object_Bucket,
	handler: Object_Handler, data: rawptr = nil, timeout := DEFAULT_TIMEOUT) -> nats.Error {
	if target.length <= 0 || target.length > len(target.name) { return .Invalid_Argument }
	target := target
	bucket_name := string(target.name[:target.length])
	if !valid_object_bucket(bucket_name) { return .Invalid_Argument }
	return start_object(c, bucket, name, {mode = .Link, handler = handler, data = data,
		link = {bucket = bucket_name}}, timeout)
}

@(private)
start_object_link :: proc(p: ^Object_Operation) {
	random: [16]byte
	crypto.rand_bytes(random[:])
	p.info = {name = p.name, bucket = p.bucket,
		nuid = string(hex.encode(random[:], allocator = mem.dynamic_arena_allocator(&p.arena))),
		options = Object_Options{link = p.link}}
	start_object_commit(p)
}

@(private)
resolve_object_link :: proc(p: ^Object_Operation, link: Object_Link) {
	if link.name == "" { finish_object(p, Object_Error.Bucket_Link); return }
	if p.link_depth == OBJECT_MAX_LINK_DEPTH { finish_object(p, Object_Error.Link_Limit); return }
	p.link_depth += 1
	a := mem.dynamic_arena_allocator(&p.arena)
	cross_bucket := p.bucket != link.bucket
	p.bucket, p.name = strings.clone(link.bucket, a), strings.clone(link.name, a)
	p.stream = fmt.aprintf("OBJ_%s", p.bucket, allocator = a)
	p.meta_subject = object_meta_subject(p.bucket, p.name, a)
	p.info = {}
	p.revision = 0
	// As in Go, show_deleted selects the initial alias, not deleted targets.
	p.show_deleted = false
	if cross_bucket {
		err := object_bucket_request_until(p.c, p.bucket, "INFO", nil,
			proc(_: ^nats.Connection, bucket: Object_Bucket, err: Object_Store_Error, data: rawptr) {
				p := (^Object_Operation)(data)
				p.request = 0
				if p.cancelled { finish_object(p, nats.Error.Cancelled); return }
				if err != nil { finish_object(p, err); return }
				b := bucket
				p.metadata_bucket = strings.clone(object_metadata_bucket(&b), mem.dynamic_arena_allocator(&p.arena))
				if start_err := request_object_meta(p, on_object_meta); start_err != .None { finish_object(p, start_err) }
			}, p, p.deadline, p.route, &p.request)
		if err != .None { finish_object(p, err) }
	} else if err := request_object_meta(p, on_object_meta); err != .None { finish_object(p, err) }
}
