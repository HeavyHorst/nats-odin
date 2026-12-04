package jetstream

import "../nats"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:time"

// A zero start revision begins at the first retained message unless start_time
// is set. Filters are relative to the keys actually stored by the origin.
KV_Origin :: struct {
	bucket: string,
	start_revision: u64,
	filter: string,
	start_time: string, // RFC3339; mutually exclusive with start_revision.
	external: Maybe(Stream_External), // Requires a client-visible API prefix; use the default destination route.
	domain: string, // Shorthand for external.api = "$JS.<domain>.API"; mutually exclusive with external.
	rewrite_subjects: bool, // Mirrors only: store matched keys under the destination bucket's prefix.
}

Stream_Subject_Transform :: struct { src, dest: string }
Stream_External :: struct { api, deliver: string }
Stream_Origin :: struct {
	name: string,
	opt_start_seq: u64 `json:",omitempty"`,
	opt_start_time: string `json:",omitempty"`, // RFC3339, mutually exclusive with an explicit start sequence.
	filter_subject: string `json:",omitempty"`,
	subject_transforms: []Stream_Subject_Transform `json:",omitempty"`,
	external: Maybe(Stream_External) `json:",omitempty"`,
	consumer: Maybe(struct { name, deliver_subject: string }) `json:",omitempty"`,
}

@(private)
valid_kv_origins :: proc(config: Bucket_Config) -> bool {
	if config.clear_sources && (config.mirror != nil || len(config.sources) != 0) { return false }
	if mirror, exists := config.mirror.?; exists {
		return len(config.sources) == 0 && valid_kv_origin(mirror, config.name)
	}
	for source in config.sources {
		if source.rewrite_subjects || !valid_kv_origin(source, config.name) { return false }
	}
	return true
}

@(private)
valid_kv_origin :: proc(origin: KV_Origin, target: string) -> bool {
	if !valid_kv_name(origin.bucket, true) || (origin.filter != "" && !valid_kv_source_filter(origin.filter)) ||
	   (origin.start_time != "" && (origin.start_revision != 0 || !valid_rfc3339_nano(origin.start_time))) { return false }
	if origin.domain != "" {
		_, err := route_domain(origin.domain)
		return err == .None && origin.external == nil
	}
	if ext, ok := origin.external.?; ok {
		return valid_kv_external(ext)
	}
	return origin.bucket != target
}

@(private)
valid_kv_external :: proc(ext: Stream_External) -> bool {
	// The broker substitutes this prefix when creating the replication consumer.
	// An empty prefix is not equivalent to omitting external from the wire.
	route, err := route_prefix(ext.api)
	if err != .None || route.length != len(ext.api) { return false }
	return ext.deliver == "" || (valid_filter(ext.deliver) && !strings.contains_any(ext.deliver, "*>"))
}

@(private)
valid_kv_source_filter :: proc(filter: string) -> bool {
	if !valid_filter(filter) { return false }
	remaining := filter
	for token in strings.split_by_byte_iterator(&remaining, '.') {
		if token != "*" && token != ">" && !valid_kv_name(token, false) { return false }
	}
	return true
}

@(private)
kv_origin_bucket :: proc(source: Stream_Origin) -> (string, bool) {
	name := strings.trim_prefix(source.name, "KV_")
	return name, len(name) != len(source.name) && valid_kv_name(name, true) && source.consumer == nil &&
		(source.external == nil || valid_kv_external(source.external.?)) &&
		(source.opt_start_time == "" || (source.opt_start_seq == 0 && valid_rfc3339_nano(source.opt_start_time)))
}

@(private)
valid_kv_edge_name :: proc(edge: Stream_Origin, origin, target: string) -> bool {
	return origin != target || (edge.external != nil && edge.external.?.api != "")
}

@(private)
kv_source_dest :: proc(bucket, filter: string, allocator: mem.Allocator) -> string {
	dest := strings.builder_make(allocator)
	fmt.sbprintf(&dest, "$KV.%s", bucket)
	remaining := filter
	wildcards := 0
	for token in strings.split_by_byte_iterator(&remaining, '.') {
		if token == "*" {
			wildcards += 1
			fmt.sbprintf(&dest, ".$%d", wildcards)
		} else { fmt.sbprintf(&dest, ".%s", token) }
	}
	return strings.to_string(dest)
}

@(private)
kv_relative_filter :: proc(subject, bucket: string) -> (string, bool) {
	buf: [KV_MAX_BUCKET + 5]byte
	prefix := fmt.bprintf(buf[:], "$KV.%s.", bucket)
	if !strings.has_prefix(subject, prefix) { return "", false }
	filter := subject[len(prefix):]
	return filter, valid_kv_source_filter(filter)
}

// Derive the one stored namespace and require all transforms to preserve the
// matched key suffix. An arbitrary broker mapping cannot safely be inverted
// for reads or used to send a mirror CAS to the right key.
@(private)
kv_edge_namespace :: proc(edge: Stream_Origin, stored: string) -> (string, bool) {
	if len(edge.subject_transforms) == 0 {
		if edge.filter_subject == "" { return stored, true }
		_, valid := kv_relative_filter(edge.filter_subject, stored)
		return stored, valid
	}
	if edge.filter_subject != "" { return "", false }
	namespace: string
	for tr, i in edge.subject_transforms {
		filter, valid := kv_relative_filter(tr.src, stored)
		if !valid { return "", false }
		// Without a destination, the broker filters without rewriting the subject.
		output := stored
		if tr.dest != "" {
			dest := strings.trim_prefix(tr.dest, "$KV.")
			end := strings.index_byte(dest, '.')
			if len(dest) == len(tr.dest) || end < 0 || !valid_kv_name(dest[:end], true) { return "", false }
			output = dest[:end]
			want := kv_source_dest(output, filter, context.allocator)
			matches := tr.dest == want
			delete(want)
			if !matches { return "", false }
		}
		if i == 0 { namespace = output }
		else if output != namespace { return "", false }
	}
	return namespace, true
}

@(private) KV_Topology :: struct {
	mirror: Maybe(Stream_Origin) `json:",omitempty"`,
	sources: []Stream_Origin `json:",omitempty"`,
}

// These wire edges initially use the nominal origin name. The preflight
// rebases them to the actual subject namespace before sending CREATE or UPDATE.
@(private)
kv_topology_config :: proc(config: Bucket_Config, allocator: mem.Allocator) -> (topology: KV_Topology) {
	make_origin :: proc(origin: KV_Origin, dest: string, mirror: bool, a: mem.Allocator) -> (edge: Stream_Origin) {
		edge = {name = fmt.aprintf("KV_%s", origin.bucket, allocator = a), opt_start_seq = origin.start_revision,
			opt_start_time = strings.clone(origin.start_time, a)}
		if ext, set := origin.external.?; set { edge.external = Stream_External{strings.clone(ext.api, a), strings.clone(ext.deliver, a)} }
		if origin.domain != "" { edge.external = Stream_External{api = fmt.aprintf("$JS.%s.API", origin.domain, allocator = a)} }
		if !mirror || origin.rewrite_subjects {
			filter := origin.filter if origin.filter != "" else ">"
			edge.subject_transforms = make([]Stream_Subject_Transform, 1, a)
			edge.subject_transforms[0] = {fmt.aprintf("$KV.%s.%s", origin.bucket, filter, allocator = a), kv_source_dest(dest, filter, a)}
		} else if origin.filter != "" {
			edge.filter_subject = fmt.aprintf("$KV.%s.%s", origin.bucket, origin.filter, allocator = a)
		}
		return
	}
	if origin, exists := config.mirror.?; exists { topology.mirror = make_origin(origin, config.name, true, allocator) }
	if len(config.sources) != 0 {
		topology.sources = make([]Stream_Origin, len(config.sources), allocator)
		for origin, i in config.sources { topology.sources[i] = make_origin(origin, config.name, false, allocator) }
	}
	return
}

@(private) KV_Origin_Frame :: struct {
	bucket: Bucket,
	created: Maybe(string), // nil only for a root without existing stream INFO.
	edges: []Stream_Origin,
	index: int,
	mirror, remote: bool,
}

@(private) KV_Origin_Done :: #type proc(^nats.Connection, Bucket, KV_Topology, Error, rawptr)
@(private) KV_Origin_Check :: struct {
	stack: [32]^KV_Origin_Frame,
	depth: int,
	deadline: time.Tick,
	build: bool,
	done: KV_Origin_Done,
	data: rawptr,
	arena: mem.Dynamic_Arena,
	allocator: mem.Allocator,
}

// Resolve each path bottom-up, using one deadline for destination and origin
// operations. Route prefixes can alias the same broker stream.
@(private)
check_kv_origins :: proc(c: ^nats.Connection, target: Bucket, topology: KV_Topology,
	deadline: time.Tick, done: KV_Origin_Done, data: rawptr, build := false, created: Maybe(string) = nil) -> Error {
	p := new_clone(KV_Origin_Check{deadline = deadline, build = build, done = done, data = data, allocator = context.allocator})
	mem.dynamic_arena_init(&p.arena, block_size = 4096)
	// A custom destination endpoint may itself be an account import. Do
	// not resolve an origin's account-relative API from that connection.
	push_kv_origin(p, target, topology, target.route.length != 0, created)
	err := request_kv_origin(c, p)
	if err != nil { free_kv_origin_check(p) }
	return err
}

@(private)
push_kv_origin :: proc(p: ^KV_Origin_Check, bucket: Bucket, topology: KV_Topology, remote: bool, created: Maybe(string)) {
	a := mem.dynamic_arena_allocator(&p.arena)
	edges := topology.sources
	mirror, mirrored := topology.mirror.?
	if mirrored { edges = {mirror} }
	f := new_clone(KV_Origin_Frame{bucket = bucket, edges = make([]Stream_Origin, len(edges), a), mirror = mirrored, remote = remote}, a)
	if stamp, known := created.?; known { f.created = strings.clone(stamp, a) }
	for edge, i in edges {
		out := &f.edges[i]
		out^ = edge
		out.name = strings.clone(edge.name, a)
		out.opt_start_time = strings.clone(edge.opt_start_time, a)
		out.filter_subject = strings.clone(edge.filter_subject, a)
		out.subject_transforms = make([]Stream_Subject_Transform, len(edge.subject_transforms), a)
		for tr, j in edge.subject_transforms { out.subject_transforms[j] = {strings.clone(tr.src, a), strings.clone(tr.dest, a)} }
		if ext, ok := edge.external.?; ok { out.external = Stream_External{strings.clone(ext.api, a), strings.clone(ext.deliver, a)} }
	}
	p.stack[p.depth] = f
	p.depth += 1
}

@(private)
kv_edge_route :: proc(f: ^KV_Origin_Frame) -> (route: Route, remote: bool, valid: bool) {
	if ext, ok := f.edges[f.index].external.?; ok && ext.api != "" {
		// An import in another account is relative to that account. Its
		// prefix is not a route from this connection to the next account.
		if f.remote { return {}, false, false }
		r, err := route_prefix(ext.api)
		return route_with_client_trace(r, f.bucket.route.trace), true, err == .None
	}
	return f.bucket.route, f.remote, true
}

@(private)
request_kv_origin :: proc(c: ^nats.Connection, p: ^KV_Origin_Check) -> Error {
	f := p.stack[p.depth - 1]
	edge := f.edges[f.index]
	route, _, valid := kv_edge_route(f)
	if !valid || p.depth >= len(p.stack) { return KV_Error.Bad_Bucket }
	for frame in p.stack[:p.depth] {
		b := frame.bucket
		if b.name_len == len(edge.name) - 3 && string(b.name_bytes[:b.name_len]) == edge.name[3:] &&
		   b.route.length == route.length && b.route.bytes == route.bytes { return KV_Error.Bad_Bucket }
	}
	_, err := rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, route, "STREAM.INFO.%s", edge.name), nil,
		on_kv_origin, p, p.deadline)
	return err if err != .None else nil
}

// STREAM.INFO does not expose a universal stream ID. For same-named streams
// seen via different routes, require distinct broker creation timestamps.
// Equal timestamps (including collisions) or missing/noncanonical timestamps
// are ambiguous and fail closed. NATS emits creation timestamps in UTC.
@(private)
valid_kv_identity_time :: proc(stamp: string) -> bool {
	return valid_rfc3339_nano(stamp) && strings.has_suffix(stamp, "Z") && stamp != "0001-01-01T00:00:00Z" &&
		(len(stamp) == 20 || stamp[len(stamp) - 2] != '0') // Go's RFC3339Nano trims fractional trailing zeros.
}

@(private)
on_kv_origin :: proc(c: ^nats.Connection, info: Stream_Info, err: Error, data: rawptr) {
	p := (^KV_Origin_Check)(data)
	if err != nil {
		result := Error(KV_Error.Bad_Bucket) if kv_error(err) == Error(KV_Error.Bucket_Not_Found) else err
		finish_kv_origins(c, p, result)
		return
	}
	f := p.stack[p.depth - 1]
	name: [KV_MAX_BUCKET]byte
	name_len := copy(name[:], f.edges[f.index].name[3:])
	b, valid := bucket_from_info(info, name, name_len)
	if !valid { finish_kv_origins(c, p, KV_Error.Bad_Bucket); return }
	for ancestor in p.stack[:p.depth] {
		stamp, exists := ancestor.created.?
		if !exists || ancestor.bucket.name_len != name_len || ancestor.bucket.name_bytes != name { continue }
		if stamp == info.created || !valid_kv_identity_time(stamp) || !valid_kv_identity_time(info.created) {
			finish_kv_origins(c, p, KV_Error.Bad_Bucket)
			return
		}
	}
	route, remote, _ := kv_edge_route(f)
	b.route = route
	if info.config.mirror != nil || len(info.config.sources) != 0 {
		push_kv_origin(p, b, {info.config.mirror, info.config.sources}, remote, info.created)
	} else {
		// Complete this edge, then unwind any fully resolved ancestors.
		for p.depth > 0 {
			f = p.stack[p.depth - 1]
			if !resolve_kv_edge(p, f, b) { finish_kv_origins(c, p, KV_Error.Bad_Bucket); return }
			f.index += 1
			if f.index < len(f.edges) { break }
			if p.depth == 1 { finish_kv_origins(c, p, nil); return }
			b = f.bucket
			p.depth -= 1
		}
	}
	if next := request_kv_origin(c, p); next != nil { finish_kv_origins(c, p, next) }
}

@(private)
resolve_kv_edge :: proc(p: ^KV_Origin_Check, f: ^KV_Origin_Frame, b: Bucket) -> bool {
	child := b
	stored := kv_read_namespace(&child)
	edge := &f.edges[f.index]
	dest := string(f.bucket.name_bytes[:f.bucket.name_len])
	if p.build && p.depth == 1 {
		a := mem.dynamic_arena_allocator(&p.arena)
		if tr := edge.subject_transforms; len(tr) != 0 {
			filter, _ := kv_relative_filter(tr[0].src, edge.name[3:])
			if !f.mirror && stored == dest {
				edge.subject_transforms = nil
				if filter != ">" { edge.filter_subject = fmt.aprintf("$KV.%s.%s", stored, filter, allocator = a) }
			} else { tr[0].src = fmt.aprintf("$KV.%s.%s", stored, filter, allocator = a) }
		} else if edge.filter_subject != "" {
			filter, _ := kv_relative_filter(edge.filter_subject, edge.name[3:])
			edge.filter_subject = fmt.aprintf("$KV.%s.%s", stored, filter, allocator = a)
		}
	}
	ns, valid := kv_edge_namespace(edge^, stored)
	if !valid { return false }
	if !f.mirror { return ns == dest }
	f.bucket.read_len = copy(f.bucket.read_name[:], ns)
	// The writable origin is the first non-mirror, not necessarily the
	// mirror's immediate origin or its stored subject namespace.
	if b.write_len == 0 {
		f.bucket.write_name, f.bucket.write_len, f.bucket.write_route = b.name_bytes, b.name_len, b.route
	} else {
		f.bucket.write_name, f.bucket.write_len, f.bucket.write_route = b.write_name, b.write_len, b.write_route
	}
	f.bucket.allow_ttl = b.allow_ttl
	f.bucket.max_value = min(f.bucket.max_value, b.max_value)
	return true
}

@(private)
finish_kv_origins :: proc(c: ^nats.Connection, p: ^KV_Origin_Check, err: Error) {
	defer free_kv_origin_check(p)
	f := p.stack[0]
	topology: KV_Topology
	if f.mirror { topology.mirror = f.edges[0] } else { topology.sources = f.edges }
	p.done(c, f.bucket, topology, err, p.data)
}

@(private)
free_kv_origin_check :: proc(p: ^KV_Origin_Check) {
	mem.dynamic_arena_destroy(&p.arena)
	free(p, p.allocator)
}
