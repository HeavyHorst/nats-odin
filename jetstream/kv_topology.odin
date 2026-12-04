package jetstream

import "../nats"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:time"

// Origins must be ordinary buckets in the same JetStream account (no mirrors
// or sources). A zero start sequence begins at the first retained message.
// A filter is relative to the origin bucket.
KV_Origin :: struct {
	bucket: string,
	start_revision: u64,
	filter: string,
}

Stream_Subject_Transform :: struct { src, dest: string }
Stream_Origin :: struct {
	name: string,
	opt_start_seq: u64 `json:",omitempty"`,
	opt_start_time: string `json:",omitempty"`, // RFC3339, mutually exclusive with an explicit start sequence.
	filter_subject: string `json:",omitempty"`,
	subject_transforms: []Stream_Subject_Transform `json:",omitempty"`,
	external: Maybe(struct { api, deliver: string }) `json:",omitempty"`,
	consumer: Maybe(struct { name, deliver_subject: string }) `json:",omitempty"`,
}

@(private)
valid_kv_origins :: proc(config: Bucket_Config) -> bool {
	if mirror, exists := config.mirror.?; exists {
		return len(config.sources) == 0 && mirror.bucket != config.name && valid_kv_name(mirror.bucket, true) && mirror.filter == ""
	}
	for source in config.sources {
		if source.bucket == config.name || !valid_kv_name(source.bucket, true) ||
		   (source.filter != "" && !valid_kv_source_filter(source.filter)) { return false }
	}
	return true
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
	return name, len(name) != len(source.name) && valid_kv_name(name, true) && source.external == nil && source.consumer == nil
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

// Accept only a namespace rewrite that keeps the entire matched key suffix.
// Equivalent broker transform functions are not part of this KV contract.
@(private)
valid_kv_source_transform :: proc(source: Stream_Origin, origin, bucket: string) -> bool {
	if source.filter_subject != "" || len(source.subject_transforms) != 1 { return false }
	transform := source.subject_transforms[0]
	buf: [KV_MAX_BUCKET + 5]byte
	prefix := fmt.bprintf(buf[:], "$KV.%s.", origin)
	if !strings.has_prefix(transform.src, prefix) { return false }
	filter := transform.src[len(prefix):]
	if !valid_kv_source_filter(filter) { return false }
	dest := kv_source_dest(bucket, filter, context.allocator)
	defer delete(dest)
	return transform.dest == dest
}

@(private)
kv_topology_config :: proc(config: Bucket_Config) -> (mirror: Maybe(Stream_Origin), sources: []Stream_Origin) {
	if origin, exists := config.mirror.?; exists {
		mirror = Stream_Origin{name = fmt.tprintf("KV_%s", origin.bucket), opt_start_seq = origin.start_revision}
	}
	if len(config.sources) == 0 { return }
	sources = make([]Stream_Origin, len(config.sources), context.temp_allocator)
	for origin, i in config.sources {
		filter := origin.filter if origin.filter != "" else ">"
		transform := make([]Stream_Subject_Transform, 1, context.temp_allocator)
		transform[0] = {fmt.tprintf("$KV.%s.%s", origin.bucket, filter), kv_source_dest(config.name, filter, context.temp_allocator)}
		sources[i] = {name = fmt.tprintf("KV_%s", origin.bucket), opt_start_seq = origin.start_revision,
			subject_transforms = transform}
	}
	return
}

@(private) KV_Origin_Check :: struct {
	names: []string,
	next: int,
	deadline: time.Tick,
	route: Route,
	done: proc(^nats.Connection, Error, rawptr),
	data: rawptr,
	allocator: mem.Allocator,
}

// The caller has validated the origin names and has at least one to check.
// Neither a KV stream name nor an origin filter proves which subjects the
// origin stores. Query each direct origin and accept only ordinary KV streams.
@(private)
check_kv_origins :: proc(c: ^nats.Connection, mirror: Maybe(Stream_Origin), sources: []Stream_Origin,
	deadline: time.Tick, done: proc(^nats.Connection, Error, rawptr), data: rawptr, route: Route) -> nats.Error {
	p := new_clone(KV_Origin_Check{deadline = deadline, done = done, data = data, allocator = context.allocator, route = route})
	if origin, exists := mirror.?; exists {
		p.names = make([]string, 1)
		p.names[0] = strings.clone(origin.name)
	} else {
		p.names = make([]string, len(sources))
		for source, i in sources { p.names[i] = strings.clone(source.name) }
	}
	err := request_kv_origin(c, p)
	if err != .None { free_kv_origin_check(p) }
	return err
}

@(private)
request_kv_origin :: proc(c: ^nats.Connection, p: ^KV_Origin_Check) -> nats.Error {
	_, err := rpc_until(Stream_Info, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.INFO.%s", p.names[p.next]), nil,
		on_kv_origin, p, p.deadline)
	return err
}

@(private)
on_kv_origin :: proc(c: ^nats.Connection, info: Stream_Info, err: Error, data: rawptr) {
	p := (^KV_Origin_Check)(data)
	result := err
	if err == nil {
		name: [KV_MAX_BUCKET]byte
		name_len := copy(name[:], p.names[p.next][3:])
		if info.config.mirror != nil || len(info.config.sources) != 0 {
			result = KV_Error.Bad_Bucket
		} else if _, valid := bucket_from_info(info, name, name_len); !valid { result = KV_Error.Bad_Bucket }
	} else if kv_error(err) == Error(KV_Error.Bucket_Not_Found) {
		result = KV_Error.Bad_Bucket // The destination has an unavailable origin, not a missing destination.
	}
	p.next += 1
	if result == nil && p.next < len(p.names) {
		if start_err := request_kv_origin(c, p); start_err == .None { return }
		else { result = start_err }
	}
	done, done_data := p.done, p.data
	free_kv_origin_check(p)
	done(c, result, done_data)
}

@(private)
free_kv_origin_check :: proc(p: ^KV_Origin_Check) {
	for name in p.names { delete(name, p.allocator) }
	delete(p.names, p.allocator)
	free(p, p.allocator)
}
