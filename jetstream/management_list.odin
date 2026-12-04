package jetstream

import "../nats"
import "base:runtime"
import "core:encoding/json"
import "core:mem"
import "core:strconv"
import "core:strings"
import "core:time"

Management_List_ID :: distinct u64
Management_Name_Handler :: #type proc(^nats.Connection, string, rawptr)
Management_Stream_Handler :: #type proc(^nats.Connection, Stream_Info, rawptr)
Management_Consumer_Handler :: #type proc(^nats.Connection, Consumer_Info, rawptr)
Management_List_Done :: #type proc(^nats.Connection, Error, rawptr)

// Visit stream names in broker page order, optionally filtered by subject
// intersection. The four management walkers run on the connection event-loop
// thread. Entries and error descriptions are borrowed until the callback returns.
// One deadline covers the entire walk. On successful start on_done runs exactly
// once, possibly after earlier entries; on start failure no callback runs.
// Listing is not a snapshot: concurrent changes may skip or repeat entries.
stream_list_names :: proc(c: ^nats.Connection, on_name: Management_Name_Handler, on_done: Management_List_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, filter := "", route: Route = {}) -> (Management_List_ID, nats.Error) {
	if on_name == nil || filter != "" && !valid_filter(filter) { return 0, .Invalid_Argument }
	return start_management_list(c, {kind = .Stream_Names, on_name = on_name, on_done = on_done, data = data, filter = filter, route = route}, timeout)
}

// Like stream_list_names, but visits detailed stream information. An incomplete
// detail page (missing/offline entries) fails instead of guessing the next offset.
// Detail walkers allow a 4 MiB reply for the exact pending inbox; name walkers
// keep Core's 1 MiB limit. The applicable limit includes headers and is chosen
// when Core accepts the frame header. Oversized frames close the connection;
// a frame already admitted before expiry or cancellation is read and discarded.
stream_list_all :: proc(c: ^nats.Connection, on_stream: Management_Stream_Handler, on_done: Management_List_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, filter := "", route: Route = {}) -> (Management_List_ID, nats.Error) {
	if on_stream == nil || filter != "" && !valid_filter(filter) { return 0, .Invalid_Argument }
	return start_management_list(c, {kind = .Streams, on_stream = on_stream, on_done = on_done, data = data, filter = filter, route = route}, timeout)
}

// Like stream_list_names, for consumers belonging to stream.
consumer_list_names :: proc(c: ^nats.Connection, stream: string, on_name: Management_Name_Handler, on_done: Management_List_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Management_List_ID, nats.Error) {
	if on_name == nil || !valid_name(stream) { return 0, .Invalid_Argument }
	return start_management_list(c, {kind = .Consumer_Names, stream = stream, on_name = on_name, on_done = on_done, data = data, route = route}, timeout)
}

// Like stream_list_all, for consumers belonging to stream.
consumer_list_all :: proc(c: ^nats.Connection, stream: string, on_consumer: Management_Consumer_Handler, on_done: Management_List_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (Management_List_ID, nats.Error) {
	if on_consumer == nil || !valid_name(stream) { return 0, .Invalid_Argument }
	return start_management_list(c, {kind = .Consumers, stream = stream, on_consumer = on_consumer, on_done = on_done, data = data, route = route}, timeout)
}

// Stop waiting locally on the connection's event-loop thread. Completion with
// Cancelled may run inline, but never inside the walk's entry callback. No more
// entries are delivered. Unknown, completed, cancelled or foreign IDs are invalid.
management_list_cancel :: proc(c: ^nats.Connection, id: Management_List_ID) -> nats.Error {
	p, found := management_lists[id]
	if !found || p.c != c || p.cancelled { return .Invalid_Argument }
	p.cancelled = true
	if p.request != 0 { return nats.cancel_request(c, p.request) }
	return .None // The page callback owns completion while visiting rows or sending the next page.
}

@(private) Management_List_Kind :: enum { Stream_Names, Streams, Consumer_Names, Consumers }
@(private) Management_List_State :: struct {
	c: ^nats.Connection,
	id: Management_List_ID,
	request: nats.Request_ID,
	kind: Management_List_Kind,
	stream, filter: string,
	route: Route,
	deadline: time.Tick,
	offset: int,
	cancelled: bool,
	on_name: Management_Name_Handler,
	on_stream: Management_Stream_Handler,
	on_consumer: Management_Consumer_Handler,
	on_done: Management_List_Done,
	data: rawptr,
}
@(private, thread_local) management_lists: map[Management_List_ID]^Management_List_State
@(private, thread_local) management_list_serial: Management_List_ID

@(private)
start_management_list :: proc(c: ^nats.Connection, state: Management_List_State, timeout: time.Duration) -> (Management_List_ID, nats.Error) {
	if c == nil || state.on_done == nil || timeout <= 0 { return 0, .Invalid_Argument }
	if management_list_serial == max(Management_List_ID) { return 0, .Backpressure }
	context.allocator = runtime.heap_allocator()
	p := new_clone(state)
	p.c, p.deadline = c, time.tick_add(time.tick_now(), timeout)
	p.stream, p.filter = strings.clone(state.stream), strings.clone(state.filter)
	if err := request_management_list_page(p); err != .None {
		free_management_list(p)
		return 0, err
	}
	management_list_serial += 1
	p.id = management_list_serial
	management_lists[p.id] = p
	return p.id, .None
}

@(private)
request_management_list_page :: proc(p: ^Management_List_State) -> nats.Error {
	context.allocator = runtime.heap_allocator()
	buf: Routed_Subject_Buffer
	target: RPC_Target
	switch p.kind {
	case .Stream_Names:   target = api_subject(&buf, p.route, "STREAM.NAMES")
	case .Streams:        target = api_subject(&buf, p.route, "STREAM.LIST")
	case .Consumer_Names: target = api_subject(&buf, p.route, "CONSUMER.NAMES.%s", p.stream)
	case .Consumers:      target = api_subject(&buf, p.route, "CONSUMER.LIST.%s", p.stream)
	}
	payload, marshal_err := json.marshal(struct { offset: int, subject: string `json:",omitempty"` }{p.offset, p.filter})
	if marshal_err != nil { return .Invalid_Argument }
	defer delete(payload)
	id, err := api_request_until(p.c, target, payload, p.deadline, on_management_list_page, p,
		large_reply = p.kind == .Streams || p.kind == .Consumers)
	p.request = id
	return err
}

@(private)
on_management_list_page :: proc(_: ^nats.Connection, msg: nats.Message, err: nats.Error, data: rawptr) {
	p := (^Management_List_State)(data)
	p.request = 0
	if err != .None { finish_management_list(p, err); return }
	if status, present := wire_status(msg); present { finish_management_list(p, status); return }
	arena: mem.Dynamic_Arena
	mem.dynamic_arena_init(&arena, block_size = 4096, out_band_size = 4096)
	defer mem.dynamic_arena_destroy(&arena)
	more, page_err := visit_management_list_page(p, msg.data, mem.dynamic_arena_allocator(&arena))
	if page_err == nil && more {
		start_err := request_management_list_page(p)
		// Core may report a failed send after invoking Disconnected inline.
		// Cancellation accepted there has no pending Core request to cancel.
		if start_err == .None { return }
		page_err = nats.Error.Cancelled if p.cancelled else start_err
	}
	finish_management_list(p, page_err)
}

@(private)
visit_management_list_page :: proc(p: ^Management_List_State, body: []byte, a: mem.Allocator) -> (bool, Error) {
	text := string(body)
	fields, ok := management_list_fields(text, a)
	if !ok { return false, Client_Error.Invalid_Response }
	if failure := fields["error"].value; failure != "" && failure != "null" {
		api_error: API_Error
		if json.unmarshal_string(failure, &api_error, .JSON, a) != nil { return false, Client_Error.Invalid_Response }
		return false, api_error
	}
	total, offset, limit: int
	for key, i in ([3]string{"total", "offset", "limit"}) {
		raw := fields[key].value
		if !valid_object_wire_uint(raw, u64(max(int))) { return false, Client_Error.Invalid_Response }
		v, _ := strconv.parse_u64(raw, 10)
		([3]^int{&total, &offset, &limit})[i]^ = int(v)
	}
	if limit == 0 { return false, Client_Error.Invalid_Response }
	// An offline or incomplete page gives no reliable offset for resuming the
	// walk. Keep the single-page APIs available to clients that want these fields.
	if p.kind == .Streams || p.kind == .Consumers {
		missing: []string
		offline: map[string]string
		if raw := fields["missing"].value; raw != "" && (json.unmarshal_string(raw, &missing, .JSON, a) != nil || len(missing) != 0) {
			return false, Client_Error.Invalid_Response
		}
		if raw := fields["offline"].value; raw != "" && (json.unmarshal_string(raw, &offline, .JSON, a) != nil || len(offline) != 0) {
			return false, Client_Error.Invalid_Response
		}
	}
	key := "streams" if p.kind == .Streams || p.kind == .Stream_Names else "consumers"
	rows := fields[key].value
	if rows == "null" && p.kind == .Stream_Names { rows = "[]" } // Broker uses a nil slice for no matches.
	switch p.kind {
	case .Stream_Names, .Consumer_Names: return visit_management_rows(string, p, rows, total, offset, limit, a)
	case .Streams:   return visit_management_rows(Stream_Info, p, rows, total, offset, limit, a)
	case .Consumers: return visit_management_rows(Consumer_Info, p, rows, total, offset, limit, a)
	}
	return false, Client_Error.Invalid_Response
}

@(private)
management_list_fields :: proc(body: string, a: mem.Allocator) -> (map[string]Bucket_Raw_Field, bool) {
	// Bound nesting before invoking Odin's recursive JSON validator. Scan the
	// envelope without building a second tree of all the detailed rows.
	t := json.make_tokenizer(body, .JSON)
	depth := 0
	for {
		token, err := json.get_token(&t)
		if err == .EOF { break }
		if err != nil { return nil, false }
		#partial switch token.kind {
		case .Open_Brace, .Open_Bracket: depth += 1
		case .Close_Brace, .Close_Bracket: depth -= 1
		}
		if depth < 0 || depth > 64 { return nil, false }
	}
	if depth != 0 || !strict_json_tokens(body) { return nil, false }
	p := json.make_parser(body, .JSON, allocator = a)
	if json.expect_token(&p, .Open_Brace) != nil { return nil, false }
	fields := make(map[string]Bucket_Raw_Field, a)
	for p.curr_token.kind != .Close_Brace {
		key := p.curr_token
		if json.expect_token(&p, .String) != nil || json.expect_token(&p, .Colon) != nil { return nil, false }
		name, err := json.unquote_string(key, .JSON, a)
		if err != nil || name in fields { return nil, false }
		start := p.curr_token.offset
		if !json.validate_value(&p) { return nil, false }
		end := json.token_end_pos(p.prev_token).offset
		fields[name] = {body[key.offset:end], body[start:end]}
		if !json.allow_token(&p, .Comma) { break }
	}
	if json.expect_token(&p, .Close_Brace) != nil || p.curr_token.kind != .EOF { return nil, false }
	return fields, true
}

@(private)
visit_management_rows :: proc($T: typeid, p: ^Management_List_State, raw: string, total, offset, limit: int,
	a: mem.Allocator) -> (bool, Error) {
	// Count before allocating the typed slice: a wire-bounded array of tiny
	// invalid rows could otherwise allocate a very large slice of detail structs.
	max_rows := 1024 if T == string else 256
	t := json.make_tokenizer(raw, .JSON)
	first, token_err := json.get_token(&t)
	if token_err != nil || first.kind != .Open_Bracket { return false, Client_Error.Invalid_Response }
	depth, count := 1, 0
	want_row := true
	for depth > 0 {
		token, err := json.get_token(&t)
		if err != nil { return false, Client_Error.Invalid_Response }
		if depth == 1 {
			if token.kind == .Comma { want_row = true }
			else if want_row && token.kind != .Close_Bracket {
				count += 1
				want_row = false
				if count > min(limit, max_rows) { return false, Client_Error.Invalid_Response }
			}
		}
		#partial switch token.kind {
		case .Open_Bracket, .Open_Brace: depth += 1
		case .Close_Bracket, .Close_Brace: depth -= 1
		}
	}
	if count == 0 {
		// Standalone replies clamp out-of-range offsets to total. A clustered
		// detail reply with no rows can report total=0 and a clamped offset.
		if offset <= p.offset && (offset == total || offset == p.offset && offset > total || total == 0 && T != string) {
			return false, management_list_interruption(p)
		}
		return false, Client_Error.Invalid_Response
	}
	if offset != p.offset || total < offset || count > total - offset { return false, Client_Error.Invalid_Response }
	rows: []T
	if json.unmarshal_string(raw, &rows, .JSON, a) != nil || len(rows) != count { return false, Client_Error.Invalid_Response }
	for &row in rows {
		when T == string {
			if row == "" { return false, Client_Error.Invalid_Response }
		} else when T == Stream_Info {
			if row.config.name == "" { return false, Client_Error.Invalid_Response }
		} else {
			if row.name == "" || row.stream_name != p.stream { return false, Client_Error.Invalid_Response }
			row.config.ephemeral = row.config.durable_name == ""
		}
	}
	for row in rows {
		if err := management_list_interruption(p); err != nil { return false, err }
		when T == string { p.on_name(p.c, row, p.data) }
		else when T == Stream_Info { p.on_stream(p.c, row, p.data) }
		else { p.on_consumer(p.c, row, p.data) }
	}
	p.offset += count
	return p.offset < total, management_list_interruption(p)
}

@(private)
management_list_interruption :: proc(p: ^Management_List_State) -> Error {
	if p.cancelled { return nats.Error.Cancelled }
	if p.c.state != .Ready { return nats.Error.Disconnected }
	if time.tick_diff(time.tick_now(), p.deadline) <= 0 { return nats.Error.Timeout }
	return nil
}

@(private)
finish_management_list :: proc(p: ^Management_List_State, err: Error) {
	c, done, data := p.c, p.on_done, p.data
	runtime.delete_key(&management_lists, p.id)
	if len(management_lists) == 0 { delete(management_lists); management_lists = nil }
	free_management_list(p)
	done(c, err, data)
}

@(private)
free_management_list :: proc(p: ^Management_List_State) {
	a := runtime.heap_allocator()
	delete(p.stream, a)
	delete(p.filter, a)
	free(p, a)
}
