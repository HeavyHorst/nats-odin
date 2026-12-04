package jetstream

import "../nats"
import "base:runtime"
import "core:encoding/json"
import "core:mem"
import "core:strconv"
import "core:strings"
import "core:time"

Stream_Subject_Handler :: #type proc(c: ^nats.Connection, subject: string, count: u64, data: rawptr)
Stream_Subjects_Done :: #type proc(^nats.Connection, Error, rawptr)

// Visit subject counts for a stream, using one deadline across all STREAM.INFO
// pages. Use ">" for all subjects. Callbacks run on the connection's event-loop
// thread; subject strings are borrowed until on_subject returns. Order within a
// page is unspecified. This is not a snapshot: concurrent changes can affect
// counts or cause subjects to be missed or visited twice.
// The 4 MiB reply ceiling applies only if Core accepts the frame header before
// the deadline; otherwise the normal 1 MiB ceiling applies. Exceeding the
// applicable limit closes the connection. An already admitted frame is read
// to completion after timeout without delivering a late reply.
// On successful start, on_done runs once, possibly with an error after earlier
// entries were delivered. Error descriptions are also borrowed for the callback.
// If the start fails, neither callback runs.
stream_list_subjects :: proc(c: ^nats.Connection, stream, filter: string, on_subject: Stream_Subject_Handler,
	on_done: Stream_Subjects_Done, data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if !valid_name(stream) || !valid_filter(filter) || on_subject == nil || on_done == nil || timeout <= 0 {
		return .Invalid_Argument
	}
	// The first RPC can initialize Core's connection-owned request inbox.
	context.allocator = runtime.heap_allocator()
	p := new_clone(Stream_Subjects_List{stream = strings.clone(stream), filter = strings.clone(filter),
		on_subject = on_subject, on_done = on_done, data = data, route = route, allocator = context.allocator,
		deadline = time.tick_add(time.tick_now(), timeout)})
	err := request_stream_subjects_page(c, p)
	if err != .None { free_stream_subjects_list(p) }
	return err
}

@(private) Stream_Subjects_List :: struct {
	stream, filter: string,
	on_subject: Stream_Subject_Handler,
	on_done: Stream_Subjects_Done,
	data: rawptr,
	route: Route,
	deadline: time.Tick,
	offset: int,
	allocator: mem.Allocator,
}

@(private) Stream_Subjects_Page :: struct {
	total, offset, limit: int,
	rows: map[string]u64,
}

@(private)
request_stream_subjects_page :: proc(c: ^nats.Connection, p: ^Stream_Subjects_List) -> nats.Error {
	context.allocator = p.allocator
	payload, err := json.marshal(struct { subjects_filter: string, offset: int }{p.filter, p.offset})
	if err != nil { return .Invalid_Argument }
	defer delete(payload)
	_, start_err := rpc_until(Stream_Subjects_Page, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.INFO.%s", p.stream),
		payload, on_stream_subjects_page, p, p.deadline, expected_stream = p.stream)
	return start_err
}

@(private)
decode_stream_subjects_page :: proc(data: []byte, page: ^Stream_Subjects_Page, stream: string, a: mem.Allocator) -> bool {
	body := string(data)
	fields, ok := raw_json_fields(body, a)
	if !ok || !strict_json_tokens(body) { return false }
	config, valid_config := raw_json_fields(fields["config"].value, a)
	state, valid_state := raw_json_fields(fields["state"].value, a)
	name: string
	if !valid_config || !valid_state || json.unmarshal(transmute([]byte)config["name"].value, &name, .JSON, a) != nil ||
	   name != stream { return false }
	for key, i in ([3]string{"total", "offset", "limit"}) {
		raw := fields[key].value
		if !valid_object_wire_uint(raw, u64(max(int))) { return false }
		v, _ := strconv.parse_u64(raw, 10)
		([3]^int{&page.total, &page.offset, &page.limit})[i]^ = int(v)
	}
	// The broker omits state.subjects when the filter matches nothing.
	if subjects, present := state["subjects"]; present {
		rows, valid := raw_json_fields(subjects.value, a)
		if !valid { return false }
		page.rows = make(map[string]u64, len(rows), a)
		for subject, row in rows {
			if subject == "" || !valid_object_wire_uint(row.value, max(u64)) || row.value == "0" { return false }
			page.rows[subject], _ = strconv.parse_u64(row.value, 10)
		}
	}
	return true
}

@(private)
on_stream_subjects_page :: proc(c: ^nats.Connection, page: Stream_Subjects_Page, page_err: Error, data: rawptr) {
	p := (^Stream_Subjects_List)(data)
	err := page_err
	if err == nil {
		total, offset, limit, count := page.total, page.offset, page.limit, len(page.rows)
		// After concurrent deletions the broker either resets all coordinates
		// (no matches) or echoes the now out-of-range offset without any rows.
		empty_end := count == 0 && (total == 0 && offset == 0 && limit == 0 ||
			offset == p.offset && total > 0 && offset >= total && limit > 0)
		if !empty_end && (offset != p.offset || total <= offset || limit == 0 ||
		   count > limit || count > total - offset || count == 0) {
			err = Client_Error.Invalid_Response
		} else if !empty_end {
			for subject, messages in page.rows { p.on_subject(c, subject, messages, p.data) }
			p.offset += count
			if c.state != .Ready { err = nats.Error.Disconnected }
			else if p.offset < total {
				if start_err := request_stream_subjects_page(c, p); start_err != .None { err = start_err }
				else { return }
			}
		}
	}
	done, user_data := p.on_done, p.data
	free_stream_subjects_list(p)
	done(c, err, user_data)
}

@(private)
free_stream_subjects_list :: proc(p: ^Stream_Subjects_List) {
	delete(p.stream, p.allocator)
	delete(p.filter, p.allocator)
	free(p, p.allocator)
}
