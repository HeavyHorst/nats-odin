package jetstream

import "../nats"
import "core:encoding/json"
import "core:mem"
import "core:strings"
import "core:time"

Bucket_Name_Handler :: #type proc(^nats.Connection, string, rawptr)
Bucket_List_Handler :: #type proc(^nats.Connection, Bucket_Status, rawptr)
Bucket_List_Done :: #type proc(^nats.Connection, Error, rawptr)

// Lists names of KV buckets this client can open. Names are borrowed
// until on_name returns. Each candidate stream is checked for compatibility.
bucket_list_names :: proc(c: ^nats.Connection, on_name: Bucket_Name_Handler, on_done: Bucket_List_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if on_name == nil { return .Invalid_Argument }
	return start_bucket_list(c, {on_name = on_name, on_done = on_done, data = data, route = route}, timeout)
}

// Lists KV bucket statuses. Entries and their metadata are borrowed
// until on_bucket returns. One deadline covers all pages. Listing is not a
// snapshot: concurrent stream configuration changes can affect the results.
// An incomplete broker page reports an error, possibly after earlier entries.
bucket_list :: proc(c: ^nats.Connection, on_bucket: Bucket_List_Handler, on_done: Bucket_List_Done,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> nats.Error {
	if on_bucket == nil { return .Invalid_Argument }
	return start_bucket_list(c, {on_bucket = on_bucket, on_done = on_done, data = data, route = route}, timeout)
}

@(private) Bucket_List :: struct {
	on_name: Bucket_Name_Handler,
	on_bucket: Bucket_List_Handler,
	on_done: Bucket_List_Done,
	data: rawptr,
	route: Route,
	deadline: time.Tick,
	offset: int,
	candidates: [dynamic]string,
	next: int,
	last_page: bool,
	allocator: mem.Allocator,
}

@(private)
start_bucket_list :: proc(c: ^nats.Connection, list: Bucket_List, timeout: time.Duration) -> nats.Error {
	if list.on_done == nil || timeout <= 0 { return .Invalid_Argument }
	p := new_clone(list)
	p.deadline = time.tick_add(time.tick_now(), timeout)
	p.allocator = context.allocator
	err := request_bucket_list_page(c, p)
	if err != .None { free(p, p.allocator) }
	return err
}

@(private)
request_bucket_list_page :: proc(c: ^nats.Connection, p: ^Bucket_List) -> nats.Error {
	// Mirrors do not have configured subjects, so a subject filter can miss them.
	payload, err := json.marshal(struct { offset: int }{p.offset})
	if err != nil { return .Invalid_Argument }
	defer delete(payload)
	_, start_err := rpc_until(Names_Page, c, api_subject(&Routed_Subject_Buffer{}, p.route, "STREAM.NAMES"), payload, on_bucket_list_page, p, p.deadline)
	return start_err
}

@(private)
on_bucket_list_page :: proc(c: ^nats.Connection, page: Names_Page, err: Error, data: rawptr) {
	p := (^Bucket_List)(data)
	if err != nil { finish_bucket_list(c, p, err); return }
	total, offset, limit := page.total, page.offset, page.limit
	count := len(page.streams)
	if offset != p.offset || total < offset || count > limit || count > total - offset || count == 0 && offset < total {
		finish_bucket_list(c, p, Client_Error.Invalid_Response)
		return
	}
	context.allocator = p.allocator
	for stream in page.streams {
		if stream == "" { finish_bucket_list(c, p, Client_Error.Invalid_Response); return }
		if strings.has_prefix(stream, "KV_") && valid_kv_name(stream[3:], true) {
			append(&p.candidates, strings.clone(stream[3:]))
		}
	}
	// Advance by raw broker rows, not the number of compatible buckets.
	p.offset = offset + count
	p.last_page = p.offset == total
	next_bucket_list_candidate(c, p)
}

@(private)
next_bucket_list_candidate :: proc(c: ^nats.Connection, p: ^Bucket_List) {
	if c.state != .Ready { finish_bucket_list(c, p, nats.Error.Disconnected); return }
	if p.next == len(p.candidates) {
		if p.last_page { finish_bucket_list(c, p, nil); return }
		for name in p.candidates { delete(name, p.allocator) }
		clear(&p.candidates)
		p.next = 0
		if err := request_bucket_list_page(c, p); err != .None { finish_bucket_list(c, p, err) }
		return
	}
	remaining := time.tick_diff(time.tick_now(), p.deadline)
	if remaining <= 0 { finish_bucket_list(c, p, nats.Error.Timeout); return }
	if err := bucket_status(c, p.candidates[p.next], on_bucket_list_status, p, remaining, p.route); err != .None {
		finish_bucket_list(c, p, err)
	}
}

@(private)
on_bucket_list_status :: proc(c: ^nats.Connection, status: Bucket_Status, err: Error, data: rawptr) {
	p := (^Bucket_List)(data)
	if err == nil {
		if p.on_name != nil { p.on_name(c, status.name, p.data) }
		else { p.on_bucket(c, status, p.data) }
	} else if err != Error(KV_Error.Bad_Bucket) && err != Error(KV_Error.Bucket_Not_Found) {
		finish_bucket_list(c, p, err)
		return
	}
	p.next += 1
	next_bucket_list_candidate(c, p)
}

@(private)
finish_bucket_list :: proc(c: ^nats.Connection, p: ^Bucket_List, err: Error) {
	done, data := p.on_done, p.data
	for name in p.candidates { delete(name, p.allocator) }
	delete(p.candidates)
	free(p, p.allocator)
	done(c, err, data)
}
