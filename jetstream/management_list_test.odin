package jetstream

import "../nats"
import "base:runtime"
import "core:fmt"
import "core:nbio"
import "core:testing"

@(test)
test_management_list_cancel_during_failed_tls_followup :: proc(t: ^testing.T) {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()
	Result :: struct { id: Management_List_ID, cancel: bool, rows, disconnects, completions: int, err: Error }
	for cancel in ([2]bool{false, true}) {
		c: nats.Connection
		when ODIN_TEST {
			// The walker sends with the heap allocator, including inline Core teardown.
			context.allocator = runtime.heap_allocator()
			nats.test_setup_tls_write_failure(&c)
		}
		r := Result{cancel = cancel}
		start_err: nats.Error
		r.id, start_err = stream_list_names(&c, proc(_: ^nats.Connection, row: string, data: rawptr) {
			r := (^Result)(data)
			assert(row == "first" && r.rows == 0 && r.disconnects == 0)
			r.rows += 1
		}, proc(c: ^nats.Connection, err: Error, data: rawptr) {
			r := (^Result)(data)
			assert(r.disconnects == 1 && r.completions == 0)
			assert(management_list_cancel(c, r.id) == .Invalid_Argument)
			r.completions += 1
			r.err = err
		}, &r)
		assert(start_err == .None && r.id != 0)
		nats.set_lifecycle_handler(&c, proc(c: ^nats.Connection, event: nats.Lifecycle_Event, err: nats.Error, data: rawptr) {
			if event != .Disconnected { return }
			r := (^Result)(data)
			assert(err == .TLS && r.rows == 1 && r.disconnects == 0 && r.completions == 0)
			assert(management_lists[r.id].request == 0 && len(c.requests) == 0)
			r.disconnects += 1
			if r.cancel {
				assert(management_list_cancel(c, r.id) == .None && r.completions == 0)
				assert(management_list_cancel(c, r.id) == .Invalid_Argument)
			}
			nats.close(c) // Suppress reconnect in the synthetic fixture.
		}, &r)

		// Dispatch page 1 through Core's actual inbox callback, outside the TLS
		// read pump. The next SSL_write fails inline, before page 2 gets a Core ID.
		c.tls.pumping = false
		inbox := c.subscriptions[c.inbox_sid]
		inbox.handler(&c, {subject = fmt.tprintf("%s%d", c.inbox, c.request_id),
			data = transmute([]byte)string(`{"total":2,"offset":0,"limit":1,"streams":["first"]}`)}, inbox.user_data)
		assert(nbio.run() == nil)
		testing.expect(t, c.state == .Closed && c.request_id == 1 && len(c.requests) == 0)
		testing.expect(t, r.rows == 1 && r.disconnects == 1 && r.completions == 1)
		testing.expect_value(t, r.err, Error(nats.Error.Cancelled if cancel else nats.Error.Disconnected))
		testing.expect(t, management_list_cancel(&c, r.id) == .Invalid_Argument)
	}
}
