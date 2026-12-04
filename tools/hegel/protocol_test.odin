package nats

import "core:fmt"
import "core:slice"
import "core:testing"
import hgl "nrc:hegel"

@(test)
test_message_fragmentation :: proc(test: ^testing.T) {
	result, err := hgl.run(property_message_fragmentation, nil, {
		test_cases = 1_000, seed = 1729, disable_database = true,
	})
	testing.expectf(test, err == nil && result.passed && result.executed_test_cases >= 1_000,
		"Hegel: err=%v, result=%v", err, result)
}

Property_Delivery :: struct { payload: []byte, calls: int, valid: bool }

property_message_fragmentation :: proc(test_case: ^hgl.Test_Case, _: rawptr) -> hgl.Body_Result {
	payload, payload_error := hgl.draw_bytes(test_case, 0, 256)
	if payload_error == .Stop_Test { return hgl.abort() }
	if payload_error != nil { return hgl.interesting("draw payload") }
	defer delete(payload)
	chunk, chunk_error := hgl.draw_i64(test_case, 1, 73)
	if chunk_error == .Stop_Test { return hgl.abort() }
	if chunk_error != nil { return hgl.interesting("draw receive chunk size") }
	bad_trailer, trailer_error := hgl.draw_bool(test_case)
	if trailer_error == .Stop_Test { return hgl.abort() }
	if trailer_error != nil { return hgl.interesting("draw trailer validity") }

	// Concatenate an empty frame with a generated binary frame. The first must
	// survive even if the second frame ends in an invalid trailer.
	wire_storage: [512]byte = ---
	header := fmt.bprintf(wire_storage[:], "MSG first 10 0\r\n\r\nMSG second 21 reply %d\r\n", len(payload))
	copy(wire_storage[len(header):], payload)
	end := len(header) + len(payload)
	wire_storage[end] = '\r'
	wire_storage[end + 1] = '!' if bad_trailer else '\n'
	wire := wire_storage[:end + 2]

	connection: Connection
	connection.state = .Ready
	connection.receiving = true // Same lifetime guard as on_receive.
	connection.input = make([dynamic]byte, 0, len(wire_storage))
	defer delete(connection.input)
	connection.subscriptions = make(map[Subscription_ID]Subscription)
	defer delete(connection.subscriptions)
	delivery := Property_Delivery{payload, 0, true}
	connection.subscriptions[10] = {handler = on_property_message, user_data = &delivery}
	connection.subscriptions[21] = {handler = on_property_message, user_data = &delivery}
	for offset := 0; offset < len(wire); offset += int(chunk) {
		limit := min(offset + int(chunk), len(wire))
		append(&connection.input, ..wire[offset:limit])
		parse_input(&connection)
	}
	if !delivery.valid { return hgl.interesting("message metadata, order or bytes changed") }
	if bad_trailer {
		if delivery.calls != 1 || connection.state != .Closing || connection.error != .Protocol {
			return hgl.interesting("invalid trailer was not rejected")
		}
	} else if delivery.calls != 2 || connection.state != .Ready || len(connection.input) != 0 {
		return hgl.interesting("valid frames were not consumed exactly once")
	}
	return hgl.valid()
}

on_property_message :: proc(_: ^Connection, message: Message, data: rawptr) {
	delivery := (^Property_Delivery)(data)
	switch delivery.calls {
	case 0:
		delivery.valid &= message.subject == "first" && message.reply == "" && len(message.data) == 0
	case 1:
		delivery.valid &= message.subject == "second" && message.reply == "reply" && slice.equal(message.data, delivery.payload)
	case:
		delivery.valid = false
	}
	delivery.calls += 1
}

@(test)
test_queue_resize_model :: proc(test: ^testing.T) {
	result, err := hgl.run(property_queue_resize, nil, {
		test_cases = 2_000, seed = 1733, disable_database = true,
	})
	testing.expectf(test, err == nil && result.passed && result.executed_test_cases >= 2_000,
		"Hegel: err=%v, result=%v", err, result)
}

property_queue_resize :: proc(test_case: ^hgl.Test_Case, _: rawptr) -> hgl.Body_Result {
	operations, err := hgl.draw_bytes(test_case, 1, 192)
	if err == .Stop_Test { return hgl.abort() }
	if err != nil { return hgl.interesting("draw queue operations") }
	defer delete(operations)
	c := Connection{state = .Ready, sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	q: Receive_Queue
	message_limit, byte_limit := 4, 12
	sid, start := subscribe_queue(&c, &q, "q", message_limit = message_limit, byte_limit = byte_limit)
	if start != .None { return hgl.interesting("subscribe queue") }
	defer {
		remove_subscription(&c, sid)
		delete(c.subscriptions)
		assert(destroy_receive_queue(&q) == .None)
	}
	// A plain FIFO is independent of the implementation's wrap and resize logic.
	Entry :: struct { value: byte, size: int }
	model: [dynamic]Entry
	defer delete(model)
	bytes: int
	dropped: u64
	deliver := proc(_: ^Connection, msg: Message, err: Error, data: rawptr) {
		if err == .None && msg.subject == "q" && len(msg.data) > 0 {
			(^Entry)(data)^ = {msg.data[0], len(msg.data)+1}
		}
	}
	for op, index in operations {
		switch op & 3 {
		case 0, 1:
			payload: [4]byte
			payload[0] = byte(index)
			n := 1 + int(op>>2 & 3)
			queue_message(&c, {subject = "q", data = payload[:n]}, &q)
			if len(model) < message_limit && bytes+n+1 <= byte_limit {
				append(&model, Entry{byte(index), n+1})
				bytes += n+1
			} else { dropped += 1 }
		case 2:
			if len(model) == 0 { continue }
			seen: Entry
			if next_message(&q, deliver, &seen) != .None || seen != model[0] {
				return hgl.interesting("read was not the oldest retained entry")
			}
			bytes -= seen.size
			ordered_remove(&model, 0)
		case 3:
			message_limit, byte_limit = 1+int(op>>2 & 7), 1+int(op>>5)*3
			if set_queue_limits(&q, message_limit, byte_limit) != .None { return hgl.interesting("resize rejected") }
		}
		m, b, d := queue_stats(&q)
		if m != len(model) || b != bytes || d != dropped { return hgl.interesting("pending counters differed from model") }
	}
	for expected in model {
		seen: Entry
		if next_message(&q, deliver, &seen) != .None || seen != expected { return hgl.interesting("drain order changed") }
	}
	return hgl.valid()
}
