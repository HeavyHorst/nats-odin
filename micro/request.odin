package micro

import "../nats"
import "core:encoding/json"
import "core:fmt"
import "core:strings"
import "core:unicode/utf8"

@(private) ERROR_HEADER :: "Nats-Service-Error"
@(private) ERROR_CODE_HEADER :: "Nats-Service-Error-Code"

// The request and its message fields are borrowed for the handler's duration.
// Use nats.header_value or nats.next_header to read the message headers.
Request :: struct {
	message: nats.Message,
	connection: ^nats.Connection,
	failed: bool,
	last_error: [512]byte,
	last_error_len: int,
}

// Queue a reply on the request's reply subject. With no reply subject, return
// .Invalid_Argument. Publish failures are counted once per request in STATS.
respond :: proc(r: ^Request, data: []byte, headers: []nats.Header = nil) -> nats.Error {
	if r == nil || r.connection == nil { return .Invalid_Argument }
	err := nats.publish(r.connection, r.message.reply, data, headers = headers)
	if err != .None { record_error(r, fmt.bprintf(r.last_error[:], "%v", err)) }
	return err
}

// Marshal a reply as JSON. An unsupported value returns .Invalid_Argument.
respond_json :: proc(r: ^Request, value: any, headers: []nats.Header = nil) -> nats.Error {
	data, err := json.marshal(value)
	if err != nil { return .Invalid_Argument }
	defer delete(data)
	return respond(r, data, headers)
}

// Reply with the standard service error headers and optional data. An explicit
// service error counts in STATS even when the reply was queued successfully.
// Accepts up to 64 additional headers; they cannot override the error headers.
respond_error :: proc(r: ^Request, code, description: string, data: []byte = nil, headers: []nats.Header = nil) -> nats.Error {
	if code == "" || description == "" || !utf8.valid_string(code) || !utf8.valid_string(description) ||
	   len(headers) > 64 { return .Invalid_Argument }
	fields: [66]nats.Header
	fields[0] = {ERROR_HEADER, description}
	fields[1] = {ERROR_CODE_HEADER, code}
	for header, i in headers {
		if strings.equal_fold(header.name, ERROR_HEADER) || strings.equal_fold(header.name, ERROR_CODE_HEADER) {
			return .Invalid_Argument
		}
		fields[i+2] = header
	}
	if err := respond(r, data, fields[:len(headers)+2]); err != .None { return err }
	record_error(r, fmt.bprintf(r.last_error[:], "%s:%s", code, description))
	return .None
}

@(private)
record_error :: proc(r: ^Request, text: string) {
	r.failed = true
	// bprintf can truncate in the middle of a UTF-8 rune.
	n := len(text)
	for !utf8.valid_string(text[:n]) { n -= 1 }
	r.last_error_len = n
}
