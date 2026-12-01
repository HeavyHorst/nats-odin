package nats

import "core:strings"

Header :: struct { name, value: string }

// Returns the first matching field. Read Message.headers for the raw block,
// or use next_header to visit repeated fields in wire order.
header_value :: proc(message: Message, name: string) -> (value: string, found: bool) {
	fields := header_fields(message)
	for field in next_header(&fields) {
		if strings.equal_fold(field.name, name) { return field.value, true }
	}
	return
}

// Cursor over the borrowed field lines, excluding the protocol/status line.
header_fields :: proc(message: Message) -> string {
	end := strings.index(message.headers, "\r\n")
	return message.headers[end + 2:] if end >= 0 else ""
}

next_header :: proc(fields: ^string) -> (field: Header, ok: bool) {
	end := strings.index(fields^, "\r\n")
	if end <= 0 { fields^ = ""; return }
	line := fields^[:end]
	fields^ = fields^[end + 2:]
	sep := strings.index_byte(line, ':')
	if sep <= 0 { fields^ = ""; return }
	return Header{line[:sep], strings.trim(line[sep + 1:], " \t")}, true
}

@(private)
encode_headers :: proc(headers: []Header, limit: int) -> (string, Error) {
	PREAMBLE :: "NATS/1.0\r\n"
	size := len(PREAMBLE) + 2
	if size > limit { return "", .Payload_Too_Large }
	for field in headers {
		if field.name == "" { return "", .Invalid_Argument }
		if len(field.name) > limit - size || len(field.value) > limit - size - len(field.name) - 4 {
			return "", .Payload_Too_Large
		}
		for i in 0..<len(field.name) {
			switch field.name[i] {
			case 'a'..='z', 'A'..='Z', '0'..='9', '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			case: return "", .Invalid_Argument
			}
		}
		for i in 0..<len(field.value) {
			ch := field.value[i]
			if (ch < ' ' && ch != '\t') || ch == 127 { return "", .Invalid_Argument }
		}
		size += len(field.name) + len(field.value) + 4
	}
	b := strings.builder_make_len_cap(0, size)
	strings.write_string(&b, PREAMBLE)
	for field in headers {
		strings.write_string(&b, field.name)
		strings.write_string(&b, ": ")
		strings.write_string(&b, field.value)
		strings.write_string(&b, "\r\n")
	}
	strings.write_string(&b, "\r\n")
	assert(strings.builder_len(b) == size)
	return strings.to_string(b), .None
}
