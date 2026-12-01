package nats

import "base:runtime"
import "core:os"
import "core:strings"

foreign _ {
	LLVMFuzzerRunDriver :: proc "c" (argc: ^i32, argv: ^[^]cstring, callback: proc "c" (data: [^]byte, size: uint) -> i32) -> i32 ---
}

Fuzz_Trace :: struct {
	count: int,
	digest: u64,
	error: Error,
	pongs: int,
}

fuzz_connection: Connection
fuzz_trace: Fuzz_Trace

main :: proc() {
	fuzz_connection.input = make([dynamic]byte, 0, MAX_IN_CONTROL + 3)
	fuzz_connection.pending = make([dynamic]byte, 0, MAX_PENDING + len(PING) + len(PONG))
	fuzz_connection.subscriptions = make(map[Subscription_ID]Subscription)
	fuzz_connection.subscriptions[1] = {handler = fuzz_message}
	argv := make([]cstring, len(os.args))
	for arg, index in os.args { argv[index] = strings.clone_to_cstring(arg) }
	argc := i32(len(argv))
	argv_ptr := raw_data(argv)
	os.exit(int(LLVMFuzzerRunDriver(&argc, &argv_ptr, LLVMFuzzerTestOneInput)))
}

@(export)
LLVMFuzzerTestOneInput :: proc "c" (data: [^]byte, size: uint) -> i32 {
	context = runtime.default_context()
	if size < 2 || size > MAX_IN_CONTROL + 4 { return 0 }
	input := data[1:int(size)]
	whole := fuzz_parse(input, len(input))
	fragmented := fuzz_parse(input, 1 + int(data[0]) % 64)
	assert(whole == fragmented, "TCP fragmentation changed the parse result")
	return 0
}

fuzz_parse :: proc(input: []byte, chunk_size: int) -> Fuzz_Trace {
	clear(&fuzz_connection.input)
	clear(&fuzz_connection.pending)
	fuzz_connection.state = .Ready
	fuzz_connection.error = .None
	// Hold the receive lifetime guard; queue PONGs without scheduling socket I/O.
	fuzz_connection.receiving = true
	fuzz_connection.sending = true
	fuzz_trace = {}
	for offset := 0; offset < len(input) && fuzz_connection.state == .Ready; offset += chunk_size {
		append(&fuzz_connection.input, ..input[offset:min(offset + chunk_size, len(input))])
		parse_input(&fuzz_connection)
	}
	fuzz_trace.error = fuzz_connection.error
	fuzz_trace.pongs = len(fuzz_connection.pending) / len(PONG)
	return fuzz_trace
}

fuzz_message :: proc(_: ^Connection, message: Message, _: rawptr) {
	fuzz_trace.count += 1
	fields := [4][]byte{transmute([]byte)message.subject, transmute([]byte)message.reply, transmute([]byte)message.headers, message.data}
	for field in fields {
		fuzz_trace.digest = (fuzz_trace.digest ~ u64(len(field))) * 1099511628211
		for value in field { fuzz_trace.digest = (fuzz_trace.digest ~ u64(value)) * 1099511628211 }
	}
}
