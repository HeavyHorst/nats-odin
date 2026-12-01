package main

import "../../nats"
import "core:fmt"
import "core:net"
import "core:time"

BATCH :: 256
MESSAGES :: 102_400
ROUNDS :: 5
BENCH_SUBJECT :: "bench.odin"

Benchmark :: struct { payload_size, received: int }

benchmark :: proc(endpoint: net.Endpoint) {
	connection: nats.Connection
	connect(&connection, endpoint)
	defer close(&connection)
	payload: [1024]byte
	for &b in payload { b = 0xA5 }
	state: Benchmark
	_, err := nats.subscribe(&connection, BENCH_SUBJECT, benchmark_receive, &state)
	assert(err == .None)
	flush(&connection)
	payload_sizes := [2]int{64, 1024}
	for size in payload_sizes {
		state.payload_size = size
		benchmark_batch(&connection, &state, payload[:size]) // Warm up outside measurement.
		for _ in 0..<ROUNDS {
			start := time.tick_now()
			for _ in 0..<(MESSAGES / BATCH) { benchmark_batch(&connection, &state, payload[:size]) }
			seconds := f64(time.tick_since(start)) / f64(time.Second)
			fmt.printf("odin,%d,%.0f,%.3f\n", size, f64(MESSAGES) / seconds, 1e6 * seconds / f64(MESSAGES / BATCH))
		}
	}
}

benchmark_batch :: proc(connection: ^nats.Connection, state: ^Benchmark, payload: []byte) {
	state.received = 0
	for _ in 0..<BATCH { assert(nats.publish(connection, BENCH_SUBJECT, payload) == .None) }
	flush(connection)
	assert(state.received == BATCH)
}

benchmark_receive :: proc(_: ^nats.Connection, message: nats.Message, data: rawptr) {
	state := (^Benchmark)(data)
	assert(len(message.data) == state.payload_size)
	assert(message.data[0] == 0xA5)
	state.received += 1
}
