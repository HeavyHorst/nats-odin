# Testing and benchmarks

Tested on Linux x86-64 with Odin `dev-2026-10-nightly:84bc3fc`. The broker tests
start and stop their own `nats-server` on loopback. Set `NATS_SERVER` to use a
specific binary, or `NATS_PORT` if the test port (4422 by default) is busy.

## Core smoke test

```sh
bash tools/verify.sh test
```

## Core integration suites

```sh
bash tools/verify.sh auth
bash tools/verify.sh tls
bash tools/verify.sh reconnect
bash tools/verify.sh heartbeat
bash tools/verify.sh permissions
bash tools/verify.sh core
bash tools/verify.sh ws
bash tools/verify.sh wss
bash tools/ws-probe/verify-burst.sh
```

| Suite | Also needs | Checks |
| --- | --- | --- |
| `auth` | Go | Generates temporary NATS credentials and tests acceptance and rejection against a broker. |
| `tls` | `openssl` CLI and Python 3 | Uses a temporary CA and certificates to test INFO-first, TLS-first, mutual TLS, invalid peers, and no plaintext fallback. |
| `reconnect` | `openssl` CLI and four ports after `NATS_PORT` | Stops loopback brokers to test TCP/TLS failover and discovery in a two-node cluster. |
| `heartbeat` | Python 3 | Drops relayed traffic without closing the socket. Checks idle reconnect and that a heartbeat PONG cannot complete a flush. |
| `ws` | Python 3 | WebSocket transport against a broker and a scripted peer. |
| `wss` | Python 3 and `openssl` CLI | TLS WebSocket transport against a broker and a scripted peer. |
| `verify-burst.sh` | Python 3; no `nats-server` | WebSocket burst parsing against a scripted peer. Set `WS_PORT` to override automatic port selection. |

## JetStream, Key/Value, and Object Store suites

```sh
bash tools/verify.sh jetstream
bash tools/verify.sh jetstream-replicas
bash tools/verify-route.sh
bash tools/verify.sh kv
bash tools/verify-kv-topology.sh
bash tools/verify.sh object
bash tools/verify-object-permissions.sh
bash tools/verify-object-route.sh
```

| Suite | Also needs | Checks |
| --- | --- | --- |
| `jetstream` | Go and Python 3 | Batch completion, timeouts, redelivery, Go interoperability, and durable progress across a broker restart. |
| `jetstream-replicas` | Six consecutive ports starting at `NATS_PORT` | Stream replication and KV replica settings. |
| `kv` | Go and Python 3 | Interoperability both ways, revision races, tombstones, limits, deadlines, and persistence across restart. |
| `object` | Go and Python 3 | See [Object Store verification](object-store.md#verification). |

## Benchmark

```sh
bash tools/verify.sh bench
```

The benchmark needs Go and builds `nats.go` v1.47.0 as a separate executable.
Both clients publish to their own subscription on one connection and wait for
delivery and a server flush after each batch of 256. Each payload size has a
warm-up batch and five measured rounds of 102,400 messages. Output is CSV;
the last column is the mean batch duration for the round, not individual message
latency. Set `SERVER_CPUS` and `CLIENT_CPUS` to pin the processes with `taskset`.
These measurements describe local loopback, not maximum broker throughput.

## Parser property tests and fuzzing

The optional parser property test uses the bindings in an NRC checkout and its
libhegel 0.47.1. It generates binary payloads, receive chunk sizes, and valid or
malformed message trailers. Set `HEGEL_LIBHEGEL_PATH` if the library is outside
NRC's `.hegel` cache.

```sh
NRC_ROOT=/path/to/nrc bash tools/hegel/run.sh
```

The coverage-guided fuzzer compares whole-buffer and fragmented parsing of the
same mutated wire input under AddressSanitizer. It needs `clang`, `llvm-link`,
and the Clang libFuzzer runtime, at versions that can read Odin's LLVM IR.
It runs for 30 seconds by default. Crash artifacts go to `.amp/in/fuzz-artifacts/`.

```sh
bash tools/fuzz/run.sh -runs=100000
bash tools/fuzz/run.sh --replay path/to/crash-artifact
```
