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
bash tools/verify.sh auth-tls
bash tools/verify.sh pq-migration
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
| `auth` | Go 1.27+, NATS Server 2.15.4+ | Tests valid and invalid NKeys, JWTs and `.creds` for Ed25519 and ML-DSA-44/65/87, plus password and token auth. |
| `auth-tls` | Go 1.27+, OpenSSL 3.5+ with CLI, NATS Server 2.15.4+, two ports after `NATS_PORT` | Requires X25519MLKEM768 on both brokers. Tests ML-DSA-44/65/87 with NKeys, JWTs and `.creds`, invalid credentials and binary request/reply. Stops the primary and checks reauthentication, subscription replay and ordered delivery of buffered messages on the secondary. |
| `pq-migration` | `nsc` 2.16.0+, NATS Server 2.15.4+, OpenSSL 3.5+ with CLI, Python 3 | Runs the [NSC migration](https://github.com/nats-io/nsc/blob/main/pq-migration-notes.md) over X25519MLKEM768, including scoped users and credential rotation on reconnect. |
| `tls` | OpenSSL 3.5+ with CLI, NATS Server 2.15.4+, Python 3 | Tests INFO-first, TLS-first, mutual TLS, invalid peers, no plaintext fallback, 5 MiB delivery and limit enforcement, and required X25519MLKEM768 against hybrid-only and X25519-only brokers. |
| `reconnect` | `openssl` CLI and four ports after `NATS_PORT` | Checks randomized initial selection, then stops loopback brokers to test TCP/TLS failover and discovery in a two-node cluster. |
| `heartbeat` | Python 3 | Drops relayed traffic without closing the socket. Checks idle reconnect and that a heartbeat PONG cannot complete a flush. |
| `core`, `ws` | Python 3 for `ws` | DNS fallback, 5 MiB delivery, backpressure and one byte over the receive limit. `core` checks allocator cleanup on DNS cancellation and timeout, and IPv4 delivery while AAAA is pending. `ws` runs with and without compression and also tests a scripted peer. |
| `wss` | OpenSSL 3.5+ with CLI, NATS Server 2.15.4+, Python 3 | Tests WSS against a broker and a scripted peer, including strict X25519MLKEM768 and rejection of X25519-only brokers. |
| `verify-burst.sh` | Python 3; no `nats-server` | WebSocket burst parsing against a scripted peer. Set `WS_PORT` to override automatic port selection. |

On Linux, set `OPENSSL_LEGACY_LIB_DIR` to a directory containing OpenSSL 3.0's
`libssl.so.3` and `libcrypto.so.3` when running `bash tools/verify.sh tls`.
An extra probe loads those libraries and checks that strict mode returns `.TLS`
before dialing and that the same client can then connect with default TLS.

### Post-quantum migration

`pq-migration` creates an isolated `nsc -H` store, backs it up and runs
`nsc validate -A` at each stage. It starts a fresh loopback broker for each
snapshot. The operator moves to ML-DSA-44, the account keeps its ID while
moving to ML-DSA-65, and the regular and scoped users move to ML-DSA-87 and
ML-DSA-44 respectively. The test directory, including the backup and keys,
is removed on exit.

The suite tries each generation of `.creds` against every subsequent snapshot.
For each successful login it checks that only the regular user can publish
outside the copied role's subject list.
Removing the old signing keys in step 7 invalidates the original credentials.
The Ed25519 users re-signed in step 5 can still connect until a separate
revocation. Across that last broker restart, one Odin process reloads the
step 6 credentials through `Client_Options.credentials` and receives a message
on its existing subscription.

## JetStream, Key/Value, and Object Store suites

```sh
bash tools/verify.sh jetstream
bash tools/verify.sh jetstream-replicas
bash tools/consumer-probe/verify-wire.sh
bash tools/verify-route.sh
bash tools/verify.sh kv
bash tools/verify-kv-topology.sh
bash tools/verify.sh object
bash tools/verify-object-permissions.sh
bash tools/verify-object-route.sh
```

| Suite | Also needs | Checks |
| --- | --- | --- |
| `jetstream` | Go and Python 3 | Batch completion, timeouts, redelivery, reset reply validation and durable progress across a broker restart. On NATS Server 2.15+ the Go peer also checks batch settings, consumer reset, the schedule interval and generated messages. |
| `jetstream-replicas` | Six consecutive ports starting at `NATS_PORT` | Stream replication, KV replica settings and continuous pulls across a consumer election without idle heartbeats. |
| `consumer-probe/verify-wire.sh` | Python 3 | Simulates a transient 503 or a lost replacement pull after a 409. Checks retry limits, stop and drain during backoff, and ordinary terminal errors. |
| `kv` | Go and Python 3 | Interoperability both ways, revision races, tombstones, limits, deadlines, and persistence across restart. |
| `object` | Go and Python 3 | See [Object Store verification](object-store.md#verification). |

## Benchmark

```sh
bash tools/verify.sh bench
```

The benchmark and interop probes use `nats.go` v1.56.0, pinned in `tools/go-bench/go.mod`.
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
