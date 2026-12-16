# Core NATS

The `nats` package implements the
[NATS wire protocol](https://docs.nats.io/reference/reference-protocols/nats-protocol)
on Odin's `core:nbio` event loop.

[Runnable example](#quick-start) · [Connection lifecycle](#using-the-client) ·
[Reconnect](#server-pools-and-reconnect) · [Queues and shutdown](#shutdown-and-receive-queues) ·
[Request/reply](#requestreply) · [Authentication](#authentication) · [TLS](#tls)

## Quick start

You need Odin and the OpenSSL (`libssl`, `libcrypto`) and zlib libraries, even
for plain TCP. See [Tests](testing.md) for the Odin version used here.
Start a local NATS server in one terminal:

```sh
nats-server -a 127.0.0.1 -p 4222
```

Save this as `hello/main.odin` in the repository. It subscribes and publishes
on the same connection, then drives the loop until the message arrives.

```odin
package main

import "../nats"
import "core:fmt"
import "core:nbio"
import "core:net"
import "core:time"

main :: proc() {
	assert(nbio.acquire_thread_event_loop() == nil)
	defer nbio.release_thread_event_loop()

	endpoint, err := net.resolve_ip4("127.0.0.1:4222")
	assert(err == nil)
	conn: nats.Connection
	assert(nats.connect(&conn, endpoint) == .None)
	defer {
		nats.close(&conn)
		for conn.state != .Closed { assert(nbio.tick(10 * time.Millisecond) == nil) }
	}
	for conn.state != .Ready && conn.state != .Closed {
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(conn.state == .Ready, fmt.tprintf("connect: %v", conn.error))

	received := false
	_, sub_err := nats.subscribe(&conn, "hello.odin", proc(_: ^nats.Connection, msg: nats.Message, data: rawptr) {
		fmt.println(string(msg.data))
		(^bool)(data)^ = true
	}, &received)
	assert(sub_err == .None)
	text := "Hello, NATS!"
	assert(nats.publish(&conn, "hello.odin", transmute([]byte)text) == .None)
	start := time.tick_now()
	for !received && conn.state == .Ready && time.tick_since(start) < 5 * time.Second {
		assert(nbio.tick(10 * time.Millisecond) == nil)
	}
	assert(received, "did not receive hello.odin")
}
```

From the repository root, run `odin run hello`. It prints `Hello, NATS!`.

## Using the client

Import the `nats` directory as an Odin package. For a two-connection exchange
with a flush barrier before publishing, see the
[integration example](../tools/probe/integration.odin).

`subscribe` accepts wildcard subjects and `queue = ...` for queue groups.
`publish` accepts `reply = ...` to set a reply subject.

1. Acquire the thread's `nbio` event loop. Zero-initialize a `nats.Connection`
   and call `nats.connect` with a `net.Endpoint`.
2. Tick the event loop until the connection reaches `.Ready` or `.Closed`.
   On `.Closed`, read `connection.error` for the terminal reason. The handshake
   waits for a second `PONG` so the broker can send its effective payload limit
   before the client enters `.Ready` or replays buffered publishes.
3. Keep ticking to deliver messages and complete writes. `publish` copies the
   caller's bytes. Received message fields are borrowed until the callback
   returns. Callbacks run on the loop thread and may queue work, but must not
   tick the loop recursively.
4. Use `flush` to confirm the server processed earlier commands on that
   connection. It does not acknowledge delivery to other subscribers. Up to 64
   flushes may await replies. A timeout does not close the socket; the timed-out
   slot is freed when its PONG arrives or the socket closes. Use `flush_until`
   for an absolute monotonic deadline.
5. Call `close` to abort outstanding work. Keep the connection at a stable
   address until `.Closed`, and don't write its fields directly. Wait for that
   state before reusing the connection or releasing the event loop.

### Per-connection limits

| Resource | Limit |
| --- | --- |
| Incoming payload | 1 MiB by default; see [JetStream reply limits](jetstream.md#listing-and-pagination) |
| Outgoing payload | Broker-advertised limit and available queue space |
| Queued and in-flight application writes | 2 MiB by default; keepalive traffic has a separate reserve |
| Active subscriptions | 1,024 |
| Outstanding flushes | 64 |

Set `Client_Options.max_in_payload` in bytes (up to 64 MiB, including headers)
and `max_pending` (2 to 128 MiB). Zero keeps the defaults. For example, to
send and receive 5 MiB messages on a broker that allows them, pass
`client = {max_in_payload = 5 * 1024 * 1024, max_pending = 6 * 1024 * 1024}`.
Leave room for protocol commands and concurrent writes. A full queue returns
`.Backpressure`; drive the loop before retrying. An incoming frame above its
limit closes the connection with `.Protocol`.

The receive buffer grows on demand for larger deliveries. The client reserves
two `max_pending` buffers at connect, plus a framing buffer for WebSockets.
JetStream retry copies have a separate budget of the same size. Raising these
limits does not change the broker's `max_payload` or KV value limits.

### Heartbeats

Both connection APIs send a client heartbeat every 30 seconds by default and
wait up to 5 seconds for its `PONG`. If it does not arrive, the client drops the
socket and reconnects if enabled. Pass `heartbeat = nats.Heartbeat_Options{...}`
to change the interval and timeout; `interval = 0` disables client heartbeats.
The event loop must keep ticking while the connection is idle.

## Server pools and reconnect

```odin
err := nats.connect_urls(&connection, {"tls://nats-a.example.net", "tls://nats-b.example.net:4222"})
```

### URLs and transports

Use `nats://`, `tls://`, or a bare host, with an optional port (default 4222).
For WebSockets, use `ws://` or `wss://` (default ports 80 and 443) with an
optional path. Use one WebSocket scheme per pool. Set `Client_Options.compression`
to request per-message DEFLATE; a server can decline it. The decoder streams
inflated bytes into the NATS parser, so a compressed frame can carry several
deliveries. The configured per-delivery and write limits
still apply. If the compressed message ends with invalid data, the connection
closes with `.Protocol`; callbacks already delivered from its valid prefix are
not rolled back. `proxy_path` overrides the upgrade path and query for a reverse
proxy on the same host; it does not open an HTTP CONNECT tunnel. The client uses [NRC's frame and masking
primitives](../nats/wswire/README.md) and parses binary payloads as they arrive,
without buffering entire WebSocket frames.
IPv6 literals use brackets. Set credentials with `auth = ...`, not URL userinfo.
A `tls://` seed or explicit TLS options require TLS for the entire pool. By
default each configured target's host is checked against its certificate. IPs
discovered over a verified TLS connection inherit its DNS identity when it has
one; they still dial the advertised IP. Set `server_name` to require a common
identity instead. The built-in resolver runs on a worker for each attempt.
DNS, TCP and the handshake share one timeout per target. The client starts
dialing IPv4 addresses without waiting for the IPv6 lookup. If none connect,
it tries IPv6 within the remaining time before moving to the next server.
TLS setup and custom `resolve` and `dial` hooks still run on
the event loop. A custom resolver supplies a single endpoint.

### When reconnect runs

`connect_urls` enables reconnect and discovery by default. The endpoint API
does the same when given `servers = ...` or explicit `Reconnect_Options`.
An endpoint-only `connect` with neither option retains its single-attempt
behavior. The client tries seeds in order at startup. Set `randomize = true`
in `Reconnect_Options` to shuffle a private copy before the first dial. For
example, `reconnect = nats.Reconnect_Options{randomize = true, max_attempts = 60, wait = 2 * time.Second}`
keeps the default retry policy. After losing a live
connection it rotates through the pool, with up to 60 attempts per server by
default and a 2-second delay plus jitter at the end of each round. Set
`max_attempts = 0` to disable reconnect after reaching `.Ready`.

The pool holds up to 32 targets. The client learns `connect_urls` from startup
and asynchronous `INFO` messages, keeping configured seeds even when they are
not advertised. With TLS, only encrypted advertisements are used; the initial
cleartext `INFO` in INFO-first mode cannot add targets. Use discovery only with
trusted brokers, or set `no_discovery = true` in `Reconnect_Options`.

### What gets replayed

During recovery, new publishes are copied into a buffer just below 1 MiB by
default. Set `Reconnect_Options.buffer_bytes` to change it or `-1` to disable
it. For example, `max_pending = 4194304` allows `buffer_bytes = 2097152`
while leaving room for subscription replay. A full buffer returns
`.Backpressure`. Subscriptions are restored before
buffered publishes are sent in order. `subscribe`, `unsubscribe`, and `flush`
require `.Ready`. A flush outstanding on the lost socket fails; writes queued
on that socket are not replayed because the broker may already have received
them. Reconnect does not guarantee delivery across an outage.

### Lifecycle notifications and diagnostics

Register `set_lifecycle_handler` before connecting for connect, disconnect,
reconnect, close, discovered-server, and lame-duck notifications. Use
`force_reconnect` to rotate a live connection with reconnect enabled. `stats`,
`buffered`, `server_info`, and `rtt` expose connection diagnostics. Use
`rtt_until` for a monotonic deadline. Subscription callbacks run inline;
`flush` waits for a server PONG, not for unread receive-queue messages or work
handed off by a callback. Reconnect
options can randomize seed order, retry initial connection failures, and set a
custom delay and an outage buffer limit.

## Shutdown and receive queues

`drain` stops new subscriptions and requests, asks the server to unsubscribe,
and waits for previously sent messages. Their callbacks can still publish.
Pending requests can complete before their reply subscription is removed;
any that remain fail when the connection closes. Drain flushes writes before
closing, subject to the overall drain timeout. Use
`drain_subscription` to drain only one subscription without closing the
connection. `auto_unsubscribe` limits total deliveries across reconnects.

Use `subscribe_queue` for a bounded receive queue instead of a message
callback. `next_message` takes a relative timeout and `next_message_until`
takes a monotonic deadline. One reader can wait at a time. Read already-buffered
messages after detaching, then call `destroy_receive_queue`. When a queue is
full, the newest arrival is dropped and counted in `queue_stats`. The error
handler reports `.Slow_Consumer`; subscription permission errors also reach a
waiting queue reader as `.Permission_Violation`. `last_error` retains the most
recent connection error without changing the terminal `Connection.error`.
Use `set_queue_limits` to resize an active queue. Shrinking preserves all
pending messages in FIFO order; the new limits apply to later arrivals.

## Request/reply

Use `nats.request` with a relative `timeout` (5 seconds by default), or
`nats.request_until` with a monotonic `time.Tick` deadline. Both take a callback
and return a request ID on success. `cancel_request` completes a pending request
locally with `.Cancelled`; it does not cancel work on the responder. Calls and
callbacks stay on the event-loop thread. Reply fields are borrowed during the
callback.

When a compatible broker reports that no subscriber can respond, the callback
gets `.No_Responders` immediately. A subscriber that does not reply yields
`.Timeout` instead. Neither error closes the connection. A lost connection
fails pending requests with `.Disconnected`; requests are not replayed. Late
or duplicate replies are ignored. Up to 1,024 requests share one inbox
subscription per connection. On the responder side, publish to `message.reply`.
The first request (including one made through JetStream) creates the shared
inbox and request bookkeeping with the current allocator. Keep that allocator
valid until the connection reaches `.Closed`, even if the request is cancelled.

`connect` and `flush` also take relative timeouts. `publish` alone only queues
bytes; use `flush` to wait for server processing or `request` to wait for a reply.

## Headers

```odin
err := nats.publish(&connection, "events.created", payload,
    headers = {{"Content-Type", "application/json"}, {"X-Tag", "billing"}})
```

`publish`, `request`, and `request_until` accept `headers = ...`. Headers and
body together count against the broker's payload limit. Sending headers to a
broker that does not advertise header support returns `.Unsupported_Server`.

Read the first matching field with `nats.header_value(message, "x-tag")`, or use
`header_fields` and `next_header` to visit repeated fields in wire order.
`message.headers` is the raw NATS header block. Like `message.data`, the header
strings are borrowed until the callback returns.

## Authentication

Pass `auth = ...` to `nats.connect`. The supported values are `nats.User_Password`,
`nats.Token`, `nats.NKey` (an encoded user seed), `nats.User_JWT` (a user JWT
and its seed), and `nats.Credentials` (the contents of an `nsc` `.creds` file,
not its path). With a server pool, keep auth strings and TLS option strings
alive through `.Closed`; an ordinary single attempt only borrows auth through
`.Ready` or `.Closed`. The client signs the server nonce locally and never sends
the seed to the server.

With NATS Server 2.15.4 or later, pass an ML-DSA user seed through the same
`NKey`, `User_JWT`, or `Credentials` API. Odin selects ML-DSA-44 (`SUPQ2`),
ML-DSA-65 (`SUPQ3`), or ML-DSA-87 (`SUPQ5`) from the seed. The server must
allow that algorithm. The external `sign` callback still accepts only Ed25519
signatures. ML-DSA authenticates the client; use TLS for transport encryption.

Pass `client = nats.Client_Options{...}` to either connect function to set the
client name, disable echo, or choose an inbox prefix. Credential and signature
callbacks run for each handshake and can supply fresh credentials or sign an
NKey/JWT challenge externally. Optional resolver and dialer callbacks run
synchronously on the event-loop thread; a custom dialer must honor the supplied
timeout and hand ownership of its connected socket to the client.

Without TLS, the client does not authenticate the server or encrypt traffic.
Passwords and tokens travel in plaintext. Use TLS outside loopback or another
protected transport.

## TLS

Pass `tls = nats.TLS_Options{server_name = "nats.example.net"}` to `nats.connect`.
The client verifies the server certificate against `server_name`, independently
of the dial address. Use the certificate's DNS name or an IP address listed in
its IP SAN. By default the client uses the system trust store; set `ca_file` to
a PEM CA bundle for a private CA.

The default NATS TLS mode reads the initial `INFO` in plaintext and then upgrades
the connection. Set `handshake_first = true` if the broker expects TLS before
`INFO`. The client requires TLS 1.2 or newer, sends `CONNECT` and its credentials
only after verification, and never falls back to plaintext. For mutual TLS, set
both `certificate_file` (PEM chain) and `private_key_file` (unencrypted PEM key).

To require hybrid post-quantum key exchange on TCP or WSS, use:

```odin
tls := nats.TLS_Options{
	server_name = "nats.example.net",
	require_x25519_mlkem768 = true,
}
```

Pass `tls = tls` to `connect` or `connect_urls`. This requires OpenSSL 3.5+
and a broker that supports TLS 1.3 with `X25519MLKEM768`. If either side lacks
support, the connection fails with `.TLS` instead of using classical key exchange.
With the option off, OpenSSL chooses from its default groups. This setting does
not change certificate verification or the NKey signature algorithm.

The package links against OpenSSL (`libssl` and `libcrypto`) and zlib even for
plaintext connections. TLS uses OpenSSL for the handshake and encryption, but
`nbio` still owns socket I/O. `connect` loads certificate files synchronously before dialing.
`close` aborts the connection without a TLS `close_notify`; flush first if the
server must process queued commands before closing.
