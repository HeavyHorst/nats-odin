# nats-odin

A native Core NATS client for Odin's `core:nbio`. The client implements the
[NATS wire protocol](https://docs.nats.io/reference/reference-protocols/nats-protocol);
it does not depend on Go or create its own thread.

The client supports publish (including a reply subject), callback subscriptions
(including wildcards and queue groups), unsubscribe, flush, server keepalives,
authentication, TLS, headers, request/reply, and automatic reconnect with server
discovery. The client supports TCP and binary WebSockets. The optional
`jetstream` package adds confirmed publishes, durable pull consumers, Key/Value,
and a bounded Object Store. The NATS service framework is not implemented.

## Using the client

Import the `nats` directory as an Odin package. See the
[integration example](tools/probe/integration.odin) for a two-connection exchange.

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

Receive and write buffers are reserved at connect. The client limits incoming
payloads to 1 MiB, outgoing payloads to the server-advertised limit and available
queue capacity, outstanding application writes to 2 MiB, and active subscriptions
to 1,024 per connection. Queue saturation returns `.Backpressure`; drive the
loop before retrying. The client reserves extra space for keepalive traffic.

Both connection APIs send a client heartbeat every 30 seconds by default and
wait up to 5 seconds for its `PONG`. If it does not arrive, the client drops the
socket and reconnects if enabled. Pass `heartbeat = nats.Heartbeat_Options{...}`
to change the interval and timeout; `interval = 0` disables client heartbeats.
The event loop must keep ticking while the connection is idle.

## Server pools and reconnect

```odin
err := nats.connect_urls(&connection, {"tls://nats-a.example.net", "tls://nats-b.example.net:4222"})
```

Use `nats://`, `tls://`, or a bare host, with an optional port (default 4222).
For WebSockets, use `ws://` or `wss://` (default ports 80 and 443) with an
optional path. Use one WebSocket scheme per pool. Set `Client_Options.compression`
to request per-message DEFLATE; a server can decline it. The decoder streams
inflated bytes into the NATS parser, so a compressed frame can carry several
deliveries. The normal per-delivery limit and the 2 MiB outbound frame limit
still apply. If the compressed message ends with invalid data, the connection
closes with `.Protocol`; callbacks already delivered from its valid prefix are
not rolled back. `proxy_path` overrides the upgrade path and query for a reverse
proxy on the same host; it does not open an HTTP CONNECT tunnel. The client uses [NRC's frame and masking
primitives](nats/wswire/README.md) and parses binary payloads as they arrive,
without buffering entire WebSocket frames.
IPv6 literals use brackets. Set credentials with `auth = ...`, not URL userinfo.
A `tls://` seed or explicit TLS options require TLS for the entire pool. By
default each configured target's host is checked against its certificate. IPs
discovered over a verified TLS connection inherit its DNS identity when it has
one; they still dial the advertised IP. Set `server_name` to require a common
identity instead. DNS and TLS setup are synchronous on the event-loop thread;
use IP endpoints to avoid DNS during retries.

`connect_urls` enables reconnect and discovery by default. The endpoint API
does the same when given `servers = ...` or explicit `Reconnect_Options`.
An endpoint-only `connect` with neither option retains its single-attempt
behavior. The client tries seeds in order at startup. After losing a live
connection it rotates through the pool, with up to 60 attempts per server by
default and a 2-second delay plus jitter at the end of each round. Set
`max_attempts = 0` to disable reconnect after reaching `.Ready`.

The pool holds up to 32 targets. The client learns `connect_urls` from startup
and asynchronous `INFO` messages, keeping configured seeds even when they are
not advertised. With TLS, only encrypted advertisements are used; the initial
cleartext `INFO` in INFO-first mode cannot add targets. Use discovery only with
trusted brokers, or set `no_discovery = true` in `Reconnect_Options`.

During recovery, new publishes are copied into a buffer capped just below
1 MiB. A full buffer returns `.Backpressure`. Subscriptions are restored before
buffered publishes are sent in order. `subscribe`, `unsubscribe`, and `flush`
require `.Ready`. A flush outstanding on the lost socket fails; writes queued
on that socket are not replayed because the broker may already have received
them. Reconnect does not guarantee delivery across an outage.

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
`.Ready` or `.Closed`. The client signs the server nonce with Odin's Ed25519 package;
the seed is not sent to the server.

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

The package links against OpenSSL (`libssl` and `libcrypto`) and zlib even for
plaintext connections. TLS uses OpenSSL for the handshake and encryption, but
`nbio` still owns socket I/O. `connect` loads certificate files synchronously before dialing.
`close` aborts the connection without a TLS `close_notify`; flush first if the
server must process queued commands before closing.

## JetStream

Import `jetstream` alongside `nats` and use the same connection and event loop.
The package supports creation, update, info, deletion and paged listings for
streams and durable pull consumers, plus account info. Use `stream_get_message`
to read by sequence or last matching subject, `stream_delete_message` to
delete by sequence, and `stream_purge` to remove all messages or only matching
ones. Stream and consumer updates send replacement configurations, not
patches. Use them only for settings the respective config type can represent.

For `stream_list` and `consumer_list`, check `missing` and `offline` before
treating a short or empty page as the end. A name can appear both in the
results and in the diagnostics, so don't add their counts to compute the
next offset. Retry an incomplete page or look up affected entries individually.

Use `stream_list_names`, `stream_list_all`, `consumer_list_names`, or
`consumer_list_all` to walk all pages under one deadline. Entries are borrowed
during the callback. The walk is not a snapshot, and an error can follow
entries already delivered. An incomplete detail page stops the walk; use
`management_list_cancel` to stop it yourself.

The broker sets the page size. The automatic detail walkers accept up to 4 MiB
per active reply, including headers. The name walkers and single-page APIs
keep the Core limit of 1 MiB. The limit is chosen when Core accepts the frame
header; an oversized frame closes the connection with `.Protocol`. Changing
the offset does not lower the page size. If detail pages are too large, list
names and look up individual entries. Pass `filter = "orders.eu"` to list
streams for a subject without fetching unrelated configurations.

`consumer_pause` takes an absolute `time.Time`; the broker uses its wall clock
to decide when delivery resumes. `consumer_resume` clears the pause. Neither
operation replaces the rest of the consumer configuration.

`consumer_create_or_update` applies the same replacement configuration to a
durable pull consumer whether or not it exists. With a literal filter such as
`orders.eu`, it uses `CONSUMER.CREATE.<stream>.<consumer>.orders.eu` under the
selected API prefix, so publish permissions can be scoped to that filter.
Wildcard or absent filters still use the endpoint without the filter suffix.
`consumer_create` and `consumer_update` keep that unsuffixed endpoint by
default, including with a literal filter. Set `filter_endpoint = true` in
`Consumer_Config` to require the scoped endpoint; this needs one literal filter.
Long API subjects and reply inboxes can produce a `PUB` line over 1,024 bytes.
This fits the broker default of 4,096 bytes. If you lower `max_control_line`,
allow enough room for the whole line or the broker can reject it and close
the connection.
`stream_update` and `stream_create_or_update` require an explicit
`num_replicas`; read it from `stream_info` to retain the replication factor.
Upsert attempts CREATE only after the broker reports that UPDATE could not
find the stream. Both requests share one deadline. The default API prefix is
`$JS.API`.
Stream create, update, and upsert use a 384 KiB budget for the estimated size
of the configuration in the broker's JSON reply, including escaping. An
oversized configuration returns `Payload_Too_Large` before sending a request.
There is no fixed subject-count limit. The budget leaves room for repeated
configuration fields but does not bound broker-generated reply data.

`stream_info` can return deleted sequences and one page of counts for a subject
filter. Use `stream_list_subjects` to visit counts across all pages under one
deadline. Pass `>` for all subjects. Subject strings are borrowed, and a
later page can fail after earlier callbacks have run. The traversal is not a
snapshot: concurrent writes can change counts or cause misses or duplicates.
The broker controls page size. Core accepts up to 4 MiB per reply frame while
the request is active. If the frame header arrives after the deadline, the
normal 1 MiB limit applies. Exceeding the applicable limit closes the connection
with `.Protocol`. A frame admitted before the deadline is read to completion
even if the request times out; its late reply is not delivered. Narrow the filter
for very large streams.
Use `stream_get_message` with `next_by_subject` to find the first match at or after
`sequence`. Set `direct = true` to use Direct Get on an enabled stream; a
replica may serve stale results, and its response includes broker metadata
headers. `stream_purge` with `sequence` removes matches strictly before that
sequence and cannot be combined with `keep`.

Use `publish` for one asynchronous, confirmed publish. To limit how many ACKs
are outstanding, open a group with `publish_group_open`, then use
`publish_group_send`. A full group returns `.Backpressure` without sending;
`publish_group_pending` reports the number still awaiting a result. Call
`publish_group_finish` after the last submission to seal the group and get one
completion callback after all per-message callbacks, including failures. Keep
the group at a stable address on the connection's event loop until completion.
Use `publish_group_when_idle` for the same notification without sealing the
group. The callback may run inline. While an idle notification is pending,
another registration or a call to `publish_group_finish` returns `.Invalid_State`.

Use `publish_group_when_writable` to wait without blocking for a free group
slot. One waiter per group is allowed. Keep the unsent message and retry in
the callback: a successful notification does not reserve the slot or guarantee
that Core can accept the send. The wait has its own deadline, separate from
the later ACK timeout. Finish and cleanup cancel a pending wait; connection
loss ends it without carrying it into the next session.

Both publish calls accept `conditions` for an expected last stream sequence,
subject sequence or message ID, and a per-message TTL of at least one second. Set a
sequence explicitly to zero to assert no previous message. The stream must
enable message TTL for the TTL to take effect.
Use `last_subject` with `last_subject_sequence` to check the newest message
matching a subject filter, including `*` or `>`.
`Publish_Retry` controls retries on protocol-level No Responders; by default
there are two retries 250 ms apart under the original deadline. A timeout or
lost ACK is not retried. The connection retains at most 2 MiB of retry data;
an over-budget publish returns `.Backpressure` before sending.
`publish_group_cleanup` cancels pending ACK waits for
one group without undoing any accepted publishes. Use `stream_name_by_subject`
to get the first matching stream in broker order.

Use `ordered_consume` for a continuous, ACK-free pull with a temporary broker
consumer. Use `ordered_fetch` for one batch (`batch = 1` for one message), or
`ordered_fetch_no_wait` to take only available messages. Both one-shot calls
report the number of messages delivered to the callback. Set `max_bytes` on
these calls or the equivalent cursor Fetch calls to limit broker delivery by
wire bytes as well as count. Recovery uses the remaining byte and count budgets.
Completion is `.Filled` when either limit is reached, `.Exhausted` when the
broker ends the pull short of both limits, or `.Failed` for an error.
Existing calls can omit `max_bytes`; explicitly typed procedure values need
the new signature. One timeout covers consumer creation, pulls, and recovery.
`ordered_consume` reports only an error on completion. It
normally starts a fresh timeout for each pull; during recovery the first pull
shares the recovery deadline. All three calls return an `Ordered_ID` for
`ordered_stop`. Cleanup is best-effort: on completion the client attempts to
delete the temporary consumer only if the connection is ready. A consumer
left behind during a disconnect can remain until its broker inactivity
timeout (five minutes).

All three calls accept a subject filter, headers-only delivery, and an initial
policy: `.By_Start_Sequence` (default, inclusive; zero starts at the first
available message), `.All`, `.Last`, `.New`, `.Last_Per_Subject`, or
`.By_Start_Time`. With `.By_Start_Time`, the broker uses `start_time` to find
the starting sequence at creation. A future time does not delay delivery:
messages published after creation can arrive before that time. With no
filter, `.Last_Per_Subject` uses `>`.

If the consumer disappears, Core reconnects, or the client detects a delivery
gap, it recreates the consumer. An explicit `409 Leadership Change` also
triggers recovery if received; Ordered uses a single-replica consumer, so
this is not a guarantee of a Raft notification on broker failover. After a delivery it resumes
at the next stream sequence and can only replay messages still in the stream.
Before the first delivery, `.Last` and `.New` retain the boundary from a confirmed CREATE;
`.Last_Per_Subject` can select a fresh set of last messages if recreated before
the first delivery. After a delivery, `.Last_Per_Subject` reports the recovery
error rather than replaying older values. Standalone fetches have separate
cursors. Use `Ordered_Cursor` with `ordered_cursor_fetch` or `ordered_cursor_next`
to keep the position across calls. Cursors reject `.Last_Per_Subject`, which
cannot be resumed by sequence without changing the broker's original selection.
Set `max_reset_attempts` to cap consecutive recoveries with no delivery.
The broker rejects this ACK-free consumer on WorkQueue streams and its
single replica on replicated Interest streams.

For bounded prefetch across `Next` calls, use `ordered_messages_start` with a
`Messages` handle whose `consumer` field is empty. The iterator reuses one
ephemeral until recovery is needed. It delivers validated, unread messages
from its buffer before recreating the consumer. With `.Last_Per_Subject`, it
does not recreate the consumer: after delivering any buffered messages, the
iterator reports the error and closes. Start a new iterator if you want a
fresh selection. See the
[consumer guide](jetstream/consumers.md#persistent-ordered-messages) for
supported start policies and cleanup rules.

### Domains and API prefixes

Use `js.route_domain("HUB")` for `$JS.HUB.API`, or
`js.route_prefix("fromA")` for a broker-configured API alias. Both return a
copyable `Route` and a validation error. A prefix can be up to 128 bytes after
removing one optional trailing dot. The zero route and `$JS.API` are equivalent.
Pass `route = hub` to `account_info`, `stream_info`, `fetch`, or `bucket_open`
to select the endpoint for that call. A `Bucket` retains the route for reads,
writes, watches and cleanup. A missing route never falls back to `$JS.API`.

For opt-in API tracing, pass a route from `route_with_client_trace` with
`Client_Trace` hooks. Use `{}` as the input route for `$JS.API`. The hooks see
the routed request subject, raw request and reply payloads, and the raw reply
header block, including broker API error replies. A request event means Core
accepted it for sending, not that the broker received it. Best-effort cleanup
that can outlive an operation traces only the request, not its late reply.
Core traffic, publishes, pulls, and acknowledgments are not traced. Hooks run
inline: treat their arguments as read-only borrows, do not call back into the
client, and keep the hook data alive while operations or bucket handles can
still use it.

An API import needs a streaming service response for pull batches and a
separate service route for any broker ACK subjects the consumer uses. KV writes
through `fromA` additionally need `fromA.$KV.>` routed to `$KV.>` in the
target account. Ordinary publishes still use the caller's subject; ACKs and
inboxes are never prefixed. Across a streaming account import, the tested
brokers treat a headerless empty message as the end of the response mapping:
use a non-empty payload, a header, or single-message pulls if such messages are
possible. External KV origins specify an API prefix or domain in the origin
configuration.

Object Store bucket APIs also accept `route`. The bucket handle retains it for
reads, watches, link resolution and cleanup. Data publishes still use the
unprefixed `$O` subjects: configure the broker to route them to the intended
bucket. An API prefix alone cannot distinguish identical data subjects.

Use `fetch` for one broker request for up to 1,024 messages, or `fetch_no_wait`
for messages immediately available. `next` and `next_no_wait` use a batch of
one. Each message callback borrows its payload, headers and ACK subject. Copy
the ACK subject if you plan to acknowledge the message after the callback.
There is no internal batch buffer. The completion callback runs exactly once
after a successful start and reports how many messages were delivered, even if
the pull expires, is cancelled, or loses its connection. Set `max_bytes` to
bound a batch by broker-accounted message bytes as well as message count.
`.Exhausted` is normal for incomplete No-Wait pulls or when the next message
does not fit the remaining byte budget. `.Failed` carries transport or broker details.
This client supports byte-limited pulls on NATS Server releases 2.11.9 and
newer. The client checks the connected Core peer's advertised version. If that
peer routes the pull to other JetStream nodes, those nodes must also meet the
support floor. Unlimited pulls skip the version check.
Use `fetch_until` for an absolute monotonic deadline.

For a waiting pull, set `idle_heartbeat` to detect inactivity even when Core
is still connected. The interval must be strictly less than half the broker's
round expiry; zero (the default) disables the check. Two intervals without an
idle heartbeat or valid delivery end the round with `Client_Error.No_Heartbeat`.
After a terminal byte-limit `409`, only the hard local deadline applies while
the client waits for deliveries already counted by the broker. The broker can
also drop heartbeat-enabled requests when `MaxWaiting` is full, so this error
does not diagnose the cause.

`cancel_fetch` stops local delivery; the broker may already have sent messages
that will be redelivered if they are not acknowledged. Reconnect neither
replays an outstanding `fetch` nor retries a publish that lost its PubAck. If the
outcome of a publish is unknown, retry with the same message ID within the
stream's deduplication window. `ack`, `nak`, `nak_with_delay`, `in_progress`
and `term` only queue writes; use `ack_confirmed` to wait for the broker's
reply. Delivery is at-least-once.

Use `consume` for continuous callback delivery from an existing pull consumer.
It renews after confirmed broker expiry. If transport loss interrupts a pull,
it issues a fresh pull when Core reconnects. A local round timeout, terminal
close, or terminal broker status (such as `409 Server Shutdown`, which may
arrive before transport loss during a graceful restart) ends consumption.
`consume` and the `Messages` iterator replace a pull after a missed heartbeat
or `409 Leadership Change` without forcing a Core reconnect. Ordinary one-shot
Fetch and Next still report those errors.
Acknowledge messages as with `fetch`; call `consume_stop` to stop local delivery
without deleting the consumer, including while waiting for reconnect.

Initialize `Messages` with a connection, stream and consumer, then call
`messages_next` for one borrowed message at a time. The iterator prefetches
between calls. Use `messages_start` to choose the message and byte limits and
refill thresholds. Call `messages_stop` to cancel and discard the buffer, or
`messages_drain` to keep the buffered messages without issuing another pull.
See [the consumer guide](jetstream/consumers.md) for callback and lifetime rules.

For durable push delivery, call `push_start` with a dedicated Core delivery
subject and the same `Consumer_Config` you use to create the consumer. Start
the binding before creating a new consumer. Keep the `Push_Binding` at a
stable address until `push_stop` succeeds or the connection closes. Stopping
the binding does not delete the consumer. Use the JetStream ACK helpers for
data messages; the binding handles control frames separately.

Set `idle_heartbeat` to at least 100 ms to monitor the binding. While
connected, two intervals with neither data nor a heartbeat or flow-control
frame report `.Timeout` once per outage without stopping the subscription.
Activity or reconnect resets the watchdog. With `flow_control` enabled, the
binding sends empty replies to broker flow-control requests, including the
reply subject repeated in a stalled heartbeat. If you restrict publish
permissions, allow the broker's `$JS.FC.>` reply subjects.

Set `deliver_group` to share a push consumer among competing workers. Each
worker binds with the same delivery subject and group. As with Go's JetStream
queue subscriptions, leave `idle_heartbeat` and `flow_control` unset for groups.
For an existing durable, use `push_bind` with its stream, consumer name and
expected group (empty for an ungrouped consumer). It looks up the durable and
uses the broker's delivery subject and heartbeat settings. A mismatch is
reported via the bind callback without subscribing. The check is not atomic
with subscription; serialize config changes and ungrouped binds. Success means
the client queued `SUB`, not that the broker accepted it. Subscription permission
errors are reported through `nats.set_server_error_handler`. Reconnect replays
the subscription without rechecking the durable or whether another worker bound
to it while offline. `push_start` remains unchecked for subscribing before
consumer creation.
Preserve `deliver_group` on update and upsert, and create a new durable to switch
groups. NATS Server 2.15.3 can accept a group change but keep waiting for
subscribers in the old group.

### Key/Value

Use `bucket_create` or `bucket_open` to obtain a copyable `Bucket`, then pass it
and your connection to `put`, `get`, `get_revision`, `create`, `update`,
`delete_key`, or `purge`. Revisions are JetStream stream sequences. `create`
requires an absent or deleted key; `update` requires the expected revision.
`create` returns `.Key_Exists` only if its lookup sees a live value. If a
conflicting revision disappears or changes before the retry, it returns
`.Revision_Mismatch` instead.
`update` with revision zero performs CAS against an absent key, like Go's
`Update(..., 0)`. Unlike `create`, it does not retry against a delete marker.
`delete_key` and `purge` can also take an expected revision. Both leave a marker,
but only `purge` removes the key's prior revisions. `get` returns `.Key_Deleted`
with the marker's revision, distinct from `.Key_Not_Found` and an empty value.
`bucket_delete` permanently deletes the `KV_<name>` stream and its values.
Use `bucket_status` to read the current settings and stored message counts.
Its `storage`, `max_bytes`, and `max_value_size` fields report the broker's
actual limits, including headers in the message-size limit.
`bucket_list_names` and `bucket_list` stream names and statuses across broker
pages under one deadline. Entries are borrowed, and the list is not a snapshot.
`bucket_update` and `bucket_create_or_update` replace the exposed bucket
limits while preserving omitted advanced options and the broker's other stream
settings. Description, replicas, placement, republish, S2 compression, and
metadata are configurable. A positive bucket TTL
can shorten the existing duplicate window. Storage is immutable: pass the
existing storage type when updating a bucket. Use the returned handle or
reopen the bucket; old handles retain their cached value-size limit and read
mode. Lowering limits can discard revisions. Serialize configuration changes
and deletion against these operations; JetStream does not offer conditional
stream updates.

All operations take a timeout; `create` uses one deadline for its conditional
publish, marker lookup and conditional retry. Writes return the acknowledged
revision. `put_string` stores the string's bytes, including any embedded NUL,
and uses the same byte limits as `put`. A timeout or disconnect can leave a
write's outcome unknown. Values, timestamps, and error descriptions in callbacks
are borrowed; copy them to retain them. Start errors never invoke a callback.
Core publish permission violations are reported through
`nats.set_server_error_handler`; a request with no correlated reply still
expires at its deadline.

Buckets can use file or memory storage, 1–64 retained revisions per key, and a
bucket TTL.

Odin KV accepts keys up to 512 bytes and writes values up to 512 KiB. With
`max_value_size` unset, Odin configures the bucket's message limit to 512 KiB
plus 320 bytes for headers. An explicit `max_value_size` (320 bytes to 512 KiB)
counts the value and stored headers together, so a conditional write can carry
less value data than that setting. The broker's `max_payload` also applies.

The Go client has no separate KV key length cap; the key is part of a NATS
subject and must fit in the broker's protocol line. Go's `MaxValueSize`
defaults to no bucket-level limit, though the broker still limits each publish
(`max_payload` defaults to 1 MiB, including headers). In a shared bucket, keep
Go-written keys within 512 bytes and values within 512 KiB for Odin compatibility.
A bucket message limit can constrain writes from both clients, but it does not
limit key length. Larger values may fit a Go publish but exceed Odin's 1 MiB
receive limit when returned as base64 inside a `STREAM.MSG.GET` JSON response.

Set `allow_msg_ttl` or a positive `limit_marker_ttl` to opt in to `ttl` on
`create` and `purge`. The latter expires the purge marker, not the purged value.
Write TTLs must be at least one second; fractional seconds are accepted and
sent without rounding, as in nats.go v1.47.0. Servers 2.11.9 and 2.15.3 truncate
them to whole seconds for expiration. The broker may extend a shorter
write TTL to `limit_marker_ttl` when history is greater than one. An expiry
marker is reported as a purge. TTL configuration requires broker support.
`kv_purge_deletes` trims history behind observed delete/purge markers and
removes markers older than its threshold (default 30 minutes; negative means
all). A newer write on the same key is preserved; the cleanup is not atomic.

Use `bucket_create` with `mirror` or `sources`. A mirror reads and watches its
copy and sends writes to its writable origin; replication
can lag the acknowledged write. A sourced bucket rewrites imported keys under
its own prefix and accepts local writes. Create and upsert of a missing bucket
accept mirror or source topology. On update, omit `sources` to retain the
current list, supply a nonempty list to replace it, or set `clear_sources` to
remove all source links. Updating the source list does not itself purge entries;
incoming replication can still apply retention limits or roll up prior revisions
of the same key. An existing mirror's topology cannot be changed. Chained origins
and key-preserving mirror transforms are supported, including filter-only transforms.
`KV_Origin.external` or `domain` selects an external origin;
use the default destination route. Configure the broker routes and allow
`STREAM.INFO` for every origin, plus a publish route for external mirror writes.
Cycles, chains with multiple external API hops, named origin consumers, and
arbitrary key renaming are rejected.
Opening an existing bucket rejects stream-level input subject transforms and positive
message limits below 320 bytes, the reserve for write headers.
Odin-created buckets use bounded JSON reads. Opening buckets without a small
message bound (including default Go buckets) requires `allow_direct` and uses
Direct Get. A miss or a response from a mirror is checked with Stream Message
Get on the requested stream; permissions must allow that request as well.
In a cluster a Direct Get may read a replica; CAS still runs at the broker.
Stored messages over the value limit are unsupported; a Direct Get
reply or Watch delivery that exceeds the core 1 MiB frame limit can close the connection.

Keys are limited to 512 bytes and must be literal subjects without empty tokens.
`kv_watch` delivers the latest revision per matching key, signals catch-up via
`on_snapshot`, and continues with live changes. Use `include_history` to include
earlier revisions, or `updates_only` to receive only new revisions after the
ready signal. `ignore_deletes` and `headers_only` can reduce what is delivered.
Watch and `kv_list_keys` accept bucket-relative wildcard filters; omit filters
for all keys. Duplicate and overlapping filters are rejected.

`kv_list_keys` streams names without reading values. It excludes delete markers
and emits each key at most once per listing. Pass `KV_Key_Options` to include
historical live revisions or resume from an inclusive revision. With history,
a key can appear even if its latest revision is a delete marker. Resume takes
precedence over the default latest-per-key policy and `include_history`.
`kv_history` streams retained revisions for one literal key. Set `headers_only`
to omit values, `ignore_deletes` to skip delete and purge markers, or
`resume_from_revision` to start at an inclusive revision. If no entry matches,
history completes with `.Key_Not_Found`. History and key listing use a single
deadline for setup and delivery across all batches. It does not interrupt a
callback already running: the final callback may return after the deadline and
the scan can still succeed. Catch-up is not a transactional snapshot:
concurrent writes or expiration can change which entries appear before the
boundary.

Entry data is borrowed during the callback; timestamps are Unix nanoseconds.
For watch and history, `delta` is the broker's pending count at delivery,
including entries the client may filter out. Watches and history that retrieve
values use single-message pulls with a custom API prefix to avoid the account
import limit for empty values.
Call `kv_stop` on the same connection and event-loop thread to finish with
`.Cancelled`. By default, a disconnect ends the watch with an error. Enable
`auto_recover` to recreate the consumer after reconnect or consumer loss and
continue without replaying delivered revisions. Only retained revisions can
be recovered; the snapshot signal is not sent twice. Each recovery has its own
timeout. An explicit `409 Leadership Change` can trigger recovery on the same
connection. Ambiguous pull timeouts still end the watch. Keep the connection
alive until its terminal callback.
The client attempts to delete its temporary broker consumer on completion,
with broker inactivity expiry as a fallback.
Set `resume_from_revision` to watch from an inclusive revision instead of
receiving the latest revision per key. It also takes precedence over
`include_history` or `updates_only`; combining history and updates-only remains
invalid. Odin sends `on_snapshot` after catch-up, including for updates-only
setup; Go omits its nil sentinel for updates-only watches.

The KV interop suite checks these policies against pinned nats.go v1.47.0 in
both directions. An optional Hegel test generates Put/Delete/Purge programs,
history caps, filters and resume boundaries, then compares key listing and
watch results with an independent retained-revision model. It needs the NRC
Odin bindings and libhegel 0.47.1, and starts a disposable loopback broker
on `NATS_PORT` (default 5210):

```sh
NRC_ROOT=/path/to/nrc bash tools/hegel/run-kv.sh
```

### Object Store

Use `object_bucket_create` or `object_bucket_open` to obtain a copyable handle.
`object_put`, `object_get`, `object_info`, and `object_delete` operate on the
same chunk and metadata subjects as the Go client. Reads verify SHA-256 before
returning data. `object_bucket_open` also accepts read-only local mirrors of
ordinary Object Store buckets with one full `$O.<origin>.>` to
`$O.<mirror>.>` rewrite. Info, Get, List, and Watch use the local mirror and
return the origin bucket in the metadata. Open needs `STREAM.INFO` on both
streams. Bucket status and bucket discovery still exclude mirrors. Writes and
bucket mutations through the Object Store API are rejected for mirrors. Mirror
chains and external mirrors are not supported.
Non-empty reads require NATS Server 2.11.9 or newer. Buffered
Put/Get have limits of 8 MiB per operation and 1,024 chunks. Chunks are limited
to 512 KiB in both buffered and streaming APIs. Callback results are borrowed.
Pass `meta = Object_Meta{...}` to `object_put` to set description, headers and
user metadata at commit; the optional metadata name must match the object name.
Inputs are copied before the operation starts. `object_get` and
`object_get_stream` accept `show_deleted` to return an ordinary tombstone's
empty value. A deleted link can still resolve its live target with this option;
the option is not propagated to deleted targets, matching Go.

`object_put_stream` takes `Object_Meta` and a source callback. It lends the
source a chunk buffer and expects `(byte_count, eof, success)`. Short reads and
EOF with or without final bytes are supported; zero bytes without EOF fails
with `Source_Error`. Each chunk is acknowledged before requesting more bytes.
`object_get_stream` delivers each chunk to a sink callback; returning false
stops the read with `Sink_Error`. Source, sink and completion share one user
data pointer and run on the connection loop: do not block or tick it inside
them. Streams use bounded chunk memory, with total size limited by platform
`int` and the wire's u32 chunk count rather than the buffered API's limits.
One timeout covers metadata lookup, link resolution and all chunks.

Streaming sinks receive bytes before the final digest check. Only successful
completion confirms the count, size and SHA-256; a failed read may already have
delivered bytes. Write to a temporary destination and commit it after success
when partial output must not be visible. The completion result has metadata
but no byte slice. Use `object_cancel` with the `_cancellable` streaming or file
variants to stop a transfer. Cancellation cannot undo a publish already sent.
File helpers run I/O off the event loop. Get replaces the destination only
after verification; cancellation leaves it untouched if it wins before the worker
claims the final rename. The worker may finish a syscall after the cancellation
callback. String helpers have the same size limit as buffered Put/Get.

`object_add_link` takes a target `Object_Info` snapshot, and
`object_add_bucket_link` takes a bucket handle. Both publish only metadata under
`options.link`, with no chunks. The target name is bucket-relative and follows
later replacements, not a pinned revision. Deleted targets and targets that
are links are rejected before starting. As in Go, an existing link (including
a deleted link) can be replaced, but a normal object or its tombstone causes
`Name_Exists`. The destination metadata write uses CAS.

Get resolves object links within or across compatible buckets, returning the
target's metadata. It follows at most 16 links under the original deadline;
cycles and longer chains return `Link_Limit`. Get on a bucket link returns
`Bucket_Link`; open that bucket explicitly. Info, List and Watch return the
link itself. Delete tombstones only the named link, never its target. Metadata
updates and renames preserve link options. Link creation uses the supplied
snapshot without checking that its target still exists, matching Go.

Buckets support file or memory storage and optional `ttl`. TTL applies to each
stream record, not atomically to an entire object: a slow upload can outlive
its earliest chunks, and reads can fail during expiration, as in Go. Leave TTL
unset on updates to retain it; explicit zero disables it. Status reports the
current TTL. Other eviction settings that can discard chunks remain unsupported.

`object_bucket_status` reads the broker's settings and storage usage (including
chunks and metadata). `object_bucket_list_names` and `object_bucket_list` page
through stream names, then check each candidate with `STREAM.INFO`. One deadline
covers all broker requests; it does not interrupt an entry callback. The
listing skips incompatible buckets and buckets deleted between lookup steps.
An incomplete broker page ends the listing with an error. Results are not
snapshots, and entries are borrowed for the duration of the callback.
Name pages are smaller than detailed stream pages, but Core's 1 MiB receive
limit still applies. A page with many long, JSON-escaped names of matching
non-bucket streams can exceed it before the client filters those names out.

`object_bucket_delete` checks `STREAM.INFO.OBJ_<name>` before sending
`STREAM.DELETE.OBJ_<name>` to avoid deleting a mirror. Roles that previously
allowed only the DELETE subject must also allow INFO to use this helper.
Use `stream_delete` with the full stream name to delete directly when that
is intentional, including when removing a mirror.

`object_bucket_update` and `object_bucket_create_or_update` change the bucket
description and any supplied limits, replicas, placement, compression, or
metadata. Pass the bucket's existing storage type. Zero `max_bytes` and
`num_replicas` retain existing values on update; use `-1` for an unlimited byte
cap. A positive cap below the reported usage is rejected. An empty description
clears it. Omitted advanced settings and other stream settings are preserved.
`compressed` reports the configured setting. On NATS Server 2.11.9 and 2.15.3,
a compression update does not take effect until the file store reopens.
Upsert creates only when the broker reports that the stream does not exist;
lookup and mutation share a deadline.

`object_bucket_seal` permanently blocks object writes. A sealed bucket still
supports reads, listing, and watch; status reports `sealed`. Sealing it again
succeeds without an update. Odin's bucket update and upsert reject sealed
buckets. A caller with permission can still delete the entire bucket.

Wait for object writes to finish before sealing, including writes from other
clients. Seal can interrupt a Put between chunks and metadata or a Rename
between its two writes. INFO and UPDATE share one deadline. If UPDATE may have
been sent but no valid reply arrives, read fresh status before retrying.

Serialize configuration changes, deletion, and recreation of the same bucket
with sealing and with in-flight object operations, including across clients.
The broker does not provide a conditional stream update. Reopen a recreated
bucket before using it. Odin's conditional writes protect a single
metadata revision; Go's mutations do not use the same conflict checks.

`object_update_meta` replaces the description, headers, and user metadata
without writing chunks. Pass a different name to rename within the bucket.
All strings must be valid UTF-8. Object Put and UpdateMeta encode control
characters in header and metadata keys as JSON escapes and preserve non-ASCII
keys. Invalid UTF-8 fails before the operation starts.
Rename first conditionally writes the target, then conditionally tombstones
the source. Both names can be visible in between. The callback reports each
write separately: `Not_Sent` means the publish was never submitted; `Rejected`
means the broker refused it; `Unconfirmed` means no valid reply established
the outcome. `Confirmed` gives the revision the broker acknowledged, not
necessarily the current revision. The old name remains visible to readers
that request tombstones.

Serialize Go mutations on both names with an Odin rename. A Go writer that
already read the old metadata may purge chunks the target still uses. After a
partial or unconfirmed result, read both names before retrying. If both live
names reference the same chunks, resolve that alias before using Go `Delete`
or a replacing `Put` on either name, even after the Odin callback returns.

Replacing or deleting an object retains its previous chunks: a second name
may still refer to them after a Go rename.
Repeated changes can fill the bucket's `max_bytes` limit; deleting the entire
bucket reclaims its storage.

`object_list` emits metadata at most once per object name and omits deleted
objects by default. Concurrent writes can change what the listing sees. An empty
listing succeeds. `object_watch` emits an initial
snapshot, calls `on_snapshot` once, and then reports live updates. It can start
with retained history or report only new updates. To restart from a saved
position, set `resume_from_revision` to the first stream revision to include.
A nonzero revision overrides the history or updates-only start policy. This
option is an Odin extension for Object Store: nats.go v1.47.0 ignores
`ResumeFromRevision` on Object Store watches. Watch includes tombstones
unless `ignore_deletes` is set. Neither operation reads chunks or follows links.
Use `modified_unix_ns` for the broker timestamp and copy callback data if needed
after the callback returns.

With `auto_recover`, Watch resumes after its last observed stream revision when
the connection reconnects or a pull reports `409 Leadership Change`. Replay can
include only metadata the broker still retains; a replacement or deletion can
roll up earlier revisions. An initial snapshot that spans recovery is not a
point-in-time view. Keep the connection alive until `on_done`; use
`object_scan_stop` to stop a list or watch. If consumer creation is pending,
stop completes on the CREATE reply, deadline, or connection loss. Cleanup is
best effort and requires a ready connection. If the outcome is unknown, the
broker can retain the consumer until its inactivity timeout.
Watch's `timeout` bounds creation and recovery setup; each pull has a separate
deadline.

`bash tools/verify.sh object` exercises wire replies, both Go interoperability
directions, streaming beyond 8 MiB, source/sink failures, checksum rejection,
link collisions and cycles, safe deletion, and memory/TTL settings. It runs
against the broker selected with `NATS_SERVER` (tested with 2.11.9 and 2.15.3).
For generated binary payloads, chunk sizes, short reads and EOF conventions:

```sh
NRC_ROOT=/path/to/nrc bash tools/hegel/object/run.sh
```

## Test and benchmark

Tested on Linux x86-64 with Odin `dev-2026-10-nightly:84bc3fc`. The scripts start
and stop a `nats-server` bound to loopback. Set `NATS_SERVER` if it is not on your
`PATH` or `NATS_PORT` if port 4422 is busy.

```sh
bash tools/verify.sh test
bash tools/verify.sh auth
bash tools/verify.sh tls
bash tools/verify.sh reconnect
bash tools/verify.sh heartbeat
bash tools/verify.sh permissions
bash tools/verify.sh core
bash tools/verify.sh ws
bash tools/verify.sh wss
bash tools/ws-probe/verify-burst.sh
bash tools/verify.sh jetstream
bash tools/verify.sh jetstream-replicas
bash tools/verify.sh kv
bash tools/verify-kv-topology.sh
bash tools/verify-route.sh
bash tools/verify.sh object
bash tools/verify-object-permissions.sh
bash tools/verify-object-route.sh
bash tools/verify.sh bench
```

The auth suite needs Go. It generates temporary credentials using the upstream
NATS libraries and tests acceptance and rejection against a real broker.

The JetStream suite needs Go and Python 3. It exercises batch completion, timeouts,
redelivery, Odin/Go interoperability, and durable progress across a restart of
the local broker with a temporary file store. The replica suite uses six
consecutive ports starting at `NATS_PORT`.

The KV suite needs Go and tests both directions of interoperability, revision
races, tombstones, limits, deadlines, and persistence across broker restart.

The TLS suite needs the `openssl` CLI. It generates a temporary CA and server
and client certificates, then tests INFO-first, TLS-first, mutual TLS, and
rejection of invalid peers and plaintext fallback.

The reconnect suite stops real loopback brokers to exercise failover over TCP
and TLS and to check discovery with a two-node NATS cluster. It also needs the
`openssl` CLI and uses the four ports following `NATS_PORT`.

The heartbeat suite uses Python 3 to relay traffic to a local broker, then
drops traffic without closing the socket. It checks that an idle client
reconnects and that a heartbeat PONG cannot complete a pending flush.

The benchmark needs Go and builds `nats.go` v1.47.0 as a separate executable.
Both clients publish to their own subscription on one connection and wait for
delivery and a server flush after each batch of 256. Each payload size has a
warm-up batch and five measured rounds of 102,400 messages. Output is CSV;
the last column is the mean batch duration for the round, not individual message
latency. Set `SERVER_CPUS` and `CLIENT_CPUS` to pin the processes with `taskset`.
These measurements describe local loopback, not maximum broker throughput.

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
