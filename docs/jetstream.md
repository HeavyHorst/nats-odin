# JetStream

Import `jetstream` alongside `nats` and use the same connection and event loop.

| I want to… | Start here |
| --- | --- |
| Manage streams and consumers | [Management](#stream-and-consumer-management) |
| Publish and wait for broker confirmation | [Confirmed publishing](#confirmed-publishing) |
| Choose how to receive messages | [Pull](#pull-consumers) · [Push](#push-consumers) · [Ordered](#ordered-consumers) |
| Select or trace an API route | [Domains and API prefixes](#domains-and-api-prefixes) |

See the [consumer guide](../jetstream/consumers.md) for callback and lifetime details.

## Stream and consumer management

The package supports creation, update, info, deletion and paged listings for
streams and durable pull consumers, plus account info. Use `stream_get_message`
to read by sequence or last matching subject, `stream_delete_message` to
delete by sequence, and `stream_purge` to remove all messages or only matching
ones. Stream and consumer updates send replacement configurations, not
patches. Use them only for settings the respective config type can represent.

### Listing and pagination

For `stream_list` and `consumer_list`, check `missing` and `offline` before
treating a short or empty page as the end. A name can appear both in the
results and in the diagnostics, so don't add their counts to compute the
next offset. Retry an incomplete page or look up affected entries individually.

Use `stream_list_names`, `stream_list_all`, `consumer_list_names`, or
`consumer_list_all` to walk all pages under one deadline. Entries are borrowed
during the callback. The walk is not a snapshot, and an error can follow
entries already delivered. An incomplete detail page stops the walk; use
`management_list_cancel` to stop it yourself.

The broker sets the page size. The automatic detail walkers accept the larger
of 4 MiB and `max_in_payload` per active reply, including headers. The name walkers
and single-page APIs use the [Core limit](core.md#per-connection-limits) (default
1 MiB). The limit is chosen when Core accepts the frame
header; an oversized frame closes the connection with `.Protocol`. Changing
the offset does not lower the page size. If detail pages are too large, list
names and look up individual entries. Pass `filter = "orders.eu"` to list
streams for a subject without fetching unrelated configurations.

### Pause, reset and configure consumers

`consumer_pause` takes an absolute `time.Time`; the broker uses its wall clock
to decide when delivery resumes. `consumer_resume` clears the pause. Neither
operation replaces the rest of the consumer configuration.

Stop active pulls and finish outstanding acknowledgments before calling
`consumer_reset(c, stream, consumer, handler)`. The broker resets delivery to
the first sequence after the acknowledgment floor. Pass `sequence = 42` to
start at stream sequence 42 **inclusive**. Zero selects the broker default.
The callback receives `Consumer_Reset.reset_seq` and the updated `info`.
The broker may reject a reset before the consumer's configured start.
Resetting does not discard messages already buffered by a local iterator.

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

### Update and upsert streams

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

`allow_batched` enables fast batch publishing on the stream (NATS Server 2.14+).
It is separate from `allow_atomic` and from the client-side `Publish_Group`.
If a create, update or upsert requests `allow_batched` or `allow_msg_schedules`
and the broker does not confirm it, the callback reports `Invalid_Response`.
The stream may still have changed. Check `stream_info` before retrying.

### Inspect subjects and stored messages

`stream_info` can return deleted sequences and one page of counts for a subject
filter. Use `stream_list_subjects` to visit counts across all pages under one
deadline. Pass `>` for all subjects. Subject strings are borrowed, and a
later page can fail after earlier callbacks have run. The traversal is not a
snapshot: concurrent writes can change counts or cause misses or duplicates.
The broker controls page size. Core accepts the larger of 4 MiB and `max_in_payload`
per active reply. If the frame header arrives after the deadline, the
normal Core limit applies. Exceeding the applicable limit closes the connection
with `.Protocol`. A frame admitted before the deadline is read to completion
even if the request times out; its late reply is not delivered. Narrow the filter
for very large streams.
Use `stream_get_message` with `next_by_subject` to find the first match at or after
`sequence`. Set `direct = true` to use Direct Get on an enabled stream; a
replica may serve stale results, and its response includes broker metadata
headers. `stream_purge` with `sequence` removes matches strictly before that
sequence and cannot be combined with `keep`.

## Confirmed publishing

| If you need… | Use |
| --- | --- |
| One broker acknowledgment | `publish` |
| A cap on outstanding acknowledgments | `publish_group_open` and `publish_group_send` |
| Notification without sealing the group | `publish_group_when_idle` |
| Notification when a group has space | `publish_group_when_writable` |
| Final completion after all results | `publish_group_finish` |

### Scheduled publishing

Enable `allow_msg_schedules` on the stream and pass `conditions.schedule` to
`publish` or `publish_group_send`. The acknowledgment confirms that the broker
stored the schedule. The target receives the generated messages later.

```odin
id, err := js.publish(c, "jobs.schedule.daily", payload, on_ack,
    conditions = {schedule = js.Publish_Schedule{
        trigger = "0 0 9 * * *", time_zone = "Europe/Berlin", target = "jobs.daily",
    }})
```

Use a `time.Time` for a single delivery (UTC, whole seconds), a `time.Duration`
of at least one second for an interval, or a cron string such as `@hourly`.
Only cron accepts `time_zone`. The broker validates cron syntax and zone names.
Use a distinct literal target. Set `source` to sample the latest message on
another subject instead of sending the schedule's payload.

`schedule.ttl` or `schedule.ttl_never` controls generated messages and needs
`allow_msg_ttl`. `conditions.ttl` applies to the schedule itself. Set `rollup`
with `allow_rollup` to replace earlier messages on the target. Do not mix
typed schedules with raw `Nats-Schedule` or `Nats-Schedule-*` headers.

### Group lifetime and backpressure

- A full group returns `.Backpressure` without sending. Use `publish_group_pending` to count sends still awaiting a result.
- `publish_group_finish` seals the group. Its callback runs after all per-message callbacks, including failures. Keep the group at a stable address on the event-loop thread until completion.
- The idle callback may run inline. While it is pending, a second idle registration or `publish_group_finish` returns `.Invalid_State`.
- Only one writable waiter is allowed per group. Keep the unsent message and retry in the callback: notification reserves no slot and does not guarantee that Core can send it. The wait and subsequent ACK have separate deadlines. Finish, cleanup, or connection loss ends the wait.

### Preconditions, retries, and cleanup

Both publish calls accept `conditions` for an expected last stream sequence,
subject sequence or message ID, and a per-message TTL of at least one second. Set a
sequence explicitly to zero to assert no previous message. The stream must
enable message TTL for the TTL to take effect.
Use `last_subject` with `last_subject_sequence` to check the newest message
matching a subject filter, including `*` or `>`.
`Publish_Retry` controls retries on protocol-level No Responders; by default
there are two retries 250 ms apart under the original deadline. A timeout or
lost ACK is not retried. The connection retains up to `max_pending` bytes of retry data (default 2 MiB);
an over-budget publish returns `.Backpressure` before sending.
`publish_group_cleanup` cancels pending ACK waits for
one group without undoing any accepted publishes. Use `stream_name_by_subject`
to get the first matching stream in broker order.

## Ordered consumers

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

### Start positions

All three calls accept a subject filter, headers-only delivery, and an initial
policy: `.By_Start_Sequence` (default, inclusive; zero starts at the first
available message), `.All`, `.Last`, `.New`, `.Last_Per_Subject`, or
`.By_Start_Time`. With `.By_Start_Time`, the broker uses `start_time` to find
the starting sequence at creation. A future time does not delay delivery:
messages published after creation can arrive before that time. With no
filter, `.Last_Per_Subject` uses `>`.

### What happens on recovery

Recovery can follow consumer loss, Core reconnect, a delivery gap, `409 Leadership Change`, or `409 Server Shutdown`. Ordered uses one replica, so don't rely on a Raft notification on failover. Set `max_reset_attempts` to cap consecutive recoveries with no delivery.

| Position | Recovery behavior |
| --- | --- |
| Before first delivery, `.Last` or `.New` | Retain the boundary from a confirmed CREATE. |
| Before first delivery, standalone `.Last_Per_Subject` | Recreating the consumer can select a fresh set of last messages. |
| After a delivery | Resume at the next stream sequence, replaying only retained messages. `.Last_Per_Subject` instead reports the recovery error. |

Standalone fetches have separate cursors. Use `Ordered_Cursor` with `ordered_cursor_fetch` or `ordered_cursor_next` to keep position across calls. Cursors reject `.Last_Per_Subject`: a sequence resume cannot preserve the original selection.

The broker rejects this ACK-free consumer on WorkQueue streams and its single replica on replicated Interest streams.

### Prefetch across Next calls

For bounded prefetch across `Next` calls, use `ordered_messages_start` with a
`Messages` handle whose `consumer` field is empty. The iterator reuses one
ephemeral until recovery is needed. It delivers validated, unread messages
from its buffer before recreating the consumer. With `.Last_Per_Subject`, it
does not recreate the consumer: after delivering any buffered messages, the
iterator reports the error and closes. Start a new iterator if you want a
fresh selection. See the
[consumer guide](../jetstream/consumers.md#persistent-ordered-messages) for
supported start policies and cleanup rules.

## Domains and API prefixes

Use `js.route_domain("HUB")` for `$JS.HUB.API`, or
`js.route_prefix("fromA")` for a broker-configured API alias. Both return a
copyable `Route` and a validation error. A prefix can be up to 128 bytes after
removing one optional trailing dot. The zero route and `$JS.API` are equivalent.
Pass `route = hub` to `account_info`, `stream_info`, `fetch`, or `bucket_open`
to select the endpoint for that call. A `Bucket` retains the route for reads,
writes, watches and cleanup. A missing route never falls back to `$JS.API`.

### Trace API requests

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

### Broker imports and data subjects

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

## Pull consumers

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

### Heartbeats and timeouts

For a waiting pull, set `idle_heartbeat` to detect inactivity even when Core
is still connected. The interval must be strictly less than half the broker's
round expiry; zero (the default) disables the check. Two intervals without an
idle heartbeat or valid delivery end the round with `Client_Error.No_Heartbeat`.
After a terminal byte-limit `409`, only the hard local deadline applies while
the client waits for deliveries already counted by the broker. The broker can
also drop heartbeat-enabled requests when `MaxWaiting` is full, so this error
does not diagnose the cause.

### Cancellation and acknowledgments

`cancel_fetch` stops local delivery; the broker may already have sent messages
that will be redelivered if they are not acknowledged. Reconnect neither
replays an outstanding `fetch` nor retries a publish that lost its PubAck. If the
outcome of a publish is unknown, retry with the same message ID within the
stream's deduplication window. `ack`, `nak`, `nak_with_delay`, `in_progress`
and `term` only queue writes; use `ack_confirmed` to wait for the broker's
reply. Delivery is at-least-once.

### Continuous consumption and iteration

Use `consume` for continuous callback delivery from an existing pull consumer.
It renews after confirmed broker expiry. If transport loss interrupts a pull,
it issues a fresh pull when Core reconnects. An ordinary local timeout, terminal
close, or terminal broker status ends consumption.

`consume` and the `Messages` iterator replace a pull after a missed heartbeat
or an exact `409 Leadership Change` or `409 Server Shutdown` without forcing
a Core reconnect. A graceful restart can send the status before closing the
socket. Enable Core reconnect to resume after the socket closes, and set
`idle_heartbeat` to detect a lost pull if a leader disappears without notice.

After either `409`, the new leader may not yet be accepting pulls. Both
handles retry a replacement that gets `503` or, without heartbeats, times
out before any delivery. Retries use bounded backoff. A delivery or confirmed
round end restores normal behavior. An initial `503` is terminal. Buffered
messages remain available, and stop or drain cancels pending retries.
One-shot Fetch and Next still report these interruptions.

Acknowledge messages as with `fetch`; call `consume_stop` to stop local delivery
without deleting the consumer, including while waiting for reconnect.

Initialize `Messages` with a connection, stream and consumer, then call
`messages_next` for one borrowed message at a time. The iterator prefetches
between calls. Use `messages_start` to choose the message and byte limits and
refill thresholds. Call `messages_stop` to cancel and discard the buffer, or
`messages_drain` to keep the buffered messages without issuing another pull.
See [the consumer guide](../jetstream/consumers.md) for callback and lifetime rules.

## Push consumers

For durable push delivery, call `push_start` with a dedicated Core delivery
subject and the same `Consumer_Config` you use to create the consumer. Start
the binding before creating a new consumer. Keep the `Push_Binding` at a
stable address until `push_stop` succeeds or the connection closes. Stopping
the binding does not delete the consumer. Use the JetStream ACK helpers for
data messages; the binding handles control frames separately.

### Heartbeats and flow control

Set `idle_heartbeat` to at least 100 ms to monitor the binding. While
connected, two intervals with neither data nor a heartbeat or flow-control
frame report `.Timeout` once per outage without stopping the subscription.
Activity or reconnect resets the watchdog. With `flow_control` enabled, the
binding sends empty replies to broker flow-control requests, including the
reply subject repeated in a stalled heartbeat. If you restrict publish
permissions, allow the broker's `$JS.FC.>` reply subjects.

### Queue groups and existing durables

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
