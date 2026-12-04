# Consumer APIs and nats.go v1.47.0

`Consumer_Config` uses the broker's JSON field names and policy strings. It
supports delivery and replay policies, start sequence/time, all ACK policies,
backoff, multiple filters, rate and request limits, headers-only delivery,
storage/replicas, metadata, pause and priority-group configuration. Timestamps
are RFC3339 strings; durations are nanoseconds. The broker validates policy
combinations and version-dependent features.

For compatibility, a supplied `name` creates a durable by default. Set
`ephemeral = true` for a named ephemeral consumer. With neither `name` nor
`durable_name`, creation generates an ephemeral name. A supplied `durable_name`
can stand alone; when both names are present they must match. `consumer_info`
and `consumer_list` set `config.ephemeral` from the broker's durable name, so
passing a returned configuration to `consumer_update` preserves its kind.
Update and upsert replace the configuration, rather than patching fields.

`Consumer_Info` includes delivery/ACK-floor sequences, waiting pulls, creation
and observation timestamps, cluster peers, pause state and pinned-group state.
All returned strings, slices and maps are borrowed during their callback.

## Pulling and iteration

`fetch`/`fetch_no_wait` make one pull; `next`/`next_no_wait` request one message.
`messages_next` waits for one message across idle pull rounds and reconnects.
Unlike Go's `Messages`, it does not prefetch or retain a message queue between
calls. It accepts a byte budget, priority parameters and `stop_on_disconnect`.
Its timeout is per round; use `next` for a bounded one-shot wait instead.

`consume` accepts `Consume_Options`:

- `max_bytes` limits each broker round, alongside the batch count.
- `stop_after` limits total delivered messages and completes successfully.
  The last pull is reduced to the remaining count, so it does not claim extra
  messages. Zero means unlimited.
- `stop_on_disconnect` ends with `Disconnected` instead of following Core
  reconnect. One-shot Fetch already ends on disconnect.
- `priority` supplies `group`, `id`, `min_pending`, `min_ack_pending` and
  `priority`. The broker checks these against its configured priority policy.

For pinned consumers, set `priority.pinned = true` alongside the group. This
lets byte-limited pulls exclude the broker-added pin header from the budget.
`consume` remembers the broker's `Nats-Pin-Id` across rounds and requests a
new pin if the broker reports that the saved pin is stale.
Separate Fetch/Next calls and `messages_next` callers must retain that header
and pass it as `priority.id` themselves. `consumer_unpin` releases a group's
current pin without replacing the consumer configuration. Unpin, pause and
consumer management accept the same `Route` as other JetStream APIs.

`consume_drain` finishes the active broker round without renewing it. This
can wait until the round expires and still accepts messages sent during that
round. It differs from Go's drain of an already-prefetched queue. A disconnect
does not restart a draining consume. `consume_stop` cancels immediately.

Missing heartbeats still finish the operation with `No_Heartbeat`; this client
does not automatically replace that pull as Go does. A caller can start a new
operation. Pull thresholds and prefetch buffers from Go have no counterpart
in this callback implementation.

## Ordered delivery and ACKs

`Ordered_Options` also accepts multiple filters, original-timing replay,
inactivity expiry and `stop_after` for continuous consumption. These settings
survive consumer recreation. `ordered_drain` finishes a round without another
pull or recovery attempt. Separate ordered Fetch calls still have independent
cursors: pass the next stream sequence explicitly to resume. There is no
persistent Go-style ordered Messages handle or configurable reset-attempt cap.

`message_metadata` parses either broker ACK-subject format and returns stream,
consumer, domain, delivery count, both sequences, Unix timestamp and pending
count. Its strings borrow the ACK subject. Unsigned overflow is rejected.
`term_with_reason` sends `+TERM <reason>`; servers 2.10.4+ include the reason
in the termination advisory. ACK helpers remain subject-based and stateless;
they do not track Go's per-message "already acknowledged" state.

## Verification

Run `bash tools/verify-consumers.sh` with `NATS_SERVER` and `NATS_PORT` as
needed (default port 5280). It builds a separate Odin probe and the Go peer
in `tools/go-bench/consumers`, using nats.go v1.47.0. No existing probe dispatch
entry needs modification. Setting `NRC_ROOT` also runs 1,000 Hegel cases over
ACK metadata, including full-width sequence numbers and invalid overflow.
The broker probe checks allocation cleanup, configuration in both directions,
headers-only multi-filter delivery, ACK progress, termination advisories,
StopAfter, byte budgets, round drain, pin reuse/Unpin, overflow thresholds and
disconnect opt-out. The existing JetStream suite covers push binding, flow
control, ACK variants and ordered restart recovery.
