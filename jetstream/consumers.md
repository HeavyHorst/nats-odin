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
The `Messages` iterator prefetches and retains a bounded queue between
`messages_next` calls. Initialize the handle with a connection, stream and
consumer, then call `messages_start` to configure and start prefetching before
the first Next. Calling `messages_next` on a fresh handle starts it lazily;
its pull options are used only on that first call.

- `max_messages` defaults to 500 (up to `MAX_BATCH`); lower it if the broker
  consumer limits the batch size. `max_bytes` optionally caps buffered plus
  outstanding wire bytes, and has the same server version floor as Fetch.
  Both limits include outstanding pull reservations, not just the local queue.
- Refill below `threshold_messages` or `threshold_bytes` (each defaults to
  half the applicable capacity, rounded up). The request only reserves free
  capacity. Only one pull can be active, so low-water refill waits for that
  pull to finish (including with `MaxWaiting = 1`). Service imports use one
  message per round. A message that cannot fit even in an empty
  byte budget produces the broker's size error rather than spinning.
- A stopped pull's waiting slot can remain occupied on the broker briefly.
  On `409 Exceeded MaxWaiting`, Messages schedules retries with backoff
  (20 ms up to 250 ms) within the configured timeout, then reports the status. Stop,
  drain, and terminal close cancel the retry. Other 409 statuses keep their
  existing behavior.
- Next borrows one delivery and may call back inline if a message is already
  buffered. Only one Next may be pending, and its callback may queue another.
  The pull timeout is per round; use one-shot `next` for a bounded wait.
- `messages_stop` detaches the pulls, discards the queue, and cancels a pending
  Next. `messages_drain` detaches pulls but preserves buffered messages; read
  through the final error to finish draining. The terminal callback runs
  after iterator cleanup. Stop detaches the public handle immediately; if
  called inside a delivery, keep the allocator alive until that callback
  returns and any queued Next completes. Reinitialize a closed handle to reuse it.
- Next waits across idle pull rounds and Core reconnect by default. With
  `stop_on_disconnect`, no further pulls are issued after transport loss;
  buffered messages precede the terminal error.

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
`consume` and `Messages` remember the broker's `Nats-Pin-Id` across rounds and
request a new pin if the broker reports that the saved pin is stale.
Separate one-shot Fetch/Next calls must retain that header and pass it as
`priority.id` themselves. `consumer_unpin` releases a group's
current pin without replacing the consumer configuration. Unpin, pause and
consumer management accept the same `Route` as other JetStream APIs.

`consume_drain` finishes the active broker round without renewing it. This
can wait until the round expires and still accepts messages sent during that
round. It differs from Go's drain of an already-prefetched queue. A disconnect
does not restart a draining consume. `consume_stop` cancels immediately.

Heartbeat monitoring is opt-in via `idle_heartbeat`. One-shot Fetch and Next
still fail with `No_Heartbeat` after two silent intervals. `consume` and
`Messages` replace a silent pull instead; draining operations do not renew.
An ordinary local round deadline or fatal broker status is not retried as a
heartbeat failure.

## Ordered delivery and ACKs

`Ordered_Options` accepts multiple filters, original-timing replay, inactivity
expiry, and `stop_after` for continuous consumption. An opt-in heartbeat loss
in continuous consumption recreates the ephemeral at the saved position.
`max_reset_attempts` caps consecutive recreation attempts without a delivery
(`0` means unlimited within the existing timeout budget). On exhaustion the
operation reports the last recovery error. `ordered_drain` finishes a round
without another pull or recovery attempt.

Use an `Ordered_Cursor` with `ordered_cursor_fetch`,
`ordered_cursor_fetch_no_wait`, or `ordered_cursor_next` to share a stream
position across calls. Only one call can be pending on a cursor. Each call
creates an ephemeral at the saved position, honoring filters and skipping
stream sequence gaps. Delivered revisions advance the cursor even if an
operation later fails or is cancelled. Next reports `Timeout` on an empty
round. The standalone `ordered_fetch` variants remain independent; there is
no persistent ordered `Messages` prefetch iterator. `Ordered_Cursor` rejects
`Last_Per_Subject`, since resuming by stream sequence cannot preserve the
initial per-subject selection.

Both standalone and cursor Fetch variants accept `max_bytes` alongside
`batch` (still capped at `MAX_BATCH`). Zero means count-only. A positive
budget uses the same broker wire-byte accounting and NATS Server 2.11.9
support floor as ordinary `fetch`. Recreating the consumer resumes at the
last delivered position with the remaining count and bytes, not a fresh
budget. An exact count or byte fill reports `Filled`. If the next message
won't fit, the broker leaves it pending and the fetch reports `Exhausted`;
a later cursor fetch with a larger budget can still read it.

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
StopAfter, byte budgets, round drain, pin reuse/Unpin, overflow thresholds,
disconnect opt-out, iterator prefetch/refill/drain, and ordered cursor reuse
with exact fills and one-byte-short budgets before and after reconnect.
`bash tools/consumer-probe/verify-wire.sh` additionally checks pull sizes and
thresholds, one-shot vs. continuous heartbeat behavior, late replies, iterator
cancellation, MaxWaiting backoff after reentrant restart, reconnect, final
close, and ordered recreation limits and remaining budgets against a scripted
peer. The existing JetStream suite also covers push binding, flow control, ACK
variants and ordered restart recovery.
