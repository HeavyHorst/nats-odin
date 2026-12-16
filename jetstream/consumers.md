# Consumer APIs and nats.go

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
- Set `Messages_Options.stop_after` to cap total deliveries across pulls.
  Prefetch counts unread messages toward the cap and each new pull requests
  at most the remaining credit. During recovery, an old pull that was
  cancelled locally may still hold credit at the broker until it expires.
  After the last buffered message, Next reports `Cancelled`. Zero leaves the
  iterator unlimited.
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
  `max_wait` bounds this Next without stopping prefetch. When that wait expires,
  the callback gets `nats.Error.Timeout` and can call Next again. The default
  `max_wait = 0` waits until delivery or iterator termination. The pull timeout
  still applies per round, and an Ordered recovery timeout can end the iterator.
- For ordinary `Messages`, set `report_missing_heartbeat` at `messages_start`
  with a positive `idle_heartbeat` to report `Client_Error.No_Heartbeat` to a
  waiting Next. The iterator keeps prefetching, and the callback can queue
  another Next. No error is saved for a later call. The default retries silently;
  Ordered Messages always handles missing heartbeats through its recovery path.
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

For `consume` and standard `Messages`, an exact `409 Leadership Change` or
`409 Server Shutdown` starts recovery with an immediate replacement. If that
pull gets another interruption, `503 No Responders`, or a missed heartbeat,
retries back off from 20 ms to 250 ms. Without heartbeats, a replacement
that times out without a delivery also qualifies. The first failed replacement
starts a `timeout`-long window for scheduling retries. Each pull retains its
own local deadline. If the next delay no longer fits, the last error wins.
A delivery or confirmed round end clears recovery. Stop, drain and terminal
close cancel the timer; `consume_drain` during backoff completes successfully
because no round is active.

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
round. The standalone `ordered_fetch` variants remain independent.
`Ordered_Cursor` rejects `Last_Per_Subject`, since resuming by stream sequence
cannot preserve the initial per-subject selection.

Both standalone and cursor Fetch variants accept `max_bytes` alongside
`batch` (still capped at `MAX_BATCH`). Zero means count-only. A positive
budget uses the same broker wire-byte accounting and NATS Server 2.11.9
support floor as ordinary `fetch`. Recreating the consumer resumes at the
last delivered position with the remaining count and bytes, not a fresh
budget. An exact count or byte fill reports `Filled`. If the next message
won't fit, the broker leaves it pending and the fetch reports `Exhausted`;
a later cursor fetch with a larger budget can still read it.

### Persistent Ordered Messages

Initialize `Messages` with a connection, stream and optional `Route`, leaving
`consumer` empty. Call `ordered_messages_start` with `Ordered_Options` and
`Messages_Options`, then use `messages_next`, `messages_stop`, or
`messages_drain`. Start queues the CREATE request and prefetches before the
first Next. Synchronous argument or setup failures are returned by Start;
an asynchronous CREATE failure is reported by Next. The same AckNone
ephemeral is reused across pulls and Next calls until it needs recovery.

As in [nats.go v1.56.0 Ordered Messages](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/ordered.go#L244-L355),
the consumer sequence must be consecutive. When Odin recreates a consumer
after delivery, it resumes at the stream revision after the last message
handed to the caller. Go issues its first
pull [in `Next`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L634-L684);
Odin starts pulling as soon as CREATE is confirmed. Odin keeps already validated
messages queued on deletion, a sequence gap, heartbeat loss, or a connection
change. If it can replace the consumer, it waits for Next to read those messages first.
The old copies remain readable even if the broker can no longer replay them.
A stream revision the iterator never received still depends on the broker's
retention and filters.

- Count and optional wire-byte limits, low-water thresholds, one active pull,
  and the one-pending-Next rule are the same as for ordinary `Messages`.
  `timeout` applies to CREATE, each pull, and the recreation window. Use
  `max_wait` on Next to bound that call, including while recovery is in progress.
  `max_reset_attempts` still controls recreation attempts.
- `Last` starts at the last matching message; `New` skips messages already
  in the stream when the broker creates the consumer. As in standalone Odin
  Ordered operations, the iterator saves `delivered.stream_seq` from the
  CREATE reply and uses that value plus one if it must reset before the
  first delivery. [Go v1.56.0](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/ordered.go#L532-L656)
  instead reapplies the configured policy on reset until Next has returned
  a message.
- If the initial `Last` or `New` CREATE outcome is unknown, Next ends the
  iterator with the CREATE error rather than retrying at a later boundary.
  A lost reply reports `Disconnected` or `Timeout`. The boundary must be a
  JSON unsigned integer that fits in `u64` (zero is valid); otherwise Next
  reports `Invalid_Response`. Unlike a per-Next `max_wait` timeout,
  a CREATE timeout closes the iterator. To pick a fresh boundary, start
  again with a new handle. `By_Start_Sequence`, `All`, and `By_Start_Time`
  remain supported. Start rejects priority options.
- `Last_Per_Subject` starts with the latest retained message per matching
  subject, then delivers matching live messages. With no filter it uses `>`.
  It never replaces the consumer, even before the first delivery or after a
  lost CREATE reply. When a failure would require replacement, Next returns
  any validated, unread messages before reporting the original error and
  closing the iterator. Start a new handle to select a fresh set. Unlike
  Odin, Go reapplies `Last_Per_Subject` before its first successful Next and
  resumes by sequence thereafter. Neither Go reset preserves the original
  selection: a fresh CREATE can choose newer values, and a sequence restart
  can include older values that the original consumer skipped.
- `stop_after` caps total deliveries, including buffered messages, and limits
  pull credit to that count. Next reports `Cancelled` after the limit is read.
  Set it in either `Ordered_Options` or `Messages_Options`, not both.
  With `stop_on_disconnect`, buffered messages precede `Disconnected` and no
  replacement is created for a new connection session.
- Stop discards unread messages and cancels pending Next. Drain detaches the
  pull without waiting for it to expire and leaves the queue readable. Final
  connection close also leaves queued messages readable before `Disconnected`
  unless the iterator had already ended. Consume the terminal callback or
  call Stop to release the iterator. A terminal Next callback runs after
  cleanup; the handle can be released immediately after Stop, but the
  allocator must outlive any borrowed delivery callback. Consumer deletion is
  best effort; an unreachable broker expires the ephemeral by inactivity.
  Automatic Ordered consumer deletion invokes the trace request hook, but not
  the response hook: its reply can arrive after terminal cleanup.

`message_metadata` parses either broker ACK-subject format and returns stream,
consumer, domain, delivery count, both sequences, Unix timestamp and pending
count. Its strings borrow the ACK subject. Unsigned overflow is rejected.
`term_with_reason` sends `+TERM <reason>`; servers 2.10.4+ include the reason
in the termination advisory. ACK helpers remain subject-based and stateless;
they do not track Go's per-message "already acknowledged" state.

## Verification

Run `bash tools/verify-consumers.sh` with `NATS_SERVER` and `NATS_PORT` as
needed (default port 5280). It builds a separate Odin probe and the Go peer
in `tools/go-bench/consumers`, using nats.go v1.56.0. No existing probe dispatch
entry needs modification. Setting `NRC_ROOT` also runs 1,000 Hegel cases over
ACK metadata, including full-width sequence numbers and invalid overflow.
The broker probe checks allocation cleanup, configuration in both directions,
headers-only multi-filter delivery, ACK progress, termination advisories,
StopAfter, byte budgets, round drain, pin reuse/Unpin, overflow thresholds,
disconnect opt-out, iterator prefetch/refill/drain, and ordered cursor reuse
with exact fills and one-byte-short budgets before and after reconnect. The
broker probe also checks filtered Ordered Messages `Last` and `New`, deletes
the `New` consumer with its first pull still waiting, and checks the replacement
starts at the confirmed boundary. It checks that queued revisions survive a
real reconnect and consumer deletion. The `Last_Per_Subject` probe checks the
initial selection and live updates, then verifies that a reconnect with unread
prefetch reports `Disconnected` after the buffer without creating a replacement.
`bash tools/consumer-probe/verify-wire.sh` additionally checks pull sizes and
thresholds, one-shot vs. continuous heartbeat behavior, late replies, iterator
cancellation, MaxWaiting backoff after reentrant restart, reconnect, final
close, and ordered recreation limits and remaining budgets against a scripted
peer. The ordered iterator cases check CREATE reuse, count/byte credit,
recovery with unread revisions, confirmed `Last`/`New` recovery before the
first delivery (including a zero boundary), overflow and lost CREATE replies,
and stop/drain/close callback lifetime, including late DELETE replies. The
`Last_Per_Subject` wire cases check that a pull failure, a gap with unread
prefetch, and an unconfirmed or failed CREATE never trigger another CREATE.
The existing JetStream suite also covers push binding, flow control, ACK variants
and ordered restart recovery.
