# Key/Value

Open or create a bucket with `bucket_open` or `bucket_create`. Pass the returned copyable `Bucket` and your connection to the KV APIs.

| I want to… | Start here |
| --- | --- |
| Read or change a value | [Reads, writes, and revisions](#reads-writes-and-revisions) |
| Share a bucket with Go | [Limits and Go interoperability](#limits-and-go-interoperability) |
| Find keys or follow changes | [Listing, history, and watch](#listing-history-and-watch) |
| Change retention or configure replication | [Bucket management](#bucket-management) · [Mirrors and sources](#mirrors-sources-and-direct-get) |

## Reads, writes, and revisions

Revisions are JetStream stream sequences.

| API | Behavior |
| --- | --- |
| `get`, `get_revision` | Read the current or a specific revision. A delete marker produces `.Key_Deleted` with its revision, distinct from `.Key_Not_Found` or an empty value. |
| `put`, `put_string` | Write a value. Strings store their bytes, including embedded NUL, with the same limits as `put`. |
| `create` | Write only if the key is absent or deleted. Returns `.Key_Exists` only on lookup of a live value; if a conflicting revision changes or disappears before retry, returns `.Revision_Mismatch`. |
| `update` | Require the expected revision. Zero checks for absence, like Go's `Update(..., 0)`, but does not retry against a delete marker. |
| `delete_key`, `purge` | Leave a marker. Both accept an optional expected revision; only purge removes earlier revisions. |

## Bucket management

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

## Deadlines and callback ownership

- **Deadline:** All operations take a timeout. `create` shares one deadline across its publish, marker lookup, and retry.
- **Write result:** Success returns the acknowledged revision. A timeout or disconnect can leave the outcome unknown.
- **Ownership:** Copy callback values, timestamps, and error descriptions if you need them later. Start errors don't invoke a callback.
- **Permissions:** Core publish permission violations go to `nats.set_server_error_handler`. A request without a correlated reply still expires at its deadline.

## Limits and Go interoperability

Buckets can use file or memory storage, 1–64 retained revisions per key, and a
bucket TTL.

| Limit | Odin KV |
| --- | --- |
| Key | 512 bytes; literal subject with no empty tokens. |
| Value written | 512 KiB, also subject to broker `max_payload`. |
| Bucket message size, default | 512 KiB plus 320 bytes for headers. |
| Explicit `max_value_size` | 320 bytes to 512 KiB, counting both value and stored headers. A conditional write can therefore hold less value data. |

The Go client has no separate KV key length cap; the key is part of a NATS
subject and must fit in the broker's protocol line. Go's `MaxValueSize`
defaults to no bucket-level limit, though the broker still limits each publish
(`max_payload` defaults to 1 MiB, including headers). In a shared bucket, keep
Go-written keys within 512 bytes and values within 512 KiB for Odin compatibility.
A bucket message limit can constrain writes from both clients, but it does not
limit key length. Larger values may fit a Go publish but exceed Odin's default 1 MiB
receive limit when returned as base64 inside a `STREAM.MSG.GET` JSON response.

## Expiration and delete markers

Set `allow_msg_ttl` or a positive `limit_marker_ttl` to opt in to `ttl` on
`create` and `purge`. The latter expires the purge marker, not the purged value.
Write TTLs must be at least one second; fractional seconds are accepted and
sent without rounding, as in nats.go v1.56.0. Servers 2.11.9 and 2.15.3 truncate
them to whole seconds for expiration. The broker may extend a shorter
write TTL to `limit_marker_ttl` when history is greater than one. An expiry
marker is reported as a purge. TTL configuration requires broker support.
`kv_purge_deletes` trims history behind observed delete/purge markers and
removes markers older than its threshold (default 30 minutes; negative means
all). A newer write on the same key is preserved; the cleanup is not atomic.

## Mirrors, sources, and Direct Get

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
reply or Watch delivery that exceeds the configured Core limit (default 1 MiB) can close the connection.

## Listing, history, and watch

| API | Use it for |
| --- | --- |
| `kv_list_keys` | Names only, at most once per key. Excludes delete markers. |
| `kv_history` | Retained revisions for one literal key. No matches returns `.Key_Not_Found`. |
| `kv_watch` | Latest revision per matching key, then `on_snapshot` and live updates. |

### Filters and start positions

Watch and key listing accept bucket-relative wildcard filters. Omit filters for all keys; duplicates and overlaps are rejected.

- **Key listing:** `KV_Key_Options` can include historical live revisions (even if the current revision is deleted), or resume from an inclusive revision. Resume overrides latest-per-key and `include_history`.
- **History and watch:** Use `headers_only` to omit values, `ignore_deletes` to skip markers, or `resume_from_revision` to start at an inclusive revision.
- **Watch:** Use `include_history` for earlier revisions or `updates_only` for new ones. Resume overrides either, but combining history and updates-only is still invalid. Odin signals `on_snapshot` even for updates-only; Go omits its nil sentinel there.

### Callback and deadline rules

History and key listing use a single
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

### Stop and recover a watch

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

## Verification

The KV interop suite checks these policies against pinned nats.go v1.56.0 in
both directions. An optional Hegel test generates Put/Delete/Purge programs,
history caps, filters and resume boundaries, then compares key listing and
watch results with an independent retained-revision model. It needs the NRC
Odin bindings and libhegel 0.47.1, and starts a disposable loopback broker
on `NATS_PORT` (default 5210):

```sh
NRC_ROOT=/path/to/nrc bash tools/hegel/run-kv.sh
```
