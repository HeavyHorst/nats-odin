# Object Store

Object Store uses the same chunk and metadata subjects as the Go client.

| I want to… | API |
| --- | --- |
| Open or create a bucket | [`object_bucket_open`, `object_bucket_create`](#open-a-bucket) |
| Read or write data | [`object_get`, `object_put`, streaming and file helpers](#transfers) |
| Inspect metadata or delete an object | [`object_info`, `object_delete`](#metadata-and-rename) |
| Point to another object or bucket | [`object_add_link`, `object_add_bucket_link`](#links) |
| Change metadata or rename an object | [`object_update_meta`](#metadata-and-rename) |
| List objects or follow changes | [`object_list`, `object_watch`](#list-and-watch) |
| Inspect, configure, seal, or delete a bucket | [Bucket management](#bucket-management) |

## Open a bucket

Both open and create return a copyable bucket handle. Open also accepts a **read-only local mirror** with a full `$O.<origin>.>` → `$O.<mirror>.>` rewrite.

- Info, Get, List, and Watch read the local mirror but report the origin bucket in metadata.
- Open needs `STREAM.INFO` on both streams. Bucket status and discovery exclude mirrors.
- Mirror mutations, chains, and external mirrors are unsupported.

## Transfers

| Mode | Use it when | Contract |
| --- | --- | --- |
| Buffered `object_put` / `object_get` (including string variants) | The whole object fits in memory | Up to 8 MiB and 1,024 chunks. Get verifies SHA-256 before returning bytes. |
| Streaming `object_put_stream` / `object_get_stream` | You want bounded chunk memory | Total size is limited by platform `int` and the wire's `u32` chunk count, not the buffered limits. |
| File helpers | The source or destination is a file | I/O runs off the event loop. Get replaces the destination only after verification. |

Non-empty reads need NATS Server 2.11.9 or newer. Buffered and streaming APIs cap chunks at 512 KiB. Callback results are borrowed.

### Buffered options

- `object_put` copies its inputs before starting. Pass `meta = Object_Meta{...}` to set description, headers, or metadata; an optional metadata name must match the object name.
- `show_deleted` on buffered or streaming Get reads an ordinary tombstone as an empty value. A deleted link can still resolve to a live target; the option does not propagate to deleted targets, matching Go.

### Streaming callbacks

- **Source:** `object_put_stream` takes `Object_Meta` and lends the source a chunk buffer. Return `(byte_count, eof, success)`. Short reads and EOF with or without final bytes are valid; zero bytes without EOF returns `Source_Error`. Each chunk is acknowledged before the next source call.
- **Sink:** `object_get_stream` calls the sink for each chunk. Return `false` to stop with `Sink_Error`. Completion returns metadata, not a byte slice.
- **Lifetime:** Source, sink, and completion share user data and run on the connection loop. Don't block or tick the loop in them. One timeout covers lookup, link resolution, and all chunks.

> Streaming sinks can receive bytes before verification. Only successful completion confirms the count, size, and SHA-256. If partial output must stay hidden, write to a temporary destination and commit it after success.

### Cancellation

Use `object_cancel` with the `_cancellable` streaming or file variants. Cancellation cannot undo a publish already sent. A cancelled file Get leaves the destination untouched if cancellation wins before the worker claims the final rename. The worker may finish a syscall after the cancellation callback.

## Links

| Link type | Create with | Get behavior |
| --- | --- | --- |
| Object | `object_add_link` with a target `Object_Info` snapshot | Resolves in the same or another compatible bucket and returns the target's metadata. |
| Bucket | `object_add_bucket_link` with a bucket handle | Returns `Bucket_Link`; open that bucket explicitly. |

- **Creation:** Links publish only `options.link` metadata, no chunks. An object target is bucket-relative and follows later replacements. The snapshot is not checked for freshness, matching Go; deleted targets and targets that are links are rejected before starting.
- **Conflicts:** The destination write uses CAS. An existing link, including its tombstone, can be replaced. A regular object or its tombstone returns `Name_Exists`.
- **Resolution:** Get follows at most 16 links under the original deadline. Cycles and longer chains return `Link_Limit`.
- **Other operations:** Info, List, and Watch return the link itself. Delete tombstones only the link. Metadata updates and renames preserve link options.

## Bucket management

| Task | API | What to know |
| --- | --- | --- |
| Inspect | `object_bucket_status` | Reports settings and storage usage, including chunks and metadata. |
| Discover | `object_bucket_list_names`, `object_bucket_list` | Pages through names and checks compatible candidates with `STREAM.INFO`. |
| Update or upsert | `object_bucket_update`, `object_bucket_create_or_update` | Preserves omitted advanced options and other stream settings. |
| Seal | `object_bucket_seal` | Permanently blocks object writes and bucket update/upsert. |
| Delete | `object_bucket_delete` | Needs both `STREAM.INFO.OBJ_<name>` and `STREAM.DELETE.OBJ_<name>` permissions. |

### Configuration and listing

- **Storage and TTL:** File or memory. TTL expires stream records individually, so a slow upload can outlive its earliest chunks. Omit TTL to retain it, or set zero to disable it. Status reports the current TTL; other eviction settings that can drop chunks are unsupported.
- **Update:** Pass the existing storage type. Zero `max_bytes` or `num_replicas` retains the value; use `-1` for unlimited bytes. A positive cap below reported usage is rejected. An empty description clears it. Placement, compression, and metadata can also change.
- **Compression:** `compressed` reports the configured setting. On 2.11.9 and 2.15.3, a change takes effect when the file store reopens.
- **Upsert:** Creates only when the broker reports the stream is missing. Lookup and mutation share a deadline.
- **Listing:** Skips incompatible buckets and buckets deleted mid-lookup, but errors on an incomplete broker page. Entries are borrowed and are not a snapshot. One deadline covers requests, not time in an entry callback. The Core receive limit (default 1 MiB) applies before filtering names; long escaped names can exceed it.
- **Deleting mirrors:** The INFO check prevents accidental mirror deletion. Use `stream_delete` with the full stream name when you intend to bypass that check.

### Sealing

Reads, listing, watch, and whole-bucket deletion still work after seal. Status reports `sealed`; sealing again succeeds without issuing UPDATE.

> Finish object writes before sealing, including writes from other clients. A seal can interrupt Put between chunks and metadata, or Rename between its two writes.

- INFO and UPDATE share one deadline. If UPDATE may have been sent without a valid reply, read fresh status before retrying.
- Serialize configuration changes, seal, deletion, and recreation with in-flight operations across clients. Stream updates are not conditional. Reopen a recreated bucket before using it. Odin's CAS protects one metadata revision; Go mutations do not have the same conflict checks.

## Metadata and rename

Use `object_info` to read metadata without fetching chunks. `object_delete` leaves a tombstone.

`object_update_meta` replaces description, headers, and user metadata without writing chunks. Pass a different name to rename within the bucket. Put and UpdateMeta reject invalid UTF-8 before starting, JSON-escape control characters in keys, and preserve non-ASCII keys.

Rename conditionally writes the target, then conditionally tombstones the source. Both names can be visible in between. The callback reports each write separately:

| Result | Meaning |
| --- | --- |
| `Not_Sent` | Publish was never submitted. |
| `Rejected` | Broker refused it. |
| `Unconfirmed` | No valid reply established the outcome. |
| `Confirmed` | Broker acknowledged this revision; it may no longer be current. |

The old name remains visible to readers that request tombstones.

> Serialize Go mutations on both names with an Odin rename. After a partial or unconfirmed result, read both names before retrying. If both still point to the same chunks, resolve the alias before Go Delete or a replacing Put on either name; otherwise Go can purge chunks the other name still uses.

Odin replacements and deletes retain old chunks because another name may reference them. Repeated changes can fill `max_bytes`; deleting the whole bucket reclaims that storage.

## List and watch

| API | Default behavior |
| --- | --- |
| `object_list` | At most one entry per name. Omits tombstones; an empty list succeeds. Concurrent writes can change results. |
| `object_watch` | Initial snapshot, one `on_snapshot` signal, then live updates. Includes tombstones unless `ignore_deletes` is set. |

Neither reads chunks or resolves links. `modified_unix_ns` is the broker timestamp. Copy callback data you want to keep.

### Starting and resuming

- Watch can start with retained history or new updates only. A nonzero `resume_from_revision` overrides either and includes that revision. This is an Odin extension: nats.go v1.56.0 ignores this option for Object Store watches.
- With `auto_recover`, reconnect or `409 Leadership Change` resumes after the last observed revision. Only metadata still retained by the broker can replay. An initial snapshot across recovery is not a point-in-time view.

### Stopping and cleanup

- `object_scan_stop` stops List or Watch; keep the connection alive until `on_done`. If CREATE is pending, stop completes on its reply, deadline, or connection loss.
- Cleanup is best effort and needs a ready connection. With an unknown outcome, the consumer can stay until its inactivity timeout. Watch `timeout` covers setup and recovery; each pull has its own deadline.

## Verification

```sh
bash tools/verify.sh object
NRC_ROOT=/path/to/nrc bash tools/hegel/object/run.sh
```

The broker suite covers wire replies, Go interoperability both ways, transfers beyond 8 MiB, callback failures, checksum rejection, link conflicts, safe deletion, and memory/TTL settings. Set `NATS_SERVER` to pick the broker (tested with 2.11.9 and 2.15.3). The Hegel suite generates binary payloads, chunk sizes, short reads, and EOF cases.
