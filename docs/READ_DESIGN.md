# Bounded range reads in Phase 4

**Read each key at one version and send only the union of its requested
bytes.** Different keys in one reply can reflect different instants.
Batching also couples completion times, so a large cold read can delay an
unrelated small hit. See the [loopback results](READ_EXPERIMENT.md) for
the costs of full reads, single ranges and explicit batches.

## What the pinned implementations do

At Rust revision `85833bb`, [`Chain::read`][scalar] asks one replica for a
complete image. A [dirty replica][dirty] returns its committed version floor
without reading either extent. The coordinator asks the tail and checks the
floor. A [cache miss][cache] requires a [full image CRC32C check][crc].
The physical image includes retry receipts. Slicing at the caller still
transfers those bytes.

In [upstream `vnext` at 690c46a](../upstream/3fs.lock.json) the read path
already aggregates multiple operations.

| Stage | Source observation |
| --- | --- |
| Client | The [client][client] checks each length, optionally rejects overlapping destination buffers and groups reads by node and transfer mode. [Defaults][limits] include balanced packing, 128 operations and 64 MiB. Optional [pending merges][merge] require compatible [routing, user, timeout and transfer settings][compat]. The sender seals the batch after acquiring permits. |
| Server | [Batch preparation][prep] checks RDMA pull capacity, target state and destination sizes, then groups jobs by target. [Read jobs][align] clip to EOF and align physical reads to fragments or I/O boundaries. |
| Integrity | Expanded [cache fills][full] verify the whole chunk. The [fragment path][frags] checks partial boundaries and can combine stored CRCs for complete interior fragments. Recalculation there depends on verification settings. The client checks [result count][count] and can [verify returned bytes][check]. |
| Admission | [Disk charges][charge] count segment bytes and I/Os per enabled disk, skipping failed preparations, hits, inline data and empty reads. [RDMA bandwidth and low-priority dispatch][dispatch] are separate. The latter waits for buffers before taking disk slots. |

Upstream [`READ_LOCK`][guard] guards batch updates with optional tag or
inline-content conditions. It remains separate from vector reads.

## Rust design for one explicit call

1. [Validate](../crates/threefs-storage/src/batch.rs) `read_batch(at, ranges)`
   before issuing an RPC. Require 1–128 ranges, valid keys, positive
   lengths, offsets at most `MAX_VALUE` and a checked sum
   of lengths at most `MAX_VALUE` (1,032,192 bytes). The optional
   [dispatcher](../crates/threefs-storage/src/dispatch.rs) reserves one slot
   and charges `sum(max(4096, length))` before merging. The legal
   maximum charge is **1,552,257** for 127 one-byte ranges and one range
   of `MAX_VALUE − 127` bytes.
2. Group by key, retaining caller positions. Merge adjacent and overlapping
   half-open intervals, preserving holes. Send one RPC to the selected
   replica. For each clean key, select one immutable verified image and copy
   the requested spans directly into the grouped reply. This avoids retaining
   a full backing image per tiny span. An interleaved request from a raw
   peer uses bounded scratch space to restore order. Dirty keys alone share
   one further tail RPC.
3. Check reply shape and each dirty key's version floor before restoring
   caller order. Reject the call on a dirty tail, regression or failed fallback.
   Tombstones carry a version for this check. Both deletion and absence
   yield `None`. A live value read past EOF yields `Some(empty)`.

For a value of at least 17 KiB, ranges `[0,4)`, `[2,6)`, `[6,8)` and
`[16,17)` in KiB request 11 KiB, transfer 9 KiB of value data in two
spans and incur a 16 KiB charge. For `m` merged spans with key lengths
`kᵢ` and `U` returned bytes, the [codec](../crates/threefs-storage/src/wire/ranges.rs)
predicts `11 + 10m + Σkᵢ` request bytes and `3 + 9m + U` reply bytes for
all-live results, before framing and compression.

Even 128 one-byte reads of distinct cold keys can require almost 128 MiB
of image reads. If each key independently has a 1% chance of stalling,
the chance of at least one stall is `1 − 0.99^128 ≈ 72%`. Shared disks and
caches can correlate stalls. Measure the whole call as well as individual keys.

## Research questions and tests

* [Hao et al., FAST 2026 §4.2][hao] fetch duplicate chunks once for a
  group of accelerators. Here merging stays within a key and a call. Compare
  scalar reads, batching alone and batching with interval merging. Count
  logical bytes including duplicates, unique bytes, framed traffic and
  bytes read from extents separately.
* [FalconFS, NSDI 2026 §4.4 and Fig. 11][falcon] examines the latency cost
  of opportunistic metadata merging. Test future cross-call merging only
  while compatible callers already wait for admission. Compare immediate
  dispatch at low load and burst arrivals under contention.
* [Rakaia, OSDI 2026 §§2.1 and 3.3][rakaia] separates scheduling messages
  from assigning TCP connections. Inject one slow cold key among hot reads.
  Compare sharing a connection with separate connections under the same
  total concurrency. Measure queue wait, disk service and response delay
  separately before changing scheduling.

**Falsify correctness first.** Compare against scalar slicing on immutable
data with shuffled duplicates, holes, adjacent spans, empty values, EOF
and tombstones. Reject invalid counts and sums before transport. Inject a
bad length, truncated reply, stale epoch and cold extent corruption outside
the slice. In seeded histories, alternate two whole-value patterns across
publication and lost acknowledgements. Reject mixed versions of one key
and a deliberately regressing tail reply. Cut the tail link and check that
clean-only calls still succeed. Cancel queued requests and check grant
conservation.

**Measure under equal offered work.** Replay identical timestamped traces
in randomized paired release runs. Sweep 1, 8, 32 and 128 ranges, overlap,
cache residency, dirty fraction and competing writers. Time from scheduled
arrival through the last required result. Report per-user and per-size
p50/p95/p99/max, errors, retries, peak live bytes and verified useful bytes
per second. Include concurrent scalar reads with the same in-flight byte
budget. Publish raw runs and paired uncertainty intervals. Reject any
configuration that exceeds a predeclared small-read p99 or error budget.
Keep simulation, loopback and matched-host comparisons [separate](EVIDENCE.md).

## Parts of large values

The engine stores one CRC32C for a whole extent, so a read of 4 KiB from a chunk
of 512 KiB used to load and check all of it. A replica now keeps a table with
one CRC32C for every 8 KiB of a large value. The table is made whenever the whole
image passes through, on a write or on a full read. Its entries are combined into
the CRC32C of the whole and compared with the stored one, so a table is proven
right before its first use. The disk format did not change.

- A read loads the blocks that it touches, on the io_uring path as on the plain
  one, and returns nothing that failed its check. A mismatch leads to a whole
  read, which alone decides what is damaged.
- A table belongs to one chunk handle, as cached images do, and so to exactly
  one version.
- Damage elsewhere in a chunk goes unnoticed by a small read. Scrubbing and
  whole reads find it.
- A listing with `peek` is the one exception to checked bytes. It returns the
  first bytes of large values as `unverified`, for surveys such as
  [garbage collection](GARBAGE_COLLECTION.md#speed-of-a-pass). It uses the table
  if there is one and never fills the cache.
- Every sixteenth small read of a chunk loads the whole of it into the cache of
  hot chunks, so popular chunks are still served from memory.
- Tables take at most 128 MiB per replica. That covers about 120 GB of 512 KiB
  chunks. Beyond that, and for the first read of a chunk after a restart, the
  whole chunk is read. The free tail of a slot could hold the table on disk.

[scalar]: https://github.com/mingley/3fsrs/blob/85833bbd1077d5606064e4773941b7daf2000fb2/crates/threefs-storage/src/chain.rs#L210-L230
[dirty]: https://github.com/mingley/3fsrs/blob/85833bbd1077d5606064e4773941b7daf2000fb2/crates/threefs-storage/src/replica.rs#L175-L191
[cache]: https://github.com/mingley/3fsrs/blob/85833bbd1077d5606064e4773941b7daf2000fb2/crates/threefs-storage/src/replica.rs#L62-L98
[crc]: https://github.com/mingley/3fsrs/blob/85833bbd1077d5606064e4773941b7daf2000fb2/crates/threefs-chunk/src/lib.rs#L123-L136
[client]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/StorageClientImpl.cc#L800-L898
[limits]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/StorageClient.h#L879-L912
[merge]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/StorageClientImpl.cc#L1675-L1748
[compat]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/StorageClientImpl.h#L756-L772
[prep]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc#L565-L664
[align]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/aio/BatchReadJob.cc#L78-L117
[full]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/aio/BatchReadJob.cc#L168-L224
[frags]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/aio/BatchReadJob.cc#L235-L356
[count]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/StorageClientImpl.cc#L1184-L1202
[check]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/StorageClientImpl.cc#L1814-L1829
[charge]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc#L411-L447
[dispatch]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc#L739-L839
[guard]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/fbs/storage/Common.h#L599-L604
[hao]: https://www.usenix.org/system/files/fast26-hao.pdf
[falcon]: https://www.usenix.org/system/files/nsdi26-xu.pdf
[rakaia]: https://www.usenix.org/system/files/osdi26-yang-rui.pdf
