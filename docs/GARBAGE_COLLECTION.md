# Garbage collection

`threefs-gc` removes what nobody needs any more from the replicated chains.

| Collector | Removes |
| --- | --- |
| `CacheCollector` | Cached blobs that are too old, unused for too long, or beyond the byte limit of their table. Also abandoned parts of large blobs |
| `FileCollector` | File chunks whose inode no longer exists |
| `BlobCollector` | Dead BlobKV chunks and old deletion markers, by calling the [client's maintenance](CACHE_CLIENTS.md) |

`GcWorker` runs any number of them side by side, pauses between passes and keeps
the latest report of each. Deleted files, directories and expired sessions are
not its business. The [metadata service](METADATA.md) collects those itself.

**Status.** It works on chains that the same process coordinates.
`threefs gc-worker` makes one pass over a local cluster. **There is no daemon for
storage servers yet**, because the storage service does not offer guarded updates
and listings over the network. **Storage does not record reads yet either.** Rules
that depend on them fail with `Unimplemented` on real chains and are tested
against simulated read times. Eviction by creation time works today. No speed was
measured.

```sh
threefs gc-worker cache DIR TABLE --max-age=86400 --max-bytes=100000000000
threefs gc-worker files DIR
threefs gc-worker blobs DIR TABLE
```

## Safety

- A removal names the version that was examined. A blob or chunk that changed
  meanwhile stays.
- A pass keeps no durable state. It can stop anywhere, and several workers can
  cover the same chains.
- Only keys of the three kinds above are listed. A striped value is evicted by
  removing its key on the replicated chain. Its fragments are left to the
  [erasure-coding worker](ERASURE_CODING.md).
- A blob that cannot be read is reported and does not stop the rest of its
  chain. It stays, because its age is unknown.

## Eviction of cached blobs

`CacheRules` has three limits, and each is optional: `max_age` since the blob was
written, `max_idle` since its last read, and `max_bytes` for the table.

Any replica can answer a read, so the last read is the newest that *any* replica
remembers. The collector asks all of them. If one does not answer, nothing is
evicted on that page. A replica that has no entry for a blob says since when it
would know. A restarted replica therefore delays eviction. It does not make a
blob look unused.

A replica that leaves the chain takes what it knew with it. A blob that was read
only there can then go early. For a cache that is a miss and not a loss.

### How storage remembers reads

Each storage server keeps the last read time and a read count for the 900,000 most
recently read chunks of each target, in 16 MiB of memory. Nothing goes to disk.
When an entry has to make room, its time becomes the answer for every chunk
without an entry in the same small bucket. A forgotten chunk can look more
recently used than it is, never less. The record survives changes of the chain
and is lost in a restart.

Only versioned reads count, which is how cached blobs are read, and only without
the `BACKGROUND` flag. The collector asks with `list_accesses`.

Recording takes about 35 ns for a call with one chunk, and 25 ns per chunk in a
large call. The effect on whole calls was measured with 2 KiB chunks from memory
over loopback, on a shared four-core machine. There is no disk or network to wait
for, so this is close to the worst case. Rounds with and without recording
alternated, 240 pairs in a first series and 120 in a second after a rebase. The
table shows the median change in time per call with its 95% interval.

| Clients | Chunks per call | Different chunks | First series | Second series |
| --- | --- | --- | --- | --- |
| 1 | 1 | 1 | -0.3% (-2.1 to +2.2) | +1.0% (-1.7 to +3.3) |
| 16 | 1 | 1 | +0.2% (-1.6 to +1.5) | -0.2% (-1.8 to +2.3) |
| 16 | 1 | 64 | +0.9% (-1.4 to +2.3) | +3.1% (+0.6 to +4.5) |
| 16 | 32 | 64 | +1.5% (+0.4 to +2.6) | +1.0% (-1.9 to +3.0) |

Two intervals exclude zero. The 1.5% agrees with the cost per chunk. The 3.1% is
ten times what recording one chunk takes, and the first series did not show it,
so it is probably noise. That was not investigated further.
Rerun with `cargo run --release --locked -p threefs-storage --example access_log`.

For `max_bytes`, the first pass fills a histogram of idle time over the whole
table. If the table is too large, the histogram gives the age from which blobs
have to go, and a second pass removes them. This is least-recently-used order
across all chains, up to the width of a bucket, which is at most 1/8 of the age.
Memory does not grow with the table. The byte limit counts data only. Replicas,
parity and headers come on top.

| Topic | Upstream design | Here | Reason |
| --- | --- | --- | --- |
| Order of eviction | Decided per chain | Over the whole table | A chain with hot blobs keeps them while a cold chain gives up more |
| State of a pass | Candidates of a chain | One histogram | Constant memory, nothing to recover |

The upstream column follows the description of `gc_worker` in
[the specification](SPEC.md). Its code was not consulted or run.

A report has the number and bytes of retained blobs, the oldest and newest use,
quantiles of idle time and of the time from creation to the last read, and the
trees with the most reads. The last uses a fixed-size summary. Its counts are
never too low, and each comes with its largest possible error.

## File chunks without an inode

The metadata service removes the chunks of a file before its inode. A client
whose write session expired, or a write that was delayed, can store a chunk
after that. Only a scan finds it.

The scan lists a chunk first and asks for its inode second. An inode exists
before its first chunk, and inode IDs are never used twice, so a missing inode is
final. The rest of a large file is skipped once its inode is known to exist.

That reasoning needs the right metadata. With another cluster's, or an old
backup, nearly every chunk would look abandoned. So an inode has to be missing
for `wait` (one day by default), it is looked up again right before the removal,
and a pass removes nothing if more than `max_share` of the inodes are missing
(5% by default). The report then says `refused`. In a very small file system a
single stray chunk can exceed that share. It stays until an operator raises the
limit.

## Tests

`cargo test --locked -p threefs-gc`

- Reads on each replica, silent and restarted replicas, the order of eviction
  over several chains, and a blob replaced between decision and removal.
- 80 seeded races of two collectors with three clients, and 150 of two file
  collectors with three writers, on a store that loses requests and replies.
  Nothing goes early, and nothing is left behind.
- A late write to a deleted file, with the real metadata service.
- All three collectors at once on one durable chain of three replicas.
- Striped blobs on durable chains. The fragments go once their keys are evicted.

Eleven deliberate defects, such as asking only one replica, ignoring a restart or
removing without a version, each made at least one of these tests fail.
