# Garbage collection

`threefs-gc` removes what nobody needs any more from the replicated chains.

| Collector | Removes |
| --- | --- |
| `CacheCollector` | Cached blobs that are too old, unused for too long, or beyond the byte limit of their table. Also abandoned parts of large blobs |
| `FileCollector` | File chunks whose inode no longer exists |
| `BlobCollector` | Dead BlobKV chunks and old deletion markers, by calling the [client's maintenance](CACHE_CLIENTS.md) |

`CacheCollector::measure` reports the same statistics of a table as an eviction
pass, but removes nothing, not even abandoned parts. `last_uses` gives the last
use of listed blobs, merged over all replicas.

`GcWorker` runs any number of them side by side, pauses between passes and keeps
the latest report of each. Deleted files, directories and expired sessions are
not its business. The [metadata service](METADATA.md) collects those itself.

**Status.** `threefs gc-worker` works on a running cluster, as one pass or as a
daemon, and on a local directory. It evicts by last use on a cluster. [Timings](#speed-of-a-pass) exist for
tables of up to 300,000 blobs on one machine, not for several machines.

```sh
export THREEFS_CERTIFICATE_DIR=worker-1    # if the cluster has certificates
threefs gc-worker cache cluster:MANAGERS TABLE --max-idle=86400 --max-bytes=100000000000 --every=600
threefs gc-worker files cluster:MANAGERS --every=3600
threefs gc-worker blobs cluster:MANAGERS TABLE --every=3600
threefs gc-worker cache DIR TABLE --max-bytes=100000000
```

With `--every` it repeats the pass and prints a line for each. Without it, one
pass prints a full report. Run one process per table and kind. Each pass asks the
managers for the current chains and covers those of every earlier version of the
chain table, because old data stays where it was written.

- **BlobKV after a change of chain table 1:** the records of keys stay on the
  chains of its first version, and that is where the collector looks them up.
  Chunks are looked for on the chains of every version.
- **`files` on a cluster:** an inode has to be missing for a day, and the worker
  remembers that only while it runs. A single pass therefore reports and removes
  nothing, unless it gets `--wait=0`.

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
the `BACKGROUND` flag. Looking up a blob through an ordinary client
counts as use, because it reads the head of the blob. Listing a table does not,
except for blobs in stripes, whose heads take an ordinary read. `threefs kvcache ls`,
`stat` and `collect` read in the background and do not count. The collector asks
every serving replica with `list_accesses`, at the chain version of one routing
snapshot. If the chain changed meanwhile, the page fails and the next pass
repeats it.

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

### Speed of a pass

`cargo run --release --locked -p threefs-gc --example gc_pass` starts a manager
and three storage servers as processes, fills a table and runs `gc-worker` while
clients read and write at a fixed rate. Everything shared one machine with four
cores and one disk, and the blobs were in the page cache. Client delays count from
the moment a call was due.

A pass over 100,000 blobs of 1000 bytes that removes nothing took 1.3 to 1.7 s.

**Large blobs.** A listing used to load every value whole to find out whether it
was live. Now a collector asks for a *survey*: storage returns the first bytes of
each value and leaves the rest of a large one alone. Four passes over 8,000 blobs
of 256 KiB, two before the change and two after, alternating:

| Pass | Whole values | Survey |
| --- | --- | --- |
| First after a restart of the storage servers | 1.19 and 0.83 s | 0.21 and 0.09 s |
| Later ones, median of three | 0.16 and 0.14 s | 0.24 and 0.13 s |

Later passes gain nothing here, because a server remembers
[block checksums](READ_DESIGN.md#parts-of-large-values) for about 120 GB of large
values per replica. By design, replicas with more data than that forget and would
load whole values on every pass. No replica that large was tried.

- **What a survey does not check:** the checksum of the whole value. Metadata of
  a blob has a checksum of its own, and whatever fails that is read again in the
  ordinary, verified way. A removal still names the version, which comes from the
  index and not from the value.
- **Consequence:** a pass no longer reports damage in the data of a large blob or
  chunk. Reads and scrubbing find it.

With passes back to back, which is far more than any real schedule, the median
delay of reads rose by 0.6 to 1.8 ms and that of writes by 4 to 7 ms, with either
way of listing. Two runs cannot tell the two apart.

**More data than memory.** The three storage servers shared 2.5 GiB, and 1.75 GiB
for the second run with small blobs. Their own caches took about 1.1 GiB of that.
Four chains of three copies, on one fast disk (3 GB/s). Each line has two runs:

| Table | On disk | Pass, steady | First after a restart | Read from disk per steady pass |
| --- | --- | --- | --- | --- |
| 16,000 blobs of 256 KiB | about 12 GB | 0.21 to 0.35 s | 0.37 and 0.39 s | 65 to 146 MiB |
| 300,000 blobs of 1000 bytes | 3.6 GB | 1.2 to 1.6 s | 1.5 and 1.7 s | 184 to 616 MiB |

The cached data of the servers was dropped before the restart. A pass thus costs
5 to 25 µs for each blob, in memory or not. Evicting half of the table took 2.5
and 2.7 s for the large blobs, and 24.7 and 23.8 s for the small ones.

Client delays over both runs, as p50 / p99 in milliseconds. Eviction of large blobs
has only one run, because the benchmark itself failed in the other.

| Calls | Alone | Passes back to back | Evicting |
| --- | --- | --- | --- |
| Reads of 256 KiB, 500/s | 2.4 to 2.5 / 6.2 to 8.5 | 2.2 to 2.9 / 6.7 to 8.1 | 2.4 / 8.3 |
| Writes of 256 KiB, 50/s | 3.9 to 4.1 / 6.8 to 19.9 | 5.2 to 6.0 / 9.3 to 11.2 | 3.9 / 30.8 |
| Reads of 1000 bytes, 1000/s | 0.9 to 1.1 / 1.7 to 1.9 | 1.2 to 1.3 / 2.3 to 2.7 | 2.1 to 2.4 / 6.4 to 6.5 |
| Writes of 1000 bytes, 100/s | 2.2 to 2.3 / 3.2 | 2.9 to 3.3 / 4.7 to 5.7 | 7.9 / 16.1 to 16.7 |

A slower disk would change this, above all for small blobs, where a pass reads a
block of 4 KiB for most of them. Scans for orphaned file chunks list in the same
way, but were not timed.

Every removal is a durable write, so eviction takes longer than a scan. Evicting
30,000 of 60,000 blobs of 1000 bytes, one run each, by removals at once per chain
(`--concurrency`, four chains):

| Removals at once | Time | Read p50 / p99 | Write p50 / p99 |
| --- | --- | --- | --- |
| 4 | 24.9 s | 2.6 / 25.7 ms | 17.0 / 113.6 ms |
| 16 (default) | 12.3 s | 4.4 / 15.8 ms | 23.5 / 79.1 ms |
| 64 | 10.8 s | 8.1 / 42.1 ms | 58.0 / 146.6 ms |

Without a collector, the median was 1.4 to 1.9 ms for reads and about 9.3 ms for
writes. The default halves the time of an eviction, at the cost of a higher median
delay for clients. Use a lower number where that matters more.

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
- A cluster of separate processes with certificates. A blob that only the last
  replica served outlives newer ones, passes do not count as reads, an orphaned
  chunk goes while the files next to it stay, and the daemon outlives a killed
  storage server.
- Storage servers that forget removals during a pass. In one test another client
  removes, replaces and recreates blobs between their listing and their removal.
  In another, two collectors, three clients and constant forgetting race.
- Full disks: `full_disks_give_all_their_space_back` in
  [reclaim.rs](../crates/threefs-cli/tests/reclaim.rs), run with `--ignored`. Files
  and cached blobs fill six storage servers in separate processes until writes are
  refused, while the erasure coding worker and the collectors run. Then
  everything is removed, three times over. All data read back exactly, each round
  had room for as much as the first (1.0 GiB), and every replica had all its space
  back 80 to 86 s after the removals. Storage remembers removals for a minute there.
  An audit with its own reading of the key formats finds any chunk without an
  owner, any stripe that lacks a fragment and any difference between replicas.
- Full disks with faults: `faults_on_full_disks_lose_no_data_and_no_space` in
  [reclaim_faults.rs](../crates/threefs-cli/tests/reclaim_faults.rs), run with
  `--ignored`, Linux only. Six writers keep files, cached blobs and key-value
  blobs on four storage servers with sixteen targets of 160 MiB. Two erasure
  coding workers, four collector daemons and the collectors in the test itself run
  at the same time, while servers, workers and daemons are killed, paused and
  restarted, targets are disabled and disks are taken away. Afterwards everything
  confirmed has to be there, every chunk needs an owner, and once all is removed,
  every replica needs all its space back. Four runs of 10 minutes each, with seeds
  11 to 14 and 579 faults together, all passed. The replicated targets were 70% in
  use on average and 90% at most, and writers were refused 21,695 times. All space
  was back 212 to 222 s after the removals, of which 150 s is the wait for parts of
  unfinished blobs. Short runs prove little: a planted defect, an erasure coding
  worker that does not wait for unfinished stripes, lost a file in one of two
  runs of 45 seconds, and the other run was stopped before its last checks. Another,
  collectors that do not wait for unfinished cached blobs, went unnoticed in two
  such runs, also stopped before the end.
- Striped blobs on durable chains. The fragments go once their keys are evicted.

Eleven deliberate defects, such as asking only one replica, ignoring a restart or
removing without a version, each made at least one of these tests fail.
