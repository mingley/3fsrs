# Metadata service

`threefs-meta` keeps the file system tree in an ordered transactional key-value
store. DeepSeek's 3FS uses FoundationDB for that. This document describes the
Rust store that takes its place here, how it is tested, and what it gains from
partitions.

## Decision

Do we need a separate database for metadata? No. One process with partitions
gives correct transactions at a high rate, and it can replicate its log itself.
What it needs from outside is a small register that says who is primary. The
price is that every server holds all metadata on its disk, where FoundationDB
spreads it over many. Memory only has to hold what is in use. Every operation goes through the
`TransactionalKv` trait, so another store can replace this one without a change
to the POSIX code.

## Design

- **One partition per directory.** The first byte of each key is a slot, and
  the slots are spread over 1 to 256 ordered partitions with a lock each. An
  inode ID ends in its slot. A file takes the slot of its directory, and a new
  directory gets a pseudorandom one. A directory, its entries, its files and
  their write sessions are therefore together, and create, stat, list, sync and
  close of one directory use one partition.
- **Optimistic transactions.** A commit locks the partitions that it touched in
  index order, checks that its reads are current, and applies its writes. A
  rename between directories takes two or three locks. There is no two-phase
  commit.
- **One log.** Commits append to a shared buffer while they hold their locks,
  so the log order is a serial order across partitions. One disk sync covers
  every commit that queued up behind the previous one.
- **Early lock release.** Locks are not held during the sync. A transaction that
  read a commit which is not yet durable waits for it before it answers.
- **Directory times do not conflict.** They are a separate key with a "maximum"
  write that reads nothing. Concurrent creations in a directory only conflict if
  they use the same name.
- **Retries are recognized.** A repeated creation finds its request ID in the
  entry. Removal, rename and truncation keep a record for ten minutes.

- **Memory first, then sorted files.** See [below](#more-metadata-than-memory).

A batch in the log carries its own offset, the store's identity and a CRC. A
torn last batch is dropped at open. Damage before it is an error, never a
silent loss.

## More metadata than memory

While everything fits into memory, every read is answered from there and nothing
waits for a disk. Above the limit, `--memory MIB` or half of the machine's
memory, a server gives up whole partitions, the least read ones first. Their
entries then come from disk through a cache of 8 KiB blocks.

- **Snapshots are incremental.** A snapshot writes the keys that changed since
  the last one into one sorted file, and drops the log before it. It follows
  each 256 MiB of log, whatever the size of the store. Before, it wrote
  everything each time.
- **Files are merged in the background,** the newest of similar size together.
  Their number grows with the logarithm of the data. A Bloom filter for each
  file lets most lookups read one block.
- **What is in memory and not in a file** is only what changed since the last
  snapshot. An entry leaves memory after the file that has it is on disk and
  listed.
- **Conflicts** are found without the old versions. A transaction remembers how
  far its partition was when it read, and fails if what it read changed since
  then, or if an entry left memory that could have.
- **Another replica** gets the files as they are, in one stream.

Filters and indexes stay in memory, about 1 to 2 percent of the data. Changes
since the last snapshot also do, on top of the limit.

Alternatives: RocksDB would be C++. Existing Rust stores would bring a second log
and a second sync for each commit, or a tree that writes in place. Here the
files never change, and the one log stays the only thing that a commit waits for.

## Files that are deleted while open

A client reports the files that it has open along with its lease on write
sessions, three times per removal delay. After its last name is gone, a file
keeps its data until no client has reported it for one removal delay. Without
readers, that is one delay after the deletion. The reports live only in the
memory of the primary, which also removes the data. A new primary waits one full
delay for reports before it removes any file. A client that cannot reach the
primary for a whole delay loses this protection, and so does everyone with
`--removal-delay 0`.

DeepSeek's service keeps these reports in a separate one, the meta cache
directory. Here the server that needs them has them.

## Moving a file to another layout

`threefs fs migrate` and `FsClient::migrate` copy a file to another chain table,
chunk size or stripe. The file stays readable. Chunk keys contain a layout
version, so the copy and the original never meet, and the commit exchanges the
two in one transaction. Holes stay holes.

- A file that is open for writing is refused. Whoever opens it for writing later
  goes first: the open drops the copy, and the migration fails. DeepSeek's
  service refuses such an open instead, so a crashed migration there blocks
  writers until someone repairs it.
- What is left over, copy or original, is removed after the removal delay. A
  client that still reads from the old place then looks up the new one. Until
  then it can miss what others write to the file after the move, unless it opens
  the file again.
- A copy whose client crashed takes up space until the file is next opened for
  writing, moved or deleted.
- A client whose write session expired, and whose file moved before it wrote
  again, gets an error from the next sync or close.

One client copies one file. There is no service that moves many files.

## Replication

One replica is the primary. It runs every transaction, and sends its log to the
backups while it writes it to its own disk. A commit counts once **every**
member of the current view has it on disk. A view is a primary, its backups and
an epoch. An `Arbiter` outside of the group stores it and only replaces it if
the epoch is still the expected one.

Two copies survive one failure this way. A majority protocol needs three for
that. In exchange, a failed backup stops commits until the primary has replaced
the view, which takes one lease.

| Event | What happens |
| --- | --- |
| A backup fails | The primary moves to a view without it |
| The primary fails | After a grace period, the backup with the longest log becomes primary of the next view. Any backup in the view has every confirmed commit |
| A replica returns | It gets the missing log. It gets a snapshot instead if that log is gone, or if its own contains commits that never counted. It joins the view once it has caught up |
| Fewer copies than `min_copies` are left | Reads go on. Commits wait for ten seconds and then fail with an unknown outcome |

The primary answers reads alone, but only while it holds a lease from every
backup. It counts the lease from before it asked, and the backup waits a third
longer from its reply. The clocks may differ, but their rates must stay within a
quarter of each other.

The default lease is 1.5 s, so a failover takes about 2 to 3 s.

### Reads from backups

A backup answers any request that changes nothing: `stat`, listings, path
resolution and opening a file to read. It asks the primary how far the log is
confirmed, checks that its own log is the same up to there, and reads its own
tables. If it saw something newer, it asks again before it answers. A read
therefore includes every change that anyone was told about before it began, as on
the primary. One question covers all reads that arrived before it was sent.

A backup needs the primary for this. Without one it refuses to answer. Changes
that arrive at a backup fail with `Unavailable` and have no effect.

Changes still go through one primary. Several primaries, each with a part of the
directories, would need a commit protocol across groups for every rename and
link between them, and for each new directory placed elsewhere. Reads are the
larger part of most file system loads, so spreading them came first.

The [replicated managers](MANAGEMENT.md) keep the view of a cluster's metadata
servers. `threefs meta format` records the first primary, once, and `threefs meta
run` starts each server. A change of the view takes a majority of the managers.
Without one, the current primary goes on, but nobody can take over from it, and
it cannot drop a failed backup.

### When the managers forget

If the managers are set up anew or restored from an old state, their record is
missing or older than the copies. Copies then refuse to start, and refuse the log
of a primary with an older epoch. So a server without data that is named by
mistake cannot overwrite them while its epoch is lower than theirs.

1. Give the managers the same chain tables as before. Files refer to the version
   of the table that placed them, and would point to other chains otherwise. An
   [export of the managers' state](MANAGEMENT.md) keeps them.
2. Stop all metadata servers, and run `threefs meta inspect DIR` for each. The
   greatest epoch, and then the greatest position, has every confirmed change.
3. Run `threefs meta recover MANAGERS ID=ADDR DIR` on that machine.
4. Start all servers. The others copy what they lack.

The new epoch contains the current time in its upper half. It therefore is
higher than all earlier ones, and differs even if someone recovers from one copy
and later from another that does not know of the first attempt.

### Going back to an older copy

If every newer copy is lost, `threefs meta recover MANAGERS ID=ADDR DIR
--accept-loss` starts from an older one, such as a backup of a stopped server's
directory. All later changes are gone, and newer copies on other servers are
replaced. Restart all mounts afterwards. Files that were deleted after the copy
was made come back without their data if the storage servers have removed it.

Without that command, an older disk must not go unnoticed:

- A primary writes each epoch to its disk before the managers can record it. If
  the record names it with a later one, it refuses to start.
- Before it takes its place again, a primary asks the other active copies. If one
  has a longer log, that one takes over, and nothing is lost.

An older disk stays unnoticed if the view has not changed since the copy was made
and no other active copy answers. A single server that is rolled back without a
restart in between is the likely case.

## Tests

`cargo test -p threefs-meta` runs all of these.

| Property | Test |
| --- | --- |
| Strict serializability with 1, 8 and 256 partitions | Concurrent list-append transactions. A checker rebuilds the dependency graph with real-time order and rejects any cycle |
| The same across power loss | 12 seeds with 6 crashes each. A crash loses the sync, keeps random pages of the last batch, or keeps a prefix |
| The same across failovers | Three replicas and six clients that also use replaced primaries. Random crashes, one-way partitions, lost and late messages, late or unanswered view changes, and torn log writes. At the end all copies must be equal. The search with more seeds found three faults that the fixed seeds did not, see below |
| Reads from backups | Half of the clients in the failover test also read from backups. Leaving out the question before a read, or the wait after it, makes the checker fail. A unit test covers logs that differ |
| An isolated primary stops in time | It fails reads before another replica serves |
| A lost disk is noticed | A backup that returns empty never becomes primary |
| More metadata than memory | Random transactions with scans against a sorted map, with limits down to zero. The failover and power loss tests use random limits too |
| An interrupted snapshot or merge | It stops at each step that changes a file, and then goes on or opens again. Nothing is lost, and no file is left over |
| A copied snapshot | It can hold parts of later commits. The receiver answers nothing, and cannot be primary, before it has the rest |
| A forgotten view is noticed | Copies refuse a record that is older than their own log, and an empty server that it names cannot overwrite them. After a recovery all data is there. Also with three servers and real managers |
| An older disk is noticed | The primary returns with a copy of its directory from before a confirmed change. Another copy takes over, or it refuses to start. After an explicit recovery, all servers have the older state. Also with three servers and real managers |
| Servers with real managers | Three servers over TCP replace a stopped primary, take it back as a backup, and record every change of the view |
| Damage is detected | Corruption before the last batch must fail the open |
| POSIX behaviour | Path and link resolution, permissions, sticky and set-ID bits, immutable files, rename rules, open-unlinked files, listings in pages |
| Several servers on one store | Random directory moves never make a cycle or lose a directory. Exclusive creation has one winner |
| File lengths | Concurrent writers, late reports from before a truncation, lazy lengths, and expired sessions with unsynced data |
| Deleted data in a real cluster | Separate processes, with and without certificates. The chunks of a deleted file disappear from the storage servers |
| Garbage collection | Repeated after storage errors, and leaves no key and no chunk |

Removing the check of point reads, the check of range reads, or the wait for
durability each made the serializability tests fail. So did confirming commits
before the backups have them. Ignoring the lease, or taking over without the
grace period, failed the test of the isolated primary.

The memory limit came with 15 deliberate mistakes, such as forgetting the keys of
a failed snapshot. Five of them passed at first and led to more tests. Now each
makes a test fail. Running the failover test with more seeds then found three
real faults, each in one of several hundred schedules:

- A backup that had received a snapshot did not save some later changes, and
  fell back to older values once they left memory. This was new.
- A backup could answer from a snapshot that held only a part of a commit. This
  was possible before as well.
- A first primary that stopped twice before its first log entry took its empty
  directory for a lost disk.

With all three fixed, about 4,100 schedules ran without a failure.

## Experiment: 256 partitions against 1

`meta_load` runs closed-loop clients in the server's process. It leaves out the
network and measures the store and the POSIX code. The single-partition variant
is the same program with one lock.

```console
cargo build --release -p threefs-meta --example meta_load
target/release/examples/meta_load memory 1,256 1,4,16,64 250 3
target/release/examples/meta_load DIR 1,256 1,4,16,64 250 3
```

Commit f600056 with this example added, Rust 1.100.1, release profile. Virtual
machine with 4 vCPUs (Intel Xeon, 2.1 GHz), 15 GiB of memory, Linux 6.18, ext4
with `nobarrier` on a virtual disk. No builds ran at the same time. Each number
is the median of 3 rounds of 250 ms per cell. Rounds alternated the order. Each
client has its own directory with 1000 files. `create_shared` puts all clients
into one directory. `readdir_100` returns 100 names with attributes.

In memory, in thousands of operations per second with p99 latency:

| Operation | Clients | 1 partition | 256 partitions | Ratio |
| --- | ---: | ---: | ---: | ---: |
| `create` | 1 | 328.5 k, 7 µs | 308.8 k, 7 µs | 0.9 |
| `create` | 4 | 147.5 k, 109 µs | 716.8 k, 12 µs | 4.9 |
| `create` | 16 | 130.8 k, 112 µs | 723.9 k, 14 µs | 5.5 |
| `create` | 64 | 119.6 k, 114 µs | 819.6 k, 15 µs | 6.9 |
| `create_shared` | 1 | 302.0 k, 8 µs | 261.6 k, 10 µs | 0.9 |
| `create_shared` | 4 | 112.9 k, 122 µs | 122.5 k, 112 µs | 1.1 |
| `create_shared` | 16 | 106.5 k, 133 µs | 114.9 k, 117 µs | 1.1 |
| `create_shared` | 64 | 105.6 k, 130 µs | 125.0 k, 111 µs | 1.2 |
| `stat` | 1 | 499.4 k, 4 µs | 544.2 k, 4 µs | 1.1 |
| `stat` | 4 | 825.0 k, 10 µs | 1196.5 k, 7 µs | 1.5 |
| `stat` | 16 | 770.1 k, 10 µs | 1048.2 k, 8 µs | 1.4 |
| `stat` | 64 | 726.6 k, 12 µs | 1027.5 k, 8 µs | 1.4 |
| `readdir_100` | 1 | 13.4 k, 118 µs | 14.2 k, 106 µs | 1.1 |
| `readdir_100` | 4 | 38.8 k, 174 µs | 55.2 k, 108 µs | 1.4 |
| `readdir_100` | 16 | 36.6 k, 170 µs | 48.6 k, 150 µs | 1.3 |
| `readdir_100` | 64 | 36.4 k, 202 µs | 49.5 k, 139 µs | 1.4 |
| `rename` | 1 | 210.2 k, 10 µs | 264.0 k, 9 µs | 1.3 |
| `rename` | 4 | 84.3 k, 152 µs | 458.0 k, 38 µs | 5.4 |
| `rename` | 16 | 74.2 k, 169 µs | 302.4 k, 56 µs | 4.1 |
| `rename` | 64 | 76.3 k, 171 µs | 263.8 k, 59 µs | 3.5 |

Every change durable before its reply:

| Operation | Clients | 1 partition | 256 partitions | Ratio |
| --- | ---: | ---: | ---: | ---: |
| `create` | 1 | 7.0 k, 532 µs | 6.6 k, 562 µs | 0.9 |
| `create` | 4 | 17.3 k, 1029 µs | 19.1 k, 883 µs | 1.1 |
| `create` | 16 | 64.7 k, 720 µs | 72.5 k, 805 µs | 1.1 |
| `create` | 64 | 87.0 k, 1612 µs | 197.3 k, 1209 µs | 2.3 |
| `create_shared` | 1 | 7.7 k, 499 µs | 6.3 k, 654 µs | 0.8 |
| `create_shared` | 4 | 20.8 k, 748 µs | 17.6 k, 953 µs | 0.8 |
| `create_shared` | 16 | 57.1 k, 1249 µs | 71.3 k, 668 µs | 1.2 |
| `create_shared` | 64 | 86.3 k, 2683 µs | 100.0 k, 2018 µs | 1.2 |
| `stat` | 1 | 531.2 k, 4 µs | 488.8 k, 6 µs | 0.9 |
| `stat` | 4 | 727.6 k, 11 µs | 1020.2 k, 9 µs | 1.4 |
| `stat` | 16 | 653.6 k, 12 µs | 906.2 k, 10 µs | 1.4 |
| `stat` | 64 | 606.8 k, 14 µs | 950.4 k, 9 µs | 1.6 |
| `readdir_100` | 1 | 13.2 k, 124 µs | 13.7 k, 105 µs | 1.0 |
| `readdir_100` | 4 | 25.6 k, 261 µs | 31.7 k, 256 µs | 1.2 |
| `readdir_100` | 16 | 26.9 k, 264 µs | 33.3 k, 273 µs | 1.2 |
| `readdir_100` | 64 | 26.4 k, 290 µs | 33.7 k, 273 µs | 1.3 |
| `rename` | 1 | 4.3 k, 877 µs | 5.9 k, 661 µs | 1.4 |
| `rename` | 4 | 18.8 k, 782 µs | 18.1 k, 845 µs | 1.0 |
| `rename` | 16 | 44.6 k, 920 µs | 66.4 k, 795 µs | 1.5 |
| `rename` | 64 | 43.7 k, 3754 µs | 114.4 k, 1825 µs | 2.6 |

The result holds where it should:

- With 64 clients, durable creation is 2.3 times and durable rename 2.6 times
  as fast, with a lower p99. In memory the factors are 6.9 and 3.5.
- One client gains nothing. Neither does durable work with few clients, because
  it waits for the disk. Differences below about 20% are noise here.
- A single lock gets slower with more threads, because they queue up and sleep.
  Part of the large in-memory factors is that loss. Against the best rate of
  one partition at any client count, 256 partitions create 2.5 times as fast on
  4 cores.
- One busy directory is still one partition, and gains nothing. It takes about
  100,000 durable creations per second.

## Results with more metadata than memory

`meta_big` fills a store with 10 million files in 10,000 directories, and runs 64
clients in the server's process on 4 vCPUs. `hot` uses 1% of the directories. The
files take 1.9 GiB on disk, and 4.0 GiB of tables in memory. Operations per
second with median and p99 latency:

| Limit | `stat`, hot | `stat`, any file | List 100, any directory | Create, any directory |
| --- | ---: | ---: | ---: | ---: |
| Everything fits | 859 k, 4 µs, 12 µs | 558 k, 7 µs, 21 µs | 25.7 k, 143 µs, 307 µs | 156 k, 336 µs, 1.2 ms |
| 1024 MiB | 406 k, 9 µs, 25 µs | 165 k, 21 µs, 150 µs | 13.9 k, 309 µs, 510 µs | 121 k, 413 µs, 2.3 ms |
| 256 MiB | 353 k, 11 µs, 26 µs | 146 k, 25 µs, 65 µs | 11.1 k, 369 µs, 489 µs | 107 k, 449 µs, 3.2 ms |
| 256 MiB, 1.3 GiB with the kernel's cache | 323 k, 11 µs, 28 µs | 36 k, 1.6 ms, 5.9 ms | 8.1 k, 477 µs, 68 ms | 99 k, 491 µs, 3.2 ms |

In the second and third row the kernel still had the files in its own cache. The
last row limits that as well, so most reads of any file reach the virtual disk.
These are single runs of 8 seconds, with a noise of about 20%.

A start takes 7.8 s when everything is loaded, and 0.5 s with 256 MiB. The
process used 250 MiB after that start, and 850 to 900 MiB after the creations.

When everything fits, this costs little. Against the version before, over three
alternating rounds with 64 clients, listings were 3 to 5 percent slower, and
other operations within noise. In shorter runs, before the first snapshot, listings
were up to 17 percent slower.

## Cost of replication

The same program with 256 partitions and two or three copies, over loopback TCP.
All copies share one disk and 4 vCPUs here, so they compete for both. Separate
servers would not, but their network is slower than loopback. Medians of 3
rounds, on the commit that added replication:

| Operation | Clients | One copy | Two copies | Three copies |
| --- | ---: | ---: | ---: | ---: |
| `create` | 1 | 6.5 k, 561 µs | 3.2 k, 1145 µs | 3.2 k, 834 µs |
| `create` | 16 | 68.6 k, 729 µs | 20.0 k, 2026 µs | 23.7 k, 1777 µs |
| `create` | 64 | 164.9 k, 1250 µs | 48.4 k, 7019 µs | 56.9 k, 2887 µs |
| `create_shared` | 1 | 6.0 k, 669 µs | 2.8 k, 1132 µs | 2.8 k, 1040 µs |
| `create_shared` | 16 | 62.0 k, 870 µs | 19.5 k, 2164 µs | 22.6 k, 1774 µs |
| `create_shared` | 64 | 85.5 k, 2045 µs | 43.8 k, 3588 µs | 48.4 k, 4333 µs |
| `stat` | 1 | 506.7 k, 4 µs | 515.7 k, 4 µs | 502.6 k, 4 µs |
| `stat` | 16 | 909.6 k, 9 µs | 817.1 k, 10 µs | 812.6 k, 13 µs |
| `stat` | 64 | 838.5 k, 11 µs | 800.1 k, 11 µs | 835.3 k, 11 µs |
| `readdir_100` | 1 | 13.9 k, 121 µs | 12.8 k, 178 µs | 14.1 k, 110 µs |
| `readdir_100` | 16 | 39.5 k, 244 µs | 42.3 k, 222 µs | 38.8 k, 185 µs |
| `readdir_100` | 64 | 37.8 k, 220 µs | 45.3 k, 177 µs | 42.6 k, 202 µs |
| `rename` | 1 | 5.7 k, 643 µs | 2.4 k, 1059 µs | 3.1 k, 861 µs |
| `rename` | 16 | 61.7 k, 878 µs | 20.5 k, 2664 µs | 17.4 k, 7265 µs |
| `rename` | 64 | 101.1 k, 1570 µs | 37.2 k, 4478 µs | 39.3 k, 7933 µs |

With 64 clients, two copies create about 48,000 files per second, 3.4 times less
than one. The third copy costs nothing measurable, since the backups work at the
same time. Reads cost the same with any number of copies.

The [system comparison](SYSTEM_COMPARISON.md) measures the real servers against
DeepSeek's service on FoundationDB. `nobarrier` and a virtual disk also make a sync cheaper than on
many real drives. A slower sync favours neither variant at low concurrency.

## Reads with backups

`meta_reads DIR 2 64 1500 5` runs each server on one processor of its own, and
all clients on the other two, over loopback TCP. Medians of five rounds, or of
three with three copies, in requests per second.

| Load, 64 clients | Primary only | Two servers | Gain |
| --- | --- | --- | --- |
| `stat` | 92,600 | 149,400 | 1.6x |
| List 100 names with attributes | 9,100 | 14,600 | 1.6x |
| `stat` while 16 clients create files | 62,500 | 95,800 | 1.5x |
| List while 16 clients create files | 8,700 | 13,000 | 1.5x |

With three copies, listing went from 9,300 to 18,600 with all three servers,
2.0x. `stat` could not show a gain from the third, because a single processor
was left for all clients.

A lone reader is slower on a backup, which waits for one more round trip. With
two clients, one at each server, the rate was 27,200 instead of 40,000. Clients
do best with the primary until it is busy. These runs share one machine, so a
real network changes the numbers.

## Directories of blobs

`threefs fs mkblobs` makes a directory whose files the metadata service never
hears of. A put is one update on a storage chain for data that fits into a
chunk, so these files add no work to the one primary. They are written as a whole and never
change. [`blobdir.rs`](../crates/threefs-client/src/fs/blobdir.rs) describes the
format.

- The first chunk of a blob holds its attributes and first bytes. More data goes
  to other chunks before that, and replacing the first chunk publishes all of it.
  A reader sees one version, or fails once that version was replaced.
- A listing asks every chain of the directory and merges the names in order. It
  continues after a name, so changes elsewhere cannot make it skip or repeat one.
- The directory's chains, chunk size and stripe are fixed when it is made. It has
  no locks, and entries of any other kind are refused.
- Only the directory has rights. The client checks them, not the storage servers.
  A client can use an answer about the directory for 30 seconds, so a change of
  its rights takes that long to reach everyone.
- Removing the directory asks storage whether it is empty. Its data goes after
  the removal delay. A client that has not looked for 30 seconds looks again
  before it publishes a blob, so none appears after that.
- A put that is interrupted can leave chunks behind. `threefs fs blob-sweep` removes them
  after two days. Nothing calls it automatically.

Tests run two clients with lost requests and replies against a model, race
readers with writers, and count the chunks that remain.

With durable three-way chains in one process on one disk (`client_load`, 32
tasks, 4 KiB, three runs):

| | Ordinary file | Blob |
|---|---:|---:|
| Create, write, close | 3,185 to 3,753/s | 3,959 to 4,186/s |
| Open, read | 97,537 to 99,120/s | 109,597 to 110,854/s |

The gain is only 10 to 30 percent here, because the disk limits both. What this
is for is not measured: many storage servers behind one metadata primary.

[Mounts](FILE_CLIENT.md#directories-of-blobs-in-a-mount) show these directories too.

## No cache directory for metadata

DeepSeek's service coordinates caches that its servers keep in front of
FoundationDB. Here every server has all metadata itself, and a backup confirms
with the primary that its copy is current. There is no cache to coordinate.
Reports of open files are kept by the primary.

## Limits

- All servers have run on one machine only. Nothing here is tested across hosts.
- The set of servers is fixed when they start. Changing it means restarting each
  of them with the new list.
- A server takes at most 4096 connections. More clients than that could also keep
  the other servers from reaching it.
- One primary makes all changes. More servers add safety and faster reads, not
  faster changes. The file client [spreads its reads](FILE_CLIENT.md#metadata-from-every-server)
  while the primary is busy.
- Every server has all metadata on its disk, about 200 bytes for a file with a
  short name. In memory it takes about 420 bytes, and up to 550 with what the
  allocator adds. What does not fit is slower, see above.
- A partition is in memory as a whole or not at all. One very large directory
  cannot be there in part, only its most used blocks.
- `threefs meta run` places new files by the cluster's current chain table. It
  keeps the last known one while no manager answers.
- `threefs meta run` removes the data of deleted files, 64 files at a time. Files
  on storage that does not answer wait for a later round. A round that meets such
  failures stops this work after 30 seconds, so that sessions still expire.
  `threefs meta serve` has no storage, so the data stays there, and lengths that
  must come from storage fail with `Unavailable`.
- The server trusts the identity in each request.
