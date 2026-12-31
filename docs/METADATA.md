# Metadata service

`threefs-meta` keeps the file system tree in an ordered transactional key-value
store. DeepSeek's 3FS uses FoundationDB for that. This document describes the
Rust store that takes its place here, how it is tested, and what it gains from
partitions.

## Decision

Do we need a separate database for metadata? Not for speed, and not for correct
transactions on one node. We do still need replication: the store below is one
process, so its node is a single point of failure. Every operation goes through
the `TransactionalKv` trait, so a replicated store or a FoundationDB adapter can
replace it without a change to the POSIX code.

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

A batch in the log carries its own offset, the store's identity and a CRC. A
torn last batch is dropped at open. Damage before it is an error, never a
silent loss.

## Tests

`cargo test -p threefs-meta` runs all of these.

| Property | Test |
| --- | --- |
| Strict serializability with 1, 8 and 256 partitions | Concurrent list-append transactions. A checker rebuilds the dependency graph with real-time order and rejects any cycle |
| The same across power loss | 12 seeds with 6 crashes each. A crash loses the sync, keeps random pages of the last batch, or keeps a prefix |
| Damage is detected | Corruption before the last batch must fail the open |
| POSIX behaviour | Path and link resolution, permissions, sticky and set-ID bits, immutable files, rename rules, open-unlinked files, listings in pages |
| Several servers on one store | Random directory moves never make a cycle or lose a directory. Exclusive creation has one winner |
| File lengths | Concurrent writers, late reports from before a truncation, lazy lengths, and expired sessions with unsynced data |
| Garbage collection | Repeated after storage errors, and leaves no key and no chunk |

Removing the check of point reads, the check of range reads, or the wait for
durability each made the serializability tests fail.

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

This is not a comparison with FoundationDB or with DeepSeek's service, which
were not run. `nobarrier` and a virtual disk also make a sync cheaper than on
many real drives. A slower sync favours neither variant at low concurrency.

## Limits

- One process owns the store. It is not replicated, and there is no failover.
- All metadata has to fit in memory. A file with a short name takes
  about 550 bytes, so 64 GiB hold roughly 120 million files.
- `threefs meta serve` has no storage client yet. Removed files keep their data,
  and lengths that must come from storage fail with `Unavailable`. The library
  takes any `FileStorage`.
- The server trusts the identity in each request.
- Read sessions, blob directories, layout migration and the meta cache directory
  are not implemented.
