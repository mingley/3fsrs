# Small writes without rewriting the chunk

A client sends only the bytes it changes, but a chunk is 512 KiB by default.
Until this change the head built the complete next image, and all three replicas
wrote it to a free extent. A 4 KiB overwrite cost three writes of 512 KiB. Now
the replicas store and forward small writes as patches.

## On disk

A chunk version is a base extent and up to 8 layers. A layer is one extent in a
small slot with up to two changed ranges of the image: the header with its
receipts, and the data. Later layers win where they overlap.

* **The old version stays as it is.** A layer goes to a free slot and is synced
  before its log record, in the order used for whole chunks. A crash leaves the
  old version or the new one.
* **The log record holds the new layer only.** It names the version and checksum
  that it changes. Replay refuses a record whose base is missing. A rewritten log
  has one record per version with all of its layers.
* **Versions share extents.** A slot is free once no version, reader or log
  record that a crash could bring back needs it. Compaction moves every extent
  of a chunk.
* **The checksum covers the whole image.** It is combined from the checksums of
  8 KiB blocks. The old bytes of a changed block are read and verified first, so
  a write cannot seal damage under a new checksum.
* **A chunk is written whole again** when it has 8 layers, or when its layers
  would hold more than half of its length.

Only images over 80 KiB are patched, and only by writes of up to a quarter of the
value that leave no gap after its end.

## Along the chain

The head works out the checksums of the result. It sends the base version, the
changed ranges and those checksums. A replica applies the patch if its committed
version is that base. Otherwise it changes nothing and refuses, and the head
sends the complete image. A replica that returns or has damaged data therefore
takes the same path as before. Replicas may keep the same image in different
extents, because they compare images and never extents.

A replica does not read blocks that the patch leaves alone. Damage there stays
visible to reads and scrubs, until the chunk is written whole and the replica
takes a complete image.

## Results

One 4 vCPU cloud machine with all processes on it: three managers, three metadata
servers, three storage servers with four chains, and one FUSE mount. 16 threads
use direct I/O for 2 seconds per row (`mount_load` with 64 MiB per thread). Six
runs each, alternating which version goes first. Mean and range, per second:

| Operation | Before | After | Ratio |
|---|---:|---:|---:|
| Random overwrite, 4 KiB | 1,284 (1,109 to 1,396) | 3,860 (3,675 to 4,142) | 3.0 |
| Append, 4 KiB | 2,149 (1,879 to 2,325) | 4,231 (4,018 to 4,571) | 2.0 |
| Random read, 4 KiB | 41,140 (34,684 to 44,160) | 43,487 (42,624 to 44,561) | noise |
| Open and read, 4 KiB | 17,002 (15,427 to 18,317) | 17,276 (16,206 to 18,611) | noise |

"Before" is 7eeaa3a. The rate is now limited by the CPUs, which the load shares
with all servers.

Reads in the engine alone (`patch_bench`, data in memory, 3 runs with 4 and 16
threads each), of chunks with 8 layers against chunks with none:

| Read | No layers | 8 layers |
|---|---:|---:|
| 4 KiB, verified blocks | 2.9 to 3.8 million/s | 2.9 to 3.0 million/s |
| 512 KiB | 143,000 to 147,000/s | 126,000 to 133,000/s |

Limits of 8, 16 and 31 layers gave the same write rate within noise. This is not
a comparison with DeepSeek's client, and a network or a faster disk was not
measured.

### Reads from disk

`cold_reads` on three replicas in one process, 300 keys of 512 KiB, page cache
dropped. The block checksums are in memory for parts, as they are after the first
read of a chunk. Mean of two runs of 1,800 reads, per second. The two builds have
the `io-uring` feature, which is off by default:

| Read, concurrency | No layers | 8 layers, one piece at a time | 8 layers, all at once |
|---|---:|---:|---:|
| 512 KiB, 1 | 1,193 | 784 | 974 |
| 512 KiB, 16 | 4,181 | 2,366 | 3,336 |
| 512 KiB, 64 | 5,019 | 2,744 | 3,279 |
| 64 KiB, 1 | | 3,491 | 6,083 |
| 64 KiB, 16 | | 15,352 | 19,150 |
| 64 KiB, 64 | | 18,239 | 25,829 |

"No layers" is the mean over both builds. The first version read a range in
several extents one piece after another in the blocking pool. Now the pieces go
to io_uring together. Without that feature the pool still reads them in turn.
There, whole chunks with 8 layers reached 743, 2,763 and 2,934 per second,
against 990, 2,989 and 3,336 without layers. Reads of 4 KiB did not differ
by more than noise with io_uring.

Reproduce the engine part, with a directory that does not exist:

```sh
cargo run --release --locked -p threefs-chunk --example patch_bench -- DIRECTORY 16
```

## Tests

| Case | Test |
|---|---|
| Random operations against plain buffers, with restarts and compaction | `threefs-chunk`, `patch::tests` |
| Process and power loss at every step of a patch | `crash_tests`, `power_tests` |
| Lost, repeated and late messages, crashes of members | `forward::chaos`, `no_schedule_makes_a_patch_change_anything_but_its_base` |
| Three servers against plain buffers, with retries and restarts | [`patches.rs`](../crates/threefs-storage/tests/patches.rs) |
| Damaged base at the middle and at the head | the same file |
