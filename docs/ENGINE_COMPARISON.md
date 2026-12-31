# The local chunk engine against DeepSeek's

**On this machine the Rust engine is ahead on concurrent writes of small values
and about level at 512 KiB, where the disk is the limit.** This compares one
component. It says nothing about DeepSeek 3FS as a system: no RDMA, no
FoundationDB, no C++ storage service and no matched cluster was involved.

DeepSeek's `chunk_engine` is a Rust crate over RocksDB. `bench/upstream` builds
the [pinned revision](../upstream/3fs.lock.json) unmodified and drives it in its
own process. Both drivers compile the same
[workload source](../crates/threefs-chunk/examples/support/workload.rs).
No 3fsrs crate links to or depends on the upstream code.

## Method

Closed loop. Each thread owns 128 keys (32 at 512 KiB) and replaces whole values.
Every returned write is durable on both sides. Upstream uses direct data I/O and
synchronous RocksDB writes, which is what its server does by default
(`sync_when_write`). Every value is read back and compared after the run.

* `put` is one durable commit per write.
* `stage_commit` durably prepares and then durably commits, as a replica does.
* `read_buffered` reads whole values from a warm page cache and checks CRC32C
  inside the timed section. Upstream normally reads with direct I/O. The driver
  asks for its buffered descriptor. Both caches are warmed first.

Medians of five alternating rounds of 500 ms per phase, with ranges in
parentheses. "Before" is revision `a6c7374`. Four vCPUs, Intel Xeon with AVX-512,
Linux 6.18, ext4 on a shared virtual disk mounted with `nobarrier`, Rust 1.100.1,
thin LTO. That mount option skips device cache flushes, so syncs cost less here than
on a drive that must flush. Sharing syncs should matter more on such a drive.
Differences under about 20% are within the spread seen here.

### `put`

| Value | Threads | Before | Now | DeepSeek | Now / DeepSeek | p99 now, us | p99 DeepSeek, us |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 4,882 | 5,541 (4,664–6,342) | 3,533 (3,195–3,872) | 1.57 | 607 | 1,005 |
| 4 KiB | 4 | 4,320 | 10,369 (8,968–12,049) | 5,126 (4,019–5,646) | 2.02 | 951 | 1,756 |
| 4 KiB | 16 | 4,168 | 23,704 (17,996–25,942) | 9,378 (7,304–9,874) | 2.53 | 1,383 | 3,076 |
| 4 KiB | 64 | 4,493 | 43,008 (37,825–46,781) | 12,376 (11,116–13,500) | 3.48 | 2,533 | 7,898 |
| 64 KiB | 1 | 3,557 | 4,566 (3,849–5,040) | 4,228 (2,942–4,544) | 1.08 | 548 | 640 |
| 64 KiB | 4 | 3,684 | 6,771 (6,336–7,792) | 5,408 (4,380–5,870) | 1.25 | 1,380 | 2,131 |
| 64 KiB | 16 | 4,021 | 11,994 (10,113–12,521) | 9,088 (7,557–9,856) | 1.32 | 2,462 | 3,092 |
| 64 KiB | 64 | 3,570 | 18,392 (16,738–19,156) | 12,127 (11,013–13,031) | 1.52 | 5,428 | 8,057 |
| 512 KiB | 1 | 1,620 | 1,498 (1,264–2,470) | 1,573 (1,148–1,942) | 0.95 | 1,598 | 1,394 |
| 512 KiB | 4 | 1,631 | 2,397 (2,228–2,805) | 1,995 (1,821–2,084) | 1.20 | 3,123 | 3,829 |
| 512 KiB | 16 | 1,484 | 3,295 (3,221–3,896) | 3,068 (2,884–3,425) | 1.07 | 7,814 | 8,238 |
| 512 KiB | 64 | 1,695 | 4,049 (3,861–4,378) | 4,016 (3,941–4,233) | 1.01 | 27,577 | 25,715 |

### `stage_commit`

| Value | Threads | Before | Now | DeepSeek | Now / DeepSeek | p99 now, us | p99 DeepSeek, us |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 3,040 | 3,562 (3,222–5,017) | 2,698 (2,473–3,212) | 1.32 | 806 | 1,015 |
| 4 KiB | 4 | 2,668 | 6,721 (5,375–7,449) | 3,665 (3,303–4,787) | 1.83 | 1,385 | 2,685 |
| 4 KiB | 16 | 2,781 | 16,250 (14,333–17,046) | 8,133 (6,258–9,315) | 2.00 | 2,136 | 3,485 |
| 4 KiB | 64 | 2,873 | 31,386 (28,891–32,933) | 11,627 (10,502–12,219) | 2.70 | 3,795 | 8,187 |
| 64 KiB | 1 | 2,849 | 3,127 (2,621–4,174) | 2,918 (2,557–3,197) | 1.07 | 806 | 873 |
| 64 KiB | 4 | 2,330 | 4,701 (4,584–5,958) | 4,849 (3,101–4,956) | 0.97 | 2,109 | 1,853 |
| 64 KiB | 16 | 2,317 | 10,064 (8,487–10,783) | 8,119 (7,038–8,846) | 1.24 | 3,286 | 3,290 |
| 64 KiB | 64 | 2,187 | 16,083 (13,210–17,071) | 11,186 (8,976–12,438) | 1.44 | 6,390 | 15,217 |
| 512 KiB | 1 | 1,327 | 1,392 (1,115–1,768) | 1,267 (946–1,647) | 1.10 | 1,661 | 1,882 |
| 512 KiB | 4 | 1,157 | 2,092 (1,791–2,533) | 1,822 (1,639–2,026) | 1.15 | 3,565 | 3,506 |
| 512 KiB | 16 | 1,097 | 3,039 (2,208–3,715) | 2,928 (2,732–3,262) | 1.04 | 7,584 | 7,725 |
| 512 KiB | 64 | 1,124 | 3,926 (3,605–4,297) | 3,683 (3,594–4,073) | 1.07 | 25,380 | 32,840 |

### `read_buffered`

| Value | Threads | Before | Now | DeepSeek | Now / DeepSeek | p99 now, us | p99 DeepSeek, us |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 1.18M | 1.70M (1.61M–1.81M) | 1.74M (1.46M–2.04M) | 0.98 | 1 | 1 |
| 4 KiB | 4 | 2.74M | 4.55M (3.73M–5.29M) | 4.10M (3.81M–4.22M) | 1.11 | 1 | 2 |
| 4 KiB | 16 | 2.94M | 6.04M (5.50M–6.33M) | 4.00M (3.76M–4.15M) | 1.51 | 1 | 2 |
| 4 KiB | 64 | 2.76M | 5.26M (4.79M–5.77M) | 3.92M (3.46M–5.98M) | 1.34 | 2 | 2 |
| 64 KiB | 1 | 116k | 160k (157k–162k) | 168k (161k–187k) | 0.95 | 17 | 18 |
| 64 KiB | 4 | 436k | 650k (615k–656k) | 603k (539k–607k) | 1.08 | 18 | 20 |
| 64 KiB | 16 | 371k | 552k (419k–610k) | 522k (456k–592k) | 1.06 | 23 | 26 |
| 64 KiB | 64 | 722k | 1.29M (815k–1.38M) | 468k (436k–882k) | 2.77 | 24 | 37 |
| 512 KiB | 1 | 12,470 | 23,968 (20,447–25,840) | 21,641 (20,735–23,440) | 1.11 | 68 | 78 |
| 512 KiB | 4 | 45,223 | 87,505 (86,009–89,676) | 75,939 (73,511–77,683) | 1.15 | 73 | 87 |
| 512 KiB | 16 | 37,225 | 62,787 (59,376–77,395) | 58,379 (54,279–62,423) | 1.08 | 12,076 | 8,096 |
| 512 KiB | 64 | 40,646 | 71,652 (59,546–123k) | 101k (50,619–125k) | 0.71 | 12,106 | 16,134 |


## What changed

* Writes of different keys write their extents in parallel. They then share a
  data sync and a log sync. The old engine held one lock across both syncs, so it
  never exceeded one write at a time and starved some callers for a second.
* A hardware CRC32C with wide carry-less multiplication, buffers without a zeroing
  pass, several read descriptors and a sharded lookup map account for the reads.

At 512 KiB and 64 threads both engines move about 2 GB/s. A direct-write probe of
the same disk peaked at 2.3 GB/s, so no engine change can add much there.

## What favors the Rust engine here

* The tables predate [log compaction](#metadata-log-compaction). Then the log only
  grew, while RocksDB paid for compaction as it went. In the runs below compaction
  made no write rate difference beyond the noise.
* It stores less metadata per value: no client identity, access times or fragment
  checksums. Upstream also supports partial updates and appends in place.
* Upstream stores 4 KiB values inline in RocksDB and is tuned for larger ones.
* The live set fits in memory. Cold reads were not compared.

Direct data writes were tried in the Rust engine too. They gained around 10% at
64 KiB and left the next read cold, so writes stay buffered.

## Metadata log compaction

The engine rewrites its log in the background once at least half of it, and at
least 4 MiB, is obsolete. Writers pause only while the last 64 KiB or less is
copied and the new log is synced and renamed. A crash leaves one complete log.
`log_bench` overwrites 64-byte values from 64 threads, 400,000 times after the
fill, and then reopens the store. Two alternating runs on the machine above:

| Live keys | Build | Log bytes | Reopen, ms | Writes/s | p99, us | Max, us |
|---:|---|---:|---:|---:|---:|---:|
| 10,000 | before | 18,040,020 | 225, 228 | 58,134, 66,330 | 2,832, 2,070 | 13,361, 60,691 |
| 10,000 | after | 1,253,016, 1,250,288 | 7.7, 6.9 | 64,353, 64,976 | 2,491, 2,365 | 9,763, 42,456 |
| 200,000 | before | 26,400,020 | 390, 446 | 58,952, 59,589 | 2,758, 2,673 | 7,460, 11,666 |
| 200,000 | after | 17,598,664, 17,597,388 | 259, 241 | 59,091, 54,507 | 3,198, 3,406 | 21,279, 36,548 |

Before, both columns grow with every write ever made. Now they follow the live
set. With 200,000 live keys p99 was about 20% higher in both pairs, which is at
the edge of the noise, and the slowest write took longer. Two runs cannot settle
either.

## Reserved log space

Appending to a file makes each sync commit a new length and new blocks to the
filesystem's journal. The engine now writes 64 KiB to 1 MiB of zeros ahead of the
log, syncs them once and then overwrites them. Medians of four alternating rounds
of 300 or 400 ms per phase, with ranges in parentheses. "Before" already compacts
its log. Same machine as above.

| Operation | Value | Threads | Before, ops/s | Reserved, ops/s | Ratio | p99 before, us | p99 reserved, us |
|---|---|---:|---:|---:|---:|---:|---:|
| `put` | 4 KiB | 1 | 6,061 (5,972–6,362) | 9,392 (8,376–11,475) | 1.55 | 471 | 295 |
| `put` | 4 KiB | 4 | 10,393 (9,716–13,479) | 15,541 (11,393–16,884) | 1.50 | 1,484 | 898 |
| `put` | 4 KiB | 16 | 26,456 (20,887–26,932) | 29,757 (28,539–31,832) | 1.12 | 1,601 | 1,870 |
| `put` | 4 KiB | 64 | 46,004 (41,563–47,208) | 52,735 (49,927–58,482) | 1.15 | 2,764 | 3,065 |
| `put` | 16 KiB | 1 | 5,732 (4,825–7,961) | 7,957 (6,857–9,319) | 1.39 | 495 | 422 |
| `put` | 16 KiB | 16 | 21,336 (18,848–25,337) | 26,658 (22,946–28,284) | 1.25 | 1,849 | 1,260 |
| `put` | 16 KiB | 64 | 33,040 (27,472–35,910) | 36,590 (32,032–40,436) | 1.11 | 3,952 | 3,776 |
| `put` | 64 KiB | 1 | 5,967 (4,848–6,416) | 6,610 (6,201–7,074) | 1.11 | 461 | 415 |
| `put` | 64 KiB | 16 | 12,912 (11,399–15,239) | 14,154 (14,031–15,691) | 1.10 | 2,785 | 2,510 |
| `put` | 64 KiB | 64 | 18,438 (17,665–19,696) | 20,542 (20,425–20,784) | 1.11 | 5,940 | 4,972 |
| `stage_commit` | 4 KiB | 1 | 3,848 (3,592–3,904) | 6,124 (5,417–7,517) | 1.59 | 692 | 400 |
| `stage_commit` | 4 KiB | 4 | 7,419 (5,896–7,626) | 10,629 (8,950–11,176) | 1.43 | 1,485 | 1,068 |
| `stage_commit` | 4 KiB | 16 | 16,944 (14,836–18,756) | 23,139 (21,194–24,264) | 1.37 | 2,278 | 1,749 |
| `stage_commit` | 4 KiB | 64 | 32,414 (27,275–34,700) | 40,256 (38,819–40,728) | 1.24 | 3,908 | 3,410 |
| `stage_commit` | 16 KiB | 1 | 3,584 (3,336–4,246) | 5,790 (5,359–7,011) | 1.62 | 645 | 477 |
| `stage_commit` | 16 KiB | 16 | 16,478 (13,887–17,266) | 18,560 (16,173–20,190) | 1.13 | 2,184 | 2,892 |
| `stage_commit` | 16 KiB | 64 | 26,516 (22,222–27,474) | 31,118 (29,324–34,476) | 1.17 | 4,377 | 3,790 |
| `stage_commit` | 64 KiB | 1 | 3,177 (2,598–4,838) | 4,766 (4,443–6,393) | 1.50 | 1,034 | 691 |
| `stage_commit` | 64 KiB | 16 | 11,820 (9,471–12,809) | 11,900 (11,216–12,663) | 1.01 | 2,482 | 3,695 |
| `stage_commit` | 64 KiB | 64 | 16,514 (16,093–18,016) | 18,510 (17,490–19,386) | 1.12 | 6,239 | 5,516 |

The median rate rose in every row, though many ranges overlap. Some p99 values
rose as well. An idle store now keeps up to 1 MiB of zeros in its log.

## Tried and not adopted: values in the log

A write syncs its value and then its log record. A prototype appended the value
to the log as well, with a single sync, and wrote the extent without waiting for
it. Another thread zeroed log space 64 MiB at a time and synced the extents after
every 64 MiB of log. Medians of three alternating rounds of one second per phase,
against the engine with reserved log space:

| Operation | Value | Threads | Engine, ops/s | In log, ops/s | Ratio | p99 engine, us | p99 in log, us | Max engine, us | Max in log, us |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put` | 4 KiB | 1 | 8,708 | 14,327 | 1.65 | 287 | 202 | 4,544 | 4,962 |
| `put` | 4 KiB | 4 | 15,927 | 24,273 | 1.52 | 738 | 472 | 3,024 | 7,836 |
| `put` | 4 KiB | 16 | 28,704 | 49,951 | 1.74 | 1,550 | 4,237 | 3,797 | 13,670 |
| `put` | 4 KiB | 64 | 51,413 | 61,528 | 1.20 | 2,678 | 8,563 | 6,595 | 25,453 |
| `put` | 16 KiB | 1 | 8,182 | 11,366 | 1.39 | 462 | 394 | 2,908 | 5,844 |
| `put` | 16 KiB | 16 | 24,288 | 20,265 | 0.83 | 1,575 | 6,650 | 4,056 | 16,675 |
| `put` | 16 KiB | 64 | 37,463 | 24,219 | 0.65 | 3,294 | 28,615 | 6,013 | 31,028 |
| `stage_commit` | 4 KiB | 1 | 5,781 | 7,823 | 1.35 | 398 | 325 | 2,562 | 5,604 |
| `stage_commit` | 4 KiB | 4 | 10,449 | 10,893 | 1.04 | 1,064 | 1,024 | 4,425 | 11,358 |
| `stage_commit` | 4 KiB | 16 | 23,366 | 29,014 | 1.24 | 1,528 | 1,447 | 5,414 | 17,518 |
| `stage_commit` | 4 KiB | 64 | 39,288 | 42,657 | 1.09 | 3,359 | 11,983 | 7,862 | 25,673 |
| `stage_commit` | 16 KiB | 1 | 4,902 | 5,895 | 1.20 | 567 | 715 | 4,771 | 14,070 |
| `stage_commit` | 16 KiB | 16 | 18,772 | 16,845 | 0.90 | 2,216 | 11,625 | 4,406 | 18,544 |
| `stage_commit` | 16 KiB | 64 | 27,902 | 18,332 | 0.66 | 4,736 | 29,178 | 10,653 | 33,142 |

At 4 KiB the rate rises, but from 16 threads the p99 of a put triples. At 16 KiB
and 16 threads or more it is slower as well. Every value reaches the disk twice,
plus once more as zeros, and those writes delay the syncs. At 64 KiB the
prototype lost at 16 and 64 threads even with all of its space zeroed before the
timed phases. Without zeroed space it was no faster than the engine at 4 KiB.

The prototype also left out recovery. A batch of values spans many pages under
one sync, so a power cut can leave holes that the current log format cannot tell
from damage. The remaining case for it is 4 KiB values with at most four writers,
where p99 also improved. Reusing old log space instead of zeroing more, which
this did not test, might reduce the stalls.

## Three replicas over loopback TCP

`chain_load` on the same machine, medians of five alternating one-second runs.
"Before" is the original storage, network and engine code. Reads are hot: 64 keys
that fit in the replica cache, which grew from 16 to 64 MiB per replica.
There is no upstream figure for this path.

| Operation | Value | Callers | Before, ops/s | Now, ops/s | Ratio | p99 before, us | p99 now, us |
|---|---|---:|---:|---:|---:|---:|---:|
| write | 4 KiB | 1 | 578 | 584 | 1.01 | 3,422 | 3,930 |
| write | 4 KiB | 16 | 1,741 | 3,874 | 2.23 | 16,113 | 7,620 |
| write | 4 KiB | 64 | 1,682 | 6,881 | 4.09 | 74,008 | 16,422 |
| write | 64 KiB | 1 | 464 | 466 | 1.00 | 3,885 | 4,209 |
| write | 64 KiB | 16 | 1,514 | 2,876 | 1.90 | 17,193 | 9,358 |
| write | 64 KiB | 64 | 1,476 | 4,037 | 2.74 | 85,848 | 26,829 |
| write | 512 KiB | 1 | 169 | 194 | 1.15 | 8,152 | 7,271 |
| write | 512 KiB | 16 | 578 | 932 | 1.61 | 48,457 | 29,148 |
| write | 512 KiB | 64 | 544 | 1,138 | 2.09 | 220,745 | 93,001 |
| read | 4 KiB | 1 | 12,710 | 108k | 8.47 | 141 | 27 |
| read | 4 KiB | 16 | 50,999 | 148k | 2.90 | 757 | 214 |
| read | 4 KiB | 64 | 55,891 | 219k | 3.92 | 2,332 | 562 |
| read | 64 KiB | 1 | 8,610 | 46,155 | 5.36 | 190 | 60 |
| read | 64 KiB | 16 | 31,488 | 79,866 | 2.54 | 1,187 | 354 |
| read | 64 KiB | 64 | 31,812 | 79,132 | 2.49 | 4,117 | 1,515 |
| read | 512 KiB | 1 | 1,427 | 5,186 | 3.63 | 1,044 | 800 |
| read | 512 KiB | 16 | 5,924 | 13,234 | 2.23 | 6,865 | 2,396 |
| read | 512 KiB | 64 | 5,201 | 12,064 | 2.32 | 41,421 | 13,829 |

## Reproduce

```sh
python3 scripts/fetch_reference.py
cargo build --release --locked -p threefs-chunk --example engine_load
(cd bench/upstream && cargo build --release --locked)
# DIRECTORY must not exist. Arguments: bytes, threads, keys per thread, ms, reads
target/release/examples/engine_load DIRECTORY 65536 16 128 500 buffered
bench/upstream/target/release/upstream-engine-load DIRECTORY 65536 16 128 500 buffered
```

For the log, `log_bench DIRECTORY 10000 400000 64` takes live keys, overwrites and
threads.

Alternate the two and repeat. The upstream build compiles RocksDB and needs a C++
compiler. It takes several minutes.
