# The local chunk engine against DeepSeek's

**On this machine the Rust engine writes 4 KiB values 2 to 4.3 times as fast as
DeepSeek's and 64 KiB values 1.4 to 1.9 times. At 512 KiB, where the disk is the
limit, and for reads from memory it is level or somewhat ahead.** This compares one
component. It says nothing about DeepSeek 3FS as a system: no RDMA, no
FoundationDB, no C++ storage service and no matched cluster was involved. File
metadata was compared [separately](SYSTEM_COMPARISON.md).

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
parentheses, at revision `5f15af3`. That includes log compaction and reserved log
space. Nothing else ran on the machine. Four vCPUs, Intel Xeon with AVX-512,
Linux 6.18, ext4 on a shared virtual disk mounted with `nobarrier`, Rust 1.100.1,
thin LTO. That mount option skips device cache flushes, so syncs cost less here than
on a drive that must flush. Sharing syncs should matter more on such a drive.
Differences under about 20% are within the spread seen here.

### `put`

| Value | Threads | Rust engine | DeepSeek | Ratio | p99 Rust, us | p99 DeepSeek, us |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 9,233 (8,660–11,797) | 4,213 (3,715–4,759) | 2.19 | 280 | 664 |
| 4 KiB | 4 | 16,874 (15,125–17,158) | 5,908 (5,491–6,294) | 2.86 | 617 | 1,628 |
| 4 KiB | 16 | 32,316 (29,681–34,134) | 9,489 (7,530–10,330) | 3.41 | 1,126 | 3,246 |
| 4 KiB | 64 | 56,935 (54,519–57,495) | 13,299 (12,363–13,987) | 4.28 | 2,213 | 7,486 |
| 64 KiB | 1 | 7,577 (4,119–7,933) | 3,935 (2,839–4,312) | 1.93 | 354 | 1,252 |
| 64 KiB | 4 | 10,752 (7,677–11,600) | 5,654 (5,217–6,510) | 1.90 | 991 | 1,636 |
| 64 KiB | 16 | 14,787 (13,514–15,565) | 8,418 (7,447–10,165) | 1.76 | 2,531 | 3,815 |
| 64 KiB | 64 | 20,107 (18,549–21,068) | 13,108 (12,482–13,649) | 1.53 | 5,827 | 7,751 |
| 512 KiB | 1 | 2,052 (1,559–3,650) | 1,813 (1,376–2,065) | 1.13 | 992 | 1,196 |
| 512 KiB | 4 | 2,881 (2,293–3,609) | 2,077 (2,049–2,454) | 1.39 | 2,486 | 3,336 |
| 512 KiB | 16 | 3,808 (3,341–4,184) | 3,126 (3,097–3,302) | 1.22 | 6,793 | 7,924 |
| 512 KiB | 64 | 4,471 (3,702–4,714) | 4,096 (3,892–4,267) | 1.09 | 24,748 | 25,899 |

### `stage_commit`

| Value | Threads | Rust engine | DeepSeek | Ratio | p99 Rust, us | p99 DeepSeek, us |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 5,793 (5,317–7,865) | 2,962 (2,821–3,052) | 1.96 | 363 | 812 |
| 4 KiB | 4 | 10,937 (9,963–11,614) | 5,340 (3,848–5,554) | 2.05 | 899 | 1,524 |
| 4 KiB | 16 | 25,013 (24,094–26,790) | 9,106 (8,007–9,703) | 2.75 | 1,314 | 2,842 |
| 4 KiB | 64 | 39,840 (36,237–44,279) | 12,005 (10,817–12,737) | 3.32 | 3,422 | 7,929 |
| 64 KiB | 1 | 4,577 (3,617–5,908) | 2,845 (2,259–3,324) | 1.61 | 542 | 778 |
| 64 KiB | 4 | 8,038 (6,581–8,164) | 4,827 (4,641–4,956) | 1.67 | 1,319 | 1,837 |
| 64 KiB | 16 | 13,592 (11,223–14,535) | 7,547 (7,299–8,531) | 1.80 | 2,120 | 3,987 |
| 64 KiB | 64 | 18,083 (17,483–19,421) | 12,506 (11,557–12,634) | 1.45 | 5,716 | 7,871 |
| 512 KiB | 1 | 1,689 (1,310–2,321) | 1,336 (1,083–1,579) | 1.26 | 1,433 | 1,463 |
| 512 KiB | 4 | 2,509 (2,147–2,932) | 2,012 (1,713–2,324) | 1.25 | 3,581 | 3,288 |
| 512 KiB | 16 | 3,488 (3,356–3,583) | 3,138 (2,977–3,230) | 1.11 | 7,506 | 8,287 |
| 512 KiB | 64 | 4,610 (3,662–4,714) | 3,729 (3,535–4,293) | 1.24 | 22,315 | 23,508 |

### `read_buffered`

| Value | Threads | Rust engine | DeepSeek | Ratio | p99 Rust, us | p99 DeepSeek, us |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 1.82M (1.68M–2.20M) | 1.78M (1.30M–1.80M) | 1.02 | 1 | 1 |
| 4 KiB | 4 | 4.43M (4.18M–4.70M) | 4.39M (3.81M–4.59M) | 1.01 | 1 | 1 |
| 4 KiB | 16 | 5.43M (5.11M–6.09M) | 3.92M (3.83M–4.06M) | 1.39 | 1 | 2 |
| 4 KiB | 64 | 5.46M (5.22M–11.78M) | 4.16M (3.63M–5.77M) | 1.31 | 2 | 2 |
| 64 KiB | 1 | 155k (152k–160k) | 171k (161k–194k) | 0.90 | 17 | 15 |
| 64 KiB | 4 | 622k (497k–679k) | 531k (516k–562k) | 1.17 | 17 | 21 |
| 64 KiB | 16 | 517k (452k–701k) | 477k (442k–513k) | 1.08 | 20 | 33 |
| 64 KiB | 64 | 1.20M (843k–1.27M) | 706k (430k–924k) | 1.70 | 22 | 41 |
| 512 KiB | 1 | 21,188 (19,780–22,736) | 20,723 (15,505–25,155) | 1.02 | 76 | 81 |
| 512 KiB | 4 | 83,525 (68,046–86,940) | 69,043 (54,306–70,634) | 1.21 | 80 | 94 |
| 512 KiB | 16 | 56,922 (51,167–59,683) | 51,330 (36,908–54,386) | 1.11 | 12,095 | 12,117 |
| 512 KiB | 64 | 83,385 (65,784–105k) | 65,934 (47,848–103k) | 1.26 | 12,180 | 17,914 |


## What changed

Since revision `a6c7374`, whose `put` stayed near 4,500 writes/s at 4 KiB for any
number of threads:

* Writes of different keys write their extents in parallel. They then share a
  data sync and a log sync. The old engine held one lock across both syncs, so it
  never exceeded one write at a time and starved some callers for a second.
* The log is [overwritten in reserved space](#reserved-log-space), so a sync has no
  new file length to store.
* A hardware CRC32C with wide carry-less multiplication, buffers without a zeroing
  pass, several read descriptors and a sharded lookup map account for the reads.

At 512 KiB and 64 threads both engines move about 2 GB/s. A direct-write probe of
the same disk peaked at 2.3 GB/s, so no engine change can add much there.

## What favors the Rust engine here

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

### Fewer waits per replicated write

A write used to wait for eight syncs in a row over three replicas. Two changes
shorten that. The commits on the way back become durable with a later write,
since the tail has already decided. And a head with fewer than four writes in
progress sends the data ahead, so that all replicas write it at the same time.
[Section 8](ARCHITECTURE.md#8-fixed-epoch-replication) says why both are safe.

Medians of five alternating one-second runs of `chain_load`, with ranges in
parentheses. "Before" is revision `ef6b973`.

| Value | Callers | Before, ops/s | Now, ops/s | Ratio | p50 before, us | p50 now, us | p99 before, us | p99 now, us |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 909 (576–1,059) | 1,137 (830–1,245) | 1.25 | 992 | 807 | 2,551 | 1,981 |
| 4 KiB | 4 | 2,948 (2,756–3,076) | 3,471 (3,191–3,758) | 1.18 | 1,300 | 1,102 | 2,687 | 2,037 |
| 4 KiB | 16 | 5,462 (5,351–5,952) | 6,145 (5,955–6,857) | 1.13 | 2,842 | 2,519 | 5,047 | 4,842 |
| 4 KiB | 64 | 7,361 (7,131–7,794) | 8,003 (7,786–8,614) | 1.09 | 8,353 | 7,865 | 14,190 | 13,572 |
| 64 KiB | 1 | 652 (633–883) | 876 (675–917) | 1.34 | 1,434 | 1,085 | 3,400 | 2,735 |
| 64 KiB | 4 | 2,309 (2,127–2,370) | 2,781 (2,734–2,806) | 1.20 | 1,687 | 1,386 | 3,254 | 2,429 |
| 64 KiB | 16 | 3,569 (3,524–3,945) | 4,023 (3,752–4,147) | 1.13 | 4,297 | 3,826 | 7,731 | 6,953 |
| 64 KiB | 64 | 4,458 (4,243–4,509) | 4,767 (4,590–4,822) | 1.07 | 14,149 | 13,160 | 24,356 | 23,407 |
| 512 KiB | 1 | 234 (174–243) | 357 (269–384) | 1.53 | 4,157 | 2,687 | 6,472 | 4,405 |
| 512 KiB | 4 | 673 (574–698) | 799 (672–832) | 1.19 | 5,810 | 4,928 | 9,482 | 8,381 |
| 512 KiB | 16 | 930 (791–1,005) | 1,022 (1,004–1,039) | 1.10 | 16,729 | 15,341 | 29,470 | 26,504 |
| 512 KiB | 64 | 1,100 (1,041–1,126) | 1,179 (1,152–1,222) | 1.07 | 56,515 | 53,142 | 104,297 | 94,927 |

All three replicas share one disk and four processors here. On separate hosts,
waiting makes up more of a write, so sending ahead should help more. That was not
measured.

### A checksum instead of a hash over the data

Each write leaves a receipt with a digest of the request, to find a client that
uses a request number twice for different things. That was SHA-256 over all data, a
sixth of the processor time of a 512 KiB write. Now data counts with its length
and CRC-64. That is enough against mistakes, and nobody gains from deceiving
their own receipts. Older receipts are still recognized.

Writes per second with `chain_load`, medians of seven alternating one-second runs,
ranges in parentheses. In memory, syncs are free, so that shows the cost of
everything but the disk.

| Where | Value | Callers | Before | Now | Ratio |
|---|---|---:|---:|---:|---:|
| memory | 64 KiB | 16 | 7,118 (6,752–7,382) | 7,557 (7,498–7,627) | 1.06 |
| memory | 512 KiB | 1 | 671 (613–685) | 858 (851–883) | 1.28 |
| memory | 512 KiB | 16 | 1,804 (1,725–1,867) | 2,060 (2,012–2,154) | 1.14 |
| disk | 64 KiB | 16 | 4,145 (4,007–4,324) | 4,315 (4,246–4,736) | 1.04 |
| disk | 512 KiB | 1 | 403 (370–411) | 468 (446–526) | 1.16 |
| disk | 512 KiB | 16 | 1,079 (1,034–1,102) | 1,132 (1,080–1,168) | 1.05 |

The disk ranges with 16 callers overlap.

### Small writes that share a thread

In memory, where syncs are free, a 4 KiB write still took 16 thread switches,
because each of its steps at each replica had its own thread and slept twice.
Now one thread per replica makes all small writes that wait at the moment, with one
sync for their data and one for the log, and the commits on the way back need no
thread at all. [Section 8](ARCHITECTURE.md#writes-that-share-a-thread) has the
rules.

Medians of seven alternating one-second runs of `chain_load`, with ranges in
parentheses. "Before" is revision `c4ca0dc`. Switches and processor time are for
one write at all three replicas and include preparing and checking the data.

| Where | Value | Callers | Before, ops/s | Now, ops/s | Ratio | Switches before | now | CPU before, us | now, us |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| memory | 4 KiB | 1 | 2,326 (2,109–2,359) | 3,007 (2,520–3,073) | 1.29 | 22.3 | 15.2 | 480 | 397 |
| memory | 4 KiB | 4 | 5,628 (5,339–5,817) | 6,639 (6,201–6,890) | 1.18 | 16.5 | 12.2 | 386 | 365 |
| memory | 4 KiB | 16 | 10,401 (9,929–10,652) | 15,695 (14,728–16,057) | 1.51 | 14.6 | 4.0 | 287 | 196 |
| memory | 4 KiB | 64 | 10,613 (10,340–10,856) | 22,164 (21,666–23,268) | 2.09 | 16.0 | 2.5 | 303 | 163 |
| memory | 64 KiB | 1 | 1,827 (1,588–2,001) | 2,286 (1,868–2,495) | 1.25 | 23.3 | 15.6 | 638 | 540 |
| memory | 64 KiB | 4 | 4,514 (4,375–4,932) | 4,955 (4,546–5,065) | 1.10 | 17.7 | 12.7 | 527 | 509 |
| memory | 64 KiB | 16 | 7,476 (6,628–7,700) | 8,295 (6,705–8,707) | 1.11 | 14.2 | 4.2 | 439 | 368 |
| memory | 64 KiB | 64 | 7,084 (6,515–7,643) | 9,366 (8,252–10,023) | 1.32 | 16.6 | 2.9 | 516 | 368 |
| memory | 512 KiB | 1 | 858 (714–887) | 941 (683–1,014) | 1.10 | 24.6 | 16.9 | 1,457 | 1,376 |
| memory | 512 KiB | 16 | 2,030 (1,757–2,099) | 2,106 (1,843–2,189) | 1.04 | 16.3 | 11.0 | 1,894 | 1,869 |
| disk | 4 KiB | 1 | 846 (717–1,113) | 1,015 (905–1,269) | 1.20 | 31.8 | 24.0 | 947 | 798 |
| disk | 4 KiB | 4 | 3,240 (3,065–3,517) | 3,763 (3,590–3,933) | 1.16 | 30.0 | 19.4 | 684 | 554 |
| disk | 4 KiB | 16 | 5,850 (5,632–6,160) | 7,780 (7,309–8,160) | 1.33 | 23.7 | 8.1 | 474 | 299 |
| disk | 4 KiB | 64 | 7,688 (6,566–8,098) | 11,740 (11,583–12,696) | 1.53 | 25.2 | 4.4 | 441 | 239 |
| disk | 64 KiB | 1 | 847 (796–1,006) | 899 (860–1,222) | 1.06 | 31.8 | 24.4 | 1,019 | 935 |
| disk | 64 KiB | 4 | 2,667 (2,559–2,798) | 2,810 (2,286–3,067) | 1.05 | 30.3 | 20.1 | 844 | 742 |
| disk | 64 KiB | 16 | 3,782 (3,725–4,179) | 3,885 (3,607–4,330) | 1.03 | 24.6 | 9.6 | 716 | 573 |
| disk | 64 KiB | 64 | 4,349 (4,284–4,980) | 4,747 (4,311–4,900) | 1.09 | 26.6 | 6.9 | 786 | 558 |
| disk | 512 KiB | 1 | 364 (327–409) | 408 (338–429) | 1.12 | 35.3 | 27.4 | 2,410 | 2,219 |
| disk | 512 KiB | 16 | 987 (934–1,086) | 1,004 (971–1,055) | 1.02 | 34.3 | 29.4 | 2,999 | 2,947 |

The ranges overlap for 64 KiB on disk and for 512 KiB. In a separate run, p99 with
64 callers and 4 KiB fell from 10.1 to 5.3 ms in memory and from 13.2 to 8.2 ms on
disk. 4 KiB overwrites of a 256 KiB value, which travel as patches, gained 1.15
with one caller and 1.53 with 64, in memory (three runs). Three networked servers
in one process, on disk, took 1.0 to 1.3 times as many 4 KB writes from one caller,
1.2 to 1.3 from 16 and 1.45 to 1.5 from 64 (two series of five runs).

With one or four callers most of the gain comes from the commits. Values of
64 KiB gain little speed from sharing a thread over having one each, but a fifth
less processor time with 64 callers, so they share too. Writes above 96 KiB do not.
One thread would then copy and checksum megabytes in a row, and there was no
measurable gain.

## Through storage servers and the client

`chain_load` has neither storage servers nor the client in its way.
[`networked_load`](../crates/threefs-storage/examples/networked_load.rs) goes
through both: a `StorageClient` in one process, and three servers in another,
over loopback TCP on the same four processors. Where the time of the servers went
in revision `7723f17`, in percent of their processor time, in memory:

| Operation | Callers | Own code, tokio | Copies, user space | Copies, sockets | CRC | TCP | Switches, wakeups | Spin locks (wakeups or TCP) | Allocation | Page cache | Other kernel |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| read 4 KiB | 64 | 30 | 8 | 3 | 2 | 14 | 14 | 6 | 14 | 1 | 8 |
| read 64 KiB | 64 | 16 | 17 | 11 | 5 | 16 | 7 | 14 | 8 | 0 | 6 |
| read 512 KiB | 16 | 9 | 33 | 11 | 6 | 12 | 9 | 10 | 3 | 0 | 6 |
| write 4 KiB | 64 | 35 | 5 | 2 | 1 | 10 | 17 | 8 | 11 | 4 | 7 |
| write 64 KiB | 16 | 21 | 8 | 8 | 6 | 8 | 16 | 8 | 7 | 12 | 8 |
| write 512 KiB | 16 | 10 | 10 | 15 | 13 | 8 | 9 | 6 | 3 | 20 | 7 |
| write 4 KiB, disk | 64 | 30 | 4 | 2 | 2 | 10 | 18 | 9 | 8 | 8 | 11 |

A server copied every value it read twice, once into the reply of its own replica
and once into the reply to the client, and computed a CRC over each copy. Large
values also took a thread, because of the copies. Now a payload can consist of
several pieces of memory that go out with one system call, so data is only referred
to. A single value that is in memory is answered at once, and the CRC of a whole
one is remembered with it, so that its bytes are not even looked at. The bytes on
the wire are the same.

Reads of 64 keys per second, medians of seven alternating one-second runs, with
ranges in parentheses. Processor time is that of the servers for one read.

| Value | Callers | Before, ops/s | Now, ops/s | Ratio | p99 before, us | p99 now, us | CPU before, us | now, us |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 20,410 (19,812–21,420) | 21,543 (20,820–22,250) | 1.06 | 78 | 74 | 27 | 24 |
| 4 KiB | 16 | 94,836 (92,331–96,429) | 109,150 (104,448–114,613) | 1.15 | 476 | 419 | 18 | 13 |
| 4 KiB | 64 | 129,914 (124,889–131,616) | 144,601 (142,267–146,702) | 1.11 | 1,384 | 1,233 | 15 | 12 |
| 64 KiB | 1 | 13,196 (12,515–13,695) | 15,032 (14,454–15,528) | 1.14 | 114 | 100 | 45 | 35 |
| 64 KiB | 16 | 45,809 (45,411–46,639) | 55,452 (54,401–56,039) | 1.21 | 1,044 | 853 | 36 | 24 |
| 64 KiB | 64 | 49,476 (48,564–50,657) | 58,832 (57,240–61,008) | 1.19 | 3,478 | 3,171 | 42 | 29 |
| 512 KiB | 1 | 1,609 (1,551–1,765) | 5,241 (4,226–5,496) | 3.26 | 869 | 270 | 422 | 122 |
| 512 KiB | 16 | 7,118 (6,997–7,267) | 10,946 (10,715–11,174) | 1.54 | 5,240 | 4,087 | 348 | 154 |
| 512 KiB | 64 | 6,539 (6,315–6,689) | 11,129 (10,927–11,463) | 1.70 | 21,617 | 13,210 | 372 | 141 |

With four chains the gains are the same (1.11, 1.22 and 1.50 for 4 KiB with 64
callers and for the others with 16). With 400 values of 512 KiB, more than the cache
of a replica holds, they are 1.40 in memory and 1.51 on disk, and with 4,000 of 64
KiB 1.10 (five to seven runs). Writes and patches did not change, in memory or on
disk: medians differ by up to 5% in both directions. One case, 64 KiB from one
caller, seemed to lose 16%. In 15 more rounds, the difference was no larger than
between two copies of the old program. Clients spend 10 to 20% less processor time
on a 512 KiB write, as they no longer copy it either.

Tried and dropped:

- Leaving out only the copies. That gave 1.3 to 2.2 at 512 KiB but nothing at 64
  KiB, because the CRC was then the first to fetch the value from main memory and
  took as long as the copy had.
- Growing the receive buffer of a large frame in one step instead of three. 512 KiB
  writes from 16 callers gained 4% with overlapping ranges. It would weaken the limit
  on memory that a peer can claim by announcing a length.
- Checksumming the reply that is kept with a cached image only when it is sent.
  No measurable gain.

What is left of a 512 KiB write is mostly the kernel: sockets, the page cache and
syncs. For small writes it is the number of steps, each a wakeup and a few
allocations: 17 system calls and 2.5 switches for a 4 KiB write at three replicas
with 64 callers, and 64 and 17 with one.

## Reproduce

```sh
python3 scripts/fetch_reference.py
cargo build --release --locked -p threefs-chunk --example engine_load
(cd bench/upstream && cargo build --release --locked)
# DIRECTORY must not exist. Arguments: bytes, threads, keys per thread, ms, reads
target/release/examples/engine_load DIRECTORY 65536 16 128 500 buffered
bench/upstream/target/release/upstream-engine-load DIRECTORY 65536 16 128 500 buffered
```

For the client and three servers, `networked_load 1 read 65536 16` from
`threefs-storage` takes seconds, the operation, bytes and callers, then chains and
keys if wanted. TMPDIR chooses the disk.

For the log, `log_bench DIRECTORY 10000 400000 64` takes live keys, overwrites and
threads.

Alternate the two and repeat. The upstream build compiles RocksDB and needs a C++
compiler. It takes several minutes.
