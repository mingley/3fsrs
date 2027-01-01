# Cold reads: blocking pool against io_uring

**io_uring with registered buffers serves cold 4 KiB reads up to 1.9 times as
fast as the current blocking pool, for about a fifth of the CPU at depth 64 and
above.** It needs a page cache check in front. Without one, values already in
memory are read up to 3.6 times slower.

This is a decision record for the storage service's disk path. It measures one
component on one shared virtual disk. It is not a comparison with DeepSeek 3FS.

## Designs

Each design reads whole values from an 8 GiB file and checks their CRC32C.

* `pool-buffered` is what the service does today: `spawn_blocking`, then a read
  through the page cache into fresh memory.
* `pool-direct` keeps the pool but uses `O_DIRECT` and reused aligned buffers. It
  shows how much of any gain comes from direct I/O alone.
* `uring` hands `O_DIRECT` reads to one ring thread with a registered file and
  registered buffers. Requests that arrive together share a system call. The
  calling task checks the CRC.
* `hybrid` asks `cachestat` whether the value is in the page cache. If so it copies
  the value on the calling task. If not it does what `uring` does.
* `uring-local` gives each of four threads its own ring, with no async runtime and
  no handoff. It is a bound on what a thread-per-core service could gain.

## Decision

Adopt `hybrid`, behind a Linux feature flag with the blocking pool as fallback.

* **Small values gain the most.** At 4 KiB and depth 64, throughput rises 48% and
  p99 falls from 2.6 to 1.0 ms. CPU per read falls from 38.5 to 6.6 us. The
  likely cause is that the pool hands over twice and sleeps once for every read.
  This was not profiled.
* **Large values gain mostly from direct I/O, not from io_uring.** At 64 and
  512 KiB `pool-direct` is within 25% of `uring` either way, and ahead of it at
  depth 4 and 16. io_uring still uses less CPU: 13 against 42 us at 64 KiB and depth
  64. Against buffered reads at depths 16 and 64, both gain at least 43%, except
  `uring` at 64 KiB and depth 16, which gains 17%.
* **At depth 1 io_uring itself gains nothing** at 4 KiB. One read still costs two
  handoffs. `uring-local` is 1.8 times as fast there, so running rings on the
  async workers is the next step worth testing.
* **At 512 KiB and depth 256 the disk is the limit** at about 3.6 GB/s and every
  design is within 12%. p99 for `hybrid` was worse than for the pool (124 against
  100 ms), so do not queue that deep.
* **Values in memory** are read 1.4 to 14 times as fast by `hybrid` as by the pool. That
  gain comes from skipping the pool, not from io_uring, and needs no ring.

`RWF_NOWAIT` alone cannot replace `cachestat`. On a miss this kernel starts filling
the page cache before it returns `EAGAIN`, so the device read every cold value
twice. In single runs that halved 512 KiB throughput at depth 64. `cachestat` needs Linux 6.5. On
older kernels the check always misses.

## Results: cold

### Reads per second, median (lowest–highest)

| Value | Depth | pool-buffered | pool-direct | uring | uring-local | hybrid |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 11332 (9504–11678) | 10656 (8669–12379) | 10930 (9225–12657) | 20272 (19685–23782) | 11212 (9650–13613) |
| 4 KiB | 4 | 28445 (26175–31765) | 30498 (30304–31859) | 34188 (30860–35829) | 57755 (51378–65942) | 34653 (32939–38258) |
| 4 KiB | 16 | 50907 (47520–61367) | 54246 (50549–68673) | 68244 (62532–93582) | 111519 (97030–138300) | 62012 (59613–86326) |
| 4 KiB | 64 | 70576 (53585–79637) | 77770 (62691–81291) | 106098 (98719–128593) | 138014 (129387–161319) | 104443 (100693–127982) |
| 4 KiB | 256 | 84535 (65866–89564) | 81110 (55549–95603) | 158365 (137060–181158) | 158396 (153058–189506) | 163989 (146998–187446) |
| 64 KiB | 1 | 4948 (4600–7745) | 7697 (5140–11239) | 8412 (7130–9369) | 15250 (11520–16531) | 7163 (6740–9349) |
| 64 KiB | 4 | 14464 (11525–16185) | 20548 (16234–22630) | 16636 (16095–24170) | 27646 (27134–31396) | 18564 (15094–24221) |
| 64 KiB | 16 | 21397 (19710–23153) | 30597 (26122–32759) | 25093 (22662–27070) | 35610 (31304–37559) | 24988 (23195–27521) |
| 64 KiB | 64 | 27278 (25589–28450) | 41600 (38382–42974) | 39025 (35853–39789) | 44465 (43719–45274) | 37567 (36126–42235) |
| 64 KiB | 256 | 33289 (30709–35827) | 44510 (42178–45586) | 50197 (48121–51094) | 46291 (44206–48484) | 49756 (48798–52844) |
| 512 KiB | 1 | 1825 (1665–2119) | 2728 (2381–3123) | 3317 (2259–3462) | 4126 (3440–4883) | 3157 (2291–3465) |
| 512 KiB | 4 | 3130 (2830–3193) | 4914 (4763–5072) | 4551 (4254–4726) | 5621 (5436–6052) | 4588 (4550–4784) |
| 512 KiB | 16 | 4046 (3553–4400) | 6663 (6269–7402) | 6118 (6033–7220) | 7091 (6642–7352) | 6273 (5808–6992) |
| 512 KiB | 64 | 4970 (4540–5513) | 7199 (6591–8016) | 8324 (7629–8570) | 7873 (7214–8382) | 8106 (7814–8649) |
| 512 KiB | 256 | 6141 (5197–6330) | 6471 (5738–6652) | 6886 (6501–7122) | 6557 (6158–6763) | 6581 (6143–7044) |

### p99 latency, us

| Value | Depth | pool-buffered | pool-direct | uring | uring-local | hybrid |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 233 | 325 | 250 | 157 | 226 |
| 4 KiB | 4 | 467 | 337 | 295 | 260 | 266 |
| 4 KiB | 16 | 1211 | 1084 | 580 | 474 | 649 |
| 4 KiB | 64 | 2623 | 2421 | 1152 | 852 | 1031 |
| 4 KiB | 256 | 4596 | 5054 | 3507 | 3710 | 3304 |
| 64 KiB | 1 | 709 | 435 | 314 | 220 | 486 |
| 64 KiB | 4 | 818 | 464 | 571 | 493 | 565 |
| 64 KiB | 16 | 1585 | 1030 | 878 | 931 | 957 |
| 64 KiB | 64 | 3944 | 2816 | 1945 | 2544 | 2754 |
| 64 KiB | 256 | 15636 | 13002 | 11577 | 12518 | 10234 |
| 512 KiB | 1 | 1187 | 719 | 583 | 559 | 619 |
| 512 KiB | 4 | 2514 | 1230 | 1247 | 1168 | 1210 |
| 512 KiB | 16 | 6275 | 3967 | 3818 | 3996 | 4612 |
| 512 KiB | 64 | 22162 | 14342 | 10361 | 13858 | 12073 |
| 512 KiB | 256 | 100341 | 96792 | 82470 | 90487 | 123866 |

### CPU per read, us: process / whole machine

| Value | Depth | pool-buffered | pool-direct | uring | uring-local | hybrid |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 59.4 / 48.4 | 65.9 / 48.8 | 60.0 / 47.3 | 19.0 / 16.8 | 59.6 / 41.0 |
| 4 KiB | 4 | 52.3 / 41.4 | 47.1 / 38.7 | 22.4 / 16.2 | 13.0 / 10.5 | 22.6 / 17.3 |
| 4 KiB | 16 | 45.1 / 40.8 | 43.0 / 38.7 | 9.4 / 7.5 | 7.3 / 6.8 | 10.4 / 8.4 |
| 4 KiB | 64 | 38.5 / 38.0 | 34.9 / 36.2 | 6.2 / 5.4 | 7.3 / 7.1 | 6.6 / 6.5 |
| 4 KiB | 256 | 32.8 / 35.4 | 33.4 / 35.7 | 5.5 / 7.1 | 8.3 / 11.1 | 5.8 / 7.7 |
| 64 KiB | 1 | 106.9 / 76.5 | 71.5 / 57.1 | 71.9 / 57.6 | 22.0 / 21.9 | 78.6 / 53.5 |
| 64 KiB | 4 | 79.9 / 76.0 | 50.0 / 41.4 | 31.8 / 21.9 | 18.5 / 17.4 | 30.9 / 24.6 |
| 64 KiB | 16 | 71.8 / 65.6 | 44.9 / 37.0 | 18.1 / 15.9 | 15.5 / 14.7 | 18.0 / 14.6 |
| 64 KiB | 64 | 62.6 / 64.7 | 41.6 / 39.5 | 12.8 / 12.6 | 12.3 / 14.1 | 13.7 / 13.8 |
| 64 KiB | 256 | 65.3 / 67.8 | 45.1 / 44.3 | 10.4 / 12.6 | 13.6 / 19.0 | 10.2 / 13.0 |
| 512 KiB | 1 | 273.1 / 265.5 | 133.4 / 124.5 | 117.0 / 89.5 | 58.7 / 53.2 | 117.3 / 101.3 |
| 512 KiB | 4 | 338.3 / 338.4 | 122.8 / 91.9 | 89.9 / 82.7 | 81.9 / 68.6 | 87.7 / 78.4 |
| 512 KiB | 16 | 372.0 / 380.4 | 93.5 / 95.7 | 64.2 / 52.6 | 60.0 / 57.1 | 68.5 / 62.9 |
| 512 KiB | 64 | 412.8 / 422.5 | 87.3 / 69.8 | 41.8 / 57.2 | 40.7 / 52.5 | 42.9 / 48.6 |
| 512 KiB | 256 | 445.6 / 420.0 | 120.0 / 126.1 | 78.4 / 78.6 | 82.9 / 72.3 | 81.9 / 79.5 |

Every design read between 0.99 and 1.03 times the requested bytes from the device,
so these reads were cold in the guest.

## Results: in the page cache

The same 1 GiB is read over and over after one pass to load it.

### Reads per second, median (lowest–highest)

| Value | Depth | pool-buffered | uring | hybrid |
|---|---:|---:|---:|---:|
| 4 KiB | 1 | 25786 (21039–27446) | 12219 (11260–13331) | 187294 (83981–189193) |
| 4 KiB | 16 | 84495 (70620–91450) | 75814 (72208–88268) | 1125425 (1113469–1161507) |
| 4 KiB | 256 | 96293 (86662–97612) | 177839 (175291–180664) | 1302888 (1240475–1355828) |
| 64 KiB | 1 | 18248 (17064–20646) | 7911 (6684–8931) | 50302 (37396–55158) |
| 64 KiB | 16 | 88982 (76267–95812) | 24946 (24017–26096) | 324194 (270043–343151) |
| 64 KiB | 256 | 110117 (97398–127811) | 51526 (50152–53164) | 355454 (326667–364127) |
| 512 KiB | 1 | 8608 (7966–9033) | 3033 (2616–3109) | 12173 (11049–12436) |
| 512 KiB | 16 | 18920 (17472–21468) | 6359 (6002–6396) | 52162 (47861–54075) |
| 512 KiB | 256 | 18598 (16590–21440) | 7080 (7042–7429) | 52595 (47264–54194) |

### p99 latency, us

| Value | Depth | pool-buffered | uring | hybrid |
|---|---:|---:|---:|---:|
| 4 KiB | 1 | 70 | 215 | 5 |
| 4 KiB | 16 | 1268 | 493 | 4 |
| 4 KiB | 256 | 4145 | 2962 | 5 |
| 64 KiB | 1 | 143 | 417 | 23 |
| 64 KiB | 16 | 1084 | 948 | 28 |
| 64 KiB | 256 | 4358 | 9881 | 28 |
| 512 KiB | 1 | 234 | 646 | 100 |
| 512 KiB | 16 | 3348 | 3068 | 110 |
| 512 KiB | 256 | 26819 | 96387 | 109 |

### CPU per read, us: process / whole machine

| Value | Depth | pool-buffered | uring | hybrid |
|---|---:|---:|---:|---:|
| 4 KiB | 1 | 41.6 / 29.1 | 56.3 / 45.0 | 6.7 / 6.3 |
| 4 KiB | 16 | 28.1 / 30.1 | 8.8 / 7.3 | 3.5 / 3.5 |
| 4 KiB | 256 | 27.7 / 28.9 | 5.2 / 6.6 | 3.0 / 3.0 |
| 64 KiB | 1 | 56.7 / 41.1 | 70.2 / 53.2 | 23.5 / 22.8 |
| 64 KiB | 16 | 34.2 / 33.0 | 17.7 / 13.5 | 12.3 / 12.3 |
| 64 KiB | 256 | 30.7 / 29.2 | 10.1 / 11.6 | 11.2 / 11.2 |
| 512 KiB | 1 | 117.8 / 99.6 | 123.9 / 112.5 | 86.9 / 88.2 |
| 512 KiB | 16 | 173.6 / 171.1 | 63.1 / 74.2 | 77.2 / 77.6 |
| 512 KiB | 256 | 182.9 / 175.1 | 71.3 / 57.2 | 77.2 / 77.5 |

## Method

* Closed loop. Depth is the number of reads outstanding: one async task each on a
  Tokio runtime with four workers, or shared between at most four threads for
  `uring-local`. Latency runs from the request to the checked result.
* Each measurement is a new process that drops the page cache, warms up for 300 ms
  and records 500 ms (400 ms in memory). No value is read twice in a cold run.
  Medians of five rounds, with the order of designs rotated every round.
* Process CPU is `getrusage`. Machine CPU is everything but idle, I/O wait and steal
  in `/proc/stat`. It includes interrupts, but only has 10 ms ticks.
* Four vCPUs, Intel Xeon at 2.1 GHz, 15 GiB RAM, Linux 6.18.44, ext4 on a virtio
  disk with one queue, Rust 1.100.1, thin LTO. Nothing else ran at the time.

An earlier five-round run of the first four designs, before each task yielded
between reads, gave the same ordering for the pool and `uring` at 4 KiB.

## Limits

* The hypervisor may cache or throttle this disk. Differences under about 20% are
  noise. The disk peaked near 190,000 reads/s, so faster NVMe could show a larger
  gap, or show the single ring thread as the limit.
* The disk does not support polled completions, so `IOPOLL` was not tested.
* Direct reads never fill the page cache. A value that is read often but falls out
  of the replica's 64 MiB cache would go to disk each time. The benchmark leaves
  that open. The service has a policy for it, described below.
* Registered buffers stay pinned and count against `RLIMIT_MEMLOCK` for a user
  without `CAP_IPC_LOCK`. Here that is an error. The storage service reads
  without registration instead, as described below. Containers often forbid
  io_uring altogether, and then the caller falls back to the pool.
* The current replica copies the value once more into its reply. This experiment
  stops before that and does not include the network.

## Safety checks

`cargo test` in `bench/cold_read` runs every async design against the same file. All must
return the same bytes for empty, partial, unaligned-length and end-of-file values,
report a flipped bit as corruption and a short file as truncation, and give the
buffer back. One test drops thousands of reads in flight and checks that no later
read sees their data. The kernel owns a buffer until its completion arrives, even
when the caller has gone.

## In the storage service

`crates/threefs-io` holds this path. The `io-uring` feature of `threefs-storage` and
`threefs-cli` uses it for reads that miss the replica cache. It is on by default in
`threefs-cli`, the `threefs` binary, since 2027-01-01, on the strength of the networked
results below. Separate hosts and fast NVMe drives are still unmeasured. To leave it
out, build with `cargo build --release --locked -p threefs-cli --no-default-features`.
The library crates keep it off by default.
Where the kernel refuses io_uring, for images above 576 KiB and after any failure,
reads take the blocking path as before.

Three replicas over loopback TCP, client in the same process. Every read misses the
replica cache and the page cache. Medians of five alternating runs, one per build.
CPU covers the client too.

| Value | Callers | Reads/s, pool | Reads/s, io_uring | Ratio | p99 pool, us | p99 io_uring, us | CPU pool, us | CPU io_uring, us |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 4,832 | 4,950 | 1.02 | 398 | 405 | 155 | 155 |
| 4 KiB | 16 | 29,222 | 35,126 | 1.20 | 1,455 | 735 | 87 | 54 |
| 4 KiB | 64 | 37,699 | 49,258 | 1.31 | 3,856 | 2,003 | 73 | 38 |
| 4 KiB | 256 | 38,174 | 84,749 | 2.22 | 15,407 | 14,052 | 74 | 36 |
| 64 KiB | 64 | 14,828 | 18,325 | 1.24 | 6,815 | 8,210 | 155 | 112 |
| 512 KiB | 16 | 2,511 | 3,107 | 1.24 | 9,026 | 7,978 | 802 | 638 |

p99 at 64 KiB got worse here. That was not explained. It did not happen on
networked servers, and this setup was not measured again.

**Repeated reads.** Direct reads alone would leave a working set on disk that is
larger than the replica cache but fits in memory. So only the first read of an extent
bypasses the page cache. (Reads of up to 8 KiB no longer do. See the next section.) The next one within roughly 65,000 other extents reads
through it, still without a thread. Random keys after a cold start, two runs per build:

| Value | Data per replica | First second, pool | First second, io_uring | Eighth second, pool | Eighth second, io_uring |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 16 MiB | 173k, 157k | 210k, 211k | 260k, 260k | 255k, 262k |
| 64 KiB | 250 MiB | 26.9k, 28.1k | 25.6k, 23.0k | 36.4k, 39.3k | 55.6k, 54.7k |
| 512 KiB | 400 MiB | 4.6k, 4.2k | 3.4k, 3.1k | 6.7k, 6.9k | 7.6k, 6.3k |

The price is a slower warm-up, by about a quarter at 512 KiB, because each value that
is read again comes from the disk twice. Reads of hot keys did not change
(seven alternating pairs of `chain_load` at 4 and 64 KiB).

These runs used the local chain before it was merged with disk failure detection. On
networked servers each such read also gets its own task, so that a hung disk is still
noticed after its caller has gone. The next section measures that path.

A read takes effect when it finds a clean version under the key lock, and the chunk
handle then pins those bytes, so the lock is not held during the disk read. The
result is cached only if that version is still the committed one. Each engine that
serves such reads holds 20 MiB of buffers.

## On networked storage servers

Three storage servers in one process, clients in another, over loopback TCP. Every
read misses the replica cache and the page cache. Medians of four runs per build,
alternating which goes first. CPU is that of the servers only.

| Value | Callers | Reads/s, pool | Reads/s, io_uring | Ratio | p99 pool, us | p99 io_uring, us | CPU pool, us | CPU io_uring, us |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 7,978 | 8,483 | 1.06 | 239 | 219 | 84 | 78 |
| 4 KiB | 16 | 43,863 | 51,859 | 1.18 | 980 | 802 | 57 | 45 |
| 4 KiB | 64 | 49,113 | 72,145 | 1.47 | 3,117 | 2,197 | 54 | 38 |
| 4 KiB | 256 | 49,353 | 83,560 | 1.69 | 12,167 | 6,947 | 54 | 35 |
| 64 KiB | 16 | 19,712 | 19,822 | 1.01 | 1,402 | 1,395 | 96 | 84 |
| 64 KiB | 64 | 21,666 | 28,960 | 1.34 | 5,378 | 4,329 | 92 | 71 |
| 64 KiB | 256 | 29,446 | 41,335 | 1.40 | 18,685 | 12,718 | 90 | 68 |
| 512 KiB | 16 | 3,635 | 5,140 | 1.41 | 6,569 | 5,622 | 435 | 325 |
| 512 KiB | 64 | 4,171 | 6,887 | 1.65 | 27,572 | 20,990 | 448 | 310 |

Random keys after a cold start, two runs per build, reads per second:

| Value | Callers | First second, pool | First second, io_uring | Sixth second, pool | Sixth second, io_uring |
|---|---:|---:|---:|---:|---:|
| 64 KiB | 64 | 34.0k, 36.3k | 36.9k, 37.3k | 48.1k, 48.1k | 55.6k, 55.6k |
| 512 KiB | 16 | 7.2k, 7.0k | 6.0k, 6.0k | 8.7k, 8.9k | 9.0k, 8.8k |

So the slow warm-up remains at 512 KiB, at about 16% for the first second.

**Small reads fill the page cache at once.** Going through the page cache on the
first read, still on the ring, was faster at 4 KiB in three runs per variant: 8,766
against 7,369 reads/s with one caller and 72,579 against 66,533 with 64. At 8 and
16 KiB it made no difference beyond noise, and at 32 KiB and above direct reads won,
30,354 against 19,914 at 64 KiB with 64 callers. So reads that fit the 8 KiB buffers
fill the page cache the first time, and larger ones the second time.

**Registration is optional.** Most servers do not run as root, and the usual limit on
locked memory is 8 MiB. Registering 20 MiB then failed, and the service silently used
the pool. Now it reads into the same buffers unregistered. In four alternating runs
that was within 4% of registered buffers, except at 64 KiB with 64 callers, where
registered ones were 10% faster and had a 19% lower p99, and at 512 KiB with 64
callers, where their p99 was 23% lower. To get registered buffers, raise the limit
(`LimitMEMLOCK=` in systemd) by 20 MiB per storage target.

**Tried and dropped:** watching for hung disks without a task per read gained 1 to 4%,
which is within noise and not worth the extra code.

Not measured: separate hosts, a real network, and a fast NVMe drive. All of this ran on
the virtual disk described under Method.

## Reproduce

Needs root, to drop the page cache, and a file system with `O_DIRECT`.

```sh
cd bench/cold_read && cargo test --release && cargo build --release
bin=target/release/cold-read
$bin prepare FILE 8
$bin matrix FILE cold pool-buffered,pool-direct,uring,uring-local,hybrid 1,4,16,64,256 5 500 > cold.csv
$bin matrix FILE warm pool-buffered,uring,hybrid 1,16,256 5 400 > warm.csv
$bin summary cold.csv
```

For the storage service, build this with and without the feature and alternate:

```sh
cargo run --release --locked -p threefs-storage --features io-uring --example cold_reads -- cold 4096 4000 64 5
cargo run --release --locked -p threefs-storage --features io-uring --example cold_reads -- repeat 65536 4000 64 8
cargo run --release --locked -p threefs-storage --features io-uring --example networked_reads -- cold 4096 20000 1 1 16 64 256
cargo run --release --locked -p threefs-storage --features io-uring --example networked_reads -- repeat 524288 800 6 16
```
