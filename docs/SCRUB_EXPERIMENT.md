# Checking replicas without transferring every value

A physical scrub has two jobs. Each disk must verify its stored bytes, and
the coordinator must establish that the replicas agree. The former requires
local reads. The latter can use compact summaries. The
[earlier Rust implementation][old] sent complete values and receipts
to the coordinator. The [new implementation][new] sends pages of keys,
versions and SHA-256 digests after checking the physical bytes with CRC32C.
It fetches a full image for repair only when a destination is missing that
key or has an older version.

Upstream DeepSeek 3FS [already bypasses full data transfers][upstream] in
verification. This experiment compares **two Rust revisions**. It gives
no estimate of the relative performance of 3fsrs and upstream.

## Results

Numbers are for one sweep. Payload counts include requests and replies.
Each RPC adds another 128 bytes of frame headers. Times are the median of
six process means. The control and candidate ran in alternating order.

| Data | Operation | RPCs before → after | Payload bytes before → after | Time in ms before → after |
|---|---|---:|---:|---:|
| 300 × 4 KiB | Verify | 906 → 6 | 3,781,050 → 37,938 | 17.488 → 11.106 |
| 300 × 4 KiB | Clean resync | 608 → 10 | 2,524,400 → 30,842 | 11.606 → 7.192 |
| 300 × 4 KiB | Repair one | 609 → 12 | 2,524,410 → 39,183 | 12.563 → 8.663 |
| 16 × 512 KiB | Verify | 51 → 3 | 25,170,927 → 2,073 | 111.096 → 56.567 |
| 16 × 512 KiB | Clean resync | 36 → 5 | 16,780,852 → 1,733 | 69.627 → 37.335 |
| 16 × 512 KiB | Repair one | 37 → 7 | 16,780,862 → 1,050,458 | 93.713 → 43.023 |

For 16 large keys the three compact pages total 2,073 bytes. The old path
re-read all 48 images across RPC boundaries in addition to its key scans.
With a single missing 512 KiB record the new path adds two RPCs and just over
1 MiB of payload for the pull and install. The 300-key case crosses a page
boundary. Each replica now sends two pages on verification.

A checksum collision can conceal divergent data when comparing only CRC32C.
The unit suite includes two different images with the same CRC and version.
Digest comparison detects the difference. A digest match is subject to the
usual SHA-256 collision assumption. The hot cache is bypassed during scrub.
Hashing adds CPU cost. Local disk reads and the pause for maintenance still
scale with the bytes stored, even when the reply is tiny.

## Method and reproduction

The [same benchmark][bench] ran on both commits. It uses three independent
WAL-backed stores with 1 MiB slots and a deterministic simulated network
(seed 42, 100 µs virtual delay per hop). One coordinator runs one sweep at a
time. Each case has two warmups and five timed sweeps per invocation.
For each repair sweep the last key is removed from the idle middle replica
before the timer starts. Afterward its physical image, version and receipts
must match the tail. The benchmark also checks all logical values on all
replicas and the final scrub. Setup and validation are untimed.

The timer covers the actual wall time of framing, simulation, checksumming,
hashing, file reads and any repair writes. Virtual network time is reported
separately. The measurements use the host page cache. There is no physical
network, production I/O workload or contention with foreground traffic.

Rust 1.100.1 release profile with default features, thin LTO and one codegen
unit. The Linux 6.18.64 guest reported Intel Xeon Platinum 8573C, five visible
CPUs, four CPUs of quota, 32 GiB of memory and overlayfs. No CPU pinning,
raw NVMe or RDMA. The VM is shared, so prefer the repeatable traffic counts
when reasoning about the algorithm.

Run from the repository root with Bash.

```bash
set -euo pipefail
before=ac67f5bc2b1e536c7c4ae4089ff9390b34d8dc84
after=9fd9eedaafa653a762bc06e60bc211c7aaa26ba7
mkdir -p artifacts
work=$(mktemp -d "$PWD/artifacts/scrub.XXXXXXXX")
for rev in "$before" "$after"; do
  mkdir "$work/$rev"
  git archive "$rev" | tar -xf - -C "$work/$rev"
  (cd "$work/$rev" && cargo build --release --locked -p threefs-storage --example scrub_bench)
done
for n in {1..6}; do
  order=("$before" "$after")
  if (( n % 2 == 0 )); then order=("$after" "$before"); fi
  for rev in "${order[@]}"; do
    "$work/$rev/target/release/examples/scrub_bench" > "$work/$n-$rev.csv"
  done
done
echo "$work"
```

## Raw observations

Each row lists key count, case, revision and six mean wall times in
nanoseconds per complete sweep. RPC and byte counts stayed constant
throughout each case.

```text
300 verify before 19527481 15929989 16824421 18152095 16322864 23284833
300 verify after 11067587 11934386 11848180 11143988 10682916 10296918
300 resync_clean before 18457579 10532053 11280897 10751645 11931340 14796742
300 resync_clean after 7684156 6358638 6819479 7239332 7466958 7144632
300 resync_missing before 13143499 12076468 12753151 12372411 11320095 18657169
300 resync_missing after 7631467 9152771 8749136 8577682 10165586 8323930
16 verify before 111710024 110225446 109490487 110482644 115187980 112224673
16 verify after 56947655 52137202 63325329 56045474 71591114 56186176
16 resync_clean before 69956737 65156416 73315046 69298022 73725913 68208875
16 resync_clean after 36499107 38030414 41166458 38256266 36639071 33275307
16 resync_missing before 106277132 61578504 66426532 92981395 94444351 126422072
16 resync_missing after 52335420 38296219 40962380 49936010 44768642 41277164
```

[old]: https://github.com/mingley/3fsrs/tree/ac67f5bc2b1e536c7c4ae4089ff9390b34d8dc84
[new]: https://github.com/mingley/3fsrs/tree/9fd9eedaafa653a762bc06e60bc211c7aaa26ba7
[bench]: ../crates/threefs-storage/examples/scrub_bench.rs
[upstream]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/VerifyWorker.cc#L515-L596
