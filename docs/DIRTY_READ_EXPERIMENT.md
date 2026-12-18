# Reading through an interrupted update

A pending replica cannot decide which value is visible. Sending the old
value and the pending value to the reader does no useful work if the
reader will always ask the tail for its committed bytes. In the new protocol
a dirty replica sends a six-byte response body containing the schema, tag
and version floor. If the key has no previous version, the body is two bytes.
The tail still makes the decision. A lower version or a timeout fails the read.

## What changed

Compare the [original Rust coordinator][before] and the [compact reply][after].
The earlier coordinator fetched two full images from the dirty member, then
one from the tail. The new one fetches only the tail image. Both issue two
RPCs on a dirty read and one on a clean read. The new code also pre-sizes the
clean reply and avoids copying keys when checking the request for a reply.

| Value | Head state | Payload before, B | Payload after, B | Before, µs | After, µs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 4 KiB | Clean | 4,180 | 4,180 | 8.52 | 7.75 |
| 4 KiB | Pending | 12,538 | 4,186 | 28.06 | 10.72 |
| 512 KiB | Clean | 524,372 | 524,372 | 968.93 | 1,031.03 |
| 512 KiB | Pending | 1,573,114 | 524,378 | 3,836.21 | 1,078.47 |

Payload is the sum of response bodies per read, excluding frame headers
and request traffic. Counts were identical across repetitions. Times are
medians of ten per-process means for each revision. **These are wall times
to execute a simulator** on one shared VM. They include framing, CRC32C,
allocation and local processing. The clean control had mixed results. The
new version won every pending-read pair, including when it ran first.
Use the byte counts to explain what work disappeared. Avoid inferring
production latency from these times.

The workload intentionally holds the dirty window open. The fraction of
real reads in that window is unknown. A hot, clean workload could see
little benefit. The new dirty path no longer checks either local extent.
Full byte comparison remains in scrub and recovery checks pending data.
A test deliberately corrupts both copies on the dirty member and checks
that the redirect still works while the scrub reports the corruption.

## Method

* [The benchmark][example] binds three disk-backed replicas to a deterministic
  network (seed 42, 100 µs virtual delay per hop, tracing disabled). A single
  client writes version 1 and reads from the head. A request-side partition
  then prevents version 2 reaching the tail. The benchmark checks the pending
  markers, heals the link and reads again before recovery. Every returned
  byte must match version 1. After recovery a scrub and read must confirm
  version 2. The controller checks the RPC counts per node as well.
* One key, one client channel, fixed epoch, 1 MiB slots, full-size overwrites,
  16 warmups per condition, then 2,048 reads for 4 KiB and 128 for 512 KiB.
  Each timer covers a single read. Setup, validation and recovery lie outside
  those intervals. Each process checks both sizes. Ten pairs ran sequentially,
  alternating which binary started first.
* Rust 1.100.1 release profile, thin LTO, one codegen unit, default features.
  Linux 6.18.64 x86-64 KVM on AMD EPYC 9V74, five visible CPUs with a four-CPU
  quota and 32 GiB limit. Single-threaded Tokio, no CPU affinity. Files use
  overlayfs with `rw,nosuid,nodev,relatime`. There is no physical network in
  this measurement. No upstream C++ benchmark ran. The [comparison rules][rules]
  apply to any future claim about DeepSeek 3FS.

## Reproduce

Run `cargo run --release --locked -p threefs-storage --example dirty_read` for
the current checkout. To reproduce the two pinned builds, use Bash from a
clone containing both commits. Each archive gets the same benchmark source.
The benchmark file SHA-256 is
`d22a39e98b0b67a11263e9b1e21c3f5568847404711cb3bc30876db2970ac431`.

```bash
set -euo pipefail
before=367736733a04f090e8c75b35acd13069cc4e0060
after=28bfe620f75f518d8eb8f18eb0c6f566d414626a
mkdir -p artifacts
work=$(mktemp -d "$PWD/artifacts/pair.XXXXXXXX")
for rev in "$before" "$after"; do
  mkdir "$work/$rev"
  git archive "$rev" | tar -xf - -C "$work/$rev"
  mkdir -p "$work/$rev/crates/threefs-storage/examples"
  git show "$after:crates/threefs-storage/examples/dirty_read.rs" > \
    "$work/$rev/crates/threefs-storage/examples/dirty_read.rs"
  (cd "$work/$rev" && cargo build --locked --release -p threefs-storage --example dirty_read)
done
for round in {1..10}; do
  order=("$before" "$after")
  if (( round % 2 == 0 )); then order=("$after" "$before"); fi
  for rev in "${order[@]}"; do
    "$work/$rev/target/release/examples/dirty_read" > "$work/$round-$rev.csv"
  done
done
echo "$work"
```

## Observations

Each row lists the mean nanoseconds per read in pair order from 1 through 10.
The process reports whole nanoseconds, rounding down.

```text
4096 clean before 7705 7049 7035 12873 8559 8482 8812 10105 8626 6741
4096 clean after 7182 8074 7686 7426 7780 7807 12966 6872 7714 12621
4096 dirty before 29660 22198 27764 31038 39401 30429 28360 26880 26560 25540
4096 dirty after 8573 8802 10055 19121 10745 10690 12905 12387 8730 16588
524288 clean before 949125 988741 843411 2064928 1229955 1063223 1020536 920411 883631 935711
524288 clean after 937131 915158 967534 1254135 1711135 1064506 1203094 1044310 1017752 1005909
524288 dirty before 3396126 4838562 3365499 4485456 3838949 3833467 5163027 4343474 3568970 3653634
524288 dirty after 944141 942579 983369 1276528 1037177 1111760 1051417 1105524 1459640 1594593
```

[before]: https://github.com/mingley/3fsrs/tree/367736733a04f090e8c75b35acd13069cc4e0060
[after]: https://github.com/mingley/3fsrs/tree/28bfe620f75f518d8eb8f18eb0c6f566d414626a
[example]: https://github.com/mingley/3fsrs/blob/28bfe620f75f518d8eb8f18eb0c6f566d414626a/crates/threefs-storage/examples/dirty_read.rs
[rules]: EVIDENCE.md
