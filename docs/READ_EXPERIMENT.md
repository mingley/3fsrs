# Which part of a vector read saves time?

For four 4 KiB reads from different 512 KiB values, **most of the saving
came from asking for fewer bytes**. Across eight processes the median for
100 waves was 421 ms fetching whole values concurrently, 91 ms requesting
four ranges concurrently and 68 ms batching the four ranges. The last
step improved total time in seven processes. Its median wave p99 actually
rose from 3.35 to 3.54 ms. Throughput alone would miss that tradeoff.

These measurements compare Rust paths on TCP loopback. DeepSeek 3FS
[already groups reads](READ_DESIGN.md) and can verify fragments. The
experiment cannot establish a performance advantage over upstream.

## Separate bytes from RPC count

Each wave requests four ranges. The caller waits for all four, checks
the exact bytes in order, then starts the next wave. Every path replays
the same trace against the middle replica.

* **Serial** fetches four whole values sequentially and slices locally.
* **Parallel** does the same with four concurrent RPCs.
* **Ranged** issues four concurrent single-range RPCs. This controls for
  the cost of shipping unwanted bytes.
* **Batch** sends one `read_batch` request. For a hot key it also combines
  overlapping ranges. Separate calls can see different versions during
  writes. Here the data is immutable.

With four-byte keys and one receipt per live key, the [scalar codec][wire]
uses 15 request bytes and 84 reply bytes plus the value. The
[range codec][ranges] uses 25 request bytes and 12 reply bytes plus data
for one span. For four distinct spans the batch uses 67 and 39 respectively.
Each round trip adds 128 bytes of framing. These are calculated sizes in
both directions before compression, excluding TCP/IP overhead.

| Four 4 KiB windows into 512 KiB values | Full reads | Ranged | Batch |
| --- | ---: | ---: | ---: |
| RPCs | 4 | 4 | 1 |
| Distinct keys, payload bytes | 2,097,548 | 16,532 | 16,490 |
| One key, 6 KiB union, payload bytes | 2,097,548 | 16,532 | 6,181 |

For distinct keys, batching saves just 42 payload bytes plus three
header pairs over separate range requests. It also reduces request
dispatches. On a miss the replica still reads and verifies the full
physical image, including receipts. A short wire reply says little about
the work at a cold disk.

## Results with CPU checksum dispatch

All rows use [the same build][hw]. Each time is the median of eight sums
of 100 whole-wave latencies in milliseconds. The last two columns give
the median of the **paired** changes in elapsed time, with the count of
processes where batching was faster. Percentages can differ from ratios
of the displayed medians.

| Request per range | Serial | Parallel | Ranged | Batch | Batch vs parallel | Batch vs ranged |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full 4 KiB | 281.119 | 82.136 | 93.775 | 65.390 | −22.5% (8/8) | −32.4% (7/8) |
| Full 128 KiB | 324.332 | 153.771 | 155.613 | 122.098 | −10.0% (5/8) | −11.3% (7/8) |
| Random 4 KiB | 686.494 | 421.152 | 90.889 | 68.457 | −84.6% (8/8) | −18.4% (7/8) |
| Hot overlapping 4 KiB | 631.318 | 377.828 | 72.034 | 58.961 | −85.3% (8/8) | −22.0% (6/8) |

For random 4 KiB reads, moving from parallel to ranged reduced elapsed
time in all eight runs, with a median reduction of 81.5%. The further
change from ranged to batch varied from −63.8% to +11.5%. These are
observed extremes on a shared machine. Eight processes give little
precision on the size of the effect.

| Batch work | Logical ranges/s | p50 µs | p95 µs | p99 µs | Max µs | Ranged p99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full 4 KiB | 6,127 | 295 | 2,307 | 3,070 | 3,995 | 3,858 |
| Full 128 KiB | 3,278 | 845 | 2,870 | 4,163 | 5,369 | 4,890 |
| Random 4 KiB | 5,844 | 301 | 2,514 | 3,538 | 4,358 | 3,353 |
| Hot overlapping 4 KiB | 6,823 | 261 | 1,919 | 3,154 | 3,904 | 3,270 |

Compute each rate from 400 logical ranges including duplicates. Each
latency column is a median of per-process nearest ranks for whole waves.
With 100 samples the p99 is the second slowest wave. This closed loop
leaves out queuing under sustained arrivals. Before combining independent
callers, test mixed sizes, a cold or dirty key among hits, fixed arrival
times and competing writers. The [admission test](EVIDENCE.md#user-admission)
checks the order of service under contention.

## Two changes to the implementation

The [initial encoder][original] copied the parts into temporary buffers
and then into the reply. [Direct encoding][stream] copies grouped ranges
into the outgoing buffer as each key is verified. The second comparison
keeps direct encoding and enables [CPU checksum dispatch](CRC_EXPERIMENT.md).
Each comparison used fresh pairs, so the middle build appears twice.
These times cover only the batch variant.

| Per range | Initial → direct, ms | Paired change | Direct → dispatch, ms | Paired change |
| --- | ---: | ---: | ---: | ---: |
| Full 4 KiB | 60.548 → 55.723 | −2.1% (4/8) | 66.001 → 65.390 | −8.2% (5/8) |
| Full 128 KiB | 241.727 → 201.824 | −17.8% (7/8) | 270.425 → 122.098 | −53.8% (8/8) |
| Random 4 KiB | 63.973 → 61.521 | +6.6% (4/8) | 68.310 → 68.457 | +2.2% (4/8) |
| Hot overlapping 4 KiB | 54.234 → 57.826 | +3.4% (3/8) | 61.572 → 58.961 | −0.3% (4/8) |

The clearest benefit from accelerating CRC32C was on larger transfers.
On the random workload, checksumming the four whole replies faster cut
parallel time by 46.4% across pairs. Once the reply shrank to a few
pages the effect was inconsistent. The same direct build took 202 and
270 ms for large batches in the two series. Compare builds within pairs.

## Method and reproduction

[The benchmark][bench] uses two Tokio workers, persistent private TCP
connections and three separate WAL-backed stores on the same filesystem.
Each process seeds and checks 16 keys of each size, then runs the workloads
in table order. Full reads draw four distinct keys without replacement.
Random reads use distinct 512 KiB values and page-aligned starts. Hot
reads use two windows 2 KiB apart on one 512 KiB key, each repeated twice.

Each variant runs eight warmup waves then 100 timed waves. The timer
includes caller slicing, checksums, RPCs and completion of the last
range. Setup, warmup, byte comparisons and a final 48-key scrub are
untimed. Every process passed, totaling 204,800 timed logical ranges
across both series. Reads warm the page cache. Cache residency was
uncontrolled. The four orders balance each variant's position and
immediate predecessor across a block. Each order ran twice per build,
once with that build first and once second.

Rust 1.100.1 release with default features, thin LTO and one codegen
unit. Linux 6.18.64 x86-64, Intel Xeon Platinum 8573C, five visible CPUs
and a four-CPU quota, 32 GiB RAM, overlayfs (rw, relatime). Shared host without CPU
pinning, dedicated NVMe or RDMA. No upstream executable ran.

Run from the repository root in Bash. Shallow checkouts need the three
commits below. The example creates and removes its own stores.

```bash
set -euo pipefail
mkdir -p artifacts
work=$(mktemp -d "$PWD/artifacts/read.XXXXXXXX")
original=84110c96f7b76986ffd3b786cfabe555e03cbbf8
stream=f1ab2f7993599b0eb773cf72934a644c4a3cbbf1
hw=c506db82be71fbead296e76777c11149500e73a8
for tag in original stream hw; do
  mkdir "$work/$tag"
  git archive "${!tag}" | tar -xf - -C "$work/$tag"
  (cd "$work/$tag" && cargo build --release --locked --target-dir target \
    -p threefs-storage --example read_batch)
done
for study in read-study read-crc; do
  mkdir "$work/$study"
  pair=(original stream)
  if [[ $study == read-crc ]]; then pair=(stream hw); fi
  for n in {0..7}; do
    first=$((n % 2 ^ n / 4))
    for tag in "${pair[first]}" "${pair[1-first]}"; do
      "$work/$tag/target/release/examples/read_batch" "$((n % 4))" \
        > "$work/$study/$n-$tag.csv"
    done
  done
done
python3 scripts/summarize_reads.py "$work"
```

The [summary script](../scripts/summarize_reads.py) checks the order,
workload and sample counts before rendering all three timing tables.
For each workload and variant, divide the median `wall_ns` across files
for that build by 1,000,000. For paired changes use
`100 × (candidate_wall_ns / control_wall_ns − 1)` per index before taking
the median. Keep each study separate.

[original]: https://github.com/mingley/3fsrs/commit/84110c96f7b76986ffd3b786cfabe555e03cbbf8
[stream]: https://github.com/mingley/3fsrs/commit/f1ab2f7993599b0eb773cf72934a644c4a3cbbf1
[hw]: https://github.com/mingley/3fsrs/commit/c506db82be71fbead296e76777c11149500e73a8
[bench]: ../crates/threefs-storage/examples/read_batch.rs
[wire]: ../crates/threefs-storage/src/wire.rs
[ranges]: ../crates/threefs-storage/src/wire/ranges.rs
