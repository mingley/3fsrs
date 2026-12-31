# How much read time goes to checksums?

## Update: folding with wide carry-less multiplication

CPUs with both CRC and carry-less multiply instructions now use
[`crc-fast`](https://github.com/awesomized/crc-fast-rust) 1.10, the crate
the upstream engine uses. It folds up to 384 bytes per step with AVX-512.
CPUs with only CRC instructions keep the three-lane `crc32c` crate, and
all others keep the Rust tables. The sections below describe that earlier
change and its measurements, which this update leaves as recorded.

Medians in nanoseconds on an AVX-512 Xeon at 2.1 GHz, from eight
alternating process pairs of `crc_bench`, at offset zero. "Before" is
`a6c7374`. The machine was shared with other builds.

| Input bytes | Fresh, before | Fresh, after | Extend, before | Extend, after |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 3.29 | 3.24 | 3.03 | 3.96 |
| 15 | 7.59 | 7.77 | 7.54 | 7.95 |
| 16 | 5.29 | 5.32 | 5.44 | 5.58 |
| 32 | 10.07 | 7.56 | 12.38 | 8.92 |
| 60 | 9.44 | 8.00 | 9.16 | 9.69 |
| 64 | 8.25 | 5.96 | 7.76 | 7.88 |
| 256 | 13.69 | 9.93 | 13.53 | 12.39 |
| 4,096 | 185.52 | 54.86 | 185.18 | 56.37 |
| 131,072 | 4,942.23 | 1,331.69 | 4,994.70 | 1,344.34 |
| 524,288 | 19,229.06 | 5,317.31 | 19,754.25 | 5,409.88 |
| 1,048,576 | 39,974.88 | 11,103.12 | 39,817.50 | 10,962.62 |

Below 32 bytes nothing improved, and extending a stream by 4, 15 or 60
bytes was up to 1 ns slower. Calling `crc-fast` for every length made
4-byte inputs take 6.1 ns instead of 3.3, so tables still handle fresh
inputs up to 16 bytes and extensions up to 23. Resuming a stream goes
through the crate's `Digest`, whose setup cost puts its crossover near 256
bytes. Lanes cover the extensions in between.

The dispatch in [core][core] requires every instruction a path executes
before entering it. This matters on AArch64, where `crc-fast` 1.10 checks
only `aes` before using CRC instructions as well. The tests compare each
available path with the tables at every length to 1,200 bytes and all 64
alignments. They also pass under Valgrind, which hides AVX-512 and so runs
the SSE folding path, but that path has not been timed. The AArch64 path
has been type-checked and neither run nor timed.

## The earlier change: three lanes instead of tables

On this Xeon, checksumming the same 4 KiB buffer repeatedly took a median
of **203 ns** with CPU dispatch and **5,411 ns** with the previous Rust
implementation, both at offset zero. The effect on storage depended on
how many bytes crossed TCP. Four 128 KiB values in one batch took 53.8%
less time across pairs. Four random 4 KiB ranges in one batch showed no
consistent improvement. See [the read study](READ_EXPERIMENT.md) for
the complete end-to-end comparison.

Upstream's [Rust chunk engine][upstream] already uses `crc-fast` for
[chunk and fragment checksums][chunks] and [streaming updates][extend].
The control here is our earlier slicing-by-eight implementation. This
study measures neither upstream 3FS nor its checksum library.

## Why dispatch on length and CPU?

Each byte depends on the preceding checksum. The portable implementation
uses linearity over GF(2) to replace eight dependent steps with table
lookups and XORs. The CPU instruction processes a word at a time, but
successive instructions on one stream still depend on the previous
result. On large buffers the [x86 implementation][x86] computes three
independent streams, shifts the earlier checksums by the lengths of
later blocks and XORs the contributions. Short inputs can spend more
time on dispatch, alignment and the trailing bytes than they save.

A two-pair pilot enabling hardware from 16 bytes showed losses at 16
and 32 bytes for an input starting three bytes into its allocation.
The 60-byte protected portion of an RPC header benefited at both offsets.
We chose **60 bytes** as a conservative cutoff. We did not search every
length or tune it for ARM.

[Core][core] checks for SSE4.2 on x86-64 and CRC on AArch64 at runtime.
It calls the [safe API][lib] in `crc32c` 0.6.9 for eligible inputs. This
dependency uses unsafe code internally for [alignment][alignment] and
[intrinsics][arm]. The workspace still forbids unsafe code. The lockfile
pins the crate archive with SHA-256
`7f132a176423ee852e8f0a35d43088d1850966b50745be818a88b76f64b1c6cb`.
With no matching CPU feature, a short input or the core feature disabled,
the portable algorithm handles the bytes. Both consume a finalized seed.
The 64-bit length argument of `crc32c_combine` is unchanged.

## Nanoseconds per fresh checksum

Offset is relative to the beginning of a new allocation. The bytes are
identical at both offsets. Times are medians across eight processes,
each represented by the median of its five measurements.

| Input bytes | Portable, +0 | Dispatch, +0 | Portable, +3 | Dispatch, +3 |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 3.60 | 3.75 | 3.52 | 3.79 |
| 15 | 14.91 | 14.41 | 13.78 | 14.25 |
| 16 | 7.34 | 7.82 | 8.11 | 8.33 |
| 32 | 23.31 | 17.43 | 23.44 | 14.13 |
| 60 | 66.24 | 18.52 | 50.34 | 24.92 |
| 64 | 54.56 | 10.41 | 42.40 | 22.44 |
| 256 | 292.54 | 16.88 | 322.15 | 22.46 |
| 4,096 | 5,411.34 | 203.32 | 5,384.23 | 231.80 |
| 131,072 | 197,750.30 | 5,790.45 | 166,231.44 | 6,142.34 |
| 524,288 | 683,071.31 | 21,490.31 | 775,774.12 | 21,862.44 |
| 1,048,576 | 1,562,307.50 | 44,534.75 | 1,422,751.25 | 44,610.75 |

For incremental checksums at 4 KiB and offset three, medians were
5,322.84 and 219.33 ns. At 16 bytes and offset zero the same API rose
from 7.33 to 10.84 ns. Both builds use tables at that length. Code
generation and host variation remain possible factors. At every sampled
size from 256 bytes up, both APIs were faster in all eight pairs at both
offsets. Repeated warm buffers favor the CPU. The results give no estimate
of cold-memory bandwidth, disk throughput or ARM performance.

## Method and reproduction

The [single-threaded example][bench] checks the result against a
bit-at-a-time Castagnoli implementation before measuring. It tests a
fresh checksum and an extension of the checksum of `3fsrs`. Each sample
performs `min(floor(4 MiB / length), 131072)` calls after a warmup of
one quarter that count. Inputs and results pass through `black_box`.
After each measurement the sum must equal the expected checksum times
the call count. All 220 rows per process agreed on inputs and checksum
outputs across all 16 processes. For each case, take the median of
`wall_ns / calls` within a file, then the median across files per build.

The [read study](READ_EXPERIMENT.md#method-and-reproduction) describes
the same shared machine and compiler settings. This x86-64 host reported
SSE4.2. Run from the repository root in Bash.

```bash
set -euo pipefail
mkdir -p artifacts
work=$(mktemp -d "$PWD/artifacts/crc.XXXXXXXX")
before=4beb6ee394fed02ad976da4e7e795a54eaca315f
after=c506db82be71fbead296e76777c11149500e73a8
for tag in before after; do
  mkdir "$work/$tag"
  git archive "${!tag}" | tar -xf - -C "$work/$tag"
  (cd "$work/$tag" && cargo build --release --locked --target-dir target \
    -p threefs-core --example crc_bench)
done
for n in {0..7}; do
  pair=(before after)
  if (( n % 2 )); then pair=(after before); fi
  for tag in "${pair[@]}"; do
    "$work/$tag/target/release/examples/crc_bench" > "$work/$n-$tag.csv"
  done
done
cargo test --locked -p threefs-core --lib --no-default-features
```

[core]: ../crates/threefs-core/src/checksum.rs
[bench]: ../crates/threefs-core/examples/crc_bench.rs
[upstream]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/chunk_engine/Cargo.toml#L33-L40
[chunks]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/chunk_engine/src/types/chunk_meta.rs#L164-L171
[extend]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/chunk_engine/src/utils/crc32c.rs#L53-L62
[lib]: https://github.com/zowens/crc32c/blob/3098a6edd7b1cb28198e3048889907b7160043e4/src/lib.rs#L39-L65
[x86]: https://github.com/zowens/crc32c/blob/3098a6edd7b1cb28198e3048889907b7160043e4/src/hw_x86_64.rs#L7-L56
[arm]: https://github.com/zowens/crc32c/blob/3098a6edd7b1cb28198e3048889907b7160043e4/src/hw_aarch64.rs#L45-L63
[alignment]: https://github.com/zowens/crc32c/blob/3098a6edd7b1cb28198e3048889907b7160043e4/src/util.rs#L22-L66
