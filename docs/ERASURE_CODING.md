# Erasure coding

`threefs-ec` has a Reed-Solomon codec, a store that reads and writes striped
values, and a worker that turns cold replicated chunks into stripes and keeps the
stripes healthy.

**Not connected yet:** the store and worker run on the `Chains` trait. So far only
the in-memory chains of the tests implement it, because the replicated storage
service lacks conditional updates. `threefs ec-worker` still reports that it is
unimplemented.

## Stripes

A key stays on its replicated chain for good. Its value is either data or, once
striped, a small **descriptor**: the code, the value's length, and the chain and
CRC32C of each fragment. Every reader and writer therefore still agrees on one
linearizable key, and a stripe replaces the copies of the data in a single step.

Each fragment is an ordinary value on its own chain. Its key holds the source
chain, the source key, the **version of the key the stripe was made from**, a
nonce and the fragment's index. Stripes are immutable.

### Converting

1. Read the key at version `v`, encode, and store all `k + m` fragments durably.
2. Replace the data by the descriptor, on the condition that the key is still at
   version `v`.

If the key changed meanwhile, step 2 fails and the newer value stands. Conversion
is deterministic, so two workers that convert the same version write the same
fragments under the same names. A key counts as cold once a worker has seen the
same version for `cold_after`. That needs no timestamps in storage and no clock
agreement, but a restarted worker waits again.

### Cleaning up without an intent log

DeepSeek 3FS records a garbage-collection entry on the replicated chain before it
writes fragments. Here the fragments describe themselves, so no such write is
needed. The worker lists a source chain and its fragment chains side by side,
in the same key order, and compares:

* A fragment whose stripe the key does not name, and whose base version is
  older than the key, is **dead**. Only a seal at that version could have made it
  live. It is removed at once.
* If the base version is still current, a writer may be about to seal it. After
  `orphan_after` the worker first rewrites the key's own value conditionally. This
  moves the version on, so the late seal must fail. Only then are the fragments
  removed. No clock has to be right for this to be safe.
* A fragment that a descriptor names but its chain lacks is **rebuilt** from any
  `k` others, checked against the descriptor's CRC32C and stored again. This is
  how a replaced disk refills.
* With `verify`, every fragment is also read and checked. A value with a damaged
  fragment moves to a new stripe.
* If more than `m` fragments are gone, the stripe is reported as unrecoverable
  and its survivors are kept, in case a disk returns.

The price is a listing of every fragment chain in each pass, instead of a list of
pending entries. Listings carry no data.

### Reading and writing

A read fetches the data fragments that hold the wanted bytes. For any that fail it
fetches the same byte range of `k` others and decodes. If fragments vanish because
the key was just replaced, the read starts again from the new value. Partial
writes to a striped key are refused by storage. `EcStore::replicate` turns the key
back into data first.

### Tests

`crates/threefs-ec/tests/worker.rs` injects a crash or a lost message, before and
after its effect, at **every** operation of a conversion and of a rebuild. It
also places a competing update before every operation of a conversion and a read,
and runs 300 seeded schedules of two workers with one writer. After each case the
values must be exact, every live stripe complete and no other fragment stored.
Removing the fence, the waiting period, the version check or the wait for durable
fragments makes these tests fail.

Limits: tombstones of removed fragments stay in the chunk store, and a chain with
1 MiB slots gives each fragment a whole slot, so fragment chains need smaller
slots before striping saves space on disk.

## Experiment: stripe new data directly

DeepSeek 3FS replicates everything first and converts it to erasure coding once it
is cold. That is right for data that will be overwritten or deleted soon. A large
file written once pays for three copies and then for the stripe as well.
`EcStore::write_striped` skips the copies: it stores the fragments and then a small
descriptor on the replicated chain, with the same conditional commit.

**Result: it holds here, and stays.** For 960 KiB chunks a direct write sends half as
many bytes to disk as replication and about a third of what replicating and later
converting costs. It is faster than replication in every case, clearly with 4+2 and
within the noise with 8+3 and eight writers. Reads are not slower, even degraded.

`cargo run --release --locked -p threefs-ec --example ec_write -- 5`, medians of five
rounds with ranges in parentheses. Each case stores 160 new chunks durably.

| Code | Writers | Method | MB/s | p50, ms | p99, ms | Disk bytes per user byte |
|---|---:|---|---:|---:|---:|---:|
| 4+2 | 1 | replicate | 126 (108–151) | 7.5 | 11.4 | 3.03 |
| 4+2 | 1 | convert | 51 (47–60) | 18.9 | 26.3 | 4.66 |
| 4+2 | 1 | direct | 163 (143–196) | 5.8 | 9.8 | 1.58 |
| 4+2 | 8 | replicate | 339 (285–376) | 21.0 | 42.1 | 3.03 |
| 4+2 | 8 | convert | 189 (156–207) | 40.8 | 67.0 | 5.39 |
| 4+2 | 8 | direct | 471 (436–498) | 15.1 | 28.0 | 1.58 |
| 8+3 | 1 | replicate | 128 (120–139) | 7.2 | 12.2 | 3.03 |
| 8+3 | 1 | convert | 52 (41–57) | 18.3 | 37.2 | 4.58 |
| 8+3 | 1 | direct | 158 (135–189) | 5.9 | 10.2 | 1.50 |
| 8+3 | 8 | replicate | 384 (351–404) | 19.8 | 32.2 | 3.03 |
| 8+3 | 8 | convert | 172 (166–184) | 45.1 | 62.9 | 5.27 |
| 8+3 | 8 | direct | 418 (344–508) | 18.2 | 28.5 | 1.49 |

Latency of reads from the 8+3 stripes, p50 / p99 in ms, with a warm page cache:

| Read | Readers | Replicated | Striped, healthy | 1 chain lost | 2 chains lost |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 0.48 / 1.15 | 0.14 / 0.38 | 0.15 / 0.48 | 0.16 / 0.59 |
| 4 KiB | 8 | 1.02 / 4.00 | 0.22 / 0.58 | 0.32 / 0.96 | 0.40 / 1.49 |
| 960 KiB | 1 | 1.10 / 2.19 | 0.85 / 1.60 | 1.03 / 1.61 | 1.10 / 1.86 |
| 960 KiB | 8 | 2.98 / 8.16 | 2.64 / 4.57 | 2.61 / 5.50 | 2.54 / 5.11 |

What limits these numbers:

* All chunk stores share one virtual disk and four vCPUs, and the network is
  loopback. Halving the bytes helps such a disk directly. On separate disks and
  hosts the byte counts carry over, but the speed ratios need a new measurement.
* `convert` runs in the writer's path to measure the total work. A background
  worker would hide its latency from the writer, not its cost. It includes one
  extra small update for each chunk that a real `Seal` will not need.
* A lost chain fails at once. A chain that hangs costs its timeout first, since
  reads are not hedged.
* Small reads of a replicated 960 KiB chunk are slower because the chunk store
  reads and checks the whole chunk, while a fragment is 120 KiB. That is a property
  of the present chunk store, not of replication.

Direct striping does not suit small or partial writes: a partial write of a stripe
first turns the chunk back into copies. Whether the file client should choose it, for
example for large sequential files, is a separate change. A fault test interrupts a
direct write at every operation and finds the old value or the new one, whole.

## The codec

A value is cut into `k` equal data fragments, zero-filled at the end, and `m`
parity fragments are added. Any `k` of the `k + m` fragments rebuild the others.
Data fragments are stored unchanged, so a healthy read decodes nothing.

* The field is GF(2^8) modulo 0x11d. `k + m` may be at most 256.
* Both matrix families, Cauchy and Vandermonde, survive every loss of up to `m`
  fragments. Appending raw rows of powers to an identity matrix does not have
  that property, so the Vandermonde rows are multiplied by the inverse of their
  top square first. Its parity bytes therefore differ from ISA-L's
  `gf_gen_rs_matrix`.
* A `Recovery` applies to any equal byte range of the fragments. A degraded
  read of a few KiB fetches only that range from `k` survivors.
* GFNI with AVX-512, GFNI with AVX2, AVX2 and NEON kernels are picked at run
  time. Safe table lookups are the fallback and the reference for the others.

### Tests

`cargo test --locked -p threefs-ec` checks every pair of field elements on every
kernel, compares kernels over many shapes, lengths and alignments with guard
bytes around each output, and rebuilds **every** combination of up to `m` losses
for codes from 1+1 to 12+4 in both families. Codes with 256 fragments are checked
for the loss of the first `m` and of all parity. The NEON kernel passed
the same suite under QEMU user emulation, which says nothing about its speed.

### Speed against ISA-L

DeepSeek 3FS calls Intel ISA-L, which is C and assembly. `bench/isal` times the
revision pinned by upstream (`7c3479e`) in its own process with the same workload
source as `rs_bench`. No 3fsrs crate links to it.

GB/s of data, one thread, warm buffers, Intel Xeon 2.1 GHz with AVX-512 and GFNI
(4 shared vCPUs). Each cell is the median of three alternating process runs, each
the median of five timings. The best Rust kernel is compared with ISA-L's own
dispatch.

| Operation | Code | Fragment KiB | Portable | AVX2 | GFNI AVX-512 | ISA-L | Ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| Encode | 4+2 | 4 | 1.2 | 15.6 | 50.3 | 35.2 | 1.43 |
| Encode | 4+2 | 64 | 1.2 | 15.4 | 32.6 | 19.6 | 1.66 |
| Encode | 4+2 | 128 | 1.2 | 11.3 | 34.4 | 26.7 | 1.29 |
| Encode | 4+2 | 1024 | 1.2 | 14.2 | 14.6 | 15.1 | 0.97 |
| Encode | 8+3 | 4 | 0.8 | 11.7 | 26.3 | 25.3 | 1.04 |
| Encode | 8+3 | 64 | 0.5 | 8.3 | 24.3 | 20.4 | 1.19 |
| Encode | 8+3 | 128 | 0.7 | 10.4 | 33.4 | 20.5 | 1.63 |
| Encode | 8+3 | 1024 | 0.5 | 8.1 | 16.2 | 15.7 | 1.03 |
| Encode | 12+4 | 4 | 0.4 | 6.8 | 21.9 | 18.4 | 1.20 |
| Encode | 12+4 | 64 | 0.4 | 6.5 | 20.4 | 16.1 | 1.26 |
| Encode | 12+4 | 128 | 0.4 | 8.9 | 19.5 | 17.4 | 1.12 |
| Encode | 12+4 | 1024 | 0.4 | 9.5 | 17.1 | 15.1 | 1.13 |
| Rebuild one | 4+2 | 4 | 2.5 | 24.6 | 95.7 | 45.2 | 2.12 |
| Rebuild one | 4+2 | 64 | 2.4 | 19.5 | 44.6 | 31.9 | 1.40 |
| Rebuild one | 4+2 | 128 | 1.6 | 21.0 | 53.5 | 28.8 | 1.86 |
| Rebuild one | 4+2 | 1024 | 2.4 | 21.6 | 20.2 | 20.3 | 1.00 |
| Rebuild one | 8+3 | 4 | 2.6 | 23.2 | 81.4 | 45.2 | 1.80 |
| Rebuild one | 8+3 | 64 | 1.5 | 15.2 | 45.8 | 30.5 | 1.50 |
| Rebuild one | 8+3 | 128 | 2.4 | 19.7 | 58.5 | 29.7 | 1.97 |
| Rebuild one | 8+3 | 1024 | 1.4 | 14.4 | 23.1 | 20.9 | 1.11 |
| Rebuild one | 12+4 | 4 | 1.4 | 13.1 | 48.8 | 40.3 | 1.21 |
| Rebuild one | 12+4 | 64 | 1.4 | 14.9 | 39.9 | 26.7 | 1.50 |
| Rebuild one | 12+4 | 128 | 1.4 | 20.5 | 44.0 | 27.2 | 1.62 |
| Rebuild one | 12+4 | 1024 | 2.1 | 20.7 | 21.3 | 23.1 | 0.92 |

This virtual machine is noisy: one binary's rate moved by up to 1.7 times between
runs. Read the table as **at least level with ISA-L**, not as a precise lead. At
1 MiB fragments both are limited by memory. The fragments 3fsrs makes today are
at most 256 KiB, because a chunk is at most 1 MiB and `k` is usually 4 or more.

```sh
cargo run --release --locked -p threefs-ec --example rs_bench

git clone https://github.com/intel/isa-l .cache/isa-l
git -C .cache/isa-l checkout 7c3479e0a9dac17f448603ec1ad64c7c625f530c
make -C .cache/isa-l -f Makefile.unx lib   # needs nasm
ln -s isa-l.a .cache/isa-l/bin/libisal.a
cd bench/isal && ISAL_LIB_DIR=$PWD/../../.cache/isa-l/bin cargo run --release --locked
```
