# Erasure coding

`threefs-ec` has a Reed-Solomon codec. The worker that moves replicated chunks
to erasure-coded fragments is not implemented yet, and `EcWorker::start` says so.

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
