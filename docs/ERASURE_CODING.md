# Erasure coding

`threefs-ec` has a Reed-Solomon codec, a store that reads and writes striped
values, and a worker that turns cold replicated chunks into stripes and keeps the
stripes healthy.

`ChainSet` connects them to the replicated chains that one process coordinates,
and `RemoteChains` to networked storage servers.

## Running the worker

`threefs ec-worker run MANAGERS` follows the managers and works on every mapping in
the routing table. By default it converts every ten minutes, repairs every hour and
reads every fragment once a week. If the managers do not answer, it goes on with
the last mappings. It can be killed at any time and several can run at once. The
weekly check and the age of chunks start again when a process restarts.
`threefs ec-worker once MANAGERS` makes a single pass.

**When a storage server is lost for good**, its fragment chains have no other
replica. Create new chains elsewhere, then delete the mapping, put the new chains in
place of the old ones in the erasure-coded table, and create the mapping again. The
worker then writes each stripe that had a fragment on a lost chain anew under the
current table. A table change alone moves nothing: stripes on chains that still
serve stay where they are.

**When a fragment chain is full**, the worker stops converting for the chains that
use it and reports the remaining chunks as `postponed`, in every pass until there is
room. The file client replicates new chunks of those chains instead, and tries a
stripe again after a minute. In a trial on six storage servers with 1 GiB for fragments
each, a file of 6 GiB filled them up without a failed write: 7,767 chunks became
stripes and 4,521 became copies. After the file was removed and the worker had run,
new chunks were striped again.

**When a replicated chain is full**, the worker cannot cancel a stripe that was left
unfinished, because that rewrites its key. The fragments of such stripes stay until
something on the chain is removed, which works on full disks too.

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
  fragment moves to a new stripe. Fragments that storage itself finds unreadable
  show in the listing and need no `verify`.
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

`crates/threefs-ec/tests/disk.rs` runs the same code on real chunk stores over TCP.
Ordinary writes are converted, replaced and removed. Then everything restarts with
two fragment disks wiped, and again with every slot of a third one altered on disk.
All values must read back exactly each time.

`crates/threefs-ec/tests/remote.rs` runs the worker against six storage servers
on loopback. It loses the head of the source chain and a fragment server, goes on
with the survivors, and completes the work once both are back at new addresses.

`crates/threefs-cli/tests/ec_worker.rs` runs the daemon with a manager and storage
servers in separate processes. One server is killed and never returns, a new one
takes over by the steps above, and then a second server is killed. Every value must
read back exactly after each loss.

The chunks are as large as storage allows. Four of them, 4.1 MB, took 12.6 MB on disk
as three copies and 6.4 MB as 2+1 stripes. The files of the replicated chain do not
shrink after a conversion. New chunks reuse the space.

Limits: tombstones of removed fragments take 4 KiB each until the storage servers forget
them, after an hour by default. Local chains keep them.
Any target can hold fragments, with at most 1/16 of waste above 64 KiB. If the worker
dies right after it moved a stripe, fragments on a chain that has left the table but
still serves are not removed.

## Experiment: stripe new data directly

DeepSeek 3FS replicates everything first and converts it to erasure coding once it
is cold. That is right for data that will be overwritten or deleted soon. A large
file written once pays for three copies and then for the stripe as well.
`EcStore::write_striped` skips the copies: it stores the fragments and then a small
descriptor on the replicated chain, with the same conditional commit.

**Result: it holds here, and stays.** For 960 KiB chunks a direct write sends half as
many bytes to disk as replication and about a third of what replicating and later
converting costs. Its median speed is higher than replication's in every case, though
the ranges overlap with 8+3 and eight writers. Large reads take about as long as
from replicas, even degraded. **Small reads of recently used chunks are slower:** a
replica answers them from its cache in one round trip, while a stripe takes two,
one for the descriptor and one for the fragment.

`cargo run --release --locked -p threefs-ec --example ec_write -- 5`, medians of five
rounds with ranges in parentheses. Each case stores 160 new chunks durably.

| Code | Writers | Method | MB/s | p50, ms | p99, ms | Disk bytes per user byte |
|---|---:|---|---:|---:|---:|---:|
| 4+2 | 1 | replicate | 129 (112–152) | 6.9 | 17.5 | 3.04 |
| 4+2 | 1 | convert | 83 (79–92) | 11.7 | 16.5 | 4.66 |
| 4+2 | 1 | direct | 176 (167–190) | 5.4 | 9.8 | 1.60 |
| 4+2 | 8 | replicate | 380 (357–456) | 19.8 | 32.2 | 3.04 |
| 4+2 | 8 | convert | 237 (216–251) | 31.5 | 54.7 | 5.25 |
| 4+2 | 8 | direct | 478 (452–564) | 15.0 | 23.2 | 1.59 |
| 8+3 | 1 | replicate | 131 (127–157) | 7.2 | 11.6 | 3.04 |
| 8+3 | 1 | convert | 82 (70–87) | 11.6 | 31.0 | 4.58 |
| 8+3 | 1 | direct | 203 (177–210) | 4.7 | 7.8 | 1.52 |
| 8+3 | 8 | replicate | 395 (376–416) | 18.9 | 31.8 | 3.04 |
| 8+3 | 8 | convert | 219 (205–240) | 34.5 | 52.5 | 5.14 |
| 8+3 | 8 | direct | 450 (384–502) | 16.6 | 27.4 | 1.50 |

Latency of reads from the 8+3 stripes, p50 / p99 in ms, with a warm page cache:

| Read | Readers | Replicated | Striped, healthy | 1 chain lost | 2 chains lost |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 0.03 / 0.61 | 0.13 / 0.33 | 0.14 / 0.45 | 0.15 / 0.59 |
| 4 KiB | 8 | 0.07 / 0.84 | 0.21 / 0.47 | 0.31 / 1.01 | 0.36 / 1.24 |
| 960 KiB | 1 | 0.90 / 1.66 | 0.90 / 1.47 | 1.11 / 1.78 | 1.10 / 1.93 |
| 960 KiB | 8 | 2.17 / 6.46 | 2.66 / 5.32 | 2.71 / 4.85 | 2.81 / 5.77 |

What limits these numbers:

* All chunk stores share one virtual disk and four vCPUs, and the network is
  loopback. Halving the bytes helps such a disk directly. On separate disks and
  hosts the byte counts carry over, but the speed ratios need a new measurement.
* `convert` runs in the writer's path to measure the total work. A background
  worker would hide its latency from the writer, not its cost.
* A lost chain fails at once here. [Across a network](#large-files-of-the-file-client)
  the first reads after a loss wait for a time limit.
* The 4 KiB reads repeat over 160 chunks, which favors the replicas' cache. On a miss
  a replica reads and checks the whole 960 KiB chunk, a fragment only 120 KiB, which
  shows in the higher p99 of the replicated chain.

Direct striping does not suit small or partial writes: a partial write of a stripe
first turns the chunk back into copies. A fault test interrupts a direct write at
every operation and finds the old value or the new one, whole.

### Large files of the file client

`FsClient` writes a chunk directly as a stripe if all of this holds:

* The write covers the whole chunk, and the chunk starts at 64 MiB or later in its
  file (`FsConfig::stripe_from`). Small files, and the start of large ones, are
  replicated until the worker finds them cold.
* The chunk is new or already a stripe. One that is held as copies stays that way.
* The chain has a mapping, and every one of its fragment chains serves.

If the fragments are not all durable within 3 s, the chunk is replicated instead, and
so are the next ones of that chain for 10 s, or for a minute if a chain was full. A write that returned is as durable as
the code allows: 4+2 survives the loss of two servers like three copies do, 2+1 only
the loss of one.

`stripe_load` in `threefs-cli` measures it on eight separate processes on one machine
with four vCPUs, one disk and loopback: a manager, a metadata server and six storage
servers. Chunks have 512 KiB. Eight files of 64 MiB are written at the same time, in
steps of 4 MiB, three times in turn. Medians, with ranges in parentheses:

| Per user byte | Three copies | 4+2 stripes |
|---|---:|---:|
| Written to disk | 3.12 (3.08–3.17) | 1.84 (1.75–1.89) |
| Kept on disk | 3.02 | 1.57 |
| Sent over the network | 3.01 | 1.51 |
| CPU seconds per GiB, all processes | 6.92 (6.46–10.40) | 7.44 (5.80–8.66) |
| Write speed, MiB/s | 495 (262–517) | 466 (355–622) |

**The gain is half the traffic and half the space, not speed on this machine.** Here
the CPU is the limit, and both ways need the same. Where disks or the network between
servers are the limit, half the bytes should matter, but that was not measured. A
single client sends 1.5 bytes per user byte itself in place of 1, so one client
behind a slow link of its own gets slower.

The price is paid by readers, and by whoever changes a finished file. One run,
p50 / p99 in ms:

| | Three copies | 4+2 stripes |
|---|---:|---:|
| Read all files once, MiB/s | 1,104 | 806 |
| The same after one server was lost | 2,289 | 1,531 |
| Read 4 KiB | 0.20 / 0.52 | 0.45 / 1.22 |
| Read 512 KiB | 0.81 / 1.81 | 1.10 / 3.76 |
| Read 512 KiB after one server was lost | 0.69 / 2.07 | 1.31 / 2.64 |
| First 4 KiB change in a chunk | 2.9 / 6.0 | 6.7 / 9.9 |
| Second change in the same chunk | 2.9 / 4.0 | 3.1 / 4.5 |

A lost server is noticed by the first read that waits 0.5 s for it. After that, reads
rebuild its fragments at once, and one read every 10 s looks whether it is back, for
at most 50 ms. Before this change the file client had no such limit. It kept waiting
for a lost fragment chain, also for chunks that the worker had converted.

Limits:

* A descriptor takes 4 KiB, or 8 KiB if it is a long one, in each replicated target.
* Fragments of deleted or replaced stripes go away when the worker runs, not before.
* Writes to an ordinary file through a mount are striped only if one system call
  covers a whole chunk, because each call has to be durable when it returns. Files in
  [directories of blobs](METADATA.md#directories-of-blobs) follow the same rules for
  size and place, and small writes to them are collected into whole chunks first.

[A test](../crates/threefs-cli/tests/stripes.rs) kills storage servers under four
writers, drops other writers in the middle, and runs an impatient worker on the same
chunks. All data stays correct, only fragments in use remain, and it still reads
after two more servers are gone. The simulation in `threefs-client/tests/network.rs`
loses and delays messages at every step.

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
