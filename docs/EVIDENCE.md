# Evidence, testing, and benchmarking contract

Progress in `3fsrs` is measured by reproducible tests, simulation traces, and
hardware measurements — never prose claims.

## 1. Upstream `vnext` test-suite mapping

Because `3fsrs` is a clean-room Rust-native implementation rather than a C++
wire-compatible drop-in, upstream C++ GoogleTest and Python integration suites
serve as our **behavioral specification inventory**. Each upstream test family
is tracked explicitly until equivalent Rust unit, simulation, or integration
tests exist and pass.

| Upstream `deepseek-ai/3FS` (`vnext`) test suite | Target `3fsrs` crate(s) | Planned phase | Current status |
| --- | --- | --- | --- |
| `tests/common/` (net, serde, utils, kv) | `threefs-core`, `threefs-proto`, `threefs-net` | Phase 1 | `pass` for the scoped suites below. KV and remaining C++ tests are `unimplemented` |
| `src/storage/chunk_engine` tests & stress examples | `threefs-chunk` | Phase 2 | `pass` for local coverage below, upstream long-running stress suite `not_run` |
| `tests/mgmtd/` (store, lease, routing cache, relay, chaos) | `threefs-mgmtd` | Phase 3 | `pass` for the shared authority, relay and [replicated managers](MANAGEMENT.md) on one machine. Configuration, client sessions, tags, disk checks and the administrator secret pass their TCP tests |
| `tests/storage/` (CRAQ update, sync, verify, cluster, QoS) | `threefs-storage` | Phase 4 | `pass` for local replication, vector reads, rotation, repair and caller admission, and for failover and online repair between servers and managers on loopback, in one process and in several. Device scheduling is `unimplemented` |
| `tests/meta/` & `tests/meta_cache_directory/` | `threefs-meta` | Phase 5 | `partial` ([design and results](METADATA.md)): names, attributes, sessions, garbage collection and a durable KV with a strict serializability checker under power loss. The KV can replicate its log with failover, tested under crashes and partitions, and backups answer reads under the same checker. The daemon runs replicas with the view kept by the managers. The daemon removes the data of deleted files from storage servers. It keeps the data of a deleted file while a client reports it as open. A file can move to another layout while it is read. Directories of blobs keep their files on storage alone. A meta cache directory is not needed, because every server has all metadata itself. Metadata can be larger than memory, tested with the same checker and measured with 10 million files. Missing: tests across machines |
| `tests/integration/` & `tests/client/` (FS client, layouts, queries) | `threefs-client`, `threefs-cli` | Phase 6 | `partial`: names, open files, sessions, lost replies and storage faults with the real metadata service on an in-memory store, and a cluster restart on local replicated chains. Files on three storage servers over loopback, each failing once as head, and the commands against a cluster of separate processes. Separate machines were not tested |
| `tests/erasure_coding/` (RS codec, convert, resync scheduling) | `threefs-ec` | Phase 7 | `pass` for the [codec](ERASURE_CODING.md), and for conversion and fragment repair on simulated chains and on local disks over TCP. The [daemon](../crates/threefs-cli/tests/ec_worker.rs) runs in a cluster of separate processes on loopback, through the final loss of a storage server |
| `tests/gc_worker/` (scanner, access stats, top-K, eviction rules) | `threefs-gc` | Phase 7 | `partial` ([design and tests](GARBAGE_COLLECTION.md)): eviction rules, read times from every storage replica, statistics and top-K, orphaned file chunks and BlobKV compaction, as a daemon tested on a small cluster of separate processes. [Timed](GARBAGE_COLLECTION.md#speed-of-a-pass) with up to 300,000 blobs and more data than memory, on one machine |
| `tests/kvcache/` & `tests/kvcache_lib_inmemory/` | `threefs-client` | Phase 8 | `pass` for blobs, listing and collection on an in-memory store, and a restart on local replicated chains. Blobs on three storage servers over loopback, each failing once as head. Writing new blobs as stripes and access times are `unimplemented` |
| `tests/blob_kv/`, `tests/blob_kv_e2e/`, `tests/blobdir/` | `threefs-client` | Phase 8 | `pass` for ordering, packing, faults and compaction on an in-memory store, and a restart on local replicated chains. A few commands against a cluster of separate processes. `blobdir` is a [directory of blobs](METADATA.md#directories-of-blobs), tested under lost requests and replies and with separate processes, not through a mount. Table catalog is `unimplemented` |
| `tests/fuse/` & `tests/fuse_ro/` (POSIX, USRBIO, ioctl, trash) | `threefs-client` (Linux) | Phase 8 | `partial`: ordinary programs, random I/O against a local file, two mounts, threads, permissions, flags, directory locks and holes on a real mount, and the `ioctl` commands without one. Skipped without `CAP_SYS_ADMIN`. Batches through a socket take the place of USRBIO: contents against a model, rights of descriptors, programs that misbehave. Trash: names, rights and expiry against the client, not on a mount. The C interface of USRBIO is `unimplemented` |
| `benchmarks/` (`fio_usrbio`, CRC32C, coroutines, cluster BW) | Workspace benches | Phase 9 | `unimplemented` |

Status vocabulary: `pass`, `fail`, `unimplemented`, `blocked`, `not_run`.
Never collapse `unimplemented` or `blocked` suites into passes or delete rows
from this table.

### Certificates

`cargo test --locked -p threefs-net` checks the [certificates and permission
table](SECURITY.md#tests) on loopback sockets. Tests of the managers, the
replicated metadata servers and a cluster of separate processes use them too.

### Whole clusters under faults

`crates/threefs-cli/tests/faults.rs` runs three managers, three metadata servers,
four storage servers with twelve disks and two mounts, each as a process of its
own. It kills, pauses and restarts them at random, disables targets and takes
disks away. Six workers create, write, sync, truncate, rename, replace and remove
files meanwhile and keep a record of what was confirmed. In the end a new mount
has to show exactly that, and every replica has to serve again. `cargo test` runs
20 seconds of it. `bench/faults.sh` runs many seeds for longer and repeats the
check with each storage server down.

A planted defect, a client that reports a failed chunk write as done, was found in
one of two runs of 30 seconds. So one short run proves little.

On 2027-01-01 at f8c54ce, `bench/faults.sh 300 40 150` passed all 40 seeds on one
machine with 4 CPUs: 1,825 faults, 3.3 million operations and 752,000 confirmed
syncs. The slowest operation took 51 s, with several servers down at once. Earlier
runs found a replica that never caught up with busy keys, a time limit in the
client that started again at every step, and a mount that ran out of stack in debug
builds. All three are fixed.

Not covered: a killed process does not lose what the kernel holds, so missing disk
syncs stay unnoticed here. Everything runs on one machine without network faults.

### Core primitives

`cargo test --locked -p threefs-core` checks CRC32C dispatch and the portable
implementation against standard vectors and an independent bitwise reference.
Tests cover offsets 0–7, arbitrary starting checksums, split updates, checksum
combination and the boundaries of the three parallel lanes. CI repeats the
library suite with `--no-default-features` to force the portable build.
See [checksum measurements](CRC_EXPERIMENT.md) for the hardware used.
These checks cover only part of the upstream common suite.

### Version 1 RPC

`cargo test --locked -p threefs-proto --all-targets` checks the golden frame,
truncation at every byte and single-bit corruption on both plain and compressed
examples, checksummed malformed frames, and the 8 MiB limit. The fixed-seed
test generates 4,096 round trips and exercises malformed compressed input after
recomputing the CRCs. The typed service tests check request and response
schemas, routing, correlation, dispatch and error propagation for one method
per family. They do not exercise the actual storage or metadata daemons.

### Transport and replay

Run `cargo test --locked -p threefs-net --all-targets`. The simulator suite
compares complete traces under seeds 0, 119 and 18446744073709551615. It
covers asymmetric partitions, overtaking, dropped replies after execution,
deadline ties, node incarnations and retries. The integration test in
`tests/echo.rs` drives identical typed requests over both transports, including
a compressed slice, errors and ID reuse. TCP tests exercise out-of-order
replies, cancellation and disconnects on loopback.

Run `cargo run --release --locked -p threefs-net --example rpc_bench -- 10000 4096 8`
to reproduce the Phase 1 smoke benchmark. The CSV reports closed-loop wall
latency in microseconds (nearest-rank percentiles), RPCs per second and
application payload in both directions, excluding headers. Every response is
checked. A single-threaded runtime drives one client connection and one server
with up to eight outstanding calls. There is no target offered arrival rate,
so this cannot establish queueing behavior under overload. No cross-system
performance comparison has been made.

### Local chunk storage

See the [repair scan experiment](REPAIR_EXPERIMENT.md) for the local control,
raw timings and the effect of page size and pending writes.

`cargo test -p threefs-chunk --locked --all-targets` checks the allocator,
log, repair pages, and concurrent readers, writers and compaction on real
files. The scanner test covers 65,536 pending entries in 1,024 byte-limited
pages. Recovery checks all byte prefixes of a six-record log, per-byte
corruption, conflicting geometry, missing header bytes and failed sync.
The crash harness exits a child process without running destructors in 59
operation and interruption combinations, including during relocation,
moves that make room, punching, truncation and log rewrites. It verifies data and slot ownership after reopening and writing
again. These are process-crash tests with a live kernel page cache. They do
not establish hardware power-loss guarantees.

The allocator is compared with a plain list of byte ranges over random classes,
frees, moves and recoveries. The power-loss model records writes, syncs and punched
holes of four size classes in a store that keeps running out of regions, and rebuilds
what a disk could hold at random instants. `tests/space.rs` fills stores: deletes of
every chunk succeed on a full one, and one full of small chunks takes large ones once
most are gone, byte for byte as many as it reported free.

A store of 512 MiB for chunks up to 1 MiB, filled until it refused a write, with images
as storage writes them. Before, every chunk took a slot of 1 MiB. The mix writes, replaces
and deletes values of 70 B, 4 KiB, 100 KiB and 512 KiB. After that, 610 of its values
remain, or 101 before the change:

| Values | Payload before | Disk before | Payload now | Disk now |
|---|---:|---:|---:|---:|
| 4,022 B, or 4 KiB with the header | 2.0 MiB | 2.0 MiB | 487.0 MiB | 496.0 MiB |
| 4 KiB, or 8 KiB with the header | 2.0 MiB | 4.0 MiB | 248.0 MiB | 496.0 MiB |
| Mix, until full | 65.2 MiB | 101.6 MiB | 453.8 MiB | 466.1 MiB |
| Mix, most deleted and compacted | 14.4 MiB | 65.6 MiB | 90.0 MiB | 100.5 MiB |

`cargo run --release --locked -p threefs-chunk --example chunk_bench -- 128 4096`
measures allocation with durable put, copy-on-write replacement, relocation
and warm buffered read. Each replacement forces one move back into the first
group. The workload verifies bytes and versions after each move and after
reopen. Timing includes sync calls on writes and CRC checks on reads.

`power_tests.rs` records every write and sync of a concurrent workload and
rebuilds disk states that a power cut could leave, with unsynced writes lost,
torn or complete. It is a model. It assumes that a 4 KiB log page persists as a
unit apart from a zeroed tail. Set `THREEFS_POWER_RUNS` for more seeds. A
zeroed tail on the log is treated as an unfinished append, so damage that
zeroes the last acknowledged records would also be trimmed.

The [engine comparison](ENGINE_COMPARISON.md) runs one durable workload on this
engine and on the pinned upstream engine in separate processes.

### Management

`cargo test --locked -p threefs-mgmtd --all-targets` tests single-winner
elections at expiration, durable epoch fencing across restart, ambiguous
sync failures, routing and mapping invariants, and shared cached replies
under concurrent calls. The simulated managers exchange RPCs through a
test adapter using leases on one authority. A delayed mutation crosses a
failover boundary and must be fenced. The seeded test compares snapshots
and packet traces across 384 steps for each seed (0, 1013 and u64::MAX).
The loopback relay tests exercise the real typed routing RPC. The
[replicated managers](MANAGEMENT.md#tests) have their own simulation, TCP and
process tests. No multi-machine election is
tested.

### Fixed-epoch storage

The [dirty read experiment](DIRTY_READ_EXPERIMENT.md) records paired wall
times and exact response sizes on two pinned Rust revisions. It checks both
the clean control and the path that must consult the tail.

Run `cargo test --locked -p threefs-storage --all-targets`. The history checker
uses seeds 0, 17, 1013 and u64::MAX. It explores serial orders consistent
with observed invocation and completion intervals for a single key. Each
seed includes durable interruption after staging at the head and middle,
interruption at tail publication, a lost acknowledgement for a deletion,
asymmetric partitions, and concurrent mutations and reads. Retries resolve
uncertain outcomes within the original operation interval. A negative
control checks that the model rejects a read that moves backwards.

The loopback tests exercise three replicas with independent stores and reopen
them across runtime restarts. They exercise partial writes, truncation,
extension, retry, deletion, missing and stale data, and physical bit flips.
A 259-key simulated repair starts from a stale copy, drops the reply at the
first page boundary and checks that the next pass installs only three images.
It verifies tombstone replay, refuses an extra key and rejects a stale epoch.
Crash tests also try to resync before resolving pending writes.
The queue tests measure waiting in dispatches under mixed load. No device
latency guarantee or exhaustive proof is implied.

`tests/server.rs` and `tests/failover.rs` run three storage servers over
loopback TCP with a simulated clock and an in-process management authority.
They cover the loss of each role during writes, isolation past the lease,
reordering with interrupted writes, restarts, wrong or outdated disks and a
blank disk that catches up under load. The randomized test draws crashes,
isolation, rotation and outdated client routes from a seed and checks each key
for linearizability. The interleaving still depends on the host. Set
`THREEFS_SEEDS=0..150` for more seeds than the default 20. Seven deliberate
defects were each caught by at least one of the two files: ignoring the lease,
skipping the wait for other members, a new tail that commits alone, serving
reads before inherited writes finish, extending a lease before closing old
versions, not forwarding to a returning replica, and committing a write that
the head does not hold. Separate machines and power loss were not tested.

With the feature `fault-injection`, which `--all-features` turns on, the same
randomized test also fills disks, makes them read-only, makes chunks unreadable
breaks connections between servers in one direction and lets disk operations hang.
Targets that had to leave return by themselves or on request while their server
runs. Seeds 0..100 passed with 129 such returns.
`tests/full.rs`, `tests/bad_disk.rs` and `tests/partition.rs` check each of
these alone. `tests/full.rs` also empties and refills a full chain six times and
checks how many large chunks fit each time. The faults are injected above the engine, by refusing its writes or
its reads. No test ran on a disk or file system that really returned `EIO` or
turned read-only. The engine's own tests fail reads of single chunks. Real wrong bytes in a data file are covered by
`tests/damage.rs`.

`tests/managed.rs` registers the servers with a real manager over TCP. It also
refuses a replaced and a rolled back disk, and disables and enables a target.
Another test crashes a server with a target in each of two chains, takes one disk
away and starts the server again. It offers an empty directory, the disk of
another target, a new disk and an old copy. Each is refused while the other chain
stays at its version. Then the right disk returns, and later a new one replaces it.
`tests/crowded.rs` removes 200 chunks at once, and writes to chains of three to
five servers that cross in opposite order. Without places for the shorter way,
chains of four servers blocked each other until the time limit.
`tests/client.rs` scripts the servers to check every attempt of the client.
`tests/layout.rs` mixes maximum chunk sizes within a chain and within a server.
`tests/hung.rs` starts servers whose peer port accepts connections but never
answers. The randomized test includes such servers. It also gives up writes that
were only ever refused, and checks that they left no trace. No test hangs a
request inside a server that had answered before.
Unit tests of the disk watch block a thread for real. `tests/comeback.rs` does
the same under a running server: the target leaves, its directory stays closed to
everybody until the thread ends, and what the thread still writes is gone after
the return. The file also covers requests for a target of each role and for the
last replica, disabled targets, exchanged and rolled back disks, returns after a
broken connection, and the limit for a target that keeps failing. Each of these
defects made at least one test fail: opening the disk before the managers know that
the target left, treating a bad disk like a broken connection, forgetting damage
that was found before, skipping the check of the connections, no limit, and accepting
a rolled back disk. Dropping the page cache is not tested. In
`crates/threefs-cli/tests/cluster.rs` targets are disabled and enabled, and the data
of one is overwritten, while three server processes keep running under load. A
server process that was killed starts again with an empty directory in the place of
one of its two disks, and gets the disk back later. Another one starts while one
of its disks hangs. That disk is a directory on a `threefs fuse` mount whose
process is stopped, so the server waits in the kernel. It serves with its other
disk, ends on request, starts again, and takes the target in once the mount goes
on. This needs Linux and the right to mount, and is skipped otherwise.
`tests/comeback.rs` lets the opening hang before the identity is read, before the
engine is opened and at its end, and a unit test exchanges the directory meanwhile.
`tests/managed.rs` restarts a crashed server without a disk while a lease lasts for
an hour, also while the managers have no leader, and sends late copies of its
messages. Without the report in the name of the earlier process the start fails
there. No test makes a
disk fail a sync underneath a running server. They fail the target by hand
instead. `cargo test --locked -p threefs-cli --test cluster` starts three
managers and three storage servers as processes. It kills each storage server
with SIGKILL, and the leading manager with the second one, while four clients
write and four check that no read is older than the last acknowledged write.
At the end, and again after a complete restart, each replica must return the
last acknowledged value of all 16 keys. This takes about 45 s, mostly for
leases to run out. Its first run found that a target which gave up under a
chain version it had not recorded was refused after a restart.

Run `cargo test --locked -p threefs-cli --test storage` for separate CLI
processes on a common cluster directory. The tests check stable acknowledgements,
binary reads, deletion, a missing middle, repair and rechecking, refusal of a
missing tail, lock contention, interrupted repair markers and directory links.
Startup tests reconstruct all four nonempty interrupted propagation prefixes
using real on-disk records. Opening the cluster completes all pending writes
before the first read and rejects a pending middle without a head intent.
The transport suite checks that the local socket pairs reject other clients.

### Vector reads

[`read_batch.rs`](../crates/threefs-storage/tests/read_batch.rs) uses
three disk-backed stores. Seeds 0, 17, 1013 and u64::MAX cut the request
or the reply at tail publication. Clean reads still work with no tail
link. A mixed call redirects only the dirty spans in one RPC. Seeds 40–42
cover admission before transport, 128 ranges with duplicates, a missing
or regressed tail after deletion and disjoint slices racing 16 overwrites.
The race must observe both old and new values without mixing versions.
Unit tests compare merging with a byte-level model, reject malformed
replies and detect a cold extent error outside the requested range.
The CLI tests check binary framing and reject invalid input before recovery.
See [the design](READ_DESIGN.md) and [local TCP measurements](READ_EXPERIMENT.md).

### Replica scrubbing

See the [scrub experiment](SCRUB_EXPERIMENT.md) for exact RPC and payload
counts, paired measurements and controls against the earlier Rust coordinator.

The scrub tests exercise malformed manifests, maximum-width keys, a warm
cache over a corrupted disk, and two different valid images with the same
length, version and CRC32C. Both verification and repair reject their distinct
SHA-256 digests. Run
`cargo run --release --locked -p threefs-storage --example scrub_bench`
for request and reply counts and payload bytes for a complete sweep. The
benchmark uses three disk-backed simulated nodes and checks every repaired
image, including the receipt table.

### Forwarding and complete overwrites

Run `cargo test --locked -p threefs-storage --lib --test overwrite` for
directed loss of the publish request or its reply, malformed acknowledgements,
deadline expiry during staging, replays and exact overwrite response sizes.
A matching install onto a pending key must fail. This protects the reverse
commit order if an earlier cancelled call reaches the head after the
repair preflight.

The [full forwarding test](../crates/threefs-storage/src/forward/simulation.rs)
runs the actual relay handler against three durable simulated nodes.
Under each of four seeds (0, 17, 1013 and u64::MAX), it cuts each of the
three forward sends and each of the three replies in turn. All 24 cases
check the disk state and read from every replica before healing the link.
They then retry twice, advance to a new write and scrub. The test drives
nested RPCs in one deterministic event loop. It covers one writer and
reads between attempts. The concurrent history checker above uses the
coordinator-driven path. Loopback TCP tests exercise the full local chain.

The value tests compare complete and compact overwrite results at every
receipt count from 1 through 256. They reject incomplete tables and
insufficient coverage. See the [write experiment](WRITE_EXPERIMENT.md)
for a balanced comparison of three revisions including a small-write
regression, raw timings and the scope of each traffic count.

### Local epoch transitions

Run `cargo test --locked -p threefs-storage -p threefs-cli --test rotation`
for local rotation, including duplicate sequence numbers across a return to
the same order, disk swaps, replay in a new order, changing the repair source
and reopening after a failed scrub. A full cycle returns to the same order
with a higher epoch. An older disk with that same role is still rejected.

Run `cargo test --locked -p threefs-storage --lib` for the session and route
tests. One pauses an admitted tail publication, cancels the waiting caller,
queues a retirement and delivers a late read. It checks that the detached
task finishes, the late read fails, and the same write survives a rotation
and retry. The route tests interrupt 16 initializations, 15 rotations and
15 replacements around file sync, rename and directory sync. The injected
errors exercise recovery from surviving files. Simultaneous host loss and
filesystem rollback remain outside this evidence.

Run `python3 scripts/check_rotation_restart.py` after a release CLI build.
On Linux with `be5f1230abc086d7393d8073e2db6f8aae6295bf`, all 20 child
rotations were killed. Three still had the prior epoch. The rest had a new
root decision, with zero, one, two or three changed member records in four,
four, four and five cases respectively. The harness reads the surviving
decision before replay, verifies the ensuing route and checks data on all
three nodes before retrying the rotation and write. All 60 reads, 20 rotation
retries, 20 write retries and 40 scrubs passed. Scheduling determines the
observed cuts. These are process deaths with the kernel still running.

### User admission

The `Dispatcher` tests include synchronous polls at cancellation boundaries
and handoff under saturation. Integration tests in
[`dispatch.rs`](../crates/threefs-storage/tests/dispatch.rs) use a real
three-store cluster for mixed updates, reads, retries, cancellation and
scrubbing. A dispatch grant bounds active callers. Detached work from a
cancelled RPC can still finish, so the test makes no physical latency claim.

Run `cargo test --locked -p threefs-storage --test fairness -- --nocapture`
to replay seed 73. [The test](../crates/threefs-storage/tests/fairness.rs)
keeps four checkpoint writes and two inference batches outstanding,
refilling each stream on completion. A write costs 64 KiB and a read
requests two 4 KiB ranges of the same key. One active grant, five waiting
slots and an 8 KiB quantum make completion order observable. A seventh
request fails before sending traffic.

| Caller IDs | Max writes ahead of a read | Max operations ahead | Writes complete at last read |
| --- | ---: | ---: | ---: |
| One shared FIFO | 4 | 5 | 32 |
| Separate IDs | 1 | 2 | 3 |

In both runs all 36 writes and 16 reads completed. Each read saw the
latest completed version. All replicas agreed after draining and scrubbing.
The smaller queue delay for reads shifts work to later writes. These are
counts for this trace. The simulator models packet jitter and runs disk
handlers synchronously, so the counts cannot predict device p99 latency.

### Local cluster process interruption

Run the optional [restart test](../scripts/check_chain_restart.py) on Linux
or macOS. It uses a fresh temporary directory. It sends SIGKILL only to the
writer it started and removes its own test data at exit.

```sh
cargo build --release --locked -p threefs-cli
python3 scripts/check_chain_restart.py
```

With an initialized three-replica cluster, write a different 512 KiB value
each round. Watch the head, middle or tail log in turn. Once the log grows,
kill the writer process hosting all replicas. Start a new process for each
operation. Verify all replicas and check the entire value from every node
before retrying the original sequence. Check that the version does not
advance on retry, then scrub again.

On Linux at `6f894ae96785b750bbfc9f1704d1e2415630bc2a`, the release binary
was interrupted eight times per trigger. All 24 restarts, 72 byte comparisons
and 24 same-ID retries passed. Log growth tells us an append was observed.
The writer can advance further before the signal arrives. The script reports
how many signals actually terminated the writer and rejects a run with no
kills for any one trigger. Use the deterministic cut tests above for exact
phase coverage. Neither test simulates power loss.

### Repeat after enabling peer forwarding

On Linux at `3cfcf49ff4b1ed96d3ccd240d90fd99a703ebe8f`, both release CLI
harnesses passed. All 24 writer processes died, eight at each log trigger.
All 72 reads and 24 retries passed. All 20 rotation processes died. Four
left the prior epoch. The remaining cuts showed zero, one, two and three
updated members in four, four, three and five cases respectively. All 60
reads, 20 rotation retries, 20 write retries and 40 rotation scrubs passed.
These runs cover process death with the kernel still running.

### Compatibility after changing checksums

The [compatibility test](../scripts/check_storage_compat.py) alternates
two release binaries on a fresh store. Each verifies and reads all
replicas after the other writes, before retrying across a role change.
The candidate also reads overlapping ranges, EOF, missing data and a
tombstone. The test covers existing persistent formats. Each process
opens its own three replicas, so it cannot establish compatibility between
peers running different protocol versions.

Run in Bash with the baseline commit available locally.

```bash
set -euo pipefail
mkdir -p artifacts
old=$(mktemp -d "$PWD/artifacts/compat.XXXXXXXX")
git archive 85833bbd1077d5606064e4773941b7daf2000fb2 | tar -xf - -C "$old"
(cd "$old" && cargo build --locked --release --target-dir target -p threefs-cli)
cargo build --locked --release --target-dir target -p threefs-cli
python3 scripts/check_storage_compat.py "$old/target/release/threefs"
```

The Linux candidate at `c506db82be71fbead296e76777c11149500e73a8`
passed five alternating writes from 60 to 1,032,192 bytes, five rotations,
30 full reads, five short reads, 26 framed ranges, six retries including
deletion and 11 scrubs. Both process interruption harnesses also passed
on that build. All 24 writers and 20 rotation processes died. The 132
full reads across restarts and all retries succeeded.

### Forgetting removals

`tests/forget.rs` covers the argument in `forget.rs`: interruptions at each member
with and without a failover, a member that returns with old values, and one that
is catching up. In the randomized test five clients replace and remove four keys
under guards, half of them large enough for patches, while servers crash, return and lose contact, and every removal is
forgotten at once. It checks that no value returns, that no version has two
states, and that versions never fall. An early build failed it at seed 97: a
read combined an absent key with a floor that had passed the key's next value.
After the fix 700 seeds passed. Each of these changes made tests fail: no floor,
forgetting while a member catches up, keeping what a returning member has, no
wait for running writes, no completion of pending ones, members that do not raise
the floor first, and showing it before the tail has it.

Creating and removing 1,000,000 chunks of 5 bytes on one target took 3910 MiB of
data, 104 MiB of log and 679 MiB of memory. Forgetting them took 9 s and left
0 MiB of each on disk. The process keeps freed memory. With forgetting during
1,000,000 such cycles, data stayed at 7 MiB, the log at 1 MiB and memory at
146 MiB, most of it read cache. This ran on a shared 4-core virtual machine with
release builds and forgetting after every 50 ms. `the_cost_of_removed_chunks`
repeats it. It shows space, not speed.

## 2. Verification layers

1. **Unit & property tests**: pure algorithmic invariants (CRC32C vectors,
   bitset allocator, Reed-Solomon GF(2^8) reconstruction, layout shuffling,
   malformed wire-frame decoding).
2. **Deterministic simulation tests (DST)**: multi-node `mgmtd` + `storage` +
   `meta` clusters running over `SimNetwork` with seeded fault injection
   (drops, reorders, partitions, node crashes, disk write failures). Every
   discovered bug must become a pinned regression seed.
3. **Linearizability & crash-recovery checks**:
   - CRAQ read/write/truncate histories validated against a sequential
     linearizability checker.
   - Chunk engine and metadata WAL crash-injection verifying zero corruption
     and zero resurrected/lost committed data across power-loss cut points.
4. **Multi-process integration tests**: real TCP (and later Linux RDMA/FUSE/
   USRBIO) clusters exercising end-to-end workloads.
5. **Differential safety tests**: any opt-in `unsafe` optimization (SIMD
   Reed-Solomon, SIMD CRC32C, `io_uring`, USRBIO shm, RDMA) must pass
   randomized differential tests against its safe portable implementation.

## 3. Benchmark reporting rules

No performance claim may be added to `README.md` or commit messages without an
attached report recording:

- Exact `3fsrs` commit SHA, Rust toolchain version, Cargo profile/feature flags.
- Exact upstream `deepseek-ai/3FS` commit SHA (from `upstream/3fs.lock.json`),
  compiler/CMake flags, and release profile.
- Machine spec: CPU model/cores, RAM, NVMe drives, NIC/RDMA fabric, Linux
  kernel version, and filesystem/mount flags.
- Workload parameters: file/chunk sizes, stripe width, chain replication factor
  or EC `(k, m)`, concurrency, duration, warmup, and checksum mode.
- Raw metrics: aggregate throughput (GiB/s), IOPS, and p50/p95/p99/max latency
  over repeated runs — plus verified data-integrity checks on readback.
- Explicit scope limits (e.g., loopback TCP vs NVMe+RDMA).
