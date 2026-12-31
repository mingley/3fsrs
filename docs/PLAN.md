# Implementation plan

Execute milestones in order. Each phase must land with automated tests and
evidence meeting `docs/EVIDENCE.md` before starting the next phase.

## Phase 0 — repository, specification, and workspace bootstrap (complete)

Deliverables:
- Public repository `mingley/3fsrs` with local personal Git author config.
- Pinned stable Rust (`1.100.1`, edition 2024) and committed `Cargo.lock`.
- Pinned upstream `deepseek-ai/3FS` `vnext` commit (`upstream/3fs.lock.json`)
  and verified `scripts/fetch_reference.py`.
- Full specification, architecture map, milestone plan, evidence contract, and
  cloud handoff docs.
- Compiling zero-dependency workspace (`crates/threefs-*`) with honest
  `Unimplemented` stubs, `unsafe_code = "forbid"`, and Linux + macOS CI.

Acceptance:
- `cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`, and release build
  pass on Linux and macOS.
- `threefs status` prints subsystem status honestly; unimplemented daemon
  commands exit non-zero.

## Phase 1 — core types, Rust-native RPC protocol, and simulated + TCP transport (implemented)

Crates: `threefs-core`, `threefs-proto`, `threefs-net`.

Deliverables:
- Complete strong IDs, CRC32C implementation (pure Rust with verified test
  vectors), error/status mapping, and feature flags in `threefs-core`.
- Rust-native length-prefixed binary RPC envelope (`MessageHeader`,
  `MessagePacket`, request/response correlation, deadlines, optional payload
  compression, pre-serialized `RawPayload` splicing) and service traits for
  `mgmtd`, `storage`, `meta`, `ec_worker`, and `gc_worker` in `threefs-proto`.
- `Transport`, `Clock`, and `RegisteredBuf` traits in `threefs-net`, with:
  1. `SimNetwork`: single-threaded/deterministic multi-node simulator supporting
     configurable latency, jitter, packet drops, reordering, asymmetric
     partitions, and node crash/restart from a single PRNG seed.
  2. `TcpTransport`: real async TCP framing and multiplexed RPC connections.

Acceptance:
- Protocol roundtrip, truncation/malformed-frame fuzz/property tests (bounded
  errors, zero panics), and payload compression tests pass.
- `SimNetwork` replays identical event traces for identical seeds and cleanly
  isolates partitioned nodes.
- Echo/ping RPC benchmark and integration tests pass over both `SimNetwork` and
  loopback `TcpTransport`.

## Phase 2 — pure-Rust chunk engine (`threefs-chunk`, local implementation)

Deliverables:
- 256-slot extent-group allocator (`[u64; 4]` bitsets, `active_groups` /
  `allocated_groups` / `unallocated_groups`, size classes from 64 KiB to 64 MiB,
  configurable small-test geometry so tests stay fast without needing 5,632 FDs).
- Crash-atomic WAL + metadata store mapping `chunk_id -> ChunkMeta`,
  `group_id -> GroupState`, and `chunk_pos -> chunk_id`.
- Copy-on-write chunk updates and `Arc<Chunk>` read-handle lifetime tracking
  (including weak-handle identity checks for upper-layer caches).
- Startup recovery APIs: `handle_uncommitted_chunks`, `discard_uncommitted_chunks`,
  and dirty-chunk reconciliation.
- Background group compaction migrating live chunks and reclaiming empty groups.
- End-to-end CRC32C checksum write and read verification.

Acceptance:
- Concurrent reader/writer/compactor stress tests prove readers never observe
  torn writes or freed extents.
- Simulated crash-at-every-write-step tests prove atomic persistence and clean
  recovery of committed vs uncommitted chunks.
- Corrupted on-disk bytes always surface explicit checksum errors.
- Local microbenchmarks record allocation, write, read, and compaction latency.

## Phase 3 — management daemon (`threefs-mgmtd`)

The authority is [replicated with Raft](MANAGEMENT.md), which also lists what
upstream's service has beyond the deliverables here.

Deliverables:
- Persistent mgmtd store trait + durable local implementation.
- Primary lease election, lease renewal (`LeaseExtender`), and stale-primary
  fencing.
- Node registration, heartbeats, timeout detection (`HeartbeatChecker`), and
  target info loading/persistence.
- Monotonic `RoutingInfo` snapshot generation with cached pre-serialized
  compressed payload (`RoutingInfoSerdeCache` equivalent) and follower relay.
- Chain tables, chain state updates, preferred target ordering, rotation, and
  `CrEcMappingInfo` CRUD.

Acceptance:
- Deterministic multi-node `mgmtd` simulation tests pass under primary crash,
  network partition (verifying no dual-primary mutations), and rapid heartbeat
  flaps.
- `RoutingInfoVersion` and `ChainVersion` monotonicity invariants hold across
  randomized admin operations.

## Phase 4 — storage server and CRAQ replication (`threefs-storage`, in progress)

The [local chain](ARCHITECTURE.md#8-fixed-epoch-replication) forwards writes
through peers and commits in reverse order. It supports durable retries,
[role rotation](RECONFIGURATION.md) under one exclusive authority, paged
scrubbing and offline repair. [Vector reads](READ_DESIGN.md) merge ranges
within one call. An optional per-user dispatcher bounds caller admission.
[Networked servers](ARCHITECTURE.md#9-networked-storage-servers) fence with
leases, fail over and repair online, with [certificates](SECURITY.md) as an
option. Remaining work includes disk scheduling and measuring latency under contention. Test
merging across queued calls separately from explicit vector reads.

Deliverables:
- Per-chunk lock manager (shared read / exclusive write) and conditional
  batch updates with `READ_LOCK` guards.
- CRAQ write pipeline (`Head` -> `Middle` -> `Tail` dirty write + reverse commit
  propagation), strictly fenced by `ChainVersion`.
- Apportioned reads from any `Serving` target with dirty-chunk resolution
  against the tail so reads are strictly linearizable.
- Request deduplication keyed by `(ClientId, ChannelId, ChannelSeqNum)` with
  `SKIP_DEDUPLICATION` override.
- `ResyncWorker` (paginated `sync_start` / `sync_scan` / chunk pull / `sync_done`)
  and `VerifyWorker` (replica consistency & checksum scrubber).
- `HotChunkCache` (keyed by weak chunk handle identity) and `UserQosFairQueue`.

Acceptance:
- Deterministic Jepsen-style linearizability checker passes randomized
  concurrent read/write/truncate/remove workloads across 3-replica chains under
  head crash, middle crash, tail crash, asymmetric partitions, and target
  rejoins/resyncs.
- Deduplication prevents double-application of retried mutations.
- QoS fair queue tests verify bounded tail latency for small readers under
  heavy concurrent writers.

## Phase 5 — stateless metadata service (`threefs-meta`)

Deliverables:
- `TransactionalKv` trait with snapshot-isolated / serializable conflict
  detection, implemented first as an in-memory MVCC store (for simulation) and a
  local durable transactional store (for real multi-process dev clusters).
- POSIX namespace operations: `stat`, `lookup`, `create`, `mkdir`, `open`,
  `close`, `unlink`, `rmdir`, `rename` (with cycle detection), `symlink`,
  `hardlink`, `setattr`, `list`/`readdir` with pagination, ACL & `iflags`.
- Striping layouts (`ChainRange` deterministic shuffle, `ChainList`, and
  `ProgressiveStripeLayout`).
- `FileSession` tracking, `LazyEof` length resolution via `query_last_chunk`,
  and background directory GC queue.
- Optional `meta_cache_directory` sharded read-session coordinator.

Acceptance:
- POSIX semantic test suite passes (permissions, hardlink counts, open-unlinked
  files, atomic rename races, concurrent `mkdir`/`unlink`, incremental readdir,
  progressive stripe expansion, lazy EOF crash recovery).
- Multi-instance stateless `meta` simulation tests verify serializability under
  high transaction conflict rates.

## Phase 6 — native FS client and end-to-end cluster (`threefs-client`, `threefs-cli`)

Deliverables:
- `MgmtdClient` (auto-refreshing `RoutingInfo`, session renewal), `MetaClient`
  (stat cache, retry policy), `StorageClient` (chain routing, apportioned reads,
  batch traffic control), and unified `FsClient` (`open`/`read`/`write`/
  `truncate`/`close`/`stat`/`readdir`/`rename`/`unlink`).
- Functional `threefs` CLI: start single-node or multi-node local cluster
  (`mgmtd`, `storage`, `meta`), admin commands (upload chain table, inspect
  routing info, target status), and FS smoke commands (`ls`, `cp`, `cat`, `stat`).

Acceptance:
- End-to-end multi-process TCP cluster tests run concurrent random read/write,
  overwrite, read-after-write, hole zero-fill, truncate, and node-kill recovery
  workloads with verified SHA-256 file integrity.

## Phase 7 — erasure coding and background workers (`threefs-ec`, `threefs-gc`)

Deliverables:
- Pure-Rust Reed-Solomon (`k+m`, Cauchy and Vandermonde over GF(2^8)) encoder
  and fragment reconstructor (`threefs-ec`), plus optional SIMD path validated
  differentially against the scalar reference.
- `ec_worker`: scan CR chains mapped by `CrEcMappingInfo`, encode into EC
  fragments on EC chains, verify and reclaim CR copies, and coordinate EC
  fragment resync on target failure.
- `gc_worker`: 3-phase per-chain scanner (`LISTING` -> `MERGING` -> `EVICTING`)
  with per-table LRU/TTL rules, access-age/reuse-age quantiles, and top-K
  hotspot reporting.

Acceptance:
- EC property tests verify exact reconstruction for every missing-fragment
  combination up to `m` erasures across aligned and unaligned chunk sizes.
- Simulated `ec_worker` tests survive mid-conversion crashes and target losses
  without data loss or orphaned fragments.
- `gc_worker` tests verify multi-target access-timestamp merging (never evicting
  a blob recently read on a non-head replica) and accurate LRU/hotspot stats.

## Phase 8 — AI workload clients and Linux FUSE / USRBIO (`threefs-client`)

Deliverables:
- **KVCache client SDK**: table open, `(key, root, depth)` variable-length keys,
  registered buffer slicing, direct chunk/EC read & write, spread placement.
- **BlobKV client**: packed value chunks with CRC32C footers, LWW `KeyRecord`
  metadata + tombstones, multi-chunk large values, background compaction and
  grace-period reclamation.
- **Linux FUSE + USRBIO** (`#[cfg(target_os = "linux")]`): FUSE mount daemon
  plus USRBIO shared-memory submission/completion rings (`IoArgs`/`IoSqe`/
  `IoCqe`), registered `iov` tables, and doorbell polling.

Acceptance:
- KVCache and BlobKV end-to-end suites cover LWW overwrite, tombstone
  non-resurrection, inline vs chunked values, compaction, and EC degraded reads.
- Linux FUSE/USRBIO integration tests pass concurrent read/write, mmap/random
  I/O, and ring-buffer wrap/reuse stress tests.

## Phase 9 — kernel-bypass data path and comparative benchmarking

Deliverables:
- Opt-in Linux `io_uring` + `O_DIRECT` backend in `threefs-chunk` /
  `threefs-storage`.
- Opt-in FoundationDB `TransactionalKv` backend in `threefs-meta`.
- Opt-in Linux RDMA (`ibverbs`) transport backend in `threefs-net`.
- Reproducible benchmark harness comparing `3fsrs` against pinned upstream C++
  3FS `vnext` on identical Linux NVMe/RDMA hardware across four canonical 3FS
  workloads:
  1. Random dataloader reads
  2. Burst parallel checkpoint writes
  3. KVCache inference read/write throughput & p99 latency
  4. Metadata-heavy directory creation/listing/stat

Acceptance:
- Published benchmark reports follow `docs/EVIDENCE.md` verbatim (hardware,
  pinned commits, flags, raw latencies/bandwidths, checksum verification on,
  and explicit limitations).
