# Specification: clean-room Rust-native 3FS (`vnext`)

Status: implementation in progress. See [evidence](EVIDENCE.md) for current coverage.
Owner: Michael Ingley (`michael.ingley@gmail.com`).
Upstream reference: `deepseek-ai/3FS`, branch `vnext`, pinned in
`upstream/3fs.lock.json`.

## 1. Objective

Design and implement a clean-room, Rust-native distributed file system faithful
to the DeepSeek 3FS `vnext` architecture:

1. **Disaggregated NVMe + RDMA storage** with strong consistency via Chain
   Replication with Apportioned Queries (CRAQ).
2. **Stateless POSIX metadata** backed by a serializable/snapshot-isolated
   transactional key-value store.
3. **Pure-Rust chunk engine** with lock-free concurrent read/write/compaction
   isolation, atomic metadata commits, and end-to-end CRC32C checks.
4. **Erasure coding (`vnext`)** with background CR-to-EC conversion and fragment
   resync.
5. **AI workload interfaces**: native async filesystem client, chunk-direct
   KVCache SDK, BlobKV packed key/chunk client, background chain GC worker, and
   Linux FUSE + USRBIO shared-memory ring-buffer I/O.

Correctness and deterministic fault-injection verification come before
kernel-bypass optimization. Performance claims require reproducible release
benchmarks against the pinned C++ 3FS `vnext` build on matched Linux hardware.

## 2. Clean-room Rust-native contract

`3fsrs` replicates 3FS's **architecture, distributed protocols, failure
semantics, and workload APIs** rather than C++ wire compatibility:

- **Rust-native wire protocol (`threefs-proto`)**: explicit versioned binary
  framing, service/method IDs, optional payload compression (supporting cached
  pre-serialized snapshots like `RoutingInfo`), and explicit timeout/trace
  timestamps. Wire-level interop with C++ `hf3fs::serde` daemons is explicitly
  out of scope.
- **No C++ runtime wrapping**: `3fsrs` crates must not link against C++ 3FS,
  Folly, Boost, or upstream's `cxx` bindings. Upstream's existing Rust
  `chunk_engine` (which uses `cxx` + `sfzhou-rocksdb`) is treated as an
  architectural reference; `threefs-chunk` will be built cleanly in pure Rust so
  the entire workspace builds and runs portably on macOS and Linux.
- **Clean trait boundaries for external infrastructure**:
  - `Transport`: deterministic in-process simulator (`SimTransport`) + async TCP
    first; Linux RDMA (`ibverbs` / RoCEv2 / InfiniBand) as an opt-in backend.
  - `TransactionalKv`: in-memory MVCC and local durable Rust transactional KV
    first; FoundationDB client adapter as an opt-in backend for multi-node
    deployments.
  - `BlockIo`: portable standard file I/O first; Linux `io_uring` + `O_DIRECT`
    as an opt-in backend.

## 3. Core distributed invariants

Every milestone implementation must preserve and test the following invariants
from 3FS `vnext`.

### 3.1 Management daemon (`threefs-mgmtd`)

- **Single primary with lease fencing**: only one `mgmtd` node holds an active
  primary lease at any time; lease expiration or loss immediately fences state
  mutations and rejects stale primaries.
- **Monotonic routing snapshots**: every membership, target-state, chain,
  chain-table, or CR/EC mapping mutation strictly increments
  `RoutingInfoVersion`. Clients and servers reject stale versions.
- **Target and chain state machine**:
  - Public target states: `Serving`, `Syncing`, `Waiting`, `LastSrv`, `Offline`.
  - Local target states: `Online`, `Offline`, `UpToDate`.
  - Every target addition, removal, offline transition, or chain order rotation
    increments `ChainVersion`.
- **Immutable CR/EC mappings**: `CrEcMappingInfo` binds a CR chain table to an
  EC chain table with fixed `EncodingArgs` (`k` data fragments, `m` parity
  fragments, GF(2^8) word size, codec type).

### 3.2 Storage server and CRAQ (`threefs-storage`)

- **Chain-version fencing**: every write, update, and forwarded replication RPC
  carries `ChainVersion`; any target whose active routing version differs
  rejects the request so split-brain writes cannot commit.
- **Linearizable chain writes**:
  1. Clients send mutations (`Write`, `Remove`, `Truncate`, `Extend`,
     `ReadLock`) strictly to the chain **head**.
  2. Each target acquires per-chunk locks, writes the new chunk version as
     `Dirty` (`UpdateType` staged locally), and forwards to its successor.
  3. The **tail** persists the version as `Committed` and returns a `Commit`
     acknowledgment back up the chain so predecessors mark the chunk `Clean` /
     `Committed`.
- **Apportioned queries (reads)**:
  - Clients may read from **any** `Serving` target in the chain to spread read
    bandwidth across all replicas.
  - If the queried target holds a `Clean`/`Committed` chunk, it serves the data
    directly.
  - If the chunk has a `Dirty` (uncommitted) version, the target either queries
    the tail for the latest committed version or instructs/forwards so reads
    never expose uncommitted writes or regress past a committed write.
- **Idempotency and request deduplication**: head deduplicates retried client
  updates via `(ClientId, ChannelId, ChannelSeqNum)` unless explicitly bypassed
  by `FeatureFlags::SKIP_DEDUPLICATION`.
- **Failure recovery (`ResyncWorker` & `VerifyWorker`)**:
  - A returning or newly added target enters `Syncing`, streams paginated chunk
    metadata (`sync_start` / `sync_scan`) from its predecessor, pulls missing or
    newer chunks, persists them atomically, and transitions to `Serving` via
    `sync_done`.
  - Uncommitted WAL records at startup are explicitly recovered or discarded per
    prefix before serving traffic.
  - Background `VerifyWorker` validates replica consistency and CRC32C checksums
    across chains.
- **Fairness**: per-user QoS fair queuing (`UserQosFairQueue`) prevents a single
  checkpoint burst from starving concurrent inference/dataloader readers.

### 3.3 Pure-Rust chunk engine (`threefs-chunk`)

- **Storage hierarchy**: fixed size-class chunks (e.g., 64 KiB, 512 KiB, 4 MiB,
  up to 64 MiB), grouped into 256-slot extent groups tracked by 256-bit
  (`[u64; 4]`) bitsets, packed across pre-allocated extent files per disk.
- **Copy-on-write extent updates & MVCC read safety**:
  - Writing allocates a fresh extent slot before persisting metadata.
  - Metadata commit atomically records `chunk_id -> ChunkMeta`, updates
    `group_id -> GroupState`, and maps `chunk_pos -> chunk_id` while releasing
    the superseded extent.
  - Readers receive an `Arc<Chunk>` holding extent references. Even if a
    concurrent write, compaction migration, or delete commits, the old extent
    remains immutable and unreadable-by-new-allocations until the final
    `Arc<Chunk>` drops.
- **Integrity**: every chunk carries a verified CRC32C checksum; corruption is
  detected on read and surfaced as an explicit checksum error.

### 3.4 Stateless metadata service (`threefs-meta`)

- **Transactional KV backing**: all metadata operations execute inside ACID
  transactions with bounded conflict retries. No durable state lives only in a
  meta server's RAM.
- **POSIX semantics**: hierarchical directories, unique `InodeId` allocation,
  dentries, `stat`, `lookup`, `create`, `mkdir`, `open`, `close`, `unlink`,
  `rmdir`, atomic `rename` (preventing directory cycles), hardlinks, symlinks,
  POSIX permissions/ACLs, `iflags` (including immutable roots), and timestamps
  with bounded microsecond arithmetic.
- **Striping layouts**:
  - `ChainRange` (1-based `base_index` with deterministic PRNG shuffle) and
    `ChainList`.
  - Progressive stripe layouts (`ProgressiveStripeLayout`) so small files do not
    fan out across hundreds of chains while large checkpoints stripe wide.
- **File sessions & lazy EOF**:
  - Open-for-write files register `FileSession` records so concurrent writers
    and crash recovery can resolve true file length by querying tail chunks
    (`query_last_chunk`), supporting `LazyEof` without forcing synchronous
    metadata updates on every write.
- **Directory GC & Meta Cache Directory**:
  - Recursive directory removals enqueue durable GC tasks rather than blocking
    RPCs.
  - Optional `meta_cache_directory` sharded read-session / cache coordination
    for high-fanout read-mostly workloads.

### 3.5 Erasure coding and background workers (`threefs-ec`, `threefs-gc`)

- **Erasure coding (`threefs-ec`)**:
  - Pure-Rust Reed-Solomon (`k` data + `m` parity fragments over GF(2^8),
    Cauchy and Vandermonde matrices) with a scalar reference implementation and
    optional SIMD acceleration validated differentially against scalar.
  - `ec_worker` converts cold/eligible replicated chunks on CR chains to EC
    fragments on EC chains according to `CrEcMappingInfo`, schedules fragment
    resync when targets fail, and tracks scan progress idempotently.
- **GC worker (`threefs-gc`)**:
  - Per-chain 3-phase cycle: `LISTING` (enumerate blobs from head target) ->
    `MERGING` (merge primary/secondary access timestamps across serving targets)
    -> `EVICTING` (evict LRU/expired blobs per table rule).
  - Emits per-table stats: retained count/bytes, oldest/newest access time,
    reuse-age distribution (`access_time - create_time`), and top-K hotspot
    roots.

### 3.6 Clients and I/O interfaces (`threefs-client`)

- **Native async FS client**: direct in-process `open`/`read`/`write`/`close`/
  namespace API without requiring a FUSE mount or root privileges.
- **KVCache client SDK**: chunk-direct variable-length `(key, root, depth)`
  blob read/write API with registered I/O buffers, sub-slicing, and optional EC
  spread placement — bypassing POSIX metadata on the inference hot path.
- **BlobKV client**: packed value chunks with CRC32C footers on chunk chains +
  timestamp LWW `KeyRecord` entries and tombstones on key chains + background
  compaction/reclamation after a reader grace period.
- **FUSE + USRBIO (Linux)**:
  - Standard POSIX FUSE mount for compatibility workloads.
  - USRBIO shared-memory submission/completion rings (`IoArgs`, `IoSqe`,
    `IoCqe`) with pre-registered memory buffers (`iov`) to amortize syscalls
    and copy overhead for high-throughput training dataloaders and checkpoints.

## 4. Platform and portability matrix

| Profile | OS / Arch | Build | Tests | Simulation | High-perf data path |
| --- | --- | --- | --- | --- | --- |
| Primary dev / CI | macOS arm64 | Required | Required | Required | Portable I/O + TCP |
| Primary Linux CI | Linux x86_64 | Required | Required | Required | Portable I/O + TCP |
| Linux high-perf | Linux x86_64 / arm64 | Feature-gated | Feature-gated | Required | `io_uring`, `O_DIRECT`, FUSE, USRBIO shm, RDMA (`ibverbs`) |

## 5. Non-goals

- Wire-level compatibility with C++ `hf3fs::serde` RPC packets or joining an
  existing C++ 3FS cluster.
- Porting upstream CMake/Folly/ClickHouse/WebUI deployment scripts 1:1.
- Claiming production readiness or throughput speedups without reproducible
  evidence under `docs/EVIDENCE.md`.
