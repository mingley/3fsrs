# Architecture and upstream mapping

This document maps the pinned `deepseek-ai/3FS` (`vnext`) codebase onto the
`3fsrs` Rust workspace and defines the crate boundaries and data flows.

## 1. Upstream `vnext` to `3fsrs` crate mapping

| Upstream `deepseek-ai/3FS` (`vnext`) | `3fsrs` crate | Key responsibilities |
| --- | --- | --- |
| `src/common/utils`, `src/fbs/mgmtd/MgmtdTypes.h`, `src/fbs/storage/Common.h`, `src/fbs/core/user` | `threefs-core` | Strong IDs (`NodeId`, `TargetId`, `ChainId`, `ChainVersion`, `ChunkId`, `InodeId`, `RoutingInfoVersion`, `CrEcMappingId`), `StatusCode`/`ThreeFsError`, CRC32C checksum trait, ACL/user identity, config primitives |
| `src/common/serde`, `src/fbs/{mgmtd,meta,storage,ec_worker,gc_worker,monitor_collector}` | `threefs-proto` | Rust-native binary message framing, version negotiation, compression flags (including pre-serialized cached payload splicing), and async RPC service traits |
| `src/common/net`, `src/core/service` | `threefs-net` | `Transport` and `RegisteredBuf` traits, deterministic `SimNetwork` (packet loss, latency, reorder, partition, crash/restart), async TCP transport, and future Linux RDMA (`ibverbs`) backend |
| `src/storage/chunk_engine` | `threefs-chunk` | Pure-Rust 256-slot extent-group allocator, crash-atomic WAL + metadata store, `Arc<Chunk>` MVCC read-handle isolation, compaction, dirty/uncommitted startup recovery |
| `src/mgmtd` | `threefs-mgmtd` | Primary lease election & fencing, node registration & heartbeats, monotonic `RoutingInfo` builder/cache, chain tables, target state transitions, `CrEcMappingInfo` registry |
| `src/storage/{service,update,sync,aio,store,worker}` | `threefs-storage` | CRAQ chain replication (`ReliableUpdate` / `ReliableForwarding`), chunk lock manager, request dedup, `ResyncWorker`, `VerifyWorker`, `HotChunkCache`, `UserQosFairQueue`, async disk I/O |
| `src/meta`, `src/fdb`, `src/kv`, `src/meta_cache_directory` | `threefs-meta` | `TransactionalKv` trait (in-memory MVCC, local durable store, optional FDB adapter), stateless POSIX metadata operators, striping & progressive layouts, file sessions, lazy EOF, dir GC, meta cache directory |
| `src/erasure_coding`, `src/ec_worker` | `threefs-ec` | Pure-Rust Reed-Solomon (`k+m`, Cauchy & Vandermonde GF(2^8)) codec + SIMD opt-in, background CR-to-EC converter, fragment resync coordinator |
| `src/gc_worker` | `threefs-gc` | Per-chain 3-phase GC (`LISTING` -> `MERGING` -> `EVICTING`), per-table LRU/TTL rules, access/reuse-age quantiles, top-K hotspot tracking |
| `src/client/{fs,kvcache,blob_kv,meta,mgmtd,storage}`, `src/fuse`, `src/lib` | `threefs-client` | Unified async clients: native FS, KVCache chunk-direct SDK, BlobKV packed store + maintenance, USRBIO shared-memory ring buffer, FUSE adapter boundary |
| `src/tools/admin.cc`, daemon `main.cpp` entrypoints | `threefs-cli` | Single `threefs` binary for local dev, admin inspection, and daemon launchers (`mgmtd`, `storage`, `meta`, `ec-worker`, `gc-worker`, `fuse`) |

## 2. Dependency DAG (strictly acyclic)

```text
                       threefs-core
                       /     |     \
            threefs-proto  threefs-chunk  threefs-ec (codec)
                 |               \           /
            threefs-net           \         /
           /   |   |   \           \       /
          /    |   |    \           \     /
  threefs-mgmtd | threefs-meta  threefs-storage
          \    |    /       \      /    |
           \   |   /         \    /     |
            \  |  /      threefs-ec (worker) / threefs-gc
             \ | /               |
          threefs-client --------+
                |
           threefs-cli
```

Rules:
- `threefs-core` has zero internal crate dependencies.
- `threefs-chunk` depends only on `threefs-core` so it can be benchmarked,
  fuzzed, and crash-tested in complete isolation.
- `threefs-proto` defines pure data types and service traits without binding to
  a concrete network runtime.
- `threefs-storage`, `threefs-meta`, and `threefs-mgmtd` communicate exclusively
  through `threefs-proto` + `threefs-net` traits so the exact same server code
  runs under both deterministic simulation (`SimNetwork`) and real TCP/RDMA.

## 3. Core runtime data flows

### 3.1 Control plane (`mgmtd` -> cluster)

```text
  [mgmtd primary (lease held)]
       ^         |
       |         | RoutingInfo (monotonic RoutingInfoVersion, cached compressed payload)
   Heartbeats    v
  [storage nodes] [meta nodes] [ec/gc workers] [clients]
```

### 3.2 POSIX file write & read (CRAQ)

```text
Write path:
  Client --(open O_CREAT|O_WRONLY)--> Meta (alloc InodeId + Layout + FileSession in TxnKV)
  Client --(Write chunk v+1)--------> Storage Head [Dirty]
                                          | forward(chain_ver)
                                          v
                                      Storage Middle [Dirty]
                                          | forward(chain_ver)
                                          v
                                      Storage Tail [Committed]
                                          | commit ack back to Head
  Client --(close / publish len)----> Meta (update length, close FileSession)

Read path (apportioned query):
  Client --(BatchRead)--------------> Any Serving Target in chain
                                        |-- if Clean/Committed: return chunk directly
                                        |-- if Dirty: resolve committed version via Tail
```

### 3.3 KVCache direct chunk path + `ec_worker` + `gc_worker` (`vnext`)

```text
Inference engine
  |  (key, root, depth) + RegisteredBuf slice
  v
KVCache Client ---(chunk write/read, bypasses POSIX Meta)---> Storage CRAQ / EC Chains
                                                                 ^               ^
                                                                 |               |
                                                         ec_worker            gc_worker
                                                    (CR -> EC encode &    (LIST -> MERGE ->
                                                     fragment resync)      EVICT LRU/TTL)
```

### 3.4 USRBIO ring-buffer I/O (Linux high-throughput client)

```text
Application process                      3fsrs FUSE/USRBIO daemon
  [Registered shm IOV]  <-- zero-copy --> [Direct StorageClient RDMA/TCP buf]
  [Submission Ring (IoSqe -> IoArgs)] --> [IoRing poller / doorbell]
  [Completion Ring (IoCqe)]           <-- [Batch storage completion]
```

## 4. Key Rust engineering decisions

1. **Deterministic simulation as a first-class runtime**:
   Every server accepts injected `Clock`, `Rng`, `Transport`, and `BlockIo`/
   `TransactionalKv` abstractions. Multi-node CRAQ chains, `mgmtd` failovers,
   network partitions, and crash-restarts execute deterministically in-process
   on both macOS and Linux before real sockets or RDMA are involved.
2. **Ownership-enforced chunk lifetimes**:
   `threefs-chunk` models on-disk chunk handles as `Arc<Chunk>` holding extent
   leases. Rust's ownership and `Drop` semantics guarantee that compacted or
   deleted extents cannot be overwritten while any async read or RDMA transfer
   holds a handle.
3. **Zero-copy buffer registration boundary**:
   `threefs-net` introduces a `RegisteredBuf` / `BufSlice` abstraction from
   Phase 1. Under simulation and TCP it wraps owned aligned byte buffers; under
   Linux RDMA (`ibverbs`) it maps cleanly to memory-region (`ibv_mr`) handles
   without rewriting storage or client logic.
4. **Explicit feature isolation for Linux kernel bypass**:
   `io_uring`, `O_DIRECT`, FUSE (`/dev/fuse`), USRBIO shared memory, and
   `ibverbs` RDMA live behind opt-in Cargo features and `#[cfg(target_os = "linux")]`
   modules so macOS development and portable CI never break.
