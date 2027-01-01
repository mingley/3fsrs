# Architecture and upstream mapping

This document maps the pinned `deepseek-ai/3FS` (`vnext`) codebase onto the
`3fsrs` Rust workspace and defines the crate boundaries and data flows.

## 1. Upstream `vnext` to `3fsrs` crate mapping

| Upstream `deepseek-ai/3FS` (`vnext`) | `3fsrs` crate | Key responsibilities |
| --- | --- | --- |
| `src/common/utils`, `src/fbs/mgmtd/MgmtdTypes.h`, `src/fbs/storage/Common.h`, `src/fbs/core/user` | `threefs-core` | Strong IDs (`NodeId`, `TargetId`, `ChainId`, `ChainVersion`, `ChunkId`, `InodeId`, `RoutingInfoVersion`, `CrEcMappingId`), `StatusCode`/`ThreeFsError`, CRC32C checksum trait, ACL/user identity, config primitives |
| `src/common/serde`, `src/fbs/{mgmtd,meta,storage,ec_worker,gc_worker,monitor_collector}` | `threefs-proto` | Rust-native binary message framing, version negotiation, compression flags (including pre-serialized cached payload splicing), and async RPC service traits |
| `src/common/net`, `src/core/service` | `threefs-net` | `Transport` and `RegisteredBuf` traits, deterministic `SimNetwork` (packet loss, latency, reorder, partition, crash/restart), async TCP transport, and future Linux RDMA (`ibverbs`) backend |
| `src/storage/chunk_engine` | `threefs-chunk` | Pure-Rust allocator with many slot sizes in one file, crash-atomic WAL + metadata store, `Arc<Chunk>` MVCC read-handle isolation, compaction, dirty/uncommitted startup recovery |
| `src/mgmtd` | `threefs-mgmtd` | Primary lease election & fencing, node registration & heartbeats, monotonic `RoutingInfo` builder/cache, chain tables, target state transitions, `CrEcMappingInfo` registry |
| `src/storage/{service,update,sync,aio,store,worker}` | `threefs-storage` | CRAQ chain replication (`ReliableUpdate` / `ReliableForwarding`), chunk lock manager, request dedup, `ResyncWorker`, `VerifyWorker`, `HotChunkCache`, `UserQosFairQueue`, async disk I/O |
| `src/meta`, `src/fdb`, `src/kv`, `src/meta_cache_directory` | `threefs-meta` | `TransactionalKv` trait with a [partitioned in-process store](METADATA.md) (optional FDB adapter planned), stateless POSIX metadata operators, striping & progressive layouts, file sessions, lazy EOF, dir GC, meta cache directory |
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
- `threefs-storage` uses the client of `threefs-mgmtd`, never its server.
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

### 3.4 Batched I/O from other programs (Linux, in place of USRBIO)

```text
Application process                      3fsrs mount
  [Batch of reads or writes]  -- socket --> [Reads grouped by chain]
  [Memory file of the program] <- pread/pwrite -> [Data from or to storage]
  [Results of the batch]     <-- socket --  [Batch completion]
```

Rings in shared memory would need `unsafe` code, and a mapped buffer lets a
program crash the mount by shrinking it. With batches, two system calls per
batch cost little. See [the file client](FILE_CLIENT.md#batches-from-other-programs)
for the format and measurements.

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

## 5. RPC boundaries in the Rust implementation

The common failure case to design around is a write that completed at the
server just before the reply was lost. A timeout leaves the outcome unknown.
Transport correlation answers which call a reply belongs to. It cannot tell a
storage head whether to apply a retried mutation. That requires the stable
client, channel and sequence identifiers in §3.2 of the specification.

* **Wire format.** [The header table](../crates/threefs-proto/src/lib.rs)
  defines all 64 bytes in network order. The fixed header has its own CRC32C
  and includes the full payload CRC32C. A cached body can be reused with a new
  correlation ID without another pass over its bytes. Large snapshots can be
  compressed once with LZ4. The receiver caps both encoded and decoded bodies
  at 8 MiB per RPC. Larger objects will need segmentation. CRCs detect
  corruption. [Certificates](SECURITY.md) authenticate peers.
* **Checksums.** [Core](../crates/threefs-core/src/checksum.rs) uses
  CRC32C for frames and durable bytes. The default `accelerated-crc`
  feature checks for SSE4.2 on x86-64 or CRC instructions on AArch64 at
  runtime for inputs of at least 60 bytes. All other inputs use portable
  slicing by eight. A finalized checksum can seed either path, so a stream
  can switch paths between calls. The on-disk and wire formats are unchanged.
* **Lifetimes.** Portable buffer owners expose immutable subranges backed by
  shared bytes. The 4 KiB alignment applies at the start of the parent buffer.
  A subslice can have any offset. TCP writes header and payload with vectored
  I/O, and uncompressed decoding shares the receive allocation. Typed encoding
  still copies variable fields. Device registration remains a separate step.
* **Simulation.** Drive one event queue from a deterministic single-threaded
  workload. Queue a batch with `start_call` before stepping to see overtaking.
  Arrival time and then insertion order determine delivery. A stale process
  generation cannot execute work queued for an old incarnation. Seeded
  workload decisions and per-hop faults draw from separate streams. A bounded
  trace retains events in replay order. The handler runs synchronously at
  delivery. A test that consults wall time or races host threads breaks the
  replay contract.
* **TCP.** Each peer connection allocates fresh wire IDs and checks response
  metadata before returning the original caller ID. Cancellation removes a
  waiter without truncating an in-progress frame. The client uses a monotonic
  clock for admission, queueing and response time. The server can derive a
  relative budget from the sender's timestamp and deadline, but transit time
  and scheduling prevent a guarantee of remote cancellation. Per-connection
  limits and a shared server semaphore bound outstanding work. A peer can have
  several connections. Small overlapping calls share the first one, bulk calls
  spread by estimated bytes, and there is no ordering between calls. A mesh can
  reserve a connection for requests that hold their slots for long. A local
  chain has two connections from the coordinator to each member, a reserved one
  for forwarded writes to the head and one between neighbors. Each end can
  retain up to about 2.5 MiB of receive buffers per connection after bulk
  traffic. A connection can [demand a certificate and encrypt](SECURITY.md).
  Without one, use these endpoints on trusted networks only.

The five [typed queries](../crates/threefs-proto/src/services.rs) exercise
version checking and dispatch without depending on a storage backend.
The deterministic simulator and the TCP server share the envelope. A future
nested async server simulation will also need deterministic scheduling of
handler futures and explicit disk completion events.

## 6. Local engine and recovery model

**Slots.** The extent file is divided into regions of equal size. For the default
largest chunk of 1 MiB that is 16 MiB. A region belongs to one size class from its
first slot to its last, then any class can have it. Classes are multiples of
4 KiB up to 64 KiB, and 16 even steps for each doubling above that. They follow
from the largest chunk, so only that and the number of regions are stored. A log
record names region, class and slot. Recovery refuses two chunks in one slot and
two classes in one region, so no two chunks can share a byte. A bitmap for each
region in use records its slots, including retired ones that readers still pin.
A chunk goes to the fullest region of its class with a free slot, so others run
empty. File growth reserves logical space only. A full file system can still
surface when writing or syncing a new extent.

**Making room.** A write that finds neither a free slot of its class nor a free
region writes the deferred commits first. Then it takes a slot up to a quarter
larger, moves small chunks out of larger slots, or empties up to four of the regions that are cheapest to empty, into free
slots of any sufficient size. After that it takes any larger slot. If nothing
helped because chunks were in use, it tries again for a quarter of a second, then
reports that the disk is full. One thread moves chunks at a time, up to 64 chunks
or 4 MiB for two syncs. It never waits for the owner of a key, who may be waiting
for room, and moves into free regions only as described below. A region with a pending or prepared
chunk, or a replaced one that is still being read, stays as it is. Data sent
ahead of its decision makes no room. It is refused, and the ordinary write follows.

**Reserve.** The last free region is kept for `put_from_reserve` and
`stage_from_reserve`, which take images up to 16 KiB. A replica uses them for one
purpose: a tombstone that replaces an existing version of its key. Every tombstone
fits, and it soon frees the slot of that version. A tombstone for a key that never
existed gets no such help. Once another region is free, that one is the reserve.
Tombstones in slots of 16 KiB or more would keep those regions from large chunks
for good, so they move to slots of 4 KiB once there are any. If there are none and
only the reserve is free, one region full of them moves into it and takes its
place.

**Giving space back.** A free region returns its blocks to the file system by
punching a hole on Linux. Elsewhere only the end of the file is cut off. A region
becomes free only after the log record that dropped its last chunk is durable, so
no recovery can refer to it. If a log write fails, its slots stay in use and nothing
is punched until the directory is opened again. A busy engine keeps some free
regions as they are, to write them again soon. A storage server tidies a disk whose
log has not grown between two looks: it empties a region that is at most half full
and gives back free ones.

**Space.** A target reports bytes: what new chunks can still take, limited by the
file system below it, and the same plus what is occupied. A chunk with its header
occupies a multiple of 4 KiB, or up to 1/16 more than its size above 64 KiB. So
4 KiB of data take 8 KiB, and 70 bytes take 4 KiB. The space lost at the end of
regions counts as occupied, and the reserve is in neither number. `room` tells for
each class how much of the free space its chunks can really use: free regions,
holes that add up to a region, and one larger hole for each chunk. Small chunks in
larger slots can make it wrong by a region.

Writers of different keys run in parallel. Each sync of the extents or the log
covers every write that waits for it. A mutation owns its key throughout. It
holds a short index lock to publish each change, and readers release their
index guard before I/O.
An owned read handle carries its lease and the locked file descriptor.
A second engine cannot start reusing slots while a handle from an earlier
engine still exists. CRC32C covers exactly the logical bytes returned.
The tail of the file is cut only after the last lease leaves those regions.

The metadata log is replaced once most of it is obsolete. A background thread
writes the live entries to a second log in short index reads, then copies the
records that arrived meanwhile. It syncs that log, renames it over the first
and syncs the directory before any further append. The new header states how
much was durable by then, so recovery never mistakes a loss there for a torn
append. A failed rewrite leaves the old log in use and shows in `log_stats`.

1. Reserve a fresh slot and sync the data file. An interruption here can
   leave unreachable bytes, but the old committed mapping is intact.
2. Append and sync one metadata record binding the ID, version, position,
   length and checksum. Replay reconstructs both indexes and the allocator
   from that single decision. A failed log sync fences writes until reopen.
3. Publish under the index lock. Staged writes enter a separate ordered
   index. Only an explicit commit promotes a staged version. Discard leaves
   the previous committed value unchanged. Recovery reports unresolved
   writes by prefix. The storage service must supply the chain decision.

`commit_deferred` makes a staged version visible without waiting for the log.
Its record goes in front of the next batch, whichever key causes that batch, so
everything that builds on the commit follows it in the log. A crash before then
leaves the version pending over the intact previous one. The engine therefore
keeps the replaced extent until the record is durable. At most 64 commits wait.
One more is written at once with all others. `flush`, compaction and closing
write them too, as does a write that finds no free slot. The engine has
no timer. A storage server flushes a disk whose log has not grown between two
looks, which are at most half a second apart. A failed log write fences the
engine as always and leaves both extents in place.

Both indexes use the same raw byte order. The repair page merge seeks each
index once and bounds the combined row count and logical metadata bytes.
Pending rows shadow committed ones. Each call covers a consistent interval.
Later pages see new state, so a repair protocol must capture concurrent
mutations behind the cursor. This is the local scan mechanism from
[the research notes](RESEARCH.md), used by the fixed-epoch repair protocol below.

The log assumes an ordered durable prefix and a filesystem honoring sync and
exclusive advisory locks. An incomplete last append is trimmed. Corrupt
complete records fail closed. Losing an entire valid suffix is undetectable
without a second durable witness. The log currently grows with writes, and
reopen time grows with history. A local deletion forgets the key's version.
The replication layer retains tombstones and retry identities instead. Storage
servers replace old ones by a single version, see "Forgetting removals" below.

## 7. Management authority

A deployment runs three or five managers that agree through Raft. See
[replicated management](MANAGEMENT.md) for its rules, tests and limits. The
rest of this section describes the routing model that both forms share, and
the single process authority for local development. That form keeps its state
in one directory. Using a different directory on each host would permit two
primaries.

The authority alone reads a monotonic clock. A lease binds node ID, epoch and
an exclusive end time. Acquisition persists the next epoch before returning a
token. On restart the last epoch survives, but no token or clock reading does.
Every mutation rechecks fencing under the same lock used to publish state.
An I/O failure with an uncertain result stops further elections and writes
until recovery. A local commit syncs a checksummed snapshot, renames it over
the previous revision and syncs the directory. This favors a simple recovery
model at the cost of rewriting the graph on changes.

A heartbeat from an online node only updates its last-seen time. A change
to membership, public target state, replica order, a table or a mapping
publishes a new immutable routing version. A changed chain also gets a new
chain version. A returning node must report synchronization progress under
the correct chain ID and version. If all replicas go offline, one last
authority is retained. The state machine never promotes a waiting copy just
because the old head is unreachable.

A relay checks for a live primary on each query. One caller serializes and
compresses the versioned snapshot on a cache miss. Other callers share those
bytes but get distinct response headers. Reconfirming after a cold fill
prevents a long serialization from masking an expired lease. The simulation
models candidate partitions using a shared authority. The replicated form has
its own simulation.

## 8. Fixed-epoch replication

One trusted coordinator orders mutations for a chain of persistent replicas.
Each replica owns one engine. In a `LocalChain` session the coordinator sends
the new image to the head, and [the peers forward it](../crates/threefs-storage/src/forward.rs)
in routing order. Generic `Chain::new` keeps the coordinator responsible for
every stage, publish and commit RPC. A raw replica rejects `Forward`. Both
paths check chain ID, exact epoch and replica role before mutation. These
private RPCs assume trusted peers. Between networked servers, only a
[storage certificate](SECURITY.md) may send them if the cluster uses any.

### Commit and recovery

1. Serialize writers by chunk ID. Different keys never wait for each other.
   Read the head.
   If a prior intent survived, complete its propagation before evaluating
   another mutation. For writes starting at offset zero, the query includes
   the new length. If the head is clean and the write covers every prior
   byte, the head may return just the original header and retry table.
   The coordinator checks the recorded length against the actual write.
   A shorter write needs the old suffix. Recovery always uses full images.
   Reject a conflict or version overflow.
2. For local order A → B → C, A stages durably and forwards to B. B stages
   durably and sends `Publish` to C. Each relay shares the received payload
   and its wire CRC between staging and forwarding. C's atomic durable put
   is the visibility point. B checks C's acknowledgement, commits locally
   and replies to A. A does the same before replying to the coordinator.
   A write waits for three durable steps, because these two commits are
   deferred as in section 6. The staged images are durable already.
   Recovery repeats A's stage to check any existing intent for equality.
   An idle head sends the image ahead, as described below.
3. A clean read linearizes at the selected replica. That replica cannot be
   clean and behind a completed tail write because staging precedes tail
   publication. A dirty replica returns only its version floor (six bytes
   including the schema and tag, two for a new key). It reads neither local
   extent. The reader fetches the visible image from the tail, failing on
   unreachability or version regression. Scrubbing compares digests of the
   complete stored images. Keep stale or missing disks out of service.
4. A write, truncate, extend or remove stores the value and retry decision
   in the same image. A deletion is a tombstone. The high-water mark is per
   key, client and channel. Serialize requests within a channel. Reuse the same
   request ID and operation on retry. An identical latest retry returns the
   original version. Older requests and conflicting reuse fail. Skipping
   deduplication gives up this guarantee. There are 256 receipts per key,
   with no eviction, and 1,032,192 bytes available for logical data.

### Sending the image ahead

Passing the whole image from hop to hop costs three transfers and six syncs, one
after another. While fewer than four writes of a head are in progress, it does
this instead:

1. A stages the image and sends it to B at the same time. B passes it on to C
   at once. Both write and sync the data into a free slot, but no log record.
2. Once A has staged and B has answered, A sends B a short confirmation. B adds
   its log record and confirms to C, and C adds the record that publishes the
   write. Commits follow on the way back as before.

There are still six syncs, but the data syncs run in parallel, and so does A's
log sync. An image without a record is invisible to reads and recovery and
disappears in a crash. The records appear in the same order as without this,
so a write staged at one replica is staged at all replicas before it, and
recovery has no additional case. The confirmation names the attempt, not only
the version, since a head that failed to stage can later use the same version
for other bytes. A replica that does not hold the attempt changes nothing, and
the head sends the whole image as usual. The
[module documentation](../crates/threefs-storage/src/forward.rs) has the
complete argument.

With more writes in progress the syncs are shared and the processors are busy,
so the two additional messages would cost more than they save. A chain with a
replica that is catching up does not send ahead. A replica holds at most 256
such images. It drops them when a write would find the disk full.

### Small writes

A write of up to a quarter of a large value travels as its changed ranges. Each
replica adds them to its copy as a layer of its own, up to 8 of them, and writes
the chunk whole after that. A replica that does not hold the exact version a
patch changes refuses it and gets the complete image.
[Small writes](SMALL_WRITES.md) has the format, the checks and the measurements.

### Writes that share a thread

A sync puts its thread to sleep and wakes it again. With free syncs, that was
most of the cost of a 4 KiB write while every step at every replica had a thread of
its own. Now [the small writes to a replica](../crates/threefs-storage/src/lane.rs)
of up to 96 KiB, including headers, go through a queue:

- The first write starts a thread at once, so a single caller waits for nothing.
  Whatever arrives meanwhile forms the next round. The thread of a round writes
  all data, syncs it once, writes all log records with one more sync, publishes
  all and answers all. The round after it starts when the data is synced, so one
  round writes the log while another syncs data. Confirmations of data that was
  sent ahead need only the log and have a queue of their own.
- A round takes only [the usual case](../crates/threefs-storage/src/replica/together.rs),
  the next version of a key that is free, in a slot that is free. It tries the
  locks of a key but never waits for them, so a busy key holds up nobody and a key
  that occurs twice cannot block its own round. Everything else, and every write
  that fails by itself, goes back to its caller and runs on its own thread as
  before.
- So only a failed sync can end a round. It fails all writes of the round and
  fences the engine, as it did when they shared that sync from several threads.
  The [engine's batch](../crates/threefs-chunk/src/batch.rs) logs nothing before all
  data is durable, and a crash can keep any number of its records.
- A round counts as one disk operation for the time limit of the health check and
  uses one of the threads of its disk. It holds the admission of all its writes
  until it ends. Writes that wait behind a hung round get an error with it and are
  never carried out.
- A deferred commit changes only memory. It now runs without a thread unless it
  has to wait for the key or write the log.

[The comparison](ENGINE_COMPARISON.md#small-writes-that-share-a-thread) has the
measurements.

### Deferred commits after a crash

A crash can leave an acknowledged write pending at the head or the middle
while others hold it as committed. Nothing is lost, since every replica still
has the image. A returning server compares its pending writes with the head, and
the head finishes its own. If the middle still holds one when the next version
of the key arrives, it commits that first, because the head writes a version
only after it has committed the one before. `LocalChain` commits what the tail
has published before it checks the remaining intents. Three commits stay
durable at once or are written before anyone relies on them:

- The last serving replica stages too while a returning one catches up behind
  it. Its commit makes the write visible, so it is not deferred once that
  replica answers for keys with a write in progress. Before that it refuses such
  reads, and after a crash it waits for the head to finish what is pending.
- A replica that is catching up drops pending writes when it starts. A request
  for its index or its digests, which the copy always sends, therefore writes
  its deferred commits first. Otherwise a crash could undo one after the replica
  recorded that it is complete.
- Rotation of a `LocalChain` writes them before it records the new order. A
  tail must never hold an intent.

### Range reads

[`Chain::read_batch`](READ_DESIGN.md) accepts up to 128 ranges with
at most 1,032,192 requested bytes in total. Sort by key and offset. Merge
adjacent and overlapping spans, preserving holes. The selected replica
uses one immutable image per clean key and copies each merged span directly
into the grouped reply. A cache miss still requires verifying the full
stored image. Dirty keys share a second RPC to the tail. Check the version
floor for each, including tombstones, before slicing replies in caller order.
Any failed check fails the call. Each key has one visibility point. There
is no snapshot across keys.

### Guards, seals and listings

`Chain::update_if` applies a mutation only if the key is absent, or is at a
given version (for an absent key, the one that reads report). The check follows the receipt lookup
under the key's serialization, so retrying a write that took effect returns
its original version. The receipt covers the guard. A failed guard returns
`PreconditionFailed` and changes nothing. A version-guarded `Remove` writes a
tombstone even if the key is absent, which fences any late commit that names
the same version.

`Put` replaces the whole value. `Seal` replaces it by an opaque descriptor of
at most 4 KiB, marked by state 2 in the image header. Older images are
unchanged. Older binaries reject a sealed image as corrupt, so do not
downgrade once a key is sealed. Only `Put`, `Seal` and `Remove` apply to a
sealed key. Plain reads of it fail. `read_versioned` and
`read_batch_versioned` return the version with the data or descriptor.

`Chain::list` pages through committed keys in order while writes continue.
Pages are not snapshots. If the selected replica has a pending write for any
key in the page, the tail answers for the whole page. A key whose first write
has not committed there is left out. Tombstones are skipped unless requested.
A reverse listing starts at the last key, so a limit of one finds the last
live key of a prefix.
A page examines at most 256 keys and returns a cursor even if it skipped them
all. It stops early after about 1 MiB of rows or 8 MiB of disk reads. The
engine can only read whole extents, so describing a key whose header is not
cached costs a full image read.

### Damaged extents

A stored image is damaged if it fails its checksum or does not parse. The
engine reports an I/O error as it is, and the server above it treats a failed
read as damage, too (see "Failing disks"). A listing shows a damaged key as
`Damaged` with the version from the engine's metadata and goes on. Every other
operation that needs the image fails with `ChecksumMismatch`. Only verified
images enter the hot cache.

- **Clean head.** `Put`, `Seal` and `Remove` under a `Guard::Version` with
  exactly that version replace the image on all replicas. The new image has no
  older receipts. The guarded request itself cannot apply twice, since its
  first success would have moved the version past the guard. Other requests in
  flight lose their protection. A late retry of an unguarded or
  absent-guarded one can take effect again, and `PreconditionFailed` no longer
  proves that a request had no effect.
- **Head with an intent.** The intent replaces the damaged image, so only its
  own bytes have to be intact. Recovery and the next write finish it. After a
  crash an intent can also be one of the last acknowledged writes, whose commit
  was still deferred.
- **Damaged intent.** The engine still knows its version, length and CRC32C.
  The head asks the other members, including one that is catching up, for an
  image that matches, and finishes the write with it. It does not matter
  whether that image was published, because the head had decided on it. A
  replica whose staged bytes are damaged takes them from the forwarded image
  once its successor has acknowledged it. It logs the commit first and then the
  move to the new extent, so a crash in between leaves a damaged committed
  version, never a missing one. If nobody has the bytes, the key stays blocked
  and a networked head refuses all writes. Take that disk out of the chain and
  let it catch up from its peers.
- **Successor.** It checks the next version against its metadata alone, so any
  ordinary write replaces the damaged image and keeps the receipts. A replayed
  write that it already holds is compared by length and CRC32C if its bytes are
  gone. This finishes the write but does not repair that copy.
- **Catching up.** The manifest of a returning replica marks its damaged images,
  and it receives those again. If the serving side is damaged, it is repaired
  first, if need be from the returning replica. A key that is damaged on both
  sides fails the copy until it is replaced or removed.
- **Repair.** [A networked server](../crates/threefs-storage/src/repair.rs)
  restores a damaged committed version from any other member that has the same
  version intact. The engine compares length and CRC32C with what it once wrote,
  writes a new extent and moves the chunk there, so the version stays the same. A
  key with a write in progress is left to that write. A partial write to a key
  that is damaged at the head repairs it first.

### Admission and timeouts

Callers can share one [`Dispatcher`](../crates/threefs-storage/src/dispatch.rs)
per chain. It limits active calls globally and bounds the waiting queue
per user and overall before any key lock. Deficit round robin charges
estimated logical bytes with a 4 KiB minimum. Supply a trusted user ID
and an estimate for a full-value read. A vector read uses one grant and
charges each requested range separately with that minimum, even duplicates.
Cancelling a queued call removes it before any RPC. Cancellation also
returns a grant during handoff or execution. Direct `Chain` calls bypass
admission. Physical device queues remain outside the dispatcher's control.

Chain RPCs use a zero deadline, which selects a 30-second timeout per TCP
call on each connection. For an explicit deadline, each relay subtracts
the sender's trace timestamp, starts that interval on the next connection's
clock before staging and refuses to forward after expiry. The interval
cannot account for time already spent in transit. Cancellation or timeout
after dispatch leaves the write outcome unknown. A blocking disk task may
still finish after the caller stops waiting.

### Repair boundaries

Scrub and resync exclude live reads and writes through the coordinator.
The maintenance lock cannot revoke an RPC already sent. Drain detached
handlers and resolve pending writes before maintenance. Resync checks all
non-tail indexes for intents, including keys absent from the tail. An
`Install` also rejects a pending destination even if a late stage after
preflight wrote identical bytes. Otherwise repair could commit the head
before the middle.

Both operations scan at most 256 ordered IDs per page and bypass the hot
cache when reading data. Each member checks the CRC, parses the value and
hashes the complete image with SHA-256, including tombstones and retry
decisions. Verification compares ordered pages of keys, versions, digests
and continuation cursors. Resync
merges independent page streams, fetching and rechecking the full tail image
only to install a missing or older record. Equal key counts after checking
every tail key rule out extra records. Resync refuses to replace the tail,
roll back or overwrite a checksum error. A failed resync may have installed
a prefix. Keep the disk out of service until the retry succeeds.

### Local chain lifecycle

`LocalChain` owns three independent engines. Each [session](../crates/threefs-storage/src/session.rs)
uses nine private loopback TCP connections. Six connect the coordinator
directly to A, B and C, two each. One more carries writes to A, which hold
their slots until C has answered. The other two carry A → B and B → C
forwarding traffic. Each server accepts the matching client sockets only.
Its listener closes before dispatch, so there is no public mutation port.
The cluster lock excludes other CLI invocations and each engine also holds
its own store lock. Each store holds up to 4 GiB in chunks of up to 1 MiB.
Keep space for copy-on-write replacement.

Startup examines only pending entries after taking all three store locks.
First commit each intent that matches what the tail holds. Any other
intent may exist on the head alone or on both the head and middle.
The middle must agree with the head, and the tail may never have an intent.
Replay each valid head intent through the ordinary replication path before
returning a usable handle. A fresh interruption during replay leaves the
same recovery rule in force.

The epoch is fixed for each session. Each blocking task holds admission
through disk completion. Relays release local replica locks and admission
while waiting for a successor, then seek fresh admission to commit.
[Rotation](RECONFIGURATION.md) blocks late work and drains admitted tasks.
Private endpoints then recover and verify the old order before the
coordinator journals the new one. Section 9 covers independent hosts.

The CLI refuses ordinary access when a disk is missing. `LocalChain::resync`
can replace the head or middle of a clean chain offline. A synced marker
blocks future serving across interruption, including when a replacement is
only partly populated. Only successful repair plus verification of all three
stores clears the marker. Restore damaged files from trusted backups if
pending writes and disk loss coincide. Local membership records bind the
cluster, member number, disk generation and routing epoch. They catch swaps
and stale role records. Restoring the entire cluster to an older state or
rolling back data beneath unchanged membership records is outside the model.

The first open upgrades the lock marker from v1 to v2 on its original inode.
This blocks older clients after the change. On a fresh root the authority
records a random 128-bit cluster ID. The role files are 52 bytes each and
have independent CRC32C checks. A synced transitional root is the durable
decision, followed by member stamps and a stable root. Replay accepts only
the exact predecessor and successor of that decision. Interruption before
rename may leave unused temporary files.

## 9. Networked storage servers

A [`StorageServer`](../crates/threefs-storage/src/server.rs) is one process
per host with one engine per target. Clients use the typed `StorageService` on
one address. Other storage servers use the replication RPCs of section 8 and
`StoragePeerService` on a second address. Every request names the chain and
its version. The head runs the coordinator of section 8 for client writes.
Any serving replica answers reads and asks the tail about dirty keys.

**Client methods.** `replace_chunk` carries one change and its guard.
`read_versions` returns the version of each chunk with its data or descriptor.
`list_chunks` pages in either direction. A cursor is only a key, so a listing
can continue at another replica or chain version. `PreconditionFailed` and
`ChecksumMismatch` reach the client as they are.

**Hot reads.** A read of one value that is in the memory of a replica and has no
write in progress is answered without a request to that replica, by the same
rules. The reply refers to the cached bytes instead of copying them, unless it
takes less than a quarter of a large value, and carries the CRC32C that was
computed when the value was first read whole. So if those bytes go bad in memory,
the client notices. [Measurements](ENGINE_COMPARISON.md#through-storage-servers-and-the-client).

**Authority.** The [`Membership`](../crates/threefs-storage/src/membership.rs)
trait is all a server knows of the management service. It states the promises
that safety depends on. The important one is that a replica is removed from
service only after its last lease and a drift margin have passed.
[`ManagedMembership`](../crates/threefs-storage/src/managed.rs) implements it
over the [replicated managers](MANAGEMENT.md) and says how they keep each
promise. Tests with a simulated clock use the authority of section 7 instead.
`threefs storage run` starts a server with its background tasks.

**Layout.** The largest chunk and the capacity are chosen when a target is
formatted and stored in its identity, so targets of one server can differ. The
default of 1 MiB fits every chunk with its header. When a replica joins a chain
version it asks the serving members for their maximum. The head refuses a larger
image before anybody stages it. A returning target with a smaller maximum than all
serving members gives itself up, since it could never hold their chunks.

**Lease.** A server counts its lease on its own clock from before it sent the
heartbeat. It checks lease and version on admission, after each local step and
before each reply. When a heartbeat reports newer routing, the server closes
every replaced chain version before it extends the lease.

**One version at a time.** On a new version a server drains its admitted work,
records the version on the [target's identity](../crates/threefs-storage/src/target.rs)
and then waits until all other serving members have done the same. Reads and
writes of that chain pause for this exchange. If another member fails during
it, they pause until the authority removes that member too.

**Interrupted writes.** The [new head decides](../crates/threefs-storage/src/reconfigure.rs).
A replica drops a staged write that the head does not hold and keeps one that
it does. The head then sends its staged writes through the chain before it
accepts new ones. A new tail must not commit on its own. After a reordering,
its predecessors could lack that write and return the older value.

**Catching up.** A returning target receives each new write as a complete image
before the last serving replica commits it. In parallel, that replica compares
both indexes by key, version and SHA-256 and copies what is missing. The copy
waits until all writes from earlier versions are finished, because a lost tail
may have shown them to a reader. It takes one pass over the keys that existed
when it began, whatever clients write meanwhile, and a lost connection does not
start it again. Towards a target of a build before protocol number 3, it needs a
moment in which no key of a page changes.

**Lost disks.** The [health check](../crates/threefs-storage/src/health.rs) of
each target covers all its blocking work. A sync that fails, or an operation
that takes longer than 10 s, ends the service of that target only. Its callers
get an error at once and the managers hear that it is offline. A hung thread
may still finish later, but nothing it does is acknowledged. Until the limit
passes, a stuck disk blocks writes to its chain.

**Returning without a restart.** A target that left its chain can
[come back](../crates/threefs-storage/src/comeback.rs) while its server keeps
running. Once the routing shows that it is out and no thread uses its engine any
more, the server drops the engine and opens the directory again with the code that
a start uses. The target then records that it may have missed writes, offers
itself and catches up like any other. It cannot serve under the chain version
that it left, and no memory of the old engine survives. Before the files are read
they are synced and, on Linux, dropped from the page cache, because after a failed
sync that can hold pages that never reached the disk. The directory must hold the
same disk with at least the chain version that this process knows. After a lost
connection, unanswered peers or an operation that took too long but ended well,
the target returns by itself after three times the disk limit (30 s), twice as
long each further time, and five times in a row at most. It first checks that it
reaches the serving members and its own peer port. A failed sync, a rejected
write, damaged chunks or a lack of space wait for an operator. That is `SIGUSR1`
to `threefs storage run`, or `EnableTarget` after the server has noticed a
`DisableTarget`. A disabled target releases its directory until then.

**Starting without a disk.** A server starts with the targets that it can open, as
long as there is one. It leaves the others out of its registration, so the
managers list them as `Missing` and their chains go on without them. Right after a
crash the lease of the process before it still covers such a target. A server that
listens on the address of its node knows that this process has ended. It reports
the target offline in its name, so nobody waits, and the other targets serve at
once in an unchanged chain. [Otherwise](../crates/threefs-storage/src/managed.rs),
and for a target without a chain, it repeats the registration until the lease has
ended, and no target of this server serves before. Nothing is created in a directory
without a valid identity, as it may be the mount point of a disk that is not
there. Once an operator asks for the target, the server opens it and registers
again with this disk in addition. If the managers refuse the disk, the server takes it out of the
registration at once. The other targets keep their lease meanwhile. A directory
with the disk of another target or cluster, and a disk that the managers refuse at
the start, still stop the server, because then somebody mixed up disks. So does a
disk that another process uses.

**Starting with a slow disk.** A server waits for its disks as long as for any disk
operation, 10 s by default. Then it starts without those that are not open yet, even
if that is all of them. A disk that hangs and one with a long log look the same
from outside. So the opening goes on without a limit, and when it ends the target
registers and joins [without an operator](../crates/threefs-storage/src/comeback.rs).
It went through the same steps as at any start, only later. If it ends with an
error, the target waits for an operator. A short limit does no harm to a long log:
after ten seconds of silence the managers take the whole server offline anyway, so
its targets have to catch up in either case, and the last replica of a chain
serves again as soon as it is open. There is only one attempt at a time, and the
lock of the engine keeps other processes out. Because somebody may have used the
disk before the lock was taken, its identity is read again afterwards, and a
change ends the attempt. It is also read right before the engine opens, which
creates files, because another disk may be mounted in the place of the one that
hung. This leaves only an exchange while the engine itself opens its files, so an
operator should still [stop the server first](OPERATIONS.md#replace-a-disk). A shutdown hands over the other targets and waits for
five more seconds at most.

**Busy servers.** A server passes on only so many writes at a time
([places](../crates/threefs-storage/src/relays.rs)) and refuses more, without any
effect. The sender then waits, within the time of the request, until another of
its writes to that server has ended. It waits on its side because requests that
wait at the receiver would take the slots that the tail of another chain needs
there. Writes that go through further servers get only a part of the places.
Otherwise two chains of four servers in opposite order could stop each other.

**Failing disks.** Not every error costs the whole disk
([rules](../crates/threefs-storage/src/ledger.rs)). A chunk whose bytes cannot be
read is treated like one with a wrong checksum, namely as damaged at this
replica. Clients read it from another one, and within moments this server
restores it from there. It also reads all chunks once a day, or at `--scrub-mib`
MiB/s if that takes longer, to find damage while there are other copies. This
does not bypass the page cache. A disk with 16 different damaged
chunks within an hour leaves its chain. So does one that rejects a write, for
instance with `EIO` or because its file system became read-only. `ENOSPC` and
`EDQUOT` for chunk data only refuse the write. In the metadata log they fail the
disk, because then it is unknown what the log holds. The last serving replica
stays except after a failed sync or log write. After an operator
brought back a disk that left for its damage, a full scrub begins at once. What it
finds for the first time is repaired without counting, because it may be from
before. Damage to a chunk that was already restored counts at once.

**Full disks.** A write that a later replica has no space for would stay staged
at the head, with an unknown outcome for its client. So
[the head keeps count](../crates/threefs-storage/src/room.rs). It asks every
serving member once a second how many bytes it has left for chunks of each slot
size, also limited by the file system. It charges each write the slot that it
needs, and counts what it admits in between. Before it stages anything, it
refuses a write with `NoSpace` that would take the last 1/64 of any member's
capacity (at least four of its largest chunks, at most 1 GiB), or the last 64 MiB
plus the size of the metadata log on its file system. This reserve is for what the
count misses. The engine's own reserve for tombstones comes on top. An overwrite
that fits into a slot of the same size may use half of it. A removal is always
admitted, unless its tombstone needs a larger slot than the value, which takes
more than about 65 client channels for a value of 4 KiB. That needs real space. `NoSpace` always means that the write had
no effect. Clients pass it on at once, and the mount reports `ENOSPC`. If the
count was wrong and a member refuses a staged write, its client gets
`Unavailable` or a timeout. The head repeats that write every second and
completes it once there is space. Only its own key waits, also after a failover.
A replica that runs full while it catches up leaves the chain.

**Forgetting removals.** A removed chunk leaves a tombstone of 4 KiB with the
version and the receipts of its writers. Storage servers erase it after
`--forget-minutes` (default 60). [The argument](../crates/threefs-storage/src/forget.rs)
does not depend on that time. Each member records a floor for its whole target:
every key without an entry is absent at that version, and new values start above
it. So the versions of a key never repeat, and guards, cached blocks and stripe
names stay valid. The head raises the floor at all members, the tail last, before
any of them drops a tombstone that it covers. A member that was away may return
with the old value. Its predecessor then lacks the key, sees that its own floor
covers that version, and has it dropped. An offline member therefore stops
nothing, but nothing is forgotten while one catches up. Only receipts end with
the time: an unguarded request repeated after more than that can apply twice.
The age counts in memory and starts again with the server. The single-process
`LocalChain` still keeps all tombstones.

**Hung replication.** A server that renews its lease but answers no peer would
block its chains for good. Neighbours cannot tell which server is at fault, so
[each server tests itself](../crates/threefs-storage/src/reach.rs). It asks its
own peer port for the adopted version and one key of each target. A target that
fails this for 10 s in one chain version stops, reports itself offline under
that version, and stays out until its port answers again. The last serving member stays. If
several fail together, the managers accept one report per chain version, so one
remains.

**Broken connections between servers.** Two servers may reach the managers and
themselves but not each other, and neither can tell who is at fault. So each
member also asks the others in its chain. If one gives no answer for 15 s, half
as long again as the limit above, the member
[complains](../crates/threefs-mgmtd/src/complaints.rs) with every heartbeat. The
leader waits 5 s for the other members to complain too and picks the target
with the most broken connections. Among equals it takes one that still catches
up, then the one blamed more often, then the later one in the chain. The reply
to the next heartbeat asks its server to give that target up, which it does in
the same way as above: stop, then report under exactly this chain version. The
leader does not withhold the lease, because a lease covers all targets of a
node. A server that ignores the request keeps blocking its chain, but no
mistake here can break a lease or cost data. The target returns once it
reaches the others. If they still cannot reach it, it may block writes again for
the same 20 s before it leaves, a few times at most.

**Clients.** The [`StorageClient`](../crates/threefs-storage/src/client.rs)
sends mutations to the head and spreads reads over the serving replicas. After
a failure it gets new routing and repeats the request with the same tag, until
the caller's time is over. A mutation that ends in `TimedOut` may still take
effect. Repeating it with the same tag settles that. `NotAdmitted` means that
the server refused before it did anything, for lack of a lease, during recovery
or while shutting down. The client then repeats even a mutation without a
receipt. A refusal by another member never reaches the client under this code,
because the head may have staged the write by then. Each chunk keeps one
receipt for every client channel that ever changed it, at most 256, and
refuses further channels. So use few client processes per chunk for now.
