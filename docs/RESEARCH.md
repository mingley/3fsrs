# What to optimize in the Rust 3FS data path

The local experiments trace costs back to protocol choices. The
[repair scan](REPAIR_EXPERIMENT.md) bounds merged metadata pages.
[Dirty reads](DIRTY_READ_EXPERIMENT.md) avoid sending data that cannot
answer a query. [Scrubbing](SCRUB_EXPERIMENT.md) verifies physical bytes
locally and compares digests across replicas. The [write experiment](WRITE_EXPERIMENT.md)
measures peer forwarding separately from omitting overwritten data.
The [range read study](READ_EXPERIMENT.md) separates requesting fewer
bytes from issuing fewer RPCs. The [checksum study](CRC_EXPERIMENT.md)
tests the same read workload after changing the CRC32C implementation.

The [upstream engine][engine] already uses Rust, copy-on-write extents and
reference-counted read handles. The next hot-read experiment is to record
access statistics without allocating a new chunk handle.

The code references below use [`vnext` at 690c46a][source]. The [3FS paper][paper]
describes a deployment. Source-level observations, proposed Rust behavior and
the offline trace experiment below have different scopes. See [PLAN](PLAN.md)
for implementation order and [EVIDENCE](EVIDENCE.md) for tested capabilities.

## 1. Get the linearization point right

In a fixed, fenced chain `A → B → C`, the head serializes updates per chunk.
The tail's durable commit makes the new version visible. Suppose C commits
version 8, a reader sees 8 there, then the acknowledgement to B is lost. A
later read at B must never return 7, even if the writer has timed out. A local
copy of 7 can be perfectly checksummed and still violate linearizability.

* **Reads.** The paper (§3.5) describes a single pending version and a client
  retry on conflicts, a variation on Terrace and Freedman's CRAQ (USENIX ATC
  2009, [45] in the paper). In the Rust storage service, pin the immutable
  local version for a clean read. For a pending update, consult the current
  tail for the committed version, including absence after a deletion. Return
  only matching pinned bytes or fetch the tail's data. If the epoch changes
  or the tail cannot be reached, refresh or fail by the deadline. Test both
  losing the reply after commit and a tail crash before commit.
* **Mutations.** [StorageOperator][op] checks the head, takes chunk locks,
  rechecks routing, validates guards, then persists, forwards and commits
  (lines 364–385, 1394–1422, 1637–1654, 1866–1988). It permits an older
  client route at the same head under conditions. Our [spec §3.2](SPEC.md)
  deliberately requires an exact version match. Check again under the lock
  and fence the commit against a concurrent epoch transition. Equal local
  version numbers cannot fence a partitioned old chain on their own.
  Require a valid serving lease and fence the old membership before activating
  the next. If the outcome of a pending write cannot be established, block
  promotion until recovery can determine it.
* **Retries.** [ReliableUpdate][dedup] tracks sequence numbers per client,
  chain and channel and checks the target generation. Keep transport request
  IDs separate from durable mutation identities. With one outstanding update
  per channel, replicate a high-water mark, operation identity and result with
  the mutation. Replay the result for an identical retry, reject conflicting
  reuse and older sequences. A transport timeout leaves the outcome unknown.
  Test lost replies across election, deletion and delayed retries.

See [changing a chain](RECONFIGURATION.md) for two failure histories, a
comparison with upstream management, Grove and Bodega, and the scope of
the local authority. The local protocol drains existing disk tasks and
journals one decision before admitting a new order. A distributed protocol
also needs to fence an isolated reader.

## 2. Spend work in proportion to useful bytes

### Phases 1 and 3 · Control traffic

[RoutingInfoSerdeCache][route] already shares serialization and Zstd compression
among requests for the same immutable snapshot. Preserve this property. Key
cached bytes by snapshot identity and negotiated representation, rebuild the
correlation header per call, and invalidate only by publishing a new snapshot.
Compare cold construction, concurrent cache misses and warm reuse. Count full
payload walks, bytes copied, peak live bytes and cycles per successful RPC
for compressible and incompressible data.

The 3FS paper (§7) describes one receiver grant per batched read RPC,
which penalizes a stream of individually submitted reads. The [client
queue][queue] combines compatible reads within both byte and operation
limits. [eRPC][erpc] separates session slots from transmission credits.
Apply the same distinction to request count and in-flight bytes in Rust.
At steady state Little's law
gives mean concurrent requests `L = λ × W` for completion rate λ and mean
residence time W. A count limit alone admits very different memory demands
for a 64-byte ping and a multi-MiB read. Bound both wire and decoded bytes,
including responses awaiting a slow reader. Reserve independent capacity for
control traffic and acknowledgements. Compare separate control connections
against one multiplexed stream under mixed loads. A small response can still
queue behind a large frame already in TCP.

### Phase 4 · Which bytes are necessary for a write?

For a value of length `n` overwritten from offset zero with `m` bytes,
the preserved suffix has length `max(n − m, 0)`. When `m ≥ n`, the old
data does not affect the result. The old version and every channel's latest
receipt still do. Preserve the original length in the header so the receiver
can reject a short write presented with an incomplete old value. A pending
update must finish first, even if it would be entirely overwritten. A reader
may already have observed it at the tail.

[Measurements](WRITE_EXPERIMENT.md) separate bytes per coordinator from
bytes per cluster. Relaying moves two image sends onto predecessor links.
Skipping the old value removes one transfer from the whole chain. Neither
eliminates the local disk work. The next useful control is a one-byte
overwrite of a large value. Contrast sending a suffix, a delta with an
expected predecessor version, and a complete replacement. Before accepting
a delta design, inject loss after publication and corrupt one replica's
base image. All peers must agree on the exact resulting bytes and receipts.

### Phases 2 and 4 · Recovery under writes

The [resync scanner][scan] visits the namespace's pending map on each page.
Its row limit applies to committed entries. Pending writes, including deletes,
can expand the page. For a static sweep of P pages and W pending keys, that
is P × W pending entries inspected before accounting for committed reads.
The [repair worker][repair] treats a page as a complete half-open interval.
A sparse destination can require several source pages for one such interval.

Try two ordered indexes with the same logical key order. Capture their
views together under the publication lock. Merge from the inclusive cursor,
giving pending entries precedence. Bound **merged rows and encoded bytes**.
The first unconsumed key is the exclusive end and the next inclusive cursor.
Represent start and end separately from real keys. Return an explicit error
if one entry cannot fit. Release the views before any network wait. For a
static sweep, an ordered pending index with logarithmic seek and amortized
constant iteration gives `O(P log(W+1) + W)` pending work, plus lookahead.
The price is ordered insert/remove work on the foreground path.

[Upstream tests][repairtests] include a destination already committed while
the source is pending, sparse pages, aborted deletes and stale completion.
Also move a write from pending to committed precisely at view capture.
Require complete interval coverage, no rollback, no stale promotion, and
live replication of later changes to already covered intervals. Sweep W
from zero to 65,536 at fixed committed size. Compare lock duration, bytes per
page, time to rejoin and foreground write p99 against a scan-and-sort baseline.

### Phases 2, 4 and 7 · Hot reads

In [`batch_get`][stats], an access counter change can clone a chunk and
publish a fresh `Arc`. [The upstream content cache][cache] validates identity
and updates recency under a shard lock. The [engine docs][engine] explicitly
mention misses after access-stat changes. Test separating immutable extent
identity from per-generation access counters. Coalesce maxima and count deltas
per shard. Attach updates to the exact generation so a delayed flush cannot
update a deleted and recreated object. Before eviction, reconcile outstanding
updates across serving replicas and recheck the generation and timestamps.
Fail closed if a required replica's observations are missing. Measure verified
cache hits, stale misses, allocations and metadata writes per read, including
one hot key, long scans and concurrent compaction.

## 3. A trace experiment for Phase 8

[Mooncake (FAST '25)][moon] §§3.2.1 and 4.2 explain prefix hashes and hot
prefix replication. A useful KV cache metric is how many **consecutive
leading blocks** are available when a request arrives. A later hit after a
missing ancestor can be useless to a prefix-only consumer.

In a single LRU, touch a batch from deepest block back to its root. Every
ancestor is then at least as recent as its descendants because every future
touch of a descendant also touches its ancestors. Thus at batch boundaries
the resident set is prefix-closed, assuming unique parentage, no independent
deletes and complete input prefixes. The model checks parentage explicitly.

The experiment replays the three [released traces][traces] in file order
from empty, using each 512-token hash ID as one equal-size block. Each request probes
the initial cache and then touches or inserts all its blocks. The table
counts leading blocks available, summed across requests. A [segmented LRU][slru]
variant promotes second touches into a protected segment, demoting its oldest
entry on overflow. The fraction is the protected share of total capacity.

| Trace | Requests | Block references | Capacity | Root first | Deepest first | Deepest first, 25% | Deepest first, 50% |
|---|---:|---:|---:|---:|---:|---:|---:|
| Conversation | 12,031 | 288,500 | 512 | 12,168 | 12,168 | 13,114 | 12,953 |
| Conversation | 12,031 | 288,500 | 4,096 | 25,259 | 25,350 | 27,671 | 22,791 |
| Tool/agent | 23,608 | 409,616 | 512 | 138,457 | 138,476 | 139,794 | 139,569 |
| Tool/agent | 23,608 | 409,616 | 4,096 | 152,536 | 152,580 | 154,819 | 149,584 |
| Synthetic | 3,993 | 121,877 | 512 | 5,230 | 5,640 | 5,344 | 5,468 |
| Synthetic | 3,993 | 121,877 | 4,096 | 28,871 | 29,698 | 29,530 | 28,859 |

Touch order helped most on the synthetic trace. Reserving a quarter for
repeat accesses helped both production traces here, while half hurt both at
4,096 blocks. These are exploratory counts from a sequential model with
instantaneous fills. They exclude arrival timing, concurrency, storage
placement, partial-block lengths and transfers. They establish no speedup
over 3FS. Test the order on a local cache first. Replay at original
timestamps with byte limits and pinned readers before choosing any split.

<details>
<summary>Reproduce the counts with Bash, curl and Python 3</summary>

The last six columns printed are root-first LRU, deepest-first LRU and
deepest-first with 25%, 50%, 75% and 87.5% protected. The script also
includes the larger 16,384-block sensitivity run.

```bash
set -eo pipefail
for workload in conversation toolagent synthetic; do
  echo "$workload"
  curl -fsSL --max-time 60 "https://raw.githubusercontent.com/kvcache-ai/Mooncake/5370adc8975ad6971fc1fa35938d3ae5beef39e8/FAST25-release/traces/${workload}_trace.jsonl" |
    python3 -c 'from collections import OrderedDict
import json, sys

requests = [json.loads(line)["hash_ids"] for line in sys.stdin]
parent = {}
for keys in requests:
    for key, prev in zip(keys, [None] + keys):
        assert parent.setdefault(key, prev) == prev

def covered(capacity, reverse, protected=0):
    cold, hot = OrderedDict(), OrderedDict()
    total = 0
    for keys in requests:
        for key in keys:
            if key not in cold and key not in hot:
                break
            total += 1
        for key in reversed(keys) if reverse else keys:
            if key in hot:
                hot.move_to_end(key)
            elif key in cold:
                del cold[key]
                hot[key] = None
                if len(hot) > protected:
                    cold[hot.popitem(last=False)[0]] = None
            else:
                cold[key] = None
                if len(cold) > capacity - protected:
                    cold.popitem(last=False)
    return total

for n in (512, 4096, 16384):
    print(n, len(requests), sum(map(len, requests)), covered(n, False),
          *(covered(n, True, n * p // 8) for p in (0, 2, 4, 6, 7)))'
done
```

</details>

## 4. Evidence for a comparative result

Use [FoundationDB's staged link failures][fdb] and [TigerBeetle's replay
discipline][vopr] to vary partition order, slow disks, acknowledgement loss
and crash cut points. Save the seed, revisions, configuration, operation
history and first divergent event. Check safety throughout. Check progress
after connectivity and a valid serving chain return.

After those gates, use the four [Phase 9 workloads](PLAN.md) on the same
hardware. Match durability, replication, checksums, capacity used, caching,
NUMA placement and offered trace. Interleave release builds in randomized
pairs. Sweep load through saturation, repeat each pair, publish raw runs and
paired uncertainty intervals, and report verified useful bytes per second
at fixed p99 and error budgets. Measure from scheduled arrival to completion
to avoid [coordinated omission][wrk]. Include retries, rejections and
timeouts, along with cycles per byte and recovery traffic. Repeat with one
optimization disabled at a time. Keep simulator, loopback, local disk and
cluster measurements separate.

[source]: https://github.com/deepseek-ai/3FS/tree/690c46a99e692b3ed167db959214253db160feb0
[paper]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/docs/3fs_paper.pdf
[op]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc
[dedup]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/ReliableUpdate.cc#L47-L145
[route]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/mgmtd/service/RoutingInfoSerdeCache.h#L18-L38
[queue]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/client/storage/PendingReadQueue.h#L45-L72
[scan]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/chunk_engine/src/core/engine.rs#L1540-L1642
[repair]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/sync/ResyncWorker.cc#L344-L435
[repairtests]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/tests/storage/sync/TestPagedResync.cc
[stats]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/chunk_engine/src/core/engine.rs#L428-L495
[cache]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/HotChunkCache.cc#L47-L83
[engine]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/chunk_engine/README.md
[erpc]: https://github.com/erpc-io/eRPC/blob/de83dab3eab4a0fb19bfc4881c11d4a6b89ff17d/src/session.h#L147-L173
[moon]: https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/FAST25-release/Mooncake-FAST25.pdf
[traces]: https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/FAST25-release/README.md
[slru]: https://github.com/cacheMon/libCacheSim/blob/f7c85f8a538e62129e55e90c0ce4c0f605bd78ba/libCacheSim/cache/eviction/SLRU.c#L238-L271
[fdb]: https://github.com/apple/foundationdb/blob/2b4bf6acab97f49ac3db53e2de706e2fc2eb032f/documentation/sphinx/source/testing.rst
[vopr]: https://github.com/tigerbeetle/tigerbeetle/blob/aea893f0298328321d57015d84717082358c2d2d/docs/internals/vopr.md
[wrk]: https://github.com/giltene/wrk2/blob/44a94c17d8e6a0bac8559b53da76848e430cb7a7/README.md
