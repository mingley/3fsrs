# Changing a chain without losing a committed write

**Rotate only after the old tail can no longer publish and every old reader
has lost permission to serve.** A larger epoch in a routing table alone
cannot establish either fact. The local implementation changes the order
of three healthy members under one exclusive authority. The [networked
servers](ARCHITECTURE.md#9-networked-storage-servers) fence with leases
instead, and also promote replicas and repair during writes.

## Two histories a new protocol must reject

Start in epoch 7 with A → B → C, where C is the tail. The latest committed
version of key `k` is 41. Epochs identify configurations. Chunk versions
order writes to one key.

1. **Delayed publication.** A and B persist version 42. C accepts the
   publish RPC, but its disk task stalls and the caller times out. A
   controller that freezes only A could copy 41 to the new chain. If C
   then publishes 42 and a reader sees it before the switch, a later read
   returning 41 violates linearizability. No successful client write reply
   is needed for this counterexample.
2. **Isolated reader.** C becomes unreachable from the controller while
   still serving clients. Suppose a new chain excluding C acknowledges
   version 42. A client with an old route then asks C for `k` at epoch 7.
   Its epoch matches C's and 41 is clean. A check against C's local epoch
   would let a stale read through even if C never writes again.

The [chain replication paper][cr] requires successors to have a prefix of
the update history of their predecessors. In [CRAQ][craq], every serving
replica can answer clean reads because a new write passes through every
predecessor before reaching the tail. Changing the set of readers changes
that argument. A checksum checks bytes and says nothing about authority.

## What the pinned 3FS implementation does

The [3FS paper, §§3.5 and 4][paper] describes a manager backed by FoundationDB,
heartbeat timeouts in both directions and a recovering member receiving
writes before admission to reads. The source below is pinned to
[`vnext` at 690c46a][pin].

| Boundary | Source observation | Implication for the Rust implementation |
| --- | --- | --- |
| Management | [Preferred-order rotation][rotation] increments the chain version on change and stores the decision before publishing it in memory. With lease validation enabled, [transaction retries][lease] check the original lease start. | A former primary can become primary again. Its identity alone cannot validate work prepared during its first term. |
| Admission | [Chain state transitions][states] distinguish an online returning target from an up-to-date target. If every serving target goes offline, the first retains `LASTSRV`. | Connectivity alone cannot authorize reads. Choosing an arbitrary survivor risks rollback. |
| Forwarding | [Head admission][head] can accept an older client route at the same head. It [rechecks ownership after locking][recheck]. [Repair retries][retry] revalidate the destination and state. | Rust requires an exact epoch on each private replica RPC. Retrying under a new epoch requires a fresh decision about ownership. |
| Repair | The [paged resync worker][pages] merges complete intervals, including sparse destinations. Its [tests][pending] cover a destination that committed while the source still has a pending overwrite. | The source's committed record alone can be behind. Resolve pending work before comparing clean images in the quiescent Rust design. |
| Verification | [VerifyWorker][verify] gathers an ID union, locks batches, requests CRC32C during verification and bypasses RDMA data transfer. | Upstream already avoids shipping complete values for this operation. The Rust benchmark control is the earlier Rust code. |

## Local rotation and restart

The local protocol assumes cooperating processes, one trusted filesystem
with reliable locks, atomic rename and durable sync, and no out-of-band
rollback. [LocalChain](../crates/threefs-storage/src/local.rs) holds the
root lock and each store lock throughout rotation.

1. Compare the expected epoch. Reject stale requests and overflow. Retire the
   [old session](../crates/threefs-storage/src/session.rs). Each blocking
   handler holds its admission guard through disk completion, even if the
   waiting future disappears. Exclusive retirement drains admitted work
   and leaves late arrivals without a dispatch target.
2. Use private endpoints in the **old order** to complete the head's durable
   intents. Check the pending prefix, verify all three stores, then retire
   those endpoints. A missing disk or unexplained divergence blocks rotation.
3. Record the left rotation A → B → C to B → C → A in the
   [membership journal](../crates/threefs-storage/src/route.rs). The root
   decision precedes member updates. Publish a stable root after all members
   agree. Only then start the new session. After an uncertain result, reopen
   and read the route before issuing another rotation.

On restart a transitional root identifies the decision to finish. A stable
root requires matching member identities. The cluster ID distinguishes
unrelated stores, the node ID detects swapped directories and the disk
generation distinguishes a rebuilt member from its predecessor at the same
epoch. These records cannot detect restoration of a complete old snapshot
or data rollback beneath unchanged identity files. A missing non-tail can
be rebuilt under a repair marker. The marker stays until a full scrub passes.

## What moves during a scrub

[Verification](../crates/threefs-storage/src/chain.rs) compares ordered pages
of keys, versions and SHA-256 digests. Each replica reads each image locally,
checks CRC32C, parses the value, and hashes the bytes including receipts and
tombstones. Digest equality relies on collision resistance. Repair merges
two independently paged streams. A missing or older record costs a full
tail fetch and a full destination install, with a version and digest recheck
before installation. Extra, newer or conflicting records stop repair.

For a successful `Chain::verify` with `R` healthy replicas, `N` equal-length
keys of `K` bytes and `P` pages per replica, the [wire format][wire] gives

```text
RPCs                    R × P
request + reply bytes   R × [N × (K + 38) + 19P + 2K × (P − 1)]
frame headers           128 × R × P additional bytes
```

Each row adds a two-byte key length, four-byte version and 32-byte digest.
The request and reply have 14 and five fixed bytes. Each nonfinal cursor
appears once in each direction. For 300 four-byte keys on three replicas
with two pages, this predicts six RPCs and 37,938 payload bytes. Check with
`cargo run --release --locked -p threefs-storage --example scrub_bench`.

**Disk work still scales with total image bytes.** A 256-row page could
require reading 256 MiB in one RPC. The metadata budget does not bound
service time. Measure cold-cache latency and foreground stall duration,
then test an image-byte budget per page. If that changes page boundaries
independently on each member, merge by key range during verification too.
[Dynamo §4.7][dynamo] suggests a persistent Merkle tree for finding rare
differences. Matching cached roots could hide a later extent bit flip.
Keep physical scrubbing independent of a future index for logical divergence.

## Independent hosts need a separate protocol

[Grove, SOSP 2023, Figure 6 and §4.2][grove] separates reservation of a
configuration from its activation. In its replication model, sealing a
replica blocks future commits that require every replica. For this chain
the old tail can already have all the messages it needs to publish.
[Bodega, OSDI 2026, §§3.2–3.3][bodega] requires writes to cover the active
read responders and revokes old leases or waits for expiration on a roster
change. These are design constraints for the next experiment. Neither
paper's proof transfers to this implementation.

A conservative first distributed prototype should reserve a successor
epoch in a linearizable management store, stop issuing old read permissions
and require durable fencing acknowledgements from every old member after
draining old handlers. Recover the old prefix under exclusive recovery
authority, install the verified state and retry receipts, then activate
the new order by comparing the reservation and primary term in one
transaction. On controller loss, a successor resumes from durable evidence.
If any required fence is missing, block activation. To make progress past
an unreachable member will require an independent proof of exclusion and
data availability. A heartbeat timeout alone supplies neither.

### Falsification plan

* Pause an already admitted tail task across rotation and cancel the caller.
  Deliver another old frame after the drain. The first must finish before
  the switch, the second must have no effect.
* Partition an old reader from management while leaving its client link up.
  Withhold its fencing acknowledgement. A new write must not be acknowledged
  while the old replica may still serve 41.
* Crash the controller after each durable decision, replace it, and replay a
  stale completion from the first term. Check reads, deletion tombstones and
  same-ID retry results across the transition. Reject any divergent route.
* For future online repair, overwrite a key and delete its neighbor just
  behind the cursor. Before read admission, require both changes on the
  destination. Repeat with a lost final reply and a second epoch change.
  Track stale reads, repair bytes, time to admission and foreground p99.

See [EVIDENCE.md](EVIDENCE.md) for which tests actually run.

[pin]: ../upstream/3fs.lock.json
[cr]: https://www.usenix.org/legacy/events/osdi04/tech/full_papers/renesse/renesse.pdf
[craq]: https://www.cs.princeton.edu/~mfreed/docs/craq-usenix09.pdf
[grove]: https://pdos.csail.mit.edu/papers/grove:sosp23.pdf
[bodega]: https://www.usenix.org/system/files/osdi26-hu-guanzhou.pdf
[dynamo]: https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf
[paper]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/docs/3fs_paper.pdf
[rotation]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/mgmtd/ops/RotateAsPreferredOrderOperation.cc#L16-L68
[lease]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/mgmtd/service/helpers.h#L49-L80
[states]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/mgmtd/service/updateChain.cc#L25-L85
[head]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc#L364-L385
[recheck]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc#L1394-L1422
[retry]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/ReliableForwarding.cc#L58-L75
[pages]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/sync/ResyncWorker.cc#L344-L438
[pending]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/tests/storage/sync/TestPagedResync.cc#L531-L552
[verify]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/sync/VerifyWorker.cc#L515-L596
[wire]: ../crates/threefs-storage/src/wire.rs
