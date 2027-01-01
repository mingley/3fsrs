# KVCache and BlobKV clients

Both clients live in `threefs-client` and talk to chunk chains directly. They
need only single-key operations from storage: a whole-value replace guarded by
absence or an exact version, a guarded remove, versioned range reads, and an
ordered listing by prefix. The `ChunkStore` trait states that contract.

**Status.** Three stores implement the trait. `MemoryStore` is volatile and local
to one process. `ReplicatedStore` runs on three-way replicated chains whose
coordinators run in the client's process, such as `LocalChain`. `NetworkStore`
reaches the storage servers of a [running cluster](FILE_CLIENT.md#running-clusters).
Nothing here has been benchmarked against DeepSeek 3FS.

## What differs from upstream, and why

Upstream refers to `deepseek-ai/3FS` at `690c46a`.

| Topic | Upstream | Here | Reason |
| --- | --- | --- | --- |
| KVCache blob | Metadata and data in two chunks of one chain | One chunk. Larger blobs add immutable parts | One lookup, and a blob cannot tear |
| Blob larger than a chunk | One larger chunk or EC fragments | Parts spread over the chains of the tree | Images are limited to 1 MiB, and parts load in parallel |
| Chain choice | Hash modulo table or partition size | Jump hashing | Growing 50 chains to 55 moves about 9% of keys, not nearly all |
| BlobKV put | Pending record, chunks, key records, closing update | Chunks, key records | No durable intent to write and close |
| BlobKV garbage | Pending and candidate records drive maintenance | Maintenance scans chunks | Pays for the shorter put with a periodic scan |
| Chunk directory | Footer | Header | Readable without knowing the chunk length |
| Streaming writer | Needs the exact size when it is opened | Any size up to the limit, known or not | Works for pipes |
| Location of a value | Chain table and version | Chain ID | Independent of later table changes |

The scan is the main cost of the simpler BlobKV put. It reads each chunk's
directory and the records it names, even where nothing died.

## Safety of reclamation

A chunk or part that nobody refers to is removed only after a grace period.
Its name contains its creation time. The writer that created it stops trying
to publish it after half that period, by whichever of its steady and wall
clocks advanced further. The other half must cover clock skew and the longest
time that storage may delay a call. Under that assumption, an old unreferenced
object stays unreferenced, because relocation only ever refers to new chunks.

Readers have no deadline. A reader that finds a chunk gone reads the head or
record again. If that has not changed, the client reports missing data.

BlobKV timestamps come from clients. Clock skew between clients can therefore
order concurrent writes against real time, as it can upstream. Tombstones stay
until `purge_tombstones` is called with a retention period.

On a running cluster the commands keep the records of BlobKV keys on the chains
of the first version of chain table 1. Adding chains later therefore loses no
key. New values use all chains of the current version, but records do not move
to the new ones. A cached blob whose chain choice changes is a miss, and is
written again.

## Streaming BlobKV values

`BlobKvClient::writer` takes a value piece by piece, and `reader` returns it
that way or reads any ranges of it. The format is that of an ordinary put, so
both ways of writing and reading mix freely. `threefs blobkv put` and `get`
stream from standard input and to standard output. A value can have up to 1 GiB.

- Chunks are stored as soon as they are full. The record follows on commit, so
  other clients see the old value or the whole new one.
- From the first full chunk to the commit there is half of `write_grace`, five
  minutes by default. A writer that takes longer fails and removes its chunks.
- `abort` removes the chunks at once. Those of a client that died are left to
  maintenance.
- The reader checks the whole value before it returns the last piece. An
  earlier piece can therefore be out before damage is noticed, as upstream.
- A reader keeps to the value it opened. After that is replaced or deleted, the
  next maintenance pass may remove its chunks. The reader then fails with
  `PreconditionFailed` and never mixes two values.

Measured on 2027-01-01 with the commands on one machine with 4 vCPUs, which also
ran three storage servers with three replicas on one disk. A value of 60 MiB,
six runs each in alternation, medians:

| Command | Before: time, peak memory | Streaming: time, peak memory |
| --- | --- | --- |
| `put` | 0.164 s, 160 MiB | 0.133 s, 32 MiB |
| `get` | 0.110 s, 77 MiB | 0.074 s, 30 MiB |

Peak memory stays at 36 MiB for 384 MiB, which reads at about 1.1 GiB/s. Writes
vary from 150 to 510 MiB/s with the state of the disk. `stream_chunks` is 16,
because reads gained nothing from 64, and the difference for writes was within
that noise. Upstream was not measured.

## Tables of the KVCache

A table is a name in front of its keys, and nothing has to be declared. Upstream
describes each table in the configuration of every client, because its chain
table, tree width and limits decide where a blob is found. A client with other
settings misses the data, and a command that scans for undeclared tables finds
what was left behind. Here all tables of a cluster use the same placement, so
there are no settings that could disagree.

| Command | Effect |
| --- | --- |
| `threefs kvcache tables DIR` | Names of all tables that hold anything |
| `threefs kvcache ls DIR TABLE [PREFIX]` | Blobs, also those on chains that new blobs no longer go to |
| `threefs kvcache ls DIR TABLE [PREFIX] --reads` | Last read of each blob, and how many reads there were |
| `threefs kvcache stats DIR TABLE [--hottest=N]` | Size, time since the last use, and the roots that were read most |
| `threefs kvcache drop DIR TABLE [PREFIX]` | Counts what would be removed |
| `threefs kvcache drop DIR TABLE [PREFIX] --yes` | Removes it |

`DIR` can be `cluster:MANAGERS`. `tables` seeks from one name to the next, two
short listings per name and chain, and does not read through the blobs. `drop`
removes each blob only in the version it listed. A blob that is replaced during
the call stays and is counted. Clients may keep writing, so stop them first to
end up with an empty table. Parts of unfinished writes stay until
`threefs kvcache collect` or the garbage collector removes them after the grace
period, and until then `tables` still shows the name.

Storage servers keep the read times in memory, and every replica of a chain is
asked, because each may have served the latest read. After a restart a server
only knows that nothing was read since. The output then says for how long there
was no read, and never shows the restart as one. These commands do not count as
reads themselves. Upstream keeps access times and counts in the metadata store
of its chunk engine, so they have to be written but outlive a restart. See
[GARBAGE_COLLECTION.md](GARBAGE_COLLECTION.md) for how eviction uses the times.
On a cluster with certificates, `stats` and `--reads` need one for an admin or a
worker.

## Not implemented

- Writing new blobs directly as stripes, and migration
  between layouts. Values that the erasure coding worker converted read normally
- Limits stored with a table. They are options of `threefs gc-worker cache`
- Statistics of a BlobKV table

Storage keeps a tombstone for every removed chunk for an hour by default, see
`--forget-minutes`. Compaction names each chunk only once, so that much space
stays in use on top.
