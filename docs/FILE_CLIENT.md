# File client

`threefs_client::FsClient` opens files and manages names on a metadata service
(`MetaService`) and chunk storage (`FileStore`). Data never passes through the
metadata service.

| Part | Role |
| --- | --- |
| `FsClient` | Names, attributes, locks, opening files, session leases |
| `File` | Reads, writes, appends, truncation, sync and close of one open file |
| `RemoteMeta` | A metadata service over TCP, with reconnects and several servers |
| `StoredFiles` | The storage access that a metadata service needs |

## Guarantees

- A completed write is as durable as the storage below. Its own handle sees it
  at once. Other clients are sure to see it after a sync or close.
- `append` finds the end of the file itself. Appends of one handle never
  overlap. Appends of different handles can.
- A write that spans chunks is not atomic, as in DeepSeek's implementation.
- After a failed or cancelled write, the next sync takes the length from
  storage. No data stays hidden behind the end of the file.
- A metadata call is repeated for up to 60 s with the same request ID. A lost
  reply does not repeat its effect.
- Chunks that erasure coding moved into stripes read normally, also with
  fragments missing. A partial write first turns the chunk back into replicas.
- An expired write session is opened again. If another client cut the file
  meanwhile, the length comes from storage.
- A file dropped without a close is settled at the next lease renewal, at most
  a third of the lease later.

## Costs

A read that finds all its bytes makes no metadata call. A read of a hole or of
the end of the file makes one, because only the current length tells them
apart. Writes make none until a sync. `sync_lazy` lets the service skip the
durable update while the file grows within its last chunk.

## Running clusters

`threefs_client::Cluster::connect` takes the addresses of the managers. It finds
the storage servers, the chain tables and the primary metadata server from
there, and follows them when they change. The commands `fs`, `fuse`, `kvcache`
and `blobkv` accept `cluster:ADDR[,ADDR ...]` in place of a local directory. They
take their [certificate](SECURITY.md) from `THREEFS_CERTIFICATE_DIR`.

In a trial on one machine with three managers, three storage servers and three
metadata servers as separate processes, a 200 MB copy into a mount was correct
although the head of the chain was killed during it. The copy took 10.5 s
instead of 2.0 s, because a lost server's lease has to end first. After the
primary metadata server was killed, the next write returned after 2.0 s. The
storage servers had slots of 1 MiB for this. With the 64 KiB that `threefs
storage run` uses at the moment, chunks over about 64 KiB are refused.

## Updates over a network

A reply can get lost, and the request can still arrive later. Storage could
recognise repeated requests by a receipt per client, but a chunk has room for
only 256 clients in its lifetime. A `ChainStore` over a network leaves no
receipts. Every update names the version of the chunk that it replaces, so each
copy of it applies at most once and never after a later update.

The client remembers the versions of up to 65,536 chunks that it wrote. The
first write to a chunk therefore costs a small read, and so does a write after
another client changed the chunk. A new or removed chunk has a version too.

After a lost reply the client looks at the chunk. If its bytes are there, the
write is done. If not, it writes again. In one case others can notice: the
write had applied, and another client then overwrote the same bytes before this
one looked. The repetition puts the older bytes back. This takes two clients
that write the same bytes at the same time.

## Limits

- The metadata servers do not reach chunk storage yet. Until they do, the data
  of removed files stays, and a file whose writer vanished without closing it
  cannot settle its length.
- Free space is not reported for replicated chains, so `df` fails.
- No speed over a network was measured.
- Access times are not updated by reads.
- A cancelled `open` with write access, or one whose outcome stays unknown for
  60 s, can leave a session until the client stops. It delays the removal of an
  unlinked file.
- An expired session is opened with a new permission check. If the mode of the
  file changed to deny it, the next sync fails.
- If a client cuts a file to a length that hides another client's writes, and
  those were never synced, the file can keep that length with zeros.
- The metadata service trusts the user ID that the client sends.

## FUSE

`threefs_client::fuse::Mount`, behind the `fuse` feature, mounts a cluster on
Linux. It speaks the kernel protocol directly, without libfuse and without
unsafe code. Every request runs as its own task. Node numbers follow from inode
IDs, so there is no table of known inodes to keep or to lose.

```sh
cargo build --release -p threefs-cli --features fuse
sudo target/release/threefs fuse /var/lib/3fsrs /mnt/3fsrs
```

- A write is durable on all replicas when the system call returns. The page
  cache only serves reads.
- `close` and `fsync` publish the length and report errors. A process on another
  mount that opens the file afterwards sees everything. A process on the same
  mount sees it at once.
- Attributes and names can be out of date by a second on other mounts. The
  options of the mount change that.
- The mount sets the kernel's readahead to 4 MiB. On a local cluster with a cold
  page cache, `dd` then read 512 MiB at 1.1 to 1.3 GB/s in place of 0.22 to
  0.25 GB/s with the kernel's 128 KiB. These are two runs each on a shared
  4-vCPU machine, with the replicas' own caches warm.

Checked by hand on a local replicated cluster: `git clone` and `git fsck`, a
`cargo build` into the mount, shared `mmap` writes, and all of it again after
`kill -9` of the process and a new mount.

Not implemented: mounting without root, extended attributes, `fallocate`,
`O_TMPFILE`, locks between mounts, the trash and ioctl interface of the
reference, and USRBIO. Locks work within one mount. `df` fails on replicated
chains, because they do not report free space. A file that is open for reading
only loses its data five minutes after its last name is gone.

## Speed

`cargo run --release -p threefs-client --example client_load -- DIR` measures
the clients on four durable chains of three replicas, all on one machine and in
one process. It shows what the client itself costs and where changes help. It is
not a comparison with DeepSeek's client, and says nothing about a real network.

Storage replaces a whole chunk (512 KiB by default) for every update, so 64
writers of neighbouring 4 KiB blocks used to wait for one another. Waiting
writes of one open file now go out as one update where their ranges touch. A
write that finds no other in progress is sent at once. On a 4 vCPU cloud
machine, one run of 2 seconds each:

| 64 tasks, consecutive 4 KiB overwrites | Writes/s | p50 | p99 |
| --- | ---: | ---: | ---: |
| One update per write | 332 | 179 ms | 345 ms |
| Combined | 8,091 | 8 ms | 14 ms |

Scattered small overwrites gain nothing from this: each still rewrites its chunk.
