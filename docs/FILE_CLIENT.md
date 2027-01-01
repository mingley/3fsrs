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
- In a cluster with an erasure coding mapping, full chunks from 64 MiB on in a file
  are written as stripes at once. That halves traffic and space, and makes reads
  slower. [Measurements and conditions](ERASURE_CODING.md#large-files-of-the-file-client).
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
storage servers took chunks of up to 1 MiB, which is the default of `threefs
storage format`. Targets with a smaller maximum refuse chunks that do not fit.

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

- `df` adds up the space of storage targets, one copy of each chain in the chain
  tables. A chunk takes a multiple of 4 KiB with its header, so small files fit
  less than it says. Targets on one file system share the space that is left there. The
  metadata service remembers the answer for five seconds.
- No speed over a network was measured.
- Access times are not updated by reads.
- A cancelled `open` with write access, or one whose outcome stays unknown for
  60 s, can leave a session until the client stops. It delays the removal of an
  unlinked file.
- An expired session is opened with a new permission check. If the mode of the
  file changed to deny it, the next sync fails.
- A write that makes a file longer and crosses chunks can arrive in any order. Reads
  through the same client end in front of it until it is complete. Reads of another
  client can meet its end first and see zeros in the gap.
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
  mount that opens the file afterwards sees everything, even if its kernel still
  remembers an older length. A process on the same mount sees it at once.
- Attributes and names can be out of date by a second on other mounts. The
  options of the mount change that.
- The mount sets the kernel's readahead to 4 MiB. On a local cluster with a cold
  page cache, `dd` then read 512 MiB at 1.1 to 1.3 GB/s in place of 0.22 to
  0.25 GB/s with the kernel's 128 KiB. These are two runs each on a shared
  4-vCPU machine, with the replicas' own caches warm.

Files that are open for writing bypass the page cache, on kernels that can still map
them then (Linux 6.6 and later). Otherwise a thread could read back old data after
its own write: the kernel fills a page, drops it when it learns of another change to
the file, and caches what a concurrent read-ahead still found in storage. With eight
threads writing one file under load that happened in 2 of 75 runs of a test, and in
none of 258 since. The load test below shows no difference in speed. Older kernels
still have the race.

Checked by hand on a local replicated cluster: `git clone` and `git fsck`, a
`cargo build` into the mount, shared `mmap` writes, and all of it again after
`kill -9` of the process and a new mount.

Not implemented: mounting without root, `O_TMPFILE`, locks between mounts, and the
C interface of USRBIO. For that there are [batches from other
programs](#batches-from-other-programs). `flock` and `fcntl` locks work within one
mount.

### Commands and attributes of the reference

These have the names, numbers and layouts of DeepSeek 3FS, so its tools find them:

- The attribute `hf3fs.lock` of a directory. The values `try_lock`,
  `preempt_lock`, `unlock` and `clear` set or remove a lock that keeps other
  mounts from changing the entries. The value that is read names the client, but
  not its host.
- The attribute `hf3fs.blob_dir`, which tells a [directory of
  blobs](METADATA.md#directories-of-blobs). No other attributes are stored.
- `chattr` and `lsattr`, for the immutable flag.
- `ioctl` calls to remove a whole tree, remove or move an entry, make a hard link,
  sync a file, punch holes of whole chunks, make a directory of blobs, and to
  recognize the file system. Values that are not supported fail with
  `EOPNOTSUPP`.

`fallocate` can punch holes of any place and size, which the reference does not
offer. Whole chunks inside a hole take no space. It cannot reserve space, so
`posix_fallocate` writes zeros instead.

The test scripts of the reference in `tests/fuse` were run unchanged on two mounts
of one cluster. The ones for flags, locks, holes, renames, special files, and
reads of growing files pass. `test_timestamps.py` fails in two of nine cases: a
write leaves a modification time that is a little earlier than the change time,
because one comes from the client and the other from the service, and a `chmod`
that changes nothing advances the change time. `test_ioctl.py` stops at once, because it
needs the virtual directory `3fs-virt`, which does not exist here. Others were not
run.

## Speed

`cargo run --release -p threefs-client --example client_load -- DIR` measures
the clients on four durable chains of three replicas, all on one machine and in
one process. It shows what the client itself costs and where changes help. It is
not a comparison with DeepSeek's client, and says nothing about a real network.

Storage makes one new version of a chunk (512 KiB by default) per update, so 64
writers of neighbouring 4 KiB blocks used to wait for one another. Waiting
writes of one open file now go out as one update where their ranges touch. A
write that finds no other in progress is sent at once. On a 4 vCPU cloud
machine, one run of 2 seconds each:

| 64 tasks, consecutive 4 KiB overwrites | Writes/s | p50 | p99 |
| --- | ---: | ---: | ---: |
| One update per write | 332 | 179 ms | 345 ms |
| Combined | 8,091 | 8 ms | 14 ms |

Scattered small overwrites gain nothing from this. Storage keeps them as
[patches](SMALL_WRITES.md) instead of rewriting the chunk. The table predates that.

### Many small reads

`FsClient::read_many` takes any number of reads, of any open files, and sends
those for the same chain together. Each has its own result, equal to that of an
ordinary read. A read that meets a hole or the end of the file is repeated the
ordinary way, so batches gain nothing there.

`batch_load` reads 4 KiB blocks from anywhere in 16 files. Medians of three runs
of 1.5 seconds on a cluster of separate processes, which shared 4 vCPUs with the
load. All data was in the page cache of the servers:

| Reads under way | One by one | Batches of 16 | Batches of 256 | Batches of 1024 |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 60,953/s | 72,760/s | | |
| 256 | 127,414/s | 209,246/s | 152,648/s | |
| 4096 | 114,418/s | 266,792/s | 379,943/s | 393,287/s |

A mount of the same cluster gave 42,136/s with 16 threads. One batch of 256 at a
time is slower than sixteen batches of 16, because nothing is under way while
the client handles the answers.

### Metadata from every server

Backups of the metadata service can answer reads. A backup asks the primary how
current it has to be, so a read there takes longer unless the primary is busy.
The client compares the time to an answer from the primary with the time to open
a connection. The difference is the queue there. While that is over 250 us, it
moves more of its reads to backups, up to an equal share for each server, and
back once it is under 80 us. If a backup fails, the primary answers the read.

`meta_load`, on one machine: primary on one processor, both backups on a second,
the load on the other two. Requests for `stat` per second, medians of the last
three of five rounds of 1 or 2 seconds, or of all five for the eight clients:

| Load | Primary only | With backups |
| --- | ---: | ---: |
| 1 task | 24,280 | 24,425 |
| 4 tasks | 63,421 | 64,551 |
| 16 tasks | 91,329 | 90,879 |
| 64 tasks | 99,799 | 178,792 |
| 8 clients with 8 tasks each | 93,672 | 140,724 |

Choosing the server with the shortest expected wait was tried first. It gained
as much for one client with 64 tasks and nothing for the eight clients. A read
through a backup waits for the busy primary as well, so none of them had a reason
to move.

### Through a mount

`cargo run --release -p threefs-client --example mount_load -- DIR` puts file
load on any directory through system calls, so the same program can measure a
mount of 3fsrs, one of DeepSeek 3FS, or a local disk.

**There is no result for DeepSeek 3FS.** Its servers and clients need an RDMA
device, and the machine used here has none, not even emulated by the kernel. The
numbers below only show where 3fsrs itself is slow. Three managers, three storage
servers with four chains, three metadata servers, the mount and the load shared 4
vCPUs, one disk and loopback TCP. Every write goes to three replicas on that disk.
Storage used slots of 1 MiB for all chunks. One run with 16 threads, 2 seconds per timed step,
128 MiB per thread and `--direct`:

| Operation | Rate | p50 | p99 |
| --- | ---: | ---: | ---: |
| Write 1 MiB, in order | 311 MB/s | 50 ms | 107 ms |
| Read 1 MiB, in order | 1,866 MB/s | 8 ms | 20 ms |
| Read 4 KiB, anywhere | 7,886/s | 2 ms | 6 ms |
| Write 4 KiB, anywhere | 727/s | 19 ms | 50 ms |
| Create, write 4 KiB and sync | 698/s | 22 ms | 40 ms |
| Stat | 42,509/s | 0.3 ms | 0.8 ms |
| Open and read 4 KiB | 12,894/s | 1 ms | 3 ms |
| Remove | 1,697/s | 9 ms | 17 ms |

Random reads are faster since storage servers check only the blocks that a read
touches, see [the read design](READ_DESIGN.md#parts-of-large-values). With and
without that change, in alternating runs of the same load:

| Read 4 KiB, anywhere | Whole chunks | Touched blocks |
| --- | ---: | ---: |
| `--direct`, first pair | 14,084/s | 43,792/s |
| `--direct`, second pair | 15,108/s | 42,543/s |
| Through the page cache of the mount | 15,101/s | 41,678/s |

The other rows did not change beyond their noise. All data was in the page cache
of the servers. Reads from the disk itself were not measured. A small write replaces the
whole chunk on every replica.

**Use one directory per writer where you can.** Linux admits one create or
removal at a time to a directory of a mount, whatever file system serves it. The
others wait, here for two or three requests and a commit on all metadata servers.
16 processes creating and removing empty files, mean of three runs on one 4 vCPU
machine:

| 16 processes | One directory for all | A directory each |
| --- | ---: | ---: |
| Create and close | 1,113/s | 5,820/s |
| Remove | 1,825/s | 10,538/s |

Two ideas for the shared case were tried and not adopted. With the metadata logs
in memory, creates were 1.5 times as fast. So answering before the log is on disk
would gain less than that, at the price of losing confirmed files in a power
failure. Keeping the attributes of a directory in the mount after its own
changes, where the kernel asks for them again, gained 12% for creates and 11%
for removals. With an artificial delay of 0.15 ms per request it gained 5% and
17%. That was too little for a second cache.

## Trash

A user with a directory `/trash/NAME` can throw files away and get them back for a
while. `threefs fs trash-user` makes that directory, `threefs fs trash` moves a
file or directory there, and `mv` brings it back. `threefs fs trash-clean DIR
SECONDS` deletes what is over, again and again. **Nothing else does**, so a cluster
with trash has to keep that running somewhere.

The names are those of DeepSeek 3FS: `/trash/NAME/7d-20260903_1430-20260910_1440`
has the time of deletion at its end, in UTC+8. Its `ioctl` for a move to the trash
works on a mount.

- A directory can only be thrown away by its owner.
- Cleaning uses the rights of the user whose trash it is. Files of others in it
  stay, and are reported each time.
- Directories in the trash that belong to root and names of another form are left
  alone.

Unlike in DeepSeek's metadata service, an ordinary `mv` into the trash is allowed.
It is deleted only if it goes into a bucket. The system directories `/trash` and
`/trash/gc-orphans` are not made in advance and not protected from root.

## Batches from other programs

Every read through a mount costs its program a system call and the kernel a round
trip to the mount. DeepSeek avoids that with USRBIO: a program shares rings and
buffers with the FUSE process. Here a program sends whole batches over a local
socket, and the data goes through memory that it shares. `threefs fuse DIR
MOUNTPOINT --socket=PATH` turns that on. It is off by default.

| | DeepSeek's USRBIO | Here |
| --- | --- | --- |
| Requests | Rings in shared memory, with a semaphore | One message per batch, one system call each way |
| Access to the program's memory | Mapped into the FUSE process | Copied with `pread` and `pwrite` |
| When a program dies | Found by looking for its process ID | The socket closes |
| Data from storage | RDMA straight into the buffer | One more copy |
| Client library | C, C++ and Python | None needed. `fuse::Batches` for Rust |

Their C interface is not offered, so programs that call it need a change. RDMA
would favour their design for large reads. Neither was compared.

Rules:

- Anyone may connect. A program passes a descriptor of an open file, and can then
  read or write as far as that descriptor is open for it. Opening checked the
  permissions, later changes to them do not matter.
- The file has to belong to this mount and be an ordinary one. Files in a
  directory of blobs are refused with `EOPNOTSUPP`.
- Memory is a file from `memfd_create`, open for reading and writing, without huge
  pages.
- Writes are durable when their batch completes. The writes of a batch happen in
  any order. Readers in the same mount see them at once. Others see the new length
  after a sync, after the file is removed from the connection, or when the
  connection closes.
- A batch has up to 4,096 entries and 64 MiB. Each connection can have 256 MiB
  under way. Then its next message waits.
- The result of a batch comes when all of it is done. Use several batches to see
  the first results sooner.

### Format

The socket is of type `SOCK_SEQPACKET`. All numbers are in the byte order of the
machine. A request has 16 bytes, and 32 more for each entry of a batch:

| Request | Fields |
| --- | --- |
| Header | `u32` operation, `u32` value, `u64` tag |
| Entry | `u32` file, `u32` memory, `u64` place in the memory, `u64` place in the file, `u64` length |

| Operation | Value | Result |
| --- | --- | --- |
| 1 add a file, 3 add memory | 0, with the descriptor attached | Its number for this connection |
| 2 remove a file, 4 remove memory | Its number | 0 |
| 5 read, 6 write | Number of entries | The bytes moved, for each entry |
| 7 sync a file | Its number | 0 |

An answer is the `u64` tag, a `u64` count and that many `i64` results. Negative
ones are error numbers. A read that ends at the end of the file is short. Batches
complete in any order. A malformed request ends the connection.

```python
import mmap, os, socket, struct, sys

service, path = sys.argv[1:]
link = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
link.connect(service)

def call(operation, value, entries=b"", pass_on=()):
    request = struct.pack("=IIQ", operation, value, 1) + entries
    socket.send_fds(link, [request], pass_on)
    answer = link.recv(1 << 16)
    results = [result for (result,) in struct.iter_unpack("=q", answer[16:])]
    for result in results:
        if result < 0:
            raise OSError(-result, os.strerror(-result))
    return results

shared = os.memfd_create("buffer")
os.ftruncate(shared, 1 << 20)
buffer = mmap.mmap(shared, 1 << 20)
[memory] = call(3, 0, pass_on=[shared])
with open(path, "rb") as opened:
    [file] = call(1, 0, pass_on=[opened.fileno()])

# The first bytes of 256 blocks of 4 KiB.
places = [(file, memory, n * 4096, n * 4096, 4096) for n in range(256)]
lengths = call(5, len(places), b"".join(struct.pack("=IIQQQ", *place) for place in places))
print([buffer[n * 4096] for n in range(256) if lengths[n]])
```

### Speed

`cargo run --release -p threefs-client --features fuse --example socket_load --
SOCKET DIR` reads 4 KiB blocks from anywhere in 16 files. Cluster, mount and load
shared 4 vCPUs, and all data was in the page cache of the servers. Medians of
three runs of 1.5 seconds:

| Threads | Batches under way, each | Reads per batch | Reads |
| ---: | ---: | ---: | ---: |
| 1 | 1 | 1 | 7,250/s |
| 1 | 1 | 16 | 36,862/s |
| 1 | 16 | 1 | 42,178/s |
| 1 | 16 | 16 | 170,699/s |
| 1 | 1 | 256 | 124,486/s |
| 1 | 4 | 1024 | 259,784/s |
| 2 | 8 | 256 | 284,417/s |
| 4 | 4 | 256 | 304,203/s |
| 16, with `O_DIRECT` on the mount | | | 41,467/s |

A single read gains nothing. The socket pays off from 16 reads at a time.

## Directories of blobs in a mount

A mount shows [directories of blobs](METADATA.md#directories-of-blobs) like any
other. Programs can create, read, replace, change, list and remove files there.
These rules differ from ordinary files:

- A file appears, or its new content does, when the program closes or syncs it.
  Only the open file itself shows the data before. An error on `close` means that
  nothing was published, or after a timeout that nobody knows.
- A child process gets a copy of every open file, and closes it at the latest
  when it ends. That publishes nothing that only its parent wrote. Once a file
  has data, a close by any process that wrote it counts, and before that one by
  the process that opened it. A shell therefore publishes an empty file when it
  redirects the output of a command, and the command publishes the rest.
- Creating a file with `O_EXCL` publishes an empty one at once, so lock files
  work.
- Changing an existing file without truncating it copies the whole file first. A
  program that syncs a large file again and again copies it each time.
- If someone else replaced the file since it was opened, such a change fails with
  `ESTALE`. A write that starts from an empty file replaces whatever is there.
- A reader keeps the version that it opened. Once that was replaced or removed,
  parts that it has not read fail with `ESTALE`.
- A file has the owner and rights of its directory, without the right to execute.
  `chmod` and `chown` fail with `EPERM`. Modification times can be set, and there
  are no access times.
- `rename` fails with `EXDEV`, so `mv` copies. Directories, symbolic links, hard
  links and special files are refused with `EPERM`.
- A file that stays open for writing for more than a day cannot be published.

Each version is an inode of its own to the kernel, under the same inode number.
Its pages can therefore stay cached from one open to the next.

The load test of the last section, on the same kind of cluster, once in each kind
of directory and all of it twice. 16 threads, with the page cache:

| | Ordinary | Blobs |
| --- | ---: | ---: |
| Write 1 MiB | 401, 458 MB/s | 361, 451 MB/s |
| Read 1 MiB | 1,806, 2,019 MB/s | 1,637, 1,914 MB/s |
| Append 4 KiB | 1,660, 1,574/s | 52,650, 60,171/s |
| Create, write 4 KiB, sync | 822, 904/s | 1,425, 1,502/s |
| Stat | 34,959, 39,974/s | 32,350, 34,466/s |
| Open, read 4 KiB | 12,263, 13,911/s | 21,948, 22,309/s |
| Remove | 1,305, 1,734/s | 395, 424/s |

An append to an ordinary file is in storage when the call returns. One to a blob
stays in memory until it fills a chunk, or until the file is synced. Removing a
blob waits for its storage chain. The kernel allows one removal at a time in a
directory, so more threads do not help: one thread removed 454 blobs per second.
