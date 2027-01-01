# 3fsrs

An experimental **clean-room, Rust-native** port of the
[Fire-Flyer File System (3FS)](https://github.com/deepseek-ai/3FS) targeting the
upstream `vnext` architecture (CRAQ disaggregated storage, stateless POSIX
metadata over transactional KV, erasure coding, KVCache, BlobKV, background GC,
and high-throughput FUSE/USRBIO I/O).

**You can run three disk-backed replicas over TCP or deterministic simulation.**
The [local chain](docs/RECONFIGURATION.md) rotates three healthy replicas and
forwards writes from head to middle to tail. It supports reads from any
serving member, durable retries, checksums and offline repair. The CLI
also exposes a local chunk store and a routing service. Run
`cargo test --locked -p threefs-storage` to exercise lost replies, directed
partitions and replica restarts. The protocol is specific to this Rust
project. The POSIX metadata server can run as replicas with failover. Distributed file I/O remains
unimplemented.
Run `threefs status` for per-crate progress and see the
[evidence log](docs/EVIDENCE.md) for test coverage.

## Documentation

| Document | Purpose |
| --- | --- |
| [Operator's guide](docs/OPERATIONS.md) | Install, grow, repair, back up and upgrade a cluster, with service units and a container image |
| [Compatibility](docs/COMPATIBILITY.md) | Which builds work together, and how to change messages and stored formats |
| [Specification](docs/SPEC.md) | Scope, clean-room Rust rules, consistency invariants, portability matrix, performance gates |
| [Architecture](docs/ARCHITECTURE.md) | Upstream `3FS` (`vnext`) to `threefs-*` crate mapping, data flows, and Rust design boundaries |
| [Role changes and recovery](docs/RECONFIGURATION.md) | Safety argument, upstream comparison and limits of local authority |
| [Systems research and experiments](docs/RESEARCH.md) | Consistency, replication repair, load control and prefix-cache trace replay |
| [Repair scans](docs/REPAIR_EXPERIMENT.md), [dirty reads](docs/DIRTY_READ_EXPERIMENT.md) and [scrubs](docs/SCRUB_EXPERIMENT.md) | Local experiments, pinned inputs, controls and raw measurements |
| [Read design](docs/READ_DESIGN.md), [read measurements](docs/READ_EXPERIMENT.md) and [checksums](docs/CRC_EXPERIMENT.md) | Range consistency, admission, upstream design and local performance controls |
| [Write experiment](docs/WRITE_EXPERIMENT.md) | Compare coordinator writes, peer forwarding and compact overwrite replies over loopback TCP |
| [Engine comparison](docs/ENGINE_COMPARISON.md) | The chunk engine against the pinned DeepSeek engine on one machine, with limits |
| [System comparison](docs/SYSTEM_COMPARISON.md) | The metadata service against DeepSeek's whole system with FoundationDB, and why file data could not be compared |
| [Small writes](docs/SMALL_WRITES.md) | Patches in place of whole chunks: format, forwarding, measurements and limits |
| [Cold reads](docs/COLD_READ_EXPERIMENT.md) | The blocking pool against io_uring with registered buffers, cold and from the page cache |
| [Certificates and permissions](docs/SECURITY.md) | Set up a secured cluster, who may call what, cost and limits |
| [Monitoring](docs/MONITORING.md) | Prometheus metrics of every process, alert rules, their cost |
| [File client](docs/FILE_CLIENT.md) | Guarantees, costs and limits of the native client |
| [KVCache and BlobKV](docs/CACHE_CLIENTS.md) | Client formats, differences from upstream, reclamation safety and limits |
| [Implementation plan](docs/PLAN.md) | Ordered milestones (Phase 0 through Phase 9) with concrete exit criteria |
| [Evidence and test contract](docs/EVIDENCE.md) | Upstream test-suite mapping, deterministic simulation invariants, and benchmark rules |
| [Cloud handoff](docs/CLOUD_HANDOFF.md) | Status, command reference and remaining work |
| [Agent instructions](AGENTS.md) | Working agreement for implementation agents |

## Workspace layout

Cargo crate names cannot start with a digit, so workspace packages use the
`threefs-*` prefix under `crates/`:

| Crate | Role |
| --- | --- |
| `threefs-core` | Core strong IDs, error/status taxonomy, checksum traits, cluster configuration types |
| `threefs-proto` | Rust-native RPC framing, versioning, and service trait contracts |
| `threefs-net` | Transport abstraction: deterministic simulator first, TCP second, certificates and encryption, opt-in Linux RDMA later |
| `threefs-chunk` | Pure-Rust chunk engine (slots from 4 KiB to 64 MiB in one file, atomic metadata store, `Arc<Chunk>` isolation) |
| `threefs-io` | Extent reads through Linux io_uring, on by default in the `threefs` binary |
| `threefs-mgmtd` | Cluster manager replicated with Raft: node leases, heartbeats, monotonic `RoutingInfo`, chain tables, CR/EC mappings |
| `threefs-storage` | Storage server: CRAQ chain replication, chunk locks, resync/verify workers, QoS fair queuing |
| `threefs-meta` | Stateless POSIX metadata over transactional KV: inodes, dentries, layouts, sessions, lazy EOF |
| `threefs-ec` | Pure-Rust Reed-Solomon (`k+m`) erasure coding and background CR-to-EC conversion/resync worker |
| `threefs-gc` | [Garbage collection](docs/GARBAGE_COLLECTION.md): cache eviction with LRU/TTL and hotspot stats, orphaned file chunks, BlobKV compaction schedule |
| `threefs-client` | Async FS client, KVCache chunk-direct SDK, BlobKV client, FUSE mount, and batched I/O for other programs |
| `threefs-cli` | Local `threefs` binary for chunk operations, replicated storage, management and subsystem status |
| `threefs-deploy` | In [`deploy/`](deploy): service units, example configuration, container image, and a tool that plans chains |

## Local setup

Rust **1.100.1** (edition 2024) is pinned in `rust-toolchain.toml`. The workspace
targets Linux and macOS. Use the committed lockfile for reproducible builds.

```sh
git clone https://github.com/mingley/3fsrs.git
cd 3fsrs
git config user.name "Michael Ingley"
git config user.email "michael.ingley@gmail.com"
rustup show active-toolchain
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-targets --all-features --locked
cargo run -p threefs-cli -- status
```

### Try replicated storage

The following commands run one coordinator and three replicas on a single
machine. Each invocation opens private loopback TCP connections, takes an
exclusive lock on the cluster directory and closes the stores on exit.
Each replica keeps its own data and write-ahead log. Use an empty directory
on a trusted local filesystem. Leave the numbered subdirectories intact.

```sh
cargo build --release --locked -p threefs-cli
cluster=$(mktemp -d)
bin=target/release/threefs
printf 'checkpoint' | "$bin" storage write "$cluster" model 7 1 1 0
printf 'checkpoint' | "$bin" storage write "$cluster" model 7 1 1 0
"$bin" storage read "$cluster" model 2
"$bin" storage verify "$cluster"
```

Both writes print `version=1`. They use the same client (7), channel (1),
sequence number (1) and offset (0). The read prints the exact bytes from
node 2 with no trailing newline. Verification prints `verified=1`.
Increase the sequence for a new mutation. A partial write preserves any
unwritten suffix. A remove retains a tombstone that still counts in a scrub.

Run `threefs storage --help` for truncate, extend, remove, recovery and
repair. Opening an intact cluster completes any pending writes before serving
even a read. Retry an uncertain write with its original request to get the
resulting version.
For a missing head or middle on an otherwise clean chain, use
`storage resync DIR NODE`. A persistent repair marker blocks normal use until
the repair and a full scrub succeed. Losing the tail needs operator recovery.
This cluster runs in one process. See below for separate servers. POSIX
mounts are still planned.

### Run storage servers that fail over

This starts one manager and three storage servers on one machine. For more
machines, format [three managers](docs/MANAGEMENT.md) and list all their
addresses. **Without [certificates](docs/SECURITY.md) there is no authentication
or encryption.** Storage servers then refuse to listen beyond the loopback
interface unless `--allow-remote` states that the network is trusted.

```sh
site=$(mktemp -d)
"$bin" mgmtd format "$site/manager" 77 1 1=127.0.0.1:7700
"$bin" mgmtd run "$site/manager" 127.0.0.1:7700 &
for n in 1 2 3; do
  "$bin" storage format "$site/$n" 77 $n
  "$bin" storage run 127.0.0.1:7700 77 $n $n="$site/$n" \
    --client 127.0.0.1:781$n --peer 127.0.0.1:782$n &
done
```

Once all of them print `listening`, create a chain and look at it:

```sh
echo '{"SetChain":{"id":1,"targets":[1,2,3]}}' | "$bin" mgmtd send 127.0.0.1:7700
"$bin" mgmtd show 127.0.0.1:7700
```

Kill a server and the chain continues without it after about ten seconds.
Start it again with the same command and it catches up. SIGTERM hands over at
once. There is no command to read or write chunks here yet. Use
[`StorageClient`](crates/threefs-storage/src/client.rs) from Rust.

### Read slices of one or more values

Continue with the `checkpoint` value above. Read five bytes from offset
five on the middle replica, then request three ranges in one call.

```sh
"$bin" storage read "$cluster" model 2 5 5    # point
"$bin" storage readv "$cluster" 2 model 0 5 model 5 5 missing 0 1 | od -An -tx1
```

`read` returns raw bytes. Each `readv` result starts with a four-byte
unsigned big-endian length followed by that many bytes. Zero means a
live empty result, including a read past EOF. A missing or deleted value
uses `ff ff ff ff` with no data. In the example the three records contain
`check`, `point` and the missing marker.

The Rust API is `chain.read_batch(node, &ranges).await?`. The
[read protocol](docs/READ_DESIGN.md) accepts up to 128 positive lengths
totalling at most 1,032,192 bytes, including overlaps. Ranges of one key
see one version. Different keys may reflect different instants.

### Rotate three healthy replicas

Continue with the cluster above. Rotation requires every disk and temporarily
pauses serving. The expected epoch prevents a retried command from changing
the order twice.

```sh
"$bin" storage route "$cluster"       # epoch=1 head=1 middle=2 tail=3
"$bin" storage rotate "$cluster" 1    # epoch=2 head=2 middle=3 tail=1
"$bin" storage read "$cluster" model 3
"$bin" storage verify "$cluster"
```

If a reply is lost, inspect the route before rotating again. The new tail
is node 1, so only nodes 2 and 3 can be rebuilt by resync at epoch 2.

**Store upgrade.** The first open of a legacy local chain writes identity
records and advances the format marker. Older CLIs will refuse the upgraded
directory. Keep a consistent offline copy first if you need to use the old
binary. Single-disk `threefs chunk` stores are unaffected.

### Try the local chunk store

The CLI accepts up to 64 KiB of binary input per key. A put creates the
store if needed. The version must increase for each replacement. A get
returns the verified bytes on standard output.

```sh
cargo build --release --locked -p threefs-cli
store=$(mktemp -d)
printf 'checkpoint-1' | target/release/threefs chunk put "$store" model 1
target/release/threefs chunk list "$store"
target/release/threefs chunk get "$store" model
```

Run `target/release/threefs chunk --help` for deletion and compaction.
The store is local to its directory and has no replicas.

### Run replicated managers

Format one directory per manager with the same cluster number and list, then
run each in its own terminal or host. ADDR is where the others reach it.

```sh
work=$(mktemp -d)
all="1=127.0.0.1:7001 2=127.0.0.1:7002 3=127.0.0.1:7003"
for id in 1 2 3; do
  target/release/threefs mgmtd format "$work/$id" 77 "$id" $all
  target/release/threefs mgmtd run "$work/$id" "127.0.0.1:700$id" &
done
sleep 4 # the first election
target/release/threefs mgmtd managers 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
```

Stop the one marked `leader` and repeat the last command. Another leads after
about two seconds. `threefs mgmtd --help` shows how to replace a manager. See
[replicated management](docs/MANAGEMENT.md) for guarantees and limits.

### Serve a local routing snapshot

Build the release CLI as above. Configure a node in a fresh management
directory, then start a read-only loopback service. Port zero asks the OS
to choose a free port.

```sh
manager=$(mktemp -d)
printf '%s' '{"Register":7}' | target/release/threefs mgmtd apply "$manager"
target/release/threefs mgmtd serve "$manager" 127.0.0.1:0
```

In another terminal, run `target/release/threefs mgmtd routing ADDR` using
the printed address. Check that node 7 is online at routing version 1.
Stop the server before applying further commands. See the
[authority model](docs/ARCHITECTURE.md#7-management-authority) for limits.

### Check RPC

Run a checked echo benchmark with 10,000 calls, 4 KiB payloads and eight
concurrent callers on one connection:

```sh
cargo run --release --locked -p threefs-net --example rpc_bench -- 10000 4096 8
```

Both rows measure elapsed wall time on this machine. The simulation row
measures how quickly the test runs. The loopback row includes both endpoints,
frame checksums, serialization and payload verification. Neither exercises a
disk or RDMA device.

To fetch the pinned read-only upstream reference checkout into `.cache/3fs/source`:

```sh
python3 scripts/fetch_reference.py
```

## Upstream reference

The architectural reference is [`deepseek-ai/3FS`](https://github.com/deepseek-ai/3FS)
branch `vnext`, commit `690c46a99e692b3ed167db959214253db160feb0` (verified
2026-12-18). The machine-readable pin lives in [upstream/3fs.lock.json](upstream/3fs.lock.json).

`3fsrs` is a **clean-room Rust-native** implementation: it preserves 3FS's
distributed algorithms, consistency model, storage hierarchy, and AI workload
interfaces while using a Rust-native binary RPC protocol rather than maintaining
wire-level compatibility with C++ `hf3fs::serde`.

## License and provenance

`3fsrs` is licensed under the [MIT License](LICENSE). Design inspiration and
architectural specifications reference DeepSeek's open-source 3FS project (MIT
License) and the 3FS architecture paper (`docs/3fs_paper.pdf` in upstream).
Upstream C++ source is never compiled into or linked by `3fsrs` runtime crates.
