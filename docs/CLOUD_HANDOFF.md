# Working on 3fsrs in the cloud

Use the existing `mingley/3fsrs` checkout. Read [AGENTS.md](../AGENTS.md),
[SPEC.md](SPEC.md), [ARCHITECTURE.md](ARCHITECTURE.md), [PLAN.md](PLAN.md)
and [EVIDENCE.md](EVIDENCE.md) before changing the implementation. The
upstream code is a read-only behavioral and architectural reference. All
production paths in this workspace must be Rust.

## What runs

* The binary protocol, deterministic network simulator and multiplexed TCP
  transport share a frame codec. Five typed service queries exercise RPC
  contracts. A schema does not imply a running service.
* The local chunk engine has checksummed copy-on-write extents, a write-ahead
  log, ordered repair pages, process recovery tests and compaction.
* Local management publishes routing snapshots from a single lease authority.
  See [the authority model](ARCHITECTURE.md#7-management-authority) before
  experimenting with failover.
* [Local storage](ARCHITECTURE.md#8-fixed-epoch-replication) uses three
  disk-backed replicas and five private TCP pairs per session. Three connect
  the coordinator to the replicas. Two carry writes from head to middle to
  tail. The middle and head commit as acknowledgements return. Generic
  `Chain::new` uses coordinator RPCs for every step.
* The CLI recovers pending writes before serving. It can rotate three healthy
  members and rebuild a missing non-tail member offline on a clean chain.
  Library callers can share a `Dispatcher` for bounded per-user admission.
* POSIX metadata, the unified filesystem client, erasure coding, GC, FUSE,
  USRBIO and RDMA remain future milestones. There is no mount step.

## Verify a checkout

The workspace uses Rust 1.100.1 with edition 2024. The pinned toolchain
includes rustfmt and Clippy. No background service is required for testing.

```sh
cd /workspace/3fsrs
if [ -f "$HOME/.cargo/env" ]; then . "$HOME/.cargo/env"; fi
rustup show active-toolchain
cargo fetch --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-targets --all-features --locked
cargo test --locked -p threefs-core --lib --no-default-features
cargo build --workspace --release --locked
target/release/threefs status
```

Optional source verification reads the exact revision in
[`upstream/3fs.lock.json`](../upstream/3fs.lock.json).

```sh
python3 scripts/fetch_reference.py
git -C .cache/3fs/source rev-parse HEAD
```

Follow the [replicated storage walkthrough](../README.md#try-replicated-storage),
try [binary range reads](../README.md#read-slices-of-one-or-more-values)
or [serve a local routing snapshot](../README.md#serve-a-local-routing-snapshot).
Keep test stores, traces and benchmark output in temporary directories or
ignored `artifacts/`. The management and storage examples are independent.

## Where to resume

Continue Phase 4 in [the implementation plan](PLAN.md). Chain RPCs use the
30-second TCP default on each connection. An explicit budget includes local
staging at each relay. Cancellation after dispatch can leave disk tasks
running. Retry an uncertain mutation with the original ID and operation.
Drain old handlers and recover pending writes before scrub or resync.

1. Start with the [rotation failure cases](RECONFIGURATION.md). One local
   authority journals member identities and epochs. For independent
   hosts, model a delayed tail publish, an isolated reader and controller
   loss. Use seeded histories and require a stale-read negative control to
   fail before testing a new fencing protocol.
2. Test online repair with concurrent overwrites and deletions behind the
   scan cursor. Keep the replacement out of reads until it catches up and
   passes verification. Track bytes read and foreground stalls during the
   [repair experiment](REPAIR_EXPERIMENT.md).
3. Extend admission to disk work and measure time spent waiting for
   competing writers. Start from the [read experiments](READ_EXPERIMENT.md)
   and the [dispatch replay](EVIDENCE.md#user-admission). The
   `chain_write` example checks loopback writes and all
   replica contents. Upstream comparisons require the matched workloads
   and hardware in [EVIDENCE.md](EVIDENCE.md).
