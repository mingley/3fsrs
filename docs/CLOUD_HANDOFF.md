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
* Storage uses one fixed-epoch coordinator and three disk-backed replicas for
  local runs. The CLI opens private loopback sockets, recovers pending writes,
  executes one operation and shuts down. A trusted operator can rebuild a
  missing non-tail member on a clean chain. See the
  [replication protocol](ARCHITECTURE.md#8-fixed-epoch-replication).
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
cargo build --workspace --release --locked
target/release/threefs status
```

Optional source verification reads the exact revision in
[`upstream/3fs.lock.json`](../upstream/3fs.lock.json).

```sh
python3 scripts/fetch_reference.py
git -C .cache/3fs/source rev-parse HEAD
```

Follow the [replicated storage walkthrough](../README.md#try-replicated-storage)
or [serve a local routing snapshot](../README.md#serve-a-local-routing-snapshot).
Keep test stores, traces and benchmark output in temporary directories or
ignored `artifacts/`. The management and storage examples are independent.

## Where to resume

Continue Phase 4 in [the implementation plan](PLAN.md). Prioritize the
transition between routing epochs before exposing a remotely writable
service. Rotation must account for in-flight disk operations that outlive
a transport timeout.

1. Persist the serving epoch with a target's identity. Prevent a stale
   replica from accepting operations after restart. A version in a request
   alone cannot fence a partitioned group that still believes it is current.
2. Model loss of the old authority and delayed publication during membership
   changes. Drain or fence old writers, resolve intents, verify a replacement
   and only then advertise the new membership. Add seeded histories with
   reads on both sides of the transition and a negative control.
3. Move the forward path to peer connections with independent timeout and
   byte budgets. Preserve the tail visibility point, distinct role checks,
   durable receipts and reverse commit order. Add guards for batched updates
   and connect per-user dispatch to actual disk work.
4. Measure verified useful bytes, retries and latency at a controlled offered
   load. The [repair](REPAIR_EXPERIMENT.md) and [dirty read](DIRTY_READ_EXPERIMENT.md)
   experiments isolate local costs. A comparative result needs the matched
   hardware and workloads in [EVIDENCE.md](EVIDENCE.md).
