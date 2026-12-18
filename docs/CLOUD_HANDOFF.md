# Cloud / RDev handoff

## Starting state

- Repository: `https://github.com/mingley/3fsrs` (public).
- Local clone: `/Users/mingley/dev/3fsrs` (remote paths may differ).
- Default branch: `main` contains Phase 0 specification, porting plans, and the
  zero-dependency Cargo workspace bootstrap.
- Git author: `Michael Ingley <michael.ingley@gmail.com>`.
- Rust: stable `1.100.1`, edition `2024`, pinned by `rust-toolchain.toml`.
- Upstream reference: `deepseek-ai/3FS` branch `vnext`, exact commit in
  `upstream/3fs.lock.json`.
- Implemented runtime functionality: **none** (all service traits and CLI
  daemons are explicit `Unimplemented` bootstrap stubs).

## Next assignment (Phase 1)

> Work in `mingley/3fsrs`. Read `AGENTS.md`, `docs/SPEC.md`,
> `docs/ARCHITECTURE.md`, `docs/PLAN.md`, and `docs/EVIDENCE.md` first.
> Implement **Phase 1** on a new branch (`feat/phase-1-proto-net`):
>
> 1. `threefs-core`: complete core domain types (`NodeId`, `TargetId`,
>    `ChainId`, `ChainVersion`, `ChainTableId`, `ChainTableVersion`,
>    `RoutingInfoVersion`, `ChunkId`, `ChunkVer`, `InodeId`, `CrEcMappingId`,
>    `ClientId`, `ChannelId`, `ChannelSeqNum`, `UserInfo`, `FeatureFlags`),
>    pure-Rust CRC32C with known test vectors, and structured `ThreeFsError`.
> 2. `threefs-proto`: design and implement the clean-room Rust-native binary
>    RPC framing (`MessageHeader`, `MessagePacket`, request/response IDs,
>    deadlines, `RawPayload` pre-serialized splicing, optional payload
>    compression) plus versioned request/response schemas and service traits for
>    `mgmtd`, `storage`, `meta`, `ec_worker`, and `gc_worker`. Add malformed /
>    truncated / oversized-frame decode tests (no panics, bounded allocations).
> 3. `threefs-net`: implement `Clock`, `RegisteredBuf`, and `Transport` traits
>    with:
>    - deterministic `SimNetwork` supporting seeded latency, jitter, packet
>      drops, reordering, asymmetric partitions, and node crash/restart;
>    - async `TcpTransport` supporting multiplexed RPC over loopback TCP.
> 4. Keep `unsafe_code = "forbid"`, macOS + Linux portability, and update
>    `docs/EVIDENCE.md` for Phase 1 status.
> 5. Verify with `cargo fmt --all -- --check`,
>    `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`,
>    and `cargo test --workspace --all-targets --all-features --locked`.
> 6. Stop after Phase 1 and open a reviewable PR; do not start Phase 2 without a
>    separate assignment.

## Checkout and verification commands

```sh
git clone https://github.com/mingley/3fsrs.git
cd 3fsrs
git switch -c feat/phase-1-proto-net
git config user.name "Michael Ingley"
git config user.email "michael.ingley@gmail.com"
rustup show active-toolchain
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-targets --all-features --locked
cargo build --workspace --release --locked
```

Optional read-only upstream source checkout for architectural reference:

```sh
python3 scripts/fetch_reference.py
git -C .cache/3fs/source rev-parse HEAD
```
