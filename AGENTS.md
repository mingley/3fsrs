# Working agreement

This repository is a plan-first experiment to build a clean-room, Rust-native
port of DeepSeek 3FS (`vnext`) with verifiable distributed consistency and
measured performance against upstream C++ 3FS. Read `docs/SPEC.md`,
`docs/ARCHITECTURE.md`, `docs/PLAN.md`, and `docs/EVIDENCE.md` before writing
runtime code.

## Core rules

- Follow the milestone order in `docs/PLAN.md`. Do not skip deterministic
  simulation tests to chase hardware benchmarks early.
- Use the stable Rust toolchain pinned in `rust-toolchain.toml` (edition 2024);
  no nightly features.
- Keep runtime code clean-room Rust. Never link, wrap, or invoke C++ 3FS
  libraries or binaries to implement a `3fsrs` operation. Upstream C++ 3FS is
  allowed strictly as an out-of-process behavioral and benchmark reference.
- Keep `[workspace.lints.rust] unsafe_code = "forbid"` as the default across
  all crates. Narrow, per-crate `unsafe` exemptions are allowed only for
  justified low-level boundaries (SIMD kernels, Linux `io_uring`, `/dev/fuse`,
  USRBIO shared-memory rings, or `ibverbs` RDMA) and require:
  1. explicit `// SAFETY:` invariants on every block,
  2. a safe portable fallback implementation, and
  3. differential tests validating the unsafe path against the safe path.
- Never hide unimplemented functionality behind silent no-ops, stubbed `Ok(())`
  returns, or mock passes. Unimplemented methods must return
  `ThreeFsError::unimplemented(...)`.
- Preserve determinism in the simulation harness (`threefs-net`): all clocks,
  RNG seeds, packet drops, partitions, and crash points must be replayable from
  a single seed.
- Keep portable macOS + Linux builds green at all times. Linux-specific data
  paths (`io_uring`, `O_DIRECT`, FUSE, USRBIO shm, RDMA) must sit behind
  explicit Cargo feature flags and `#[cfg(target_os = "linux")]`.
- Commit `Cargo.lock` and keep downloaded upstream checkouts, cluster data, and
  benchmark outputs in gitignored `.cache/` or `artifacts/` directories.

## Git and verification

- Configure this clone's local Git identity as `Michael Ingley` and
  `michael.ingley@gmail.com`; do not modify global Git settings.
- Use conventional commits (`feat(storage): ...`, `fix(mgmtd): ...`,
  `test(meta): ...`).
- Before pushing any change, run:
  ```sh
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
  cargo test --workspace --all-targets --all-features --locked
  ```
- Push finished, verified work directly to `main`. Do not open pull requests.
  Rebase onto the latest `main` first, rerun the checks above, and never
  force-push it.
