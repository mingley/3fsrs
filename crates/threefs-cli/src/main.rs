//! Local chunk CLI and daemon entrypoint for `3fsrs`.
//!
//! `threefs` reports version, usage, and honest subsystem status,
//! and explicitly rejects unimplemented daemon or client operations with a
//! non-zero exit code.

mod auth;
mod blobkv;
mod chunk;
mod ec_worker;
mod fs;
mod fuse;
mod gc_worker;
mod kvcache;
mod local;
mod management;
mod meta;
mod metrics;
mod storage;

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;

use threefs_core::{SubsystemInfo, UPSTREAM_BRANCH, UPSTREAM_COMMIT};

const VERSION: &str = env!("CARGO_PKG_VERSION");

const HELP_TEXT: &str = "\
3fsrs — clean-room Rust-native experimental port of DeepSeek 3FS (vnext)

USAGE:
    threefs <COMMAND>

COMMANDS:
    chunk        Work with a local chunk store (see threefs chunk --help)
    status       Print pinned upstream reference and honest subsystem readiness
    auth         Issue the certificates that secure a cluster (see threefs auth --help)
    mgmtd        Manage local routing snapshots (see threefs mgmtd --help)
    storage      Run a storage server or three local replicas (see threefs storage --help)
    meta         [partial] Serve file system metadata (see threefs meta --help)
    ec-worker    Turn cold chunks into erasure-coded stripes (see threefs ec-worker --help)
    gc-worker    Evict cached blobs, remove orphaned chunks and compact BlobKV
    fuse         [partial] Mount a cluster (see threefs fuse --help)
    fs           [partial] Work with files of a cluster (see threefs fs --help)
    kvcache      [partial] Work with cached blobs (see threefs kvcache --help)
    blobkv       [partial] Work with a key-value table (see threefs blobkv --help)

OPTIONS:
    -h, --help       Print this help message
    -V, --version    Print version information

ENVIRONMENT:
    THREEFS_METRICS_ADDR=ADDR    Serve Prometheus metrics on http://ADDR/metrics
        while this process runs. ADDR is numeric, with a port. With a
        certificate, this is https, asks for that of an admin or monitor, and
        can be beyond the loopback interface.
";

fn all_subsystems() -> [SubsystemInfo; 10] {
    [
        threefs_core::subsystem_info(),
        threefs_proto::subsystem_info(),
        threefs_net::subsystem_info(),
        threefs_chunk::subsystem_info(),
        threefs_mgmtd::subsystem_info(),
        threefs_storage::subsystem_info(),
        threefs_meta::subsystem_info(),
        threefs_ec::subsystem_info(),
        threefs_gc::subsystem_info(),
        threefs_client::subsystem_info(),
    ]
}

fn dispatch(args: &[String], stdout: &mut impl Write, stderr: &mut impl Write) -> u8 {
    match args.first().map(String::as_str) {
        None | Some("-h" | "--help" | "help") => {
            let _ = write!(stdout, "{HELP_TEXT}");
            0
        }
        Some("-V" | "--version") => {
            let _ = writeln!(
                stdout,
                "threefs {VERSION} (3fsrs; upstream deepseek-ai/3FS {UPSTREAM_BRANCH}@{})",
                &UPSTREAM_COMMIT[..10]
            );
            0
        }
        Some(
            cmd @ ("auth" | "chunk" | "mgmtd" | "storage" | "meta" | "ec-worker" | "gc-worker"
            | "fuse" | "fs" | "kvcache" | "blobkv"),
        ) => {
            let args = &args[1..];
            let result = match cmd {
                "auth" => auth::run(args, stdout),
                "chunk" => chunk::run(args, stdout),
                "mgmtd" => match management::run(args, stdout) {
                    Ok(false) => return 1,
                    result => result.map(drop),
                },
                "storage" => storage::run(args, stdout),
                "meta" => meta::run(args, stdout),
                "ec-worker" => ec_worker::run(args, stdout),
                "gc-worker" => gc_worker::run(args, stdout),
                "fuse" => fuse::run(args, stdout),
                "fs" => fs::run(args, stdout),
                "kvcache" => kvcache::run(args, stdout),
                _ => blobkv::run(args, stdout),
            };
            match result {
                Ok(()) => 0,
                Err(err) => {
                    let _ = writeln!(stderr, "error: {err}");
                    2
                }
            }
        }
        Some("status") => {
            let _ = writeln!(stdout, "3fsrs {VERSION} — workspace status");
            let _ = writeln!(
                stdout,
                "Upstream reference: deepseek-ai/3FS {UPSTREAM_BRANCH}@{UPSTREAM_COMMIT}"
            );
            let _ = writeln!(stdout);
            let _ = writeln!(
                stdout,
                "{:<16} {:<14} {:<32} UPSTREAM",
                "CRATE", "TARGET PHASE", "STATE"
            );
            for info in all_subsystems() {
                let _ = writeln!(
                    stdout,
                    "{:<16} {:<14} {:<32} {}",
                    info.crate_name,
                    info.target_phase,
                    info.state.to_string(),
                    info.upstream_path
                );
            }
            0
        }
        Some(unknown) => {
            let _ = writeln!(
                stderr,
                "error: unknown command '{unknown}' (run `threefs --help`)"
            );
            2
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut stdout = io::stdout().lock();
    let mut stderr = io::stderr().lock();
    ExitCode::from(dispatch(&args, &mut stdout, &mut stderr))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> (u8, String, String) {
        let owned: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = dispatch(&owned, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).expect("utf-8 stdout"),
            String::from_utf8(err).expect("utf-8 stderr"),
        )
    }

    #[test]
    fn version_and_help_succeed() {
        let (code, out, err) = run(&["--version"]);
        assert_eq!(code, 0);
        assert!(out.contains("threefs "));
        assert!(out.contains(UPSTREAM_BRANCH));
        assert!(err.is_empty());

        let (code, out, err) = run(&["--help"]);
        assert_eq!(code, 0);
        assert!(out.contains("USAGE:"));
        assert!(err.is_empty());
    }

    #[test]
    fn status_reports_each_subsystems_actual_state() {
        let (code, out, err) = run(&["status"]);
        assert_eq!(code, 0);
        assert!(err.is_empty());
        assert!(out.contains(UPSTREAM_COMMIT));
        for info in all_subsystems() {
            let row = out
                .lines()
                .find(|line| line.split_whitespace().next() == Some(info.crate_name))
                .expect("missing subsystem");
            assert!(row.contains(&info.state.to_string()), "{row}");
            assert!(row.contains(info.target_phase), "{row}");
            assert!(row.ends_with(info.upstream_path), "{row}");
        }
    }

    // Each module tests its own command. These two need a subcommand.
    #[test]
    fn a_missing_subcommand_fails_explicitly() {
        for cmd in ["mgmtd", "storage"] {
            let (code, out, err) = run(&[cmd]);
            assert_ne!(code, 0, "command {cmd} should fail");
            assert!(out.is_empty());
            assert!(err.contains("UNIMPLEMENTED"), "command {cmd}: {err}");
        }
    }

    #[test]
    fn unknown_command_fails_explicitly() {
        let (code, _out, err) = run(&["not-a-real-cmd"]);
        assert_ne!(code, 0);
        assert!(err.contains("unknown command"));
    }
}
