//! Local chunk CLI and daemon entrypoint for `3fsrs`.
//!
//! `threefs` reports version, usage, and honest subsystem status,
//! and explicitly rejects unimplemented daemon or client operations with a
//! non-zero exit code.

mod chunk;
mod management;
mod storage;

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;

use threefs_core::{SubsystemInfo, ThreeFsError, UPSTREAM_BRANCH, UPSTREAM_COMMIT};

const VERSION: &str = env!("CARGO_PKG_VERSION");

const HELP_TEXT: &str = "\
3fsrs — clean-room Rust-native experimental port of DeepSeek 3FS (vnext)

USAGE:
    threefs <COMMAND>

COMMANDS:
    chunk        Work with a local chunk store (see threefs chunk --help)
    status       Print pinned upstream reference and honest subsystem readiness
    mgmtd        Manage local routing snapshots (see threefs mgmtd --help)
    storage      Operate three local replicas (see threefs storage --help)
    meta         [unimplemented] Run a stateless POSIX metadata server (Phase 5)
    ec-worker    [unimplemented] Run the CR-to-EC background worker (Phase 7)
    gc-worker    [unimplemented] Run the three-phase chain GC worker (Phase 7)
    fuse         [unimplemented] Mount a Linux FUSE / USRBIO client (Phase 8)
    fs           [unimplemented] Run native filesystem client commands (Phase 6)
    kvcache      [unimplemented] Run KVCache client operations (Phase 8)
    blobkv       [unimplemented] Run BlobKV client operations (Phase 8)

OPTIONS:
    -h, --help       Print this help message
    -V, --version    Print version information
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
        Some(cmd @ ("chunk" | "mgmtd" | "storage")) => {
            let result = match cmd {
                "chunk" => chunk::run(&args[1..], stdout),
                "mgmtd" => management::run(&args[1..], stdout),
                _ => storage::run(&args[1..], stdout),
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
        Some(cmd @ ("meta" | "ec-worker" | "gc-worker" | "fuse" | "fs" | "kvcache" | "blobkv")) => {
            let err = match cmd {
                "meta" => threefs_meta::MetaServer::start().unwrap_err(),
                "ec-worker" => threefs_ec::EcWorker::start().unwrap_err(),
                "gc-worker" => threefs_gc::GcWorker::start().unwrap_err(),
                "fs" => threefs_client::FsClient::connect("local").unwrap_err(),
                "kvcache" => threefs_client::KvCacheClient::connect("local").unwrap_err(),
                "blobkv" => threefs_client::BlobKvClient::connect("local").unwrap_err(),
                _ => ThreeFsError::unimplemented(format!("threefs {cmd}")),
            };
            let _ = writeln!(stderr, "error: {err}");
            2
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

    #[test]
    fn unimplemented_commands_fail_explicitly() {
        for cmd in [
            "mgmtd",
            "storage",
            "meta",
            "ec-worker",
            "gc-worker",
            "fuse",
            "fs",
            "kvcache",
            "blobkv",
        ] {
            let (code, out, err) = run(&[cmd]);
            assert_ne!(code, 0, "command {cmd} should fail");
            assert!(out.is_empty());
            assert!(
                err.contains("UNIMPLEMENTED"),
                "command {cmd} stderr was: {err}"
            );
        }
    }

    #[test]
    fn unknown_command_fails_explicitly() {
        let (code, _out, err) = run(&["not-a-real-cmd"]);
        assert_ne!(code, 0);
        assert!(err.contains("unknown command"));
    }
}
