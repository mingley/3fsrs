use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use threefs_chunk::ChunkEngine;
use threefs_core::{ChunkId, ChunkVer, crc32c};

struct Sandbox(PathBuf);

impl Sandbox {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("cli-{}-{serial}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn store(&self) -> PathBuf {
        self.0.join("store")
    }

    fn invoke(&self, op: &str, args: &[&str], input: &[u8]) -> Output {
        let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
            .args(["chunk", op])
            .arg(self.store())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        child.wait_with_output().unwrap()
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn success(result: Output) -> Vec<u8> {
    assert!(result.status.success(), "{result:?}");
    assert!(result.stderr.is_empty(), "{result:?}");
    result.stdout
}

fn failure(result: Output, code: &str) {
    assert!(!result.status.success(), "{result:?}");
    assert!(result.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&result.stderr).contains(code),
        "{result:?}"
    );
}

#[test]
fn binary_round_trip_across_processes_and_version_fencing() {
    let dir = Sandbox::new();
    let data: Vec<u8> = (0..=255).cycle().take(65536).collect();
    success(dir.invoke("put", &["model", "1"], &data));
    failure(dir.invoke("put", &["model", "1"], b""), "VERSION_MISMATCH");
    assert_eq!(success(dir.invoke("get", &["model"], b"")), data);
    success(dir.invoke("put", &["model", "2"], b"\xff\x00"));
    assert_eq!(success(dir.invoke("get", &["model"], b"")), b"\xff\x00");
    success(dir.invoke("remove", &["model"], b""));
    failure(dir.invoke("get", &["model"], b""), "NOT_FOUND");
    assert_eq!(success(dir.invoke("compact", &[], b"")), b"moved=0\n");
    assert_eq!(
        fs::metadata(dir.store().join("extents.bin")).unwrap().len(),
        0
    );
}

#[test]
fn get_never_emits_unverified_bytes() {
    let dir = Sandbox::new();
    fs::create_dir(dir.store()).unwrap();
    success(dir.invoke("put", &["key", "1"], b"good"));
    fs::OpenOptions::new()
        .write(true)
        .open(dir.store().join("extents.bin"))
        .unwrap()
        .write_all(b"bad!")
        .unwrap();
    failure(dir.invoke("get", &["key"], b""), "CHECKSUM_MISMATCH");
}

#[test]
fn list_resumes_across_pages_and_escapes_binary_keys() {
    let dir = Sandbox::new();
    let mut expected = String::from("KEY\tVERSION\tBYTES\tCRC32C\tSTATE\n");
    {
        let engine = ChunkEngine::open(&dir.store()).unwrap();
        for i in 0..70 {
            let key = format!("k{i:02}");
            engine
                .put(ChunkId::new(key.as_bytes()), ChunkVer(1), b"x")
                .unwrap();
            expected.push_str(&format!("{key}\t1\t1\t{:08x}\tcommitted\n", crc32c(b"x")));
        }
        let id = ChunkId::new([b'z', b'\n', 0xff]);
        engine.put(id.clone(), ChunkVer(1), b"x").unwrap();
        engine.stage(id, ChunkVer(2), b"yy").unwrap();
        expected.push_str(&format!(
            "z\\n\\xff\t2\t2\t{:08x}\tpending\n",
            crc32c(b"yy")
        ));
    }
    assert_eq!(success(dir.invoke("list", &[], b"")), expected.as_bytes());
}

#[test]
fn invalid_input_and_non_put_commands_never_create_a_store() {
    let dir = Sandbox::new();
    for op in ["get", "remove"] {
        failure(dir.invoke(op, &["a"], b""), "NOT_FOUND");
    }
    for op in ["list", "compact"] {
        failure(dir.invoke(op, &[], b""), "NOT_FOUND");
    }
    for args in [["", "1"], ["a", "0"], ["a", "-1"], ["a", "4294967296"]] {
        failure(dir.invoke("put", &args, b""), "INVALID_ARGUMENT");
    }
    failure(
        dir.invoke("put", &["a", "1"], &[0; 65537]),
        "INVALID_ARGUMENT",
    );
    assert!(!dir.store().exists());
}

#[test]
fn unrelated_directory_and_linked_files_are_left_alone() {
    let dir = Sandbox::new();
    fs::create_dir(dir.store()).unwrap();
    let other = dir.store().join("other");
    fs::write(&other, b"keep").unwrap();
    failure(dir.invoke("put", &["k", "1"], b""), "NOT_FOUND");
    assert_eq!(fs::read_dir(dir.store()).unwrap().count(), 1);
    std::os::unix::fs::symlink(&other, dir.store().join("metadata.wal")).unwrap();
    failure(dir.invoke("compact", &[], b""), "INVALID_ARGUMENT");
    assert_eq!(fs::read(&other).unwrap(), b"keep");
    assert!(!dir.store().join("extents.bin").exists());
}
