//! Each call runs in a fresh process with an independent Tokio runtime.

use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

struct Store(PathBuf);

impl Store {
    fn new(name: &str) -> Self {
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("chain-cli-{name}-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        Self(root)
    }

    fn invoke(&self, command: &str, data: &[u8]) -> Output {
        let mut words = command.split_whitespace();
        let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
            .args(["storage", words.next().unwrap()])
            .arg(self.0.join("local"))
            .args(words)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(data).unwrap();
        child.wait_with_output().unwrap()
    }

    fn ok(&self, command: &str, data: &[u8], expected: &[u8]) {
        let output = self.invoke(command, data);
        assert!(output.status.success(), "{command}: {output:?}");
        assert_eq!(output.stdout, expected, "{command}");
        assert!(output.stderr.is_empty());
    }

    fn fails(&self, command: &str, code: &str) {
        let output = self.invoke(command, &[]);
        assert_eq!(output.status.code(), Some(2), "{command}");
        assert!(output.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(code),
            "{command}: {output:?}"
        );
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn separate_processes_share_one_recoverable_chain() {
    let store = Store::new("retry");
    let write = "write key 7 3 1 2";
    for _ in 0..2 {
        store.ok(write, b"a\0\xff", b"version=1\n");
    }
    store.fails("truncate key 7 3 1 5", "VERSION_MISMATCH");
    for node in 1..=3 {
        store.ok(&format!("read key {node}"), b"", b"\0\0a\0\xff");
    }
    store.ok("recover key", b"", b"");
    store.ok("truncate key 7 3 2 3", b"", b"version=2\n");
    store.ok("extend key 7 3 3 4", b"", b"version=3\n");
    store.ok("read key 2", b"", b"\0\0a\0");
    store.ok("remove key 7 3 4", b"", b"version=4\n");
    store.fails("read key 3", "NOT_FOUND");
    store.ok("verify", b"", b"verified=1\n");
    store.ok("write live 7 3 5 0", b"survives", b"version=1\n");

    // Simulate losing an entire member while the chain is stopped.
    let local = store.0.join("local");
    fs::rename(local.join("2"), store.0.join("lost")).unwrap();
    store.fails("read live 2", "UNAVAILABLE");
    assert!(!local.join("2").exists());
    store.ok("resync 2", b"", b"installed=2\n");
    store.ok("resync 2", b"", b"installed=0\n");
    store.ok("read live 2", b"", b"survives");
    store.ok("remove key 7 3 4", b"", b"version=4\n");
    store.ok("verify", b"", b"verified=2\n");

    fs::rename(local.join("3"), store.0.join("tail")).unwrap();
    store.fails("read live 1", "UNAVAILABLE");
    store.fails("resync 3", "INVALID_ARGUMENT");
    assert!(!local.join("3").exists());
}

#[test]
fn interrupted_repair_blocks_ordinary_operations() {
    let store = Store::new("barrier");
    store.ok("write k 1 1 1 0", b"data", b"version=1\n");
    let local = store.0.join("local");
    let lock = File::options()
        .read(true)
        .write(true)
        .open(local.join("chain.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    store.fails("read k 1", "UNAVAILABLE");
    lock.unlock().unwrap();
    File::create_new(local.join("repair-1")).unwrap();
    store.fails("read k 1", "UNAVAILABLE");
    store.fails("resync 2", "UNAVAILABLE");
    store.ok("resync 1", b"", b"installed=0\n");
    store.ok("read k 1", b"", b"data");
    assert!(!local.join("repair-1").exists());
}

#[test]
fn refuses_to_initialize_unrelated_paths_or_follow_member_links() {
    let store = Store::new("links");
    let local = store.0.join("local");
    fs::create_dir(&local).unwrap();
    fs::write(local.join("keep"), b"unchanged").unwrap();
    store.fails("write k 1 1 1 0", "INVALID_ARGUMENT");
    assert_eq!(fs::read(local.join("keep")).unwrap(), b"unchanged");
    fs::rename(&local, store.0.join("unrelated")).unwrap();
    store.ok("write k 1 1 1 0", b"x", b"version=1\n");
    fs::rename(local.join("1"), store.0.join("disk")).unwrap();
    symlink(store.0.join("disk"), local.join("1")).unwrap();
    store.fails("read k 1", "INVALID_ARGUMENT");
    store.fails("resync 1", "INVALID_ARGUMENT");
}

#[test]
fn startup_finishes_all_valid_prefixes_before_serving_other_keys() {
    use threefs_chunk::{ChunkEngine, EngineConfig};
    use threefs_core::{ChunkId, ChunkVer};

    let store = Store::new("pending");
    let disk = |id: u8| {
        ChunkEngine::open_with_config(
            &store.0.join("local").join(id.to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 256,
            },
        )
        .unwrap()
    };
    for key in ["first", "second", "third", "fourth"] {
        store.ok(
            &format!("write {key} 1 1 1 0"),
            key.as_bytes(),
            b"version=1\n",
        );
    }

    // Recreate every nonempty interrupted prefix with actual WAL records.
    // Each new key has a durable intent at the head. Advance some farther.
    for (index, name) in ["first", "second", "third", "fourth"]
        .into_iter()
        .enumerate()
    {
        let id = ChunkId::new(name.as_bytes());
        for node in 1..=3 {
            let engine = disk(node);
            let data = engine.get(&id).unwrap().read().unwrap();
            if (node == 3 && index >= 2) || (node == 2 && index == 3) {
                continue;
            }
            engine.remove(&id).unwrap();
            if node == 1 || (node == 2 && index >= 1) {
                engine.stage(id.clone(), ChunkVer(1), &data).unwrap();
            }
        }
    }
    // Invalid ranges must not finish any pending write by opening the chain.
    store.fails("read first 3 0 0", "INVALID_ARGUMENT");
    store.fails("readv 3 first 0 1 second 0 0", "INVALID_ARGUMENT");
    assert!(disk(1).pending(&ChunkId::new(b"first")).is_some());
    store.fails("resync 1", "TRANSACTION_CONFLICT");
    store.ok("read first 3", b"", b"first");
    for node in 1..=3 {
        assert!(disk(node).handle_uncommitted_chunks(&[]).is_empty());
    }
    store.ok("verify", b"", b"verified=4\n");
    store.ok("write third 1 1 1 0", b"third", b"version=1\n");

    // A dirty middle without a head intent cannot be explained by any
    // valid prefix and must never be discarded or silently published.
    let id = ChunkId::new(b"third");
    {
        let engine = disk(2);
        let data = engine.get(&id).unwrap().read().unwrap();
        engine.stage(id.clone(), ChunkVer(2), &data).unwrap();
    }
    store.fails("read first 3", "TRANSACTION_CONFLICT");
    assert!(disk(2).pending(&id).is_some());
}

#[test]
fn ranges_and_framed_batches_follow_rotations() {
    let store = Store::new("ranges");
    let bytes: Vec<_> = (0..=255).collect();
    store.ok("write bin 1 1 1 0", &bytes, b"version=1\n");
    store.ok("write gone 1 2 1 0", b"x", b"version=1\n");
    store.ok("remove gone 1 2 2", b"", b"version=2\n");
    store.ok("read bin 1 254 99", b"", &[254, 255]);
    store.ok("read bin 3 256 1", b"", b"");
    store.fails("read gone 2 0 1", "NOT_FOUND");
    store.ok("readv 2 bin 0 2", b"", b"\0\0\0\x02\0\x01");
    let expected = [
        b"\0\0\0\x03\xfd\xfe\xff".as_slice(),
        b"\xff\xff\xff\xff",
        b"\0\0\x01\0",
        &bytes,
        b"\0\0\0\0",
        b"\xff\xff\xff\xff",
        b"\0\0\0\x03\xfd\xfe\xff",
    ]
    .concat();
    let ranges = "bin 253 6 missing 0 1 bin 0 256 bin 999 1 gone 0 1 bin 253 6";
    store.ok(&format!("readv 3 {ranges}"), b"", &expected);
    store.ok("rotate 1", b"", b"epoch=2 head=2 middle=3 tail=1\n");
    store.ok(&format!("readv 1 {ranges}"), b"", &expected);
    store.ok("read bin 2 0 256", b"", &bytes);
    store.ok("read bin 1", b"", &bytes);
}

#[test]
fn malformed_ranges_fail_before_open() {
    use threefs_storage::{MAX_BATCH_READS, MAX_VALUE};
    let store = Store::new("bad-ranges");
    for command in [
        "read k 1 0",
        "read k 1 0 0",
        "read k 1 -1 1",
        "read k 3 0 4294967296",
        "readv 1",
        "readv 4 k 0 1",
        "readv 1 k 0 1 k 0",
        "readv 2 k 0 1 k 0 0",
        &format!("read k 2 {} 1", MAX_VALUE + 1),
        &format!("readv 2 k 0 {MAX_VALUE} k 0 1"),
        &format!("readv 1{}", " k 0 1".repeat(MAX_BATCH_READS + 1)),
    ] {
        store.fails(command, "INVALID_ARGUMENT");
    }
    store.fails("readv 3 k 0 1", "NOT_FOUND");
    assert!(!store.0.join("local").exists());
}
