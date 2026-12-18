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
