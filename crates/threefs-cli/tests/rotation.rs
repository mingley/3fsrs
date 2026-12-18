//! Each command reopens the on-disk route in a separate process.

use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

struct Cluster(PathBuf);

impl Drop for Cluster {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn rotations_fence_retries_and_follow_the_current_tail() {
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("rotation-cli-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let cluster = Cluster(root);
    let store = cluster.0.join("chain");
    let run = |command: &str, input: &[u8], expected: Result<&[u8], &str>| {
        let mut words = command.split_whitespace();
        let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
            .args(["storage", words.next().unwrap()])
            .arg(&store)
            .args(words)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let output = child.wait_with_output().unwrap();
        match expected {
            Ok(bytes) => {
                assert!(output.status.success(), "{command}: {output:?}");
                assert!(output.stderr.is_empty(), "{command}: {output:?}");
                assert_eq!(output.stdout, bytes, "{command}");
            }
            Err(code) => {
                assert_eq!(output.status.code(), Some(2), "{command}: {output:?}");
                assert!(output.stdout.is_empty(), "{command}");
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(code),
                    "{command}: {output:?}"
                );
            }
        }
    };

    let write = "write key 7 1 1 0";
    let data = b"original\x00\xff";
    run(write, data, Ok(b"version=1\n"));
    run("route", b"", Ok(b"epoch=1 head=1 middle=2 tail=3\n"));
    run("rotate 2", b"", Err("VERSION_MISMATCH"));
    let rotated = b"epoch=2 head=2 middle=3 tail=1\n";
    run("rotate 1", b"", Ok(rotated));
    // A retry after a lost rotation reply must not advance the epoch again.
    run("rotate 1", b"", Err("VERSION_MISMATCH"));
    run("route", b"", Ok(rotated));
    run(write, data, Ok(b"version=1\n"));
    run(write, b"conflict", Err("VERSION_MISMATCH"));

    run("resync 1", b"", Err("INVALID_ARGUMENT"));
    fs::rename(store.join("3"), cluster.0.join("old-tail")).unwrap();
    run("resync 3", b"", Ok(b"installed=1\n"));
    for node in 1..=3 {
        run(&format!("read key {node}"), b"", Ok(data));
    }
    run("truncate key 7 1 2 4", b"", Ok(b"version=2\n"));
    run("rotate 2", b"", Ok(b"epoch=3 head=3 middle=1 tail=2\n"));
    run("read key 2", b"", Ok(b"orig"));
    run("verify", b"", Ok(b"verified=1\n"));
}
