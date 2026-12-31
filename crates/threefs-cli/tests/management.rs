use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use threefs_core::{NodeId, RoutingInfoVersion};
use threefs_mgmtd::{FileStore, RoutingInfo, Store};
use threefs_net::{CertificateAuthority, Identity, Role, TcpServer};
use threefs_proto::services::{GetRoutingInfo, RoutingInfo as Reply, RpcRequest};

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("mgmtd-{}-{serial}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn cli(op: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_threefs"));
    cmd.args(["mgmtd", op])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

fn apply(dir: &Path, input: &[u8]) -> Output {
    let mut child = cli("apply").arg(dir).stdin(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

fn success(output: Output) -> Vec<u8> {
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty());
    output.stdout
}

fn failure(output: Output, code: &str) {
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(code),
        "{output:?}"
    );
}

struct Daemon(Child);

impl Daemon {
    fn start(dir: &Path) -> (Self, SocketAddr) {
        let mut server = Self(cli("serve").arg(dir).arg("127.0.0.1:0").spawn().unwrap());
        let stdout = server.0.stdout.take().unwrap();
        let (ready, wait) = mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            let _ = ready.send(line);
        });
        let line = wait
            .recv_timeout(Duration::from_secs(10))
            .expect("startup timeout");
        let addr: SocketAddr = line
            .trim()
            .strip_prefix("listening ")
            .unwrap()
            .parse()
            .unwrap();
        assert!(addr.ip().is_loopback());
        assert_ne!(addr.port(), 0);
        (server, addr)
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // Also clean up if the test panics while the server is live.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn routing(addr: SocketAddr) -> RoutingInfo {
    let bytes = success(cli("routing").arg(addr.to_string()).output().unwrap());
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn exclusive_offline_updates_survive_daemon_kill_and_restart() {
    let dir = Directory::new();
    let (server, addr) = Daemon::start(&dir.0);
    assert_eq!(routing(addr), RoutingInfo::default());
    failure(apply(&dir.0, br#"{"Register":7}"#), "UNAVAILABLE");
    drop(server);

    assert_eq!(success(apply(&dir.0, br#"{"Register":7}"#)), b"version=1\n");
    let (server, addr) = Daemon::start(&dir.0);
    let registered = routing(addr);
    assert_eq!(registered.version, RoutingInfoVersion(1));
    assert!(registered.nodes[&NodeId(7)].online);
    drop(server);

    let (server, addr) = Daemon::start(&dir.0);
    assert_eq!(routing(addr), registered);
    drop(server);
    assert_eq!(FileStore::open(&dir.0).unwrap().load().unwrap().epoch, 4);
}

#[test]
fn bad_commands_addresses_and_unrelated_files_are_rejected_before_election() {
    let dir = Directory::new();
    let missing = dir.0.join("new");
    failure(
        apply(&missing, br#"{"Register":7} {"Timeout":7}"#),
        "INVALID_ARGUMENT",
    );
    failure(apply(&missing, &[b' '; 65537]), "INVALID_ARGUMENT");
    failure(
        cli("serve")
            .arg(&missing)
            .arg("192.0.2.1:0")
            .output()
            .unwrap(),
        "INVALID_ARGUMENT",
    );
    failure(
        cli("routing").arg("[::]:1").output().unwrap(),
        "INVALID_ARGUMENT",
    );
    assert!(!missing.exists());

    let unrelated = dir.0.join(".mgmtd.pending");
    fs::write(&unrelated, b"keep").unwrap();
    failure(apply(&dir.0, br#"{"Register":7}"#), "INVALID_ARGUMENT");
    assert_eq!(fs::read(&unrelated).unwrap(), b"keep");
    assert!(!dir.0.join("mgmtd.lock").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routing_rejects_a_valid_snapshot_with_the_wrong_envelope_version() {
    let server = TcpServer::bind("127.0.0.1:0".parse().unwrap(), |packet| async move {
        GetRoutingInfo::encode_response(
            &packet,
            Ok(Reply {
                version: RoutingInfoVersion(99),
                snapshot: serde_json::to_vec(&RoutingInfo::default()).unwrap().into(),
            }),
        )
    })
    .await
    .unwrap();
    let output = cli("routing")
        .arg(server.local_addr().to_string())
        .output()
        .unwrap();
    failure(output, "VERSION_MISMATCH");
}

#[test]
fn a_configured_certificate_also_protects_the_development_server() {
    let dir = Directory::new();
    let authority = CertificateAuthority::create(&dir.0.join("authority")).unwrap();
    let certificate = |role| {
        let node = NodeId(1);
        let path = dir.0.join(format!("{role:?}"));
        authority.issue(Identity { role, node }, 1, &path).unwrap();
        path
    };
    let data = dir.0.join("data");
    fs::create_dir(&data).unwrap();
    let mut server = cli("serve")
        .args([data.to_str().unwrap(), "127.0.0.1:0"])
        .env("THREEFS_CERTIFICATE_DIR", certificate(Role::Manager))
        .spawn()
        .unwrap();
    let mut line = String::new();
    let output = server.stdout.as_mut().unwrap();
    BufReader::new(output).read_line(&mut line).unwrap();
    let addr = line.trim().strip_prefix("listening ").unwrap();
    let stranger = cli("routing").arg(addr).output().unwrap();
    let known = cli("routing")
        .arg(addr)
        .env("THREEFS_CERTIFICATE_DIR", certificate(Role::Client))
        .output()
        .unwrap();
    server.kill().unwrap();
    server.wait().unwrap();
    failure(stranger, "PERMISSION_DENIED");
    success(known);
}
