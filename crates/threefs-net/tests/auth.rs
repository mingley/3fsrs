//! Certificates on real sockets: who gets through, what the network can see
//! or change, and what happens to open connections when the files change.

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{
    CertificateAuthority, Identity, Protection, Role, Security, ServerLimits, TcpServer,
    TcpTransport, Transport,
};
use threefs_proto::services::{Mutate, ReadChunks, RpcRequest};
use threefs_proto::{MAX_PAYLOAD_LEN, MessagePacket, ServiceId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;

const SERVER: Identity = Identity {
    role: Role::Storage,
    node: NodeId(7),
};
const USER: Identity = Identity {
    role: Role::Client,
    node: NodeId(3),
};
const RECHECK: Duration = Duration::from_millis(20);
const PATIENCE: Duration = Duration::from_secs(10);
const BOTH: [Protection; 2] = [Protection::Encrypted, Protection::Handshake];

/// One authority with the directories it issued, removed at the end.
struct Cluster {
    dir: PathBuf,
    authority: CertificateAuthority,
}

impl Cluster {
    fn new() -> Result<Self> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let unique = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("threefs-auth-{}-{unique}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&dir);
        let authority = CertificateAuthority::create(&dir.join("ca"))?;
        Ok(Self { dir, authority })
    }

    fn path(&self, identity: Identity) -> PathBuf {
        self.dir.join(identity.to_string())
    }

    fn security(&self, identity: Identity, protection: Protection) -> Result<Security> {
        let path = self.path(identity);
        self.authority.issue(identity, 1, &path)?;
        Security::open_with(&path, protection, RECHECK)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Echo the payload, with the caller appended.
async fn serve(security: &Security) -> Result<TcpServer> {
    TcpServer::bind_secure(
        ([127, 0, 0, 1], 0).into(),
        ServerLimits::default(),
        security,
        |caller, packet| async move {
            let mut payload = packet.payload.bytes().to_vec();
            payload.extend(caller.map(|id| id.to_string()).unwrap_or_default().bytes());
            Ok(packet.response(payload))
        },
    )
    .await
}

async fn connect(security: &Security, addr: SocketAddr) -> Result<TcpTransport> {
    TcpTransport::connect_secure(security, USER.node, SERVER.node, true, SERVER.role, addr, 1).await
}

fn read(payload: impl Into<bytes::Bytes>) -> MessagePacket {
    MessagePacket::request(ServiceId::Storage, ReadChunks::METHOD_ID, 1, payload)
}

fn assert_denied<T>(result: Result<T>) {
    let code = result.map(drop).unwrap_err().code();
    assert_eq!(code, StatusCode::PermissionDenied);
}

#[tokio::test]
async fn allowed_calls_pass_and_others_do_not() -> Result<()> {
    let cluster = Cluster::new()?;
    for protection in BOTH {
        let server = serve(&cluster.security(SERVER, protection)?).await?;
        let user = cluster.security(USER, protection)?;
        let link = connect(&user, server.local_addr()).await?;
        let reply = link.call(SERVER.node, read("hello ")).await?;
        assert_eq!(&reply.payload.bytes()[..], b"hello client 3");
        let peer_only = MessagePacket::request(ServiceId::Storage, 100, 1, "");
        assert_denied(link.call(SERVER.node, peer_only).await);
        let admin_only = MessagePacket::request(ServiceId::Mgmtd, Mutate::METHOD_ID, 1, "");
        assert_denied(link.call(SERVER.node, admin_only).await);
        // The refusals did not cost the connection.
        link.call(SERVER.node, read("")).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn frames_of_every_size_survive_encryption() -> Result<()> {
    let cluster = Cluster::new()?;
    let server = serve(&cluster.security(SERVER, Protection::Encrypted)?).await?;
    let user = cluster.security(USER, Protection::Encrypted)?;
    let link = connect(&user, server.local_addr()).await?;
    let mut calls = JoinSet::new();
    let sizes = [0, 1, 4096, 16_384, 16_385, 65_536, 300_000, 1 << 20];
    let sizes = sizes.into_iter().cycle().take(64);
    for (seed, len) in sizes.chain([MAX_PAYLOAD_LEN - 8]).enumerate() {
        let link = link.clone();
        calls.spawn(async move {
            let sent: Vec<u8> = (0..len).map(|i| (i * 31 + i / 251 + seed) as u8).collect();
            let reply = link.call(SERVER.node, read(sent.clone())).await?;
            let same = reply.payload.bytes().strip_suffix(b"client 3") == Some(&sent[..]);
            assert!(same, "{len} bytes");
            Ok::<_, ThreeFsError>(())
        });
    }
    while let Some(call) = timeout(PATIENCE, calls.join_next()).await.unwrap() {
        call.unwrap()?;
    }
    Ok(())
}

#[tokio::test]
async fn neither_side_accepts_the_wrong_peer() -> Result<()> {
    let (cluster, other) = (Cluster::new()?, Cluster::new()?);
    let encrypted = Protection::Encrypted;
    let server = serve(&cluster.security(SERVER, encrypted)?).await?;
    let addr = server.local_addr();
    let user = cluster.security(USER, encrypted)?;
    // Certificates of another cluster.
    assert_denied(connect(&other.security(USER, encrypted)?, addr).await);
    let impostor = serve(&other.security(SERVER, encrypted)?).await?;
    assert_denied(connect(&user, impostor.local_addr()).await);
    // The right cluster, but another node or role.
    let reach = |node, named, role| {
        TcpTransport::connect_secure(&user, USER.node, NodeId(node), named, role, addr, 1)
    };
    assert_denied(reach(8, true, Role::Storage).await);
    assert_denied(reach(7, true, Role::Manager).await);
    assert_denied(reach(7, false, Role::Manager).await);
    reach(0, false, Role::Storage).await?;
    // A client certificate does not make a server.
    let fake = serve(&user).await?;
    assert_denied(connect(&user, fake.local_addr()).await);
    // Neither side can lower the protection of the other.
    assert_denied(connect(&cluster.security(USER, Protection::Handshake)?, addr).await);
    // No certificate at all, in either direction.
    assert_denied(TcpTransport::connect(USER.node, SERVER.node, addr).await);
    let open = serve(&Security::trusted_network()).await?;
    let secured = timeout(PATIENCE, connect(&user, open.local_addr())).await;
    assert!(secured.unwrap().is_err());
    // Strangers that say nothing keep nobody else out.
    let _silent = TcpStream::connect(addr).await?;
    connect(&user, addr).await?;
    Ok(())
}

#[tokio::test]
async fn a_low_protocol_number_changes_no_permission() -> Result<()> {
    let cluster = Cluster::new()?;
    for protection in BOTH {
        for (one, two) in [(1, 2), (2, 1), (1, 1)] {
            let server = serve(&cluster.security(SERVER, protection)?.speaking(one)).await?;
            let user = cluster.security(USER, protection)?.speaking(two);
            let link = connect(&user, server.local_addr()).await?;
            assert_eq!(link.protocol(), 1);
            link.call(SERVER.node, read("")).await?;
            let admin_only = MessagePacket::request(ServiceId::Mgmtd, Mutate::METHOD_ID, 1, "");
            assert_denied(link.call(SERVER.node, admin_only).await);
        }
    }
    Ok(())
}

/// Callers retry elsewhere after `Unavailable` only.
#[tokio::test]
async fn a_lost_connection_looks_the_same_with_and_without_encryption() -> Result<()> {
    let cluster = Cluster::new()?;
    for protection in BOTH {
        let security = cluster.security(SERVER, protection)?;
        let addr = ([127, 0, 0, 1], 0).into();
        let limits = ServerLimits::default();
        let stuck = |_: Option<Identity>, _| std::future::pending();
        let server = TcpServer::bind_secure(addr, limits, &security, stuck).await?;
        let user = cluster.security(USER, protection)?;
        let link = connect(&user, server.local_addr()).await?;
        let call = link.call(SERVER.node, read(""));
        let stop = async {
            tokio::time::sleep(RECHECK).await;
            drop(server);
        };
        let (reply, ()) = tokio::join!(call, stop);
        assert_eq!(reply.unwrap_err().code(), StatusCode::Unavailable);
    }
    Ok(())
}

/// Forwards one connection, records it, and can damage what the server sends.
async fn tap(target: SocketAddr) -> Result<(SocketAddr, Arc<Mutex<Vec<u8>>>, Arc<AtomicBool>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let damage = Arc::new(AtomicBool::new(false));
    let (record, harm) = (Arc::clone(&seen), Arc::clone(&damage));
    tokio::spawn(async move {
        let (client, _) = listener.accept().await?;
        let server = TcpStream::connect(target).await?;
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.into_split();
        let mut up = vec![0; 4096];
        let mut down = vec![0; 4096];
        loop {
            tokio::select! {
                n = from_client.read(&mut up) => match n? {
                    0 => break,
                    n => {
                        record.lock().unwrap().extend_from_slice(&up[..n]);
                        to_server.write_all(&up[..n]).await?;
                    }
                },
                n = from_server.read(&mut down) => match n? {
                    0 => break,
                    n => {
                        record.lock().unwrap().extend_from_slice(&down[..n]);
                        if harm.load(Ordering::SeqCst) {
                            down[n - 1] ^= 1;
                        }
                        to_client.write_all(&down[..n]).await?;
                    }
                },
            }
        }
        std::io::Result::Ok(())
    });
    Ok((addr, seen, damage))
}

#[tokio::test]
async fn the_network_sees_and_changes_nothing_when_encrypted() -> Result<()> {
    const MARK: &[u8] = b"the quick brown fox jumps over the lazy dog";
    let cluster = Cluster::new()?;
    for protection in BOTH {
        let server = serve(&cluster.security(SERVER, protection)?).await?;
        let user = cluster.security(USER, protection)?;
        let (addr, seen, damage) = tap(server.local_addr()).await?;
        let link = connect(&user, addr).await?;
        link.call(SERVER.node, read(MARK)).await?;
        let visible = seen.lock().unwrap().windows(MARK.len()).any(|w| w == MARK);
        assert_eq!(visible, protection == Protection::Handshake);
        damage.store(true, Ordering::SeqCst);
        assert!(link.call(SERVER.node, read(MARK)).await.is_err());
    }
    Ok(())
}

async fn closes(link: &TcpTransport) {
    timeout(PATIENCE, async {
        while link.is_connected() {
            tokio::time::sleep(RECHECK / 4).await;
        }
    })
    .await
    .expect("connection stays open");
}

#[tokio::test]
async fn revoking_closes_open_connections() -> Result<()> {
    let cluster = Cluster::new()?;
    let bystander = Identity {
        node: NodeId(4),
        ..USER
    };
    for protection in BOTH {
        let server = serve(&cluster.security(SERVER, protection)?).await?;
        let addr = server.local_addr();
        let user = cluster.security(USER, protection)?;
        let link = connect(&user, addr).await?;
        let other = connect(&cluster.security(bystander, protection)?, addr).await?;
        let stolen = cluster.path(USER).join("cert.pem");
        assert_eq!(cluster.authority.revoke(&stolen)?, USER);
        let list = cluster.dir.join("ca/crl.pem");
        fs::copy(&list, cluster.path(SERVER).join("crl.pem"))?;
        closes(&link).await;
        assert_denied(connect(&user, addr).await);
        other.call(SERVER.node, read("")).await?;
        // The same client gets a new certificate and goes on.
        let renewed = cluster.security(USER, protection)?;
        connect(&renewed, addr).await?;
    }
    Ok(())
}

#[tokio::test]
async fn certificates_change_without_a_restart() -> Result<()> {
    let cluster = Cluster::new()?;
    let server_security = cluster.security(SERVER, Protection::Encrypted)?;
    let server = serve(&server_security).await?;
    let addr = server.local_addr();
    let user = cluster.security(USER, Protection::Encrypted)?;
    let link = connect(&user, addr).await?;

    // A damaged file changes nothing.
    let path = cluster.path(USER);
    fs::write(path.join("cert.pem"), "garbage")?;
    tokio::time::sleep(3 * RECHECK).await;
    connect(&user, addr).await?;
    // Nor does a certificate for somebody else.
    let admin = Identity {
        role: Role::Admin,
        ..USER
    };
    cluster.security(admin, Protection::Encrypted)?;
    for file in ["key.pem", "cert.pem"] {
        fs::copy(cluster.path(admin).join(file), path.join(file))?;
    }
    tokio::time::sleep(3 * RECHECK).await;
    let reply = connect(&user, addr).await?;
    let reply = reply.call(SERVER.node, read("")).await?;
    assert_eq!(&reply.payload.bytes()[..], b"client 3");

    // Renew both sides, then revoke what they used before.
    let old = [USER, SERVER].map(|id| {
        let copy = cluster.dir.join(format!("old {id}"));
        (cluster.path(id).join("cert.pem"), copy)
    });
    fs::remove_dir_all(&path)?;
    cluster.authority.issue(USER, 1, &path)?;
    tokio::time::sleep(3 * RECHECK).await;
    let current = connect(&user, addr).await?;
    fs::copy(&old[0].0, &old[0].1)?;
    fs::copy(&old[1].0, &old[1].1)?;
    cluster.authority.issue(SERVER, 1, &cluster.path(SERVER))?;
    cluster.authority.issue(USER, 1, &path)?;
    tokio::time::sleep(3 * RECHECK).await;
    assert!(link.is_connected() && current.is_connected());
    for (_, certificate) in &old {
        cluster.authority.revoke(certificate)?;
    }
    for id in [USER, SERVER] {
        let list = cluster.dir.join("ca/crl.pem");
        fs::copy(list, cluster.path(id).join("crl.pem"))?;
    }
    closes(&current).await;
    let link = connect(&user, addr).await?;
    link.call(SERVER.node, read("")).await?;
    Ok(())
}

#[test]
fn careless_files_are_refused() -> Result<()> {
    let cluster = Cluster::new()?;
    let path = cluster.path(USER);
    cluster.security(USER, Protection::Encrypted)?;
    let key = path.join("key.pem");
    assert_eq!(fs::metadata(&key)?.permissions().mode() & 0o777, 0o600);
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644))?;
    assert_denied(Security::open(&path, Protection::Encrypted).map(drop));
    // An authority is never replaced, nor a directory given to another node.
    assert!(CertificateAuthority::create(&cluster.dir.join("ca")).is_err());
    assert!(cluster.authority.issue(SERVER, 1, &path).is_err());
    let other = Cluster::new()?;
    assert!(other.authority.revoke(&path.join("cert.pem")).is_err());
    // It can be opened again, and then continues.
    let authority = CertificateAuthority::open(&cluster.dir.join("ca"))?;
    authority.issue(USER, 1, &path)?;
    Security::open(&path, Protection::Encrypted)?;
    Ok(())
}
