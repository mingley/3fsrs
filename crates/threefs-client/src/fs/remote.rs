use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_mgmtd::ManagerClient;
use threefs_net::{Clock, Role, Security, TcpTransport, Transport};
use threefs_proto::services::*;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;

use super::spread::{Backup, Readers};
use crate::codec::invalid;

/// Limit for one attempt. The client repeats it, on a new connection.
const ATTEMPT: Duration = Duration::from_secs(10);
const CONNECT: Duration = Duration::from_secs(3);
/// A read that a backup does not answer by then goes to the primary.
const READ: Duration = Duration::from_secs(1);

/// The only group of metadata servers in a cluster.
const GROUP: u64 = 1;

struct Link {
    transport: Option<TcpTransport>,
    servers: Vec<(NodeId, SocketAddr)>,
    /// Number of connections made, to tell a new one from the one that failed.
    generation: u64,
    server: usize,
}

/// A metadata service behind TCP. Connects on demand, and turns to the next
/// server when one fails. The servers have to be copies of one store.
///
/// If the managers know the servers, backups answer some of the reads. These
/// are as fresh as from the primary.
pub struct RemoteMeta {
    local: NodeId,
    /// Know which server is primary, if the list is not fixed.
    managers: Option<Arc<ManagerClient>>,
    security: Security,
    link: Mutex<Link>,
    next_id: AtomicU64,
    readers: Arc<Readers>,
}

impl RemoteMeta {
    pub fn new(local: NodeId, servers: Vec<(NodeId, SocketAddr)>) -> Result<Self> {
        if servers.is_empty() {
            return Err(invalid("no metadata server given"));
        }
        Ok(Self::start(local, servers, None))
    }

    /// Follow the primary that the managers have on record.
    pub fn managed(local: NodeId, managers: Arc<ManagerClient>) -> Self {
        Self::start(local, Vec::new(), Some(managers))
    }

    fn start(
        local: NodeId,
        servers: Vec<(NodeId, SocketAddr)>,
        managers: Option<Arc<ManagerClient>>,
    ) -> Self {
        Self {
            local,
            managers,
            security: Security::trusted_network(),
            link: Mutex::new(Link {
                transport: None,
                servers,
                generation: 0,
                server: 0,
            }),
            next_id: AtomicU64::new(1),
            readers: Arc::default(),
        }
    }

    /// Show this certificate, and demand one that names the metadata server.
    #[must_use]
    pub fn with_security(mut self, security: Security) -> Self {
        self.security = security;
        self
    }

    /// Reads that a backup answered in place of the primary.
    #[must_use]
    pub fn spread_reads(&self) -> u64 {
        self.readers.spread.load(Ordering::Relaxed)
    }

    /// The active servers, the primary first.
    async fn active(managers: &ManagerClient) -> Result<Vec<(NodeId, SocketAddr)>> {
        let view = managers.group(GROUP, ATTEMPT).await?.ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, "the cluster has no metadata servers")
        })?;
        let mut members = view.members;
        members.sort_by_key(|member| member.node != view.primary);
        let servers = members.into_iter().map(|member| {
            let addr = member.addr.parse();
            let addr = addr.map_err(|_| invalid("metadata server without a numeric address"))?;
            Ok((member.node, addr))
        });
        servers.collect()
    }

    async fn connection(&self) -> Result<(TcpTransport, NodeId, u64)> {
        let mut link = self.link.lock().await;
        if let Some(transport) = &link.transport {
            let (peer, _) = link.servers[link.server];
            return Ok((transport.clone(), peer, link.generation));
        }
        if let Some(managers) = &self.managers {
            // Start with the primary when the record has changed, and else go
            // on with the next server.
            let servers = Self::active(managers).await?;
            if servers != link.servers {
                link.servers = servers;
                link.server = 0;
            }
        }
        let Some(&(peer, addr)) = link.servers.get(link.server) else {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "no active metadata server",
            ));
        };
        let (security, local) = (&self.security, self.local);
        let connect =
            TcpTransport::connect_secure(security, local, peer, true, Role::Meta, addr, 1);
        let connect = timeout(CONNECT, connect).await;
        match connect {
            Ok(Ok(transport)) => {
                link.generation += 1;
                link.transport = Some(transport.clone());
                Ok((transport, peer, link.generation))
            }
            failed => {
                link.server = (link.server + 1) % link.servers.len();
                let reason = match failed {
                    Ok(Err(error)) => error.to_string(),
                    _ => "timeout".into(),
                };
                Err(ThreeFsError::new(
                    StatusCode::Unavailable,
                    format!("cannot connect to metadata server {addr}: {reason}"),
                ))
            }
        }
    }

    /// Connect to all backups that are not connected yet.
    async fn find_backups(
        readers: Arc<Readers>,
        managers: Arc<ManagerClient>,
        security: Security,
        local: NodeId,
    ) {
        // Without news, the known ones remain.
        let Ok(servers) = Self::active(&managers).await else {
            return;
        };
        let Some(&(_, primary)) = servers.first() else {
            return;
        };
        let mut network = CONNECT;
        for _ in 0..3 {
            let start = Instant::now();
            if let Ok(Ok(_)) = timeout(CONNECT, TcpStream::connect(primary)).await {
                network = network.min(start.elapsed());
            }
        }
        let mut backups = Vec::new();
        for (node, addr) in servers.into_iter().skip(1) {
            if let Some(known) = readers.known(node, addr) {
                backups.push(known);
                continue;
            }
            let connect =
                TcpTransport::connect_secure(&security, local, node, true, Role::Meta, addr, 1);
            if let Ok(Ok(transport)) = timeout(CONNECT, connect).await {
                backups.push(Arc::new(Backup {
                    node,
                    addr,
                    transport,
                    load: Default::default(),
                }));
            }
        }
        readers.replace(network, backups);
    }

    /// For requests that change nothing.
    async fn read<R: RpcRequest + Sync>(&self, request: R) -> Result<R::Response> {
        if let Some(managers) = &self.managers
            && self.readers.is_due()
        {
            tokio::spawn(Self::find_backups(
                Arc::clone(&self.readers),
                Arc::clone(managers),
                self.security.clone(),
                self.local,
            ));
        }
        if let Some(backup) = self.readers.pick() {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let transport = &backup.transport;
            let mut packet = request.encode_request_for(transport.protocol(), id)?;
            packet.header.deadline_micros = transport.now_micros() + READ.as_micros() as u64;
            let waiting = backup.load.begin();
            let result = transport.call(backup.node, packet).await;
            let result = result.and_then(|reply| R::decode_response(id, &reply));
            match result {
                Err(error) if lost(&error) => self.readers.drop_backup(&backup),
                result => {
                    waiting.answered();
                    self.readers.spread.fetch_add(1, Ordering::Relaxed);
                    return result;
                }
            }
        }
        let waiting = self.readers.primary.begin();
        let result = self.call(request).await;
        if !result.as_ref().is_err_and(lost) {
            self.readers.primary_answered(waiting);
        }
        result
    }

    async fn call<R: RpcRequest + Sync>(&self, request: R) -> Result<R::Response> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (transport, peer, generation) = self.connection().await?;
        let mut packet = request.encode_request_for(transport.protocol(), id)?;
        packet.header.deadline_micros = transport.now_micros() + ATTEMPT.as_micros() as u64;
        let result = transport.call(peer, packet).await;
        let result = result.and_then(|reply| R::decode_response(id, &reply));
        if let Err(error) = &result
            && lost(error)
        {
            // Calls in flight keep the old connection until they are done.
            let mut link = self.link.lock().await;
            if link.generation == generation && link.transport.take().is_some() {
                link.server = (link.server + 1) % link.servers.len();
            }
        }
        result
    }
}

/// Whether another server may still answer.
fn lost(error: &ThreeFsError) -> bool {
    matches!(
        error.code(),
        StatusCode::Unavailable | StatusCode::TimedOut | StatusCode::Internal
    )
}

macro_rules! forward {
    (
        reads: $($read:ident: $query:ident -> $answer:ident),+;
        changes: $($method:ident: $request:ident -> $response:ident),+ $(,)?
    ) => {
        impl MetaService for RemoteMeta {
            $(async fn $read(&self, request: $query) -> Result<$answer> {
                self.read(request).await
            })+

            /// Opening for writing records a session.
            async fn open_file(&self, request: OpenFile) -> Result<OpenedFile> {
                if request.access == Access::Read && !request.truncate && request.session.is_none() {
                    self.read(request).await
                } else {
                    self.call(request).await
                }
            }

            $(async fn $method(&self, request: $request) -> Result<$response> {
                self.call(request).await
            })+
        }
    };
}

forward! {
    reads:
    stat_path: StatPath -> Inode,
    stat_inodes: StatInodes -> InodeBatch,
    list_directory: ListDirectory -> DirectoryPage,
    real_path: RealPath -> AbsolutePath,
    stat_filesystem: StatFilesystem -> FilesystemStats;
    changes:
    create_file: CreateFile -> OpenedFile,
    sync_file: SyncFile -> Inode,
    close_file: CloseFile -> Inode,
    make_directory: MakeDirectory -> Inode,
    make_symlink: MakeSymlink -> Inode,
    make_special: MakeSpecial -> Inode,
    make_link: MakeLink -> Inode,
    remove_entry: RemoveEntry -> MetaDone,
    rename_entry: RenameEntry -> Inode,
    set_attributes: SetAttributes -> Inode,
    lock_directory: LockDirectory -> MetaDone,
    keep_alive: KeepAlive -> Lease,
    prune_sessions: PruneSessions -> MetaDone,
    start_migration: StartMigration -> Migration,
    step_migration: StepMigration -> Inode,
}
