use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::Result;
use threefs_net::TcpServer;
use threefs_proto::services::MetaService;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use crate::{Collected, FileStorage, MetaStore, TransactionalKv};

/// A metadata daemon. Dropping it closes its connections and stops its
/// background work. Either can only interrupt a transaction as a whole.
pub struct MetaServer {
    server: TcpServer,
    maintenance: JoinHandle<()>,
    last: Arc<Mutex<Option<Result<Collected>>>>,
}

impl MetaServer {
    /// Serve a store on `addr`, and run [`MetaStore::collect`] at this
    /// interval. Needs a Tokio runtime.
    pub async fn start<K: TransactionalKv, S: FileStorage>(
        addr: SocketAddr,
        store: MetaStore<K, S>,
        interval: Duration,
    ) -> Result<Self> {
        let service = store.clone();
        let server = TcpServer::bind(addr, move |packet| {
            let service = service.clone();
            async move { service.dispatch(&packet).await }
        })
        .await?;
        let last = Arc::new(Mutex::new(None));
        let report = Arc::clone(&last);
        let maintenance = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval.max(Duration::from_millis(1)));
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let done = store.collect().await;
                *report.lock().expect("report lock") = Some(done);
            }
        });
        Ok(Self {
            server,
            maintenance,
            last,
        })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    /// Result of the latest background round, once per round.
    #[must_use]
    pub fn take_report(&self) -> Option<Result<Collected>> {
        self.last.lock().expect("report lock").take()
    }
}

impl Drop for MetaServer {
    fn drop(&mut self) {
        self.maintenance.abort();
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use threefs_core::{
        ChainTableId, ChainTableVersion, ClientId, Gid, NodeId, StatusCode, ThreeFsError, Uid,
    };
    use threefs_net::{TcpTransport, Transport};
    use threefs_proto::services::{
        Caller, Layout, ListDirectory, MakeDirectory, PathAt, RemoveEntry, RemoveKind, RpcRequest,
        StatPath,
    };

    use super::*;
    use crate::{FixedChains, LogOptions, NoStorage, PartitionedKv, StoreOptions, SystemClock};

    const SERVER: NodeId = NodeId(1);

    async fn start(root: &std::path::Path) -> (MetaServer, TcpTransport) {
        let kv = PartitionedKv::open(root, 8, LogOptions::default()).unwrap();
        let chains = FixedChains {
            table: ChainTableId(1),
            version: ChainTableVersion(1),
            chains: 3,
        };
        let layout = Layout::template(chains.table, 4096, 1);
        let options = StoreOptions::default();
        let store = MetaStore::open(kv, NoStorage, chains, SystemClock, layout, options)
            .await
            .unwrap();
        let addr = ([127, 0, 0, 1], 0).into();
        let server = MetaServer::start(addr, store, Duration::from_millis(5))
            .await
            .unwrap();
        let client = TcpTransport::connect(NodeId(9), SERVER, server.local_addr())
            .await
            .unwrap();
        (server, client)
    }

    async fn call<R: RpcRequest>(client: &TcpTransport, request: R) -> Result<R::Response> {
        let reply = client.call(SERVER, request.encode_request(1)?).await?;
        R::decode_response(1, &reply)
    }

    #[tokio::test]
    async fn a_restarted_server_keeps_the_tree() {
        let root = std::env::temp_dir().join(format!("3fsrs-meta-server-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let caller = Caller {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
            client: ClientId(1),
            request: 0,
        };
        let stat = |path: &'static str| StatPath {
            caller: caller.clone(),
            path: PathAt::root(path),
            follow: true,
        };
        let (server, client) = start(&root).await;
        for path in ["/a", "/a/b", "/gone"] {
            let request = MakeDirectory {
                caller: caller.clone(),
                path: PathAt::root(path),
                mode: 0o700,
                recursive: false,
                layout: None,
            };
            call(&client, request).await.unwrap();
        }
        let made = call(&client, stat("/a/b")).await.unwrap();
        let remove = RemoveEntry {
            caller: caller.clone(),
            path: PathAt::root("/gone"),
            kind: RemoveKind::Directory,
            expected: None,
        };
        call(&client, remove).await.unwrap();
        let missing = call(&client, stat("/gone")).await;
        assert_eq!(
            missing.map_err(|error: ThreeFsError| error.code()),
            Err(StatusCode::NotFound)
        );
        while server.take_report().is_none() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drop((server, client));

        // The old daemon's tasks release the store once they are cancelled.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (server, client) = start(&root).await;
        assert_eq!(call(&client, stat("/a/b")).await.unwrap(), made);
        let list = ListDirectory {
            caller,
            path: PathAt::root(""),
            after: Bytes::new(),
            limit: 0,
            attributes: false,
        };
        assert_eq!(call(&client, list).await.unwrap().entries.len(), 1);
        drop((server, client));
        std::fs::remove_dir_all(&root).unwrap();
    }
}
