//! A connection to a whole cluster, starting from its managers.

use std::sync::{Arc, Weak};
use std::time::Duration;

use threefs_core::{
    ChainId, ChainTableId, NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError,
};
use threefs_mgmtd::{ManagerClient, RoutingInfo};
use threefs_net::Security;
use threefs_storage::{ClientConfig, ManagedMembership, StorageClient};

use crate::fs::{ChainTables, RemoteMeta};
use crate::networked::NetworkStore;
use crate::stripes::StripeLayouts;

/// How often to look for new chain tables. A file that needs a newer one
/// asks at once.
const REFRESH: Duration = Duration::from_secs(5);
/// Clients have no ID of their own in the cluster.
const CLIENT: NodeId = NodeId(0);

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    /// How long to follow failovers before an operation fails.
    pub retry_for: Duration,
    /// Its certificate also serves for managers and metadata servers.
    pub storage: ClientConfig,
    /// See [`NetworkStore::in_background`].
    pub background: bool,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            retry_for: Duration::from_secs(60),
            storage: ClientConfig::default(),
            background: false,
        }
    }
}

/// Chunk storage of a cluster, and what is needed to find the rest.
#[derive(Clone)]
pub struct Cluster {
    managers: Arc<ManagerClient>,
    security: Security,
    routes: Arc<ManagedMembership>,
    retry_for: Duration,
    store: Arc<NetworkStore<ManagedMembership>>,
    tables: ChainTables,
}

fn install(tables: &ChainTables, routing: &RoutingInfo) {
    for (id, table) in &routing.tables {
        for (version, chains) in &table.previous {
            tables.insert(*id, *version, chains.clone());
        }
        tables.insert(*id, table.version, table.chains.clone());
    }
}

/// Keep the tables current until the last user is gone.
async fn follow(
    managers: Weak<ManagerClient>,
    tables: ChainTables,
    stripes: StripeLayouts,
    mut known: RoutingInfoVersion,
) {
    let wanted = tables.follower();
    let tables = tables.downgrade();
    loop {
        tokio::select! {
            () = tokio::time::sleep(REFRESH) => {}
            () = wanted.notified() => {}
        }
        let (Some(managers), Some(tables)) = (managers.upgrade(), tables.upgrade()) else {
            return;
        };
        // An error only delays news. Whoever waits for it asks again.
        if let Ok(Some(routing)) = managers.routing(known, REFRESH).await {
            install(&tables, &routing);
            stripes.follow(&routing);
            known = routing.version;
        }
    }
}

impl Cluster {
    /// `managers` are addresses of any of them.
    pub async fn connect(managers: Vec<String>, config: ClusterConfig) -> Result<Self> {
        let security = config.storage.security.clone();
        let managers =
            ManagerClient::discover(security, CLIENT, managers, config.retry_for).await?;
        Self::with(Arc::new(managers), config).await
    }

    /// `managers` has to use the certificate in `config` by itself.
    pub async fn with(managers: Arc<ManagerClient>, config: ClusterConfig) -> Result<Self> {
        let tables = ChainTables::default();
        let stripes = StripeLayouts::default();
        let mut version = RoutingInfoVersion(0);
        if let Some(routing) = managers.routing(version, config.retry_for).await? {
            install(&tables, &routing);
            stripes.follow(&routing);
            version = routing.version;
        }
        tokio::spawn(follow(
            Arc::downgrade(&managers),
            tables.clone(),
            stripes.clone(),
            version,
        ));
        let routes = Arc::new(ManagedMembership::new(Arc::clone(&managers)));
        let security = config.storage.security.clone();
        let client = Arc::new(StorageClient::new(Arc::clone(&routes), config.storage)?);
        let store = if config.background {
            NetworkStore::in_background(client, config.retry_for)
        } else {
            NetworkStore::new(client, config.retry_for)
        };
        Ok(Self {
            managers,
            security,
            routes,
            retry_for: config.retry_for,
            store: Arc::new(store.with_stripes(stripes)),
            tables,
        })
    }

    pub fn managers(&self) -> &Arc<ManagerClient> {
        &self.managers
    }

    /// The current routing, as the storage client sees it.
    pub fn routes(&self) -> &Arc<ManagedMembership> {
        &self.routes
    }

    /// For requests to storage servers that no other type here offers.
    pub fn storage(&self) -> &Arc<StorageClient<ManagedMembership>> {
        self.store.backend().client()
    }

    pub fn store(&self) -> &Arc<NetworkStore<ManagedMembership>> {
        &self.store
    }

    /// The same storage for reads that do not count as use of the data, see
    /// [`NetworkStore::in_background`].
    pub fn background_store(&self) -> Arc<NetworkStore<ManagedMembership>> {
        let client = Arc::clone(self.storage());
        Arc::new(NetworkStore::in_background(client, self.retry_for))
    }

    pub fn tables(&self) -> &ChainTables {
        &self.tables
    }

    /// The chains of the newest version of a table, for a
    /// [`Placement`](crate::Placement).
    pub fn chains(&self, table: ChainTableId) -> Result<Vec<ChainId>> {
        self.tables.newest(table).ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, format!("no chain table {}", table.0))
        })
    }

    /// The metadata servers, wherever the current primary is.
    pub fn metadata(&self) -> RemoteMeta {
        RemoteMeta::managed(CLIENT, Arc::clone(&self.managers)).with_security(self.security.clone())
    }
}
