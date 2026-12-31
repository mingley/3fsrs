//! The worker against networked storage servers that fail and come back.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, TargetId};
use threefs_ec::{
    Chains, Change, Config, EcStore, EcWorker, EncodingArgs, Group, Layout, MatrixKind,
    RemoteChains, Report, State,
};
use threefs_mgmtd::Command;
use threefs_storage::{ClientConfig, StorageClient, format_target};

#[path = "../../threefs-storage/tests/cluster/mod.rs"]
mod cluster;
use cluster::{CHAIN as SOURCE, CLUSTER, Cluster, LAYOUT, LEASE, Manager, ManualClock};

const NOW: Duration = Duration::ZERO;
const COUNT: usize = 5;

/// Nodes 1 to 3 replicate the source chain. Nodes 4 to 6 hold one fragment
/// chain each.
async fn start(name: &str) -> Result<Cluster> {
    let clock = ManualClock::default();
    let mut cluster = Cluster {
        root: cluster::scratch(name),
        manager: Arc::new(Manager::new(clock.clone(), LEASE)),
        clock,
        servers: BTreeMap::new(),
    };
    for node in 1..=6 {
        format_target(&cluster.path(node), CLUSTER, TargetId(node.into()), LAYOUT)?;
        cluster.start(node).await?;
    }
    let fragments = (4..=6).map(|n| (ChainId(n), vec![TargetId(n.into())]));
    let source = (SOURCE, (1..=3).map(TargetId).collect());
    for (id, targets) in fragments.chain([source]) {
        cluster.manager.apply(Command::SetChain { id, targets })?;
    }
    cluster.settle().await;
    Ok(cluster)
}

fn layout() -> Layout {
    let encoding = EncodingArgs {
        matrix: MatrixKind::Cauchy,
        data_fragments: 2,
        parity_fragments: 1,
    };
    Layout::new(encoding, (4..=6).map(ChainId).collect()).unwrap()
}

async fn connect(cluster: &Cluster) -> Result<RemoteChains<Manager>> {
    let source = Arc::clone(&cluster.manager);
    let client = StorageClient::new(Arc::clone(&source), ClientConfig::default())?;
    let chains = RemoteChains::connect(Arc::new(client), source).await?;
    Ok(chains.with_budget(Duration::from_millis(500)))
}

fn worker<C: Chains>(chains: C) -> EcWorker<C> {
    let group = Group {
        sources: vec![SOURCE],
        layout: layout(),
    };
    let config = Config {
        cold_after: Duration::ZERO,
        orphan_after: Duration::ZERO,
        min_len: 0,
        ..Config::default()
    };
    EcWorker::new(EcStore::new(chains), vec![group], config)
}

fn value(seed: usize) -> Bytes {
    // The test servers take chunks of up to 4 KiB.
    let len = 1500 + seed * 251;
    (0..len)
        .map(|i| (i.wrapping_mul(31 + seed) >> 3) as u8)
        .collect()
}

fn key(index: usize) -> ChunkId {
    ChunkId::new([b'k', 0, index as u8])
}

async fn update<C: Chains>(chains: &C, index: usize, at: u32, change: Change) -> Result<ChunkVer> {
    chains
        .update(SOURCE, &key(index), ChunkVer(at), change)
        .await
}

fn code<T>(result: Result<T>) -> Option<StatusCode> {
    result.err().map(|error| error.code())
}

async fn check<C: Chains>(store: &EcStore<C>, expected: &[Option<Bytes>]) -> Result<()> {
    for (index, data) in expected.iter().enumerate() {
        let found = store.read(SOURCE, &key(index)).await?;
        assert!(found.data == *data, "key {index}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_outlive_failed_servers_and_moved_heads() -> Result<()> {
    let mut c = start("ec-remote").await?;
    let mut worker = worker(connect(&c).await?.in_background());
    let mut expected: Vec<_> = (0..COUNT).map(|i| Some(value(i))).collect();
    for (index, data) in expected.iter().enumerate() {
        let put = Change::Put(data.clone().unwrap());
        let version = update(worker.store().chains(), index, 0, put).await?;
        assert_eq!(version, ChunkVer(1));
    }
    let report = worker.convert(NOW).await;
    assert_eq!((report.converted, report.failed), (COUNT as u64, 0));
    assert_eq!(worker.maintain(NOW, true).await, Report::default());
    check(worker.store(), &expected).await?;
    let plain = cluster::read(c.servers[&1].addresses().0, c.at(), "k\0\0").await;
    assert_eq!(code(plain), Some(StatusCode::InvalidArgument));

    // The head of the source chain and one fragment are lost. Reads need no
    // new routing. Updates find the new head by themselves.
    c.kill(1);
    c.kill(5);
    let store = worker.store();
    check(store, &expected).await?;
    let early = update(store.chains(), 1, 2, Change::Remove).await;
    assert_eq!(code(early), Some(StatusCode::Unavailable));
    assert_eq!(c.expire().await.len(), 2);
    c.settle().await;
    assert_eq!(c.serving(), [2, 3]);
    let removed = update(store.chains(), 1, 2, Change::Remove).await;
    assert_eq!(removed?, ChunkVer(3));
    expected[1] = None;
    let late = update(store.chains(), 0, 1, Change::Remove).await;
    assert_eq!(code(late), Some(StatusCode::PreconditionFailed));
    check(store, &expected).await?;

    // No stripe starts while a fragment has nowhere to go.
    store.chains().refresh().await?;
    assert!(!store.chains().available(ChainId(5)));
    update(store.chains(), 7, 0, Change::Put(value(7))).await?;
    expected.resize(7, None);
    expected.push(Some(value(7)));
    assert_eq!(worker.convert(NOW).await.converted, 0);

    // Both servers return, at new addresses.
    c.start(5).await?;
    c.start(1).await?;
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    worker.store().chains().refresh().await?;
    assert!(worker.store().chains().available(ChainId(5)));
    let report = worker.maintain(NOW, false).await;
    assert_eq!((report.removed, report.failed), (3, 0), "{report:?}");
    let report = worker.convert(NOW).await;
    assert_eq!((report.converted, report.failed), (1, 0), "{report:?}");
    assert_eq!(worker.maintain(NOW, true).await, Report::default());

    // The returned fragments stand in for another lost server.
    c.kill(4);
    check(worker.store(), &expected).await?;
    let sealed = worker.store().chains().read(SOURCE, &key(7), 0, 0).await?;
    assert!(matches!(sealed.state, State::Sealed(_)));
    Ok(())
}
