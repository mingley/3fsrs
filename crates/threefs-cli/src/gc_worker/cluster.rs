//! Garbage collection on a running cluster, once or as a daemon.

use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use threefs_client::fs::RemoteMeta;
use threefs_client::{Cluster, ClusterConfig, system_clock};
use threefs_core::{ChainId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_gc::{
    BlobCollector, BlobReport, CacheCollector, CacheReport, Failures, FileCollector, FileReport,
    ReplicaTimes,
};
use threefs_mgmtd::RoutingInfo;
use tokio::signal::unix::{SignalKind, signal};

use super::{CONCURRENCY, Work, finish, refused};
use crate::local::{Remote, Space, TABLE, invalid};
use crate::{blobkv, kvcache};

/// Limits each question to the managers and to one replica.
const BUDGET: Duration = Duration::from_secs(10);

enum Report {
    Cache(CacheReport),
    Files(FileReport),
    Blobs(BlobReport),
}

impl Report {
    fn failures(&self) -> &Failures {
        match self {
            Self::Cache(report) => &report.failures,
            Self::Files(report) => &report.failures,
            Self::Blobs(report) => &report.failures,
        }
    }

    /// One line for the log of a daemon.
    fn line(&self) -> String {
        let (name, counts) = match self {
            Self::Cache(r) => (
                "cache",
                vec![
                    ("kept", r.stats.blobs),
                    ("kept_bytes", r.stats.bytes),
                    ("expired", r.expired),
                    ("evicted", r.evicted),
                    ("removed_bytes", r.removed_bytes),
                    ("changed", r.changed),
                    ("parts", r.parts),
                ],
            ),
            Self::Files(r) => (
                "files",
                vec![
                    ("inodes", r.inodes),
                    ("missing", r.missing),
                    ("waiting", r.waiting),
                    ("removed_chunks", r.removed_chunks),
                    ("refused", r.refused.into()),
                ],
            ),
            Self::Blobs(r) => (
                "blobs",
                vec![
                    ("chunks", r.chunks),
                    ("live_bytes", r.live_bytes),
                    ("dead_bytes", r.dead_bytes),
                    ("removed_chunks", r.removed_chunks),
                    ("relocated", r.relocated),
                    ("forgotten", r.forgotten),
                ],
            ),
        };
        let mut line = format!("{name}:");
        for (name, count) in counts {
            line += &format!(" {name}={count}");
        }
        if self.failures().count > 0 {
            line += &format!(" ({})", self.failures());
        }
        line
    }
}

/// Every chain that data of table 1 may be on, also under earlier versions.
fn cached_chains(routing: &RoutingInfo) -> Vec<ChainId> {
    let table = routing.tables.get(&TABLE);
    let chains = table.into_iter().flat_map(|table| {
        let earlier = table.previous.values();
        earlier.chain([&table.chains]).flatten().copied()
    });
    existing(routing, chains)
}

/// Every chain that may hold file data, whatever the table. Chains that only
/// hold fragments of stripes are not worth a look.
fn file_chains(routing: &RoutingInfo) -> Vec<ChainId> {
    let fragments: BTreeSet<_> = routing.mappings.values().map(|m| m.ec).collect();
    let tables = routing.tables.iter();
    let tables = tables.filter(|(id, _)| !fragments.contains(id));
    let chains = tables.flat_map(|(_, table)| {
        let earlier = table.previous.values();
        earlier.chain([&table.chains]).flatten().copied()
    });
    existing(routing, chains)
}

fn existing(routing: &RoutingInfo, chains: impl Iterator<Item = ChainId>) -> Vec<ChainId> {
    let chains: BTreeSet<_> = chains.collect();
    let exists = |chain: &ChainId| routing.chains.contains_key(chain);
    chains.into_iter().filter(exists).collect()
}

/// The record of a BlobKV key is looked up on the chain that the key list
/// names. Under another list the records would seem to be gone, and all their
/// data dead.
fn check_key_chains(routing: &RoutingInfo) -> Result<()> {
    let table = routing.tables.get(&TABLE);
    let moved = table.is_some_and(|table| {
        let mut earlier = table.previous.values();
        earlier.any(|chains| *chains != table.chains)
    });
    if moved {
        return Err(ThreeFsError::new(
            StatusCode::PreconditionFailed,
            "nothing removed: chain table 1 has changed, and BlobKV cannot find older keys then",
        ));
    }
    Ok(())
}

struct Collector {
    cluster: Cluster,
    work: Work,
    /// Kept between passes, because it remembers how long inodes are missing.
    files: Option<(Vec<ChainId>, FileCollector<Remote, RemoteMeta>)>,
}

impl Collector {
    async fn pass(&mut self) -> Result<Report> {
        let managers = self.cluster.managers();
        let routing = managers.routing(RoutingInfoVersion(0), BUDGET).await?;
        let routing = routing.unwrap_or_default();
        let clock = system_clock();
        let chains = match self.work {
            Work::Files { .. } => file_chains(&routing),
            _ => cached_chains(&routing),
        };
        if chains.is_empty() {
            return Err(ThreeFsError::new(
                StatusCode::NotFound,
                "the cluster has no chain table for this data",
            ));
        }
        Ok(match &self.work {
            Work::Cache { table, rules } => {
                let client = Arc::new(kvcache::open(Space::cluster(&self.cluster)?, table)?);
                let (storage, routes) = (self.cluster.storage(), self.cluster.routes());
                let times = ReplicaTimes::new(Arc::clone(storage), Arc::clone(routes), BUDGET);
                let it = CacheCollector::new(client, times, chains, *rules, CONCURRENCY, clock)?;
                Report::Cache(it.run().await)
            }
            Work::Files { rules } => {
                if self
                    .files
                    .as_ref()
                    .is_none_or(|(known, _)| *known != chains)
                {
                    let (store, meta) = (self.cluster.store().clone(), self.cluster.metadata());
                    let all = chains.clone();
                    let it = FileCollector::new(store, meta, all, *rules, CONCURRENCY, clock)?;
                    self.files = Some((chains, it));
                }
                let (_, it) = self.files.as_ref().expect("just set");
                Report::Files(it.run().await)
            }
            Work::Blobs { table, rules } => {
                check_key_chains(&routing)?;
                let space = Space::cluster(&self.cluster)?;
                let keys = space.chains.clone();
                let client = Arc::new(blobkv::open(space, table)?);
                let it = BlobCollector::new(client, chains, keys, *rules, CONCURRENCY)?;
                Report::Blobs(it.run().await)
            }
        })
    }

    async fn repeat(&mut self, every: Duration, out: &mut impl Write) -> Result<()> {
        writeln!(out, "running")?;
        out.flush()?;
        loop {
            match self.pass().await {
                Ok(report) => writeln!(out, "{}", report.line())?,
                Err(error) => eprintln!("no pass: {error}"),
            }
            out.flush()?;
            tokio::time::sleep(every).await;
        }
    }
}

pub async fn run(
    managers: &str,
    work: Work,
    every: Option<Duration>,
    out: &mut impl Write,
) -> Result<()> {
    let managers: Vec<_> = managers.split(',').map(str::to_owned).collect();
    if managers.iter().any(String::is_empty) {
        return Err(invalid("expected cluster:ADDR[,ADDR ...]"));
    }
    let mut config = ClusterConfig {
        // Looking at a blob must not make it look used.
        background: true,
        ..ClusterConfig::default()
    };
    config.storage.security = crate::auth::security()?;
    let mut collector = Collector {
        cluster: Cluster::connect(managers, config).await?,
        work,
        files: None,
    };
    if let Some(every) = every {
        let mut terminate = signal(SignalKind::terminate())?;
        // A pass can be abandoned at any point.
        return tokio::select! {
            result = collector.repeat(every, out) => result,
            _ = tokio::signal::ctrl_c() => Ok(()),
            _ = terminate.recv() => Ok(()),
        };
    }
    let report = collector.pass().await?;
    match &report {
        Report::Cache(it) => finish(out, it, &it.failures),
        Report::Files(it) => {
            finish(out, it, &it.failures)?;
            refused(it)
        }
        Report::Blobs(it) => finish(out, it, &it.failures),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::ChainTableVersion;
    use threefs_mgmtd::{Chain, ChainTable, Codec, CrEcMappingInfo, EncodingArgs};

    #[test]
    fn passes_cover_every_version_of_the_right_tables() {
        let ids = |ids: &[u32]| ids.iter().copied().map(ChainId).collect::<Vec<_>>();
        let table = |now: &[u32], before: &[u32]| ChainTable {
            version: ChainTableVersion(2),
            chains: ids(now),
            previous: [(ChainTableVersion(1), ids(before))].into(),
        };
        let mut routing = RoutingInfo::default();
        for chain in ids(&[1, 2, 3, 5, 9]) {
            let info = Chain {
                version: threefs_core::ChainVersion(1),
                targets: Vec::new(),
                preferred: Vec::new(),
            };
            routing.chains.insert(chain, info);
        }
        let id = threefs_core::ChainTableId;
        // Chain 4 was deleted since.
        routing.tables.insert(id(1), table(&[1, 2], &[4, 3, 1]));
        routing.tables.insert(id(2), table(&[5], &[5]));
        routing.tables.insert(id(7), table(&[9], &[9]));
        assert_eq!(file_chains(&routing), ids(&[1, 2, 3, 5, 9]));
        let mapping = CrEcMappingInfo {
            cr: id(1),
            cr_version: ChainTableVersion(2),
            ec: id(7),
            ec_version: ChainTableVersion(2),
            cr_group_size: 1,
            encoding: EncodingArgs {
                k: 2,
                m: 1,
                word_size: 8,
                codec: Codec::Cauchy,
            },
        };
        routing
            .mappings
            .insert(threefs_core::CrEcMappingId(1), mapping);
        assert_eq!(file_chains(&routing), ids(&[1, 2, 3, 5]));
        assert_eq!(cached_chains(&routing), ids(&[1, 2, 3]));
        let error = check_key_chains(&routing).unwrap_err();
        assert_eq!(error.code(), StatusCode::PreconditionFailed);
        routing.tables.insert(id(1), table(&[1, 2], &[1, 2]));
        check_key_chains(&routing).unwrap();
        assert!(cached_chains(&RoutingInfo::default()).is_empty());
    }
}
