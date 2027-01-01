//! [`Coordinators`] on other machines, reached over the network.

use std::sync::Arc;
use std::time::Duration;

use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, Result,
    StatusCode, ThreeFsError,
};
use threefs_proto::services::{
    ChainSpace, ChunkChange, ChunkContent, ChunkGuard, ChunkRange, ChunkSummary, ListChunks,
    ReadVersions, ReplaceChunk, UpdateTag,
};
use threefs_storage::{
    Content, EntryState, Guard, ListEntry, ListPage, ListQuery, Mutation, ReadRange, RouteSource,
    StorageClient, Versioned,
};

use crate::codec::{corrupt, invalid};
use crate::replicated::{ChainStore, Coordinators, Failed, time_left};

/// A [`ChainStore`] over the storage servers of a cluster.
pub type NetworkStore<R> = ChainStore<Servers<R>>;

/// The storage servers that the routing names.
pub struct Servers<R> {
    client: Arc<StorageClient<R>>,
    /// The storage client looks for another server during this time.
    budget: Duration,
    background: bool,
}

impl<R: RouteSource> ChainStore<Servers<R>> {
    /// Every operation on a chunk follows failovers for about `retry_for`, and
    /// so does every page of a listing.
    pub fn new(client: Arc<StorageClient<R>>, retry_for: Duration) -> Self {
        let servers = Servers {
            client,
            budget: retry_for,
            background: false,
        };
        Self::over(servers, retry_for)
    }

    /// For a process that reads only to collect, repair or verify. Its reads
    /// do not count as use of the data.
    pub fn in_background(client: Arc<StorageClient<R>>, retry_for: Duration) -> Self {
        let servers = Servers {
            client,
            budget: retry_for,
            background: true,
        };
        Self::over(servers, retry_for)
    }
}

fn harmless(error: ThreeFsError) -> Failed {
    Failed {
        error,
        harmless: true,
    }
}

impl<R: RouteSource> Servers<R> {
    pub fn client(&self) -> &Arc<StorageClient<R>> {
        &self.client
    }
}

impl<R: RouteSource> Coordinators for Servers<R> {
    const DELAYED: bool = true;

    /// Requests find out by themselves.
    fn available(&self, _: ChainId) -> bool {
        true
    }

    /// One attempt already turns to every replica.
    fn choices(&self, _: ChainId) -> Result<usize> {
        Ok(1)
    }

    async fn read(&self, chain: ChainId, _: usize, ranges: &[ReadRange]) -> Result<Vec<Versioned>> {
        let request = ReadVersions {
            at: at(chain),
            flags: if self.background {
                ReadVersions::BACKGROUND
            } else {
                0
            },
            ranges: ranges
                .iter()
                .map(|range| ChunkRange {
                    chunk: range.id.clone(),
                    offset: range.offset,
                    len: range.len,
                })
                .collect(),
        };
        let values = self
            .client
            .call(request, time_left(self.budget))
            .await?
            .values;
        if values.len() != ranges.len() {
            return Err(corrupt("wrong number of values in a reply"));
        }
        let values = values.into_iter().map(|value| Versioned {
            version: value.version,
            content: match value.content {
                ChunkContent::Absent => Content::Absent,
                ChunkContent::Data(data) => Content::Data(data),
                ChunkContent::Sealed(descriptor) => Content::Sealed(descriptor),
            },
        });
        Ok(values.collect())
    }

    async fn list(&self, chain: ChainId, _: usize, query: &ListQuery) -> Result<ListPage> {
        let request = ListChunks {
            at: at(chain),
            prefix: query.prefix.clone(),
            after: query.after.clone(),
            limit: query.limit,
            tombstones: query.tombstones,
            reverse: query.reverse,
            peek: query.peek,
        };
        let page = self.client.call(request, time_left(self.budget)).await?;
        // A caller that follows the cursor has to reach the end.
        let ahead = |from: Option<&ChunkId>, to: &ChunkId| {
            from.is_none_or(|from| if query.reverse { to < from } else { to > from })
        };
        let mut last = query.after.as_ref();
        let mut ordered = true;
        for row in &page.rows {
            ordered &= ahead(last, &row.chunk);
            last = Some(&row.chunk);
        }
        if let Some(next) = &page.next {
            ordered &= ahead(query.after.as_ref(), next);
            ordered &= last == Some(next) || ahead(last, next);
        }
        if !ordered {
            return Err(corrupt("listing out of order"));
        }
        let entries = page.rows.into_iter().map(|row| ListEntry {
            id: row.chunk,
            version: row.version,
            unverified: row.unverified,
            state: match row.summary {
                ChunkSummary::Removed => EntryState::Removed,
                ChunkSummary::Data(len) => EntryState::Live(len),
                ChunkSummary::Sealed(descriptor) => EntryState::Sealed(descriptor),
                ChunkSummary::Damaged => EntryState::Damaged,
            },
        });
        Ok(ListPage {
            entries: entries.collect(),
            next: page.next,
        })
    }

    async fn space(&self, chain: ChainId) -> Result<ChainSpace> {
        self.client.space(chain, self.budget).await
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        guard: Guard,
        op: Mutation,
    ) -> std::result::Result<ChunkVer, Failed> {
        // Without a receipt, a delayed copy could apply much later.
        let Guard::Version(version) = guard else {
            return Err(harmless(invalid(
                "a networked update needs a version guard",
            )));
        };
        let change = match op {
            Mutation::Put(data) => ChunkChange::Put(data),
            Mutation::Seal(descriptor) => ChunkChange::Seal(descriptor),
            Mutation::Remove => ChunkChange::Remove,
            Mutation::Write { offset, data } => ChunkChange::Write(offset, data),
            Mutation::Truncate(len) => ChunkChange::Truncate(len),
            Mutation::Resize(len) => ChunkChange::Resize(len),
            Mutation::Extend(_) => {
                return Err(harmless(ThreeFsError::unimplemented("guarded extension")));
            }
        };
        let request = ReplaceChunk {
            at: at(chain),
            chunk: id.clone(),
            // Unused without receipts.
            tag: UpdateTag {
                client: ClientId(0),
                channel: ChannelId(0),
                sequence: ChannelSeqNum(0),
            },
            flags: FeatureFlags::SKIP_DEDUPLICATION.bits(),
            guard: ChunkGuard::Version(version),
            change,
        };
        let result = self.client.call(request, time_left(self.budget)).await;
        result.map(|reply| reply.version).map_err(|error| Failed {
            // The storage client promises this.
            harmless: error.code() != StatusCode::TimedOut,
            error,
        })
    }
}

/// The storage client fills in the version.
fn at(chain: ChainId) -> threefs_proto::services::ChainEpoch {
    threefs_proto::services::ChainEpoch {
        chain,
        version: threefs_core::ChainVersion(0),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::TcpListener;
    use std::time::Instant;

    use threefs_core::{ChainVersion, NodeId, PublicTargetState, RoutingInfoVersion, TargetId};
    use threefs_storage::{ChainRoute, ClientConfig, Member, Snapshot};

    use super::*;
    use crate::ChunkStore;

    const LIMIT: Duration = Duration::from_secs(2);

    /// A server that takes requests without an answer, and later no routing.
    struct Failing {
        server: TcpListener,
        silent_until: Instant,
    }

    impl RouteSource for Failing {
        async fn snapshot(&self) -> Result<Arc<Snapshot>> {
            if Instant::now() > self.silent_until {
                return Err(ThreeFsError::new(StatusCode::Unavailable, "no manager"));
            }
            let address = self.server.local_addr()?;
            let member = Member {
                target: TargetId(1),
                node: NodeId(1),
                state: PublicTargetState::Serving,
                disabled: false,
                enabled: RoutingInfoVersion(0),
                client: address,
                peer: address,
            };
            let route = ChainRoute {
                version: ChainVersion(1),
                members: vec![member],
            };
            Ok(Arc::new(Snapshot {
                cluster: 1,
                version: RoutingInfoVersion(1),
                chains: BTreeMap::from([(ChainId(1), route)]),
            }))
        }
    }

    /// Each attempt with a lost reply starts another call, and the last one
    /// must not have the whole time again.
    #[tokio::test]
    async fn an_update_keeps_its_time_limit() {
        let start = Instant::now();
        let source = Arc::new(Failing {
            server: TcpListener::bind("127.0.0.1:0").unwrap(),
            silent_until: start + LIMIT * 3 / 4,
        });
        let config = ClientConfig {
            attempt: Duration::from_millis(100),
            ..ClientConfig::default()
        };
        let client = Arc::new(StorageClient::new(source, config).unwrap());
        let store = NetworkStore::new(client, LIMIT);
        let id = ChunkId::new(b"key");
        let removed = store.remove(ChainId(1), id, ChunkVer(7)).await;
        assert!(removed.is_err());
        let took = start.elapsed();
        assert!(took > LIMIT * 3 / 4, "{took:?}");
        assert!(took < LIMIT * 3 / 2, "{took:?}");
    }
}
