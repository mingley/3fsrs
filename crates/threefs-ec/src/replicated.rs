//! [`Chains`] over the storage crate's replicated chains.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError, crc32c,
};
use threefs_net::Transport;
use threefs_storage::{
    Chain, Content, EntryState, Guard, ListQuery, MAX_VALUE, Mutation, ReadRange, RequestId,
};

use crate::chains::{Chains, Change, Row, RowState, State, Versioned};

/// The chains one process coordinates. `H` is a handle such as `Arc<Chain<T>>`
/// or a reference.
pub struct ChainSet<H>(BTreeMap<ChainId, Member<H>>);

struct Member<H> {
    chain: H,
    peers: Vec<NodeId>,
    available: AtomicBool,
}

impl<H> Default for ChainSet<H> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<H> ChainSet<H> {
    /// Add or replace a chain. Reads spread over `peers`, its members.
    pub fn insert(&mut self, id: ChainId, chain: H, peers: Vec<NodeId>) -> Result<()> {
        if peers.is_empty() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "a chain needs a member to read from",
            ));
        }
        let available = AtomicBool::new(true);
        self.0.insert(
            id,
            Member {
                chain,
                peers,
                available,
            },
        );
        Ok(())
    }

    /// Follow routing. Operations on an unavailable chain fail without a call.
    pub fn set_available(&self, id: ChainId, available: bool) {
        if let Some(member) = self.0.get(&id) {
            member.available.store(available, Ordering::Relaxed);
        }
    }

    fn member(&self, id: ChainId) -> Result<&Member<H>> {
        self.0
            .get(&id)
            .filter(|member| member.available.load(Ordering::Relaxed))
            .ok_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "chain is not serving"))
    }
}

/// Every change here is conditional on a version, so a repeated request cannot
/// apply twice and needs no receipt in the chunk.
const REQUEST: RequestId = RequestId {
    client: ClientId(0),
    channel: ChannelId(0),
    sequence: ChannelSeqNum(0),
};

impl<H, T> Chains for ChainSet<H>
where
    H: Deref<Target = Chain<T>> + Send + Sync,
    T: Transport,
{
    fn available(&self, chain: ChainId) -> bool {
        self.member(chain).is_ok()
    }

    async fn read(&self, chain: ChainId, id: &ChunkId, offset: u32, len: u32) -> Result<Versioned> {
        let member = self.member(chain)?;
        let limit = MAX_VALUE as u32;
        let range = ReadRange {
            id: id.clone(),
            offset: offset.min(limit),
            // Storage has no empty ranges.
            len: len.clamp(1, limit),
        };
        // Spread keys over the replicas. If one fails, another may answer.
        let first = crc32c(id.as_bytes()) as usize % member.peers.len();
        let (after, before) = (&member.peers[first..], &member.peers[..first]);
        let mut failure = None;
        for &node in after.iter().chain(before) {
            let ranges = std::slice::from_ref(&range);
            match member.chain.read_batch_versioned(node, ranges).await {
                Ok(mut found) => {
                    let found = found.remove(0);
                    let state = match found.content {
                        Content::Absent => State::Absent,
                        Content::Data(_) if len == 0 => State::Data(Bytes::new()),
                        Content::Data(data) => State::Data(data),
                        Content::Sealed(descriptor) => State::Sealed(descriptor),
                    };
                    let version = found.version;
                    return Ok(Versioned { version, state });
                }
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.unwrap_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "no replica")))
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> Result<ChunkVer> {
        let op = match change {
            Change::Put(data) => Mutation::Put(data),
            Change::Seal(descriptor) => Mutation::Seal(descriptor),
            Change::Remove => Mutation::Remove,
        };
        let guard = Guard::Version(expected);
        let skip = FeatureFlags::SKIP_DEDUPLICATION;
        let member = self.member(chain)?;
        member.chain.update_if(id, REQUEST, guard, op, skip).await
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        let member = self.member(chain)?;
        let query = ListQuery {
            prefix: Bytes::copy_from_slice(prefix),
            after: after.cloned(),
            limit,
            tombstones: false,
            reverse: false,
        };
        let mut failure = None;
        for &node in &member.peers {
            match member.chain.list(node, &query).await {
                Ok(page) => {
                    let rows = page.entries.into_iter().map(|entry| {
                        let state = match entry.state {
                            EntryState::Removed => RowState::Absent,
                            EntryState::Live(len) => RowState::Data(len),
                            EntryState::Sealed(descriptor) => RowState::Sealed(descriptor),
                            EntryState::Damaged => return Err(damaged(&entry.id)),
                        };
                        Ok(Row {
                            id: entry.id,
                            version: entry.version,
                            state,
                        })
                    });
                    // Another replica may have an intact copy.
                    match rows.collect() {
                        Ok(rows) => return Ok((rows, page.next)),
                        Err(error) => failure = Some(error),
                    }
                }
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.unwrap_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "no replica")))
    }
}

pub(crate) fn damaged(id: &ChunkId) -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::ChecksumMismatch,
        format!("chunk {:02x?} is damaged", id.as_bytes()),
    )
}
