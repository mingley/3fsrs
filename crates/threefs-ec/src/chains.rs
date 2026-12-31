//! What erasure coding needs from replicated storage.

use std::future::Future;

use bytes::Bytes;
use threefs_core::{ChainId, ChunkId, ChunkVer, Result};

/// The committed state of one key. An absent key keeps the version of its
/// tombstone, or 0 if it never existed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versioned {
    pub version: ChunkVer,
    pub state: State,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Absent,
    Data(Bytes),
    /// The value lives elsewhere, as this descriptor says.
    Sealed(Bytes),
}

/// One listed key. Data is reported by its length only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub id: ChunkId,
    pub version: ChunkVer,
    pub state: RowState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowState {
    Absent,
    Data(u32),
    Sealed(Bytes),
}

/// Every operation replaces the whole value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Put(Bytes),
    Seal(Bytes),
    /// Leaves a tombstone, also where the key was already absent.
    Remove,
}

/// Linearizable single-key operations on a set of chains.
///
/// `update` applies only while the key's version is `expected`, then returns
/// the next version. A definite rejection is `VersionMismatch`. After any other
/// error the change may or may not have happened, now or later.
pub trait Chains: Send + Sync {
    /// Whether routing currently gives the chain a serving target. Only a hint:
    /// it avoids starting work that cannot finish.
    fn available(&self, chain: ChainId) -> bool;

    fn read(&self, chain: ChainId, id: &ChunkId) -> impl Future<Output = Result<Versioned>> + Send;

    /// Part of a data value. `None` if the key is absent.
    fn read_range(
        &self,
        chain: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> impl Future<Output = Result<Option<Bytes>>> + Send;

    fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> impl Future<Output = Result<ChunkVer>> + Send;

    /// At most `limit` keys from `start` on, in order, and where to resume.
    /// Each row is current when read, but a scan is not a snapshot.
    fn list(
        &self,
        chain: ChainId,
        start: Option<&ChunkId>,
        limit: u16,
    ) -> impl Future<Output = Result<(Vec<Row>, Option<ChunkId>)>> + Send;
}
