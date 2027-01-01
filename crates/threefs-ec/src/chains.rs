//! What erasure coding needs from replicated storage.

use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use threefs_core::{ChainId, ChunkId, ChunkVer, Result};

/// The committed state of one key. An absent key has a version too, which never
/// falls. It is 0 if the key never existed and its chain forgot no removals.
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
    /// The copy that was listed is unreadable. Another replica may be intact.
    /// An update that expects this version works all the same.
    Damaged,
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
/// the next version. A failed condition is `PreconditionFailed`. After any other
/// error the change may or may not have happened, now or later.
pub trait Chains: Send + Sync {
    /// Whether routing currently gives the chain a serving target. Only a hint:
    /// it avoids starting work that cannot finish.
    fn available(&self, chain: ChainId) -> bool;

    /// The key's version with up to `len` bytes of its data from `offset`,
    /// short at the end of the value. A descriptor is always returned whole.
    fn read(
        &self,
        chain: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> impl Future<Output = Result<Versioned>> + Send;

    fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> impl Future<Output = Result<ChunkVer>> + Send;

    /// Keys that begin with `prefix` and follow `after`, in order, and the last
    /// key examined unless the listing is complete. A page can be short or
    /// empty before the end. Each row is current when read, but a scan is not a
    /// snapshot. Removed keys may be left out.
    fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> impl Future<Output = Result<(Vec<Row>, Option<ChunkId>)>> + Send;
}

impl<C: Chains> Chains for Arc<C> {
    fn available(&self, chain: ChainId) -> bool {
        (**self).available(chain)
    }

    async fn read(&self, chain: ChainId, id: &ChunkId, offset: u32, len: u32) -> Result<Versioned> {
        (**self).read(chain, id, offset, len).await
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> Result<ChunkVer> {
        (**self).update(chain, id, expected, change).await
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        (**self).list(chain, prefix, after, limit).await
    }
}
