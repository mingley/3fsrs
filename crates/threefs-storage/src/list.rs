//! Paged listings of one replica's keys while writes continue.
//!
//! Each key is reported at its own visibility point. A page is not a snapshot.
//! A key committed before the first page and never removed appears exactly
//! once. A key created or removed meanwhile may appear or not.

use bytes::Bytes;
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};

use crate::MAX_KEY;

/// The most rows in one page, and the most keys examined to fill it.
pub const MAX_LIST_ROWS: u16 = 256;
/// Stop a page once its rows, or the keys it examined, take this much space.
pub(crate) const LIST_BYTES: usize = 1 << 20;
/// Stop a page once it had to read this many image bytes from disk.
pub(crate) const LIST_LOAD_BYTES: usize = 8 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListQuery {
    /// Only keys that start with these bytes. Empty selects every key.
    pub prefix: Bytes,
    /// Only keys strictly after this one, which must start with the prefix.
    pub after: Option<ChunkId>,
    /// The most rows to return, in 1..=[`MAX_LIST_ROWS`].
    pub limit: u16,
    /// Also report removed keys. They are otherwise skipped, but still have
    /// to be examined and count towards the work of a page.
    pub tombstones: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryState {
    Removed,
    /// Data of this length.
    Live(u32),
    /// The descriptor.
    Sealed(Bytes),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub id: ChunkId,
    pub version: ChunkVer,
    pub state: EntryState,
}

impl ListEntry {
    /// The size of this row in a reply.
    pub(crate) fn encoded_len(&self) -> usize {
        let state = match &self.state {
            EntryState::Removed => 0,
            EntryState::Live(_) => 4,
            EntryState::Sealed(descriptor) => 4 + descriptor.len(),
        };
        2 + self.id.as_bytes().len() + 4 + 1 + state
    }
}

/// Rows in ascending key order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListPage {
    /// Can be short or even empty while `next` is set.
    pub entries: Vec<ListEntry>,
    /// The last key examined. Pass it as [`ListQuery::after`] to continue.
    /// `None` at the end of the listing.
    pub next: Option<ChunkId>,
}

fn invalid(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

/// The smallest key greater than `id`.
pub(crate) fn successor(id: &ChunkId) -> ChunkId {
    ChunkId::new([id.as_bytes(), &[0]].concat())
}

impl ListQuery {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.prefix.len() > MAX_KEY || !(1..=MAX_LIST_ROWS).contains(&self.limit) {
            return Err(invalid("invalid list prefix or limit"));
        }
        if self.after.as_ref().is_some_and(|id| {
            !(1..=MAX_KEY).contains(&id.as_bytes().len())
                || !id.as_bytes().starts_with(&self.prefix)
        }) {
            return Err(invalid("invalid list cursor"));
        }
        Ok(())
    }

    /// Whether `page` can answer this query. A cursor must make progress and
    /// not precede any row that it accompanies.
    pub(crate) fn check(&self, page: &ListPage) -> Result<()> {
        let mut last = self.after.as_ref();
        let mut ascending = page.entries.iter().all(|row| {
            let ok = last.is_none_or(|last| *last < row.id)
                && row.id.as_bytes().starts_with(&self.prefix)
                && row.version.get() != 0
                && (self.tombstones || row.state != EntryState::Removed);
            last = Some(&row.id);
            ok
        });
        if let Some(next) = &page.next {
            ascending &= next.as_bytes().starts_with(&self.prefix)
                && Some(next) != self.after.as_ref()
                && last.is_none_or(|last| last <= next);
        }
        if !ascending || page.entries.len() > usize::from(self.limit) {
            return Err(invalid("list page does not match the query"));
        }
        Ok(())
    }
}
