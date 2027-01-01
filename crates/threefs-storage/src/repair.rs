//! Finding damaged chunks and restoring them from another replica.
//!
//! A committed version is the same on every replica that has it. So a replica
//! whose copy is damaged takes the bytes of exactly this version from another
//! one. The engine still knows the length and the checksum of what it once
//! wrote, and accepts nothing else. It writes the good bytes to a new extent
//! and moves the chunk there. A crash leaves either the damaged copy or the
//! good one, under the same version.
//!
//! A key with a write in progress is left alone, because the write replaces
//! the damaged version. If it completes in the middle of a repair, the version
//! has changed and the engine refuses the older bytes.

use threefs_chunk::ChunkEngine;
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};

use crate::cache::load;
use crate::epoch::{Epoch, unavailable};
use crate::reconfigure::on_disk;
use crate::wire::{Image, Reply, Request};

/// Chunks in one step of a scrub, however small they are.
const ROWS: usize = 256;

/// What one step of a scrub has read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Step {
    pub bytes: u64,
    /// It reached the last chunk.
    pub done: bool,
}

struct Page {
    bytes: u64,
    chunks: u64,
    damaged: Vec<ChunkId>,
    next: Option<ChunkId>,
}

fn read_page(engine: &ChunkEngine, start: Option<&ChunkId>, budget: u64) -> Result<Page> {
    let page = engine.sync_page(&[], start, ROWS, 1 << 20)?;
    let mut read = Page {
        bytes: 0,
        chunks: 0,
        damaged: Vec::new(),
        next: page.next,
    };
    for entry in page.entries {
        if read.bytes >= budget {
            read.next = Some(entry.meta.id);
            break;
        }
        // The handle keeps these bytes in place, so no lock is needed.
        let chunk = match engine.get(&entry.meta.id) {
            Err(error) if error.code() == StatusCode::NotFound => continue,
            chunk => chunk?,
        };
        read.bytes += u64::from(chunk.meta().len);
        read.chunks += 1;
        match load(&chunk) {
            Err(error) if error.code() == StatusCode::ChecksumMismatch => {
                read.damaged.push(entry.meta.id);
            }
            result => drop(result?),
        }
    }
    Ok(read)
}

impl Epoch {
    /// Read about this many bytes of chunks and note the damaged ones. The
    /// next call continues after them, and after the last one starts over.
    pub async fn scrub(&self, budget: u64) -> Result<Step> {
        self.check()?;
        let ledger = &self.core.target.ledger;
        let start = ledger.scrubbed_to();
        let page = on_disk(self, move |engine| {
            read_page(engine, start.as_ref(), budget)
        })
        .await?;
        for id in &page.damaged {
            ledger.suspect(id);
        }
        let done = page.next.is_none();
        ledger.scrubbed(page.chunks, page.next);
        Ok(Step {
            bytes: page.bytes,
            done,
        })
    }

    /// Look at a chunk that could not be read here, and restore it if it is
    /// damaged. Returns whether it was.
    pub async fn repair(&self, id: &ChunkId) -> Result<bool> {
        let (here, target) = (self.core.node, &self.core.target);
        let version = match self.ask(here, id, Request::Assess).await? {
            Reply::Damaged {
                version,
                pending: None,
            } => version,
            Reply::Damaged { .. } | Reply::DamagedIntent { .. } => {
                target.ledger.damaged(id, target.health.watched());
                return Ok(false);
            }
            // Something else has replaced it.
            _ => return Ok(false),
        };
        target.ledger.damaged(id, target.health.watched());
        let Some(image) = self.find_copy(id, version).await? else {
            return Ok(false);
        };
        match self.ask(here, id, Request::Restore(image)).await {
            Ok(Reply::Ack) => {
                target.ledger.repaired(id);
                Ok(true)
            }
            Ok(_) => Err(unavailable("invalid repair acknowledgement")),
            Err(error) if error.code() == StatusCode::VersionMismatch => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// `None` if the chain already has a newer version.
    async fn find_copy(&self, id: &ChunkId, version: ChunkVer) -> Result<Option<Image>> {
        let route = &self.core.route;
        let mut lost = None;
        for member in route.serving().chain(route.syncing()) {
            if member.node == self.core.node {
                continue;
            }
            match self.inspect(member.node, id).await {
                Ok(view) => match view.committed {
                    Some(image) if image.version == version => return Ok(Some(image)),
                    Some(image) if image.version > version => return Ok(None),
                    _ => {}
                },
                Err(error) if error.code() == StatusCode::ChecksumMismatch => {}
                // It may well have an intact copy.
                Err(error) => lost = Some(error),
            }
        }
        Err(lost.unwrap_or_else(|| {
            ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "no replica has an intact copy of this chunk",
            )
        }))
    }
}
