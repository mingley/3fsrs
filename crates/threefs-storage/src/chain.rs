use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, FeatureFlags, NodeId, Result, StatusCode,
    ThreeFsError, crc32c,
};
use threefs_net::Transport;
use threefs_proto::MessagePacket;
use tokio::sync::{Mutex, RwLock};

use crate::value::{self, Mutation, Outcome, RequestId};
use crate::wire::{Image, MAX_PAGE, Reply, Request, View};

/// A single coordinator for an ordered set of durable replicas. Share this
/// instance between writers. Never attach an empty or stale disk as a serving
/// peer. Quiesce the old coordinator and resync replacements before admission.
///
/// Writes for a key serialize until the head is clean. Reads remain concurrent
/// during propagation. Maintenance takes the exclusive guard for a stable scan.
pub struct Chain<T> {
    chain: ChainId,
    epoch: ChainVersion,
    peers: Vec<NodeId>,
    transport: T,
    serial: [Mutex<()>; 256],
    maintenance: RwLock<()>,
    next: AtomicU64,
}

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

fn conflict(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::TransactionConflict, reason)
}

fn diverged() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "replica differs from tail")
}

impl<T: Transport> Chain<T> {
    /// Supply the head first and the tail last. A one-member chain is valid.
    pub fn new(
        chain: ChainId,
        epoch: ChainVersion,
        peers: Vec<NodeId>,
        transport: T,
    ) -> Result<Self> {
        if epoch.get() == 0
            || peers.is_empty()
            || peers.iter().collect::<BTreeSet<_>>().len() != peers.len()
        {
            return Err(invalid(
                "expected a nonzero epoch and distinct, nonempty chain members",
            ));
        }
        Ok(Self {
            chain,
            epoch,
            peers,
            transport,
            serial: std::array::from_fn(|_| Mutex::new(())),
            maintenance: RwLock::new(()),
            next: AtomicU64::new(1),
        })
    }

    fn tail(&self) -> NodeId {
        *self.peers.last().unwrap()
    }

    fn stripe(&self, id: &ChunkId) -> &Mutex<()> {
        &self.serial[crc32c(id.as_bytes()) as usize % self.serial.len()]
    }

    async fn rpc(&self, peer: NodeId, id: &ChunkId, request: Request) -> Result<Reply> {
        let packet = request.packet(self.chain, self.epoch, id, 0)?;
        self.send(peer, packet).await
    }

    async fn send(&self, peer: NodeId, mut packet: MessagePacket) -> Result<Reply> {
        packet.header.request_id = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| ThreeFsError::new(StatusCode::Unavailable, "chain RPC IDs exhausted"))?;
        let header = packet.header;
        let response = self.transport.call(peer, packet).await?;
        if !response.header.is_response_to(&header) {
            return Err(invalid("mismatched chain response"));
        }
        Reply::decode(&response)
    }

    async fn view(&self, at: NodeId, id: &ChunkId, op: Request) -> Result<View> {
        let Reply::View(view) = self.rpc(at, id, op).await? else {
            return Err(invalid("expected replica view"));
        };
        if at == self.tail() && view.pending.is_some() {
            return Err(conflict("tail cannot contain pending writes"));
        }
        Ok(view)
    }

    async fn ack(&self, at: NodeId, packet: MessagePacket) -> Result<()> {
        match self.send(at, packet).await? {
            Reply::Ack => Ok(()),
            _ => Err(invalid("expected mutation acknowledgement")),
        }
    }

    // On any ambiguous failure, leave the intent durable at the head. A new
    // writer must finish this exact image before advancing the version.
    async fn propagate(&self, id: &ChunkId, image: &Image, staged_head: bool) -> Result<()> {
        let (stage, publish) = image.packets(self.chain, self.epoch, id)?;
        let predecessors = &self.peers[..self.peers.len() - 1];
        for &peer in predecessors.iter().skip(usize::from(staged_head)) {
            self.ack(peer, stage.clone()).await?;
        }
        // The atomic put at the tail is the write's linearization point.
        self.ack(self.tail(), publish).await?;
        if !predecessors.is_empty() {
            let commit = Request::Commit(image.version).packet(self.chain, self.epoch, id, 0)?;
            for &peer in predecessors.iter().rev() {
                self.ack(peer, commit.clone()).await?;
            }
        }
        Ok(())
    }

    async fn finish_pending(&self, id: &ChunkId) -> Result<Option<Image>> {
        let head = self.view(self.peers[0], id, Request::Inspect).await?;
        if let Some(image) = head.pending {
            let previous = head.committed.as_ref().map_or(0, |old| old.version.get());
            if previous.checked_add(1) != Some(image.version.get()) {
                return Err(conflict("nonconsecutive pending image"));
            }
            value::read(&image)?;
            self.propagate(id, &image, true).await?;
            return Ok(Some(image));
        }
        Ok(head.committed)
    }

    /// Finish a possibly interrupted write. Replaying the same version is
    /// safe even if the original tail or reverse acknowledgement was lost.
    pub async fn recover(&self, id: &ChunkId) -> Result<()> {
        let _serving = self.maintenance.read().await;
        let _key = self.stripe(id).lock().await;
        self.finish_pending(id).await?;
        Ok(())
    }

    /// Ambiguous errors must be retried with the original request and mutation.
    /// Deduplication is scoped to one key, client, and channel.
    pub async fn update(
        &self,
        id: &ChunkId,
        request: RequestId,
        op: Mutation,
        flags: FeatureFlags,
    ) -> Result<ChunkVer> {
        let _serving = self.maintenance.read().await;
        let _key = self.stripe(id).lock().await;
        let previous = self.finish_pending(id).await?;
        match value::apply(previous.as_ref(), request, &op, flags)? {
            Outcome::Duplicate(version) => Ok(version),
            Outcome::Update(image) => {
                self.propagate(id, &image, false).await?;
                Ok(image.version)
            }
        }
    }

    /// Read clean data locally at the selected replica. If that replica has
    /// staged a write, only the tail can decide which version is visible.
    pub async fn read(&self, at: NodeId, id: &ChunkId) -> Result<Option<Bytes>> {
        if !self.peers.contains(&at) {
            return Err(invalid("read outside the serving chain"));
        }
        let _serving = self.maintenance.read().await;
        let image = match self.rpc(at, id, Request::Read).await? {
            Reply::Visible(image) => image,
            Reply::Dirty(minimum) if at != self.tail() => {
                let Reply::Visible(image) = self.rpc(self.tail(), id, Request::Read).await? else {
                    return Err(conflict("tail cannot contain pending writes"));
                };
                if image.as_ref().map(|current| current.version) < minimum {
                    return Err(diverged());
                }
                image
            }
            _ => return Err(invalid("expected a clean read or a non-tail redirect")),
        };
        image.as_ref().map_or(Ok(None), value::read)
    }

    async fn page(
        &self,
        at: NodeId,
        start: Option<ChunkId>,
    ) -> Result<(Vec<ChunkId>, Option<ChunkId>)> {
        let scan = Request::Scan {
            start: start.clone(),
            limit: MAX_PAGE,
        };
        let Reply::Page { ids, next } = self.rpc(at, &ChunkId::new(b"_"), scan).await? else {
            return Err(invalid("expected scan page"));
        };
        if let Some(start) = start
            && ids.first() != Some(&start)
        {
            return Err(conflict("scan changed during maintenance"));
        }
        Ok((ids, next))
    }

    /// Scrub physical data on all replicas, including tombstones and retry
    /// receipts. A dirty key requires recovery before a clean scrub can pass.
    pub async fn verify(&self) -> Result<usize> {
        let _maintenance = self.maintenance.write().await;
        self.reconcile(None).await
    }

    /// Install missing or older records from the authoritative tail.
    /// Refuse to roll back, discard extra keys, or mask checksum failures.
    /// Returns the number of images installed, so a retry can report zero.
    pub async fn resync(&self, at: NodeId) -> Result<usize> {
        if !self.peers.contains(&at) || at == self.tail() {
            return Err(invalid("resync needs a non-tail member"));
        }
        let _maintenance = self.maintenance.write().await;
        // Never let a repair promote the head ahead of a dirty middle or
        // admit a replacement while a late tail publication is possible.
        // Inspect even pending-only keys, absent from the tail's index.
        for &peer in &self.peers[..self.peers.len() - 1] {
            self.count_clean(peer).await?;
        }
        self.reconcile(Some(at)).await
    }

    async fn count_clean(&self, peer: NodeId) -> Result<usize> {
        let mut seen = 0;
        let mut start = None;
        loop {
            let (ids, next) = self.page(peer, start).await?;
            seen += ids.len();
            let Some(cursor) = next else { return Ok(seen) };
            start = Some(cursor);
        }
    }

    async fn reconcile(&self, repair: Option<NodeId>) -> Result<usize> {
        let mut start = None;
        let mut count = 0;
        let mut installed = 0;
        let targets = &self.peers[..self.peers.len() - 1];
        let targets = || {
            targets
                .iter()
                .copied()
                .filter(|peer| repair.is_none_or(|at| *peer == at))
        };
        loop {
            let (ids, next) = self.page(self.tail(), start).await?;
            count += ids.len();
            for id in ids {
                let canonical = self
                    .view(self.tail(), &id, Request::Verify)
                    .await?
                    .committed
                    .ok_or_else(diverged)?;
                value::read(&canonical)?;
                for peer in targets() {
                    let current = self.view(peer, &id, Request::Verify).await?;
                    if current.pending.is_none() && current.committed.as_ref() == Some(&canonical) {
                        continue;
                    }
                    if repair.is_none() {
                        return Err(diverged());
                    }
                    let install = Request::Install(canonical.clone())
                        .packet(self.chain, self.epoch, &id, 0)?;
                    self.ack(peer, install).await?;
                    installed += 1;
                }
            }
            let Some(cursor) = next else { break };
            start = Some(cursor);
        }
        // Every tail key was checked. Equal cardinality rules out extra keys
        // without retaining the complete key set in memory.
        for peer in targets() {
            if self.count_clean(peer).await? != count {
                return Err(diverged());
            }
        }
        Ok(if repair.is_some() { installed } else { count })
    }
}
