//! Durable transitions for one trusted, fixed-epoch replica. All replication
//! operations for an engine must share this instance. The coordinator holds
//! the chain guard across RPCs, while local locks never span a network wait.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock, Weak};

use bytes::Bytes;
use threefs_chunk::{Chunk, ChunkEngine, ChunkMeta, SyncPage};
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c,
};
use threefs_proto::MessagePacket;

use crate::ReadRange;
use crate::wire::{
    BatchEncoder, Image, MAX_IMAGE, MAX_KEY, MAX_PAGE, Manifest, ReadPart, Reply, Request, Summary,
    View,
};

#[derive(Default)]
struct KeyLocks(Mutex<BTreeMap<ChunkId, Arc<RwLock<()>>>>);

impl KeyLocks {
    // The map owns one reference while a key is active. Acquisition and
    // release never wait on the per-key lock while holding the map lock.
    fn run<T>(&self, id: &ChunkId, shared: bool, op: impl FnOnce() -> Result<T>) -> Result<T> {
        let gate = self
            .0
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_default()
            .clone();
        let result = if shared {
            let _read = gate.read().unwrap();
            op()
        } else {
            let _write = gate.write().unwrap();
            op()
        };
        let mut keys = self.0.lock().unwrap();
        if Arc::strong_count(&gate) == 2 {
            keys.remove(id);
        }
        // Drop under the map lock so racing releases cannot both miss cleanup.
        drop(gate);
        result
    }
}

struct Entry {
    identity: Weak<Chunk>,
    bytes: Bytes,
}

// At most 16 MiB of verified payload and 512 weak references per replica.
// An immutable cached read can outlive the physical allocation independently.
const SHARD_BYTES: usize = 1 << 20;
const SHARD_ENTRIES: usize = 32;

#[derive(Default)]
struct HotChunkCache([Mutex<VecDeque<Entry>>; 16]);

impl HotChunkCache {
    fn read(&self, chunk: &Arc<Chunk>, verify: bool) -> Result<Bytes> {
        let shard = &self.0[crc32c(chunk.meta().id.as_bytes()) as usize % self.0.len()];
        let identity = Arc::downgrade(chunk);
        {
            let mut entries = shard.lock().unwrap();
            if let Some(index) = entries.iter().position(|e| e.identity.ptr_eq(&identity)) {
                let hit = entries.remove(index).unwrap();
                // Scrubbing evicts even a valid cached copy before reading disk.
                if !verify {
                    let data = hit.bytes.clone();
                    entries.push_front(hit);
                    return Ok(data);
                }
            }
        }
        let bytes = Bytes::from(chunk.read()?);
        if !verify && bytes.len() <= SHARD_BYTES {
            let mut entries = shard.lock().unwrap();
            let mut remaining = SHARD_BYTES - bytes.len();
            entries.retain(|entry| {
                if entry.identity.strong_count() == 0
                    || entry.identity.ptr_eq(&identity)
                    || entry.bytes.len() > remaining
                {
                    return false;
                }
                remaining -= entry.bytes.len();
                true
            });
            entries.truncate(SHARD_ENTRIES - 1);
            entries.push_front(Entry {
                identity,
                bytes: bytes.clone(),
            });
        }
        Ok(bytes)
    }
}

enum ReadState {
    Dirty(Option<ChunkVer>),
    Visible(Option<Image>),
}

/// An internal storage endpoint. The tail publishes a write in one durable
/// step. Other replicas retain pending data until a matching acknowledgement.
pub struct Replica {
    engine: Arc<ChunkEngine>,
    chain: ChainId,
    epoch: ChainVersion,
    tail: bool,
    locks: KeyLocks,
    cache: HotChunkCache,
}

fn mismatch(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, message)
}

fn identical(chunk: &Chunk, image: &Image) -> Result<()> {
    if chunk.read()? != image.bytes {
        return Err(ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            "different data for the same chunk version",
        ));
    }
    Ok(())
}

impl Replica {
    pub fn new(engine: Arc<ChunkEngine>, chain: ChainId, epoch: ChainVersion, tail: bool) -> Self {
        Self {
            engine,
            chain,
            epoch,
            tail,
            locks: KeyLocks::default(),
            cache: HotChunkCache::default(),
        }
    }

    pub fn clear_cache(&self) {
        for shard in &self.cache.0 {
            shard.lock().unwrap().clear();
        }
    }

    pub fn handle(&self, packet: MessagePacket) -> Result<MessagePacket> {
        let (chain, epoch, id, request) = Request::decode(&packet)?;
        if (chain, epoch) != (self.chain, self.epoch) {
            return Err(mismatch("wrong chain or routing epoch"));
        }
        let reply = match request {
            Request::Scrub { start } => {
                let page = self.clean_page(start.as_ref(), MAX_PAGE)?;
                // Each physical image is dropped before reading the next
                // one. Only summaries live for the duration of the page.
                let rows = page
                    .entries
                    .into_iter()
                    .map(|entry| self.summarize(entry.meta))
                    .collect::<Result<_>>()?;
                Reply::Manifest(Manifest {
                    rows,
                    next: page.next,
                })
            }
            Request::Scan { start, limit } => {
                let page = self.clean_page(start.as_ref(), limit)?;
                Reply::Page {
                    ids: page
                        .entries
                        .into_iter()
                        .map(|entry| entry.meta.id)
                        .collect(),
                    next: page.next,
                }
            }
            Request::Read => match self.read_key(&id)? {
                ReadState::Dirty(floor) => Reply::Dirty(floor),
                ReadState::Visible(image) => Reply::Visible(image),
            },
            Request::ReadBatch(ranges) => {
                return Ok(packet.response(self.read_batch(&ranges)?));
            }
            Request::Inspect => self
                .locks
                .run(&id, true, || self.inspect(&id, false, None))?,
            Request::InspectWrite(len) => self
                .locks
                .run(&id, true, || self.inspect(&id, false, Some(len)))?,
            // Exclude cache fills during a scrub, including on CRC failure.
            Request::Verify => self
                .locks
                .run(&id, false, || self.inspect(&id, true, None))?,
            Request::Forward(_) => {
                return Err(mismatch("forwarding requires a configured successor"));
            }
            Request::Stage(_) | Request::Install(_) | Request::Commit(_) if self.tail => {
                return Err(mismatch("tail requires a publish request"));
            }
            Request::Publish(_) if !self.tail => {
                return Err(mismatch("only the tail may publish before commit"));
            }
            Request::Stage(image) | Request::Publish(image) => {
                self.locks
                    .run(&id, false, || self.write(&id, image, false))?
            }
            Request::Install(image) => self
                .locks
                .run(&id, false, || self.write(&id, image, true))?,
            Request::Commit(version) => self.locks.run(&id, false, || self.commit(&id, version))?,
        };
        reply.packet(&packet)
    }

    fn clean_page(&self, start: Option<&ChunkId>, limit: u16) -> Result<SyncPage> {
        let page = self
            .engine
            .sync_page(&[], start, usize::from(limit), 1 << 20)?;
        // Maintenance requires a clean cut even for pending-only keys
        // that have not reached the authoritative tail.
        if page.entries.iter().any(|entry| entry.pending) {
            return Err(ThreeFsError::new(
                StatusCode::TransactionConflict,
                "recover pending writes before maintenance",
            ));
        }
        Ok(page)
    }

    fn summarize(&self, meta: ChunkMeta) -> Result<Summary> {
        if meta.len as usize > MAX_IMAGE || meta.id.as_bytes().len() > MAX_KEY {
            return Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "oversized persisted record",
            ));
        }
        let digest = self.locks.run(&meta.id, false, || {
            let chunk = self.engine.get(&meta.id)?;
            let current = chunk.meta();
            // Local compaction can change an extent's physical address.
            // A different logical generation invalidates the page.
            if self.engine.pending(&meta.id).is_some()
                || current.version != meta.version
                || current.len != meta.len
                || current.checksum != meta.checksum
            {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "record changed during scrub",
                ));
            }
            let image = Image {
                version: meta.version,
                bytes: self.cache.read(&chunk, true)?,
            };
            crate::value::read(&image)?;
            Ok(image.digest())
        })?;
        Ok(Summary {
            id: meta.id,
            version: meta.version,
            digest,
        })
    }

    fn committed(&self, id: &ChunkId) -> Result<Option<Arc<Chunk>>> {
        match self.engine.get(id) {
            Ok(chunk) => Ok(Some(chunk)),
            Err(err) if err.code() == StatusCode::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn read_key(&self, id: &ChunkId) -> Result<ReadState> {
        self.locks.run(id, true, || {
            // Return a dirty replica's floor without reading either extent.
            let committed = self.committed(id)?;
            if self.engine.pending(id).is_some() {
                return Ok(ReadState::Dirty(committed.map(|c| c.meta().version)));
            }
            let image = if let Some(chunk) = committed {
                Some(Image {
                    version: chunk.meta().version,
                    bytes: self.cache.read(&chunk, false)?,
                })
            } else {
                None
            };
            Ok(ReadState::Visible(image))
        })
    }

    fn read_batch(&self, ranges: &[ReadRange]) -> Result<Bytes> {
        let mut encoder = BatchEncoder::new(ranges)?;
        // The coordinator already groups keys. If a peer supplies interleaved
        // IDs, restore its order with compact copies. Never pin a full image
        // for each of many tiny out-of-order results.
        let mut order: Vec<_> = (0..ranges.len()).collect();
        let mut deferred = if ranges.is_sorted_by_key(|r| &r.id) {
            None
        } else {
            order.sort_unstable_by_key(|&i| &ranges[i].id);
            Some(vec![
                ReadPart::Clean {
                    version: None,
                    data: None
                };
                ranges.len()
            ])
        };
        for group in order.chunk_by(|&i, &j| ranges[i].id == ranges[j].id) {
            let state = self.read_key(&ranges[group[0]].id)?;
            let (version, value) = match &state {
                ReadState::Visible(Some(image)) => {
                    (Some(image.version), crate::value::read(image)?)
                }
                _ => (None, None),
            };
            for &i in group {
                let part = if let ReadState::Dirty(floor) = state {
                    ReadPart::Dirty(floor)
                } else {
                    let range = &ranges[i];
                    let data = value.as_ref().map(|bytes| {
                        let start = bytes.len().min(range.offset as usize);
                        let end = bytes.len().min(start + range.len as usize);
                        if deferred.is_some() {
                            Bytes::copy_from_slice(&bytes[start..end])
                        } else {
                            bytes.slice(start..end)
                        }
                    });
                    ReadPart::Clean { version, data }
                };
                if let Some(parts) = &mut deferred {
                    parts[i] = part;
                } else {
                    encoder.push(&part)?;
                }
            }
        }
        if let Some(parts) = deferred {
            for part in &parts {
                encoder.push(part)?;
            }
        }
        encoder.finish()
    }

    fn inspect(&self, id: &ChunkId, verify: bool, coverage: Option<u32>) -> Result<Reply> {
        let committed = if let Some(chunk) = self.committed(id)? {
            Some(Image {
                version: chunk.meta().version,
                bytes: self.cache.read(&chunk, verify)?,
            })
        } else {
            None
        };
        let pending = if let Some(chunk) = self.engine.pending(id) {
            Some(Image {
                version: chunk.meta().version,
                bytes: chunk.read()?.into(),
            })
        } else {
            None
        };
        // A pending write always needs its full image for replay. Check
        // this under the same key lock that supplied the committed value.
        if pending.is_none()
            && let (Some(len), Some(image)) = (coverage, &committed)
            && let Some(prefix) = crate::value::covered_prefix(image, len)?
        {
            return Ok(Reply::Covered(prefix));
        }
        Ok(Reply::View(View { committed, pending }))
    }

    fn write(&self, id: &ChunkId, image: Image, install: bool) -> Result<Reply> {
        crate::value::read(&image)?;
        if let Some(staged) = self.engine.pending(id) {
            // A late forward can arrive after resync's clean preflight.
            // Even a byte-identical install must not bypass reverse commit
            // order and leave a dirty middle without a head intent.
            if install || staged.meta().version != image.version {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "resolve pending version before another update",
                ));
            }
            identical(&staged, &image)?;
            if self.tail {
                self.engine.commit(id, image.version)?;
            }
            return Ok(Reply::Ack);
        }

        let current = self.committed(id)?;
        let previous = current.as_ref().map_or(0, |c| c.meta().version.get());
        let incoming = image.version.get();
        if let Some(existing) = current
            && incoming == previous
        {
            identical(&existing, &image)?;
            return Ok(Reply::Ack);
        }
        // Repair may skip a prefix of committed versions. Ordinary updates
        // must form an unbroken sequence beginning at one, without wrapping.
        if incoming <= previous || (!install && incoming - previous != 1) {
            return Err(mismatch("invalid chunk version progression"));
        }
        if self.tail || install {
            self.engine.put(id.clone(), image.version, &image.bytes)?;
        } else {
            self.engine.stage(id.clone(), image.version, &image.bytes)?;
        }
        Ok(Reply::Ack)
    }

    fn commit(&self, id: &ChunkId, version: ChunkVer) -> Result<Reply> {
        if self
            .committed(id)?
            .is_some_and(|c| c.meta().version == version)
        {
            return Ok(Reply::Ack);
        }
        if self.tail
            || self
                .engine
                .pending(id)
                .is_none_or(|c| c.meta().version != version)
        {
            return Err(mismatch("commit does not match a staged version"));
        }
        self.engine.commit(id, version)?;
        Ok(Reply::Ack)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::FileExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const CHAIN: ChainId = ChainId(3);
    const EPOCH: ChainVersion = ChainVersion(12);

    struct Disk(PathBuf);

    impl Disk {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let root =
                std::env::temp_dir().join(format!("threefs-replica-{}-{n}", std::process::id()));
            fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn open(&self, tail: bool) -> Replica {
            Replica::new(
                Arc::new(ChunkEngine::open(&self.0).unwrap()),
                CHAIN,
                EPOCH,
                tail,
            )
        }
    }

    impl Drop for Disk {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn update(previous: Option<&Image>, op: crate::Mutation) -> Image {
        use crate::{RequestId, value};
        use threefs_core::{ChannelId, ChannelSeqNum, ClientId, FeatureFlags};

        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(previous.map_or(1, |v| u64::from(v.version.get()) + 1)),
        };
        let value::Outcome::Update(image) =
            value::apply(previous, request, &op, FeatureFlags::DEFAULT).unwrap()
        else {
            unreachable!()
        };
        image
    }

    fn image(version: u32, bytes: &'static [u8]) -> Image {
        let mut image = update(
            None,
            crate::Mutation::Write {
                offset: 0,
                data: Bytes::from_static(bytes),
            },
        );
        image.version = ChunkVer(version);
        image
    }

    fn range(key: u8, offset: u32, len: u32) -> ReadRange {
        ReadRange {
            id: ChunkId::new([key]),
            offset,
            len,
        }
    }

    fn run(replica: &Replica, request: Request) -> Result<Reply> {
        let msg = request.packet(CHAIN, EPOCH, &ChunkId::new([1]), 100)?;
        Reply::decode(&replica.handle(msg)?)
    }

    #[tokio::test]
    async fn forwarding_survives_lost_publication_and_lost_reply() -> Result<()> {
        use crate::forward::{Successor, handle};
        use std::future::ready;
        use threefs_core::NodeId;
        use threefs_net::{SimConfig, SimNetwork};

        let a = Disk::new();
        let b = Disk::new();
        let middle = a.open(false);
        let tail = Arc::new(b.open(true));
        let net = SimNetwork::new(42, SimConfig::default())?;
        let link = net.bind(NodeId(2), |_| unreachable!())?;
        let server = Arc::clone(&tail);
        net.bind(NodeId(3), move |packet| server.handle(packet))?;
        let next = Successor {
            peer: NodeId(3),
            tail: true,
            transport: link,
        };
        let local = |p| ready(middle.handle(p));
        let id = ChunkId::new([1]);
        let data = image(1, b"new");
        let op = Request::Forward(data.clone());
        let packet = op.packet(CHAIN, EPOCH, &id, 123)?;

        // A raw endpoint, a missing successor, or a stale epoch cannot stage.
        for rejected in [
            middle.handle(packet.clone()),
            handle::<threefs_net::SimTransport, _, _>(None, packet.clone(), local).await,
            handle(
                Some(&next),
                op.packet(CHAIN, ChainVersion(11), &id, 124)?,
                local,
            )
            .await,
        ] {
            assert_eq!(rejected.unwrap_err().code(), StatusCode::VersionMismatch);
        }
        assert_eq!(run(&middle, Request::Read)?, Reply::Visible(None));

        // First lose the publication. Next deliver it and lose its reply.
        for (from, to, visible) in [(2, 3, None), (3, 2, Some(data.clone()))] {
            net.partition(NodeId(from), NodeId(to));
            let err = handle(Some(&next), packet.clone(), local)
                .await
                .unwrap_err();
            assert_eq!(err.code(), StatusCode::TimedOut);
            assert_eq!(run(&middle, Request::Read)?, Reply::Dirty(None));
            assert_eq!(run(&tail, Request::Read)?, Reply::Visible(visible));
            net.heal(NodeId(from), NodeId(to));
        }

        // A retry may fill the missing commit or replay an already clean hop.
        for _ in 0..2 {
            let response = handle(Some(&next), packet.clone(), local).await?;
            assert!(response.header.is_response_to(&packet.header));
            assert_eq!(Reply::decode(&response)?, Reply::Ack);
            for replica in [&middle, &tail] {
                assert_eq!(
                    run(replica, Request::Read)?,
                    Reply::Visible(Some(data.clone()))
                );
            }
        }
        Ok(())
    }

    #[test]
    fn a_wrong_role_or_invalid_value_cannot_publish() -> Result<()> {
        for tail in [true, false] {
            let disk = Disk::new();
            let r = disk.open(tail);
            let next = image(1, b"next");
            let wrong = if tail {
                Request::Stage(next)
            } else {
                Request::Publish(next)
            };
            assert_eq!(
                run(&r, wrong).unwrap_err().code(),
                StatusCode::VersionMismatch
            );
            let bad = Image {
                version: ChunkVer(1),
                bytes: Bytes::from_static(b"bad"),
            };
            let op = if tail {
                Request::Publish(bad)
            } else {
                Request::Stage(bad)
            };
            assert_eq!(
                run(&r, op).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
            assert_eq!(r.engine.used_slots(), 0);
        }
        Ok(())
    }

    #[test]
    fn dirty_replay_and_repair_never_lose_a_pending_update() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let first = image(1, b"one");
        let second = image(2, b"two");
        for (chain, epoch) in [(CHAIN, ChainVersion(11)), (ChainId(2), EPOCH)] {
            let msg =
                Request::Stage(first.clone()).packet(chain, epoch, &ChunkId::new([1]), 100)?;
            assert_eq!(
                r.handle(msg).unwrap_err().code(),
                StatusCode::VersionMismatch
            );
        }
        assert_eq!(r.engine.used_slots(), 0);
        assert!(run(&r, Request::Stage(second.clone())).is_err());
        assert_eq!(run(&r, Request::Stage(first.clone()))?, Reply::Ack);
        drop(r);

        let r = disk.open(false);
        assert_eq!(run(&r, Request::Stage(first.clone()))?, Reply::Ack);
        assert!(run(&r, Request::Stage(image(1, b"other"))).is_err());
        assert!(run(&r, Request::Install(second.clone())).is_err());
        assert!(run(&r, Request::Commit(ChunkVer(2))).is_err());
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: None,
                pending: Some(first)
            })
        );
        assert_eq!(run(&r, Request::Commit(ChunkVer(1)))?, Reply::Ack);
        run(&r, Request::Stage(second.clone()))?;
        // A duplicated acknowledgement must not commit the next write.
        run(&r, Request::Commit(ChunkVer(1)))?;
        assert!(r.engine.pending(&ChunkId::new([1])).is_some());
        assert_eq!(
            run(&r, Request::Install(second.clone()))
                .unwrap_err()
                .code(),
            StatusCode::TransactionConflict
        );
        assert_eq!(run(&r, Request::Read)?, Reply::Dirty(Some(ChunkVer(1))));
        run(&r, Request::Commit(ChunkVer(2)))?;
        run(&r, Request::Install(second.clone()))?;
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: Some(second),
                pending: None
            })
        );
        run(&r, Request::Install(image(5, b"five")))?;
        assert!(run(&r, Request::Install(image(4, b"four"))).is_err());
        assert_eq!(r.engine.used_slots(), 1);
        Ok(())
    }

    #[test]
    fn interleaved_batch_preserves_order_tombstones_absence_and_eof() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        let first = image(1, b"abcdef");
        let removed = update(Some(&first), crate::Mutation::Remove);
        for (key, image) in [
            (1, first),
            (2, removed),
            (3, image(4, b"")),
            (5, image(3, b"hi")),
        ] {
            r.engine
                .put(ChunkId::new([key]), image.version, &image.bytes)?;
        }
        let request = Request::ReadBatch(vec![
            range(1, 2, 1),
            range(5, 0, 2),
            range(2, 0, 4),
            range(1, 4, 9),
            range(4, 0, 1),
            range(1, 6, 1),
            range(3, 0, 1),
            range(1, 7, 1),
            range(1, 2, 1),
        ]);
        let clean = |version: Option<u32>, data: Option<&'static [u8]>| ReadPart::Clean {
            version: version.map(ChunkVer),
            data: data.map(Bytes::from_static),
        };
        assert_eq!(
            run(&r, request)?,
            Reply::Batch(vec![
                clean(Some(1), Some(b"c")),
                clean(Some(3), Some(b"hi")),
                clean(Some(2), None),
                clean(Some(1), Some(b"ef")),
                clean(None, None),
                clean(Some(1), Some(b"")),
                clean(Some(4), Some(b"")),
                clean(Some(1), Some(b"")),
                clean(Some(1), Some(b"c")),
            ])
        );
        Ok(())
    }

    #[test]
    fn grouped_and_permuted_replies_agree_with_individual_reads() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let first = image(1, b"001122");
        let deleted = update(Some(&first), crate::Mutation::Remove);
        for (id, value) in [(1, first), (2, deleted), (4, image(1, b"abc"))] {
            r.engine
                .put(ChunkId::new([id]), value.version, &value.bytes)?;
        }
        r.engine
            .stage(ChunkId::new([4]), ChunkVer(2), &image(2, b"next").bytes)?;
        let mut ranges = vec![
            range(1, 0, 1),
            range(1, 3, 4),
            range(2, 0, 9),
            range(3, 1, 2),
            range(4, 0, 1),
            range(4, 2, 1),
        ];
        let expected = ranges
            .iter()
            .map(|range| {
                let bytes = r.read_batch(std::slice::from_ref(range))?;
                let request =
                    Request::ReadBatch(vec![range.clone()]).packet(CHAIN, EPOCH, &range.id, 7)?;
                let Reply::Batch(mut parts) = Reply::decode(&request.response(bytes))? else {
                    unreachable!()
                };
                Ok(parts.remove(0))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut parts = expected;
        for _ in 0..ranges.len() {
            let packet =
                Request::ReadBatch(ranges.clone()).packet(CHAIN, EPOCH, &ranges[0].id, 8)?;
            let reference = Reply::Batch(parts.clone()).packet(&packet)?;
            let actual = r.handle(packet)?;
            assert_eq!(actual.encode()?, reference.encode()?);
            ranges.rotate_left(1);
            parts.rotate_left(1);
        }
        Ok(())
    }

    #[test]
    fn batch_rejects_invalid_cached_images_even_past_eof() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        run(&r, Request::Publish(image(1, b"ok")))?;
        // An extent CRC can be valid even when the value header is malformed.
        let mut bytes = image(1, b"bad").bytes.to_vec();
        bytes[5] = 1; // reserved
        let chunk = r.engine.put(ChunkId::new([2]), ChunkVer(1), &bytes)?;
        r.cache.read(&chunk, false)?;
        let batch = Request::ReadBatch(vec![range(1, 0, 2), range(2, 9, 1)]);
        assert_eq!(
            run(&r, batch).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        assert!(r.locks.0.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn dirty_read_does_not_access_either_extent_but_scrub_still_does() -> Result<()> {
        let disk = Disk::new();
        let replica = disk.open(false);
        assert_eq!(run(&replica, Request::Read)?, Reply::Visible(None));
        run(&replica, Request::Stage(image(1, b"old")))?;
        assert_eq!(run(&replica, Request::Read)?, Reply::Dirty(None));
        let batch = Request::ReadBatch(vec![range(1, 0, 1), range(1, 8, 1)]);
        assert_eq!(
            run(&replica, batch.clone())?,
            Reply::Batch(vec![ReadPart::Dirty(None); 2])
        );
        run(&replica, Request::Commit(ChunkVer(1)))?;
        run(&replica, Request::Stage(image(2, b"new")))?;
        // Corrupt both versions after staging. Dirty reads should ask the
        // tail, while scrub and recovery must check actual disk contents.
        let file = fs::OpenOptions::new()
            .write(true)
            .open(disk.0.join("extents.bin"))?;
        for slot in 0..2 {
            file.write_all_at(
                b"!",
                slot * u64::from(threefs_chunk::EngineConfig::default().slot_size),
            )?;
        }
        assert_eq!(
            run(&replica, Request::Read)?,
            Reply::Dirty(Some(ChunkVer(1)))
        );
        assert_eq!(
            run(&replica, batch)?,
            Reply::Batch(vec![ReadPart::Dirty(Some(ChunkVer(1))); 2])
        );
        for op in [Request::Verify, Request::Inspect] {
            assert_eq!(
                run(&replica, op).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        Ok(())
    }

    #[test]
    fn cache_tracks_handle_identity_and_scrubbing_rereads_disk() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        let first = image(1, b"one");
        run(&r, Request::Publish(first.clone()))?;
        run(&r, Request::Publish(first.clone()))?;
        let clean = Reply::View(View {
            committed: Some(first),
            pending: None,
        });
        assert_eq!(run(&r, Request::Inspect)?, clean);
        assert_eq!(run(&r, Request::Inspect)?, clean);
        let next = image(2, b"two");
        run(&r, Request::Publish(next.clone()))?;
        assert_eq!(r.engine.used_slots(), 1);
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: Some(next),
                pending: None
            })
        );

        let path = disk.0.join("extents.bin");
        let chunk = r.engine.get(&ChunkId::new([1]))?;
        let offset = u64::from(chunk.meta().position.slot)
            * u64::from(threefs_chunk::EngineConfig::default().slot_size);
        fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .write_all_at(b"!", offset)?;
        let batch = Request::ReadBatch(vec![range(1, 1, 1)]);
        assert_eq!(
            run(&r, batch.clone())?,
            Reply::Batch(vec![ReadPart::Clean {
                version: Some(ChunkVer(2)),
                data: Some(Bytes::from_static(b"w")),
            }])
        );
        for request in [
            Request::Scrub { start: None },
            batch,
            Request::Read,
            Request::Verify,
            Request::Inspect,
        ] {
            assert_eq!(
                run(&r, request).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn equal_versions_lengths_and_crcs_cannot_hide_divergence() -> Result<()> {
        use crate::{Chain, Mutation, RequestId, value};
        use threefs_core::{ChannelId, ChannelSeqNum, ClientId, FeatureFlags, NodeId};
        use threefs_net::SimNetwork;

        // Equal-length values with the same CRC32C (0x19667885) also have
        // equal CRCs after prepending the same serialized value header.
        let values = [0x2b69_e79a_1db3_0736_u64, 0xbf94_ed5f_c742_a664];
        let net = SimNetwork::new(7, Default::default())?;
        let client = net.bind(NodeId(0), |_| Err(ThreeFsError::unimplemented("client")))?;
        let peers = [NodeId(1), NodeId(2)];
        let chain = Chain::new(CHAIN, EPOCH, peers.to_vec(), client)?;
        let disks = [Disk::new(), Disk::new()];
        let id = ChunkId::new(b"collision");
        let mut checksums = Vec::new();
        for ((disk, value), node) in disks.iter().zip(values).zip(peers) {
            let replica = disk.open(node == peers[1]);
            let write = Mutation::Write {
                offset: 0,
                data: value.to_be_bytes().to_vec().into(),
            };
            let request = RequestId {
                client: ClientId(5),
                channel: ChannelId(0),
                sequence: ChannelSeqNum(1),
            };
            let value::Outcome::Update(image) =
                value::apply(None, request, &write, FeatureFlags::SKIP_DEDUPLICATION)?
            else {
                unreachable!()
            };
            let chunk = replica
                .engine
                .put(id.clone(), image.version, &image.bytes)?;
            checksums.push(chunk.meta().checksum);
            net.bind(node, move |msg| replica.handle(msg))?;
        }
        assert_eq!(checksums[0], checksums[1]);
        assert_eq!(
            chain.verify().await.unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        assert_eq!(
            chain.resync(peers[0]).await.unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        for (node, value) in peers.into_iter().zip(values) {
            assert_eq!(
                chain.read(node, &id).await?.unwrap().as_ref(),
                value.to_be_bytes()
            );
        }
        Ok(())
    }

    #[test]
    fn a_hot_shard_bounds_both_payload_bytes_and_entry_count() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        let mut keys = (0_u32..)
            .map(|i| ChunkId::new(i.to_be_bytes()))
            .filter(|id| (crc32c(id.as_bytes()) as usize).is_multiple_of(r.cache.0.len()));
        for (size, capacity) in [(1, SHARD_ENTRIES), (65536, SHARD_BYTES / 65536)] {
            let bytes = vec![7; size];
            for id in keys.by_ref().take(capacity + 1) {
                let chunk = r.engine.put(id, ChunkVer(1), &bytes)?;
                let first = r.cache.read(&chunk, false)?;
                let hit = r.cache.read(&chunk, false)?;
                assert_eq!(first.as_ptr(), hit.as_ptr());
            }
            assert_eq!(r.cache.0[0].lock().unwrap().len(), capacity);
            r.clear_cache();
        }
        Ok(())
    }

    #[test]
    fn key_gates_share_reads_and_reclaim_after_errors() -> Result<()> {
        let locks = KeyLocks::default();
        let key = ChunkId::new([1]);
        locks.run(&key, true, || {
            let gate = locks.0.lock().unwrap()[&key].clone();
            assert!(gate.try_read().is_ok());
            assert!(gate.try_write().is_err());
            locks.run(&ChunkId::new([2]), false, || Ok(()))
        })?;
        let failed: Result<()> = locks.run(&key, false, || {
            let gate = locks.0.lock().unwrap()[&key].clone();
            assert!(gate.try_read().is_err());
            Err(mismatch("expected test failure"))
        });
        assert!(failed.is_err());
        assert!(locks.0.lock().unwrap().is_empty());
        Ok(())
    }
}
