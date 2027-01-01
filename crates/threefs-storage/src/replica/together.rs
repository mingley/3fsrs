//! Small writes of different keys that one thread makes together, with one
//! sync for the data of all and one for their log records. Only the usual case
//! goes this way, the next version of a key that nobody is busy with. It can
//! neither wait for another key nor fail alone. Everything else, including any
//! error of a single write, is left to [`Replica::handle`].

use super::*;
use threefs_chunk::Batch;

/// The reply to one request. `None` if it has to go alone, in which case
/// nothing has changed.
pub(crate) type Answer = Option<Result<MessagePacket>>;

/// Requests that can share a thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Syncs data first.
    Data,
    /// Only writes to the log.
    Log,
}

/// Larger requests spend their time on writing rather than on thread switches,
/// so they get a thread of their own.
const SMALL: usize = 96 << 10;

struct Job {
    id: ChunkId,
    write: Write,
}

enum Write {
    Image(Image),
    Patch(Patch),
    Prepare(u64, Image),
    PreparePatch(u64, Patch),
    Confirm(u64, ChunkVer),
}

impl Write {
    /// Preparing data leaves the key free for reads and other writes.
    fn takes_key(&self) -> bool {
        !matches!(self, Self::Prepare(..) | Self::PreparePatch(..))
    }
}

/// What is left to do for a write once it is durable.
enum Rest {
    Image(Image),
    Patch(Arc<Chunk>, Patch),
    Confirm(Retained),
}

enum Advance {
    Image(u64, Image),
    Patch(u64, Patch, Arc<Chunk>),
}

/// The writes and the prepared images of a batch in their order there, with the
/// number of the request.
#[derive(Default)]
struct Added {
    writes: Vec<(usize, Rest)>,
    advances: Vec<(usize, Advance)>,
}

impl Replica {
    /// Which others this request may join, if any.
    pub(crate) fn kind(packet: &MessagePacket) -> Option<Kind> {
        if packet.payload.bytes().len() > SMALL {
            return None;
        }
        Request::joins(packet)
    }

    fn job(&self, packet: &MessagePacket) -> Option<Job> {
        let (chain, epoch, id, request) = Request::decode(packet).ok()?;
        if (chain, epoch) != (self.chain, self.epoch) {
            return None;
        }
        let write = match request {
            Request::Stage(image) if !self.tail => Write::Image(image),
            Request::Publish(image) if self.tail => Write::Image(image),
            Request::Patch(PatchStep::Stage, patch) if !self.tail => Write::Patch(patch),
            Request::Patch(PatchStep::Publish, patch) if self.tail => Write::Patch(patch),
            Request::Prepare { attempt, image } => Write::Prepare(attempt, image),
            Request::Patch(PatchStep::Prepare { attempt }, patch) => {
                Write::PreparePatch(attempt, patch)
            }
            Request::Confirm { attempt, version } => Write::Confirm(attempt, version),
            _ => return None,
        };
        if let Write::Image(image) | Write::Prepare(_, image) = &write {
            value::check(image).ok()?;
        }
        Some(Job { id, write })
    }

    /// Serve these requests together. Answers that need not wait for the rest
    /// go to `answer` at once, the others are returned. `synced` runs as soon
    /// as the data of all is durable, or can no longer be.
    pub(crate) fn handle_together(
        &self,
        packets: &[MessagePacket],
        answer: impl FnMut(usize, Answer),
        synced: impl FnOnce(),
    ) -> Vec<(usize, Answer)> {
        let jobs: Vec<_> = packets.iter().map(|packet| self.job(packet)).collect();
        let gates: Vec<_> = jobs
            .iter()
            .map(|job| {
                let job = job.as_ref().filter(|job| job.write.takes_key())?;
                Some(self.locks.hold(&job.id))
            })
            .collect();
        // No floor rises past any of these versions before they are in the log.
        self.shown
            .graves()
            .accepting(|limit| Ok(self.make(packets, &jobs, &gates, limit, answer, synced)))
            .expect("errors are answers")
    }

    fn make(
        &self,
        packets: &[MessagePacket],
        jobs: &[Option<Job>],
        gates: &[Option<KeyGate>],
        limit: Limit,
        mut answer: impl FnMut(usize, Answer),
        synced: impl FnOnce(),
    ) -> Vec<(usize, Answer)> {
        let mut owned = Vec::new();
        let mut batch = self.engine.batch();
        let mut added = Added::default();
        for (n, (job, gate)) in jobs.iter().zip(gates).enumerate() {
            // A key that occurs twice is busy the second time.
            let held = gate.as_ref().map(|gate| gate.try_alone());
            let joined = match (job, &held) {
                (None, _) | (_, Some(None)) => None,
                (Some(job), _) => self.join(job, limit, &mut batch),
            };
            if joined.is_some() {
                owned.extend(held.flatten());
            }
            match joined {
                Some(Joined::Write(rest)) => added.writes.push((n, rest)),
                Some(Joined::Advance(advance)) => added.advances.push((n, advance)),
                None => answer(n, None),
            }
        }
        let data = batch.sync();
        synced();
        let Added { writes, advances } = added;
        let data = match data {
            Ok(data) => data,
            Err(error) => {
                let all = advances.iter().map(|(n, _)| *n);
                let all = all.chain(writes.iter().map(|(n, _)| *n));
                return self.fail(all, error);
            }
        };
        for ((n, advance), data) in advances.into_iter().zip(data) {
            self.early.add(self.arrival(advance, data));
            answer(n, Some(Reply::Ack.packet(&packets[n])));
        }
        faults::log(&self.engine);
        let chunks = match batch.publish() {
            Ok(chunks) => chunks,
            Err(error) => return self.fail(writes.iter().map(|(n, _)| *n), error),
        };
        let done = writes.into_iter().zip(chunks).map(|((n, rest), chunk)| {
            match rest {
                Rest::Image(image) => self.cache.written(&chunk, &image),
                Rest::Patch(base, patch) => self
                    .cache
                    .remember(&chunk, self.cache.patched(&base, &patch)),
                Rest::Confirm(retained) => self.cache.remember(&chunk, retained),
            }
            (n, Some(Reply::Ack.packet(&packets[n])))
        });
        done.collect()
    }

    fn fail(&self, all: impl Iterator<Item = usize>, error: ThreeFsError) -> Vec<(usize, Answer)> {
        let error = self.explain(error);
        all.map(|n| (n, Some(Err(error.clone())))).collect()
    }

    fn arrival(&self, advance: Advance, data: Prepared) -> Arrival {
        let (attempt, retained) = match advance {
            Advance::Image(attempt, image) => (
                attempt,
                Retained::of(&image, |bytes| data.block_sums(bytes)),
            ),
            Advance::Patch(attempt, patch, base) => (attempt, self.cache.patched(&base, &patch)),
        };
        Arrival {
            attempt,
            data,
            retained,
        }
    }

    /// Make one request part of the batch, if it is a usual one. The caller has
    /// the lock of its key, unless it only prepares something.
    fn join<'a>(&self, job: &'a Job, limit: Limit, batch: &mut Batch<'a>) -> Option<Joined> {
        let id = &job.id;
        match &job.write {
            Write::Image(image) => {
                let replaces = self.is_next(id, image.version, limit)?;
                let reserve = replaces && value::is_tombstone(image);
                faults::write(&self.engine, reserve).ok()?;
                self.shown.graves().bury(id, image);
                self.early.remove(id);
                batch
                    .write(id, image.version, &image.bytes, !self.tail, reserve)
                    .then(|| Joined::Write(Rest::Image(image.clone())))
            }
            Write::Patch(patch) => {
                let base = self.clean_base(id, patch)?;
                faults::write(&self.engine, false).ok()?;
                self.early.remove(id);
                let changes = patch.slices();
                batch
                    .write_patch(id, &engine_patch(patch, &changes), !self.tail)
                    .then(|| Joined::Write(Rest::Patch(base, patch.clone())))
            }
            Write::Prepare(attempt, image) => {
                self.is_next(id, image.version, limit)?;
                faults::write(&self.engine, false).ok()?;
                self.shown.graves().bury(id, image);
                batch
                    .prepare(id, image.version, &image.bytes)
                    .then(|| Joined::Advance(Advance::Image(*attempt, image.clone())))
            }
            Write::PreparePatch(attempt, patch) => {
                let base = self.clean_base(id, patch)?;
                faults::write(&self.engine, false).ok()?;
                let changes = patch.slices();
                batch
                    .prepare_patch(id, &engine_patch(patch, &changes))
                    .then(|| Joined::Advance(Advance::Patch(*attempt, patch.clone(), base)))
            }
            Write::Confirm(attempt, version) => {
                self.is_next(id, *version, limit)?;
                let arrival = self.early.find(id, *attempt, *version)?;
                let Arrival { data, retained, .. } = arrival;
                match batch.write_prepared(id, data, !self.tail) {
                    None => Some(Joined::Write(Rest::Confirm(retained))),
                    Some(data) => {
                        self.early.add(Arrival {
                            attempt: *attempt,
                            data,
                            retained,
                        });
                        None
                    }
                }
            }
        }
    }

    /// Whether `version` replaces another one. `None` unless it is the next one
    /// of a key without a write in progress, by what the index knows.
    fn is_next(&self, id: &ChunkId, version: ChunkVer, limit: Limit) -> Option<bool> {
        if self.engine.pending(id).is_some() {
            return None;
        }
        let current = self.committed(id).ok()?;
        Shown::follows_directly(current.as_deref(), version, limit).then_some(current.is_some())
    }

    /// The version that `patch` changes, if no other write is in progress.
    fn clean_base(&self, id: &ChunkId, patch: &Patch) -> Option<Arc<Chunk>> {
        if self.engine.pending(id).is_some() {
            return None;
        }
        self.base(id, patch).ok()?
    }
}

enum Joined {
    Write(Rest),
    Advance(Advance),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Mutation, RequestId};
    use std::cell::Cell;
    use std::fs;
    use std::path::PathBuf;
    use threefs_core::{ChannelId, ChannelSeqNum, ClientId, FeatureFlags};

    const CHAIN: ChainId = ChainId(3);
    const EPOCH: ChainVersion = ChainVersion(12);

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn open(name: &str, tail: bool) -> (Scratch, Replica) {
        let name = format!("threefs-together-{name}-{}", std::process::id());
        let dir = Scratch(std::env::temp_dir().join(name));
        let _ = fs::remove_dir_all(&dir.0);
        let engine = Arc::new(ChunkEngine::open(&dir.0).unwrap());
        (dir, Replica::new(engine, CHAIN, EPOCH, tail))
    }

    fn apply(old: Option<&Image>, op: &Mutation) -> Image {
        let next = old.map_or(1, |image| u64::from(image.version.get()) + 1);
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(next),
        };
        let result = value::apply(old, request, op, FeatureFlags::DEFAULT);
        let Ok(value::Outcome::Update(image)) = result else {
            unreachable!()
        };
        image
    }

    fn write(old: Option<&Image>, data: &'static [u8]) -> Image {
        let data = Bytes::from_static(data);
        apply(old, &Mutation::Write { offset: 0, data })
    }

    fn ask(request: Request, key: u8) -> MessagePacket {
        let id = ChunkId::new([key]);
        request.packet(CHAIN, EPOCH, &id, 9).unwrap()
    }

    /// The answers in the order of the requests, where `None` has to go alone.
    /// Also how many of them came before the log was written.
    fn together(r: &Replica, requests: Vec<(u8, Request)>) -> (Vec<Option<Result<Reply>>>, usize) {
        let packets: Vec<_> = requests.into_iter().map(|(k, r)| ask(r, k)).collect();
        for packet in &packets {
            assert!(Replica::kind(packet).is_some());
        }
        let mut answers: Vec<_> = packets.iter().map(|_| None).collect();
        let synced = Cell::new(false);
        let early = Cell::new(0);
        let rest = r.handle_together(
            &packets,
            |n, answer| {
                early.set(early.get() + usize::from(synced.get()));
                answers[n] = Some(answer);
            },
            || synced.set(true),
        );
        for (n, answer) in rest {
            assert!(answers[n].replace(answer).is_none());
        }
        let decode = |answer: Answer| answer.map(|reply| Reply::decode(&reply?));
        let answers = answers.into_iter().map(|a| decode(a.expect("no answer")));
        (answers.collect(), early.get())
    }

    fn read(r: &Replica, key: u8) -> Reply {
        r.clear_cache();
        Reply::decode(&r.handle(ask(Request::Read, key)).unwrap()).unwrap()
    }

    #[test]
    fn only_unusual_requests_are_left_to_go_alone() {
        let (_dir, r) = open("mixed", false);
        let one = write(None, b"one");
        let two = write(Some(&one), b"two");
        let three = write(Some(&two), b"three");
        for key in [2, 3, 4, 5] {
            r.handle(ask(Request::Stage(one.clone()), key)).unwrap();
        }
        r.handle(ask(Request::Commit(ChunkVer(1)), 2)).unwrap();
        r.handle(ask(Request::Commit(ChunkVer(1)), 5)).unwrap();
        let mut damaged = two.clone();
        damaged.bytes = Bytes::from_static(b"no image");
        let ahead = |image: &Image| Request::Prepare {
            attempt: 7,
            image: image.clone(),
        };
        let removal = apply(Some(&one), &Mutation::Remove);
        let (answers, early) = together(
            &r,
            vec![
                (1, Request::Stage(one.clone())),
                // The same key again, also with a later version.
                (1, Request::Stage(one.clone())),
                (1, Request::Stage(two.clone())),
                (2, Request::Stage(two.clone())),
                // A repetition, a successor of a staged version, and a gap.
                (3, Request::Stage(one.clone())),
                (4, Request::Stage(two.clone())),
                (5, Request::Stage(three.clone())),
                (6, Request::Stage(damaged)),
                // Only the tail publishes.
                (7, Request::Publish(one.clone())),
                (8, ahead(&one)),
                (5, ahead(&three)),
                (5, Request::Stage(removal)),
            ],
        );
        let done = [0, 3, 9, 11];
        for (n, answer) in answers.into_iter().enumerate() {
            let expected = done.contains(&n).then_some(Ok(Reply::Ack));
            assert_eq!(answer, expected, "request {n}");
        }
        assert_eq!(early, 1);
        assert!(r.locks.0.lock().unwrap().is_empty());

        let confirm = Request::Confirm {
            attempt: 7,
            version: ChunkVer(1),
        };
        // Nothing was prepared for the second one.
        let requests = vec![(8, confirm.clone()), (1, confirm)];
        assert_eq!(together(&r, requests).0, [Some(Ok(Reply::Ack)), None]);
        for (key, version, image) in [(1, 1, &one), (2, 2, &two), (8, 1, &one)] {
            let commit = ask(Request::Commit(ChunkVer(version)), key);
            assert!(r.handle_resident(&commit).unwrap().is_ok());
            assert_eq!(read(&r, key), Reply::Visible(Some(image.clone())));
        }
    }

    #[test]
    fn the_tail_publishes_all_at_once() {
        let (_dir, r) = open("tail", true);
        let one = write(None, b"one");
        let requests = (0..30).map(|key| (key, Request::Publish(one.clone())));
        let (answers, early) = together(&r, requests.collect());
        assert!(answers.iter().all(|a| *a == Some(Ok(Reply::Ack))));
        assert_eq!(early, 0);
        for key in 0..30 {
            assert_eq!(read(&r, key), Reply::Visible(Some(one.clone())));
        }
        let commit = ask(Request::Commit(ChunkVer(1)), 1);
        assert!(r.handle_resident(&commit).is_none());
    }

    /// A commit waits for nobody, but a replica that answers reads of a staged
    /// key has to make it durable first.
    #[test]
    fn a_commit_needs_a_thread_only_if_it_has_to_wait() {
        let (_dir, r) = open("commit", false);
        let commit = ask(Request::Commit(ChunkVer(1)), 1);
        assert!(r.handle_resident(&commit).is_none(), "nothing is staged");
        r.handle(ask(Request::Stage(write(None, b"one")), 1))
            .unwrap();
        let busy = || {
            assert!(r.handle_resident(&commit).is_none());
            Ok(())
        };
        r.locks.run(&ChunkId::new([1]), true, busy).unwrap();
        r.settle();
        assert!(r.handle_resident(&commit).is_none());
        r.settles.store(false, Ordering::SeqCst);
        assert!(r.handle_resident(&commit).unwrap().is_ok());
    }
}
