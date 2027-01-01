//! Threads for small writes to one replica. A write that finds no thread at
//! work starts one and so waits for nobody. The others are picked up together
//! by the next round, see [`Replica::handle_together`].
//!
//! Only one thread at a time collects writes and syncs their data. Once that
//! is done, the next one may begin while this one writes the log. Records for
//! data that is durable already have a queue of their own, so that they need
//! not wait for data that others sync.

use std::mem;
use std::sync::{Arc, Mutex};
use std::thread;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::MessagePacket;
use tokio::sync::oneshot;

use crate::health::Health;
use crate::replica::{Answer, Kind};
use crate::session::Admitted;

/// Holds admission, like a thread of its own would.
struct Item {
    admitted: Admitted,
    node: NodeId,
    packet: MessagePacket,
    answer: oneshot::Sender<Answer>,
}

#[derive(Default)]
struct Queue {
    items: Vec<Item>,
    /// A thread collects items, or is about to.
    busy: bool,
}

/// Outlives the replica, but then it is empty and holds no engine.
#[derive(Default)]
struct Lane(Mutex<Queue>);

#[derive(Clone, Default)]
pub(crate) struct Lanes {
    data: Arc<Lane>,
    log: Arc<Lane>,
}

fn aborted() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Internal, "storage task aborted")
}

impl Lanes {
    /// Returns once this request is served, or `None` if it has to go alone.
    /// It is carried out even if the caller disappears, unless it has to.
    pub(crate) fn join(
        &self,
        kind: Kind,
        admitted: Admitted,
        node: NodeId,
        packet: MessagePacket,
        disk: Option<&Arc<Health>>,
    ) -> impl Future<Output = Result<Answer>> + use<> {
        let lane = match kind {
            Kind::Data => &self.data,
            Kind::Log => &self.log,
        };
        let (answer, result) = oneshot::channel();
        let starts = {
            let mut queue = lane.0.lock().unwrap();
            queue.items.push(Item {
                admitted,
                node,
                packet,
                answer,
            });
            !mem::replace(&mut queue.busy, true)
        };
        if starts {
            Worker::start(lane, disk.cloned());
        }
        async move { result.await.map_err(|_| aborted()) }
    }
}

/// The thread that collects the items of a lane, as long as `collects`.
struct Worker {
    lane: Arc<Lane>,
    disk: Option<Arc<Health>>,
    collects: bool,
}

impl Worker {
    /// The caller has made the lane busy.
    fn start(lane: &Arc<Lane>, disk: Option<Arc<Health>>) {
        let worker = Self {
            lane: Arc::clone(lane),
            disk: disk.clone(),
            collects: true,
        };
        match disk {
            Some(disk) => disk.occupy(move || worker.run()),
            None => drop(tokio::task::spawn_blocking(move || worker.run())),
        }
    }

    fn run(mut self) {
        while self.collects {
            let items = {
                let mut queue = self.lane.0.lock().unwrap();
                if queue.items.is_empty() {
                    queue.busy = false;
                    self.collects = false;
                }
                mem::take(&mut queue.items)
            };
            // Their callers know already that the disk is lost.
            let lost = self.disk.as_ref().is_some_and(|d| d.failure().is_some());
            if !lost && !items.is_empty() {
                self.serve(items);
            }
        }
    }

    fn serve(&mut self, items: Vec<Item>) {
        let _running = self.disk.as_ref().map(Health::begin);
        let node = items[0].node;
        let mut admitted = Vec::with_capacity(items.len());
        let mut packets = Vec::with_capacity(items.len());
        let mut callers = Vec::with_capacity(items.len());
        for item in items {
            admitted.push(item.admitted);
            packets.push(item.packet);
            callers.push(Some(item.answer));
        }
        let mut answer = |n: usize, answer| {
            let caller: Option<oneshot::Sender<Answer>> = callers[n].take();
            // It may have disappeared.
            caller.map(|caller| caller.send(answer));
        };
        // All were admitted through the gate of this very replica.
        let replica = admitted[0].as_ref().and_then(|m| m.get(&node));
        let Some(replica) = replica else {
            return;
        };
        let overlaps = Arc::ptr_eq(&self.lane, &replica.lanes().data);
        let answers = replica.handle_together(&packets, &mut answer, || {
            if overlaps {
                self.hand_over();
            }
        });
        // Whoever has an answer may close the engine and open it again.
        drop(admitted);
        for (n, result) in answers {
            answer(n, result);
        }
    }

    /// Let another thread collect what arrived in the meantime.
    fn hand_over(&mut self) {
        self.collects = false;
        let waiting = {
            let mut queue = self.lane.0.lock().unwrap();
            queue.busy = !queue.items.is_empty();
            queue.busy
        };
        if waiting {
            Self::start(&self.lane, self.disk.clone());
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if !self.collects {
            return;
        }
        if thread::panicking() {
            self.hand_over();
            return;
        }
        // It never ran, because the runtime ends or the disk is lost.
        let _unserved = {
            let mut queue = self.lane.0.lock().unwrap();
            queue.busy = false;
            mem::take(&mut queue.items)
        };
    }
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::Duration;

    use bytes::Bytes;
    use threefs_chunk::ChunkEngine;
    use threefs_core::{ChainId, ChainVersion, ChunkId, ChunkVer, FeatureFlags};
    use threefs_core::{ChannelId, ChannelSeqNum, ClientId};
    use tokio::sync::RwLock;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::faults::plan::{WriteFault, fail_writes};
    use crate::health::DISK_THREADS;
    use crate::session::{Gate, serve_watched};
    use crate::wire::{Image, Reply, Request};
    use crate::{Mutation, Replica, RequestId, value};

    const CHAIN: ChainId = ChainId(1);
    const EPOCH: ChainVersion = ChainVersion(1);
    const NODE: NodeId = NodeId(1);
    const LIMIT: Duration = Duration::from_micros(800);

    struct Disk {
        dir: PathBuf,
        engine: Arc<ChunkEngine>,
        gate: Arc<Gate>,
        health: Arc<Health>,
    }

    impl Drop for Disk {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    fn key(n: u8) -> ChunkId {
        ChunkId::new([n])
    }

    fn image() -> Image {
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(1),
        };
        let write = Mutation::Write {
            offset: 0,
            data: Bytes::from_static(b"value"),
        };
        let result = value::apply(None, request, &write, FeatureFlags::DEFAULT);
        let Ok(value::Outcome::Update(image)) = result else {
            unreachable!()
        };
        image
    }

    fn ahead() -> Request {
        Request::Prepare {
            attempt: 1,
            image: image(),
        }
    }

    impl Disk {
        fn new(name: &str) -> Self {
            let name = format!("threefs-lane-{name}-{}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            let _ = fs::remove_dir_all(&dir);
            let engine = Arc::new(ChunkEngine::open(&dir).unwrap());
            let replica = Replica::new(Arc::clone(&engine), CHAIN, EPOCH, false);
            let health = Arc::new(Health::new(LIMIT));
            health.examine(0, Ok(()));
            Self {
                dir,
                engine,
                gate: Arc::new(RwLock::new(Some([(NODE, replica)].into()))),
                health,
            }
        }

        fn inject(&self, fault: Option<WriteFault>) {
            fail_writes(&self.engine, fault);
        }

        fn send(&self, n: u8, request: Request) -> JoinHandle<Result<Reply>> {
            let gate = Arc::downgrade(&self.gate);
            let health = Arc::clone(&self.health);
            let packet = request.packet(CHAIN, EPOCH, &key(n), 7).unwrap();
            tokio::spawn(async move {
                Reply::decode(&serve_watched(gate, NODE, packet, &health).await?)
            })
        }

        fn stage(&self, n: u8) -> JoinHandle<Result<Reply>> {
            self.send(n, Request::Stage(image()))
        }

        fn queued(&self) -> usize {
            let admitted = self.gate.try_read().unwrap();
            let lanes = admitted.as_ref().unwrap()[&NODE].lanes();
            lanes.data.0.lock().unwrap().items.len()
        }

        async fn until(&self, reached: impl Fn(&Self) -> bool) {
            let wait = async {
                while !reached(self) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            let limit = Duration::from_secs(20);
            tokio::time::timeout(limit, wait)
                .await
                .expect("no progress");
        }

        /// Start a write that hangs, so that later ones queue behind it.
        async fn hang(&self, n: u8) -> JoinHandle<Result<Reply>> {
            self.inject(Some(WriteFault::Hangs));
            let hung = self.stage(n);
            self.until(|disk| disk.is_busy() && disk.queued() == 0)
                .await;
            hung
        }

        fn is_busy(&self) -> bool {
            let admitted = self.gate.try_read().unwrap();
            let lanes = admitted.as_ref().unwrap()[&NODE].lanes();
            lanes.data.0.lock().unwrap().busy
        }

        fn has(&self, n: u8) -> bool {
            self.engine.pending(&key(n)).is_some()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writes_that_arrive_during_a_round_share_the_next_one() {
        let disk = Disk::new("share");
        let first = disk.hang(0).await;
        let others: Vec<_> = (1..=20).map(|n| disk.stage(n)).collect();
        // The second attempt of the same write finds its key busy.
        let again = disk.stage(1);
        disk.until(|disk| disk.queued() == 21).await;
        disk.inject(None);
        for write in others.into_iter().chain([first, again]) {
            assert_eq!(write.await.unwrap(), Ok(Reply::Ack));
        }
        assert!((0..=20).all(|n| disk.has(n)));
        disk.until(|disk| !disk.is_busy()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_disk_releases_its_callers_and_keeps_admission() {
        let disk = Disk::new("hang");
        let hung = disk.hang(1).await;
        let queued = disk.stage(2);
        disk.until(|disk| disk.queued() == 1).await;
        for step in 1..=5 {
            disk.health.examine(step * 200, Ok(()));
        }
        for write in [hung, queued, disk.stage(3)] {
            let error = write.await.unwrap().unwrap_err();
            assert_eq!(error.code(), StatusCode::Unavailable);
        }
        assert!(disk.gate.try_write().is_err(), "the disk may still write");
        disk.inject(None);
        drop(disk.gate.write().await);
        assert_eq!([1, 2, 3].map(|n| disk.has(n)), [true, false, false]);
    }

    /// Another thread syncs data while one writes the log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn neither_the_log_nor_a_busy_key_holds_up_data() {
        let disk = Disk::new("overlap");
        disk.inject(Some(WriteFault::LogHangs));
        let first = disk.stage(1);
        disk.until(|disk| disk.engine.used_slots() == 1).await;
        let same = disk.stage(1);
        for n in 2..5 {
            assert_eq!(disk.send(n, ahead()).await.unwrap(), Ok(Reply::Ack));
        }
        assert!(!first.is_finished() && !same.is_finished());
        disk.inject(None);
        assert_eq!(first.await.unwrap(), Ok(Reply::Ack));
        assert_eq!(same.await.unwrap(), Ok(Reply::Ack));
        let confirm = Request::Confirm {
            attempt: 1,
            version: ChunkVer(1),
        };
        assert_eq!(disk.send(2, confirm).await.unwrap(), Ok(Reply::Ack));
        assert!(disk.has(2) && !disk.has(3));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_ends_without_its_caller() {
        let disk = Disk::new("abandoned");
        let hung = disk.hang(1).await;
        let queued = disk.stage(2);
        disk.until(|disk| disk.queued() == 1).await;
        for write in [hung, queued] {
            write.abort();
            assert!(write.await.unwrap_err().is_cancelled());
        }
        assert!(disk.gate.try_write().is_err());
        disk.inject(None);
        drop(disk.gate.write().await);
        assert!(disk.has(1) && disk.has(2));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panic_fails_its_own_round_only() {
        let disk = Disk::new("panic");
        let first = disk.hang(1).await;
        let queued = disk.stage(2);
        disk.until(|disk| disk.queued() == 1).await;
        disk.inject(Some(WriteFault::Panics));
        let error = first.await.unwrap().unwrap_err();
        assert_eq!(error.code(), StatusCode::Internal);
        assert_eq!(queued.await.unwrap(), Ok(Reply::Ack));
        assert_eq!(disk.stage(1).await.unwrap(), Ok(Reply::Ack));
        disk.until(|disk| !disk.is_busy()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lost_disk_without_a_free_thread_gives_up_its_queue() {
        let disk = Disk::new("threads");
        let (release, blocked) = mpsc::channel::<()>();
        let blocked = Arc::new(Mutex::new(blocked));
        let mut stuck = Vec::new();
        for _ in 0..DISK_THREADS {
            let (health, blocked) = (Arc::clone(&disk.health), Arc::clone(&blocked));
            stuck.push(tokio::spawn(async move {
                let work = move || {
                    let _ = blocked.lock().unwrap().recv();
                    Ok(())
                };
                health.run(work).await
            }));
        }
        disk.until(|disk| disk.health.is_exhausted()).await;
        let write = disk.stage(1);
        disk.until(|disk| disk.queued() == 1).await;
        disk.health.fail("test");
        assert!(write.await.unwrap().is_err());
        drop(disk.gate.write().await);
        assert!(!disk.is_busy() && !disk.has(1));
        drop(release);
    }
}
