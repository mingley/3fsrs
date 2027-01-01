use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use bytes::Bytes;

use super::super::tests::{Attempt, Directory, Fault, Random, list, lists_of, verify};
use super::*;
use crate::{Transaction, TransactionalKv};

type Member = Replica<Office, Link>;

/// Messages between replicas, and to the arbiter, with faults.
struct Net {
    members: Mutex<HashMap<NodeId, Weak<Member>>>,
    blocked: Mutex<HashSet<(NodeId, NodeId)>>,
    /// Lost messages and lost replies in percent.
    loss: AtomicU32,
    random: Mutex<Random>,
}

const ARBITER: NodeId = NodeId(100);

impl Net {
    fn draw(&self, end: u64) -> u64 {
        self.random.lock().unwrap().below(end)
    }

    /// One way. False if the message is lost.
    async fn pass(&self, from: NodeId, to: NodeId) -> bool {
        if self.draw(10) == 0 {
            sleep(Duration::from_micros(self.draw(15_000))).await;
        }
        let lost = self.draw(100) < u64::from(self.loss.load(Ordering::Relaxed));
        !lost && !self.blocked.lock().unwrap().contains(&(from, to))
    }

    fn cut(&self, node: NodeId, others: &[NodeId]) {
        let mut blocked = self.blocked.lock().unwrap();
        for &other in others {
            // Sometimes only one direction fails.
            match self.draw(4) {
                0 => {
                    blocked.insert((node, other));
                }
                1 => {
                    blocked.insert((other, node));
                }
                _ => blocked.extend([(node, other), (other, node)]),
            }
        }
    }
}

fn lost() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "lost message")
}

struct Link(Arc<Net>, NodeId);

impl ReplicaNetwork for Link {
    async fn call(&self, to: NodeId, request: MessagePacket) -> Result<MessagePacket> {
        if !self.0.pass(self.1, to).await {
            // A sender does not learn about a loss.
            return std::future::pending().await;
        }
        let member = self.0.members.lock().unwrap().get(&to).cloned();
        let member = member
            .and_then(|member| member.upgrade())
            .ok_or_else(lost)?;
        let work = member.handle(request);
        drop(member);
        // It goes on even if the sender gives up.
        let reply = tokio::spawn(work).await.map_err(|_| lost())?;
        if !self.0.pass(to, self.1).await {
            return std::future::pending().await;
        }
        reply
    }
}

struct Office {
    net: Arc<Net>,
    node: NodeId,
    register: LocalArbiter,
}

impl Arbiter for Office {
    async fn view(&self) -> Result<View> {
        if !self.net.pass(self.node, ARBITER).await || !self.net.pass(ARBITER, self.node).await {
            return Err(lost());
        }
        self.register.view().await
    }

    async fn replace(&self, next: View) -> Result<bool> {
        if !self.net.pass(self.node, ARBITER).await {
            return Err(lost());
        }
        if self.net.draw(10) == 0 {
            // The caller gives up, and it happens later.
            let (register, delay) = (self.register.clone(), self.net.draw(60));
            tokio::spawn(async move {
                sleep(Duration::from_millis(delay)).await;
                let _ = register.replace(next).await;
            });
            return Err(lost());
        }
        let done = self.register.replace(next).await;
        if !self.net.pass(ARBITER, self.node).await {
            return Err(lost());
        }
        done
    }
}

struct Group {
    nodes: Vec<NodeId>,
    net: Arc<Net>,
    register: LocalArbiter,
    /// Transactions that a backup answered.
    backup_reads: AtomicU32,
    directories: HashMap<NodeId, Directory>,
    members: Mutex<HashMap<NodeId, Arc<Member>>>,
    checkpoint_bytes: u64,
    lease: Duration,
}

impl Drop for Group {
    fn drop(&mut self) {
        // Before their directories go.
        self.members.lock().unwrap().clear();
    }
}

impl Group {
    fn new(size: u32, seed: u64, checkpoint_bytes: u64) -> Self {
        let nodes: Vec<NodeId> = (1..=size).map(NodeId).collect();
        Self {
            net: Arc::new(Net {
                members: Mutex::default(),
                blocked: Mutex::default(),
                loss: AtomicU32::new(0),
                random: Mutex::new(Random(seed)),
            }),
            register: LocalArbiter::new(NodeId(1)),
            backup_reads: AtomicU32::new(0),
            directories: nodes.iter().map(|&n| (n, Directory::new())).collect(),
            members: Mutex::default(),
            nodes,
            checkpoint_bytes,
            // Long enough for a busy test machine.
            lease: Duration::from_millis(400),
        }
    }

    async fn start(&self, node: NodeId) {
        let mut options = ReplicaOptions::new(node, self.nodes.clone(), 77);
        options.partitions = 4;
        options.heartbeat = Duration::from_millis(10);
        options.lease = self.lease;
        options.log = LogOptions {
            checkpoint_bytes: self.checkpoint_bytes,
            preallocate_bytes: 64 << 10,
            // Some copies keep little in memory.
            memory_bytes: [u64::MAX, 0, 4000][self.net.draw(3) as usize],
        };
        for attempt in 0.. {
            let arbiter = Office {
                net: Arc::clone(&self.net),
                node,
                register: self.register.clone(),
            };
            let link = Link(Arc::clone(&self.net), node);
            let root = &self.directories[&node].0;
            match Replica::start(root, arbiter, link, options.clone()).await {
                Ok(member) => {
                    let member = Arc::new(member);
                    self.net
                        .members
                        .lock()
                        .unwrap()
                        .insert(node, Arc::downgrade(&member));
                    self.members.lock().unwrap().insert(node, member);
                    return;
                }
                // The crashed one may still finish a disk write.
                Err(error) if attempt < 200 && error.code() == StatusCode::Unavailable => {
                    sleep(Duration::from_millis(5)).await;
                }
                Err(error) => panic!("replica {node:?} does not start: {error}"),
            }
        }
    }

    fn crash(&self, node: NodeId) {
        self.members.lock().unwrap().remove(&node);
    }

    fn heal(&self) {
        self.net.blocked.lock().unwrap().clear();
        self.net.loss.store(0, Ordering::Relaxed);
    }

    fn stores(&self) -> Vec<(NodeId, PartitionedKv)> {
        let members = self.members.lock().unwrap();
        members
            .iter()
            .filter_map(|(id, member)| Some((*id, member.leading().borrow().clone()?)))
            .collect()
    }

    /// Copies that only answer reads.
    fn backups(&self) -> Vec<PartitionedKv> {
        let members = self.members.lock().unwrap();
        let copies = members.values().map(|m| m.following().borrow().clone());
        copies.flatten().collect()
    }

    /// Wait until every node is in the view, and all have the same data.
    async fn settle(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut last = String::new();
        for _ in 0..1000 {
            sleep(Duration::from_millis(10)).await;
            let view = self.register.view().await.unwrap();
            if view.members.len() < self.nodes.len() {
                last = format!("{view:?}");
                continue;
            }
            let dumps: Vec<_> = {
                let members = self.members.lock().unwrap();
                members
                    .values()
                    .filter_map(|member| member.dump())
                    .collect()
            };
            if dumps.len() == self.nodes.len() && dumps.iter().all(|dump| *dump == dumps[0]) {
                return dumps.into_iter().next().unwrap();
            }
            last = format!("{} dumps differ or are missing", dumps.len());
        }
        let members = self.members.lock().unwrap();
        let states: Vec<_> = members.iter().map(|(id, m)| (*id, m.describe())).collect();
        panic!("the group does not settle: {last}, {states:#?}");
    }

    async fn primary(&self) -> (NodeId, PartitionedKv) {
        for _ in 0..1000 {
            let view = self.register.view().await.unwrap();
            for (node, kv) in self.stores() {
                if node == view.primary && kv.log.as_ref().unwrap().current(0).await.is_ok() {
                    return (node, kv);
                }
            }
            sleep(Duration::from_millis(5)).await;
        }
        panic!("no primary");
    }
}

impl<A, N> Replica<A, N> {
    fn describe(&self) -> String {
        let (epoch, ended) = {
            let term = self.inner.term();
            (term.epoch, term.ended)
        };
        let role = match &*self.inner.role.lock().unwrap() {
            Role::Following(follower) => format!("following, ends {:?}", follower.end()),
            Role::Leading(kv) => {
                let log = &kv.log.as_ref().unwrap().shared;
                let check = log.check();
                log.quorum(|q| format!("leading, {check:?}, synced {}, {:?}", q.synced, q.peers))
            }
            Role::Closed => "closed".to_owned(),
        };
        format!(
            "epoch {epoch}, ended {ended}, {role}, {:?}",
            self.inner.failure.borrow()
        )
    }

    fn dump(&self) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        match &*self.inner.role.lock().unwrap() {
            Role::Following(follower) => Some(follower.dump()),
            Role::Leading(kv) => Some(kv.dump()),
            Role::Closed => None,
        }
    }
}

async fn put(kv: &PartitionedKv, key: &[u8], value: &[u8]) -> Result<()> {
    let mut txn = kv.begin().await?;
    txn.set(key, Bytes::copy_from_slice(value))?;
    txn.commit().await
}

async fn get(kv: &PartitionedKv, key: &[u8]) -> Result<Option<Bytes>> {
    let mut txn = kv.begin().await?;
    let value = txn.get(key).await?;
    txn.commit().await?;
    Ok(value)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_join_take_over_and_return() {
    let group = Group::new(3, 1, 1 << 30);
    group.start(NodeId(1)).await;
    // One copy is not enough to confirm anything.
    let (_, kv) = group.primary().await;
    let early = tokio::spawn({
        let kv = kv.clone();
        async move { put(&kv, b"early", b"1").await }
    });
    sleep(Duration::from_millis(100)).await;
    assert!(!early.is_finished());
    group.start(NodeId(2)).await;
    early.await.unwrap().unwrap();
    // Node 3 needs a snapshot, because the log before it is gone.
    kv.checkpoint().unwrap();
    put(&kv, b"later", b"1").await.unwrap();
    group.start(NodeId(3)).await;
    assert_eq!(group.settle().await.len(), 2);
    drop(kv);

    for round in 0..4_u8 {
        let (old, kv) = group.primary().await;
        put(&kv, b"round", &[round]).await.unwrap();
        group.crash(old);
        assert!(put(&kv, b"lost", b"1").await.is_err());
        let (new, kv) = group.primary().await;
        assert_ne!(new, old);
        assert_eq!(get(&kv, b"round").await.unwrap().unwrap()[..], [round]);
        put(&kv, b"after", &[round]).await.unwrap();
        group.start(old).await;
        assert_eq!(group.settle().await.len(), 4);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_primary_stops_to_answer_before_another_starts() {
    let group = Group::new(3, 2, 1 << 30);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    group.settle().await;
    let (old, kv) = group.primary().await;
    put(&kv, b"key", b"old").await.unwrap();
    let others: Vec<_> = group.nodes.iter().copied().filter(|n| *n != old).collect();
    {
        let mut blocked = group.net.blocked.lock().unwrap();
        for other in others.into_iter().chain([ARBITER]) {
            blocked.extend([(old, other), (other, old)]);
        }
    }
    while group.register.view().await.unwrap().primary == old {
        sleep(Duration::from_millis(5)).await;
    }
    let (_, next) = group.primary().await;
    // It does not even know yet that it was replaced.
    assert!(get(&kv, b"key").await.is_err());
    put(&next, b"key", b"new").await.unwrap();
    assert!(get(&kv, b"key").await.is_err());
    group.heal();
    let dump = group.settle().await;
    assert_eq!(dump, [(b"key".to_vec(), b"new".to_vec())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_with_an_empty_disk_does_not_count() {
    let mut group = Group::new(2, 3, 1 << 30);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    group.settle().await;
    let (primary, kv) = group.primary().await;
    put(&kv, b"key", b"1").await.unwrap();
    let backup = group.nodes.iter().copied().find(|n| *n != primary).unwrap();
    group.crash(backup);
    group.crash(primary);
    drop(kv);
    group.directories.insert(backup, Directory::new());
    group.start(backup).await;
    sleep(3 * group.lease).await;
    assert!(
        group.stores().is_empty(),
        "it must not serve an empty store"
    );
    group.start(primary).await;
    assert_eq!(group.settle().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backups_answer_reads_with_the_latest_commit() {
    let group = Group::new(3, 5, 1 << 30);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    group.settle().await;
    let (primary, kv) = group.primary().await;
    let backups = group.backups();
    assert_eq!(backups.len(), 2);
    for round in 0..200_u8 {
        put(&kv, b"key", &[round]).await.unwrap();
        for backup in &backups {
            let value = get(backup, b"key").await.unwrap().unwrap();
            assert_eq!(value[..], [round]);
        }
    }
    let error = put(&backups[0], b"key", b"no").await.unwrap_err();
    assert_eq!(error.code(), StatusCode::Unavailable);
    assert_eq!(get(&kv, b"key").await.unwrap().unwrap()[..], [199]);

    // Without a primary there is no answer, not an old one.
    let others: Vec<_> = group
        .nodes
        .iter()
        .copied()
        .filter(|n| *n != primary)
        .collect();
    {
        let mut blocked = group.net.blocked.lock().unwrap();
        for other in others {
            blocked.extend([(primary, other), (other, primary)]);
        }
    }
    assert!(get(&backups[0], b"key").await.is_err());
}

/// The managers were set up anew, but the copies come from before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forgotten_view_stops_the_copies_until_a_recovery() {
    let mut group = Group::new(3, 4, 1 << 30);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    group.settle().await;
    let (_, kv) = group.primary().await;
    put(&kv, b"key", b"1").await.unwrap();
    drop(kv);
    for node in group.nodes.clone() {
        group.crash(node);
    }
    let fails = async |group: &Group, node| {
        group.start(node).await;
        let mut failure = group.members.lock().unwrap()[&node].failure();
        let error = failure.wait_for(Option::is_some).await.unwrap().clone();
        assert_eq!(error.unwrap().code(), StatusCode::VersionMismatch);
        group.crash(node);
    };
    let record = |primary| View {
        epoch: 1,
        primary,
        members: vec![primary],
    };
    *group.register.0.lock().unwrap() = record(NodeId(1));
    fails(&group, NodeId(1)).await;

    // Someone names a server without data. It must not overwrite the others.
    let (old, new) = ([NodeId(1), NodeId(2)], NodeId(3));
    group.directories.insert(new, Directory::new());
    *group.register.0.lock().unwrap() = record(new);
    group.start(new).await;
    while group.register.view().await.unwrap().epoch < 2 {
        sleep(Duration::from_millis(5)).await;
    }
    for node in old {
        // Its log can be as old as the new one. Make it clearly older.
        group.crash(new);
        *group.register.0.lock().unwrap() = record(new);
        fails(&group, node).await;
    }

    let end = async |node| loop {
        match log_end(&group.directories[&node].0, Some(77)) {
            Err(error) if error.code() == StatusCode::Unavailable => {
                sleep(Duration::from_millis(5)).await;
            }
            end => break end.unwrap(),
        }
    };
    let (first, second) = (end(old[0]).await, end(old[1]).await);
    let error = log_end(&group.directories[&old[0]].0, Some(78)).unwrap_err();
    assert_eq!(error.code(), StatusCode::InvalidArgument);
    let empty = log_end(&Directory::new().0, Some(77)).unwrap_err();
    assert_eq!(empty.code(), StatusCode::NotFound);
    let (best, node) = (first, old[0]).max((second, old[1]));
    let view = recovered_view(node, best);
    assert!(view.epoch > best.epoch && view.epoch as u32 == 1);
    let again = LogEnd {
        epoch: view.epoch + 5,
        position: 9,
    };
    assert!(recovered_view(node, again).epoch > again.epoch);
    *group.register.0.lock().unwrap() = view;
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    let dump = group.settle().await;
    assert_eq!(dump, [(b"key".to_vec(), b"1".to_vec())]);
}

/// The first primary can stop several times before its log has anything.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_group_starts_after_many_attempts() {
    let group = Group::new(3, 5, 1 << 30);
    let node = group.nodes[0];
    let root = group.directories[&node].0.clone();
    std::fs::create_dir_all(&root).unwrap();
    assert!(!log::is_new(&root, false).unwrap());
    assert!(log::is_new(&root, true).unwrap());
    group.register.0.lock().unwrap().epoch = 9;
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    let (_, kv) = group.primary().await;
    put(&kv, b"key", b"1").await.unwrap();
    group.settle().await;
    drop(kv);
    group.crash(node);
    group.start(node).await;
    // From now on an empty directory is a lost one.
    assert!(!log::is_new(&root, false).unwrap());
}

fn copy_files(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

/// An older disk of the primary must not hide changes that were confirmed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_disk_is_noticed() {
    let group = Group::new(3, 6, 1 << 30);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    group.settle().await;
    let (node, kv) = group.primary().await;
    put(&kv, b"key", b"1").await.unwrap();
    group.settle().await;
    let (root, old) = (&group.directories[&node].0, Directory::new());
    let epoch = group.register.view().await.unwrap().epoch;
    copy_files(root, &old.0);
    put(&kv, b"key", b"2").await.unwrap();
    drop(kv);

    let halt = async |nodes: &[NodeId]| {
        for &node in nodes {
            group.crash(node);
            while log_end(&group.directories[&node].0, Some(77)).is_err() {
                sleep(Duration::from_millis(5)).await;
            }
        }
    };
    // The others have what is missing. It did not change the view since.
    assert_eq!(group.register.view().await.unwrap().epoch, epoch);
    halt(&[node]).await;
    copy_files(&old.0, root);
    group.start(node).await;
    let dump = group.settle().await;
    assert_eq!(dump, [(b"key".to_vec(), b"2".to_vec())]);

    // Nobody else is there, but the view has changed since the copy.
    halt(&group.nodes).await;
    let view = View {
        epoch: group.register.view().await.unwrap().epoch + 1,
        primary: node,
        members: vec![node],
    };
    *group.register.0.lock().unwrap() = view.clone();
    copy_files(&old.0, root);
    group.start(node).await;
    let mut failure = group.members.lock().unwrap()[&node].failure();
    let error = failure.wait_for(Option::is_some).await.unwrap().clone();
    assert_eq!(error.unwrap().code(), StatusCode::VersionMismatch);

    // Someone decides to go on with it. The others have to follow.
    halt(&[node]).await;
    let mut end = log_end(root, Some(77)).unwrap();
    end.epoch = end.epoch.max(view.epoch);
    *group.register.0.lock().unwrap() = recovered_view(node, end);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    let dump = group.settle().await;
    assert_eq!(dump, [(b"key".to_vec(), b"1".to_vec())]);
}

/// Append to lists through whatever claims to be primary.
async fn client(
    group: Arc<Group>,
    seed: u64,
    stop: Arc<AtomicBool>,
    clock: Arc<AtomicU64>,
    serial: Arc<AtomicU64>,
) -> Vec<(u32, Attempt)> {
    let mut random = Random(seed);
    let mut done = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let mut stores: Vec<_> = group.stores().into_iter().map(|(_, kv)| kv).collect();
        // Half of the clients turn to any copy, also for reads after writes.
        let primaries = stores.len();
        if seed.is_multiple_of(2) {
            stores.extend(group.backups());
        }
        if stores.is_empty() {
            sleep(Duration::from_millis(2)).await;
            continue;
        }
        let at = random.below(stores.len() as u64) as usize;
        let (kv, primary) = (&stores[at], at < primaries);
        let id = serial.fetch_add(1, Ordering::SeqCst) as u32;
        let mut attempt = Attempt {
            reads: Vec::new(),
            writes: BTreeSet::new(),
            begun: clock.fetch_add(1, Ordering::SeqCst),
            ended: None,
        };
        let Ok(mut txn) = kv.begin().await else {
            sleep(Duration::from_millis(1)).await;
            continue;
        };
        let keys: BTreeSet<u8> = (0..1 + random.below(3))
            .map(|_| random.below(16) as u8 * 16)
            .collect();
        for key in keys {
            let mut writers = list(txn.get(&[key]).await.unwrap());
            attempt.reads.push((key, writers.clone()));
            if primary && random.below(3) == 0 {
                writers.push(id);
                let bytes: Vec<u8> = writers.iter().flat_map(|w| w.to_be_bytes()).collect();
                txn.set(&[key], bytes.into()).unwrap();
                attempt.writes.insert(key);
            }
        }
        match txn.commit().await {
            Ok(()) => {
                if !primary {
                    group.backup_reads.fetch_add(1, Ordering::Relaxed);
                }
                attempt.ended = Some(clock.fetch_add(1, Ordering::SeqCst));
                done.push((id, attempt));
            }
            Err(error) if error.code() == StatusCode::TransactionConflict => {}
            Err(_) if attempt.writes.is_empty() => {}
            Err(_) => done.push((id, attempt)),
        }
        // Keep the lists short enough for thousands of rounds.
        sleep(Duration::from_micros(random.below(4000))).await;
    }
    done
}

async fn torture(seed: u64, rounds: u32) -> (usize, usize, u64) {
    let mut group = Group::new(3, seed, 60 << 10);
    group.lease = Duration::from_millis(80);
    let group = Arc::new(group);
    for node in group.nodes.clone() {
        group.start(node).await;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let (clock, serial) = (Arc::default(), Arc::default());
    let clients: Vec<_> = (0..6)
        .map(|number| {
            tokio::spawn(client(
                Arc::clone(&group),
                seed * 1000 + number,
                Arc::clone(&stop),
                Arc::clone(&clock),
                Arc::clone(&serial),
            ))
        })
        .collect();
    let mut random = Random(!seed);
    for _ in 0..rounds {
        sleep(Duration::from_millis(random.below(250))).await;
        let node = group.nodes[random.below(3) as usize];
        let view = group.register.view().await.unwrap();
        // Aim at the primary half of the time.
        let node = if random.below(2) == 0 {
            view.primary
        } else {
            node
        };
        match random.below(6) {
            0 | 1 => {
                group.crash(node);
                sleep(Duration::from_millis(random.below(200))).await;
                group.start(node).await;
            }
            2 => {
                let mut others: Vec<_> =
                    group.nodes.iter().copied().filter(|n| *n != node).collect();
                others.push(ARBITER);
                others.truncate(1 + random.below(3) as usize);
                group.net.cut(node, &others);
            }
            3 => group
                .net
                .loss
                .store(random.below(25) as u32, Ordering::Relaxed),
            4 => {
                if let Some((_, kv)) = group.stores().pop() {
                    let fault = match random.below(3) {
                        0 => Fault::Sync,
                        1 => Fault::Prefix(random.next() as usize >> 8),
                        _ => Fault::Pages(random.next()),
                    };
                    kv.log.as_ref().unwrap().inject(fault);
                }
            }
            _ => group.heal(),
        }
    }
    group.heal();
    sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::Relaxed);
    let mut history = HashMap::new();
    for client in clients {
        history.extend(client.await.unwrap());
    }
    let last = lists_of(group.settle().await);
    verify(&history, &last);
    let reads = group.backup_reads.load(Ordering::Relaxed);
    assert!(reads > 20, "backups answered only {reads} transactions");
    let known = history.values().filter(|a| a.ended.is_some()).count();
    let epoch = group.register.view().await.unwrap().epoch;
    (known, history.len() - known, epoch)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn histories_stay_serializable_across_failovers() {
    // Set THREEFS_META_SEED to continue with other faults.
    let first = std::env::var("THREEFS_META_SEED").map_or(0, |seed| seed.parse().unwrap());
    let runs: Vec<_> = (first..first + 6)
        .map(|seed| tokio::spawn(torture(seed, 24)))
        .collect();
    for run in runs {
        let (known, unknown, epoch) = run.await.unwrap();
        println!("{known} known and {unknown} unknown outcomes, epoch {epoch}");
        assert!(
            known > 100 && epoch > 3,
            "the faults left too little to check"
        );
    }
}
