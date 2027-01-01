//! Managers and storage nodes in one deterministic world. Every process has
//! its own drifting clock. Messages are lost, delayed and reordered, links
//! break in one direction, and managers crash before or after a disk write.
//! After every event the test checks what clients rely on:
//!
//! - at most one manager can answer reads or grant leases,
//! - no read is older than anything read or acknowledged before it,
//! - all managers agree on the content of each routing version,
//! - a storage node is never offline in routing while its lease runs, and
//!   none of its targets goes offline then either,
//! - a disk that lost a confirmed chain version is not used again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use threefs_core::{
    ChainId, ChainVersion, LocalTargetState, NodeId, Result, StatusCode, TargetId, ThreeFsError,
};
use threefs_mgmtd::consensus::{
    Change, Disk, Envelope, Identity, Member, Outgoing, Reply, Sent, Stored, Timing, Writes,
};
use threefs_mgmtd::{
    Applied, Beat, ClusterState, Command, Fault, Heard, JoinTarget, NodeLease, Observation,
    Pending, Replica, ReplicaConfig, RoutingInfo, RoutingSource, initial_snapshot,
};
use threefs_net::Clock;

const MS: u64 = 1000;
const TIMING: Timing = Timing {
    heartbeat_micros: 100 * MS,
    election_micros: 1000 * MS,
};
const NODE_TIMEOUT: u64 = 4000 * MS;
const RPC_TIMEOUT: u64 = 300 * MS;
const CLUSTER: u64 = 7;

#[derive(Clone)]
struct Skewed {
    world: Arc<AtomicU64>,
    offset: u64,
    /// Rate in parts per thousand.
    rate: u64,
}

impl Clock for Skewed {
    fn now_micros(&self) -> u64 {
        self.offset + self.world.load(Ordering::Relaxed) * self.rate / 1000
    }
}

struct MemoryDisk {
    stored: Arc<Mutex<Stored>>,
    fault: Arc<AtomicU64>,
}

impl Disk for MemoryDisk {
    fn write(&mut self, writes: &Writes) -> Result<()> {
        let fault = self.fault.swap(0, Ordering::Relaxed);
        if fault != 1 {
            self.stored.lock().unwrap().record(writes)?;
        }
        if fault != 0 {
            return Err(ThreeFsError::new(StatusCode::Internal, "injected crash"));
        }
        Ok(())
    }
}

struct Manager {
    clock: Skewed,
    stored: Arc<Mutex<Stored>>,
    /// 1 crashes before the next write, 2 after it but before the reply.
    fault: Arc<AtomicU64>,
    replica: Option<Arc<Replica>>,
    generation: u64,
}

struct Storage {
    id: NodeId,
    clock: Skewed,
    process: u64,
    incarnation: Option<u64>,
    lease_until: u64,
    next_send: u64,
    routing: Arc<RoutingInfo>,
    /// The chain version on its disk.
    adopted: Option<ChainVersion>,
    /// It lost a version that the managers know about.
    lost: bool,
}

enum Event {
    Request {
        generation: u64,
        envelope: Envelope,
        sent: Sent,
    },
    Reply {
        to: NodeId,
        generation: u64,
        sent: Sent,
        reply: Option<Reply>,
    },
    Join {
        node: usize,
        process: u64,
        manager: NodeId,
        adopted: Option<ChainVersion>,
    },
    Joined {
        node: usize,
        process: u64,
        incarnation: u64,
        routing: Arc<RoutingInfo>,
    },
    Beat {
        node: usize,
        process: u64,
        manager: NodeId,
        incarnation: u64,
        sent: u64,
        reports: Vec<Observation>,
    },
    Superseded {
        node: usize,
        process: u64,
        incarnation: u64,
    },
    Lease {
        node: usize,
        process: u64,
        sent: u64,
        lease: NodeLease,
        routing: Arc<RoutingInfo>,
    },
}

enum Waiting {
    Client,
    Join {
        node: usize,
        process: u64,
        manager: NodeId,
    },
    Beat {
        node: usize,
        process: u64,
        manager: NodeId,
        incarnation: u64,
        sent: u64,
    },
}

#[derive(Default, Debug, PartialEq, Eq, Clone)]
struct Stats {
    terms: BTreeSet<u64>,
    acknowledged: u64,
    unknown: u64,
    expired: u64,
    crashes: u64,
    installs: u64,
    changes: u64,
    rollbacks: u64,
    digest: u64,
}

struct World {
    time: Arc<AtomicU64>,
    random: u64,
    serial: u64,
    events: BTreeMap<(u64, u64), Event>,
    managers: BTreeMap<NodeId, Manager>,
    storage: Vec<Storage>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    loss: u64,
    /// Late copies supersede a node, which then registers again.
    copies: bool,
    waiting: Vec<(Pending, Waiting)>,
    history: BTreeMap<u64, Arc<RoutingInfo>>,
    observed: u64,
    stats: Stats,
}

fn addr(id: NodeId) -> String {
    format!("host-{}:1", id.get())
}

impl World {
    fn new(seed: u64, managers: u32) -> Result<Self> {
        let mut world = Self {
            time: Arc::default(),
            random: seed,
            serial: 0,
            events: BTreeMap::new(),
            managers: BTreeMap::new(),
            storage: Vec::new(),
            blocked: BTreeSet::new(),
            loss: 0,
            copies: true,
            waiting: Vec::new(),
            history: BTreeMap::new(),
            observed: 0,
            stats: Stats::default(),
        };
        let members: BTreeMap<_, _> = (1..=managers)
            .map(|id| {
                let member = Member {
                    addr: addr(NodeId(id)),
                    voter: true,
                };
                (NodeId(id), member)
            })
            .collect();
        for &id in members.keys() {
            world.add_manager(id, members.clone())?;
        }
        for id in 101..=103 {
            let clock = world.clock();
            world.storage.push(Storage {
                id: NodeId(id),
                clock,
                process: 0,
                incarnation: None,
                lease_until: 0,
                next_send: 0,
                routing: Arc::default(),
                adopted: None,
                lost: false,
            });
        }
        Ok(world)
    }

    fn draw(&mut self, limit: u64) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit
    }

    fn now(&self) -> u64 {
        self.time.load(Ordering::Relaxed)
    }

    fn clock(&mut self) -> Skewed {
        Skewed {
            world: Arc::clone(&self.time),
            offset: self.draw(1 << 40),
            rate: 900 + self.draw(201),
        }
    }

    fn add_manager(&mut self, id: NodeId, members: BTreeMap<NodeId, Member>) -> Result<()> {
        let stored = Stored::new(initial_snapshot(members)?);
        let clock = self.clock();
        self.managers.insert(
            id,
            Manager {
                clock,
                stored: Arc::new(Mutex::new(stored)),
                fault: Arc::default(),
                replica: None,
                generation: 0,
            },
        );
        self.start(id)
    }

    fn start(&mut self, id: NodeId) -> Result<()> {
        let seed = self.draw(u64::MAX);
        let manager = self.managers.get_mut(&id).unwrap();
        manager.generation += 1;
        manager.fault.store(0, Ordering::Relaxed);
        let stored = manager.stored.lock().unwrap().clone();
        let disk = MemoryDisk {
            stored: Arc::clone(&manager.stored),
            fault: Arc::clone(&manager.fault),
        };
        let identity = Identity {
            cluster: CLUSTER,
            node: id,
        };
        let config = ReplicaConfig {
            timing: TIMING,
            node_timeout_micros: NODE_TIMEOUT,
            compact_entries: 40,
            seed,
        };
        let replica = Replica::new(identity, stored, disk, config, manager.clock.clone())?;
        manager.replica = Some(Arc::new(replica));
        Ok(())
    }

    fn crash(&mut self, id: NodeId) {
        let manager = self.managers.get_mut(&id).unwrap();
        if manager.replica.take().is_some() {
            self.stats.crashes += 1;
        }
    }

    fn replica(&self, id: NodeId) -> Option<Arc<Replica>> {
        self.managers.get(&id)?.replica.clone()
    }

    fn at(&mut self, delay: u64, event: Event) {
        self.serial += 1;
        self.events.insert((self.now() + delay, self.serial), event);
    }

    /// Send over a lossy link, or not at all.
    fn transmit(&mut self, from: NodeId, to: NodeId, event: Event) {
        let delay = MS + self.draw(20 * MS) + if self.draw(20) == 0 { 200 * MS } else { 0 };
        if self.draw(1000) >= self.loss && !self.blocked.contains(&(from, to)) {
            self.at(delay, event);
        }
    }

    fn deliver(&mut self, id: NodeId, result: Result<Vec<Outgoing>>) {
        let Ok(outgoing) = result else {
            // The injected crash is the only failure that may happen.
            let error = self.replica(id).and_then(|replica| replica.failure());
            assert!(error.is_some_and(|error| error.message() == "injected crash"));
            return self.crash(id);
        };
        let Some(replica) = self.replica(id) else {
            return;
        };
        let generation = self.managers[&id].generation;
        for message in outgoing {
            let envelope = replica.envelope(&message);
            if matches!(
                envelope.request,
                threefs_mgmtd::consensus::Request::Install(_)
            ) {
                self.stats.installs += 1;
            }
            let decoded = Envelope::decode(envelope.encode()).unwrap();
            assert_eq!(decoded, envelope);
            self.at(
                RPC_TIMEOUT,
                Event::Reply {
                    to: id,
                    generation,
                    sent: message.sent,
                    reply: None,
                },
            );
            let event = Event::Request {
                generation,
                envelope,
                sent: message.sent,
            };
            self.transmit(id, message.sent.to(), event);
        }
    }

    fn process(&mut self, event: Event) {
        match event {
            Event::Request {
                generation,
                envelope,
                sent,
            } => {
                let (from, to) = (envelope.from, envelope.to);
                let Some(replica) = self.replica(to) else {
                    return;
                };
                match replica.receive(envelope) {
                    Ok((reply, outgoing)) => {
                        self.deliver(to, Ok(outgoing));
                        let reply = Event::Reply {
                            to: from,
                            generation,
                            sent,
                            reply: Some(reply),
                        };
                        self.transmit(to, from, reply);
                    }
                    Err(error) => self.deliver(to, Err(error)),
                }
            }
            Event::Reply {
                to,
                generation,
                sent,
                reply,
            } => {
                // The timeout can follow the reply. The later one is then
                // stale, which the core has to tolerate.
                if self.managers[&to].generation == generation
                    && let Some(replica) = self.replica(to)
                {
                    let result = replica.answer(sent, reply);
                    self.deliver(to, result);
                }
            }
            Event::Join {
                node,
                process,
                manager,
                adopted,
            } => {
                let id = self.storage[node].id;
                let command = Command::Join {
                    node: id,
                    addr: addr(id),
                    peer_addr: None,
                    targets: vec![JoinTarget {
                        id: TargetId(id.get().into()),
                        disk: format!("disk {id}"),
                        adopted: adopted.map(|version| (ChainId(1), version)),
                        complete: true,
                    }],
                    rolled_back: Vec::new(),
                };
                if let Some(replica) = self.replica(manager)
                    && let Ok(pending) = replica.submit(None, command)
                {
                    let waiting = Waiting::Join {
                        node,
                        process,
                        manager,
                    };
                    self.waiting.push((pending, waiting));
                    let result = replica.flush();
                    self.deliver(manager, result);
                }
            }
            Event::Joined {
                node,
                process,
                incarnation,
                routing,
            } => {
                let storage = &mut self.storage[node];
                if storage.process == process {
                    storage.incarnation = storage.incarnation.max(Some(incarnation));
                    if routing.version > storage.routing.version {
                        storage.routing = routing;
                    }
                }
            }
            Event::Beat {
                node,
                process,
                manager,
                incarnation,
                sent,
                reports,
            } => {
                let Some(replica) = self.replica(manager) else {
                    return;
                };
                let id = self.storage[node].id;
                let beat = Beat {
                    node: id,
                    incarnation,
                    reports,
                };
                match replica.heartbeat(beat) {
                    Ok(Heard::Lease(lease)) => {
                        self.lease(node, process, manager, sent, lease);
                    }
                    Ok(Heard::Pending(pending)) => {
                        let waiting = Waiting::Beat {
                            node,
                            process,
                            manager,
                            incarnation,
                            sent,
                        };
                        self.waiting.push((pending, waiting));
                        let result = replica.flush();
                        self.deliver(manager, result);
                    }
                    Err(error) if error.code() == StatusCode::VersionMismatch => {
                        let event = Event::Superseded {
                            node,
                            process,
                            incarnation,
                        };
                        self.transmit(manager, id, event);
                    }
                    Err(_) => {}
                }
            }
            Event::Superseded {
                node,
                process,
                incarnation,
            } => {
                // Possibly by its own delayed registration, so join again.
                let storage = &mut self.storage[node];
                if storage.process == process && storage.incarnation == Some(incarnation) {
                    storage.incarnation = None;
                    storage.lease_until = 0;
                }
            }
            Event::Lease {
                node,
                process,
                sent,
                lease,
                routing,
            } => {
                let storage = &mut self.storage[node];
                if storage.process == process {
                    storage.lease_until = storage.lease_until.max(sent + lease.lease_micros);
                    if routing.version > storage.routing.version {
                        storage.routing = routing;
                    }
                }
            }
        }
    }

    fn lease(&mut self, node: usize, process: u64, manager: NodeId, sent: u64, lease: NodeLease) {
        let routing = self.replica(manager).unwrap().snapshot();
        let id = self.storage[node].id;
        let event = Event::Lease {
            node,
            process,
            sent,
            lease,
            routing,
        };
        self.transmit(manager, id, event);
    }

    fn resolve(&mut self) {
        for (mut pending, waiting) in std::mem::take(&mut self.waiting) {
            use tokio::sync::oneshot::error::TryRecvError;
            let result: Result<Applied> = match pending.try_recv() {
                Ok(result) => result,
                Err(TryRecvError::Closed) => {
                    self.stats.unknown += 1;
                    continue;
                }
                Err(TryRecvError::Empty) => {
                    self.waiting.push((pending, waiting));
                    continue;
                }
            };
            let applied = match result {
                Ok(applied) => applied,
                Err(error) => {
                    self.stats.unknown += u64::from(error.code() == StatusCode::TimedOut);
                    continue;
                }
            };
            self.observed = self.observed.max(applied.version.get());
            self.stats.acknowledged += 1;
            match waiting {
                Waiting::Client => {}
                Waiting::Join {
                    node,
                    process,
                    manager,
                } => {
                    let id = self.storage[node].id;
                    if let Some(replica) = self.replica(manager) {
                        let event = Event::Joined {
                            node,
                            process,
                            incarnation: applied.incarnation,
                            routing: replica.snapshot(),
                        };
                        self.transmit(manager, id, event);
                    }
                }
                Waiting::Beat {
                    node,
                    process,
                    manager,
                    incarnation,
                    sent,
                } => {
                    let id = self.storage[node].id;
                    if let Some(replica) = self.replica(manager)
                        && let Ok(lease) = replica.grant(id, incarnation)
                    {
                        self.lease(node, process, manager, sent, lease);
                    }
                }
            }
        }
    }

    fn check(&mut self) {
        let mut active = 0;
        for manager in self.managers.values() {
            let Some(replica) = &manager.replica else {
                continue;
            };
            if let Ok(routing) = replica.confirmed_snapshot() {
                active += 1;
                assert!(
                    routing.version.get() >= self.observed,
                    "stale read of {} after {}",
                    routing.version,
                    self.observed
                );
                self.observed = routing.version.get();
                self.stats.terms.insert(replica.status().term);
            }
            let routing = replica.snapshot();
            // A follower can show a version that the leader left behind at
            // once, after the node already returned. Nobody was sent that one.
            let latest = self
                .history
                .last_key_value()
                .map_or(0, |(&version, _)| version);
            let outdated = routing.version.get() < latest;
            let before = self.history.get(&(routing.version.get().wrapping_sub(1)));
            let before = before.cloned();
            let known = self
                .history
                .entry(routing.version.get())
                .or_insert_with(|| {
                    for storage in &self.storage {
                        let offline = routing
                            .nodes
                            .get(&storage.id)
                            .is_some_and(|node| !node.online);
                        self.stats.expired += u64::from(offline);
                        assert!(
                            !offline
                                || outdated
                                || storage.clock.now_micros() >= storage.lease_until,
                            "{} went offline during its lease",
                            storage.id
                        );
                        let id = TargetId(storage.id.get().into());
                        let state = |routing: &RoutingInfo| {
                            routing.targets.get(&id).map(|target| target.local)
                        };
                        let left = state(&routing) == Some(LocalTargetState::Offline)
                            && before.as_ref().and_then(|b| state(b))
                                != Some(LocalTargetState::Offline)
                            && before.is_some();
                        assert!(
                            !left || outdated || storage.clock.now_micros() >= storage.lease_until,
                            "{id} went offline during the lease of its node"
                        );
                    }
                    Arc::clone(&routing)
                });
            assert!(
                Arc::ptr_eq(known, &routing) || *known == routing,
                "managers disagree on {}",
                routing.version
            );
        }
        assert!(active <= 1, "{active} managers lead at the same time");
    }

    /// Run until the given time, with a tick of every process each 20 ms.
    fn run(&mut self, until: u64) {
        while self.now() < until {
            let tick = (self.now() / (20 * MS) + 1) * 20 * MS;
            if let Some((&(at, serial), _)) = self.events.first_key_value()
                && at < tick
            {
                self.time.store(at.max(self.now()), Ordering::Relaxed);
                let event = self.events.remove(&(at, serial)).unwrap();
                self.process(event);
            } else {
                self.time.store(tick, Ordering::Relaxed);
                for id in Vec::from_iter(self.managers.keys().copied()) {
                    if let Some(replica) = self.replica(id) {
                        let result = replica.tick();
                        self.deliver(id, result);
                    }
                }
                for node in 0..self.storage.len() {
                    self.drive_storage(node);
                }
            }
            self.resolve();
            self.check();
        }
    }

    fn drive_storage(&mut self, node: usize) {
        let now = self.storage[node].clock.now_micros();
        if now < self.storage[node].next_send {
            return;
        }
        let count = self.managers.len() as u64;
        let picked = self.draw(count) as usize;
        let leader = self
            .managers
            .iter()
            .find(|(_, manager)| {
                let replica = manager.replica.as_ref();
                replica.is_some_and(|replica| replica.status().active)
            })
            .map(|(&id, _)| id);
        let manager = leader.unwrap_or(*self.managers.keys().nth(picked).unwrap());
        let storage = &mut self.storage[node];
        storage.next_send = now + 500 * MS;
        // The table may come from another registration, as in the agent.
        let known = storage.routing.nodes.get(&storage.id);
        let known = known.map(|node| node.incarnation);
        if storage.incarnation.is_some() && storage.incarnation != known {
            storage.incarnation = None;
            storage.lease_until = 0;
        }
        // Durable before it is reported.
        if storage.incarnation.is_some()
            && let Some(report) = reports(&storage.routing, storage.id).first()
        {
            storage.adopted = storage.adopted.max(Some(report.version));
        }
        let (id, process) = (storage.id, storage.process);
        let adopted = storage.adopted;
        if storage.incarnation.is_none() && self.copies && self.draw(4) == 0 {
            // A network may also deliver a copy long after the original.
            let delay = self.draw(3000 * MS);
            let copy = Event::Join {
                node,
                // The caller no longer waits for the reply to this one.
                process: u64::MAX,
                manager,
                adopted,
            };
            self.at(delay, copy);
        }
        let storage = &self.storage[node];
        let event = match storage.incarnation {
            None => Event::Join {
                node,
                process,
                manager,
                adopted: storage.adopted,
            },
            Some(incarnation) => Event::Beat {
                node,
                process,
                manager,
                incarnation,
                sent: now,
                reports: reports(&storage.routing, id),
            },
        };
        self.transmit(id, manager, event);
    }

    fn submit(&mut self, manager: NodeId, command: Command) {
        if let Some(replica) = self.replica(manager)
            && let Ok(pending) = replica.submit(None, command)
        {
            self.waiting.push((pending, Waiting::Client));
            let result = replica.flush();
            self.deliver(manager, result);
        }
    }

    fn active(&self) -> Option<NodeId> {
        self.managers
            .iter()
            .find(|(_, manager)| {
                let replica = manager.replica.as_ref();
                replica.is_some_and(|replica| replica.status().active)
            })
            .map(|(&id, _)| id)
    }

    fn change(&mut self, change: Change) -> Result<()> {
        let id = self.active().expect("a leader");
        let (pending, outgoing) = self.replica(id).unwrap().change_manager(change)?;
        self.waiting.push((pending, Waiting::Client));
        self.deliver(id, Ok(outgoing));
        Ok(())
    }

    /// Start each manager that was added but does not run yet.
    fn start_members(&mut self, leader: NodeId) -> Result<()> {
        let membership = self.replica(leader).unwrap().status().membership;
        for &id in membership.members.keys() {
            if !self.managers.contains_key(&id) {
                self.add_manager(id, BTreeMap::new())?;
            }
        }
        Ok(())
    }

    /// Try one membership change. Removed managers keep running and must not
    /// disturb the others.
    fn reconfigure(&mut self) -> Result<()> {
        let Some(leader) = self.active() else {
            return Ok(());
        };
        let membership = self.replica(leader).unwrap().status().membership;
        self.start_members(leader)?;
        let learner = membership.members.iter().find(|(_, member)| !member.voter);
        let change = if let Some((&id, member)) = learner {
            let voter = Member {
                voter: true,
                ..member.clone()
            };
            Change::Put(id, voter)
        } else if membership.members.len() < 4 {
            let id = NodeId(1 + self.managers.len() as u32);
            let member = Member {
                addr: addr(id),
                voter: false,
            };
            Change::Put(id, member)
        } else {
            let position = self.draw(membership.members.len() as u64) as usize;
            Change::Remove(*membership.members.keys().nth(position).unwrap())
        };
        // Refused while another change is open or a learner is behind.
        self.stats.changes += u64::from(self.change(change).is_ok());
        Ok(())
    }

    fn settle(&mut self) {
        self.blocked.clear();
        self.loss = 0;
        self.copies = false;
        for id in Vec::from_iter(self.managers.keys().copied()) {
            self.managers[&id].fault.store(0, Ordering::Relaxed);
            if self.replica(id).is_none() {
                self.start(id).unwrap();
            }
        }
        self.run(self.now() + 12_000 * MS);
        let leader = self.active().expect("no leader after faults ended");
        self.start_members(leader).unwrap();
        self.run(self.now() + 4000 * MS);
        let leader = self.replica(self.active().unwrap()).unwrap();
        let versions: BTreeSet<_> = leader
            .status()
            .membership
            .members
            .keys()
            .map(|id| &self.managers[id])
            .map(|manager| manager.replica.as_ref().unwrap().snapshot().version)
            .collect();
        assert_eq!(versions.len(), 1, "managers did not converge");
    }

    fn active_replica(&self) -> Arc<Replica> {
        self.replica(self.active().unwrap()).unwrap()
    }

    fn routing(&self) -> Arc<RoutingInfo> {
        self.active_replica().snapshot()
    }
}

/// A returning target is ready at once. A synchronizing one finishes at once.
fn reports(routing: &RoutingInfo, node: NodeId) -> Vec<Observation> {
    use threefs_core::PublicTargetState::Syncing;
    routing
        .targets
        .iter()
        .filter(|(_, target)| target.node == node && target.fault.is_none())
        .filter_map(|(&id, target)| {
            let chain = target.chain?;
            Some(Observation {
                target: id,
                chain,
                version: routing.chains[&chain].version,
                state: match target.local {
                    LocalTargetState::Offline => LocalTargetState::Online,
                    LocalTargetState::Online if target.public == Syncing => {
                        LocalTargetState::UpToDate
                    }
                    state => state,
                },
            })
        })
        .collect()
}

fn chaos(seed: u64, managers: u32) -> Result<Stats> {
    let mut world = World::new(seed, managers)?;
    world.run(4000 * MS);
    let targets: Vec<_> = (101..=103).map(TargetId).collect();
    world.submit(
        world.active().expect("first leader"),
        Command::SetChain {
            id: ChainId(1),
            targets,
        },
    );
    world.run(5000 * MS);
    assert_eq!(world.routing().chains.len(), 1);

    for _ in 0..160 {
        let ids: Vec<_> = world
            .managers
            .keys()
            .copied()
            .chain((101..=103).map(NodeId))
            .collect();
        let node = ids[world.draw(ids.len() as u64) as usize];
        let peer = ids[world.draw(ids.len() as u64) as usize];
        let count = world.managers.len() as u64;
        let manager = NodeId(1 + world.draw(count) as u32);
        // Aim half the faults at whoever leads.
        let victim = match world.active() {
            Some(leader) if world.draw(2) == 0 => leader,
            _ => manager,
        };
        match world.draw(16) {
            0 => world.crash(victim),
            1 | 2 => {
                let fault = 1 + world.draw(2);
                world.managers[&victim]
                    .fault
                    .store(fault, Ordering::Relaxed);
            }
            3..=5 => {
                if world.replica(manager).is_none() {
                    world.start(manager)?;
                }
            }
            6 => {
                world.blocked.insert((node, peer));
                // Cut one storage node off, in one or both directions.
                let storage = NodeId(101 + world.draw(3) as u32);
                let direction = world.draw(3);
                for manager in (1..=count as u32).map(NodeId) {
                    if direction != 0 {
                        world.blocked.insert((storage, manager));
                    }
                    if direction != 1 {
                        world.blocked.insert((manager, storage));
                    }
                }
            }
            7 => {
                for &other in &ids {
                    world.blocked.insert((victim, other));
                    if world.draw(2) == 0 {
                        world.blocked.insert((other, victim));
                    }
                }
            }
            8 | 9 => world.blocked.clear(),
            10 => world.loss = world.draw(300),
            11 => {
                let node = world.draw(3) as usize;
                let rollback = world.draw(8) == 0;
                let known = world.active().is_some_and(|id| {
                    let cluster = world.replica(id).unwrap().confirmed_cluster().unwrap();
                    let id = TargetId(world.storage[node].id.get().into());
                    cluster.adopted.contains_key(&id)
                });
                let storage = &mut world.storage[node];
                storage.lost |= rollback && known;
                storage.process += 1;
                storage.incarnation = None;
                storage.lease_until = 0;
                storage.routing = Arc::default();
                if rollback && storage.adopted.is_some() {
                    world.stats.rollbacks += 1;
                    storage.adopted = None;
                }
            }
            12 => world.reconfigure()?,
            _ => {
                for _ in 0..3 {
                    world.submit(victim, Command::Rotate(ChainId(1)));
                }
            }
        }
        let pause = world.draw(1200 * MS);
        world.run(world.now() + pause);
    }
    world.settle();
    let routing = world.routing();
    assert!(routing.nodes.values().all(|node| node.online));
    let cluster: Arc<ClusterState> = world.active_replica().confirmed_cluster()?;
    for storage in &world.storage {
        let id = TargetId(storage.id.get().into());
        let target = &routing.targets[&id];
        let confirmed = cluster.adopted.get(&id).map(|&(_, version)| version);
        let expected = (storage.adopted < confirmed).then_some(Fault::RolledBack);
        assert_eq!(target.fault, expected);
        assert!(!storage.lost || expected.is_some(), "{id} came back");
        assert_eq!(
            target.fault.is_some(),
            target.local == LocalTargetState::Offline
        );
        if expected.is_none() {
            assert_eq!(confirmed, Some(routing.chains[&ChainId(1)].version));
        }
    }
    world.stats.digest = routing.version.get();
    let mut hash = std::hash::DefaultHasher::new();
    std::hash::Hash::hash(&serde_json::to_string(&*routing).unwrap(), &mut hash);
    world.stats.digest ^= std::hash::Hasher::finish(&hash);
    Ok(world.stats)
}

#[test]
fn seeded_faults_never_break_client_guarantees() -> Result<()> {
    // Set THREEFS_SEEDS to search further than the default run.
    let seeds: u64 = std::env::var("THREEFS_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(12);
    let threads = 4;
    let stats = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|worker| {
                scope.spawn(move || {
                    (worker..seeds)
                        .step_by(threads as usize)
                        .map(|seed| {
                            let managers = if seed % 3 == 0 { 5 } else { 3 };
                            std::panic::catch_unwind(|| chaos(seed, managers).unwrap())
                                .unwrap_or_else(|_| panic!("failed with seed {seed}"))
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    // The faults have to cause what the checks are about.
    let sum = |field: fn(&Stats) -> u64| stats.iter().map(field).sum::<u64>();
    assert!(sum(|s| s.terms.len() as u64) > 3 * seeds, "{stats:?}");
    println!(
        "{seeds} runs: {} acknowledged, {} expired, {} crashes, {} rollbacks",
        sum(|s| s.acknowledged),
        sum(|s| s.expired),
        sum(|s| s.crashes),
        sum(|s| s.rollbacks)
    );
    assert!(sum(|s| s.unknown) > 0 && sum(|s| s.expired) > 0);
    assert!(sum(|s| s.rollbacks) > seeds / 4);
    assert!(sum(|s| s.installs) > 0 && sum(|s| s.changes) > 0);
    assert!(sum(|s| s.crashes) > seeds && sum(|s| s.acknowledged) > 20 * seeds);
    Ok(())
}

#[test]
fn a_seed_replays_exactly() -> Result<()> {
    assert_eq!(chaos(99, 3)?, chaos(99, 3)?);
    Ok(())
}

#[test]
fn replace_every_manager_without_losing_state() -> Result<()> {
    let mut world = World::new(5, 3)?;
    world.run(4000 * MS);
    let before = world.routing();
    assert_eq!(before.nodes.len(), 3);
    for (old, new) in [(1, 11), (2, 12), (3, 13)].map(|(a, b)| (NodeId(a), NodeId(b))) {
        let member = |voter| Member {
            addr: addr(new),
            voter,
        };
        assert!(world.change(Change::Put(new, member(true))).is_err());
        world.change(Change::Put(new, member(false)))?;
        // It does not run yet, so it cannot have caught up.
        world.run(world.now() + 2000 * MS);
        assert!(world.change(Change::Put(new, member(true))).is_err());
        world.add_manager(new, BTreeMap::new())?;
        world.run(world.now() + 2000 * MS);
        world.change(Change::Put(new, member(true)))?;
        assert!(world.change(Change::Remove(old)).is_err(), "still pending");
        world.run(world.now() + 1000 * MS);
        world.change(Change::Remove(old))?;
        world.run(world.now() + 1000 * MS);
        world.crash(old);
        world.managers.remove(&old);
        world.run(world.now() + 5000 * MS);
        assert!(world.change(Change::Put(old, member(false))).is_err());
        // The next command proves that the new group can commit.
        let version = world.routing().version;
        let node = NodeId(200 + old.get());
        world.submit(world.active().unwrap(), Command::Register(node));
        world.run(world.now() + 500 * MS);
        assert!(world.routing().version > version);
        assert!(world.routing().nodes.contains_key(&node));
    }
    let status = world.replica(world.active().unwrap()).unwrap().status();
    let members: Vec<_> = status.membership.members.keys().copied().collect();
    assert_eq!(members, [11, 12, 13].map(NodeId));
    Ok(())
}

#[test]
fn a_new_leader_takes_over_within_seconds() -> Result<()> {
    let mut slowest = 0;
    for seed in 0..40 {
        let mut world = World::new(1000 + seed, 3)?;
        world.run(4000 * MS);
        let leader = world.active().unwrap();
        world.crash(leader);
        let start = world.now();
        while world.active().is_none() {
            world.run(world.now() + 20 * MS);
            assert!(world.now() < start + 6000 * MS, "seed {seed}");
        }
        slowest = slowest.max(world.now() - start);
    }
    println!("slowest takeover: {} ms", slowest / MS);
    Ok(())
}
