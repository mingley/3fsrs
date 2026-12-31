//! Raft without I/O, tasks or a clock of its own. The caller passes its local
//! monotonic time, writes [`Core::take_writes`] to disk before anything else
//! leaves the process, then delivers the returned messages.
//!
//! The leader holds a lease. A member that heard from a leader refuses all
//! votes for `election` afterwards, also after a restart. A leader that a
//! majority answered may therefore act alone for a shorter time, counted from
//! when it sent the request. This needs clocks whose rates differ by less
//! than a quarter. Their readings are never compared.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};

use super::message::{Entry, Member, Membership, Payload, Reply, Request, Snapshot};

/// Most bytes of entries that stay behind a snapshot for slow followers.
const KEEP_BYTES: usize = 4 * 1024 * 1024;
const BATCH_BYTES: usize = 1024 * 1024;
const BATCH_ENTRIES: usize = 1024;
pub const MAX_MEMBERS: usize = 15;
const MAX_RETIRED: usize = 4096;

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub heartbeat_micros: u64,
    /// Shortest silence before a member tries to replace the leader. Actual
    /// timeouts are random, up to twice as long.
    pub election_micros: u64,
}

impl Timing {
    /// Leave a quarter for differences in clock rate.
    fn lease(self) -> u64 {
        self.election_micros / 4 * 3
    }

    pub fn validate(self) -> Result<()> {
        if self.heartbeat_micros == 0 || self.election_micros / 4 < self.heartbeat_micros {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "election timeout must be at least four heartbeats",
            ));
        }
        Ok(())
    }
}

/// Durable state in memory. `entries[0]` follows `base`.
#[derive(Debug, Clone)]
pub struct Stored {
    pub term: u64,
    pub vote: Option<NodeId>,
    pub snapshot: Arc<Snapshot>,
    pub base_index: u64,
    pub base_term: u64,
    pub entries: VecDeque<Entry>,
}

impl Stored {
    pub fn new(snapshot: Snapshot) -> Self {
        Self {
            term: snapshot.term,
            vote: None,
            base_index: snapshot.index,
            base_term: snapshot.term,
            snapshot: Arc::new(snapshot),
            entries: VecDeque::new(),
        }
    }

    pub fn last_index(&self) -> u64 {
        self.base_index + self.entries.len() as u64
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.base_index {
            return Some(self.base_term);
        }
        self.entry(index).map(|entry| entry.term)
    }

    pub fn entry(&self, index: u64) -> Option<&Entry> {
        let offset = index.checked_sub(self.base_index + 1)?;
        self.entries.get(usize::try_from(offset).ok()?)
    }

    /// Entries from `first` on, replacing any that were there before.
    pub fn splice(&mut self, first: u64, entries: impl IntoIterator<Item = Entry>) -> Result<()> {
        let keep = first
            .checked_sub(self.base_index + 1)
            .and_then(|keep| usize::try_from(keep).ok())
            .filter(|&keep| keep <= self.entries.len())
            .ok_or_else(|| lost("log has a gap"))?;
        self.entries.truncate(keep);
        self.entries.extend(entries);
        Ok(())
    }

    /// Apply one durable write, as reading it back from disk would.
    pub fn record(&mut self, writes: &Writes) -> Result<()> {
        if let Some(image) = &writes.image {
            self.clone_from(image);
        }
        self.term = writes.term;
        self.vote = writes.vote;
        if !writes.entries.is_empty() {
            self.splice(writes.first, writes.entries.iter().cloned())?;
        }
        Ok(())
    }

    /// Adopt a snapshot, with the entries after it only if they extend it.
    pub fn install(&mut self, snapshot: Arc<Snapshot>) {
        if self.term_at(snapshot.index) != Some(snapshot.term) {
            self.entries.clear();
            self.base_index = snapshot.index;
            self.base_term = snapshot.term;
        }
        self.snapshot = snapshot;
    }
}

/// What must be durable before the next message leaves.
#[derive(Debug, Clone)]
pub struct Writes {
    pub term: u64,
    pub vote: Option<NodeId>,
    /// Entries from `first` replace everything the log had from there on.
    pub first: u64,
    pub entries: Vec<Entry>,
    /// Replace the snapshot, then rewrite the log to match this image.
    pub image: Option<Stored>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Vote {
        pre: bool,
    },
    Heartbeat,
    /// Entries or a snapshot through this index.
    Append(u64),
}

/// Pairs a reply with its request. Hand it back unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sent {
    to: NodeId,
    term: u64,
    at: u64,
    kind: Kind,
}

impl Sent {
    pub fn to(&self) -> NodeId {
        self.to
    }

    /// Bulk transfers can take long and must not hold up heartbeats.
    pub fn is_bulk(&self) -> bool {
        matches!(self.kind, Kind::Append(_))
    }
}

#[derive(Debug, Clone)]
pub struct Outgoing {
    pub sent: Sent,
    /// The term of the message. A pre-vote names the term it would start.
    pub term: u64,
    pub request: Request,
}

#[derive(Debug, Clone)]
struct Peer {
    next: u64,
    matched: u64,
    /// Send time of the latest request that it answered in this term.
    answered: u64,
    heartbeat_at: u64,
    busy: bool,
    retry_at: u64,
}

#[derive(Debug)]
enum Role {
    Follower,
    Candidate {
        pre: bool,
        votes: BTreeSet<NodeId>,
    },
    Leader {
        peers: BTreeMap<NodeId, Peer>,
        /// The entry that starts this term.
        start: u64,
        since: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Put(NodeId, Member),
    Remove(NodeId),
}

pub struct Core {
    id: NodeId,
    timing: Timing,
    random: u64,
    stored: Stored,
    /// Configurations by the index of their entry, oldest one at or before
    /// the snapshot. The last one is in effect, committed or not.
    configs: Vec<(u64, Arc<Membership>)>,
    commit: u64,
    /// Entries through here are on disk.
    durable: u64,
    role: Role,
    leader: Option<NodeId>,
    heard: Option<u64>,
    election_at: u64,
    dirty_vote: bool,
    dirty_from: Option<u64>,
    dirty_image: bool,
    outgoing: Vec<Outgoing>,
}

fn lost(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Internal, message)
}

fn refused(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, message)
}

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

/// The largest value that a majority reached.
fn majority(mut values: Vec<u64>) -> u64 {
    values.sort_unstable();
    match values.len() {
        0 => 0,
        n => values[(n - 1) / 2],
    }
}

impl Core {
    pub fn new(id: NodeId, timing: Timing, seed: u64, stored: Stored, now: u64) -> Result<Self> {
        timing.validate()?;
        let mut configs = vec![(
            stored.snapshot.index,
            Arc::new(stored.snapshot.membership.clone()),
        )];
        for index in stored.snapshot.index + 1..=stored.last_index() {
            if let Some(Entry {
                payload: Payload::Config(membership),
                ..
            }) = stored.entry(index)
            {
                configs.push((index, Arc::new(membership.clone())));
            }
        }
        let mut core = Self {
            id,
            timing,
            random: seed,
            // This process may have answered a leader just before it stopped.
            heard: (stored.term != 0).then_some(now),
            commit: stored.snapshot.index,
            durable: stored.last_index(),
            stored,
            configs,
            role: Role::Follower,
            leader: None,
            election_at: now,
            dirty_vote: false,
            dirty_from: None,
            dirty_image: false,
            outgoing: Vec::new(),
        };
        // A single voter has nobody to wait for.
        if core.membership().voters().ne([id]) {
            core.election_at = now + core.election_delay();
        }
        Ok(core)
    }

    // SplitMix64, so that a simulation replays the same timeouts.
    fn below(&mut self, limit: u64) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit.max(1)
    }

    fn election_delay(&mut self) -> u64 {
        self.timing.election_micros + self.below(self.timing.election_micros)
    }

    pub fn term(&self) -> u64 {
        self.stored.term
    }

    pub fn commit(&self) -> u64 {
        self.commit
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn is_leader(&self) -> bool {
        matches!(self.role, Role::Leader { .. })
    }

    pub fn stored(&self) -> &Stored {
        &self.stored
    }

    pub fn membership(&self) -> &Arc<Membership> {
        &self.configs.last().expect("snapshot has a membership").1
    }

    fn voters_reached(&self, own: u64, peer: impl Fn(&Peer) -> u64) -> u64 {
        let Role::Leader { peers, .. } = &self.role else {
            return 0;
        };
        majority(
            self.membership()
                .voters()
                .map(|id| match peers.get(&id) {
                    Some(state) => peer(state),
                    None if id == self.id => own,
                    None => 0,
                })
                .collect(),
        )
    }

    /// Until when this leader can rule out any other. None before it has
    /// committed an entry of its own term, or without a current majority.
    pub fn lease_until(&self, now: u64) -> Option<u64> {
        let Role::Leader { start, .. } = self.role else {
            return None;
        };
        if self.commit < start {
            return None;
        }
        let until = self.voters_reached(now, |peer| peer.answered) + self.timing.lease();
        (now < until).then_some(until)
    }

    /// Whether another election now could overlap with a current lease.
    fn hears_leader(&self, now: u64) -> bool {
        let last = match self.role {
            Role::Leader { since, .. } => self.voters_reached(now, |peer| peer.answered).max(since),
            _ => match self.heard {
                Some(at) => at,
                None => return false,
            },
        };
        now < last.saturating_add(self.timing.election_micros)
    }

    fn follow(&mut self, term: u64, now: u64) {
        if term > self.stored.term {
            self.stored.term = term;
            self.stored.vote = None;
            self.dirty_vote = true;
            self.leader = None;
        }
        if !matches!(self.role, Role::Follower) {
            if self.is_leader() {
                self.leader = None;
            }
            self.role = Role::Follower;
            self.election_at = now + self.election_delay();
        }
    }

    fn send(&mut self, to: NodeId, term: u64, kind: Kind, now: u64, request: Request) {
        self.outgoing.push(Outgoing {
            sent: Sent {
                to,
                term,
                at: now,
                kind,
            },
            term,
            request,
        });
    }

    pub fn tick(&mut self, now: u64) {
        if let Role::Leader { since, .. } = self.role {
            // Without a majority, stop suppressing elections by the others.
            // They might hear this member although it does not hear them.
            let last = self.voters_reached(now, |peer| peer.answered).max(since);
            if now >= last.saturating_add(2 * self.timing.election_micros) {
                self.follow(self.stored.term, now);
                return;
            }
            self.replicate(now);
        } else if now >= self.election_at {
            if self.membership().is_voter(self.id) && !self.hears_leader(now) {
                self.campaign(true, now);
            } else {
                self.election_at = now + self.election_delay();
            }
        }
    }

    fn campaign(&mut self, pre: bool, now: u64) {
        let term = self.stored.term + 1;
        if !pre {
            self.stored.term = term;
            self.stored.vote = Some(self.id);
            self.dirty_vote = true;
        }
        self.leader = None;
        self.role = Role::Candidate {
            pre,
            votes: [self.id].into(),
        };
        let quarter = self.timing.election_micros / 4;
        self.election_at = now + quarter + self.below(2 * quarter);
        let request = Request::Vote {
            pre,
            last_index: self.stored.last_index(),
            last_term: self.last_term(),
        };
        for peer in Vec::from_iter(self.membership().voters()) {
            if peer != self.id {
                self.send(peer, term, Kind::Vote { pre }, now, request.clone());
            }
        }
        self.count_votes(now);
    }

    fn last_term(&self) -> u64 {
        self.stored
            .term_at(self.stored.last_index())
            .expect("last entry exists")
    }

    fn count_votes(&mut self, now: u64) {
        let Role::Candidate { pre, votes } = &self.role else {
            return;
        };
        let voters = Vec::from_iter(self.membership().voters());
        if voters.iter().filter(|id| votes.contains(id)).count() * 2 <= voters.len() {
            return;
        }
        if *pre {
            return self.campaign(false, now);
        }
        let start = self.stored.last_index() + 1;
        self.leader = Some(self.id);
        self.role = Role::Leader {
            peers: BTreeMap::new(),
            start,
            since: now,
        };
        self.append(vec![Payload::Noop]);
        self.track_peers(now);
        self.replicate(now);
    }

    /// Keep one entry per other member of the effective configuration.
    fn track_peers(&mut self, now: u64) {
        let membership = Arc::clone(self.membership());
        let id = self.id;
        let next = self.stored.last_index();
        if let Role::Leader { peers, .. } = &mut self.role {
            peers.retain(|peer, _| membership.members.contains_key(peer));
            for &peer in membership.members.keys().filter(|&&peer| peer != id) {
                peers.entry(peer).or_insert(Peer {
                    next,
                    matched: 0,
                    answered: 0,
                    heartbeat_at: now,
                    busy: false,
                    retry_at: now,
                });
            }
        }
    }

    fn append(&mut self, payloads: Vec<Payload>) {
        let term = self.stored.term;
        self.write_from(self.stored.last_index() + 1);
        for payload in payloads {
            let index = self.stored.last_index() + 1;
            if let Payload::Config(membership) = &payload {
                self.configs.push((index, Arc::new(membership.clone())));
            }
            self.stored.entries.push_back(Entry { term, payload });
        }
    }

    fn write_from(&mut self, index: u64) {
        self.dirty_from = Some(self.dirty_from.map_or(index, |from| from.min(index)));
        self.durable = self.durable.min(index - 1);
    }

    fn writable(&self) -> Result<()> {
        match self.role {
            Role::Leader { start, .. } if self.commit >= start => Ok(()),
            _ => Err(refused("not the management leader")),
        }
    }

    /// Append commands. The first gets the returned index. They take effect
    /// only once committed, possibly under a later leader.
    pub fn propose(&mut self, commands: Vec<Bytes>, now: u64) -> Result<u64> {
        self.writable()?;
        let first = self.stored.last_index() + 1;
        self.append(commands.into_iter().map(Payload::Data).collect());
        self.replicate(now);
        Ok(first)
    }

    /// Change one member. Two majorities of adjacent configurations always
    /// overlap, provided the previous change is committed and this leader has
    /// committed an entry of its own term.
    pub fn change(&mut self, change: Change, now: u64) -> Result<u64> {
        self.writable()?;
        let (latest, current) = self.configs.last().expect("snapshot has a membership");
        if *latest > self.commit {
            return Err(refused("another membership change is in progress"));
        }
        let mut next = (**current).clone();
        match change {
            Change::Put(id, member) => {
                if member.addr.is_empty() || member.addr.len() > crate::MAX_ADDR_BYTES {
                    return Err(invalid("invalid manager address"));
                }
                match next.members.get(&id) {
                    None if member.voter => {
                        return Err(invalid("a new manager starts as a nonvoter"));
                    }
                    None if next.retired.contains(&id) => {
                        return Err(invalid("this manager ID was removed before"));
                    }
                    None if next.members.len() >= MAX_MEMBERS => {
                        return Err(invalid("too many managers"));
                    }
                    Some(old) if old.voter && !member.voter => {
                        return Err(invalid("remove a voter instead of demoting it"));
                    }
                    Some(old) if !old.voter && member.voter => {
                        let Role::Leader { peers, .. } = &self.role else {
                            return Err(refused("not the management leader"));
                        };
                        let current = peers.get(&id).is_some_and(|peer| {
                            peer.matched >= self.commit
                                && now < peer.answered + self.timing.election_micros
                        });
                        if !current {
                            return Err(refused("the manager has not caught up yet"));
                        }
                    }
                    _ => {}
                }
                next.members.insert(id, member);
            }
            Change::Remove(id) => {
                if next.members.remove(&id).is_none() {
                    return Err(ThreeFsError::new(StatusCode::NotFound, "unknown manager"));
                }
                if next.voters().next().is_none() || next.retired.len() >= MAX_RETIRED {
                    return Err(invalid("cannot remove this manager"));
                }
                next.retired.insert(id);
            }
        }
        self.append(vec![Payload::Config(next)]);
        self.track_peers(now);
        self.replicate(now);
        Ok(self.stored.last_index())
    }

    fn replicate(&mut self, now: u64) {
        let term = self.stored.term;
        let last = self.stored.last_index();
        let Role::Leader { peers, .. } = &mut self.role else {
            return;
        };
        for (&to, peer) in peers.iter_mut() {
            if now >= peer.heartbeat_at {
                peer.heartbeat_at = now + self.timing.heartbeat_micros;
                self.outgoing.push(Outgoing {
                    sent: Sent {
                        to,
                        term,
                        at: now,
                        kind: Kind::Heartbeat,
                    },
                    term,
                    request: Request::Heartbeat {
                        commit: self.commit.min(peer.matched),
                    },
                });
            }
            if peer.busy || now < peer.retry_at || peer.next > last {
                continue;
            }
            peer.busy = true;
            let prev_index = peer.next - 1;
            let (through, request) = match self.stored.term_at(prev_index) {
                Some(prev_term) => {
                    let mut bytes = 0;
                    let first = (prev_index - self.stored.base_index) as usize;
                    let entries: Vec<_> = self
                        .stored
                        .entries
                        .range(first..)
                        .take(BATCH_ENTRIES)
                        .take_while(|entry| {
                            let room = bytes < BATCH_BYTES;
                            bytes += entry.payload.size();
                            room
                        })
                        .cloned()
                        .collect();
                    (
                        prev_index + entries.len() as u64,
                        Request::Append {
                            prev_index,
                            prev_term,
                            commit: self.commit,
                            entries,
                        },
                    )
                }
                None => (
                    self.stored.snapshot.index,
                    Request::Install((*self.stored.snapshot).clone()),
                ),
            };
            self.outgoing.push(Outgoing {
                sent: Sent {
                    to,
                    term,
                    at: now,
                    kind: Kind::Append(through),
                },
                term,
                request,
            });
        }
    }

    /// Answer another member. An error means that this member cannot
    /// continue safely, not that the request was refused.
    pub fn handle(&mut self, from: NodeId, term: u64, request: Request, now: u64) -> Result<Reply> {
        if let Request::Vote {
            pre,
            last_index,
            last_term,
        } = request
        {
            let ok = self.vote(from, term, pre, (last_term, last_index), now);
            return Ok(self.reply(ok, 0));
        }
        if term < self.stored.term {
            return Ok(self.reply(false, 0));
        }
        if term == self.stored.term && self.is_leader() {
            return Err(lost("two leaders in one term"));
        }
        self.follow(term, now);
        self.role = Role::Follower;
        self.leader = Some(from);
        self.heard = Some(now);
        self.election_at = now + self.election_delay();
        match request {
            Request::Vote { .. } => unreachable!("handled above"),
            Request::Heartbeat { commit } => {
                if commit > self.stored.last_index() {
                    return Err(lost("this manager lost entries that it had confirmed"));
                }
                self.commit = self.commit.max(commit);
                Ok(self.reply(true, commit))
            }
            Request::Append {
                prev_index,
                prev_term,
                commit,
                entries,
            } => self.accept(prev_index, prev_term, commit, entries),
            Request::Install(snapshot) => {
                let index = snapshot.index;
                if index > self.commit {
                    self.commit = index;
                    self.adopt(snapshot);
                }
                Ok(self.reply(true, index))
            }
        }
    }

    fn reply(&self, ok: bool, index: u64) -> Reply {
        Reply {
            term: self.stored.term,
            ok,
            index,
        }
    }

    fn vote(&mut self, from: NodeId, term: u64, pre: bool, last: (u64, u64), now: u64) -> bool {
        // Ignore even the higher term, so that a member with a bad link
        // cannot depose a leader that works for the majority.
        if self.hears_leader(now) || last < (self.last_term(), self.stored.last_index()) {
            // An outdated candidate can still move everyone to its term once
            // the leader is gone. Otherwise a better one could not win.
            if !pre && !self.hears_leader(now) && term > self.stored.term {
                self.follow(term, now);
            }
            return false;
        }
        if pre {
            return term > self.stored.term;
        }
        if term > self.stored.term {
            self.follow(term, now);
        }
        if term < self.stored.term || self.stored.vote.is_some_and(|vote| vote != from) {
            return false;
        }
        if self.stored.vote.is_none() {
            self.stored.vote = Some(from);
            self.dirty_vote = true;
        }
        self.election_at = now + self.election_delay();
        true
    }

    fn accept(
        &mut self,
        prev_index: u64,
        prev_term: u64,
        commit: u64,
        entries: Vec<Entry>,
    ) -> Result<Reply> {
        let last = self.stored.last_index();
        if prev_index > last {
            return Ok(self.reply(false, last));
        }
        if prev_index > self.stored.base_index
            && let Some(own) = self.stored.term_at(prev_index)
            && own != prev_term
        {
            // Skip the whole conflicting term. Committed entries match.
            let mut index = prev_index;
            while index > self.commit && self.stored.term_at(index) == Some(own) {
                index -= 1;
            }
            return Ok(self.reply(false, index));
        }
        let confirmed = prev_index + entries.len() as u64;
        let mut entries = entries.into_iter();
        let mut index = prev_index;
        while let Some(entry) = entries.next() {
            index += 1;
            if index <= self.stored.base_index {
                continue;
            }
            match self.stored.term_at(index) {
                Some(term) if term == entry.term => continue,
                Some(_) if index <= self.commit => {
                    return Err(lost("leader contradicts a committed entry"));
                }
                _ => {}
            }
            self.write_from(index);
            self.configs.retain(|(at, _)| *at < index);
            let rest = Vec::from_iter(std::iter::once(entry).chain(entries));
            for (at, entry) in (index..).zip(&rest) {
                if let Payload::Config(membership) = &entry.payload {
                    self.configs.push((at, Arc::new(membership.clone())));
                }
            }
            self.stored.splice(index, rest)?;
            break;
        }
        self.commit = self.commit.max(commit.min(confirmed));
        Ok(self.reply(true, confirmed))
    }

    fn adopt(&mut self, snapshot: Snapshot) {
        self.configs.retain(|(at, _)| *at > snapshot.index);
        self.configs
            .insert(0, (snapshot.index, Arc::new(snapshot.membership.clone())));
        self.stored.install(Arc::new(snapshot));
        if self.stored.entries.is_empty() {
            self.configs.truncate(1);
        }
        self.dirty_image = true;
    }

    /// The outcome of one request. None means that no usable reply came.
    pub fn answer(&mut self, sent: Sent, reply: Option<Reply>, now: u64) {
        if let Some(reply) = reply
            && reply.term > self.stored.term
        {
            return self.follow(reply.term, now);
        }
        if let Kind::Vote { pre } = sent.kind {
            let asked = self.stored.term + u64::from(pre);
            if let Role::Candidate {
                pre: now_pre,
                votes,
            } = &mut self.role
                && *now_pre == pre
                && sent.term == asked
                && reply.is_some_and(|reply| reply.ok)
            {
                votes.insert(sent.to);
                self.count_votes(now);
            }
            return;
        }
        if sent.term != self.stored.term {
            return;
        }
        let Role::Leader { peers, .. } = &mut self.role else {
            return;
        };
        let Some(peer) = peers.get_mut(&sent.to) else {
            return;
        };
        let current = reply.filter(|reply| reply.term == sent.term);
        if current.is_some() {
            peer.answered = peer.answered.max(sent.at);
        }
        let Kind::Append(through) = sent.kind else {
            return;
        };
        peer.busy = false;
        match current {
            Some(reply) if reply.ok && reply.index == through => {
                peer.matched = peer.matched.max(through);
                peer.next = peer.matched + 1;
            }
            Some(reply) if !reply.ok => {
                peer.next = (reply.index + 1).min(peer.next - 1).max(peer.matched + 1);
            }
            _ => peer.retry_at = now + self.timing.heartbeat_micros,
        }
        self.advance(now);
        self.replicate(now);
    }

    /// Take what must reach the disk now. Call [`Core::written`] afterwards.
    pub fn take_writes(&mut self) -> Option<Writes> {
        let image = std::mem::take(&mut self.dirty_image).then(|| self.stored.clone());
        let from = self.dirty_from.take();
        if image.is_none() && from.is_none() && !self.dirty_vote {
            return None;
        }
        self.dirty_vote = false;
        let end = self.stored.last_index() + 1;
        // A new image already contains all the entries.
        let first = match image {
            Some(_) => end,
            None => from.unwrap_or(end),
        };
        let skip = first.saturating_sub(self.stored.base_index + 1) as usize;
        Some(Writes {
            term: self.stored.term,
            vote: self.stored.vote,
            first,
            entries: self.stored.entries.iter().skip(skip).cloned().collect(),
            image,
        })
    }

    pub fn written(&mut self, now: u64) {
        self.durable = self.stored.last_index();
        self.advance(now);
    }

    pub fn take_outgoing(&mut self) -> Vec<Outgoing> {
        std::mem::take(&mut self.outgoing)
    }

    fn advance(&mut self, now: u64) {
        let reached = self.voters_reached(self.durable, |peer| peer.matched);
        // Only an entry of this term proves that no later leader can replace
        // it and those before it.
        if reached <= self.commit || self.stored.term_at(reached) != Some(self.stored.term) {
            return;
        }
        self.commit = reached;
        let committed = self.configs.last().is_some_and(|(at, _)| *at <= reached);
        if committed && !self.membership().is_voter(self.id) {
            self.follow(self.stored.term, now);
        }
    }

    /// Store the state after applying the log through `index`. Up to `keep`
    /// of these entries remain, so that a follower may not need the snapshot.
    pub fn compact(&mut self, index: u64, data: Bytes, keep: u64) -> Result<()> {
        let term = self
            .stored
            .term_at(index)
            .filter(|_| index <= self.commit && index > self.stored.snapshot.index)
            .ok_or_else(|| lost("snapshot does not match the log"))?;
        let at = self
            .configs
            .iter()
            .rposition(|(at, _)| *at <= index)
            .ok_or_else(|| lost("snapshot without a membership"))?;
        self.configs.drain(..at);
        self.stored.snapshot = Arc::new(Snapshot {
            index,
            term,
            membership: (*self.configs[0].1).clone(),
            data,
        });
        let mut bytes: usize = self
            .stored
            .entries
            .iter()
            .map(|entry| entry.payload.size())
            .sum();
        while self.stored.base_index < index
            && (bytes > KEEP_BYTES || index - self.stored.base_index > keep)
        {
            let entry = self.stored.entries.pop_front().expect("entry before index");
            bytes -= entry.payload.size();
            self.stored.base_index += 1;
            self.stored.base_term = entry.term;
        }
        self.dirty_image = true;
        Ok(())
    }
}

/// Interleavings that the seeded simulation reaches too rarely.
#[cfg(test)]
mod tests {
    use super::*;

    const TIMING: Timing = Timing {
        heartbeat_micros: 10,
        election_micros: 100,
    };
    const A: NodeId = NodeId(1);
    const B: NodeId = NodeId(2);
    const C: NodeId = NodeId(3);

    fn stored(term: u64, entries: &[u64]) -> Stored {
        let member = |id: NodeId| {
            let member = Member {
                addr: id.to_string(),
                voter: true,
            };
            (id, member)
        };
        let mut stored = Stored::new(Snapshot {
            index: 0,
            term: 0,
            membership: Membership {
                members: [A, B, C].map(member).into(),
                ..Membership::default()
            },
            data: Bytes::new(),
        });
        stored.term = term;
        stored.entries = entries
            .iter()
            .map(|&term| Entry {
                term,
                payload: Payload::Data(Bytes::new()),
            })
            .collect();
        stored
    }

    fn vote(pre: bool, last_term: u64, last_index: u64) -> Request {
        Request::Vote {
            pre,
            last_index,
            last_term,
        }
    }

    fn write(core: &mut Core, now: u64) -> Option<Writes> {
        let writes = core.take_writes();
        core.written(now);
        writes
    }

    /// Elect a core at `now` with the vote of B only.
    fn elect(core: &mut Core, now: u64) -> Vec<Outgoing> {
        core.tick(now);
        for _ in 0..2 {
            let ask = core
                .take_outgoing()
                .into_iter()
                .find(|message| message.sent.to == B)
                .unwrap();
            write(core, now);
            let reply = Reply {
                term: core.term(),
                ok: true,
                index: 0,
            };
            core.answer(ask.sent, Some(reply), now);
        }
        assert!(core.is_leader());
        write(core, now);
        core.take_outgoing()
    }

    fn bulk(messages: &[Outgoing], to: NodeId) -> Outgoing {
        messages
            .iter()
            .find(|message| message.sent.to == to && message.sent.is_bulk())
            .unwrap()
            .clone()
    }

    #[test]
    fn a_lease_blocks_votes_also_after_a_restart() -> Result<()> {
        let mut core = Core::new(A, TIMING, 1, stored(3, &[3]), 1000)?;
        for pre in [true, false] {
            assert!(!core.handle(B, 4, vote(pre, 3, 1), 1099)?.ok);
        }
        assert_eq!((core.term(), write(&mut core, 1099).is_none()), (3, true));
        core.handle(B, 3, Request::Heartbeat { commit: 0 }, 1099)?;
        assert!(!core.handle(C, 4, vote(false, 3, 1), 1198)?.ok);
        assert_eq!(core.term(), 3);
        assert!(core.handle(C, 4, vote(false, 3, 1), 1199)?.ok);
        // Nobody can hold a lease in a cluster that never had a leader.
        let mut fresh = Core::new(A, TIMING, 1, stored(0, &[]), 1000)?;
        assert!(fresh.handle(B, 1, vote(false, 0, 0), 1000)?.ok);
        Ok(())
    }

    #[test]
    fn a_vote_is_durable_and_final_for_its_term() -> Result<()> {
        let mut core = Core::new(A, TIMING, 1, stored(3, &[3]), 0)?;
        assert!(core.handle(B, 4, vote(true, 3, 1), 100)?.ok);
        assert!(write(&mut core, 100).is_none(), "a pre-vote has no effect");
        assert!(core.handle(B, 4, vote(false, 3, 1), 100)?.ok);
        let writes = write(&mut core, 100).unwrap();
        assert_eq!((writes.term, writes.vote), (4, Some(B)));
        let mut disk = stored(3, &[3]);
        disk.record(&writes)?;
        let mut core = Core::new(A, TIMING, 1, disk, 200)?;
        assert!(!core.handle(C, 4, vote(false, 3, 1), 400)?.ok);
        assert!(core.handle(B, 4, vote(false, 3, 1), 400)?.ok);
        // An outdated log cannot win, but it can still raise the term.
        assert!(!core.handle(C, 9, vote(false, 3, 0), 400)?.ok);
        assert_eq!(core.term(), 9);
        Ok(())
    }

    #[test]
    fn copies_of_an_old_entry_do_not_commit_it() -> Result<()> {
        let mut core = Core::new(A, TIMING, 1, stored(2, &[1, 2]), 0)?;
        let sent = elect(&mut core, 500);
        let first = bulk(&sent, B);
        let Request::Append { entries, .. } = &first.request else {
            panic!("expected entries");
        };
        assert_eq!(entries.len(), 1);
        let reply = |ok, index| Reply { term: 3, ok, index };
        // B has nothing yet, then confirms only the entries of old terms.
        core.answer(first.sent, Some(reply(false, 0)), 501);
        let second = bulk(&core.take_outgoing(), B);
        let mut partial = second.sent;
        partial.kind = Kind::Append(2);
        core.answer(partial, Some(reply(true, 2)), 502);
        assert_eq!(core.commit(), 0);
        assert!(core.lease_until(502).is_none(), "not ready to serve");
        core.answer(second.sent, Some(reply(true, 3)), 503);
        assert_eq!(core.commit(), 3);
        Ok(())
    }

    #[test]
    fn a_lease_counts_from_sending_and_needs_a_majority() -> Result<()> {
        let mut core = Core::new(A, TIMING, 1, stored(2, &[1, 2]), 0)?;
        let sent = elect(&mut core, 500);
        let reply = Reply {
            term: 3,
            ok: true,
            index: 3,
        };
        core.answer(bulk(&sent, B).sent, Some(reply), 550);
        assert_eq!(core.lease_until(550), Some(575));
        assert_eq!(core.lease_until(575), None);
        // It keeps the role a while, and then lets the others elect.
        core.tick(699);
        assert!(core.is_leader());
        core.tick(700);
        assert!(!core.is_leader());
        Ok(())
    }

    #[test]
    fn membership_changes_wait_for_each_other_and_for_the_term() -> Result<()> {
        let mut core = Core::new(A, TIMING, 1, stored(2, &[1, 2]), 0)?;
        let sent = elect(&mut core, 500);
        let refused = |result: Result<u64>| {
            assert_eq!(result.unwrap_err().code(), StatusCode::Unavailable);
        };
        refused(core.change(Change::Remove(C), 500));
        let reply = |index| Reply {
            term: 3,
            ok: true,
            index,
        };
        core.answer(bulk(&sent, B).sent, Some(reply(3)), 501);
        assert_eq!(core.change(Change::Remove(C), 501)?, 4);
        write(&mut core, 501);
        refused(core.change(Change::Remove(B), 501));
        let sent = core.take_outgoing();
        core.answer(bulk(&sent, B).sent, Some(reply(4)), 502);
        assert_eq!(core.commit(), 4);
        // A leader that removes itself leads until that is committed.
        core.change(Change::Remove(A), 502)?;
        write(&mut core, 502);
        assert!(core.is_leader() && core.commit() == 4);
        let sent = core.take_outgoing();
        core.answer(bulk(&sent, B).sent, Some(reply(5)), 503);
        assert!(!core.is_leader() && core.commit() == 5);
        core.tick(10_000);
        assert!(
            core.take_outgoing().is_empty(),
            "a removed manager is quiet"
        );
        Ok(())
    }
}
