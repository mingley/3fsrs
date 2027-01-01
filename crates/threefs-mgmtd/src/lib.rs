//! A lease-fenced management authority with immutable routing snapshots.
//!
//! [`Replica`] shares one authority among several managers through consensus,
//! and [`ManagerServer`] runs it over TCP. [`ManagerClient`] finds the leader,
//! and [`NodeAgent`] keeps a storage node registered and its lease current.
//!
//! [`Authority`] is the single process form for local development. A file
//! store fences competing opens and survives restarts. All contenders must
//! use the same one. Clients never supply "now" to either form.

mod agent;
mod auth;
mod changes;
mod client;
mod cluster;
mod complaints;
pub mod consensus;
mod recovery;
mod relay;
mod replica;
mod routing;
mod server;
mod session;
mod store;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use threefs_core::{
    ImplementationState, NodeId, Result, RoutingInfoVersion, StatusCode, SubsystemInfo,
    ThreeFsError,
};
use threefs_net::Clock;

pub use agent::*;
pub use auth::AdminSecret;
pub use client::*;
pub use cluster::{ClusterChange, ClusterState, Config, Group, MAX_CONFIG_BYTES, STORAGE_CONFIG};
pub use complaints::Complaints;
pub use recovery::{Export, Found, Recovery};
pub use relay::{RoutingService, RoutingSource, decode_snapshot};
pub(crate) use replica::NOT_LEADER;
pub use replica::*;
pub use routing::*;
pub use server::*;
pub use session::{ClientSession, SESSION_INTERVAL, SESSION_TIMEOUT, SessionConfig};
pub use store::{FileStore, MAX_STATE_BYTES, MemoryStore, Store};

/// A point-in-time token. Its fields are fencing information, not a credential.
/// Callers are trusted management processes in this development configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub node: NodeId,
    pub epoch: u64,
    pub until_micros: u64,
}

/// A restart loses the active lease and heartbeat clock, never the last epoch.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableState {
    pub epoch: u64,
    pub routing: RoutingInfo,
}

impl DurableState {
    pub fn validate(&self) -> Result<()> {
        if self.epoch == 0 && self.routing.version.get() != 0 {
            return Err(invalid("routing snapshot predates the first election"));
        }
        self.routing.validate()
    }
}

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn unavailable(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, message)
}

fn deadline(now: u64, ttl: u64) -> Result<u64> {
    now.checked_add(ttl)
        .filter(|&end| end > now)
        .ok_or_else(|| invalid("invalid lease duration"))
}

struct State {
    epoch: u64,
    primary: Option<Lease>,
    routing: Arc<RoutingInfo>,
    heartbeats: BTreeMap<NodeId, u64>,
    store: Box<dyn Store>,
    failed: bool,
}

impl State {
    fn live(&self, now: u64) -> Option<Lease> {
        self.primary
            .filter(|lease| now < lease.until_micros && !self.failed)
    }

    fn check(&self, lease: Lease, now: u64) -> Result<()> {
        if self.live(now) != Some(lease) {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "expired or superseded management lease",
            ));
        }
        Ok(())
    }

    fn persist(&mut self, epoch: u64, routing: RoutingInfo) -> Result<()> {
        let next = DurableState { epoch, routing };
        if let Err(err) = self.store.save(&next) {
            // Rename or sync may have succeeded despite a reported I/O
            // failure. Never reuse a possibly durable epoch or version.
            self.failed = true;
            self.primary = None;
            return Err(err);
        }
        self.epoch = next.epoch;
        if self.routing.version != next.routing.version {
            self.routing = Arc::new(next.routing);
        }
        Ok(())
    }
}

/// The mutex serializes fencing and the durable commit decision. A lease
/// cannot change during that decision. No network operation holds the lock.
pub struct Authority {
    clock: Box<dyn Clock + Send + Sync>,
    state: Mutex<State>,
}

impl Authority {
    pub fn new(
        store: impl Store + 'static,
        clock: impl Clock + Send + Sync + 'static,
    ) -> Result<Self> {
        let durable = store.load()?;
        durable.validate()?;
        let now = clock.now_micros();
        // Reopening gives previously online nodes one new heartbeat interval.
        // Deadlines from a different monotonic clock would be meaningless.
        let heartbeats = durable
            .routing
            .nodes
            .iter()
            .filter(|(_, node)| node.online)
            .map(|(&id, _)| (id, now))
            .collect();
        Ok(Self {
            clock: Box::new(clock),
            state: Mutex::new(State {
                epoch: durable.epoch,
                primary: None,
                routing: Arc::new(durable.routing),
                heartbeats,
                store: Box::new(store),
                failed: false,
            }),
        })
    }

    pub fn primary(&self) -> Option<Lease> {
        self.state.lock().unwrap().live(self.clock.now_micros())
    }

    pub fn acquire(&self, node: NodeId, ttl_micros: u64) -> Result<Lease> {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now_micros();
        if state.failed || state.live(now).is_some() {
            return Err(unavailable("store unavailable or lease held"));
        }
        let epoch = state
            .epoch
            .checked_add(1)
            .ok_or_else(|| unavailable("election epoch exhausted"))?;
        let lease = Lease {
            node,
            epoch,
            until_micros: deadline(now, ttl_micros)?,
        };
        let routing = (*state.routing).clone();
        state.persist(epoch, routing)?;
        if self.clock.now_micros() >= lease.until_micros {
            return Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "lease expired during election",
            ));
        }
        state.primary = Some(lease);
        Ok(lease)
    }

    pub fn renew(&self, lease: Lease, ttl_micros: u64) -> Result<Lease> {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now_micros();
        state.check(lease, now)?;
        // Never shorten a live lease or revive a previously superseded token.
        let until_micros = deadline(now, ttl_micros)?.max(lease.until_micros);
        let next = Lease {
            until_micros,
            ..lease
        };
        state.primary = Some(next);
        Ok(next)
    }

    /// Last local revision, including during failover. For serving a client,
    /// use confirmed_snapshot, which requires a live primary.
    pub fn snapshot(&self) -> Arc<RoutingInfo> {
        self.state.lock().unwrap().routing.clone()
    }

    pub fn confirmed_snapshot(&self) -> Result<Arc<RoutingInfo>> {
        let state = self.state.lock().unwrap();
        state
            .live(self.clock.now_micros())
            .ok_or_else(|| unavailable("no live primary"))?;
        Ok(state.routing.clone())
    }

    pub fn apply(&self, lease: Lease, cmd: Command) -> Result<RoutingInfoVersion> {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now_micros();
        state.check(lease, now)?;
        let touched = match cmd {
            Command::Register(id) | Command::Heartbeat(id) => Some((id, true)),
            Command::Timeout(id) => Some((id, false)),
            _ => None,
        };
        // Normal heartbeats take logarithmic work and no durable writes.
        if let Some(next) = state.routing.updated(cmd)? {
            // Recheck after potentially expensive validation. The decision
            // precedes the durable write, with no intervening election.
            state.check(lease, self.clock.now_micros())?;
            state.persist(lease.epoch, next)?;
        }
        match touched {
            Some((id, true)) => {
                state.heartbeats.insert(id, now);
            }
            Some((id, false)) => {
                state.heartbeats.remove(&id);
            }
            None => {}
        }
        Ok(state.routing.version)
    }

    pub fn heartbeat(&self, lease: Lease, node: NodeId) -> Result<RoutingInfoVersion> {
        self.apply(lease, Command::Heartbeat(node))
    }

    /// Atomically publish one consistent result for all timeouts at this tick.
    pub fn expire_nodes(&self, lease: Lease, timeout_micros: u64) -> Result<Vec<NodeId>> {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now_micros();
        state.check(lease, now)?;
        if timeout_micros == 0 {
            return Err(invalid("zero heartbeat interval"));
        }
        let expired: Vec<NodeId> = state
            .heartbeats
            .iter()
            .filter(|(_, last)| now.saturating_sub(**last) >= timeout_micros)
            .map(|(&id, _)| id)
            .collect();
        if !expired.is_empty() {
            let next = state.routing.expire(&expired)?;
            state.check(lease, self.clock.now_micros())?;
            state.persist(lease.epoch, next)?;
            for id in &expired {
                state.heartbeats.remove(id);
            }
        }
        Ok(expired)
    }
}

/// Monotonic time since this clock was created, including any time that the
/// machine was suspended. A lease would outlive its deadline otherwise.
#[derive(Debug, Clone, Copy)]
pub struct SteadyClock(u64);

fn uptime_micros() -> u64 {
    #[cfg(target_os = "linux")]
    let clock = rustix::time::ClockId::Boottime;
    #[cfg(not(target_os = "linux"))]
    let clock = rustix::time::ClockId::Monotonic;
    let time = rustix::time::clock_gettime(clock);
    time.tv_sec as u64 * 1_000_000 + time.tv_nsec as u64 / 1000
}

impl Default for SteadyClock {
    fn default() -> Self {
        Self(uptime_micros())
    }
}

impl Clock for SteadyClock {
    fn now_micros(&self) -> u64 {
        uptime_micros() - self.0
    }
}

#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-mgmtd",
        upstream_path: "src/mgmtd",
        target_phase: "Phase 3",
        state: ImplementationState::Partial,
    }
}
