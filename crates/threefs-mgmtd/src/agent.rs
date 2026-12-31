//! The storage node's side of registration, heartbeats and serving leases.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_net::Clock;
use threefs_proto::services::{
    ConfigInfo, GetConfig, Heartbeat, RegisterNode, RegisterTarget, TargetReport,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::{ManagerClient, RoutingInfo, STORAGE_CONFIG, SteadyClock};

/// Longest wait for one answer. A lost heartbeat must leave time for more.
const HEARTBEAT_BUDGET: Duration = Duration::from_secs(3);
const REGISTER_BUDGET: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_millis(200);

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node: NodeId,
    /// Where others reach this process. It must already own this address.
    pub addr: String,
    /// Where other storage nodes reach it, if they use another network.
    pub peer_addr: Option<String>,
    /// Pause between heartbeats, at most a third of the lease.
    pub interval: Duration,
}

/// What the agent asks of the storage engine. It runs on the agent's task, so
/// answer from memory where possible. An error keeps the node from extending
/// its lease.
///
/// A chain version counts as adopted once it is durable on the target's disk.
/// The managers later refuse a disk that knows less than was reported here.
pub trait LocalTargets: Send + Sync + 'static {
    /// All targets on local disks, with disk ID and adopted chain version.
    fn found(&self) -> Result<Vec<RegisterTarget>>;

    /// First make the versions in this table durable on their disks, then
    /// describe the targets. Leave out any that has a `fault` in the table,
    /// and do not let its disk adopt anything.
    fn report(&self, routing: &RoutingInfo) -> Result<Vec<TargetReport>>;
}

struct State {
    clock: SteadyClock,
    lease_until: AtomicU64,
    routing: watch::Sender<Arc<RoutingInfo>>,
    config: watch::Sender<Option<ConfigInfo>>,
    problem: Mutex<Option<ThreeFsError>>,
    wake: tokio::sync::Notify,
}

/// Keeps a storage node registered until dropped. The node must check
/// [`NodeAgent::is_serving`] before it answers a read or confirms a write, and
/// must stop when it is false. Nobody else will then use its targets while it
/// still answers, not even if it cannot reach a manager.
pub struct NodeAgent {
    state: Arc<State>,
    task: JoinHandle<()>,
}

impl NodeAgent {
    pub fn start(client: Arc<ManagerClient>, config: NodeConfig, local: impl LocalTargets) -> Self {
        let state = Arc::new(State {
            clock: SteadyClock::default(),
            lease_until: AtomicU64::new(0),
            routing: watch::Sender::new(Arc::default()),
            config: watch::Sender::new(None),
            problem: Mutex::default(),
            wake: tokio::sync::Notify::new(),
        });
        let task = tokio::spawn(run(Arc::clone(&state), client, config, local));
        Self { state, task }
    }

    #[must_use]
    pub fn is_serving(&self) -> bool {
        self.lease_left() > Duration::ZERO
    }

    /// Time until this node must stop, unless a heartbeat extends it.
    #[must_use]
    pub fn lease_left(&self) -> Duration {
        let until = self.state.lease_until.load(Ordering::Acquire);
        Duration::from_micros(until.saturating_sub(self.state.clock.now_micros()))
    }

    /// Follow the routing table. It starts empty, at version zero.
    #[must_use]
    pub fn routing(&self) -> watch::Receiver<Arc<RoutingInfo>> {
        self.state.routing.subscribe()
    }

    /// Follow the configuration for storage nodes. None until there is one.
    #[must_use]
    pub fn config(&self) -> watch::Receiver<Option<ConfigInfo>> {
        self.state.config.subscribe()
    }

    /// Why the last exchange with the managers failed, if it did.
    #[must_use]
    pub fn problem(&self) -> Option<ThreeFsError> {
        self.state.problem.lock().unwrap().clone()
    }

    /// Send the next heartbeat now, for example after a target caught up.
    pub fn report_now(&self) {
        self.state.wake.notify_one();
    }
}

impl Drop for NodeAgent {
    fn drop(&mut self) {
        self.task.abort();
        self.state.lease_until.store(0, Ordering::Release);
    }
}

async fn run(
    state: Arc<State>,
    client: Arc<ManagerClient>,
    config: NodeConfig,
    local: impl LocalTargets,
) {
    let mut incarnation = None;
    loop {
        let result = exchange(&state, &client, &config, &local, &mut incarnation).await;
        let pause = match &result {
            Ok(()) => config.interval,
            Err(error) => {
                if error.code() == StatusCode::VersionMismatch {
                    // Another process may own this node now, so stop at once.
                    // It can also be a delayed copy of our own registration.
                    // Registering again succeeds only from the same address.
                    state.lease_until.store(0, Ordering::Release);
                    incarnation = None;
                }
                RETRY.min(config.interval)
            }
        };
        *state.problem.lock().unwrap() = result.err();
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = state.wake.notified() => {}
        }
    }
}

async fn exchange(
    state: &State,
    client: &ManagerClient,
    config: &NodeConfig,
    local: &impl LocalTargets,
    incarnation: &mut Option<u64>,
) -> Result<()> {
    let current = match *incarnation {
        Some(current) => current,
        None => {
            let request = RegisterNode {
                cluster: client.cluster(),
                node: config.node,
                addr: config.addr.clone(),
                peer_addr: config.peer_addr.clone(),
                targets: local.found()?,
            };
            let reply = client.call(&request, REGISTER_BUDGET).await?;
            // See which targets the managers refused before using any.
            follow(state, client, reply.version).await?;
            *incarnation = Some(reply.incarnation);
            reply.incarnation
        }
    };
    let routing = state.routing.borrow().clone();
    // Another registration may have found a disk in order that this one did
    // not, so its table must not reach the disk.
    let owner = routing.nodes.get(&config.node);
    if owner.is_none_or(|node| node.incarnation != current) {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "superseded node incarnation",
        ));
    }
    let mut targets = local.report(&routing)?;
    targets.retain(|report| {
        let known = routing.targets.get(&report.target);
        known.is_some_and(|target| target.fault.is_none())
    });
    let request = Heartbeat {
        cluster: client.cluster(),
        node: config.node,
        incarnation: current,
        targets,
        unreachable: Vec::new(),
    };
    // Before the first attempt, which is at or before the one that succeeds.
    let sent = state.clock.now_micros();
    let reply = client.call(&request, HEARTBEAT_BUDGET).await?;
    state
        .lease_until
        .fetch_max(sent + reply.lease_micros, Ordering::AcqRel);
    if follow(state, client, reply.version).await? {
        // Targets may have to answer the change, so report without a pause.
        state.wake.notify_one();
    }
    let known = state.config.borrow().as_ref().map_or(0, |c| c.version);
    if reply.config_version > known {
        let request = GetConfig {
            cluster: client.cluster(),
            kind: STORAGE_CONFIG.into(),
            version: None,
            known,
        };
        if let Some(next) = client.call(&request, HEARTBEAT_BUDGET).await?.config {
            state.config.send_replace(Some(next));
        }
    }
    Ok(())
}

/// Fetch the routing table if it is older than `version`.
async fn follow(
    state: &State,
    client: &ManagerClient,
    version: RoutingInfoVersion,
) -> Result<bool> {
    let known = state.routing.borrow().version;
    if version > known
        && let Some(routing) = client.routing(known, HEARTBEAT_BUDGET).await?
        && routing.version > known
    {
        state.routing.send_replace(Arc::new(routing));
        return Ok(true);
    }
    Ok(false)
}
