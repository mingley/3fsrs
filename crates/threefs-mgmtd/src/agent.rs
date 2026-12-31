//! The storage node's side of registration, heartbeats and serving leases.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, TargetId, ThreeFsError};
use threefs_net::Clock;
use threefs_proto::services::{Heartbeat, RegisterNode, TargetReport};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::{ManagerClient, RoutingInfo, SteadyClock};

/// Longest wait for one answer. A lost heartbeat must leave time for more.
const HEARTBEAT_BUDGET: Duration = Duration::from_secs(3);
const REGISTER_BUDGET: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_millis(200);

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node: NodeId,
    /// Where others reach this process. It must already own this address.
    pub addr: String,
    pub targets: Vec<TargetId>,
    /// Pause between heartbeats, at most a third of the lease.
    pub interval: Duration,
}

struct State {
    clock: SteadyClock,
    lease_until: AtomicU64,
    routing: watch::Sender<Arc<RoutingInfo>>,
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
    /// `reports` describes the local targets under the routing table given.
    pub fn start(
        client: Arc<ManagerClient>,
        config: NodeConfig,
        reports: impl Fn(&RoutingInfo) -> Vec<TargetReport> + Send + Sync + 'static,
    ) -> Self {
        let state = Arc::new(State {
            clock: SteadyClock::default(),
            lease_until: AtomicU64::new(0),
            routing: watch::Sender::new(Arc::default()),
            problem: Mutex::default(),
            wake: tokio::sync::Notify::new(),
        });
        let task = tokio::spawn(run(Arc::clone(&state), client, config, reports));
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
    reports: impl Fn(&RoutingInfo) -> Vec<TargetReport>,
) {
    let mut incarnation = None;
    loop {
        let result = exchange(&state, &client, &config, &reports, &mut incarnation).await;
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
    reports: &impl Fn(&RoutingInfo) -> Vec<TargetReport>,
    incarnation: &mut Option<u64>,
) -> Result<()> {
    let current = match *incarnation {
        Some(current) => current,
        None => {
            let request = RegisterNode {
                cluster: client.cluster(),
                node: config.node,
                addr: config.addr.clone(),
                targets: config.targets.clone(),
            };
            let reply = client.call(&request, REGISTER_BUDGET).await?;
            *incarnation = Some(reply.incarnation);
            reply.incarnation
        }
    };
    let known = state.routing.borrow().version;
    let request = Heartbeat {
        cluster: client.cluster(),
        node: config.node,
        incarnation: current,
        targets: reports(&state.routing.borrow()),
    };
    // Before the first attempt, which is at or before the one that succeeds.
    let sent = state.clock.now_micros();
    let reply = client.call(&request, HEARTBEAT_BUDGET).await?;
    state
        .lease_until
        .fetch_max(sent + reply.lease_micros, Ordering::AcqRel);
    if reply.version > known
        && let Some(routing) = client.routing(known, HEARTBEAT_BUDGET).await?
    {
        state.routing.send_replace(Arc::new(routing));
        // Targets may have to answer the change, so report without a pause.
        state.wake.notify_one();
    }
    Ok(())
}
