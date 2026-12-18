//! Discrete-event network. Drive one simulation on one thread in a deterministic
//! order. The clock jumps between events, with FIFO tie-breaking. Handlers run
//! synchronously at request delivery and may inspect the clock or inject faults.
//! There are no background tasks, wall-clock reads or runtime timers.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use bytes::Bytes;
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::{MessageHeader, MessagePacket};

use crate::{Clock, Transport, validate_response};

/// Independent per-hop delays and loss rates for requests and responses.
#[derive(Clone, Copy, Debug)]
pub struct SimConfig {
    pub latency_micros: u64,
    /// Uniform additive jitter in 0..=jitter_micros. This can reorder packets.
    pub jitter_micros: u64,
    /// Probability in parts per million that a packet is lost.
    pub drop_ppm: u32,
    /// Probability in parts per million of an extra round-trip delay, to
    /// induce overtaking even on an otherwise constant-latency link.
    pub reorder_ppm: u32,
    /// Local timeout for requests with no explicit deadline.
    pub timeout_micros: u64,
    /// Number of recent events retained. Zero disables tracing.
    pub trace_capacity: usize,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            latency_micros: 100,
            jitter_micros: 0,
            drop_ppm: 0,
            reorder_ppm: 0,
            timeout_micros: 1_000_000,
            trace_capacity: 4096,
        }
    }
}

/// Observations contain no user payloads. The order is the replay order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimEvent {
    pub at_micros: u64,
    pub kind: SimEventKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimEventKind {
    Started {
        node: NodeId,
        generation: u64,
    },
    Crashed(NodeId),
    Link {
        from: NodeId,
        to: NodeId,
        blocked: bool,
    },
    Packet {
        from: NodeId,
        to: NodeId,
        request_id: u64,
        response: bool,
        action: PacketAction,
    },
    TimedOut {
        client: NodeId,
        server: NodeId,
        request_id: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacketAction {
    Sent {
        arrival_micros: u64,
    },
    Delivered,
    Lost,
    Partitioned,
    /// An endpoint crashed or was replaced while the packet was in flight.
    Stale,
}

// SplitMix64, with explicitly wrapping arithmetic for identical debug/release
// behavior on every platform. Draws are independent of the host's RNG.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn sample(&mut self, max_inclusive: u64) -> u64 {
        ((u128::from(self.next()) * (u128::from(max_inclusive) + 1)) >> 64) as u64
    }
}

type Handler = Arc<dyn Fn(MessagePacket) -> Result<MessagePacket> + Send + Sync>;

#[derive(Clone, Copy)]
struct Endpoint {
    node: NodeId,
    generation: u64,
}

struct Node {
    generation: u64,
    handler: Option<Handler>,
}

// The expiry event's slot also identifies the call, independent of user-supplied
// request IDs. Cancelled or late packets cannot satisfy an ID reused by a retry.
type Slot = (u64, u64); // (time, insertion order)

enum Event {
    Expire,
    Deliver {
        call: Slot,
        response: bool,
        frame: Bytes,
    },
}

struct Pending {
    client: Endpoint,
    server: Endpoint,
    header: MessageHeader,
    delivery: Option<Slot>,
    result: Option<Result<MessagePacket>>,
}

struct State {
    config: SimConfig,
    link_rng: Rng,
    workload_rng: Rng,
    now: u64,
    serial: u64,
    nodes: BTreeMap<NodeId, Node>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    events: BTreeMap<Slot, Event>,
    calls: BTreeMap<Slot, Pending>,
    trace: VecDeque<SimEvent>,
}

impl State {
    fn record(&mut self, kind: SimEventKind) {
        if self.config.trace_capacity == 0 {
            return;
        }
        if self.trace.len() == self.config.trace_capacity {
            self.trace.pop_front();
        }
        self.trace.push_back(SimEvent {
            at_micros: self.now,
            kind,
        });
    }

    fn enqueue(&mut self, at: u64, event: Event) -> Slot {
        let slot = (at, self.serial);
        self.serial += 1;
        self.events.insert(slot, event);
        slot
    }

    fn live(&self, endpoint: Endpoint) -> bool {
        self.nodes
            .get(&endpoint.node)
            .is_some_and(|n| n.generation == endpoint.generation && n.handler.is_some())
    }

    // Check both endpoints on send *and* delivery. In particular a new process
    // using an old address must never execute a previous process's request.
    fn packet(&mut self, call: Slot, response: bool, action: PacketAction) -> bool {
        let p = &self.calls[&call];
        let (from, to) = if response {
            (p.server, p.client)
        } else {
            (p.client, p.server)
        };
        let action = if !self.live(from) || !self.live(to) {
            PacketAction::Stale
        } else if self.blocked.contains(&(from.node, to.node)) {
            PacketAction::Partitioned
        } else {
            action
        };
        self.record(SimEventKind::Packet {
            from: from.node,
            to: to.node,
            request_id: p.header.request_id,
            response,
            action,
        });
        matches!(action, PacketAction::Sent { .. } | PacketAction::Delivered)
    }

    fn transmit(&mut self, call: Slot, response: bool, frame: Bytes) {
        let cfg = self.config;
        // Consume exactly three draws per attempted hop, including lost packets.
        let lost = self.link_rng.sample(999_999) < u64::from(cfg.drop_ppm);
        let delayed = self.link_rng.sample(999_999) < u64::from(cfg.reorder_ppm);
        let jitter = self.link_rng.sample(cfg.jitter_micros);
        let delay = if delayed {
            cfg.latency_micros.saturating_mul(2).max(1)
        } else {
            0
        };
        let arrival_micros = self
            .now
            .saturating_add(cfg.latency_micros)
            .saturating_add(jitter)
            .saturating_add(delay);
        let action = if lost {
            PacketAction::Lost
        } else {
            PacketAction::Sent { arrival_micros }
        };
        if self.packet(call, response, action) {
            let slot = self.enqueue(
                arrival_micros,
                Event::Deliver {
                    call,
                    response,
                    frame,
                },
            );
            self.calls.get_mut(&call).unwrap().delivery = Some(slot);
        }
    }

    fn finish(&mut self, call: Slot, result: Result<MessagePacket>) {
        self.events.remove(&call);
        let pending = self.calls.get_mut(&call).unwrap();
        if let Some(delivery) = pending.delivery.take() {
            self.events.remove(&delivery);
        }
        pending.result = Some(result);
    }
}

/// Owns a virtual network. Cloning shares the same clock and event queue.
#[derive(Clone)]
pub struct SimNetwork(Arc<Mutex<State>>);

impl SimNetwork {
    pub fn new(seed: u64, config: SimConfig) -> Result<Self> {
        if config.drop_ppm > 1_000_000
            || config.reorder_ppm > 1_000_000
            || config.timeout_micros == 0
        {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "invalid simulation rate or timeout",
            ));
        }
        Ok(Self(Arc::new(Mutex::new(State {
            config,
            link_rng: Rng(seed),
            workload_rng: Rng(!seed),
            now: 0,
            serial: 0,
            nodes: BTreeMap::new(),
            blocked: BTreeSet::new(),
            events: BTreeMap::new(),
            calls: BTreeMap::new(),
            trace: VecDeque::new(),
        }))))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("simulator lock poisoned")
    }

    /// Reproducible choices for external workload, crash and partition drivers.
    /// This stream is independent of the number of packets sent.
    pub fn draw(&self) -> u64 {
        self.state().workload_rng.next()
    }

    pub fn trace(&self) -> Vec<SimEvent> {
        self.state().trace.iter().copied().collect()
    }

    pub fn bind(
        &self,
        node: NodeId,
        handler: impl Fn(MessagePacket) -> Result<MessagePacket> + Send + Sync + 'static,
    ) -> Result<SimTransport> {
        self.start(node, Arc::new(handler), false)
    }

    /// Stop serving and release the handler, including any volatile state.
    /// Packets to or from this incarnation will be lost until caller timeout.
    pub fn crash(&self, node: NodeId) -> Result<()> {
        let mut state = self.state();
        let handler = state
            .nodes
            .get_mut(&node)
            .and_then(|n| n.handler.take())
            .ok_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "node is not running"))?;
        state.record(SimEventKind::Crashed(node));
        drop(state);
        drop(handler);
        Ok(())
    }

    /// Install a fresh handler after a crash. Old transport handles stay fenced.
    pub fn restart(
        &self,
        node: NodeId,
        handler: impl Fn(MessagePacket) -> Result<MessagePacket> + Send + Sync + 'static,
    ) -> Result<SimTransport> {
        self.start(node, Arc::new(handler), true)
    }

    fn start(&self, node: NodeId, handler: Handler, restart: bool) -> Result<SimTransport> {
        let mut state = self.state();
        let generation = match state.nodes.get(&node) {
            None if !restart => 1,
            None => return Err(ThreeFsError::new(StatusCode::NotFound, "unbound node")),
            Some(n) if restart && n.handler.is_none() => n.generation + 1,
            Some(_) => {
                return Err(ThreeFsError::new(
                    StatusCode::AlreadyExists,
                    "node already bound",
                ));
            }
        };
        state.nodes.insert(
            node,
            Node {
                generation,
                handler: Some(handler),
            },
        );
        state.record(SimEventKind::Started { node, generation });
        Ok(SimTransport {
            network: self.clone(),
            local: Endpoint { node, generation },
        })
    }

    /// Block a single direction. If only the response path is blocked, the
    /// server can still perform a mutation that the caller never sees confirmed.
    pub fn partition(&self, from: NodeId, to: NodeId) {
        let mut state = self.state();
        state.blocked.insert((from, to));
        state.record(SimEventKind::Link {
            from,
            to,
            blocked: true,
        });
    }

    pub fn heal(&self, from: NodeId, to: NodeId) {
        let mut state = self.state();
        state.blocked.remove(&(from, to));
        state.record(SimEventKind::Link {
            from,
            to,
            blocked: false,
        });
    }

    /// Process deliveries and timeouts through the given absolute time, then
    /// advance the clock across any idle interval. Time never moves backwards.
    pub fn advance_to(&self, micros: u64) -> Result<()> {
        if micros < self.now_micros() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "cannot rewind simulated time",
            ));
        }
        while self.step_until(Some(micros)) {}
        Ok(())
    }

    /// Process exactly one delivery or timeout. False means the queue is empty.
    /// RPC deadlines are exclusive. The expiry event precedes either hop in a tie.
    pub fn step(&self) -> bool {
        self.step_until(None)
    }

    fn step_until(&self, limit: Option<u64>) -> bool {
        let mut state = self.state();
        if let Some(limit) = limit
            && state
                .events
                .first_key_value()
                .is_none_or(|((at, _), _)| *at > limit)
        {
            state.now = state.now.max(limit);
            return false;
        }
        let Some((slot, event)) = state.events.pop_first() else {
            return false;
        };
        state.now = slot.0;
        let Event::Deliver {
            call,
            response,
            frame,
        } = event
        else {
            let p = &state.calls[&slot];
            let kind = SimEventKind::TimedOut {
                client: p.client.node,
                server: p.server.node,
                request_id: p.header.request_id,
            };
            state.record(kind);
            state.finish(slot, Err(timeout()));
            return true;
        };
        state.calls.get_mut(&call).unwrap().delivery = None;
        if !state.packet(call, response, PacketAction::Delivered) {
            return true;
        }
        let p = &state.calls[&call];
        if response {
            let result = MessagePacket::decode(frame).and_then(|reply| {
                validate_response(&p.header, &reply.header)?;
                reply.into_result()
            });
            state.finish(call, result);
        } else {
            let handler = state.nodes[&p.server.node].handler.clone().unwrap();
            // Never hold a simulator lock while running application code.
            drop(state);
            let result = MessagePacket::decode(frame).and_then(|request| {
                let reply = handler(request.clone()).unwrap_or_else(|e| request.error_response(&e));
                reply.encode()
            });
            let mut state = self.state();
            if state.events.contains_key(&call) {
                match result {
                    Ok(frame) => state.transmit(call, true, frame),
                    Err(error) => state.finish(call, Err(error)),
                }
            }
        }
        true
    }
}

impl Clock for SimNetwork {
    fn now_micros(&self) -> u64 {
        self.state().now
    }
}

fn timeout() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "simulated RPC deadline expired")
}

/// One incarnation of a simulated node.
#[derive(Clone)]
pub struct SimTransport {
    network: SimNetwork,
    local: Endpoint,
}

impl SimTransport {
    /// Submit now, without advancing time. Queue a batch before calling
    /// `SimNetwork::step` or awaiting the results to observe packet reordering.
    pub fn start_call(&self, dst: NodeId, msg: MessagePacket) -> Result<SimCall> {
        if msg.header.is_response {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "expected request",
            ));
        }
        let frame = msg.encode()?;
        let mut state = self.network.state();
        if !state.live(self.local) {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "stale local endpoint",
            ));
        }
        let server = Endpoint {
            node: dst,
            generation: state
                .nodes
                .get(&dst)
                .ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "unbound destination"))?
                .generation,
        };
        let deadline = match msg.header.deadline_micros {
            0 => state.now.saturating_add(state.config.timeout_micros),
            d => d,
        };
        if deadline <= state.now {
            return Err(timeout());
        }
        let call = state.enqueue(deadline, Event::Expire);
        state.calls.insert(
            call,
            Pending {
                client: self.local,
                server,
                header: msg.header,
                delivery: None,
                result: None,
            },
        );
        state.transmit(call, false, frame);
        Ok(SimCall {
            network: self.network.clone(),
            call,
        })
    }
}

impl Clock for SimTransport {
    fn now_micros(&self) -> u64 {
        self.network.now_micros()
    }
}

impl Transport for SimTransport {
    fn local_node(&self) -> NodeId {
        self.local.node
    }

    async fn call(&self, dst: NodeId, msg: MessagePacket) -> Result<MessagePacket> {
        self.start_call(dst, msg)?.await
    }
}

/// Awaiting a call drives the entire network one event per poll. Dropping a
/// call cancels queued deliveries and timers, never an already executed handler.
#[must_use]
pub struct SimCall {
    network: SimNetwork,
    call: Slot,
}

impl Future for SimCall {
    type Output = Result<MessagePacket>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.network.state().calls[&self.call].result.is_none() {
            self.network.step();
        }
        let mut state = self.network.state();
        if let Some(result) = state.calls.get_mut(&self.call).unwrap().result.take() {
            return Poll::Ready(result);
        }
        drop(state);
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl Drop for SimCall {
    fn drop(&mut self) {
        let mut state = self.network.state();
        state.events.remove(&self.call);
        if let Some(delivery) = state.calls.remove(&self.call).and_then(|p| p.delivery) {
            state.events.remove(&delivery);
        }
    }
}
