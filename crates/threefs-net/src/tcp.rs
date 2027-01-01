//! Persistent bi-directional TCP streams for one peer. Exactly one task per
//! stream writes complete frames in each direction, combining those already
//! waiting. RPCs may start and finish in any order.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::{MessagePacket, protocol};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, timeout, timeout_at};

use crate::auth::{Identity, Opened, Peer, Role, Security, Stream};
use crate::metrics::{CONNECTIONS, MADE, SERVED, outcome};
use crate::{Clock, Transport, validate_response};

mod frame;
mod mesh;
use frame::{FrameReader, FrameWriter};
pub use mesh::TcpMesh;

const MAX_IN_FLIGHT: usize = 64;
const MAX_CONNECTIONS: usize = 32;
/// Overlapping calls share a connection up to this many estimated bytes.
/// Small frames gain more from joining one write than from a second stream.
const SHARED_BYTES: usize = 256 * 1024;
/// Every call counts for at least this much, so that calls move on to another
/// connection before they would have to wait for an in-flight slot.
const MIN_LOAD: usize = SHARED_BYTES / MAX_IN_FLIGHT;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// Instead of a deadline that the clock cannot express.
const FOREVER: Duration = Duration::from_secs(365 * 24 * 3600);

pub(crate) fn disconnected() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "TCP peer disconnected")
}

pub(crate) fn expired() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "TCP deadline elapsed")
}

type Reply = oneshot::Sender<Result<MessagePacket>>;

#[derive(Default)]
struct Waiters {
    next: u64,
    calls: HashMap<u64, Reply>,
}

impl Waiters {
    fn fail(&mut self, id: u64, error: ThreeFsError) {
        if let Some(reply) = self.calls.remove(&id) {
            let _ = reply.send(Err(error));
        }
    }

    /// Whether to start sending a request. It has not written any bytes yet,
    /// so it can be cancelled or expire independently of the connection.
    fn should_send(&mut self, ticket: &Ticket, now: Instant) -> bool {
        if now >= ticket.deadline {
            self.fail(ticket.id, expired());
        }
        self.calls.contains_key(&ticket.id)
    }
}

/// Dropping a call, including via timeout, unregisters it synchronously.
/// Never cancel a partially written frame on a shared connection.
struct Registration<'a> {
    waiters: &'a Mutex<Waiters>,
    id: u64,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.waiters.lock().unwrap().calls.remove(&self.id);
    }
}

struct Ticket {
    id: u64,
    deadline: Instant,
}

struct Outgoing {
    packet: MessagePacket,
    ticket: Ticket,
}

struct Connection {
    outgoing: mpsc::Sender<Outgoing>,
    slots: Semaphore,
    waiters: Arc<Mutex<Waiters>>,
    /// Estimated bytes of the calls assigned here, including those that still
    /// wait for a slot.
    load: AtomicUsize,
}

impl Connection {
    fn open(stream: Stream, peer: Peer) -> Self {
        let (outgoing, queue) = mpsc::channel(MAX_IN_FLIGHT);
        let waiters = Arc::new(Mutex::new(Waiters::default()));
        let calls = Arc::clone(&waiters);
        match stream {
            Stream::Plain(stream) => {
                let (reader, writer) = stream.into_split();
                tokio::spawn(drive_connection(reader, writer, peer, queue, calls));
            }
            Stream::Encrypted(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                tokio::spawn(drive_connection(reader, writer, peer, queue, calls));
            }
        }
        Self {
            outgoing,
            slots: Semaphore::new(MAX_IN_FLIGHT),
            waiters,
            load: AtomicUsize::new(0),
        }
    }
}

struct Assigned<'a> {
    connection: &'a Connection,
    load: usize,
}

impl Drop for Assigned<'_> {
    fn drop(&mut self) {
        self.connection.load.fetch_sub(self.load, Ordering::Relaxed);
    }
}

struct Group {
    connections: Box<[Connection]>,
    /// Payload size of a recent reply, to estimate the size of the next one.
    reply: AtomicUsize,
}

impl Group {
    /// Use the first live connection that is idle or has room for this call,
    /// otherwise the least loaded one. The estimate and the choice can race
    /// with other calls, which only affects the balance.
    fn assign(&self, request: usize) -> Result<Assigned<'_>> {
        let load = request
            .max(self.reply.load(Ordering::Relaxed))
            .max(MIN_LOAD);
        let mut best: Option<(usize, &Connection)> = None;
        for connection in &self.connections {
            if connection.outgoing.is_closed() {
                continue;
            }
            let current = connection.load.load(Ordering::Relaxed);
            if current == 0 || current + load <= SHARED_BYTES {
                best = Some((current, connection));
                break;
            }
            if best.is_none_or(|(least, _)| current < least) {
                best = Some((current, connection));
            }
        }
        let (_, connection) = best.ok_or_else(disconnected)?;
        connection.load.fetch_add(load, Ordering::Relaxed);
        Ok(Assigned { connection, load })
    }

    fn observe(&self, reply: usize) {
        // Avoid contention on the cache line while the size does not change.
        if self.reply.load(Ordering::Relaxed) != reply {
            self.reply.store(reply, Ordering::Relaxed);
        }
    }
}

fn check_count(connections: usize) -> Result<()> {
    if (1..=MAX_CONNECTIONS).contains(&connections) {
        return Ok(());
    }
    Err(ThreeFsError::new(
        StatusCode::InvalidArgument,
        "unsupported number of TCP connections",
    ))
}

/// Clones share one or more connections, each with a bounded number of
/// in-flight calls. Sequential calls and moderate numbers of small ones stay
/// on the first connection. Overlapping bulk calls spread by estimated load.
/// Until then the others keep no receive buffers. There is no ordering
/// between calls. A lost connection fails the calls assigned to it.
/// Later calls use the remaining ones, or fail when none is left.
///
/// The wire request ID belongs to a connection and is never reused, even if
/// the caller immediately retries with the same application request ID.
/// The sender stamps the wire timestamp from its local clock to let a peer
/// derive a relative timeout. Both fields are restored before returning.
/// Zero deadline selects a 30 s timeout. Timed-out RPCs can still take effect.
#[derive(Clone)]
pub struct TcpTransport {
    local: NodeId,
    peer: NodeId,
    start: Instant,
    /// What both sides speak. If the server restarted while the connections
    /// opened, the lower number, which the later build understands as well.
    protocol: u8,
    group: Arc<Group>,
}

impl TcpTransport {
    pub async fn connect(local: NodeId, peer: NodeId, addr: SocketAddr) -> Result<Self> {
        Self::connect_many(local, peer, addr, 1).await
    }

    /// Open several connections to one peer. Each of them counts against the
    /// server's connection limit and occupies one of its slots while idle.
    pub async fn connect_many(
        local: NodeId,
        peer: NodeId,
        addr: SocketAddr,
        connections: usize,
    ) -> Result<Self> {
        let trusting = Security::trusted_network();
        // Nobody proves this role there.
        let role = Role::Client;
        Self::connect_secure(&trusting, local, peer, false, role, addr, connections).await
    }

    /// Like [`TcpTransport::connect_many`], but check who answers and prove
    /// who asks, unless `security` trusts the network. The server must have
    /// this role. It must also be the node `peer`, unless `named` is false
    /// because the caller knows only the address.
    pub async fn connect_secure(
        security: &Security,
        local: NodeId,
        peer: NodeId,
        named: bool,
        role: Role,
        addr: SocketAddr,
        connections: usize,
    ) -> Result<Self> {
        check_count(connections)?;
        let mut streams = Vec::with_capacity(connections);
        for _ in 0..connections {
            let greet = async {
                let stream = connect(addr).await?;
                security.call(stream, role, named.then_some(peer)).await
            };
            streams.push(
                timeout(DEFAULT_TIMEOUT, greet)
                    .await
                    .map_err(|_| expired())??,
            );
        }
        Ok(Self::from_streams(local, peer, streams))
    }

    fn from_streams(local: NodeId, peer: NodeId, streams: Vec<Opened>) -> Self {
        let numbers = streams.iter().map(|(.., number)| *number);
        let protocol = numbers.min().unwrap_or(protocol::OLDEST);
        Self {
            local,
            peer,
            start: Instant::now(),
            protocol,
            group: Arc::new(Group {
                connections: streams
                    .into_iter()
                    .map(|(stream, peer, _)| Connection::open(stream, peer))
                    .collect(),
                reply: AtomicUsize::new(0),
            }),
        }
    }

    /// Whether any connection can still carry a call. A client that lost all
    /// of them has to connect again.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        let connections = &self.group.connections;
        connections.iter().any(|c| !c.outgoing.is_closed())
    }

    /// The [protocol number](protocol) for messages to this peer. It cannot
    /// change, as a restarted peer needs a new connection.
    #[must_use]
    pub fn protocol(&self) -> u8 {
        self.protocol
    }

    async fn exchange(
        &self,
        mut packet: MessagePacket,
        deadline: Instant,
    ) -> Result<MessagePacket> {
        let assigned = self.group.assign(packet.payload.wire_bytes().len())?;
        let connection = assigned.connection;
        let _slot = connection
            .slots
            .acquire()
            .await
            .map_err(|_| disconnected())?;
        let (sender, reply) = oneshot::channel();
        let original = packet.header;
        let id = {
            let mut state = connection.waiters.lock().unwrap();
            let id = state.next.checked_add(1).ok_or_else(|| {
                ThreeFsError::new(StatusCode::Unavailable, "TCP request IDs exhausted")
            })?;
            state.next = id;
            state.calls.insert(id, sender);
            id
        };
        let _registration = Registration {
            waiters: &connection.waiters,
            id,
        };
        packet.header.request_id = id;
        packet.header.trace_micros = self.now_micros();
        let header = packet.header;
        connection
            .outgoing
            .send(Outgoing {
                packet,
                ticket: Ticket { id, deadline },
            })
            .await
            .map_err(|_| disconnected())?;
        let mut response = reply.await.map_err(|_| disconnected())??;
        validate_response(&header, &response.header)?;
        self.group.observe(response.payload.wire_bytes().len());
        response.header.request_id = original.request_id;
        response.header.trace_micros = original.trace_micros;
        response.into_result()
    }
}

impl Clock for TcpTransport {
    fn now_micros(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }
}

impl Transport for TcpTransport {
    fn local_node(&self) -> NodeId {
        self.local
    }

    async fn call(&self, dst: NodeId, msg: MessagePacket) -> Result<MessagePacket> {
        if dst != self.peer {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "unknown TCP peer",
            ));
        }
        if msg.header.is_response {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "expected RPC request",
            ));
        }
        msg.header.check_peer(self.protocol)?;
        let deadline = match msg.header.deadline_micros {
            0 => Instant::now() + DEFAULT_TIMEOUT,
            us => self
                .start
                .checked_add(Duration::from_micros(us))
                .ok_or_else(|| {
                    ThreeFsError::new(StatusCode::InvalidArgument, "TCP deadline out of range")
                })?,
        };
        let start = Instant::now();
        if start >= deadline {
            return Err(expired());
        }
        let call = MADE.start(&msg.header, msg.payload.as_bytes().len());
        // Include local admission and queueing in the caller's budget.
        let result = timeout_at(deadline, self.exchange(msg, deadline)).await;
        let end = Instant::now();
        let result = match result {
            Ok(result) if end < deadline => result,
            _ => Err(expired()),
        };
        call.finish(end - start, outcome(&result));
        result
    }
}

async fn drive_connection(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    peer: Peer,
    mut queue: mpsc::Receiver<Outgoing>,
    waiters: Arc<Mutex<Waiters>>,
) {
    let read = async {
        let mut frames = FrameReader::new();
        loop {
            let packet = frames.receive(&mut reader).await?;
            let id = packet.header.request_id;
            let mut state = waiters.lock().unwrap();
            if id == 0 || id > state.next {
                return Err(ThreeFsError::new(
                    StatusCode::InvalidArgument,
                    "unsolicited RPC response",
                ));
            }
            if let Some(reply) = state.calls.remove(&id) {
                let _ = reply.send(Ok(packet));
            }
            // A late reply to a cancelled call has no waiter.
        }
    };
    let write = async {
        let mut batch = Vec::with_capacity(MAX_IN_FLIGHT);
        let mut frames = FrameWriter::new();
        while queue.recv_many(&mut batch, MAX_IN_FLIGHT).await > 0 {
            {
                let now = Instant::now();
                let mut state = waiters.lock().unwrap();
                batch.retain(|request| state.should_send(&request.ticket, now));
            }
            for Outgoing { packet, ticket } in batch.drain(..) {
                // An invalid packet fails on its own, like an expired one.
                match packet.encode_parts().map(|(header, _)| header) {
                    Ok(header) => frames.push(header, packet, ticket),
                    Err(error) => waiters.lock().unwrap().fail(ticket.id, error),
                }
            }
            // A write error may have split a frame and is fatal.
            while !frames.is_empty() {
                frames
                    .write(&mut writer, |ticket| {
                        waiters.lock().unwrap().should_send(ticket, Instant::now())
                    })
                    .await?;
            }
        }
        Ok(())
    };
    let result: Result<()> = tokio::select! {
        result = read => result,
        result = write => result,
        error = peer.distrusted() => Err(error),
    };
    // Close before draining so registrations racing with disconnect either
    // get this error or fail when enqueueing.
    queue.close();
    let error = result.err().unwrap_or_else(disconnected);
    let calls = std::mem::take(&mut waiters.lock().unwrap().calls);
    for reply in calls.into_values() {
        let _ = reply.send(Err(error.clone()));
    }
}

/// What one [`TcpServer`] accepts at a time. Further clients wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerLimits {
    pub connections: usize,
    /// Requests in progress on all connections together. An idle connection
    /// holds one slot for its next request, so allow for busy ones as well.
    pub slots: usize,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            connections: MAX_CONNECTIONS,
            slots: 4 * MAX_CONNECTIONS,
        }
    }
}

/// Dropping the server stops accepting and cancels its connections and
/// handler tasks. The handler must yield while waiting on other services.
pub struct TcpServer {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl TcpServer {
    /// Connect a private socket pair for a co-located service. Only pass the
    /// verified client socket to the handler. Close the listening socket
    /// before serving the first request so other local clients cannot join.
    pub async fn pair<F, Fut>(
        local: NodeId,
        peer: NodeId,
        handler: F,
    ) -> Result<(TcpTransport, Self)>
    where
        F: Fn(MessagePacket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
    {
        Self::pair_many(local, peer, 1, handler).await
    }

    /// Like [`TcpServer::pair`] with several verified connections. They share
    /// the handler and one set of server slots.
    pub async fn pair_many<F, Fut>(
        local: NodeId,
        peer: NodeId,
        connections: usize,
        handler: F,
    ) -> Result<(TcpTransport, Self)>
    where
        F: Fn(MessagePacket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
    {
        check_count(connections)?;
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = listener.local_addr()?;
        let mut clients = Vec::with_capacity(connections);
        let mut accepted = Vec::with_capacity(connections);
        for _ in 0..connections {
            let (client, (server, remote)) = timeout(DEFAULT_TIMEOUT, async {
                tokio::try_join!(TcpStream::connect(addr), listener.accept())
            })
            .await
            .map_err(|_| expired())??;
            if remote != client.local_addr()? || server.local_addr()? != client.peer_addr()? {
                return Err(ThreeFsError::new(
                    StatusCode::PermissionDenied,
                    "unexpected loopback peer",
                ));
            }
            client.set_nodelay(true)?;
            server.set_nodelay(true)?;
            clients.push((Stream::Plain(client), Peer::Trusted, protocol::CURRENT));
            accepted.push(server);
        }
        drop(listener);
        let transport = TcpTransport::from_streams(local, peer, clients);
        let slots = Arc::new(Semaphore::new(ServerLimits::default().slots));
        let handler = Arc::new(move |_: Option<Identity>, packet| handler(packet));
        let mut streams = JoinSet::new();
        for stream in accepted {
            let (reader, writer) = stream.into_split();
            let (handler, slots) = (Arc::clone(&handler), Arc::clone(&slots));
            streams.spawn(serve(
                reader,
                writer,
                (Peer::Trusted, protocol::CURRENT),
                handler,
                slots,
            ));
        }
        // Aborting this task drops the set and with it every connection.
        let task = tokio::spawn(async move { while streams.join_next().await.is_some() {} });
        Ok((transport, Self { addr, task }))
    }

    pub async fn bind<F, Fut>(addr: SocketAddr, handler: F) -> Result<Self>
    where
        F: Fn(MessagePacket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
    {
        Self::bind_with(addr, ServerLimits::default(), handler).await
    }

    /// Like [`TcpServer::bind`], for more or fewer clients. The process also
    /// needs one file descriptor for each connection.
    pub async fn bind_with<F, Fut>(
        addr: SocketAddr,
        limits: ServerLimits,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(MessagePacket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
    {
        let handler = move |_: Option<Identity>, packet| handler(packet);
        Self::bind_secure(addr, limits, &Security::trusted_network(), handler).await
    }

    /// Like [`TcpServer::bind_with`], but the handler only gets requests that
    /// the caller's certificate allows. It also learns whose certificate that
    /// is, to check what only the service knows. If `security` trusts the
    /// network, every request passes, from nobody in particular.
    pub async fn bind_secure<F, Fut>(
        addr: SocketAddr,
        limits: ServerLimits,
        security: &Security,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(Option<Identity>, MessagePacket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
    {
        if limits.connections == 0
            || limits.slots <= limits.connections
            || limits.slots > Semaphore::MAX_PERMITS
        {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "a TCP server needs more slots than connections",
            ));
        }
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let handler = Arc::new(handler);
        let security = security.clone();
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            let slots = Arc::new(Semaphore::new(limits.slots));
            loop {
                tokio::select! {
                    client = listener.accept(), if clients.len() < limits.connections => match client {
                        Ok((stream, _)) => {
                            let (handler, slots) = (Arc::clone(&handler), Arc::clone(&slots));
                            clients.spawn(admit(stream, security.clone(), handler, slots));
                        }
                        // Back off on transient resource errors instead of spinning.
                        Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    },
                    _ = clients.join_next(), if !clients.is_empty() => {}
                }
            }
        });
        Ok(Self { addr, task })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for TcpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Strangers can occupy a connection for this long.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// What a failed operation on a socket means to a caller. macOS reports an
/// invalid argument for almost anything done to a connection that the other
/// side has closed, even for asking whether connecting worked. That must not
/// look like a fault of the caller, who would then not try another server.
pub(crate) fn broken(error: io::Error) -> ThreeFsError {
    match error.kind() {
        io::ErrorKind::InvalidInput => {
            ThreeFsError::new(StatusCode::Unavailable, format!("connection lost: {error}"))
        }
        _ => error.into(),
    }
}

/// Packets do not wait for more data to join them.
async fn connect(addr: SocketAddr) -> Result<TcpStream> {
    let stream = TcpStream::connect(addr).await.map_err(broken)?;
    not_itself(&stream)?;
    stream.set_nodelay(true).map_err(broken)?;
    Ok(stream)
}

/// If nobody listens on a port of this host, the system may pick the same port
/// for the caller, and TCP then connects it to itself. It would take its own
/// requests for replies, and keep a restarting server from its port.
fn not_itself(stream: &TcpStream) -> Result<()> {
    let own = stream.local_addr().map_err(broken)?;
    if own == stream.peer_addr().map_err(broken)? {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            format!("nobody listens on {own}"),
        ));
    }
    Ok(())
}

async fn admit<F, Fut>(
    stream: TcpStream,
    security: Security,
    handler: Arc<F>,
    slots: Arc<Semaphore>,
) -> Result<()>
where
    F: Fn(Option<Identity>, MessagePacket) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
{
    stream.set_nodelay(true).map_err(broken)?;
    let (stream, peer, protocol) = timeout(HANDSHAKE_TIMEOUT, security.answer(stream))
        .await
        .map_err(|_| expired())
        .flatten()
        .inspect_err(|_| CONNECTIONS.refuse())?;
    let _open = CONNECTIONS.open();
    match stream {
        Stream::Plain(stream) => {
            let (reader, writer) = stream.into_split();
            serve(reader, writer, (peer, protocol), handler, slots).await
        }
        Stream::Encrypted(stream) => {
            let (reader, writer) = tokio::io::split(stream);
            serve(reader, writer, (peer, protocol), handler, slots).await
        }
    }
}

async fn serve<F, Fut>(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    (peer, protocol): (Peer, u8),
    handler: Arc<F>,
    slots: Arc<Semaphore>,
) -> Result<()>
where
    F: Fn(Option<Identity>, MessagePacket) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
{
    let distrusted = peer.distrusted();
    tokio::pin!(distrusted);
    let mut requests = FrameReader::new();
    let mut responses = FrameWriter::new();
    let mut jobs = JoinSet::new();
    // Keep receiving while a response is blocked. Requests count against the
    // limits until the last byte of their response was accepted.
    let error = loop {
        tokio::select! {
            packet = async {
                let slot = Arc::clone(&slots).acquire_owned().await.map_err(|_| disconnected())?;
                let request = requests.receive(&mut reader).await?;
                Ok::<_, ThreeFsError>((request, slot))
            }, if jobs.len() + responses.len() < MAX_IN_FLIGHT => {
                let (mut request, slot) = match packet {
                    Ok(packet) => packet,
                    Err(error) => break error,
                };
                if request.header.is_response {
                    break ThreeFsError::new(StatusCode::InvalidArgument, "expected RPC request");
                }
                request.header.peer = protocol;
                let handler = Arc::clone(&handler);
                // A message that this build may misunderstand must not reach
                // the checks either.
                let allowed = request.header.check_peer(protocol).and_then(|()| peer.check(&request));
                let caller = peer.identity();
                let call = SERVED.start(&request.header, request.payload.as_bytes().len());
                jobs.spawn(async move {
                    let start = Instant::now();
                    let budget = match request.header.deadline_micros {
                        0 => DEFAULT_TIMEOUT,
                        deadline => Duration::from_micros(deadline.saturating_sub(request.header.trace_micros)),
                    };
                    let reply = async {
                        allowed?;
                        if budget.is_zero() {
                            return Err(expired());
                        }
                        // Reading the clock is most of what the metrics cost,
                        // so the deadline goes by the same reading.
                        let deadline = start.checked_add(budget).unwrap_or(start + FOREVER);
                        let response = timeout_at(deadline, handler(caller, request.clone())).await.map_err(|_| expired())??;
                        validate_response(&request.header, &response.header)?;
                        Ok(response)
                    }.await;
                    call.finish(start.elapsed(), outcome(&reply));
                    let packet = reply.unwrap_or_else(|err| request.error_response(&err));
                    (packet, slot)
                });
            }
            Some(job) = jobs.join_next(), if !jobs.is_empty() => {
                let mut finished = Some(job);
                while let Some(Ok((mut response, slot))) = finished {
                    let header = match response.encode_parts().map(|(header, _)| header) {
                        Ok(header) => header,
                        Err(error) => {
                            response = response.error_response(&error);
                            response.encode_parts()?.0
                        }
                    };
                    responses.push(header, response, slot);
                    finished = jobs.try_join_next();
                }
                if finished.is_some() {
                    break ThreeFsError::new(StatusCode::Internal, "RPC handler aborted");
                }
            }
            result = responses.write(&mut writer, |_| true), if !responses.is_empty() => result?,
            error = &mut distrusted => break error,
        }
    };
    // Responses that already finished do not depend on the failed direction.
    drop(jobs);
    let _ = timeout(DEFAULT_TIMEOUT, async {
        while !responses.is_empty() {
            responses.write(&mut writer, |_| true).await?;
        }
        Ok::<_, ThreeFsError>(())
    })
    .await;
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpSocket;

    #[tokio::test]
    async fn a_caller_connected_to_itself_has_reached_nobody() -> Result<()> {
        // The system can also choose this port by chance.
        let socket = TcpSocket::new_v4()?;
        socket.bind("127.0.0.1:0".parse().unwrap())?;
        let own = socket.local_addr()?;
        let mut stream = socket.connect(own).await?;
        stream.write_all(b"request").await?;
        let mut reply = [0; 7];
        stream.read_exact(&mut reply).await?;
        assert_eq!(&reply, b"request");
        let error = not_itself(&stream).unwrap_err();
        assert_eq!(error.code(), StatusCode::Unavailable);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        connect(listener.local_addr()?).await.map(|_| ())
    }
}
