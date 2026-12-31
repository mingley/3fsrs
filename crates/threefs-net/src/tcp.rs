//! A persistent bi-directional TCP stream for one peer. Exactly one task
//! writes complete frames in each direction, combining those already waiting.
//! RPCs may finish in any order.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::MessagePacket;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, timeout, timeout_at};

use crate::{Clock, Transport, validate_response};

mod frame;
mod mesh;
use frame::{FrameReader, FrameWriter};
pub use mesh::TcpMesh;

const MAX_IN_FLIGHT: usize = 64;
const MAX_CONNECTIONS: usize = 32;
// Includes connections waiting for their next frame. Leave capacity for
// busy peers even when all the other connections are idle.
const MAX_SERVER_SLOTS: usize = 128;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

fn disconnected() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "TCP peer disconnected")
}

fn expired() -> ThreeFsError {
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
}

/// Clones share a connection and a bounded number of in-flight calls. The
/// wire request ID belongs to the connection and is never reused, even if
/// the caller immediately retries with the same application request ID.
/// The sender stamps the wire timestamp from its local clock to let a peer
/// derive a relative timeout. Both fields are restored before returning.
/// Zero deadline selects a 30 s timeout. Timed-out RPCs can still take effect.
#[derive(Clone)]
pub struct TcpTransport {
    local: NodeId,
    peer: NodeId,
    start: Instant,
    connection: Arc<Connection>,
}

impl TcpTransport {
    pub async fn connect(local: NodeId, peer: NodeId, addr: SocketAddr) -> Result<Self> {
        let stream = timeout(DEFAULT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| expired())??;
        Self::from_stream(local, peer, stream)
    }

    fn from_stream(local: NodeId, peer: NodeId, stream: TcpStream) -> Result<Self> {
        stream.set_nodelay(true)?;
        let (outgoing, queue) = mpsc::channel(MAX_IN_FLIGHT);
        let waiters = Arc::new(Mutex::new(Waiters::default()));
        tokio::spawn(drive_connection(stream, queue, Arc::clone(&waiters)));
        Ok(Self {
            local,
            peer,
            start: Instant::now(),
            connection: Arc::new(Connection {
                outgoing,
                slots: Semaphore::new(MAX_IN_FLIGHT),
                waiters,
            }),
        })
    }

    async fn exchange(
        &self,
        mut packet: MessagePacket,
        deadline: Instant,
    ) -> Result<MessagePacket> {
        let connection = &self.connection;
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
        let deadline = match msg.header.deadline_micros {
            0 => Instant::now() + DEFAULT_TIMEOUT,
            us => self
                .start
                .checked_add(Duration::from_micros(us))
                .ok_or_else(|| {
                    ThreeFsError::new(StatusCode::InvalidArgument, "TCP deadline out of range")
                })?,
        };
        if Instant::now() >= deadline {
            return Err(expired());
        }
        // Include local admission and queueing in the caller's budget.
        let result = timeout_at(deadline, self.exchange(msg, deadline)).await;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        result.map_err(|_| expired())?
    }
}

async fn drive_connection(
    stream: TcpStream,
    mut queue: mpsc::Receiver<Outgoing>,
    waiters: Arc<Mutex<Waiters>>,
) {
    let (mut reader, mut writer) = stream.into_split();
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
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = listener.local_addr()?;
        let (client, (server, remote)) = timeout(DEFAULT_TIMEOUT, async {
            tokio::try_join!(TcpStream::connect(addr), listener.accept())
        })
        .await
        .map_err(|_| expired())??;
        drop(listener);
        if remote != client.local_addr()? || server.local_addr()? != client.peer_addr()? {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                "unexpected loopback peer",
            ));
        }
        let transport = TcpTransport::from_stream(local, peer, client)?;
        let slots = Arc::new(Semaphore::new(MAX_SERVER_SLOTS));
        let task = tokio::spawn(async move {
            let _ = serve(server, Arc::new(handler), slots).await;
        });
        Ok((transport, Self { addr, task }))
    }

    pub async fn bind<F, Fut>(addr: SocketAddr, handler: F) -> Result<Self>
    where
        F: Fn(MessagePacket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
    {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let handler = Arc::new(handler);
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            let slots = Arc::new(Semaphore::new(MAX_SERVER_SLOTS));
            loop {
                tokio::select! {
                    client = listener.accept(), if clients.len() < MAX_CONNECTIONS => match client {
                        Ok((stream, _)) => {
                            clients.spawn(serve(stream, Arc::clone(&handler), Arc::clone(&slots)));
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

async fn serve<F, Fut>(stream: TcpStream, handler: Arc<F>, slots: Arc<Semaphore>) -> Result<()>
where
    F: Fn(MessagePacket) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<MessagePacket>> + Send + 'static,
{
    stream.set_nodelay(true)?;
    let (mut reader, mut writer) = stream.into_split();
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
                let (request, slot) = match packet {
                    Ok(packet) => packet,
                    Err(error) => break error,
                };
                if request.header.is_response {
                    break ThreeFsError::new(StatusCode::InvalidArgument, "expected RPC request");
                }
                let handler = Arc::clone(&handler);
                jobs.spawn(async move {
                    let budget = match request.header.deadline_micros {
                        0 => DEFAULT_TIMEOUT,
                        deadline => Duration::from_micros(deadline.saturating_sub(request.header.trace_micros)),
                    };
                    let reply = async {
                        if budget.is_zero() {
                            return Err(expired());
                        }
                        let response = timeout(budget, handler(request.clone())).await.map_err(|_| expired())??;
                        validate_response(&request.header, &response.header)?;
                        Ok(response)
                    }.await;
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
