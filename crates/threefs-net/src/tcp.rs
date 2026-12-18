//! A persistent bi-directional TCP stream for one peer. Exactly one task
//! writes complete frames in each direction. RPCs may finish in any order.

use std::collections::HashMap;
use std::io::IoSlice;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf, BytesMut};
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::{HEADER_LEN, MAX_FRAME_LEN, MessagePacket};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, timeout, timeout_at};

use crate::{Clock, Transport, validate_response};

mod mesh;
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

/// Buffered, cancellation-safe receive. Keep partial frames across select!
/// iterations and retain any coalesced bytes belonging to later packets.
async fn receive(reader: &mut OwnedReadHalf, buf: &mut BytesMut) -> Result<MessagePacket> {
    loop {
        if buf.len() >= 4 {
            let body = (&buf[..]).get_u32() as usize;
            if !(HEADER_LEN - 4..=MAX_FRAME_LEN - 4).contains(&body) {
                return Err(ThreeFsError::new(
                    StatusCode::InvalidArgument,
                    "invalid TCP frame length",
                ));
            }
            if buf.len() >= body + 4 {
                return MessagePacket::decode(buf.split_to(body + 4).freeze());
            }
        }
        // Grow as bytes arrive. An advertised payload length alone never
        // causes a maximum-size allocation.
        buf.reserve(4096);
        if reader.read_buf(buf).await? == 0 {
            return Err(disconnected());
        }
    }
}

/// Preserve the separate header and cached payload even across short writes.
async fn send(
    writer: &mut OwnedWriteHalf,
    (header, payload): ([u8; HEADER_LEN], &[u8]),
) -> Result<()> {
    let mut slices = &mut [IoSlice::new(&header), IoSlice::new(payload)][..];
    timeout(DEFAULT_TIMEOUT, async {
        while !slices.is_empty() {
            let written = writer.write_vectored(slices).await?;
            if written == 0 {
                return Err(disconnected());
            }
            IoSlice::advance_slices(&mut slices, written);
        }
        Ok(())
    })
    .await
    .map_err(|_| expired())?
}

type Reply = oneshot::Sender<Result<MessagePacket>>;

#[derive(Default)]
struct Waiters {
    next: u64,
    calls: HashMap<u64, Reply>,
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

struct Outgoing {
    packet: MessagePacket,
    deadline: Instant,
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
            .send(Outgoing { packet, deadline })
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
        let mut buf = BytesMut::new();
        loop {
            let packet = receive(&mut reader, &mut buf).await?;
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
        while let Some(Outgoing { packet, deadline }) = queue.recv().await {
            let id = packet.header.request_id;
            if !waiters.lock().unwrap().calls.contains_key(&id) {
                continue;
            }
            // An expired or invalid packet has written no bytes and can fail
            // independently. A write error may have split a frame and is fatal.
            let parts = if Instant::now() >= deadline {
                Err(expired())
            } else {
                packet.encode_parts()
            };
            match parts {
                Ok(parts) => send(&mut writer, parts).await?,
                Err(error) => {
                    if let Some(reply) = waiters.lock().unwrap().calls.remove(&id) {
                        let _ = reply.send(Err(error));
                    }
                }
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
    let mut buf = BytesMut::new();
    let mut jobs = JoinSet::new();
    loop {
        tokio::select! {
            packet = async {
                let slot = Arc::clone(&slots).acquire_owned().await.map_err(|_| disconnected())?;
                let request = receive(&mut reader, &mut buf).await?;
                Ok::<_, ThreeFsError>((request, slot))
            }, if jobs.len() < MAX_IN_FLIGHT => {
                let (request, slot) = packet?;
                if request.header.is_response {
                    return Err(ThreeFsError::new(StatusCode::InvalidArgument, "expected RPC request"));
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
                let (response, _slot) = job.map_err(|_| ThreeFsError::new(StatusCode::Internal, "RPC handler aborted"))?;
                match response.encode_parts() {
                    Ok(parts) => send(&mut writer, parts).await?,
                    Err(err) => send(&mut writer, response.error_response(&err).encode_parts()?).await?,
                }
            }
        }
    }
}
