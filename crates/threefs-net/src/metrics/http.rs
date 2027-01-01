//! Just enough HTTP/1.1 for a scrape: one request per connection, and only
//! `GET /metrics`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;

use super::{Exposition, MethodNames, process, write_all};
use crate::Security;

/// A scrape has to be over by then, including a slow reader.
const PATIENCE: Duration = Duration::from_secs(10);
const MAX_HEAD: usize = 8 << 10;
const MAX_CONNECTIONS: usize = 16;

type Collect = dyn Fn(&mut Exposition) + Send + Sync;

/// Serves the numbers of this process. Dropping it closes the address.
pub struct MetricsServer {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl MetricsServer {
    /// Answer `GET /metrics` on `addr` with everything that this process
    /// counts, and with what `collect` adds on each scrape. That runs on a
    /// blocking thread, one call at a time.
    ///
    /// With a certificate, this is HTTPS, and the caller needs one of the same
    /// cluster for [`Role::Monitor`](crate::Role) or `Admin`. Without one it is
    /// plain HTTP for everybody, so only addresses on this host are accepted.
    pub async fn bind(
        addr: SocketAddr,
        security: &Security,
        names: MethodNames,
        collect: impl Fn(&mut Exposition) + Send + Sync + 'static,
    ) -> Result<Self> {
        if security.identity().is_none() && !addr.ip().is_loopback() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "without a certificate, metrics need an address on the loopback interface",
            ));
        }
        process::started();
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let collect: Arc<Mutex<Box<Collect>>> = Arc::new(Mutex::new(Box::new(collect)));
        let security = security.clone();
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                tokio::select! {
                    client = listener.accept(), if clients.len() < MAX_CONNECTIONS => match client {
                        Ok((stream, _)) => {
                            let (security, collect) = (security.clone(), Arc::clone(&collect));
                            let work = admit(stream, security, names, collect);
                            clients.spawn(async move { timeout(PATIENCE, work).await });
                        }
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

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn admit(
    stream: TcpStream,
    security: Security,
    names: MethodNames,
    collect: Arc<Mutex<Box<Collect>>>,
) -> Result<()> {
    match security.answer_scrape(stream).await? {
        (Ok(stream), allowed) => answer(*stream, allowed, names, collect).await,
        (Err(stream), allowed) => answer(stream, allowed, names, collect).await,
    }
}

async fn answer(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    allowed: Result<()>,
    names: MethodNames,
    collect: Arc<Mutex<Box<Collect>>>,
) -> Result<()> {
    let head = read_head(&mut stream).await?;
    let mut words = head.split(|byte| *byte == b' ');
    let (method, target) = (words.next(), words.next().unwrap_or_default());
    let path = target.split(|byte| *byte == b'?').next();
    let (status, text) = match (allowed, method, path) {
        (Err(error), ..) => ("403 Forbidden", format!("{error}\n")),
        (Ok(()), Some(b"GET"), Some(b"/metrics")) => {
            // If one hangs, the next ones time out here and use no thread.
            let collect = collect.lock_owned().await;
            let work = move || {
                let mut out = Exposition::default();
                write_all(&mut out, names);
                collect(&mut out);
                out.finish()
            };
            match tokio::task::spawn_blocking(work).await {
                Ok(text) => ("200 OK", text),
                Err(_) => ("500 Internal Server Error", "collecting failed\n".into()),
            }
        }
        (Ok(()), Some(b"GET"), _) => ("404 Not Found", "see /metrics\n".into()),
        _ => ("405 Method Not Allowed", "only GET\n".into()),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        text.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(text.as_bytes()).await?;
    stream.shutdown().await?;
    Ok(())
}

/// Everything up to the empty line. Leaves nothing unread from a caller that
/// sends no body, as closing would then discard the answer.
async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let mut head = Vec::new();
    while !head.windows(4).any(|end| end == b"\r\n\r\n") {
        if head.len() >= MAX_HEAD || stream.read_buf(&mut head).await? == 0 {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "not an HTTP request",
            ));
        }
    }
    Ok(head)
}
