//! Who is at the other end of a connection, and what they may ask for.
//!
//! Both sides of a secured connection prove a certificate in a TLS 1.3
//! handshake. It names a role and a node ID, and comes from an authority that
//! serves one cluster only. The server then checks every request against one
//! [table](policy) of roles and methods. Nothing here applies to a process
//! that trusts its network, which is the default.
//!
//! A directory holds what a process needs: `ca.pem`, `cert.pem`, `key.pem` and
//! optionally `crl.pem`, the revoked certificates. Changed files take effect
//! without a restart. Connections whose peer is no longer trusted then close.

use std::fmt;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{
    CertificateDer, CertificateRevocationListDer, PrivateKeyDer, ServerName, UnixTime,
};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::ClientCertVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::{MessagePacket, protocol};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

use crate::hello;
use crate::tcp::disconnected;

mod authority;
mod policy;
pub use authority::CertificateAuthority;

pub(crate) const CA_FILE: &str = "ca.pem";
pub(crate) const CERTIFICATE_FILE: &str = "cert.pem";
pub(crate) const KEY_FILE: &str = "key.pem";
pub(crate) const CRL_FILE: &str = "crl.pem";

/// Names below this suffix exist only in certificates, never in DNS.
const SUFFIX: &str = "threefs.internal";
/// How often to look for changed files, and to check open connections again.
const RECHECK: Duration = Duration::from_secs(30);
/// Ciphertext that a connection may hold before the socket accepts it.
const TLS_BUFFER: usize = 256 * 1024;

fn denied(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::PermissionDenied, message)
}

fn invalid(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

macro_rules! roles {
    ($($(#[$doc:meta])* $role:ident = $name:literal),+ $(,)?) => {
        /// What a process does in the cluster.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Role { $($(#[$doc])* $role),+ }

        impl Role {
            pub const NAMES: &[&str] = &[$($name),+];

            #[must_use]
            pub const fn name(self) -> &'static str {
                match self { $(Self::$role => $name),+ }
            }
        }

        impl FromStr for Role {
            type Err = ThreeFsError;

            fn from_str(name: &str) -> Result<Self> {
                match name {
                    $($name => Ok(Self::$role),)+
                    _ => Err(invalid(format!(
                        "unknown role {name}, expected one of {}",
                        Self::NAMES.join(", ")
                    ))),
                }
            }
        }
    };
}

roles! {
    Manager = "manager",
    Storage = "storage",
    Meta = "meta",
    /// Erasure coding and garbage collection.
    Worker = "worker",
    /// A machine that uses the file system. Metadata servers believe what it
    /// says about its users.
    Client = "client",
    /// An operator, who may change the cluster and do whatever clients do.
    Admin = "admin",
    /// Reads the [metrics](crate::metrics) of every process, and nothing else.
    Monitor = "monitor",
}

/// The subject of a certificate. Node IDs count separately for each role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Identity {
    pub role: Role,
    pub node: NodeId,
}

impl Identity {
    /// The second name is for callers that know only an address.
    fn names(self) -> [String; 2] {
        [
            server_name(self.role, Some(self.node)),
            server_name(self.role, None),
        ]
    }

    fn parse(name: &str) -> Option<Self> {
        let (node, role) = name
            .strip_suffix(SUFFIX)?
            .strip_suffix('.')?
            .split_once('.')?;
        let identity = Self {
            role: role.parse().ok()?,
            node: NodeId(node.parse().ok()?),
        };
        // Only the exact spelling, such as no leading zeros.
        (identity.names()[0] == name).then_some(identity)
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.role.name(), self.node.0)
    }
}

fn server_name(role: Role, node: Option<NodeId>) -> String {
    match node {
        Some(node) => format!("{}.{}.{SUFFIX}", node.0, role.name()),
        None => format!("{}.{SUFFIX}", role.name()),
    }
}

/// The identity in a certificate, whose signature this does not check.
fn identify(certificate: &CertificateDer<'_>) -> Result<Identity> {
    let parsed = webpki::EndEntityCert::try_from(certificate)
        .map_err(|error| denied(format!("invalid certificate: {error}")))?;
    let mut found = parsed.valid_dns_names().filter_map(Identity::parse);
    match (found.next(), found.next()) {
        (Some(identity), None) => Ok(identity),
        _ => Err(denied("the certificate does not name exactly one node")),
    }
}

/// How much of a connection the certificates protect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Protection {
    /// Everything is encrypted, and any change on the way is detected.
    #[default]
    Encrypted,
    /// Prove both identities, then exchange plain frames. Whoever can read or
    /// inject packets on the network can still read data, or take over a
    /// connection. Only for a network that nobody else can reach.
    Handshake,
}

impl Protection {
    /// Part of the handshake, so that nobody can talk one side into less.
    fn alpn(self) -> &'static [u8] {
        match self {
            Self::Encrypted => b"threefs/1",
            Self::Handshake => b"threefs-plain/1",
        }
    }
}

/// Read a file that other users cannot access.
fn read_private(path: &Path) -> Result<Vec<u8>> {
    let mut file = open(path)?;
    if file.metadata()?.permissions().mode() & 0o007 != 0 {
        return Err(denied(format!("every user can access {}", path.display())));
    }
    let mut content = Vec::new();
    file.read_to_end(&mut content)?;
    Ok(content)
}

fn open(path: &Path) -> Result<File> {
    File::open(path).map_err(|error| {
        let error = ThreeFsError::from(error);
        ThreeFsError::new(
            error.code(),
            format!("{}: {}", path.display(), error.message()),
        )
    })
}

/// What one version of the files says.
#[derive(Debug)]
struct Credentials {
    identity: Identity,
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
    /// The same for HTTP, which is always encrypted.
    scrapes: Arc<ServerConfig>,
    servers: Arc<WebPkiServerVerifier>,
    clients: Arc<dyn ClientCertVerifier>,
}

fn tls(error: impl fmt::Display) -> ThreeFsError {
    denied(format!("TLS setup: {error}"))
}

fn parse_all<T: PemObject>(path: &Path) -> Result<Vec<T>> {
    let mut content = Vec::new();
    open(path)?.read_to_end(&mut content)?;
    T::pem_slice_iter(&content)
        .collect::<std::result::Result<_, _>>()
        .map_err(|error| invalid(format!("{}: {error}", path.display())))
}

impl Credentials {
    fn load(dir: &Path, protection: Protection, provider: &Arc<CryptoProvider>) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        for root in parse_all(&dir.join(CA_FILE))? {
            roots.add(root).map_err(tls)?;
        }
        let roots = Arc::new(roots);
        let chain: Vec<CertificateDer<'static>> = parse_all(&dir.join(CERTIFICATE_FILE))?;
        let identity = identify(chain.first().ok_or_else(|| invalid("no certificate"))?)?;
        let key = read_private(&dir.join(KEY_FILE))?;
        let key = PrivateKeyDer::from_pem_slice(&key)
            .map_err(|error| invalid(format!("{KEY_FILE}: {error}")))?;
        let path = dir.join(CRL_FILE);
        let revoked: Vec<CertificateRevocationListDer<'static>> = match path.try_exists()? {
            true => parse_all(&path)?,
            false => Vec::new(),
        };
        // While a cluster moves to another authority, only one of them may
        // have a list yet.
        let clients =
            WebPkiClientVerifier::builder_with_provider(Arc::clone(&roots), Arc::clone(provider))
                .with_crls(revoked.clone())
                .allow_unknown_revocation_status()
                .build()
                .map_err(tls)?;
        let servers = WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(provider))
            .with_crls(revoked)
            .allow_unknown_revocation_status()
            .build()
            .map_err(tls)?;
        let versions = &[&rustls::version::TLS13];
        let mut server = ServerConfig::builder_with_provider(Arc::clone(provider))
            .with_protocol_versions(versions)
            .map_err(tls)?
            .with_client_cert_verifier(Arc::clone(&clients))
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(tls)?;
        server.alpn_protocols = vec![protection.alpn().to_vec()];
        // Every connection must present a certificate that is valid now.
        server.send_tls13_tickets = 0;
        let mut scrapes = server.clone();
        scrapes.alpn_protocols = vec![b"http/1.1".to_vec()];
        let mut client = ClientConfig::builder_with_provider(Arc::clone(provider))
            .with_protocol_versions(versions)
            .map_err(tls)?
            .with_webpki_verifier(Arc::clone(&servers))
            .with_client_auth_cert(chain, key)
            .map_err(tls)?;
        client.alpn_protocols = vec![protection.alpn().to_vec()];
        client.resumption = rustls::client::Resumption::disabled();
        Ok(Self {
            identity,
            client: Arc::new(client),
            server: Arc::new(server),
            scrapes: Arc::new(scrapes),
            servers,
            clients,
        })
    }

    fn verify(
        &self,
        chain: &[CertificateDer<'_>],
        server: Option<&ServerName<'_>>,
        now: UnixTime,
    ) -> Result<()> {
        let (first, rest) = chain
            .split_first()
            .ok_or_else(|| denied("no certificate"))?;
        match server {
            Some(name) => self
                .servers
                .verify_server_cert(first, rest, name, &[], now)
                .map(drop),
            None => self.clients.verify_client_cert(first, rest, now).map(drop),
        }
        .map_err(|error| denied(format!("peer is no longer trusted: {error}")))
    }
}

/// Tells one version of the files from another.
type Stamp = [Option<(u64, u64, SystemTime)>; 4];

fn stamp(dir: &Path) -> Stamp {
    [CA_FILE, CERTIFICATE_FILE, KEY_FILE, CRL_FILE].map(|file| {
        let found = fs::metadata(dir.join(file)).ok()?;
        Some((found.ino(), found.len(), found.modified().ok()?))
    })
}

struct Loaded {
    credentials: Arc<Credentials>,
    stamp: Stamp,
    checked: Instant,
}

struct Files {
    dir: PathBuf,
    protection: Protection,
    provider: Arc<CryptoProvider>,
    recheck: Duration,
    loaded: Mutex<Loaded>,
}

/// How a process secures its connections. Clones share what they loaded.
#[derive(Clone)]
pub struct Security {
    files: Option<Arc<Files>>,
    /// What this process says it speaks.
    protocol: u8,
}

impl Default for Security {
    fn default() -> Self {
        Self::trusted_network()
    }
}

impl fmt::Debug for Security {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.identity() {
            Some(identity) => write!(f, "Security({identity})"),
            None => f.write_str("Security(trusted network)"),
        }
    }
}

impl Security {
    /// Believe everyone. Only for tests, one machine or a private network.
    #[must_use]
    pub fn trusted_network() -> Self {
        Self {
            files: None,
            protocol: protocol::CURRENT,
        }
    }

    /// Talk like an older build with this [protocol number](protocol), which
    /// must be a supported one. For tests of rolling upgrades. It says nothing
    /// about security, but passes through the same hands.
    #[must_use]
    pub fn speaking(mut self, number: u8) -> Self {
        self.protocol = hello::check(number);
        self
    }

    /// Use the certificate in a directory, see [`CertificateAuthority::issue`].
    pub fn open(dir: &Path, protection: Protection) -> Result<Self> {
        Self::open_with(dir, protection, RECHECK)
    }

    /// Like [`Self::open`], with another time until a changed file or an
    /// expired certificate affects open connections.
    pub fn open_with(dir: &Path, protection: Protection, recheck: Duration) -> Result<Self> {
        if !graviola::util::is_cpu_supported() {
            return Err(ThreeFsError::unimplemented("encryption on this processor"));
        }
        let provider = Arc::new(rustls_graviola::default_provider());
        let stamp = stamp(dir);
        let credentials = Arc::new(Credentials::load(dir, protection, &provider)?);
        let files = Some(Arc::new(Files {
            dir: dir.to_owned(),
            protection,
            provider,
            recheck: recheck.max(Duration::from_millis(1)),
            loaded: Mutex::new(Loaded {
                credentials,
                stamp,
                checked: Instant::now(),
            }),
        }));
        Ok(Self {
            files,
            ..Self::trusted_network()
        })
    }

    /// Who this process is, or none if it trusts the network.
    #[must_use]
    pub fn identity(&self) -> Option<Identity> {
        let files = self.files.as_ref()?;
        Some(files.loaded.lock().unwrap().credentials.identity)
    }

    /// Fail early if other processes would not accept this one in its place.
    pub fn expect(&self, role: Role, node: NodeId) -> Result<()> {
        let expected = Identity { role, node };
        match self.identity() {
            Some(identity) if identity != expected => Err(invalid(format!(
                "this process needs the certificate of {expected}, not of {identity}"
            ))),
            _ => Ok(()),
        }
    }

    pub(crate) async fn call(
        &self,
        mut stream: TcpStream,
        role: Role,
        node: Option<NodeId>,
    ) -> Result<Opened> {
        let Some(files) = &self.files else {
            let protocol = hello::call(&mut stream, self.protocol).await?;
            return Ok((Stream::Plain(stream), Peer::Trusted, protocol));
        };
        let name = ServerName::try_from(server_name(role, node)).map_err(tls)?;
        let connector = TlsConnector::from(Arc::clone(&files.current().client));
        let connected = connector.connect(name.clone(), stream).await;
        let mut stream = connected.map_err(refused)?;
        // The answer also says that the server accepted the certificate. The
        // client could not tell a later refusal from a lost connection.
        let protocol = hello::call(&mut stream, self.protocol).await?;
        let peer = files.peer(stream.get_ref().1, Some(name))?;
        Ok((files.settle(stream.into()), peer, protocol))
    }

    pub(crate) async fn answer(&self, mut stream: TcpStream) -> Result<Opened> {
        let Some(files) = &self.files else {
            let protocol = hello::answer(&mut stream, self.protocol).await?;
            return Ok((Stream::Plain(stream), Peer::Trusted, protocol));
        };
        let acceptor = TlsAcceptor::from(Arc::clone(&files.current().server));
        let mut stream = acceptor.accept(stream).await.map_err(refused)?;
        let peer = files.peer(stream.get_ref().1, None)?;
        let protocol = hello::answer(&mut stream, self.protocol).await?;
        Ok((files.settle(stream.into()), peer, protocol))
    }

    /// Accept an HTTP connection, and say whether its caller may see metrics.
    /// The stream is encrypted if this process has a certificate.
    pub(crate) async fn answer_scrape(
        &self,
        stream: TcpStream,
    ) -> Result<(
        std::result::Result<Box<tokio_rustls::server::TlsStream<TcpStream>>, TcpStream>,
        Result<()>,
    )> {
        let Some(files) = &self.files else {
            return Ok((Err(stream), Ok(())));
        };
        let acceptor = TlsAcceptor::from(Arc::clone(&files.current().scrapes));
        let stream = acceptor.accept(stream).await.map_err(refused)?;
        let chain = stream.get_ref().1.peer_certificates().unwrap_or_default();
        let caller = identify(chain.first().ok_or_else(|| denied("no certificate"))?)?;
        let allowed = match caller.role {
            Role::Monitor | Role::Admin => Ok(()),
            _ => Err(denied(format!("{caller} may not read metrics"))),
        };
        Ok((Ok(Box::new(stream)), allowed))
    }
}

#[cfg(test)]
impl Security {
    /// Connect like an HTTP client with this certificate.
    pub(crate) async fn scrape(
        &self,
        stream: TcpStream,
        role: Role,
    ) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let files = self.files.as_ref().expect("a certificate");
        let mut config = ClientConfig::clone(&files.current().client);
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let name = ServerName::try_from(server_name(role, None)).map_err(tls)?;
        let connector = TlsConnector::from(Arc::new(config));
        connector.connect(name, stream).await.map_err(refused)
    }
}

/// Distinguish a refusal, which lasts, from a connection that broke.
pub(crate) fn refused(error: std::io::Error) -> ThreeFsError {
    use rustls::Error::AlertReceived;
    match error.get_ref().and_then(|inner| inner.downcast_ref()) {
        Some(AlertReceived(alert)) => {
            denied(format!("the peer refused this connection: {alert:?}"))
        }
        Some(error) => denied(format!("cannot trust the peer: {error}")),
        None if error.kind() == std::io::ErrorKind::UnexpectedEof => disconnected(),
        None => crate::tcp::broken(error),
    }
}

impl Files {
    /// The latest usable version of the files. A damaged or incomplete one
    /// changes nothing, and is reported once.
    fn current(&self) -> Arc<Credentials> {
        let mut loaded = self.loaded.lock().unwrap();
        if loaded.checked.elapsed() >= self.recheck {
            loaded.checked = Instant::now();
            let stamp = stamp(&self.dir);
            if stamp != loaded.stamp {
                loaded.stamp = stamp;
                match Credentials::load(&self.dir, self.protection, &self.provider) {
                    Ok(next) if next.identity == loaded.credentials.identity => {
                        loaded.credentials = Arc::new(next);
                    }
                    Ok(next) => eprintln!(
                        "{} now belongs to {}, still using the certificate of {}",
                        self.dir.display(),
                        next.identity,
                        loaded.credentials.identity
                    ),
                    Err(error) => eprintln!(
                        "still using the previous certificate, as {} is not valid: {error}",
                        self.dir.display()
                    ),
                }
            }
        }
        Arc::clone(&loaded.credentials)
    }

    fn peer(
        self: &Arc<Self>,
        session: &rustls::CommonState,
        server: Option<ServerName<'static>>,
    ) -> Result<Peer> {
        if session.alpn_protocol() != Some(self.protection.alpn()) {
            return Err(denied("the peer expects another protection"));
        }
        let chain = session.peer_certificates().unwrap_or_default().to_vec();
        let identity = identify(chain.first().ok_or_else(|| denied("no certificate"))?)?;
        Ok(Peer::Verified(Box::new(Verified {
            files: Arc::clone(self),
            identity,
            chain,
            server,
        })))
    }

    fn settle(&self, mut stream: TlsStream<TcpStream>) -> Stream {
        match self.protection {
            // Nothing else is in flight. The client waits for the greeting
            // before its first request, and no server speaks unasked.
            Protection::Handshake => Stream::Plain(match stream {
                TlsStream::Client(stream) => stream.into_inner().0,
                TlsStream::Server(stream) => stream.into_inner().0,
            }),
            Protection::Encrypted => {
                match &mut stream {
                    TlsStream::Client(stream) => {
                        stream.get_mut().1.set_buffer_limit(Some(TLS_BUFFER));
                    }
                    TlsStream::Server(stream) => {
                        stream.get_mut().1.set_buffer_limit(Some(TLS_BUFFER));
                    }
                }
                Stream::Encrypted(Box::new(stream))
            }
        }
    }
}

/// With the protocol number that both sides speak.
pub(crate) type Opened = (Stream, Peer, u8);

pub(crate) enum Stream {
    Plain(TcpStream),
    Encrypted(Box<TlsStream<TcpStream>>),
}

/// The other end of an open connection.
pub(crate) enum Peer {
    Trusted,
    Verified(Box<Verified>),
}

pub(crate) struct Verified {
    files: Arc<Files>,
    identity: Identity,
    chain: Vec<CertificateDer<'static>>,
    /// The name that a server had to prove. None for a client.
    server: Option<ServerName<'static>>,
}

impl Peer {
    pub(crate) fn identity(&self) -> Option<Identity> {
        match self {
            Self::Trusted => None,
            Self::Verified(peer) => Some(peer.identity),
        }
    }

    /// Whether this peer may send a request.
    pub(crate) fn check(&self, request: &MessagePacket) -> Result<()> {
        match self {
            Self::Trusted => Ok(()),
            Self::Verified(peer) => policy::check(peer.identity, request),
        }
    }

    /// Returns once the certificate expired or was revoked, or its authority
    /// is no longer trusted.
    pub(crate) async fn distrusted(&self) -> ThreeFsError {
        let Self::Verified(peer) = self else {
            return std::future::pending().await;
        };
        loop {
            tokio::time::sleep(peer.files.recheck).await;
            let current = peer.files.current();
            if let Err(error) = current.verify(&peer.chain, peer.server.as_ref(), UnixTime::now()) {
                return error;
            }
        }
    }
}

#[cfg(test)]
mod tests;
