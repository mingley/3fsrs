//! Finds the management leader and follows it through failovers.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_net::Security;
use threefs_proto::services::{
    Authorized, ChangeManager, ConfigInfo, ExportState, GetChallenge, GetConfig, GetGroup,
    GetManagers, GetRoutingChanges, GetRoutingInfo, GroupView, ImportState, Managers, Mutate,
    ReplaceGroup, RpcRequest, SetConfig,
};
use tokio::time::Instant;

use crate::auth::is_admin;
use crate::relay::decode_changes;
use crate::server::{Link, within};
use crate::{AdminSecret, Command, NOT_LEADER, RoutingInfo, decode_snapshot};

const ATTEMPT: Duration = Duration::from_secs(2);
/// For the whole state, which takes long to send and to write.
const BULK_ATTEMPT: Duration = Duration::from_secs(60);
const PAUSE: Duration = Duration::from_millis(50);

struct Known {
    links: BTreeMap<String, Arc<Link>>,
    /// Addresses to try, best guess first.
    order: Vec<String>,
    /// Why the latest manager did not answer.
    failure: Option<ThreeFsError>,
}

/// Cheap to share behind an `Arc`. All calls reuse one stream per manager.
pub struct ManagerClient {
    local: NodeId,
    cluster: u64,
    seeds: Vec<String>,
    secret: Option<AdminSecret>,
    security: Security,
    known: Mutex<Known>,
    /// Newest routing table received, with its checksum.
    latest: Mutex<Option<(Arc<RoutingInfo>, u32)>>,
}

/// A failure before the leader can have acted on the request.
fn harmless(error: &ThreeFsError) -> bool {
    error.code() == StatusCode::Unavailable && error.message() == NOT_LEADER
}

fn retryable(error: &ThreeFsError) -> bool {
    matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut)
}

impl ManagerClient {
    /// `managers` are addresses of any members. The client learns the others.
    pub fn new(local: NodeId, cluster: u64, managers: Vec<String>) -> Result<Self> {
        if managers.is_empty() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "no manager address",
            ));
        }
        Ok(Self {
            local,
            cluster,
            known: Mutex::new(Known {
                links: BTreeMap::new(),
                order: managers.clone(),
                failure: None,
            }),
            latest: Mutex::default(),
            seeds: managers,
            secret: None,
            security: Security::trusted_network(),
        })
    }

    /// Connect with this certificate, and only to managers that have one. Set
    /// this before the first call.
    #[must_use]
    pub fn with_security(mut self, security: Security) -> Self {
        self.security = security;
        self
    }

    /// Prove administrative requests with this secret.
    #[must_use]
    pub fn with_secret(mut self, secret: AdminSecret) -> Self {
        self.secret = Some(secret);
        self
    }

    /// Learn the cluster ID from the first manager that answers. A storage
    /// node should have it configured instead, to notice a wrong address.
    pub async fn discover(
        security: Security,
        local: NodeId,
        managers: Vec<String>,
        budget: Duration,
    ) -> Result<Self> {
        let mut client = Self::new(local, 0, managers)?.with_security(security);
        client.cluster = client.managers(budget).await?.cluster;
        Ok(client)
    }

    pub fn cluster(&self) -> u64 {
        self.cluster
    }

    fn link(&self, addr: &str) -> Arc<Link> {
        let mut known = self.known.lock().unwrap();
        let link = known.links.entry(addr.to_owned()).or_insert_with(|| {
            let security = self.security.clone();
            Arc::new(Link::new(security, self.local, None, addr.to_owned()))
        });
        Arc::clone(link)
    }

    async fn ask<R: RpcRequest>(
        &self,
        addr: &str,
        request: &R,
        budget: Duration,
    ) -> Result<R::Response> {
        let link = self.link(addr);
        let packet = request.encode_request_for(link.protocol(budget).await?, 1)?;
        if let Some(secret) = &self.secret
            && is_admin(R::METHOD_ID)
        {
            let ask = GetChallenge {
                cluster: self.cluster,
            };
            let challenge = link.call(ask.encode_request(1)?, budget).await;
            // The request itself was not sent yet, so any failure is harmless.
            let challenge = challenge.map_err(|error| match retryable(&error) {
                true => ThreeFsError::new(StatusCode::Unavailable, NOT_LEADER),
                false => error,
            })?;
            let nonce = GetChallenge::decode_response(1, &challenge)?.nonce;
            let body = packet.payload.bytes().clone();
            let ask = secret.authorize(self.cluster, nonce, R::METHOD_ID, body)?;
            let reply = link.call(ask.encode_request(1)?, budget).await?;
            let body = Authorized::decode_response(1, &reply)?.body;
            return R::decode_response(1, &packet.response(body));
        }
        let reply = link.call(packet, budget).await?;
        R::decode_response(1, &reply)
    }

    /// Ask everyone who leads, and prefer the answer with the latest term.
    async fn survey(&self) -> Option<Managers> {
        let order = self.known.lock().unwrap().order.clone();
        let mut best: Option<Managers> = None;
        let mut silent = Vec::new();
        for addr in order {
            // Includes a cluster ID of zero while discovering it.
            let managers = match self.ask(&addr, &GetManagers {}, ATTEMPT / 4).await {
                Ok(managers) => managers,
                Err(error) => {
                    self.known.lock().unwrap().failure = Some(error);
                    silent.push(addr);
                    continue;
                }
            };
            if self.cluster != 0 && managers.cluster != self.cluster {
                continue;
            }
            let newer = best.as_ref().is_none_or(|best| {
                (managers.leader.is_some(), managers.term) > (best.leader.is_some(), best.term)
            });
            if newer {
                best = Some(managers);
            }
        }
        let managers = best?;
        let leader = managers.leader;
        let mut order: Vec<_> = managers
            .members
            .iter()
            .filter(|member| Some(member.node) == leader)
            .chain(
                managers
                    .members
                    .iter()
                    .filter(|member| Some(member.node) != leader),
            )
            .map(|member| member.addr.clone())
            .collect();
        for seed in &self.seeds {
            if !order.contains(seed) {
                order.push(seed.clone());
            }
        }
        // The others name a lost leader until they have a new one. Any of them
        // refuses a request at once, while the lost one would use up its time.
        order.sort_by_key(|addr| silent.contains(addr));
        let mut known = self.known.lock().unwrap();
        known.links.retain(|addr, _| order.contains(addr));
        known.order = order;
        Some(managers)
    }

    /// The managers as one of them knows them, not necessarily the leader.
    pub async fn managers(&self, budget: Duration) -> Result<Managers> {
        let answer = within(budget, async {
            loop {
                if let Some(managers) = self.survey().await {
                    return Ok(managers);
                }
                tokio::time::sleep(PAUSE).await;
            }
        });
        answer.await.map_err(|error| {
            let known = self.known.lock().unwrap();
            // Says more than that the time is up, such as a bad certificate.
            known.failure.clone().unwrap_or(error)
        })
    }

    /// Send to the leader, and again while the outcome is a failover. Only
    /// for requests that may be repeated.
    pub async fn call<R: RpcRequest>(&self, request: &R, budget: Duration) -> Result<R::Response> {
        self.attempt(request, budget, ATTEMPT).await.0
    }

    /// Also returns whether an earlier attempt may have taken effect.
    async fn attempt<R: RpcRequest>(
        &self,
        request: &R,
        budget: Duration,
        each: Duration,
    ) -> (Result<R::Response>, bool) {
        let deadline = Instant::now() + budget;
        let mut uncertain = false;
        loop {
            let addr = self.known.lock().unwrap().order[0].clone();
            let left = deadline.saturating_duration_since(Instant::now());
            let error = match self.ask(&addr, request, left.min(each)).await {
                Err(error) if retryable(&error) => error,
                result => return (result, uncertain),
            };
            uncertain |= !harmless(&error);
            let left = deadline.saturating_duration_since(Instant::now());
            if left <= PAUSE {
                return (Err(error), uncertain);
            }
            tokio::time::sleep(PAUSE).await;
            let _ = tokio::time::timeout(left - PAUSE, self.survey()).await;
        }
    }

    /// The current routing table, or None if `known` is still current. This
    /// client keeps the latest table, so that it can ask for changes only.
    pub async fn routing(
        &self,
        known: RoutingInfoVersion,
        budget: Duration,
    ) -> Result<Option<Arc<RoutingInfo>>> {
        let held = self.latest.lock().expect("client poisoned").clone();
        let mut held = held.filter(|(routing, _)| routing.version >= known);
        let mut request = GetRoutingChanges {
            cluster: self.cluster,
            known_version: known,
            checksum: 0,
        };
        if let Some((routing, checksum)) = &held {
            (request.known_version, request.checksum) = (routing.version, *checksum);
        }
        let reply = match self.call(&request, budget).await {
            // New managers know less than this client, but the caller may
            // still accept their table.
            Err(error)
                if error.code() == StatusCode::VersionMismatch && request.known_version > known =>
            {
                *self.latest.lock().expect("client poisoned") = None;
                held = None;
                (request.known_version, request.checksum) = (known, 0);
                self.call(&request, budget).await?
            }
            // A manager of an older build. With certificates, it may instead
            // say that nobody is allowed to call what it does not know.
            Err(error)
                if matches!(
                    error.code(),
                    StatusCode::Unimplemented | StatusCode::PermissionDenied
                ) =>
            {
                return self.whole_routing(known, budget).await;
            }
            reply => reply?,
        };
        let mismatch = || {
            let message = "inconsistent routing reply";
            ThreeFsError::new(StatusCode::VersionMismatch, message)
        };
        if reply.snapshot.is_empty() {
            if reply.version != request.known_version {
                return Err(mismatch());
            }
            return Ok(held
                .filter(|(routing, _)| routing.version > known)
                .map(|(routing, _)| routing));
        }
        let routing = match held {
            Some((routing, _)) if reply.base == routing.version => {
                let mut routing = (*routing).clone();
                decode_changes(&reply.snapshot)?.apply(&mut routing)?;
                routing
            }
            _ if reply.base == RoutingInfoVersion(0) => decode_snapshot(&reply.snapshot)?,
            _ => return Err(mismatch()),
        };
        if routing.version != reply.version {
            return Err(mismatch());
        }
        let routing = Arc::new(routing);
        let mut latest = self.latest.lock().expect("client poisoned");
        if latest
            .as_ref()
            .is_none_or(|(old, _)| old.version <= routing.version)
        {
            *latest = Some((Arc::clone(&routing), reply.checksum));
        }
        Ok(Some(routing))
    }

    async fn whole_routing(
        &self,
        known: RoutingInfoVersion,
        budget: Duration,
    ) -> Result<Option<Arc<RoutingInfo>>> {
        let request = GetRoutingInfo {
            cluster: self.cluster,
            known_version: known,
        };
        let reply = self.call(&request, budget).await?;
        if reply.snapshot.is_empty() {
            return Ok(None);
        }
        let routing = decode_snapshot(&reply.snapshot)?;
        if routing.version != reply.version {
            let message = "inconsistent routing reply";
            return Err(ThreeFsError::new(StatusCode::VersionMismatch, message));
        }
        Ok(Some(Arc::new(routing)))
    }

    /// Apply a routing command exactly once. `TimedOut` means that it may or
    /// may not have been applied, so read the routing table to find out.
    pub async fn apply(&self, command: &Command, budget: Duration) -> Result<RoutingInfoVersion> {
        let deadline = Instant::now() + budget;
        let command =
            Bytes::from(serde_json::to_vec(command).map_err(|error| {
                ThreeFsError::new(StatusCode::InvalidArgument, error.to_string())
            })?);
        let mut version = RoutingInfoVersion(0);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if let Some(routing) = self.routing(version, left).await? {
                version = routing.version;
            }
            let request = Mutate {
                cluster: self.cluster,
                expected: Some(version),
                command: command.clone(),
            };
            let left = deadline.saturating_duration_since(Instant::now());
            match self.attempt(&request, left, ATTEMPT).await {
                (Ok(revision), _) => return Ok(revision.version),
                (Err(error), true) if error.code() == StatusCode::VersionMismatch => {
                    return Err(ThreeFsError::new(
                        StatusCode::TimedOut,
                        "routing changed during a failover, the command may be part of it",
                    ));
                }
                // Someone else changed the table first, so nothing happened.
                (Err(error), false)
                    if error.code() == StatusCode::VersionMismatch && Instant::now() < deadline => {
                }
                (Err(error), _) => return Err(error),
            }
        }
    }

    /// Publish the configuration version after `current`. Unlike a plain
    /// retry, this recognizes its own earlier attempt after a failover.
    pub async fn set_config(
        &self,
        kind: &str,
        current: u64,
        content: String,
        description: String,
        budget: Duration,
    ) -> Result<u64> {
        let request = SetConfig {
            cluster: self.cluster,
            kind: kind.to_owned(),
            current,
            content,
            description,
        };
        let result = match self.attempt(&request, budget, ATTEMPT).await {
            (Err(error), true) if error.code() == StatusCode::VersionMismatch => {
                let next = current.saturating_add(1);
                let get = GetConfig {
                    cluster: self.cluster,
                    kind: kind.to_owned(),
                    version: Some(next),
                    known: 0,
                };
                let ours = ConfigInfo {
                    version: next,
                    content: request.content.clone(),
                    description: request.description.clone(),
                };
                if self.call(&get, ATTEMPT).await?.config == Some(ours) {
                    return Ok(next);
                }
                Err(error)
            }
            (result, _) => result,
        };
        Ok(result?.version)
    }

    /// Who leads a group of servers. This is never older than a change that
    /// was confirmed before the call.
    pub async fn group(&self, group: u64, budget: Duration) -> Result<Option<GroupView>> {
        let request = GetGroup {
            cluster: self.cluster,
            group,
        };
        Ok(self.call(&request, budget).await?.view)
    }

    /// Replace the view of a group whose current epoch is one less, or none
    /// for epoch 1. False means that the epoch had moved, possibly by an
    /// earlier attempt of this call, so read the group to find out. After
    /// `TimedOut` the outcome is unknown. Any other error had no effect.
    pub async fn replace_group(
        &self,
        group: u64,
        view: GroupView,
        budget: Duration,
    ) -> Result<bool> {
        let request = ReplaceGroup {
            cluster: self.cluster,
            group,
            view,
        };
        match self.attempt(&request, budget, ATTEMPT).await {
            (Ok(reply), _) => Ok(reply.replaced),
            // A lost connection does not say what the leader did.
            (Err(error), uncertain) if uncertain || (retryable(&error) && !harmless(&error)) => {
                Err(ThreeFsError::new(
                    StatusCode::TimedOut,
                    format!("the group may have changed: {error}"),
                ))
            }
            (Err(error), _) => Err(error),
        }
    }

    /// Everything that the managers know, as JSON.
    pub async fn export(&self, budget: Duration) -> Result<Bytes> {
        let request = ExportState {
            cluster: self.cluster,
        };
        Ok(self.attempt(&request, budget, BULK_ATTEMPT).await.0?.state)
    }

    /// Give new managers the state of older ones. After `TimedOut` the routing
    /// table shows whether it happened.
    pub async fn import(&self, state: Bytes, budget: Duration) -> Result<RoutingInfoVersion> {
        let request = ImportState {
            cluster: self.cluster,
            state,
        };
        match self.attempt(&request, budget, BULK_ATTEMPT).await {
            (Ok(revision), _) => Ok(revision.version),
            (Err(error), true) => Err(ThreeFsError::new(
                StatusCode::TimedOut,
                format!("the import may have happened: {error}"),
            )),
            (Err(error), false) => Err(error),
        }
    }

    pub async fn change_manager(
        &self,
        node: NodeId,
        member: Option<threefs_proto::services::Manager>,
        budget: Duration,
    ) -> Result<Managers> {
        let request = ChangeManager {
            cluster: self.cluster,
            node,
            member,
        };
        match self.attempt(&request, budget, ATTEMPT).await {
            // An earlier attempt had already removed it.
            (Err(error), true)
                if request.member.is_none() && error.code() == StatusCode::NotFound =>
            {
                self.managers(ATTEMPT).await
            }
            (result, _) => result,
        }
    }
}
