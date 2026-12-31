//! Client sessions. They tell other services which clients are alive, and
//! bring configuration and labels to clients. The leader keeps them in
//! memory only, so a new one first has to hear from everyone again.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_proto::services::{ConfigInfo, ExtendSession, Label, Session, Sessions};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::{ManagerClient, Tags};

/// Time without contact after which a client counts as dead. This is long,
/// because others then discard what it had open.
pub const SESSION_TIMEOUT: Duration = Duration::from_secs(20 * 60);
/// Pause between two extensions.
pub const SESSION_INTERVAL: Duration = Duration::from_secs(10);
/// Time after a failover in which every reachable client reports again.
const SETTLE: Duration = Duration::from_secs(120);
const MAX_SESSIONS: usize = 100_000;
const MAX_FIELD_BYTES: usize = 256;
const BUDGET: Duration = Duration::from_secs(5);

struct Entry {
    session: ExtendSession,
    seen: u64,
}

#[derive(Default)]
struct Table {
    term: u64,
    since: u64,
    pruned: u64,
    entries: BTreeMap<String, Entry>,
}

#[derive(Default)]
pub(crate) struct SessionTable(Mutex<Table>);

fn micros(time: Duration) -> u64 {
    time.as_micros() as u64
}

impl Table {
    /// Forget everything that an earlier term of this manager knew.
    fn enter(&mut self, term: u64, now: u64) {
        if self.term != term {
            *self = Self {
                term,
                since: now,
                pruned: now,
                entries: BTreeMap::new(),
            };
        }
        // One pass over all sessions per interval, not per request.
        if now.saturating_sub(self.pruned) >= micros(SESSION_INTERVAL) {
            self.pruned = now;
            self.entries
                .retain(|_, entry| now.saturating_sub(entry.seen) < micros(SESSION_TIMEOUT));
        }
    }
}

impl SessionTable {
    /// The caller has checked that this manager leads in `term`.
    pub(crate) fn extend(&self, session: ExtendSession, term: u64, now: u64) -> Result<()> {
        let fields = [
            &session.client,
            &session.kind,
            &session.universal,
            &session.description,
        ];
        if session.client.is_empty() || fields.iter().any(|field| field.len() > MAX_FIELD_BYTES) {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "invalid session field",
            ));
        }
        let mut table = self.0.lock().unwrap();
        table.enter(term, now);
        let full = table.entries.len() >= MAX_SESSIONS;
        match table.entries.get(&session.client) {
            Some(known) if known.session.start > session.start => {
                return Err(ThreeFsError::new(
                    StatusCode::VersionMismatch,
                    "a later process uses this client ID",
                ));
            }
            None if full => {
                return Err(ThreeFsError::new(
                    StatusCode::Unavailable,
                    "too many client sessions",
                ));
            }
            _ => {}
        }
        let entry = Entry { session, seen: now };
        table.entries.insert(entry.session.client.clone(), entry);
        Ok(())
    }

    pub(crate) fn list(&self, term: u64, now: u64) -> Sessions {
        let mut table = self.0.lock().unwrap();
        table.enter(term, now);
        let sessions = table.entries.values().filter_map(|entry| {
            let idle_micros = now.saturating_sub(entry.seen);
            let session = &entry.session;
            (idle_micros < micros(SESSION_TIMEOUT)).then(|| Session {
                client: session.client.clone(),
                start: session.start,
                kind: session.kind.clone(),
                universal: session.universal.clone(),
                description: session.description.clone(),
                idle_micros,
            })
        });
        Sessions {
            complete: now.saturating_sub(table.since) >= micros(SETTLE),
            sessions: sessions.collect(),
        }
    }
}

pub(crate) fn labels(tags: &Tags) -> Vec<Label> {
    tags.iter()
        .map(|(key, value)| Label {
            key: key.clone(),
            value: value.clone(),
        })
        .collect()
}

#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Unique among running clients.
    pub client: String,
    /// Greater for a later process with the same client ID, for example its
    /// start time.
    pub start: u64,
    /// The kind of configuration to follow.
    pub kind: String,
    /// Stays the same across restarts. Operators attach labels to it.
    pub universal: String,
    pub description: String,
}

/// Keeps a client's session alive until dropped.
pub struct ClientSession {
    config: watch::Receiver<Option<ConfigInfo>>,
    tags: watch::Receiver<Tags>,
    problem: Arc<Mutex<Option<ThreeFsError>>>,
    task: JoinHandle<()>,
}

impl ClientSession {
    pub fn start(client: Arc<ManagerClient>, config: SessionConfig) -> Self {
        let (config_sender, config_receiver) = watch::channel(None::<ConfigInfo>);
        let (tag_sender, tags) = watch::channel(Tags::new());
        let problem = Arc::<Mutex<Option<ThreeFsError>>>::default();
        let task = tokio::spawn({
            let problem = Arc::clone(&problem);
            async move {
                loop {
                    let known = config_sender.borrow().as_ref().map_or(0, |c| c.version);
                    let request = ExtendSession {
                        cluster: client.cluster(),
                        client: config.client.clone(),
                        start: config.start,
                        kind: config.kind.clone(),
                        universal: config.universal.clone(),
                        description: config.description.clone(),
                        config_version: known,
                    };
                    let result = client.call(&request, BUDGET).await;
                    let failed = result.is_err();
                    match result {
                        Ok(reply) => {
                            if reply.config.is_some() {
                                config_sender.send_replace(reply.config);
                            }
                            let next: Tags =
                                reply.labels.into_iter().map(|l| (l.key, l.value)).collect();
                            tag_sender.send_if_modified(|tags| {
                                let changed = *tags != next;
                                *tags = next;
                                changed
                            });
                            *problem.lock().unwrap() = None;
                        }
                        Err(error) => *problem.lock().unwrap() = Some(error),
                    }
                    let pause = if failed { 10 } else { 1 };
                    tokio::time::sleep(SESSION_INTERVAL / pause).await;
                }
            }
        });
        Self {
            config: config_receiver,
            tags,
            problem,
            task,
        }
    }

    /// Follow the configuration. None until there is one.
    #[must_use]
    pub fn config(&self) -> watch::Receiver<Option<ConfigInfo>> {
        self.config.clone()
    }

    #[must_use]
    pub fn tags(&self) -> watch::Receiver<Tags> {
        self.tags.clone()
    }

    /// Why the last extension failed, if it did.
    #[must_use]
    pub fn problem(&self) -> Option<ThreeFsError> {
        self.problem.lock().unwrap().clone()
    }
}

impl Drop for ClientSession {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(start: u64) -> ExtendSession {
        ExtendSession {
            cluster: 1,
            client: "c".into(),
            start,
            kind: "client".into(),
            universal: "host".into(),
            description: String::new(),
            config_version: 0,
        }
    }

    #[test]
    fn a_new_leader_does_not_claim_to_know_all_clients() -> Result<()> {
        let table = SessionTable::default();
        table.extend(session(5), 1, 100)?;
        let stale = table.extend(session(4), 1, 101).unwrap_err();
        assert_eq!(stale.code(), StatusCode::VersionMismatch);
        let settled = 100 + micros(SETTLE);
        assert!(!table.list(1, settled - 1).complete);
        let list = table.list(1, settled);
        assert!(list.complete && list.sessions.len() == 1);
        // Leading again later starts over.
        let list = table.list(3, settled + 1);
        assert!(!list.complete && list.sessions.is_empty());
        table.extend(session(4), 3, settled + 2)?;
        let dead = settled + 2 + micros(SESSION_TIMEOUT);
        assert_eq!(table.list(3, dead - 1).sessions.len(), 1);
        assert!(table.list(3, dead).sessions.is_empty());
        Ok(())
    }
}
