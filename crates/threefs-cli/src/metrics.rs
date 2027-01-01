//! Every process that keeps running shows its numbers on the address in
//! `THREEFS_METRICS_ADDR`. See docs/MONITORING.md for the whole list.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use threefs_core::{PublicTargetState, Result, StatusCode, ThreeFsError};
use threefs_meta::{KvStatus, MetaRole, MetaStatus};
use threefs_mgmtd::{Chain, RoutingInfo, Status};
use threefs_net::Security;
use threefs_net::metrics::{Exposition, Kind, MetricsServer};
use threefs_proto::ServiceId;
use threefs_proto::services::method_name;
use threefs_storage::{TargetStatus, peer_method_name};

use Kind::{Counter, Gauge};

const ADDRESS: &str = "THREEFS_METRICS_ADDR";

fn name(service: ServiceId, method: u16) -> Option<&'static str> {
    method_name(service, method).or_else(|| match service {
        ServiceId::Storage => peer_method_name(method),
        _ => None,
    })
}

/// Serve metrics if the environment asks for it, until the result is dropped.
/// `collect` adds what this kind of process knows about itself.
pub async fn serve(
    security: &Security,
    collect: impl Fn(&mut Exposition) + Send + Sync + 'static,
) -> Result<Option<MetricsServer>> {
    let Some(addr) = std::env::var_os(ADDRESS).filter(|addr| !addr.is_empty()) else {
        return Ok(None);
    };
    let addr = addr.to_string_lossy();
    let wrong = |reason: &str| {
        let message = format!("{ADDRESS}={addr}: {reason}");
        ThreeFsError::new(StatusCode::InvalidArgument, message)
    };
    let addr: SocketAddr = addr
        .parse()
        .map_err(|_| wrong("expected a numeric address with a port"))?;
    let server = MetricsServer::bind(addr, security, name, collect)
        .await
        .map_err(|error| ThreeFsError::new(error.code(), wrong(error.message()).message()))?;
    eprintln!("metrics on {}", server.local_addr());
    Ok(Some(server))
}

fn copies(routing: &RoutingInfo, chain: &Chain) -> usize {
    let serving = |id| {
        let target = routing.targets.get(id);
        target.is_some_and(|target| target.public == PublicTargetState::Serving)
    };
    chain.targets.iter().filter(|id| serving(id)).count()
}

/// Count each item under one of these states, which all appear.
fn states<const N: usize>(
    out: &mut Exposition,
    names: [&str; N],
    items: impl Iterator<Item = &'static str>,
) {
    let mut counts = [0_u64; N];
    for item in items {
        let at = names.iter().position(|name| *name == item);
        counts[at.expect("a listed state")] += 1;
    }
    for (name, count) in names.iter().zip(counts) {
        out.sample(&[("state", name)], count);
    }
}

/// What one manager knows. Only the leader describes the cluster, as the
/// others can be behind, and so that sums over all managers are right.
pub fn manager(out: &mut Exposition, status: &Status, routing: &RoutingInfo) {
    out.metric(
        "threefs_manager_leader",
        Gauge,
        "1 on the manager that leads and serves.",
        u8::from(status.active),
    );
    out.metric(
        "threefs_manager_term",
        Gauge,
        "Current term. Each election starts a new one.",
        status.term,
    );
    out.metric(
        "threefs_manager_commit_index",
        Gauge,
        "Last log entry known to be on a majority of managers.",
        status.commit,
    );
    out.metric(
        "threefs_manager_waiting_requests",
        Gauge,
        "Requests whose command is not committed yet. Only a leader has any.",
        status.waiting,
    );
    if !status.active {
        return;
    }
    out.metric(
        "threefs_cluster_routing_version",
        Gauge,
        "Version of the routing table. Every change of a node, target or chain adds one.",
        routing.version.get(),
    );
    out.family(
        "threefs_cluster_nodes",
        Gauge,
        "Storage nodes by state. A disabled node counts as disabled only.",
    );
    let nodes = routing.nodes.values().map(|node| match node.online {
        _ if node.disabled => "disabled",
        true => "online",
        false => "offline",
    });
    states(out, ["online", "offline", "disabled"], nodes);
    out.family(
        "threefs_cluster_targets",
        Gauge,
        "Storage targets by state. The unused ones belong to no chain.",
    );
    let targets = routing
        .targets
        .values()
        .map(|target| match (target.chain, target.public) {
            (None, _) => "unused",
            (_, PublicTargetState::Serving) => "serving",
            (_, PublicTargetState::Syncing) => "syncing",
            (_, PublicTargetState::Waiting) => "waiting",
            (_, PublicTargetState::LastSrv) => "last_serving",
            (_, PublicTargetState::Offline) => "offline",
        });
    let all = [
        "serving",
        "syncing",
        "waiting",
        "last_serving",
        "offline",
        "unused",
    ];
    states(out, all, targets);
    out.family(
        "threefs_cluster_chains",
        Gauge,
        "Chains by the number of targets that serve: all, some but at least two, one of several, none.",
    );
    let chains =
        routing.chains.values().map(
            |chain| match (copies(routing, chain), chain.targets.len()) {
                (0, _) => "unavailable",
                (serving, all) if serving == all => "complete",
                (1, _) => "single_copy",
                _ => "degraded",
            },
        );
    let all = ["complete", "degraded", "single_copy", "unavailable"];
    states(out, all, chains);
    out.metric(
        "threefs_cluster_recovering_chains",
        Gauge,
        "Chains that wait for their disks after the managers started from an export.",
        routing.recovering.len(),
    );
    let faulty = routing.targets.values().filter(|t| t.fault.is_some());
    out.metric(
        "threefs_cluster_target_faults",
        Gauge,
        "Targets whose disk the managers refuse, see threefs mgmtd show.",
        faulty.count(),
    );
}

/// The targets of a storage server, as of half a second ago at most.
pub fn storage(out: &mut Exposition, targets: &[TargetStatus]) {
    type Read = fn(&TargetStatus) -> Option<u64>;
    const P: &str = "threefs_storage_target";
    out.family(
        &format!("{P}_chain_version"),
        Gauge,
        "Version of the chain that the target takes part in.",
    );
    for target in targets {
        if let Some((chain, version)) = target.epoch {
            let (id, chain) = (target.target.get().to_string(), chain.get().to_string());
            out.sample(&[("target", &id), ("chain", &chain)], version.get());
        }
    }
    #[rustfmt::skip]
    let numbers: [(&str, Kind, &str, Read); 17] = [
        (
            "serves_reads",
            Gauge,
            "1 if the target serves reads.",
            |t| Some(t.reads.into()),
        ),
        (
            "serves_writes",
            Gauge,
            "1 if the target is the head of its chain and takes writes.",
            |t| Some(t.writes.into()),
        ),
        (
            "full",
            Gauge,
            "1 if the head refuses new data because a replica is full.",
            |t| Some(t.full.into()),
        ),
        (
            "trouble",
            Gauge,
            "1 if something keeps the target from serving completely. Standard error says what.",
            |t| Some(t.trouble.is_some().into()),
        ),
        (
            "waits_for_operator",
            Gauge,
            "1 if the target failed and will not return by itself.",
            |t| Some(t.waiting.into()),
        ),
        (
            "returns_total",
            Counter,
            "How often the target came back without a restart of its server.",
            |t| Some(t.returns),
        ),
        (
            "capacity_bytes",
            Gauge,
            "Room for chunks as formatted. The file system may have less.",
            |t| t.usage.map(|u| u.capacity),
        ),
        (
            "free_bytes",
            Gauge,
            "Room for more chunks as formatted.",
            |t| t.usage.map(|u| u.free),
        ),
        ("used_bytes", Gauge, "Bytes taken by chunks.", |t| {
            t.usage.map(|u| u.used)
        }),
        ("log_bytes", Gauge, "Size of the metadata log.", |t| {
            t.usage.map(|u| u.log)
        }),
        (
            "damaged_chunks_total",
            Counter,
            "Chunks found damaged.",
            |t| Some(t.chunks.damaged),
        ),
        (
            "repaired_chunks_total",
            Counter,
            "Damaged chunks restored from another replica.",
            |t| Some(t.chunks.repaired),
        ),
        (
            "unrepaired_chunks",
            Gauge,
            "Damaged chunks that could not be restored yet.",
            |t| Some(t.chunks.open),
        ),
        (
            "scrubbed_chunks_total",
            Counter,
            "Chunks read to look for damage.",
            |t| Some(t.chunks.scrubbed),
        ),
        (
            "scrub_passes_total",
            Counter,
            "How often that covered all chunks.",
            |t| Some(t.chunks.passes),
        ),
        (
            "tombstones",
            Gauge,
            "Records of removed chunks, 4 KiB each.",
            |t| Some(t.chunks.tombstones),
        ),
        (
            "forgotten_tombstones_total",
            Counter,
            "Records of removed chunks erased.",
            |t| Some(t.chunks.forgotten),
        ),
    ];
    for (name, kind, help, read) in numbers {
        out.family(&format!("{P}_{name}"), kind, help);
        for target in targets {
            if let Some(value) = read(target) {
                out.sample(&[("target", &target.target.get().to_string())], value);
            }
        }
    }
}

/// `copy` is missing while the server has no usable one.
pub fn metadata(out: &mut Exposition, status: &MetaStatus, copy: Option<KvStatus>) {
    out.family(
        "threefs_meta_role",
        Gauge,
        "1 for the current role. Without one, the server answers nothing.",
    );
    for (name, role) in [
        ("primary", MetaRole::Primary),
        ("backup", MetaRole::Backup),
        ("none", MetaRole::None),
    ] {
        out.sample(&[("role", name)], u8::from(status.role == role));
    }
    let done = &status.collected;
    let error = done.error.is_some();
    #[rustfmt::skip]
    let numbers = [
        ("cleanup_rounds_total", Counter, status.rounds, "Rounds of background work, which only the primary does."),
        ("cleanup_failed_rounds_total", Counter, status.failed_rounds, "Rounds that could not look for work."),
        ("cleanup_failures_total", Counter, done.failed, "Removals put off after an error."),
        ("cleanup_incomplete", Gauge, error.into(), "1 if the last round met an error."),
        ("removed_inodes_total", Counter, done.inodes, "Inodes without links removed, with the chunks of files."),
        ("removed_directories_total", Counter, done.directories, "Directories removed for good."),
        ("ended_sessions_total", Counter, done.sessions, "Sessions of lost clients ended."),
        ("forgotten_requests_total", Counter, done.requests, "Records of old requests removed."),
        ("unlinked_files_in_use", Gauge, done.in_use, "Unlinked files that a client may still have open."),
    ];
    for (name, kind, value, help) in numbers {
        out.metric(&format!("threefs_meta_{name}"), kind, help, value);
    }
    let Some(copy) = copy else { return };
    #[rustfmt::skip]
    let numbers = [
        ("epoch", Gauge, copy.epoch, "Goes up with each new primary. 0 without replication."),
        ("applied_position", Gauge, copy.applied, "Last commit in this copy. A backup is behind by the difference to the primary."),
        ("confirmed_position", Gauge, copy.confirmed, "Last commit that this server knows to survive. A backup learns it only when it answers reads."),
        ("conflicts_total", Counter, copy.conflicts, "Transactions that failed because of another one. Most are tried again."),
        ("memory_bytes", Gauge, copy.memory_bytes, "Memory of the tables, without the cache of file blocks."),
        ("cold_partitions", Gauge, copy.cold_partitions as u64, "Partitions that are only partly in memory."),
        ("files", Gauge, copy.files as u64, "Sorted files of the current snapshot."),
        ("file_bytes", Gauge, copy.file_bytes, "Size of these files."),
    ];
    for (name, kind, value, help) in numbers {
        out.metric(&format!("threefs_meta_{name}"), kind, help, value);
    }
}

/// A number that a pass of a background worker reports.
pub struct Number {
    pub name: &'static str,
    /// Counters add up over passes. A gauge describes the last one.
    pub kind: Kind,
    pub help: &'static str,
    pub value: u64,
}

#[derive(Default)]
struct Pass {
    /// Passes that finished, that left work after errors, and that failed.
    results: [u64; 3],
    seconds: Option<f64>,
    last_success: Option<f64>,
    numbers: BTreeMap<&'static str, Number>,
}

/// The passes of a background worker, by kind.
pub struct Passes {
    /// Names of metrics start with this.
    prefix: &'static str,
    passes: Mutex<BTreeMap<&'static str, Pass>>,
}

impl Passes {
    pub fn new(prefix: &'static str) -> Self {
        Self {
            prefix,
            passes: Mutex::default(),
        }
    }

    /// A pass came to its end, maybe with errors on the way.
    /// `took` is left out if it is not known for this pass alone.
    pub fn finished(
        &self,
        pass: &'static str,
        took: Option<Duration>,
        numbers: Vec<Number>,
        clean: bool,
    ) {
        let mut passes = self.passes.lock().unwrap();
        let pass = passes.entry(pass).or_default();
        pass.results[usize::from(!clean)] += 1;
        if let Some(took) = took {
            pass.seconds = Some(took.as_secs_f64());
        }
        if clean {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            pass.last_success = now.ok().map(|time| time.as_secs_f64());
        }
        for mut number in numbers {
            if number.kind == Counter
                && let Some(before) = pass.numbers.get(number.name)
            {
                number.value += before.value;
            }
            pass.numbers.insert(number.name, number);
        }
    }

    /// A pass could not do anything.
    pub fn failed(&self, pass: &'static str) {
        let mut passes = self.passes.lock().unwrap();
        passes.entry(pass).or_default().results[2] += 1;
    }

    pub fn write(&self, out: &mut Exposition) {
        let passes = self.passes.lock().unwrap();
        let prefix = self.prefix;
        out.family(
            &format!("{prefix}_passes_total"),
            Counter,
            "Passes by result. Incomplete ones left work after errors, failed ones did nothing.",
        );
        for (name, pass) in &*passes {
            for (result, count) in ["complete", "incomplete", "failed"]
                .iter()
                .zip(pass.results)
            {
                out.sample(&[("pass", name), ("result", result)], count);
            }
        }
        out.family(
            &format!("{prefix}_last_pass_duration_seconds"),
            Gauge,
            "How long the last pass took that did not fail.",
        );
        for (name, pass) in &*passes {
            if let Some(seconds) = pass.seconds {
                out.sample(&[("pass", name)], seconds);
            }
        }
        out.family(
            &format!("{prefix}_last_complete_pass_timestamp_seconds"),
            Gauge,
            "End of the last complete pass since the Unix epoch. Missing before the first.",
        );
        for (name, pass) in &*passes {
            if let Some(time) = pass.last_success {
                out.sample(&[("pass", name)], time);
            }
        }
        let mut families: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (pass, known) in &*passes {
            for number in known.numbers.values() {
                families
                    .entry(number.name)
                    .or_default()
                    .push((pass, number));
            }
        }
        for (name, samples) in families {
            let Number { kind, help, .. } = samples[0].1;
            let end = if *kind == Counter { "_total" } else { "" };
            out.family(&format!("{prefix}_{name}{end}"), *kind, help);
            for (pass, number) in samples {
                out.sample(&[("pass", pass)], number.value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use threefs_core::{
        ChainId, ChainVersion, LocalTargetState, NodeId, RoutingInfoVersion, TargetId,
    };
    use threefs_mgmtd::consensus::Membership;
    use threefs_mgmtd::{Node, Target};

    use super::*;

    fn text(write: impl FnOnce(&mut Exposition)) -> String {
        let mut out = Exposition::default();
        write(&mut out);
        out.finish()
    }

    fn expect(text: &str, lines: &[&str]) {
        for line in lines {
            assert!(text.lines().any(|l| l == *line), "{line} is not in\n{text}");
        }
    }

    #[test]
    fn a_metadata_server_without_a_copy_shows_no_position() {
        let status = MetaStatus::default();
        let none = text(|out| metadata(out, &status, None));
        expect(&none, &["threefs_meta_role{role=\"none\"} 1"]);
        assert!(!none.contains("position"));
        let copy = KvStatus {
            applied: 9,
            confirmed: 8,
            conflicts: 2,
            ..KvStatus::default()
        };
        let some = text(|out| metadata(out, &status, Some(copy)));
        expect(
            &some,
            &[
                "threefs_meta_applied_position 9",
                "threefs_meta_confirmed_position 8",
                "threefs_meta_conflicts_total 2",
            ],
        );
    }

    #[test]
    fn the_leader_describes_the_cluster() {
        use PublicTargetState::{LastSrv, Offline, Serving, Syncing};
        let mut routing = RoutingInfo {
            version: RoutingInfoVersion(9),
            ..RoutingInfo::default()
        };
        for (id, online, disabled) in [(1, true, false), (2, false, false), (3, true, true)] {
            let node = Node {
                online,
                disabled,
                ..Node::default()
            };
            routing.nodes.insert(NodeId(id), node);
        }
        let chains = [
            &[Serving, Serving][..],
            &[Serving, Serving, Syncing],
            &[Serving, Offline],
            &[LastSrv, Offline],
            &[Serving],
            &[],
        ];
        let mut targets = (1..).map(TargetId);
        for (id, states) in (1..).map(ChainId).zip(chains) {
            let mut members = Vec::new();
            for (state, target) in states.iter().zip(&mut targets) {
                members.push(target);
                let info = Target {
                    node: NodeId(1),
                    chain: Some(id),
                    public: *state,
                    local: LocalTargetState::Online,
                    disabled: false,
                    enabled: Default::default(),
                    disk: String::new(),
                    fault: None,
                };
                routing.targets.insert(target, info);
            }
            let chain = Chain {
                version: ChainVersion(1),
                targets: members,
                preferred: Vec::new(),
            };
            routing.chains.insert(id, chain);
        }
        let first = routing.targets.get_mut(&TargetId(1)).unwrap();
        first.fault = Some(threefs_mgmtd::Fault::Missing);
        let mut status = Status {
            cluster: 1,
            node: NodeId(1),
            term: 5,
            leader: None,
            active: true,
            waiting: 3,
            commit: 77,
            membership: Arc::new(Membership::default()),
        };
        let leader = text(|out| manager(out, &status, &routing));
        expect(
            &leader,
            &[
                "threefs_manager_leader 1",
                "threefs_manager_term 5",
                "threefs_manager_commit_index 77",
                "threefs_manager_waiting_requests 3",
                "threefs_cluster_routing_version 9",
                "threefs_cluster_nodes{state=\"online\"} 1",
                "threefs_cluster_nodes{state=\"offline\"} 1",
                "threefs_cluster_nodes{state=\"disabled\"} 1",
                "threefs_cluster_targets{state=\"serving\"} 6",
                "threefs_cluster_targets{state=\"last_serving\"} 1",
                "threefs_cluster_targets{state=\"unused\"} 0",
                "threefs_cluster_chains{state=\"complete\"} 2",
                "threefs_cluster_chains{state=\"degraded\"} 1",
                "threefs_cluster_chains{state=\"single_copy\"} 1",
                "threefs_cluster_chains{state=\"unavailable\"} 2",
                "threefs_cluster_target_faults 1",
            ],
        );
        status.active = false;
        let other = text(|out| manager(out, &status, &routing));
        expect(&other, &["threefs_manager_leader 0"]);
        assert!(!other.contains("threefs_cluster"));
    }

    #[test]
    fn counters_add_up_over_passes_and_gauges_do_not() {
        let passes = Passes::new("threefs_x");
        let numbers = |value| {
            let number = |name, kind| Number {
                name,
                kind,
                help: "Help.",
                value,
            };
            vec![number("removed", Counter), number("kept", Gauge)]
        };
        let took = Some(Duration::from_millis(1500));
        passes.finished("a", took, numbers(3), false);
        let before = text(|out| passes.write(out));
        assert!(!before.contains("timestamp_seconds{"));
        passes.finished("a", took, numbers(4), true);
        passes.failed("a");
        passes.failed("b");
        let text = text(|out| passes.write(out));
        expect(
            &text,
            &[
                "threefs_x_passes_total{pass=\"a\",result=\"complete\"} 1",
                "threefs_x_passes_total{pass=\"a\",result=\"incomplete\"} 1",
                "threefs_x_passes_total{pass=\"a\",result=\"failed\"} 1",
                "threefs_x_passes_total{pass=\"b\",result=\"failed\"} 1",
                "threefs_x_last_pass_duration_seconds{pass=\"a\"} 1.5",
                "# TYPE threefs_x_removed_total counter",
                "threefs_x_removed_total{pass=\"a\"} 7",
                "# TYPE threefs_x_kept gauge",
                "threefs_x_kept{pass=\"a\"} 4",
            ],
        );
        assert!(text.contains("threefs_x_last_complete_pass_timestamp_seconds{pass=\"a\"} "));
    }
}
