//! The erasure-coding worker as a daemon that follows the managers.

use std::io::Write;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_ec::{
    Config, EcStore, EcWorker, Group, Plan, RemoteChains, Report, Schedule, Scheduled, routing,
};
use threefs_mgmtd::{ManagerClient, RoutingInfo};
use threefs_net::metrics::Kind;
use threefs_storage::{ClientConfig, ManagedMembership, StorageClient};
use tokio::runtime::Builder;
use tokio::signal::unix::{SignalKind, signal};

use crate::metrics::{self, Number, Passes};

const BUDGET: Duration = Duration::from_secs(10);
/// Before asking again for the first plan.
const RETRY: Duration = Duration::from_secs(1);

const USAGE: &str = "\
Usage: threefs ec-worker run MANAGERS [OPTIONS]
       threefs ec-worker once MANAGERS [--verify] [OPTIONS]

Turn cold chunks of replicated chains into erasure-coded stripes, rebuild lost
fragments and remove dead ones. The mappings in the routing table say which
chains to convert (see `threefs mgmtd send`, command CreateMapping). MANAGERS is a
comma-separated list of manager addresses.

Run works until SIGINT or SIGTERM. It can be stopped or killed at any time, and
several workers can run at once. Once makes a single pass of repair and one of
conversion, prints both reports, and fails if anything did. It treats every
chunk as cold unless --cold-after is given, but then converts nothing, because
a worker measures age from when it first saw a chunk.

Options, with their defaults. Times are in seconds.
  --cold-after=86400      Convert a chunk unchanged for this long
  --min-bytes=65536       Leave smaller chunks replicated
  --orphan-after=10800    Cancel a stripe left unfinished for this long
  --concurrency=8         Chunks to convert or repair at once
  --max-bytes=17179869184 Bytes to convert in one pass
  --convert-every=600     Time between passes that convert
  --maintain-every=3600   Time between passes that repair
  --verify-every=604800   Time between passes that read every fragment";

fn invalid(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

#[derive(Debug, PartialEq, Eq)]
struct Options {
    managers: Vec<String>,
    once: bool,
    verify: bool,
    config: Config,
    schedule: Schedule,
}

fn number<T: FromStr + PartialOrd + From<u8>>(option: &str, value: &str, least: u8) -> Result<T> {
    let number = value.parse().ok().filter(|n| *n >= T::from(least));
    number.ok_or_else(|| invalid(format!("invalid {option}")))
}

fn parse(args: &[String]) -> Result<Options> {
    let [op, managers, rest @ ..] = args else {
        return Err(invalid(USAGE));
    };
    let managers: Vec<_> = managers.split(',').map(str::to_owned).collect();
    if !matches!(op.as_str(), "run" | "once") || managers.iter().any(String::is_empty) {
        return Err(invalid(USAGE));
    }
    let mut options = Options {
        managers,
        once: op == "once",
        verify: false,
        config: Config::default(),
        schedule: Schedule::default(),
    };
    if options.once {
        options.config.cold_after = Duration::ZERO;
    }
    for option in rest {
        if option == "--verify" && options.once {
            options.verify = true;
            continue;
        }
        let (name, value) = option.split_once('=').ok_or_else(|| invalid(USAGE))?;
        let time = |least| number(option, value, least).map(Duration::from_secs);
        let (config, schedule) = (&mut options.config, &mut options.schedule);
        match name {
            "--cold-after" => config.cold_after = time(0)?,
            "--min-bytes" => config.min_len = number(option, value, 1)?,
            "--orphan-after" => config.orphan_after = time(1)?,
            "--concurrency" => config.concurrency = number(option, value, 1)?,
            "--max-bytes" => config.max_bytes = number(option, value, 1)?,
            "--convert-every" => schedule.convert = time(1)?,
            "--maintain-every" => schedule.maintain = time(1)?,
            "--verify-every" => schedule.verify = time(1)?,
            _ => return Err(invalid(USAGE)),
        }
    }
    Ok(options)
}

type Chains = Arc<RemoteChains<ManagedMembership>>;

/// Groups from the mappings that the managers hold.
struct Mapped {
    managers: Arc<ManagerClient>,
    chains: Chains,
    routing: Mutex<Arc<RoutingInfo>>,
    /// Problems already reported.
    known: Mutex<Vec<String>>,
}

impl Plan for Mapped {
    async fn groups(&self) -> Result<Vec<Group>> {
        let version = self.routing.lock().unwrap().version;
        let next = self.managers.routing(version, BUDGET).await?;
        self.chains.refresh().await?;
        let routing = {
            let mut routing = self.routing.lock().unwrap();
            if let Some(next) = next {
                *routing = next;
            }
            Arc::clone(&routing)
        };
        let (groups, broken) = routing::all_groups(&routing);
        let broken: Vec<_> = broken
            .iter()
            .map(|(id, error)| format!("ignoring mapping {}: {error}", id.get()))
            .collect();
        let mut known = self.known.lock().unwrap();
        for line in broken.iter().filter(|line| !known.contains(line)) {
            eprintln!("{line}");
        }
        *known = broken;
        Ok(groups)
    }
}

async fn connect(options: &Options, now: Duration) -> Result<Scheduled<Mapped, Chains>> {
    let security = crate::auth::security()?;
    let managers = options.managers.clone();
    let managers = ManagerClient::discover(security.clone(), NodeId(0), managers, BUDGET).await?;
    let managers = Arc::new(managers);
    let source = Arc::new(ManagedMembership::new(Arc::clone(&managers)));
    let config = ClientConfig {
        security,
        ..ClientConfig::default()
    };
    let client = StorageClient::new(Arc::clone(&source), config)?;
    let chains = RemoteChains::connect(Arc::new(client), source).await?;
    let chains = Arc::new(chains.in_background());
    let plan = Mapped {
        managers,
        chains: Arc::clone(&chains),
        routing: Mutex::default(),
        known: Mutex::default(),
    };
    let worker = EcWorker::new(EcStore::new(chains), Vec::new(), options.config);
    let mut schedule = options.schedule;
    if options.verify {
        schedule.verify = Duration::ZERO;
    }
    Ok(Scheduled::new(plan, worker, schedule, now))
}

fn numbers(report: &Report) -> Vec<Number> {
    let numbers = [
        ("converted", report.converted, "Chunks turned into stripes."),
        (
            "converted_bytes",
            report.converted_bytes,
            "Bytes of the chunks turned into stripes.",
        ),
        (
            "superseded",
            report.superseded,
            "Conversions that lost to an update at the same time.",
        ),
        (
            "postponed",
            report.postponed,
            "Conversions put off because a chain is full.",
        ),
        ("repaired", report.repaired, "Lost fragments written again."),
        (
            "rewritten",
            report.rewritten,
            "Stripes written anew because of a damaged or misplaced fragment.",
        ),
        (
            "removed",
            report.removed,
            "Fragments of dead stripes removed.",
        ),
        (
            "unrecoverable",
            report.unrecoverable,
            "Times that a stripe was found with more losses than parity.",
        ),
        (
            "skipped",
            report.skipped,
            "Times that a chain was skipped because it was unavailable.",
        ),
        (
            "failed",
            report.failed,
            "Chunks that failed for other reasons.",
        ),
    ];
    let number = |(name, value, help)| Number {
        name,
        kind: Kind::Counter,
        help,
        value,
    };
    numbers.into_iter().map(number).collect()
}

fn describe(pass: &str, report: &Report) -> String {
    let mut line = format!("{pass}:");
    for Number { name, value, .. } in numbers(report) {
        if value > 0 {
            line += &format!(" {name}={value}");
        }
    }
    if let Some(error) = report.errors.first() {
        line += &format!(" first_error=\"{error}\"");
    }
    line
}

async fn once(options: &Options, out: &mut impl Write) -> Result<()> {
    let ran = connect(options, Duration::ZERO)
        .await?
        .run_due(Duration::ZERO)
        .await?;
    let mut bad = 0;
    for (pass, report) in [("maintain", ran.maintained), ("convert", ran.converted)] {
        let report = report.unwrap_or_default();
        writeln!(out, "{}", describe(pass, &report))?;
        bad += report.failed + report.unrecoverable + report.skipped + report.postponed;
    }
    if bad > 0 {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            format!("{bad} chunks or chains need another pass"),
        ));
    }
    Ok(())
}

async fn work(options: &Options, out: &mut impl Write) -> Result<()> {
    let start = Instant::now();
    let mut worker = connect(options, start.elapsed()).await?;
    let passes = Arc::new(Passes::new("threefs_ec"));
    let stale = Arc::new(AtomicBool::new(false));
    let watched = (Arc::clone(&passes), Arc::clone(&stale));
    let _metrics = metrics::serve(&crate::auth::security()?, move |out| {
        let (passes, stale) = &watched;
        out.metric(
            "threefs_ec_routing_stale",
            Kind::Gauge,
            "1 while the managers do not answer, so that the worker uses old routing or waits.",
            u8::from(stale.load(Ordering::Relaxed)),
        );
        passes.write(out);
    })
    .await?;
    writeln!(out, "running")?;
    out.flush()?;
    let mut trouble = None;
    loop {
        let mut wait = Duration::ZERO;
        let begin = Instant::now();
        let problem = match worker.run_due(start.elapsed()).await {
            Ok(ran) => {
                let alone = ran.maintained.is_some() != ran.converted.is_some();
                let took = alone.then(|| begin.elapsed());
                for (pass, report) in [("maintain", ran.maintained), ("convert", ran.converted)] {
                    let Some(report) = report else { continue };
                    let clean = report.failed + report.skipped + report.unrecoverable == 0;
                    passes.finished(pass, took, numbers(&report), clean);
                    if report != Report::default() {
                        writeln!(out, "{}", describe(pass, &report))?;
                    }
                }
                out.flush()?;
                ran.stale
            }
            Err(error) => {
                wait = RETRY;
                Some(error)
            }
        };
        stale.store(problem.is_some(), Ordering::Relaxed);
        if problem != trouble {
            match &problem {
                Some(error) => eprintln!("no current routing: {error}"),
                None => eprintln!("routing is current again"),
            }
            trouble = problem;
        }
        tokio::time::sleep(wait.max(worker.idle(start.elapsed()))).await;
    }
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if matches!(args, [flag] if matches!(flag.as_str(), "help" | "-h" | "--help")) {
        writeln!(out, "{USAGE}")?;
        return Ok(());
    }
    let options = parse(args)?;
    let runtime = Builder::new_multi_thread().enable_all().build()?;
    runtime.block_on(async {
        if options.once {
            return once(&options, out).await;
        }
        let mut terminate = signal(SignalKind::terminate())?;
        // Dropping a pass is like a crash, after which another one cleans up.
        tokio::select! {
            result = work(&options, out) => result,
            _ = tokio::signal::ctrl_c() => Ok(()),
            _ = terminate.recv() => Ok(()),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(line: &str) -> Result<Options> {
        let args: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
        parse(&args)
    }

    #[test]
    fn options_change_only_what_they_name() {
        let options = parsed("run a:1,b:2 --cold-after=5 --verify-every=7").unwrap();
        assert_eq!(options.managers, ["a:1", "b:2"]);
        assert_eq!(options.config.cold_after, Duration::from_secs(5));
        assert_eq!(options.config.min_len, Config::default().min_len);
        assert_eq!(options.schedule.verify, Duration::from_secs(7));
        assert_eq!(options.schedule.convert, Schedule::default().convert);
        let options = parsed("once a:1 --verify").unwrap();
        assert!(options.once && options.verify);
        assert_eq!(options.config.cold_after, Duration::ZERO);
    }

    #[test]
    fn bad_options_are_refused_before_anything_runs() {
        for line in [
            "",
            "run",
            "run a:1,",
            "walk a:1",
            "run a:1 --verify",
            "run a:1 --unknown=1",
            "run a:1 --concurrency=0",
            "run a:1 --convert-every=0",
            "run a:1 --min-bytes=-1",
            "run a:1 --cold-after",
            "once a:1 --cold-after=soon",
        ] {
            let error = parsed(line).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument, "{line}");
        }
    }
}
