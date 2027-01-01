//! The process itself, under the names that all Prometheus clients use.

use std::fs;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use super::{Exposition, Kind};

/// Linux reports CPU time to user space in these units on all processors.
const TICKS_PER_SECOND: f64 = 100.0;

/// When this was first asked for, which is when the endpoint started.
pub(super) fn started() -> f64 {
    static STARTED: OnceLock<f64> = OnceLock::new();
    *STARTED.get_or_init(|| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        now.map_or(0.0, |time| time.as_secs_f64())
    })
}

/// User and system time.
fn cpu_seconds() -> Option<f64> {
    let stat = fs::read_to_string("/proc/self/stat").ok()?;
    // The name of the program may contain anything, so start behind it.
    let (_, rest) = stat.rsplit_once(')')?;
    let mut fields = rest.split_whitespace().skip(11);
    let mut ticks = || fields.next()?.parse::<f64>().ok();
    Some((ticks()? + ticks()?) / TICKS_PER_SECOND)
}

fn resident_bytes() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib * 1024)
}

fn open_files() -> Option<usize> {
    Some(fs::read_dir("/proc/self/fd").ok()?.count())
}

/// Leaves out what this system does not tell.
pub(super) fn write(out: &mut Exposition) {
    out.family(
        "threefs_build_info",
        Kind::Gauge,
        "Always 1, with the version of the program.",
    );
    out.sample(&[("version", env!("CARGO_PKG_VERSION"))], 1);
    out.metric(
        "process_start_time_seconds",
        Kind::Gauge,
        "Start of the process since the Unix epoch.",
        started(),
    );
    if let Some(seconds) = cpu_seconds() {
        let help = "CPU time of the process, user and system.";
        out.metric("process_cpu_seconds_total", Kind::Counter, help, seconds);
    }
    if let Some(bytes) = resident_bytes() {
        let help = "Memory of the process that is in RAM.";
        out.metric("process_resident_memory_bytes", Kind::Gauge, help, bytes);
    }
    if let Some(files) = open_files() {
        let help = "Open files and sockets.";
        out.metric("process_open_fds", Kind::Gauge, help, files);
    }
}
