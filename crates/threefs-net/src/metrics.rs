//! What a process did, for operators. Every RPC that this process serves or
//! makes is counted here, whichever connection or service it belongs to. An
//! [HTTP endpoint](MetricsServer) shows the numbers as Prometheus text,
//! together with those that the process adds about its own state.
//!
//! Counting happens on the path of every request, so it takes no locks and no
//! memory. Each thread adds to its own numbers, and a scrape sums them up.
//! The numbers of one scrape can therefore differ by the requests that finish
//! meanwhile. They start at zero with the process.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use threefs_core::{StatusCode, ThreeFsError};
use threefs_proto::{MessageHeader, ServiceId};

mod http;
mod process;
mod text;
pub use http::MetricsServer;
pub use text::{Exposition, Kind};

/// One less than this many threads count for themselves. The others share the
/// last shard, which is slower but just as exact.
const SHARDS: usize = 64;
const SERVICES: usize = 6;
/// Higher numbers are no method of any service. They share the first entry.
const METHODS: usize = 128;
/// Bucket `n` ends at 2^n microseconds, so the last one ends at 16.8 s.
const BUCKETS: usize = 25;
const CODES: usize = 32;

#[derive(Default)]
#[repr(align(128))]
struct Shard {
    started: AtomicU64,
    nanos: AtomicU64,
    sent: AtomicU64,
    received: AtomicU64,
    /// The last one is for everything slower.
    buckets: [AtomicU64; BUCKETS + 1],
}

/// One method, in one direction.
struct Method {
    shards: [Shard; SHARDS],
    /// By status code. Requests without an error are not listed.
    errors: [AtomicU64; CODES],
    /// Given up before there was a result.
    cancelled: AtomicU64,
}

impl Default for Method {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| Shard::default()),
            errors: Default::default(),
            cancelled: AtomicU64::new(0),
        }
    }
}

/// The shard of a thread, which no other thread writes to until it ends.
struct Seat(usize);

static TAKEN: [AtomicBool; SHARDS - 1] = [const { AtomicBool::new(false) }; SHARDS - 1];

impl Seat {
    const SHARED: usize = SHARDS - 1;

    fn take() -> Self {
        // The next owner has to see everything that the last one counted.
        let free = TAKEN.iter().position(|t| !t.swap(true, Ordering::Acquire));
        Self(free.unwrap_or(Self::SHARED))
    }

    fn mine() -> usize {
        thread_local!(static MINE: Seat = Seat::take());
        // Gone while the thread ends.
        MINE.try_with(|seat| seat.0).unwrap_or(Self::SHARED)
    }

    /// An atomic addition costs several times as much as a plain one, which is
    /// enough for a number with a single writer.
    fn add(seat: usize, counter: &AtomicU64, n: u64) {
        if seat == Self::SHARED {
            counter.fetch_add(n, Ordering::Relaxed);
        } else {
            let sum = counter.load(Ordering::Relaxed).wrapping_add(n);
            counter.store(sum, Ordering::Relaxed);
        }
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        if let Some(taken) = TAKEN.get(self.0) {
            taken.store(false, Ordering::Release);
        }
    }
}

fn bucket(time: Duration) -> usize {
    let micros = time.as_nanos().div_ceil(1000) as u64;
    let bits = u64::BITS - micros.saturating_sub(1).leading_zeros();
    (bits as usize).min(BUCKETS)
}

/// Calls in one direction. Methods take memory once they are used.
pub(crate) struct Calls([[OnceLock<Box<Method>>; METHODS]; SERVICES]);

/// Requests that this process answers.
pub(crate) static SERVED: Calls = Calls::new();
/// Requests that this process makes to others.
pub(crate) static MADE: Calls = Calls::new();

impl Calls {
    const fn new() -> Self {
        Self([const { [const { OnceLock::new() }; METHODS] }; SERVICES])
    }

    pub(crate) fn start(&'static self, header: &MessageHeader, received: usize) -> Call {
        let number = usize::from(header.method_id);
        let number = if number < METHODS { number } else { 0 };
        let method = self.0[header.service as usize][number].get_or_init(Box::default);
        let seat = Seat::mine();
        let shard = &method.shards[seat];
        Seat::add(seat, &shard.started, 1);
        Seat::add(seat, &shard.received, received as u64);
        Call {
            method,
            finished: false,
        }
    }
}

/// A request in progress. Dropping it means that nobody waits any more.
pub(crate) struct Call {
    method: &'static Method,
    finished: bool,
}

impl Call {
    /// `bytes` is the size of the payload on the way back.
    pub(crate) fn finish(mut self, time: Duration, result: Result<usize, StatusCode>) {
        self.finished = true;
        let seat = Seat::mine();
        let shard = &self.method.shards[seat];
        Seat::add(seat, &shard.nanos, time.as_nanos() as u64);
        Seat::add(seat, &shard.buckets[bucket(time)], 1);
        match result {
            Ok(bytes) => {
                Seat::add(seat, &shard.sent, bytes as u64);
            }
            Err(code) => {
                let code = usize::from(u16::from(code)).min(CODES - 1);
                self.method.errors[code].fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        if !self.finished {
            self.method.cancelled.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// The connections that servers of this process accepted.
pub(crate) static CONNECTIONS: Connections = Connections {
    opened: AtomicU64::new(0),
    closed: AtomicU64::new(0),
    refused: AtomicU64::new(0),
};

pub(crate) struct Connections {
    opened: AtomicU64,
    closed: AtomicU64,
    refused: AtomicU64,
}

pub(crate) struct Open(&'static Connections);

impl Connections {
    pub(crate) fn open(&'static self) -> Open {
        self.opened.fetch_add(1, Ordering::Relaxed);
        Open(self)
    }

    /// A caller that did not get through the handshake.
    pub(crate) fn refuse(&self) {
        self.refused.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.closed.fetch_add(1, Ordering::Relaxed);
    }
}

/// What to call a method, if it has a name.
pub type MethodNames = fn(ServiceId, u16) -> Option<&'static str>;

/// The sum over all threads.
struct Totals {
    service: &'static str,
    method: String,
    running: u64,
    nanos: u64,
    sent: u64,
    received: u64,
    buckets: [u64; BUCKETS + 1],
    errors: Vec<(StatusCode, u64)>,
    cancelled: u64,
}

fn service_name(service: ServiceId) -> &'static str {
    match service {
        ServiceId::Mgmtd => "mgmtd",
        ServiceId::Meta => "meta",
        ServiceId::Storage => "storage",
        ServiceId::EcWorker => "ec_worker",
        ServiceId::GcWorker => "gc_worker",
    }
}

impl Calls {
    fn totals(&self, names: MethodNames) -> Vec<Totals> {
        let mut all = Vec::new();
        for (service, methods) in self.0.iter().enumerate() {
            let Ok(service) = ServiceId::try_from(service as u16) else {
                continue;
            };
            for (number, method) in methods.iter().enumerate() {
                let Some(method) = method.get() else { continue };
                let number = number as u16;
                let name = match number {
                    0 => "unknown".to_owned(),
                    _ => names(service, number).map_or_else(|| number.to_string(), str::to_owned),
                };
                all.push(method.totals(service_name(service), name));
            }
        }
        all
    }

    /// `side` is part of every name.
    fn write(&self, out: &mut Exposition, side: &str, names: MethodNames) {
        let all = self.totals(names);
        let name = |what| format!("threefs_rpc_{side}_{what}");
        out.family(
            &name("duration_seconds"),
            Kind::Histogram,
            "Time to answer a request, errors included. For a client, with the way there and back.",
        );
        for t in &all {
            let labels = [("service", t.service), ("method", &t.method)];
            out.histogram(&labels, &t.buckets, t.nanos);
        }
        type Number = fn(&Totals) -> u64;
        let numbers: [(&str, Kind, &str, Number); 4] = [
            (
                "in_progress",
                Kind::Gauge,
                "Requests without a result yet.",
                |t| t.running,
            ),
            (
                "request_bytes_total",
                Kind::Counter,
                "Payload of requests, without compression.",
                |t| t.received,
            ),
            (
                "response_bytes_total",
                Kind::Counter,
                "Payload of successful responses, without compression.",
                |t| t.sent,
            ),
            (
                "cancelled_total",
                Kind::Counter,
                "Requests given up without a result, because the connection or the caller was gone.",
                |t| t.cancelled,
            ),
        ];
        for (what, kind, help, number) in numbers {
            out.family(&name(what), kind, help);
            for t in &all {
                out.sample(&[("service", t.service), ("method", &t.method)], number(t));
            }
        }
        out.family(
            &name("errors_total"),
            Kind::Counter,
            "Requests that ended with an error, by status code.",
        );
        for t in &all {
            for (code, count) in &t.errors {
                let code = code.to_string();
                out.sample(
                    &[
                        ("service", t.service),
                        ("method", &t.method),
                        ("code", &code),
                    ],
                    *count,
                );
            }
        }
    }
}

impl Method {
    fn totals(&self, service: &'static str, method: String) -> Totals {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let sum =
            |field: fn(&Shard) -> &AtomicU64| self.shards.iter().map(|s| load(field(s))).sum();
        let mut buckets = [0; BUCKETS + 1];
        for shard in &self.shards {
            for (total, count) in buckets.iter_mut().zip(&shard.buckets) {
                *total += load(count);
            }
        }
        let cancelled = load(&self.cancelled);
        // Started is read last, so that this never falls below zero.
        let ended = buckets.iter().sum::<u64>() + cancelled;
        let started: u64 = sum(|s| &s.started);
        let errors = (1..).zip(&self.errors[1..]).filter_map(|(code, count)| {
            let count = Some(load(count)).filter(|count| *count > 0)?;
            Some((StatusCode::try_from(code).ok()?, count))
        });
        Totals {
            service,
            method,
            running: started.saturating_sub(ended),
            nanos: sum(|s| &s.nanos),
            sent: sum(|s| &s.sent),
            received: sum(|s| &s.received),
            buckets,
            errors: errors.collect(),
            cancelled,
        }
    }
}

/// Everything that this module knows by itself.
fn write_all(out: &mut Exposition, names: MethodNames) {
    process::write(out);
    SERVED.write(out, "server", names);
    MADE.write(out, "client", names);
    let closed = CONNECTIONS.closed.load(Ordering::Relaxed);
    let opened = CONNECTIONS.opened.load(Ordering::Relaxed);
    out.metric(
        "threefs_rpc_server_connections",
        Kind::Gauge,
        "Open connections of callers.",
        opened.saturating_sub(closed),
    );
    out.metric(
        "threefs_rpc_server_connections_opened_total",
        Kind::Counter,
        "Connections accepted from callers.",
        opened,
    );
    out.metric(
        "threefs_rpc_server_connections_refused_total",
        Kind::Counter,
        "Callers that failed to prove who they are, or to do so in time.",
        CONNECTIONS.refused.load(Ordering::Relaxed),
    );
}

/// The size or the code of a result.
pub(crate) fn outcome(
    result: &Result<threefs_proto::MessagePacket, ThreeFsError>,
) -> Result<usize, StatusCode> {
    match result {
        Ok(packet) => match packet.header.status {
            Some(code) => Err(code),
            None => Ok(packet.payload.as_bytes().len()),
        },
        Err(error) => Err(error.code()),
    }
}

#[cfg(test)]
mod tests;
