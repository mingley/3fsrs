//! Runs collectors periodically until the worker is stopped.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_client::ChunkStore;
use threefs_core::Result;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::{
    AccessTimes, BlobCollector, BlobReport, CacheCollector, CacheReport, Failures, FileCollector,
    FileReport, Inodes, invalid,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Summary {
    Cache(CacheReport),
    Files(FileReport),
    Blobs(BlobReport),
}

impl Summary {
    #[must_use]
    pub fn failures(&self) -> &Failures {
        match self {
            Self::Cache(report) => &report.failures,
            Self::Files(report) => &report.failures,
            Self::Blobs(report) => &report.failures,
        }
    }
}

type Run = Box<dyn Fn() -> Pin<Box<dyn Future<Output = Summary> + Send>> + Send + Sync>;

/// A named collector and the pause between two of its passes.
pub struct Job {
    name: String,
    pause: Duration,
    run: Run,
}

fn job<C, F, R>(name: impl Into<String>, pause: Duration, collector: C, run: R) -> Job
where
    C: Send + Sync + 'static,
    F: Future<Output = Summary> + Send + 'static,
    R: Fn(Arc<C>) -> F + Send + Sync + 'static,
{
    let collector = Arc::new(collector);
    Job {
        name: name.into(),
        pause,
        run: Box::new(move || Box::pin(run(collector.clone()))),
    }
}

impl Job {
    pub fn cache<S, A>(
        name: impl Into<String>,
        pause: Duration,
        collector: CacheCollector<S, A>,
    ) -> Self
    where
        S: ChunkStore + 'static,
        A: AccessTimes + 'static,
    {
        job(name, pause, collector, |it| async move {
            Summary::Cache(it.run().await)
        })
    }

    pub fn files<S, M>(
        name: impl Into<String>,
        pause: Duration,
        collector: FileCollector<S, M>,
    ) -> Self
    where
        S: ChunkStore + 'static,
        M: Inodes + 'static,
    {
        job(name, pause, collector, |it| async move {
            Summary::Files(it.run().await)
        })
    }

    pub fn blobs<S>(name: impl Into<String>, pause: Duration, collector: BlobCollector<S>) -> Self
    where
        S: ChunkStore + 'static,
    {
        job(name, pause, collector, |it| async move {
            Summary::Blobs(it.run().await)
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobStatus {
    pub name: String,
    pub passes: u64,
    /// Passes that report at least one failure.
    pub failed: u64,
    /// The latest finished pass and its duration.
    pub last: Option<(Summary, Duration)>,
}

/// Runs its jobs side by side, each with one pass at a time.
pub struct GcWorker {
    status: Arc<Mutex<Vec<JobStatus>>>,
    stop: watch::Sender<bool>,
    tasks: JoinSet<()>,
}

impl GcWorker {
    /// Start in the current Tokio runtime. The first passes start at once.
    pub fn start(jobs: Vec<Job>) -> Result<Self> {
        if jobs.is_empty() || jobs.iter().any(|job| job.pause.is_zero()) {
            return Err(invalid("expected jobs with a pause between passes"));
        }
        let status = jobs.iter().map(|job| JobStatus {
            name: job.name.clone(),
            passes: 0,
            failed: 0,
            last: None,
        });
        let status = Arc::new(Mutex::new(status.collect::<Vec<_>>()));
        let (stop, stopped) = watch::channel(false);
        let mut tasks = JoinSet::new();
        for (index, job) in jobs.into_iter().enumerate() {
            let status = status.clone();
            let mut stopped = stopped.clone();
            tasks.spawn(async move {
                loop {
                    let started = Instant::now();
                    // A pass can be abandoned at any await.
                    let summary = tokio::select! {
                        summary = (job.run)() => summary,
                        _ = stopped.wait_for(|stop| *stop) => return,
                    };
                    {
                        let mut status = status.lock().unwrap();
                        let status = &mut status[index];
                        status.passes += 1;
                        status.failed += u64::from(summary.failures().count > 0);
                        status.last = Some((summary, started.elapsed()));
                    }
                    tokio::select! {
                        () = tokio::time::sleep(job.pause) => {}
                        _ = stopped.wait_for(|stop| *stop) => return,
                    }
                }
            });
        }
        Ok(Self {
            status,
            stop,
            tasks,
        })
    }

    #[must_use]
    pub fn status(&self) -> Vec<JobStatus> {
        self.status.lock().unwrap().clone()
    }

    /// Abandon passes in progress and wait until no job runs any more.
    pub async fn stop(mut self) {
        self.stop.send_replace(true);
        while self.tasks.join_next().await.is_some() {}
    }
}
