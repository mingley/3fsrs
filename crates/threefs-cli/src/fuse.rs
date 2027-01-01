//! FUSE mount command.

use std::io::Write;

use threefs_core::Result;

#[cfg(not(all(target_os = "linux", feature = "fuse")))]
pub fn run(_args: &[String], _out: &mut impl Write) -> Result<()> {
    Err(threefs_core::ThreeFsError::unimplemented(
        "fuse: this program was built without the `fuse` feature or not for Linux",
    ))
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    mounted::run(args, out)
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
mod mounted {
    use std::io::Write;
    use std::path::Path;
    use std::time::Duration;

    use threefs_client::fuse::{Mount, MountOptions};
    use threefs_client::{FsClient, FsConfig};
    use threefs_core::Result;
    use tokio::signal::unix::{SignalKind, signal};

    use crate::local::{self, Place, invalid};

    const USAGE: &str = "\
Usage: threefs fuse DIR MOUNTPOINT [OPTION ...]

Mount the files of a cluster on an existing directory. Runs until the
directory is unmounted, or until it receives SIGINT or SIGTERM. Needs root.

  --read-only        Refuse all changes
  --direct-io        Do not use the page cache
  --private          Only the mounting user can see the files
  --timeout=SECONDS  How long names and attributes are cached (default 1)
  --socket=PATH      Take batches of reads and writes from local programs here";

    /// Free the data of removed files this often.
    const COLLECT: Duration = Duration::from_secs(60);

    fn parse(options: &[&str]) -> Result<MountOptions> {
        let mut parsed = MountOptions::default();
        for option in options {
            match *option {
                "--read-only" => parsed.read_only = true,
                "--direct-io" => parsed.direct_io = true,
                "--private" => parsed.allow_other = false,
                other if other.starts_with("--socket=") => {
                    parsed.socket = other.strip_prefix("--socket=").map(Into::into);
                }
                other => {
                    let seconds = other
                        .strip_prefix("--timeout=")
                        .and_then(|value| value.parse().ok())
                        .and_then(|value| Duration::try_from_secs_f64(value).ok())
                        .ok_or_else(|| invalid(USAGE))?;
                    parsed.entry_timeout = seconds;
                    parsed.attribute_timeout = seconds;
                }
            }
        }
        Ok(parsed)
    }

    pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
        if local::asks_for_help(args) {
            return local::help(out, USAGE);
        }
        let args = local::strings(args);
        let [dir, path, options @ ..] = &args[..] else {
            return Err(invalid(USAGE));
        };
        let options = parse(options)?;
        local::run(async {
            let config = FsConfig::default();
            let path = Path::new(path);
            let mut collector = None;
            let mut mount = match local::place(dir).await? {
                Place::Local(dir) => {
                    let (meta, store, tables) = local::files(dir).await?;
                    let fs = FsClient::start(meta.clone(), store, tables, config).await?;
                    let mount = Mount::new(fs, path, options)?;
                    collector = Some(tokio::spawn(async move {
                        loop {
                            tokio::time::sleep(COLLECT).await;
                            if let Err(error) = meta.collect().await {
                                eprintln!("collecting removed files: {error}");
                            }
                        }
                    }));
                    mount
                }
                // The metadata servers of a cluster collect by themselves.
                Place::Cluster(cluster) => {
                    let store = cluster.store().clone();
                    let tables = cluster.tables().clone();
                    let fs = FsClient::start(cluster.metadata(), store, tables, config).await?;
                    Mount::new(fs, path, options)?
                }
            };
            let _metrics = crate::metrics::serve(&crate::auth::security()?, |_| {}).await?;
            writeln!(out, "mounted on {}", mount.path().display())?;
            out.flush()?;
            let stop_collecting = || collector.iter().for_each(|task| task.abort());
            let mut stop = signal(SignalKind::terminate())?;
            loop {
                tokio::select! {
                    done = mount.wait() => {
                        stop_collecting();
                        return done;
                    }
                    _ = tokio::signal::ctrl_c() => {}
                    _ = stop.recv() => {}
                }
                if let Err(error) = mount.unmount().await {
                    eprintln!("still mounted: {error}");
                } else {
                    stop_collecting();
                    return Ok(());
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn a_call_without_arguments_fails_explicitly() {
        let mut out = Vec::new();
        let expected = if cfg!(all(target_os = "linux", feature = "fuse")) {
            StatusCode::InvalidArgument
        } else {
            StatusCode::Unimplemented
        };
        assert_eq!(run(&[], &mut out).unwrap_err().code(), expected);
        assert!(out.is_empty());
    }
}
