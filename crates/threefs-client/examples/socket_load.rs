//! Small random reads and writes through the socket of a mount.
//!
//! `socket_load SOCKET DIR [SECONDS] [MIB]` creates files of MIB MiB, 64 by
//! default, in DIR, a directory of the mount, and removes them in the end.
//! `mount_load` measures the same mount without the socket.

#[cfg(all(target_os = "linux", feature = "fuse"))]
fn main() -> std::io::Result<()> {
    linux::main()
}

#[cfg(not(all(target_os = "linux", feature = "fuse")))]
fn main() {
    eprintln!("this needs Linux and the feature `fuse`");
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
mod linux {
    use std::fs::{self, File};
    use std::io::Result;
    use std::os::unix::fs::FileExt;
    use std::path::Path;
    use std::sync::Barrier;
    use std::time::{Duration, Instant};

    use threefs_client::fuse::{Batches, Transfer};

    const FILES: u64 = 16;
    const LEN: u64 = 4096;

    fn scatter(n: u64, limit: u64) -> u64 {
        (n.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20) % limit
    }

    pub fn main() -> Result<()> {
        let args: Vec<_> = std::env::args().skip(1).collect();
        let usage = "usage: socket_load SOCKET DIR [SECONDS] [MIB]";
        let [socket, dir, rest @ ..] = &args[..] else {
            panic!("{usage}");
        };
        let time = rest.first().map_or(2.0, |s| s.parse().expect(usage));
        let time = Duration::from_secs_f64(time);
        let size = rest.get(1).map_or(64, |s| s.parse::<u64>().expect(usage)) << 20;
        let dir = Path::new(dir).join(format!("socket-load-{}", std::process::id()));
        fs::create_dir(&dir)?;
        let mut files = Vec::new();
        for n in 0..FILES {
            let path = dir.join(n.to_string());
            fs::write(&path, vec![n as u8; size as usize])?;
            files.push(File::options().read(true).write(true).open(path)?);
        }
        let socket = Path::new(socket);
        for (threads, depth, batch) in [
            (1, 1, 1),
            (1, 1, 16),
            (1, 16, 1),
            (1, 16, 16),
            (1, 1, 256),
            (1, 4, 1024),
            (2, 8, 256),
            (4, 4, 256),
        ] {
            let barrier = Barrier::new(threads);
            let run = |thread: u64| {
                let mut batches = Batches::connect(socket)?;
                let memory = Batches::memory(LEN * depth * batch)?;
                let shared = batches.add_memory(&memory)?;
                let mut ids = Vec::new();
                for file in &files {
                    ids.push(batches.add_file(file)?);
                }
                let mut next = thread << 40;
                let mut submit = |batches: &mut Batches, slot: u64| -> Result<()> {
                    let transfers: Vec<_> = (0..batch)
                        .map(|n| {
                            next += 1;
                            Transfer {
                                file: ids[scatter(next, FILES) as usize],
                                memory: shared,
                                at: (slot * batch + n) * LEN,
                                offset: scatter(next ^ 0x55, size / LEN) * LEN,
                                len: LEN,
                            }
                        })
                        .collect();
                    batches.read(slot, &transfers)
                };
                barrier.wait();
                let start = Instant::now();
                for slot in 0..depth {
                    submit(&mut batches, slot)?;
                }
                let mut count = 0;
                while let Some(done) = batches.wait()? {
                    for result in done.results {
                        assert_eq!(result?, LEN);
                        count += 1;
                    }
                    if start.elapsed() < time {
                        submit(&mut batches, done.tag)?;
                    }
                }
                // The data is where it belongs.
                let mut block = [0; LEN as usize];
                memory.read_exact_at(&mut block, 0)?;
                assert!(block.iter().all(|&byte| byte == block[0]) && u64::from(block[0]) < FILES);
                Ok::<_, std::io::Error>(count as f64 / start.elapsed().as_secs_f64())
            };
            let run = &run;
            let rate = std::thread::scope(|scope| {
                let threads: Vec<_> = (0..threads as u64)
                    .map(|n| scope.spawn(move || run(n)))
                    .collect();
                let rates = threads.into_iter().map(|t| t.join().expect("no panic"));
                rates.sum::<Result<f64>>()
            })?;
            println!(
                "{threads} threads, each {depth:>2} batches of {batch:>4} reads: {rate:>8.0}/s"
            );
        }
        drop(files);
        fs::remove_dir_all(&dir)
    }
}
