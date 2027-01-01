//! Every kind of daemon in a small cluster of separate processes shows its
//! numbers, and they follow what happens to the cluster.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(60);

struct Daemon {
    child: Child,
    metrics: String,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Daemon {
    fn scrape(&self) -> String {
        let mut stream = TcpStream::connect(&self.metrics).unwrap();
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: test\r\n\r\n")
            .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        let (head, text) = reply.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
        check_format(text);
        text.to_owned()
    }

    /// The value of a sample, by its name with labels.
    fn value(&self, sample: &str) -> Option<f64> {
        let text = self.scrape();
        let mut lines = text.lines();
        let value = lines.find_map(|line| line.strip_prefix(sample)?.strip_prefix(' '));
        value.map(|value| value.parse().unwrap())
    }

    fn wait_for(&self, sample: &str, accept: impl Fn(f64) -> bool) {
        let start = Instant::now();
        while !self.value(sample).is_some_and(&accept) {
            assert!(start.elapsed() < LIMIT, "{sample} in\n{}", self.scrape());
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// What Prometheus would refuse: a sample outside of its family, a family or a
/// sample that appears twice, or a value that is no number.
fn check_format(text: &str) {
    let (mut families, mut samples) = (Vec::new(), Vec::new());
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').unwrap();
            assert!(!families.contains(&name), "{name} appears twice");
            assert_eq!(kind == "counter", name.ends_with("_total"), "{line}");
            families.push(name);
        } else if !line.starts_with("# HELP ") {
            let (sample, value) = line.rsplit_once(' ').unwrap();
            value.parse::<f64>().unwrap();
            let name = sample.split('{').next().unwrap();
            let end = name.strip_prefix(families.last().unwrap()).unwrap();
            assert!(["", "_bucket", "_sum", "_count"].contains(&end), "{line}");
            samples.push(sample);
        }
    }
    let all = samples.len();
    samples.sort_unstable();
    samples.dedup();
    assert_eq!(samples.len(), all, "a sample appears twice");
}

struct Site(PathBuf);

impl Drop for Site {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_threefs"));
    command.args(args);
    command
}

impl Site {
    fn dir(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }

    /// Repeat a command that depends on servers that are still starting.
    fn succeed(&self, args: &[&str], input: &str) {
        let start = Instant::now();
        loop {
            let path = self.dir("input");
            fs::write(&path, input).unwrap();
            let mut command = command(args);
            let output = command.stdin(fs::File::open(path).unwrap()).output();
            let output = output.unwrap();
            if output.status.success() {
                return;
            }
            assert!(start.elapsed() < LIMIT, "{args:?}: {output:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Returns once the process told where its metrics are, which it does when
    /// it is almost ready.
    fn serve(&self, args: &[&str]) -> Daemon {
        let start = Instant::now();
        loop {
            let mut child = command(args)
                .env("THREEFS_METRICS_ADDR", "127.0.0.1:0")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
            let found = lines.by_ref().map_while(|line| line.ok()).find_map(|line| {
                eprintln!("{}: {line}", args[0]);
                line.strip_prefix("metrics on ").map(str::to_owned)
            });
            // Keep the pipe open and empty.
            std::thread::spawn(move || lines.map_while(|line| line.ok()).for_each(drop));
            let metrics = found.clone().unwrap_or_default();
            let daemon = Daemon { child, metrics };
            if found.is_some() {
                return daemon;
            }
            assert!(start.elapsed() < LIMIT, "{args:?} never started");
        }
    }
}

#[test]
fn every_daemon_shows_what_it_does() {
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    let site = Site(root.join(format!("metrics-{}", std::process::id())));
    fs::create_dir(&site.0).unwrap();
    let probes: Vec<_> = (0..7)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs: Vec<_> = probes
        .iter()
        .map(|probe| probe.local_addr().unwrap().to_string())
        .collect();
    drop(probes);
    let managers = addrs[0].as_str();
    let dir = site.dir("manager");
    let member = format!("1={managers}");
    site.succeed(&["mgmtd", "format", &dir, "77", "1", &member], "");
    let manager = site.serve(&["mgmtd", "run", &dir, managers]);
    manager.wait_for("threefs_manager_leader", |v| v == 1.0);

    let mut storage = Vec::new();
    for id in 1..=2 {
        let (dir, name) = (site.dir(&format!("target{id}")), id.to_string());
        let format = ["storage", "format", &dir, "77", &name, "--gib", "1"];
        site.succeed(&format, "");
        let target = format!("{id}={dir}");
        let (client, peer) = (&addrs[2 * id - 1], &addrs[2 * id]);
        storage.push(site.serve(&[
            "storage", "run", managers, "77", &name, &target, "--client", client, "--peer", peer,
        ]));
    }
    for change in [
        r#"{"SetChain":{"id":1,"targets":[1,2]}}"#,
        r#"{"SetTable":{"id":1,"chains":[1]}}"#,
    ] {
        site.succeed(&["mgmtd", "send", managers], change);
    }
    let complete = "threefs_cluster_chains{state=\"complete\"}";
    manager.wait_for(complete, |v| v == 1.0);
    manager.wait_for("threefs_cluster_nodes{state=\"online\"}", |v| v == 2.0);

    let first = format!("1={}", addrs[5]);
    let members = format!("{first},2={}", addrs[6]);
    site.succeed(&["meta", "format", managers, &first], "");
    let [meta, backup] = ["1", "2"].map(|id| {
        let dir = site.dir(&format!("meta{id}"));
        site.serve(&[
            "meta", "run", id, &dir, &members, managers, "1", "1", "32768",
        ])
    });
    meta.wait_for("threefs_meta_role{role=\"primary\"}", |v| v == 1.0);
    backup.wait_for("threefs_meta_role{role=\"backup\"}", |v| v == 1.0);
    let cluster = format!("cluster:{managers}");
    let data = "x".repeat(100_000);
    site.succeed(&["fs", "write", &cluster, "f"], &data);
    site.succeed(&["fs", "read", &cluster, "f"], "");
    site.succeed(&["kvcache", "put", &cluster, "t", "key"], "value");

    let head = &storage[0];
    let calls = "duration_seconds_count{service=\"storage\",method=";
    for (name, least) in [
        (
            "threefs_storage_target_chain_version{target=\"1\",chain=\"1\"}",
            1.0,
        ),
        ("threefs_storage_target_serves_writes{target=\"1\"}", 1.0),
        ("threefs_storage_target_used_bytes{target=\"1\"}", 100_000.0),
        ("threefs_storage_target_capacity_bytes{target=\"1\"}", 1e9),
        (
            &format!("threefs_rpc_server_{calls}\"replace_chunk\"}}"),
            1.0,
        ),
        ("threefs_rpc_server_connections_opened_total", 1.0),
        ("process_start_time_seconds", 1e9),
    ] {
        head.wait_for(name, |v| v >= least);
    }
    // Replication is visible as calls of one server that the other answers.
    let text = head.scrape();
    let peers = ["forward", "relay_patch", "prepare", "stage"];
    let forwards = |text: &str, side: &str| {
        let prefix = format!("threefs_rpc_{side}_{calls}");
        let named = |line: &&str| {
            let method = line.strip_prefix(&prefix);
            method.is_some_and(|m| peers.iter().any(|p| m.starts_with(&format!("\"{p}\""))))
        };
        text.lines().filter(named).count()
    };
    assert!(forwards(&text, "client") > 0, "{text}");
    assert!(forwards(&storage[1].scrape(), "server") > 0);
    let writes = "threefs_storage_target_serves_writes{target=\"2\"}";
    storage[1].wait_for(writes, |v| v == 0.0);
    let created = "duration_seconds_count{service=\"meta\",method=\"create_file\"}";
    meta.wait_for(&format!("threefs_rpc_server_{created}"), |v| v >= 1.0);
    let position = "threefs_meta_applied_position";
    meta.wait_for(position, |v| v >= 1.0);
    let reached = meta.value(position).unwrap();
    backup.wait_for(position, |v| v >= reached);

    let gc = [
        "gc-worker",
        "cache",
        &cluster,
        "t",
        "--max-bytes=0",
        "--every=1",
    ];
    let gc = site.serve(&gc);
    gc.wait_for("threefs_gc_evicted_total{pass=\"cache\"}", |v| v == 1.0);
    gc.wait_for("threefs_gc_kept{pass=\"cache\"}", |v| v == 0.0);
    let passes = "threefs_gc_passes_total{pass=\"cache\",result=\"complete\"}";
    gc.wait_for(passes, |v| v >= 2.0);
    let ec = site.serve(&["ec-worker", "run", managers]);
    let passes = "threefs_ec_passes_total{pass=\"maintain\",result=\"complete\"}";
    ec.wait_for(passes, |v| v >= 1.0);
    ec.wait_for("threefs_ec_routing_stale", |v| v == 0.0);

    storage.remove(1);
    manager.wait_for("threefs_cluster_chains{state=\"single_copy\"}", |v| {
        v == 1.0
    });
    manager.wait_for(complete, |v| v == 0.0);
    manager.wait_for("threefs_cluster_nodes{state=\"offline\"}", |v| v == 1.0);

    // A wrong address is an error, not a process without metrics.
    for wrong in ["nowhere", "0.0.0.0:0", managers] {
        let other = site.dir("other");
        site.succeed(&["mgmtd", "format", &other, "78", "1"], "");
        let mut command = command(&["mgmtd", "run", &other, "127.0.0.1:0"]);
        let output = command.env("THREEFS_METRICS_ADDR", wrong).output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success() && error.contains(wrong), "{error}");
        fs::remove_dir_all(&other).unwrap();
    }
}
