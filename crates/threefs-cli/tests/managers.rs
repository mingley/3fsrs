//! Manager processes that are killed without warning.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::Instant;

use threefs_mgmtd::RoutingInfo;

struct Managers {
    root: PathBuf,
    addrs: Vec<String>,
    running: Vec<Option<Child>>,
}

fn cli(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_threefs"));
    command
        .arg("mgmtd")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn success(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

impl Managers {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("managers-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let probes: Vec<_> = (0..4)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        Self {
            root,
            addrs: probes
                .iter()
                .map(|probe| probe.local_addr().unwrap().to_string())
                .collect(),
            running: Vec::from_iter((0..4).map(|_| None)),
        }
    }

    fn named(&self, index: usize) -> String {
        format!("{}={}", index + 1, self.addrs[index])
    }

    fn format(&self, index: usize, founders: usize) {
        let id = (index + 1).to_string();
        let dir = self.root.join(&id);
        let mut command = cli(&["format"]);
        command.arg(dir).args(["77", &id]);
        command.args((0..founders).map(|founder| self.named(founder)));
        success(command.output().unwrap());
    }

    fn start(&mut self, index: usize) {
        let mut command = cli(&["run"]);
        command
            .arg(self.root.join((index + 1).to_string()))
            .arg(&self.addrs[index]);
        let mut child = command.spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line, format!("listening {}\n", self.addrs[index]));
        self.running[index] = Some(child);
    }

    fn kill(&mut self, index: usize) {
        let mut child = self.running[index].take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    fn call(&self, op: &str, value: Option<&str>) -> String {
        let mut command = cli(&[op, &self.addrs.join(",")]);
        command.args(value);
        success(command.output().unwrap())
    }

    fn send(&self, input: &str) -> Output {
        let mut child = cli(&["send", &self.addrs.join(",")])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(input.as_bytes()).unwrap();
        drop(stdin);
        child.wait_with_output().unwrap()
    }

    fn leader(&self) -> usize {
        let start = Instant::now();
        loop {
            let text = self.call("managers", None);
            if let Some(line) = text.lines().find(|line| line.ends_with(" leader")) {
                let (id, _) = line.split_once('=').unwrap();
                let index = id.parse::<usize>().unwrap() - 1;
                if self.running[index].is_some() {
                    return index;
                }
            }
            assert!(start.elapsed().as_secs() < 30, "no leader: {text}");
        }
    }

    fn routing(&self) -> RoutingInfo {
        serde_json::from_str(&self.call("show", None)).unwrap()
    }
}

impl Drop for Managers {
    fn drop(&mut self) {
        for child in self.running.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn killed_managers_are_replaced_without_losing_a_command() {
    let mut managers = Managers::new();
    for index in 0..3 {
        managers.format(index, 3);
        managers.start(index);
    }
    // A table of chains needs storage nodes. This goes no further than the
    // checks, which already takes an answer from the leader.
    let refused = managers.send(r#"{"SetTable":{"id":1,"chains":[5]}}"#);
    assert!(!refused.status.success());
    let reserved = managers.send(r#"{"Register":7}"#);
    let message = String::from_utf8_lossy(&reserved.stderr).into_owned();
    assert!(message.contains("reserved"), "{message}");
    assert_eq!(managers.routing(), RoutingInfo::default());

    let leader = managers.leader();
    managers.kill(leader);
    let start = Instant::now();
    managers.routing();
    println!("a new leader answered {:?} after the kill", start.elapsed());
    managers.start(leader);

    // Replace manager 1 by manager 4.
    managers.format(3, 0);
    managers.start(3);
    let fourth = managers.named(3);
    let added = managers.call("add", Some(&fourth));
    assert!(added.contains(&format!("{fourth} joining")), "{added}");
    managers.call("promote", Some(&fourth));
    let left = managers.call("remove", Some("1"));
    assert!(!left.contains(&managers.named(0)), "{left}");
    managers.kill(0);
    let leader = managers.leader();
    managers.kill(leader);
    assert_ne!(managers.leader(), leader);
    managers.routing();
}

#[test]
fn operators_configure_a_cluster_that_has_an_admin_secret() {
    use std::os::unix::fs::PermissionsExt;
    let root =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("secret-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let secret = root.join("secret");
    fs::write(&secret, "0123456789abcdef0123456789abcdef\n").unwrap();
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o644)).unwrap();
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap().to_string();
    drop(probe);
    let dir = root.join("1");
    let founder = format!("1={addr}");
    let format = cli(&["format", dir.to_str().unwrap(), "5", "1", &founder]).output();
    success(format.unwrap());

    let with_secret = |args: &[&str]| {
        let mut command = cli(args);
        command.env("THREEFS_ADMIN_SECRET_FILE", &secret);
        command
    };
    let feed = |mut command: Command, input: &str| {
        let mut child = command.stdin(Stdio::piped()).spawn().unwrap();
        let mut stdin = child.stdin.take().unwrap();
        // The command may refuse its arguments before it reads this.
        let _ = stdin.write_all(input.as_bytes());
        drop(stdin);
        child.wait_with_output().unwrap()
    };
    let run = ["run", dir.to_str().unwrap(), &addr];
    let exposed = with_secret(&run).output().unwrap();
    assert!(String::from_utf8_lossy(&exposed.stderr).contains("every user"));
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
    let mut manager = with_secret(&run).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(manager.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();

    let add = r#"{"AddNode":7}"#;
    let refused = feed(cli(&["send", &addr]), add);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("admin secret"));
    success(feed(with_secret(&["send", &addr]), add));
    let configure = ["configure", &addr, "storage", "0", "first"];
    assert!(!feed(cli(&configure), "a = 1\n").status.success());
    let set = success(feed(with_secret(&configure), "a = 1\n"));
    assert_eq!(set, "version=1\n");
    assert!(!feed(with_secret(&configure), "a = 2\n").status.success());
    let label = ["label", &addr, "host", "rack=r1"];
    let labels = success(with_secret(&label).output().unwrap());
    assert_eq!(labels, "rack=r1\n");
    // Reading needs no secret.
    let read = |args: &[&str]| success(cli(args).output().unwrap());
    assert_eq!(read(&["configs", &addr]), "storage [1]\n");
    assert_eq!(read(&["config", &addr, "storage", "1"]), "a = 1\n");
    assert_eq!(read(&["clients", &addr]), "complete=false\n");
    let routing: RoutingInfo = serde_json::from_str(&read(&["show", &addr])).unwrap();
    assert!(routing.nodes.contains_key(&threefs_core::NodeId(7)));
    let check = cli(&["check", &addr]).output().unwrap();
    assert_eq!(check.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&check.stdout).contains("offline"));
    let export = read(&["export", &addr]);
    let refused = feed(cli(&["import", &addr]), &export);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("admin secret"));
    // These managers are in use, as they have a configuration.
    let refused = feed(with_secret(&["import", &addr]), &export);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("without chains"));
    manager.kill().unwrap();
    manager.wait().unwrap();
    fs::remove_dir_all(&root).unwrap();
}
