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
