//! Plans chains for new, lost and replacement storage targets. It reads the
//! routing table that `threefs mgmtd show` prints, changes nothing itself, and
//! prints commands for `threefs mgmtd send`.

mod plan;

use std::io::{self, Read, Write};
use std::process::ExitCode;
use std::str::FromStr;

use plan::{Planner, Shape};
use threefs_core::{ChainTableId, NodeId, Result, StatusCode, TargetId, ThreeFsError};
use threefs_mgmtd::RoutingInfo;

const USAGE: &str = "\
Usage: threefs mgmtd show MANAGERS | threefs-deploy chains [OPTIONS] [TARGET ...]
       threefs mgmtd show MANAGERS | threefs-deploy remove TARGET|node:NODE ...
       threefs mgmtd show MANAGERS | threefs-deploy refill [--spread=TAG] [TARGET ...]

Print the commands that change the chains of a cluster, one per line. Read them,
then send each line in order:

       while read -r line; do
           echo \"$line\" | threefs mgmtd send MANAGERS || break
       done < commands

Chains makes new chains from the listed targets, or from all that are in no chain,
and adds them to a chain table. Every replica is on another node, and nodes share
as few chains as possible, so that the work of a lost node spreads. Targets that
do not fill a chain are left over and reported.

  --replicas=N   Targets per chain (default 3)
  --fragments=N  Chains of one target for erasure coding instead. Each N in a row
                 are on different nodes. N is k + m of the code
  --table=ID     The chain table (default 1)
  --spread=TAG   Also keep replicas apart by this tag of their nodes, such as rack.
                 A node without the tag stands for itself

Remove takes offline targets out of their chains and forgets them. A node is
forgotten together with its targets.

Refill adds targets that are in no chain to chains that have fewer than the
longest chain of the same table.";

fn invalid(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn number<T: FromStr>(value: &str) -> Result<T> {
    let parsed = value.parse();
    parsed.map_err(|_| invalid(format!("expected a number in place of {value}")))
}

fn size(value: &str) -> Result<usize> {
    match number(value)? {
        0 => Err(invalid("expected a number above zero")),
        size => Ok(size),
    }
}

fn run(args: &[String], input: impl Read, out: &mut impl Write) -> Result<()> {
    let [op, rest @ ..] = args else {
        return Err(invalid(USAGE));
    };
    if matches!(op.as_str(), "help" | "-h" | "--help") {
        writeln!(out, "{USAGE}")?;
        return Ok(());
    }
    let (options, plain): (Vec<&str>, Vec<&str>) = rest
        .iter()
        .map(String::as_str)
        .partition(|arg| arg.starts_with("--"));
    let (mut shape, mut table, mut spread) = (None, ChainTableId(1), None);
    for option in options {
        let (name, value) = option.split_once('=').ok_or_else(|| invalid(USAGE))?;
        match (op.as_str(), name) {
            ("chains", "--replicas") if shape.is_none() => {
                shape = Some(Shape::Replicas(size(value)?));
            }
            ("chains", "--fragments") if shape.is_none() => {
                shape = Some(Shape::Fragments(size(value)?));
            }
            ("chains", "--table") => table = ChainTableId(number(value)?),
            ("chains" | "refill", "--spread") => spread = Some(value.to_owned()),
            _ => return Err(invalid(USAGE)),
        }
    }
    let targets = || plain.iter().map(|id| Ok(TargetId(number(id)?)));
    // All arguments are checked before this waits for input.
    enum Work {
        Chains(Vec<TargetId>),
        Remove(Vec<TargetId>, Vec<NodeId>),
        Refill(Vec<TargetId>),
    }
    let work = match op.as_str() {
        "chains" => Work::Chains(targets().collect::<Result<_>>()?),
        "refill" => Work::Refill(targets().collect::<Result<_>>()?),
        "remove" if !plain.is_empty() => {
            let (mut targets, mut nodes) = (Vec::new(), Vec::new());
            for arg in &plain {
                match arg.strip_prefix("node:") {
                    Some(node) => nodes.push(NodeId(number(node)?)),
                    None => targets.push(TargetId(number(arg)?)),
                }
            }
            Work::Remove(targets, nodes)
        }
        _ => return Err(invalid(USAGE)),
    };
    let routing: RoutingInfo = serde_json::from_reader(input)
        .map_err(|err| invalid(format!("expected the output of threefs mgmtd show: {err}")))?;
    let mut planner = Planner::new(routing, spread);
    match work {
        Work::Chains(targets) => {
            planner.chains(shape.unwrap_or(Shape::Replicas(3)), table, &targets)?;
        }
        Work::Remove(targets, nodes) => planner.remove(&targets, &nodes)?,
        Work::Refill(targets) => planner.refill(&targets)?,
    }
    for command in planner.commands() {
        let line = serde_json::to_string(command)
            .map_err(|err| ThreeFsError::new(StatusCode::Internal, err.to_string()))?;
        writeln!(out, "{line}")?;
    }
    for note in planner.notes() {
        eprintln!("{note}");
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args, io::stdin().lock(), &mut io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn output(line: &str, input: &str) -> Result<String> {
        let args: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
        let mut out = Vec::new();
        run(&args, input.as_bytes(), &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn arguments_are_checked_before_the_input() {
        for line in [
            "",
            "chain",
            "chains --replicas=0",
            "chains --replicas=3 --fragments=6",
            "chains --replicas 3",
            "chains one",
            "remove",
            "remove node:x",
            "remove --table=1 3",
            "refill --table=1",
        ] {
            let error = output(line, "not read").unwrap_err();
            assert!(
                !error.to_string().contains("mgmtd show:"),
                "{line}: {error}"
            );
        }
        assert!(output("chains", "{}").is_err());
        assert!(output("--help", "").unwrap().starts_with("Usage"));
    }
}
