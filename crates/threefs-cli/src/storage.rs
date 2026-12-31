//! Run one operation on a persistent three-replica chain over loopback TCP,
//! or a networked storage server.

mod daemon;

use std::io::{self, Read, Write};
use std::num::NonZeroU32;
use std::path::Path;
use std::str::FromStr;

use threefs_core::{
    ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_storage::{
    LocalChain, MAX_BATCH_READS, MAX_KEY, MAX_VALUE, Mutation, ReadRange, RequestId,
    validate_read_batch,
};
use tokio::runtime::Builder;

const USAGE: &str = "\
Three replicas in one directory, for local use:

       threefs storage write DIR KEY CLIENT CHANNEL SEQUENCE OFFSET < file
       threefs storage truncate DIR KEY CLIENT CHANNEL SEQUENCE SIZE
       threefs storage extend DIR KEY CLIENT CHANNEL SEQUENCE SIZE
       threefs storage remove DIR KEY CLIENT CHANNEL SEQUENCE
       threefs storage read DIR KEY NODE [OFFSET LEN] > file
       threefs storage readv DIR NODE KEY OFFSET LEN [KEY OFFSET LEN ...] > file
       threefs storage verify DIR
       threefs storage recover DIR KEY
       threefs storage resync DIR NODE
       threefs storage route DIR
       threefs storage rotate DIR EXPECTED_EPOCH

Write initializes an empty local chain. Offsets and sizes are in bytes.
Use unsigned decimal client, channel and sequence numbers. Increase the
sequence for each mutation on a key and channel. Retry with identical inputs.
Opening a complete cluster first finishes pending writes.
Read from node 1, 2 or 3. Read emits raw bytes, stopping at EOF.
Use a positive LEN. Readv emits one record per range in request order.
Each record starts with a 4-byte unsigned big-endian length followed by
that many bytes. Zero means a live empty result. 0xffffffff means absent
or deleted and has no payload.
Resync repairs the head or middle from the tail.
Route prints the current epoch and node order. Rotate moves the head to the
tail and increments the epoch only if EXPECTED_EPOCH matches. After a lost
reply, check the route before requesting another rotation.";

enum ReadFormat {
    Raw,
    Framed,
}

enum Operation {
    Update(ChunkId, RequestId, Mutation),
    Read(ChunkId, NodeId),
    ReadBatch(NodeId, Vec<ReadRange>, ReadFormat),
    Verify,
    Recover(ChunkId),
    Resync(NodeId),
    Route,
    Rotate(ChainVersion),
}

fn invalid(reason: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

fn key(value: &str) -> Result<ChunkId> {
    if !(1..=MAX_KEY).contains(&value.len()) {
        return Err(invalid(&format!("KEY must contain 1 to {MAX_KEY} bytes")));
    }
    Ok(ChunkId::new(value.as_bytes()))
}

fn number<T: FromStr>(value: &str, field: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(&format!("invalid {field}")))
}

fn size(value: &str) -> Result<u32> {
    let n: u32 = number(value, "byte count")?;
    if n as usize > MAX_VALUE {
        return Err(invalid("byte count exceeds the storage limit"));
    }
    Ok(n)
}

fn node(value: &str) -> Result<NodeId> {
    let n = number(value, "NODE")?;
    if !(1..=3).contains(&n) {
        return Err(invalid("expected NODE in 1..=3"));
    }
    Ok(NodeId(n))
}

fn range(id: &str, offset: &str, len: &str) -> Result<ReadRange> {
    Ok(ReadRange {
        id: key(id)?,
        offset: number(offset, "OFFSET")?,
        len: number(len, "LEN")?,
    })
}

fn read_batch(at: &str, ranges: Vec<ReadRange>, format: ReadFormat) -> Result<Operation> {
    validate_read_batch(&ranges)?;
    Ok(Operation::ReadBatch(node(at)?, ranges, format))
}

// Validate the complete request, including bounded stdin, before opening
// any replica. Even a read can trigger recovery when a store is opened.
fn parse(op: &str, args: &[String], input: impl Read) -> Result<Operation> {
    match (op, args) {
        ("read", [id, at]) => Ok(Operation::Read(key(id)?, node(at)?)),
        ("read", [id, at, offset, len]) => {
            read_batch(at, vec![range(id, offset, len)?], ReadFormat::Raw)
        }
        ("readv", [at, rest @ ..]) => {
            let (triples, trailing) = rest.as_chunks::<3>();
            if !trailing.is_empty() || triples.len() > MAX_BATCH_READS {
                return Err(invalid(USAGE));
            }
            let ranges = triples
                .iter()
                .map(|[id, offset, len]| range(id, offset, len))
                .collect::<Result<_>>()?;
            read_batch(at, ranges, ReadFormat::Framed)
        }
        ("verify", []) => Ok(Operation::Verify),
        ("recover", [id]) => Ok(Operation::Recover(key(id)?)),
        ("resync", [at]) => Ok(Operation::Resync(node(at)?)),
        ("route", []) => Ok(Operation::Route),
        ("rotate", [expected]) => {
            let epoch: NonZeroU32 = number(expected, "EXPECTED_EPOCH")?;
            Ok(Operation::Rotate(ChainVersion(epoch.get())))
        }
        ("write" | "truncate" | "extend" | "remove", [id, client, channel, seq, rest @ ..]) => {
            let id = key(id)?;
            let request = RequestId {
                client: ClientId(number(client, "CLIENT")?),
                channel: ChannelId(number(channel, "CHANNEL")?),
                sequence: ChannelSeqNum(number(seq, "SEQUENCE")?),
            };
            let mutation = match (op, rest) {
                ("write", [offset]) => {
                    let offset = size(offset)?;
                    let room = MAX_VALUE - offset as usize;
                    let mut data = Vec::new();
                    input.take(room as u64 + 1).read_to_end(&mut data)?;
                    if data.len() > room {
                        return Err(invalid("offset plus input exceeds the storage limit"));
                    }
                    Mutation::Write {
                        offset,
                        data: data.into(),
                    }
                }
                ("truncate", [len]) => Mutation::Truncate(size(len)?),
                ("extend", [len]) => Mutation::Extend(size(len)?),
                ("remove", []) => Mutation::Remove,
                _ => return Err(invalid(USAGE)),
            };
            Ok(Operation::Update(id, request, mutation))
        }
        _ => Err(invalid(USAGE)),
    }
}

pub(super) fn run(args: &[String], stdout: &mut impl Write) -> Result<()> {
    run_with_input(args, io::stdin().lock(), stdout)
}

fn run_with_input(args: &[String], input: impl Read, stdout: &mut impl Write) -> Result<()> {
    if args.is_empty() {
        return Err(ThreeFsError::unimplemented(
            "bare storage (run threefs storage --help)",
        ));
    }
    if matches!(args, [flag] if matches!(flag.as_str(), "help" | "-h" | "--help")) {
        writeln!(
            stdout,
            "{}\n\n{USAGE}\nMaximum key and value sizes are {MAX_KEY} and {MAX_VALUE} bytes.\n\
             Readv accepts 1 to {MAX_BATCH_READS} ranges totalling at most {MAX_VALUE} requested bytes.",
            daemon::USAGE
        )?;
        return Ok(());
    }
    match args {
        [op, rest @ ..] if op == "format" => return daemon::format(rest),
        [op, rest @ ..] if op == "run" => return daemon::run(rest, stdout),
        _ => {}
    }
    let [op, dir, rest @ ..] = args else {
        return Err(invalid(USAGE));
    };
    if dir.is_empty() {
        return Err(invalid("missing chain directory"));
    }
    let operation = parse(op, rest, input)?;
    let root = Path::new(dir);
    if !matches!(operation, Operation::Update(_, _, Mutation::Write { .. }))
        && !root.join("chain.lock").is_file()
    {
        return Err(ThreeFsError::new(
            StatusCode::NotFound,
            "local chain not found",
        ));
    }
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match operation {
            Operation::Update(id, request, mutation) => {
                let version = LocalChain::open(root)
                    .await?
                    .chain()
                    .update(&id, request, mutation, FeatureFlags::DEFAULT)
                    .await?;
                writeln!(stdout, "version={}", version.get())?;
            }
            Operation::Read(id, node) => {
                let value = LocalChain::open(root)
                    .await?
                    .chain()
                    .read(node, &id)
                    .await?
                    .ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "chunk not found"))?;
                stdout.write_all(&value)?;
            }
            Operation::ReadBatch(node, ranges, format) => {
                let values = LocalChain::open(root)
                    .await?
                    .chain()
                    .read_batch(node, &ranges)
                    .await?;
                for value in values {
                    match format {
                        ReadFormat::Raw if value.is_none() => {
                            return Err(ThreeFsError::new(StatusCode::NotFound, "chunk not found"));
                        }
                        ReadFormat::Raw => {}
                        ReadFormat::Framed => {
                            let len = value.as_ref().map_or(u32::MAX, |data| data.len() as u32);
                            stdout.write_all(&len.to_be_bytes())?;
                        }
                    }
                    if let Some(data) = value {
                        stdout.write_all(&data)?;
                    }
                }
            }
            Operation::Verify => {
                let count = LocalChain::open(root).await?.chain().verify().await?;
                writeln!(stdout, "verified={count}")?;
            }
            Operation::Recover(id) => LocalChain::open(root).await?.chain().recover(&id).await?,
            Operation::Resync(node) => {
                let count = LocalChain::resync(root, node).await?;
                writeln!(stdout, "installed={count}")?;
            }
            Operation::Route | Operation::Rotate(_) => {
                let mut local = LocalChain::open(root).await?;
                let route = if let Operation::Rotate(expected) = operation {
                    local.rotate(expected).await?
                } else {
                    local.route()
                };
                let [head, middle, tail] = route.peers;
                writeln!(
                    stdout,
                    "epoch={} head={} middle={} tail={}",
                    route.epoch.get(),
                    head.get(),
                    middle.get(),
                    tail.get()
                )?;
            }
        }
        stdout.flush()?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bad_commands_and_missing_stores_do_not_initialize_a_chain() {
        let path = std::env::temp_dir().join(format!("missing-chain-{}", std::process::id()));
        assert!(!path.exists());
        let dir = path.to_str().unwrap();
        for (command, code) in [
            ("read key 0", StatusCode::InvalidArgument),
            ("read key 4", StatusCode::InvalidArgument),
            ("resync 4", StatusCode::InvalidArgument),
            ("rotate", StatusCode::InvalidArgument),
            ("rotate 0", StatusCode::InvalidArgument),
            ("rotate -1", StatusCode::InvalidArgument),
            ("rotate 4294967296", StatusCode::InvalidArgument),
            ("rotate 1 2", StatusCode::InvalidArgument),
            ("route 1", StatusCode::InvalidArgument),
            ("write key bad 1 1 0", StatusCode::InvalidArgument),
            ("write key 1 65536 1 0", StatusCode::InvalidArgument),
            ("write key 1 0 -1 0", StatusCode::InvalidArgument),
            ("write key 1 0 1 4294967295", StatusCode::InvalidArgument),
            ("truncate key 1 0 1", StatusCode::InvalidArgument),
            ("extend key 1 0 1 4294967296", StatusCode::InvalidArgument),
            ("remove key 1 0 1 extra", StatusCode::InvalidArgument),
            ("verify", StatusCode::NotFound),
            ("read key 3", StatusCode::NotFound),
            ("remove key 1 0 1", StatusCode::NotFound),
            ("recover key", StatusCode::NotFound),
            ("resync 1", StatusCode::NotFound),
            ("resync 3", StatusCode::NotFound),
            ("route", StatusCode::NotFound),
            ("rotate 1", StatusCode::NotFound),
        ] {
            let mut args: Vec<_> = command.split_whitespace().map(str::to_owned).collect();
            args.insert(1, dir.to_owned());
            let mut output = Vec::new();
            let err = run_with_input(&args, io::empty(), &mut output).unwrap_err();
            assert_eq!(err.code(), code, "{command}");
            assert!(output.is_empty());
            assert!(!path.exists());
        }
    }

    #[test]
    fn key_and_combined_write_size_are_checked_before_open() {
        assert!(key("").is_err());
        assert!(key(&"x".repeat(MAX_KEY + 1)).is_err());
        let args = ["key", "1", "2", "3", &(MAX_VALUE - 2).to_string()].map(str::to_owned);
        let mut input = io::repeat(0).take(100);
        assert!(parse("write", &args, &mut input).is_err());
        assert_eq!(input.limit(), 97);
        let Operation::Update(_, req, Mutation::Write { offset, data }) =
            parse("write", &args, &[0, 0xff][..]).unwrap()
        else {
            panic!("expected write");
        };
        assert_eq!(req.client, ClientId(1));
        assert_eq!(req.channel, ChannelId(2));
        assert_eq!(req.sequence, ChannelSeqNum(3));
        assert_eq!(offset as usize + data.len(), MAX_VALUE);
        assert_eq!(&data[..], &[0, 0xff]);
    }
}
