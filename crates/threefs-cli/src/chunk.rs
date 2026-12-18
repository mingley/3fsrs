//! Direct access to a local store with the default engine geometry.

use std::fs;
use std::io::{self, Read, Write};
use std::num::NonZeroU32;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};

const USAGE: &str = "\
Usage: threefs chunk put DIR KEY VERSION < file
       threefs chunk get DIR KEY > file
       threefs chunk list DIR
       threefs chunk remove DIR KEY
       threefs chunk compact DIR

Only put initializes a missing or empty directory. Supply up to 64 KiB on stdin.
Use a nonempty UTF-8 key and a strictly increasing positive u32 version.
List escapes key bytes and shows pending metadata in preference to committed
metadata. Get writes only checksum-verified committed bytes.";

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn key(value: &str) -> Result<ChunkId> {
    if !(1..=u16::MAX as usize).contains(&value.len()) {
        return Err(invalid("KEY must contain 1 to 65535 bytes"));
    }
    Ok(ChunkId::new(value.as_bytes()))
}

// The engine can initialize files on open. Keep that behavior exclusive to
// put in a fresh directory and reject links to files outside the store.
fn open(root: &Path, create: bool) -> Result<ChunkEngine> {
    if root.as_os_str().is_empty() || root.is_symlink() {
        return Err(invalid("expected a local store directory"));
    }
    if create && (!root.try_exists()? || fs::read_dir(root)?.next().is_none()) {
        return ChunkEngine::open(root);
    }
    for name in ["metadata.wal", "extents.bin"] {
        let file = root.join(name);
        let meta = file.symlink_metadata().map_err(|err| {
            if err.kind() == io::ErrorKind::NotFound {
                ThreeFsError::new(
                    StatusCode::NotFound,
                    format!("missing store file {}", file.display()),
                )
            } else {
                err.into()
            }
        })?;
        if !meta.is_file() || meta.nlink() != 1 || (name == "metadata.wal" && meta.len() == 0) {
            return Err(invalid("expected regular, unshared chunk store files"));
        }
    }
    ChunkEngine::open(root)
}

fn list(engine: &ChunkEngine, stdout: &mut impl Write) -> Result<()> {
    writeln!(stdout, "KEY\tVERSION\tBYTES\tCRC32C\tSTATE")?;
    let mut cursor = None;
    loop {
        // The byte budget accommodates a maximum-size key plus its metadata.
        let page = engine.sync_page(&[], cursor.as_ref(), 64, 128 * 1024)?;
        for entry in page.entries {
            let meta = entry.meta;
            writeln!(
                stdout,
                "{}\t{}\t{}\t{:08x}\t{}",
                meta.id.as_bytes().escape_ascii(),
                meta.version.get(),
                meta.len,
                meta.checksum,
                if entry.pending {
                    "pending"
                } else {
                    "committed"
                },
            )?;
        }
        cursor = page.next;
        if cursor.is_none() {
            return Ok(());
        }
    }
}

pub(super) fn run(args: &[String], stdout: &mut impl Write) -> Result<()> {
    if matches!(args, [flag] if matches!(flag.as_str(), "help" | "-h" | "--help")) {
        writeln!(stdout, "{USAGE}")?;
        return Ok(());
    }
    let [command, dir, rest @ ..] = args else {
        return Err(invalid(USAGE));
    };
    let root = Path::new(dir);
    match (command.as_str(), rest) {
        ("put", [id, version]) => {
            let id = key(id)?;
            let version = version
                .parse::<NonZeroU32>()
                .map_err(|_| invalid("expected a positive u32 VERSION"))?;
            let limit = u64::from(EngineConfig::default().slot_size);
            let mut data = Vec::new();
            io::stdin().lock().take(limit + 1).read_to_end(&mut data)?;
            if data.len() as u64 > limit {
                return Err(invalid("chunk exceeds 64 KiB"));
            }
            open(root, true)?.put(id, ChunkVer(version.get()), &data)?;
        }
        ("get", [id]) => {
            let id = key(id)?;
            stdout.write_all(&open(root, false)?.get(&id)?.read()?)?;
        }
        ("remove", [id]) => {
            let id = key(id)?;
            open(root, false)?.remove(&id)?;
        }
        ("list", []) => list(&open(root, false)?, stdout)?,
        ("compact", []) => writeln!(stdout, "moved={}", open(root, false)?.compact_once()?)?,
        _ => return Err(invalid(USAGE)),
    }
    stdout.flush()?;
    Ok(())
}
