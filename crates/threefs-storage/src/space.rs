//! Room for more chunks, limited by the engine and by the disk below it.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use threefs_chunk::{ChunkEngine, Space};
use threefs_core::Result;
use threefs_proto::services::ChainSpace;

/// Room of the engine in `dir`, if `sharing` engines fill the same file system
/// at the same speed.
pub(crate) fn space(engine: &ChunkEngine, dir: &Path, sharing: usize) -> Result<ChainSpace> {
    let disk = rustix::fs::statvfs(dir).map_err(std::io::Error::from)?;
    let left = disk.f_bavail.saturating_mul(disk.f_frsize) / sharing.max(1) as u64;
    let taken = dir.join("extents.bin").metadata()?.blocks() * 512;
    Ok(limit(engine.space(), left, taken))
}

/// Lower the free space to what fits, if the disk has `left` bytes and the
/// extent file already takes up `taken`.
fn limit(space: Space, left: u64, taken: u64) -> ChainSpace {
    // Removed chunks leave their blocks to the next ones, until the engine
    // gives them back. Chunks do not fill their slots, which hides some of
    // these, so this is never too high.
    let idle = taken.saturating_sub(space.used);
    let free = space.free.min(left.saturating_add(idle));
    // Includes what is lost at the end of regions, and the reserve if it is in
    // use, because nobody else can have either.
    let occupied = space.capacity.saturating_sub(space.free);
    ChainSpace {
        capacity: occupied + free,
        free,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_chunk::EngineConfig;
    use threefs_core::{ChunkId, ChunkVer};

    #[test]
    fn a_disk_that_is_smaller_than_its_engine_limits_the_room() {
        let room = |left, taken| {
            let space = Space {
                capacity: 100_000,
                free: 89_000,
                used: 10_000,
            };
            let ChainSpace { capacity, free } = limit(space, left, taken);
            assert_eq!(capacity - free, 11_000);
            free
        };
        assert_eq!(room(u64::MAX, u64::MAX), 89_000);
        assert_eq!(room(88_999, 10_000), 88_999);
        assert_eq!(room(0, 10_000), 0);
        // Removed chunks left their space in the file.
        assert_eq!(room(5_500, 13_000), 8_500);
        // Short chunks take up less than their slots.
        assert_eq!(room(5_000, 4_000), 5_000);
    }

    #[test]
    fn the_file_system_is_asked_for_the_space_that_is_left() {
        let dir = std::env::temp_dir().join(format!("threefs-space-{}", std::process::id()));
        let config = EngineConfig {
            max_chunk: 128 << 10,
            regions: 5,
        };
        let engine = ChunkEngine::open_with_config(&dir, config).unwrap();
        let data = vec![7; 128 << 10];
        for id in [1, 2] {
            engine.put(ChunkId::new([id]), ChunkVer(1), &data).unwrap();
        }
        let alone = space(&engine, &dir, 1).unwrap();
        assert_eq!(alone.capacity - alone.free, 256 << 10);
        assert!(alone.free > 0);
        // With nothing left for this engine, only its own space counts.
        let crowded = space(&engine, &dir, usize::MAX).unwrap();
        assert_eq!(crowded.capacity - crowded.free, 256 << 10);
        // Plus what the file system gave the file beyond its chunks, which can
        // be a lot on macOS.
        let file = dir.join("extents.bin").metadata().unwrap();
        let spare = (file.blocks() * 512).saturating_sub(256 << 10);
        assert_eq!(crowded.free, spare.min(alone.free));
        if cfg!(target_os = "linux") {
            assert!(crowded.free < 4096);
        }
        drop(engine);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
