//! Room for more chunks, limited by the engine and by the disk below it.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use threefs_chunk::{CHUNKS_PER_GROUP, ChunkEngine};
use threefs_core::Result;
use threefs_proto::services::ChainSpace;

/// Room of the engine in `dir`, if `sharing` engines fill the same file system
/// at the same speed.
pub(crate) fn space(engine: &ChunkEngine, dir: &Path, sharing: usize) -> Result<ChainSpace> {
    let config = engine.config();
    let engine = ChainSpace {
        slot_bytes: config.slot_size,
        slots: u64::from(config.groups) * CHUNKS_PER_GROUP as u64,
        used: engine.used_slots() as u64,
    };
    let disk = rustix::fs::statvfs(dir).map_err(std::io::Error::from)?;
    let left = disk.f_bavail.saturating_mul(disk.f_frsize) / sharing.max(1) as u64;
    let taken = dir.join("extents.bin").metadata()?.blocks() * 512;
    Ok(limit(engine, left, taken))
}

/// Lower the number of slots to what fits, if the disk has `left` bytes and the
/// extent file already takes up `taken`.
fn limit(mut space: ChainSpace, left: u64, taken: u64) -> ChainSpace {
    let slot = u64::from(space.slot_bytes);
    // Removed chunks leave their space to the next ones. Short chunks do not
    // fill their slots, which hides some of it, so this is never too high.
    let idle = taken.saturating_sub(space.used.saturating_mul(slot));
    let free = left.saturating_add(idle) / slot;
    space.slots = space.slots.min(space.used.saturating_add(free));
    space
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_chunk::EngineConfig;
    use threefs_core::{ChunkId, ChunkVer};

    #[test]
    fn a_disk_that_is_smaller_than_its_engine_limits_the_room() {
        let slots = |left, taken| {
            let space = ChainSpace {
                slot_bytes: 1000,
                slots: 100,
                used: 10,
            };
            limit(space, left, taken).slots
        };
        assert_eq!(slots(u64::MAX, u64::MAX), 100);
        assert_eq!(slots(89_999, 10_000), 99);
        assert_eq!(slots(0, 10_000), 10);
        // Three removed chunks left their space in the file.
        assert_eq!(slots(5_500, 13_000), 18);
        // Short chunks take up less than their slots.
        assert_eq!(slots(5_000, 4_000), 15);
    }

    #[test]
    fn the_file_system_is_asked_for_the_space_that_is_left() {
        let dir = std::env::temp_dir().join(format!("threefs-space-{}", std::process::id()));
        let config = EngineConfig {
            slot_size: 128 << 10,
            groups: 1,
        };
        let engine = ChunkEngine::open_with_config(&dir, config).unwrap();
        let data = vec![7; 128 << 10];
        for id in [1, 2] {
            engine.put(ChunkId::new([id]), ChunkVer(1), &data).unwrap();
        }
        let alone = space(&engine, &dir, 1).unwrap();
        assert_eq!((alone.used, alone.slot_bytes), (2, 128 << 10));
        assert!(alone.slots > 2);
        // With nothing left for this engine, only its own space counts.
        let crowded = space(&engine, &dir, usize::MAX).unwrap();
        assert_eq!((crowded.used, crowded.slots), (2, 2));
        drop(engine);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
