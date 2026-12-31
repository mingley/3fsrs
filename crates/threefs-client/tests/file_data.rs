//! Striped file contents against a plain byte vector.

mod support;

use bytes::Bytes;
use support::{Rng, chains, pattern, run};
use threefs_client::MemoryStore;
use threefs_client::fs::{ChainTables, FileData};
use threefs_core::{ChainTableId, ChainTableVersion, Gid, InodeId, StatusCode, Uid};
use threefs_proto::services::{
    Acl, ChainSelection, FileData as Contents, Inode, InodeData, Layout,
};

const CHUNK: u32 = 1000;

fn inode(id: u64, chunk_size: u32, stripe: u32, seed: u64) -> Inode {
    let mut layout = Layout::template(ChainTableId(1), chunk_size, stripe);
    layout.table_version = ChainTableVersion(1);
    layout.progressive_quota = 2;
    layout.progressive_growth = 2;
    layout.chains = ChainSelection::Range { first: 2, seed };
    Inode {
        id: InodeId(id),
        acl: Acl {
            uid: Uid(1),
            gid: Gid(1),
            mode: 0o644,
            iflags: 0,
        },
        links: 1,
        accessed: 0,
        modified: 0,
        changed: 0,
        data: InodeData::File(Contents {
            length: 0,
            truncate_version: 0,
            lazy_length: false,
            layout,
        }),
    }
}

fn tables(count: u32) -> ChainTables {
    let tables = ChainTables::default();
    let chains = chains(1..=count);
    tables.insert(ChainTableId(1), ChainTableVersion(1), chains);
    tables
}

/// The stripe of 7 positions also wraps around tables of 1 and 3 chains.
#[test]
fn random_operations_match_a_byte_vector() {
    for seed in 0..60 {
        run(async {
            let store = MemoryStore::default();
            let tables = tables([1, 3, 9][seed as usize % 3]);
            let file = FileData::new(&inode(seed, CHUNK, 7, seed), &tables).unwrap();
            // Files with adjacent keys must stay untouched.
            let near = [seed.wrapping_sub(1), seed + 1]
                .map(|id| FileData::new(&inode(id, CHUNK, 7, 5), &tables).unwrap());
            for other in &near {
                let data = Bytes::from_static(b"other");
                other.write(&store, 4, 1998, data).await.unwrap();
            }
            let mut rng = Rng(seed);
            let mut model: Vec<u8> = Vec::new();
            for step in 0..80 {
                let offset = rng.below(30_000);
                let len = rng.below(5_000) as usize;
                match rng.below(8) {
                    0 => {
                        file.truncate(&store, 4, offset).await.unwrap();
                        model.resize(offset as usize, 0);
                    }
                    1..=3 if len > 0 => {
                        let data = pattern(len, step);
                        file.write(&store, 4, offset, data.clone()).await.unwrap();
                        let end = offset as usize + len;
                        model.resize(model.len().max(end), 0);
                        model[offset as usize..end].copy_from_slice(&data);
                    }
                    _ => {
                        let length = model.len() as u64;
                        let read = file.read(&store, 4, offset, len, length).await.unwrap();
                        let start = (offset as usize).min(model.len());
                        let end = (offset as usize + len).min(model.len());
                        assert_eq!(read.data, model[start..end], "seed {seed} step {step}");
                        // A stale length yields a correct prefix that ends at
                        // stored data, and says that something was missing.
                        let stale = file.read(&store, 4, offset, len, 0).await.unwrap();
                        assert!(model[start..end].starts_with(&stale.data));
                        assert!(stale.sparse || stale.data.len() == len);
                    }
                }
                let length = file.stored_length(&store, 4).await.unwrap();
                assert_eq!(length, model.len() as u64);
            }
            file.truncate(&store, 4, 0).await.unwrap();
            assert_eq!(file.stored_length(&store, 4).await.unwrap(), 0);
            for other in &near {
                let read = other.read(&store, 4, 1998, 9, 0).await.unwrap();
                assert_eq!(read.data, &b"other"[..]);
            }
            assert_eq!(store.len(), 4);
        });
    }
}

#[test]
fn a_small_file_stays_on_one_chain_and_removal_pages_through_many_chunks() {
    run(async {
        let store = MemoryStore::default();
        let tables = tables(1);
        let file = FileData::new(&inode(1, 10, 7, 0), &tables).unwrap();
        file.write(&store, 64, 0, pattern(6000, 1)).await.unwrap();
        assert_eq!(store.len(), 600);
        file.truncate(&store, 64, 25).await.unwrap();
        assert_eq!(store.len(), 3);
        let read = file.read(&store, 64, 0, 100, 25).await.unwrap();
        assert_eq!(read.data, pattern(6000, 1)[..25]);
    });
}

#[test]
fn rejects_ranges_and_layouts_that_storage_cannot_hold() {
    run(async {
        let store = MemoryStore::default();
        let file = FileData::new(&inode(1, CHUNK, 7, 0), &tables(9)).unwrap();
        let data = Bytes::from_static(b"xy");
        for offset in [u64::MAX - 1, u64::from(CHUNK) << 32] {
            let error = file
                .write(&store, 1, offset, data.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code(), StatusCode::FileTooLarge);
        }
        assert!(store.is_empty());
        let error = FileData::new(&inode(1, 1 << 20, 7, 0), &tables(9)).unwrap_err();
        assert_eq!(error.code(), StatusCode::InvalidArgument);
        let error = FileData::new(&inode(1, CHUNK, 7, 0), &ChainTables::default()).unwrap_err();
        assert_eq!(error.code(), StatusCode::VersionMismatch);
    });
}
