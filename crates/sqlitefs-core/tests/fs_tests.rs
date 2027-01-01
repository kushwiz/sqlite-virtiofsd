use std::sync::atomic::{AtomicU64, Ordering};

use sqlitefs_core::{
    FsConfig, FsError, InodeKind, SetAttr, SqliteFs, RENAME_EXCHANGE, RENAME_NOREPLACE, ROOT_INO,
    SEEK_DATA, SEEK_HOLE, XATTR_CREATE, XATTR_REPLACE,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> std::path::PathBuf {
    let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "sqlitefs_test_{}_{}_{}.db",
        label,
        std::process::id(),
        id
    ))
}

fn small_cfg() -> FsConfig {
    FsConfig {
        chunk_size: 4096,
        ..Default::default()
    }
}

#[test]
fn chunk_boundaries_partial_updates_sparse_and_truncate() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();
    let (attr, fh) = fs.create(ROOT_INO, b"data.bin", 0o644, 2, 0, 0, 0).unwrap();

    // Write 10 KiB spanning 3 chunks (4K, 4K, 2K).
    let mut payload = vec![0u8; 10 * 1024];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    assert_eq!(fs.write(attr.ino, fh, 0, &payload).unwrap(), payload.len());
    assert_eq!(fs.read(attr.ino, fh, 0, 10 * 1024).unwrap(), payload);

    // Partial cross-chunk overwrite.
    let patch = vec![0xAAu8; 500];
    fs.write(attr.ino, fh, 3900, &patch).unwrap();
    payload[3900..4400].copy_from_slice(&patch);
    assert_eq!(fs.read(attr.ino, fh, 0, 10 * 1024).unwrap(), payload);

    // Sparse write far past EOF (creates hole between 10K and 20K).
    fs.write(attr.ino, fh, 20 * 1024, b"TAIL").unwrap();
    let attr = fs.getattr(attr.ino).unwrap();
    assert_eq!(attr.size, 20 * 1024 + 4);
    assert_eq!(fs.read(attr.ino, fh, 12 * 1024, 16).unwrap(), vec![0u8; 16]);
    assert_eq!(fs.read(attr.ino, fh, 20 * 1024, 10).unwrap(), b"TAIL");

    // lseek SEEK_HOLE / SEEK_DATA.
    assert_eq!(fs.lseek(attr.ino, 0, SEEK_HOLE).unwrap(), 12 * 1024);
    assert_eq!(fs.lseek(attr.ino, 12 * 1024, SEEK_DATA).unwrap(), 20 * 1024);

    // Truncate down into middle of chunk 1.
    let attr = fs
        .setattr(
            attr.ino,
            SetAttr {
                size: Some(5000),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr.size, 5000);
    assert_eq!(fs.read(attr.ino, fh, 0, 6000).unwrap(), &payload[..5000]);

    // Truncate up creates zero-filled extension.
    fs.setattr(
        attr.ino,
        SetAttr {
            size: Some(6000),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(fs.read(attr.ino, fh, 5000, 1000).unwrap(), vec![0u8; 1000]);

    fs.release(attr.ino, fh).unwrap();
}

#[test]
fn sha256_dedup_and_refcount_gc() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();
    let block = vec![0x42u8; 4096];

    fs.write_file("/a.bin", &block).unwrap();
    let s1 = fs.storage_stats().unwrap();
    assert_eq!(s1.unique_chunks, 1);
    assert_eq!(s1.physical_chunk_bytes, 4096);
    assert_eq!(s1.referenced_chunk_bytes, 4096);

    // Second identical file shares the exact same physical chunk.
    fs.write_file("/b.bin", &block).unwrap();
    let s2 = fs.storage_stats().unwrap();
    assert_eq!(s2.unique_chunks, 1);
    assert_eq!(s2.physical_chunk_bytes, 4096);
    assert_eq!(s2.referenced_chunk_bytes, 8192);

    // Removing one leaves the chunk intact.
    fs.remove_path("/a.bin", false).unwrap();
    let s3 = fs.storage_stats().unwrap();
    assert_eq!(s3.unique_chunks, 1);
    assert_eq!(fs.read_file("/b.bin").unwrap(), block);

    // Removing the last reference frees the physical chunk.
    fs.remove_path("/b.bin", false).unwrap();
    let s4 = fs.storage_stats().unwrap();
    assert_eq!(s4.unique_chunks, 0);
    assert_eq!(s4.physical_chunk_bytes, 0);
}

#[test]
fn dirs_hardlinks_symlinks_xattrs_and_rename_modes() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();
    let dir_a = fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0, 0).unwrap();
    let dir_b = fs.mkdir(ROOT_INO, b"b", 0o755, 0, 0, 0).unwrap();
    assert_eq!(fs.getattr(ROOT_INO).unwrap().nlink, 4);

    let (f1, fh1) = fs.create(dir_a.ino, b"f1", 0o644, 2, 0, 0, 0).unwrap();
    fs.write(f1.ino, fh1, 0, b"one").unwrap();
    fs.release(f1.ino, fh1).unwrap();

    // Hardlink increments nlink.
    let linked = fs.link(f1.ino, dir_a.ino, b"f1_hard").unwrap();
    assert_eq!(linked.nlink, 2);
    fs.unlink(dir_a.ino, b"f1_hard").unwrap();
    assert_eq!(fs.getattr(f1.ino).unwrap().nlink, 1);

    // Symlink.
    let sym = fs.symlink(dir_a.ino, b"link", b"/a/f1", 1000, 1000).unwrap();
    assert_eq!(sym.kind, InodeKind::Symlink);
    assert_eq!(fs.readlink(sym.ino).unwrap(), b"/a/f1");

    // Xattrs with CREATE / REPLACE semantics.
    fs.setxattr(f1.ino, b"user.tag", b"v1", XATTR_CREATE).unwrap();
    assert!(matches!(
        fs.setxattr(f1.ino, b"user.tag", b"v2", XATTR_CREATE),
        Err(FsError::AlreadyExists)
    ));
    fs.setxattr(f1.ino, b"user.tag", b"v2", XATTR_REPLACE).unwrap();
    assert_eq!(fs.getxattr(f1.ino, b"user.tag").unwrap(), b"v2");
    assert_eq!(fs.listxattr(f1.ino).unwrap(), b"user.tag\0");
    fs.removexattr(f1.ino, b"user.tag").unwrap();
    assert!(matches!(
        fs.getxattr(f1.ino, b"user.tag"),
        Err(FsError::NoData)
    ));

    // Rename flags: NOREPLACE & EXCHANGE.
    let (f2, fh2) = fs.create(dir_b.ino, b"f2", 0o644, 2, 0, 0, 0).unwrap();
    fs.write(f2.ino, fh2, 0, b"two").unwrap();
    fs.release(f2.ino, fh2).unwrap();

    assert!(matches!(
        fs.rename(dir_a.ino, b"f1", dir_b.ino, b"f2", RENAME_NOREPLACE),
        Err(FsError::AlreadyExists)
    ));

    fs.rename(dir_a.ino, b"f1", dir_b.ino, b"f2", RENAME_EXCHANGE)
        .unwrap();
    assert_eq!(fs.read_file("/a/f1").unwrap(), b"two");
    assert_eq!(fs.read_file("/b/f2").unwrap(), b"one");

    // Prevent moving dir into its own descendant.
    let sub = fs.mkdir(dir_a.ino, b"sub", 0o755, 0, 0, 0).unwrap();
    assert!(matches!(
        fs.rename(ROOT_INO, b"a", sub.ino, b"loop", 0),
        Err(FsError::InvalidArg(_))
    ));

    // Non-empty rmdir fails.
    assert!(matches!(
        fs.rmdir(ROOT_INO, b"a"),
        Err(FsError::NotEmpty)
    ));

    // Readdir pagination.
    let all = fs.readdir(dir_a.ino, 0).unwrap();
    assert_eq!(all[0].name, b".");
    assert_eq!(all[1].name, b"..");
    let rest = fs.readdir(dir_a.ino, all[1].offset).unwrap();
    assert_eq!(rest.len(), all.len() - 2);
}

#[test]
fn unlink_while_open_keeps_data_until_close_and_forget() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();
    let (f, fh) = fs.create(ROOT_INO, b"ephemeral", 0o644, 2, 0, 0, 0).unwrap();
    fs.write(f.ino, fh, 0, b"still alive").unwrap();

    // Unlink while handle is open and lookup_count == 1.
    fs.unlink(ROOT_INO, b"ephemeral").unwrap();
    assert!(matches!(fs.lookup(ROOT_INO, b"ephemeral"), Err(FsError::NotFound)));

    // Still readable via open fh.
    assert_eq!(fs.read(f.ino, fh, 0, 64).unwrap(), b"still alive");
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 1);

    // Release fh (lookup_count still 1 -> still alive).
    fs.release(f.ino, fh).unwrap();
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 1);

    // Forget -> orphan inode and its chunk are garbage collected.
    fs.forget(f.ino, 1);
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 0);
    assert!(matches!(fs.getattr(f.ino), Err(FsError::NotFound)));
}

#[test]
fn instant_cow_snapshots_preserve_and_restore_state() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();
    fs.write_file("/notes/plan.md", b"v1 plan").unwrap();
    fs.write_file("/shared.bin", &vec![0x7Au8; 4096]).unwrap();

    fs.snapshot_create("snap-v1", "initial").unwrap();
    assert_eq!(fs.snapshot_list().unwrap().len(), 1);

    // Mutate and delete live workspace after snapshot.
    fs.write_file("/notes/plan.md", b"v2 overwritten plan").unwrap();
    fs.write_file("/extra.txt", b"should vanish on restore").unwrap();
    fs.remove_path("/shared.bin", false).unwrap();

    // 4 chunks total: v1 plan + shared.bin (pinned by snap-v1), plus v2 plan + extra.txt (live).
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 4);

    // Restore snap-v1.
    fs.snapshot_restore("snap-v1").unwrap();
    assert_eq!(fs.read_file("/notes/plan.md").unwrap(), b"v1 plan");
    assert_eq!(fs.read_file("/shared.bin").unwrap(), vec![0x7Au8; 4096]);
    assert!(matches!(fs.read_file("/extra.txt"), Err(FsError::NotFound)));

    // Unused chunks from post-snapshot writes were GC'd on restore.
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 2);

    // Deleting snapshot leaves live files completely intact.
    fs.snapshot_delete("snap-v1").unwrap();
    assert_eq!(fs.snapshot_list().unwrap().len(), 0);
    assert_eq!(fs.read_file("/notes/plan.md").unwrap(), b"v1 plan");
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 2);
}

#[test]
fn crash_recovery_gc_on_reopen() {
    let path = temp_db_path("crash_gc");
    let _ = std::fs::remove_file(&path);

    {
        let fs = SqliteFs::open(&path, small_cfg()).unwrap();
        let (f, fh) = fs.create(ROOT_INO, b"orphan", 0o644, 2, 0, 0, 0).unwrap();
        fs.write(f.ino, fh, 0, b"leaked chunk data").unwrap();
        // Unlink without closing/forgetting to simulate abrupt crash.
        fs.unlink(ROOT_INO, b"orphan").unwrap();
        assert_eq!(fs.storage_stats().unwrap().unique_chunks, 1);
    }

    // Reopening runs crash recovery GC and frees the orphaned inode & chunk.
    let fs = SqliteFs::open(&path, small_cfg()).unwrap();
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 0);
    drop(fs);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn writeback_read_your_own_writes_and_drop_durability() {
    let path = temp_db_path("wb_drop");
    let _ = std::fs::remove_file(&path);
    let payload: Vec<u8> = (0..(150 * 1024)).map(|i| (i % 251) as u8).collect();

    {
        let cfg = FsConfig {
            chunk_size: 4096,
            writeback_max_bytes: 16 * 1024 * 1024,
            flush_interval_ms: 5000, // Long interval so data stays buffered until drop!
            ..Default::default()
        };
        let fs = SqliteFs::open(&path, cfg).unwrap();
        let (attr, fh) = fs.create(ROOT_INO, b"wb.bin", 0o644, 2, 0, 0, 0).unwrap();

        // Write in small 1 KiB steps without calling fsync.
        for (idx, chunk) in payload.chunks(1024).enumerate() {
            fs.write(attr.ino, fh, (idx * 1024) as u64, chunk).unwrap();
        }

        // Read-your-own-writes immediately from write-back buffer.
        assert_eq!(fs.getattr(attr.ino).unwrap().size, payload.len() as u64);
        assert_eq!(fs.read(attr.ino, fh, 0, payload.len() as u32).unwrap(), payload);
        fs.release(attr.ino, fh).unwrap();
        // Drop triggers clean background-thread shutdown + final flush_all().
    }

    let fs2 = SqliteFs::open(&path, small_cfg()).unwrap();
    assert_eq!(fs2.read_file("/wb.bin").unwrap(), payload);
    drop(fs2);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn writeback_partial_writes_truncate_and_snapshot_consistency() {
    let cfg = FsConfig {
        chunk_size: 4096,
        writeback_max_bytes: 8 * 1024 * 1024,
        flush_interval_ms: 5000,
        ..Default::default()
    };
    let fs = SqliteFs::open_in_memory(cfg).unwrap();
    let (attr, fh) = fs.create(ROOT_INO, b"doc.bin", 0o644, 2, 0, 0, 0).unwrap();
    fs.write(attr.ino, fh, 0, &vec![b'A'; 10_000]).unwrap();
    fs.write(attr.ino, fh, 4000, &vec![b'B'; 500]).unwrap();

    // Snapshot automatically flushes dirty chunks first.
    fs.snapshot_create("s1", "before truncate").unwrap();

    // Truncate down and mutate.
    fs.setattr(
        attr.ino,
        SetAttr {
            size: Some(2048),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(fs.read(attr.ino, fh, 0, 4096).unwrap().len(), 2048);

    // Restore brings back exact pre-truncate content.
    fs.snapshot_restore("s1").unwrap();
    let restored = fs.read_file("/doc.bin").unwrap();
    assert_eq!(restored.len(), 10_000);
    assert!(restored[..4000].iter().all(|&b| b == b'A'));
    assert!(restored[4000..4500].iter().all(|&b| b == b'B'));
    assert!(restored[4500..].iter().all(|&b| b == b'A'));
}

#[test]
fn negative_dentry_cache_invalidation() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();

    // Populate negative cache entry.
    assert!(matches!(fs.lookup(ROOT_INO, b"ghost.txt"), Err(FsError::NotFound)));
    assert!(matches!(fs.lookup(ROOT_INO, b"ghost.txt"), Err(FsError::NotFound)));

    // Create must invalidate the negative cache entry.
    let (attr, fh) = fs.create(ROOT_INO, b"ghost.txt", 0o644, 2, 0, 0, 0).unwrap();
    let hit = fs.lookup(ROOT_INO, b"ghost.txt").unwrap();
    assert_eq!(hit.ino, attr.ino);
    fs.forget(hit.ino, 1);
    fs.release(attr.ino, fh).unwrap();

    // Unlink must replace the positive cache entry with a negative one.
    fs.unlink(ROOT_INO, b"ghost.txt").unwrap();
    assert!(matches!(fs.lookup(ROOT_INO, b"ghost.txt"), Err(FsError::NotFound)));
}

#[test]
fn temp_file_unlink_before_flush_skips_disk() {
    let cfg = FsConfig {
        chunk_size: 4096,
        writeback_max_bytes: 8 * 1024 * 1024,
        flush_interval_ms: 5000,
        ..Default::default()
    };
    let fs = SqliteFs::open_in_memory(cfg).unwrap();
    let (attr, fh) = fs.create(ROOT_INO, b"tmp.dat", 0o644, 2, 0, 0, 0).unwrap();
    fs.write(attr.ino, fh, 0, &vec![0x55u8; 32 * 1024]).unwrap();
    fs.unlink(ROOT_INO, b"tmp.dat").unwrap();
    fs.release(attr.ino, fh).unwrap();
    fs.forget(attr.ino, 1);
    fs.flush_all().unwrap();

    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 0);
}

#[test]
fn concurrent_readers_and_writers_stress() {
    use std::sync::Arc;
    use std::thread;

    let path = temp_db_path("concurrent_rw");
    let _ = std::fs::remove_file(&path);

    let cfg = FsConfig {
        chunk_size: 4096,
        writeback_max_bytes: 256 * 1024, // Force frequent mid-flight flushes!
        flush_interval_ms: 5,
        read_cache_bytes: 2 * 1024 * 1024,
        reader_pool_size: 4,
        ..Default::default()
    };
    let fs = Arc::new(SqliteFs::open(&path, cfg).unwrap());

    // Pre-create a shared read-only file.
    let shared_data: Vec<u8> = (0..(64 * 1024)).map(|i| (i * 7 % 256) as u8).collect();
    fs.write_file("/shared.bin", &shared_data).unwrap();
    fs.flush_all().unwrap();

    let mut handles = Vec::new();

    // 4 concurrent reader threads hitting both LRU cache and WAL reader pool.
    for _ in 0..4 {
        let fs = fs.clone();
        let expected = shared_data.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..50 {
                let got = fs.read_file("/shared.bin").unwrap();
                assert_eq!(got, expected);
            }
        }));
    }

    // 2 concurrent writer threads writing & verifying distinct files.
    for wid in 0..2u8 {
        let fs = fs.clone();
        handles.push(thread::spawn(move || {
            let fname = format!("/writer_{wid}.bin");
            for iter in 0..40u8 {
                let data = vec![wid.wrapping_add(iter); 12 * 1024];
                fs.write_file(&fname, &data).unwrap();
                let got = fs.read_file(&fname).unwrap();
                assert_eq!(got, data);
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    fs.flush_all().unwrap();
    assert_eq!(fs.read_file("/shared.bin").unwrap(), shared_data);
    drop(fs);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn stale_cache_insert_rejected_after_epoch_bump() {
    use sqlitefs_core::cache::MetadataCache;

    let mut cache = MetadataCache::default();
    let e0 = cache.epoch();
    // Simulate a writer creating "race.txt" (bumping epoch).
    cache.insert_dentry(ROOT_INO, b"race.txt", Some(42));
    assert_ne!(cache.epoch(), e0);

    // Late reader tries to cache its stale negative ENOENT from epoch `e0`.
    let inserted = cache.insert_dentry_if_epoch(e0, ROOT_INO, b"race.txt", None);
    assert!(!inserted);
    assert_eq!(cache.get_dentry(ROOT_INO, b"race.txt"), Some(Some(42)));

    // Same guarantee for extent cache.
    let e1 = cache.epoch();
    cache.invalidate_extents_for_ino(42);
    assert!(!cache.insert_extent_if_epoch(e1, 42, 0, None));
    assert_eq!(cache.get_extent(42, 0), None);
}

#[test]
fn concurrent_create_and_mkdir_return_eexist_never_eio() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let path = temp_db_path("race_create");
    let _ = std::fs::remove_file(&path);
    let fs = Arc::new(SqliteFs::open(&path, small_cfg()).unwrap());

    // 8 threads racing create() on the same filename.
    let barrier = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let fs = fs.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                fs.create(ROOT_INO, b"contended.txt", 0o644, 2, 0, 0, 0)
            })
        })
        .collect();

    let mut ok = 0;
    let mut exist = 0;
    for h in handles {
        match h.join().unwrap() {
            Ok((a, fh)) => {
                ok += 1;
                fs.release(a.ino, fh).unwrap();
                fs.forget(a.ino, 1);
            }
            Err(FsError::AlreadyExists) => exist += 1,
            Err(other) => panic!("unexpected error from racing create: {other:?}"),
        }
    }
    assert_eq!(ok, 1);
    assert_eq!(exist, 7);

    // 8 threads racing mkdir() on the same directory name.
    let barrier = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let fs = fs.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                fs.mkdir(ROOT_INO, b"contended_dir", 0o755, 0, 0, 0)
            })
        })
        .collect();

    let mut ok = 0;
    let mut exist = 0;
    for h in handles {
        match h.join().unwrap() {
            Ok(a) => {
                ok += 1;
                fs.forget(a.ino, 1);
            }
            Err(FsError::AlreadyExists) => exist += 1,
            Err(other) => panic!("unexpected error from racing mkdir: {other:?}"),
        }
    }
    assert_eq!(ok, 1);
    assert_eq!(exist, 7);

    // Root nlink must be exact: 2 + 1 (contended_dir) = 3.
    assert_eq!(fs.getattr(ROOT_INO).unwrap().nlink, 3);
    drop(fs);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn killpriv_clears_suid_sgid_on_write_truncate_chown() {
    use sqlitefs_core::{S_ISGID, S_ISUID};

    let path = temp_db_path("killpriv");
    let _ = std::fs::remove_file(&path);

    {
        let cfg = FsConfig {
            chunk_size: 4096,
            writeback_max_bytes: 8 * 1024 * 1024,
            flush_interval_ms: 5000,
            ..Default::default()
        };
        let fs = SqliteFs::open(&path, cfg).unwrap();

        // 1. Write clears both S_ISUID and S_ISGID (since S_IXGRP is set).
        let (f, fh) = fs.create(ROOT_INO, b"suid.bin", 0o6755, 2, 0, 0, 0).unwrap();
        assert_eq!(f.mode & (S_ISUID | S_ISGID), S_ISUID | S_ISGID);
        fs.write(f.ino, fh, 0, b"payload").unwrap();
        assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o0755);

        // 2. Re-enable 0o6755, then truncate via setattr clears both bits.
        fs.setattr(f.ino, SetAttr { mode: Some(0o6755), ..Default::default() }).unwrap();
        assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o6755);
        fs.setattr(f.ino, SetAttr { size: Some(3), ..Default::default() }).unwrap();
        assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o0755);

        // 3. Re-enable 0o6755, then chown clears both bits.
        fs.setattr(f.ino, SetAttr { mode: Some(0o6755), ..Default::default() }).unwrap();
        fs.setattr(f.ino, SetAttr { uid: Some(1000), ..Default::default() }).unwrap();
        assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o0755);

        // 4. Re-enable 0o6755, then open with O_TRUNC clears both bits.
        fs.setattr(f.ino, SetAttr { mode: Some(0o6755), ..Default::default() }).unwrap();
        let fh2 = fs.open_inode(f.ino, 0o1002 /* O_RDWR | O_TRUNC */).unwrap();
        assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o0755);
        fs.release(f.ino, fh2).unwrap();
        fs.release(f.ino, fh).unwrap();

        // 5. Mode 0o2644 (S_ISGID without S_IXGRP) keeps S_ISGID on write.
        let (f2, fh3) = fs.create(ROOT_INO, b"mandatory.bin", 0o2644, 2, 0, 0, 0).unwrap();
        fs.write(f2.ino, fh3, 0, b"data").unwrap();
        assert_eq!(fs.getattr(f2.ino).unwrap().mode & 0o7777, 0o2644);
        fs.release(f2.ino, fh3).unwrap();
    }

    // Verify cleared mode persisted across reopen.
    let fs2 = SqliteFs::open(&path, small_cfg()).unwrap();
    assert_eq!(fs2.stat_path("/suid.bin").unwrap().mode & 0o7777, 0o0755);
    assert_eq!(fs2.stat_path("/mandatory.bin").unwrap().mode & 0o7777, 0o2644);
    drop(fs2);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn snapshot_refcounts_accurate_and_fast_with_many_chunks() {
    let fs = SqliteFs::open_in_memory(small_cfg()).unwrap();

    // 500 unique 4 KiB chunks (~2 MiB) across two files.
    let mut big = vec![0u8; 500 * 4096];
    for c in 0..500usize {
        let base = c * 4096;
        big[base..base + 4].copy_from_slice(&(c as u32).to_le_bytes());
    }
    fs.write_file("/big1.bin", &big).unwrap();
    fs.write_file("/big2.bin", &big[..200 * 4096]).unwrap(); // Shares 200 chunks!

    let t0 = std::time::Instant::now();
    fs.snapshot_create("many", "500 unique chunks").unwrap();
    assert!(t0.elapsed().as_secs() < 5, "snapshot_create took too long");

    // Mutate and remove live files.
    fs.remove_path("/big1.bin", false).unwrap();
    fs.write_file("/big2.bin", b"replaced").unwrap();
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 501);

    // Restore and confirm exact byte match and GC of replaced chunk.
    let t1 = std::time::Instant::now();
    fs.snapshot_restore("many").unwrap();
    assert!(t1.elapsed().as_secs() < 5, "snapshot_restore took too long");
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 500);
    assert_eq!(fs.read_file("/big1.bin").unwrap(), big);

    // Delete snapshot leaves live files intact.
    fs.snapshot_delete("many").unwrap();
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 500);
    assert_eq!(fs.read_file("/big2.bin").unwrap(), &big[..200 * 4096]);
}

#[test]
fn external_process_mutation_detected_via_data_version() {
    let path = temp_db_path("data_version");
    let _ = std::fs::remove_file(&path);

    let per_op_cfg = FsConfig {
        chunk_size: 4096,
        external_check_interval_ms: 0,
        ..Default::default()
    };
    let fs_a = SqliteFs::open(&path, per_op_cfg).unwrap();
    fs_a.write_file("/note.txt", b"initial").unwrap();
    fs_a.flush_all().unwrap();
    assert_eq!(fs_a.read_file("/note.txt").unwrap(), b"initial");
    // Prime negative dentry cache on fs_a for "/added.txt".
    assert!(matches!(fs_a.read_file("/added.txt"), Err(FsError::NotFound)));

    // Simulate external CLI process modifying the same DB.
    {
        let fs_b = SqliteFs::open(&path, small_cfg()).unwrap();
        fs_b.write_file("/note.txt", b"updated externally").unwrap();
        fs_b.write_file("/added.txt", b"brand new").unwrap();
        fs_b.fsync(ROOT_INO, false).unwrap();
    }

    // fs_a automatically detects PRAGMA data_version change and invalidates caches.
    assert_eq!(fs_a.read_file("/note.txt").unwrap(), b"updated externally");
    assert_eq!(fs_a.read_file("/added.txt").unwrap(), b"brand new");

    // External deletion also visible immediately.
    {
        let fs_b = SqliteFs::open(&path, small_cfg()).unwrap();
        fs_b.remove_path("/added.txt", false).unwrap();
        fs_b.fsync(ROOT_INO, false).unwrap();
    }
    assert!(matches!(fs_a.read_file("/added.txt"), Err(FsError::NotFound)));

    // Default 50ms throttled handle sees external edits immediately via explicit refresh.
    let fs_throttled = SqliteFs::open(&path, small_cfg()).unwrap();
    assert_eq!(fs_throttled.read_file("/note.txt").unwrap(), b"updated externally");
    {
        let fs_b = SqliteFs::open(&path, small_cfg()).unwrap();
        fs_b.write_file("/note.txt", b"after explicit refresh").unwrap();
        fs_b.fsync(ROOT_INO, false).unwrap();
    }
    assert!(fs_throttled.refresh_if_externally_modified().unwrap());
    assert_eq!(
        fs_throttled.read_file("/note.txt").unwrap(),
        b"after explicit refresh"
    );

    drop(fs_throttled);
    drop(fs_a);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn fsync_and_syncfs_persist_writeback_immediately() {
    let path = temp_db_path("syncfs");
    let _ = std::fs::remove_file(&path);

    let cfg = FsConfig {
        chunk_size: 4096,
        writeback_max_bytes: 16 * 1024 * 1024,
        flush_interval_ms: 60_000, // Never auto-flush during test!
        ..Default::default()
    };
    let fs1 = SqliteFs::open(&path, cfg).unwrap();
    fs1.write_file("/durable.txt", b"must survive crash right now").unwrap();
    fs1.syncfs().unwrap();

    // Open a second handle while fs1 is still alive and holding its writeback buffer.
    let fs2 = SqliteFs::open(&path, small_cfg()).unwrap();
    assert_eq!(
        fs2.read_file("/durable.txt").unwrap(),
        b"must survive crash right now"
    );

    drop(fs2);
    drop(fs1);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}
