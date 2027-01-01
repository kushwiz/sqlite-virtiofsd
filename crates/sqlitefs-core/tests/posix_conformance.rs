use std::sync::atomic::{AtomicU64, Ordering};

use sqlitefs_core::types::{
    FALLOC_FL_KEEP_SIZE, FALLOC_FL_PUNCH_HOLE, O_APPEND, O_RDONLY, O_RDWR, O_TRUNC, O_WRONLY,
    S_ISGID, S_ISUID,
};
use sqlitefs_core::{
    FsConfig, FsError, InodeKind, SetAttr, SqliteFs, RENAME_EXCHANGE, RENAME_NOREPLACE, ROOT_INO,
    SEEK_DATA, SEEK_HOLE, XATTR_CREATE, XATTR_REPLACE,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> std::path::PathBuf {
    let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "sqlitefs_conformance_{}_{}_{}.db",
        label,
        std::process::id(),
        id
    ))
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

fn cfg() -> FsConfig {
    FsConfig {
        chunk_size: 4096,
        ..Default::default()
    }
}

fn assert_fsck_ok(fs: &SqliteFs) {
    let r = fs.fsck().unwrap();
    assert!(r.ok, "fsck failed: {:?}", r.errors);
    assert!(r.sqlite_integrity_ok);
    assert!(r.foreign_keys_ok);
}

#[test]
fn posix_mkdir_rmdir_nlink_and_errors() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();

    assert!(matches!(
        fs.mkdir(ROOT_INO, b".", 0o755, 0, 0, 0),
        Err(FsError::AlreadyExists)
    ));
    assert!(matches!(
        fs.mkdir(ROOT_INO, b"..", 0o755, 0, 0, 0),
        Err(FsError::AlreadyExists)
    ));
    assert!(matches!(
        fs.rmdir(ROOT_INO, b"."),
        Err(FsError::InvalidArg(_))
    ));
    assert!(matches!(
        fs.rmdir(ROOT_INO, b".."),
        Err(FsError::InvalidArg(_))
    ));
    assert!(matches!(
        fs.rmdir(ROOT_INO, b"missing"),
        Err(FsError::NotFound)
    ));

    let d1 = fs.mkdir(ROOT_INO, b"d1", 0o755, 0o022, 1000, 1000).unwrap();
    assert_eq!(d1.mode & 0o777, 0o755 & !0o022);
    assert_eq!(d1.nlink, 2);
    assert_eq!(fs.getattr(ROOT_INO).unwrap().nlink, 3);

    // Duplicate mkdir -> EEXIST.
    assert!(matches!(
        fs.mkdir(ROOT_INO, b"d1", 0o755, 0, 0, 0),
        Err(FsError::AlreadyExists)
    ));

    let d2 = fs.mkdir(d1.ino, b"d2", 0o700, 0, 0, 0).unwrap();
    assert_eq!(fs.getattr(d1.ino).unwrap().nlink, 3);

    // Non-empty rmdir -> ENOTEMPTY.
    assert!(matches!(fs.rmdir(ROOT_INO, b"d1"), Err(FsError::NotEmpty)));

    // unlink on dir -> EISDIR.
    assert!(matches!(fs.unlink(ROOT_INO, b"d1"), Err(FsError::IsDir)));

    // Create file inside d2 and verify rmdir on file -> ENOTDIR.
    let (f, fh) = fs.create(d2.ino, b"file", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.release(f.ino, fh).unwrap();
    assert!(matches!(fs.rmdir(d2.ino, b"file"), Err(FsError::NotDir)));
    assert!(matches!(fs.mkdir(f.ino, b"sub", 0o755, 0, 0, 0), Err(FsError::NotDir)));
    assert!(matches!(fs.opendir(f.ino, O_RDONLY), Err(FsError::NotDir)));

    fs.unlink(d2.ino, b"file").unwrap();
    fs.rmdir(d1.ino, b"d2").unwrap();
    assert_eq!(fs.getattr(d1.ino).unwrap().nlink, 2);
    fs.rmdir(ROOT_INO, b"d1").unwrap();
    assert_eq!(fs.getattr(ROOT_INO).unwrap().nlink, 2);

    assert_fsck_ok(&fs);
}

#[test]
fn posix_link_unlink_and_open_unlinked_lifecycle() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();

    let d = fs.mkdir(ROOT_INO, b"dir", 0o755, 0, 0, 0).unwrap();
    // Hardlink to directory forbidden.
    assert!(matches!(
        fs.link(d.ino, ROOT_INO, b"d_link"),
        Err(FsError::PermissionDenied)
    ));

    let (f, fh) = fs.create(d.ino, b"orig", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(f.ino, fh, 0, b"payload").unwrap();

    let h1 = fs.link(f.ino, ROOT_INO, b"hard1").unwrap();
    assert_eq!(h1.ino, f.ino);
    assert_eq!(h1.nlink, 2);
    assert!(matches!(
        fs.link(f.ino, ROOT_INO, b"hard1"),
        Err(FsError::AlreadyExists)
    ));

    fs.unlink(d.ino, b"orig").unwrap();
    assert_eq!(fs.getattr(f.ino).unwrap().nlink, 1);

    // Unlink last link while open.
    fs.unlink(ROOT_INO, b"hard1").unwrap();
    assert_eq!(fs.getattr(f.ino).unwrap().nlink, 0);
    assert_eq!(fs.read(f.ino, fh, 0, 64).unwrap(), b"payload");

    // Live fsck allows active open-unlinked inode.
    assert_fsck_ok(&fs);

    // reset_session() clears handles and GCs the unlinked inode cleanly.
    fs.reset_session().unwrap();
    assert!(matches!(fs.getattr(f.ino), Err(FsError::NotFound)));
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 0);
    assert_fsck_ok(&fs);
}

#[test]
fn posix_rename_and_renameat2_matrix() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();
    let d1 = fs.mkdir(ROOT_INO, b"d1", 0o755, 0, 0, 0).unwrap();
    let d2 = fs.mkdir(ROOT_INO, b"d2", 0o755, 0, 0, 0).unwrap();
    let empty_dir = fs.mkdir(d1.ino, b"empty", 0o755, 0, 0, 0).unwrap();
    let nonempty_dir = fs.mkdir(d2.ino, b"nonempty", 0o755, 0, 0, 0).unwrap();
    let (nf, nfh) = fs
        .create(nonempty_dir.ino, b"inside", 0o644, O_RDWR, 0, 0, 0)
        .unwrap();
    fs.release(nf.ino, nfh).unwrap();

    let (f1, fh1) = fs.create(d1.ino, b"f1", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(f1.ino, fh1, 0, b"one").unwrap();
    fs.release(f1.ino, fh1).unwrap();
    let (f2, fh2) = fs.create(d2.ino, b"f2", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(f2.ino, fh2, 0, b"two").unwrap();
    fs.release(f2.ino, fh2).unwrap();

    // Self rename is a no-op.
    fs.rename(d1.ino, b"f1", d1.ino, b"f1", 0).unwrap();
    // Mutually exclusive flags rejected.
    assert!(matches!(
        fs.rename(d1.ino, b"f1", d2.ino, b"f2", RENAME_NOREPLACE | RENAME_EXCHANGE),
        Err(FsError::InvalidArg(_))
    ));
    // File over dir -> EISDIR; dir over file -> ENOTDIR; dir over nonempty dir -> ENOTEMPTY.
    assert!(matches!(
        fs.rename(d1.ino, b"f1", d1.ino, b"empty", 0),
        Err(FsError::IsDir)
    ));
    assert!(matches!(
        fs.rename(d1.ino, b"empty", d2.ino, b"f2", 0),
        Err(FsError::NotDir)
    ));
    assert!(matches!(
        fs.rename(d1.ino, b"empty", d2.ino, b"nonempty", 0),
        Err(FsError::NotEmpty)
    ));
    // RENAME_NOREPLACE rejects existing target.
    assert!(matches!(
        fs.rename(d1.ino, b"f1", d2.ino, b"f2", RENAME_NOREPLACE),
        Err(FsError::AlreadyExists)
    ));
    // RENAME_EXCHANGE rejects missing target.
    assert!(matches!(
        fs.rename(d1.ino, b"f1", d2.ino, b"nope", RENAME_EXCHANGE),
        Err(FsError::NotFound)
    ));

    // Exchange dir across parents with file: updates both parents' nlink accurately!
    let d1_nlink_before = fs.getattr(d1.ino).unwrap().nlink;
    let d2_nlink_before = fs.getattr(d2.ino).unwrap().nlink;
    fs.rename(d1.ino, b"empty", d2.ino, b"f2", RENAME_EXCHANGE)
        .unwrap();
    assert_eq!(fs.getattr(d1.ino).unwrap().nlink, d1_nlink_before - 1);
    assert_eq!(fs.getattr(d2.ino).unwrap().nlink, d2_nlink_before + 1);
    assert_eq!(fs.lookup(d2.ino, b"f2").unwrap().ino, empty_dir.ino);
    assert_eq!(fs.lookup(d1.ino, b"empty").unwrap().ino, f2.ino);

    // Move dir into descendant rejected.
    assert!(matches!(
        fs.rename(ROOT_INO, b"d2", nonempty_dir.ino, b"loop", 0),
        Err(FsError::InvalidArg(_))
    ));
    // Exchange ancestor with descendant rejected.
    assert!(matches!(
        fs.rename(ROOT_INO, b"d2", d2.ino, b"nonempty", RENAME_EXCHANGE),
        Err(FsError::InvalidArg(_))
    ));

    // Overwrite file atomically.
    fs.rename(d1.ino, b"f1", d1.ino, b"empty", 0).unwrap();
    assert_eq!(fs.read_file("/d1/empty").unwrap(), b"one");

    assert_fsck_ok(&fs);
}

#[test]
fn posix_open_flags_and_write_semantics() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();
    let (f, fh_rw) = fs.create(ROOT_INO, b"modes.txt", 0o6755, O_RDWR, 0, 0, 0).unwrap();
    assert_eq!(f.mode & (S_ISUID | S_ISGID), S_ISUID | S_ISGID);
    fs.write(f.ino, fh_rw, 0, b"hello ").unwrap();
    fs.release(f.ino, fh_rw).unwrap();

    // O_RDONLY rejects write.
    let fh_ro = fs.open_inode(f.ino, O_RDONLY).unwrap();
    assert!(matches!(fs.write(f.ino, fh_ro, 0, b"x"), Err(FsError::BadFd)));
    assert_eq!(fs.read(f.ino, fh_ro, 0, 64).unwrap(), b"hello ");
    fs.release(f.ino, fh_ro).unwrap();

    // O_WRONLY rejects read.
    let fh_wo = fs.open_inode(f.ino, O_WRONLY | O_APPEND).unwrap();
    assert!(matches!(fs.read(f.ino, fh_wo, 0, 64), Err(FsError::BadFd)));
    // O_APPEND ignores passed offset and appends at EOF.
    fs.write(f.ino, fh_wo, 0, b"world").unwrap();
    fs.release(f.ino, fh_wo).unwrap();
    assert_eq!(fs.read_file("/modes.txt").unwrap(), b"hello world");
    // killpriv cleared suid/sgid on write.
    assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o0755);

    // O_TRUNC with O_WRONLY clears content and killpriv bits.
    fs.setattr(f.ino, SetAttr { mode: Some(0o6755), ..Default::default() })
        .unwrap();
    let fh_tr = fs.open_inode(f.ino, O_WRONLY | O_TRUNC).unwrap();
    fs.release(f.ino, fh_tr).unwrap();
    assert_eq!(fs.getattr(f.ino).unwrap().size, 0);
    assert_eq!(fs.getattr(f.ino).unwrap().mode & 0o7777, 0o0755);

    // O_TRUNC with O_RDONLY does NOT truncate.
    fs.write_file("/modes.txt", b"keep").unwrap();
    let fh_rot = fs.open_inode(f.ino, O_RDONLY | O_TRUNC).unwrap();
    fs.release(f.ino, fh_rot).unwrap();
    assert_eq!(fs.read_file("/modes.txt").unwrap(), b"keep");

    assert_fsck_ok(&fs);
}

#[test]
fn posix_fallocate_sparse_and_lseek_enxio() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();
    let (f, fh) = fs.create(ROOT_INO, b"sparse.bin", 0o644, O_RDWR, 0, 0, 0).unwrap();

    // Empty file: SEEK_DATA / SEEK_HOLE at 0 -> ENXIO.
    assert!(matches!(fs.lseek(f.ino, 0, SEEK_DATA), Err(FsError::Nxio)));
    assert!(matches!(fs.lseek(f.ino, 0, SEEK_HOLE), Err(FsError::Nxio)));

    // Extend file via fallocate (creates sparse hole 0..16KiB).
    fs.fallocate(f.ino, 0, 0, 16 * 1024).unwrap();
    assert_eq!(fs.getattr(f.ino).unwrap().size, 16 * 1024);
    assert!(matches!(fs.lseek(f.ino, 0, SEEK_DATA), Err(FsError::Nxio)));
    assert_eq!(fs.lseek(f.ino, 0, SEEK_HOLE).unwrap(), 0);

    // Write data in chunk 2 (8KiB..12KiB).
    let block = vec![0xABu8; 4096];
    fs.write(f.ino, fh, 8192, &block).unwrap();
    assert_eq!(fs.lseek(f.ino, 0, SEEK_DATA).unwrap(), 8192);
    assert_eq!(fs.lseek(f.ino, 8192, SEEK_HOLE).unwrap(), 12288);
    assert!(matches!(fs.lseek(f.ino, 16 * 1024, SEEK_DATA), Err(FsError::Nxio)));

    // Punch hole inside chunk 2.
    fs.fallocate(f.ino, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, 9000, 1000)
        .unwrap();
    let got = fs.read(f.ino, fh, 8192, 4096).unwrap();
    assert!(got[..808].iter().all(|&b| b == 0xAB));
    assert!(got[808..1808].iter().all(|&b| b == 0));
    assert!(got[1808..].iter().all(|&b| b == 0xAB));

    // Punch hole without KEEP_SIZE -> EOPNOTSUPP.
    assert!(matches!(
        fs.fallocate(f.ino, FALLOC_FL_PUNCH_HOLE, 0, 100),
        Err(FsError::NotSupported)
    ));

    fs.release(f.ino, fh).unwrap();
    assert_fsck_ok(&fs);
}

#[test]
fn posix_symlinks_xattrs_namemax_and_non_utf8() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();

    // 255-byte name succeeds; 256-byte name returns ENAMETOOLONG.
    let max_name = vec![b'a'; 255];
    let (f, fh) = fs.create(ROOT_INO, &max_name, 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.release(f.ino, fh).unwrap();
    let too_long = vec![b'a'; 256];
    assert!(matches!(
        fs.create(ROOT_INO, &too_long, 0o644, O_RDWR, 0, 0, 0),
        Err(FsError::NameTooLong)
    ));

    // Raw non-UTF-8 byte filename works identically to Linux ext4/xfs.
    let raw_name: &[u8] = b"bad_\xff\xfe_name";
    let (rf, rfh) = fs.create(ROOT_INO, raw_name, 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(rf.ino, rfh, 0, b"raw").unwrap();
    fs.release(rf.ino, rfh).unwrap();
    let looked = fs.lookup(ROOT_INO, raw_name).unwrap();
    assert_eq!(looked.ino, rf.ino);

    // Symlink.
    let sym = fs
        .symlink(ROOT_INO, b"sym", b"../target\xff", 1000, 1000)
        .unwrap();
    assert_eq!(sym.kind, InodeKind::Symlink);
    assert_eq!(fs.readlink(sym.ino).unwrap(), b"../target\xff");
    assert!(matches!(fs.readlink(rf.ino), Err(FsError::InvalidArg(_))));

    // Xattrs.
    fs.setxattr(rf.ino, b"user.a", b"1", XATTR_CREATE).unwrap();
    assert!(matches!(
        fs.setxattr(rf.ino, b"user.a", b"2", XATTR_CREATE),
        Err(FsError::AlreadyExists)
    ));
    assert!(matches!(
        fs.setxattr(rf.ino, b"user.missing", b"2", XATTR_REPLACE),
        Err(FsError::NoData)
    ));
    fs.setxattr(rf.ino, b"user.b", b"two", XATTR_CREATE).unwrap();
    assert_eq!(fs.listxattr(rf.ino).unwrap(), b"user.a\0user.b\0");
    fs.removexattr(rf.ino, b"user.a").unwrap();
    assert!(matches!(fs.getxattr(rf.ino, b"user.a"), Err(FsError::NoData)));

    assert_fsck_ok(&fs);
}

#[test]
fn posix_copy_file_range_cow_overlap_sparse_and_killpriv() {
    let fs = SqliteFs::open_in_memory(cfg()).unwrap();

    // 1. Aligned full-chunk copy (zero extra physical chunks).
    let src_data: Vec<u8> = (0..(16 * 1024))
        .map(|i| ((i * 19 + (i / 4096) * 37 + 3) & 0xff) as u8)
        .collect();
    let (src, fh_s) = fs.create(ROOT_INO, b"src.bin", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(src.ino, fh_s, 0, &src_data).unwrap();
    let (dst, fh_d) = fs.create(ROOT_INO, b"dst.bin", 0o6755, O_RDWR, 0, 0, 0).unwrap();

    let n = fs
        .copy_file_range(src.ino, fh_s, 0, dst.ino, fh_d, 0, src_data.len() as u64, 0)
        .unwrap();
    assert_eq!(n, src_data.len());
    assert_eq!(fs.read(dst.ino, fh_d, 0, src_data.len() as u32).unwrap(), src_data);
    assert_eq!(fs.storage_stats().unwrap().unique_chunks, 4);
    assert_eq!(fs.getattr(dst.ino).unwrap().mode & 0o7777, 0o0755);

    // 2. Partial aligned-offset copy (head + full middle chunks + tail).
    let (part, fh_p) = fs.create(ROOT_INO, b"part.bin", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.copy_file_range(src.ino, fh_s, 1000, part.ino, fh_p, 1000, 12_000, 0)
        .unwrap();
    assert_eq!(fs.read(part.ino, fh_p, 1000, 12_000).unwrap(), &src_data[1000..13_000]);

    // 3. Unaligned copy.
    let (ua, fh_u) = fs.create(ROOT_INO, b"ua.bin", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.copy_file_range(src.ino, fh_s, 100, ua.ino, fh_u, 500, 9000, 0)
        .unwrap();
    assert_eq!(fs.read(ua.ino, fh_u, 500, 9000).unwrap(), &src_data[100..9100]);

    // 4. Overlapping same-file copy (forward & backward, aligned & unaligned).
    let mut expected = src_data.clone();
    fs.copy_file_range(src.ino, fh_s, 0, src.ino, fh_s, 4096, 8192, 0)
        .unwrap();
    expected.copy_within(0..8192, 4096);
    assert_eq!(fs.read(src.ino, fh_s, 0, expected.len() as u32).unwrap(), expected);

    fs.copy_file_range(src.ino, fh_s, 1000, src.ino, fh_s, 300, 5000, 0)
        .unwrap();
    expected.copy_within(1000..6000, 300);
    assert_eq!(fs.read(src.ino, fh_s, 0, expected.len() as u32).unwrap(), expected);

    // 5. Sparse hole preservation when copying aligned hole over allocated chunk.
    let (sp, fh_sp) = fs.create(ROOT_INO, b"sp.bin", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(sp.ino, fh_sp, 8192, &vec![0xCCu8; 4096]).unwrap();
    fs.copy_file_range(sp.ino, fh_sp, 0, dst.ino, fh_d, 0, 8192, 0)
        .unwrap();
    assert_eq!(fs.read(dst.ino, fh_d, 0, 8192).unwrap(), vec![0u8; 8192]);
    assert!(matches!(fs.lseek(dst.ino, 0, SEEK_DATA), Ok(8192)));

    // 6. O_APPEND destination fd rejected with EBADF.
    let fh_app = fs.open_inode(dst.ino, O_WRONLY | O_APPEND).unwrap();
    assert!(matches!(
        fs.copy_file_range(src.ino, fh_s, 0, dst.ino, fh_app, 0, 100, 0),
        Err(FsError::BadFd)
    ));
    fs.release(dst.ino, fh_app).unwrap();

    fs.release(src.ino, fh_s).unwrap();
    fs.release(dst.ino, fh_d).unwrap();
    fs.release(part.ino, fh_p).unwrap();
    fs.release(ua.ino, fh_u).unwrap();
    fs.release(sp.ino, fh_sp).unwrap();

    let metrics = fs.metrics();
    assert_eq!(metrics.ops_copy_file_range, 6);
    assert!(metrics.bytes_cow_copied >= 16 * 1024);

    assert_fsck_ok(&fs);
}

#[test]
fn backup_to_produces_compact_verified_snapshot() {
    let src_db = temp_db_path("bak_src");
    let dst_db = temp_db_path("bak_dst");
    cleanup_db(&src_db);
    cleanup_db(&dst_db);

    {
        let fs = SqliteFs::open(&src_db, cfg()).unwrap();
        let data = vec![0x5Au8; 64 * 1024];
        fs.write_file("/a.bin", &data).unwrap();
        fs.write_file("/b.bin", &data).unwrap();
        fs.snapshot_create("s1", "before backup").unwrap();
        fs.backup_to(&dst_db).unwrap();
    }

    let bak = SqliteFs::open(&dst_db, cfg()).unwrap();
    assert_fsck_ok(&bak);
    assert_eq!(bak.read_file("/a.bin").unwrap().len(), 64 * 1024);
    assert_eq!(bak.snapshot_list().unwrap().len(), 1);
    assert_eq!(bak.storage_stats().unwrap().unique_chunks, 1);
    drop(bak);

    cleanup_db(&src_db);
    cleanup_db(&dst_db);
}

#[test]
fn fsck_detects_refcount_bitrot_and_orphan_corruption() {
    let path = temp_db_path("corrupt");
    cleanup_db(&path);

    {
        let fs = SqliteFs::open(&path, cfg()).unwrap();
        fs.write_file("/ok.bin", b"integrity test payload").unwrap();
        assert_fsck_ok(&fs);
    }

    // Tamper directly via raw SQLite connection.
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        // 1. Corrupt chunk refcount.
        conn.execute("UPDATE chunks SET refcount = 99", []).unwrap();
        // 2. Flip a byte inside chunk data (bitrot).
        conn.execute(
            "UPDATE chunks SET data = zeroblob(LENGTH(data))",
            [],
        )
        .unwrap();
        // 3. Corrupt inode nlink.
        conn.execute("UPDATE inodes SET nlink = 42 WHERE ino = 2", [])
            .unwrap();
    }

    let fs = SqliteFs::open(&path, cfg()).unwrap();
    let report = fs.fsck().unwrap();
    assert!(!report.ok);
    let joined = report.errors.join("\n");
    assert!(joined.contains("refcount mismatch"), "got: {joined}");
    assert!(joined.contains("SHA-256 mismatch"), "got: {joined}");
    assert!(joined.contains("nlink mismatch"), "got: {joined}");
    drop(fs);

    cleanup_db(&path);
}

#[test]
fn link_and_setattr_preserve_unflushed_writeback_size() {
    let wb_cfg = FsConfig {
        chunk_size: 4096,
        writeback_max_bytes: 16 * 1024 * 1024,
        flush_interval_ms: 60_000, // Keep writes buffered in RAM.
        ..Default::default()
    };
    let fs = SqliteFs::open_in_memory(wb_cfg).unwrap();
    let (f, fh) = fs.create(ROOT_INO, b"orig.txt", 0o644, O_RDWR, 0, 0, 0).unwrap();
    fs.write(f.ino, fh, 0, b"alive").unwrap();

    // link() must report dirty size=5, never stale SQLite size=0.
    let linked = fs.link(f.ino, ROOT_INO, b"hard.txt").unwrap();
    assert_eq!(linked.size, 5);
    assert_eq!(linked.nlink, 2);

    // chmod via setattr() must also preserve dirty size=5.
    let chmodded = fs
        .setattr(
            f.ino,
            SetAttr {
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(chmodded.size, 5);
    assert_eq!(chmodded.mode & 0o777, 0o600);

    // Unlink both while open and verify data is still intact.
    fs.unlink(ROOT_INO, b"orig.txt").unwrap();
    fs.unlink(ROOT_INO, b"hard.txt").unwrap();
    assert_eq!(fs.read(f.ino, fh, 0, 16).unwrap(), b"alive");
    fs.release(f.ino, fh).unwrap();
    fs.forget(f.ino, 2);
    assert_fsck_ok(&fs);
}
