use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension};

use crate::error::{FsError, Result};
use crate::types::{FsConfig, InodeKind, ROOT_INO, S_IFDIR};

pub const SCHEMA_VERSION: &str = "1";

pub(crate) fn now_timespec() -> (u64, u32) {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => (d.as_secs(), d.subsec_nanos()),
        Err(_) => (0, 0),
    }
}

/// Apply performance & durability PRAGMAs, initialize schema if needed,
/// recover any orphan `nlink = 0` inodes left behind by a crash,
/// and return the DB's authoritative chunk size.
pub fn init_db(conn: &Connection, cfg: &FsConfig) -> Result<u32> {
    if cfg.chunk_size == 0 || cfg.chunk_size > 16 * 1024 * 1024 {
        return Err(FsError::InvalidArg(format!(
            "chunk_size must be in 1..=16MiB, got {}",
            cfg.chunk_size
        )));
    }

    conn.execute_batch(&format!(
        "PRAGMA journal_mode = WAL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;
         PRAGMA temp_store = MEMORY;
         PRAGMA synchronous = {};
         PRAGMA cache_size = -{};
         PRAGMA mmap_size = {};",
        cfg.sync_mode.as_pragma_value(),
        cfg.cache_size_kb,
        cfg.mmap_size
    ))?;

    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS meta (
            key   TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS inodes (
            ino            INTEGER PRIMARY KEY,
            kind           INTEGER NOT NULL,
            mode           INTEGER NOT NULL,
            uid            INTEGER NOT NULL,
            gid            INTEGER NOT NULL,
            size           INTEGER NOT NULL,
            nlink          INTEGER NOT NULL,
            atime_sec      INTEGER NOT NULL,
            atime_nsec     INTEGER NOT NULL,
            mtime_sec      INTEGER NOT NULL,
            mtime_nsec     INTEGER NOT NULL,
            ctime_sec      INTEGER NOT NULL,
            ctime_nsec     INTEGER NOT NULL,
            symlink_target BLOB
        );

        CREATE TABLE IF NOT EXISTS dentries (
            parent_ino INTEGER NOT NULL,
            name       BLOB NOT NULL,
            child_ino  INTEGER NOT NULL,
            PRIMARY KEY (parent_ino, name),
            FOREIGN KEY (parent_ino) REFERENCES inodes(ino),
            FOREIGN KEY (child_ino)  REFERENCES inodes(ino)
        );
        CREATE INDEX IF NOT EXISTS idx_dentries_child ON dentries(child_ino);

        CREATE TABLE IF NOT EXISTS chunks (
            hash     BLOB PRIMARY KEY,
            data     BLOB NOT NULL,
            refcount INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS file_extents (
            ino        INTEGER NOT NULL,
            chunk_idx  INTEGER NOT NULL,
            chunk_hash BLOB NOT NULL,
            PRIMARY KEY (ino, chunk_idx),
            FOREIGN KEY (ino)        REFERENCES inodes(ino),
            FOREIGN KEY (chunk_hash) REFERENCES chunks(hash)
        );
        CREATE INDEX IF NOT EXISTS idx_file_extents_hash ON file_extents(chunk_hash);

        CREATE TABLE IF NOT EXISTS xattrs (
            ino   INTEGER NOT NULL,
            name  BLOB NOT NULL,
            value BLOB NOT NULL,
            PRIMARY KEY (ino, name),
            FOREIGN KEY (ino) REFERENCES inodes(ino)
        );

        CREATE TABLE IF NOT EXISTS snapshots (
            name           TEXT PRIMARY KEY,
            created_at_sec INTEGER NOT NULL,
            note           TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS snapshot_inodes (
            snap           TEXT NOT NULL,
            ino            INTEGER NOT NULL,
            kind           INTEGER NOT NULL,
            mode           INTEGER NOT NULL,
            uid            INTEGER NOT NULL,
            gid            INTEGER NOT NULL,
            size           INTEGER NOT NULL,
            nlink          INTEGER NOT NULL,
            atime_sec      INTEGER NOT NULL,
            atime_nsec     INTEGER NOT NULL,
            mtime_sec      INTEGER NOT NULL,
            mtime_nsec     INTEGER NOT NULL,
            ctime_sec      INTEGER NOT NULL,
            ctime_nsec     INTEGER NOT NULL,
            symlink_target BLOB,
            PRIMARY KEY (snap, ino),
            FOREIGN KEY (snap) REFERENCES snapshots(name)
        );

        CREATE TABLE IF NOT EXISTS snapshot_dentries (
            snap       TEXT NOT NULL,
            parent_ino INTEGER NOT NULL,
            name       BLOB NOT NULL,
            child_ino  INTEGER NOT NULL,
            PRIMARY KEY (snap, parent_ino, name),
            FOREIGN KEY (snap) REFERENCES snapshots(name)
        );

        CREATE TABLE IF NOT EXISTS snapshot_extents (
            snap       TEXT NOT NULL,
            ino        INTEGER NOT NULL,
            chunk_idx  INTEGER NOT NULL,
            chunk_hash BLOB NOT NULL,
            PRIMARY KEY (snap, ino, chunk_idx),
            FOREIGN KEY (snap) REFERENCES snapshots(name)
        );
        CREATE INDEX IF NOT EXISTS idx_snapshot_extents_snap_hash ON snapshot_extents(snap, chunk_hash);

        CREATE TABLE IF NOT EXISTS snapshot_xattrs (
            snap  TEXT NOT NULL,
            ino   INTEGER NOT NULL,
            name  BLOB NOT NULL,
            value BLOB NOT NULL,
            PRIMARY KEY (snap, ino, name),
            FOREIGN KEY (snap) REFERENCES snapshots(name)
        );",
    )?;

    let tx = conn.unchecked_transaction()?;

    tx.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', ?1)",
        params![SCHEMA_VERSION],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('chunk_size', ?1)",
        params![cfg.chunk_size.to_string()],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('next_ino', '2')",
        [],
    )?;

    let chunk_size: u32 = tx
        .query_row(
            "SELECT value FROM meta WHERE key = 'chunk_size'",
            [],
            |r| r.get::<_, String>(0),
        )?
        .parse()
        .map_err(|_| FsError::Io("corrupt chunk_size in meta table".into()))?;

    let root_exists: Option<i64> = tx
        .query_row(
            "SELECT ino FROM inodes WHERE ino = ?1",
            params![ROOT_INO as i64],
            |r| r.get(0),
        )
        .optional()?;

    if root_exists.is_none() {
        let (sec, nsec) = now_timespec();
        tx.execute(
            "INSERT INTO inodes (
                ino, kind, mode, uid, gid, size, nlink,
                atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                symlink_target
            ) VALUES (?1, ?2, ?3, 0, 0, 0, 2, ?4, ?5, ?4, ?5, ?4, ?5, NULL)",
            params![
                ROOT_INO as i64,
                InodeKind::Dir as i64,
                (S_IFDIR | 0o755) as i64,
                sec as i64,
                nsec as i64
            ],
        )?;
    }

    // Crash recovery: garbage-collect any orphan inodes (nlink = 0) that were
    // unlinked while open before a crash or unclean shutdown.
    let orphans: Vec<i64> = {
        let mut stmt = tx.prepare("SELECT ino FROM inodes WHERE nlink = 0 AND ino != ?1")?;
        let rows = stmt.query_map(params![ROOT_INO as i64], |r| r.get(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };

    for ino in orphans {
        crate::chunk::delete_all_extents(&tx, ino as u64)?;
        tx.execute("DELETE FROM xattrs WHERE ino = ?1", params![ino])?;
        tx.execute("DELETE FROM dentries WHERE child_ino = ?1", params![ino])?;
        tx.execute("DELETE FROM inodes WHERE ino = ?1", params![ino])?;
    }

    tx.commit()?;
    Ok(chunk_size)
}
