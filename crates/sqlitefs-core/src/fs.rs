use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::cache::{LruBytesCache, MetadataCache};
use crate::chunk::{
    dec_chunk_ref, delete_all_extents, read_range, sha256, truncate_extents, write_range,
};
use crate::error::{FsError, Result};
use crate::fsck::{run_fsck, FsckReport};
use crate::metrics::{FsMetrics, MetricsSnapshot};
use crate::pool::ReaderPool;
use crate::schema::{init_db, now_timespec};
use crate::types::{
    clear_suid_sgid, DirEntry, FsConfig, InodeAttr, InodeKind, SetAttr, SnapshotInfo, StatFs,
    StorageStats, SyncMode, FALLOC_FL_KEEP_SIZE, FALLOC_FL_PUNCH_HOLE, MAX_NAME_LEN, O_ACCMODE,
    O_APPEND, O_RDONLY, O_TRUNC, O_WRONLY, RENAME_EXCHANGE, RENAME_NOREPLACE, ROOT_INO, SEEK_DATA,
    SEEK_HOLE, S_IFMT, XATTR_CREATE, XATTR_REPLACE,
};

#[derive(Debug, Clone, Copy)]
struct OpenHandle {
    ino: u64,
    is_dir: bool,
    flags: u32,
}

#[derive(Default)]
struct HandleTable {
    open_handles: HashMap<u64, OpenHandle>,
    open_counts: HashMap<u64, u64>,
    lookup_counts: HashMap<u64, u64>,
    next_fh: u64,
}

impl HandleTable {
    fn new() -> Self {
        Self {
            open_handles: HashMap::new(),
            open_counts: HashMap::new(),
            lookup_counts: HashMap::new(),
            next_fh: 1,
        }
    }

    fn alloc(&mut self, ino: u64, is_dir: bool, flags: u32) -> u64 {
        let fh = self.next_fh;
        self.next_fh += 1;
        self.open_handles.insert(fh, OpenHandle { ino, is_dir, flags });
        *self.open_counts.entry(ino).or_insert(0) += 1;
        fh
    }

    fn release(&mut self, fh: u64) -> Option<u64> {
        let h = self.open_handles.remove(&fh)?;
        if let Some(cnt) = self.open_counts.get_mut(&h.ino) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.open_counts.remove(&h.ino);
            }
        }
        Some(h.ino)
    }

    fn inc_lookup(&mut self, ino: u64) {
        *self.lookup_counts.entry(ino).or_insert(0) += 1;
    }

    fn dec_lookup(&mut self, ino: u64, nlookup: u64) {
        if ino == ROOT_INO || nlookup == 0 {
            return;
        }
        if let Some(cnt) = self.lookup_counts.get_mut(&ino) {
            *cnt = cnt.saturating_sub(nlookup);
            if *cnt == 0 {
                self.lookup_counts.remove(&ino);
            }
        }
    }

    fn is_referenced(&self, ino: u64) -> bool {
        self.open_counts.contains_key(&ino) || self.lookup_counts.contains_key(&ino)
    }

    fn clear(&mut self) {
        self.open_handles.clear();
        self.open_counts.clear();
        self.lookup_counts.clear();
    }
}

struct DirtyChunk {
    data: Vec<u8>,
    gen: u64,
}

#[derive(Clone, Copy)]
struct DirtyInodeMeta {
    size: u64,
    /// When `Some`, cleared setuid/setgid mode bits to persist on flush (`FUSE_HANDLE_KILLPRIV`).
    mode: Option<u32>,
    mtime_sec: u64,
    mtime_nsec: u32,
    ctime_sec: u64,
    ctime_nsec: u32,
    gen: u64,
}

#[derive(Default)]
struct WriteBackState {
    dirty_chunks: HashMap<(u64, u64), DirtyChunk>,
    flushing_chunks: HashMap<(u64, u64), DirtyChunk>,
    dirty_inodes: HashMap<u64, DirtyInodeMeta>,
    dirty_bytes: usize,
    next_gen: u64,
    shutdown: bool,
}

impl WriteBackState {
    fn next_gen(&mut self) -> u64 {
        self.next_gen = self.next_gen.wrapping_add(1);
        self.next_gen
    }

    fn discard_inode(&mut self, ino: u64) {
        let mut freed = 0usize;
        self.dirty_chunks.retain(|&(i, _), c| {
            if i == ino {
                freed += c.data.len();
                false
            } else {
                true
            }
        });
        self.dirty_bytes = self.dirty_bytes.saturating_sub(freed);
        self.dirty_inodes.remove(&ino);
    }

    fn is_empty(&self) -> bool {
        self.dirty_chunks.is_empty() && self.dirty_inodes.is_empty()
    }
}

/// Lock ordering (strictly enforced to prevent deadlocks):
///   `flush_lock` -> `writer` -> `wb` / `handles` / `cache` / `chunk_cache`
/// `readers` checkout never acquires `writer`, `wb`, `handles`, `cache`, or `chunk_cache`.
struct FsShared {
    writer: Mutex<Connection>,
    readers: ReaderPool,
    flush_lock: Mutex<()>,
    handles: Mutex<HandleTable>,
    cache: RwLock<MetadataCache>,
    chunk_cache: Mutex<LruBytesCache<[u8; 32]>>,
    wb: Mutex<WriteBackState>,
    wb_cv: Condvar,
    db_path: Option<PathBuf>,
    chunk_size: u32,
    writeback_max_bytes: usize,
    sync_mode: SyncMode,
    last_data_version: AtomicU64,
    started_at: Instant,
    last_check_ms: AtomicU64,
    external_check_interval_ms: u64,
    metrics: FsMetrics,
}

/// Durable POSIX filesystem stored inside a single SQLite database (WAL mode)
/// with SHA-256 content-addressed refcounted chunks, concurrent WAL readers,
/// bounded LRU chunk & epoch-guarded positive/negative dentry caches,
/// write-back group commit, external-mutation detection, and instant CoW snapshots.
pub struct SqliteFs {
    shared: Arc<FsShared>,
    flusher: Option<JoinHandle<()>>,
}

impl Drop for SqliteFs {
    fn drop(&mut self) {
        if let Ok(mut wb) = self.shared.wb.lock() {
            wb.shutdown = true;
            self.shared.wb_cv.notify_all();
        }
        if let Some(handle) = self.flusher.take() {
            let _ = handle.join();
        }
        let _ = self.shared.flush_all();
    }
}

impl SqliteFs {
    /// Open or create a SQLite-backed filesystem at `path`.
    pub fn open<P: AsRef<Path>>(path: P, cfg: FsConfig) -> Result<Self> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| FsError::Io(format!("create db parent dir: {e}")))?;
            }
        }
        let conn = Connection::open(p)?;
        let chunk_size = init_db(&conn, &cfg)?;
        let data_version = query_data_version(&conn).unwrap_or(0);
        let readers = ReaderPool::open_file(p, &cfg)?;
        Ok(Self::from_parts(
            conn,
            readers,
            Some(p.to_path_buf()),
            chunk_size,
            data_version,
            cfg,
        ))
    }

    /// Open an ephemeral in-memory SQLite filesystem (useful for tests).
    pub fn open_in_memory(cfg: FsConfig) -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let chunk_size = init_db(&conn, &cfg)?;
        Ok(Self::from_parts(
            conn,
            ReaderPool::disabled(),
            None,
            chunk_size,
            0,
            cfg,
        ))
    }

    fn from_parts(
        conn: Connection,
        readers: ReaderPool,
        db_path: Option<PathBuf>,
        chunk_size: u32,
        initial_data_version: u64,
        cfg: FsConfig,
    ) -> Self {
        let shared = Arc::new(FsShared {
            writer: Mutex::new(conn),
            readers,
            flush_lock: Mutex::new(()),
            handles: Mutex::new(HandleTable::new()),
            cache: RwLock::new(MetadataCache::default()),
            chunk_cache: Mutex::new(LruBytesCache::new(cfg.read_cache_bytes)),
            wb: Mutex::new(WriteBackState::default()),
            wb_cv: Condvar::new(),
            db_path,
            chunk_size,
            writeback_max_bytes: cfg.writeback_max_bytes,
            sync_mode: cfg.sync_mode,
            last_data_version: AtomicU64::new(initial_data_version),
            started_at: Instant::now(),
            last_check_ms: AtomicU64::new(0),
            external_check_interval_ms: cfg.external_check_interval_ms,
            metrics: FsMetrics::default(),
        });

        let flusher = if cfg.writeback_max_bytes > 0 && cfg.flush_interval_ms > 0 {
            let weak: Weak<FsShared> = Arc::downgrade(&shared);
            let interval = Duration::from_millis(cfg.flush_interval_ms);
            thread::Builder::new()
                .name("sqlitefs-flusher".to_string())
                .spawn(move || {
                    while let Some(s) = weak.upgrade() {
                        let should_exit = {
                            let mut wb = match s.wb.lock() {
                                Ok(g) => g,
                                Err(_) => break,
                            };
                            while wb.is_empty() && !wb.shutdown {
                                wb = match s.wb_cv.wait(wb) {
                                    Ok(g) => g,
                                    Err(_) => return,
                                };
                            }
                            if wb.shutdown {
                                true
                            } else {
                                if wb.dirty_bytes < s.writeback_max_bytes / 2 {
                                    // Coalesce burst writes briefly before group-committing.
                                    let (g, _) = match s.wb_cv.wait_timeout(wb, interval) {
                                        Ok(pair) => pair,
                                        Err(_) => return,
                                    };
                                    wb = g;
                                }
                                wb.shutdown
                            }
                        };
                        let _ = s.flush_dirty_batch();
                        if should_exit {
                            break;
                        }
                    }
                })
                .ok()
        } else {
            None
        };

        Self { shared, flusher }
    }

    pub fn chunk_size(&self) -> u32 {
        self.shared.chunk_size
    }

    /// Flush all pending write-back dirty chunks and inode metadata to SQLite.
    pub fn flush_all(&self) -> Result<()> {
        self.shared.flush_all()
    }

    /// Check SQLite `PRAGMA data_version` and invalidate metadata/extent caches if another
    /// process modified the database file. Returns `true` if caches were cleared.
    pub fn refresh_if_externally_modified(&self) -> Result<bool> {
        self.shared.refresh_if_externally_modified()
    }

    /// Flush all buffered writes and durably fsync the SQLite database & WAL to disk.
    pub fn syncfs(&self) -> Result<()> {
        self.fsync(ROOT_INO, false)
    }

    /// Run a full SQLite + POSIX + SHA-256 refcount integrity check against the workspace.
    pub fn fsck(&self) -> Result<FsckReport> {
        self.shared.flush_all()?;
        let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
        let active_orphans: HashSet<u64> = {
            let h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
            h.open_counts
                .keys()
                .chain(h.lookup_counts.keys())
                .copied()
                .collect()
        };
        run_fsck(&conn, self.shared.chunk_size, &active_orphans)
    }

    /// Snapshot lock-free operational counters and live memory/handle gauges.
    pub fn metrics(&self) -> MetricsSnapshot {
        let dirty_bytes = self
            .shared
            .wb
            .lock()
            .map(|wb| wb.dirty_bytes as u64)
            .unwrap_or(0);
        let read_cache_bytes = self
            .shared
            .chunk_cache
            .lock()
            .map(|cc| cc.cur_bytes() as u64)
            .unwrap_or(0);
        let open_handles = self
            .shared
            .handles
            .lock()
            .map(|h| h.open_handles.len() as u64)
            .unwrap_or(0);
        self.shared
            .metrics
            .snapshot(dirty_bytes, read_cache_bytes, open_handles)
    }

    /// Flush dirty writes, clear FUSE handles/lookups, GC any orphan `nlink=0` inodes,
    /// and invalidate metadata caches so a new VMM connection starts cleanly.
    pub fn reset_session(&self) -> Result<()> {
        self.shared.flush_all()?;
        if let Ok(mut h) = self.shared.handles.lock() {
            h.clear();
        }
        {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let orphans: Vec<i64> = {
                let mut stmt =
                    tx.prepare("SELECT ino FROM inodes WHERE nlink = 0 AND ino != ?1")?;
                let rows = stmt.query_map(params![ROOT_INO as i64], |r| r.get(0))?;
                rows.collect::<std::result::Result<Vec<_>, _>>()?
            };
            for ino in orphans {
                delete_all_extents(&tx, ino as u64)?;
                tx.execute("DELETE FROM xattrs WHERE ino = ?1", params![ino])?;
                tx.execute("DELETE FROM dentries WHERE child_ino = ?1", params![ino])?;
                tx.execute("DELETE FROM inodes WHERE ino = ?1", params![ino])?;
            }
            tx.commit()?;
        }
        if let Ok(mut c) = self.shared.cache.write() {
            c.clear();
        }
        Ok(())
    }

    /// Atomically create a compact, self-contained SQLite backup via `VACUUM INTO`.
    pub fn backup_to<P: AsRef<Path>>(&self, dest: P) -> Result<()> {
        let dest_path = dest.as_ref();
        self.shared.flush_all()?;

        if let Some(parent) = dest_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| FsError::Io(format!("create backup parent dir: {e}")))?;
            }
        }

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let tmp_path = append_suffix(
            dest_path,
            &format!(".backup.{}.{}.tmp", std::process::id(), nanos),
        );
        let _ = std::fs::remove_file(&tmp_path);

        let tmp_str = tmp_path
            .to_str()
            .ok_or_else(|| FsError::InvalidArg("backup path must be valid UTF-8".into()))?;

        let vacuum_res = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            conn.execute("VACUUM INTO ?1", params![tmp_str])
        };
        if let Err(e) = vacuum_res {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e.into());
        }

        let sync_res = std::fs::OpenOptions::new()
            .read(true)
            .open(&tmp_path)
            .and_then(|f| f.sync_all());
        if let Err(e) = sync_res {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(FsError::Io(format!("sync backup file: {e}")));
        }

        if let Err(e) = std::fs::rename(&tmp_path, dest_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(FsError::Io(format!("rename backup file: {e}")));
        }

        Ok(())
    }

    /// Copy `[off_in, off_in + len)` from `ino_in` to `ino_out` at `off_out`.
    /// When offsets share alignment modulo `chunk_size`, full chunks are cloned
    /// copy-on-write by duplicating `file_extents` rows and bumping refcounts with zero data copy.
    #[allow(clippy::too_many_arguments)]
    pub fn copy_file_range(
        &self,
        ino_in: u64,
        fh_in: u64,
        off_in: u64,
        ino_out: u64,
        fh_out: u64,
        off_out: u64,
        len: u64,
        flags: u64,
    ) -> Result<usize> {
        if flags != 0 {
            return Err(FsError::InvalidArg("unsupported copy_file_range flags".into()));
        }
        if fh_in != 0 || fh_out != 0 {
            let h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
            if fh_in != 0 {
                let entry = h.open_handles.get(&fh_in).ok_or(FsError::BadFd)?;
                if entry.ino != ino_in || entry.is_dir || (entry.flags & O_ACCMODE) == O_WRONLY {
                    return Err(FsError::BadFd);
                }
            }
            if fh_out != 0 {
                let entry = h.open_handles.get(&fh_out).ok_or(FsError::BadFd)?;
                if entry.ino != ino_out
                    || entry.is_dir
                    || (entry.flags & O_ACCMODE) == O_RDONLY
                    || (entry.flags & O_APPEND) != 0
                {
                    return Err(FsError::BadFd);
                }
            }
        }

        self.shared.flush_all()?;
        let cs = self.shared.chunk_size;
        let cs_u64 = cs as u64;
        let (sec, nsec) = now_timespec();

        let (copied, cow_bytes) = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;

            let attr_in = query_attr(&tx, ino_in)?;
            let attr_out = query_attr(&tx, ino_out)?;
            if attr_in.kind == InodeKind::Dir || attr_out.kind == InodeKind::Dir {
                return Err(FsError::IsDir);
            }
            if attr_in.kind != InodeKind::File || attr_out.kind != InodeKind::File {
                return Err(FsError::InvalidArg(
                    "copy_file_range requires regular files".into(),
                ));
            }

            let copy_len = attr_in
                .size
                .saturating_sub(off_in)
                .min(len)
                .min(u32::MAX as u64);
            if copy_len == 0 {
                return Ok(0);
            }

            let mut cow_bytes = 0u64;
            if (off_in % cs_u64) == (off_out % cs_u64) {
                let in_mod = off_in % cs_u64;
                let head_len = if in_mod == 0 {
                    0
                } else {
                    (cs_u64 - in_mod).min(copy_len)
                };
                let after_head = copy_len - head_len;
                let full_chunks = after_head / cs_u64;
                let tail_len = after_head % cs_u64;

                let full_in_start_idx = (off_in + head_len) / cs_u64;
                let full_out_start_idx = (off_out + head_len) / cs_u64;

                // Pre-read head, full-chunk hashes, and tail BEFORE mutating ino_out
                // so overlapping ino_in == ino_out copies are memmove-safe.
                let head_bytes = if head_len > 0 {
                    read_range(
                        &tx,
                        ino_in,
                        attr_in.size,
                        cs,
                        off_in,
                        head_len as usize,
                    )?
                } else {
                    Vec::new()
                };

                let mut src_hashes: Vec<Option<Vec<u8>>> = Vec::with_capacity(full_chunks as usize);
                if full_chunks > 0 {
                    let mut src_map: HashMap<u64, Vec<u8>> = HashMap::new();
                    let end_idx = full_in_start_idx + full_chunks - 1;
                    let mut stmt = tx.prepare_cached(
                        "SELECT chunk_idx, chunk_hash FROM file_extents
                         WHERE ino = ?1 AND chunk_idx BETWEEN ?2 AND ?3",
                    )?;
                    let mut rows = stmt.query(params![
                        ino_in as i64,
                        full_in_start_idx as i64,
                        end_idx as i64
                    ])?;
                    while let Some(row) = rows.next()? {
                        let idx = row.get::<_, i64>(0)? as u64;
                        let hash: Vec<u8> = row.get(1)?;
                        src_map.insert(idx, hash);
                    }
                    for i in 0..full_chunks {
                        src_hashes.push(src_map.remove(&(full_in_start_idx + i)));
                    }
                }

                let tail_off_in = off_in + head_len + full_chunks * cs_u64;
                let tail_off_out = off_out + head_len + full_chunks * cs_u64;
                let tail_bytes = if tail_len > 0 {
                    read_range(
                        &tx,
                        ino_in,
                        attr_in.size,
                        cs,
                        tail_off_in,
                        tail_len as usize,
                    )?
                } else {
                    Vec::new()
                };

                let mut cur_out_size = attr_out.size;
                if !head_bytes.is_empty() {
                    cur_out_size = write_range(&tx, ino_out, cur_out_size, cs, off_out, &head_bytes)?;
                }

                for (i, src_hash_opt) in src_hashes.into_iter().enumerate() {
                    let dst_idx = full_out_start_idx + i as u64;
                    let old_hash_opt: Option<Vec<u8>> = tx
                        .query_row(
                            "SELECT chunk_hash FROM file_extents WHERE ino = ?1 AND chunk_idx = ?2",
                            params![ino_out as i64, dst_idx as i64],
                            |r| r.get(0),
                        )
                        .optional()?;

                    if src_hash_opt == old_hash_opt {
                        if src_hash_opt.is_some() {
                            cow_bytes += cs_u64;
                        }
                        continue;
                    }

                    match src_hash_opt {
                        Some(ref sh) => {
                            tx.execute(
                                "UPDATE chunks SET refcount = refcount + 1 WHERE hash = ?1",
                                params![sh.as_slice()],
                            )?;
                            tx.execute(
                                "INSERT INTO file_extents (ino, chunk_idx, chunk_hash) VALUES (?1, ?2, ?3)
                                 ON CONFLICT(ino, chunk_idx) DO UPDATE SET chunk_hash = excluded.chunk_hash",
                                params![ino_out as i64, dst_idx as i64, sh.as_slice()],
                            )?;
                            cow_bytes += cs_u64;
                        }
                        None => {
                            tx.execute(
                                "DELETE FROM file_extents WHERE ino = ?1 AND chunk_idx = ?2",
                                params![ino_out as i64, dst_idx as i64],
                            )?;
                        }
                    }

                    if let Some(old_hash) = old_hash_opt {
                        dec_chunk_ref(&tx, &old_hash)?;
                    }
                }

                if !tail_bytes.is_empty() {
                    let _ = write_range(&tx, ino_out, cur_out_size, cs, tail_off_out, &tail_bytes)?;
                }
            } else if ino_in == ino_out {
                // Overlapping same-file unaligned copy: read full range first.
                let buf = read_range(&tx, ino_in, attr_in.size, cs, off_in, copy_len as usize)?;
                write_range(&tx, ino_out, attr_out.size, cs, off_out, &buf)?;
            } else {
                const STEP: u64 = 4 * 1024 * 1024;
                let mut done = 0u64;
                let mut cur_out_size = attr_out.size;
                while done < copy_len {
                    let take = (copy_len - done).min(STEP);
                    let buf = read_range(
                        &tx,
                        ino_in,
                        attr_in.size,
                        cs,
                        off_in + done,
                        take as usize,
                    )?;
                    cur_out_size = write_range(
                        &tx,
                        ino_out,
                        cur_out_size,
                        cs,
                        off_out + done,
                        &buf,
                    )?;
                    done += take;
                }
            }

            let new_size = attr_out.size.max(off_out + copy_len);
            let new_mode = clear_suid_sgid(attr_out.mode);
            tx.execute(
                "UPDATE inodes SET size = ?2, mode = ?3, mtime_sec = ?4, mtime_nsec = ?5,
                 ctime_sec = ?4, ctime_nsec = ?5 WHERE ino = ?1",
                params![
                    ino_out as i64,
                    new_size as i64,
                    new_mode as i64,
                    sec as i64,
                    nsec as i64
                ],
            )?;
            tx.commit()?;
            (copy_len as usize, cow_bytes)
        };

        if let Ok(mut c) = self.shared.cache.write() {
            c.invalidate_ino(ino_out);
            c.invalidate_extents_from(ino_out, off_out / cs_u64);
        }
        self.shared
            .metrics
            .ops_copy_file_range
            .fetch_add(1, Ordering::Relaxed);
        if cow_bytes > 0 {
            self.shared
                .metrics
                .bytes_cow_copied
                .fetch_add(cow_bytes, Ordering::Relaxed);
        }
        Ok(copied)
    }

    // -----------------------------------------------------------------------
    // Low-level inode / FUSE operations
    // -----------------------------------------------------------------------

    pub fn lookup(&self, parent: u64, name: &[u8]) -> Result<InodeAttr> {
        self.shared
            .metrics
            .ops_lookup
            .fetch_add(1, Ordering::Relaxed);
        validate_name(name)?;
        self.shared.maybe_refresh_external()?;

        if name == b"." {
            let attr = self.shared.get_attr(parent)?;
            self.shared.inc_lookup(attr.ino);
            return Ok(attr);
        }
        if name == b".." {
            let p = self.shared.parent_of(parent)?.unwrap_or(ROOT_INO);
            let attr = self.shared.get_attr(p)?;
            self.shared.inc_lookup(attr.ino);
            return Ok(attr);
        }

        let parent_attr = self.shared.get_attr(parent)?;
        if parent_attr.kind != InodeKind::Dir {
            return Err(FsError::NotDir);
        }

        let child_ino = self
            .shared
            .lookup_child(parent, name)?
            .ok_or(FsError::NotFound)?;
        let attr = self.shared.get_attr(child_ino)?;
        self.shared.inc_lookup(child_ino);
        Ok(attr)
    }

    pub fn forget(&self, ino: u64, nlookup: u64) {
        if let Ok(mut h) = self.shared.handles.lock() {
            h.dec_lookup(ino, nlookup);
        }
        self.shared.maybe_gc_orphan(ino);
    }

    pub fn batch_forget(&self, entries: &[(u64, u64)]) {
        if let Ok(mut h) = self.shared.handles.lock() {
            for &(ino, nlookup) in entries {
                h.dec_lookup(ino, nlookup);
            }
        }
        for &(ino, _) in entries {
            self.shared.maybe_gc_orphan(ino);
        }
    }

    pub fn getattr(&self, ino: u64) -> Result<InodeAttr> {
        self.shared
            .metrics
            .ops_getattr
            .fetch_add(1, Ordering::Relaxed);
        self.shared.maybe_refresh_external()?;
        self.shared.get_attr(ino)
    }

    pub fn setattr(&self, ino: u64, set: SetAttr) -> Result<InodeAttr> {
        self.shared
            .metrics
            .ops_setattr
            .fetch_add(1, Ordering::Relaxed);
        if set.size.is_some() {
            // Ensure dirty chunks are flushed before truncate updates SQLite extents.
            self.shared.flush_all()?;
        }

        let cs = self.shared.chunk_size;
        let (now_s, now_ns) = now_timespec();

        let (old, mut updated) = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let old = query_attr(&tx, ino)?;

            let kill_priv = old.kind == InodeKind::File
                && set.mode.is_none()
                && (set.size.is_some() || set.uid.is_some() || set.gid.is_some());

            let new_mode = match set.mode {
                Some(m) => old.kind.s_ifmt() | (m & 0o7777),
                None if kill_priv => clear_suid_sgid(old.mode),
                None => old.mode,
            };
            let new_uid = set.uid.unwrap_or(old.uid);
            let new_gid = set.gid.unwrap_or(old.gid);
            let (new_atime_s, new_atime_ns) = if set.atime_now {
                (now_s, now_ns)
            } else {
                set.atime.unwrap_or((old.atime_sec, old.atime_nsec))
            };
            let (new_mtime_s, new_mtime_ns) = if set.mtime_now {
                (now_s, now_ns)
            } else {
                set.mtime.unwrap_or((old.mtime_sec, old.mtime_nsec))
            };
            let (new_ctime_s, new_ctime_ns) = set.ctime.unwrap_or((now_s, now_ns));

            let new_size = match set.size {
                Some(s) => {
                    if old.kind == InodeKind::Dir {
                        return Err(FsError::IsDir);
                    }
                    s
                }
                None => old.size,
            };

            if let Some(target_size) = set.size {
                if old.kind == InodeKind::File {
                    truncate_extents(&tx, ino, old.size, target_size, cs)?;
                }
            }
            tx.execute(
                "UPDATE inodes SET
                    mode = ?2, uid = ?3, gid = ?4, size = ?5,
                    atime_sec = ?6, atime_nsec = ?7,
                    mtime_sec = ?8, mtime_nsec = ?9,
                    ctime_sec = ?10, ctime_nsec = ?11
                 WHERE ino = ?1",
                params![
                    ino as i64,
                    new_mode as i64,
                    new_uid as i64,
                    new_gid as i64,
                    new_size as i64,
                    new_atime_s as i64,
                    new_atime_ns as i64,
                    new_mtime_s as i64,
                    new_mtime_ns as i64,
                    new_ctime_s as i64,
                    new_ctime_ns as i64,
                ],
            )?;
            tx.commit()?;

            let updated = InodeAttr {
                mode: new_mode,
                uid: new_uid,
                gid: new_gid,
                size: new_size,
                atime_sec: new_atime_s,
                atime_nsec: new_atime_ns,
                mtime_sec: new_mtime_s,
                mtime_nsec: new_mtime_ns,
                ctime_sec: new_ctime_s,
                ctime_nsec: new_ctime_ns,
                ..old
            };
            (old, updated)
        };

        if let Ok(mut wb) = self.shared.wb.lock() {
            if let Some(dirty) = wb.dirty_inodes.get_mut(&ino) {
                if set.mode.is_some() {
                    dirty.mode = None;
                } else if let Some(m) = dirty.mode {
                    updated.mode = m;
                }
                if set.size.is_none() {
                    updated.size = updated.size.max(dirty.size);
                }
                if set.mtime.is_none() && !set.mtime_now {
                    updated.mtime_sec = dirty.mtime_sec;
                    updated.mtime_nsec = dirty.mtime_nsec;
                }
            }
        }
        if let Ok(mut c) = self.shared.cache.write() {
            c.insert_attr(updated);
            if let Some(target_size) = set.size {
                if target_size < old.size {
                    c.invalidate_extents_from(ino, target_size / (cs as u64));
                }
            }
        }
        Ok(updated)
    }

    pub fn readlink(&self, ino: u64) -> Result<Vec<u8>> {
        self.shared.maybe_refresh_external()?;
        let attr = self.shared.get_attr(ino)?;
        if attr.kind != InodeKind::Symlink {
            return Err(FsError::InvalidArg("not a symlink".into()));
        }
        self.shared.with_reader(|conn| {
            let target: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT symlink_target FROM inodes WHERE ino = ?1",
                    params![ino as i64],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            Ok(target.unwrap_or_default())
        })
    }

    pub fn symlink(
        &self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        validate_name(name)?;
        if name == b"." || name == b".." {
            return Err(FsError::AlreadyExists);
        }

        let (sec, nsec) = now_timespec();
        let mode = InodeKind::Symlink.s_ifmt() | 0o777;
        let size = target.len() as u64;

        let ino = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let parent_attr = query_attr(&tx, parent)?;
            if parent_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            if lookup_child_conn(&tx, parent, name)?.is_some() {
                return Err(FsError::AlreadyExists);
            }
            let ino = alloc_ino(&tx)?;
            tx.execute(
                "INSERT INTO inodes (
                    ino, kind, mode, uid, gid, size, nlink,
                    atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                    symlink_target
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?8, ?7, ?8, ?7, ?8, ?9)",
                params![
                    ino as i64,
                    InodeKind::Symlink as i64,
                    mode as i64,
                    uid as i64,
                    gid as i64,
                    size as i64,
                    sec as i64,
                    nsec as i64,
                    target,
                ],
            )?;
            tx.execute(
                "INSERT INTO dentries (parent_ino, name, child_ino) VALUES (?1, ?2, ?3)",
                params![parent as i64, name, ino as i64],
            )?;
            touch_dir_tx(&tx, parent, sec, nsec)?;
            tx.commit()?;
            ino
        };

        let attr = InodeAttr {
            ino,
            kind: InodeKind::Symlink,
            mode,
            uid,
            gid,
            size,
            nlink: 1,
            atime_sec: sec,
            atime_nsec: nsec,
            mtime_sec: sec,
            mtime_nsec: nsec,
            ctime_sec: sec,
            ctime_nsec: nsec,
        };
        if let Ok(mut c) = self.shared.cache.write() {
            c.insert_dentry(parent, name, Some(ino));
            c.insert_attr(attr);
            c.invalidate_ino(parent);
        }
        self.shared.inc_lookup(ino);
        Ok(attr)
    }

    pub fn mknod(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        let kind = InodeKind::from_mode(mode).ok_or(FsError::NotSupported)?;
        if kind == InodeKind::Dir {
            return self.mkdir(parent, name, mode, umask, uid, gid);
        }
        if kind == InodeKind::Symlink {
            return Err(FsError::InvalidArg("use symlink for S_IFLNK".into()));
        }
        validate_name(name)?;
        if name == b"." || name == b".." {
            return Err(FsError::AlreadyExists);
        }
        let attr = self
            .shared
            .create_file(parent, name, mode & !umask, uid, gid)?;
        self.shared.inc_lookup(attr.ino);
        Ok(attr)
    }

    pub fn mkdir(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        self.shared
            .metrics
            .ops_mkdir
            .fetch_add(1, Ordering::Relaxed);
        validate_name(name)?;
        if name == b"." || name == b".." {
            return Err(FsError::AlreadyExists);
        }

        let (sec, nsec) = now_timespec();
        let full_mode = InodeKind::Dir.s_ifmt() | ((mode & !umask) & 0o7777);

        let ino = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let parent_attr = query_attr(&tx, parent)?;
            if parent_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            if lookup_child_conn(&tx, parent, name)?.is_some() {
                return Err(FsError::AlreadyExists);
            }
            let ino = alloc_ino(&tx)?;
            tx.execute(
                "INSERT INTO inodes (
                    ino, kind, mode, uid, gid, size, nlink,
                    atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                    symlink_target
                ) VALUES (?1, ?2, ?3, ?4, ?5, 0, 2, ?6, ?7, ?6, ?7, ?6, ?7, NULL)",
                params![
                    ino as i64,
                    InodeKind::Dir as i64,
                    full_mode as i64,
                    uid as i64,
                    gid as i64,
                    sec as i64,
                    nsec as i64,
                ],
            )?;
            tx.execute(
                "INSERT INTO dentries (parent_ino, name, child_ino) VALUES (?1, ?2, ?3)",
                params![parent as i64, name, ino as i64],
            )?;
            tx.execute(
                "UPDATE inodes SET nlink = nlink + 1, mtime_sec = ?2, mtime_nsec = ?3,
                 ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                params![parent as i64, sec as i64, nsec as i64],
            )?;
            tx.commit()?;
            ino
        };

        let attr = InodeAttr {
            ino,
            kind: InodeKind::Dir,
            mode: full_mode,
            uid,
            gid,
            size: 0,
            nlink: 2,
            atime_sec: sec,
            atime_nsec: nsec,
            mtime_sec: sec,
            mtime_nsec: nsec,
            ctime_sec: sec,
            ctime_nsec: nsec,
        };
        if let Ok(mut c) = self.shared.cache.write() {
            c.insert_dentry(parent, name, Some(ino));
            c.insert_attr(attr);
            c.invalidate_ino(parent);
        }
        self.shared.inc_lookup(ino);
        Ok(attr)
    }

    pub fn create(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        flags: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<(InodeAttr, u64)> {
        self.shared
            .metrics
            .ops_create
            .fetch_add(1, Ordering::Relaxed);
        validate_name(name)?;
        if name == b"." || name == b".." {
            return Err(FsError::AlreadyExists);
        }
        let attr = self
            .shared
            .create_file(parent, name, mode & !umask, uid, gid)?;
        let fh = {
            let mut h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
            let fh = h.alloc(attr.ino, false, flags);
            h.inc_lookup(attr.ino);
            fh
        };
        Ok((attr, fh))
    }

    pub fn link(&self, ino: u64, newparent: u64, newname: &[u8]) -> Result<InodeAttr> {
        validate_name(newname)?;
        if newname == b"." || newname == b".." {
            return Err(FsError::AlreadyExists);
        }

        let (sec, nsec) = now_timespec();
        let mut updated = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let attr = query_attr(&tx, ino)?;
            if attr.kind == InodeKind::Dir {
                return Err(FsError::PermissionDenied);
            }
            let parent_attr = query_attr(&tx, newparent)?;
            if parent_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            if lookup_child_conn(&tx, newparent, newname)?.is_some() {
                return Err(FsError::AlreadyExists);
            }
            tx.execute(
                "INSERT INTO dentries (parent_ino, name, child_ino) VALUES (?1, ?2, ?3)",
                params![newparent as i64, newname, ino as i64],
            )?;
            tx.execute(
                "UPDATE inodes SET nlink = nlink + 1, ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                params![ino as i64, sec as i64, nsec as i64],
            )?;
            touch_dir_tx(&tx, newparent, sec, nsec)?;
            tx.commit()?;
            InodeAttr {
                nlink: attr.nlink + 1,
                ctime_sec: sec,
                ctime_nsec: nsec,
                ..attr
            }
        };

        if let Ok(wb) = self.shared.wb.lock() {
            if let Some(dirty) = wb.dirty_inodes.get(&ino) {
                updated.size = updated.size.max(dirty.size);
                if let Some(m) = dirty.mode {
                    updated.mode = m;
                }
                updated.mtime_sec = dirty.mtime_sec;
                updated.mtime_nsec = dirty.mtime_nsec;
            }
        }

        if let Ok(mut c) = self.shared.cache.write() {
            c.insert_dentry(newparent, newname, Some(ino));
            c.insert_attr(updated);
            c.invalidate_ino(newparent);
        }
        self.shared.inc_lookup(ino);
        Ok(updated)
    }

    pub fn unlink(&self, parent: u64, name: &[u8]) -> Result<()> {
        self.shared
            .metrics
            .ops_unlink
            .fetch_add(1, Ordering::Relaxed);
        validate_name(name)?;
        if name == b"." || name == b".." {
            return Err(FsError::InvalidArg("cannot unlink . or ..".into()));
        }

        let (sec, nsec) = now_timespec();
        let (child_ino, new_nlink) = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let parent_attr = query_attr(&tx, parent)?;
            if parent_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            let child_ino = lookup_child_conn(&tx, parent, name)?.ok_or(FsError::NotFound)?;
            let child_attr = query_attr(&tx, child_ino)?;
            if child_attr.kind == InodeKind::Dir {
                return Err(FsError::IsDir);
            }
            let new_nlink = child_attr.nlink.saturating_sub(1);
            tx.execute(
                "DELETE FROM dentries WHERE parent_ino = ?1 AND name = ?2",
                params![parent as i64, name],
            )?;
            tx.execute(
                "UPDATE inodes SET nlink = ?2, ctime_sec = ?3, ctime_nsec = ?4 WHERE ino = ?1",
                params![child_ino as i64, new_nlink as i64, sec as i64, nsec as i64],
            )?;
            touch_dir_tx(&tx, parent, sec, nsec)?;
            tx.commit()?;
            (child_ino, new_nlink)
        };

        if let Ok(mut c) = self.shared.cache.write() {
            c.insert_dentry(parent, name, None);
            c.invalidate_ino(parent);
            c.invalidate_ino(child_ino);
        }
        if new_nlink == 0 {
            self.shared.maybe_gc_orphan(child_ino);
        }
        Ok(())
    }

    pub fn rmdir(&self, parent: u64, name: &[u8]) -> Result<()> {
        self.shared
            .metrics
            .ops_rmdir
            .fetch_add(1, Ordering::Relaxed);
        validate_name(name)?;
        if name == b"." || name == b".." {
            return Err(FsError::InvalidArg("cannot rmdir . or ..".into()));
        }

        let (sec, nsec) = now_timespec();
        let child_ino = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let parent_attr = query_attr(&tx, parent)?;
            if parent_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            let child_ino = lookup_child_conn(&tx, parent, name)?.ok_or(FsError::NotFound)?;
            let child_attr = query_attr(&tx, child_ino)?;
            if child_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            if dir_has_children_conn(&tx, child_ino)? {
                return Err(FsError::NotEmpty);
            }
            tx.execute(
                "DELETE FROM dentries WHERE parent_ino = ?1 AND name = ?2",
                params![parent as i64, name],
            )?;
            tx.execute(
                "UPDATE inodes SET nlink = 0, ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                params![child_ino as i64, sec as i64, nsec as i64],
            )?;
            tx.execute(
                "UPDATE inodes SET nlink = MAX(2, nlink - 1), mtime_sec = ?2, mtime_nsec = ?3,
                 ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                params![parent as i64, sec as i64, nsec as i64],
            )?;
            tx.commit()?;
            child_ino
        };

        if let Ok(mut c) = self.shared.cache.write() {
            c.insert_dentry(parent, name, None);
            c.invalidate_ino(parent);
            c.invalidate_ino(child_ino);
        }
        self.shared.maybe_gc_orphan(child_ino);
        Ok(())
    }

    pub fn rename(
        &self,
        parent: u64,
        name: &[u8],
        newparent: u64,
        newname: &[u8],
        flags: u32,
    ) -> Result<()> {
        self.shared
            .metrics
            .ops_rename
            .fetch_add(1, Ordering::Relaxed);
        validate_name(name)?;
        validate_name(newname)?;
        if name == b"." || name == b".." || newname == b"." || newname == b".." {
            return Err(FsError::InvalidArg("cannot rename . or ..".into()));
        }
        if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE) != 0 {
            return Err(FsError::InvalidArg("unsupported rename flags".into()));
        }
        if (flags & RENAME_NOREPLACE != 0) && (flags & RENAME_EXCHANGE != 0) {
            return Err(FsError::InvalidArg(
                "RENAME_NOREPLACE and RENAME_EXCHANGE are mutually exclusive".into(),
            ));
        }

        let (sec, nsec) = now_timespec();

        enum RenameOutcome {
            Noop,
            Exchanged { src_ino: u64, dst_ino: u64 },
            Moved {
                src_ino: u64,
                dst_ino: Option<u64>,
                orphan_to_gc: Option<u64>,
            },
        }

        let outcome = {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;

            if query_attr(&tx, parent)?.kind != InodeKind::Dir
                || query_attr(&tx, newparent)?.kind != InodeKind::Dir
            {
                return Err(FsError::NotDir);
            }

            let src_ino = lookup_child_conn(&tx, parent, name)?.ok_or(FsError::NotFound)?;
            let src_attr = query_attr(&tx, src_ino)?;
            let dst_ino_opt = lookup_child_conn(&tx, newparent, newname)?;

            if parent == newparent && name == newname {
                RenameOutcome::Noop
            } else if flags & RENAME_EXCHANGE != 0 {
                let dst_ino = dst_ino_opt.ok_or(FsError::NotFound)?;
                let dst_attr = query_attr(&tx, dst_ino)?;

                if src_attr.kind == InodeKind::Dir && is_ancestor_conn(&tx, src_ino, newparent)? {
                    return Err(FsError::InvalidArg("rename cycle detected".into()));
                }
                if dst_attr.kind == InodeKind::Dir && is_ancestor_conn(&tx, dst_ino, parent)? {
                    return Err(FsError::InvalidArg("rename cycle detected".into()));
                }

                tx.execute(
                    "UPDATE dentries SET child_ino = ?3 WHERE parent_ino = ?1 AND name = ?2",
                    params![parent as i64, name, dst_ino as i64],
                )?;
                tx.execute(
                    "UPDATE dentries SET child_ino = ?3 WHERE parent_ino = ?1 AND name = ?2",
                    params![newparent as i64, newname, src_ino as i64],
                )?;
                if parent != newparent {
                    if src_attr.kind == InodeKind::Dir && dst_attr.kind != InodeKind::Dir {
                        tx.execute(
                            "UPDATE inodes SET nlink = MAX(2, nlink - 1) WHERE ino = ?1",
                            params![parent as i64],
                        )?;
                        tx.execute(
                            "UPDATE inodes SET nlink = nlink + 1 WHERE ino = ?1",
                            params![newparent as i64],
                        )?;
                    } else if dst_attr.kind == InodeKind::Dir && src_attr.kind != InodeKind::Dir {
                        tx.execute(
                            "UPDATE inodes SET nlink = nlink + 1 WHERE ino = ?1",
                            params![parent as i64],
                        )?;
                        tx.execute(
                            "UPDATE inodes SET nlink = MAX(2, nlink - 1) WHERE ino = ?1",
                            params![newparent as i64],
                        )?;
                    }
                }
                touch_dir_tx(&tx, parent, sec, nsec)?;
                if newparent != parent {
                    touch_dir_tx(&tx, newparent, sec, nsec)?;
                }
                tx.commit()?;
                RenameOutcome::Exchanged { src_ino, dst_ino }
            } else {
                if let Some(dst_ino) = dst_ino_opt {
                    if flags & RENAME_NOREPLACE != 0 {
                        return Err(FsError::AlreadyExists);
                    }
                    if src_ino == dst_ino {
                        return Ok(());
                    }
                    let dst_attr = query_attr(&tx, dst_ino)?;
                    if src_attr.kind == InodeKind::Dir && dst_attr.kind != InodeKind::Dir {
                        return Err(FsError::NotDir);
                    }
                    if src_attr.kind != InodeKind::Dir && dst_attr.kind == InodeKind::Dir {
                        return Err(FsError::IsDir);
                    }
                    if dst_attr.kind == InodeKind::Dir && dir_has_children_conn(&tx, dst_ino)? {
                        return Err(FsError::NotEmpty);
                    }
                }

                if src_attr.kind == InodeKind::Dir && is_ancestor_conn(&tx, src_ino, newparent)? {
                    return Err(FsError::InvalidArg(
                        "cannot move directory into itself".into(),
                    ));
                }

                let mut orphan_to_gc = None;
                if let Some(dst_ino) = dst_ino_opt {
                    let dst_attr = query_attr(&tx, dst_ino)?;
                    tx.execute(
                        "DELETE FROM dentries WHERE parent_ino = ?1 AND name = ?2",
                        params![newparent as i64, newname],
                    )?;
                    let new_dst_nlink = if dst_attr.kind == InodeKind::Dir {
                        0
                    } else {
                        dst_attr.nlink.saturating_sub(1)
                    };
                    tx.execute(
                        "UPDATE inodes SET nlink = ?2, ctime_sec = ?3, ctime_nsec = ?4 WHERE ino = ?1",
                        params![dst_ino as i64, new_dst_nlink as i64, sec as i64, nsec as i64],
                    )?;
                    if new_dst_nlink == 0 {
                        orphan_to_gc = Some(dst_ino);
                    }
                    if dst_attr.kind == InodeKind::Dir {
                        tx.execute(
                            "UPDATE inodes SET nlink = MAX(2, nlink - 1) WHERE ino = ?1",
                            params![newparent as i64],
                        )?;
                    }
                }

                tx.execute(
                    "DELETE FROM dentries WHERE parent_ino = ?1 AND name = ?2",
                    params![parent as i64, name],
                )?;
                tx.execute(
                    "INSERT INTO dentries (parent_ino, name, child_ino) VALUES (?1, ?2, ?3)",
                    params![newparent as i64, newname, src_ino as i64],
                )?;

                if src_attr.kind == InodeKind::Dir && parent != newparent {
                    tx.execute(
                        "UPDATE inodes SET nlink = MAX(2, nlink - 1) WHERE ino = ?1",
                        params![parent as i64],
                    )?;
                    tx.execute(
                        "UPDATE inodes SET nlink = nlink + 1 WHERE ino = ?1",
                        params![newparent as i64],
                    )?;
                }

                touch_dir_tx(&tx, parent, sec, nsec)?;
                if newparent != parent {
                    touch_dir_tx(&tx, newparent, sec, nsec)?;
                }
                tx.execute(
                    "UPDATE inodes SET ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                    params![src_ino as i64, sec as i64, nsec as i64],
                )?;
                tx.commit()?;
                RenameOutcome::Moved {
                    src_ino,
                    dst_ino: dst_ino_opt,
                    orphan_to_gc,
                }
            }
        };

        match outcome {
            RenameOutcome::Noop => {}
            RenameOutcome::Exchanged { src_ino, dst_ino } => {
                if let Ok(mut c) = self.shared.cache.write() {
                    c.insert_dentry(parent, name, Some(dst_ino));
                    c.insert_dentry(newparent, newname, Some(src_ino));
                    c.invalidate_ino(parent);
                    c.invalidate_ino(newparent);
                }
            }
            RenameOutcome::Moved {
                src_ino,
                dst_ino,
                orphan_to_gc,
            } => {
                if let Ok(mut c) = self.shared.cache.write() {
                    c.insert_dentry(parent, name, None);
                    c.insert_dentry(newparent, newname, Some(src_ino));
                    c.invalidate_ino(parent);
                    c.invalidate_ino(newparent);
                    c.invalidate_ino(src_ino);
                    if let Some(d) = dst_ino {
                        c.invalidate_ino(d);
                    }
                }
                if let Some(orphan) = orphan_to_gc {
                    self.shared.maybe_gc_orphan(orphan);
                }
            }
        }
        Ok(())
    }

    pub fn open_inode(&self, ino: u64, flags: u32) -> Result<u64> {
        self.shared.maybe_refresh_external()?;
        let attr = self.shared.get_attr(ino)?;
        if attr.kind == InodeKind::Dir {
            return Err(FsError::IsDir);
        }

        let acc = flags & O_ACCMODE;
        if (flags & O_TRUNC != 0) && (acc != O_RDONLY) && attr.kind == InodeKind::File {
            self.shared.flush_all()?;
            let (sec, nsec) = now_timespec();
            {
                let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
                let tx = conn.unchecked_transaction()?;
                let cur = query_attr(&tx, ino)?;
                let new_mode = clear_suid_sgid(cur.mode);
                delete_all_extents(&tx, ino)?;
                tx.execute(
                    "UPDATE inodes SET size = 0, mode = ?2, mtime_sec = ?3, mtime_nsec = ?4,
                     ctime_sec = ?3, ctime_nsec = ?4 WHERE ino = ?1",
                    params![ino as i64, new_mode as i64, sec as i64, nsec as i64],
                )?;
                tx.commit()?;
            }
            if let Ok(mut c) = self.shared.cache.write() {
                c.invalidate_ino(ino);
                c.invalidate_extents_for_ino(ino);
            }
        }

        let mut h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
        Ok(h.alloc(ino, false, flags))
    }

    pub fn read(&self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        if fh != 0 {
            let h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
            let entry = h.open_handles.get(&fh).ok_or(FsError::BadFd)?;
            if entry.ino != ino || entry.is_dir || (entry.flags & O_ACCMODE) == O_WRONLY {
                return Err(FsError::BadFd);
            }
        }

        self.shared.maybe_refresh_external()?;
        let attr = self.shared.get_attr(ino)?;
        if attr.kind == InodeKind::Dir {
            return Err(FsError::IsDir);
        }
        if offset >= attr.size || size == 0 {
            return Ok(Vec::new());
        }

        let cs = self.shared.chunk_size as u64;
        let to_read = (attr.size - offset).min(size as u64) as usize;
        let mut out = vec![0u8; to_read];

        let start_idx = offset / cs;
        let end_idx = (offset + to_read as u64 - 1) / cs;
        let req_start = offset;
        let req_end = offset + to_read as u64;

        for idx in start_idx..=end_idx {
            let chunk_start = idx * cs;
            let copy_start = req_start.max(chunk_start);
            let copy_end = req_end.min(chunk_start + cs);
            let src_off = (copy_start - chunk_start) as usize;
            let dst_off = (copy_start - req_start) as usize;
            let want_len = (copy_end - copy_start) as usize;

            // 1. Check write-back buffer first (dirty_chunks then flushing_chunks).
            let wb_hit = {
                let wb = self.shared.wb.lock().map_err(|_| FsError::Poisoned)?;
                let found = wb
                    .dirty_chunks
                    .get(&(ino, idx))
                    .or_else(|| wb.flushing_chunks.get(&(ino, idx)));
                if let Some(dc) = found {
                    if src_off < dc.data.len() {
                        let avail = (dc.data.len() - src_off).min(want_len);
                        out[dst_off..dst_off + avail]
                            .copy_from_slice(&dc.data[src_off..src_off + avail]);
                    }
                    true
                } else {
                    false
                }
            };
            if wb_hit {
                continue;
            }

            // 2. Check extent hash cache + LRU chunk RAM cache.
            if let Some(data) = self.shared.read_chunk_cached(ino, idx)? {
                if src_off < data.len() {
                    let avail = (data.len() - src_off).min(want_len);
                    out[dst_off..dst_off + avail].copy_from_slice(&data[src_off..src_off + avail]);
                }
            }
        }

        self.shared.metrics.ops_read.fetch_add(1, Ordering::Relaxed);
        self.shared
            .metrics
            .bytes_read
            .fetch_add(out.len() as u64, Ordering::Relaxed);
        Ok(out)
    }

    pub fn write(&self, ino: u64, fh: u64, offset: u64, data: &[u8]) -> Result<usize> {
        self.shared
            .metrics
            .ops_write
            .fetch_add(1, Ordering::Relaxed);
        let mut write_offset = offset;
        if fh != 0 {
            let h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
            let entry = h.open_handles.get(&fh).ok_or(FsError::BadFd)?;
            if entry.ino != ino || entry.is_dir || (entry.flags & O_ACCMODE) == O_RDONLY {
                return Err(FsError::BadFd);
            }
            if entry.flags & O_APPEND != 0 {
                drop(h);
                write_offset = self.shared.get_attr(ino)?.size;
            }
        }

        let attr = self.shared.get_attr(ino)?;
        if attr.kind != InodeKind::File {
            return Err(FsError::IsDir);
        }
        if data.is_empty() {
            return Ok(0);
        }

        let cs = self.shared.chunk_size;
        let (sec, nsec) = now_timespec();
        let killed_mode = clear_suid_sgid(attr.mode);
        let mode_changed = (killed_mode != attr.mode).then_some(killed_mode);

        // Synchronous write-through path when write-back is disabled.
        if self.shared.writeback_max_bytes == 0 {
            let new_size = {
                let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
                let tx = conn.unchecked_transaction()?;
                let cur = query_attr(&tx, ino)?;
                let final_mode = clear_suid_sgid(cur.mode);
                let sz = write_range(&tx, ino, cur.size, cs, write_offset, data)?;
                tx.execute(
                    "UPDATE inodes SET size = ?2, mode = ?3, mtime_sec = ?4, mtime_nsec = ?5,
                     ctime_sec = ?4, ctime_nsec = ?5 WHERE ino = ?1",
                    params![
                        ino as i64,
                        sz as i64,
                        final_mode as i64,
                        sec as i64,
                        nsec as i64
                    ],
                )?;
                tx.commit()?;
                sz
            };
            if let Ok(mut c) = self.shared.cache.write() {
                c.insert_attr(InodeAttr {
                    size: new_size,
                    mode: killed_mode,
                    mtime_sec: sec,
                    mtime_nsec: nsec,
                    ctime_sec: sec,
                    ctime_nsec: nsec,
                    ..attr
                });
                let start_idx = write_offset / (cs as u64);
                c.invalidate_extents_from(ino, start_idx);
            }
            self.shared
                .metrics
                .bytes_written
                .fetch_add(data.len() as u64, Ordering::Relaxed);
            return Ok(data.len());
        }

        // Write-back buffered path: coalesce partial writes in RAM and group-commit.
        let cs_u64 = cs as u64;
        let mut pos = 0usize;
        let mut need_flush = false;
        let new_size = attr.size.max(write_offset + data.len() as u64);

        while pos < data.len() {
            let abs_off = write_offset + pos as u64;
            let chunk_idx = abs_off / cs_u64;
            let in_chunk = (abs_off % cs_u64) as usize;
            let avail = (cs as usize) - in_chunk;
            let take = (data.len() - pos).min(avail);
            let slice = &data[pos..pos + take];
            let full_overwrite = in_chunk == 0 && take == cs as usize;

            let key = (ino, chunk_idx);
            let already_buffered = {
                let wb = self.shared.wb.lock().map_err(|_| FsError::Poisoned)?;
                wb.dirty_chunks.contains_key(&key) || wb.flushing_chunks.contains_key(&key)
            };

            let base_from_db = if !full_overwrite && !already_buffered {
                self.shared.read_chunk_cached(ino, chunk_idx)?
            } else {
                None
            };

            {
                let mut wb = self.shared.wb.lock().map_err(|_| FsError::Poisoned)?;
                let gen = wb.next_gen();

                if let Some(dc) = wb.dirty_chunks.get_mut(&key) {
                    let old_len = dc.data.len();
                    let target_len = (in_chunk + take).max(old_len);
                    if dc.data.len() < target_len {
                        dc.data.resize(target_len, 0);
                    }
                    dc.data[in_chunk..in_chunk + take].copy_from_slice(slice);
                    dc.gen = gen;
                    wb.dirty_bytes += dc.data.len() - old_len;
                } else {
                    let buf = if full_overwrite {
                        slice.to_vec()
                    } else if let Some(flushing) = wb.flushing_chunks.get(&key) {
                        let mut b = flushing.data.clone();
                        let target_len = (in_chunk + take).max(b.len());
                        if b.len() < target_len {
                            b.resize(target_len, 0);
                        }
                        b[in_chunk..in_chunk + take].copy_from_slice(slice);
                        b
                    } else if let Some(existing) = base_from_db {
                        let mut b = existing.as_ref().clone();
                        let target_len = (in_chunk + take).max(b.len());
                        if b.len() < target_len {
                            b.resize(target_len, 0);
                        }
                        b[in_chunk..in_chunk + take].copy_from_slice(slice);
                        b
                    } else {
                        let mut b = vec![0u8; in_chunk + take];
                        b[in_chunk..in_chunk + take].copy_from_slice(slice);
                        b
                    };
                    wb.dirty_bytes += buf.len();
                    wb.dirty_chunks.insert(key, DirtyChunk { data: buf, gen });
                }

                let meta_gen = wb.next_gen();
                let entry = wb.dirty_inodes.entry(ino).or_insert(DirtyInodeMeta {
                    size: attr.size,
                    mode: mode_changed,
                    mtime_sec: sec,
                    mtime_nsec: nsec,
                    ctime_sec: sec,
                    ctime_nsec: nsec,
                    gen: meta_gen,
                });
                entry.size = entry.size.max(new_size);
                if mode_changed.is_some() {
                    entry.mode = mode_changed;
                }
                entry.mtime_sec = sec;
                entry.mtime_nsec = nsec;
                entry.ctime_sec = sec;
                entry.ctime_nsec = nsec;
                entry.gen = meta_gen;

                if wb.dirty_bytes >= self.shared.writeback_max_bytes {
                    need_flush = true;
                }
                self.shared.wb_cv.notify_one();
            }

            pos += take;
        }

        if let Ok(mut c) = self.shared.cache.write() {
            let cur_size = c.get_attr(ino).map(|a| a.size).unwrap_or(attr.size);
            c.insert_attr(InodeAttr {
                size: cur_size.max(new_size),
                mode: killed_mode,
                mtime_sec: sec,
                mtime_nsec: nsec,
                ctime_sec: sec,
                ctime_nsec: nsec,
                ..attr
            });
        }

        if need_flush {
            self.shared.flush_dirty_batch()?;
        }

        self.shared
            .metrics
            .bytes_written
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(data.len())
    }

    pub fn flush(&self, _ino: u64, _fh: u64) -> Result<()> {
        Ok(())
    }

    pub fn fsync(&self, _ino: u64, _datasync: bool) -> Result<()> {
        let t0 = Instant::now();
        self.shared.flush_all()?;
        if let Some(ref db_path) = self.shared.db_path {
            {
                let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
                conn.execute_batch("PRAGMA synchronous = FULL; PRAGMA wal_checkpoint(FULL);")?;
                if self.shared.sync_mode == SyncMode::Normal {
                    conn.execute_batch("PRAGMA synchronous = NORMAL;")?;
                }
            }
            // Guarantee durability even if a concurrent reader prevented full checkpoint truncation.
            if let Ok(f) = std::fs::OpenOptions::new().read(true).open(db_path) {
                f.sync_data()
                    .map_err(|e| FsError::Io(format!("sync db file: {e}")))?;
            }
            let wal_path = append_suffix(db_path, "-wal");
            if wal_path.exists() {
                if let Ok(f) = std::fs::OpenOptions::new().read(true).open(&wal_path) {
                    f.sync_data()
                        .map_err(|e| FsError::Io(format!("sync wal file: {e}")))?;
                }
            }
        }
        self.shared
            .metrics
            .ops_fsync
            .fetch_add(1, Ordering::Relaxed);
        self.shared
            .metrics
            .fsync_duration_us_total
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        Ok(())
    }

    pub fn release(&self, ino: u64, fh: u64) -> Result<()> {
        if fh != 0 {
            let released_ino = self
                .shared
                .handles
                .lock()
                .map_err(|_| FsError::Poisoned)?
                .release(fh);
            if let Some(i) = released_ino {
                self.shared.maybe_gc_orphan(i);
            }
        } else {
            self.shared.maybe_gc_orphan(ino);
        }
        Ok(())
    }

    pub fn opendir(&self, ino: u64, flags: u32) -> Result<u64> {
        let attr = self.shared.get_attr(ino)?;
        if attr.kind != InodeKind::Dir {
            return Err(FsError::NotDir);
        }
        let mut h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
        Ok(h.alloc(ino, true, flags))
    }

    pub fn readdir(&self, ino: u64, offset: u64) -> Result<Vec<DirEntry>> {
        self.shared
            .metrics
            .ops_readdir
            .fetch_add(1, Ordering::Relaxed);
        self.shared.maybe_refresh_external()?;
        let attr = self.shared.get_attr(ino)?;
        if attr.kind != InodeKind::Dir {
            return Err(FsError::NotDir);
        }
        let parent_ino = self.shared.parent_of(ino)?.unwrap_or(ROOT_INO);

        let mut entries = Vec::new();
        if offset < 1 {
            entries.push(DirEntry {
                ino,
                offset: 1,
                kind: InodeKind::Dir,
                name: b".".to_vec(),
            });
        }
        if offset < 2 {
            entries.push(DirEntry {
                ino: parent_ino,
                offset: 2,
                kind: InodeKind::Dir,
                name: b"..".to_vec(),
            });
        }

        let skip = offset.saturating_sub(2) as i64;
        self.shared.with_reader(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT d.name, d.child_ino, i.kind
                 FROM dentries d
                 JOIN inodes i ON i.ino = d.child_ino
                 WHERE d.parent_ino = ?1
                 ORDER BY d.name
                 LIMIT -1 OFFSET ?2",
            )?;

            let mut rows = stmt.query(params![ino as i64, skip])?;
            let mut cursor = offset.max(2);
            while let Some(row) = rows.next()? {
                cursor += 1;
                let name: Vec<u8> = row.get(0)?;
                let child_ino: u64 = row.get::<_, i64>(1)? as u64;
                let kind = InodeKind::from_db(row.get(2)?).unwrap_or(InodeKind::File);
                entries.push(DirEntry {
                    ino: child_ino,
                    offset: cursor,
                    kind,
                    name,
                });
            }
            Ok(entries)
        })
    }

    pub fn releasedir(&self, _ino: u64, fh: u64) -> Result<()> {
        if fh != 0 {
            let mut h = self.shared.handles.lock().map_err(|_| FsError::Poisoned)?;
            h.release(fh);
        }
        Ok(())
    }

    pub fn fallocate(&self, ino: u64, mode: u32, offset: u64, length: u64) -> Result<()> {
        let supported = FALLOC_FL_KEEP_SIZE | FALLOC_FL_PUNCH_HOLE;
        if mode & !supported != 0 {
            return Err(FsError::NotSupported);
        }
        if length == 0 {
            return Ok(());
        }
        self.shared.flush_all()?;
        let cs = self.shared.chunk_size;
        let (sec, nsec) = now_timespec();

        if mode & FALLOC_FL_PUNCH_HOLE != 0 {
            if mode & FALLOC_FL_KEEP_SIZE == 0 {
                return Err(FsError::NotSupported);
            }
            {
                let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
                let tx = conn.unchecked_transaction()?;
                let attr = query_attr(&tx, ino)?;
                if attr.kind != InodeKind::File {
                    return Err(FsError::InvalidArg("fallocate requires regular file".into()));
                }
                let end = offset.saturating_add(length).min(attr.size);
                if offset >= end {
                    return Ok(());
                }
                let punch_len = (end - offset) as usize;
                let zeros = vec![0u8; punch_len.min(cs as usize)];
                let mut cur = offset;
                while cur < end {
                    let take = ((end - cur) as usize).min(zeros.len());
                    write_range(&tx, ino, attr.size, cs, cur, &zeros[..take])?;
                    cur += take as u64;
                }
                tx.execute(
                    "UPDATE inodes SET mtime_sec = ?2, mtime_nsec = ?3,
                     ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                    params![ino as i64, sec as i64, nsec as i64],
                )?;
                tx.commit()?;
            }
            if let Ok(mut c) = self.shared.cache.write() {
                c.invalidate_ino(ino);
                c.invalidate_extents_for_ino(ino);
            }
            return Ok(());
        }

        let target = offset.saturating_add(length);
        if mode & FALLOC_FL_KEEP_SIZE == 0 {
            let updated = {
                let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
                let tx = conn.unchecked_transaction()?;
                let attr = query_attr(&tx, ino)?;
                if attr.kind != InodeKind::File {
                    return Err(FsError::InvalidArg("fallocate requires regular file".into()));
                }
                if target <= attr.size {
                    return Ok(());
                }
                tx.execute(
                    "UPDATE inodes SET size = ?2, mtime_sec = ?3, mtime_nsec = ?4,
                     ctime_sec = ?3, ctime_nsec = ?4 WHERE ino = ?1",
                    params![ino as i64, target as i64, sec as i64, nsec as i64],
                )?;
                tx.commit()?;
                InodeAttr {
                    size: target,
                    mtime_sec: sec,
                    mtime_nsec: nsec,
                    ctime_sec: sec,
                    ctime_nsec: nsec,
                    ..attr
                }
            };
            if let Ok(mut c) = self.shared.cache.write() {
                c.insert_attr(updated);
            }
        }
        Ok(())
    }

    pub fn lseek(&self, ino: u64, offset: u64, whence: u32) -> Result<u64> {
        self.shared.flush_all()?;
        let attr = self.shared.get_attr(ino)?;
        if attr.kind != InodeKind::File {
            return Err(FsError::InvalidArg("lseek requires regular file".into()));
        }
        if offset >= attr.size {
            return Err(FsError::Nxio);
        }
        let cs = self.shared.chunk_size as u64;
        let start_idx = offset / cs;

        self.shared.with_reader(|conn| match whence {
            SEEK_DATA => {
                let first: Option<i64> = conn
                    .query_row(
                        "SELECT chunk_idx FROM file_extents
                         WHERE ino = ?1 AND chunk_idx >= ?2
                         ORDER BY chunk_idx LIMIT 1",
                        params![ino as i64, start_idx as i64],
                        |r| r.get(0),
                    )
                    .optional()?;
                match first {
                    Some(idx) => Ok(((idx as u64) * cs).max(offset).min(attr.size)),
                    None => Err(FsError::Nxio),
                }
            }
            SEEK_HOLE => {
                let mut stmt = conn.prepare_cached(
                    "SELECT chunk_idx FROM file_extents
                     WHERE ino = ?1 AND chunk_idx >= ?2
                     ORDER BY chunk_idx",
                )?;
                let mut rows = stmt.query(params![ino as i64, start_idx as i64])?;
                let mut expected = start_idx;
                while let Some(row) = rows.next()? {
                    let idx = row.get::<_, i64>(0)? as u64;
                    if idx > expected {
                        return Ok((expected * cs).max(offset).min(attr.size));
                    }
                    expected += 1;
                }
                Ok((expected * cs).max(offset).min(attr.size))
            }
            _ => Err(FsError::InvalidArg(format!("unsupported whence {whence}"))),
        })
    }

    pub fn getxattr(&self, ino: u64, name: &[u8]) -> Result<Vec<u8>> {
        self.shared.maybe_refresh_external()?;
        let _ = self.shared.get_attr(ino)?;
        self.shared.with_reader(|conn| {
            let val: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT value FROM xattrs WHERE ino = ?1 AND name = ?2",
                    params![ino as i64, name],
                    |r| r.get(0),
                )
                .optional()?;
            val.ok_or(FsError::NoData)
        })
    }

    pub fn setxattr(&self, ino: u64, name: &[u8], value: &[u8], flags: u32) -> Result<()> {
        if name.is_empty() {
            return Err(FsError::InvalidArg("empty xattr name".into()));
        }
        let (sec, nsec) = now_timespec();

        {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let _ = query_attr(&tx, ino)?;

            let exists: bool = tx
                .query_row(
                    "SELECT 1 FROM xattrs WHERE ino = ?1 AND name = ?2",
                    params![ino as i64, name],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);

            if flags & XATTR_CREATE != 0 && exists {
                return Err(FsError::AlreadyExists);
            }
            if flags & XATTR_REPLACE != 0 && !exists {
                return Err(FsError::NoData);
            }

            tx.execute(
                "INSERT INTO xattrs (ino, name, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(ino, name) DO UPDATE SET value = excluded.value",
                params![ino as i64, name, value],
            )?;
            tx.execute(
                "UPDATE inodes SET ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                params![ino as i64, sec as i64, nsec as i64],
            )?;
            tx.commit()?;
        }
        if let Ok(mut c) = self.shared.cache.write() {
            c.invalidate_ino(ino);
        }
        Ok(())
    }

    pub fn listxattr(&self, ino: u64) -> Result<Vec<u8>> {
        self.shared.maybe_refresh_external()?;
        let _ = self.shared.get_attr(ino)?;
        self.shared.with_reader(|conn| {
            let mut stmt =
                conn.prepare_cached("SELECT name FROM xattrs WHERE ino = ?1 ORDER BY name")?;
            let mut rows = stmt.query(params![ino as i64])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let name: Vec<u8> = row.get(0)?;
                out.extend_from_slice(&name);
                out.push(0);
            }
            Ok(out)
        })
    }

    pub fn removexattr(&self, ino: u64, name: &[u8]) -> Result<()> {
        let (sec, nsec) = now_timespec();
        {
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let _ = query_attr(&tx, ino)?;
            let changed = tx.execute(
                "DELETE FROM xattrs WHERE ino = ?1 AND name = ?2",
                params![ino as i64, name],
            )?;
            if changed == 0 {
                return Err(FsError::NoData);
            }
            tx.execute(
                "UPDATE inodes SET ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
                params![ino as i64, sec as i64, nsec as i64],
            )?;
            tx.commit()?;
        }
        if let Ok(mut c) = self.shared.cache.write() {
            c.invalidate_ino(ino);
        }
        Ok(())
    }

    pub fn statfs(&self) -> Result<StatFs> {
        self.shared.maybe_refresh_external()?;
        let bsize = 4096u64;
        let (used_bytes, inodes) = self.shared.with_reader(|conn| {
            let used: u64 = conn.query_row(
                "SELECT COALESCE(SUM(LENGTH(data)), 0) FROM chunks",
                [],
                |r| r.get::<_, i64>(0),
            )? as u64;
            let cnt: u64 = conn.query_row(
                "SELECT COUNT(*) FROM inodes WHERE nlink > 0",
                [],
                |r| r.get::<_, i64>(0),
            )? as u64;
            Ok((used, cnt))
        })?;

        let dirty_bytes = self
            .shared
            .wb
            .lock()
            .map(|wb| wb.dirty_bytes as u64)
            .unwrap_or(0);
        let total_used = used_bytes.saturating_add(dirty_bytes);

        let total_bytes = (16u64 * 1024 * 1024 * 1024).max(total_used.saturating_mul(2));
        let blocks = total_bytes / bsize;
        let used_blocks = total_used.div_ceil(bsize);
        let free_blocks = blocks.saturating_sub(used_blocks);

        let max_files = 10_000_000u64.max(inodes.saturating_mul(2));
        Ok(StatFs {
            blocks,
            bfree: free_blocks,
            bavail: free_blocks,
            files: max_files,
            ffree: max_files.saturating_sub(inodes),
            bsize: bsize as u32,
            namelen: MAX_NAME_LEN as u32,
            frsize: bsize as u32,
        })
    }

    // -----------------------------------------------------------------------
    // Instant copy-on-write snapshots
    // -----------------------------------------------------------------------

    pub fn snapshot_create(&self, name: &str, note: &str) -> Result<SnapshotInfo> {
        if name.is_empty() || name.contains('/') {
            return Err(FsError::InvalidArg("invalid snapshot name".into()));
        }
        self.shared.flush_all()?;
        let (sec, _) = now_timespec();

        let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
        let tx = conn.unchecked_transaction()?;
        let exists: bool = tx
            .query_row(
                "SELECT 1 FROM snapshots WHERE name = ?1",
                params![name],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if exists {
            return Err(FsError::AlreadyExists);
        }

        tx.execute(
            "INSERT INTO snapshots (name, created_at_sec, note) VALUES (?1, ?2, ?3)",
            params![name, sec as i64, note],
        )?;
        tx.execute(
            "INSERT INTO snapshot_inodes (
                snap, ino, kind, mode, uid, gid, size, nlink,
                atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                symlink_target
             )
             SELECT ?1, ino, kind, mode, uid, gid, size, nlink,
                    atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                    symlink_target
             FROM inodes WHERE nlink > 0",
            params![name],
        )?;
        tx.execute(
            "INSERT INTO snapshot_dentries (snap, parent_ino, name, child_ino)
             SELECT ?1, d.parent_ino, d.name, d.child_ino
             FROM dentries d
             JOIN inodes p ON p.ino = d.parent_ino AND p.nlink > 0
             JOIN inodes c ON c.ino = d.child_ino AND c.nlink > 0",
            params![name],
        )?;
        tx.execute(
            "INSERT INTO snapshot_extents (snap, ino, chunk_idx, chunk_hash)
             SELECT ?1, e.ino, e.chunk_idx, e.chunk_hash
             FROM file_extents e
             JOIN inodes i ON i.ino = e.ino AND i.nlink > 0",
            params![name],
        )?;
        tx.execute(
            "INSERT INTO snapshot_xattrs (snap, ino, name, value)
             SELECT ?1, x.ino, x.name, x.value
             FROM xattrs x
             JOIN inodes i ON i.ino = x.ino AND i.nlink > 0",
            params![name],
        )?;
        tx.execute(
            "UPDATE chunks
             SET refcount = refcount + d.cnt
             FROM (
                 SELECT chunk_hash, COUNT(*) AS cnt
                 FROM snapshot_extents
                 WHERE snap = ?1
                 GROUP BY chunk_hash
             ) AS d
             WHERE chunks.hash = d.chunk_hash",
            params![name],
        )?;

        tx.commit()?;
        self.shared
            .metrics
            .ops_snapshot
            .fetch_add(1, Ordering::Relaxed);
        Ok(SnapshotInfo {
            name: name.to_string(),
            created_at_sec: sec,
            note: note.to_string(),
        })
    }

    pub fn snapshot_list(&self) -> Result<Vec<SnapshotInfo>> {
        self.shared.maybe_refresh_external()?;
        self.shared.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT name, created_at_sec, note FROM snapshots ORDER BY created_at_sec, name",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(SnapshotInfo {
                    name: r.get(0)?,
                    created_at_sec: r.get::<_, i64>(1)? as u64,
                    note: r.get(2)?,
                })
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(Into::into)
        })
    }

    pub fn snapshot_restore(&self, name: &str) -> Result<()> {
        self.shared.flush_all()?;
        {
            let _flush_guard = self.shared.flush_lock.lock().map_err(|_| FsError::Poisoned)?;
            let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;

            let exists: bool = tx
                .query_row(
                    "SELECT 1 FROM snapshots WHERE name = ?1",
                    params![name],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);
            if !exists {
                return Err(FsError::NotFound);
            }

            tx.execute(
                "UPDATE chunks
                 SET refcount = refcount - d.cnt
                 FROM (
                     SELECT chunk_hash, COUNT(*) AS cnt
                     FROM file_extents
                     GROUP BY chunk_hash
                 ) AS d
                 WHERE chunks.hash = d.chunk_hash",
                [],
            )?;
            tx.execute_batch(
                "DELETE FROM xattrs;
                 DELETE FROM file_extents;
                 DELETE FROM dentries;
                 DELETE FROM inodes;",
            )?;
            tx.execute(
                "INSERT INTO inodes (
                    ino, kind, mode, uid, gid, size, nlink,
                    atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                    symlink_target
                 )
                 SELECT ino, kind, mode, uid, gid, size, nlink,
                        atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                        symlink_target
                 FROM snapshot_inodes WHERE snap = ?1",
                params![name],
            )?;
            tx.execute(
                "INSERT INTO dentries (parent_ino, name, child_ino)
                 SELECT parent_ino, name, child_ino FROM snapshot_dentries WHERE snap = ?1",
                params![name],
            )?;
            tx.execute(
                "INSERT INTO file_extents (ino, chunk_idx, chunk_hash)
                 SELECT ino, chunk_idx, chunk_hash FROM snapshot_extents WHERE snap = ?1",
                params![name],
            )?;
            tx.execute(
                "INSERT INTO xattrs (ino, name, value)
                 SELECT ino, name, value FROM snapshot_xattrs WHERE snap = ?1",
                params![name],
            )?;
            tx.execute(
                "UPDATE chunks
                 SET refcount = refcount + d.cnt
                 FROM (
                     SELECT chunk_hash, COUNT(*) AS cnt
                     FROM file_extents
                     GROUP BY chunk_hash
                 ) AS d
                 WHERE chunks.hash = d.chunk_hash",
                [],
            )?;
            tx.execute("DELETE FROM chunks WHERE refcount <= 0", [])?;

            let max_ino: i64 =
                tx.query_row("SELECT COALESCE(MAX(ino), 1) FROM inodes", [], |r| r.get(0))?;
            tx.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('next_ino', ?1)",
                params![(max_ino + 1).to_string()],
            )?;
            tx.commit()?;
        }

        if let Ok(mut wb) = self.shared.wb.lock() {
            wb.dirty_chunks.clear();
            wb.flushing_chunks.clear();
            wb.dirty_inodes.clear();
            wb.dirty_bytes = 0;
        }
        if let Ok(mut c) = self.shared.cache.write() {
            c.clear();
        }
        if let Ok(mut cc) = self.shared.chunk_cache.lock() {
            cc.clear();
        }
        if let Ok(mut h) = self.shared.handles.lock() {
            h.clear();
        }
        self.shared
            .metrics
            .ops_snapshot
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn snapshot_delete(&self, name: &str) -> Result<()> {
        self.shared.flush_all()?;
        let conn = self.shared.writer.lock().map_err(|_| FsError::Poisoned)?;
        let tx = conn.unchecked_transaction()?;

        let exists: bool = tx
            .query_row(
                "SELECT 1 FROM snapshots WHERE name = ?1",
                params![name],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !exists {
            return Err(FsError::NotFound);
        }

        tx.execute(
            "UPDATE chunks
             SET refcount = refcount - d.cnt
             FROM (
                 SELECT chunk_hash, COUNT(*) AS cnt
                 FROM snapshot_extents
                 WHERE snap = ?1
                 GROUP BY chunk_hash
             ) AS d
             WHERE chunks.hash = d.chunk_hash",
            params![name],
        )?;
        tx.execute("DELETE FROM snapshot_xattrs WHERE snap = ?1", params![name])?;
        tx.execute("DELETE FROM snapshot_extents WHERE snap = ?1", params![name])?;
        tx.execute("DELETE FROM snapshot_dentries WHERE snap = ?1", params![name])?;
        tx.execute("DELETE FROM snapshot_inodes WHERE snap = ?1", params![name])?;
        tx.execute("DELETE FROM snapshots WHERE name = ?1", params![name])?;
        tx.execute("DELETE FROM chunks WHERE refcount <= 0", [])?;

        tx.commit()?;
        self.shared
            .metrics
            .ops_snapshot
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // High-level host workspace path API & storage stats
    // -----------------------------------------------------------------------

    pub fn resolve_path(&self, path: &str) -> Result<u64> {
        self.shared.maybe_refresh_external()?;
        let parts = split_path(path)?;
        let mut cur = ROOT_INO;
        for part in parts {
            let attr = self.shared.get_attr(cur)?;
            if attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            cur = self
                .shared
                .lookup_child(cur, part.as_bytes())?
                .ok_or(FsError::NotFound)?;
        }
        Ok(cur)
    }

    pub fn stat_path(&self, path: &str) -> Result<InodeAttr> {
        let ino = self.resolve_path(path)?;
        self.getattr(ino)
    }

    pub fn mkdir_all(&self, path: &str) -> Result<u64> {
        let parts = split_path(path)?;
        let mut cur = ROOT_INO;
        for part in parts {
            match self.lookup(cur, part.as_bytes()) {
                Ok(attr) => {
                    self.forget(attr.ino, 1);
                    if attr.kind != InodeKind::Dir {
                        return Err(FsError::NotDir);
                    }
                    cur = attr.ino;
                }
                Err(FsError::NotFound) => {
                    let attr = self.mkdir(cur, part.as_bytes(), 0o755, 0, 0, 0)?;
                    self.forget(attr.ino, 1);
                    cur = attr.ino;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(cur)
    }

    pub fn write_file(&self, path: &str, data: &[u8]) -> Result<InodeAttr> {
        let (parent_parts, leaf) = split_parent_leaf(path)?;
        let parent_path = format!("/{}", parent_parts.join("/"));
        let parent_ino = self.mkdir_all(&parent_path)?;

        let ino = match self.lookup(parent_ino, leaf.as_bytes()) {
            Ok(attr) => {
                self.forget(attr.ino, 1);
                if attr.kind == InodeKind::Dir {
                    return Err(FsError::IsDir);
                }
                let fh = self.open_inode(attr.ino, O_WRONLY | O_TRUNC)?;
                let res = self.write(attr.ino, fh, 0, data);
                let _ = self.release(attr.ino, fh);
                res?;
                attr.ino
            }
            Err(FsError::NotFound) => {
                let (attr, fh) =
                    self.create(parent_ino, leaf.as_bytes(), 0o644, O_WRONLY, 0, 0, 0)?;
                self.forget(attr.ino, 1);
                let res = self.write(attr.ino, fh, 0, data);
                let _ = self.release(attr.ino, fh);
                res?;
                attr.ino
            }
            Err(e) => return Err(e),
        };
        self.getattr(ino)
    }

    pub fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let ino = self.resolve_path(path)?;
        let attr = self.getattr(ino)?;
        if attr.kind == InodeKind::Dir {
            return Err(FsError::IsDir);
        }
        let fh = self.open_inode(ino, O_RDONLY)?;
        let res = self.read(ino, fh, 0, attr.size.min(u32::MAX as u64) as u32);
        let _ = self.release(ino, fh);
        res
    }

    pub fn list_dir(&self, path: &str) -> Result<Vec<(String, InodeAttr)>> {
        let ino = self.resolve_path(path)?;
        let entries = self.readdir(ino, 0)?;
        let mut out = Vec::new();
        for e in entries {
            if e.name == b"." || e.name == b".." {
                continue;
            }
            let attr = self.getattr(e.ino)?;
            out.push((String::from_utf8_lossy(&e.name).into_owned(), attr));
        }
        Ok(out)
    }

    pub fn remove_path(&self, path: &str, recursive: bool) -> Result<()> {
        let (parent_parts, leaf) = split_parent_leaf(path)?;
        let parent_path = format!("/{}", parent_parts.join("/"));
        let parent_ino = self.resolve_path(&parent_path)?;
        let attr = self.lookup(parent_ino, leaf.as_bytes())?;
        self.forget(attr.ino, 1);

        if attr.kind == InodeKind::Dir {
            if recursive {
                let children = self.list_dir(path)?;
                for (name, _) in children {
                    let child_path = format!("{}/{}", path.trim_end_matches('/'), name);
                    self.remove_path(&child_path, true)?;
                }
            }
            self.rmdir(parent_ino, leaf.as_bytes())
        } else {
            self.unlink(parent_ino, leaf.as_bytes())
        }
    }

    pub fn storage_stats(&self) -> Result<StorageStats> {
        self.shared.refresh_if_externally_modified()?;
        self.shared.flush_all()?;
        self.shared.with_reader(|conn| {
            let (inode_count, file_count, dir_count, symlink_count, logical_bytes): (
                i64,
                i64,
                i64,
                i64,
                i64,
            ) = conn.query_row(
                "SELECT
                    COUNT(*),
                    COALESCE(SUM(CASE WHEN kind = 1 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN kind = 2 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN kind = 3 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN kind = 1 THEN size ELSE 0 END), 0)
                 FROM inodes WHERE nlink > 0",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )?;

            let referenced_chunk_bytes: i64 = conn.query_row(
                "SELECT COALESCE(SUM(LENGTH(c.data)), 0)
                 FROM file_extents e
                 JOIN chunks c ON c.hash = e.chunk_hash
                 JOIN inodes i ON i.ino = e.ino AND i.nlink > 0",
                [],
                |r| r.get(0),
            )?;

            let (unique_chunks, physical_chunk_bytes): (i64, i64) = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(data)), 0) FROM chunks",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;

            let snapshot_count: i64 =
                conn.query_row("SELECT COUNT(*) FROM snapshots", [], |r| r.get(0))?;

            let db_file_bytes = self
                .shared
                .db_path
                .as_ref()
                .and_then(|p| std::fs::metadata(p).ok())
                .map(|m| m.len())
                .unwrap_or(0);

            Ok(StorageStats {
                chunk_size: self.shared.chunk_size as u64,
                inode_count: inode_count as u64,
                file_count: file_count as u64,
                dir_count: dir_count as u64,
                symlink_count: symlink_count as u64,
                logical_bytes: logical_bytes as u64,
                referenced_chunk_bytes: referenced_chunk_bytes as u64,
                unique_chunks: unique_chunks as u64,
                physical_chunk_bytes: physical_chunk_bytes as u64,
                snapshot_count: snapshot_count as u64,
                db_file_bytes,
            })
        })
    }
}

impl FsShared {
    fn maybe_refresh_external(&self) -> Result<bool> {
        if self.db_path.is_none() {
            return Ok(false);
        }
        if self.external_check_interval_ms > 0 {
            let now_ms = self.started_at.elapsed().as_millis() as u64;
            let last = self.last_check_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last) < self.external_check_interval_ms {
                return Ok(false);
            }
            if self
                .last_check_ms
                .compare_exchange(last, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
            {
                return Ok(false);
            }
        }
        self.refresh_if_externally_modified()
    }

    fn refresh_if_externally_modified(&self) -> Result<bool> {
        if self.db_path.is_none() {
            return Ok(false);
        }
        let ver = {
            let conn = self.writer.lock().map_err(|_| FsError::Poisoned)?;
            query_data_version(&conn)?
        };
        let prev = self.last_data_version.load(Ordering::Acquire);
        if ver != prev {
            self.last_data_version.store(ver, Ordering::Release);
            if let Ok(mut c) = self.cache.write() {
                c.clear();
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn with_reader<T, F: FnOnce(&Connection) -> Result<T>>(&self, f: F) -> Result<T> {
        if let Some(guard) = self.readers.try_checkout() {
            f(&guard)
        } else {
            let conn = self.writer.lock().map_err(|_| FsError::Poisoned)?;
            f(&conn)
        }
    }

    fn get_attr(&self, ino: u64) -> Result<InodeAttr> {
        let snap_epoch = if let Ok(c) = self.cache.read() {
            if let Some(attr) = c.get_attr(ino) {
                return Ok(attr);
            }
            c.epoch()
        } else {
            return Err(FsError::Poisoned);
        };

        let mut attr = self.with_reader(|conn| query_attr(conn, ino))?;
        if let Ok(wb) = self.wb.lock() {
            if let Some(dirty) = wb.dirty_inodes.get(&ino) {
                attr.size = attr.size.max(dirty.size);
                if let Some(m) = dirty.mode {
                    attr.mode = m;
                }
                attr.mtime_sec = dirty.mtime_sec;
                attr.mtime_nsec = dirty.mtime_nsec;
                attr.ctime_sec = dirty.ctime_sec;
                attr.ctime_nsec = dirty.ctime_nsec;
            }
        }
        if let Ok(mut c) = self.cache.write() {
            c.insert_attr_if_epoch(snap_epoch, attr);
        }
        Ok(attr)
    }

    fn lookup_child(&self, parent: u64, name: &[u8]) -> Result<Option<u64>> {
        let snap_epoch = if let Ok(c) = self.cache.read() {
            if let Some(hit) = c.get_dentry(parent, name) {
                self.metrics
                    .dentry_cache_hits
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(hit);
            }
            c.epoch()
        } else {
            return Err(FsError::Poisoned);
        };
        self.metrics
            .dentry_cache_misses
            .fetch_add(1, Ordering::Relaxed);

        let res = self.with_reader(|conn| lookup_child_conn(conn, parent, name))?;
        if let Ok(mut c) = self.cache.write() {
            c.insert_dentry_if_epoch(snap_epoch, parent, name, res);
        }
        Ok(res)
    }

    fn parent_of(&self, ino: u64) -> Result<Option<u64>> {
        self.with_reader(|conn| parent_of_conn(conn, ino))
    }

    fn read_chunk_cached(&self, ino: u64, chunk_idx: u64) -> Result<Option<Arc<Vec<u8>>>> {
        let (cached_ext, snap_epoch) = {
            let c = self.cache.read().map_err(|_| FsError::Poisoned)?;
            (c.get_extent(ino, chunk_idx), c.epoch())
        };

        if let Some(opt_hash) = cached_ext {
            match opt_hash {
                None => return Ok(None),
                Some(hash) => {
                    if let Ok(mut cc) = self.chunk_cache.lock() {
                        if let Some(data) = cc.get(&hash) {
                            self.metrics.read_cache_hits.fetch_add(1, Ordering::Relaxed);
                            return Ok(Some(data));
                        }
                    }
                    self.metrics
                        .read_cache_misses
                        .fetch_add(1, Ordering::Relaxed);
                    let data = self.with_reader(|conn| {
                        let bytes: Option<Vec<u8>> = conn
                            .query_row(
                                "SELECT data FROM chunks WHERE hash = ?1",
                                params![&hash[..]],
                                |r| r.get(0),
                            )
                            .optional()?;
                        Ok(bytes)
                    })?;
                    if let Some(bytes) = data {
                        let arc = Arc::new(bytes);
                        if let Ok(mut cc) = self.chunk_cache.lock() {
                            cc.insert(hash, arc.clone());
                        }
                        return Ok(Some(arc));
                    }
                    return Ok(None);
                }
            }
        }

        // Extent cache miss: query extent + chunk data in a single SQLite join.
        self.metrics
            .read_cache_misses
            .fetch_add(1, Ordering::Relaxed);
        let found = self.with_reader(|conn| {
            let row: Option<(Vec<u8>, Vec<u8>)> = conn
                .query_row(
                    "SELECT e.chunk_hash, c.data
                     FROM file_extents e
                     JOIN chunks c ON c.hash = e.chunk_hash
                     WHERE e.ino = ?1 AND e.chunk_idx = ?2",
                    params![ino as i64, chunk_idx as i64],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            Ok(row)
        })?;

        match found {
            Some((hash_vec, data)) if hash_vec.len() == 32 => {
                let mut hash = [0u8; 32];
                hash.copy_from_slice(&hash_vec);
                let arc = Arc::new(data);
                if let Ok(mut cc) = self.chunk_cache.lock() {
                    cc.insert(hash, arc.clone());
                }
                if let Ok(mut c) = self.cache.write() {
                    c.insert_extent_if_epoch(snap_epoch, ino, chunk_idx, Some(hash));
                }
                Ok(Some(arc))
            }
            Some((_, data)) => Ok(Some(Arc::new(data))),
            None => {
                if let Ok(mut c) = self.cache.write() {
                    c.insert_extent_if_epoch(snap_epoch, ino, chunk_idx, None);
                }
                Ok(None)
            }
        }
    }

    fn flush_all(&self) -> Result<()> {
        loop {
            let flushed = self.flush_dirty_batch()?;
            if !flushed {
                let empty = self.wb.lock().map(|wb| wb.is_empty()).unwrap_or(true);
                if empty {
                    return Ok(());
                }
            }
        }
    }

    fn flush_dirty_batch(&self) -> Result<bool> {
        let _flush_guard = self.flush_lock.lock().map_err(|_| FsError::Poisoned)?;
        let t0 = Instant::now();

        let (chunks, inodes) = {
            let mut wb = self.wb.lock().map_err(|_| FsError::Poisoned)?;
            if wb.dirty_chunks.is_empty() && wb.dirty_inodes.is_empty() {
                return Ok(false);
            }
            let moved_chunks = std::mem::take(&mut wb.dirty_chunks);
            wb.dirty_bytes = 0;
            for (&k, v) in &moved_chunks {
                wb.flushing_chunks.insert(
                    k,
                    DirtyChunk {
                        data: v.data.clone(),
                        gen: v.gen,
                    },
                );
            }
            let snap_inodes: Vec<(u64, DirtyInodeMeta)> =
                wb.dirty_inodes.iter().map(|(&i, &m)| (i, m)).collect();
            (moved_chunks, snap_inodes)
        };

        // Compute SHA-256 hashes OUTSIDE all locks!
        let hashed: Vec<((u64, u64), u64, [u8; 32], Vec<u8>)> = chunks
            .into_iter()
            .map(|(key, dc)| {
                let h = sha256(&dc.data);
                (key, dc.gen, h, dc.data)
            })
            .collect();

        // Commit entire batch in ONE single SQLite WAL transaction.
        let committed: Vec<((u64, u64), u64, [u8; 32], Arc<Vec<u8>>)> = {
            let conn = self.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;

            let mut existing_inos: HashMap<u64, bool> = HashMap::new();
            let mut committed_items = Vec::with_capacity(hashed.len());

            for ((ino, chunk_idx), gen, new_hash, data) in hashed {
                let alive = match existing_inos.get(&ino) {
                    Some(&b) => b,
                    None => {
                        let b: bool = tx
                            .query_row(
                                "SELECT 1 FROM inodes WHERE ino = ?1",
                                params![ino as i64],
                                |_| Ok(true),
                            )
                            .optional()?
                            .unwrap_or(false);
                        existing_inos.insert(ino, b);
                        b
                    }
                };
                if !alive {
                    continue;
                }

                let old_hash: Option<Vec<u8>> = tx
                    .query_row(
                        "SELECT chunk_hash FROM file_extents WHERE ino = ?1 AND chunk_idx = ?2",
                        params![ino as i64, chunk_idx as i64],
                        |r| r.get(0),
                    )
                    .optional()?;

                if let Some(ref oh) = old_hash {
                    if oh.as_slice() == new_hash.as_slice() {
                        committed_items.push(((ino, chunk_idx), gen, new_hash, Arc::new(data)));
                        continue;
                    }
                }

                tx.execute(
                    "INSERT INTO chunks (hash, data, refcount) VALUES (?1, ?2, 1)
                     ON CONFLICT(hash) DO UPDATE SET refcount = refcount + 1",
                    params![&new_hash[..], &data],
                )?;
                tx.execute(
                    "INSERT INTO file_extents (ino, chunk_idx, chunk_hash) VALUES (?1, ?2, ?3)
                     ON CONFLICT(ino, chunk_idx) DO UPDATE SET chunk_hash = excluded.chunk_hash",
                    params![ino as i64, chunk_idx as i64, &new_hash[..]],
                )?;
                if let Some(oh) = old_hash {
                    dec_chunk_ref(&tx, &oh)?;
                }

                committed_items.push(((ino, chunk_idx), gen, new_hash, Arc::new(data)));
            }

            for (ino, meta) in &inodes {
                tx.execute(
                    "UPDATE inodes SET
                        size = MAX(size, ?2),
                        mode = COALESCE(?7, mode),
                        mtime_sec = ?3, mtime_nsec = ?4,
                        ctime_sec = ?5, ctime_nsec = ?6
                     WHERE ino = ?1",
                    params![
                        *ino as i64,
                        meta.size as i64,
                        meta.mtime_sec as i64,
                        meta.mtime_nsec as i64,
                        meta.ctime_sec as i64,
                        meta.ctime_nsec as i64,
                        meta.mode.map(|m| m as i64),
                    ],
                )?;
            }

            tx.commit()?;
            committed_items
        };

        // Populate caches and release flushing_chunks cleanly.
        if let Ok(mut cc) = self.chunk_cache.lock() {
            for (_, _, hash, ref data) in &committed {
                cc.insert(*hash, data.clone());
            }
        }
        if let Ok(mut c) = self.cache.write() {
            for ((ino, chunk_idx), _, hash, _) in &committed {
                c.insert_extent(*ino, *chunk_idx, Some(*hash));
            }
        }
        if let Ok(mut wb) = self.wb.lock() {
            wb.flushing_chunks.clear();
            for (ino, meta) in inodes {
                if let Some(cur) = wb.dirty_inodes.get(&ino) {
                    if cur.gen == meta.gen {
                        wb.dirty_inodes.remove(&ino);
                    }
                }
            }
        }

        self.metrics.flushes_total.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .flush_chunks_total
            .fetch_add(committed.len() as u64, Ordering::Relaxed);
        self.metrics
            .flush_duration_us_total
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        Ok(true)
    }

    fn create_file(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        let (sec, nsec) = now_timespec();
        let full_mode = InodeKind::File.s_ifmt() | (mode & 0o7777);
        let ino = {
            let conn = self.writer.lock().map_err(|_| FsError::Poisoned)?;
            let tx = conn.unchecked_transaction()?;
            let parent_attr = query_attr(&tx, parent)?;
            if parent_attr.kind != InodeKind::Dir {
                return Err(FsError::NotDir);
            }
            if lookup_child_conn(&tx, parent, name)?.is_some() {
                return Err(FsError::AlreadyExists);
            }
            let ino = alloc_ino(&tx)?;
            tx.execute(
                "INSERT INTO inodes (
                    ino, kind, mode, uid, gid, size, nlink,
                    atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec,
                    symlink_target
                ) VALUES (?1, ?2, ?3, ?4, ?5, 0, 1, ?6, ?7, ?6, ?7, ?6, ?7, NULL)",
                params![
                    ino as i64,
                    InodeKind::File as i64,
                    full_mode as i64,
                    uid as i64,
                    gid as i64,
                    sec as i64,
                    nsec as i64,
                ],
            )?;
            tx.execute(
                "INSERT INTO dentries (parent_ino, name, child_ino) VALUES (?1, ?2, ?3)",
                params![parent as i64, name, ino as i64],
            )?;
            touch_dir_tx(&tx, parent, sec, nsec)?;
            tx.commit()?;
            ino
        };

        let attr = InodeAttr {
            ino,
            kind: InodeKind::File,
            mode: full_mode,
            uid,
            gid,
            size: 0,
            nlink: 1,
            atime_sec: sec,
            atime_nsec: nsec,
            mtime_sec: sec,
            mtime_nsec: nsec,
            ctime_sec: sec,
            ctime_nsec: nsec,
        };
        if let Ok(mut c) = self.cache.write() {
            c.insert_dentry(parent, name, Some(ino));
            c.insert_attr(attr);
            c.invalidate_ino(parent);
        }
        Ok(attr)
    }

    fn inc_lookup(&self, ino: u64) {
        if let Ok(mut h) = self.handles.lock() {
            h.inc_lookup(ino);
        }
    }

    fn maybe_gc_orphan(&self, ino: u64) {
        if ino == ROOT_INO {
            return;
        }
        let referenced = self
            .handles
            .lock()
            .map(|h| h.is_referenced(ino))
            .unwrap_or(true);
        if referenced {
            return;
        }

        let nlink: Option<i64> = self
            .with_reader(|conn| {
                conn.query_row(
                    "SELECT nlink FROM inodes WHERE ino = ?1",
                    params![ino as i64],
                    |r| r.get(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .ok()
            .flatten();

        if nlink != Some(0) {
            return;
        }

        // Discard pending buffered writes so short-lived temp files never touch disk.
        if let Ok(mut wb) = self.wb.lock() {
            wb.discard_inode(ino);
        }
        if let Ok(conn) = self.writer.lock() {
            if let Ok(tx) = conn.unchecked_transaction() {
                let _ = delete_all_extents(&tx, ino);
                let _ = tx.execute("DELETE FROM xattrs WHERE ino = ?1", params![ino as i64]);
                let _ = tx.execute("DELETE FROM inodes WHERE ino = ?1", params![ino as i64]);
                let _ = tx.commit();
            }
        }
        if let Ok(mut c) = self.cache.write() {
            c.invalidate_ino(ino);
            c.invalidate_extents_for_ino(ino);
        }
    }
}

fn query_data_version(conn: &Connection) -> Result<u64> {
    let v: i64 = conn.query_row("PRAGMA data_version", [], |r| r.get(0))?;
    Ok(v as u64)
}

fn lookup_child_conn(conn: &Connection, parent: u64, name: &[u8]) -> Result<Option<u64>> {
    let child: Option<i64> = conn
        .query_row(
            "SELECT child_ino FROM dentries WHERE parent_ino = ?1 AND name = ?2",
            params![parent as i64, name],
            |r| r.get(0),
        )
        .optional()?;
    Ok(child.map(|v| v as u64))
}

fn parent_of_conn(conn: &Connection, ino: u64) -> Result<Option<u64>> {
    if ino == ROOT_INO {
        return Ok(Some(ROOT_INO));
    }
    let p: Option<i64> = conn
        .query_row(
            "SELECT parent_ino FROM dentries WHERE child_ino = ?1 LIMIT 1",
            params![ino as i64],
            |r| r.get(0),
        )
        .optional()?;
    Ok(p.map(|v| v as u64))
}

fn dir_has_children_conn(conn: &Connection, ino: u64) -> Result<bool> {
    let has: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM dentries WHERE parent_ino = ?1 LIMIT 1",
            params![ino as i64],
            |r| r.get(0),
        )
        .optional()?;
    Ok(has.is_some())
}

fn is_ancestor_conn(conn: &Connection, ancestor: u64, mut node: u64) -> Result<bool> {
    for _ in 0..4096 {
        if node == ancestor {
            return Ok(true);
        }
        if node == ROOT_INO {
            return Ok(false);
        }
        match parent_of_conn(conn, node)? {
            Some(p) if p != node => node = p,
            _ => return Ok(false),
        }
    }
    Err(FsError::Loop)
}

fn query_attr(conn: &Connection, ino: u64) -> Result<InodeAttr> {
    let row = conn
        .query_row(
            "SELECT ino, kind, mode, uid, gid, size, nlink,
                    atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec
             FROM inodes WHERE ino = ?1",
            params![ino as i64],
            |r| {
                let kind_raw: i64 = r.get(1)?;
                let kind = InodeKind::from_db(kind_raw).unwrap_or(InodeKind::File);
                let mode_raw = r.get::<_, i64>(2)? as u32;
                let mode = if mode_raw & S_IFMT == 0 {
                    kind.s_ifmt() | mode_raw
                } else {
                    mode_raw
                };
                Ok(InodeAttr {
                    ino: r.get::<_, i64>(0)? as u64,
                    kind,
                    mode,
                    uid: r.get::<_, i64>(3)? as u32,
                    gid: r.get::<_, i64>(4)? as u32,
                    size: r.get::<_, i64>(5)? as u64,
                    nlink: r.get::<_, i64>(6)? as u32,
                    atime_sec: r.get::<_, i64>(7)? as u64,
                    atime_nsec: r.get::<_, i64>(8)? as u32,
                    mtime_sec: r.get::<_, i64>(9)? as u64,
                    mtime_nsec: r.get::<_, i64>(10)? as u32,
                    ctime_sec: r.get::<_, i64>(11)? as u64,
                    ctime_nsec: r.get::<_, i64>(12)? as u32,
                })
            },
        )
        .optional()?;
    row.ok_or(FsError::NotFound)
}

fn alloc_ino(tx: &Transaction<'_>) -> Result<u64> {
    let cur: u64 = tx
        .query_row("SELECT value FROM meta WHERE key = 'next_ino'", [], |r| {
            r.get::<_, String>(0)
        })?
        .parse()
        .map_err(|_| FsError::Io("corrupt next_ino in meta".into()))?;
    tx.execute(
        "UPDATE meta SET value = ?1 WHERE key = 'next_ino'",
        params![(cur + 1).to_string()],
    )?;
    Ok(cur)
}

fn touch_dir_tx(tx: &Transaction<'_>, dir_ino: u64, sec: u64, nsec: u32) -> Result<()> {
    tx.execute(
        "UPDATE inodes SET mtime_sec = ?2, mtime_nsec = ?3,
         ctime_sec = ?2, ctime_nsec = ?3 WHERE ino = ?1",
        params![dir_ino as i64, sec as i64, nsec as i64],
    )?;
    Ok(())
}

fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s: OsString = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

fn validate_name(name: &[u8]) -> Result<()> {
    if name.is_empty() {
        return Err(FsError::InvalidArg("empty name".into()));
    }
    if name.len() > MAX_NAME_LEN {
        return Err(FsError::NameTooLong);
    }
    if name.contains(&0) || name.contains(&b'/') {
        return Err(FsError::InvalidArg("invalid byte in name".into()));
    }
    Ok(())
}

fn split_path(path: &str) -> Result<Vec<&str>> {
    if path.is_empty() {
        return Err(FsError::InvalidArg("empty path".into()));
    }
    let parts: Vec<&str> = path
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    for p in &parts {
        if *p == ".." {
            return Err(FsError::InvalidArg(
                "parent traversal '..' not allowed".into(),
            ));
        }
        validate_name(p.as_bytes())?;
    }
    Ok(parts)
}

fn split_parent_leaf(path: &str) -> Result<(Vec<&str>, &str)> {
    let mut parts = split_path(path)?;
    let leaf = parts
        .pop()
        .ok_or_else(|| FsError::InvalidArg("path refers to root directory".into()))?;
    Ok((parts, leaf))
}
