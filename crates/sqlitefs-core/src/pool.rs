use std::ops::Deref;
use std::path::Path;
use std::sync::{Condvar, Mutex};

use rusqlite::{Connection, OpenFlags};

use crate::error::Result;
use crate::types::FsConfig;

/// Concurrent SQLite WAL reader pool for file-backed databases.
/// For `:memory:` databases (where connections cannot share state), it is empty
/// and callers borrow the primary writer connection instead.
pub struct ReaderPool {
    pool: Option<PoolInner>,
}

struct PoolInner {
    conns: Mutex<Vec<Connection>>,
    cv: Condvar,
}

pub struct ReaderGuard<'a> {
    pool: &'a PoolInner,
    conn: Option<Connection>,
}

impl Deref for ReaderGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("reader connection present")
    }
}

impl Drop for ReaderGuard<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if let Ok(mut list) = self.pool.conns.lock() {
                list.push(conn);
                self.pool.cv.notify_one();
            }
        }
    }
}

impl ReaderPool {
    pub fn open_file(path: &Path, cfg: &FsConfig) -> Result<Self> {
        let count = cfg.reader_pool_size.max(1);
        let mut conns = Vec::with_capacity(count);
        let per_reader_kb = (cfg.cache_size_kb / 4).max(4096);
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;

        for _ in 0..count {
            let conn = Connection::open_with_flags(path, flags)?;
            conn.execute_batch(&format!(
                "PRAGMA busy_timeout = 5000;
                 PRAGMA temp_store = MEMORY;
                 PRAGMA cache_size = -{per_reader_kb};
                 PRAGMA mmap_size = {};
                 PRAGMA query_only = ON;",
                cfg.mmap_size
            ))?;
            conns.push(conn);
        }

        Ok(Self {
            pool: Some(PoolInner {
                conns: Mutex::new(conns),
                cv: Condvar::new(),
            }),
        })
    }

    pub fn disabled() -> Self {
        Self { pool: None }
    }

    pub fn try_checkout(&self) -> Option<ReaderGuard<'_>> {
        let inner = self.pool.as_ref()?;
        let mut list = inner.conns.lock().ok()?;
        while list.is_empty() {
            list = inner.cv.wait(list).ok()?;
        }
        let conn = list.pop()?;
        Some(ReaderGuard {
            pool: inner,
            conn: Some(conn),
        })
    }
}
