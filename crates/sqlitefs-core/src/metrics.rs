use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Lock-free atomic operational counters inside `SqliteFs`.
#[derive(Default)]
pub(crate) struct FsMetrics {
    pub ops_lookup: AtomicU64,
    pub ops_getattr: AtomicU64,
    pub ops_setattr: AtomicU64,
    pub ops_read: AtomicU64,
    pub ops_write: AtomicU64,
    pub ops_create: AtomicU64,
    pub ops_unlink: AtomicU64,
    pub ops_mkdir: AtomicU64,
    pub ops_rmdir: AtomicU64,
    pub ops_rename: AtomicU64,
    pub ops_readdir: AtomicU64,
    pub ops_fsync: AtomicU64,
    pub ops_copy_file_range: AtomicU64,
    pub ops_snapshot: AtomicU64,
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub bytes_cow_copied: AtomicU64,
    pub read_cache_hits: AtomicU64,
    pub read_cache_misses: AtomicU64,
    pub dentry_cache_hits: AtomicU64,
    pub dentry_cache_misses: AtomicU64,
    pub flushes_total: AtomicU64,
    pub flush_chunks_total: AtomicU64,
    pub flush_duration_us_total: AtomicU64,
    pub fsync_duration_us_total: AtomicU64,
}

impl FsMetrics {
    pub fn snapshot(
        &self,
        dirty_bytes: u64,
        read_cache_bytes: u64,
        open_handles: u64,
    ) -> MetricsSnapshot {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        MetricsSnapshot {
            ops_lookup: g(&self.ops_lookup),
            ops_getattr: g(&self.ops_getattr),
            ops_setattr: g(&self.ops_setattr),
            ops_read: g(&self.ops_read),
            ops_write: g(&self.ops_write),
            ops_create: g(&self.ops_create),
            ops_unlink: g(&self.ops_unlink),
            ops_mkdir: g(&self.ops_mkdir),
            ops_rmdir: g(&self.ops_rmdir),
            ops_rename: g(&self.ops_rename),
            ops_readdir: g(&self.ops_readdir),
            ops_fsync: g(&self.ops_fsync),
            ops_copy_file_range: g(&self.ops_copy_file_range),
            ops_snapshot: g(&self.ops_snapshot),
            bytes_read: g(&self.bytes_read),
            bytes_written: g(&self.bytes_written),
            bytes_cow_copied: g(&self.bytes_cow_copied),
            read_cache_hits: g(&self.read_cache_hits),
            read_cache_misses: g(&self.read_cache_misses),
            dentry_cache_hits: g(&self.dentry_cache_hits),
            dentry_cache_misses: g(&self.dentry_cache_misses),
            flushes_total: g(&self.flushes_total),
            flush_chunks_total: g(&self.flush_chunks_total),
            flush_duration_us_total: g(&self.flush_duration_us_total),
            fsync_duration_us_total: g(&self.fsync_duration_us_total),
            dirty_bytes,
            read_cache_bytes,
            open_handles,
        }
    }
}

/// Point-in-time snapshot of filesystem counters and gauges.
#[derive(Debug, Clone, Default)]
pub struct MetricsSnapshot {
    pub ops_lookup: u64,
    pub ops_getattr: u64,
    pub ops_setattr: u64,
    pub ops_read: u64,
    pub ops_write: u64,
    pub ops_create: u64,
    pub ops_unlink: u64,
    pub ops_mkdir: u64,
    pub ops_rmdir: u64,
    pub ops_rename: u64,
    pub ops_readdir: u64,
    pub ops_fsync: u64,
    pub ops_copy_file_range: u64,
    pub ops_snapshot: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub bytes_cow_copied: u64,
    pub read_cache_hits: u64,
    pub read_cache_misses: u64,
    pub dentry_cache_hits: u64,
    pub dentry_cache_misses: u64,
    pub flushes_total: u64,
    pub flush_chunks_total: u64,
    pub flush_duration_us_total: u64,
    pub fsync_duration_us_total: u64,
    pub dirty_bytes: u64,
    pub read_cache_bytes: u64,
    pub open_handles: u64,
}

impl MetricsSnapshot {
    /// Render metrics in Prometheus text exposition format (version 0.0.4).
    pub fn render_prometheus(&self) -> String {
        let mut s = String::with_capacity(2048);

        let _ = writeln!(s, "# HELP sqlitefs_ops_total Total filesystem operations by type.");
        let _ = writeln!(s, "# TYPE sqlitefs_ops_total counter");
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"lookup\"}} {}", self.ops_lookup);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"getattr\"}} {}", self.ops_getattr);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"setattr\"}} {}", self.ops_setattr);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"read\"}} {}", self.ops_read);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"write\"}} {}", self.ops_write);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"create\"}} {}", self.ops_create);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"unlink\"}} {}", self.ops_unlink);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"mkdir\"}} {}", self.ops_mkdir);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"rmdir\"}} {}", self.ops_rmdir);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"rename\"}} {}", self.ops_rename);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"readdir\"}} {}", self.ops_readdir);
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"fsync\"}} {}", self.ops_fsync);
        let _ = writeln!(
            s,
            "sqlitefs_ops_total{{op=\"copy_file_range\"}} {}",
            self.ops_copy_file_range
        );
        let _ = writeln!(s, "sqlitefs_ops_total{{op=\"snapshot\"}} {}", self.ops_snapshot);

        let _ = writeln!(
            s,
            "# HELP sqlitefs_ops_copy_file_range_total Total copy_file_range operations."
        );
        let _ = writeln!(s, "# TYPE sqlitefs_ops_copy_file_range_total counter");
        let _ = writeln!(
            s,
            "sqlitefs_ops_copy_file_range_total {}",
            self.ops_copy_file_range
        );

        let _ = writeln!(s, "# HELP sqlitefs_bytes_read_total Total bytes read.");
        let _ = writeln!(s, "# TYPE sqlitefs_bytes_read_total counter");
        let _ = writeln!(s, "sqlitefs_bytes_read_total {}", self.bytes_read);

        let _ = writeln!(s, "# HELP sqlitefs_bytes_written_total Total bytes written.");
        let _ = writeln!(s, "# TYPE sqlitefs_bytes_written_total counter");
        let _ = writeln!(s, "sqlitefs_bytes_written_total {}", self.bytes_written);

        let _ = writeln!(
            s,
            "# HELP sqlitefs_bytes_cow_copied_total Total bytes zero-copy cloned via copy_file_range."
        );
        let _ = writeln!(s, "# TYPE sqlitefs_bytes_cow_copied_total counter");
        let _ = writeln!(s, "sqlitefs_bytes_cow_copied_total {}", self.bytes_cow_copied);

        let _ = writeln!(s, "# HELP sqlitefs_read_cache_hits_total Chunk LRU cache hits.");
        let _ = writeln!(s, "# TYPE sqlitefs_read_cache_hits_total counter");
        let _ = writeln!(s, "sqlitefs_read_cache_hits_total {}", self.read_cache_hits);

        let _ = writeln!(s, "# HELP sqlitefs_read_cache_misses_total Chunk LRU cache misses.");
        let _ = writeln!(s, "# TYPE sqlitefs_read_cache_misses_total counter");
        let _ = writeln!(s, "sqlitefs_read_cache_misses_total {}", self.read_cache_misses);

        let _ = writeln!(s, "# HELP sqlitefs_dentry_cache_hits_total Dentry cache hits.");
        let _ = writeln!(s, "# TYPE sqlitefs_dentry_cache_hits_total counter");
        let _ = writeln!(s, "sqlitefs_dentry_cache_hits_total {}", self.dentry_cache_hits);

        let _ = writeln!(s, "# HELP sqlitefs_dentry_cache_misses_total Dentry cache misses.");
        let _ = writeln!(s, "# TYPE sqlitefs_dentry_cache_misses_total counter");
        let _ = writeln!(s, "sqlitefs_dentry_cache_misses_total {}", self.dentry_cache_misses);

        let _ = writeln!(s, "# HELP sqlitefs_flushes_total Write-back group-commit flushes.");
        let _ = writeln!(s, "# TYPE sqlitefs_flushes_total counter");
        let _ = writeln!(s, "sqlitefs_flushes_total {}", self.flushes_total);

        let _ = writeln!(
            s,
            "# HELP sqlitefs_flush_chunks_total Total dirty chunks committed by flushes."
        );
        let _ = writeln!(s, "# TYPE sqlitefs_flush_chunks_total counter");
        let _ = writeln!(s, "sqlitefs_flush_chunks_total {}", self.flush_chunks_total);

        let _ = writeln!(
            s,
            "# HELP sqlitefs_flush_duration_microseconds_total Cumulative write-back flush duration in microseconds."
        );
        let _ = writeln!(
            s,
            "# TYPE sqlitefs_flush_duration_microseconds_total counter"
        );
        let _ = writeln!(
            s,
            "sqlitefs_flush_duration_microseconds_total {}",
            self.flush_duration_us_total
        );

        let _ = writeln!(
            s,
            "# HELP sqlitefs_fsync_duration_microseconds_total Cumulative fsync duration in microseconds."
        );
        let _ = writeln!(
            s,
            "# TYPE sqlitefs_fsync_duration_microseconds_total counter"
        );
        let _ = writeln!(
            s,
            "sqlitefs_fsync_duration_microseconds_total {}",
            self.fsync_duration_us_total
        );

        let _ = writeln!(
            s,
            "# HELP sqlitefs_dirty_bytes Current dirty write-back bytes buffered in RAM."
        );
        let _ = writeln!(s, "# TYPE sqlitefs_dirty_bytes gauge");
        let _ = writeln!(s, "sqlitefs_dirty_bytes {}", self.dirty_bytes);

        let _ = writeln!(
            s,
            "# HELP sqlitefs_read_cache_bytes Current chunk RAM cache occupancy in bytes."
        );
        let _ = writeln!(s, "# TYPE sqlitefs_read_cache_bytes gauge");
        let _ = writeln!(s, "sqlitefs_read_cache_bytes {}", self.read_cache_bytes);

        let _ = writeln!(s, "# HELP sqlitefs_open_handles Currently open file and dir handles.");
        let _ = writeln!(s, "# TYPE sqlitefs_open_handles gauge");
        let _ = writeln!(s, "sqlitefs_open_handles {}", self.open_handles);

        s
    }
}
