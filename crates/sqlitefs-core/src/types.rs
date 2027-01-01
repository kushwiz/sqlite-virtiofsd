/// Root inode number in both SQLite and FUSE.
pub const ROOT_INO: u64 = 1;

/// Maximum single path component length (POSIX NAME_MAX).
pub const MAX_NAME_LEN: usize = 255;

/// Linux file type bits (`st_mode & S_IFMT`).
pub const S_IFMT: u32 = 0o170000;
pub const S_IFREG: u32 = 0o100000;
pub const S_IFDIR: u32 = 0o040000;
pub const S_IFLNK: u32 = 0o120000;

/// Linux special permission bits cleared on write/truncate/chown (`FUSE_HANDLE_KILLPRIV`).
pub const S_ISUID: u32 = 0o4000;
pub const S_ISGID: u32 = 0o2000;
pub const S_IXGRP: u32 = 0o0010;

/// Clear setuid unconditionally and clear setgid if group-execute is set (Linux `killpriv` rule).
pub fn clear_suid_sgid(mode: u32) -> u32 {
    let mut m = mode & !S_ISUID;
    if (m & S_IXGRP) != 0 {
        m &= !S_ISGID;
    }
    m
}

/// Linux dirent type constants (`d_type`).
pub const DT_DIR: u32 = 4;
pub const DT_REG: u32 = 8;
pub const DT_LNK: u32 = 10;

/// Linux `renameat2` flags.
pub const RENAME_NOREPLACE: u32 = 1;
pub const RENAME_EXCHANGE: u32 = 2;

/// Linux `setxattr` flags.
pub const XATTR_CREATE: u32 = 1;
pub const XATTR_REPLACE: u32 = 2;

/// Linux `open` flags (generic/x86_64/arm64 standard values).
pub const O_ACCMODE: u32 = 0o3;
pub const O_RDONLY: u32 = 0o0;
pub const O_WRONLY: u32 = 0o1;
pub const O_RDWR: u32 = 0o2;
pub const O_CREAT: u32 = 0o100;
pub const O_EXCL: u32 = 0o200;
pub const O_TRUNC: u32 = 0o1000;
pub const O_APPEND: u32 = 0o2000;

/// Linux `fallocate` mode flags.
pub const FALLOC_FL_KEEP_SIZE: u32 = 0x01;
pub const FALLOC_FL_PUNCH_HOLE: u32 = 0x02;

/// Linux `lseek` whence constants.
pub const SEEK_DATA: u32 = 3;
pub const SEEK_HOLE: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum InodeKind {
    File = 1,
    Dir = 2,
    Symlink = 3,
}

impl InodeKind {
    pub fn from_db(v: i64) -> Option<Self> {
        match v {
            1 => Some(InodeKind::File),
            2 => Some(InodeKind::Dir),
            3 => Some(InodeKind::Symlink),
            _ => None,
        }
    }

    pub fn from_mode(mode: u32) -> Option<Self> {
        match mode & S_IFMT {
            S_IFREG | 0 => Some(InodeKind::File),
            S_IFDIR => Some(InodeKind::Dir),
            S_IFLNK => Some(InodeKind::Symlink),
            _ => None,
        }
    }

    pub fn s_ifmt(self) -> u32 {
        match self {
            InodeKind::File => S_IFREG,
            InodeKind::Dir => S_IFDIR,
            InodeKind::Symlink => S_IFLNK,
        }
    }

    pub fn d_type(self) -> u32 {
        match self {
            InodeKind::File => DT_REG,
            InodeKind::Dir => DT_DIR,
            InodeKind::Symlink => DT_LNK,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InodeAttr {
    pub ino: u64,
    pub kind: InodeKind,
    /// Full POSIX mode including `S_IFMT` bits.
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub nlink: u32,
    pub atime_sec: u64,
    pub atime_nsec: u32,
    pub mtime_sec: u64,
    pub mtime_nsec: u32,
    pub ctime_sec: u64,
    pub ctime_nsec: u32,
}

impl InodeAttr {
    pub fn blocks(&self) -> u64 {
        self.size.div_ceil(512)
    }

    pub fn blksize(&self) -> u32 {
        4096
    }
}

#[derive(Debug, Clone, Default)]
pub struct SetAttr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<(u64, u32)>,
    pub atime_now: bool,
    pub mtime: Option<(u64, u32)>,
    pub mtime_now: bool,
    pub ctime: Option<(u64, u32)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub ino: u64,
    /// 1-based directory offset cursor for the next entry.
    pub offset: u64,
    pub kind: InodeKind,
    pub name: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatFs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotInfo {
    pub name: String,
    pub created_at_sec: u64,
    pub note: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageStats {
    pub chunk_size: u64,
    pub inode_count: u64,
    pub file_count: u64,
    pub dir_count: u64,
    pub symlink_count: u64,
    pub logical_bytes: u64,
    pub referenced_chunk_bytes: u64,
    pub unique_chunks: u64,
    pub physical_chunk_bytes: u64,
    pub snapshot_count: u64,
    pub db_file_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncMode {
    #[default]
    Normal,
    Full,
}

impl SyncMode {
    pub fn as_pragma_value(self) -> &'static str {
        match self {
            SyncMode::Normal => "NORMAL",
            SyncMode::Full => "FULL",
        }
    }
}

#[derive(Debug, Clone)]
pub struct FsConfig {
    /// Content-addressed chunk size in bytes (used only when initializing a new DB).
    pub chunk_size: u32,
    /// SQLite `PRAGMA synchronous` mode.
    pub sync_mode: SyncMode,
    /// SQLite writer page cache size in KiB.
    pub cache_size_kb: u32,
    /// SQLite mmap size in bytes.
    pub mmap_size: u64,
    /// Maximum dirty write-back chunk bytes buffered in RAM before flushing (`0` = sync write-through).
    pub writeback_max_bytes: usize,
    /// Background group-commit flush interval in milliseconds (`0` = flush only on barrier/full).
    pub flush_interval_ms: u64,
    /// Bounded LRU read-chunk cache size in bytes (`0` = disable chunk RAM cache).
    pub read_cache_bytes: usize,
    /// Number of concurrent read-only SQLite WAL reader connections (file-backed DBs).
    pub reader_pool_size: usize,
    /// Interval in ms between automatic `PRAGMA data_version` external-change checks (`0` = every op).
    pub external_check_interval_ms: u64,
}

impl Default for FsConfig {
    fn default() -> Self {
        Self {
            chunk_size: 64 * 1024,
            sync_mode: SyncMode::Normal,
            cache_size_kb: 64 * 1024,
            mmap_size: 256 * 1024 * 1024,
            writeback_max_bytes: 32 * 1024 * 1024,
            flush_interval_ms: 15,
            read_cache_bytes: 64 * 1024 * 1024,
            reader_pool_size: 4,
            external_check_interval_ms: 50,
        }
    }
}
