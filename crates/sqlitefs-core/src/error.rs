use thiserror::Error;

/// Canonical Linux generic errno constants (never use host libc errno values,
/// so the daemon and protocol layer behave identically on macOS and Linux).
pub mod linux_errno {
    pub const EPERM: i32 = 1;
    pub const ENOENT: i32 = 2;
    pub const EIO: i32 = 5;
    pub const ENXIO: i32 = 6;
    pub const EBADF: i32 = 9;
    pub const EACCES: i32 = 13;
    pub const EEXIST: i32 = 17;
    pub const EXDEV: i32 = 18;
    pub const ENOTDIR: i32 = 20;
    pub const EISDIR: i32 = 21;
    pub const EINVAL: i32 = 22;
    pub const ENOSPC: i32 = 28;
    pub const ERANGE: i32 = 34;
    pub const ENAMETOOLONG: i32 = 36;
    pub const ENOSYS: i32 = 38;
    pub const ENOTEMPTY: i32 = 39;
    pub const ELOOP: i32 = 40;
    pub const ENODATA: i32 = 61;
    pub const EOPNOTSUPP: i32 = 95;
}

pub type Result<T> = std::result::Result<T, FsError>;

#[derive(Debug, Error)]
pub enum FsError {
    #[error("permission denied")]
    PermissionDenied,
    #[error("no such file or directory")]
    NotFound,
    #[error("i/o error: {0}")]
    Io(String),
    #[error("no such device or address")]
    Nxio,
    #[error("bad file descriptor")]
    BadFd,
    #[error("file already exists")]
    AlreadyExists,
    #[error("not a directory")]
    NotDir,
    #[error("is a directory")]
    IsDir,
    #[error("invalid argument: {0}")]
    InvalidArg(String),
    #[error("buffer too small")]
    Range,
    #[error("file name too long")]
    NameTooLong,
    #[error("function not implemented")]
    NotImplemented,
    #[error("directory not empty")]
    NotEmpty,
    #[error("too many levels of symbolic links")]
    Loop,
    #[error("no data available")]
    NoData,
    #[error("operation not supported")]
    NotSupported,
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("poisoned mutex")]
    Poisoned,
}

impl FsError {
    /// Convert to a positive Linux errno code.
    pub fn to_linux_errno(&self) -> i32 {
        match self {
            FsError::PermissionDenied => linux_errno::EACCES,
            FsError::NotFound => linux_errno::ENOENT,
            FsError::Io(_) => linux_errno::EIO,
            FsError::Nxio => linux_errno::ENXIO,
            FsError::BadFd => linux_errno::EBADF,
            FsError::AlreadyExists => linux_errno::EEXIST,
            FsError::NotDir => linux_errno::ENOTDIR,
            FsError::IsDir => linux_errno::EISDIR,
            FsError::InvalidArg(_) => linux_errno::EINVAL,
            FsError::Range => linux_errno::ERANGE,
            FsError::NameTooLong => linux_errno::ENAMETOOLONG,
            FsError::NotImplemented => linux_errno::ENOSYS,
            FsError::NotEmpty => linux_errno::ENOTEMPTY,
            FsError::Loop => linux_errno::ELOOP,
            FsError::NoData => linux_errno::ENODATA,
            FsError::NotSupported => linux_errno::EOPNOTSUPP,
            FsError::Sqlite(_) => linux_errno::EIO,
            FsError::Poisoned => linux_errno::EIO,
        }
    }
}
