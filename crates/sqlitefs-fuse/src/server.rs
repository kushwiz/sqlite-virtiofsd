use std::cell::RefCell;
use std::io::{self, Read, Write};
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sqlitefs_core::{linux_errno, FsError, InodeAttr, SetAttr, SqliteFs};

use crate::abi::*;

const DEFAULT_MAX_WRITE: u32 = 1024 * 1024;
const DEFAULT_MAX_PAGES: u16 = 256;
const REQ_BUF_INIT_CAP: usize = 64 * 1024;
const REQ_BUF_SHRINK_THRESHOLD: usize = 2 * 1024 * 1024;

thread_local! {
    static REQ_BUF: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(REQ_BUF_INIT_CAP));
}

/// Guest kernel caching policy (mirrors `virtiofsd --cache`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CachePolicy {
    /// No guest page/metadata caching (`FOPEN_DIRECT_IO`, timeout=0). Safest when
    /// the host edits SQLite concurrently while the microVM is running.
    Never,
    /// Moderate metadata caching (1s timeout) with page cache coherence.
    #[default]
    Auto,
    /// Aggressive guest caching (3600s timeout, `FUSE_WRITEBACK_CACHE`, `FOPEN_KEEP_CACHE`).
    /// Fastest for single-VM exclusive workspaces.
    Always,
}

impl CachePolicy {
    pub fn timeout(self) -> Duration {
        match self {
            CachePolicy::Never => Duration::from_secs(0),
            CachePolicy::Auto => Duration::from_secs(1),
            CachePolicy::Always => Duration::from_secs(3600),
        }
    }

    pub fn open_flags(self) -> u32 {
        match self {
            CachePolicy::Never => FOPEN_DIRECT_IO,
            CachePolicy::Auto => 0,
            CachePolicy::Always => FOPEN_KEEP_CACHE,
        }
    }
}

/// Transport-agnostic FUSE 7.31 protocol dispatcher backed by [`SqliteFs`].
/// Reads one FUSE request from `R`, executes it against SQLite, and writes
/// the FUSE reply to `W` (returning 0 bytes written for `FORGET` / `BATCH_FORGET`).
pub struct FuseServer {
    fs: Arc<SqliteFs>,
    cache_policy: CachePolicy,
    max_write: u32,
    requests_total: AtomicU64,
    errors_total: AtomicU64,
}

impl FuseServer {
    pub fn new(fs: Arc<SqliteFs>, cache_policy: CachePolicy) -> Self {
        Self {
            fs,
            cache_policy,
            max_write: DEFAULT_MAX_WRITE,
            requests_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
        }
    }

    /// Render combined core filesystem and FUSE protocol Prometheus metrics.
    pub fn render_prometheus_metrics(&self) -> String {
        use std::fmt::Write as _;
        let mut s = self.fs.metrics().render_prometheus();
        let reqs = self.requests_total.load(Ordering::Relaxed);
        let errs = self.errors_total.load(Ordering::Relaxed);
        let _ = writeln!(s, "# HELP sqlitefs_fuse_requests_total Total FUSE requests handled.");
        let _ = writeln!(s, "# TYPE sqlitefs_fuse_requests_total counter");
        let _ = writeln!(s, "sqlitefs_fuse_requests_total {reqs}");
        let _ = writeln!(
            s,
            "# HELP sqlitefs_fuse_errors_total Total FUSE requests returning an errno."
        );
        let _ = writeln!(s, "# TYPE sqlitefs_fuse_errors_total counter");
        let _ = writeln!(s, "sqlitefs_fuse_errors_total {errs}");
        s
    }

    pub fn fs(&self) -> &Arc<SqliteFs> {
        &self.fs
    }

    pub fn cache_policy(&self) -> CachePolicy {
        self.cache_policy
    }

    /// Process a single FUSE message from `reader` and write the reply to `writer`.
    /// Returns the total number of bytes written to `writer`.
    pub fn handle_message<R: Read, W: Write>(
        &self,
        reader: &mut R,
        writer: &mut W,
    ) -> io::Result<usize> {
        let mut hdr_buf = [0u8; size_of::<FuseInHeader>()];
        reader.read_exact(&mut hdr_buf)?;
        let in_hdr: FuseInHeader = read_pod(&hdr_buf)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short fuse header"))?;

        let hdr_len = size_of::<FuseInHeader>() as u32;
        let max_req_len = self.max_write.saturating_add(4096);
        if in_hdr.len < hdr_len || in_hdr.len > max_req_len {
            self.requests_total.fetch_add(1, Ordering::Relaxed);
            self.errors_total.fetch_add(1, Ordering::Relaxed);
            return write_err(writer, in_hdr.unique, linux_errno::EINVAL);
        }

        self.requests_total.fetch_add(1, Ordering::Relaxed);
        let body_len = (in_hdr.len - hdr_len) as usize;
        REQ_BUF.with(|cell| {
            let mut body = cell.borrow_mut();
            body.resize(body_len, 0);
            if body_len > 0 {
                reader.read_exact(&mut body)?;
            }

            let out = match in_hdr.opcode {
                // Fire-and-forget messages must NOT emit a reply.
                FUSE_FORGET => {
                    if let Some(f) = read_pod::<FuseForgetIn>(&body) {
                        self.fs.forget(in_hdr.nodeid, f.nlookup);
                    }
                    Ok(0)
                }
                FUSE_BATCH_FORGET => {
                    if let Some(bf) = read_pod::<FuseBatchForgetIn>(&body) {
                        let mut off = size_of::<FuseBatchForgetIn>();
                        let item_size = size_of::<FuseForgetOne>();
                        let max_items = body.len().saturating_sub(off) / item_size;
                        let count = (bf.count as usize).min(max_items);
                        let mut items = Vec::with_capacity(count);
                        for _ in 0..count {
                            if let Some(one) = read_pod::<FuseForgetOne>(&body[off..]) {
                                items.push((one.nodeid, one.nlookup));
                            }
                            off += item_size;
                        }
                        self.fs.batch_forget(&items);
                    }
                    Ok(0)
                }
                _ => match self.dispatch(&in_hdr, &body) {
                    Ok(payload) => {
                        tracing::trace!(
                            unique = in_hdr.unique,
                            opcode = in_hdr.opcode,
                            payload_len = payload.len(),
                            "fuse reply ok"
                        );
                        write_ok(writer, in_hdr.unique, &payload)
                    }
                    Err(errno) => {
                        self.errors_total.fetch_add(1, Ordering::Relaxed);
                        tracing::trace!(
                            unique = in_hdr.unique,
                            opcode = in_hdr.opcode,
                            errno,
                            "fuse reply err"
                        );
                        write_err(writer, in_hdr.unique, errno)
                    }
                },
            };

            if body.capacity() > REQ_BUF_SHRINK_THRESHOLD {
                body.clear();
                body.shrink_to(REQ_BUF_INIT_CAP);
            }
            out
        })
    }

    fn dispatch(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        tracing::trace!(
            opcode = hdr.opcode,
            unique = hdr.unique,
            nodeid = hdr.nodeid,
            body_len = body.len(),
            "fuse request"
        );

        match hdr.opcode {
            FUSE_INIT => self.handle_init(body),
            FUSE_DESTROY => Ok(Vec::new()),
            FUSE_LOOKUP => self.handle_lookup(hdr, body),
            FUSE_GETATTR => self.handle_getattr(hdr),
            FUSE_SETATTR => self.handle_setattr(hdr, body),
            FUSE_READLINK => self.handle_readlink(hdr),
            FUSE_SYMLINK => self.handle_symlink(hdr, body),
            FUSE_MKNOD => self.handle_mknod(hdr, body),
            FUSE_MKDIR => self.handle_mkdir(hdr, body),
            FUSE_UNLINK => self.handle_unlink(hdr, body),
            FUSE_RMDIR => self.handle_rmdir(hdr, body),
            FUSE_RENAME => self.handle_rename(hdr, body),
            FUSE_RENAME2 => self.handle_rename2(hdr, body),
            FUSE_LINK => self.handle_link(hdr, body),
            FUSE_OPEN => self.handle_open(hdr, body),
            FUSE_CREATE => self.handle_create(hdr, body),
            FUSE_READ => self.handle_read(hdr, body),
            FUSE_WRITE => self.handle_write(hdr, body),
            FUSE_FLUSH => self.handle_flush(hdr, body),
            FUSE_FSYNC | FUSE_FSYNCDIR => self.handle_fsync(hdr, body),
            FUSE_RELEASE => self.handle_release(hdr, body),
            FUSE_OPENDIR => self.handle_opendir(hdr, body),
            FUSE_READDIR => self.handle_readdir(hdr, body, false),
            FUSE_READDIRPLUS => self.handle_readdir(hdr, body, true),
            FUSE_RELEASEDIR => self.handle_releasedir(hdr, body),
            FUSE_STATFS => self.handle_statfs(),
            FUSE_GETXATTR => self.handle_getxattr(hdr, body),
            FUSE_SETXATTR => self.handle_setxattr(hdr, body),
            FUSE_LISTXATTR => self.handle_listxattr(hdr, body),
            FUSE_REMOVEXATTR => self.handle_removexattr(hdr, body),
            FUSE_ACCESS => self.handle_access(hdr),
            FUSE_FALLOCATE => self.handle_fallocate(hdr, body),
            FUSE_LSEEK => self.handle_lseek(hdr, body),
            FUSE_COPY_FILE_RANGE => self.handle_copy_file_range(hdr, body),
            FUSE_SYNCFS => self.handle_syncfs(),
            _ => Err(linux_errno::ENOSYS),
        }
    }

    fn make_entry_out(&self, attr: &InodeAttr) -> FuseEntryOut {
        let t = self.cache_policy.timeout();
        FuseEntryOut {
            nodeid: attr.ino,
            generation: 0,
            entry_valid: t.as_secs(),
            attr_valid: t.as_secs(),
            entry_valid_nsec: t.subsec_nanos(),
            attr_valid_nsec: t.subsec_nanos(),
            attr: FuseAttr::from_inode(attr),
        }
    }

    fn make_attr_out(&self, attr: &InodeAttr) -> FuseAttrOut {
        let t = self.cache_policy.timeout();
        FuseAttrOut {
            attr_valid: t.as_secs(),
            attr_valid_nsec: t.subsec_nanos(),
            dummy: 0,
            attr: FuseAttr::from_inode(attr),
        }
    }

    fn handle_init(&self, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseInitIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        if req.major < FUSE_KERNEL_VERSION {
            return Err(linux_errno::EIO);
        }

        let mut capable = FUSE_ASYNC_READ
            | FUSE_BIG_WRITES
            | FUSE_DONT_MASK
            | FUSE_ATOMIC_O_TRUNC
            | FUSE_DO_READDIRPLUS
            | FUSE_READDIRPLUS_AUTO
            | FUSE_HANDLE_KILLPRIV
            | FUSE_MAX_PAGES
            | FUSE_EXPLICIT_INVAL_DATA;

        if self.cache_policy == CachePolicy::Always {
            capable |= FUSE_WRITEBACK_CACHE;
        }

        let out = FuseInitOut {
            major: FUSE_KERNEL_VERSION,
            minor: req.minor.min(FUSE_KERNEL_MINOR_VERSION),
            max_readahead: req.max_readahead,
            flags: req.flags & capable,
            max_background: 64,
            congestion_threshold: 48,
            max_write: self.max_write,
            time_gran: 1,
            max_pages: DEFAULT_MAX_PAGES,
            map_alignment: 0,
            unused: [0; 8],
        };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_lookup(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let name = cstr(body)?;
        let attr = self.fs.lookup(hdr.nodeid, name).map_err(err)?;
        Ok(as_bytes(&self.make_entry_out(&attr)).to_vec())
    }

    fn handle_getattr(&self, hdr: &FuseInHeader) -> Result<Vec<u8>, i32> {
        let attr = self.fs.getattr(hdr.nodeid).map_err(err)?;
        Ok(as_bytes(&self.make_attr_out(&attr)).to_vec())
    }

    fn handle_setattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseSetattrIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let set = SetAttr {
            mode: if req.valid & FATTR_MODE != 0 {
                Some(req.mode)
            } else {
                None
            },
            uid: if req.valid & FATTR_UID != 0 {
                Some(req.uid)
            } else {
                None
            },
            gid: if req.valid & FATTR_GID != 0 {
                Some(req.gid)
            } else {
                None
            },
            size: if req.valid & FATTR_SIZE != 0 {
                Some(req.size)
            } else {
                None
            },
            atime: if req.valid & FATTR_ATIME != 0 {
                Some((req.atime, req.atimensec))
            } else {
                None
            },
            atime_now: req.valid & FATTR_ATIME_NOW != 0,
            mtime: if req.valid & FATTR_MTIME != 0 {
                Some((req.mtime, req.mtimensec))
            } else {
                None
            },
            mtime_now: req.valid & FATTR_MTIME_NOW != 0,
            ctime: if req.valid & FATTR_CTIME != 0 {
                Some((req.ctime, 0))
            } else {
                None
            },
        };
        let attr = self.fs.setattr(hdr.nodeid, set).map_err(err)?;
        Ok(as_bytes(&self.make_attr_out(&attr)).to_vec())
    }

    fn handle_readlink(&self, hdr: &FuseInHeader) -> Result<Vec<u8>, i32> {
        self.fs.readlink(hdr.nodeid).map_err(err)
    }

    fn handle_symlink(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let (name, rest) = split_cstr(body)?;
        let target = cstr(rest)?;
        let attr = self
            .fs
            .symlink(hdr.nodeid, name, target, hdr.uid, hdr.gid)
            .map_err(err)?;
        Ok(as_bytes(&self.make_entry_out(&attr)).to_vec())
    }

    fn handle_mknod(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseMknodIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let name = cstr(&body[size_of::<FuseMknodIn>()..])?;
        let attr = self
            .fs
            .mknod(hdr.nodeid, name, req.mode, req.umask, hdr.uid, hdr.gid)
            .map_err(err)?;
        Ok(as_bytes(&self.make_entry_out(&attr)).to_vec())
    }

    fn handle_mkdir(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseMkdirIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let name = cstr(&body[size_of::<FuseMkdirIn>()..])?;
        let attr = self
            .fs
            .mkdir(hdr.nodeid, name, req.mode, req.umask, hdr.uid, hdr.gid)
            .map_err(err)?;
        Ok(as_bytes(&self.make_entry_out(&attr)).to_vec())
    }

    fn handle_unlink(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let name = cstr(body)?;
        self.fs.unlink(hdr.nodeid, name).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_rmdir(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let name = cstr(body)?;
        self.fs.rmdir(hdr.nodeid, name).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_rename(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseRenameIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let (oldname, rest) = split_cstr(&body[size_of::<FuseRenameIn>()..])?;
        let newname = cstr(rest)?;
        self.fs
            .rename(hdr.nodeid, oldname, req.newdir, newname, 0)
            .map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_rename2(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseRename2In = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let (oldname, rest) = split_cstr(&body[size_of::<FuseRename2In>()..])?;
        let newname = cstr(rest)?;
        self.fs
            .rename(hdr.nodeid, oldname, req.newdir, newname, req.flags)
            .map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_link(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseLinkIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let newname = cstr(&body[size_of::<FuseLinkIn>()..])?;
        let attr = self
            .fs
            .link(req.oldnodeid, hdr.nodeid, newname)
            .map_err(err)?;
        Ok(as_bytes(&self.make_entry_out(&attr)).to_vec())
    }

    fn handle_open(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseOpenIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let fh = self.fs.open_inode(hdr.nodeid, req.flags).map_err(err)?;
        let out = FuseOpenOut {
            fh,
            open_flags: self.cache_policy.open_flags(),
            padding: 0,
        };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_create(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseCreateIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let name = cstr(&body[size_of::<FuseCreateIn>()..])?;
        let (attr, fh) = self
            .fs
            .create(
                hdr.nodeid,
                name,
                req.mode,
                req.flags,
                req.umask,
                hdr.uid,
                hdr.gid,
            )
            .map_err(err)?;
        let entry = self.make_entry_out(&attr);
        let open = FuseOpenOut {
            fh,
            open_flags: self.cache_policy.open_flags(),
            padding: 0,
        };
        let mut out = Vec::with_capacity(size_of::<FuseEntryOut>() + size_of::<FuseOpenOut>());
        out.extend_from_slice(as_bytes(&entry));
        out.extend_from_slice(as_bytes(&open));
        Ok(out)
    }

    fn handle_read(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseReadIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let size = req.size.min(self.max_write);
        self.fs
            .read(hdr.nodeid, req.fh, req.offset, size)
            .map_err(err)
    }

    fn handle_write(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseWriteIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let data_off = size_of::<FuseWriteIn>();
        if data_off + (req.size as usize) > body.len() {
            return Err(linux_errno::EINVAL);
        }
        let data = &body[data_off..data_off + req.size as usize];
        let written = self
            .fs
            .write(hdr.nodeid, req.fh, req.offset, data)
            .map_err(err)?;
        let out = FuseWriteOut {
            size: written as u32,
            padding: 0,
        };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_flush(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseFlushIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        self.fs.flush(hdr.nodeid, req.fh).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_fsync(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseFsyncIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let datasync = (req.fsync_flags & 1) != 0;
        self.fs.fsync(hdr.nodeid, datasync).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_release(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseReleaseIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        self.fs.release(hdr.nodeid, req.fh).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_opendir(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseOpenIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let fh = self.fs.opendir(hdr.nodeid, req.flags).map_err(err)?;
        let out = FuseOpenOut {
            fh,
            open_flags: 0,
            padding: 0,
        };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_readdir(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        plus: bool,
    ) -> Result<Vec<u8>, i32> {
        let req: FuseReadIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let max_bytes = req.size.min(self.max_write) as usize;
        let entries = self.fs.readdir(hdr.nodeid, req.offset).map_err(err)?;
        let mut out = Vec::with_capacity(max_bytes.min(4096));

        for entry in entries {
            let entry_hdr_size = if plus {
                size_of::<FuseDirentPlus>()
            } else {
                size_of::<FuseDirent>()
            };
            let total = align8(entry_hdr_size + entry.name.len());
            if out.len() + total > max_bytes {
                break;
            }

            let dirent = FuseDirent {
                ino: entry.ino,
                off: entry.offset,
                namelen: entry.name.len() as u32,
                typ: entry.kind.d_type(),
            };

            if plus {
                let entry_out = if entry.name == b"." || entry.name == b".." {
                    let attr = self.fs.getattr(entry.ino).map_err(err)?;
                    FuseEntryOut {
                        nodeid: 0,
                        generation: 0,
                        entry_valid: 0,
                        attr_valid: 0,
                        entry_valid_nsec: 0,
                        attr_valid_nsec: 0,
                        attr: FuseAttr::from_inode(&attr),
                    }
                } else {
                    // Increment lookup_count for every non-dot entry emitted in READDIRPLUS
                    // to match Linux kernel virtiofs refcount expectations.
                    let attr = self.fs.lookup(hdr.nodeid, &entry.name).map_err(err)?;
                    self.make_entry_out(&attr)
                };
                let dp = FuseDirentPlus { entry_out, dirent };
                out.extend_from_slice(as_bytes(&dp));
            } else {
                out.extend_from_slice(as_bytes(&dirent));
            }

            out.extend_from_slice(&entry.name);
            let pad = total - (entry_hdr_size + entry.name.len());
            if pad > 0 {
                out.resize(out.len() + pad, 0);
            }
        }

        Ok(out)
    }

    fn handle_releasedir(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseReleaseIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        self.fs.releasedir(hdr.nodeid, req.fh).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_statfs(&self) -> Result<Vec<u8>, i32> {
        let st = self.fs.statfs().map_err(err)?;
        let out = FuseKstatfs {
            blocks: st.blocks,
            bfree: st.bfree,
            bavail: st.bavail,
            files: st.files,
            ffree: st.ffree,
            bsize: st.bsize,
            namelen: st.namelen,
            frsize: st.frsize,
            padding: 0,
            spare: [0; 6],
        };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_getxattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseGetxattrIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let name = cstr(&body[size_of::<FuseGetxattrIn>()..])?;
        let val = self.fs.getxattr(hdr.nodeid, name).map_err(err)?;
        if req.size == 0 {
            let out = FuseGetxattrOut {
                size: val.len() as u32,
                padding: 0,
            };
            return Ok(as_bytes(&out).to_vec());
        }
        if (req.size as usize) < val.len() {
            return Err(linux_errno::ERANGE);
        }
        Ok(val)
    }

    fn handle_setxattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseSetxattrIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let (name, rest) = split_cstr(&body[size_of::<FuseSetxattrIn>()..])?;
        if (req.size as usize) > rest.len() {
            return Err(linux_errno::EINVAL);
        }
        let value = &rest[..req.size as usize];
        self.fs
            .setxattr(hdr.nodeid, name, value, req.flags)
            .map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_listxattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseGetxattrIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let list = self.fs.listxattr(hdr.nodeid).map_err(err)?;
        if req.size == 0 {
            let out = FuseGetxattrOut {
                size: list.len() as u32,
                padding: 0,
            };
            return Ok(as_bytes(&out).to_vec());
        }
        if (req.size as usize) < list.len() {
            return Err(linux_errno::ERANGE);
        }
        Ok(list)
    }

    fn handle_removexattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let name = cstr(body)?;
        self.fs.removexattr(hdr.nodeid, name).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_access(&self, hdr: &FuseInHeader) -> Result<Vec<u8>, i32> {
        let _ = self.fs.getattr(hdr.nodeid).map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_fallocate(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseFallocateIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        self.fs
            .fallocate(hdr.nodeid, req.mode, req.offset, req.length)
            .map_err(err)?;
        Ok(Vec::new())
    }

    fn handle_lseek(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseLseekIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let off = self
            .fs
            .lseek(hdr.nodeid, req.offset, req.whence)
            .map_err(err)?;
        let out = FuseLseekOut { offset: off };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_copy_file_range(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req: FuseCopyFileRangeIn = read_pod(body).ok_or(linux_errno::EINVAL)?;
        let copied = self
            .fs
            .copy_file_range(
                hdr.nodeid,
                req.fh_in,
                req.off_in,
                req.nodeid_out,
                req.fh_out,
                req.off_out,
                req.len,
                req.flags,
            )
            .map_err(err)?;
        let out = FuseWriteOut {
            size: copied as u32,
            padding: 0,
        };
        Ok(as_bytes(&out).to_vec())
    }

    fn handle_syncfs(&self) -> Result<Vec<u8>, i32> {
        self.fs.syncfs().map_err(err)?;
        Ok(Vec::new())
    }
}

fn err(e: FsError) -> i32 {
    e.to_linux_errno()
}

fn split_cstr(bytes: &[u8]) -> Result<(&[u8], &[u8]), i32> {
    let nul = bytes
        .iter()
        .position(|&b| b == 0)
        .ok_or(linux_errno::EINVAL)?;
    Ok((&bytes[..nul], &bytes[nul + 1..]))
}

fn cstr(bytes: &[u8]) -> Result<&[u8], i32> {
    match bytes.iter().position(|&b| b == 0) {
        Some(nul) => Ok(&bytes[..nul]),
        None => Ok(bytes),
    }
}

fn write_ok<W: Write>(writer: &mut W, unique: u64, payload: &[u8]) -> io::Result<usize> {
    let len = (size_of::<FuseOutHeader>() + payload.len()) as u32;
    let out_hdr = FuseOutHeader {
        len,
        error: 0,
        unique,
    };
    writer.write_all(as_bytes(&out_hdr))?;
    if !payload.is_empty() {
        writer.write_all(payload)?;
    }
    Ok(len as usize)
}

fn write_err<W: Write>(writer: &mut W, unique: u64, errno: i32) -> io::Result<usize> {
    let len = size_of::<FuseOutHeader>() as u32;
    let out_hdr = FuseOutHeader {
        len,
        error: -errno.abs(),
        unique,
    };
    writer.write_all(as_bytes(&out_hdr))?;
    Ok(len as usize)
}
