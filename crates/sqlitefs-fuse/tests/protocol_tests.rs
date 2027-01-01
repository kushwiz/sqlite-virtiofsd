use std::io::Cursor;
use std::sync::Arc;

use sqlitefs_core::{linux_errno, FsConfig, SqliteFs, RENAME_NOREPLACE};
use sqlitefs_fuse::abi::*;
use sqlitefs_fuse::{CachePolicy, FuseServer};

fn build_req(opcode: u32, unique: u64, nodeid: u64, body: &[u8]) -> Vec<u8> {
    let hdr = FuseInHeader {
        len: (std::mem::size_of::<FuseInHeader>() + body.len()) as u32,
        opcode,
        unique,
        nodeid,
        uid: 0,
        gid: 0,
        pid: 1,
        padding: 0,
    };
    let mut buf = Vec::with_capacity(hdr.len as usize);
    buf.extend_from_slice(as_bytes(&hdr));
    buf.extend_from_slice(body);
    buf
}

fn call(server: &FuseServer, opcode: u32, unique: u64, nodeid: u64, body: &[u8]) -> (FuseOutHeader, Vec<u8>) {
    let req = build_req(opcode, unique, nodeid, body);
    let mut reader = Cursor::new(req);
    let mut out = Vec::new();
    let n = server.handle_message(&mut reader, &mut out).unwrap();
    assert_eq!(n, out.len());
    let hdr: FuseOutHeader = read_pod(&out).unwrap();
    assert_eq!(hdr.unique, unique);
    assert_eq!(hdr.len as usize, out.len());
    (hdr, out[std::mem::size_of::<FuseOutHeader>()..].to_vec())
}

#[test]
fn fuse_wire_protocol_end_to_end() {
    let fs = Arc::new(SqliteFs::open_in_memory(FsConfig::default()).unwrap());
    let server = FuseServer::new(fs.clone(), CachePolicy::Always);

    // 1. FUSE_INIT negotiates WRITEBACK_CACHE under CachePolicy::Always.
    let init_in = FuseInitIn {
        major: 7,
        minor: 36,
        max_readahead: 131072,
        flags: FUSE_ASYNC_READ | FUSE_DO_READDIRPLUS | FUSE_WRITEBACK_CACHE | FUSE_MAX_PAGES,
    };
    let (hdr, body) = call(&server, FUSE_INIT, 1, 0, as_bytes(&init_in));
    assert_eq!(hdr.error, 0);
    let init_out: FuseInitOut = read_pod(&body).unwrap();
    assert_eq!(init_out.major, 7);
    assert_eq!(init_out.minor, 31);
    assert_ne!(init_out.flags & FUSE_WRITEBACK_CACHE, 0);
    assert_ne!(init_out.flags & FUSE_DO_READDIRPLUS, 0);

    // 2. FUSE_MKDIR /work.
    let mut mk_body = as_bytes(&FuseMkdirIn { mode: 0o755, umask: 0 }).to_vec();
    mk_body.extend_from_slice(b"work\0");
    let (hdr, body) = call(&server, FUSE_MKDIR, 2, FUSE_ROOT_ID, &mk_body);
    assert_eq!(hdr.error, 0);
    let dir_entry: FuseEntryOut = read_pod(&body).unwrap();
    assert_eq!(dir_entry.entry_valid, 3600);

    // 3. FUSE_CREATE /work/hello.txt.
    let mut cr_body = as_bytes(&FuseCreateIn {
        flags: 2, // O_RDWR
        mode: 0o644,
        umask: 0,
        open_flags: 0,
    })
    .to_vec();
    cr_body.extend_from_slice(b"hello.txt\0");
    let (hdr, body) = call(&server, FUSE_CREATE, 3, dir_entry.nodeid, &cr_body);
    assert_eq!(hdr.error, 0);
    let file_entry: FuseEntryOut = read_pod(&body).unwrap();
    let open_out: FuseOpenOut = read_pod(&body[std::mem::size_of::<FuseEntryOut>()..]).unwrap();
    assert_ne!(open_out.open_flags & FOPEN_KEEP_CACHE, 0);

    // 4. FUSE_WRITE.
    let payload = b"hello cloud hypervisor!";
    let mut wr_body = as_bytes(&FuseWriteIn {
        fh: open_out.fh,
        offset: 0,
        size: payload.len() as u32,
        ..Default::default()
    })
    .to_vec();
    wr_body.extend_from_slice(payload);
    let (hdr, body) = call(&server, FUSE_WRITE, 4, file_entry.nodeid, &wr_body);
    assert_eq!(hdr.error, 0);
    let wr_out: FuseWriteOut = read_pod(&body).unwrap();
    assert_eq!(wr_out.size as usize, payload.len());

    // 5. FUSE_READ.
    let rd_in = FuseReadIn {
        fh: open_out.fh,
        offset: 0,
        size: 1024,
        ..Default::default()
    };
    let (hdr, body) = call(&server, FUSE_READ, 5, file_entry.nodeid, as_bytes(&rd_in));
    assert_eq!(hdr.error, 0);
    assert_eq!(&body, payload);

    // 6. FUSE_GETATTR.
    let (hdr, body) = call(&server, FUSE_GETATTR, 6, file_entry.nodeid, &[]);
    assert_eq!(hdr.error, 0);
    let attr_out: FuseAttrOut = read_pod(&body).unwrap();
    assert_eq!(attr_out.attr.size as usize, payload.len());

    // 7. FUSE_SETATTR truncate.
    let set_in = FuseSetattrIn {
        valid: FATTR_SIZE,
        size: 5,
        ..Default::default()
    };
    let (hdr, body) = call(&server, FUSE_SETATTR, 7, file_entry.nodeid, as_bytes(&set_in));
    assert_eq!(hdr.error, 0);
    let attr_out: FuseAttrOut = read_pod(&body).unwrap();
    assert_eq!(attr_out.attr.size, 5);

    // 8. FUSE_READDIRPLUS.
    let rd_dir = FuseReadIn {
        fh: 0,
        offset: 0,
        size: 4096,
        ..Default::default()
    };
    let (hdr, body) = call(&server, FUSE_READDIRPLUS, 8, dir_entry.nodeid, as_bytes(&rd_dir));
    assert_eq!(hdr.error, 0);
    assert!(body.len() >= 3 * std::mem::size_of::<FuseDirentPlus>());

    // 9. FUSE_SETXATTR / FUSE_GETXATTR (size=0 probe + real read) / FUSE_LISTXATTR.
    let mut sx = as_bytes(&FuseSetxattrIn { size: 3, flags: 0 }).to_vec();
    sx.extend_from_slice(b"user.k\0val");
    let (hdr, _) = call(&server, FUSE_SETXATTR, 9, file_entry.nodeid, &sx);
    assert_eq!(hdr.error, 0);

    let mut gx0 = as_bytes(&FuseGetxattrIn { size: 0, padding: 0 }).to_vec();
    gx0.extend_from_slice(b"user.k\0");
    let (hdr, body) = call(&server, FUSE_GETXATTR, 10, file_entry.nodeid, &gx0);
    assert_eq!(hdr.error, 0);
    let gx_out: FuseGetxattrOut = read_pod(&body).unwrap();
    assert_eq!(gx_out.size, 3);

    let mut gx_small = as_bytes(&FuseGetxattrIn { size: 2, padding: 0 }).to_vec();
    gx_small.extend_from_slice(b"user.k\0");
    let (hdr, _) = call(&server, FUSE_GETXATTR, 11, file_entry.nodeid, &gx_small);
    assert_eq!(hdr.error, -linux_errno::ERANGE);

    let mut gx = as_bytes(&FuseGetxattrIn { size: 16, padding: 0 }).to_vec();
    gx.extend_from_slice(b"user.k\0");
    let (hdr, body) = call(&server, FUSE_GETXATTR, 12, file_entry.nodeid, &gx);
    assert_eq!(hdr.error, 0);
    assert_eq!(&body, b"val");

    // 10. FUSE_RENAME2.
    let mut rn = as_bytes(&FuseRename2In {
        newdir: dir_entry.nodeid,
        flags: RENAME_NOREPLACE,
        padding: 0,
    })
    .to_vec();
    rn.extend_from_slice(b"hello.txt\0renamed.txt\0");
    let (hdr, _) = call(&server, FUSE_RENAME2, 13, dir_entry.nodeid, &rn);
    assert_eq!(hdr.error, 0);

    // 11. FUSE_UNLINK & FUSE_RELEASE.
    let (hdr, _) = call(&server, FUSE_UNLINK, 14, dir_entry.nodeid, b"renamed.txt\0");
    assert_eq!(hdr.error, 0);
    let rel = FuseReleaseIn {
        fh: open_out.fh,
        ..Default::default()
    };
    let (hdr, _) = call(&server, FUSE_RELEASE, 15, file_entry.nodeid, as_bytes(&rel));
    assert_eq!(hdr.error, 0);

    // 12. FUSE_FORGET must emit ZERO bytes.
    let forget_req = build_req(
        FUSE_FORGET,
        16,
        file_entry.nodeid,
        as_bytes(&FuseForgetIn { nlookup: 2 }),
    );
    let mut out = Vec::new();
    let n = server
        .handle_message(&mut Cursor::new(forget_req), &mut out)
        .unwrap();
    assert_eq!(n, 0);
    assert!(out.is_empty());

    // 13. FUSE_STATFS & FUSE_DESTROY.
    let (hdr, body) = call(&server, FUSE_STATFS, 17, FUSE_ROOT_ID, &[]);
    assert_eq!(hdr.error, 0);
    let st: FuseKstatfs = read_pod(&body).unwrap();
    assert_eq!(st.bsize, 4096);
    let (hdr, _) = call(&server, FUSE_DESTROY, 18, 0, &[]);
    assert_eq!(hdr.error, 0);
}

#[test]
fn cache_policy_never_disables_writeback_and_sets_direct_io() {
    let fs = Arc::new(SqliteFs::open_in_memory(FsConfig::default()).unwrap());
    let server = FuseServer::new(fs, CachePolicy::Never);

    let init_in = FuseInitIn {
        major: 7,
        minor: 31,
        max_readahead: 131072,
        flags: FUSE_ASYNC_READ | FUSE_WRITEBACK_CACHE,
    };
    let (hdr, body) = call(&server, FUSE_INIT, 1, 0, as_bytes(&init_in));
    assert_eq!(hdr.error, 0);
    let init_out: FuseInitOut = read_pod(&body).unwrap();
    assert_eq!(init_out.flags & FUSE_WRITEBACK_CACHE, 0);

    let mut cr = as_bytes(&FuseCreateIn {
        flags: 2,
        mode: 0o644,
        umask: 0,
        open_flags: 0,
    })
    .to_vec();
    cr.extend_from_slice(b"f\0");
    let (hdr, body) = call(&server, FUSE_CREATE, 2, FUSE_ROOT_ID, &cr);
    assert_eq!(hdr.error, 0);
    let entry: FuseEntryOut = read_pod(&body).unwrap();
    let open_out: FuseOpenOut = read_pod(&body[std::mem::size_of::<FuseEntryOut>()..]).unwrap();
    assert_eq!(entry.entry_valid, 0);
    assert_ne!(open_out.open_flags & FOPEN_DIRECT_IO, 0);
}

#[test]
fn rejects_oversized_fuse_request_and_batch_forget_count() {
    let fs = Arc::new(SqliteFs::open_in_memory(FsConfig::default()).unwrap());
    let server = FuseServer::new(fs, CachePolicy::Auto);

    // 1. Forged in_hdr.len = u32::MAX must return -EINVAL without OOM allocating.
    let bad_hdr = FuseInHeader {
        len: u32::MAX,
        opcode: FUSE_WRITE,
        unique: 100,
        nodeid: FUSE_ROOT_ID,
        uid: 0,
        gid: 0,
        pid: 1,
        padding: 0,
    };
    let mut out = Vec::new();
    server
        .handle_message(&mut Cursor::new(as_bytes(&bad_hdr).to_vec()), &mut out)
        .unwrap();
    let reply: FuseOutHeader = read_pod(&out).unwrap();
    assert_eq!(reply.unique, 100);
    assert_eq!(reply.error, -linux_errno::EINVAL);

    // 2. Forged FUSE_BATCH_FORGET with count = u32::MAX must cap allocation and emit 0 bytes.
    let bf = FuseBatchForgetIn {
        count: u32::MAX,
        dummy: 0,
    };
    let req = build_req(FUSE_BATCH_FORGET, 101, 0, as_bytes(&bf));
    let mut out = Vec::new();
    let n = server.handle_message(&mut Cursor::new(req), &mut out).unwrap();
    assert_eq!(n, 0);
    assert!(out.is_empty());

    // 3. Forged FUSE_READ with size = u32::MAX clamps cleanly instead of OOM allocating.
    let mut cr = as_bytes(&FuseCreateIn {
        flags: 2,
        mode: 0o644,
        umask: 0,
        open_flags: 0,
    })
    .to_vec();
    cr.extend_from_slice(b"tiny.txt\0");
    let (hdr, body) = call(&server, FUSE_CREATE, 102, FUSE_ROOT_ID, &cr);
    assert_eq!(hdr.error, 0);
    let entry: FuseEntryOut = read_pod(&body).unwrap();
    let open_out: FuseOpenOut = read_pod(&body[std::mem::size_of::<FuseEntryOut>()..]).unwrap();

    let rd_huge = FuseReadIn {
        fh: open_out.fh,
        offset: 0,
        size: u32::MAX,
        ..Default::default()
    };
    let (hdr, body) = call(&server, FUSE_READ, 103, entry.nodeid, as_bytes(&rd_huge));
    assert_eq!(hdr.error, 0);
    assert!(body.is_empty());
}

#[test]
fn fuse_syncfs_succeeds() {
    let fs = Arc::new(SqliteFs::open_in_memory(FsConfig::default()).unwrap());
    let server = FuseServer::new(fs, CachePolicy::Auto);

    let (hdr, body) = call(
        &server,
        FUSE_SYNCFS,
        200,
        FUSE_ROOT_ID,
        as_bytes(&FuseSyncfsIn { padding: 0 }),
    );
    assert_eq!(hdr.error, 0);
    assert!(body.is_empty());
}

#[test]
fn fuse_copy_file_range_cow_and_metrics() {
    let cfg = FsConfig {
        chunk_size: 4096,
        ..Default::default()
    };
    let fs = Arc::new(SqliteFs::open_in_memory(cfg).unwrap());
    let server = FuseServer::new(fs.clone(), CachePolicy::Auto);

    // Create source and destination files.
    let mut cr_src = as_bytes(&FuseCreateIn {
        flags: 2,
        mode: 0o644,
        umask: 0,
        open_flags: 0,
    })
    .to_vec();
    cr_src.extend_from_slice(b"src.bin\0");
    let (hdr, body) = call(&server, FUSE_CREATE, 1, FUSE_ROOT_ID, &cr_src);
    assert_eq!(hdr.error, 0);
    let src_entry: FuseEntryOut = read_pod(&body).unwrap();
    let src_open: FuseOpenOut = read_pod(&body[std::mem::size_of::<FuseEntryOut>()..]).unwrap();

    let mut cr_dst = as_bytes(&FuseCreateIn {
        flags: 2,
        mode: 0o644,
        umask: 0,
        open_flags: 0,
    })
    .to_vec();
    cr_dst.extend_from_slice(b"dst.bin\0");
    let (hdr, body) = call(&server, FUSE_CREATE, 2, FUSE_ROOT_ID, &cr_dst);
    assert_eq!(hdr.error, 0);
    let dst_entry: FuseEntryOut = read_pod(&body).unwrap();
    let dst_open: FuseOpenOut = read_pod(&body[std::mem::size_of::<FuseEntryOut>()..]).unwrap();

    // Write 16 KiB (4 unique chunks) to src.bin.
    let payload: Vec<u8> = (0..(16 * 1024))
        .map(|i| ((i * 13 + (i / 4096) * 41) & 0xff) as u8)
        .collect();
    let mut wr = as_bytes(&FuseWriteIn {
        fh: src_open.fh,
        offset: 0,
        size: payload.len() as u32,
        ..Default::default()
    })
    .to_vec();
    wr.extend_from_slice(&payload);
    let (hdr, _) = call(&server, FUSE_WRITE, 3, src_entry.nodeid, &wr);
    assert_eq!(hdr.error, 0);

    // Clone via FUSE_COPY_FILE_RANGE.
    let cfr = FuseCopyFileRangeIn {
        fh_in: src_open.fh,
        off_in: 0,
        nodeid_out: dst_entry.nodeid,
        fh_out: dst_open.fh,
        off_out: 0,
        len: payload.len() as u64,
        flags: 0,
    };
    let (hdr, body) = call(
        &server,
        FUSE_COPY_FILE_RANGE,
        4,
        src_entry.nodeid,
        as_bytes(&cfr),
    );
    assert_eq!(hdr.error, 0);
    let wr_out: FuseWriteOut = read_pod(&body).unwrap();
    assert_eq!(wr_out.size as usize, payload.len());

    // Zero extra physical chunks stored (CoW refcount bump).
    let stats = fs.storage_stats().unwrap();
    assert_eq!(stats.unique_chunks, 4);
    assert_eq!(stats.referenced_chunk_bytes, 32 * 1024);

    // Verify copied bytes match.
    let rd = FuseReadIn {
        fh: dst_open.fh,
        offset: 0,
        size: payload.len() as u32,
        ..Default::default()
    };
    let (hdr, body) = call(&server, FUSE_READ, 5, dst_entry.nodeid, as_bytes(&rd));
    assert_eq!(hdr.error, 0);
    assert_eq!(body, payload);

    // Verify Prometheus output includes core + FUSE metrics.
    let prom = server.render_prometheus_metrics();
    assert!(prom.contains("sqlitefs_ops_copy_file_range_total 1"));
    assert!(prom.contains("sqlitefs_bytes_cow_copied_total 16384"));
    assert!(prom.contains("sqlitefs_fuse_requests_total 5"));
    assert!(prom.contains("sqlitefs_fuse_errors_total 0"));
}
