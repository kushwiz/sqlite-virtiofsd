use std::collections::{HashMap, HashSet, VecDeque};

use rusqlite::Connection;

use crate::chunk::sha256;
use crate::error::Result;
use crate::types::{InodeKind, MAX_NAME_LEN, ROOT_INO};

/// Result of running an exhaustive consistency check against a SQLite workspace DB.
#[derive(Debug, Clone, Default)]
pub struct FsckReport {
    pub ok: bool,
    pub sqlite_integrity_ok: bool,
    pub foreign_keys_ok: bool,
    pub inodes_checked: u64,
    pub dentries_checked: u64,
    pub chunks_checked: u64,
    pub snapshots_checked: u64,
    pub errors: Vec<String>,
}

struct InodeInfo {
    kind: Option<InodeKind>,
    size: u64,
    nlink: i64,
    has_symlink_target: bool,
}

pub(crate) fn run_fsck(
    conn: &Connection,
    chunk_size: u32,
    active_orphans: &HashSet<u64>,
) -> Result<FsckReport> {
    let mut report = FsckReport::default();

    // 1. SQLite B-tree / page integrity check.
    let integrity_rows: Vec<String> = {
        let mut stmt = conn.prepare("PRAGMA integrity_check")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };
    if integrity_rows.len() == 1 && integrity_rows[0].eq_ignore_ascii_case("ok") {
        report.sqlite_integrity_ok = true;
    } else {
        for msg in integrity_rows {
            report.errors.push(format!("sqlite integrity_check: {msg}"));
        }
    }

    // 2. SQLite foreign key check.
    let fk_rows: Vec<String> = {
        let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
        let rows = stmt.query_map([], |r| {
            let table: String = r.get(0)?;
            let rowid: i64 = r.get(1)?;
            let parent: String = r.get(2)?;
            Ok(format!("table={table} rowid={rowid} parent={parent}"))
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };
    if fk_rows.is_empty() {
        report.foreign_keys_ok = true;
    } else {
        for msg in fk_rows {
            report.errors.push(format!("sqlite foreign_key_check: {msg}"));
        }
    }

    // 3. Load all inodes and verify kind, symlink target, orphan status, root, and next_ino.
    let mut inodes: HashMap<u64, InodeInfo> = HashMap::new();
    let mut max_ino: u64 = 0;
    {
        let mut stmt =
            conn.prepare("SELECT ino, kind, size, nlink, symlink_target IS NOT NULL FROM inodes")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let ino_i64: i64 = row.get(0)?;
            let kind_i64: i64 = row.get(1)?;
            let size_i64: i64 = row.get(2)?;
            let nlink: i64 = row.get(3)?;
            let has_target: bool = row.get(4)?;
            report.inodes_checked += 1;

            if ino_i64 <= 0 {
                report.errors.push(format!("inode has non-positive ino: {ino_i64}"));
                continue;
            }
            let ino = ino_i64 as u64;
            if ino > max_ino {
                max_ino = ino;
            }
            let kind = InodeKind::from_db(kind_i64);
            if kind.is_none() {
                report
                    .errors
                    .push(format!("inode {ino} has invalid kind {kind_i64}"));
            }
            if size_i64 < 0 {
                report
                    .errors
                    .push(format!("inode {ino} has negative size {size_i64}"));
            }
            if nlink < 0 {
                report
                    .errors
                    .push(format!("inode {ino} has negative nlink {nlink}"));
            }
            if kind == Some(InodeKind::Symlink) && !has_target {
                report
                    .errors
                    .push(format!("symlink inode {ino} missing symlink_target"));
            }
            if nlink == 0 && !active_orphans.contains(&ino) {
                report.errors.push(format!(
                    "unreferenced orphan inode {ino} with nlink=0"
                ));
            }
            inodes.insert(
                ino,
                InodeInfo {
                    kind,
                    size: size_i64.max(0) as u64,
                    nlink,
                    has_symlink_target: has_target,
                },
            );
        }
    }

    match inodes.get(&ROOT_INO) {
        None => report.errors.push("root inode (ino=1) missing".to_string()),
        Some(root) => {
            if root.kind != Some(InodeKind::Dir) {
                report
                    .errors
                    .push("root inode (ino=1) is not a directory".to_string());
            }
            if root.nlink < 2 {
                report
                    .errors
                    .push(format!("root inode (ino=1) has nlink={} < 2", root.nlink));
            }
        }
    }

    let next_ino_val: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'next_ino'",
            [],
            |r| r.get(0),
        )
        .ok();
    match next_ino_val.and_then(|v| v.parse::<u64>().ok()) {
        None => report
            .errors
            .push("meta.next_ino missing or unparseable".to_string()),
        Some(next_ino) if next_ino <= max_ino => report.errors.push(format!(
            "meta.next_ino ({next_ino}) must be > max inode ({max_ino})"
        )),
        Some(_) => {}
    }

    // 4. Verify all dentries, name constraints, single-parent rule for dirs, nlink counts, and reachability.
    let mut inbound_dentries: HashMap<u64, i64> = HashMap::new();
    let mut child_subdirs: HashMap<u64, i64> = HashMap::new();
    let mut dir_parents: HashMap<u64, u64> = HashMap::new();
    let mut adj_dirs: HashMap<u64, Vec<u64>> = HashMap::new();

    {
        let mut stmt = conn.prepare("SELECT parent_ino, name, child_ino FROM dentries")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let p_i64: i64 = row.get(0)?;
            let name: Vec<u8> = row.get(1)?;
            let c_i64: i64 = row.get(2)?;
            report.dentries_checked += 1;

            if name.is_empty()
                || name.len() > MAX_NAME_LEN
                || name.contains(&b'/')
                || name.contains(&0)
                || name == b"."
                || name == b".."
            {
                report.errors.push(format!(
                    "invalid dentry name (parent={p_i64}, len={}, name={:?})",
                    name.len(),
                    String::from_utf8_lossy(&name)
                ));
            }

            let parent = p_i64 as u64;
            let child = c_i64 as u64;
            match inodes.get(&parent) {
                None => report.errors.push(format!(
                    "dentry parent {parent} missing for name {:?}",
                    String::from_utf8_lossy(&name)
                )),
                Some(pi) if pi.kind != Some(InodeKind::Dir) => report.errors.push(format!(
                    "dentry parent {parent} is not a directory"
                )),
                Some(_) => {}
            }

            let Some(ci) = inodes.get(&child) else {
                report.errors.push(format!(
                    "dentry child {child} missing (parent={parent}, name={:?})",
                    String::from_utf8_lossy(&name)
                ));
                continue;
            };

            *inbound_dentries.entry(child).or_insert(0) += 1;
            if ci.kind == Some(InodeKind::Dir) {
                if child == ROOT_INO {
                    report
                        .errors
                        .push("root inode (ino=1) must not have a parent dentry".to_string());
                }
                let prev = dir_parents.insert(child, parent);
                if let Some(other_parent) = prev {
                    report.errors.push(format!(
                        "directory inode {child} has multiple parents ({other_parent} and {parent})"
                    ));
                }
                *child_subdirs.entry(parent).or_insert(0) += 1;
                adj_dirs.entry(parent).or_default().push(child);
            }
        }
    }

    // Check reachability from ROOT_INO to detect disconnected directory cycles.
    let mut reachable_dirs: HashSet<u64> = HashSet::new();
    if inodes
        .get(&ROOT_INO)
        .map(|i| i.kind == Some(InodeKind::Dir))
        .unwrap_or(false)
    {
        let mut q = VecDeque::new();
        reachable_dirs.insert(ROOT_INO);
        q.push_back(ROOT_INO);
        while let Some(d) = q.pop_front() {
            if let Some(kids) = adj_dirs.get(&d) {
                for &k in kids {
                    if reachable_dirs.insert(k) {
                        q.push_back(k);
                    }
                }
            }
        }
    }

    // Check exact nlink counts and reachability for every inode.
    for (&ino, info) in &inodes {
        let _ = info.has_symlink_target;
        match info.kind {
            Some(InodeKind::Dir) => {
                if info.nlink > 0 {
                    let expected = 2 + child_subdirs.get(&ino).copied().unwrap_or(0);
                    if info.nlink != expected {
                        report.errors.push(format!(
                            "dir inode {ino} nlink mismatch: stored={} expected={expected}",
                            info.nlink
                        ));
                    }
                    if !reachable_dirs.contains(&ino) {
                        report.errors.push(format!(
                            "dir inode {ino} is unreachable from root (possible cycle or orphan dir)"
                        ));
                    }
                }
            }
            Some(InodeKind::File) | Some(InodeKind::Symlink) => {
                let expected = inbound_dentries.get(&ino).copied().unwrap_or(0);
                if info.nlink != expected {
                    report.errors.push(format!(
                        "inode {ino} nlink mismatch: stored={} expected={expected}",
                        info.nlink
                    ));
                }
            }
            None => {}
        }
    }

    // 5. Verify file_extents bounds and tally expected chunk refcounts across live + snapshots.
    let cs = chunk_size as u64;
    let mut expected_refs: HashMap<Vec<u8>, i64> = HashMap::new();
    {
        let mut stmt = conn.prepare("SELECT ino, chunk_idx, chunk_hash FROM file_extents")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let ino_i64: i64 = row.get(0)?;
            let idx_i64: i64 = row.get(1)?;
            let hash: Vec<u8> = row.get(2)?;
            if ino_i64 <= 0 || idx_i64 < 0 {
                report.errors.push(format!(
                    "invalid file_extent (ino={ino_i64}, chunk_idx={idx_i64})"
                ));
                continue;
            }
            let ino = ino_i64 as u64;
            let idx = idx_i64 as u64;
            match inodes.get(&ino) {
                None => report
                    .errors
                    .push(format!("file_extent references missing inode {ino}")),
                Some(info) => {
                    if info.kind != Some(InodeKind::File) {
                        report
                            .errors
                            .push(format!("file_extent attached to non-file inode {ino}"));
                    }
                    let start = idx.saturating_mul(cs);
                    if start >= info.size {
                        report.errors.push(format!(
                            "file_extent beyond EOF: ino={ino} chunk_idx={idx} start={start} size={}",
                            info.size
                        ));
                    }
                }
            }
            *expected_refs.entry(hash).or_insert(0) += 1;
        }
    }

    {
        let mut stmt = conn.prepare("SELECT chunk_hash FROM snapshot_extents")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let hash: Vec<u8> = row.get(0)?;
            *expected_refs.entry(hash).or_insert(0) += 1;
        }
    }

    // 6. Verify every chunk's SHA-256 hash, positive refcount, and exact refcount equality.
    let mut seen_chunks: HashSet<Vec<u8>> = HashSet::new();
    {
        let mut stmt = conn.prepare("SELECT hash, data, refcount FROM chunks")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let hash: Vec<u8> = row.get(0)?;
            let data: Vec<u8> = row.get(1)?;
            let refcount: i64 = row.get(2)?;
            report.chunks_checked += 1;

            let hex = hex_encode(&hash);
            if hash.len() != 32 {
                report
                    .errors
                    .push(format!("chunk has invalid hash length {}: {hex}", hash.len()));
            } else {
                let actual = sha256(&data);
                if actual.as_slice() != hash.as_slice() {
                    report.errors.push(format!(
                        "chunk SHA-256 mismatch (bitrot): stored={hex} actual={}",
                        hex_encode(&actual)
                    ));
                }
            }

            if refcount <= 0 {
                report
                    .errors
                    .push(format!("chunk {hex} has non-positive refcount {refcount}"));
            }
            let expected = expected_refs.get(&hash).copied().unwrap_or(0);
            if refcount != expected {
                report.errors.push(format!(
                    "chunk {hex} refcount mismatch: stored={refcount} expected={expected}"
                ));
            }
            seen_chunks.insert(hash);
        }
    }

    for (hash, cnt) in &expected_refs {
        if !seen_chunks.contains(hash) {
            report.errors.push(format!(
                "missing chunk referenced {cnt} time(s): {}",
                hex_encode(hash)
            ));
        }
    }

    // 7. Count snapshots.
    let snap_count: i64 =
        conn.query_row("SELECT COUNT(*) FROM snapshots", [], |r| r.get(0))?;
    report.snapshots_checked = snap_count.max(0) as u64;

    report.ok = report.errors.is_empty();
    Ok(report)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}
