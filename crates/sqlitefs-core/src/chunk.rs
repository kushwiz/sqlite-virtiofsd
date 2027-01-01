use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};

use crate::error::Result;

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// Insert a content-addressed chunk or increment its refcount if it already exists.
pub fn put_chunk(tx: &Transaction<'_>, data: &[u8]) -> Result<[u8; 32]> {
    let hash = sha256(data);
    tx.execute(
        "INSERT INTO chunks (hash, data, refcount) VALUES (?1, ?2, 1)
         ON CONFLICT(hash) DO UPDATE SET refcount = refcount + 1",
        params![&hash[..], data],
    )?;
    Ok(hash)
}

/// Decrement a chunk's refcount and delete it once no extent or snapshot references it.
pub fn dec_chunk_ref(tx: &Transaction<'_>, hash: &[u8]) -> Result<()> {
    tx.execute(
        "UPDATE chunks SET refcount = refcount - 1 WHERE hash = ?1",
        params![hash],
    )?;
    tx.execute(
        "DELETE FROM chunks WHERE hash = ?1 AND refcount <= 0",
        params![hash],
    )?;
    Ok(())
}

/// Delete all extents belonging to `ino`, releasing their chunk references.
pub fn delete_all_extents(tx: &Transaction<'_>, ino: u64) -> Result<()> {
    let hashes: Vec<Vec<u8>> = {
        let mut stmt = tx.prepare("SELECT chunk_hash FROM file_extents WHERE ino = ?1")?;
        let rows = stmt.query_map(params![ino as i64], |r| r.get(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };

    tx.execute(
        "DELETE FROM file_extents WHERE ino = ?1",
        params![ino as i64],
    )?;

    for h in hashes {
        dec_chunk_ref(tx, &h)?;
    }
    Ok(())
}

/// Read `[offset, offset + len)` from `ino`, clamped to `file_size`.
/// Missing extents (sparse holes) are returned as zero bytes.
pub fn read_range(
    conn: &Connection,
    ino: u64,
    file_size: u64,
    chunk_size: u32,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>> {
    if offset >= file_size || len == 0 {
        return Ok(Vec::new());
    }
    let cs = chunk_size as u64;
    let to_read = (file_size - offset).min(len as u64) as usize;
    let mut out = vec![0u8; to_read];

    let start_idx = offset / cs;
    let end_idx = (offset + to_read as u64 - 1) / cs;

    let mut stmt = conn.prepare_cached(
        "SELECT e.chunk_idx, c.data
         FROM file_extents e
         JOIN chunks c ON c.hash = e.chunk_hash
         WHERE e.ino = ?1 AND e.chunk_idx BETWEEN ?2 AND ?3
         ORDER BY e.chunk_idx",
    )?;

    let mut rows = stmt.query(params![ino as i64, start_idx as i64, end_idx as i64])?;
    while let Some(row) = rows.next()? {
        let idx: u64 = row.get::<_, i64>(0)? as u64;
        let data: Vec<u8> = row.get(1)?;

        let chunk_start = idx * cs;
        let chunk_end = chunk_start + data.len() as u64;
        let req_start = offset;
        let req_end = offset + to_read as u64;

        let copy_start = req_start.max(chunk_start);
        let copy_end = req_end.min(chunk_end);
        if copy_start < copy_end {
            let dst_off = (copy_start - req_start) as usize;
            let src_off = (copy_start - chunk_start) as usize;
            let n = (copy_end - copy_start) as usize;
            out[dst_off..dst_off + n].copy_from_slice(&data[src_off..src_off + n]);
        }
    }

    Ok(out)
}

/// Write `data` at `offset` into `ino` using copy-on-write content-addressed chunks.
/// Handles partial head/tail chunks, full middle chunks, and sparse writes past EOF.
/// Returns the new logical file size.
pub fn write_range(
    tx: &Transaction<'_>,
    ino: u64,
    current_size: u64,
    chunk_size: u32,
    offset: u64,
    data: &[u8],
) -> Result<u64> {
    if data.is_empty() {
        return Ok(current_size);
    }
    let cs = chunk_size as u64;
    let mut pos = 0usize;

    while pos < data.len() {
        let abs_off = offset + pos as u64;
        let chunk_idx = abs_off / cs;
        let in_chunk = (abs_off % cs) as usize;
        let avail = (cs as usize) - in_chunk;
        let take = (data.len() - pos).min(avail);
        let slice = &data[pos..pos + take];

        let old_extent: Option<(Vec<u8>, Vec<u8>)> = tx
            .query_row(
                "SELECT e.chunk_hash, c.data
                 FROM file_extents e
                 JOIN chunks c ON c.hash = e.chunk_hash
                 WHERE e.ino = ?1 AND e.chunk_idx = ?2",
                params![ino as i64, chunk_idx as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        let new_bytes: Vec<u8> = if in_chunk == 0 && take == cs as usize {
            slice.to_vec()
        } else if let Some((_, mut existing)) = old_extent.clone() {
            let target_len = (in_chunk + take).max(existing.len());
            if existing.len() < target_len {
                existing.resize(target_len, 0);
            }
            existing[in_chunk..in_chunk + take].copy_from_slice(slice);
            existing
        } else {
            let mut buf = vec![0u8; in_chunk + take];
            buf[in_chunk..in_chunk + take].copy_from_slice(slice);
            buf
        };

        let new_hash = sha256(&new_bytes);
        if let Some((ref old_hash, _)) = old_extent {
            if old_hash.as_slice() == new_hash.as_slice() {
                pos += take;
                continue;
            }
        }

        tx.execute(
            "INSERT INTO chunks (hash, data, refcount) VALUES (?1, ?2, 1)
             ON CONFLICT(hash) DO UPDATE SET refcount = refcount + 1",
            params![&new_hash[..], new_bytes],
        )?;

        tx.execute(
            "INSERT INTO file_extents (ino, chunk_idx, chunk_hash) VALUES (?1, ?2, ?3)
             ON CONFLICT(ino, chunk_idx) DO UPDATE SET chunk_hash = excluded.chunk_hash",
            params![ino as i64, chunk_idx as i64, &new_hash[..]],
        )?;

        if let Some((old_hash, _)) = old_extent {
            dec_chunk_ref(tx, &old_hash)?;
        }

        pos += take;
    }

    Ok(current_size.max(offset + data.len() as u64))
}

/// Shrink file extents when truncating down from `old_size` to `new_size`.
/// Growing creates an implicit sparse hole (no chunks allocated).
pub fn truncate_extents(
    tx: &Transaction<'_>,
    ino: u64,
    old_size: u64,
    new_size: u64,
    chunk_size: u32,
) -> Result<()> {
    if new_size >= old_size {
        return Ok(());
    }
    if new_size == 0 {
        return delete_all_extents(tx, ino);
    }

    let cs = chunk_size as u64;
    let first_drop_idx = new_size.div_ceil(cs);

    let drop_hashes: Vec<Vec<u8>> = {
        let mut stmt = tx.prepare(
            "SELECT chunk_hash FROM file_extents WHERE ino = ?1 AND chunk_idx >= ?2",
        )?;
        let rows = stmt.query_map(params![ino as i64, first_drop_idx as i64], |r| r.get(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };

    tx.execute(
        "DELETE FROM file_extents WHERE ino = ?1 AND chunk_idx >= ?2",
        params![ino as i64, first_drop_idx as i64],
    )?;

    for h in drop_hashes {
        dec_chunk_ref(tx, &h)?;
    }

    // Trim partial trailing chunk if `new_size` falls inside a chunk.
    let tail_len = (new_size % cs) as usize;
    if tail_len != 0 {
        let tail_idx = new_size / cs;
        let tail: Option<(Vec<u8>, Vec<u8>)> = tx
            .query_row(
                "SELECT e.chunk_hash, c.data
                 FROM file_extents e
                 JOIN chunks c ON c.hash = e.chunk_hash
                 WHERE e.ino = ?1 AND e.chunk_idx = ?2",
                params![ino as i64, tail_idx as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        if let Some((old_hash, mut data)) = tail {
            if data.len() > tail_len {
                data.truncate(tail_len);
                let new_hash = put_chunk(tx, &data)?;
                tx.execute(
                    "UPDATE file_extents SET chunk_hash = ?1 WHERE ino = ?2 AND chunk_idx = ?3",
                    params![&new_hash[..], ino as i64, tail_idx as i64],
                )?;
                dec_chunk_ref(tx, &old_hash)?;
            }
        }
    }

    Ok(())
}
