use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::Arc;

use crate::types::InodeAttr;

const MAX_DENTRY_CACHE: usize = 65_536;
const MAX_ATTR_CACHE: usize = 65_536;
const MAX_EXTENT_CACHE: usize = 131_072;

/// Bounded byte-weighted LRU cache storing immutable `Arc<Vec<u8>>` chunks.
/// Keyed by SHA-256 content hash so identical files and snapshots share RAM.
pub struct LruBytesCache<K: Eq + Hash + Copy> {
    entries: HashMap<K, (u64, Arc<Vec<u8>>)>,
    order: VecDeque<(K, u64)>,
    cur_bytes: usize,
    max_bytes: usize,
    next_gen: u64,
}

impl<K: Eq + Hash + Copy> LruBytesCache<K> {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            cur_bytes: 0,
            max_bytes,
            next_gen: 1,
        }
    }

    pub fn get(&mut self, key: &K) -> Option<Arc<Vec<u8>>> {
        if self.max_bytes == 0 {
            return None;
        }
        let gen = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1);
        let entry = self.entries.get_mut(key)?;
        entry.0 = gen;
        let data = entry.1.clone();
        self.order.push_back((*key, gen));
        self.compact_order_if_bloated();
        Some(data)
    }

    pub fn insert(&mut self, key: K, val: Arc<Vec<u8>>) {
        if self.max_bytes == 0 || val.len() > self.max_bytes {
            return;
        }
        let gen = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1);
        let new_len = val.len();

        if let Some((_, old)) = self.entries.insert(key, (gen, val)) {
            self.cur_bytes = self.cur_bytes.saturating_sub(old.len());
        }
        self.cur_bytes += new_len;
        self.order.push_back((key, gen));

        while self.cur_bytes > self.max_bytes {
            let Some((old_key, old_gen)) = self.order.pop_front() else {
                break;
            };
            let should_remove = self
                .entries
                .get(&old_key)
                .map(|(g, _)| *g == old_gen)
                .unwrap_or(false);
            if should_remove {
                if let Some((_, evicted)) = self.entries.remove(&old_key) {
                    self.cur_bytes = self.cur_bytes.saturating_sub(evicted.len());
                }
            }
        }
        self.compact_order_if_bloated();
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.cur_bytes = 0;
    }

    pub fn cur_bytes(&self) -> usize {
        self.cur_bytes
    }

    fn compact_order_if_bloated(&mut self) {
        if self.order.len() > self.entries.len().saturating_mul(4).max(1024) {
            let entries = &self.entries;
            self.order
                .retain(|(k, g)| entries.get(k).map(|(eg, _)| *eg == *g).unwrap_or(false));
        }
    }
}

/// Bounded metadata cache holding positive/negative dentries, inode attributes,
/// and `(ino, chunk_idx) -> Option<[u8; 32]>` extent hashes.
///
/// Tracks a monotonically increasing `epoch` bumped on every mutation or invalidation
/// so concurrent readers cannot re-insert stale SQLite reads over newer mutations.
pub struct MetadataCache {
    /// `Some(ino)` for positive hits, `None` for cached `ENOENT` negative hits.
    dentries: HashMap<(u64, Vec<u8>), Option<u64>>,
    attrs: HashMap<u64, InodeAttr>,
    /// `Some(hash)` for allocated chunks, `None` for sparse holes.
    extents: HashMap<(u64, u64), Option<[u8; 32]>>,
    epoch: u64,
}

impl Default for MetadataCache {
    fn default() -> Self {
        Self {
            dentries: HashMap::new(),
            attrs: HashMap::new(),
            extents: HashMap::new(),
            epoch: 1,
        }
    }
}

impl MetadataCache {
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    fn bump(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub fn clear(&mut self) {
        self.dentries.clear();
        self.attrs.clear();
        self.extents.clear();
        self.bump();
    }

    pub fn get_dentry(&self, parent: u64, name: &[u8]) -> Option<Option<u64>> {
        self.dentries.get(&(parent, name.to_vec())).copied()
    }

    pub fn insert_dentry(&mut self, parent: u64, name: &[u8], child: Option<u64>) {
        if self.dentries.len() >= MAX_DENTRY_CACHE {
            self.dentries.clear();
        }
        self.dentries.insert((parent, name.to_vec()), child);
        self.bump();
    }

    pub fn insert_dentry_if_epoch(
        &mut self,
        expected_epoch: u64,
        parent: u64,
        name: &[u8],
        child: Option<u64>,
    ) -> bool {
        if self.epoch != expected_epoch {
            return false;
        }
        if self.dentries.len() >= MAX_DENTRY_CACHE {
            self.dentries.clear();
        }
        self.dentries.insert((parent, name.to_vec()), child);
        true
    }

    pub fn invalidate_dentry(&mut self, parent: u64, name: &[u8]) {
        self.dentries.remove(&(parent, name.to_vec()));
        self.bump();
    }

    pub fn get_attr(&self, ino: u64) -> Option<InodeAttr> {
        self.attrs.get(&ino).copied()
    }

    pub fn insert_attr(&mut self, attr: InodeAttr) {
        if self.attrs.len() >= MAX_ATTR_CACHE {
            self.attrs.clear();
        }
        self.attrs.insert(attr.ino, attr);
        self.bump();
    }

    pub fn insert_attr_if_epoch(&mut self, expected_epoch: u64, attr: InodeAttr) -> bool {
        if self.epoch != expected_epoch {
            return false;
        }
        if self.attrs.len() >= MAX_ATTR_CACHE {
            self.attrs.clear();
        }
        self.attrs.insert(attr.ino, attr);
        true
    }

    pub fn invalidate_ino(&mut self, ino: u64) {
        self.attrs.remove(&ino);
        self.bump();
    }

    pub fn get_extent(&self, ino: u64, chunk_idx: u64) -> Option<Option<[u8; 32]>> {
        self.extents.get(&(ino, chunk_idx)).copied()
    }

    pub fn insert_extent(&mut self, ino: u64, chunk_idx: u64, hash: Option<[u8; 32]>) {
        if self.extents.len() >= MAX_EXTENT_CACHE {
            self.extents.clear();
        }
        self.extents.insert((ino, chunk_idx), hash);
        self.bump();
    }

    pub fn insert_extent_if_epoch(
        &mut self,
        expected_epoch: u64,
        ino: u64,
        chunk_idx: u64,
        hash: Option<[u8; 32]>,
    ) -> bool {
        if self.epoch != expected_epoch {
            return false;
        }
        if self.extents.len() >= MAX_EXTENT_CACHE {
            self.extents.clear();
        }
        self.extents.insert((ino, chunk_idx), hash);
        true
    }

    pub fn invalidate_extents_for_ino(&mut self, ino: u64) {
        self.extents.retain(|&(i, _), _| i != ino);
        self.bump();
    }

    pub fn invalidate_extents_from(&mut self, ino: u64, min_chunk_idx: u64) {
        self.extents
            .retain(|&(i, idx), _| i != ino || idx < min_chunk_idx);
        self.bump();
    }
}
