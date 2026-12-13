use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};
use rustmq_common::{Result, RustMqError};
use tracing::warn;

const INDEX_EXT: &str = "idx";
const TAIL_CACHE_MAX_ENTRIES: usize = 16_384;

struct IndexTailCache<const ENTRY_SIZE: usize> {
    base_index: u64,
    entries: VecDeque<[u8; ENTRY_SIZE]>,
}

impl<const ENTRY_SIZE: usize> IndexTailCache<ENTRY_SIZE> {
    fn new(next_index: u64) -> Self {
        Self {
            base_index: next_index,
            entries: VecDeque::with_capacity(256),
        }
    }

    fn push(&mut self, assigned_index: u64, entry: [u8; ENTRY_SIZE]) {
        if self.entries.is_empty() || self.base_index + (self.entries.len() as u64) != assigned_index {
            self.entries.clear();
            self.base_index = assigned_index;
        }
        if self.entries.len() >= TAIL_CACHE_MAX_ENTRIES {
            self.entries.pop_front();
            self.base_index += 1;
        }
        self.entries.push_back(entry);
    }

    fn push_batch(&mut self, first_assigned: u64, entries: &[[u8; ENTRY_SIZE]]) {
        if entries.is_empty() {
            return;
        }
        if entries.len() >= TAIL_CACHE_MAX_ENTRIES {
            let skip = entries.len() - TAIL_CACHE_MAX_ENTRIES;
            self.entries.clear();
            self.base_index = first_assigned + skip as u64;
            self.entries.extend(entries[skip..].iter().copied());
            return;
        }
        if self.entries.is_empty() || self.base_index + (self.entries.len() as u64) != first_assigned {
            self.entries.clear();
            self.base_index = first_assigned;
        }
        let excess = (self.entries.len() + entries.len()).saturating_sub(TAIL_CACHE_MAX_ENTRIES);
        for _ in 0..excess {
            self.entries.pop_front();
            self.base_index += 1;
        }
        self.entries.extend(entries.iter().copied());
    }

    fn get(&self, logical_index: u64) -> Option<[u8; ENTRY_SIZE]> {
        if logical_index < self.base_index {
            return None;
        }
        let rel = (logical_index - self.base_index) as usize;
        self.entries.get(rel).copied()
    }

    fn get_batch(&self, start_index: u64, count: usize) -> Option<Vec<[u8; ENTRY_SIZE]>> {
        if start_index < self.base_index {
            return None;
        }
        let rel = (start_index - self.base_index) as usize;
        if rel.saturating_add(count) > self.entries.len() {
            return None;
        }
        let mut out = Vec::with_capacity(count);
        for i in rel..rel + count {
            out.push(self.entries[i]);
        }
        Some(out)
    }

    fn evict_before(&mut self, min_index: u64) {
        if min_index <= self.base_index {
            return;
        }
        let drop_n = (min_index - self.base_index) as usize;
        if drop_n >= self.entries.len() {
            self.entries.clear();
            self.base_index = min_index;
        } else {
            for _ in 0..drop_n {
                self.entries.pop_front();
            }
            self.base_index = min_index;
        }
    }
}

/// Standard RocketMQ ConsumeQueue entry size: 8B commit_log_offset + 4B size + 8B tags_code.
pub const CONSUME_QUEUE_ENTRY_SIZE: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumeQueueEntry {
    pub commit_log_offset: i64,
    pub size: i32,
    pub tags_code: i64,
}

impl ConsumeQueueEntry {
    pub fn to_bytes(self) -> [u8; CONSUME_QUEUE_ENTRY_SIZE] {
        let mut buf = [0u8; CONSUME_QUEUE_ENTRY_SIZE];
        // RocketMQ stores ConsumeQueue fields in big-endian byte order.
        buf[0..8].copy_from_slice(&self.commit_log_offset.to_be_bytes());
        buf[8..12].copy_from_slice(&self.size.to_be_bytes());
        buf[12..20].copy_from_slice(&self.tags_code.to_be_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8; CONSUME_QUEUE_ENTRY_SIZE]) -> Self {
        Self {
            commit_log_offset: i64::from_be_bytes(buf[0..8].try_into().unwrap()),
            size: i32::from_be_bytes(buf[8..12].try_into().unwrap()),
            tags_code: i64::from_be_bytes(buf[12..20].try_into().unwrap()),
        }
    }
}

struct IndexSegment {
    base_index: u64,
    reader: Arc<File>,
    path: PathBuf,
}

struct IndexCatalog {
    segments: Vec<IndexSegment>,
}

struct WriterState {
    active_file: File,
    active_base_index: u64,
    active_entries: u64,
    write_buf: Vec<u8>,
}

/// Fixed-width segmented offset index providing O(1) lock-free random reads.
///
/// Serves both RocketMQ's 20-byte `ConsumeQueue` and RabbitMQ Stream offset indexing.
pub struct FixedIndexLog<const ENTRY_SIZE: usize> {
    dir: PathBuf,
    entries_per_segment: u64,
    catalog: ArcSwap<IndexCatalog>,
    min_index: AtomicU64,
    next_index: AtomicU64,
    tail_cache: RwLock<IndexTailCache<ENTRY_SIZE>>,
    writer: Mutex<WriterState>,
}

impl<const ENTRY_SIZE: usize> FixedIndexLog<ENTRY_SIZE> {
    pub fn open(dir: impl AsRef<Path>, entries_per_segment: u64) -> Result<Self> {
        if ENTRY_SIZE == 0 || entries_per_segment == 0 {
            return Err(RustMqError::Config(
                "FixedIndexLog entry size and entries_per_segment must be > 0".into(),
            ));
        }

        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let mut discovered = discover_index_segments(&dir)?;
        if discovered.is_empty() {
            let first_path = index_segment_path(&dir, 0);
            let f = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&first_path)?;
            f.sync_all()?;
            sync_dir(&dir)?;
            discovered.push((0, first_path));
        }

        let last_idx = discovered.len() - 1;
        let mut segments = Vec::with_capacity(discovered.len());
        let mut active_file: Option<File> = None;
        let mut active_entries: u64 = 0;

        for (idx, (base_index, path)) in discovered.into_iter().enumerate() {
            if idx < last_idx {
                let reader = Arc::new(File::open(&path)?);
                segments.push(IndexSegment {
                    base_index,
                    reader,
                    path,
                });
            } else {
                let mut f = OpenOptions::new().read(true).write(true).open(&path)?;
                let len = f.metadata()?.len();
                let entry_u64 = ENTRY_SIZE as u64;
                let remainder = len % entry_u64;
                let valid_len = len - remainder;
                if remainder != 0 {
                    warn!(
                        path = %path.display(),
                        truncated_bytes = remainder,
                        "truncating partial fixed-index entry at tail"
                    );
                    f.set_len(valid_len)?;
                    f.sync_all()?;
                }
                f.seek(SeekFrom::Start(valid_len))?;
                active_entries = valid_len / entry_u64;
                let reader = Arc::new(File::open(&path)?);
                segments.push(IndexSegment {
                    base_index,
                    reader,
                    path,
                });
                active_file = Some(f);
            }
        }

        let min_idx = segments[0].base_index;
        let active_base = segments[last_idx].base_index;
        let next_idx = active_base + active_entries;

        Ok(Self {
            dir,
            entries_per_segment,
            catalog: ArcSwap::from_pointee(IndexCatalog { segments }),
            min_index: AtomicU64::new(min_idx),
            next_index: AtomicU64::new(next_idx),
            tail_cache: RwLock::new(IndexTailCache::new(next_idx)),
            writer: Mutex::new(WriterState {
                active_file: active_file.expect("active index file must exist"),
                active_base_index: active_base,
                active_entries,
                write_buf: Vec::with_capacity(4096),
            }),
        })
    }

    pub fn min_index(&self) -> u64 {
        self.min_index.load(Ordering::Acquire)
    }

    pub fn next_index(&self) -> u64 {
        self.next_index.load(Ordering::Acquire)
    }

    /// Appends one fixed-size entry and returns its assigned logical index.
    pub fn append(&self, entry: &[u8; ENTRY_SIZE]) -> Result<u64> {
        let mut w = self.writer.lock();
        if w.active_entries >= self.entries_per_segment {
            self.roll_segment(&mut w)?;
        }
        let assigned = w.active_base_index + w.active_entries;
        if let Err(e) = w.active_file.write_all(entry) {
            let valid_len = w.active_entries * (ENTRY_SIZE as u64);
            let _ = w.active_file.set_len(valid_len);
            let _ = w.active_file.seek(SeekFrom::Start(valid_len));
            return Err(RustMqError::Io(e));
        }
        w.active_entries += 1;
        self.tail_cache.write().push(assigned, *entry);
        self.next_index.store(assigned + 1, Ordering::Release);
        Ok(assigned)
    }

    /// Appends a slice of entries and returns the first assigned logical index.
    pub fn append_batch(&self, entries: &[[u8; ENTRY_SIZE]]) -> Result<u64> {
        if entries.is_empty() {
            return Ok(self.next_index());
        }
        let mut w = self.writer.lock();
        let first_assigned = w.active_base_index + w.active_entries;
        let mut offset = 0usize;

        while offset < entries.len() {
            if w.active_entries >= self.entries_per_segment
                && let Err(e) = self.roll_segment(&mut w)
            {
                self.next_index
                    .store(w.active_base_index + w.active_entries, Ordering::Release);
                return Err(e);
            }
            let space = (self.entries_per_segment - w.active_entries) as usize;
            let chunk_len = space.min(entries.len() - offset);
            let ws = &mut *w;
            ws.write_buf.clear();
            let needed = chunk_len * ENTRY_SIZE;
            if ws.write_buf.capacity() < needed {
                ws.write_buf.reserve(needed);
            }
            for item in &entries[offset..offset + chunk_len] {
                ws.write_buf.extend_from_slice(item);
            }
            let write_res = ws.active_file.write_all(&ws.write_buf);
            if let Err(e) = write_res {
                let valid_len = w.active_entries * (ENTRY_SIZE as u64);
                let _ = w.active_file.set_len(valid_len);
                let _ = w.active_file.seek(SeekFrom::Start(valid_len));
                self.next_index
                    .store(w.active_base_index + w.active_entries, Ordering::Release);
                return Err(RustMqError::Io(e));
            }
            w.active_entries += chunk_len as u64;
            offset += chunk_len;
        }

        self.tail_cache.write().push_batch(first_assigned, entries);
        self.next_index
            .store(w.active_base_index + w.active_entries, Ordering::Release);
        Ok(first_assigned)
    }

    pub fn sync(&self) -> Result<()> {
        let w = self.writer.lock();
        w.active_file.sync_data()?;
        Ok(())
    }

    /// Lock-free O(1) positioned read of the entry at `logical_index`.
    pub fn read(&self, logical_index: u64) -> Result<[u8; ENTRY_SIZE]> {
        let max_idx = self.next_index.load(Ordering::Acquire);
        let min_idx = self.min_index.load(Ordering::Acquire);
        if logical_index < min_idx || logical_index >= max_idx {
            return Err(RustMqError::OffsetOutOfRange {
                requested: logical_index,
                min_offset: min_idx,
                max_offset: max_idx,
            });
        }
        if let Some(hit) = self.tail_cache.read().get(logical_index) {
            return Ok(hit);
        }

        let cat = self.catalog.load();
        let pos = cat
            .segments
            .partition_point(|s| s.base_index <= logical_index);
        if pos == 0 {
            return Err(RustMqError::OffsetOutOfRange {
                requested: logical_index,
                min_offset: min_idx,
                max_offset: max_idx,
            });
        }
        let seg = &cat.segments[pos - 1];
        let local_byte_offset = (logical_index - seg.base_index) * (ENTRY_SIZE as u64);
        let mut buf = [0u8; ENTRY_SIZE];
        read_exact_at(&seg.reader, local_byte_offset, &mut buf)?;
        Ok(buf)
    }

    /// Reads up to `max_count` consecutive entries starting from `start_index` using one pinned
    /// catalog snapshot and one contiguous `pread` per crossed segment.
    pub fn read_batch(&self, start_index: u64, max_count: usize) -> Result<Vec<[u8; ENTRY_SIZE]>> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let max_idx = self.next_index.load(Ordering::Acquire);
        let min_idx = self.min_index.load(Ordering::Acquire);
        if start_index < min_idx || start_index > max_idx {
            return Err(RustMqError::OffsetOutOfRange {
                requested: start_index,
                min_offset: min_idx,
                max_offset: max_idx,
            });
        }
        let available = (max_idx - start_index) as usize;
        let to_read = available.min(max_count);
        if to_read == 0 {
            return Ok(Vec::new());
        }
        if let Some(hit) = self.tail_cache.read().get_batch(start_index, to_read) {
            return Ok(hit);
        }

        let cat = self.catalog.load();
        let pos = cat
            .segments
            .partition_point(|s| s.base_index <= start_index);
        if pos == 0 {
            return Err(RustMqError::OffsetOutOfRange {
                requested: start_index,
                min_offset: min_idx,
                max_offset: max_idx,
            });
        }

        let mut out = Vec::with_capacity(to_read);
        let mut cursor = start_index;
        let mut remaining = to_read;
        let mut seg_idx = pos - 1;
        let mut raw_buf = Vec::new();

        while remaining > 0 && seg_idx < cat.segments.len() {
            let seg = &cat.segments[seg_idx];
            if cursor < seg.base_index {
                return Err(RustMqError::OffsetOutOfRange {
                    requested: cursor,
                    min_offset: min_idx,
                    max_offset: max_idx,
                });
            }
            let seg_end = (seg.base_index + self.entries_per_segment).min(max_idx);
            if cursor >= seg_end {
                seg_idx += 1;
                continue;
            }
            let chunk_entries = ((seg_end - cursor) as usize).min(remaining);
            let local_byte_offset = (cursor - seg.base_index) * (ENTRY_SIZE as u64);
            raw_buf.resize(chunk_entries * ENTRY_SIZE, 0);
            read_exact_at(&seg.reader, local_byte_offset, &mut raw_buf)?;

            for &entry in raw_buf.as_chunks::<ENTRY_SIZE>().0 {
                out.push(entry);
            }
            cursor += chunk_entries as u64;
            remaining -= chunk_entries;
            seg_idx += 1;
        }

        Ok(out)
    }

    /// Removes fully sealed index segments whose entries are strictly `< min_keep_index`.
    pub fn truncate_before(&self, min_keep_index: u64) -> Result<usize> {
        let w = self.writer.lock();
        let old = self.catalog.load();
        let mut kept = Vec::with_capacity(old.segments.len());
        let mut to_delete = Vec::new();

        for (i, seg) in old.segments.iter().enumerate() {
            let is_active = i + 1 == old.segments.len();
            let seg_end = seg.base_index + self.entries_per_segment;
            if !is_active && seg_end <= min_keep_index {
                to_delete.push(seg.path.clone());
                continue;
            }
            kept.push(IndexSegment {
                base_index: seg.base_index,
                reader: Arc::clone(&seg.reader),
                path: seg.path.clone(),
            });
        }

        if to_delete.is_empty() {
            return Ok(0);
        }

        let new_min = kept
            .first()
            .map(|s| s.base_index)
            .unwrap_or(w.active_base_index);
        self.min_index.store(new_min, Ordering::Release);
        self.tail_cache.write().evict_before(new_min);
        self.catalog.store(Arc::new(IndexCatalog { segments: kept }));

        let deleted = to_delete.len();
        for path in to_delete {
            let _ = fs::remove_file(path);
        }
        sync_dir(&self.dir)?;
        Ok(deleted)
    }

    fn roll_segment(&self, w: &mut WriterState) -> Result<()> {
        w.active_file.sync_data()?;
        let next_base = w.active_base_index + w.active_entries;
        let next_path = index_segment_path(&self.dir, next_base);
        let next_writer = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&next_path)?;
        let next_reader = match (|| -> io::Result<Arc<File>> {
            next_writer.sync_all()?;
            sync_dir(&self.dir)?;
            Ok(Arc::new(File::open(&next_path)?))
        })() {
            Ok(reader) => reader,
            Err(e) => {
                drop(next_writer);
                let _ = fs::remove_file(&next_path);
                return Err(RustMqError::Io(e));
            }
        };

        let old = self.catalog.load();
        let mut new_segs = Vec::with_capacity(old.segments.len() + 1);
        for seg in &old.segments {
            new_segs.push(IndexSegment {
                base_index: seg.base_index,
                reader: Arc::clone(&seg.reader),
                path: seg.path.clone(),
            });
        }
        new_segs.push(IndexSegment {
            base_index: next_base,
            reader: next_reader,
            path: next_path,
        });
        self.catalog
            .store(Arc::new(IndexCatalog { segments: new_segs }));

        w.active_file = next_writer;
        w.active_base_index = next_base;
        w.active_entries = 0;
        Ok(())
    }
}

fn index_segment_path(dir: &Path, base_index: u64) -> PathBuf {
    dir.join(format!("{base_index:020}.{INDEX_EXT}"))
}

fn discover_index_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut result = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if path.extension().and_then(|s| s.to_str()) != Some(INDEX_EXT) {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let base_index: u64 = stem.parse().map_err(|e| {
            RustMqError::StorageCorrupt(format!(
                "invalid index filename '{}': {e}",
                path.display()
            ))
        })?;
        result.push((base_index, path));
    }
    result.sort_by_key(|(idx, _)| *idx);
    Ok(result)
}

#[cfg(unix)]
fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer",
            ));
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::{CONSUME_QUEUE_ENTRY_SIZE, ConsumeQueueEntry, FixedIndexLog};

    #[test]
    fn consume_queue_roundtrip_rollover_and_truncate() {
        let dir = tempdir().unwrap();
        let idx = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(dir.path(), 4).unwrap();

        let batch: Vec<_> = (0..10i64)
            .map(|i| {
                ConsumeQueueEntry {
                    commit_log_offset: i * 128,
                    size: 128,
                    tags_code: 42 + i,
                }
                .to_bytes()
            })
            .collect();

        let first = idx.append_batch(&batch).unwrap();
        assert_eq!(first, 0);
        assert_eq!(idx.next_index(), 10);
        idx.sync().unwrap();

        let read_items = idx.read_batch(3, 5).unwrap();
        assert_eq!(read_items.len(), 5);
        for (k, raw) in read_items.iter().enumerate() {
            let e = ConsumeQueueEntry::from_bytes(raw);
            assert_eq!(e.commit_log_offset, ((3 + k) as i64) * 128);
            assert_eq!(e.tags_code, 42 + (3 + k) as i64);
        }

        let deleted = idx.truncate_before(8).unwrap();
        assert_eq!(deleted, 2);
        assert_eq!(idx.min_index(), 8);
        assert!(idx.read(0).is_err());
        assert_eq!(
            ConsumeQueueEntry::from_bytes(&idx.read(9).unwrap()).commit_log_offset,
            9 * 128
        );
    }
}
