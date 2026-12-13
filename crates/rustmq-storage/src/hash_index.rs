use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::RwLock;
use rustmq_common::{Result, RustMqError, now_millis};
use tracing::{debug, warn};

const HASH_INDEX_EXT: &str = "hidx";

/// RocketMQ `IndexFile` header size:
/// `begin_timestamp(8) + end_timestamp(8) + begin_phy_offset(8) + end_phy_offset(8) + hash_slot_count(4) + index_count(4)`.
pub const HASH_INDEX_HEADER_SIZE: usize = 40;

/// RocketMQ `IndexFile` hash slot width (`i32` big-endian entry index).
pub const HASH_SLOT_SIZE: usize = 4;

/// RocketMQ `IndexFile` entry width:
/// `key_hash(4) + phy_offset(8) + time_diff(4) + prev_slot_index(4)`.
pub const HASH_INDEX_ENTRY_SIZE: usize = 20;

/// Default slot count per segment (fast initialization; scales linearly across rolled segments).
pub const DEFAULT_HASH_SLOT_NUM: u32 = 65_536;
/// Default index capacity per segment (index numbers `1..max_index_num`, ~20 MiB per segment).
pub const DEFAULT_MAX_INDEX_NUM: u32 = 1_048_576;
/// Default maximum retained `.hidx` segments before oldest sealed files are evicted (`0` = unlimited).
pub const DEFAULT_MAX_FILES: usize = 64;

/// Configuration for [`HashIndexLog`].
///
/// Apache RocketMQ production defaults are typically `hash_slot_num = 500_000` and
/// `max_index_num = 2_000_000`; `Default` uses smaller segments (~5.5 MiB) for fast
/// startup while scaling linearly across rolled files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashIndexConfig {
    pub hash_slot_num: u32,
    pub max_index_num: u32,
    /// Maximum number of segment files to retain (`0` disables file-count eviction).
    pub max_files: usize,
}

impl Default for HashIndexConfig {
    fn default() -> Self {
        Self {
            hash_slot_num: DEFAULT_HASH_SLOT_NUM,
            max_index_num: DEFAULT_MAX_INDEX_NUM,
            max_files: DEFAULT_MAX_FILES,
        }
    }
}

/// 40-byte big-endian RocketMQ `IndexFile` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashIndexHeader {
    pub begin_timestamp: i64,
    pub end_timestamp: i64,
    pub begin_phy_offset: i64,
    pub end_phy_offset: i64,
    pub hash_slot_count: i32,
    /// Starts at `1` so `0` unambiguously means empty slot / end of bucket chain.
    pub index_count: i32,
}

impl HashIndexHeader {
    pub fn empty() -> Self {
        Self {
            begin_timestamp: 0,
            end_timestamp: 0,
            begin_phy_offset: 0,
            end_phy_offset: 0,
            hash_slot_count: 0,
            index_count: 1,
        }
    }

    pub fn to_bytes(self) -> [u8; HASH_INDEX_HEADER_SIZE] {
        let mut buf = [0u8; HASH_INDEX_HEADER_SIZE];
        buf[0..8].copy_from_slice(&self.begin_timestamp.to_be_bytes());
        buf[8..16].copy_from_slice(&self.end_timestamp.to_be_bytes());
        buf[16..24].copy_from_slice(&self.begin_phy_offset.to_be_bytes());
        buf[24..32].copy_from_slice(&self.end_phy_offset.to_be_bytes());
        buf[32..36].copy_from_slice(&self.hash_slot_count.to_be_bytes());
        buf[36..40].copy_from_slice(&self.index_count.to_be_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8; HASH_INDEX_HEADER_SIZE]) -> Self {
        Self {
            begin_timestamp: i64::from_be_bytes(buf[0..8].try_into().unwrap()),
            end_timestamp: i64::from_be_bytes(buf[8..16].try_into().unwrap()),
            begin_phy_offset: i64::from_be_bytes(buf[16..24].try_into().unwrap()),
            end_phy_offset: i64::from_be_bytes(buf[24..32].try_into().unwrap()),
            hash_slot_count: i32::from_be_bytes(buf[32..36].try_into().unwrap()),
            index_count: i32::from_be_bytes(buf[36..40].try_into().unwrap()),
        }
    }
}

/// Exact Java `java.lang.String.hashCode()` over UTF-16 code units (`h = 31 * h + c`).
pub fn java_string_hash_code(s: &str) -> i32 {
    let mut h: i32 = 0;
    for unit in s.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(i32::from(unit));
    }
    h
}

/// Positive 31-bit RocketMQ index key hash (`java.lang.String.hashCode() & 0x7FFF_FFFF`).
pub fn index_key_hash(key: &str) -> i32 {
    java_string_hash_code(key) & 0x7FFF_FFFF
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HashIndexEntry {
    key_hash: i32,
    phy_offset: i64,
    time_diff: i32,
    prev_slot_index: i32,
}

impl HashIndexEntry {
    fn to_bytes(self) -> [u8; HASH_INDEX_ENTRY_SIZE] {
        let mut buf = [0u8; HASH_INDEX_ENTRY_SIZE];
        buf[0..4].copy_from_slice(&self.key_hash.to_be_bytes());
        buf[4..12].copy_from_slice(&self.phy_offset.to_be_bytes());
        buf[12..16].copy_from_slice(&self.time_diff.to_be_bytes());
        buf[16..20].copy_from_slice(&self.prev_slot_index.to_be_bytes());
        buf
    }

    fn from_bytes(buf: &[u8; HASH_INDEX_ENTRY_SIZE]) -> Self {
        Self {
            key_hash: i32::from_be_bytes(buf[0..4].try_into().unwrap()),
            phy_offset: i64::from_be_bytes(buf[4..12].try_into().unwrap()),
            time_diff: i32::from_be_bytes(buf[12..16].try_into().unwrap()),
            prev_slot_index: i32::from_be_bytes(buf[16..20].try_into().unwrap()),
        }
    }
}

struct HashIndexSegment {
    path: PathBuf,
    file: Arc<File>,
    header: HashIndexHeader,
}

struct HashIndexState {
    segments: Vec<HashIndexSegment>,
    active_slots: Vec<i32>,
    last_file_ts: u64,
    next_seq: u64,
}

/// Native Apache RocketMQ segmented on-disk hash index (`*.hidx`).
///
/// Each segment uses RocketMQ's big-endian binary layout:
/// `40B Header | hash_slot_num * 4B Hash Slot Table | max_index_num * 20B Index Entry Table`.
/// Lookups walk per-slot collision chains using positioned `pread` calls in O(1) disk reads
/// per chain node, scanning segments from newest to oldest.
pub struct HashIndexLog {
    dir: PathBuf,
    config: HashIndexConfig,
    file_size: u64,
    entry_table_offset: u64,
    state: RwLock<HashIndexState>,
}

impl HashIndexLog {
    /// Opens an existing hash index directory or initializes the first segment file.
    pub fn open(dir: impl AsRef<Path>, config: HashIndexConfig) -> Result<Self> {
        let (entry_table_offset, file_size) = validate_and_compute_layout(config)?;

        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let discovered = discover_hash_index_files(&dir)?;
        let is_brand_new = discovered.is_empty();
        let mut segments = Vec::with_capacity(discovered.len().max(1));
        let mut last_file_ts: u64 = 0;
        let mut max_seq: u64 = 0;

        if discovered.is_empty() {
            let file_ts = now_millis();
            let first = create_segment_file(&dir, file_ts, 0, file_size)?;
            segments.push(first);
            last_file_ts = file_ts;
            max_seq = 0;
        } else {
            let last_idx = discovered.len() - 1;
            for (idx, (file_ts, seq, path)) in discovered.into_iter().enumerate() {
                last_file_ts = last_file_ts.max(file_ts);
                max_seq = max_seq.max(seq);

                let file = if idx < last_idx {
                    File::open(&path)?
                } else {
                    OpenOptions::new().read(true).write(true).open(&path)?
                };
                let len = file.metadata()?.len();
                if len != file_size {
                    return Err(RustMqError::StorageCorrupt(format!(
                        "hash index '{}' size mismatch: expected {file_size} bytes, got {len}",
                        path.display()
                    )));
                }

                let mut raw_header = [0u8; HASH_INDEX_HEADER_SIZE];
                read_exact_at(&file, 0, &mut raw_header)?;
                let header = HashIndexHeader::from_bytes(&raw_header);
                validate_header(&path, header, config)?;

                segments.push(HashIndexSegment {
                    path,
                    file: Arc::new(file),
                    header,
                });
            }
        }

        let next_seq = max_seq.checked_add(1).ok_or_else(|| {
            RustMqError::StorageCorrupt("hash index segment sequence overflow".into())
        })?;

        let active_slots = if is_brand_new {
            vec![0i32; config.hash_slot_num as usize]
        } else {
            load_slot_table(
                &segments
                    .last()
                    .expect("active hash index segment must exist")
                    .file,
                config.hash_slot_num,
            )?
        };

        Ok(Self {
            dir,
            config,
            file_size,
            entry_table_offset,
            state: RwLock::new(HashIndexState {
                segments,
                active_slots,
                last_file_ts,
                next_seq,
            }),
        })
    }

    /// Indexes `(key, phy_offset, store_timestamp_ms)` into the active segment, automatically
    /// rolling to a new `.hidx` file when `index_count >= max_index_num`.
    pub fn put_key(&self, key: &str, phy_offset: u64, store_timestamp_ms: i64) -> Result<()> {
        let phy_offset_i64 = i64::try_from(phy_offset).map_err(|_| {
            RustMqError::Config(format!(
                "physical offset {phy_offset} exceeds i64::MAX for RocketMQ HashIndex"
            ))
        })?;

        let key_hash = index_key_hash(key);
        let slot_pos = (key_hash as u32) % self.config.hash_slot_num;
        let abs_slot_pos = self.slot_byte_offset(slot_pos);

        let mut state = self.state.write();
        if state
            .segments
            .last()
            .expect("active hash index segment must exist")
            .header
            .index_count
            >= self.config.max_index_num as i32
        {
            self.roll_segment_locked(&mut state)?;
        }

        let mut prev_slot_index = state.active_slots[slot_pos as usize];
        let active = state
            .segments
            .last_mut()
            .expect("active hash index segment must exist");

        // Guard against any stale slot head left by an interrupted write prior to header commit.
        if prev_slot_index < 0 || prev_slot_index >= active.header.index_count {
            prev_slot_index = 0;
        }

        let entry_idx = active.header.index_count;
        let is_first = entry_idx == 1;
        let begin_timestamp = if is_first {
            store_timestamp_ms
        } else {
            active.header.begin_timestamp
        };
        let end_timestamp = if is_first {
            store_timestamp_ms
        } else {
            active.header.end_timestamp.max(store_timestamp_ms)
        };
        let begin_phy_offset = if is_first {
            phy_offset_i64
        } else {
            active.header.begin_phy_offset
        };
        let end_phy_offset = if is_first {
            phy_offset_i64
        } else {
            active.header.end_phy_offset.max(phy_offset_i64)
        };
        let hash_slot_count = if prev_slot_index == 0 {
            (active.header.hash_slot_count + 1).min(self.config.hash_slot_num as i32)
        } else {
            active.header.hash_slot_count
        };

        let diff_secs = store_timestamp_ms.saturating_sub(begin_timestamp) / 1000;
        let time_diff = diff_secs.clamp(0, i64::from(i32::MAX)) as i32;

        let entry = HashIndexEntry {
            key_hash,
            phy_offset: phy_offset_i64,
            time_diff,
            prev_slot_index,
        };
        let new_header = HashIndexHeader {
            begin_timestamp,
            end_timestamp,
            begin_phy_offset,
            end_phy_offset,
            hash_slot_count,
            index_count: entry_idx + 1,
        };

        // Write order: entry -> header -> slot head. If a crash occurs before the slot head
        // update lands, existing bucket chains remain intact and entry_idx is simply skipped.
        let abs_index_pos = self.entry_byte_offset(entry_idx as u32);
        write_all_at(&active.file, abs_index_pos, &entry.to_bytes())?;
        write_all_at(&active.file, 0, &new_header.to_bytes())?;
        write_all_at(&active.file, abs_slot_pos, &entry_idx.to_be_bytes())?;
        active.header = new_header;
        state.active_slots[slot_pos as usize] = entry_idx;
        Ok(())
    }

    /// Indexes a batch of `(key, phy_offset, store_timestamp_ms)` tuples using the in-memory
    /// active slot table and coalesced sequential writes (1 entry write + 1 header write +
    /// coalesced slot update per active segment chunk), preserving exact `.hidx` disk format.
    pub fn put_keys_batch(&self, items: &[(String, u64, i64)]) -> Result<()> {
        let refs: Vec<(&str, u64, i64)> = items
            .iter()
            .map(|(k, phy, ts)| (k.as_str(), *phy, *ts))
            .collect();
        self.put_keys_batch_slices(&refs)
    }

    /// Zero-clone slice variant of [`Self::put_keys_batch`].
    pub fn put_keys_batch_slices(&self, items: &[(&str, u64, i64)]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut hashed: Vec<(i32, u64, i64)> = Vec::with_capacity(items.len());
        for &(key, phy_offset, store_ts) in items {
            hashed.push((index_key_hash(key), phy_offset, store_ts));
        }
        self.put_hashes_batch(&hashed)
    }

    /// Indexes pre-hashed `(key_hash, phy_offset, store_timestamp_ms)` tuples directly without
    /// requiring callers to allocate composite key strings.
    pub fn put_hashes_batch(&self, items: &[(i32, u64, i64)]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut prepared: Vec<(i32, u32, i64, i64)> = Vec::with_capacity(items.len());
        for &(kh, phy_offset, store_ts) in items {
            let phy_i64 = i64::try_from(phy_offset).map_err(|_| {
                RustMqError::Config(format!(
                    "physical offset {phy_offset} exceeds i64::MAX for RocketMQ HashIndex"
                ))
            })?;
            let sp = (kh as u32) % self.config.hash_slot_num;
            prepared.push((kh, sp, phy_i64, store_ts));
        }

        let mut state = self.state.write();
        let mut cursor = 0usize;
        let mut entry_buf: Vec<u8> = Vec::with_capacity(prepared.len().min(2048) * HASH_INDEX_ENTRY_SIZE);
        let mut dirty_slots: Vec<(u32, i32)> = Vec::with_capacity(prepared.len().min(2048));
        let mut slot_table_buf: Vec<u8> = Vec::new();

        while cursor < prepared.len() {
            let cur_count = state
                .segments
                .last()
                .expect("active hash index segment must exist")
                .header
                .index_count;
            if cur_count >= self.config.max_index_num as i32 {
                self.roll_segment_locked(&mut state)?;
            }

            let cur_header = state
                .segments
                .last()
                .expect("active hash index segment must exist")
                .header;
            let remaining = (self.config.max_index_num as i32 - cur_header.index_count) as usize;
            let take = remaining.min(prepared.len() - cursor);
            let first_entry_idx = cur_header.index_count;

            let mut header = cur_header;
            entry_buf.clear();
            dirty_slots.clear();

            for &(key_hash, slot_pos, phy_offset_i64, store_timestamp_ms) in
                &prepared[cursor..cursor + take]
            {
                let mut prev_slot_index = state.active_slots[slot_pos as usize];
                if prev_slot_index < 0 || prev_slot_index >= header.index_count {
                    prev_slot_index = 0;
                }

                let entry_idx = header.index_count;
                let is_first = entry_idx == 1;
                if is_first {
                    header.begin_timestamp = store_timestamp_ms;
                    header.end_timestamp = store_timestamp_ms;
                    header.begin_phy_offset = phy_offset_i64;
                    header.end_phy_offset = phy_offset_i64;
                } else {
                    header.end_timestamp = header.end_timestamp.max(store_timestamp_ms);
                    header.end_phy_offset = header.end_phy_offset.max(phy_offset_i64);
                }
                if prev_slot_index == 0 {
                    header.hash_slot_count =
                        (header.hash_slot_count + 1).min(self.config.hash_slot_num as i32);
                }

                let diff_secs = store_timestamp_ms.saturating_sub(header.begin_timestamp) / 1000;
                let time_diff = diff_secs.clamp(0, i64::from(i32::MAX)) as i32;
                let entry = HashIndexEntry {
                    key_hash,
                    phy_offset: phy_offset_i64,
                    time_diff,
                    prev_slot_index,
                };
                entry_buf.extend_from_slice(&entry.to_bytes());
                header.index_count = entry_idx + 1;
                state.active_slots[slot_pos as usize] = entry_idx;
                dirty_slots.push((slot_pos, entry_idx));
            }

            let active_file = Arc::clone(
                &state
                    .segments
                    .last()
                    .expect("active hash index segment must exist")
                    .file,
            );
            // Crash-safe write order: contiguous entries -> header -> slot table.
            let first_entry_pos = self.entry_byte_offset(first_entry_idx as u32);
            write_all_at(&active_file, first_entry_pos, &entry_buf)?;
            write_all_at(&active_file, 0, &header.to_bytes())?;

            if dirty_slots.len() >= 128 && self.config.hash_slot_num <= 262_144 {
                let table_len = (self.config.hash_slot_num as usize) * HASH_SLOT_SIZE;
                slot_table_buf.clear();
                slot_table_buf.reserve(table_len);
                for &slot_val in &state.active_slots {
                    slot_table_buf.extend_from_slice(&slot_val.to_be_bytes());
                }
                write_all_at(&active_file, HASH_INDEX_HEADER_SIZE as u64, &slot_table_buf)?;
            } else {
                for &(slot_pos, entry_idx) in &dirty_slots {
                    let abs_slot_pos = self.slot_byte_offset(slot_pos);
                    write_all_at(&active_file, abs_slot_pos, &entry_idx.to_be_bytes())?;
                }
            }

            state
                .segments
                .last_mut()
                .expect("active hash index segment must exist")
                .header = header;
            cursor += take;
        }
        Ok(())
    }

    /// Queries up to `max_num` physical offsets matching `key` within `[begin_ts_ms, end_ts_ms]`,
    /// searching segments from newest to oldest.
    pub fn query_key(
        &self,
        key: &str,
        max_num: usize,
        begin_ts_ms: i64,
        end_ts_ms: i64,
    ) -> Result<Vec<u64>> {
        if max_num == 0 || begin_ts_ms > end_ts_ms {
            return Ok(Vec::new());
        }

        let key_hash = index_key_hash(key);
        let slot_pos = (key_hash as u32) % self.config.hash_slot_num;
        let abs_slot_pos = self.slot_byte_offset(slot_pos);

        let state = self.state.read();
        let mut matches = Vec::with_capacity(max_num.min(64));

        for seg in state.segments.iter().rev() {
            if matches.len() >= max_num {
                break;
            }
            if seg.header.index_count <= 1 {
                continue;
            }
            if seg.header.end_timestamp < begin_ts_ms || seg.header.begin_timestamp > end_ts_ms {
                continue;
            }

            let mut raw_slot = [0u8; HASH_SLOT_SIZE];
            read_exact_at(&seg.file, abs_slot_pos, &mut raw_slot)?;
            let mut next_idx = i32::from_be_bytes(raw_slot);
            if next_idx <= 0 || next_idx >= seg.header.index_count {
                continue;
            }

            let mut raw_entry = [0u8; HASH_INDEX_ENTRY_SIZE];
            while matches.len() < max_num && next_idx > 0 {
                let abs_index_pos = self.entry_byte_offset(next_idx as u32);
                read_exact_at(&seg.file, abs_index_pos, &mut raw_entry)?;
                let entry = HashIndexEntry::from_bytes(&raw_entry);

                if entry.time_diff >= 0 {
                    let entry_ts = seg
                        .header
                        .begin_timestamp
                        .saturating_add(i64::from(entry.time_diff).saturating_mul(1000));
                    if entry.key_hash == key_hash
                        && entry_ts >= begin_ts_ms
                        && entry_ts <= end_ts_ms
                        && entry.phy_offset >= 0
                    {
                        matches.push(entry.phy_offset as u64);
                    }
                }

                if entry.prev_slot_index == 0 {
                    break;
                }
                if entry.prev_slot_index < 0 || entry.prev_slot_index >= next_idx {
                    return Err(RustMqError::StorageCorrupt(format!(
                        "corrupt hash chain in '{}': entry {next_idx} points to invalid prev {}",
                        seg.path.display(),
                        entry.prev_slot_index
                    )));
                }
                next_idx = entry.prev_slot_index;
            }
        }

        Ok(matches)
    }

    /// Deletes sealed `.hidx` segments whose `end_timestamp < min_keep_ts_ms`.
    /// Never deletes the active segment. Returns the number of deleted files.
    pub fn truncate_older_than(&self, min_keep_ts_ms: i64) -> Result<usize> {
        let mut state = self.state.write();
        if state.segments.len() <= 1 {
            return Ok(0);
        }

        let last_idx = state.segments.len() - 1;
        let old_segments = std::mem::take(&mut state.segments);
        let mut kept = Vec::with_capacity(old_segments.len());
        let mut removed_paths = Vec::new();

        for (idx, seg) in old_segments.into_iter().enumerate() {
            let is_active = idx == last_idx;
            if !is_active && seg.header.end_timestamp < min_keep_ts_ms {
                removed_paths.push(seg.path);
                // `seg.file` drops here before unlinking.
                continue;
            }
            kept.push(seg);
        }

        state.segments = kept;
        if removed_paths.is_empty() {
            return Ok(0);
        }

        let deleted = removed_paths.len();
        for path in removed_paths {
            if let Err(e) = fs::remove_file(&path) {
                warn!(
                    path = %path.display(),
                    error = %e,
                    "failed to remove expired hash index segment"
                );
            }
        }
        sync_dir(&self.dir)?;
        Ok(deleted)
    }

    /// Flushes the active hash index segment to durable storage.
    pub fn sync(&self) -> Result<()> {
        let active_file = {
            let state = self.state.read();
            Arc::clone(
                &state
                    .segments
                    .last()
                    .expect("active hash index segment must exist")
                    .file,
            )
        };
        active_file.sync_data()?;
        Ok(())
    }

    /// Returns the total number of `.hidx` segment files currently managed.
    pub fn file_count(&self) -> usize {
        self.state.read().segments.len()
    }

    fn slot_byte_offset(&self, slot_pos: u32) -> u64 {
        (HASH_INDEX_HEADER_SIZE as u64) + u64::from(slot_pos) * (HASH_SLOT_SIZE as u64)
    }

    fn entry_byte_offset(&self, index_no: u32) -> u64 {
        self.entry_table_offset + u64::from(index_no) * (HASH_INDEX_ENTRY_SIZE as u64)
    }

    fn roll_segment_locked(&self, state: &mut HashIndexState) -> Result<()> {
        if let Some(active) = state.segments.last() {
            active.file.sync_data()?;
        }

        let file_ts = now_millis().max(state.last_file_ts);
        let seq = state.next_seq;
        let next_seg = create_segment_file(&self.dir, file_ts, seq, self.file_size)?;
        let next_path = next_seg.path.clone();

        state.last_file_ts = file_ts;
        state.next_seq = seq.checked_add(1).ok_or_else(|| {
            RustMqError::StorageCorrupt("hash index segment sequence overflow".into())
        })?;
        state.segments.push(next_seg);
        state.active_slots.fill(0);

        // Enforce max_files cap by evicting oldest sealed segments while keeping active intact.
        let mut evicted_paths = Vec::new();
        if self.config.max_files > 0 {
            while state.segments.len() > self.config.max_files && state.segments.len() > 1 {
                let oldest = state.segments.remove(0);
                evicted_paths.push(oldest.path);
            }
        }
        if !evicted_paths.is_empty() {
            for path in evicted_paths {
                if let Err(e) = fs::remove_file(&path) {
                    warn!(
                        path = %path.display(),
                        error = %e,
                        "failed to remove evicted hash index segment"
                    );
                }
            }
            sync_dir(&self.dir)?;
        }

        debug!(
            dir = %self.dir.display(),
            path = %next_path.display(),
            file_count = state.segments.len(),
            "rolled to new hash index segment"
        );
        Ok(())
    }
}

fn load_slot_table(file: &File, hash_slot_num: u32) -> Result<Vec<i32>> {
    let slot_count = hash_slot_num as usize;
    let mut raw = vec![0u8; slot_count * HASH_SLOT_SIZE];
    read_exact_at(file, HASH_INDEX_HEADER_SIZE as u64, &mut raw)?;
    let mut slots = Vec::with_capacity(slot_count);
    for &chunk in raw.as_chunks::<HASH_SLOT_SIZE>().0 {
        slots.push(i32::from_be_bytes(chunk));
    }
    Ok(slots)
}

fn validate_and_compute_layout(config: HashIndexConfig) -> Result<(u64, u64)> {
    if config.hash_slot_num == 0 || config.hash_slot_num > i32::MAX as u32 {
        return Err(RustMqError::Config(
            "HashIndexConfig.hash_slot_num must be in 1..=i32::MAX".into(),
        ));
    }
    if config.max_index_num < 2 || config.max_index_num > i32::MAX as u32 {
        return Err(RustMqError::Config(
            "HashIndexConfig.max_index_num must be in 2..=i32::MAX".into(),
        ));
    }

    let slot_table_bytes = u64::from(config.hash_slot_num)
        .checked_mul(HASH_SLOT_SIZE as u64)
        .ok_or_else(|| RustMqError::Config("hash slot table size overflow".into()))?;
    let entry_table_offset = (HASH_INDEX_HEADER_SIZE as u64)
        .checked_add(slot_table_bytes)
        .ok_or_else(|| RustMqError::Config("hash index entry offset overflow".into()))?;
    let entry_table_bytes = u64::from(config.max_index_num)
        .checked_mul(HASH_INDEX_ENTRY_SIZE as u64)
        .ok_or_else(|| RustMqError::Config("hash index entry table size overflow".into()))?;
    let file_size = entry_table_offset
        .checked_add(entry_table_bytes)
        .ok_or_else(|| RustMqError::Config("hash index file size overflow".into()))?;

    Ok((entry_table_offset, file_size))
}

fn validate_header(path: &Path, header: HashIndexHeader, config: HashIndexConfig) -> Result<()> {
    if header.index_count < 1 || header.index_count > config.max_index_num as i32 {
        return Err(RustMqError::StorageCorrupt(format!(
            "hash index '{}' has invalid index_count {} (expected 1..={})",
            path.display(),
            header.index_count,
            config.max_index_num
        )));
    }
    if header.hash_slot_count < 0 || header.hash_slot_count > config.hash_slot_num as i32 {
        return Err(RustMqError::StorageCorrupt(format!(
            "hash index '{}' has invalid hash_slot_count {} (expected 0..={})",
            path.display(),
            header.hash_slot_count,
            config.hash_slot_num
        )));
    }
    if header.index_count > 1 && header.end_timestamp < header.begin_timestamp {
        return Err(RustMqError::StorageCorrupt(format!(
            "hash index '{}' has inverted timestamps [{}, {}]",
            path.display(),
            header.begin_timestamp,
            header.end_timestamp
        )));
    }
    Ok(())
}

fn hash_index_path(dir: &Path, file_ts: u64, seq: u64) -> PathBuf {
    dir.join(format!("{file_ts:020}-{seq:010}.{HASH_INDEX_EXT}"))
}

fn create_segment_file(
    dir: &Path,
    file_ts: u64,
    seq: u64,
    file_size: u64,
) -> Result<HashIndexSegment> {
    let final_path = hash_index_path(dir, file_ts, seq);
    let tmp_path = dir.join(format!("{file_ts:020}-{seq:010}.{HASH_INDEX_EXT}.tmp"));
    let header = HashIndexHeader::empty();

    let init_res: io::Result<()> = (|| {
        let tmp_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&tmp_path)?;
        tmp_file.set_len(file_size)?;
        write_all_at(&tmp_file, 0, &header.to_bytes())?;
        tmp_file.sync_all()?;
        drop(tmp_file);
        fs::rename(&tmp_path, &final_path)?;
        sync_dir(dir)?;
        Ok(())
    })();

    if let Err(err) = init_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(RustMqError::Io(err));
    }

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&final_path)?;
    Ok(HashIndexSegment {
        path: final_path,
        file: Arc::new(file),
        header,
    })
}

fn discover_hash_index_files(dir: &Path) -> Result<Vec<(u64, u64, PathBuf)>> {
    let mut result = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if path.extension().and_then(|s| s.to_str()) != Some(HASH_INDEX_EXT) {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some((ts_str, seq_str)) = stem.split_once('-') else {
            return Err(RustMqError::StorageCorrupt(format!(
                "invalid hash index filename '{}'",
                path.display()
            )));
        };
        let file_ts: u64 = ts_str.parse().map_err(|e| {
            RustMqError::StorageCorrupt(format!(
                "invalid hash index timestamp in '{}': {e}",
                path.display()
            ))
        })?;
        let seq: u64 = seq_str.parse().map_err(|e| {
            RustMqError::StorageCorrupt(format!(
                "invalid hash index sequence in '{}': {e}",
                path.display()
            ))
        })?;
        result.push((file_ts, seq, path));
    }
    result.sort_by_key(|(ts, seq, _)| (*ts, *seq));
    Ok(result)
}

#[cfg(unix)]
fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(unix)]
fn write_all_at(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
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

#[cfg(windows)]
fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_write(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write whole buffer",
            ));
        }
        offset += n as u64;
        buf = &buf[n..];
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
    use std::fs::File;

    use tempfile::tempdir;

    use super::{
        HASH_INDEX_ENTRY_SIZE, HASH_INDEX_HEADER_SIZE, HASH_SLOT_SIZE, HashIndexConfig,
        HashIndexHeader, HashIndexLog, index_key_hash, java_string_hash_code, read_exact_at,
    };

    fn small_config(hash_slot_num: u32, max_index_num: u32, max_files: usize) -> HashIndexConfig {
        HashIndexConfig {
            hash_slot_num,
            max_index_num,
            max_files,
        }
    }

    #[test]
    fn java_hash_code_and_positive_mask_match_spec() {
        assert_eq!(java_string_hash_code(""), 0);
        assert_eq!(java_string_hash_code("TagA"), 2_598_919);
        assert_eq!(java_string_hash_code("hello"), 99_162_322);
        // Classic Java String with negative hashCode ("polygenelubricants" == i32::MIN).
        assert_eq!(java_string_hash_code("polygenelubricants"), i32::MIN);
        assert_eq!(index_key_hash("polygenelubricants"), 0);
        assert!(index_key_hash("order-negative-hash-candidate-9999999") >= 0);
    }

    #[test]
    fn disk_layout_and_hash_collision_chaining() {
        let dir = tempdir().unwrap();
        // Force every distinct key into slot 0 to thoroughly test bucket collision chains.
        let cfg = small_config(1, 16, 8);
        let idx = HashIndexLog::open(dir.path(), cfg).unwrap();
        assert_eq!(idx.file_count(), 1);

        let base_ts = 1_700_000_000_000i64;
        idx.put_key("order-A", 100, base_ts).unwrap();
        idx.put_key("order-B", 200, base_ts + 2_000).unwrap();
        idx.put_key("order-A", 300, base_ts + 5_000).unwrap();
        idx.put_key("order-C", 400, base_ts + 7_000).unwrap();
        idx.put_key("order-A", 500, base_ts + 10_000).unwrap();
        idx.sync().unwrap();

        // Exact key_hash filtering across shared bucket chain (newest first).
        assert_eq!(
            idx.query_key("order-A", 10, 0, i64::MAX).unwrap(),
            vec![500, 300, 100]
        );
        assert_eq!(
            idx.query_key("order-A", 2, 0, i64::MAX).unwrap(),
            vec![500, 300]
        );
        assert_eq!(
            idx.query_key("order-B", 10, 0, i64::MAX).unwrap(),
            vec![200]
        );
        assert_eq!(
            idx.query_key("order-C", 10, 0, i64::MAX).unwrap(),
            vec![400]
        );
        assert!(idx.query_key("missing", 10, 0, i64::MAX).unwrap().is_empty());

        // Verify authentic RocketMQ binary disk header & file size directly on disk.
        let files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        assert_eq!(files.len(), 1);
        let f = File::open(&files[0]).unwrap();
        let expected_size = (HASH_INDEX_HEADER_SIZE
            + (cfg.hash_slot_num as usize) * HASH_SLOT_SIZE
            + (cfg.max_index_num as usize) * HASH_INDEX_ENTRY_SIZE) as u64;
        assert_eq!(f.metadata().unwrap().len(), expected_size);

        let mut hdr_buf = [0u8; HASH_INDEX_HEADER_SIZE];
        read_exact_at(&f, 0, &mut hdr_buf).unwrap();
        let hdr = HashIndexHeader::from_bytes(&hdr_buf);
        assert_eq!(hdr.begin_timestamp, base_ts);
        assert_eq!(hdr.end_timestamp, base_ts + 10_000);
        assert_eq!(hdr.begin_phy_offset, 100);
        assert_eq!(hdr.end_phy_offset, 500);
        assert_eq!(hdr.hash_slot_count, 1);
        assert_eq!(hdr.index_count, 6); // started at 1 + 5 inserted entries
    }

    #[test]
    fn multi_segment_rolling_time_filter_and_reopen() {
        let dir = tempdir().unwrap();
        // max_index_num = 6 => 5 entries per segment (indices 1..=5).
        let cfg = small_config(8, 6, 16);
        let base_ts = 1_700_000_000_000i64;

        {
            let idx = HashIndexLog::open(dir.path(), cfg).unwrap();
            // Insert 13 entries across 3 segments:
            // seg 0: i=0..5  (ts +0s .. +40s)
            // seg 1: i=5..10 (ts +50s .. +90s)
            // seg 2: i=10..13 (ts +100s .. +120s)
            for i in 0..13u64 {
                let key = if i % 2 == 0 { "hot-key" } else { "other-key" };
                idx.put_key(key, (i + 1) * 1000, base_ts + (i as i64) * 10_000)
                    .unwrap();
            }
            assert_eq!(idx.file_count(), 3);
            idx.sync().unwrap();
        }

        // Reopen from disk and verify full persistence across all 3 segments.
        let reopened = HashIndexLog::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.file_count(), 3);

        // Even indices: 0, 2, 4, 6, 8, 10, 12 -> offsets 1000, 3000, 5000, 7000, 9000, 11000, 13000.
        assert_eq!(
            reopened.query_key("hot-key", 20, 0, i64::MAX).unwrap(),
            vec![13_000, 11_000, 9_000, 7_000, 5_000, 3_000, 1_000]
        );

        // Time-range window that intersects only segment 1 (+50s..+90s) -> i=6 (+60s), i=8 (+80s).
        assert_eq!(
            reopened
                .query_key("hot-key", 20, base_ts + 55_000, base_ts + 85_000)
                .unwrap(),
            vec![9_000, 7_000]
        );

        // Window outside all segments returns empty cleanly.
        assert!(
            reopened
                .query_key("hot-key", 10, base_ts + 500_000, base_ts + 600_000)
                .unwrap()
                .is_empty()
        );

        // New writes after reopen continue seamlessly without overwriting existing entries.
        reopened
            .put_key("hot-key", 99_000, base_ts + 130_000)
            .unwrap();
        assert_eq!(
            reopened.query_key("hot-key", 3, 0, i64::MAX).unwrap(),
            vec![99_000, 13_000, 11_000]
        );
    }

    #[test]
    fn truncate_older_than_removes_only_expired_sealed_segments() {
        let dir = tempdir().unwrap();
        // 3 entries per segment (indices 1..=3).
        let cfg = small_config(16, 4, 16);
        let idx = HashIndexLog::open(dir.path(), cfg).unwrap();

        let base_ts = 1_700_000_000_000i64;
        // seg 0: ts +0s..+20s (end_ts = +20s)
        // seg 1: ts +30s..+50s (end_ts = +50s)
        // seg 2 (active): ts +60s..+70s (end_ts = +70s)
        for i in 0..8u64 {
            idx.put_key("k", (i + 1) * 100, base_ts + (i as i64) * 10_000)
                .unwrap();
        }
        assert_eq!(idx.file_count(), 3);

        // Cutoff at +25s deletes only seg 0.
        assert_eq!(idx.truncate_older_than(base_ts + 25_000).unwrap(), 1);
        assert_eq!(idx.file_count(), 2);
        assert_eq!(
            idx.query_key("k", 20, 0, i64::MAX).unwrap(),
            vec![800, 700, 600, 500, 400]
        );

        // Cutoff beyond active segment's end_ts deletes seg 1, NEVER active seg 2.
        assert_eq!(idx.truncate_older_than(base_ts + 999_000).unwrap(), 1);
        assert_eq!(idx.file_count(), 1);
        assert_eq!(
            idx.query_key("k", 20, 0, i64::MAX).unwrap(),
            vec![800, 700]
        );

        // Calling again with only active segment left deletes 0.
        assert_eq!(idx.truncate_older_than(base_ts + 999_000).unwrap(), 0);
        assert_eq!(idx.file_count(), 1);
    }

    #[test]
    fn max_files_evicts_oldest_sealed_segments_on_roll() {
        let dir = tempdir().unwrap();
        // 2 entries per segment, cap at 2 files.
        let cfg = small_config(16, 3, 2);
        let idx = HashIndexLog::open(dir.path(), cfg).unwrap();

        let base_ts = 1_700_000_000_000i64;
        for i in 0..7u64 {
            idx.put_key("k", (i + 1) * 10, base_ts + (i as i64) * 1_000)
                .unwrap();
        }
        assert_eq!(idx.file_count(), 2);
        // Only the last 2 segments remain: seg2 (offsets 50, 60) and active seg3 (offset 70).
        assert_eq!(idx.query_key("k", 10, 0, i64::MAX).unwrap(), vec![70, 60, 50]);
    }

    #[test]
    fn default_config_and_concurrent_reads_and_writes() {
        use std::sync::Arc;
        use std::thread;

        let dir = tempdir().unwrap();
        let default_idx = HashIndexLog::open(dir.path(), HashIndexConfig::default()).unwrap();
        default_idx.put_key("default-k", 4096, 1_700_000_000_000).unwrap();
        assert_eq!(
            default_idx
                .query_key("default-k", 4, 0, i64::MAX)
                .unwrap(),
            vec![4096]
        );
        drop(default_idx);

        // Concurrent writers and readers across rolling segments.
        let conc_dir = tempdir().unwrap();
        let idx = Arc::new(HashIndexLog::open(conc_dir.path(), small_config(16, 12, 32)).unwrap());
        let base_ts = 1_700_000_000_000i64;

        let mut handles = Vec::new();
        for w in 0..4u64 {
            let idx = Arc::clone(&idx);
            handles.push(thread::spawn(move || {
                for i in 0..20u64 {
                    let key = format!("worker-{w}-key-{}", i % 3);
                    idx.put_key(&key, w * 10_000 + i, base_ts + ((w * 20 + i) as i64) * 1_000)
                        .unwrap();
                    let _ = idx.query_key(&key, 8, 0, i64::MAX).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // Total 80 entries, 11 per segment => 8 segments.
        assert_eq!(idx.file_count(), 8);
        for w in 0..4u64 {
            let res = idx
                .query_key(&format!("worker-{w}-key-0"), 32, 0, i64::MAX)
                .unwrap();
            // i in 0..20 with i % 3 == 0 => 0, 3, 6, 9, 12, 15, 18 (7 entries).
            assert_eq!(res.len(), 7);
        }
    }

    #[test]
    fn open_rejects_corrupt_file_size_and_invalid_config() {
        use rustmq_common::RustMqError;

        let dir = tempdir().unwrap();
        assert!(matches!(
            HashIndexLog::open(dir.path(), small_config(0, 16, 4)),
            Err(RustMqError::Config(_))
        ));
        assert!(matches!(
            HashIndexLog::open(dir.path(), small_config(16, 1, 4)),
            Err(RustMqError::Config(_))
        ));

        let cfg = small_config(8, 8, 4);
        let idx = HashIndexLog::open(dir.path(), cfg).unwrap();
        idx.put_key("k", 123, 1_700_000_000_000).unwrap();
        drop(idx);

        // Reopening with mismatched layout size fails fast with StorageCorrupt.
        assert!(matches!(
            HashIndexLog::open(dir.path(), small_config(16, 8, 4)),
            Err(RustMqError::StorageCorrupt(_))
        ));
    }

    #[test]
    fn put_keys_batch_handles_large_slot_flush_rollover_and_restart_recovery() {
        let dir = tempdir().unwrap();
        let cfg = small_config(256, 200, 16);
        let base_ts = 1_700_000_000_000i64;
        {
            let idx = HashIndexLog::open(dir.path(), cfg).unwrap();
            // Small batch (< 128 dirty slots) exercises per-slot writes.
            let small: Vec<(String, u64, i64)> = (0..10u64)
                .map(|i| (format!("small-{i}"), 100 + i, base_ts + (i as i64) * 1000))
                .collect();
            idx.put_keys_batch(&small).unwrap();

            // Large batch (> 128 dirty slots and > max_index_num=200) exercises coalesced full
            // slot-table flush + automatic segment rollover.
            let large: Vec<(String, u64, i64)> = (0..260u64)
                .map(|i| (format!("batch-k-{i}"), 10_000 + i, base_ts + ((i + 20) as i64) * 1000))
                .collect();
            idx.put_keys_batch(&large).unwrap();
            assert!(idx.file_count() >= 2);
            idx.sync().unwrap();
        }

        // Reopen from disk and verify every key is recoverable across rolled segments.
        let reopened = HashIndexLog::open(dir.path(), cfg).unwrap();
        assert_eq!(
            reopened.query_key("small-5", 4, 0, i64::MAX).unwrap(),
            vec![105]
        );
        assert_eq!(
            reopened.query_key("batch-k-0", 4, 0, i64::MAX).unwrap(),
            vec![10_000]
        );
        assert_eq!(
            reopened.query_key("batch-k-259", 4, 0, i64::MAX).unwrap(),
            vec![10_259]
        );
    }
}
