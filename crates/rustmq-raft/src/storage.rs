use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_config::{FlushPolicy, PeerConfig, StorageConfig};
use rustmq_storage::{KvBatchOp, KvNamespace, KvStore, RedbKvStore, SegmentLog, SegmentLogConfig};
use tracing::debug;

use crate::types::{LogEntry, LogEntryKind, RaftMeta};

const SNAPSHOT_ENVELOPE_MAGIC: &[u8; 4] = b"RSNP";
const SNAPSHOT_ENVELOPE_VERSION: u8 = 1;

/// Self-describing persisted snapshot bundle binding `(index, term, peers, data)` atomically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSnapshot {
    pub index: u64,
    pub term: u64,
    pub peers: Vec<PeerConfig>,
    pub data: Vec<u8>,
}

fn encode_snapshot_envelope(snap: &StoredSnapshot) -> Result<Vec<u8>> {
    let peers_json = serde_json::to_vec(&snap.peers)
        .map_err(|e| RustMqError::Kv(format!("failed to serialize snapshot peers: {e}")))?;
    let mut buf = Vec::with_capacity(4 + 1 + 8 + 8 + 4 + peers_json.len() + 4 + snap.data.len());
    buf.extend_from_slice(SNAPSHOT_ENVELOPE_MAGIC);
    buf.push(SNAPSHOT_ENVELOPE_VERSION);
    buf.extend_from_slice(&snap.index.to_be_bytes());
    buf.extend_from_slice(&snap.term.to_be_bytes());
    buf.extend_from_slice(&(peers_json.len() as u32).to_be_bytes());
    buf.extend_from_slice(&peers_json);
    buf.extend_from_slice(&(snap.data.len() as u32).to_be_bytes());
    buf.extend_from_slice(&snap.data);
    Ok(buf)
}

fn decode_snapshot_envelope(raw: &[u8]) -> Result<StoredSnapshot> {
    if raw.len() < 4 + 1 + 8 + 8 + 4 + 4 || &raw[..4] != SNAPSHOT_ENVELOPE_MAGIC {
        return Err(RustMqError::StorageCorrupt(
            "corrupt Raft snapshot envelope header".into(),
        ));
    }
    let version = raw[4];
    if version != SNAPSHOT_ENVELOPE_VERSION {
        return Err(RustMqError::StorageCorrupt(format!(
            "unsupported Raft snapshot envelope version: {version}"
        )));
    }
    let index = u64::from_be_bytes(raw[5..13].try_into().unwrap());
    let term = u64::from_be_bytes(raw[13..21].try_into().unwrap());
    let peers_len = u32::from_be_bytes(raw[21..25].try_into().unwrap()) as usize;
    let peers_end = 25usize
        .checked_add(peers_len)
        .filter(|&end| end + 4 <= raw.len())
        .ok_or_else(|| RustMqError::StorageCorrupt("truncated Raft snapshot peers".into()))?;
    let mut peers: Vec<PeerConfig> = serde_json::from_slice(&raw[25..peers_end]).map_err(|e| {
        RustMqError::StorageCorrupt(format!("corrupt Raft snapshot peers JSON: {e}"))
    })?;
    normalize_peers(&mut peers);
    let data_len = u32::from_be_bytes(raw[peers_end..peers_end + 4].try_into().unwrap()) as usize;
    let data_start = peers_end + 4;
    let data_end = data_start
        .checked_add(data_len)
        .filter(|&end| end == raw.len())
        .ok_or_else(|| RustMqError::StorageCorrupt("truncated Raft snapshot data".into()))?;
    Ok(StoredSnapshot {
        index,
        term,
        peers,
        data: raw[data_start..data_end].to_vec(),
    })
}

const WAL_TAG_APPEND: u8 = 1;
const WAL_TAG_TRUNCATE_FROM: u8 = 2;
const WAL_TAG_COMPACT_TO: u8 = 3;

const MIN_RAFT_WAL_SEGMENT_BYTES: u64 = 64 * 1024;
const MAX_RAFT_WAL_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
enum WalRecord {
    Append(LogEntry),
    TruncateFrom {
        from_index: u64,
    },
    CompactTo {
        snapshot_index: u64,
        snapshot_term: u64,
    },
}

impl WalRecord {
    fn encode(&self) -> Bytes {
        match self {
            Self::Append(entry) => {
                let mut buf = BytesMut::with_capacity(22 + entry.payload.len());
                buf.put_u8(WAL_TAG_APPEND);
                buf.put_u64(entry.index);
                buf.put_u64(entry.term);
                buf.put_u8(entry.kind as u8);
                buf.put_u32(entry.payload.len() as u32);
                buf.put_slice(&entry.payload);
                buf.freeze()
            }
            Self::TruncateFrom { from_index } => {
                let mut buf = BytesMut::with_capacity(9);
                buf.put_u8(WAL_TAG_TRUNCATE_FROM);
                buf.put_u64(*from_index);
                buf.freeze()
            }
            Self::CompactTo {
                snapshot_index,
                snapshot_term,
            } => {
                let mut buf = BytesMut::with_capacity(17);
                buf.put_u8(WAL_TAG_COMPACT_TO);
                buf.put_u64(*snapshot_index);
                buf.put_u64(*snapshot_term);
                buf.freeze()
            }
        }
    }

    fn decode(mut data: Bytes) -> Result<Self> {
        if data.remaining() < 1 {
            return Err(RustMqError::StorageCorrupt(
                "empty Raft WAL record".into(),
            ));
        }
        match data.get_u8() {
            WAL_TAG_APPEND => {
                if data.remaining() < 21 {
                    return Err(RustMqError::StorageCorrupt(
                        "truncated Raft WAL Append record header".into(),
                    ));
                }
                let index = data.get_u64();
                let term = data.get_u64();
                let kind = LogEntryKind::from_u8(data.get_u8())?;
                let payload_len = data.get_u32() as usize;
                if data.remaining() < payload_len {
                    return Err(RustMqError::StorageCorrupt(format!(
                        "truncated Raft WAL Append payload: expected {payload_len}, got {}",
                        data.remaining()
                    )));
                }
                let payload = data.split_to(payload_len).to_vec();
                Ok(Self::Append(LogEntry {
                    index,
                    term,
                    kind,
                    payload,
                }))
            }
            WAL_TAG_TRUNCATE_FROM => {
                if data.remaining() < 8 {
                    return Err(RustMqError::StorageCorrupt(
                        "truncated Raft WAL TruncateFrom record".into(),
                    ));
                }
                Ok(Self::TruncateFrom {
                    from_index: data.get_u64(),
                })
            }
            WAL_TAG_COMPACT_TO => {
                if data.remaining() < 16 {
                    return Err(RustMqError::StorageCorrupt(
                        "truncated Raft WAL CompactTo record".into(),
                    ));
                }
                Ok(Self::CompactTo {
                    snapshot_index: data.get_u64(),
                    snapshot_term: data.get_u64(),
                })
            }
            other => Err(RustMqError::StorageCorrupt(format!(
                "unknown Raft WAL record tag: {other}"
            ))),
        }
    }
}

/// Durable storage for a single Raft group combining:
/// - `RedbKvStore` (`KvNamespace::MetaCluster`) for hard-state (`current_term`, `voted_for`, snapshot meta/data)
/// - `SegmentLog` WAL for crash-safe sequential Raft log entries and atomic conflict truncation.
pub struct RaftGroupStorage {
    group_id: u32,
    meta_kv: Arc<RedbKvStore>,
    wal: SegmentLog,
    meta: RaftMeta,
    /// In-memory cache of log entries for indices `(meta.snapshot_index + 1)..=last_log_index`.
    entries: Vec<LogEntry>,
    /// WAL byte offset corresponding to each entry in `entries`, enabling sealed segment reclamation on compaction.
    entry_wal_offsets: Vec<u64>,
}

impl RaftGroupStorage {
    pub fn open(
        group_id: u32,
        wal_dir: impl AsRef<Path>,
        storage_cfg: &StorageConfig,
        meta_kv: Arc<RedbKvStore>,
    ) -> Result<Self> {
        let meta_key = meta_kv_key(group_id);
        let mut meta = match meta_kv.get(KvNamespace::MetaCluster, &meta_key)? {
            Some(raw) => serde_json::from_slice::<RaftMeta>(&raw).map_err(|e| {
                RustMqError::StorageCorrupt(format!(
                    "corrupt Raft meta for group {group_id}: {e}"
                ))
            })?,
            None => RaftMeta::default(),
        };

        let seg_size = storage_cfg
            .segment_size
            .as_u64()
            .clamp(MIN_RAFT_WAL_SEGMENT_BYTES, MAX_RAFT_WAL_SEGMENT_BYTES);
        let max_batch = storage_cfg
            .group_commit_max_batch_bytes
            .as_usize()?
            .min(seg_size as usize)
            .max(4096);

        // Always sync Raft WAL batches for crash safety (GroupCommit coalesces concurrent writers + fsyncs).
        let flush_policy = match storage_cfg.flush_policy {
            FlushPolicy::Sync => FlushPolicy::Sync,
            FlushPolicy::GroupCommit | FlushPolicy::Async => FlushPolicy::GroupCommit,
        };

        let wal_cfg = SegmentLogConfig {
            segment_size: seg_size,
            flush_policy,
            group_commit_interval_ms: 0,
            group_commit_max_batch_bytes: max_batch,
        };
        let wal = SegmentLog::open(wal_dir, wal_cfg)?;

        // Replay WAL records from min_offset to committed_offset.
        // Because segment reclamation operates at segment granularity, the earliest surviving
        // segment may begin with historical Append records that were later superseded by a
        // TruncateFrom or CompactTo record in the same segment. Collect into a BTreeMap during
        // replay and validate strict contiguity once all WAL records have been applied.
        let initial_meta_snap_index = meta.snapshot_index;
        let mut replayed: BTreeMap<u64, (LogEntry, u64)> = BTreeMap::new();
        let mut cursor = wal.min_offset();
        let end = wal.committed_offset();
        while cursor < end {
            let batch = wal.scan_from(cursor, 512)?;
            if batch.is_empty() {
                break;
            }
            for rec in batch {
                cursor = rec.offset + u64::from(rec.total_bytes);
                let wal_rec = WalRecord::decode(rec.payload)?;
                match wal_rec {
                    WalRecord::Append(entry) => {
                        if entry.index <= meta.snapshot_index {
                            continue;
                        }
                        let _ = replayed.split_off(&entry.index);
                        replayed.insert(entry.index, (entry, rec.offset));
                    }
                    WalRecord::TruncateFrom { from_index } => {
                        if from_index <= meta.snapshot_index {
                            replayed.clear();
                        } else {
                            let _ = replayed.split_off(&from_index);
                        }
                    }
                    WalRecord::CompactTo {
                        snapshot_index,
                        snapshot_term,
                    } => {
                        if snapshot_index > meta.snapshot_index {
                            replayed = replayed.split_off(&(snapshot_index + 1));
                            meta.snapshot_index = snapshot_index;
                            meta.snapshot_term = snapshot_term;
                        }
                    }
                }
            }
        }

        let mut entries: Vec<LogEntry> = Vec::with_capacity(replayed.len());
        let mut entry_wal_offsets: Vec<u64> = Vec::with_capacity(replayed.len());
        for (expected_index, (idx, (entry, offset))) in (meta.snapshot_index + 1..).zip(replayed) {
            if idx != expected_index {
                return Err(RustMqError::StorageCorrupt(format!(
                    "non-contiguous Raft WAL entry in group {group_id}: expected index {expected_index}, got {idx}"
                )));
            }
            entries.push(entry);
            entry_wal_offsets.push(offset);
        }

        // If WAL replay recovered a CompactTo marker that committed before RaftMeta flushed,
        // persist the recovered RaftMeta so snapshot metadata and KV stay consistent.
        if meta.snapshot_index > initial_meta_snap_index {
            let encoded = serde_json::to_vec(&meta)
                .map_err(|e| RustMqError::Kv(format!("failed to serialize Raft meta: {e}")))?;
            meta_kv.put(KvNamespace::MetaCluster, &meta_key, &encoded)?;
        }

        debug!(
            group_id,
            term = meta.current_term,
            voted_for = ?meta.voted_for,
            snapshot_index = meta.snapshot_index,
            log_len = entries.len(),
            "opened Raft group storage"
        );

        Ok(Self {
            group_id,
            meta_kv,
            wal,
            meta,
            entries,
            entry_wal_offsets,
        })
    }

    pub fn group_id(&self) -> u32 {
        self.group_id
    }

    pub fn current_term(&self) -> u64 {
        self.meta.current_term
    }

    pub fn voted_for(&self) -> Option<u64> {
        self.meta.voted_for
    }

    pub fn snapshot_index(&self) -> u64 {
        self.meta.snapshot_index
    }

    pub fn snapshot_term(&self) -> u64 {
        self.meta.snapshot_term
    }

    pub fn last_log_index(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.meta.snapshot_index)
    }

    pub fn last_log_term(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.term)
            .unwrap_or(self.meta.snapshot_term)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.meta.snapshot_index {
            return Some(self.meta.snapshot_term);
        }
        if index < self.meta.snapshot_index {
            return None;
        }
        let pos = (index - self.meta.snapshot_index - 1) as usize;
        self.entries.get(pos).map(|e| e.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&LogEntry> {
        if index <= self.meta.snapshot_index {
            return None;
        }
        let pos = (index - self.meta.snapshot_index - 1) as usize;
        self.entries.get(pos)
    }

    /// Returns up to `max_count` entries starting at `start_index` (inclusive).
    pub fn entries_from(&self, start_index: u64, max_count: usize) -> Vec<LogEntry> {
        if start_index <= self.meta.snapshot_index || max_count == 0 {
            return Vec::new();
        }
        let pos = (start_index - self.meta.snapshot_index - 1) as usize;
        if pos >= self.entries.len() {
            return Vec::new();
        }
        let end = (pos + max_count).min(self.entries.len());
        self.entries[pos..end].to_vec()
    }

    /// Finds the first index in the log whose term equals `target_term` (for fast AppendEntries backtracking).
    pub fn first_index_of_term(&self, target_term: u64) -> u64 {
        if target_term == 0 {
            return 1;
        }
        for entry in &self.entries {
            if entry.term == target_term {
                return entry.index;
            }
        }
        self.meta.snapshot_index + 1
    }

    /// Finds the last index in the log whose term equals `target_term`.
    pub fn last_index_of_term(&self, target_term: u64) -> Option<u64> {
        for entry in self.entries.iter().rev() {
            if entry.term == target_term {
                return Some(entry.index);
            }
        }
        if self.meta.snapshot_index > 0 && self.meta.snapshot_term == target_term {
            return Some(self.meta.snapshot_index);
        }
        None
    }

    /// Returns the highest log index > `commit_index` holding a `ConfigChange` entry, or 0 if none.
    pub fn last_config_change_index_after(&self, commit_index: u64) -> u64 {
        for entry in self.entries.iter().rev() {
            if entry.index <= commit_index {
                break;
            }
            if entry.kind == LogEntryKind::ConfigChange {
                return entry.index;
            }
        }
        0
    }

    /// Returns true if any uncommitted entry after `commit_index` is a `ConfigChange`.
    pub fn has_uncommitted_config_change(&self, commit_index: u64) -> bool {
        self.last_config_change_index_after(commit_index) > commit_index
    }

    /// Persists `(current_term, voted_for)` durably in `RedbKvStore` off the async worker thread.
    pub async fn persist_term_and_vote(
        &mut self,
        term: u64,
        voted_for: Option<u64>,
    ) -> Result<()> {
        if self.meta.current_term == term && self.meta.voted_for == voted_for {
            return Ok(());
        }
        let mut next_meta = self.meta.clone();
        next_meta.current_term = term;
        next_meta.voted_for = voted_for;

        let meta_kv = Arc::clone(&self.meta_kv);
        let key = meta_kv_key(self.group_id);
        let encoded = serde_json::to_vec(&next_meta)
            .map_err(|e| RustMqError::Kv(format!("failed to serialize Raft meta: {e}")))?;

        tokio::task::spawn_blocking(move || meta_kv.put(KvNamespace::MetaCluster, &key, &encoded))
            .await
            .map_err(|e| RustMqError::Kv(format!("persist Raft meta join error: {e}")))??;

        self.meta = next_meta;
        Ok(())
    }

    /// Appends a single new entry at `last_log_index() + 1` and fsyncs via `SegmentLog`.
    pub async fn append_entry(&mut self, entry: LogEntry) -> Result<()> {
        self.truncate_and_append(None, vec![entry]).await
    }

    /// Atomically truncates suffix entries starting at `truncate_from` (if any) and appends `new_entries`
    /// in a single durable `SegmentLog::append_batch` call.
    pub async fn truncate_and_append(
        &mut self,
        truncate_from: Option<u64>,
        new_entries: Vec<LogEntry>,
    ) -> Result<()> {
        if truncate_from.is_none() && new_entries.is_empty() {
            return Ok(());
        }

        // Validate truncation boundary and strict entry index contiguity BEFORE touching WAL.
        let kept_len = match truncate_from {
            Some(from_idx) => {
                if from_idx <= self.meta.snapshot_index {
                    0
                } else {
                    let keep = (from_idx - self.meta.snapshot_index - 1) as usize;
                    keep.min(self.entries.len())
                }
            }
            None => self.entries.len(),
        };
        let mut expected_next = self.meta.snapshot_index + kept_len as u64 + 1;
        for entry in &new_entries {
            if entry.index != expected_next {
                return Err(RustMqError::StorageCorrupt(format!(
                    "Raft log append index mismatch in group {}: expected {expected_next}, got {}",
                    self.group_id, entry.index
                )));
            }
            expected_next = expected_next.checked_add(1).ok_or_else(|| {
                RustMqError::StorageCorrupt(format!(
                    "Raft log index overflow in group {}",
                    self.group_id
                ))
            })?;
        }

        let mut records = Vec::with_capacity(new_entries.len() + usize::from(truncate_from.is_some()));
        if let Some(from_idx) = truncate_from {
            records.push(WalRecord::TruncateFrom {
                from_index: from_idx,
            }
            .encode());
        }
        for entry in &new_entries {
            records.push(WalRecord::Append(entry.clone()).encode());
        }

        let locations = self.wal.append_batch(records).await?;

        if truncate_from.is_some() && kept_len < self.entries.len() {
            self.entries.truncate(kept_len);
            self.entry_wal_offsets.truncate(kept_len);
        }

        let loc_offset = usize::from(truncate_from.is_some());
        for (i, entry) in new_entries.into_iter().enumerate() {
            self.entries.push(entry);
            self.entry_wal_offsets.push(locations[loc_offset + i].offset);
        }

        Ok(())
    }

    /// Installs or creates a durable snapshot at `(snapshot_index, snapshot_term)` with optional
    /// cluster membership peers (Metadata Group 0).
    pub async fn install_snapshot(
        &mut self,
        snapshot_index: u64,
        snapshot_term: u64,
        data: Vec<u8>,
    ) -> Result<()> {
        self.install_snapshot_with_peers(snapshot_index, snapshot_term, Vec::new(), data)
            .await
    }

    /// Crash-safe 3-step snapshot installation:
    /// 1. Stage immutable self-describing snapshot envelope under `raft/{group}/snap/{index}`
    ///    (never overwriting the previous active snapshot).
    /// 2. Append WAL `CompactTo` (+ `TruncateFrom` if divergent) and fsync.
    /// 3. Atomically commit `RaftMeta` and delete the superseded `snap/{old_index}` via `write_batch`.
    pub async fn install_snapshot_with_peers(
        &mut self,
        snapshot_index: u64,
        snapshot_term: u64,
        mut peers: Vec<PeerConfig>,
        data: Vec<u8>,
    ) -> Result<()> {
        if snapshot_index <= self.meta.snapshot_index {
            return Ok(());
        }
        normalize_peers(&mut peers);

        let old_snapshot_index = self.meta.snapshot_index;
        let mut next_meta = self.meta.clone();
        next_meta.snapshot_index = snapshot_index;
        next_meta.snapshot_term = snapshot_term;

        let suffix_matches = self.term_at(snapshot_index) == Some(snapshot_term);

        // Step 1: Stage self-describing snapshot bundle under per-index key so crash or concurrent
        // readers cannot observe mismatched (index, term, data).
        let envelope = encode_snapshot_envelope(&StoredSnapshot {
            index: snapshot_index,
            term: snapshot_term,
            peers,
            data,
        })?;
        let meta_kv_snap = Arc::clone(&self.meta_kv);
        let new_snap_key = snapshot_kv_key_at(self.group_id, snapshot_index);
        tokio::task::spawn_blocking(move || {
            meta_kv_snap.put(KvNamespace::MetaCluster, &new_snap_key, &envelope)
        })
        .await
        .map_err(|e| RustMqError::Kv(format!("persist snapshot payload join error: {e}")))??;

        // Step 2: Durably record compaction (and suffix discard if divergent) in WAL.
        let mut wal_records = vec![WalRecord::CompactTo {
            snapshot_index,
            snapshot_term,
        }
        .encode()];
        if !suffix_matches {
            wal_records.push(
                WalRecord::TruncateFrom {
                    from_index: snapshot_index + 1,
                }
                .encode(),
            );
        }
        let locs = self.wal.append_batch(wal_records).await?;
        let compact_offset = locs[0].offset;

        // Step 3: Atomically commit updated RaftMeta and reclaim the superseded snapshot key.
        let meta_kv = Arc::clone(&self.meta_kv);
        let meta_key = meta_kv_key(self.group_id);
        let meta_encoded = serde_json::to_vec(&next_meta)
            .map_err(|e| RustMqError::Kv(format!("failed to serialize Raft meta: {e}")))?;
        let old_snap_key = (old_snapshot_index > 0 && old_snapshot_index != snapshot_index)
            .then(|| snapshot_kv_key_at(self.group_id, old_snapshot_index));

        tokio::task::spawn_blocking(move || {
            let mut ops = Vec::with_capacity(2);
            ops.push(KvBatchOp::Put {
                namespace: KvNamespace::MetaCluster,
                key: meta_key,
                value: meta_encoded,
            });
            if let Some(old_key) = old_snap_key {
                ops.push(KvBatchOp::Delete {
                    namespace: KvNamespace::MetaCluster,
                    key: old_key,
                });
            }
            meta_kv.write_batch(&ops)
        })
        .await
        .map_err(|e| RustMqError::Kv(format!("install snapshot meta join error: {e}")))??;

        // Retain suffix entries only if the existing log matches `(snapshot_index, snapshot_term)`.
        if suffix_matches {
            let drop_count = (snapshot_index - self.meta.snapshot_index) as usize;
            if drop_count >= self.entries.len() {
                self.entries.clear();
                self.entry_wal_offsets.clear();
            } else {
                self.entries.drain(..drop_count);
                self.entry_wal_offsets.drain(..drop_count);
            }
        } else {
            self.entries.clear();
            self.entry_wal_offsets.clear();
        }

        self.meta = next_meta;

        // Reclaim sealed WAL segments strictly older than the earliest retained entry (or compaction marker).
        let min_keep_offset = self
            .entry_wal_offsets
            .first()
            .copied()
            .unwrap_or(compact_offset);
        let _ = self.wal.truncate_before(min_keep_offset).await;

        Ok(())
    }

    pub async fn load_snapshot(&self) -> Result<StoredSnapshot> {
        self.load_snapshot_owned().await
    }

    pub async fn load_snapshot_data(&self) -> Result<Vec<u8>> {
        Ok(self.load_snapshot_owned().await?.data)
    }

    /// Atomically loads the current self-describing snapshot `(index, term, peers, data)`.
    /// If a concurrent compaction superseded `hint_index`, reloads the latest committed snapshot
    /// from `RaftMeta` so callers never receive mismatched `(index, term)` and `data`.
    pub fn load_snapshot_owned(
        &self,
    ) -> impl std::future::Future<Output = Result<StoredSnapshot>> + Send + 'static {
        let meta_kv = Arc::clone(&self.meta_kv);
        let group_id = self.group_id;
        let hint_index = self.meta.snapshot_index;
        let hint_term = self.meta.snapshot_term;
        async move {
            tokio::task::spawn_blocking(move || {
                if hint_index == 0 {
                    return Ok(StoredSnapshot {
                        index: 0,
                        term: 0,
                        peers: Vec::new(),
                        data: Vec::new(),
                    });
                }
                let hint_key = snapshot_kv_key_at(group_id, hint_index);
                if let Some(raw) = meta_kv.get(KvNamespace::MetaCluster, &hint_key)? {
                    let snap = decode_snapshot_envelope(&raw)?;
                    if snap.index == hint_index && snap.term == hint_term {
                        return Ok(snap);
                    }
                }
                // Concurrent compaction may have pruned `hint_index`; load the latest committed snapshot.
                let meta_key = meta_kv_key(group_id);
                let meta: RaftMeta = match meta_kv.get(KvNamespace::MetaCluster, &meta_key)? {
                    Some(raw) => serde_json::from_slice(&raw).map_err(|e| {
                        RustMqError::StorageCorrupt(format!(
                            "corrupt Raft meta for group {group_id}: {e}"
                        ))
                    })?,
                    None => RaftMeta::default(),
                };
                if meta.snapshot_index == 0 {
                    return Ok(StoredSnapshot {
                        index: 0,
                        term: 0,
                        peers: Vec::new(),
                        data: Vec::new(),
                    });
                }
                let latest_key = snapshot_kv_key_at(group_id, meta.snapshot_index);
                let raw = meta_kv
                    .get(KvNamespace::MetaCluster, &latest_key)?
                    .ok_or_else(|| {
                        RustMqError::StorageCorrupt(format!(
                            "missing snapshot payload for group {group_id} at index {}",
                            meta.snapshot_index
                        ))
                    })?;
                let snap = decode_snapshot_envelope(&raw)?;
                if snap.index != meta.snapshot_index || snap.term != meta.snapshot_term {
                    return Err(RustMqError::StorageCorrupt(format!(
                        "snapshot envelope mismatch for group {group_id}: meta=({}, {}), envelope=({}, {})",
                        meta.snapshot_index, meta.snapshot_term, snap.index, snap.term
                    )));
                }
                Ok(snap)
            })
            .await
            .map_err(|e| RustMqError::Kv(format!("load snapshot join error: {e}")))?
        }
    }

    pub async fn sync(&self) -> Result<()> {
        self.wal.sync().await
    }

    pub async fn close(&self) -> Result<()> {
        self.wal.close().await
    }
}

pub const MEMBERSHIP_KV_KEY: &[u8] = b"raft/membership";
const MEMBERSHIP_INDEX_KV_KEY: &[u8] = b"raft/membership_index";

pub fn meta_kv_key(group_id: u32) -> Vec<u8> {
    format!("raft/{group_id}/meta").into_bytes()
}

pub fn snapshot_kv_key_at(group_id: u32, snapshot_index: u64) -> Vec<u8> {
    format!("raft/{group_id}/snap/{snapshot_index}").into_bytes()
}

/// Loads persisted active cluster membership (`Vec<PeerConfig>`) from `RedbKvStore` (`KvNamespace::MetaCluster`).
pub fn load_persisted_membership(meta_kv: &RedbKvStore) -> Result<Option<Vec<PeerConfig>>> {
    match meta_kv.get(KvNamespace::MetaCluster, MEMBERSHIP_KV_KEY)? {
        Some(raw) => {
            let mut peers: Vec<PeerConfig> = serde_json::from_slice(&raw).map_err(|e| {
                RustMqError::StorageCorrupt(format!("corrupt persisted Raft membership: {e}"))
            })?;
            normalize_peers(&mut peers);
            if peers.is_empty() {
                Ok(None)
            } else {
                Ok(Some(peers))
            }
        }
        None => Ok(None),
    }
}

/// Loads the committed metadata log index of the last persisted membership change (0 if none yet).
pub fn load_persisted_membership_index(meta_kv: &RedbKvStore) -> Result<u64> {
    match meta_kv.get(KvNamespace::MetaCluster, MEMBERSHIP_INDEX_KV_KEY)? {
        Some(raw) => {
            if raw.len() != 8 {
                return Err(RustMqError::StorageCorrupt(format!(
                    "corrupt persisted Raft membership index length: {}",
                    raw.len()
                )));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(&raw);
            Ok(u64::from_be_bytes(arr))
        }
        None => Ok(0),
    }
}

/// Persists active cluster membership (`Vec<PeerConfig>`) durably in `RedbKvStore` (`KvNamespace::MetaCluster`).
pub async fn persist_membership(
    meta_kv: Arc<RedbKvStore>,
    mut peers: Vec<PeerConfig>,
    applied_index: Option<u64>,
) -> Result<()> {
    normalize_peers(&mut peers);
    let encoded = serde_json::to_vec(&peers)
        .map_err(|e| RustMqError::Kv(format!("failed to serialize Raft membership: {e}")))?;

    tokio::task::spawn_blocking(move || {
        let mut ops = Vec::with_capacity(2);
        ops.push(KvBatchOp::Put {
            namespace: KvNamespace::MetaCluster,
            key: MEMBERSHIP_KV_KEY.to_vec(),
            value: encoded,
        });
        if let Some(idx) = applied_index {
            ops.push(KvBatchOp::Put {
                namespace: KvNamespace::MetaCluster,
                key: MEMBERSHIP_INDEX_KV_KEY.to_vec(),
                value: idx.to_be_bytes().to_vec(),
            });
        }
        meta_kv.write_batch(&ops)
    })
    .await
    .map_err(|e| RustMqError::Kv(format!("persist Raft membership join error: {e}")))?
}

pub fn normalize_peers(peers: &mut Vec<PeerConfig>) {
    peers.sort_by_key(|p| p.id);
    peers.dedup_by_key(|p| p.id);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustmq_config::StorageConfig;
    use rustmq_storage::RedbKvStore;
    use tempfile::tempdir;

    use super::*;

    #[tokio::test]
    async fn storage_persists_meta_entries_truncation_and_snapshot_across_restart() {
        let dir = tempdir().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-0");
        let storage_cfg = StorageConfig::default();

        {
            let mut st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            assert_eq!(st.current_term(), 0);
            assert_eq!(st.voted_for(), None);
            assert_eq!(st.last_log_index(), 0);

            st.persist_term_and_vote(3, Some(2)).await.unwrap();
            st.append_entry(LogEntry {
                index: 1,
                term: 1,
                kind: LogEntryKind::Normal,
                payload: b"a".to_vec(),
            })
            .await
            .unwrap();
            st.append_entry(LogEntry {
                index: 2,
                term: 1,
                kind: LogEntryKind::Normal,
                payload: b"b-old".to_vec(),
            })
            .await
            .unwrap();
            st.append_entry(LogEntry {
                index: 3,
                term: 1,
                kind: LogEntryKind::Normal,
                payload: b"c-old".to_vec(),
            })
            .await
            .unwrap();

            // Simulate conflicting suffix truncation from index 2 and replacing with term 3 entries.
            st.truncate_and_append(
                Some(2),
                vec![
                    LogEntry {
                        index: 2,
                        term: 3,
                        kind: LogEntryKind::Normal,
                        payload: b"b-new".to_vec(),
                    },
                    LogEntry {
                        index: 3,
                        term: 3,
                        kind: LogEntryKind::Normal,
                        payload: b"c-new".to_vec(),
                    },
                ],
            )
            .await
            .unwrap();
            st.close().await.unwrap();
        }

        // Reopen and verify exact state recovery.
        {
            let mut st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            assert_eq!(st.current_term(), 3);
            assert_eq!(st.voted_for(), Some(2));
            assert_eq!(st.last_log_index(), 3);
            assert_eq!(st.last_log_term(), 3);
            assert_eq!(st.entry_at(1).unwrap().payload, b"a");
            assert_eq!(st.entry_at(2).unwrap().payload, b"b-new");
            assert_eq!(st.entry_at(3).unwrap().payload, b"c-new");

            // Compact snapshot at index 2 (term 3), retaining entry 3.
            st.install_snapshot(2, 3, b"snap-state-2".to_vec())
                .await
                .unwrap();
            assert_eq!(st.snapshot_index(), 2);
            assert_eq!(st.snapshot_term(), 3);
            assert_eq!(st.term_at(2), Some(3));
            assert!(st.entry_at(2).is_none());
            assert_eq!(st.entry_at(3).unwrap().payload, b"c-new");
            assert_eq!(st.load_snapshot_data().await.unwrap(), b"snap-state-2");
            st.close().await.unwrap();
        }

        // Reopen after snapshot compaction and verify retention of index 3 and snapshot metadata.
        {
            let st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            assert_eq!(st.snapshot_index(), 2);
            assert_eq!(st.snapshot_term(), 3);
            assert_eq!(st.last_log_index(), 3);
            assert_eq!(st.entry_at(3).unwrap().payload, b"c-new");
            assert_eq!(st.load_snapshot_data().await.unwrap(), b"snap-state-2");
            st.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn divergent_snapshot_discards_stale_suffix_across_restart() {
        let dir = tempdir().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-7");
        let storage_cfg = StorageConfig::default();

        {
            let mut st =
                RaftGroupStorage::open(7, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            for idx in 1..=4 {
                st.append_entry(LogEntry {
                    index: idx,
                    term: 1,
                    kind: LogEntryKind::Normal,
                    payload: format!("stale-{idx}").into_bytes(),
                })
                .await
                .unwrap();
            }
            // Install a snapshot from a different leader term at index 2; stale entries 3 & 4 must be discarded.
            st.install_snapshot(2, 5, b"authoritative-snap".to_vec())
                .await
                .unwrap();
            assert_eq!(st.snapshot_index(), 2);
            assert_eq!(st.snapshot_term(), 5);
            assert_eq!(st.last_log_index(), 2);
            assert!(st.entry_at(3).is_none());
            st.close().await.unwrap();
        }

        // Reopen and confirm stale entries 3 & 4 do NOT reappear after WAL replay.
        {
            let st =
                RaftGroupStorage::open(7, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            assert_eq!(st.snapshot_index(), 2);
            assert_eq!(st.snapshot_term(), 5);
            assert_eq!(st.last_log_index(), 2);
            assert_eq!(st.last_log_term(), 5);
            assert!(st.entry_at(3).is_none());
            assert_eq!(st.load_snapshot_data().await.unwrap(), b"authoritative-snap");
            st.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn persisted_membership_roundtrip_and_normalization() {
        let dir = tempdir().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        assert!(load_persisted_membership(&meta_kv).unwrap().is_none());
        assert_eq!(load_persisted_membership_index(&meta_kv).unwrap(), 0);

        let peers = vec![
            PeerConfig {
                id: 3,
                addr: "127.0.0.1:19003".parse().unwrap(),
            },
            PeerConfig {
                id: 1,
                addr: "127.0.0.1:19001".parse().unwrap(),
            },
            PeerConfig {
                id: 2,
                addr: "127.0.0.1:19002".parse().unwrap(),
            },
        ];
        persist_membership(Arc::clone(&meta_kv), peers, Some(7))
            .await
            .unwrap();

        let loaded = load_persisted_membership(&meta_kv).unwrap().unwrap();
        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded[0].id, 1);
        assert_eq!(loaded[1].id, 2);
        assert_eq!(loaded[2].id, 3);
        assert_eq!(load_persisted_membership_index(&meta_kv).unwrap(), 7);
    }

    #[tokio::test]
    async fn reopen_succeeds_after_segment_deletion_leaves_stale_pre_compaction_entries() {
        let dir = tempdir().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-9");
        let storage_cfg = StorageConfig {
            segment_size: rustmq_common::ByteSize(64 * 1024),
            ..Default::default()
        };

        {
            let mut st =
                RaftGroupStorage::open(9, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            // Fill > 1 full 64KiB WAL segment so segment 0 holds entries 1..~30 and segment 1 holds ~31..=45.
            for idx in 1..=45u64 {
                st.append_entry(LogEntry {
                    index: idx,
                    term: 1,
                    kind: LogEntryKind::Normal,
                    payload: vec![b'x'; 2048],
                })
                .await
                .unwrap();
            }
            // Divergent snapshot at index 25 appends CompactTo(25) + TruncateFrom(26) into segment 1
            // and deletes segment 0, leaving stale Append(31..=45) at the head of segment 1.
            st.install_snapshot(25, 5, b"snap-25".to_vec())
                .await
                .unwrap();
            st.append_entry(LogEntry {
                index: 26,
                term: 5,
                kind: LogEntryKind::Normal,
                payload: b"fresh-26".to_vec(),
            })
            .await
            .unwrap();
            st.close().await.unwrap();
        }

        // Reopening must ignore stale pre-truncation entries at the head of segment 1 and recover entry 26.
        let st = RaftGroupStorage::open(9, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        assert_eq!(st.snapshot_index(), 25);
        assert_eq!(st.snapshot_term(), 5);
        assert_eq!(st.last_log_index(), 26);
        assert_eq!(st.entry_at(26).unwrap().payload, b"fresh-26");
        st.close().await.unwrap();
    }

    #[tokio::test]
    async fn truncate_and_append_rejects_non_contiguous_indices_before_writing_wal() {
        let dir = tempdir().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-10");
        let storage_cfg = StorageConfig::default();

        {
            let mut st =
                RaftGroupStorage::open(10, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            st.append_entry(LogEntry {
                index: 1,
                term: 1,
                kind: LogEntryKind::Normal,
                payload: b"ok-1".to_vec(),
            })
            .await
            .unwrap();

            // Gap: index 3 instead of 2 must fail BEFORE writing WAL!
            let err = st
                .truncate_and_append(
                    None,
                    vec![LogEntry {
                        index: 3,
                        term: 1,
                        kind: LogEntryKind::Normal,
                        payload: b"gap-3".to_vec(),
                    }],
                )
                .await;
            assert!(err.is_err());
            st.close().await.unwrap();
        }

        // Reopen must succeed cleanly with only entry 1 (no corrupted WAL tail).
        let st = RaftGroupStorage::open(10, &wal_dir, &storage_cfg, Arc::clone(&meta_kv))
            .expect("WAL must not be corrupted by rejected non-contiguous append");
        assert_eq!(st.last_log_index(), 1);
        assert_eq!(st.entry_at(1).unwrap().payload, b"ok-1");
        st.close().await.unwrap();
    }
}
