use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static NEXT_STREAM_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex as SyncMutex;
use rustmq_common::{Result, RustMqError, now_millis};
use rustmq_config::FlushPolicy;
use rustmq_storage::{FixedIndexLog, SegmentLog, SegmentLogConfig};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::types::BasicProperties;

const STREAM_RECORD_VERSION: u8 = 1;
const STREAM_INDEX_ENTRY_SIZE: usize = 16;
const STREAM_INDEX_ENTRIES_PER_SEGMENT: u64 = 65_536;

/// Offset selector used by both AMQP 0-9-1 (`x-stream-offset`) and RabbitMQ Stream (port 5552).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamOffsetSpec {
    /// Start at the earliest retained offset in the stream.
    First,
    /// Start at the last committed offset (or `First` if empty).
    Last,
    /// Start at the next offset to be published (tailing only new messages).
    Next,
    /// Start at an explicit logical stream offset.
    Offset(u64),
    /// Start at the first message whose publish timestamp (milliseconds since epoch) >= value.
    Timestamp(i64),
}

/// Public message entry returned by non-destructive stream reads.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamEntry {
    pub offset: u64,
    pub timestamp_ms: u64,
    pub properties: BasicProperties,
    pub body: Bytes,
}

/// Internal record including AMQP routing metadata so AMQP 0-9-1 stream consumers receive
/// the original `exchange` and `routing_key` on `Basic.Deliver`.
#[derive(Debug, Clone)]
pub(crate) struct StreamRecord {
    pub entry: StreamEntry,
    pub exchange: String,
    pub routing_key: String,
}

/// Metadata snapshot of a stream queue's retained log boundaries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamInfo {
    pub vhost: String,
    pub name: String,
    pub first_offset: u64,
    pub next_offset: u64,
    pub total_bytes: u64,
}

/// Removes a tombstoned stream directory ONLY when the very last `Arc<StreamQueueLog>`
/// drops and after `log` / `index` file handles declared before it have been released.
struct StreamDirCleanup(SyncMutex<Option<PathBuf>>);

impl Drop for StreamDirCleanup {
    fn drop(&mut self) {
        if let Some(dir) = self.0.get_mut().take() {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

/// Dedicated per-stream non-destructive append-only log backed by `SegmentLog` + `FixedIndexLog<16>`.
///
/// Each 16-byte index slot stores `(log_offset: u64 BE, timestamp_ms: u64 BE)`, enabling
/// O(1) offset lookup and O(log N) binary search by timestamp without scanning message payloads.
pub(crate) struct StreamQueueLog {
    instance_id: u64,
    vhost: String,
    name: String,
    dir: PathBuf,
    flush_policy: FlushPolicy,
    log: SegmentLog,
    index: FixedIndexLog<STREAM_INDEX_ENTRY_SIZE>,
    /// Guards log+index appends and stores the last written timestamp so index timestamps
    /// remain monotonically non-decreasing for binary search (`StreamOffsetSpec::Timestamp`).
    write_lock: AsyncMutex<u64>,
    /// Serializes named-publisher sequence deduplication + append + KV commit on this stream.
    pub_dedup_lock: AsyncMutex<()>,
    notify: Arc<Notify>,
    deleted: AtomicBool,
    /// Declared LAST so `log` and `index` drop before recursive directory cleanup runs.
    tombstone_cleanup: StreamDirCleanup,
}

impl StreamQueueLog {
    pub(crate) fn open(
        streams_root: &Path,
        vhost: &str,
        name: &str,
        log_cfg: SegmentLogConfig,
    ) -> Result<Self> {
        let dir = stream_dir_for(streams_root, vhost, name);
        fs::create_dir_all(&dir)?;
        let flush_policy = log_cfg.flush_policy;
        let log = SegmentLog::open(dir.join("log"), log_cfg)?;
        let index = FixedIndexLog::<STREAM_INDEX_ENTRY_SIZE>::open(
            dir.join("index"),
            STREAM_INDEX_ENTRIES_PER_SEGMENT,
        )?;
        let last_ts = if index.next_index() > index.min_index() {
            index
                .read(index.next_index() - 1)
                .map(|raw| decode_index_entry(&raw).1)
                .unwrap_or(0)
        } else {
            0
        };
        Ok(Self {
            instance_id: NEXT_STREAM_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            vhost: vhost.to_owned(),
            name: name.to_owned(),
            dir,
            flush_policy,
            log,
            index,
            write_lock: AsyncMutex::new(last_ts),
            pub_dedup_lock: AsyncMutex::new(()),
            notify: Arc::new(Notify::new()),
            deleted: AtomicBool::new(false),
            tombstone_cleanup: StreamDirCleanup(SyncMutex::new(None)),
        })
    }

    pub(crate) fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub(crate) fn is_deleted(&self) -> bool {
        self.deleted.load(Ordering::Acquire)
    }

    /// Marks this stream instance as deleted, records the renamed tombstone directory for
    /// deferred cleanup once all in-flight readers/writers release their `Arc`, and wakes waiters.
    pub(crate) fn mark_deleted(&self, tombstone_dir: Option<PathBuf>) {
        self.deleted.store(true, Ordering::Release);
        if let Some(dir) = tombstone_dir {
            *self.tombstone_cleanup.0.lock() = Some(dir);
        }
        self.notify.notify_waiters();
    }

    pub(crate) fn pub_dedup_lock(&self) -> &AsyncMutex<()> {
        &self.pub_dedup_lock
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn notify_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    pub(crate) fn first_offset(&self) -> u64 {
        self.index.min_index()
    }

    pub(crate) fn next_offset(&self) -> u64 {
        self.index.next_index()
    }

    pub(crate) fn info(&self) -> StreamInfo {
        StreamInfo {
            vhost: self.vhost.clone(),
            name: self.name.clone(),
            first_offset: self.first_offset(),
            next_offset: self.next_offset(),
            total_bytes: self
                .log
                .committed_offset()
                .saturating_sub(self.log.min_offset()),
        }
    }

    /// Append a message non-destructively to the stream and return its assigned monotonic offset.
    pub(crate) async fn append(
        &self,
        exchange: &str,
        routing_key: &str,
        properties: &BasicProperties,
        body: &Bytes,
    ) -> Result<u64> {
        let encoded = encode_stream_record(exchange, routing_key, properties, body)?;

        // Serialize log + index appends so logical stream offsets match physical log order,
        // and capture timestamp AFTER acquiring the lock so timestamps stay monotonic.
        let mut last_ts = self.write_lock.lock().await;
        if self.deleted.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown(format!(
                "stream queue '{}/{}' has been deleted",
                self.vhost, self.name
            )));
        }
        let timestamp_ms = now_millis().max(*last_ts);
        let loc = self.log.append(encoded).await?;
        let idx_entry = encode_index_entry(loc.offset, timestamp_ms);
        let offset = self.index.append(&idx_entry)?;
        *last_ts = timestamp_ms;
        if matches!(self.flush_policy, FlushPolicy::Sync | FlushPolicy::GroupCommit) {
            self.index.sync()?;
        }
        drop(last_ts);

        self.notify.notify_waiters();
        Ok(offset)
    }

    /// Resolve a `StreamOffsetSpec` into a concrete logical stream offset.
    pub(crate) fn resolve_offset(&self, spec: StreamOffsetSpec) -> Result<u64> {
        let first = self.first_offset();
        let next = self.next_offset();
        match spec {
            StreamOffsetSpec::First => Ok(first),
            StreamOffsetSpec::Next => Ok(next),
            StreamOffsetSpec::Last => {
                if next > first {
                    Ok(next - 1)
                } else {
                    Ok(first)
                }
            }
            StreamOffsetSpec::Offset(off) => Ok(off.max(first)),
            StreamOffsetSpec::Timestamp(ts_ms) => {
                if next <= first {
                    return Ok(first);
                }
                let target = u64::try_from(ts_ms).unwrap_or(0);
                // Binary search over [first, next) for first entry with timestamp_ms >= target.
                let mut lo = first;
                let mut hi = next;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let raw = self.index.read(mid)?;
                    let (_, entry_ts) = decode_index_entry(&raw);
                    if entry_ts < target {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                Ok(lo)
            }
        }
    }

    /// Read up to `max_count` records starting at `start_offset` without mutating or deleting them.
    pub(crate) fn read_records(
        &self,
        start_offset: u64,
        max_count: usize,
    ) -> Result<Vec<StreamRecord>> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let first = self.first_offset();
        let next = self.next_offset();
        let effective_start = start_offset.max(first);
        if effective_start >= next {
            return Ok(Vec::new());
        }

        let raw_entries = self.index.read_batch(effective_start, max_count)?;
        let mut out = Vec::with_capacity(raw_entries.len());
        for (i, raw_idx) in raw_entries.iter().enumerate() {
            let offset = effective_start + i as u64;
            let (log_offset, timestamp_ms) = decode_index_entry(raw_idx);
            let rec = self.log.read_at(log_offset)?;
            let (exchange, routing_key, properties, body) = decode_stream_record(rec.payload)?;
            out.push(StreamRecord {
                entry: StreamEntry {
                    offset,
                    timestamp_ms,
                    properties,
                    body,
                },
                exchange,
                routing_key,
            });
        }
        Ok(out)
    }

    pub(crate) fn read_batch(
        &self,
        start_offset: u64,
        max_count: usize,
    ) -> Result<Vec<StreamEntry>> {
        let records = self.read_records(start_offset, max_count)?;
        Ok(records.into_iter().map(|r| r.entry).collect())
    }

    pub(crate) async fn close(&self) -> Result<()> {
        let _guard = self.write_lock.lock().await;
        let _ = self.index.sync();
        self.log.close().await
    }
}

pub(crate) fn stream_dir_for(streams_root: &Path, vhost: &str, name: &str) -> PathBuf {
    let mut hash_input = Vec::with_capacity(vhost.len() + 1 + name.len());
    hash_input.extend_from_slice(vhost.as_bytes());
    hash_input.push(0);
    hash_input.extend_from_slice(name.as_bytes());
    let h = fnv1a_64(&hash_input);
    let safe_vh = sanitize_component(vhost);
    let safe_name = sanitize_component(name);
    streams_root.join(format!("{safe_vh}__{safe_name}__{h:016x}"))
}

fn sanitize_component(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .take(32)
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "root".into()
    } else {
        cleaned
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut hash = OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn encode_index_entry(log_offset: u64, timestamp_ms: u64) -> [u8; STREAM_INDEX_ENTRY_SIZE] {
    let mut buf = [0u8; STREAM_INDEX_ENTRY_SIZE];
    buf[0..8].copy_from_slice(&log_offset.to_be_bytes());
    buf[8..16].copy_from_slice(&timestamp_ms.to_be_bytes());
    buf
}

fn decode_index_entry(buf: &[u8; STREAM_INDEX_ENTRY_SIZE]) -> (u64, u64) {
    let log_offset = u64::from_be_bytes([
        buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
    ]);
    let timestamp_ms = u64::from_be_bytes([
        buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
    ]);
    (log_offset, timestamp_ms)
}

fn encode_stream_record(
    exchange: &str,
    routing_key: &str,
    props: &BasicProperties,
    body: &[u8],
) -> Result<Bytes> {
    let ex_bytes = exchange.as_bytes();
    let rk_bytes = routing_key.as_bytes();
    let ex_len = u16::try_from(ex_bytes.len())
        .map_err(|_| RustMqError::Protocol("stream exchange name exceeds u16 length".into()))?;
    let rk_len = u16::try_from(rk_bytes.len())
        .map_err(|_| RustMqError::Protocol("stream routing key exceeds u16 length".into()))?;
    let props_json = serde_json::to_vec(props)
        .map_err(|e| RustMqError::StorageCorrupt(format!("failed to serialize stream properties: {e}")))?;
    let props_len = u32::try_from(props_json.len())
        .map_err(|_| RustMqError::Protocol("stream message properties exceed u32 length".into()))?;

    let mut buf = BytesMut::with_capacity(
        1 + 2 + 2 + 4 + ex_bytes.len() + rk_bytes.len() + props_json.len() + body.len(),
    );
    buf.put_u8(STREAM_RECORD_VERSION);
    buf.put_u16(ex_len);
    buf.put_u16(rk_len);
    buf.put_u32(props_len);
    buf.put_slice(ex_bytes);
    buf.put_slice(rk_bytes);
    buf.put_slice(&props_json);
    buf.put_slice(body);
    Ok(buf.freeze())
}

fn decode_stream_record(raw: Bytes) -> Result<(String, String, BasicProperties, Bytes)> {
    if raw.len() < 9 {
        return Err(RustMqError::StorageCorrupt(
            "truncated stream record header".into(),
        ));
    }
    if raw[0] != STREAM_RECORD_VERSION {
        return Err(RustMqError::StorageCorrupt(format!(
            "unsupported stream record version {}",
            raw[0]
        )));
    }
    let ex_len = u16::from_be_bytes([raw[1], raw[2]]) as usize;
    let rk_len = u16::from_be_bytes([raw[3], raw[4]]) as usize;
    let props_len = u32::from_be_bytes([raw[5], raw[6], raw[7], raw[8]]) as usize;

    let mut pos = 9usize;
    let ex_end = pos.saturating_add(ex_len);
    let rk_end = ex_end.saturating_add(rk_len);
    let props_end = rk_end.saturating_add(props_len);
    if props_end > raw.len() {
        return Err(RustMqError::StorageCorrupt(
            "stream record field lengths exceed payload size".into(),
        ));
    }

    let exchange = String::from_utf8_lossy(&raw[pos..ex_end]).into_owned();
    pos = ex_end;
    let routing_key = String::from_utf8_lossy(&raw[pos..rk_end]).into_owned();
    let props: BasicProperties = serde_json::from_slice(&raw[rk_end..props_end])
        .map_err(|e| RustMqError::StorageCorrupt(format!("corrupt stream properties JSON: {e}")))?;
    let body = raw.slice(props_end..);
    Ok((exchange, routing_key, props, body))
}
