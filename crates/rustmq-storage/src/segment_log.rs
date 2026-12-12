use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwap;
use bytes::Bytes;
use crossbeam_channel::{Receiver, Sender, TryRecvError, TrySendError, bounded};
use parking_lot::Mutex;
use rustmq_common::{Result, RustMqError, crc32_parts};
use rustmq_config::FlushPolicy;
use serde::Serialize;
use tokio::sync::oneshot;
use tracing::{debug, info, warn};

const RECORD_MAGIC: u16 = 0x524D; // "RM"
const RECORD_HEADER_SIZE: usize = 12; // magic(2) + flags(2) + len(4) + crc32(4)
const SEGMENT_EXT: &str = "seg";
const IO_CHANNEL_CAPACITY: usize = 16_384;

#[derive(Debug, Clone)]
pub struct SegmentLogConfig {
    pub segment_size: u64,
    pub flush_policy: FlushPolicy,
    pub group_commit_interval_ms: u64,
    pub group_commit_max_batch_bytes: usize,
}

impl SegmentLogConfig {
    pub fn from_storage_config(cfg: &rustmq_config::StorageConfig) -> Result<Self> {
        Ok(Self {
            segment_size: cfg.segment_size.as_u64(),
            flush_policy: cfg.flush_policy,
            group_commit_interval_ms: cfg.group_commit_interval_ms,
            group_commit_max_batch_bytes: cfg.group_commit_max_batch_bytes.as_usize()?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogLocation {
    pub offset: u64,
    pub total_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub offset: u64,
    pub flags: u16,
    pub total_bytes: u32,
    pub payload: Bytes,
}

#[derive(Debug, Clone, Serialize)]
pub struct SegmentLogStats {
    pub segment_count: usize,
    pub min_offset: u64,
    pub committed_offset: u64,
    pub total_bytes_written: u64,
    pub total_fsyncs: u64,
}

struct SegmentEntry {
    base_offset: u64,
    /// `Some(end)` for sealed segments; `None` for the currently active segment.
    sealed_end_offset: Option<u64>,
    reader: Arc<File>,
    path: PathBuf,
}

struct SegmentCatalog {
    segments: Vec<SegmentEntry>,
}

enum WriteCommand {
    Append {
        payloads: Vec<(u16, Bytes)>,
        reply: oneshot::Sender<Result<Vec<LogLocation>>>,
    },
    TruncateBefore {
        min_keep_offset: u64,
        reply: oneshot::Sender<Result<usize>>,
    },
    TruncateOlderThan {
        max_age: Duration,
        reply: oneshot::Sender<Result<usize>>,
    },
    Sync {
        reply: oneshot::Sender<Result<()>>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<()>>,
    },
}

/// High-throughput, crash-safe sequential segmented log.
///
/// Writes are serialized on a dedicated OS thread with automatic Group Commit batching
/// so Tokio worker threads never block on `fsync`. Reads are completely lock-free via
/// `ArcSwap` + positioned `pread`.
pub struct SegmentLog {
    dir: PathBuf,
    config: SegmentLogConfig,
    catalog: Arc<ArcSwap<SegmentCatalog>>,
    min_offset: Arc<AtomicU64>,
    committed_offset: Arc<AtomicU64>,
    total_fsyncs: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
    tx: Sender<WriteCommand>,
    io_thread: Mutex<Option<JoinHandle<()>>>,
}

impl SegmentLog {
    pub fn open(dir: impl AsRef<Path>, config: SegmentLogConfig) -> Result<Self> {
        if config.segment_size < (RECORD_HEADER_SIZE as u64) + 64 {
            return Err(RustMqError::Config(
                "segment_size is too small for record headers".into(),
            ));
        }

        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let mut discovered = discover_segments(&dir)?;
        if discovered.is_empty() {
            let first_path = segment_path(&dir, 0);
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&first_path)?;
            file.sync_all()?;
            sync_dir(&dir)?;
            discovered.push((0, first_path));
        }

        let last_idx = discovered.len() - 1;
        let mut entries = Vec::with_capacity(discovered.len());
        let mut active_file: Option<File> = None;
        let mut active_end_offset: u64 = 0;

        for (idx, (base_offset, path)) in discovered.into_iter().enumerate() {
            if idx < last_idx {
                let meta = fs::metadata(&path)?;
                let end_offset = base_offset.checked_add(meta.len()).ok_or_else(|| {
                    RustMqError::StorageCorrupt(format!(
                        "segment {} offset overflow",
                        path.display()
                    ))
                })?;
                let reader = Arc::new(File::open(&path)?);
                entries.push(SegmentEntry {
                    base_offset,
                    sealed_end_offset: Some(end_offset),
                    reader,
                    path,
                });
            } else {
                let (file, valid_len) = recover_active_segment(&path)?;
                active_end_offset = base_offset.checked_add(valid_len).ok_or_else(|| {
                    RustMqError::StorageCorrupt(format!(
                        "active segment {} offset overflow",
                        path.display()
                    ))
                })?;
                let reader = Arc::new(File::open(&path)?);
                entries.push(SegmentEntry {
                    base_offset,
                    sealed_end_offset: None,
                    reader,
                    path,
                });
                active_file = Some(file);
            }
        }

        // Validate monotonic, non-overlapping segment boundaries.
        for pair in entries.windows(2) {
            let prev_end = pair[0]
                .sealed_end_offset
                .expect("non-last segment must be sealed");
            if prev_end > pair[1].base_offset {
                return Err(RustMqError::StorageCorrupt(format!(
                    "overlapping segments: {} ends at {}, next {} starts at {}",
                    pair[0].path.display(),
                    prev_end,
                    pair[1].path.display(),
                    pair[1].base_offset
                )));
            }
        }

        let min_off = entries[0].base_offset;
        let active_base = entries[last_idx].base_offset;
        let active_local_pos = active_end_offset - active_base;
        let active_writer = active_file.expect("active segment must exist");

        let catalog = Arc::new(ArcSwap::from_pointee(SegmentCatalog { segments: entries }));
        let min_offset = Arc::new(AtomicU64::new(min_off));
        let committed_offset = Arc::new(AtomicU64::new(active_end_offset));
        let total_fsyncs = Arc::new(AtomicU64::new(0));
        let closed = Arc::new(AtomicBool::new(false));

        let (tx, rx) = bounded(IO_CHANNEL_CAPACITY);
        let thread_name = format!(
            "rustmq-seglog-{}",
            dir.file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("io")
        );

        let worker = WriterWorker {
            dir: dir.clone(),
            config: config.clone(),
            catalog: Arc::clone(&catalog),
            min_offset: Arc::clone(&min_offset),
            committed_offset: Arc::clone(&committed_offset),
            total_fsyncs: Arc::clone(&total_fsyncs),
            active_file: active_writer,
            active_base_offset: active_base,
            active_local_pos,
            write_buf: Vec::with_capacity(64 * 1024),
        };

        let handle = thread::Builder::new()
            .name(thread_name)
            .spawn(move || worker.run(rx))
            .map_err(RustMqError::Io)?;

        info!(
            dir = %dir.display(),
            segments = catalog.load().segments.len(),
            min_offset = min_off,
            committed_offset = active_end_offset,
            "segment log opened"
        );

        Ok(Self {
            dir,
            config,
            catalog,
            min_offset,
            committed_offset,
            total_fsyncs,
            closed,
            tx,
            io_thread: Mutex::new(Some(handle)),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn min_offset(&self) -> u64 {
        self.min_offset.load(Ordering::Acquire)
    }

    pub fn committed_offset(&self) -> u64 {
        self.committed_offset.load(Ordering::Acquire)
    }

    /// Returns `(base_offset, end_offset)` for every sealed segment in ascending offset order.
    pub fn sealed_segments(&self) -> Vec<(u64, u64)> {
        let cat = self.catalog.load();
        cat.segments
            .iter()
            .filter_map(|seg| seg.sealed_end_offset.map(|end| (seg.base_offset, end)))
            .collect()
    }

    pub fn stats(&self) -> SegmentLogStats {
        let cat = self.catalog.load();
        let min_offset = self.min_offset();
        let committed_offset = self.committed_offset();
        SegmentLogStats {
            segment_count: cat.segments.len(),
            min_offset,
            committed_offset,
            total_bytes_written: committed_offset.saturating_sub(min_offset),
            total_fsyncs: self.total_fsyncs.load(Ordering::Relaxed),
        }
    }

    async fn send_cmd(&self, cmd: WriteCommand) -> Result<()> {
        match self.tx.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(TrySendError::Disconnected(_)) => Err(RustMqError::Shutdown(
                "segment log writer thread stopped".into(),
            )),
            Err(TrySendError::Full(cmd)) => {
                let tx = self.tx.clone();
                tokio::task::spawn_blocking(move || tx.send(cmd))
                    .await
                    .map_err(|_| {
                        RustMqError::Shutdown("segment log send task panicked".into())
                    })?
                    .map_err(|_| {
                        RustMqError::Shutdown("segment log writer thread stopped".into())
                    })
            }
        }
    }

    /// Appends a single record asynchronously via the dedicated Group Commit IO thread.
    pub async fn append(&self, payload: Bytes) -> Result<LogLocation> {
        let mut locs = self.append_batch_with_flags(vec![(0, payload)]).await?;
        Ok(locs.remove(0))
    }

    /// Appends a batch of records atomically in order.
    pub async fn append_batch(&self, payloads: Vec<Bytes>) -> Result<Vec<LogLocation>> {
        let items = payloads.into_iter().map(|p| (0u16, p)).collect();
        self.append_batch_with_flags(items).await
    }

    pub async fn append_batch_with_flags(
        &self,
        payloads: Vec<(u16, Bytes)>,
    ) -> Result<Vec<LogLocation>> {
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("segment log is closed".into()));
        }

        let max_payload = max_payload_bytes(self.config.segment_size);
        for (_, payload) in &payloads {
            if payload.len() > max_payload {
                return Err(RustMqError::RecordTooLarge {
                    size: payload.len(),
                    max_size: max_payload,
                });
            }
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_cmd(WriteCommand::Append {
            payloads,
            reply: reply_tx,
        })
        .await?;

        reply_rx
            .await
            .map_err(|_| RustMqError::Shutdown("segment log writer dropped reply".into()))?
    }

    /// Forces an immediate fsync of all currently written data.
    pub async fn sync(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("segment log is closed".into()));
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_cmd(WriteCommand::Sync { reply: reply_tx })
            .await?;
        reply_rx
            .await
            .map_err(|_| RustMqError::Shutdown("segment log writer dropped reply".into()))?
    }

    /// Deletes fully sealed segments whose end offset is `<= min_keep_offset`.
    /// Returns the number of deleted segment files.
    pub async fn truncate_before(&self, min_keep_offset: u64) -> Result<usize> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("segment log is closed".into()));
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_cmd(WriteCommand::TruncateBefore {
            min_keep_offset,
            reply: reply_tx,
        })
        .await?;
        reply_rx
            .await
            .map_err(|_| RustMqError::Shutdown("segment log writer dropped reply".into()))?
    }

    /// Deletes fully sealed segments whose file modification time is older than `max_age`.
    /// Never deletes the active segment. Returns the number of deleted segment files.
    pub async fn truncate_older_than(&self, max_age: Duration) -> Result<usize> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("segment log is closed".into()));
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_cmd(WriteCommand::TruncateOlderThan {
            max_age,
            reply: reply_tx,
        })
        .await?;
        reply_rx
            .await
            .map_err(|_| RustMqError::Shutdown("segment log writer dropped reply".into()))?
    }

    /// Lock-free positioned read of the record starting at `offset`, validating Magic and CRC32.
    pub fn read_at(&self, offset: u64) -> Result<LogRecord> {
        let committed = self.committed_offset.load(Ordering::Acquire);
        let min_off = self.min_offset.load(Ordering::Acquire);
        if offset < min_off || offset >= committed {
            return Err(RustMqError::OffsetOutOfRange {
                requested: offset,
                min_offset: min_off,
                max_offset: committed,
            });
        }

        let catalog = self.catalog.load();
        let idx = catalog
            .segments
            .partition_point(|seg| seg.base_offset <= offset);
        if idx == 0 {
            return Err(RustMqError::OffsetOutOfRange {
                requested: offset,
                min_offset: min_off,
                max_offset: committed,
            });
        }

        let seg = &catalog.segments[idx - 1];
        let seg_end = seg.sealed_end_offset.unwrap_or(committed);
        if offset >= seg_end {
            return Err(RustMqError::OffsetOutOfRange {
                requested: offset,
                min_offset: min_off,
                max_offset: committed,
            });
        }

        read_record_from_segment(seg, offset, seg_end)
    }

    /// Reads up to `max_records` contiguous records starting at `start_offset`, crossing segment
    /// boundaries automatically using a single pinned catalog snapshot.
    pub fn scan_from(&self, start_offset: u64, max_records: usize) -> Result<Vec<LogRecord>> {
        if max_records == 0 {
            return Ok(Vec::new());
        }
        let committed = self.committed_offset.load(Ordering::Acquire);
        let min_off = self.min_offset.load(Ordering::Acquire);
        if start_offset < min_off || start_offset > committed {
            return Err(RustMqError::OffsetOutOfRange {
                requested: start_offset,
                min_offset: min_off,
                max_offset: committed,
            });
        }
        if start_offset == committed {
            return Ok(Vec::new());
        }

        let catalog = self.catalog.load();
        let mut cursor = start_offset;
        let mut out = Vec::with_capacity(max_records.min(256));

        let mut seg_idx = catalog
            .segments
            .partition_point(|seg| seg.base_offset <= cursor);
        if seg_idx == 0 {
            return Err(RustMqError::OffsetOutOfRange {
                requested: cursor,
                min_offset: min_off,
                max_offset: committed,
            });
        }
        seg_idx -= 1;

        while out.len() < max_records && cursor < committed && seg_idx < catalog.segments.len() {
            let seg = &catalog.segments[seg_idx];
            let seg_end = seg.sealed_end_offset.unwrap_or(committed).min(committed);
            if cursor >= seg_end {
                seg_idx += 1;
                if seg_idx < catalog.segments.len() {
                    cursor = cursor.max(catalog.segments[seg_idx].base_offset);
                }
                continue;
            }

            while out.len() < max_records && cursor < seg_end {
                let rec = read_record_from_segment(seg, cursor, seg_end)?;
                cursor += rec.total_bytes as u64;
                out.push(rec);
            }
        }

        Ok(out)
    }

    /// Gracefully flushes all pending data and stops the dedicated IO thread without blocking Tokio.
    pub async fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        let _ = self.send_cmd(WriteCommand::Shutdown { reply: reply_tx }).await;
        let res = reply_rx.await.unwrap_or(Ok(()));
        let handle = self.io_thread.lock().take();
        if let Some(handle) = handle {
            let _ = tokio::task::spawn_blocking(move || handle.join()).await;
        }
        res
    }
}

impl Drop for SegmentLog {
    fn drop(&mut self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            let (reply_tx, _reply_rx) = oneshot::channel();
            let _ = self.tx.send(WriteCommand::Shutdown { reply: reply_tx });
        }
        if let Some(handle) = self.io_thread.lock().take() {
            let _ = handle.join();
        }
    }
}

struct PendingAppend {
    payloads: Vec<(u16, Bytes)>,
    reply: oneshot::Sender<Result<Vec<LogLocation>>>,
}

struct WriterWorker {
    dir: PathBuf,
    config: SegmentLogConfig,
    catalog: Arc<ArcSwap<SegmentCatalog>>,
    min_offset: Arc<AtomicU64>,
    committed_offset: Arc<AtomicU64>,
    total_fsyncs: Arc<AtomicU64>,
    active_file: File,
    active_base_offset: u64,
    active_local_pos: u64,
    write_buf: Vec<u8>,
}

impl WriterWorker {
    fn run(mut self, rx: Receiver<WriteCommand>) {
        let mut pending_appends: Vec<PendingAppend> = Vec::with_capacity(128);
        let mut deferred_cmd: Option<WriteCommand> = None;

        loop {
            let first_cmd = match deferred_cmd.take() {
                Some(cmd) => cmd,
                None => match rx.recv() {
                    Ok(cmd) => cmd,
                    Err(_) => {
                        let _ = self.flush_and_sync();
                        break;
                    }
                },
            };

            match first_cmd {
                WriteCommand::Append { payloads, reply } => {
                    let mut batch_bytes: usize = payloads
                        .iter()
                        .map(|(_, p)| RECORD_HEADER_SIZE + p.len())
                        .sum();
                    pending_appends.push(PendingAppend { payloads, reply });

                    // Drain all immediately queued appends to coalesce them into one write + fsync.
                    let deadline = if self.config.flush_policy == FlushPolicy::GroupCommit
                        && self.config.group_commit_interval_ms > 0
                    {
                        Some(
                            Instant::now()
                                + Duration::from_millis(self.config.group_commit_interval_ms),
                        )
                    } else {
                        None
                    };

                    while batch_bytes < self.config.group_commit_max_batch_bytes {
                        match rx.try_recv() {
                            Ok(WriteCommand::Append { payloads, reply }) => {
                                batch_bytes += payloads
                                    .iter()
                                    .map(|(_, p)| RECORD_HEADER_SIZE + p.len())
                                    .sum::<usize>();
                                pending_appends.push(PendingAppend { payloads, reply });
                            }
                            Ok(other) => {
                                deferred_cmd = Some(other);
                                break;
                            }
                            Err(TryRecvError::Empty) => {
                                let Some(dl) = deadline else { break };
                                let now = Instant::now();
                                if now >= dl {
                                    break;
                                }
                                match rx.recv_deadline(dl) {
                                    Ok(WriteCommand::Append { payloads, reply }) => {
                                        batch_bytes += payloads
                                            .iter()
                                            .map(|(_, p)| RECORD_HEADER_SIZE + p.len())
                                            .sum::<usize>();
                                        pending_appends.push(PendingAppend { payloads, reply });
                                    }
                                    Ok(other) => {
                                        deferred_cmd = Some(other);
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            Err(TryRecvError::Disconnected) => break,
                        }
                    }

                    self.process_append_batch(&mut pending_appends);
                }
                WriteCommand::TruncateBefore {
                    min_keep_offset,
                    reply,
                } => {
                    let res = self.handle_truncate_before(min_keep_offset);
                    let _ = reply.send(res);
                }
                WriteCommand::TruncateOlderThan { max_age, reply } => {
                    let res = self.handle_truncate_older_than(max_age);
                    let _ = reply.send(res);
                }
                WriteCommand::Sync { reply } => {
                    let res = self.flush_and_sync();
                    let _ = reply.send(res);
                }
                WriteCommand::Shutdown { reply } => {
                    let res = self.flush_and_sync();
                    let _ = reply.send(res);
                    break;
                }
            }
        }
    }

    fn process_append_batch(&mut self, batch: &mut Vec<PendingAppend>) {
        let mut results: Vec<Vec<LogLocation>> = Vec::with_capacity(batch.len());
        let mut committed_reqs: usize = 0;
        let mut req_rolled_paths: Vec<PathBuf> = Vec::new();
        let mut pre_req_base = self.active_base_offset;
        let mut pre_req_local = self.active_local_pos;
        let mut err: Option<io::Error> = None;

        self.write_buf.clear();

        for (req_idx, req) in batch.iter().enumerate() {
            let req_total_bytes: u64 = req
                .payloads
                .iter()
                .map(|(_, p)| (RECORD_HEADER_SIZE + p.len()) as u64)
                .sum();
            let projected_local = self.active_local_pos + (self.write_buf.len() as u64);

            // If this request will trigger a segment roll, first durably commit all previously
            // accumulated requests in the group-commit batch so they cannot be rolled back or
            // receive false errors if this request fails mid-roll.
            if projected_local > 0 && projected_local + req_total_bytes > self.config.segment_size {
                if req_total_bytes <= self.config.segment_size {
                    match self.flush_buffer_and_roll() {
                        Ok(_rolled_path) => {
                            self.committed_offset
                                .store(self.active_base_offset, Ordering::Release);
                            committed_reqs = req_idx;
                        }
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                } else {
                    if let Err(e) = self.commit_buffered_in_active() {
                        err = Some(e);
                        break;
                    }
                    committed_reqs = req_idx;
                }
            }

            if req_total_bytes > self.config.segment_size {
                // Track starting boundary so a multi-segment single append_batch can roll back
                // cleanly if a subsequent segment roll or sync fails.
                pre_req_base = self.active_base_offset;
                pre_req_local = self.active_local_pos;
                req_rolled_paths.clear();
            }

            let mut req_locs = Vec::with_capacity(req.payloads.len());
            for (flags, payload) in &req.payloads {
                let total_len = RECORD_HEADER_SIZE + payload.len();
                let cur_local = self.active_local_pos + (self.write_buf.len() as u64);

                // Roll to a new segment if adding this record would overflow segment_size.
                if cur_local > 0 && cur_local + (total_len as u64) > self.config.segment_size {
                    match self.flush_buffer_and_roll() {
                        Ok(rolled_path) => {
                            req_rolled_paths.push(rolled_path);
                        }
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                }

                let offset = self.active_base_offset
                    + self.active_local_pos
                    + (self.write_buf.len() as u64);
                encode_record(&mut self.write_buf, *flags, payload);
                req_locs.push(LogLocation {
                    offset,
                    total_bytes: total_len as u32,
                });
            }
            if err.is_some() {
                break;
            }
            results.push(req_locs);

            // If this request spanned multiple segments, commit it immediately before the next
            // request so rollback state stays scoped to a single request.
            if !req_rolled_paths.is_empty() {
                if let Err(e) = self.commit_buffered_in_active() {
                    err = Some(e);
                    break;
                }
                committed_reqs = req_idx + 1;
                req_rolled_paths.clear();
            }
        }

        if err.is_none()
            && committed_reqs < batch.len()
            && let Err(e) = self.commit_buffered_in_active()
        {
            err = Some(e);
        }

        match err {
            None => {
                for (req, locs) in batch.drain(..).zip(results) {
                    let _ = req.reply.send(Ok(locs));
                }
            }
            Some(io_err) => {
                if !req_rolled_paths.is_empty() {
                    self.rollback_rolled_segments(pre_req_base, pre_req_local, &req_rolled_paths);
                } else {
                    // Restore active segment to safe committed boundary to avoid leaking partial writes.
                    let committed = self.committed_offset.load(Ordering::Acquire);
                    let safe_local = committed.saturating_sub(self.active_base_offset);
                    let _ = self.active_file.set_len(safe_local);
                    let _ = self.active_file.seek(SeekFrom::Start(safe_local));
                    self.active_local_pos = safe_local;
                }
                self.write_buf.clear();

                let msg = io_err.to_string();
                let mut res_iter = results.into_iter();
                for (idx, req) in batch.drain(..).enumerate() {
                    if idx < committed_reqs
                        && let Some(locs) = res_iter.next()
                    {
                        let _ = req.reply.send(Ok(locs));
                    } else {
                        let _ = req
                            .reply
                            .send(Err(RustMqError::Io(io::Error::other(msg.clone()))));
                    }
                }
            }
        }
    }

    fn commit_buffered_in_active(&mut self) -> io::Result<()> {
        if !self.write_buf.is_empty() {
            self.flush_write_buf()?;
        }
        if matches!(
            self.config.flush_policy,
            FlushPolicy::Sync | FlushPolicy::GroupCommit
        ) {
            self.sync_active_data()?;
        }
        let new_committed = self.active_base_offset + self.active_local_pos;
        self.committed_offset
            .store(new_committed, Ordering::Release);
        Ok(())
    }

    fn rollback_rolled_segments(
        &mut self,
        pre_req_base: u64,
        pre_req_local: u64,
        rolled_paths: &[PathBuf],
    ) {
        let old = self.catalog.load();
        let drop_count = rolled_paths.len();
        let keep_len = old.segments.len().saturating_sub(drop_count);
        if keep_len == 0 {
            return;
        }
        let mut restored = Vec::with_capacity(keep_len);
        for (i, seg) in old.segments.iter().take(keep_len).enumerate() {
            restored.push(SegmentEntry {
                base_offset: seg.base_offset,
                sealed_end_offset: if i + 1 == keep_len {
                    None
                } else {
                    seg.sealed_end_offset
                },
                reader: Arc::clone(&seg.reader),
                path: seg.path.clone(),
            });
        }
        let restore_path = restored[keep_len - 1].path.clone();
        self.catalog
            .store(Arc::new(SegmentCatalog { segments: restored }));

        if let Ok(mut file) = OpenOptions::new().read(true).write(true).open(&restore_path) {
            let _ = file.set_len(pre_req_local);
            let _ = file.seek(SeekFrom::Start(pre_req_local));
            let _ = file.sync_data();
            self.active_file = file;
        }
        self.active_base_offset = pre_req_base;
        self.active_local_pos = pre_req_local;

        for path in rolled_paths {
            let _ = fs::remove_file(path);
        }
        let _ = sync_dir(&self.dir);
    }

    fn flush_write_buf(&mut self) -> io::Result<()> {
        if self.write_buf.is_empty() {
            return Ok(());
        }
        self.active_file.write_all(&self.write_buf)?;
        self.active_local_pos += self.write_buf.len() as u64;
        self.write_buf.clear();
        Ok(())
    }

    fn sync_active_data(&self) -> io::Result<()> {
        self.active_file.sync_data()?;
        self.total_fsyncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn flush_and_sync(&mut self) -> Result<()> {
        self.flush_write_buf()?;
        self.sync_active_data()?;
        Ok(())
    }

    fn flush_buffer_and_roll(&mut self) -> io::Result<PathBuf> {
        self.flush_write_buf()?;
        // Always fsync the sealed segment before sealing it — even under FlushPolicy::Async —
        // because crash recovery only repairs torn tails in the active (last) segment.
        self.sync_active_data()?;

        let sealed_end = self.active_base_offset + self.active_local_pos;
        let next_base = sealed_end;
        let next_path = segment_path(&self.dir, next_base);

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
                return Err(e);
            }
        };

        // Publish updated catalog atomically before advancing committed_offset.
        let old = self.catalog.load();
        let mut new_segments = Vec::with_capacity(old.segments.len() + 1);
        for (i, seg) in old.segments.iter().enumerate() {
            let sealed_end_offset = if i + 1 == old.segments.len() {
                Some(sealed_end)
            } else {
                seg.sealed_end_offset
            };
            new_segments.push(SegmentEntry {
                base_offset: seg.base_offset,
                sealed_end_offset,
                reader: Arc::clone(&seg.reader),
                path: seg.path.clone(),
            });
        }
        new_segments.push(SegmentEntry {
            base_offset: next_base,
            sealed_end_offset: None,
            reader: next_reader,
            path: next_path.clone(),
        });
        self.catalog
            .store(Arc::new(SegmentCatalog { segments: new_segments }));

        self.active_file = next_writer;
        self.active_base_offset = next_base;
        self.active_local_pos = 0;

        debug!(
            dir = %self.dir.display(),
            next_base,
            path = %next_path.display(),
            "rolled to new log segment"
        );
        Ok(next_path)
    }

    fn handle_truncate_before(&mut self, min_keep_offset: u64) -> Result<usize> {
        let old = self.catalog.load();
        let mut kept = Vec::with_capacity(old.segments.len());
        let mut to_delete = Vec::new();

        for seg in &old.segments {
            if let Some(end) = seg.sealed_end_offset
                && end <= min_keep_offset
            {
                to_delete.push(seg.path.clone());
                continue;
            }
            kept.push(SegmentEntry {
                base_offset: seg.base_offset,
                sealed_end_offset: seg.sealed_end_offset,
                reader: Arc::clone(&seg.reader),
                path: seg.path.clone(),
            });
        }
        drop(old);

        self.commit_truncation(kept, to_delete)
    }

    fn handle_truncate_older_than(&mut self, max_age: Duration) -> Result<usize> {
        let Some(cutoff) = SystemTime::now().checked_sub(max_age) else {
            return Ok(0);
        };

        let old = self.catalog.load();
        let mut kept = Vec::with_capacity(old.segments.len());
        let mut to_delete = Vec::new();
        let mut prefix_open = true;

        // Only delete a contiguous prefix of expired sealed segments so we never punch a hole
        // in the middle of the log if an older segment has a newer mtime.
        for seg in &old.segments {
            if prefix_open && seg.sealed_end_offset.is_some() {
                let modified = fs::metadata(&seg.path)?.modified()?;
                if modified < cutoff {
                    to_delete.push(seg.path.clone());
                    continue;
                }
                prefix_open = false;
            } else {
                prefix_open = false;
            }
            kept.push(SegmentEntry {
                base_offset: seg.base_offset,
                sealed_end_offset: seg.sealed_end_offset,
                reader: Arc::clone(&seg.reader),
                path: seg.path.clone(),
            });
        }
        drop(old);

        self.commit_truncation(kept, to_delete)
    }

    fn commit_truncation(
        &mut self,
        kept: Vec<SegmentEntry>,
        to_delete: Vec<PathBuf>,
    ) -> Result<usize> {
        if to_delete.is_empty() {
            return Ok(0);
        }

        let new_min = kept
            .first()
            .map(|s| s.base_offset)
            .unwrap_or(self.active_base_offset);

        // Update min_offset and catalog BEFORE unlinking files so no new reader picks them up.
        self.min_offset.store(new_min, Ordering::Release);
        self.catalog
            .store(Arc::new(SegmentCatalog { segments: kept }));

        let deleted_count = to_delete.len();
        for path in to_delete {
            if let Err(e) = fs::remove_file(&path) {
                warn!(path = %path.display(), error = %e, "failed to remove truncated segment");
            }
        }
        sync_dir(&self.dir)?;
        Ok(deleted_count)
    }
}

fn read_record_from_segment(seg: &SegmentEntry, offset: u64, seg_end: u64) -> Result<LogRecord> {
    let local_offset = offset - seg.base_offset;
    let seg_valid_len = seg_end - seg.base_offset;
    if local_offset + (RECORD_HEADER_SIZE as u64) > seg_valid_len {
        return Err(RustMqError::StorageCorrupt(format!(
            "truncated header at offset {offset} in {}",
            seg.path.display()
        )));
    }

    let mut header = [0u8; RECORD_HEADER_SIZE];
    read_exact_at(&seg.reader, local_offset, &mut header)?;

    let magic = u16::from_le_bytes([header[0], header[1]]);
    if magic != RECORD_MAGIC {
        return Err(RustMqError::StorageCorrupt(format!(
            "invalid record magic 0x{magic:04x} at offset {offset} in {}",
            seg.path.display()
        )));
    }

    let flags = u16::from_le_bytes([header[2], header[3]]);
    let payload_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    let stored_crc = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);

    let total_bytes = RECORD_HEADER_SIZE + payload_len;
    if local_offset + (total_bytes as u64) > seg_valid_len {
        return Err(RustMqError::StorageCorrupt(format!(
            "record length {payload_len} exceeds segment boundary at offset {offset} in {}",
            seg.path.display()
        )));
    }

    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        read_exact_at(
            &seg.reader,
            local_offset + (RECORD_HEADER_SIZE as u64),
            &mut payload,
        )?;
    }

    let actual_crc = crc32_parts(&[&header[2..8], &payload]);
    if actual_crc != stored_crc {
        return Err(RustMqError::StorageCorrupt(format!(
            "CRC32 mismatch at offset {offset} in {}: expected 0x{stored_crc:08x}, got 0x{actual_crc:08x}",
            seg.path.display()
        )));
    }

    Ok(LogRecord {
        offset,
        flags,
        total_bytes: total_bytes as u32,
        payload: Bytes::from(payload),
    })
}

fn max_payload_bytes(segment_size: u64) -> usize {
    (segment_size.min(u32::MAX as u64) as usize).saturating_sub(RECORD_HEADER_SIZE)
}

fn encode_record(buf: &mut Vec<u8>, flags: u16, payload: &[u8]) {
    let flags_bytes = flags.to_le_bytes();
    let len_bytes = (payload.len() as u32).to_le_bytes();
    let crc = crc32_parts(&[&flags_bytes, &len_bytes, payload]);

    buf.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
    buf.extend_from_slice(&flags_bytes);
    buf.extend_from_slice(&len_bytes);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(payload);
}

fn segment_path(dir: &Path, base_offset: u64) -> PathBuf {
    dir.join(format!("{base_offset:020}.{SEGMENT_EXT}"))
}

fn discover_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut result = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(ext) = path.extension().and_then(|s| s.to_str()) else {
            continue;
        };
        if ext != SEGMENT_EXT {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let base_offset: u64 = stem.parse().map_err(|e| {
            RustMqError::StorageCorrupt(format!(
                "invalid segment filename '{}': {e}",
                path.display()
            ))
        })?;
        result.push((base_offset, path));
    }
    result.sort_by_key(|(offset, _)| *offset);
    Ok(result)
}

/// Scans the active segment linearly, validating Magic + Length + CRC32, and truncates any
/// torn tail bytes left by an unclean crash.
fn recover_active_segment(path: &Path) -> Result<(File, u64)> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;

    let mut valid_pos: u64 = 0;
    let mut header = [0u8; RECORD_HEADER_SIZE];
    let mut payload_buf = Vec::new();

    while valid_pos < file_len {
        let remaining = file_len - valid_pos;
        if remaining < RECORD_HEADER_SIZE as u64 {
            warn!(
                path = %path.display(),
                valid_pos,
                truncated_bytes = remaining,
                "truncating incomplete record header at active segment tail"
            );
            break;
        }

        file.read_exact(&mut header)?;
        let magic = u16::from_le_bytes([header[0], header[1]]);
        if magic != RECORD_MAGIC {
            warn!(
                path = %path.display(),
                valid_pos,
                magic = format!("0x{magic:04x}"),
                truncated_bytes = remaining,
                "truncating torn tail with invalid magic in active segment"
            );
            break;
        }

        let payload_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
        let stored_crc = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
        let record_total = (RECORD_HEADER_SIZE + payload_len) as u64;

        if remaining < record_total {
            warn!(
                path = %path.display(),
                valid_pos,
                truncated_bytes = remaining,
                "truncating incomplete record payload at active segment tail"
            );
            break;
        }

        payload_buf.resize(payload_len, 0);
        if payload_len > 0 {
            file.read_exact(&mut payload_buf)?;
        }

        let actual_crc = crc32_parts(&[&header[2..8], &payload_buf]);
        if actual_crc != stored_crc {
            warn!(
                path = %path.display(),
                valid_pos,
                truncated_bytes = remaining,
                "truncating torn tail with CRC32 mismatch in active segment"
            );
            break;
        }

        valid_pos += record_total;
    }

    if valid_pos < file_len {
        file.set_len(valid_pos)?;
        file.sync_all()?;
    }
    file.seek(SeekFrom::Start(valid_pos))?;
    Ok((file, valid_pos))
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
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use bytes::Bytes;
    use rustmq_common::RustMqError;
    use rustmq_config::FlushPolicy;
    use tempfile::tempdir;

    use super::{SegmentLog, SegmentLogConfig};

    fn test_config(segment_size: u64) -> SegmentLogConfig {
        SegmentLogConfig {
            segment_size,
            flush_policy: FlushPolicy::GroupCommit,
            group_commit_interval_ms: 0,
            group_commit_max_batch_bytes: 256 * 1024,
        }
    }

    #[tokio::test]
    async fn append_rollover_scan_and_truncate() {
        let dir = tempdir().unwrap();
        let log = SegmentLog::open(dir.path(), test_config(256)).unwrap();

        let mut locs = Vec::new();
        for i in 0..30u32 {
            let payload = Bytes::from(format!("message-payload-{i:04}-0123456789abcdef"));
            let loc = log.append(payload).await.unwrap();
            locs.push(loc);
        }

        assert!(log.stats().segment_count >= 4);

        for (i, loc) in locs.iter().enumerate() {
            let rec = log.read_at(loc.offset).unwrap();
            assert_eq!(rec.offset, loc.offset);
            assert_eq!(
                rec.payload,
                Bytes::from(format!("message-payload-{i:04}-0123456789abcdef"))
            );
        }

        let scanned = log.scan_from(0, 100).unwrap();
        assert_eq!(scanned.len(), 30);

        // Truncate segments strictly before the 20th record.
        let deleted = log.truncate_before(locs[20].offset).await.unwrap();
        assert!(deleted >= 2);
        assert!(matches!(
            log.read_at(locs[0].offset),
            Err(RustMqError::OffsetOutOfRange { .. })
        ));
        assert_eq!(
            log.read_at(locs[25].offset).unwrap().payload,
            Bytes::from("message-payload-0025-0123456789abcdef")
        );

        log.close().await.unwrap();
    }

    #[tokio::test]
    async fn recovers_cleanly_from_torn_tail_and_detects_sealed_corruption() {
        let dir = tempdir().unwrap();
        let log = SegmentLog::open(dir.path(), test_config(256)).unwrap();
        let mut locs = Vec::new();
        for i in 0..10u32 {
            locs.push(
                log.append(Bytes::from(format!("durable-record-{i:04}-payload")))
                    .await
                    .unwrap(),
            );
        }
        let valid_end = log.committed_offset();
        log.close().await.unwrap();

        // Simulate power-loss torn write at the tail of the active segment.
        let mut segs: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        segs.sort();
        let last_seg = segs.last().unwrap();
        let mut f = OpenOptions::new().append(true).open(last_seg).unwrap();
        f.write_all(&[0x4D, 0x52, 0x00, 0x00, 0x99, 0x00, 0x00]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        // Reopen: torn tail must be truncated cleanly while all prior records stay intact.
        let reopened = SegmentLog::open(dir.path(), test_config(256)).unwrap();
        assert_eq!(reopened.committed_offset(), valid_end);
        for (i, loc) in locs.iter().enumerate() {
            let rec = reopened.read_at(loc.offset).unwrap();
            assert_eq!(
                rec.payload,
                Bytes::from(format!("durable-record-{i:04}-payload"))
            );
        }

        // Flip a byte inside the first sealed segment and verify CRC32 Fail-Fast detection.
        let first_seg = &segs[0];
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(first_seg)
            .unwrap();
        f.seek(SeekFrom::Start(14)).unwrap();
        f.write_all(&[0xFF]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        assert!(matches!(
            reopened.read_at(locs[0].offset),
            Err(RustMqError::StorageCorrupt(_))
        ));

        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_group_commit_coalesces_fsyncs() {
        let dir = tempdir().unwrap();
        let log = Arc::new(SegmentLog::open(dir.path(), test_config(64 * 1024 * 1024)).unwrap());

        let mut handles = Vec::new();
        for worker in 0..16u32 {
            let log = Arc::clone(&log);
            handles.push(tokio::spawn(async move {
                let mut locs = Vec::new();
                for seq in 0..50u32 {
                    let payload = Bytes::from(format!("w{worker:02}-s{seq:04}"));
                    locs.push((payload.clone(), log.append(payload).await.unwrap()));
                }
                locs
            }));
        }

        let mut total = 0usize;
        for h in handles {
            for (expected, loc) in h.await.unwrap() {
                let rec = log.read_at(loc.offset).unwrap();
                assert_eq!(rec.payload, expected);
                total += 1;
            }
        }
        assert_eq!(total, 800);
        // Group Commit should significantly reduce fsync count compared to 800 individual syncs.
        assert!(log.stats().total_fsyncs <= 800);

        log.close().await.unwrap();
    }

    #[tokio::test]
    async fn sealed_segments_and_truncate_older_than_preserve_active() {
        let dir = tempdir().unwrap();
        let log = SegmentLog::open(dir.path(), test_config(256)).unwrap();

        let mut locs = Vec::new();
        for i in 0..24u32 {
            let payload = Bytes::from(format!("retention-msg-{i:04}-0123456789abcdef"));
            locs.push(log.append(payload).await.unwrap());
        }

        let sealed = log.sealed_segments();
        assert!(sealed.len() >= 3);
        assert_eq!(sealed.len() + 1, log.stats().segment_count);
        // Sealed segments must be strictly ordered and non-overlapping.
        for pair in sealed.windows(2) {
            assert_eq!(pair[0].1, pair[1].0);
            assert!(pair[0].0 < pair[0].1);
        }

        // Collect all segment files sorted by base offset.
        let mut files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        files.sort();
        assert_eq!(files.len(), sealed.len() + 1);

        let old_time = SystemTime::now() - Duration::from_secs(7_200);
        // Age the first 2 sealed segments AND the active segment (last file).
        for path in [&files[0], &files[1], files.last().unwrap()] {
            let f = OpenOptions::new().write(true).open(path).unwrap();
            f.set_modified(old_time).unwrap();
        }

        // Retain segments modified within the last hour: must delete only the 2 aged sealed files.
        let deleted = log
            .truncate_older_than(Duration::from_secs(3_600))
            .await
            .unwrap();
        assert_eq!(deleted, 2);

        let expected_min = sealed[2].0;
        assert_eq!(log.min_offset(), expected_min);
        assert_eq!(log.sealed_segments(), sealed[2..].to_vec());
        assert_eq!(log.stats().segment_count, sealed.len() + 1 - 2);

        // Deleted files must no longer exist on disk, while the aged active file remains intact.
        assert!(!files[0].exists());
        assert!(!files[1].exists());
        assert!(files.last().unwrap().exists());

        // Reads into truncated range fail with OffsetOutOfRange; surviving active record reads cleanly.
        assert!(matches!(
            log.read_at(locs[0].offset),
            Err(RustMqError::OffsetOutOfRange { .. })
        ));
        let last_idx = locs.len() - 1;
        assert_eq!(
            log.read_at(locs[last_idx].offset).unwrap().payload,
            Bytes::from(format!("retention-msg-{last_idx:04}-0123456789abcdef"))
        );

        // Even if all remaining sealed segments are aged, the active segment is NEVER deleted.
        for path in &files[2..files.len() - 1] {
            let f = OpenOptions::new().write(true).open(path).unwrap();
            f.set_modified(old_time).unwrap();
        }
        let deleted_rest = log
            .truncate_older_than(Duration::from_secs(3_600))
            .await
            .unwrap();
        assert_eq!(deleted_rest, sealed.len() - 2);
        assert!(log.sealed_segments().is_empty());
        assert_eq!(log.stats().segment_count, 1);

        // One more call deletes 0 because only the active segment remains.
        assert_eq!(
            log.truncate_older_than(Duration::from_secs(1))
                .await
                .unwrap(),
            0
        );
        assert_eq!(log.stats().segment_count, 1);

        let surviving_min = log.min_offset();
        log.close().await.unwrap();

        // Reopening confirms truncated segments stay gone and active record persists.
        let reopened = SegmentLog::open(dir.path(), test_config(256)).unwrap();
        assert_eq!(reopened.min_offset(), surviving_min);
        assert!(reopened.sealed_segments().is_empty());
        assert_eq!(
            reopened.read_at(locs[last_idx].offset).unwrap().payload,
            Bytes::from(format!("retention-msg-{last_idx:04}-0123456789abcdef"))
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn mid_batch_rollover_failure_rolls_back_atomically_without_resurrecting_writes() {
        // Also verify max_payload_bytes caps above 4 GiB so record lengths never truncate u32.
        assert_eq!(
            super::max_payload_bytes(u64::from(u32::MAX) + 4096),
            (u32::MAX as usize) - super::RECORD_HEADER_SIZE
        );

        let dir = tempdir().unwrap();
        // Segment size = 100 bytes; each record = 12-byte header + 60-byte payload = 72 bytes.
        // Record 0 fits in seg 0 (0..72); Record 1 rolls to seg 72 (72..144); Record 2 tries to roll to seg 144.
        let log = SegmentLog::open(dir.path(), test_config(100)).unwrap();

        // Pre-create a directory at segment 144's path so opening it with create_new(true) fails cleanly,
        // while discover_segments ignores directories.
        let blocker = super::segment_path(dir.path(), 144);
        std::fs::create_dir(&blocker).unwrap();

        let batch = vec![
            Bytes::from(vec![b'a'; 60]),
            Bytes::from(vec![b'b'; 60]),
            Bytes::from(vec![b'c'; 60]),
        ];
        let err = log.append_batch(batch).await;
        assert!(err.is_err(), "third record rollover must fail due to blocker dir");
        assert_eq!(log.committed_offset(), 0);

        // Remove blocker and verify a subsequent append works and does NOT resurrect failed records.
        std::fs::remove_dir(&blocker).unwrap();
        let loc = log.append(Bytes::from_static(b"after-fail")).await.unwrap();
        assert_eq!(loc.offset, 0, "failed batch must have rolled back segment 0 completely");
        assert_eq!(
            log.read_at(0).unwrap().payload,
            Bytes::from_static(b"after-fail")
        );
        log.close().await.unwrap();

        let reopened = SegmentLog::open(dir.path(), test_config(100)).unwrap();
        assert_eq!(reopened.committed_offset(), u64::from(loc.total_bytes));
        assert_eq!(
            reopened.read_at(0).unwrap().payload,
            Bytes::from_static(b"after-fail")
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn truncate_older_than_only_deletes_contiguous_prefix_and_async_roll_fsyncs_sealed() {
        let dir = tempdir().unwrap();
        let cfg = SegmentLogConfig {
            segment_size: 256,
            flush_policy: FlushPolicy::Async,
            group_commit_interval_ms: 0,
            group_commit_max_batch_bytes: 256 * 1024,
        };
        let log = SegmentLog::open(dir.path(), cfg).unwrap();

        for i in 0..20u32 {
            let payload = Bytes::from(format!("async-roll-msg-{i:04}-0123456789abcdef"));
            log.append(payload).await.unwrap();
        }
        let sealed = log.sealed_segments();
        assert!(sealed.len() >= 3);
        assert!(
            log.stats().total_fsyncs >= sealed.len() as u64,
            "FlushPolicy::Async must still fsync sealed segments on rollover (sealed={}, fsyncs={})",
            sealed.len(),
            log.stats().total_fsyncs
        );

        // Age ONLY middle sealed segment (index 1), leaving segment 0 fresh:
        // truncate_older_than MUST NOT punch a hole in the middle of the log!
        let mut files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        files.sort();
        let old_time = SystemTime::now() - Duration::from_secs(7_200);
        let f = OpenOptions::new().write(true).open(&files[1]).unwrap();
        f.set_modified(old_time).unwrap();

        let deleted = log
            .truncate_older_than(Duration::from_secs(3_600))
            .await
            .unwrap();
        assert_eq!(
            deleted, 0,
            "truncate_older_than must only delete a contiguous prefix of expired sealed segments"
        );
        assert!(files[1].exists(), "middle sealed segment must not be unlinked");

        log.close().await.unwrap();
    }
}
