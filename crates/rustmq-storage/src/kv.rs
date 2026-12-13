use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Sender, TryRecvError, bounded};
use parking_lot::{Mutex, RwLock};
use redb::{Database, Durability, ReadableTable, TableDefinition};
use rustmq_common::{Result, RustMqError, crc32_parts};
use rustmq_config::FlushPolicy;
use tokio::sync::oneshot;

const TABLE_META_CLUSTER: TableDefinition<&[u8], &[u8]> = TableDefinition::new("meta_cluster");
const TABLE_RMQ_META: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rmq_meta");
const TABLE_RMQ_QUEUE_STATE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("rmq_queue_state");
const TABLE_ROCKET_META: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rocket_meta");
const TABLE_ROCKET_OFFSETS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rocket_offsets");

const KV_CHANNEL_CAPACITY: usize = 8192;
const ASYNC_COALESCE_WINDOW: Duration = Duration::from_millis(2);
const ASYNC_MAX_BATCH_OPS: usize = 4096;
const ASYNC_DURABLE_SYNC_INTERVAL: Duration = Duration::from_millis(250);
const GROUP_COMMIT_MAX_BATCH_OPS: usize = 4096;
const WAL_MAGIC: [u8; 4] = *b"KMW1";
const WAL_HEADER_LEN: usize = 12; // magic(4) + payload_len(4) + crc32(4)
const WAL_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(1);
const WAL_CHECKPOINT_MAX_INTERVAL: Duration = Duration::from_secs(3);
const WAL_CHECKPOINT_MAX_BYTES: u64 = 8 * 1024 * 1024;
const WAL_CHECKPOINT_MAX_KEYS: usize = 16_384;

/// Compile-time isolated namespaces separating cluster metadata, RabbitMQ, and RocketMQ data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KvNamespace {
    MetaCluster,
    RabbitMqMeta,
    RabbitMqQueueState,
    RocketMqMeta,
    RocketMqOffsets,
}

impl KvNamespace {
    const ALL: [Self; 5] = [
        Self::MetaCluster,
        Self::RabbitMqMeta,
        Self::RabbitMqQueueState,
        Self::RocketMqMeta,
        Self::RocketMqOffsets,
    ];

    #[inline]
    fn idx(self) -> usize {
        match self {
            Self::MetaCluster => 0,
            Self::RabbitMqMeta => 1,
            Self::RabbitMqQueueState => 2,
            Self::RocketMqMeta => 3,
            Self::RocketMqOffsets => 4,
        }
    }

    #[inline]
    fn from_idx(idx: u8) -> Option<Self> {
        match idx {
            0 => Some(Self::MetaCluster),
            1 => Some(Self::RabbitMqMeta),
            2 => Some(Self::RabbitMqQueueState),
            3 => Some(Self::RocketMqMeta),
            4 => Some(Self::RocketMqOffsets),
            _ => None,
        }
    }

    fn table_def(self) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
        match self {
            Self::MetaCluster => TABLE_META_CLUSTER,
            Self::RabbitMqMeta => TABLE_RMQ_META,
            Self::RabbitMqQueueState => TABLE_RMQ_QUEUE_STATE,
            Self::RocketMqMeta => TABLE_ROCKET_META,
            Self::RocketMqOffsets => TABLE_ROCKET_OFFSETS,
        }
    }
}

#[derive(Debug, Clone)]
pub enum KvBatchOp {
    Put {
        namespace: KvNamespace,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        namespace: KvNamespace,
        key: Vec<u8>,
    },
}

/// Abstract ACID KV engine trait so alternative backends (e.g. RocksDB) can be plugged in
/// without modifying protocol or core queue engines.
pub trait KvStore: Send + Sync {
    fn get(&self, ns: KvNamespace, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn put(&self, ns: KvNamespace, key: &[u8], value: &[u8]) -> Result<()>;
    fn delete(&self, ns: KvNamespace, key: &[u8]) -> Result<bool>;
    fn write_batch(&self, ops: &[KvBatchOp]) -> Result<()>;
    fn scan_prefix(&self, ns: KvNamespace, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
    fn range(&self, ns: KvNamespace, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
}

/// Handle representing a queued KV write batch that can be awaited outside business mutexes.
pub struct KvCommitReceipt {
    rx: Option<oneshot::Receiver<Result<()>>>,
}

impl KvCommitReceipt {
    /// Returns a receipt that is already satisfied (used for empty batches or `FlushPolicy::Async`).
    pub fn ready() -> Self {
        Self { rx: None }
    }

    /// Awaits durable commit completion without blocking Tokio worker threads.
    pub async fn wait(self) -> Result<()> {
        match self.rx {
            None => Ok(()),
            Some(rx) => rx
                .await
                .unwrap_or_else(|_| Err(RustMqError::Shutdown("kv writer thread stopped".into()))),
        }
    }
}

enum ReplySender {
    Async(oneshot::Sender<Result<()>>),
    Sync(Sender<Result<()>>),
}

impl ReplySender {
    fn send(self, res: Result<()>) {
        match self {
            Self::Async(tx) => {
                let _ = tx.send(res);
            }
            Self::Sync(tx) => {
                let _ = tx.send(res);
            }
        }
    }
}

struct OverlayState {
    next_seq: u64,
    tables: StagedNsTables,
}

impl OverlayState {
    fn new() -> Self {
        Self {
            next_seq: 1,
            tables: std::array::from_fn(|_| BTreeMap::new()),
        }
    }
}

enum KvWriteCmd {
    Batch {
        seq: u64,
        ops: Vec<KvBatchOp>,
        reply: Option<ReplySender>,
    },
    Flush {
        reply: ReplySender,
    },
    Shutdown {
        reply: ReplySender,
    },
}

/// Pure-Rust ACID Copy-on-Write B-Tree KV store backed by `redb`, enhanced with a linearizable
/// in-memory overlay and a dedicated Group-Commit / Async coalescing writer thread.
pub struct RedbKvStore {
    db: Arc<Database>,
    flush_policy: FlushPolicy,
    overlay: Arc<RwLock<OverlayState>>,
    tx: Sender<KvWriteCmd>,
    closed: Arc<AtomicBool>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl RedbKvStore {
    /// Opens a `RedbKvStore` using the default durable `FlushPolicy::GroupCommit`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_flush_policy(path, FlushPolicy::GroupCommit)
    }

    /// Opens a `RedbKvStore` configured with an explicit `FlushPolicy`.
    pub fn open_with_flush_policy(path: impl AsRef<Path>, flush_policy: FlushPolicy) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let db = Arc::new(Database::create(path).map_err(map_redb_err)?);

        // Ensure all namespace tables exist immediately so readers never hit TableDoesNotExist.
        let write_txn = db.begin_write().map_err(map_redb_err)?;
        for ns in KvNamespace::ALL {
            let _ = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        }
        write_txn.commit().map_err(map_redb_err)?;

        // Replay any uncommitted crash-recovery WAL frames into redb before serving reads/writes.
        let wal_path = wal_path_for(path);
        replay_and_truncate_wal(&db, &wal_path)?;
        let wal_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&wal_path)?;

        let overlay = Arc::new(RwLock::new(OverlayState::new()));
        let (tx, rx) = bounded(KV_CHANNEL_CAPACITY);
        let closed = Arc::new(AtomicBool::new(false));

        let worker_db = Arc::clone(&db);
        let worker_overlay = Arc::clone(&overlay);
        let handle = thread::Builder::new()
            .name("rustmq-redb-writer".into())
            .spawn(move || run_kv_writer(worker_db, worker_overlay, wal_file, flush_policy, rx))
            .map_err(RustMqError::Io)?;

        Ok(Self {
            db,
            flush_policy,
            overlay,
            tx,
            closed,
            worker: Mutex::new(Some(handle)),
        })
    }

    pub fn flush_policy(&self) -> FlushPolicy {
        self.flush_policy
    }

    /// Atomically applies `ops` to the linearizable in-memory overlay and enqueues them onto the
    /// FIFO writer thread in strict causal order.
    ///
    /// Callers holding a business mutex can invoke `enqueue_batch` inside the lock, drop the
    /// mutex, and then `.await` the returned `KvCommitReceipt` so concurrent writers coalesce
    /// into a single `redb` Group-Commit transaction without serializing business state locks.
    pub fn enqueue_batch(&self, ops: Vec<KvBatchOp>) -> Result<KvCommitReceipt> {
        if ops.is_empty() {
            return Ok(KvCommitReceipt::ready());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("kv store is closed".into()));
        }

        // Hold `overlay.write()` across sequence assignment, overlay update, and channel enqueue
        // so channel submission order strictly matches monotonic `seq` order (eliminating ABA races).
        let mut ov = self.overlay.write();
        let seq = ov.next_seq;
        ov.next_seq += 1;
        for op in &ops {
            match op {
                KvBatchOp::Put {
                    namespace,
                    key,
                    value,
                } => {
                    ov.tables[namespace.idx()].insert(key.clone(), (seq, Some(value.clone())));
                }
                KvBatchOp::Delete { namespace, key } => {
                    ov.tables[namespace.idx()].insert(key.clone(), (seq, None));
                }
            }
        }

        let (reply_tx, receipt) = match self.flush_policy {
            FlushPolicy::Async => (None, KvCommitReceipt::ready()),
            FlushPolicy::GroupCommit | FlushPolicy::Sync => {
                let (rtx, rrx) = oneshot::channel();
                (Some(ReplySender::Async(rtx)), KvCommitReceipt { rx: Some(rrx) })
            }
        };

        let cmd = KvWriteCmd::Batch {
            seq,
            ops,
            reply: reply_tx,
        };
        self.tx
            .send(cmd)
            .map_err(|_| RustMqError::Shutdown("kv writer thread stopped".into()))?;
        drop(ov);

        Ok(receipt)
    }

    fn enqueue_batch_sync(&self, ops: Vec<KvBatchOp>) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("kv store is closed".into()));
        }
        let mut ov = self.overlay.write();
        let seq = ov.next_seq;
        ov.next_seq += 1;
        for op in &ops {
            match op {
                KvBatchOp::Put {
                    namespace,
                    key,
                    value,
                } => {
                    ov.tables[namespace.idx()].insert(key.clone(), (seq, Some(value.clone())));
                }
                KvBatchOp::Delete { namespace, key } => {
                    ov.tables[namespace.idx()].insert(key.clone(), (seq, None));
                }
            }
        }
        let (reply_tx, sync_rx) = match self.flush_policy {
            FlushPolicy::Async => (None, None),
            FlushPolicy::GroupCommit | FlushPolicy::Sync => {
                let (rtx, rrx) = bounded(1);
                (Some(ReplySender::Sync(rtx)), Some(rrx))
            }
        };
        self.tx
            .send(KvWriteCmd::Batch {
                seq,
                ops,
                reply: reply_tx,
            })
            .map_err(|_| RustMqError::Shutdown("kv writer thread stopped".into()))?;
        drop(ov);

        match sync_rx {
            None => Ok(()),
            Some(rrx) => rrx
                .recv()
                .unwrap_or_else(|_| Err(RustMqError::Shutdown("kv writer thread stopped".into()))),
        }
    }

    /// Enqueues `ops` and asynchronously awaits commit completion according to `FlushPolicy`.
    pub async fn write_batch_async(&self, ops: Vec<KvBatchOp>) -> Result<()> {
        let receipt = self.enqueue_batch(ops)?;
        receipt.wait().await
    }

    /// Forces all buffered writes to be durably committed (`Durability::Immediate`) to disk.
    pub fn flush(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let (rtx, rrx) = bounded(1);
        self.tx
            .send(KvWriteCmd::Flush {
                reply: ReplySender::Sync(rtx),
            })
            .map_err(|_| RustMqError::Shutdown("kv writer thread stopped".into()))?;
        rrx.recv()
            .unwrap_or_else(|_| Err(RustMqError::Shutdown("kv writer thread stopped".into())))
    }

    /// Gracefully flushes all pending writes with `Durability::Immediate` and stops the writer thread.
    pub async fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let (rtx, rrx) = oneshot::channel();
        let _ = self.tx.send(KvWriteCmd::Shutdown {
            reply: ReplySender::Async(rtx),
        });
        let res = rrx.await.unwrap_or(Ok(()));
        let handle = self.worker.lock().take();
        if let Some(h) = handle {
            let _ = tokio::task::spawn_blocking(move || h.join()).await;
        }
        res
    }
}

impl Drop for RedbKvStore {
    fn drop(&mut self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            let (rtx, rrx) = bounded(1);
            if self
                .tx
                .send(KvWriteCmd::Shutdown {
                    reply: ReplySender::Sync(rtx),
                })
                .is_ok()
            {
                let _ = rrx.recv();
            }
        }
        if let Some(h) = self.worker.lock().take() {
            let _ = h.join();
        }
    }
}

impl KvStore for RedbKvStore {
    fn get(&self, ns: KvNamespace, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // Acquire `read_txn` WHILE holding `overlay.read()` so the background writer cannot
        // commit and prune overlay entries between our overlay miss and snapshot start.
        let read_txn = {
            let ov = self.overlay.read();
            if let Some((_, val_opt)) = ov.tables[ns.idx()].get(key) {
                return Ok(val_opt.clone());
            }
            self.db.begin_read().map_err(map_redb_err)?
        };
        let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        let value = table
            .get(key)
            .map_err(map_redb_err)?
            .map(|guard| guard.value().to_vec());
        Ok(value)
    }

    fn put(&self, ns: KvNamespace, key: &[u8], value: &[u8]) -> Result<()> {
        self.enqueue_batch_sync(vec![KvBatchOp::Put {
            namespace: ns,
            key: key.to_vec(),
            value: value.to_vec(),
        }])
    }

    fn delete(&self, ns: KvNamespace, key: &[u8]) -> Result<bool> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("kv store is closed".into()));
        }
        let mut ov = self.overlay.write();
        let existed = match ov.tables[ns.idx()].get(key) {
            Some((_, Some(_))) => true,
            Some((_, None)) => false,
            None => {
                let read_txn = self.db.begin_read().map_err(map_redb_err)?;
                let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
                table.get(key).map_err(map_redb_err)?.is_some()
            }
        };
        let seq = ov.next_seq;
        ov.next_seq += 1;
        ov.tables[ns.idx()].insert(key.to_vec(), (seq, None));

        let (reply_tx, sync_rx) = match self.flush_policy {
            FlushPolicy::Async => (None, None),
            FlushPolicy::GroupCommit | FlushPolicy::Sync => {
                let (rtx, rrx) = bounded(1);
                (Some(ReplySender::Sync(rtx)), Some(rrx))
            }
        };
        self.tx
            .send(KvWriteCmd::Batch {
                seq,
                ops: vec![KvBatchOp::Delete {
                    namespace: ns,
                    key: key.to_vec(),
                }],
                reply: reply_tx,
            })
            .map_err(|_| RustMqError::Shutdown("kv writer thread stopped".into()))?;
        drop(ov);

        if let Some(rrx) = sync_rx {
            rrx.recv()
                .unwrap_or_else(|_| Err(RustMqError::Shutdown("kv writer thread stopped".into())))?;
        }
        Ok(existed)
    }

    fn write_batch(&self, ops: &[KvBatchOp]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        self.enqueue_batch_sync(ops.to_vec())
    }

    fn scan_prefix(&self, ns: KvNamespace, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let upper = next_prefix_bound(prefix);
        let (read_txn, ov_entries) = {
            let ov = self.overlay.read();
            let read_txn = self.db.begin_read().map_err(map_redb_err)?;
            let tbl = &ov.tables[ns.idx()];
            let entries: Vec<(Vec<u8>, Option<Vec<u8>>)> = if tbl.is_empty() {
                Vec::new()
            } else if prefix.is_empty() {
                tbl.iter().map(|(k, (_, v))| (k.clone(), v.clone())).collect()
            } else {
                let start = Bound::Included(prefix.to_vec());
                let end = match upper.as_ref() {
                    Some(u) => Bound::Excluded(u.clone()),
                    None => Bound::Unbounded,
                };
                tbl.range((start, end))
                    .map(|(k, (_, v))| (k.clone(), v.clone()))
                    .collect()
            };
            (read_txn, entries)
        };

        let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        if ov_entries.is_empty() {
            let mut results = Vec::new();
            if prefix.is_empty() {
                for item in table.iter().map_err(map_redb_err)? {
                    let (k, v) = item.map_err(map_redb_err)?;
                    results.push((k.value().to_vec(), v.value().to_vec()));
                }
            } else {
                let range = match upper.as_deref() {
                    Some(end) => table
                        .range::<&[u8]>((Bound::Included(prefix), Bound::Excluded(end)))
                        .map_err(map_redb_err)?,
                    None => table
                        .range::<&[u8]>((Bound::Included(prefix), Bound::Unbounded))
                        .map_err(map_redb_err)?,
                };
                for item in range {
                    let (k, v) = item.map_err(map_redb_err)?;
                    results.push((k.value().to_vec(), v.value().to_vec()));
                }
            }
            return Ok(results);
        }

        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        if prefix.is_empty() {
            for item in table.iter().map_err(map_redb_err)? {
                let (k, v) = item.map_err(map_redb_err)?;
                merged.insert(k.value().to_vec(), v.value().to_vec());
            }
        } else {
            let range = match upper.as_deref() {
                Some(end) => table
                    .range::<&[u8]>((Bound::Included(prefix), Bound::Excluded(end)))
                    .map_err(map_redb_err)?,
                None => table
                    .range::<&[u8]>((Bound::Included(prefix), Bound::Unbounded))
                    .map_err(map_redb_err)?,
            };
            for item in range {
                let (k, v) = item.map_err(map_redb_err)?;
                merged.insert(k.value().to_vec(), v.value().to_vec());
            }
        }
        for (k, v_opt) in ov_entries {
            match v_opt {
                Some(v) => {
                    merged.insert(k, v);
                }
                None => {
                    merged.remove(&k);
                }
            }
        }
        Ok(merged.into_iter().collect())
    }

    fn range(&self, ns: KvNamespace, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let (read_txn, ov_entries) = {
            let ov = self.overlay.read();
            let read_txn = self.db.begin_read().map_err(map_redb_err)?;
            let tbl = &ov.tables[ns.idx()];
            let entries: Vec<(Vec<u8>, Option<Vec<u8>>)> = if tbl.is_empty() {
                Vec::new()
            } else {
                tbl.range((
                    Bound::Included(start.to_vec()),
                    Bound::Excluded(end.to_vec()),
                ))
                .map(|(k, (_, v))| (k.clone(), v.clone()))
                .collect()
            };
            (read_txn, entries)
        };

        let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        if ov_entries.is_empty() {
            let mut results = Vec::new();
            for item in table
                .range::<&[u8]>((Bound::Included(start), Bound::Excluded(end)))
                .map_err(map_redb_err)?
            {
                let (k, v) = item.map_err(map_redb_err)?;
                results.push((k.value().to_vec(), v.value().to_vec()));
            }
            return Ok(results);
        }

        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for item in table
            .range::<&[u8]>((Bound::Included(start), Bound::Excluded(end)))
            .map_err(map_redb_err)?
        {
            let (k, v) = item.map_err(map_redb_err)?;
            merged.insert(k.value().to_vec(), v.value().to_vec());
        }
        for (k, v_opt) in ov_entries {
            match v_opt {
                Some(v) => {
                    merged.insert(k, v);
                }
                None => {
                    merged.remove(&k);
                }
            }
        }
        Ok(merged.into_iter().collect())
    }
}

struct QueuedBatch {
    seq: u64,
    ops: Vec<KvBatchOp>,
    reply: Option<ReplySender>,
}

type StagedNsTables = [BTreeMap<Vec<u8>, (u64, Option<Vec<u8>>)>; 5];

fn wal_path_for(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".wal");
    PathBuf::from(os)
}

fn encode_wal_frame(batches: &[QueuedBatch], out: &mut Vec<u8>) {
    out.clear();
    out.extend_from_slice(&WAL_MAGIC);
    out.extend_from_slice(&[0u8; 8]); // placeholder for payload_len + crc32
    let payload_start = out.len();

    let total_ops: usize = batches.iter().map(|b| b.ops.len()).sum();
    out.extend_from_slice(&(total_ops as u32).to_le_bytes());
    for batch in batches {
        for op in &batch.ops {
            match op {
                KvBatchOp::Put {
                    namespace,
                    key,
                    value,
                } => {
                    out.push(1);
                    out.push(namespace.idx() as u8);
                    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    out.extend_from_slice(key);
                    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
                    out.extend_from_slice(value);
                }
                KvBatchOp::Delete { namespace, key } => {
                    out.push(2);
                    out.push(namespace.idx() as u8);
                    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    out.extend_from_slice(key);
                }
            }
        }
    }

    let payload = &out[payload_start..];
    let payload_len = payload.len() as u32;
    let crc = crc32_parts(&[payload]);
    out[4..8].copy_from_slice(&payload_len.to_le_bytes());
    out[8..12].copy_from_slice(&crc.to_le_bytes());
}

fn decode_wal_frames(data: &[u8]) -> Vec<KvBatchOp> {
    let mut ops = Vec::new();
    let mut pos = 0usize;
    while pos + WAL_HEADER_LEN <= data.len() {
        if data[pos..pos + 4] != WAL_MAGIC {
            break;
        }
        let payload_len = u32::from_le_bytes([
            data[pos + 4],
            data[pos + 5],
            data[pos + 6],
            data[pos + 7],
        ]) as usize;
        let expected_crc = u32::from_le_bytes([
            data[pos + 8],
            data[pos + 9],
            data[pos + 10],
            data[pos + 11],
        ]);
        let payload_start = pos + WAL_HEADER_LEN;
        let Some(payload_end) = payload_start.checked_add(payload_len) else {
            break;
        };
        if payload_end > data.len() {
            // Torn tail frame from a hard crash: stop before this frame.
            break;
        }
        let payload = &data[payload_start..payload_end];
        if crc32_parts(&[payload]) != expected_crc {
            break;
        }

        // Parse ops inside the CRC-verified frame atomically.
        let mut cursor = 0usize;
        if payload.len() < 4 {
            break;
        }
        let op_count = u32::from_le_bytes([
            payload[0], payload[1], payload[2], payload[3],
        ]) as usize;
        cursor += 4;
        let mut frame_ops = Vec::with_capacity(op_count.min(4096));
        let mut ok = true;
        for _ in 0..op_count {
            if cursor + 6 > payload.len() {
                ok = false;
                break;
            }
            let kind = payload[cursor];
            let Some(ns) = KvNamespace::from_idx(payload[cursor + 1]) else {
                ok = false;
                break;
            };
            let klen = u32::from_le_bytes([
                payload[cursor + 2],
                payload[cursor + 3],
                payload[cursor + 4],
                payload[cursor + 5],
            ]) as usize;
            cursor += 6;
            let Some(kend) = cursor.checked_add(klen) else {
                ok = false;
                break;
            };
            if kend > payload.len() {
                ok = false;
                break;
            }
            let key = payload[cursor..kend].to_vec();
            cursor = kend;
            match kind {
                1 => {
                    if cursor + 4 > payload.len() {
                        ok = false;
                        break;
                    }
                    let vlen = u32::from_le_bytes([
                        payload[cursor],
                        payload[cursor + 1],
                        payload[cursor + 2],
                        payload[cursor + 3],
                    ]) as usize;
                    cursor += 4;
                    let Some(vend) = cursor.checked_add(vlen) else {
                        ok = false;
                        break;
                    };
                    if vend > payload.len() {
                        ok = false;
                        break;
                    }
                    let value = payload[cursor..vend].to_vec();
                    cursor = vend;
                    frame_ops.push(KvBatchOp::Put {
                        namespace: ns,
                        key,
                        value,
                    });
                }
                2 => {
                    frame_ops.push(KvBatchOp::Delete { namespace: ns, key });
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok || cursor != payload.len() {
            break;
        }
        ops.extend(frame_ops);
        pos = payload_end;
    }
    ops
}

fn replay_and_truncate_wal(db: &Database, wal_path: &Path) -> Result<()> {
    if !wal_path.exists() {
        return Ok(());
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(wal_path)?;
    let meta = file.metadata()?;
    if meta.len() == 0 {
        return Ok(());
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    file.read_to_end(&mut buf)?;
    let ops = decode_wal_frames(&buf);
    if !ops.is_empty() {
        let mut per_ns: [BTreeMap<&[u8], Option<&[u8]>>; 5] =
            std::array::from_fn(|_| BTreeMap::new());
        for op in &ops {
            match op {
                KvBatchOp::Put {
                    namespace,
                    key,
                    value,
                } => {
                    per_ns[namespace.idx()].insert(key.as_slice(), Some(value.as_slice()));
                }
                KvBatchOp::Delete { namespace, key } => {
                    per_ns[namespace.idx()].insert(key.as_slice(), None);
                }
            }
        }
        let mut write_txn = db.begin_write().map_err(map_redb_err)?;
        write_txn.set_durability(Durability::Immediate);
        for ns in KvNamespace::ALL {
            let changes = &per_ns[ns.idx()];
            if changes.is_empty() {
                continue;
            }
            let mut table = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
            for (&key, &val_opt) in changes {
                match val_opt {
                    Some(val) => {
                        table.insert(key, val).map_err(map_redb_err)?;
                    }
                    None => {
                        table.remove(key).map_err(map_redb_err)?;
                    }
                }
            }
        }
        write_txn.commit().map_err(map_redb_err)?;
    }
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    file.sync_data()?;
    Ok(())
}

fn staged_key_count(staged: &StagedNsTables) -> usize {
    staged.iter().map(BTreeMap::len).sum()
}

fn checkpoint_wal_to_redb(
    db: &Database,
    overlay: &RwLock<OverlayState>,
    wal_file: &mut File,
    staged: &mut StagedNsTables,
    wal_bytes: &mut u64,
) -> Result<()> {
    if staged_key_count(staged) == 0 && *wal_bytes == 0 {
        return Ok(());
    }
    let mut write_txn = db.begin_write().map_err(map_redb_err)?;
    write_txn.set_durability(Durability::Immediate);
    for ns in KvNamespace::ALL {
        let changes = &staged[ns.idx()];
        if changes.is_empty() {
            continue;
        }
        let mut table = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        for (key, (_, val_opt)) in changes {
            match val_opt {
                Some(val) => {
                    table.insert(key.as_slice(), val.as_slice()).map_err(map_redb_err)?;
                }
                None => {
                    table.remove(key.as_slice()).map_err(map_redb_err)?;
                }
            }
        }
    }
    write_txn.commit().map_err(map_redb_err)?;

    wal_file.set_len(0)?;
    wal_file.seek(SeekFrom::Start(0))?;
    wal_file.sync_data()?;
    *wal_bytes = 0;

    // Prune committed entries from overlay only when no newer seq superseded them.
    let mut ov = overlay.write();
    for ns in KvNamespace::ALL {
        let changes = &mut staged[ns.idx()];
        if changes.is_empty() {
            continue;
        }
        let tbl = &mut ov.tables[ns.idx()];
        for (key, (committed_seq, _)) in changes.iter() {
            if let Some(&(cur_seq, _)) = tbl.get(key)
                && cur_seq <= *committed_seq
            {
                tbl.remove(key);
            }
        }
        changes.clear();
    }
    Ok(())
}

fn run_kv_writer(
    db: Arc<Database>,
    overlay: Arc<RwLock<OverlayState>>,
    mut wal_file: File,
    flush_policy: FlushPolicy,
    rx: Receiver<KvWriteCmd>,
) {
    let mut pending: Vec<QueuedBatch> = Vec::with_capacity(64);
    let mut deferred: Option<KvWriteCmd> = None;
    let mut last_durable_sync = Instant::now();
    let mut dirty_since_sync = false;
    let mut wal_staged: StagedNsTables = std::array::from_fn(|_| BTreeMap::new());
    let mut wal_bytes: u64 = 0;
    let mut wal_buf: Vec<u8> = Vec::with_capacity(64 * 1024);

    loop {
        let first = match deferred.take() {
            Some(c) => c,
            None => match rx.recv() {
                Ok(c) => c,
                Err(_) => {
                    let _ = checkpoint_wal_to_redb(
                        &db,
                        &overlay,
                        &mut wal_file,
                        &mut wal_staged,
                        &mut wal_bytes,
                    );
                    if dirty_since_sync {
                        let _ = durable_checkpoint(&db);
                    }
                    break;
                }
            },
        };

        match first {
            KvWriteCmd::Batch { seq, ops, reply } => {
                let mut total_ops = ops.len();
                pending.push(QueuedBatch { seq, ops, reply });

                match flush_policy {
                    FlushPolicy::Sync => {
                        // Commit single batch immediately via CRC-protected sequential WAL.
                    }
                    FlushPolicy::GroupCommit => {
                        while total_ops < GROUP_COMMIT_MAX_BATCH_OPS {
                            match rx.try_recv() {
                                Ok(KvWriteCmd::Batch { seq, ops, reply }) => {
                                    total_ops += ops.len();
                                    pending.push(QueuedBatch { seq, ops, reply });
                                }
                                Ok(other) => {
                                    deferred = Some(other);
                                    break;
                                }
                                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
                            }
                        }
                    }
                    FlushPolicy::Async => {
                        let deadline = Instant::now() + ASYNC_COALESCE_WINDOW;
                        while total_ops < ASYNC_MAX_BATCH_OPS {
                            match rx.try_recv() {
                                Ok(KvWriteCmd::Batch { seq, ops, reply }) => {
                                    total_ops += ops.len();
                                    pending.push(QueuedBatch { seq, ops, reply });
                                }
                                Ok(other) => {
                                    deferred = Some(other);
                                    break;
                                }
                                Err(TryRecvError::Empty) => {
                                    let now = Instant::now();
                                    if now >= deadline {
                                        break;
                                    }
                                    match rx.recv_deadline(deadline) {
                                        Ok(KvWriteCmd::Batch { seq, ops, reply }) => {
                                            total_ops += ops.len();
                                            pending.push(QueuedBatch { seq, ops, reply });
                                        }
                                        Ok(other) => {
                                            deferred = Some(other);
                                            break;
                                        }
                                        Err(_) => break,
                                    }
                                }
                                Err(TryRecvError::Disconnected) => break,
                            }
                        }
                    }
                }

                if matches!(flush_policy, FlushPolicy::Sync | FlushPolicy::GroupCommit) {
                    // Append coalesced batch to CRC32-protected sequential WAL and fsync ONCE
                    // (`sync_data`) instead of paying two redb CoW B-tree F_FULLFSYNCs per batch.
                    encode_wal_frame(&pending, &mut wal_buf);
                    let wal_res: Result<()> = wal_file
                        .write_all(&wal_buf)
                        .and_then(|()| wal_file.sync_data())
                        .map_err(RustMqError::Io);

                    if wal_res.is_ok() {
                        wal_bytes += wal_buf.len() as u64;
                        for batch in &pending {
                            for op in &batch.ops {
                                match op {
                                    KvBatchOp::Put {
                                        namespace,
                                        key,
                                        value,
                                    } => {
                                        wal_staged[namespace.idx()].insert(
                                            key.clone(),
                                            (batch.seq, Some(value.clone())),
                                        );
                                    }
                                    KvBatchOp::Delete { namespace, key } => {
                                        wal_staged[namespace.idx()]
                                            .insert(key.clone(), (batch.seq, None));
                                    }
                                }
                            }
                        }
                    }

                    for batch in pending.drain(..) {
                        if let Some(reply) = batch.reply {
                            let r = match &wal_res {
                                Ok(()) => Ok(()),
                                Err(e) => Err(RustMqError::Kv(e.to_string())),
                            };
                            reply.send(r);
                        }
                    }

                    // Periodically checkpoint deduplicated WAL state into redb B-tree so WAL
                    // stays bounded and recovery stays instant.
                    let elapsed = last_durable_sync.elapsed();
                    let need_ckpt = wal_bytes >= WAL_CHECKPOINT_MAX_BYTES
                        || staged_key_count(&wal_staged) >= WAL_CHECKPOINT_MAX_KEYS
                        || elapsed >= WAL_CHECKPOINT_MAX_INTERVAL
                        || (elapsed >= WAL_CHECKPOINT_INTERVAL && rx.is_empty());
                    if wal_res.is_ok()
                        && need_ckpt
                        && checkpoint_wal_to_redb(
                            &db,
                            &overlay,
                            &mut wal_file,
                            &mut wal_staged,
                            &mut wal_bytes,
                        )
                        .is_ok()
                    {
                        last_durable_sync = Instant::now();
                    }
                } else {
                    let force_durable = deferred.is_some()
                        || last_durable_sync.elapsed() >= ASYNC_DURABLE_SYNC_INTERVAL;

                    let commit_res = commit_coalesced(&db, &overlay, &pending, force_durable);
                    if commit_res.is_ok() {
                        if force_durable {
                            last_durable_sync = Instant::now();
                            dirty_since_sync = false;
                        } else {
                            dirty_since_sync = true;
                        }
                    }

                    for batch in pending.drain(..) {
                        if let Some(reply) = batch.reply {
                            let r = match &commit_res {
                                Ok(()) => Ok(()),
                                Err(e) => Err(RustMqError::Kv(e.to_string())),
                            };
                            reply.send(r);
                        }
                    }
                }
            }
            KvWriteCmd::Flush { reply } => {
                let mut res = checkpoint_wal_to_redb(
                    &db,
                    &overlay,
                    &mut wal_file,
                    &mut wal_staged,
                    &mut wal_bytes,
                );
                if res.is_ok() && dirty_since_sync {
                    res = durable_checkpoint(&db);
                }
                if res.is_ok() {
                    last_durable_sync = Instant::now();
                    dirty_since_sync = false;
                }
                reply.send(res);
            }
            KvWriteCmd::Shutdown { reply } => {
                // Drain any remaining queued batches before exiting so shutdown never loses data.
                while let Ok(cmd) = rx.try_recv() {
                    if let KvWriteCmd::Batch { seq, ops, reply } = cmd {
                        pending.push(QueuedBatch { seq, ops, reply });
                    }
                }
                let mut final_res = checkpoint_wal_to_redb(
                    &db,
                    &overlay,
                    &mut wal_file,
                    &mut wal_staged,
                    &mut wal_bytes,
                );
                if final_res.is_ok() && !pending.is_empty() {
                    final_res = commit_coalesced(&db, &overlay, &pending, true);
                    for batch in pending.drain(..) {
                        if let Some(rtx) = batch.reply {
                            let r = match &final_res {
                                Ok(()) => Ok(()),
                                Err(e) => Err(RustMqError::Kv(e.to_string())),
                            };
                            rtx.send(r);
                        }
                    }
                    if final_res.is_ok() {
                        dirty_since_sync = false;
                    }
                }
                if final_res.is_ok() && dirty_since_sync {
                    final_res = durable_checkpoint(&db);
                }
                reply.send(final_res);
                break;
            }
        }
    }
}

fn durable_checkpoint(db: &Database) -> Result<()> {
    let mut txn = db.begin_write().map_err(map_redb_err)?;
    txn.set_durability(Durability::Immediate);
    txn.commit().map_err(map_redb_err)
}

fn commit_coalesced(
    db: &Database,
    overlay: &RwLock<OverlayState>,
    batches: &[QueuedBatch],
    durable: bool,
) -> Result<()> {
    // Coalesce multiple updates/deletes to the same `(namespace, key)` within this transaction
    // so short-lived put+delete pairs (e.g. instant publish+ack) collapse into minimal B-Tree work.
    type BorrowedNsTables<'a> = [BTreeMap<&'a [u8], (u64, Option<&'a [u8]>)>; 5];
    let mut per_ns: BorrowedNsTables<'_> = std::array::from_fn(|_| BTreeMap::new());
    for batch in batches {
        for op in &batch.ops {
            match op {
                KvBatchOp::Put {
                    namespace,
                    key,
                    value,
                } => {
                    per_ns[namespace.idx()].insert(key.as_slice(), (batch.seq, Some(value.as_slice())));
                }
                KvBatchOp::Delete { namespace, key } => {
                    per_ns[namespace.idx()].insert(key.as_slice(), (batch.seq, None));
                }
            }
        }
    }

    let mut write_txn = db.begin_write().map_err(map_redb_err)?;
    write_txn.set_durability(if durable {
        Durability::Immediate
    } else {
        Durability::None
    });

    for ns in KvNamespace::ALL {
        let changes = &per_ns[ns.idx()];
        if changes.is_empty() {
            continue;
        }
        let mut table = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        for (&key, &(_, val_opt)) in changes {
            match val_opt {
                Some(val) => {
                    table.insert(key, val).map_err(map_redb_err)?;
                }
                None => {
                    table.remove(key).map_err(map_redb_err)?;
                }
            }
        }
    }
    write_txn.commit().map_err(map_redb_err)?;

    // Prune committed entries from overlay only when no newer seq superseded them.
    let mut ov = overlay.write();
    for ns in KvNamespace::ALL {
        let changes = &per_ns[ns.idx()];
        if changes.is_empty() {
            continue;
        }
        let tbl = &mut ov.tables[ns.idx()];
        for (&key, &(committed_seq, _)) in changes {
            if let Some(&(cur_seq, _)) = tbl.get(key)
                && cur_seq <= committed_seq
            {
                tbl.remove(key);
            }
        }
    }
    Ok(())
}

/// Computes the smallest byte slice strictly greater than every slice sharing `prefix`.
fn next_prefix_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

fn map_redb_err<E: std::fmt::Display>(err: E) -> RustMqError {
    RustMqError::Kv(err.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustmq_config::FlushPolicy;
    use tempfile::tempdir;

    use super::{KvBatchOp, KvNamespace, KvStore, RedbKvStore};

    #[test]
    fn acid_crud_batch_and_domain_isolation() {
        let dir = tempdir().unwrap();
        let store = RedbKvStore::open(dir.path().join("meta.redb")).unwrap();

        store
            .put(KvNamespace::RabbitMqMeta, b"orders", b"rmq-queue")
            .unwrap();
        store
            .put(KvNamespace::RocketMqMeta, b"orders", b"rocket-topic")
            .unwrap();

        assert_eq!(
            store.get(KvNamespace::RabbitMqMeta, b"orders").unwrap(),
            Some(b"rmq-queue".to_vec())
        );
        assert_eq!(
            store.get(KvNamespace::RocketMqMeta, b"orders").unwrap(),
            Some(b"rocket-topic".to_vec())
        );

        store
            .write_batch(&[
                KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqOffsets,
                    key: b"grpA/topic1/0".to_vec(),
                    value: b"100".to_vec(),
                },
                KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqOffsets,
                    key: b"grpA/topic1/1".to_vec(),
                    value: b"200".to_vec(),
                },
                KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqOffsets,
                    key: b"grpB/topic1/0".to_vec(),
                    value: b"50".to_vec(),
                },
            ])
            .unwrap();

        let grp_a = store
            .scan_prefix(KvNamespace::RocketMqOffsets, b"grpA/")
            .unwrap();
        assert_eq!(grp_a.len(), 2);
        assert_eq!(grp_a[0].1, b"100");
        assert_eq!(grp_a[1].1, b"200");

        assert!(store.delete(KvNamespace::RabbitMqMeta, b"orders").unwrap());
        assert!(!store.delete(KvNamespace::RabbitMqMeta, b"orders").unwrap());
        assert_eq!(
            store.get(KvNamespace::RabbitMqMeta, b"orders").unwrap(),
            None
        );
        assert_eq!(
            store.get(KvNamespace::RocketMqMeta, b"orders").unwrap(),
            Some(b"rocket-topic".to_vec())
        );
    }

    #[tokio::test]
    async fn async_and_group_commit_policies_preserve_linearizable_reads_and_restart_recovery() {
        for policy in [FlushPolicy::Async, FlushPolicy::GroupCommit, FlushPolicy::Sync] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("kv.redb");
            let store = Arc::new(RedbKvStore::open_with_flush_policy(&path, policy).unwrap());
            assert_eq!(store.flush_policy(), policy);

            // Rapid writes + overwrites + deletes must be immediately visible via overlay.
            for i in 0..50u32 {
                let k = format!("k/{i:03}");
                let v = format!("v1-{i}");
                store
                    .write_batch_async(vec![KvBatchOp::Put {
                        namespace: KvNamespace::RabbitMqQueueState,
                        key: k.as_bytes().to_vec(),
                        value: v.as_bytes().to_vec(),
                    }])
                    .await
                    .unwrap();
            }
            assert_eq!(
                store
                    .get(KvNamespace::RabbitMqQueueState, b"k/010")
                    .unwrap()
                    .as_deref(),
                Some(b"v1-10".as_slice())
            );
            // Delete even keys and verify scan_prefix & range see exact overlay state immediately.
            let mut ops = Vec::new();
            for i in (0..50u32).step_by(2) {
                ops.push(KvBatchOp::Delete {
                    namespace: KvNamespace::RabbitMqQueueState,
                    key: format!("k/{i:03}").into_bytes(),
                });
            }
            let receipt = store.enqueue_batch(ops).unwrap();
            assert_eq!(
                store.get(KvNamespace::RabbitMqQueueState, b"k/010").unwrap(),
                None
            );
            let scanned = store
                .scan_prefix(KvNamespace::RabbitMqQueueState, b"k/")
                .unwrap();
            assert_eq!(scanned.len(), 25);
            let ranged = store
                .range(KvNamespace::RabbitMqQueueState, b"k/001", b"k/010")
                .unwrap();
            assert_eq!(ranged.len(), 5);
            receipt.wait().await.unwrap();

            store.flush().unwrap();
            store.close().await.unwrap();
            drop(store);

            // Reopen from disk and confirm full durability across restart.
            let reopened = RedbKvStore::open_with_flush_policy(&path, policy).unwrap();
            let persisted = reopened
                .scan_prefix(KvNamespace::RabbitMqQueueState, b"k/")
                .unwrap();
            assert_eq!(persisted.len(), 25);
            assert_eq!(
                reopened
                    .get(KvNamespace::RabbitMqQueueState, b"k/011")
                    .unwrap()
                    .as_deref(),
                Some(b"v1-11".as_slice())
            );
            assert_eq!(
                reopened
                    .get(KvNamespace::RabbitMqQueueState, b"k/010")
                    .unwrap(),
                None
            );
        }
    }

    #[test]
    fn wal_crash_recovery_replays_committed_frames_and_ignores_torn_tail() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("crash.redb");
        {
            let store = RedbKvStore::open_with_flush_policy(&path, FlushPolicy::GroupCommit)
                .unwrap();
            store
                .put(KvNamespace::RabbitMqMeta, b"base", b"keep")
                .unwrap();
            store
                .put(KvNamespace::RabbitMqQueueState, b"del_me", b"old")
                .unwrap();
            store.flush().unwrap();
        }

        // Simulate a hard crash after WAL frames were synced but before redb checkpoint ran,
        // followed by a partial/corrupt tail frame.
        let mut frame1 = Vec::new();
        super::encode_wal_frame(
            &[super::QueuedBatch {
                seq: 1,
                ops: vec![
                    KvBatchOp::Put {
                        namespace: KvNamespace::RabbitMqQueueState,
                        key: b"recovered_1".to_vec(),
                        value: b"val_1".to_vec(),
                    },
                    KvBatchOp::Put {
                        namespace: KvNamespace::RocketMqOffsets,
                        key: b"off_1".to_vec(),
                        value: b"42".to_vec(),
                    },
                    KvBatchOp::Delete {
                        namespace: KvNamespace::RabbitMqQueueState,
                        key: b"del_me".to_vec(),
                    },
                ],
                reply: None,
            }],
            &mut frame1,
        );
        // Append a torn tail frame (bad CRC / truncated body).
        frame1.extend_from_slice(&super::WAL_MAGIC);
        frame1.extend_from_slice(&99u32.to_le_bytes());
        frame1.extend_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
        frame1.extend_from_slice(b"partial-unflushed");

        let wal_path = super::wal_path_for(&path);
        std::fs::write(&wal_path, &frame1).unwrap();

        let reopened =
            RedbKvStore::open_with_flush_policy(&path, FlushPolicy::GroupCommit).unwrap();
        assert_eq!(
            reopened.get(KvNamespace::RabbitMqMeta, b"base").unwrap(),
            Some(b"keep".to_vec())
        );
        assert_eq!(
            reopened
                .get(KvNamespace::RabbitMqQueueState, b"recovered_1")
                .unwrap(),
            Some(b"val_1".to_vec())
        );
        assert_eq!(
            reopened
                .get(KvNamespace::RocketMqOffsets, b"off_1")
                .unwrap(),
            Some(b"42".to_vec())
        );
        assert_eq!(
            reopened
                .get(KvNamespace::RabbitMqQueueState, b"del_me")
                .unwrap(),
            None
        );
        // WAL must be truncated back to 0 bytes after successful recovery checkpoint.
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 0);
    }
}
