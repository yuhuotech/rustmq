//! `RocketMqBroker` — complete RocketMQ 4.x & 5.x core messaging engine.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rustmq_common::{Result, RustMqError, crc32, now_millis};
use rustmq_config::RustMqConfig;
use rustmq_storage::{
    CONSUME_QUEUE_ENTRY_SIZE, ConsumeQueueEntry, FixedIndexLog, HashIndexLog, KvBatchOp,
    KvCommitReceipt, KvNamespace, KvStore, RedbKvStore, SegmentLog, StorageHub, index_key_hash,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::acl::{
    ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, verify_grpc_v2_signature,
    verify_grpc_v2_signature_for_session, verify_signature,
};
use crate::client_registry::{ClientRegistry, ConsumerGroupState};
use crate::constants::{
    AUTO_CREATE_TOPIC_KEY_TOPIC, DEFAULT_CLIENT_EXPIRE_MS, DEFAULT_MQ_LOCK_TTL_MS,
    DEFAULT_TRANSACTION_CHECK_INTERVAL_MS, DEFAULT_TRANSACTION_CHECK_MAX,
    DEFAULT_TRANSACTION_TIMEOUT_MS, DLQ_GROUP_TOPIC_PREFIX, NAME_VALUE_SEPARATOR, PERM_INHERIT,
    PERM_READ, PERM_WRITE, PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS, PROPERTY_CLUSTER,
    PROPERTY_CORRELATION_ID, PROPERTY_DELAY_TIME_LEVEL, PROPERTY_DLQ_ORIGIN_MESSAGE_ID,
    PROPERTY_DLQ_ORIGIN_TOPIC, PROPERTY_FIRST_POP_TIME, PROPERTY_INNER_MULTI_DISPATCH,
    PROPERTY_KEYS, PROPERTY_MESSAGE_REPLY_TO_CLIENT, PROPERTY_MESSAGE_TYPE,
    PROPERTY_ORIGIN_MESSAGE_ID, PROPERTY_POP_CK, PROPERTY_PRODUCER_GROUP, PROPERTY_REAL_QUEUE_ID,
    PROPERTY_REAL_TOPIC, PROPERTY_RETRY_TOPIC, PROPERTY_SEPARATOR, PROPERTY_SHARDING_KEY,
    PROPERTY_TAGS, PROPERTY_TIMER_DELAY_MS, PROPERTY_TIMER_DELAY_SEC, PROPERTY_TIMER_DELIVER_MS,
    PROPERTY_TIMER_DEQUEUE_MS, PROPERTY_TIMER_ENQUEUE_MS, PROPERTY_TRANSACTION_ID,
    PROPERTY_TRANSACTION_PREPARED, PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET,
    PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, PULL_SYS_FLAG_COMMIT_OFFSET, PULL_SYS_FLAG_SUSPEND,
    RETRY_GROUP_TOPIC_PREFIX, RMQ_SYS_TIMER_TOPIC, RMQ_SYS_TRANS_HALF_TOPIC,
    RMQ_SYS_TRANS_OP_HALF_TOPIC, SCHEDULE_TOPIC, SYS_FLAG_TRANSACTION_COMMIT_TYPE,
    SYS_FLAG_TRANSACTION_PREPARED_TYPE, SYS_FLAG_TRANSACTION_TYPE_MASK, dlq_topic, is_lmq,
    is_system_topic, qualify_with_namespace, retry_topic,
};
use crate::message::{
    MessageExt, decode_batch_messages_bytes, decode_message_id, encode_message_id,
    encode_message_id_into, java_string_hash_code, parse_raw_batch_items, validate_properties,
};
use crate::sql92::Sql92Expr;
use crate::types::{
    BrokerError, BrokerResult, BrokerRuntimeStats, BrokerStorageOptions, ClientConnectionInfo,
    ClientHeartbeat, ClusterBrokerEndpoint, ConsumeStatsInfo, EndTransactionRequest, MessageQueue,
    OffsetWrapper, PopCheckPoint, PopMessageItem, PopMessageRequest, PopMessageResult,
    PullMessageRequest, PullMessageResult, PullRawMessageResult, PullStatus, PutBatchRawRequest,
    PutBatchRawResult, PutBatchRequest, PutMessageRequest,
    PutMessageResult, QueueTimeSpan, RocketMetaReplicationHook, RocketReplicatedCommand,
    RocketSyncDataCommitHook, SendMsgBackRequest, SubscriptionFilter, SubscriptionGroupConfig,
    TopicConfig, TopicOffsetInfo, TransactionCheckEvent, TransactionCommitState,
};

const KV_PREFIX_TOPIC: &str = "topic/";
const KV_PREFIX_TOPIC_TOMBSTONE: &str = "topic_tombstone/";
const KV_PREFIX_SUB_GROUP: &str = "sub_group/";
const KV_PREFIX_KV_CONFIG: &str = "kv_config/";
const KV_PREFIX_ACL: &str = "acl/";
const KV_PREFIX_BROKER_CFG: &str = "broker_cfg/";
const KV_PREFIX_DELAY: &str = "delay/";
const KV_PREFIX_TX_HALF: &str = "tx_half/";
const KV_PREFIX_POP_CK: &str = "pop_ck/";
const KV_PREFIX_POP_OFFSET: &str = "pop_offset/";
const KV_PREFIX_OFFSET: &str = "offset/";
const KV_KEY_CLEAN_COMMIT_OFFSET: &[u8] = b"meta/clean_commit_offset";
const UNIQ_INDEX_PREFIX: &str = "#UNIQ#";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DelayedTask {
    deliver_ms: u64,
    seq: u64,
    commit_log_offset: i64,
    real_topic: String,
    real_queue_id: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HalfTxEntry {
    commit_log_offset: i64,
    tran_state_table_offset: i64,
    producer_group: String,
    real_topic: String,
    real_queue_id: i32,
    msg_id: String,
    offset_msg_id: String,
    transaction_id: String,
    born_ms: u64,
    next_check_ms: u64,
    check_times: u32,
}

const MAX_CQ_COALESCE_MSGS: usize = 1024;
const KEY_INDEXER_CHANNEL_CAP: usize = 16_384;
const KEY_INDEXER_MAX_BATCH_KEYS: usize = 32_768;

struct StagedCqMsg {
    encoded: BytesMut,
    store_timestamp_override: Option<i64>,
    born_timestamp_raw: i64,
    born_v6: bool,
    tags_code: i64,
    uniq_key: Option<Arc<str>>,
    extra_keys: Vec<Arc<str>>,
    lmq_targets: Option<String>,
    reply_msg: Option<Box<MessageExt>>,
}

struct StagedCommitMeta {
    queue_offset: i64,
    store_timestamp: i64,
    wire_size: i32,
    tags_code: i64,
    uniq_key: Option<Arc<str>>,
    extra_keys: Vec<Arc<str>>,
    lmq_targets: Option<String>,
    reply_msg: Option<Box<MessageExt>>,
}

enum PendingCqReply {
    Full(oneshot::Sender<BrokerResult<Vec<PutMessageResult>>>),
    CompactBatch(oneshot::Sender<BrokerResult<PutBatchRawResult>>),
}

impl PendingCqReply {
    fn send_err(self, err: BrokerError) {
        match self {
            Self::Full(tx) => {
                let _ = tx.send(Err(err));
            }
            Self::CompactBatch(tx) => {
                let _ = tx.send(Err(err));
            }
        }
    }
}

struct PendingCqPut {
    items: Vec<StagedCqMsg>,
    reply: PendingCqReply,
}

struct ConsumeQueueHandle {
    log: FixedIndexLog<CONSUME_QUEUE_ENTRY_SIZE>,
    write_lock: AsyncMutex<()>,
    pending_puts: Mutex<VecDeque<PendingCqPut>>,
    notify: Arc<Notify>,
    last_update_ms: AtomicU64,
}

struct PendingKeyEntry {
    topic: Arc<str>,
    key: Arc<str>,
    is_uniq: bool,
    phy_offset: u64,
    store_ts: i64,
}

type IndexBatchEntries = Arc<[PendingKeyEntry]>;

#[derive(Default)]
struct PendingKeyIndexState {
    next_seq: u64,
    batches: VecDeque<(u64, IndexBatchEntries)>,
}

enum KeyIndexCmd {
    Batch {
        seq: u64,
        entries: IndexBatchEntries,
    },
    Shutdown {
        reply: std_mpsc::SyncSender<()>,
    },
}

/// Asynchronous background `HashIndexLog` writer with linearizable in-memory Read-Your-Writes.
///
/// Mirrors Apache RocketMQ's asynchronous `ReputMessageService` index builder: producers push
/// compact `(topic, key, is_uniq, phy, ts)` batches with shared `Arc<str>` and zero composite
/// string formatting, while a dedicated OS thread hashes into a reusable scratch buffer and
/// flushes coalesced 32K-key waves via `put_hashes_batch`.
struct AsyncKeyIndexer {
    hash_index: Arc<HashIndexLog>,
    pending: Arc<RwLock<PendingKeyIndexState>>,
    tx: std_mpsc::SyncSender<KeyIndexCmd>,
    stopped: AtomicBool,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

impl AsyncKeyIndexer {
    fn start(hash_index: Arc<HashIndexLog>) -> Result<Self> {
        let pending = Arc::new(RwLock::new(PendingKeyIndexState::default()));
        let (tx, rx) = std_mpsc::sync_channel::<KeyIndexCmd>(KEY_INDEXER_CHANNEL_CAP);
        let worker_idx = Arc::clone(&hash_index);
        let worker_pending = Arc::clone(&pending);
        let handle = thread::Builder::new()
            .name("rustmq-rocket-indexer".into())
            .spawn(move || run_key_indexer_worker(worker_idx, worker_pending, rx))
            .map_err(RustMqError::Io)?;
        Ok(Self {
            hash_index,
            pending,
            tx,
            stopped: AtomicBool::new(false),
            worker: Mutex::new(Some(handle)),
        })
    }

    fn enqueue(&self, entries: Vec<PendingKeyEntry>) {
        if entries.is_empty() || self.stopped.load(Ordering::Acquire) {
            return;
        }
        let shared: IndexBatchEntries = Arc::from(entries);
        let seq = {
            let mut st = self.pending.write();
            st.next_seq += 1;
            let seq = st.next_seq;
            st.batches.push_back((seq, Arc::clone(&shared)));
            seq
        };
        if self
            .tx
            .send(KeyIndexCmd::Batch {
                seq,
                entries: shared,
            })
            .is_err()
        {
            let mut st = self.pending.write();
            st.batches.retain(|(s, _)| *s != seq);
        }
    }

    /// Queries both uncommitted in-memory pending batches and on-disk `HashIndexLog`, newest first.
    /// Reads `pending` strictly BEFORE `hash_index`; because the worker persists to `hash_index`
    /// strictly BEFORE pruning `pending`, every enqueued entry is guaranteed visible.
    fn query_merged(
        &self,
        key: &str,
        max_num: usize,
        begin_ts: i64,
        end_ts: i64,
    ) -> Result<Vec<u64>> {
        let mut results: Vec<u64> = Vec::new();
        {
            let uniq_lookup = key.strip_prefix(UNIQ_INDEX_PREFIX);
            let topic_key_lookup = if uniq_lookup.is_none() {
                key.split_once('#')
            } else {
                None
            };
            let st = self.pending.read();
            'outer: for (_, batch) in st.batches.iter().rev() {
                for entry in batch.iter().rev() {
                    if entry.store_ts < begin_ts || entry.store_ts > end_ts {
                        continue;
                    }
                    let matched = if let Some(uniq) = uniq_lookup {
                        entry.is_uniq && entry.key.as_ref() == uniq
                    } else if let Some((t, k)) = topic_key_lookup {
                        entry.topic.as_ref() == t && entry.key.as_ref() == k
                    } else {
                        false
                    };
                    if matched {
                        results.push(entry.phy_offset);
                        if results.len() >= max_num {
                            break 'outer;
                        }
                    }
                }
            }
        }
        if results.len() >= max_num {
            return Ok(results);
        }
        let disk = self.hash_index.query_key(
            key,
            max_num.saturating_sub(results.len()).max(1),
            begin_ts,
            end_ts,
        )?;
        results.extend(disk);
        results.truncate(max_num);
        Ok(results)
    }

    async fn flush_and_stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        let (rtx, rrx) = std_mpsc::sync_channel(1);
        if self.tx.send(KeyIndexCmd::Shutdown { reply: rtx }).is_ok() {
            let _ = tokio::task::spawn_blocking(move || rrx.recv()).await;
        }
        let handle = self.worker.lock().take();
        if let Some(h) = handle {
            let _ = tokio::task::spawn_blocking(move || h.join()).await;
        }
    }
}

impl Drop for AsyncKeyIndexer {
    fn drop(&mut self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            let (rtx, rrx) = std_mpsc::sync_channel(1);
            if self.tx.send(KeyIndexCmd::Shutdown { reply: rtx }).is_ok() {
                let _ = rrx.recv();
            }
        }
        if let Some(h) = self.worker.lock().take() {
            let _ = h.join();
        }
    }
}

fn run_key_indexer_worker(
    hash_index: Arc<HashIndexLog>,
    pending: Arc<RwLock<PendingKeyIndexState>>,
    rx: std_mpsc::Receiver<KeyIndexCmd>,
) {
    let mut batches: Vec<IndexBatchEntries> = Vec::with_capacity(128);
    let mut hashes: Vec<(i32, u64, i64)> = Vec::with_capacity(KEY_INDEXER_MAX_BATCH_KEYS * 2);
    let mut scratch = String::with_capacity(128);

    let mut flush_wave = |batches: &mut Vec<IndexBatchEntries>, max_seq: u64| {
        if batches.is_empty() {
            return;
        }
        hashes.clear();
        for batch in batches.iter() {
            for entry in batch.iter() {
                scratch.clear();
                scratch.push_str(&entry.topic);
                scratch.push('#');
                scratch.push_str(&entry.key);
                hashes.push((index_key_hash(&scratch), entry.phy_offset, entry.store_ts));
                if entry.is_uniq {
                    scratch.clear();
                    scratch.push_str(UNIQ_INDEX_PREFIX);
                    scratch.push_str(&entry.key);
                    hashes.push((index_key_hash(&scratch), entry.phy_offset, entry.store_ts));
                }
            }
        }
        if let Err(e) = hash_index.put_hashes_batch(&hashes) {
            warn!(error = %e, count = hashes.len(), "async key indexer batch write failed");
        }
        batches.clear();

        let mut st = pending.write();
        while st.batches.front().is_some_and(|(s, _)| *s <= max_seq) {
            st.batches.pop_front();
        }
    };

    loop {
        let first = match rx.recv() {
            Ok(cmd) => cmd,
            Err(_) => break,
        };
        match first {
            KeyIndexCmd::Batch { seq, entries } => {
                let mut max_seq = seq;
                let mut total_keys = entries.len();
                batches.push(entries);
                let mut shutdown_reply: Option<std_mpsc::SyncSender<()>> = None;
                while total_keys < KEY_INDEXER_MAX_BATCH_KEYS {
                    match rx.try_recv() {
                        Ok(KeyIndexCmd::Batch { seq, entries }) => {
                            max_seq = max_seq.max(seq);
                            total_keys += entries.len();
                            batches.push(entries);
                        }
                        Ok(KeyIndexCmd::Shutdown { reply }) => {
                            shutdown_reply = Some(reply);
                            break;
                        }
                        Err(std_mpsc::TryRecvError::Empty | std_mpsc::TryRecvError::Disconnected) => {
                            break;
                        }
                    }
                }
                flush_wave(&mut batches, max_seq);
                if let Some(reply) = shutdown_reply {
                    let _ = reply.send(());
                    break;
                }
            }
            KeyIndexCmd::Shutdown { reply } => {
                let mut max_seq = 0u64;
                while let Ok(KeyIndexCmd::Batch { seq, entries }) = rx.try_recv() {
                    max_seq = max_seq.max(seq);
                    batches.push(entries);
                }
                flush_wave(&mut batches, max_seq);
                let _ = reply.send(());
                break;
            }
        }
    }
}

#[derive(Default)]
struct PopCheckpointInner {
    by_handle: HashMap<String, PopCheckPoint>,
    /// Checkpoints currently transitioning (invisible-time rotation, DLQ forwarding, or revive).
    /// They stay reserved in `by_queue` until finalized so concurrent acks never jump the
    /// committed consumer watermark past an unacked message.
    in_transition: HashMap<String, PopCheckPoint>,
    /// Per `(group, source_topic, queue_id)` ordered set of in-flight `(queue_offset, receipt_handle)`
    /// so `min_inflight_offset` runs in O(1) without scanning all checkpoints.
    by_queue: HashMap<(String, String, i32), BTreeSet<(i64, String)>>,
    /// Ordered by `(expire_at_ms, receipt_handle)` so 20 Hz revive checks are O(1) when idle
    /// and O(expired log N) when checkpoints expire.
    by_expire: BTreeSet<(u64, String)>,
}

#[derive(Default)]
struct PopCheckpointStore {
    inner: Mutex<PopCheckpointInner>,
}

impl PopCheckpointStore {
    fn insert(&self, ck: PopCheckPoint) {
        let mut inner = self.inner.lock();
        if let Some(old) = inner.by_handle.remove(&ck.receipt_handle) {
            Self::remove_indices(&mut inner, &old);
        }
        if let Some(old) = inner.in_transition.remove(&ck.receipt_handle) {
            Self::remove_queue_index(&mut inner, &old);
        }
        Self::insert_active(&mut inner, ck);
    }

    fn insert_active(inner: &mut PopCheckpointInner, ck: PopCheckPoint) {
        let qkey = (ck.group.clone(), ck.source_topic.clone(), ck.queue_id);
        inner
            .by_queue
            .entry(qkey)
            .or_default()
            .insert((ck.queue_offset, ck.receipt_handle.clone()));
        inner
            .by_expire
            .insert((ck.expire_at_ms, ck.receipt_handle.clone()));
        inner.by_handle.insert(ck.receipt_handle.clone(), ck);
    }

    /// Atomically validates group/topic ownership under the lock before removing the checkpoint,
    /// preventing concurrent callers from transiently losing a valid checkpoint on bad requests.
    fn remove_matching(
        &self,
        receipt_handle: &str,
        group: &str,
        topic: &str,
    ) -> BrokerResult<PopCheckPoint> {
        let mut inner = self.inner.lock();
        let Some(existing) = inner.by_handle.get(receipt_handle) else {
            return Err(BrokerError::InvalidReceiptHandle(format!(
                "receipt handle not found or already expired/acked: '{receipt_handle}'"
            )));
        };
        if existing.group != group {
            return Err(BrokerError::InvalidReceiptHandle(
                "receipt handle group mismatch".into(),
            ));
        }
        if existing.topic != topic && existing.source_topic != topic {
            return Err(BrokerError::InvalidReceiptHandle(
                "receipt handle topic mismatch".into(),
            ));
        }
        let ck = inner.by_handle.remove(receipt_handle).expect("checked present");
        Self::remove_indices(&mut inner, &ck);
        Ok(ck)
    }

    /// Claims an active checkpoint for an in-flight transition (invisible rotation or DLQ forward),
    /// removing it from `by_handle` and `by_expire` while keeping its `(queue_offset, handle)`
    /// reserved in `by_queue` so concurrent acks cannot jump the committed watermark past it.
    fn claim_matching(
        &self,
        receipt_handle: &str,
        group: &str,
        topic: &str,
    ) -> BrokerResult<PopCheckPoint> {
        let mut inner = self.inner.lock();
        let Some(existing) = inner.by_handle.get(receipt_handle) else {
            return Err(BrokerError::InvalidReceiptHandle(format!(
                "receipt handle not found or already expired/acked: '{receipt_handle}'"
            )));
        };
        if existing.group != group {
            return Err(BrokerError::InvalidReceiptHandle(
                "receipt handle group mismatch".into(),
            ));
        }
        if existing.topic != topic && existing.source_topic != topic {
            return Err(BrokerError::InvalidReceiptHandle(
                "receipt handle topic mismatch".into(),
            ));
        }
        let ck = inner.by_handle.remove(receipt_handle).expect("checked present");
        inner
            .by_expire
            .remove(&(ck.expire_at_ms, ck.receipt_handle.clone()));
        inner
            .in_transition
            .insert(ck.receipt_handle.clone(), ck.clone());
        Ok(ck)
    }

    /// Claims all due expired checkpoints for the Pop revive worker while keeping their offsets
    /// reserved in `by_queue` until `%RETRY%` / `%DLQ%` write completes.
    fn claim_expired(&self, now_ms: u64) -> Vec<PopCheckPoint> {
        let mut inner = self.inner.lock();
        if inner
            .by_expire
            .first()
            .is_none_or(|&(exp, _)| exp > now_ms)
        {
            return Vec::new();
        }
        let mut due_keys = Vec::new();
        for &(exp, ref handle) in &inner.by_expire {
            if exp <= now_ms {
                due_keys.push((exp, handle.clone()));
            } else {
                break;
            }
        }
        let mut expired = Vec::with_capacity(due_keys.len());
        for (_, handle) in due_keys {
            if let Some(ck) = inner.by_handle.remove(&handle) {
                inner
                    .by_expire
                    .remove(&(ck.expire_at_ms, ck.receipt_handle.clone()));
                inner
                    .in_transition
                    .insert(ck.receipt_handle.clone(), ck.clone());
                expired.push(ck);
            }
        }
        expired
    }

    /// Atomically replaces a claimed checkpoint's old receipt handle with a rotated checkpoint
    /// without ever exposing a gap in `by_queue`. Returns `false` if a concurrent topic/group
    /// deletion or offset reset already invalidated the claimed checkpoint.
    fn complete_rotation(&self, old_handle: &str, new_ck: PopCheckPoint) -> bool {
        let mut inner = self.inner.lock();
        let Some(old) = inner.in_transition.remove(old_handle) else {
            return false;
        };
        Self::remove_queue_index(&mut inner, &old);
        Self::insert_active(&mut inner, new_ck);
        true
    }

    /// Releases a claimed checkpoint from `in_transition` and `by_queue`. Returns `true` if the
    /// checkpoint was still claimed (not invalidated concurrently by delete/reset).
    fn finish_claimed(&self, receipt_handle: &str) -> bool {
        let mut inner = self.inner.lock();
        let Some(old) = inner.in_transition.remove(receipt_handle) else {
            return false;
        };
        Self::remove_queue_index(&mut inner, &old);
        true
    }

    /// Restores a claimed checkpoint back to active state on transient error (e.g. failed KV/retry
    /// write). Does nothing if a concurrent delete/reset already invalidated it.
    fn restore_claimed(&self, ck: PopCheckPoint) -> bool {
        let mut inner = self.inner.lock();
        let Some(old) = inner.in_transition.remove(&ck.receipt_handle) else {
            return false;
        };
        Self::remove_queue_index(&mut inner, &old);
        Self::insert_active(&mut inner, ck);
        true
    }

    fn min_inflight_offset(
        &self,
        group: &str,
        source_topic: &str,
        queue_id: i32,
    ) -> Option<i64> {
        let inner = self.inner.lock();
        let key = (group.to_string(), source_topic.to_string(), queue_id);
        inner
            .by_queue
            .get(&key)
            .and_then(|set| set.first())
            .map(|&(min_off, _)| min_off)
    }

    fn remove_matching_predicate(
        &self,
        pred: impl Fn(&PopCheckPoint) -> bool,
    ) -> Vec<PopCheckPoint> {
        let mut inner = self.inner.lock();
        let active_handles: Vec<String> = inner
            .by_handle
            .iter()
            .filter(|(_, ck)| pred(ck))
            .map(|(h, _)| h.clone())
            .collect();
        let transition_handles: Vec<String> = inner
            .in_transition
            .iter()
            .filter(|(_, ck)| pred(ck))
            .map(|(h, _)| h.clone())
            .collect();
        let mut removed = Vec::with_capacity(active_handles.len() + transition_handles.len());
        for h in active_handles {
            if let Some(ck) = inner.by_handle.remove(&h) {
                Self::remove_indices(&mut inner, &ck);
                removed.push(ck);
            }
        }
        for h in transition_handles {
            if let Some(ck) = inner.in_transition.remove(&h) {
                Self::remove_queue_index(&mut inner, &ck);
                removed.push(ck);
            }
        }
        removed
    }

    fn remove_for_topic(&self, topic: &str) -> Vec<PopCheckPoint> {
        self.remove_matching_predicate(|ck| ck.topic == topic || ck.source_topic == topic)
    }

    fn remove_for_group(&self, group: &str) -> Vec<PopCheckPoint> {
        self.remove_matching_predicate(|ck| ck.group == group)
    }

    fn remove_for_group_topic(&self, group: &str, topic: &str) -> Vec<PopCheckPoint> {
        self.remove_matching_predicate(|ck| {
            ck.group == group && (ck.topic == topic || ck.source_topic == topic)
        })
    }

    fn remove_indices(inner: &mut PopCheckpointInner, ck: &PopCheckPoint) {
        inner
            .by_expire
            .remove(&(ck.expire_at_ms, ck.receipt_handle.clone()));
        Self::remove_queue_index(inner, ck);
    }

    fn remove_queue_index(inner: &mut PopCheckpointInner, ck: &PopCheckPoint) {
        let qkey = (ck.group.clone(), ck.source_topic.clone(), ck.queue_id);
        let remove_entry = if let Some(set) = inner.by_queue.get_mut(&qkey) {
            set.remove(&(ck.queue_offset, ck.receipt_handle.clone()));
            set.is_empty()
        } else {
            false
        };
        if remove_entry {
            inner.by_queue.remove(&qkey);
        }
    }
}

struct TxCheckListenerEntry {
    id: u64,
    access_key: Option<String>,
    tx: mpsc::UnboundedSender<TransactionCheckEvent>,
}

struct ClientPushChannelEntry {
    id: u64,
    access_key: Option<String>,
    tx: mpsc::UnboundedSender<MessageExt>,
}

/// Core RocketMQ 4.x & 5.x broker engine backed by `StorageHub`.
pub struct RocketMqBroker {
    cluster_name: String,
    broker_name: String,
    store_host: SocketAddr,
    auto_create_topic: AtomicBool,
    auto_create_sub_group: AtomicBool,
    acl_enabled: AtomicBool,
    enable_lmq: AtomicBool,
    namespace_isolation: AtomicBool,
    message_retention_hours: AtomicU64,
    retention_check_interval_secs: u64,
    delay_levels: RwLock<Vec<Duration>>,
    delay_levels_str: RwLock<String>,
    consume_queue_dir: PathBuf,
    cq_entries_per_segment: u64,
    boot_timestamp_ms: u64,

    meta_kv: Arc<RedbKvStore>,
    commit_log: Arc<SegmentLog>,
    hash_index: Arc<HashIndexLog>,
    key_indexer: AsyncKeyIndexer,

    topics: DashMap<String, TopicConfig>,
    /// Per-topic minimum CommitLog offset barrier written on topic deletion so crash/CQ
    /// recovery never resurrects pre-deletion records into a recreated topic of the same name.
    topic_tombstones: DashMap<String, u64>,
    sub_groups: DashMap<String, SubscriptionGroupConfig>,
    offsets: DashMap<(String, String, i32), i64>,
    pop_offsets: DashMap<(String, String, i32), i64>,
    pop_locks: DashMap<(String, String), Arc<AsyncMutex<()>>>,
    pop_checkpoints: PopCheckpointStore,
    /// Strict FIFO Pop lock keyed by `(group, logical_topic, message_group)` -> `receipt_handle`.
    pop_fifo_locks: DashMap<(String, String, String), String>,
    kv_configs: DashMap<(String, String), String>,
    dynamic_broker_config: DashMap<String, String>,
    acls: DashMap<String, AclCredential>,
    consume_queues: DashMap<(String, i32), Arc<ConsumeQueueHandle>>,
    /// Serializes cold `FixedIndexLog::open` and topic directory deletion to prevent races.
    cq_open_lock: Mutex<()>,
    queue_notifiers: DashMap<(String, i32), Arc<Notify>>,

    delay_heap: Mutex<BinaryHeap<Reverse<(u64, u64, String)>>>,
    delay_notify: Arc<Notify>,
    delay_seq: AtomicU64,

    half_txs: DashMap<i64, HalfTxEntry>,
    /// Secondary O(1) index from `transaction_id` -> pending half-tx commit_log_offsets.
    half_tx_by_tx_id: DashMap<String, Vec<i64>>,
    /// Serializes `tx_half/` meta_kv updates (tx-check worker) against deletes (end_transaction)
    /// without holding a DashMap shard guard across blocking redb I/O.
    tx_kv_lock: Mutex<()>,
    tx_check_listeners: DashMap<String, Vec<TxCheckListenerEntry>>,
    tx_listener_seq: AtomicU64,
    tx_check_rr: AtomicU64,
    tx_timeout_ms: AtomicU64,
    tx_check_interval_ms: AtomicU64,

    client_push_channels: DashMap<String, Vec<ClientPushChannelEntry>>,
    client_push_seq: AtomicU64,

    meta_replication_hook: RwLock<Option<RocketMetaReplicationHook>>,
    sync_data_commit_hook: RwLock<Option<RocketSyncDataCommitHook>>,

    client_registry: ClientRegistry,
    cluster_brokers: RwLock<Vec<ClusterBrokerEndpoint>>,
    system_busy: AtomicBool,
    write_queue_rr: AtomicU64,
    pop_rr_counter: AtomicU64,
    msg_put_total: AtomicU64,
    msg_get_total: AtomicU64,

    shutdown_tx: watch::Sender<bool>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl RocketMqBroker {
    /// Opens and recovers the RocketMQ broker engine using `StorageHub`, spawning background
    /// workers for delayed/scheduled delivery, 2PC transaction checks, 5.x Pop revive,
    /// stale client reaping, and retention GC.
    pub fn open(cfg: &RustMqConfig, storage: Arc<StorageHub>) -> Result<Arc<Self>> {
        Self::open_with_storage_options(cfg, storage, BrokerStorageOptions::default())
    }

    /// Opens the RocketMQ broker engine with explicit low-level `HashIndexLog` and
    /// `ConsumeQueue` segment sizing options.
    pub fn open_with_storage_options(
        cfg: &RustMqConfig,
        storage: Arc<StorageHub>,
        storage_opts: BrokerStorageOptions,
    ) -> Result<Arc<Self>> {
        let commit_log = storage.rocketmq_commit_log().ok_or_else(|| {
            RustMqError::Config(
                "RocketMQ engine cannot open because rocketmq.enabled is false in StorageHub"
                    .into(),
            )
        })?;
        let meta_kv = storage.meta_kv();
        let delay_levels = cfg.rocketmq_delay_durations()?;
        let consume_queue_dir = cfg.rocketmq_data_dir().join("consumequeue");
        fs::create_dir_all(&consume_queue_dir)?;

        let index_dir = cfg.rocketmq_data_dir().join("index");
        let index_dir_had_files = dir_has_hidx_files(&index_dir);
        let hash_index = Arc::new(HashIndexLog::open(&index_dir, storage_opts.hash_index_config)?);
        let key_indexer = AsyncKeyIndexer::start(Arc::clone(&hash_index))?;

        let broker_name = format!("broker-{}", cfg.node.node_id);
        let advertise_ip: IpAddr = cfg
            .cluster
            .advertise_addr
            .parse()
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let store_host = SocketAddr::new(advertise_ip, cfg.rocketmq.broker_listen_addr.port());

        let local_endpoint = ClusterBrokerEndpoint {
            broker_name: broker_name.clone(),
            broker_id: 0,
            broker_addr: format!(
                "{}:{}",
                cfg.cluster.advertise_addr,
                cfg.rocketmq.broker_listen_addr.port()
            ),
            grpc_addr: format!(
                "{}:{}",
                cfg.cluster.advertise_addr,
                cfg.rocketmq.grpc_proxy_listen_addr.port()
            ),
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let broker = Arc::new(Self {
            cluster_name: cfg.rocketmq.cluster_name.clone(),
            broker_name,
            store_host,
            auto_create_topic: AtomicBool::new(cfg.rocketmq.auto_create_topic),
            auto_create_sub_group: AtomicBool::new(cfg.rocketmq.auto_create_subscription_group),
            acl_enabled: AtomicBool::new(cfg.rocketmq.acl_enabled),
            enable_lmq: AtomicBool::new(cfg.rocketmq.enable_lmq),
            namespace_isolation: AtomicBool::new(cfg.rocketmq.namespace_isolation),
            message_retention_hours: AtomicU64::new(u64::from(cfg.rocketmq.message_retention_hours)),
            retention_check_interval_secs: cfg.storage.retention_check_interval_secs.max(1),
            delay_levels: RwLock::new(delay_levels),
            delay_levels_str: RwLock::new(cfg.rocketmq.delay_levels.clone()),
            consume_queue_dir,
            cq_entries_per_segment: storage_opts.cq_entries_per_segment.max(1),
            boot_timestamp_ms: now_millis(),
            meta_kv,
            commit_log,
            hash_index,
            key_indexer,
            topics: DashMap::new(),
            topic_tombstones: DashMap::new(),
            sub_groups: DashMap::new(),
            offsets: DashMap::new(),
            pop_offsets: DashMap::new(),
            pop_locks: DashMap::new(),
            pop_checkpoints: PopCheckpointStore::default(),
            pop_fifo_locks: DashMap::new(),
            kv_configs: DashMap::new(),
            dynamic_broker_config: DashMap::new(),
            acls: DashMap::new(),
            consume_queues: DashMap::new(),
            cq_open_lock: Mutex::new(()),
            queue_notifiers: DashMap::new(),
            delay_heap: Mutex::new(BinaryHeap::new()),
            delay_notify: Arc::new(Notify::new()),
            delay_seq: AtomicU64::new(1),
            half_txs: DashMap::new(),
            half_tx_by_tx_id: DashMap::new(),
            tx_kv_lock: Mutex::new(()),
            tx_check_listeners: DashMap::new(),
            tx_listener_seq: AtomicU64::new(1),
            tx_check_rr: AtomicU64::new(0),
            tx_timeout_ms: AtomicU64::new(DEFAULT_TRANSACTION_TIMEOUT_MS),
            tx_check_interval_ms: AtomicU64::new(DEFAULT_TRANSACTION_CHECK_INTERVAL_MS),
            client_push_channels: DashMap::new(),
            client_push_seq: AtomicU64::new(1),
            meta_replication_hook: RwLock::new(None),
            sync_data_commit_hook: RwLock::new(None),
            client_registry: ClientRegistry::new(DEFAULT_CLIENT_EXPIRE_MS, DEFAULT_MQ_LOCK_TTL_MS),
            cluster_brokers: RwLock::new(vec![local_endpoint]),
            system_busy: AtomicBool::new(false),
            write_queue_rr: AtomicU64::new(0),
            pop_rr_counter: AtomicU64::new(0),
            msg_put_total: AtomicU64::new(0),
            msg_get_total: AtomicU64::new(0),
            shutdown_tx,
            workers: Mutex::new(Vec::new()),
        });

        // Seed static ACL accounts from configuration before overlaying persisted dynamic updates.
        for acc in &cfg.rocketmq.acl_accounts {
            let cred = AclCredential::from(acc);
            broker.acls.insert(cred.access_key.clone(), cred);
        }

        broker.load_persisted_state()?;
        broker.ensure_system_topics()?;
        broker.recover_consume_queues_and_indexes(index_dir_had_files)?;
        broker.spawn_background_workers(shutdown_rx);

        info!(
            cluster = %broker.cluster_name,
            broker = %broker.broker_name,
            topics = broker.topics.len(),
            sub_groups = broker.sub_groups.len(),
            offsets = broker.offsets.len(),
            index_files = broker.hash_index.file_count(),
            "RocketMqBroker opened and recovered"
        );

        Ok(broker)
    }

    /// Gracefully stops background workers, flushes ConsumeQueues & HashIndexLog, and records a clean checkpoint.
    pub async fn shutdown(&self) -> Result<()> {
        let _ = self.shutdown_tx.send(true);
        self.delay_notify.notify_waiters();

        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.workers.lock();
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.await;
        }

        for entry in self.consume_queues.iter() {
            entry.value().log.sync()?;
        }
        self.key_indexer.flush_and_stop().await;
        self.hash_index.sync()?;
        self.commit_log.sync().await?;
        let clean_offset = self.commit_log.committed_offset();
        self.meta_kv.put(
            KvNamespace::RocketMqMeta,
            KV_KEY_CLEAN_COMMIT_OFFSET,
            &clean_offset.to_be_bytes(),
        )?;
        Ok(())
    }

    pub fn cluster_name(&self) -> &str {
        &self.cluster_name
    }

    pub fn broker_name(&self) -> &str {
        &self.broker_name
    }

    pub fn store_host(&self) -> SocketAddr {
        self.store_host
    }

    pub fn acl_enabled(&self) -> bool {
        self.acl_enabled.load(Ordering::Acquire)
    }

    pub fn enable_lmq(&self) -> bool {
        self.enable_lmq.load(Ordering::Acquire)
    }

    pub fn namespace_isolation(&self) -> bool {
        self.namespace_isolation.load(Ordering::Acquire)
    }

    /// Scopes `name` under `namespace` (`{namespace}%{name}`) when `namespace_isolation` is enabled.
    pub fn qualify_resource(&self, namespace: &str, name: &str) -> String {
        if !self.namespace_isolation() {
            return name.to_string();
        }
        qualify_with_namespace(namespace, name)
    }

    /// Returns whether automatic topic creation (`TBW102`) is currently enabled.
    pub fn auto_create_topic_enabled(&self) -> bool {
        self.auto_create_topic.load(Ordering::Acquire)
    }

    /// Returns the number of segmented `.hidx` files currently managed by `HashIndexLog`.
    pub fn hash_index_file_count(&self) -> usize {
        self.hash_index.file_count()
    }

    /// Updates live Multi-Raft / cluster broker endpoints served by Embedded NameServer and 5.x `QueryRoute`.
    pub fn update_cluster_brokers(&self, brokers: Vec<ClusterBrokerEndpoint>) {
        if brokers.is_empty() {
            return;
        }
        *self.cluster_brokers.write() = brokers;
    }

    /// Returns the active cluster broker endpoint list.
    pub fn cluster_brokers(&self) -> Vec<ClusterBrokerEndpoint> {
        self.cluster_brokers.read().clone()
    }

    /// Registers or updates an external broker endpoint (e.g. from NameServer `REGISTER_BROKER`).
    pub fn register_external_broker(&self, mut endpoint: ClusterBrokerEndpoint) {
        let mut brokers = self.cluster_brokers.write();
        if let Some(existing) = brokers
            .iter_mut()
            .find(|b| b.broker_name == endpoint.broker_name && b.broker_id == endpoint.broker_id)
        {
            if endpoint.grpc_addr.is_empty() && !existing.grpc_addr.is_empty() {
                endpoint.grpc_addr = existing.grpc_addr.clone();
            }
            *existing = endpoint;
        } else {
            if endpoint.grpc_addr.is_empty() {
                endpoint.grpc_addr = endpoint.broker_addr.clone();
            }
            brokers.push(endpoint);
        }
    }

    /// Removes an external broker endpoint (`UNREGISTER_BROKER`).
    pub fn unregister_external_broker(&self, broker_name: &str, broker_id: u64) {
        let mut brokers = self.cluster_brokers.write();
        if brokers.len() <= 1 {
            return;
        }
        brokers.retain(|b| !(b.broker_name == broker_name && b.broker_id == broker_id));
    }

    /// Backpressure hook: when `busy == true`, write paths fail fast with `BrokerError::SystemBusy`.
    pub fn set_system_busy(&self, busy: bool) {
        self.system_busy.store(busy, Ordering::Release);
    }

    pub fn is_system_busy(&self) -> bool {
        self.system_busy.load(Ordering::Acquire)
    }

    /// Configures 2PC transaction check timeout & loop interval (useful for tuning and fast integration tests).
    pub fn set_transaction_timing(&self, timeout: Duration, check_interval: Duration) {
        self.tx_timeout_ms
            .store(timeout.as_millis().max(10) as u64, Ordering::Release);
        self.tx_check_interval_ms
            .store(check_interval.as_millis().max(10) as u64, Ordering::Release);
    }

    // -------------------------------------------------------------------------
    // ACL management & fine-grained authorization
    // -------------------------------------------------------------------------

    pub fn upsert_acl_account(&self, cred: AclCredential) -> BrokerResult<()> {
        if cred.access_key.trim().is_empty() || cred.secret_key.is_empty() {
            return Err(BrokerError::InvalidArgument(
                "ACL access_key and secret_key cannot be empty".into(),
            ));
        }
        let key = format!("{KV_PREFIX_ACL}{}", cred.access_key);
        let raw = serde_json::to_vec(&cred).map_err(|e| BrokerError::Internal(e.to_string()))?;
        self.meta_kv
            .put(KvNamespace::RocketMqMeta, key.as_bytes(), &raw)?;
        self.acls.insert(cred.access_key.clone(), cred);
        Ok(())
    }

    pub fn upsert_acl_credential(&self, cred: AclCredential) -> BrokerResult<()> {
        self.upsert_acl_account(cred)
    }

    pub fn delete_acl_account(&self, access_key: &str) -> BrokerResult<bool> {
        if access_key.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "ACL access_key cannot be empty".into(),
            ));
        }
        let key = format!("{KV_PREFIX_ACL}{access_key}");
        let existed_kv = self.meta_kv.delete(KvNamespace::RocketMqMeta, key.as_bytes())?;
        let existed_mem = self.acls.remove(access_key).is_some();
        Ok(existed_kv || existed_mem)
    }

    pub fn all_acl_accounts(&self) -> Vec<AclCredential> {
        let mut list: Vec<AclCredential> = self.acls.iter().map(|e| e.value().clone()).collect();
        list.sort_by(|a, b| a.access_key.cmp(&b.access_key));
        list
    }

    pub fn verify_acl(
        &self,
        ext_fields: &BTreeMap<String, String>,
        body: &[u8],
    ) -> BrokerResult<()> {
        self.authorize_acl(ext_fields, body, None, None, false, false)
    }

    /// Verifies BOTH RocketMQ HmacSHA1 signature AND fine-grained Topic/Group `PUB`/`SUB`/`DENY`
    /// permissions when `acl_enabled` is true.
    pub fn authorize_acl(
        &self,
        ext_fields: &BTreeMap<String, String>,
        body: &[u8],
        topic: Option<&str>,
        group: Option<&str>,
        need_pub: bool,
        need_sub: bool,
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        let cred = self.authenticate_acl(ext_fields, body)?;
        cred.check_permissions(topic, group, need_pub, need_sub)
    }

    /// Verifies RocketMQ Remoting ACL signature and returns the authenticated credential
    /// so callers checking multiple topics/groups/LMQ targets verify HMAC once.
    pub fn authenticate_acl_cred(
        &self,
        ext_fields: &BTreeMap<String, String>,
        body: &[u8],
    ) -> BrokerResult<AclCredential> {
        self.authenticate_acl(ext_fields, body)
    }

    /// Verifies RocketMQ Remoting credentials and requires either PUB or SUB access to `topic`
    /// (allowing `TBW102` route discovery when `auto_create_topic` is enabled).
    pub fn authorize_acl_route(
        &self,
        ext_fields: &BTreeMap<String, String>,
        body: &[u8],
        topic: &str,
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        let cred = self.authenticate_acl(ext_fields, body)?;
        if cred.admin {
            return Ok(());
        }
        if topic == AUTO_CREATE_TOPIC_KEY_TOPIC && self.auto_create_topic.load(Ordering::Acquire) {
            return Ok(());
        }
        if cred.check_permissions(Some(topic), None, true, false).is_ok()
            || cred.check_permissions(Some(topic), None, false, true).is_ok()
        {
            return Ok(());
        }
        Err(BrokerError::NoPermission(format!(
            "ACL access_key '{}' has neither PUB nor SUB permission on topic '{topic}'",
            cred.access_key
        )))
    }

    /// Verifies RocketMQ 5.x gRPC `MQv2-HMAC-SHA1` credentials and returns the authenticated
    /// credential so callers can evaluate distinct permissions without re-verifying HMAC.
    pub fn authenticate_grpc_acl_cred(
        &self,
        access_key: &str,
        date_time: &str,
        sig_hex: &str,
    ) -> BrokerResult<AclCredential> {
        self.authenticate_grpc_acl(access_key, date_time, sig_hex)
    }

    /// Verifies RocketMQ 5.x gRPC `MQv2-HMAC-SHA1` credentials and fine-grained Topic/Group ACL.
    #[allow(clippy::too_many_arguments)]
    pub fn authorize_grpc_acl(
        &self,
        access_key: &str,
        date_time: &str,
        sig_hex: &str,
        topic: Option<&str>,
        group: Option<&str>,
        need_pub: bool,
        need_sub: bool,
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        let cred = self.authenticate_grpc_acl(access_key, date_time, sig_hex)?;
        cred.check_permissions(topic, group, need_pub, need_sub)
    }

    /// Re-verifies credentials and permissions on an already-opened long-lived gRPC Telemetry stream
    /// (enforcing live secret-key rotation, revocation, and permission updates without expiring the
    /// stream's initial `x-mq-date-time` handshake timestamp).
    #[allow(clippy::too_many_arguments)]
    pub fn authorize_grpc_session_acl(
        &self,
        access_key: &str,
        date_time: &str,
        sig_hex: &str,
        topic: Option<&str>,
        group: Option<&str>,
        need_pub: bool,
        need_sub: bool,
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        if access_key.is_empty() {
            return Err(BrokerError::AuthFailed("missing AccessKey".into()));
        }
        let cred = self
            .acls
            .get(access_key)
            .map(|e| e.value().clone())
            .ok_or_else(|| {
                BrokerError::AuthFailed(format!("unknown RocketMQ ACL AccessKey '{access_key}'"))
            })?;
        verify_grpc_v2_signature_for_session(&cred.secret_key, date_time, sig_hex)?;
        cred.check_permissions(topic, group, need_pub, need_sub)
    }

    /// Verifies RocketMQ 5.x gRPC credentials and requires either PUB or SUB access to `topic`.
    pub fn authorize_grpc_route_acl(
        &self,
        access_key: &str,
        date_time: &str,
        sig_hex: &str,
        topic: &str,
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        let cred = self.authenticate_grpc_acl(access_key, date_time, sig_hex)?;
        if cred.check_permissions(Some(topic), None, true, false).is_ok()
            || cred.check_permissions(Some(topic), None, false, true).is_ok()
        {
            return Ok(());
        }
        Err(BrokerError::NoPermission(format!(
            "ACL access_key '{}' has neither PUB nor SUB permission on topic '{topic}'",
            cred.access_key
        )))
    }

    fn authenticate_grpc_acl(
        &self,
        access_key: &str,
        date_time: &str,
        sig_hex: &str,
    ) -> BrokerResult<AclCredential> {
        if access_key.is_empty() {
            return Err(BrokerError::AuthFailed("missing AccessKey".into()));
        }
        let cred = self
            .acls
            .get(access_key)
            .map(|c| c.value().clone())
            .ok_or_else(|| BrokerError::AuthFailed(format!("unknown AccessKey '{access_key}'")))?;
        verify_grpc_v2_signature(&cred.secret_key, date_time, sig_hex)?;
        Ok(cred)
    }

    /// Verifies HmacSHA1 signature AND requires `admin == true` when `acl_enabled` is true.
    pub fn authorize_acl_admin(
        &self,
        ext_fields: &BTreeMap<String, String>,
        body: &[u8],
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        let cred = self.authenticate_acl(ext_fields, body)?;
        if !cred.admin {
            return Err(BrokerError::NoPermission(format!(
                "ACL access_key '{}' requires admin privilege",
                cred.access_key
            )));
        }
        Ok(())
    }

    fn authenticate_acl(
        &self,
        ext_fields: &BTreeMap<String, String>,
        body: &[u8],
    ) -> BrokerResult<AclCredential> {
        let access_key = ext_fields
            .get(ACL_ACCESS_KEY)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| BrokerError::AuthFailed("missing AccessKey".into()))?;
        let signature = ext_fields
            .get(ACL_SIGNATURE)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| BrokerError::AuthFailed("missing Signature".into()))?;
        let cred = self
            .acls
            .get(access_key)
            .map(|c| c.value().clone())
            .ok_or_else(|| BrokerError::AuthFailed(format!("unknown AccessKey '{access_key}'")))?;
        verify_signature(&cred.secret_key, ext_fields, body, signature)?;
        Ok(cred)
    }

    /// Re-verifies live ACL permissions for an already-authenticated `access_key` (used by
    /// server-initiated callbacks such as `CHECK_TRANSACTION_STATE` and `PUSH_REPLY_MESSAGE_TO_CLIENT`).
    pub fn authorize_access_key(
        &self,
        access_key: Option<&str>,
        topic: Option<&str>,
        group: Option<&str>,
        need_pub: bool,
        need_sub: bool,
    ) -> BrokerResult<()> {
        if !self.acl_enabled() {
            return Ok(());
        }
        let ak = access_key
            .filter(|s| !s.is_empty())
            .ok_or_else(|| BrokerError::AuthFailed("missing AccessKey".into()))?;
        let cred = self
            .acls
            .get(ak)
            .map(|c| c.value().clone())
            .ok_or_else(|| BrokerError::AuthFailed(format!("unknown AccessKey '{ak}'")))?;
        cred.check_permissions(topic, group, need_pub, need_sub)
    }

    // -------------------------------------------------------------------------
    // Live Request-Reply Client Push Registry (`PUSH_REPLY_MESSAGE_TO_CLIENT`)
    // -------------------------------------------------------------------------

    /// Registers a live client outbound channel for immediate `PUSH_REPLY_MESSAGE_TO_CLIENT (326)` delivery.
    pub fn register_client_push_channel(
        &self,
        client_id: String,
        tx: mpsc::UnboundedSender<MessageExt>,
    ) -> u64 {
        let id = self.client_push_seq.fetch_add(1, Ordering::Relaxed);
        self.client_push_channels
            .entry(client_id)
            .or_default()
            .push(ClientPushChannelEntry {
                id,
                access_key: None,
                tx,
            });
        id
    }

    /// Registers a live client push channel bound to an authenticated `access_key`.
    /// When ACL is enabled, rejects hijacking a `client_id` already owned by a different non-admin key.
    pub fn register_client_push_channel_with_key(
        &self,
        client_id: String,
        access_key: Option<String>,
        tx: mpsc::UnboundedSender<MessageExt>,
    ) -> Option<u64> {
        let id = self.client_push_seq.fetch_add(1, Ordering::Relaxed);
        let mut entry = self.client_push_channels.entry(client_id).or_default();
        entry.retain(|item| !item.tx.is_closed());
        if self.acl_enabled() {
            let caller_is_admin = access_key
                .as_deref()
                .and_then(|ak| self.acls.get(ak).map(|c| c.admin))
                .unwrap_or(false);
            if !caller_is_admin
                && entry
                    .iter()
                    .any(|item| item.access_key.is_some() && item.access_key != access_key)
            {
                return None;
            }
        }
        entry.push(ClientPushChannelEntry { id, access_key, tx });
        Some(id)
    }

    /// Unregisters a client push channel when the client disconnects or unregisters.
    pub fn unregister_client_push_channel(&self, client_id: &str, listener_id: u64) {
        let mut should_remove = false;
        if let Some(mut list) = self.client_push_channels.get_mut(client_id) {
            list.retain(|item| item.id != listener_id);
            should_remove = list.is_empty();
        }
        if should_remove {
            self.client_push_channels
                .remove_if(client_id, |_, v| v.is_empty());
        }
    }

    fn dispatch_reply_message(&self, msg: &MessageExt) {
        let Some(reply_to) = msg
            .properties
            .get(PROPERTY_MESSAGE_REPLY_TO_CLIENT)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        if !msg
            .properties
            .get(PROPERTY_CORRELATION_ID)
            .is_some_and(|s| !s.is_empty())
        {
            return;
        }
        // Strict whitelist: only explicit reply messages may trigger PUSH_REPLY_MESSAGE_TO_CLIENT.
        if !msg
            .properties
            .get(PROPERTY_MESSAGE_TYPE)
            .is_some_and(|t| t.eq_ignore_ascii_case(crate::constants::MESSAGE_TYPE_REPLY))
        {
            return;
        }

        let acl_on = self.acl_enabled();
        let mut should_remove = false;
        if let Some(mut list) = self.client_push_channels.get_mut(reply_to) {
            list.retain(|item| !item.tx.is_closed());
            for item in list.iter().rev() {
                if acl_on
                    && self
                        .authorize_access_key(
                            item.access_key.as_deref(),
                            Some(&msg.topic),
                            None,
                            false,
                            true,
                        )
                        .is_err()
                {
                    continue;
                }
                if item.tx.send(msg.clone()).is_ok() {
                    return;
                }
            }
            should_remove = list.is_empty();
        }
        if should_remove {
            self.client_push_channels
                .remove_if(reply_to, |_, v| v.is_empty());
        }
    }

    // -------------------------------------------------------------------------
    // Multi-Raft Cluster Replication & Synchronous Commit Hooks
    // -------------------------------------------------------------------------

    pub fn set_meta_replication_hook(&self, hook: Option<RocketMetaReplicationHook>) {
        *self.meta_replication_hook.write() = hook;
    }

    pub fn set_sync_data_commit_hook(&self, hook: Option<RocketSyncDataCommitHook>) {
        *self.sync_data_commit_hook.write() = hook;
    }

    fn emit_meta_replication(&self, cmd: RocketReplicatedCommand) {
        let hook = self.meta_replication_hook.read().clone();
        if let Some(h) = hook
            && let Err(e) = h(cmd)
        {
            warn!(error = %e, "RocketMQ metadata replication hook returned error");
        }
    }

    /// Applies a replicated Topic/Group/Offset/MessageExt state machine command on follower nodes
    /// without re-emitting replication hooks.
    pub async fn apply_replicated_command(&self, cmd: RocketReplicatedCommand) -> Result<()> {
        match cmd {
            RocketReplicatedCommand::UpsertTopic(cfg) => self
                .upsert_topic_inner(cfg, false)
                .map_err(broker_err_to_common),
            RocketReplicatedCommand::DeleteTopic { topic } => self
                .delete_topic_inner(&topic, false)
                .map(|_| ())
                .map_err(broker_err_to_common),
            RocketReplicatedCommand::UpsertGroup(cfg) => self
                .upsert_subscription_group_inner(cfg, false)
                .map_err(broker_err_to_common),
            RocketReplicatedCommand::DeleteGroup { group } => self
                .delete_subscription_group_inner(&group, false)
                .map(|_| ())
                .map_err(broker_err_to_common),
            RocketReplicatedCommand::UpdateOffset {
                group,
                topic,
                queue_id,
                offset,
            } => self
                .update_consumer_offset_inner(&group, &topic, queue_id, offset, false)
                .map_err(broker_err_to_common),
            RocketReplicatedCommand::ReplicateMessage {
                topic,
                queue_id,
                wire_bytes,
            } => {
                let (msg, _) = MessageExt::decode(&wire_bytes).map_err(|e| {
                    RustMqError::StorageCorrupt(format!("corrupt replicated MessageExt payload: {e}"))
                })?;
                self.put_direct_message_inner(
                    &topic,
                    queue_id,
                    msg.sys_flag,
                    msg.flag,
                    msg.born_timestamp,
                    Some(msg.store_timestamp),
                    msg.born_host,
                    msg.reconsume_times,
                    msg.prepared_transaction_offset,
                    msg.body,
                    msg.properties,
                    false,
                )
                .await
                .map(|_| ())
                .map_err(broker_err_to_common)
            }
            RocketReplicatedCommand::ReplicateBatch {
                topic,
                queue_id,
                wire_messages,
            } => self
                .apply_replicated_batch(&topic, queue_id, wire_messages)
                .await
                .map_err(broker_err_to_common),
        }
    }

    async fn apply_replicated_batch(
        &self,
        topic: &str,
        queue_id: i32,
        wire_messages: Vec<Vec<u8>>,
    ) -> BrokerResult<()> {
        if wire_messages.is_empty() {
            return Ok(());
        }
        validate_topic_name(topic)?;
        let mut msgs = Vec::with_capacity(wire_messages.len());
        let mut tags_codes = Vec::with_capacity(wire_messages.len());
        for raw in wire_messages {
            let (msg, _) = MessageExt::decode(&raw).map_err(|e| {
                BrokerError::Internal(format!("corrupt replicated MessageExt payload: {e}"))
            })?;
            tags_codes.push(msg.tags_code());
            msgs.push(msg);
        }

        let cq = self.get_or_open_consume_queue(topic, queue_id)?;
        let _guard = cq.write_lock.lock().await;
        let base_q_offset = cq.log.next_index() as i64;
        let mut encoded_payloads = Vec::with_capacity(msgs.len());
        let mut wire_sizes = Vec::with_capacity(msgs.len());
        for (idx, msg) in msgs.iter_mut().enumerate() {
            msg.topic = topic.to_string();
            msg.queue_id = queue_id;
            msg.queue_offset = base_q_offset + idx as i64;
            msg.store_host = self.store_host;
            let encoded = msg.encode()?;
            wire_sizes.push(encoded.len() as i32);
            encoded_payloads.push(encoded);
        }
        let locs = self.commit_log.append_batch(encoded_payloads).await?;
        let mut cq_entries = Vec::with_capacity(msgs.len());
        let mut cq_raw_entries = Vec::with_capacity(msgs.len());
        let mut latest_store_ts = 0u64;
        for ((msg, loc), (wire_size, tags_code)) in msgs
            .iter_mut()
            .zip(locs)
            .zip(wire_sizes.into_iter().zip(tags_codes))
        {
            msg.physical_offset = loc.offset as i64;
            latest_store_ts = latest_store_ts.max(msg.store_timestamp.max(0) as u64);
            let entry = ConsumeQueueEntry {
                commit_log_offset: msg.physical_offset,
                size: wire_size,
                tags_code,
            };
            cq_raw_entries.push(entry.to_bytes());
            cq_entries.push(entry);
        }
        let _ = cq.log.append_batch(&cq_raw_entries)?;
        cq.last_update_ms.store(latest_store_ts, Ordering::Release);
        drop(_guard);

        // Index keys AFTER releasing `cq.write_lock` so HashIndex I/O never stalls concurrent
        // CommitLog/ConsumeQueue appends on the same queue (HashIndexLog is independently locked).
        let staging_topic = is_internal_staging_topic(topic);
        if !staging_topic {
            for msg in &msgs {
                self.index_message_keys(
                    topic,
                    &msg.properties,
                    msg.physical_offset,
                    msg.store_timestamp,
                )?;
            }
        }

        if !staging_topic && self.enable_lmq() {
            for (msg, cq_entry) in msgs.iter().zip(cq_entries) {
                if let Some(raw_targets) = msg.properties.get(PROPERTY_INNER_MULTI_DISPATCH) {
                    self.dispatch_lmq_entries(
                        topic,
                        raw_targets,
                        cq_entry,
                        msg.store_timestamp.max(0) as u64,
                    )
                    .await?;
                }
            }
        }
        self.msg_put_total
            .fetch_add(msgs.len() as u64, Ordering::Relaxed);
        cq.notify.notify_waiters();
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Automatic Retention Cleaner (`message_retention_hours`)
    // -------------------------------------------------------------------------

    /// Runs one retention GC pass deleting sealed `CommitLog` segments older than `max_age`,
    /// expired `HashIndexLog` segments, and obsolete sealed `ConsumeQueue` segments pointing
    /// below `commit_log.min_offset()`. Returns total deleted segment files.
    pub async fn run_retention_gc(&self, max_age: Duration) -> Result<usize> {
        let cl_deleted = self.commit_log.truncate_older_than(max_age).await?;
        let max_age_ms = i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX);
        let cutoff_ms = (now_millis() as i64).saturating_sub(max_age_ms);
        let idx_deleted = self.hash_index.truncate_older_than(cutoff_ms)?;

        let cl_min_offset = self.commit_log.min_offset() as i64;
        let mut cq_deleted = 0usize;

        let cqs: Vec<(String, Arc<ConsumeQueueHandle>)> = self
            .consume_queues
            .iter()
            .map(|e| (e.key().0.clone(), Arc::clone(e.value())))
            .collect();
        for (topic, cq) in cqs {
            let min_idx = cq.log.min_index();
            let max_idx = cq.log.next_index();
            if min_idx >= max_idx {
                continue;
            }
            let first_valid = if is_lmq(&topic) {
                // `%LMQ%` ConsumeQueues fan in messages from multiple source topics concurrently,
                // so `commit_log_offset` is not guaranteed monotonic; truncate only the expired prefix.
                let mut cur = min_idx;
                while cur < max_idx {
                    let raw = cq.log.read(cur)?;
                    let entry = ConsumeQueueEntry::from_bytes(&raw);
                    if entry.commit_log_offset >= cl_min_offset {
                        break;
                    }
                    cur += 1;
                }
                cur
            } else {
                // Regular topic ConsumeQueue `commit_log_offset` is strictly monotonic; binary-search
                // [min_idx, max_idx) in O(log N) for the first live entry.
                let mut lo = min_idx;
                let mut hi = max_idx;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let raw = cq.log.read(mid)?;
                    let entry = ConsumeQueueEntry::from_bytes(&raw);
                    if entry.commit_log_offset < cl_min_offset {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                lo
            };
            if first_valid > min_idx {
                cq_deleted += cq.log.truncate_before(first_valid)?;
            }
        }

        let total = cl_deleted + idx_deleted + cq_deleted;
        if total > 0 {
            info!(
                cl_deleted,
                idx_deleted,
                cq_deleted,
                commit_log_min_offset = cl_min_offset,
                "RocketMQ retention GC reclaimed expired segments"
            );
        }
        Ok(total)
    }

    // -------------------------------------------------------------------------
    // Topic, SubscriptionGroup, and KV Config management
    // -------------------------------------------------------------------------

    pub fn upsert_topic(&self, config: TopicConfig) -> BrokerResult<()> {
        self.upsert_topic_inner(config, true)
    }

    fn upsert_topic_inner(&self, config: TopicConfig, emit_hook: bool) -> BrokerResult<()> {
        const MAX_TOPIC_QUEUE_NUMS: u32 = 1024;
        validate_topic_name(&config.topic_name)?;
        if !(1..=MAX_TOPIC_QUEUE_NUMS).contains(&config.read_queue_nums)
            || !(1..=MAX_TOPIC_QUEUE_NUMS).contains(&config.write_queue_nums)
        {
            return Err(BrokerError::InvalidArgument(format!(
                "read_queue_nums ({}) and write_queue_nums ({}) must be in 1..={MAX_TOPIC_QUEUE_NUMS}",
                config.read_queue_nums, config.write_queue_nums
            )));
        }
        let key = format!("{KV_PREFIX_TOPIC}{}", config.topic_name);
        let val = serde_json::to_vec(&config).map_err(|e| BrokerError::Internal(e.to_string()))?;
        self.meta_kv
            .put(KvNamespace::RocketMqMeta, key.as_bytes(), &val)?;
        self.topics.insert(config.topic_name.clone(), config.clone());
        if emit_hook {
            self.emit_meta_replication(RocketReplicatedCommand::UpsertTopic(config));
        }
        Ok(())
    }

    pub fn delete_topic(&self, topic: &str) -> BrokerResult<bool> {
        self.delete_topic_inner(topic, true)
    }

    fn delete_topic_inner(&self, topic: &str, emit_hook: bool) -> BrokerResult<bool> {
        validate_topic_name(topic)?;
        if is_system_topic(topic) {
            return Err(BrokerError::NoPermission(format!(
                "cannot delete system topic '{topic}'"
            )));
        }
        let key = format!("{KV_PREFIX_TOPIC}{topic}");
        let existed = self.meta_kv.delete(KvNamespace::RocketMqMeta, key.as_bytes())?;
        self.topics.remove(topic);

        // Remove in-memory ConsumeQueue handles & notifiers and reclaim on-disk CQ directory
        // under `cq_open_lock` so concurrent first-time opens cannot race with directory removal.
        {
            let _open_guard = self.cq_open_lock.lock();
            let cq_keys: Vec<(String, i32)> = self
                .consume_queues
                .iter()
                .filter(|e| e.key().0 == topic)
                .map(|e| e.key().clone())
                .collect();
            for k in cq_keys {
                self.consume_queues.remove(&k);
            }
            let topic_cq_dir = self.consume_queue_dir.join(topic);
            if topic_cq_dir.exists() {
                let _ = fs::remove_dir_all(&topic_cq_dir);
            }
        }
        let notifier_keys: Vec<(String, i32)> = self
            .queue_notifiers
            .iter()
            .filter(|e| e.key().0 == topic)
            .map(|e| e.key().clone())
            .collect();
        for k in notifier_keys {
            if let Some((_, n)) = self.queue_notifiers.remove(&k) {
                n.notify_waiters();
            }
        }
        let pop_lock_keys: Vec<(String, String)> = self
            .pop_locks
            .iter()
            .filter(|e| e.key().1 == topic)
            .map(|e| e.key().clone())
            .collect();
        for k in pop_lock_keys {
            self.pop_locks.remove(&k);
        }

        // Clear topic-scoped consumer offsets, pop cursors, in-flight pop checkpoints, and FIFO locks
        // so recreating the topic starts cleanly at CQ offset 0 without skipping messages or deadlocking.
        let mut meta_deletes: Vec<KvBatchOp> = Vec::new();
        let mut offset_deletes: Vec<KvBatchOp> = Vec::new();

        let off_keys: Vec<(String, String, i32)> = self
            .offsets
            .iter()
            .filter(|e| e.key().1 == topic)
            .map(|e| e.key().clone())
            .collect();
        for (g, t, q) in off_keys {
            self.offsets.remove(&(g.clone(), t.clone(), q));
            offset_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqOffsets,
                key: format!("{KV_PREFIX_OFFSET}{g}/{t}/{q}").into_bytes(),
            });
        }

        let pop_off_keys: Vec<(String, String, i32)> = self
            .pop_offsets
            .iter()
            .filter(|e| {
                let (g, t, _) = e.key();
                if t == topic {
                    return true;
                }
                let rt = retry_topic(g);
                t.strip_prefix(&rt)
                    .and_then(|rest| rest.strip_prefix('#'))
                    .is_some_and(|logical| rt == topic || logical == topic)
            })
            .map(|e| e.key().clone())
            .collect();
        for (g, t, q) in pop_off_keys {
            self.pop_offsets.remove(&(g.clone(), t.clone(), q));
            meta_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: format!("{KV_PREFIX_POP_OFFSET}{g}/{t}/{q}").into_bytes(),
            });
        }

        for ck in self.pop_checkpoints.remove_for_topic(topic) {
            self.release_fifo_lock(&ck);
            meta_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: format!("{KV_PREFIX_POP_CK}{}", ck.receipt_handle).into_bytes(),
            });
        }

        let fifo_keys: Vec<(String, String, String)> = self
            .pop_fifo_locks
            .iter()
            .filter(|e| e.key().1 == topic)
            .map(|e| e.key().clone())
            .collect();
        for k in fifo_keys {
            self.pop_fifo_locks.remove(&k);
        }

        // Persist a topic tombstone at current CommitLog committed_offset so future
        // crash/ConsumeQueue recovery skips all pre-deletion records if the topic is recreated.
        let tombstone_offset = self.commit_log.committed_offset();
        self.topic_tombstones
            .insert(topic.to_string(), tombstone_offset);
        meta_deletes.push(KvBatchOp::Put {
            namespace: KvNamespace::RocketMqMeta,
            key: format!("{KV_PREFIX_TOPIC_TOMBSTONE}{topic}").into_bytes(),
            value: tombstone_offset.to_be_bytes().to_vec(),
        });

        // Purge pending scheduled/delayed tasks targeting the deleted topic.
        let mut deleted_delay_keys: HashSet<String> = HashSet::new();
        for (k, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_DELAY.as_bytes())?
        {
            if let Ok(task) = serde_json::from_slice::<DelayedTask>(&v)
                && task.real_topic == topic
                && let Ok(ks) = String::from_utf8(k)
            {
                deleted_delay_keys.insert(ks.clone());
                meta_deletes.push(KvBatchOp::Delete {
                    namespace: KvNamespace::RocketMqMeta,
                    key: ks.into_bytes(),
                });
            }
        }
        if !deleted_delay_keys.is_empty() {
            let mut heap = self.delay_heap.lock();
            let kept: Vec<_> = heap
                .drain()
                .filter(|Reverse((_, _, ks))| !deleted_delay_keys.contains(ks))
                .collect();
            for item in kept {
                heap.push(item);
            }
        }

        // Purge pending 2PC half transactions targeting the deleted topic under `tx_kv_lock`.
        {
            let _tx_guard = self.tx_kv_lock.lock();
            let half_offsets: Vec<i64> = self
                .half_txs
                .iter()
                .filter(|e| e.value().real_topic == topic)
                .map(|e| *e.key())
                .collect();
            for off in half_offsets {
                let _ = self.remove_half_tx(off);
                meta_deletes.push(KvBatchOp::Delete {
                    namespace: KvNamespace::RocketMqMeta,
                    key: format!("{KV_PREFIX_TX_HALF}{off:020}").into_bytes(),
                });
            }
        }

        if !offset_deletes.is_empty() {
            self.meta_kv.write_batch(&offset_deletes)?;
        }
        if !meta_deletes.is_empty() {
            self.meta_kv.write_batch(&meta_deletes)?;
        }

        if emit_hook {
            self.emit_meta_replication(RocketReplicatedCommand::DeleteTopic {
                topic: topic.to_string(),
            });
        }
        Ok(existed)
    }

    pub fn get_topic(&self, topic: &str) -> Option<TopicConfig> {
        self.topics.get(topic).map(|v| v.clone())
    }

    /// Resolves a topic for route/assignment queries, auto-creating from `TBW102` when enabled.
    /// Lightweight `%LMQ%...` queues resolve to a single-queue view without bloating user topics.
    pub fn ensure_topic_for_route(&self, topic: &str) -> BrokerResult<TopicConfig> {
        validate_topic_name(topic)?;
        if is_lmq(topic) && self.enable_lmq() {
            return Ok(TopicConfig::new(topic, 1, 1));
        }
        self.resolve_or_create_topic(topic, Some(AUTO_CREATE_TOPIC_KEY_TOPIC), None)
    }

    pub fn all_topics(&self) -> Vec<TopicConfig> {
        let mut list: Vec<TopicConfig> = self.topics.iter().map(|e| e.value().clone()).collect();
        list.sort_by(|a, b| a.topic_name.cmp(&b.topic_name));
        list
    }

    /// Wipes write permission (`PERM_WRITE`) from all non-system topics (`WIPE_WRITE_PERM_OF_BROKER`).
    pub fn wipe_write_perm(&self) -> BrokerResult<usize> {
        let mut count = 0usize;
        let names: Vec<String> = self.topics.iter().map(|e| e.key().clone()).collect();
        for name in names {
            if is_system_topic(&name) {
                continue;
            }
            if let Some(mut entry) = self.topics.get_mut(&name)
                && (entry.perm & PERM_WRITE) != 0
            {
                entry.perm &= !PERM_WRITE;
                let cfg = entry.clone();
                drop(entry);
                self.upsert_topic(cfg)?;
                count += 1;
            }
        }
        Ok(count)
    }

    pub fn upsert_subscription_group(&self, cfg: SubscriptionGroupConfig) -> BrokerResult<()> {
        self.upsert_subscription_group_inner(cfg, true)
    }

    fn upsert_subscription_group_inner(
        &self,
        cfg: SubscriptionGroupConfig,
        emit_hook: bool,
    ) -> BrokerResult<()> {
        const MAX_TOPIC_QUEUE_NUMS: u32 = 1024;
        validate_group_name(&cfg.group_name)?;
        let retry_queues = cfg.retry_queue_nums.max(1);
        if !(1..=MAX_TOPIC_QUEUE_NUMS).contains(&retry_queues) {
            return Err(BrokerError::InvalidArgument(format!(
                "retry_queue_nums ({retry_queues}) must be in 1..={MAX_TOPIC_QUEUE_NUMS}"
            )));
        }
        let group_name = cfg.group_name.clone();
        let group_retry_topic = retry_topic(&group_name);
        let group_dlq_topic = dlq_topic(&group_name);
        validate_topic_name(&group_retry_topic)?;
        validate_topic_name(&group_dlq_topic)?;

        let key = format!("{KV_PREFIX_SUB_GROUP}{group_name}");
        let raw = serde_json::to_vec(&cfg).map_err(|e| BrokerError::Internal(e.to_string()))?;
        self.meta_kv
            .put(KvNamespace::RocketMqMeta, key.as_bytes(), &raw)?;
        self.sub_groups.insert(group_name.clone(), cfg.clone());
        if emit_hook {
            self.emit_meta_replication(RocketReplicatedCommand::UpsertGroup(cfg));
        }

        // Automatically ensure the group's `%RETRY%` topic exists so consumers can rebalance immediately.
        if !self.topics.contains_key(&group_retry_topic) {
            self.upsert_topic_inner(
                TopicConfig::new(group_retry_topic, retry_queues, retry_queues),
                emit_hook,
            )?;
        }
        Ok(())
    }

    pub fn delete_subscription_group(&self, group: &str) -> BrokerResult<bool> {
        self.delete_subscription_group_inner(group, true)
    }

    fn delete_subscription_group_inner(&self, group: &str, emit_hook: bool) -> BrokerResult<bool> {
        let key = format!("{KV_PREFIX_SUB_GROUP}{group}");
        let existed = self.meta_kv.delete(KvNamespace::RocketMqMeta, key.as_bytes())?;
        self.sub_groups.remove(group);

        // Clean up all group-scoped offsets, pop cursors, in-flight checkpoints, FIFO locks,
        // pop locks, and internal %RETRY%/%DLQ% topics so recreating the group starts clean.
        let mut offset_deletes = Vec::new();
        let mut meta_deletes = Vec::new();

        let off_keys: Vec<(String, String, i32)> = self
            .offsets
            .iter()
            .filter(|e| e.key().0 == group)
            .map(|e| e.key().clone())
            .collect();
        for (g, t, q) in off_keys {
            self.offsets.remove(&(g.clone(), t.clone(), q));
            offset_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqOffsets,
                key: format!("{KV_PREFIX_OFFSET}{g}/{t}/{q}").into_bytes(),
            });
        }

        let pop_off_keys: Vec<(String, String, i32)> = self
            .pop_offsets
            .iter()
            .filter(|e| e.key().0 == group)
            .map(|e| e.key().clone())
            .collect();
        for (g, t, q) in pop_off_keys {
            self.pop_offsets.remove(&(g.clone(), t.clone(), q));
            meta_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: format!("{KV_PREFIX_POP_OFFSET}{g}/{t}/{q}").into_bytes(),
            });
        }

        for ck in self.pop_checkpoints.remove_for_group(group) {
            self.release_fifo_lock(&ck);
            meta_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: format!("{KV_PREFIX_POP_CK}{}", ck.receipt_handle).into_bytes(),
            });
        }

        let fifo_keys: Vec<(String, String, String)> = self
            .pop_fifo_locks
            .iter()
            .filter(|e| e.key().0 == group)
            .map(|e| e.key().clone())
            .collect();
        for k in fifo_keys {
            self.pop_fifo_locks.remove(&k);
        }

        let pop_lock_keys: Vec<(String, String)> = self
            .pop_locks
            .iter()
            .filter(|e| e.key().0 == group)
            .map(|e| e.key().clone())
            .collect();
        for k in pop_lock_keys {
            self.pop_locks.remove(&k);
        }

        if !offset_deletes.is_empty() {
            self.meta_kv.write_batch(&offset_deletes)?;
        }
        if !meta_deletes.is_empty() {
            self.meta_kv.write_batch(&meta_deletes)?;
        }

        let retry_t = retry_topic(group);
        if self.topics.contains_key(&retry_t) {
            let _ = self.delete_topic_inner(&retry_t, false);
        }
        let dlq_t = dlq_topic(group);
        if self.topics.contains_key(&dlq_t) {
            let _ = self.delete_topic_inner(&dlq_t, false);
        }

        if emit_hook {
            self.emit_meta_replication(RocketReplicatedCommand::DeleteGroup {
                group: group.to_string(),
            });
        }
        Ok(existed)
    }

    pub fn get_subscription_group(&self, group: &str) -> Option<SubscriptionGroupConfig> {
        self.sub_groups.get(group).map(|g| g.clone())
    }

    pub fn all_subscription_groups(&self) -> Vec<SubscriptionGroupConfig> {
        let mut list: Vec<SubscriptionGroupConfig> =
            self.sub_groups.iter().map(|e| e.value().clone()).collect();
        list.sort_by(|a, b| a.group_name.cmp(&b.group_name));
        list
    }

    pub fn ensure_subscription_group(&self, group: &str) -> BrokerResult<SubscriptionGroupConfig> {
        validate_group_name(group)?;
        if let Some(existing) = self.get_subscription_group(group) {
            return Ok(existing);
        }
        if !self.auto_create_sub_group.load(Ordering::Acquire) {
            return Err(BrokerError::QueryNotFound(format!(
                "subscription group '{group}' does not exist"
            )));
        }
        let cfg = SubscriptionGroupConfig::default_for_group(group);
        self.upsert_subscription_group(cfg.clone())?;
        Ok(cfg)
    }

    pub fn put_kv_config(&self, namespace: &str, key: &str, value: &str) -> BrokerResult<()> {
        if namespace.is_empty()
            || key.is_empty()
            || namespace.contains('/')
            || namespace.contains('\0')
            || key.contains('\0')
        {
            return Err(BrokerError::InvalidArgument(
                "KV config namespace/key must be non-empty and namespace must not contain '/'"
                    .into(),
            ));
        }
        let full_key = format!("{KV_PREFIX_KV_CONFIG}{namespace}/{key}");
        self.meta_kv
            .put(KvNamespace::RocketMqMeta, full_key.as_bytes(), value.as_bytes())?;
        self.kv_configs
            .insert((namespace.to_string(), key.to_string()), value.to_string());
        Ok(())
    }

    pub fn get_kv_config(&self, namespace: &str, key: &str) -> Option<String> {
        self.kv_configs
            .get(&(namespace.to_string(), key.to_string()))
            .map(|v| v.clone())
    }

    pub fn delete_kv_config(&self, namespace: &str, key: &str) -> BrokerResult<bool> {
        let full_key = format!("{KV_PREFIX_KV_CONFIG}{namespace}/{key}");
        let existed = self
            .meta_kv
            .delete(KvNamespace::RocketMqMeta, full_key.as_bytes())?;
        self.kv_configs
            .remove(&(namespace.to_string(), key.to_string()));
        Ok(existed)
    }

    // -------------------------------------------------------------------------
    // Core Message Production (Normal, Delay/Timer, Transaction Half, Batch)
    // -------------------------------------------------------------------------

    /// Publishes a single RocketMQ message, handling topic validation/auto-create,
    /// 2PC Transaction Prepared routing, 4.x 18-level Delay, and 5.x TimerWheel scheduling.
    pub async fn put_message(&self, mut req: PutMessageRequest) -> BrokerResult<PutMessageResult> {
        if self.is_system_busy() {
            return Err(BrokerError::SystemBusy(
                "broker backpressure active (disk/memory watermark reached)".into(),
            ));
        }
        validate_topic_name(&req.topic)?;
        validate_properties(&req.properties)?;

        let topic_cfg = self.resolve_or_create_topic(
            &req.topic,
            req.default_topic.as_deref(),
            req.default_topic_queue_nums,
        )?;
        if (topic_cfg.perm & PERM_WRITE) == 0 {
            return Err(BrokerError::NoPermission(format!(
                "topic '{}' does not allow writes",
                req.topic
            )));
        }

        let target_qid = self.pick_write_queue_id(&topic_cfg, req.queue_id);

        // Ensure UNIQ_KEY and CLUSTER exist (official SendMessageProcessor stamps CLUSTER for Request-Reply).
        if !req
            .properties
            .contains_key(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        {
            let uniq = Uuid::new_v4().simple().to_string().to_uppercase();
            req.properties
                .insert(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(), uniq);
        }
        req.properties
            .entry(PROPERTY_CLUSTER.to_string())
            .or_insert_with(|| self.cluster_name.clone());

        // 1. Check 2PC Transaction Prepared (Half) flag.
        let is_tx_prepared = (req.sys_flag & SYS_FLAG_TRANSACTION_TYPE_MASK)
            == SYS_FLAG_TRANSACTION_PREPARED_TYPE
            || req
                .properties
                .get(PROPERTY_TRANSACTION_PREPARED)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));

        if is_tx_prepared {
            return self.put_transaction_half_message(req, target_qid).await;
        }

        // 2. Check 4.x fixed delay level or 5.x arbitrary millisecond timer delivery.
        if let Some((deliver_ms, schedule_topic, schedule_qid)) =
            self.extract_delay_schedule(&req.properties)
        {
            return self
                .put_delayed_message(req, target_qid, deliver_ms, schedule_topic, schedule_qid)
                .await;
        }

        // 3. Direct append to target topic & queue.
        self.put_direct_message(
            &req.topic,
            target_qid,
            req.sys_flag,
            req.flag,
            req.born_timestamp,
            req.born_host,
            req.reconsume_times,
            0,
            req.body,
            req.properties,
        )
        .await
    }

    /// Zero-`BTreeMap` fast path for Remoting `SEND_BATCH_MESSAGE` when no ACL property
    /// inspection or synchronous Multi-Raft commit hook is required.
    ///
    /// Parses each batch item directly from `req.raw_body`, validates properties in a single
    /// zero-allocation scan, and writes raw properties verbatim into the `MessageExt` wire
    /// buffer. Falls back transparently to [`Self::put_batch_messages`] if any forged internal
    /// property or non-canonical property encoding needs normalization.
    pub async fn put_batch_messages_raw(
        &self,
        req: PutBatchRawRequest,
    ) -> BrokerResult<PutBatchRawResult> {
        if self.is_system_busy() {
            return Err(BrokerError::SystemBusy(
                "broker backpressure active".into(),
            ));
        }
        if (req.sys_flag & SYS_FLAG_TRANSACTION_TYPE_MASK) != 0 {
            return Err(BrokerError::InvalidArgument(
                "batch messages cannot carry transaction flags".into(),
            ));
        }
        validate_topic_name(&req.topic)?;

        let raw_items = parse_raw_batch_items(&req.raw_body)
            .map_err(|e| BrokerError::InvalidArgument(e.to_string()))?;
        if raw_items.is_empty() {
            return Err(BrokerError::InvalidArgument(
                "batch message payload contains zero messages".into(),
            ));
        }

        if self.sync_data_commit_hook.read().is_some() {
            return self.put_batch_messages_raw_fallback(req).await;
        }

        let topic_cfg = self.resolve_or_create_topic(
            &req.topic,
            req.default_topic.as_deref(),
            req.default_topic_queue_nums,
        )?;
        if (topic_cfg.perm & PERM_WRITE) == 0 {
            return Err(BrokerError::NoPermission(format!(
                "topic '{}' does not allow writes",
                req.topic
            )));
        }
        let target_qid = self.pick_write_queue_id(&topic_cfg, req.queue_id);
        let cq = self.get_or_open_consume_queue(&req.topic, target_qid)?;
        let max_payload = self.commit_log.max_payload_bytes();
        let staging_topic = is_internal_staging_topic(&req.topic);
        let lmq_on = !staging_topic && self.enable_lmq();
        let born_v6 = req.born_host.is_ipv6();

        // Single contiguous slab allocation for all items in this batch (1 malloc instead of N).
        let est_slab = req
            .raw_body
            .len()
            .saturating_add(raw_items.len().saturating_mul(160 + req.topic.len()));
        let mut slab = BytesMut::with_capacity(est_slab);
        let mut staged = Vec::with_capacity(raw_items.len());
        let mut need_fallback = false;
        for item in raw_items {
            let scan = match scan_raw_batch_properties(item.props_str)? {
                RawPropsScan::Clean(s) => s,
                RawPropsScan::Fallback => {
                    need_fallback = true;
                    break;
                }
            };

            let generated_uniq: String;
            let uniq_str: &str = match scan.uniq_key {
                Some(u) => u,
                None => {
                    generated_uniq = Uuid::new_v4().simple().to_string().to_uppercase();
                    generated_uniq.as_str()
                }
            };

            let mut extra_props: [(&str, &str); 3] = [("", ""); 3];
            let mut extra_len = 0usize;
            if scan.uniq_key.is_none() {
                extra_props[extra_len] = (PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, uniq_str);
                extra_len += 1;
            }
            if !scan.has_cluster {
                extra_props[extra_len] = (PROPERTY_CLUSTER, self.cluster_name.as_str());
                extra_len += 1;
            }
            if !req.producer_group.is_empty() && !scan.has_pgroup {
                extra_props[extra_len] = (PROPERTY_PRODUCER_GROUP, req.producer_group.as_str());
                extra_len += 1;
            }

            let body_crc = if item.body.is_empty() {
                0
            } else {
                crc32(item.body) as i32
            };
            let tags_code = match scan.tags {
                Some(t) if !t.is_empty() => i64::from(java_string_hash_code(t)),
                _ => 0,
            };
            let item_len = MessageExt::encode_raw_props_into(
                &mut slab,
                &req.topic,
                target_qid,
                item.flag,
                req.sys_flag,
                req.born_timestamp,
                req.born_host,
                self.store_host,
                item.body,
                body_crc,
                item.props_str.as_bytes(),
                &extra_props[..extra_len],
            )?;
            let encoded = slab.split_to(item_len);
            if encoded.len() > max_payload {
                return Err(BrokerError::from(RustMqError::RecordTooLarge {
                    size: encoded.len(),
                    max_size: max_payload,
                }));
            }

            let uniq_arc: Arc<str> = Arc::from(uniq_str);
            let extra_keys = if !staging_topic
                && let Some(keys_str) = scan.keys
            {
                extract_extra_index_keys(keys_str, Some(uniq_str))
            } else {
                Vec::new()
            };
            let lmq_targets = if lmq_on {
                scan.lmq_targets.map(ToOwned::to_owned)
            } else {
                None
            };

            staged.push(StagedCqMsg {
                encoded,
                store_timestamp_override: None,
                born_timestamp_raw: req.born_timestamp,
                born_v6,
                tags_code,
                uniq_key: Some(uniq_arc),
                extra_keys,
                lmq_targets,
                reply_msg: None,
            });
        }

        if need_fallback {
            return self.put_batch_messages_raw_fallback(req).await;
        }

        self.enqueue_cq_puts_compact(&req.topic, target_qid, &cq, staged)
            .await
    }

    async fn put_batch_messages_raw_fallback(
        &self,
        req: PutBatchRawRequest,
    ) -> BrokerResult<PutBatchRawResult> {
        let mut items = decode_batch_messages_bytes(&req.raw_body)
            .map_err(|e| BrokerError::InvalidArgument(e.to_string()))?;
        for item in &mut items {
            for key in [
                PROPERTY_REAL_TOPIC,
                PROPERTY_REAL_QUEUE_ID,
                PROPERTY_RETRY_TOPIC,
                PROPERTY_DLQ_ORIGIN_TOPIC,
                PROPERTY_DLQ_ORIGIN_MESSAGE_ID,
                PROPERTY_POP_CK,
                PROPERTY_FIRST_POP_TIME,
                PROPERTY_MESSAGE_TYPE,
            ] {
                item.properties.remove(key);
            }
        }
        let results = self
            .put_batch_messages(PutBatchRequest {
                producer_group: req.producer_group,
                topic: req.topic,
                default_topic: req.default_topic,
                default_topic_queue_nums: req.default_topic_queue_nums,
                queue_id: req.queue_id,
                sys_flag: req.sys_flag,
                born_timestamp: req.born_timestamp,
                born_host: req.born_host,
                items,
            })
            .await?;
        let mut offset_msg_ids = String::with_capacity(results.len() * 33);
        for (idx, r) in results.iter().enumerate() {
            if idx > 0 {
                offset_msg_ids.push(',');
            }
            offset_msg_ids.push_str(&r.offset_msg_id);
        }
        Ok(PutBatchRawResult {
            queue_id: results[0].queue_id,
            first_queue_offset: results[0].queue_offset,
            offset_msg_ids,
            message_count: results.len(),
        })
    }

    /// Publishes a batch of messages (`SEND_BATCH_MESSAGE`) to the same topic and queue atomically
    /// under a single `ConsumeQueue` write lock so assigned `queueOffset`s are strictly contiguous.
    pub async fn put_batch_messages(
        &self,
        req: PutBatchRequest,
    ) -> BrokerResult<Vec<PutMessageResult>> {
        if self.is_system_busy() {
            return Err(BrokerError::SystemBusy(
                "broker backpressure active".into(),
            ));
        }
        if req.items.is_empty() {
            return Err(BrokerError::InvalidArgument(
                "batch message payload contains zero messages".into(),
            ));
        }
        if (req.sys_flag & SYS_FLAG_TRANSACTION_TYPE_MASK) != 0 {
            return Err(BrokerError::InvalidArgument(
                "batch messages cannot carry transaction flags".into(),
            ));
        }
        validate_topic_name(&req.topic)?;
        for item in &req.items {
            validate_properties(&item.properties)?;
            if item
                .properties
                .get(PROPERTY_TRANSACTION_PREPARED)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
                || item.properties.contains_key(PROPERTY_DELAY_TIME_LEVEL)
                || item.properties.contains_key(PROPERTY_TIMER_DELIVER_MS)
                || item.properties.contains_key(PROPERTY_TIMER_DELAY_MS)
                || item.properties.contains_key(PROPERTY_TIMER_DELAY_SEC)
            {
                return Err(BrokerError::InvalidArgument(
                    "batch messages cannot carry transaction or delay properties".into(),
                ));
            }
        }
        let topic_cfg = self.resolve_or_create_topic(
            &req.topic,
            req.default_topic.as_deref(),
            req.default_topic_queue_nums,
        )?;
        if (topic_cfg.perm & PERM_WRITE) == 0 {
            return Err(BrokerError::NoPermission(format!(
                "topic '{}' does not allow writes",
                req.topic
            )));
        }
        let target_qid = self.pick_write_queue_id(&topic_cfg, req.queue_id);
        let cq = self.get_or_open_consume_queue(&req.topic, target_qid)?;

        // When no synchronous Multi-Raft replication hook is active, pre-encode all messages
        // in parallel OUTSIDE `cq.write_lock` and coalesce concurrent puts into one CommitLog + CQ batch.
        if self.sync_data_commit_hook.read().is_none() {
            let max_payload = self.commit_log.max_payload_bytes();
            let staging_topic = is_internal_staging_topic(&req.topic);
            let mut staged = Vec::with_capacity(req.items.len());
            for mut item in req.items {
                if !item
                    .properties
                    .contains_key(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                {
                    item.properties.insert(
                        PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(),
                        Uuid::new_v4().simple().to_string().to_uppercase(),
                    );
                }
                item.properties
                    .entry(PROPERTY_CLUSTER.to_string())
                    .or_insert_with(|| self.cluster_name.clone());
                if !req.producer_group.is_empty()
                    && !item.properties.contains_key(PROPERTY_PRODUCER_GROUP)
                {
                    item.properties.insert(
                        PROPERTY_PRODUCER_GROUP.to_string(),
                        req.producer_group.clone(),
                    );
                }
                let body_crc = if item.body.is_empty() {
                    0
                } else {
                    crc32(&item.body) as i32
                };
                let msg = MessageExt {
                    topic: req.topic.clone(),
                    queue_id: target_qid,
                    flag: item.flag,
                    queue_offset: 0,
                    physical_offset: 0,
                    sys_flag: req.sys_flag,
                    born_timestamp: req.born_timestamp,
                    born_host: req.born_host,
                    store_timestamp: 0,
                    store_host: self.store_host,
                    reconsume_times: 0,
                    prepared_transaction_offset: 0,
                    body: item.body,
                    body_crc,
                    properties: item.properties,
                };
                staged.push(self.build_staged_cq_msg(
                    msg,
                    None,
                    req.born_timestamp,
                    staging_topic,
                    max_payload,
                )?);
            }
            return self.enqueue_cq_puts(&req.topic, target_qid, &cq, staged).await;
        }

        let _guard = cq.write_lock.lock().await;

        let base_q_offset = cq.log.next_index() as i64;
        let store_timestamp = now_millis() as i64;
        let born_ts = if req.born_timestamp > 0 {
            req.born_timestamp
        } else {
            store_timestamp
        };

        let mut msgs = Vec::with_capacity(req.items.len());
        let mut encoded_payloads = Vec::with_capacity(req.items.len());
        let mut tags_codes = Vec::with_capacity(req.items.len());
        for (idx, mut item) in req.items.into_iter().enumerate() {
            if !item
                .properties
                .contains_key(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            {
                item.properties.insert(
                    PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(),
                    Uuid::new_v4().simple().to_string().to_uppercase(),
                );
            }
            item.properties
                .entry(PROPERTY_CLUSTER.to_string())
                .or_insert_with(|| self.cluster_name.clone());
            if !req.producer_group.is_empty()
                && !item.properties.contains_key(PROPERTY_PRODUCER_GROUP)
            {
                item.properties.insert(
                    PROPERTY_PRODUCER_GROUP.to_string(),
                    req.producer_group.clone(),
                );
            }
            let body_crc = if item.body.is_empty() {
                0
            } else {
                crc32(&item.body) as i32
            };
            let msg = MessageExt {
                topic: req.topic.clone(),
                queue_id: target_qid,
                flag: item.flag,
                queue_offset: base_q_offset + idx as i64,
                physical_offset: 0,
                sys_flag: req.sys_flag,
                born_timestamp: born_ts,
                born_host: req.born_host,
                store_timestamp,
                store_host: self.store_host,
                reconsume_times: 0,
                prepared_transaction_offset: 0,
                body: item.body,
                body_crc,
                properties: item.properties,
            };
            let tags_code = msg.tags_code();
            let encoded = msg.encode()?;
            tags_codes.push(tags_code);
            encoded_payloads.push(encoded);
            msgs.push(msg);
        }

        // Synchronous Multi-Raft replication hook (single atomic batch command before local durable append).
        let sync_hook = self.sync_data_commit_hook.read().clone();
        if let Some(hook) = sync_hook {
            let cmd = RocketReplicatedCommand::ReplicateBatch {
                topic: req.topic.clone(),
                queue_id: target_qid,
                wire_messages: encoded_payloads.iter().map(|b| b.to_vec()).collect(),
            };
            hook(cmd).await?;
        }

        let wire_sizes: Vec<i32> = encoded_payloads.iter().map(|b| b.len() as i32).collect();
        let locs = self.commit_log.append_batch(encoded_payloads).await?;
        let mut cq_entries = Vec::with_capacity(msgs.len());
        let mut cq_raw_entries = Vec::with_capacity(msgs.len());
        for ((msg, loc), (wire_size, tags_code)) in msgs
            .iter_mut()
            .zip(locs)
            .zip(wire_sizes.into_iter().zip(tags_codes))
        {
            msg.physical_offset = loc.offset as i64;
            let entry = ConsumeQueueEntry {
                commit_log_offset: msg.physical_offset,
                size: wire_size,
                tags_code,
            };
            cq_raw_entries.push(entry.to_bytes());
            cq_entries.push(entry);
        }

        let first_assigned = cq.log.append_batch(&cq_raw_entries)?;
        debug_assert_eq!(first_assigned as i64, base_q_offset);
        cq.last_update_ms
            .store(store_timestamp as u64, Ordering::Release);
        drop(_guard);

        let staging_topic = is_internal_staging_topic(&req.topic);
        if !staging_topic {
            for msg in &msgs {
                self.index_message_keys(
                    &req.topic,
                    &msg.properties,
                    msg.physical_offset,
                    store_timestamp,
                )?;
            }
        }

        if !staging_topic && self.enable_lmq() {
            for (msg, cq_entry) in msgs.iter().zip(cq_entries) {
                if let Some(raw_targets) = msg.properties.get(PROPERTY_INNER_MULTI_DISPATCH) {
                    self.dispatch_lmq_entries(
                        &req.topic,
                        raw_targets,
                        cq_entry,
                        store_timestamp as u64,
                    )
                    .await?;
                }
            }
        }

        self.msg_put_total
            .fetch_add(msgs.len() as u64, Ordering::Relaxed);
        cq.notify.notify_waiters();

        let mut results = Vec::with_capacity(msgs.len());
        for msg in msgs {
            if !staging_topic {
                self.dispatch_reply_message(&msg);
            }
            let offset_msg_id = msg.offset_msg_id();
            let msg_id = msg.msg_id();
            results.push(PutMessageResult {
                msg_id,
                offset_msg_id,
                queue_id: target_qid,
                queue_offset: msg.queue_offset,
                commit_log_offset: msg.physical_offset,
                transaction_id: None,
            });
        }
        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_direct_message(
        &self,
        topic: &str,
        queue_id: i32,
        sys_flag: i32,
        flag: i32,
        born_timestamp: i64,
        born_host: SocketAddr,
        reconsume_times: i32,
        prepared_transaction_offset: i64,
        body: Bytes,
        properties: BTreeMap<String, String>,
    ) -> BrokerResult<PutMessageResult> {
        self.put_direct_message_inner(
            topic,
            queue_id,
            sys_flag,
            flag,
            born_timestamp,
            None,
            born_host,
            reconsume_times,
            prepared_transaction_offset,
            body,
            properties,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_direct_message_inner(
        &self,
        topic: &str,
        queue_id: i32,
        sys_flag: i32,
        flag: i32,
        born_timestamp: i64,
        store_timestamp_override: Option<i64>,
        born_host: SocketAddr,
        reconsume_times: i32,
        prepared_transaction_offset: i64,
        body: Bytes,
        properties: BTreeMap<String, String>,
        emit_sync_hook: bool,
    ) -> BrokerResult<PutMessageResult> {
        let cq = self.get_or_open_consume_queue(topic, queue_id)?;

        // Fast coalesced path whenever no synchronous Multi-Raft commit hook is installed:
        // pre-encode OUTSIDE `cq.write_lock` on all CPU cores, then coalesce into one CommitLog + CQ batch.
        let has_sync_hook = emit_sync_hook && self.sync_data_commit_hook.read().is_some();
        if !has_sync_hook {
            let max_payload = self.commit_log.max_payload_bytes();
            let staging_topic = is_internal_staging_topic(topic);
            let body_crc = crc32(&body) as i32;
            let msg = MessageExt {
                topic: topic.to_string(),
                queue_id,
                flag,
                queue_offset: 0,
                physical_offset: 0,
                sys_flag,
                born_timestamp,
                born_host,
                store_timestamp: 0,
                store_host: self.store_host,
                reconsume_times: reconsume_times.max(0),
                prepared_transaction_offset,
                body,
                body_crc,
                properties,
            };
            let staged_item = self.build_staged_cq_msg(
                msg,
                store_timestamp_override,
                born_timestamp,
                staging_topic,
                max_payload,
            )?;
            let mut res = self
                .enqueue_cq_puts(topic, queue_id, &cq, vec![staged_item])
                .await?;
            return Ok(res.pop().expect("single staged put returns one result"));
        }

        let _guard = cq.write_lock.lock().await;

        let queue_offset = cq.log.next_index() as i64;
        let store_timestamp = store_timestamp_override.unwrap_or_else(|| now_millis() as i64);
        let born_ts = if born_timestamp > 0 {
            born_timestamp
        } else {
            store_timestamp
        };
        let body_crc = crc32(&body) as i32;

        let mut msg = MessageExt {
            topic: topic.to_string(),
            queue_id,
            flag,
            queue_offset,
            physical_offset: 0,
            sys_flag,
            born_timestamp: born_ts,
            born_host,
            store_timestamp,
            store_host: self.store_host,
            reconsume_times: reconsume_times.max(0),
            prepared_transaction_offset,
            body,
            body_crc,
            properties,
        };
        let tags_code = msg.tags_code();
        let encoded = msg.encode()?;
        let msg_wire_size = encoded.len() as i32;

        if emit_sync_hook {
            let sync_hook = self.sync_data_commit_hook.read().clone();
            if let Some(hook) = sync_hook {
                let cmd = RocketReplicatedCommand::ReplicateMessage {
                    topic: topic.to_string(),
                    queue_id,
                    wire_bytes: encoded.to_vec(),
                };
                hook(cmd).await?;
            }
        }

        let loc = self.commit_log.append(encoded).await?;
        let physical_offset = loc.offset as i64;
        msg.physical_offset = physical_offset;

        let cq_entry = ConsumeQueueEntry {
            commit_log_offset: physical_offset,
            size: msg_wire_size,
            tags_code,
        };
        let assigned_index = cq.log.append(&cq_entry.to_bytes())?;
        debug_assert_eq!(assigned_index as i64, queue_offset);
        cq.last_update_ms
            .store(store_timestamp as u64, Ordering::Release);
        drop(_guard);

        let staging_topic = is_internal_staging_topic(topic);

        // Index UNIQ_KEY and space-separated KEYS into segmented HashIndexLog AFTER releasing
        // `cq.write_lock`, and only for user-visible topics (never half-tx/staging/retry/DLQ).
        if !staging_topic {
            self.index_message_keys(topic, &msg.properties, physical_offset, store_timestamp)?;
        }

        // Lightweight Message Queue (LMQ) multi-dispatch: single CommitLog append -> multiple %LMQ% queue 0 entries.
        if !staging_topic
            && self.enable_lmq()
            && let Some(raw_targets) = msg.properties.get(PROPERTY_INNER_MULTI_DISPATCH)
        {
            self.dispatch_lmq_entries(topic, raw_targets, cq_entry, store_timestamp as u64)
                .await?;
        }

        self.msg_put_total.fetch_add(1, Ordering::Relaxed);
        cq.notify.notify_waiters();

        // Request-Reply push-back: immediately push reply message to waiting client socket if registered.
        if !staging_topic {
            self.dispatch_reply_message(&msg);
        }

        let offset_msg_id = msg.offset_msg_id();
        let msg_id = msg.msg_id();
        Ok(PutMessageResult {
            msg_id,
            offset_msg_id,
            queue_id,
            queue_offset,
            commit_log_offset: physical_offset,
            transaction_id: None,
        })
    }

    fn build_staged_cq_msg(
        &self,
        msg: MessageExt,
        store_timestamp_override: Option<i64>,
        born_timestamp_raw: i64,
        staging_topic: bool,
        max_payload: usize,
    ) -> BrokerResult<StagedCqMsg> {
        let tags_code = msg.tags_code();
        let encoded = msg.encode_mut()?;
        if encoded.len() > max_payload {
            return Err(BrokerError::from(RustMqError::RecordTooLarge {
                size: encoded.len(),
                max_size: max_payload,
            }));
        }
        let born_v6 = msg.born_host.is_ipv6();
        let uniq_str = msg
            .properties
            .get(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .map(String::as_str)
            .filter(|s| !s.is_empty());
        let uniq_key: Option<Arc<str>> = uniq_str.map(Arc::from);
        let extra_keys = if !staging_topic
            && let Some(keys_str) = msg.properties.get(PROPERTY_KEYS)
        {
            extract_extra_index_keys(keys_str, uniq_str)
        } else {
            Vec::new()
        };
        let lmq_targets = if !staging_topic && self.enable_lmq() {
            msg.properties.get(PROPERTY_INNER_MULTI_DISPATCH).cloned()
        } else {
            None
        };
        let keep_for_reply = !staging_topic
            && !self.client_push_channels.is_empty()
            && msg
                .properties
                .get(PROPERTY_MESSAGE_REPLY_TO_CLIENT)
                .is_some_and(|s| !s.is_empty())
            && msg
                .properties
                .get(PROPERTY_CORRELATION_ID)
                .is_some_and(|s| !s.is_empty())
            && msg
                .properties
                .get(PROPERTY_MESSAGE_TYPE)
                .is_some_and(|t| t.eq_ignore_ascii_case(crate::constants::MESSAGE_TYPE_REPLY));
        let reply_msg = if keep_for_reply {
            Some(Box::new(msg))
        } else {
            None
        };
        Ok(StagedCqMsg {
            encoded,
            store_timestamp_override,
            born_timestamp_raw,
            born_v6,
            tags_code,
            uniq_key,
            extra_keys,
            lmq_targets,
            reply_msg,
        })
    }

    async fn enqueue_cq_puts(
        &self,
        topic: &str,
        queue_id: i32,
        cq: &Arc<ConsumeQueueHandle>,
        items: Vec<StagedCqMsg>,
    ) -> BrokerResult<Vec<PutMessageResult>> {
        let (tx, mut rx) = oneshot::channel();
        cq.pending_puts.lock().push_back(PendingCqPut {
            items,
            reply: PendingCqReply::Full(tx),
        });

        loop {
            tokio::select! {
                biased;
                res = &mut rx => {
                    return res.unwrap_or_else(|_| Err(BrokerError::Internal("consume queue put cancelled".into())));
                }
                _guard = cq.write_lock.lock() => {
                    self.flush_cq_one_wave_locked(topic, queue_id, cq).await;
                    drop(_guard);
                    if let Ok(res) = rx.try_recv() {
                        return res;
                    }
                }
            }
        }
    }

    async fn enqueue_cq_puts_compact(
        &self,
        topic: &str,
        queue_id: i32,
        cq: &Arc<ConsumeQueueHandle>,
        items: Vec<StagedCqMsg>,
    ) -> BrokerResult<PutBatchRawResult> {
        let (tx, mut rx) = oneshot::channel();
        cq.pending_puts.lock().push_back(PendingCqPut {
            items,
            reply: PendingCqReply::CompactBatch(tx),
        });

        loop {
            tokio::select! {
                biased;
                res = &mut rx => {
                    return res.unwrap_or_else(|_| Err(BrokerError::Internal("consume queue put cancelled".into())));
                }
                _guard = cq.write_lock.lock() => {
                    self.flush_cq_one_wave_locked(topic, queue_id, cq).await;
                    drop(_guard);
                    if let Ok(res) = rx.try_recv() {
                        return res;
                    }
                }
            }
        }
    }

    /// Flushes a single coalesced wave for `(topic, queue_id)` while holding `cq.write_lock`
    /// through `reply.send` so every popped waiter's oneshot is guaranteed populated before the
    /// next waiter can acquire `cq.write_lock`, preventing both spurious cancellation and leader
    /// starvation.
    async fn flush_cq_one_wave_locked(
        &self,
        topic: &str,
        queue_id: i32,
        cq: &Arc<ConsumeQueueHandle>,
    ) {
        let staging_topic = is_internal_staging_topic(topic);
        let mut wave: Vec<PendingCqPut> = Vec::new();
        let mut total_msgs = 0usize;
        {
            let mut q = cq.pending_puts.lock();
            while let Some(front) = q.front() {
                if !wave.is_empty() && total_msgs + front.items.len() > MAX_CQ_COALESCE_MSGS {
                    break;
                }
                let req = q.pop_front().expect("front exists");
                total_msgs += req.items.len();
                wave.push(req);
            }
        }
        if wave.is_empty() {
            return;
        }

        let base_q_offset = cq.log.next_index() as i64;
        let now_ts = now_millis() as i64;
        let mut valid_reqs: Vec<(usize, PendingCqReply)> = Vec::with_capacity(wave.len());
        let mut meta: Vec<StagedCommitMeta> = Vec::with_capacity(total_msgs);
        let mut encoded_payloads: Vec<Bytes> = Vec::with_capacity(total_msgs);
        let mut max_store_ts = now_ts;
        let mut offset_cursor = base_q_offset;
        let mut total_index_keys = 0usize;
        let mut any_lmq = false;

        for req in wave {
            let count = req.items.len();
            for (local_idx, mut item) in req.items.into_iter().enumerate() {
                let q_off = offset_cursor + local_idx as i64;
                let store_ts = item.store_timestamp_override.unwrap_or(now_ts);
                max_store_ts = max_store_ts.max(store_ts);
                let born_ts = if item.born_timestamp_raw > 0 {
                    item.born_timestamp_raw
                } else {
                    store_ts
                };
                if let Some(ref mut rmsg) = item.reply_msg {
                    rmsg.queue_offset = q_off;
                    rmsg.born_timestamp = born_ts;
                    rmsg.store_timestamp = store_ts;
                }
                MessageExt::patch_offsets_and_timestamps(
                    &mut item.encoded,
                    q_off,
                    born_ts,
                    store_ts,
                    item.born_v6,
                );
                let wire_size = item.encoded.len() as i32;
                encoded_payloads.push(item.encoded.freeze());
                total_index_keys +=
                    usize::from(item.uniq_key.is_some()) + item.extra_keys.len();
                any_lmq |= item.lmq_targets.is_some();
                meta.push(StagedCommitMeta {
                    queue_offset: q_off,
                    store_timestamp: store_ts,
                    wire_size,
                    tags_code: item.tags_code,
                    uniq_key: item.uniq_key,
                    extra_keys: item.extra_keys,
                    lmq_targets: item.lmq_targets,
                    reply_msg: item.reply_msg,
                });
            }
            offset_cursor += count as i64;
            valid_reqs.push((count, req.reply));
        }

        if meta.is_empty() {
            return;
        }

        let locs = match self.commit_log.append_batch(encoded_payloads).await {
            Ok(locs) => locs,
            Err(e) => {
                let msg = e.to_string();
                for (_, reply) in valid_reqs {
                    reply.send_err(BrokerError::Internal(msg.clone()));
                }
                return;
            }
        };

        let mut cq_raw_entries = Vec::with_capacity(meta.len());
        let mut lmq_dispatches = if any_lmq {
            Vec::with_capacity(4)
        } else {
            Vec::new()
        };
        let mut index_entries = if !staging_topic && total_index_keys > 0 {
            Vec::with_capacity(total_index_keys)
        } else {
            Vec::new()
        };
        let topic_arc: Option<Arc<str>> = if !staging_topic && total_index_keys > 0 {
            Some(Arc::from(topic))
        } else {
            None
        };

        for (m, loc) in meta.iter_mut().zip(locs.iter()) {
            let phy_off = loc.offset as i64;
            let entry = ConsumeQueueEntry {
                commit_log_offset: phy_off,
                size: m.wire_size,
                tags_code: m.tags_code,
            };
            cq_raw_entries.push(entry.to_bytes());
            if let Some(raw_targets) = m.lmq_targets.take() {
                lmq_dispatches.push((raw_targets, entry, m.store_timestamp as u64));
            }
            if let Some(ref t_arc) = topic_arc {
                let phy_u64 = loc.offset;
                let store_ts = m.store_timestamp;
                if let Some(ref uniq) = m.uniq_key {
                    index_entries.push(PendingKeyEntry {
                        topic: Arc::clone(t_arc),
                        key: Arc::clone(uniq),
                        is_uniq: true,
                        phy_offset: phy_u64,
                        store_ts,
                    });
                }
                for extra in m.extra_keys.drain(..) {
                    index_entries.push(PendingKeyEntry {
                        topic: Arc::clone(t_arc),
                        key: extra,
                        is_uniq: false,
                        phy_offset: phy_u64,
                        store_ts,
                    });
                }
            }
        }

        if let Err(e) = cq.log.append_batch(&cq_raw_entries) {
            let msg = e.to_string();
            for (_, reply) in valid_reqs {
                reply.send_err(BrokerError::Internal(msg.clone()));
            }
            return;
        }
        cq.last_update_ms
            .store(max_store_ts as u64, Ordering::Release);

        if !index_entries.is_empty() {
            self.key_indexer.enqueue(index_entries);
        }

        for (raw_targets, cq_entry, store_ts_u64) in lmq_dispatches {
            let _ = self
                .dispatch_lmq_entries(topic, &raw_targets, cq_entry, store_ts_u64)
                .await;
        }

        self.msg_put_total
            .fetch_add(meta.len() as u64, Ordering::Relaxed);
        cq.notify.notify_waiters();

        let mut item_iter = meta.into_iter().zip(locs);
        let id_stride = if self.store_host.is_ipv6() { 57 } else { 33 };
        for (count, reply) in valid_reqs {
            match reply {
                PendingCqReply::Full(tx) => {
                    let mut req_results = Vec::with_capacity(count);
                    for _ in 0..count {
                        let (mut m, loc) = item_iter.next().expect("msg count matches");
                        let phy_off = loc.offset as i64;
                        if let Some(mut rmsg) = m.reply_msg.take() {
                            rmsg.physical_offset = phy_off;
                            self.dispatch_reply_message(&rmsg);
                        }
                        let offset_msg_id = encode_message_id(self.store_host, phy_off);
                        let msg_id = m
                            .uniq_key
                            .as_deref()
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| offset_msg_id.clone());
                        req_results.push(PutMessageResult {
                            msg_id,
                            offset_msg_id,
                            queue_id,
                            queue_offset: m.queue_offset,
                            commit_log_offset: phy_off,
                            transaction_id: None,
                        });
                    }
                    let _ = tx.send(Ok(req_results));
                }
                PendingCqReply::CompactBatch(tx) => {
                    let mut offset_msg_ids = String::with_capacity(count * id_stride);
                    let mut first_q_off = 0i64;
                    for idx in 0..count {
                        let (m, loc) = item_iter.next().expect("msg count matches");
                        if idx == 0 {
                            first_q_off = m.queue_offset;
                        } else {
                            offset_msg_ids.push(',');
                        }
                        encode_message_id_into(
                            self.store_host,
                            loc.offset as i64,
                            &mut offset_msg_ids,
                        );
                    }
                    let _ = tx.send(Ok(PutBatchRawResult {
                        queue_id,
                        first_queue_offset: first_q_off,
                        offset_msg_ids,
                        message_count: count,
                    }));
                }
            }
        }
    }

    async fn dispatch_lmq_entries(
        &self,
        primary_topic: &str,
        raw_targets: &str,
        cq_entry: ConsumeQueueEntry,
        store_timestamp_ms: u64,
    ) -> BrokerResult<()> {
        const MAX_LMQ_TARGETS: usize = 64;
        let mut seen = HashSet::new();
        for token in raw_targets.split(',') {
            if seen.len() >= MAX_LMQ_TARGETS {
                break;
            }
            let lmq_name = token.trim();
            if !is_lmq(lmq_name) || lmq_name == primary_topic || !seen.insert(lmq_name) {
                continue;
            }
            if validate_topic_name(lmq_name).is_err() {
                continue;
            }
            let lmq_cq = self.get_or_open_consume_queue(lmq_name, 0)?;
            let _lmq_guard = lmq_cq.write_lock.lock().await;
            lmq_cq.log.append(&cq_entry.to_bytes())?;
            lmq_cq
                .last_update_ms
                .store(store_timestamp_ms, Ordering::Release);
            drop(_lmq_guard);
            lmq_cq.notify.notify_waiters();
        }
        Ok(())
    }

    async fn put_delayed_message(
        &self,
        mut req: PutMessageRequest,
        real_queue_id: i32,
        deliver_ms: u64,
        schedule_topic: &str,
        schedule_qid: i32,
    ) -> BrokerResult<PutMessageResult> {
        let now = now_millis();
        req.properties
            .insert(PROPERTY_REAL_TOPIC.to_string(), req.topic.clone());
        req.properties
            .insert(PROPERTY_REAL_QUEUE_ID.to_string(), real_queue_id.to_string());
        req.properties
            .insert(PROPERTY_TIMER_ENQUEUE_MS.to_string(), now.to_string());

        let mut res = self
            .put_direct_message(
                schedule_topic,
                schedule_qid,
                req.sys_flag,
                req.flag,
                req.born_timestamp,
                req.born_host,
                req.reconsume_times,
                0,
                req.body,
                req.properties,
            )
            .await?;

        let seq = self.delay_seq.fetch_add(1, Ordering::Relaxed);
        let kv_key = format!("{KV_PREFIX_DELAY}{deliver_ms:020}/{seq:020}");
        let task = DelayedTask {
            deliver_ms,
            seq,
            commit_log_offset: res.commit_log_offset,
            real_topic: req.topic,
            real_queue_id,
        };
        let raw = serde_json::to_vec(&task).map_err(|e| BrokerError::Internal(e.to_string()))?;
        self.meta_kv
            .write_batch_async(vec![KvBatchOp::Put {
                namespace: KvNamespace::RocketMqMeta,
                key: kv_key.as_bytes().to_vec(),
                value: raw,
            }])
            .await?;

        {
            let mut heap = self.delay_heap.lock();
            heap.push(Reverse((deliver_ms, seq, kv_key)));
        }
        self.delay_notify.notify_one();

        // Report target queue_id back to producer (consistent with RocketMQ schedule response).
        res.queue_id = real_queue_id;
        Ok(res)
    }

    async fn put_transaction_half_message(
        &self,
        mut req: PutMessageRequest,
        real_queue_id: i32,
    ) -> BrokerResult<PutMessageResult> {
        let tx_id = req
            .properties
            .get(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .cloned()
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string().to_uppercase());
        req.properties
            .insert(PROPERTY_REAL_TOPIC.to_string(), req.topic.clone());
        req.properties
            .insert(PROPERTY_REAL_QUEUE_ID.to_string(), real_queue_id.to_string());
        req.properties
            .insert(PROPERTY_PRODUCER_GROUP.to_string(), req.producer_group.clone());
        req.properties
            .insert(PROPERTY_TRANSACTION_ID.to_string(), tx_id.clone());

        const MAX_TX_IMMUNITY_MS: u64 = 24 * 60 * 60 * 1000;
        let immunity_ms = req
            .properties
            .get(PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS)
            .and_then(|v| v.parse::<u64>().ok())
            .map(|s| s.saturating_mul(1000).min(MAX_TX_IMMUNITY_MS))
            .unwrap_or_else(|| self.tx_timeout_ms.load(Ordering::Acquire));

        let mut res = self
            .put_direct_message(
                RMQ_SYS_TRANS_HALF_TOPIC,
                0,
                req.sys_flag | SYS_FLAG_TRANSACTION_PREPARED_TYPE,
                req.flag,
                req.born_timestamp,
                req.born_host,
                req.reconsume_times,
                0,
                req.body,
                req.properties,
            )
            .await?;

        let now = now_millis();
        let entry = HalfTxEntry {
            commit_log_offset: res.commit_log_offset,
            tran_state_table_offset: res.queue_offset,
            producer_group: req.producer_group,
            real_topic: req.topic,
            real_queue_id,
            msg_id: res.msg_id.clone(),
            offset_msg_id: res.offset_msg_id.clone(),
            transaction_id: tx_id.clone(),
            born_ms: now,
            next_check_ms: now.saturating_add(immunity_ms),
            check_times: 0,
        };
        let kv_key = format!("{KV_PREFIX_TX_HALF}{:020}", entry.commit_log_offset);
        let raw = serde_json::to_vec(&entry).map_err(|e| BrokerError::Internal(e.to_string()))?;
        self.meta_kv
            .write_batch_async(vec![KvBatchOp::Put {
                namespace: KvNamespace::RocketMqMeta,
                key: kv_key.into_bytes(),
                value: raw,
            }])
            .await?;
        self.insert_half_tx(entry);

        res.transaction_id = Some(tx_id);
        Ok(res)
    }

    // -------------------------------------------------------------------------
    // Core PullMessage with real async Long Polling + Tag & SQL92 Filtering
    // -------------------------------------------------------------------------

    /// Pulls up to `req.max_msg_nums` messages from `(topic, queue_id)` starting at `queue_offset`,
    /// applying Tag or SQL92 filtering and holding asynchronously via `Notify` if no new messages
    /// are available yet.
    pub async fn pull_message(&self, req: PullMessageRequest) -> BrokerResult<PullMessageResult> {
        self.pull_message_with(
            req,
            |r, f| self.try_pull_once(r, f),
            |res| res.status,
        )
        .await
    }

    /// Wire-ready variant of `pull_message` for Remoting 4.x consumers.
    ///
    /// For `*` subscriptions, reads raw `MessageExt` frames directly from `CommitLog` in a single
    /// `HotTailCache` lock and patches `queueOffset` / `physicalOffset` in place, completely
    /// bypassing `MessageExt::decode` and `MessageExt::encode`. For Tag/SQL92 filters, still
    /// skips re-encoding matched records.
    pub async fn pull_message_raw(
        &self,
        req: PullMessageRequest,
        max_body_bytes: usize,
    ) -> BrokerResult<PullRawMessageResult> {
        self.pull_message_with(
            req,
            |r, f| self.try_pull_raw_once(r, f, max_body_bytes),
            |res| res.status,
        )
        .await
    }

    async fn pull_message_with<T, F, S>(
        &self,
        req: PullMessageRequest,
        mut try_once: F,
        status_of: S,
    ) -> BrokerResult<T>
    where
        F: FnMut(&PullMessageRequest, &CompiledFilter) -> BrokerResult<T>,
        S: Fn(&T) -> PullStatus,
    {
        validate_topic_name(&req.topic)?;
        validate_group_name(&req.consumer_group)?;

        let sub_cfg = self.ensure_subscription_group(&req.consumer_group)?;
        if !sub_cfg.consume_enable {
            return Err(BrokerError::NoPermission(format!(
                "subscription group '{}' has consume disabled",
                req.consumer_group
            )));
        }
        if req.queue_id < 0 || req.queue_id >= 1024 {
            return Err(BrokerError::InvalidArgument(format!(
                "invalid queue_id {} for topic '{}'",
                req.queue_id, req.topic
            )));
        }
        let topic_cfg = self.get_topic(&req.topic);
        if let Some(ref tcfg) = topic_cfg {
            if (tcfg.perm & PERM_READ) == 0 {
                return Err(BrokerError::NoPermission(format!(
                    "topic '{}' does not allow reads",
                    req.topic
                )));
            }
            let max_q = tcfg.read_queue_nums.max(tcfg.write_queue_nums).max(1) as i32;
            if req.queue_id >= max_q {
                return Err(BrokerError::InvalidArgument(format!(
                    "queue_id {} out of bounds for topic '{}' (queues={max_q})",
                    req.queue_id, req.topic
                )));
            }
        }

        if (req.sys_flag & PULL_SYS_FLAG_COMMIT_OFFSET) != 0 && req.commit_offset >= 0 {
            let _ = self.update_consumer_offset(
                &req.consumer_group,
                &req.topic,
                req.queue_id,
                req.commit_offset,
            );
        }

        // Pre-compile SQL92 filter fail-fast before waiting.
        let compiled_filter = CompiledFilter::compile(&req.filter)?;

        let suspend_enabled = (req.sys_flag & PULL_SYS_FLAG_SUSPEND) != 0 && req.suspend_timeout_ms > 0;
        if !suspend_enabled {
            return try_once(&req, &compiled_filter);
        }

        // Avoid inserting unbounded queue_notifiers entries for non-existent arbitrary topics.
        let valid_lmq = is_lmq(&req.topic) && self.enable_lmq() && req.queue_id == 0;
        if topic_cfg.is_none() && !valid_lmq {
            return try_once(&req, &compiled_filter);
        }

        let suspend_ms = req.suspend_timeout_ms.min(300_000);
        let deadline = tokio::time::Instant::now()
            .checked_add(Duration::from_millis(suspend_ms))
            .unwrap_or_else(tokio::time::Instant::now);
        let notifier = self.get_or_create_notifier(&req.topic, req.queue_id);
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        loop {
            // Register notification BEFORE checking queue state to eliminate lost wakeups.
            let notified = notifier.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let attempt = try_once(&req, &compiled_filter)?;
            match status_of(&attempt) {
                PullStatus::Found | PullStatus::NoMatchedMsg | PullStatus::OffsetIllegal => {
                    return Ok(attempt);
                }
                PullStatus::NoNewMsg => {
                    // Exit immediately if the topic was deleted while waiting (don't sleep until deadline).
                    if *shutdown_rx.borrow() || (!valid_lmq && !self.topics.contains_key(&req.topic))
                    {
                        return Ok(attempt);
                    }
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Ok(attempt);
                    }
                    tokio::select! {
                        () = notified => {
                            // New message arrived or topic deleted; immediately re-check!
                            continue;
                        }
                        () = tokio::time::sleep_until(deadline) => {
                            return try_once(&req, &compiled_filter);
                        }
                        res = shutdown_rx.changed() => {
                            if res.is_err() || *shutdown_rx.borrow() {
                                return Ok(attempt);
                            }
                        }
                    }
                }
            }
        }
    }

    fn try_pull_raw_once(
        &self,
        req: &PullMessageRequest,
        filter: &CompiledFilter,
        max_body_bytes: usize,
    ) -> BrokerResult<PullRawMessageResult> {
        let Some(cq) = self.get_existing_consume_queue(&req.topic, req.queue_id) else {
            let topic_live = self.topics.contains_key(&req.topic)
                || (is_lmq(&req.topic) && self.enable_lmq() && req.queue_id == 0);
            let status = if topic_live && req.queue_offset != 0 {
                PullStatus::OffsetIllegal
            } else {
                PullStatus::NoNewMsg
            };
            return Ok(PullRawMessageResult {
                status,
                next_begin_offset: 0,
                min_offset: 0,
                max_offset: 0,
                body: Bytes::new(),
                message_count: 0,
            });
        };

        let min_offset = cq.log.min_index() as i64;
        let max_offset = cq.log.next_index() as i64;

        if req.queue_offset < min_offset {
            return Ok(PullRawMessageResult {
                status: PullStatus::OffsetIllegal,
                next_begin_offset: min_offset,
                min_offset,
                max_offset,
                body: Bytes::new(),
                message_count: 0,
            });
        }
        if req.queue_offset > max_offset {
            return Ok(PullRawMessageResult {
                status: PullStatus::OffsetIllegal,
                next_begin_offset: max_offset,
                min_offset,
                max_offset,
                body: Bytes::new(),
                message_count: 0,
            });
        }
        if req.queue_offset == max_offset {
            return Ok(PullRawMessageResult {
                status: PullStatus::NoNewMsg,
                next_begin_offset: max_offset,
                min_offset,
                max_offset,
                body: Bytes::new(),
                message_count: 0,
            });
        }

        let max_nums = req.max_msg_nums.clamp(1, 1024) as usize;
        let is_all = matches!(filter, CompiledFilter::All);
        let scan_limit = if is_all {
            max_nums
        } else {
            (max_nums * 8).min(2048)
        };
        let raw_entries = match cq.log.read_batch(req.queue_offset as u64, scan_limit) {
            Ok(entries) => entries,
            Err(RustMqError::OffsetOutOfRange { .. }) => {
                let new_min = cq.log.min_index() as i64;
                let new_max = cq.log.next_index() as i64;
                let next_begin = if req.queue_offset < new_min {
                    new_min
                } else {
                    new_max
                };
                return Ok(PullRawMessageResult {
                    status: PullStatus::OffsetIllegal,
                    next_begin_offset: next_begin,
                    min_offset: new_min,
                    max_offset: new_max,
                    body: Bytes::new(),
                    message_count: 0,
                });
            }
            Err(e) => return Err(e.into()),
        };

        let mut candidates: Vec<(i64, u64)> = Vec::with_capacity(raw_entries.len().min(max_nums));
        let mut scanned_end = req.queue_offset;
        for raw in &raw_entries {
            let entry = ConsumeQueueEntry::from_bytes(raw);
            let q_off = scanned_end;
            scanned_end += 1;
            if !is_all && !filter.fast_tag_hash_might_match(entry.tags_code) {
                continue;
            }
            if entry.commit_log_offset >= 0 {
                candidates.push((q_off, entry.commit_log_offset as u64));
            }
        }

        if candidates.is_empty() {
            return Ok(PullRawMessageResult {
                status: PullStatus::NoMatchedMsg,
                next_begin_offset: scanned_end,
                min_offset,
                max_offset,
                body: Bytes::new(),
                message_count: 0,
            });
        }

        let offsets: Vec<u64> = candidates.iter().map(|(_, off)| *off).collect();
        let records = self.commit_log.read_many_at(&offsets);
        let est_bytes: usize = if is_all {
            records
                .iter()
                .filter_map(|r| r.as_ref().ok().map(|rec| rec.payload.len()))
                .sum::<usize>()
                .min(max_body_bytes)
        } else {
            0
        };
        let mut body = BytesMut::with_capacity(est_bytes);
        let mut matched_count = 0usize;
        let mut next_begin_offset = scanned_end;

        for ((q_off, phy_u64), rec_res) in candidates.into_iter().zip(records) {
            let rec = match rec_res {
                Ok(r) => r,
                Err(e) => {
                    warn!(
                        topic = %req.topic,
                        queue_id = req.queue_id,
                        offset = phy_u64,
                        error = %e,
                        "skipping unreadable commitlog entry during raw pull"
                    );
                    continue;
                }
            };
            let phy_off = rec.offset as i64;

            if !is_all {
                let (mut msg, _) = match MessageExt::decode(&rec.payload) {
                    Ok(m) => m,
                    Err(e) => {
                        warn!(
                            topic = %req.topic,
                            queue_id = req.queue_id,
                            offset = phy_off,
                            error = %e,
                            "skipping corrupt commitlog entry during filtered raw pull"
                        );
                        continue;
                    }
                };
                msg.physical_offset = phy_off;
                msg.queue_offset = q_off;
                if !filter.matches(&msg) {
                    continue;
                }
            }

            let raw_len = rec.payload.len();
            if !body.is_empty() && body.len().saturating_add(raw_len) > max_body_bytes {
                next_begin_offset = q_off;
                break;
            }

            let start = body.len();
            body.extend_from_slice(&rec.payload);
            if !MessageExt::patch_wire_queue_and_physical_offset(
                &mut body[start..],
                q_off,
                phy_off,
            ) {
                body.truncate(start);
                if let Ok((mut msg, _)) = MessageExt::decode(&rec.payload) {
                    msg.physical_offset = phy_off;
                    msg.queue_offset = q_off;
                    if let Ok(encoded) = msg.encode() {
                        if !body.is_empty()
                            && body.len().saturating_add(encoded.len()) > max_body_bytes
                        {
                            next_begin_offset = q_off;
                            break;
                        }
                        body.extend_from_slice(&encoded);
                    } else {
                        continue;
                    }
                } else {
                    continue;
                }
            }

            matched_count += 1;
            if matched_count >= max_nums {
                next_begin_offset = q_off + 1;
                break;
            }
        }

        if matched_count == 0 {
            Ok(PullRawMessageResult {
                status: PullStatus::NoMatchedMsg,
                next_begin_offset,
                min_offset,
                max_offset,
                body: Bytes::new(),
                message_count: 0,
            })
        } else {
            self.msg_get_total
                .fetch_add(matched_count as u64, Ordering::Relaxed);
            Ok(PullRawMessageResult {
                status: PullStatus::Found,
                next_begin_offset,
                min_offset,
                max_offset,
                body: body.freeze(),
                message_count: matched_count,
            })
        }
    }

    fn try_pull_once(
        &self,
        req: &PullMessageRequest,
        filter: &CompiledFilter,
    ) -> BrokerResult<PullMessageResult> {
        let Some(cq) = self.get_existing_consume_queue(&req.topic, req.queue_id) else {
            // If the topic exists (or valid LMQ) with an empty queue (min=0, max=0) and the
            // consumer requests a non-zero offset (e.g. stale offset after recreate), return
            // OffsetIllegal pointing back to 0 so the client resets cleanly instead of stalling.
            let topic_live = self.topics.contains_key(&req.topic)
                || (is_lmq(&req.topic) && self.enable_lmq() && req.queue_id == 0);
            let status = if topic_live && req.queue_offset != 0 {
                PullStatus::OffsetIllegal
            } else {
                PullStatus::NoNewMsg
            };
            return Ok(PullMessageResult {
                status,
                next_begin_offset: 0,
                min_offset: 0,
                max_offset: 0,
                messages: Vec::new(),
            });
        };

        let min_offset = cq.log.min_index() as i64;
        let max_offset = cq.log.next_index() as i64;

        if req.queue_offset < min_offset {
            return Ok(PullMessageResult {
                status: PullStatus::OffsetIllegal,
                next_begin_offset: min_offset,
                min_offset,
                max_offset,
                messages: Vec::new(),
            });
        }
        if req.queue_offset > max_offset {
            return Ok(PullMessageResult {
                status: PullStatus::OffsetIllegal,
                next_begin_offset: max_offset,
                min_offset,
                max_offset,
                messages: Vec::new(),
            });
        }
        if req.queue_offset == max_offset {
            return Ok(PullMessageResult {
                status: PullStatus::NoNewMsg,
                next_begin_offset: max_offset,
                min_offset,
                max_offset,
                messages: Vec::new(),
            });
        }

        let max_nums = req.max_msg_nums.clamp(1, 1024) as usize;
        // Scan up to a bounded window so filtered-out messages still advance next_begin_offset cleanly.
        let scan_limit = (max_nums * 8).min(2048);
        let raw_entries = match cq.log.read_batch(req.queue_offset as u64, scan_limit) {
            Ok(entries) => entries,
            Err(RustMqError::OffsetOutOfRange { .. }) => {
                // Retention GC truncated the requested offset concurrently; signal OffsetIllegal.
                let new_min = cq.log.min_index() as i64;
                let new_max = cq.log.next_index() as i64;
                let next_begin = if req.queue_offset < new_min {
                    new_min
                } else {
                    new_max
                };
                return Ok(PullMessageResult {
                    status: PullStatus::OffsetIllegal,
                    next_begin_offset: next_begin,
                    min_offset: new_min,
                    max_offset: new_max,
                    messages: Vec::new(),
                });
            }
            Err(e) => return Err(e.into()),
        };
        let mut messages = Vec::with_capacity(max_nums);
        let mut cursor = req.queue_offset;

        for raw in raw_entries {
            let entry = ConsumeQueueEntry::from_bytes(&raw);
            let current_q_offset = cursor;
            cursor += 1;

            // Fast-path tag hash pre-check when filter is a single non-wildcard tag.
            if !filter.fast_tag_hash_might_match(entry.tags_code) {
                continue;
            }

            let msg = match self.read_message_at(entry.commit_log_offset, Some(current_q_offset)) {
                Ok(m) => m,
                Err(e) => {
                    warn!(
                        topic = %req.topic,
                        queue_id = req.queue_id,
                        offset = entry.commit_log_offset,
                        error = %e,
                        "skipping unreadable commitlog entry during pull"
                    );
                    continue;
                }
            };

            if filter.matches(&msg) {
                messages.push(msg);
                if messages.len() >= max_nums {
                    break;
                }
            }
        }

        if messages.is_empty() {
            Ok(PullMessageResult {
                status: PullStatus::NoMatchedMsg,
                next_begin_offset: cursor,
                min_offset,
                max_offset,
                messages,
            })
        } else {
            self.msg_get_total
                .fetch_add(messages.len() as u64, Ordering::Relaxed);
            Ok(PullMessageResult {
                status: PullStatus::Found,
                next_begin_offset: cursor,
                min_offset,
                max_offset,
                messages,
            })
        }
    }

    // -------------------------------------------------------------------------
    // 5.x Stateless Pop / Ack / ChangeInvisibleDuration / ForwardToDLQ
    // -------------------------------------------------------------------------

    /// Stateless 5.x Pop consumption: atomically advances pop offset, assigns an opaque receipt
    /// handle with invisible timeout, persists a `PopCheckPoint` for the Revive worker, and
    /// supports async long polling.
    pub async fn pop_message(&self, req: PopMessageRequest) -> BrokerResult<PopMessageResult> {
        validate_topic_name(&req.topic)?;
        validate_group_name(&req.consumer_group)?;
        let sub_cfg = self.ensure_subscription_group(&req.consumer_group)?;
        if !sub_cfg.consume_enable {
            return Err(BrokerError::NoPermission(format!(
                "subscription group '{}' has consume disabled",
                req.consumer_group
            )));
        }
        if req.queue_id < -1 || req.queue_id >= 1024 {
            return Err(BrokerError::InvalidArgument(format!(
                "invalid queue_id {} for topic '{}'",
                req.queue_id, req.topic
            )));
        }
        if let Some(tcfg) = self.get_topic(&req.topic) {
            if (tcfg.perm & PERM_READ) == 0 {
                return Err(BrokerError::NoPermission(format!(
                    "topic '{}' does not allow reads",
                    req.topic
                )));
            }
            let max_q = tcfg.read_queue_nums.max(tcfg.write_queue_nums).max(1) as i32;
            if req.queue_id >= 0 && req.queue_id >= max_q {
                return Err(BrokerError::InvalidArgument(format!(
                    "queue_id {} out of bounds for topic '{}' (queues={max_q})",
                    req.queue_id, req.topic
                )));
            }
        }

        let compiled_filter = CompiledFilter::compile(&req.filter)?;
        let invisible_ms = req.invisible_time_ms.clamp(100, 43_200_000);
        let poll_ms = req.poll_time_ms.min(300_000);
        let deadline = if poll_ms > 0 {
            tokio::time::Instant::now().checked_add(Duration::from_millis(poll_ms))
        } else {
            None
        };

        let retry_t = retry_topic(&req.consumer_group);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let mut progress_rounds = 0usize;

        loop {
            let topic_cfg = self.get_topic(&req.topic);
            let read_q_nums = topic_cfg.as_ref().map_or(1, |t| t.read_queue_nums.max(1));

            let valid_lmq = is_lmq(&req.topic) && self.enable_lmq() && req.queue_id <= 0;
            let (n_primary_opt, n_retry_opt) = if deadline.is_some()
                && (topic_cfg.is_some() || valid_lmq)
            {
                let watch_qid = if req.queue_id >= 0 { req.queue_id } else { 0 };
                (
                    Some(self.get_or_create_notifier(&req.topic, watch_qid)),
                    Some(self.get_or_create_notifier(&retry_t, 0)),
                )
            } else {
                (None, None)
            };

            let p_notified = n_primary_opt.as_ref().map(|n| n.notified());
            let r_notified = n_retry_opt.as_ref().map(|n| n.notified());
            tokio::pin!(p_notified);
            tokio::pin!(r_notified);
            if let Some(p) = p_notified.as_mut().as_pin_mut() {
                p.enable();
            }
            if let Some(r) = r_notified.as_mut().as_pin_mut() {
                r.enable();
            }

            let (result, made_progress) = self
                .try_pop_once(&req, &compiled_filter, read_q_nums, invisible_ms)
                .await?;
            if !result.items.is_empty() || *shutdown_rx.borrow() {
                return Ok(result);
            }

            if made_progress && result.rest_num > 0 && progress_rounds < 64 {
                progress_rounds += 1;
                if deadline.is_none_or(|dl| tokio::time::Instant::now() < dl) {
                    tokio::task::yield_now().await;
                    continue;
                }
            }

            let Some(dl) = deadline else {
                return Ok(result);
            };
            let now = tokio::time::Instant::now();
            if now >= dl {
                return Ok(result);
            }

            // When queue_id == -1 across multiple queues, poll on short interval alongside
            // primary/retry notify so arrivals on any queue wake quickly.
            let step_deadline = if (req.queue_id < 0 && read_q_nums > 1) || p_notified.is_none() {
                dl.min(now + Duration::from_millis(25))
            } else {
                dl
            };
            tokio::select! {
                () = async {
                    match p_notified.as_pin_mut() {
                        Some(f) => f.await,
                        None => std::future::pending().await,
                    }
                } => continue,
                () = async {
                    match r_notified.as_pin_mut() {
                        Some(f) => f.await,
                        None => std::future::pending().await,
                    }
                } => continue,
                () = tokio::time::sleep_until(step_deadline) => {
                    if tokio::time::Instant::now() >= dl {
                        return self
                            .try_pop_once(&req, &compiled_filter, read_q_nums, invisible_ms)
                            .await
                            .map(|(res, _)| res);
                    }
                    continue;
                }
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        return Ok(result);
                    }
                }
            }
        }
    }

    async fn try_pop_once(
        &self,
        req: &PopMessageRequest,
        filter: &CompiledFilter,
        read_q_nums: u32,
        invisible_ms: u64,
    ) -> BrokerResult<(PopMessageResult, bool)> {
        let retry_t = retry_topic(&req.consumer_group);
        let has_retry_cq = self.get_existing_consume_queue(&retry_t, 0).is_some();
        let valid_lmq = is_lmq(&req.topic) && self.enable_lmq() && req.queue_id <= 0;
        if !has_retry_cq && self.get_topic(&req.topic).is_none() && !valid_lmq {
            return Ok((
                PopMessageResult {
                    items: Vec::new(),
                    rest_num: 0,
                    pop_time_ms: now_millis(),
                    invisible_time_ms: invisible_ms,
                },
                false,
            ));
        }

        let lock_key = (req.consumer_group.clone(), req.topic.clone());
        let group_lock = self
            .pop_locks
            .entry(lock_key)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        let _guard = group_lock.lock().await;

        // Re-check %RETRY% CQ existence INSIDE `group_lock` so a FIFO revive that created the
        // retry CQ while we waited for `group_lock` is always popped BEFORE primary queue items.
        let has_retry_cq = self.get_existing_consume_queue(&retry_t, 0).is_some();

        let max_nums = req.max_msg_nums.clamp(1, 256) as usize;
        let pop_time_ms = now_millis();
        let mut items = Vec::new();
        let mut total_rest: i64 = 0;
        let mut any_progress = false;
        let mut kv_receipt: Option<KvCommitReceipt> = None;

        // 1. Check %RETRY%{group} first for revived messages belonging to req.topic.
        if has_retry_cq {
            let (mut retry_items, rest, progressed, receipt) = self.pop_from_single_queue(
                &req.consumer_group,
                &req.topic,
                &retry_t,
                0,
                max_nums - items.len(),
                invisible_ms,
                pop_time_ms,
                filter,
                true,
                req.order,
            )?;
            items.append(&mut retry_items);
            total_rest += rest;
            any_progress |= progressed;
            if receipt.is_some() {
                kv_receipt = receipt;
            }
        }

        // 2. Pop from target topic queue(s).
        let candidate_queues: Vec<i32> = if req.queue_id >= 0 {
            vec![req.queue_id]
        } else {
            let start = (self.pop_rr_counter.fetch_add(1, Ordering::Relaxed) as usize)
                % (read_q_nums as usize);
            (0..read_q_nums as usize)
                .map(|i| ((start + i) % (read_q_nums as usize)) as i32)
                .collect()
        };

        for qid in candidate_queues {
            if items.len() >= max_nums {
                if let Some(cq) = self.get_existing_consume_queue(&req.topic, qid) {
                    let cur =
                        self.current_pop_offset(&req.consumer_group, &req.topic, &req.topic, qid, false, &cq);
                    total_rest += (cq.log.next_index() as i64 - cur).max(0);
                }
                continue;
            }
            let (mut q_items, rest, progressed, receipt) = self.pop_from_single_queue(
                &req.consumer_group,
                &req.topic,
                &req.topic,
                qid,
                max_nums - items.len(),
                invisible_ms,
                pop_time_ms,
                filter,
                false,
                req.order,
            )?;
            items.append(&mut q_items);
            total_rest += rest;
            any_progress |= progressed;
            if receipt.is_some() {
                kv_receipt = receipt;
            }
        }

        drop(_guard);
        if let Some(receipt) = kv_receipt {
            receipt.wait().await?;
        }

        if !items.is_empty() {
            self.msg_get_total
                .fetch_add(items.len() as u64, Ordering::Relaxed);
        }

        Ok((
            PopMessageResult {
                items,
                rest_num: total_rest,
                pop_time_ms,
                invisible_time_ms: invisible_ms,
            },
            any_progress,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn pop_from_single_queue(
        &self,
        group: &str,
        logical_topic: &str,
        source_topic: &str,
        queue_id: i32,
        limit: usize,
        invisible_ms: u64,
        pop_time_ms: u64,
        filter: &CompiledFilter,
        is_retry_queue: bool,
        order: bool,
    ) -> BrokerResult<(Vec<PopMessageItem>, i64, bool, Option<KvCommitReceipt>)> {
        const CHUNK_SIZE: usize = 256;
        const MAX_POP_SCAN_PER_PASS: usize = 4096;

        if limit == 0 {
            return Ok((Vec::new(), 0, false, None));
        }
        let Some(cq) = self.get_existing_consume_queue(source_topic, queue_id) else {
            return Ok((Vec::new(), 0, false, None));
        };
        let min_offset = cq.log.min_index() as i64;
        let max_offset = cq.log.next_index() as i64;
        // For shared %RETRY%{group} queues, isolate the scan cursor per logical_topic so
        // popping retries for topic A never skips retry messages belonging to topic B.
        let pop_offset_topic = if is_retry_queue {
            format!("{source_topic}#{logical_topic}")
        } else {
            source_topic.to_string()
        };
        let initial_cursor = self
            .current_pop_offset(group, &pop_offset_topic, source_topic, queue_id, is_retry_queue, &cq)
            .max(min_offset);
        let mut cursor = initial_cursor;
        if cursor >= max_offset {
            return Ok((Vec::new(), 0, false, None));
        }

        let mut items = Vec::new();
        let mut batch_ops = Vec::new();
        let mut new_checkpoints = Vec::new();
        let mut acquired_fifo_locks: Vec<(String, String)> = Vec::new();
        let mut scanned = 0usize;
        let mut fifo_blocked = false;

        while items.len() < limit
            && cursor < max_offset
            && scanned < MAX_POP_SCAN_PER_PASS
            && !fifo_blocked
        {
            let chunk_len = ((max_offset - cursor) as usize)
                .min(MAX_POP_SCAN_PER_PASS - scanned)
                .min(CHUNK_SIZE);
            let raw_entries = match cq.log.read_batch(cursor as u64, chunk_len) {
                Ok(entries) => entries,
                Err(RustMqError::OffsetOutOfRange { .. }) => {
                    // Retention GC truncated old CQ entries concurrently; advance cursor to new min.
                    let new_min = cq.log.min_index() as i64;
                    if new_min > cursor {
                        cursor = new_min;
                        continue;
                    }
                    break;
                }
                Err(e) => return Err(e.into()),
            };
            if raw_entries.is_empty() {
                break;
            }
            scanned += raw_entries.len();

            for raw in raw_entries {
                let entry = ConsumeQueueEntry::from_bytes(&raw);
                let q_offset = cursor;

                // Fast-path: skip CommitLog read for non-matching tag hashes on primary queues.
                if !is_retry_queue && !filter.fast_tag_hash_might_match(entry.tags_code) {
                    cursor += 1;
                    continue;
                }

                let mut msg = match self.read_message_at(entry.commit_log_offset, Some(q_offset)) {
                    Ok(m) => m,
                    Err(_) => {
                        cursor += 1;
                        continue;
                    }
                };

                if is_retry_queue {
                    // Only pop retry messages belonging to the requested logical topic.
                    if msg
                        .properties
                        .get(PROPERTY_RETRY_TOPIC)
                        .map(String::as_str)
                        != Some(logical_topic)
                    {
                        cursor += 1;
                        continue;
                    }
                    msg.topic = logical_topic.to_string();
                }

                if !filter.matches(&msg) {
                    cursor += 1;
                    continue;
                }

                // Enforce strict single-in-flight FIFO ordering per (group, topic, message_group)
                // when the message carries SHARDING_KEY (MessageGroup) or `order == true`.
                let origin_qid = if is_retry_queue {
                    msg.properties
                        .get(PROPERTY_REAL_QUEUE_ID)
                        .and_then(|v| v.parse::<i32>().ok())
                        .unwrap_or(queue_id)
                } else {
                    queue_id
                };
                let fifo_group = msg
                    .properties
                    .get(PROPERTY_SHARDING_KEY)
                    .filter(|s| !s.is_empty())
                    .cloned()
                    .or_else(|| order.then(|| format!("__queue_{origin_qid}")));

                if let Some(ref mg) = fifo_group {
                    let lock_key = (group.to_string(), logical_topic.to_string(), mg.clone());
                    let already_locked = self.pop_fifo_locks.contains_key(&lock_key)
                        || acquired_fifo_locks.iter().any(|(m, _)| m == mg);
                    if already_locked {
                        // Stop before advancing cursor so this message stays pending until
                        // the in-flight predecessor is acked or revived.
                        fifo_blocked = true;
                        break;
                    }
                }

                cursor += 1;

                let nonce = Uuid::new_v4().simple().to_string();
                let receipt_handle = format!(
                    "{pop_time_ms} {invisible_ms} 0 {} {queue_id} {q_offset} {nonce}",
                    self.broker_name
                );
                msg.properties
                    .insert(PROPERTY_POP_CK.to_string(), receipt_handle.clone());

                if let Some(ref mg) = fifo_group {
                    acquired_fifo_locks.push((mg.clone(), receipt_handle.clone()));
                }

                let ck = PopCheckPoint {
                    receipt_handle: receipt_handle.clone(),
                    group: group.to_string(),
                    topic: logical_topic.to_string(),
                    source_topic: source_topic.to_string(),
                    queue_id,
                    queue_offset: q_offset,
                    commit_log_offset: entry.commit_log_offset,
                    pop_time_ms,
                    invisible_time_ms: invisible_ms,
                    expire_at_ms: pop_time_ms.saturating_add(invisible_ms),
                    reconsume_times: msg.reconsume_times,
                    msg_id: msg.msg_id(),
                    message_group: fifo_group,
                    origin_queue_id: Some(origin_qid),
                };
                let ck_key = format!("{KV_PREFIX_POP_CK}{receipt_handle}");
                let ck_val =
                    serde_json::to_vec(&ck).map_err(|e| BrokerError::Internal(e.to_string()))?;
                batch_ops.push(KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqMeta,
                    key: ck_key.into_bytes(),
                    value: ck_val,
                });
                new_checkpoints.push(ck);

                items.push(PopMessageItem {
                    message: msg,
                    receipt_handle,
                    pop_time_ms,
                    invisible_time_ms: invisible_ms,
                });

                if items.len() >= limit {
                    break;
                }
            }
        }

        let kv_receipt = if cursor != initial_cursor || !batch_ops.is_empty() {
            // Enqueue updated pop cursor + checkpoints atomically onto the WAL writer;
            // caller awaits the receipt AFTER dropping `group_lock` so concurrent pops coalesce.
            let pop_off_key = format!("{KV_PREFIX_POP_OFFSET}{group}/{pop_offset_topic}/{queue_id}");
            batch_ops.push(KvBatchOp::Put {
                namespace: KvNamespace::RocketMqMeta,
                key: pop_off_key.into_bytes(),
                value: cursor.to_be_bytes().to_vec(),
            });
            let receipt = self.meta_kv.enqueue_batch(batch_ops)?;

            // Publish FIFO locks & in-flight checkpoints BEFORE advancing pop_offsets in memory
            // so concurrent ack watermark convergence never observes the new cursor without its checkpoints.
            for (mg, handle) in acquired_fifo_locks {
                self.pop_fifo_locks.insert(
                    (group.to_string(), logical_topic.to_string(), mg),
                    handle,
                );
            }
            for ck in new_checkpoints {
                self.pop_checkpoints.insert(ck);
            }
            self.pop_offsets
                .insert((group.to_string(), pop_offset_topic, queue_id), cursor);
            Some(receipt)
        } else {
            None
        };

        let rest = (max_offset - cursor).max(0);
        Ok((items, rest, cursor > initial_cursor, kv_receipt))
    }

    fn release_fifo_lock(&self, ck: &PopCheckPoint) {
        if let Some(ref mg) = ck.message_group {
            let lock_key = (ck.group.clone(), ck.topic.clone(), mg.clone());
            self.pop_fifo_locks
                .remove_if(&lock_key, |_, held| held == &ck.receipt_handle);
            let origin_qid = ck.origin_queue_id.unwrap_or(ck.queue_id);
            self.notify_queue(&ck.topic, origin_qid);
            if origin_qid != 0 {
                self.notify_queue(&ck.topic, 0);
            }
            if ck.source_topic != ck.topic {
                self.notify_queue(&ck.source_topic, ck.queue_id);
            }
        }
    }

    fn notify_queue(&self, topic: &str, queue_id: i32) {
        if let Some(notifier) = self.queue_notifiers.get(&(topic.to_string(), queue_id)) {
            notifier.notify_waiters();
        }
    }

    fn current_pop_offset(
        &self,
        group: &str,
        pop_offset_topic: &str,
        source_topic: &str,
        queue_id: i32,
        is_retry_queue: bool,
        cq: &ConsumeQueueHandle,
    ) -> i64 {
        if let Some(off) = self
            .pop_offsets
            .get(&(group.to_string(), pop_offset_topic.to_string(), queue_id))
        {
            return *off;
        }
        if !is_retry_queue
            && let Some(off) = self.query_consumer_offset(group, source_topic, queue_id)
        {
            return off;
        }
        cq.log.min_index() as i64
    }

    /// Computes the next committed consumer offset watermark after removing `ck` from
    /// `pop_checkpoints` (for primary topic queues only), returning `Some(target)` when it
    /// advances strictly beyond the currently recorded consumer offset.
    fn compute_pop_offset_watermark(&self, ck: &PopCheckPoint) -> Option<i64> {
        if ck.source_topic != ck.topic {
            return None;
        }
        // Read `pop_offsets` BEFORE `pop_checkpoints.min_inflight_offset` (reverse of
        // `pop_from_single_queue`'s write order: checkpoints first, pop_offsets second)
        // so observing an advanced pop cursor guarantees its newly popped checkpoints are visible.
        let pop_cursor = self
            .pop_offsets
            .get(&(ck.group.clone(), ck.source_topic.clone(), ck.queue_id))
            .map(|v| *v)
            .unwrap_or(0);
        let target = match self.pop_checkpoints.min_inflight_offset(
            &ck.group,
            &ck.source_topic,
            ck.queue_id,
        ) {
            Some(oldest_inflight) => oldest_inflight,
            None => pop_cursor.max(ck.queue_offset + 1),
        };
        let cur = self
            .query_consumer_offset(&ck.group, &ck.source_topic, ck.queue_id)
            .unwrap_or(0);
        (target > cur).then_some(target)
    }

    fn delete_checkpoint_and_converge_watermark(&self, ck: &PopCheckPoint) -> BrokerResult<()> {
        let ck_key = format!("{KV_PREFIX_POP_CK}{}", ck.receipt_handle);
        let new_watermark = self.compute_pop_offset_watermark(ck);
        let mut ops = Vec::with_capacity(2);
        ops.push(KvBatchOp::Delete {
            namespace: KvNamespace::RocketMqMeta,
            key: ck_key.into_bytes(),
        });
        if let Some(next_off) = new_watermark {
            let off_key = format!(
                "{KV_PREFIX_OFFSET}{}/{}/{}",
                ck.group, ck.source_topic, ck.queue_id
            );
            ops.push(KvBatchOp::Put {
                namespace: KvNamespace::RocketMqOffsets,
                key: off_key.into_bytes(),
                value: next_off.to_be_bytes().to_vec(),
            });
        }
        self.meta_kv.write_batch(&ops)?;

        if let Some(next_off) = new_watermark {
            self.offsets
                .entry((ck.group.clone(), ck.source_topic.clone(), ck.queue_id))
                .and_modify(|v| *v = (*v).max(next_off))
                .or_insert(next_off);
            self.emit_meta_replication(RocketReplicatedCommand::UpdateOffset {
                group: ck.group.clone(),
                topic: ck.source_topic.clone(),
                queue_id: ck.queue_id,
                offset: next_off,
            });
        }
        Ok(())
    }

    /// Acknowledges a popped message by receipt handle, removing it from Revive tracking
    /// and releasing any strict FIFO `MessageGroup` lock.
    pub fn ack_message(
        &self,
        group: &str,
        topic: &str,
        receipt_handle: &str,
    ) -> BrokerResult<()> {
        if group.is_empty() || topic.is_empty() {
            return Err(BrokerError::InvalidReceiptHandle(
                "ack_message requires non-empty group and topic".into(),
            ));
        }
        let ck = self
            .pop_checkpoints
            .remove_matching(receipt_handle, group, topic)?;

        if let Err(e) = self.delete_checkpoint_and_converge_watermark(&ck) {
            self.pop_checkpoints.insert(ck);
            return Err(e);
        }

        self.release_fifo_lock(&ck);
        Ok(())
    }

    /// Asynchronously acknowledges a batch of popped receipt handles in a single coalesced KV
    /// batch write without blocking Tokio worker threads.
    pub async fn ack_messages_batch_async(
        &self,
        group: &str,
        topic: &str,
        receipt_handles: &[String],
    ) -> Vec<BrokerResult<()>> {
        if receipt_handles.is_empty() {
            return Vec::new();
        }
        if group.is_empty() || topic.is_empty() {
            return receipt_handles
                .iter()
                .map(|_| {
                    Err(BrokerError::InvalidReceiptHandle(
                        "ack_message requires non-empty group and topic".into(),
                    ))
                })
                .collect();
        }

        let mut results: Vec<BrokerResult<()>> = Vec::with_capacity(receipt_handles.len());
        let mut removed: Vec<(usize, PopCheckPoint)> = Vec::with_capacity(receipt_handles.len());
        for (idx, handle) in receipt_handles.iter().enumerate() {
            match self.pop_checkpoints.remove_matching(handle, group, topic) {
                Ok(ck) => {
                    removed.push((idx, ck));
                    results.push(Ok(()));
                }
                Err(e) => results.push(Err(e)),
            }
        }
        if removed.is_empty() {
            return results;
        }

        let mut ops: Vec<KvBatchOp> = Vec::with_capacity(removed.len() + 4);
        let mut converged_watermarks: HashMap<(String, String, i32), i64> = HashMap::new();
        for (_, ck) in &removed {
            let ck_key = format!("{KV_PREFIX_POP_CK}{}", ck.receipt_handle);
            ops.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: ck_key.into_bytes(),
            });
            if let Some(next_off) = self.compute_pop_offset_watermark(ck) {
                converged_watermarks
                    .entry((ck.group.clone(), ck.source_topic.clone(), ck.queue_id))
                    .and_modify(|v| *v = (*v).max(next_off))
                    .or_insert(next_off);
            }
        }
        for ((g, t, qid), next_off) in &converged_watermarks {
            let off_key = format!("{KV_PREFIX_OFFSET}{g}/{t}/{qid}");
            ops.push(KvBatchOp::Put {
                namespace: KvNamespace::RocketMqOffsets,
                key: off_key.into_bytes(),
                value: next_off.to_be_bytes().to_vec(),
            });
        }

        if let Err(e) = self.meta_kv.write_batch_async(ops).await {
            let err_msg = e.to_string();
            for (idx, ck) in removed {
                self.pop_checkpoints.insert(ck);
                results[idx] = Err(BrokerError::Internal(err_msg.clone()));
            }
            return results;
        }

        for ((g, t, qid), next_off) in converged_watermarks {
            self.offsets
                .entry((g.clone(), t.clone(), qid))
                .and_modify(|v| *v = (*v).max(next_off))
                .or_insert(next_off);
            self.emit_meta_replication(RocketReplicatedCommand::UpdateOffset {
                group: g,
                topic: t,
                queue_id: qid,
                offset: next_off,
            });
        }
        for (_, ck) in &removed {
            self.release_fifo_lock(ck);
        }
        results
    }

    /// Asynchronously acknowledges a single popped receipt handle without blocking Tokio workers.
    pub async fn ack_message_async(
        &self,
        group: &str,
        topic: &str,
        receipt_handle: &str,
    ) -> BrokerResult<()> {
        let mut res = self
            .ack_messages_batch_async(group, topic, &[receipt_handle.to_string()])
            .await;
        res.pop().unwrap_or(Ok(()))
    }

    /// Extends or shortens a popped message's invisible duration and returns a rotated receipt handle.
    pub fn change_invisible_duration(
        &self,
        group: &str,
        topic: &str,
        receipt_handle: &str,
        new_invisible_ms: u64,
    ) -> BrokerResult<String> {
        if group.is_empty() || topic.is_empty() {
            return Err(BrokerError::InvalidReceiptHandle(
                "change_invisible_duration requires non-empty group and topic".into(),
            ));
        }
        let orig_ck = self
            .pop_checkpoints
            .claim_matching(receipt_handle, group, topic)?;

        let old_key = format!("{KV_PREFIX_POP_CK}{receipt_handle}");
        if (!self.topics.contains_key(&orig_ck.topic) && !is_lmq(&orig_ck.topic))
            || !self.sub_groups.contains_key(&orig_ck.group)
        {
            self.pop_checkpoints.finish_claimed(receipt_handle);
            let _ = self
                .meta_kv
                .delete(KvNamespace::RocketMqMeta, old_key.as_bytes());
            self.release_fifo_lock(&orig_ck);
            return Err(BrokerError::InvalidReceiptHandle(format!(
                "receipt handle invalidated because topic '{}' or group '{}' was deleted",
                orig_ck.topic, orig_ck.group
            )));
        }

        let now = now_millis();
        let bounded = new_invisible_ms.clamp(50, 43_200_000);
        let new_nonce = Uuid::new_v4().simple().to_string();
        let new_handle = format!(
            "{now} {bounded} 0 {} {} {} {new_nonce}",
            self.broker_name, orig_ck.queue_id, orig_ck.queue_offset
        );
        let new_key = format!("{KV_PREFIX_POP_CK}{new_handle}");

        let mut ck = orig_ck.clone();
        ck.receipt_handle = new_handle.clone();
        ck.pop_time_ms = now;
        ck.invisible_time_ms = bounded;
        ck.expire_at_ms = now.saturating_add(bounded);

        let raw = match serde_json::to_vec(&ck) {
            Ok(v) => v,
            Err(e) => {
                self.pop_checkpoints.restore_claimed(orig_ck);
                return Err(BrokerError::Internal(e.to_string()));
            }
        };
        if let Err(e) = self.meta_kv.write_batch(&[
            KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: old_key.into_bytes(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::RocketMqMeta,
                key: new_key.clone().into_bytes(),
                value: raw,
            },
        ]) {
            self.pop_checkpoints.restore_claimed(orig_ck);
            return Err(e.into());
        }
        // Update FIFO lock BEFORE publishing `new_handle` via `complete_rotation` so neither
        // an immediate `ack_message(new_handle)` nor the revive worker can ever observe the old
        // receipt handle in `pop_fifo_locks` and leave the message group permanently locked.
        if let Some(ref mg) = ck.message_group {
            let lock_key = (ck.group.clone(), ck.topic.clone(), mg.clone());
            if let Some(mut held) = self.pop_fifo_locks.get_mut(&lock_key)
                && *held == receipt_handle
            {
                *held = new_handle.clone();
            }
        }
        if !self.pop_checkpoints.complete_rotation(receipt_handle, ck.clone()) {
            // Concurrently invalidated by topic/group delete or offset reset; do not resurrect
            // and clean up any FIFO lock entry pointing at the aborted `new_handle`.
            if let Some(ref mg) = ck.message_group {
                let lock_key = (ck.group.clone(), ck.topic.clone(), mg.clone());
                self.pop_fifo_locks
                    .remove_if(&lock_key, |_, held| *held == new_handle);
            }
            let _ = self
                .meta_kv
                .delete(KvNamespace::RocketMqMeta, new_key.as_bytes());
            return Err(BrokerError::InvalidReceiptHandle(format!(
                "receipt handle invalidated concurrently during rotation: '{receipt_handle}'"
            )));
        }
        Ok(new_handle)
    }

    /// Directly forwards an in-flight popped message to `%DLQ%{group}` (`ForwardMessageToDeadLetterQueue`).
    pub async fn forward_to_dlq(
        &self,
        group: &str,
        topic: &str,
        receipt_handle: &str,
    ) -> BrokerResult<PutMessageResult> {
        if group.is_empty() || topic.is_empty() {
            return Err(BrokerError::InvalidReceiptHandle(
                "forward_to_dlq requires non-empty group and topic".into(),
            ));
        }
        let ck = self
            .pop_checkpoints
            .claim_matching(receipt_handle, group, topic)?;

        // Write DLQ message BEFORE releasing the queue reservation or deleting the checkpoint
        // from meta_kv so concurrent acks never jump committed offsets past `ck.queue_offset`.
        let orig = match self.read_message_at(ck.commit_log_offset, Some(ck.queue_offset)) {
            Ok(m) => m,
            Err(e) => {
                self.pop_checkpoints.restore_claimed(ck);
                return Err(e);
            }
        };
        let dlq_res = match self
            .write_to_dlq(group, &ck.topic, orig, ck.reconsume_times.saturating_add(1))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.pop_checkpoints.restore_claimed(ck);
                return Err(e);
            }
        };

        if self.pop_checkpoints.finish_claimed(receipt_handle)
            && let Err(e) = self.delete_checkpoint_and_converge_watermark(&ck)
        {
            warn!(error = %e, receipt_handle, "failed to delete checkpoint after DLQ write");
        }
        self.release_fifo_lock(&ck);
        Ok(dlq_res)
    }

    fn resolve_send_msg_back_topic(
        orig: &MessageExt,
        group: Option<&str>,
        origin_topic: Option<&str>,
    ) -> BrokerResult<String> {
        // Reject internal/system staging records (e.g. uncommitted 2PC Half/Op, schedule staging)
        // and dead-letter topics so CommitLog offsets cannot be used to dirty-read or replay them.
        if is_system_topic(&orig.topic) || orig.topic.starts_with(DLQ_GROUP_TOPIC_PREFIX) {
            return Err(BrokerError::InvalidArgument(format!(
                "cannot send_msg_back internal or DLQ record from topic '{}'",
                orig.topic
            )));
        }
        if let Some(retry_owner) = orig.topic.strip_prefix(RETRY_GROUP_TOPIC_PREFIX) {
            if retry_owner.is_empty() {
                return Err(BrokerError::InvalidArgument(
                    "malformed %RETRY% topic with empty group".into(),
                ));
            }
            if let Some(caller_group) = group
                && !caller_group.is_empty()
                && caller_group != retry_owner
            {
                return Err(BrokerError::NoPermission(format!(
                    "group '{caller_group}' cannot send_msg_back retry record owned by '{retry_owner}'"
                )));
            }
            return orig
                .properties
                .get(PROPERTY_RETRY_TOPIC)
                .filter(|s| !s.is_empty())
                .cloned()
                .ok_or_else(|| {
                    BrokerError::InvalidArgument(format!(
                        "retry record in '{}' is missing {PROPERTY_RETRY_TOPIC}",
                        orig.topic
                    ))
                });
        }
        if !orig.topic.is_empty() {
            Ok(orig.topic.clone())
        } else if let Some(t) = origin_topic.filter(|s| !s.is_empty()) {
            Ok(t.to_string())
        } else {
            Err(BrokerError::InvalidArgument(
                "send_msg_back record has empty topic".into(),
            ))
        }
    }

    /// Reads the CommitLog record at `commit_log_offset` and returns its effective target topic
    /// (for ACL verification before mutating retry/DLQ state).
    pub fn peek_message_topic_at(&self, commit_log_offset: i64) -> BrokerResult<String> {
        let orig = self.read_message_at(commit_log_offset, None)?;
        Self::resolve_send_msg_back_topic(&orig, None, None)
    }

    /// Reads the CommitLog record at `commit_log_offset`, enforces send-back ownership for `group`,
    /// and returns its effective logical topic for ACL verification.
    pub fn peek_message_topic_for_send_back(
        &self,
        commit_log_offset: i64,
        group: &str,
    ) -> BrokerResult<String> {
        let orig = self.read_message_at(commit_log_offset, None)?;
        Self::resolve_send_msg_back_topic(&orig, Some(group), None)
    }

    // -------------------------------------------------------------------------
    // Retry & DLQ (`CONSUMER_SEND_MSG_BACK`)
    // -------------------------------------------------------------------------

    /// Handles `CONSUMER_SEND_MSG_BACK`: routes to `%RETRY%{group}` with delay level
    /// (`delayLevel == 0` -> `3 + reconsumeTimes`, `< 0` -> immediate DLQ) or `%DLQ%{group}`
    /// once `reconsumeTimes >= maxReconsumeTimes`.
    pub async fn send_msg_back(&self, req: SendMsgBackRequest) -> BrokerResult<PutMessageResult> {
        let orig = self.read_message_at(req.commit_log_offset, None)?;
        let orig_topic = Self::resolve_send_msg_back_topic(
            &orig,
            Some(&req.group),
            req.origin_topic.as_deref(),
        )?;
        let sub_group = self.ensure_subscription_group(&req.group)?;
        let max_reconsume = req.max_reconsume_times.unwrap_or(sub_group.retry_max_times);

        if req.delay_level < 0 || orig.reconsume_times >= max_reconsume {
            let next_reconsume = orig.reconsume_times.saturating_add(1);
            return self
                .write_to_dlq(&req.group, &orig_topic, orig, next_reconsume)
                .await;
        }

        let retry_t = retry_topic(&req.group);
        if self.get_topic(&retry_t).is_none() {
            let cfg = TopicConfig::new(
                &retry_t,
                sub_group.retry_queue_nums.max(1),
                sub_group.retry_queue_nums.max(1),
            );
            self.upsert_topic(cfg)?;
        }

        let delay_level = if req.delay_level == 0 {
            (3i32.saturating_add(orig.reconsume_times)).max(1) as usize
        } else {
            req.delay_level as usize
        };
        let level_count = self.delay_levels.read().len().max(1);
        let clamped_level = delay_level.clamp(1, level_count);

        let mut props = orig.properties.clone();
        props.insert(PROPERTY_RETRY_TOPIC.to_string(), orig_topic);
        props.insert(
            PROPERTY_ORIGIN_MESSAGE_ID.to_string(),
            req.origin_msg_id.unwrap_or_else(|| orig.msg_id()),
        );
        props.insert(
            PROPERTY_DELAY_TIME_LEVEL.to_string(),
            clamped_level.to_string(),
        );
        props.remove(PROPERTY_TIMER_DELIVER_MS);
        props.remove(PROPERTY_TIMER_DELAY_SEC);
        props.remove(PROPERTY_TIMER_DELAY_MS);
        props.remove(PROPERTY_REAL_TOPIC);
        props.remove(PROPERTY_REAL_QUEUE_ID);
        props.remove(PROPERTY_TRANSACTION_PREPARED);

        self.put_message(PutMessageRequest {
            producer_group: req.group,
            topic: retry_t,
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: orig.sys_flag & !SYS_FLAG_TRANSACTION_TYPE_MASK,
            flag: orig.flag,
            born_timestamp: orig.born_timestamp,
            born_host: orig.born_host,
            reconsume_times: orig.reconsume_times.saturating_add(1),
            body: orig.body,
            properties: props,
        })
        .await
    }

    async fn write_to_dlq(
        &self,
        group: &str,
        orig_topic: &str,
        orig: MessageExt,
        reconsume_times: i32,
    ) -> BrokerResult<PutMessageResult> {
        let dlq_t = dlq_topic(group);
        if self.get_topic(&dlq_t).is_none() {
            let cfg = TopicConfig::new(&dlq_t, 1, 1);
            self.upsert_topic(cfg)?;
        }

        let mut props = orig.properties.clone();
        props.insert(PROPERTY_DLQ_ORIGIN_TOPIC.to_string(), orig_topic.to_string());
        props.insert(PROPERTY_DLQ_ORIGIN_MESSAGE_ID.to_string(), orig.msg_id());
        props.remove(PROPERTY_DELAY_TIME_LEVEL);
        props.remove(PROPERTY_TIMER_DELIVER_MS);
        props.remove(PROPERTY_TIMER_DELAY_SEC);
        props.remove(PROPERTY_TIMER_DELAY_MS);
        props.remove(PROPERTY_REAL_TOPIC);
        props.remove(PROPERTY_REAL_QUEUE_ID);
        props.remove(PROPERTY_TRANSACTION_PREPARED);

        self.put_direct_message(
            &dlq_t,
            0,
            orig.sys_flag & !SYS_FLAG_TRANSACTION_TYPE_MASK,
            orig.flag,
            orig.born_timestamp,
            orig.born_host,
            reconsume_times,
            0,
            orig.body,
            props,
        )
        .await
    }

    // -------------------------------------------------------------------------
    // 2PC Transaction Management (`END_TRANSACTION` + Check Listeners)
    // -------------------------------------------------------------------------

    /// Registers a live producer listener channel for server-initiated `CHECK_TRANSACTION_STATE`.
    pub fn register_tx_check_listener(
        &self,
        producer_group: &str,
    ) -> (u64, mpsc::UnboundedReceiver<TransactionCheckEvent>) {
        self.register_tx_check_listener_with_key(producer_group, None)
    }

    /// Registers a live producer listener channel bound to an authenticated `access_key`.
    pub fn register_tx_check_listener_with_key(
        &self,
        producer_group: &str,
        access_key: Option<String>,
    ) -> (u64, mpsc::UnboundedReceiver<TransactionCheckEvent>) {
        let id = self.tx_listener_seq.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.tx_check_listeners
            .entry(producer_group.to_string())
            .or_default()
            .push(TxCheckListenerEntry { id, access_key, tx });
        (id, rx)
    }

    /// Unregisters a previously registered transaction check listener (on connection close).
    pub fn unregister_tx_check_listener(&self, producer_group: &str, listener_id: u64) {
        let mut should_remove = false;
        if let Some(mut list) = self.tx_check_listeners.get_mut(producer_group) {
            list.retain(|item| item.id != listener_id);
            should_remove = list.is_empty();
        }
        if should_remove {
            self.tx_check_listeners
                .remove_if(producer_group, |_, v| v.is_empty());
        }
    }

    fn insert_half_tx(&self, entry: HalfTxEntry) {
        let offset = entry.commit_log_offset;
        let tx_id = entry.transaction_id.clone();
        self.half_txs.insert(offset, entry);
        if !tx_id.is_empty() {
            let mut list = self.half_tx_by_tx_id.entry(tx_id).or_default();
            if !list.contains(&offset) {
                list.push(offset);
            }
        }
    }

    fn remove_half_tx(&self, offset: i64) -> Option<HalfTxEntry> {
        let (_, entry) = self.half_txs.remove(&offset)?;
        if !entry.transaction_id.is_empty() {
            let mut should_remove = false;
            if let Some(mut list) = self.half_tx_by_tx_id.get_mut(&entry.transaction_id) {
                list.retain(|&o| o != offset);
                should_remove = list.is_empty();
            }
            if should_remove {
                self.half_tx_by_tx_id
                    .remove_if(&entry.transaction_id, |_, v| v.is_empty());
            }
        }
        Some(entry)
    }

    fn matches_half_tx_ids(
        v: &HalfTxEntry,
        transaction_id: Option<&str>,
        msg_id: Option<&str>,
    ) -> bool {
        let tid = transaction_id.filter(|s| !s.is_empty());
        let mid = msg_id.filter(|s| !s.is_empty());
        match (tid, mid) {
            (Some(t), Some(m)) => v.transaction_id == t && (v.msg_id == m || v.offset_msg_id == m),
            (Some(t), None) => v.transaction_id == t,
            (None, Some(m)) => v.msg_id == m || v.offset_msg_id == m,
            (None, None) => true,
        }
    }

    fn find_half_tx_offset(
        &self,
        commit_log_offset: i64,
        tran_state_table_offset: i64,
        transaction_id: Option<&str>,
        msg_id: Option<&str>,
        expected_topic: Option<&str>,
    ) -> Option<i64> {
        let tid = transaction_id.filter(|s| !s.is_empty());
        let mid = msg_id.filter(|s| !s.is_empty());

        // 1. O(1) direct lookup by commit_log_offset first (disambiguates duplicate UNIQ_KEYs).
        if commit_log_offset >= 0
            && let Some(entry) = self.half_txs.get(&commit_log_offset)
            && Self::matches_half_tx_ids(entry.value(), tid, mid)
        {
            return Some(commit_log_offset);
        }

        // 2. O(1) secondary index lookup by transaction_id (used by gRPC EndTransaction).
        // Prefer an entry matching `expected_topic` when a tx_id collides across topics, while
        // falling back to a mismatched-topic entry so callers still receive explicit NoPermission.
        if let Some(t) = tid {
            let mut fallback = None;
            if let Some(offsets) = self.half_tx_by_tx_id.get(t) {
                for &off in offsets.value() {
                    if let Some(entry) = self.half_txs.get(&off)
                        && Self::matches_half_tx_ids(entry.value(), tid, mid)
                    {
                        if expected_topic.is_none_or(|exp| entry.real_topic == exp) {
                            return Some(off);
                        }
                        if fallback.is_none() {
                            fallback = Some(off);
                        }
                    }
                }
            }
            return fallback;
        }

        // 3. msg_id-only lookup: O(1) via offset MessageId decode, then bounded scan for UNIQ_KEY.
        if let Some(m) = mid {
            if let Ok((_, phy_off)) = decode_message_id(m)
                && let Some(entry) = self.half_txs.get(&phy_off)
                && Self::matches_half_tx_ids(entry.value(), None, Some(m))
            {
                return Some(phy_off);
            }
            let mut fallback = None;
            for e in self.half_txs.iter() {
                if Self::matches_half_tx_ids(e.value(), None, Some(m)) {
                    if expected_topic.is_none_or(|exp| e.value().real_topic == exp) {
                        return Some(e.value().commit_log_offset);
                    }
                    if fallback.is_none() {
                        fallback = Some(e.value().commit_log_offset);
                    }
                }
            }
            return fallback;
        }

        // 4. Fallback by tran_state_table_offset when neither commit_log_offset nor IDs matched.
        if tran_state_table_offset >= 0 {
            let mut fallback = None;
            for e in self.half_txs.iter() {
                let v = e.value();
                if v.tran_state_table_offset == tran_state_table_offset {
                    if expected_topic.is_none_or(|exp| v.real_topic == exp) {
                        return Some(v.commit_log_offset);
                    }
                    if fallback.is_none() {
                        fallback = Some(v.commit_log_offset);
                    }
                }
            }
            fallback
        } else {
            None
        }
    }

    /// Resolves the target `real_topic` of a pending half-transaction for ACL authorization
    /// before executing `end_transaction`.
    pub fn resolve_half_tx_topic(
        &self,
        commit_log_offset: i64,
        tran_state_table_offset: i64,
        transaction_id: Option<&str>,
        msg_id: Option<&str>,
    ) -> Option<String> {
        let offset = self.find_half_tx_offset(
            commit_log_offset,
            tran_state_table_offset,
            transaction_id,
            msg_id,
            None,
        )?;
        self.half_txs.get(&offset).map(|e| e.real_topic.clone())
    }

    /// Resolves a prepared (Half) transaction message (`COMMIT`, `ROLLBACK`, or `UNKNOWN`).
    pub async fn end_transaction(&self, req: EndTransactionRequest) -> BrokerResult<()> {
        if req.commit_or_rollback == TransactionCommitState::Unknown {
            return Ok(());
        }

        let target_offset = self.find_half_tx_offset(
            req.commit_log_offset,
            req.tran_state_table_offset,
            req.transaction_id.as_deref(),
            req.msg_id.as_deref(),
            req.expected_topic.as_deref(),
        );

        let Some(offset) = target_offset else {
            return Err(BrokerError::QueryNotFound(format!(
                "prepared transaction message not found (offset={}, tx_id={:?})",
                req.commit_log_offset, req.transaction_id
            )));
        };

        if let Some(existing) = self.half_txs.get(&offset) {
            if let Some(ref expected) = req.expected_topic
                && existing.real_topic != *expected
            {
                return Err(BrokerError::NoPermission(format!(
                    "transaction topic mismatch: expected '{}', got '{}'",
                    existing.real_topic, expected
                )));
            }
            if req.enforce_producer_group
                && !existing.producer_group.is_empty()
                && (req.producer_group.is_empty()
                    || existing.producer_group != req.producer_group)
            {
                return Err(BrokerError::NoPermission(format!(
                    "transaction producer group mismatch: expected '{}', got '{}'",
                    existing.producer_group, req.producer_group
                )));
            }
        }

        let Some(entry) = self.remove_half_tx(offset) else {
            return Ok(());
        };

        // On Commit, durably write the committed message to its target topic BEFORE deleting
        // the HalfTxEntry from meta_kv; restore in-memory entry on any failure so tx check recovers.
        if req.commit_or_rollback == TransactionCommitState::Commit {
            if !self.topics.contains_key(&entry.real_topic) {
                let kv_key = format!("{KV_PREFIX_TX_HALF}{:020}", entry.commit_log_offset);
                let _kv_guard = self.tx_kv_lock.lock();
                let _ = self
                    .meta_kv
                    .delete(KvNamespace::RocketMqMeta, kv_key.as_bytes());
                return Err(BrokerError::TopicNotExist(entry.real_topic));
            }
            let half_msg = match self
                .read_message_at(entry.commit_log_offset, Some(entry.tran_state_table_offset))
            {
                Ok(m) => m,
                Err(e) => {
                    self.insert_half_tx(entry);
                    return Err(e);
                }
            };
            let mut props = half_msg.properties;
            props.remove(PROPERTY_REAL_TOPIC);
            props.remove(PROPERTY_REAL_QUEUE_ID);
            props.remove(PROPERTY_TRANSACTION_PREPARED);
            props.insert(
                PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET.to_string(),
                entry.tran_state_table_offset.to_string(),
            );
            let sys_flag = (half_msg.sys_flag & !SYS_FLAG_TRANSACTION_TYPE_MASK)
                | SYS_FLAG_TRANSACTION_COMMIT_TYPE;

            if let Err(e) = self
                .put_direct_message(
                    &entry.real_topic,
                    entry.real_queue_id,
                    sys_flag,
                    half_msg.flag,
                    half_msg.born_timestamp,
                    half_msg.born_host,
                    half_msg.reconsume_times,
                    entry.tran_state_table_offset,
                    half_msg.body,
                    props,
                )
                .await
            {
                self.insert_half_tx(entry);
                return Err(e);
            }
        }

        let kv_key = format!("{KV_PREFIX_TX_HALF}{:020}", entry.commit_log_offset);
        let del_receipt = {
            let _kv_guard = self.tx_kv_lock.lock();
            self.meta_kv.enqueue_batch(vec![KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: kv_key.into_bytes(),
            }])
        };
        let del_res = match del_receipt {
            Ok(receipt) => receipt.wait().await,
            Err(e) => Err(e),
        };
        if let Err(e) = del_res {
            if req.commit_or_rollback != TransactionCommitState::Commit {
                self.insert_half_tx(entry);
            }
            return Err(e.into());
        }

        // Record op marker in RMQ_SYS_TRANS_OP_HALF_TOPIC.
        let op_body = Bytes::from(format!("{}", entry.tran_state_table_offset));
        let mut op_props = BTreeMap::new();
        op_props.insert("TAGS".to_string(), "d".to_string());
        let _ = self
            .put_direct_message(
                RMQ_SYS_TRANS_OP_HALF_TOPIC,
                0,
                0,
                0,
                now_millis() as i64,
                self.store_host,
                0,
                entry.tran_state_table_offset,
                op_body,
                op_props,
            )
            .await;

        Ok(())
    }

    // -------------------------------------------------------------------------
    // Consumer Offsets, Timestamps, and Message Lookup
    // -------------------------------------------------------------------------

    pub fn query_consumer_offset(&self, group: &str, topic: &str, queue_id: i32) -> Option<i64> {
        self.offsets
            .get(&(group.to_string(), topic.to_string(), queue_id))
            .map(|v| *v)
    }

    pub fn update_consumer_offset(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
    ) -> BrokerResult<()> {
        self.update_consumer_offset_inner(group, topic, queue_id, offset, true)
    }

    fn update_consumer_offset_inner(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
        emit_hook: bool,
    ) -> BrokerResult<()> {
        validate_group_name(group)?;
        validate_topic_name(topic)?;
        if emit_hook
            && !self.auto_create_sub_group.load(Ordering::Acquire)
            && !self.sub_groups.contains_key(group)
        {
            return Err(BrokerError::QueryNotFound(format!(
                "subscription group '{group}' does not exist"
            )));
        }
        // Skip redundant redb write transactions and Raft replication proposals when periodic
        // client offset heartbeats report an already-persisted identical offset.
        let mem_key = (group.to_string(), topic.to_string(), queue_id);
        let offset_unchanged = self.offsets.get(&mem_key).is_some_and(|v| *v == offset);
        if offset_unchanged
            && (emit_hook || self.pop_offsets.get(&mem_key).is_some_and(|v| *v == offset))
        {
            return Ok(());
        }

        let key = format!("{KV_PREFIX_OFFSET}{group}/{topic}/{queue_id}");
        self.meta_kv.put(
            KvNamespace::RocketMqOffsets,
            key.as_bytes(),
            &offset.to_be_bytes(),
        )?;
        self.offsets.insert(mem_key.clone(), offset);
        if !emit_hook {
            // Keep Pop cursors in sync on replicated follower updates so leader failover
            // resumes Pop consumers from the replicated offset.
            let pop_key = format!("{KV_PREFIX_POP_OFFSET}{group}/{topic}/{queue_id}");
            self.meta_kv.put(
                KvNamespace::RocketMqMeta,
                pop_key.as_bytes(),
                &offset.to_be_bytes(),
            )?;
            self.pop_offsets.insert(mem_key, offset);
        }
        if emit_hook {
            self.emit_meta_replication(RocketReplicatedCommand::UpdateOffset {
                group: group.to_string(),
                topic: topic.to_string(),
                queue_id,
                offset,
            });
        }
        Ok(())
    }

    pub fn get_max_offset(&self, topic: &str, queue_id: i32) -> i64 {
        self.get_existing_consume_queue(topic, queue_id)
            .map_or(0, |cq| cq.log.next_index() as i64)
    }

    pub fn get_min_offset(&self, topic: &str, queue_id: i32) -> i64 {
        self.get_existing_consume_queue(topic, queue_id)
            .map_or(0, |cq| cq.log.min_index() as i64)
    }

    pub fn get_earliest_msg_storetime(&self, topic: &str, queue_id: i32) -> i64 {
        let Some(cq) = self.get_existing_consume_queue(topic, queue_id) else {
            return -1;
        };
        let min_idx = cq.log.min_index();
        let max_idx = cq.log.next_index();
        if min_idx >= max_idx {
            return -1;
        }
        let Ok(raw) = cq.log.read(min_idx) else {
            return -1;
        };
        let entry = ConsumeQueueEntry::from_bytes(&raw);
        self.read_message_at(entry.commit_log_offset, Some(min_idx as i64))
            .map_or(-1, |m| m.store_timestamp)
    }

    /// Binary-searches the ConsumeQueue for the earliest offset whose `store_timestamp >= timestamp_ms`.
    pub fn search_offset_by_timestamp(
        &self,
        topic: &str,
        queue_id: i32,
        timestamp_ms: i64,
    ) -> i64 {
        let Some(cq) = self.get_existing_consume_queue(topic, queue_id) else {
            return 0;
        };
        let mut low = cq.log.min_index();
        let high = cq.log.next_index();
        if low >= high {
            return high as i64;
        }
        let mut right = high;
        while low < right {
            let mid = low + (right - low) / 2;
            let ts = cq
                .log
                .read(mid)
                .ok()
                .and_then(|raw| {
                    let e = ConsumeQueueEntry::from_bytes(&raw);
                    self.read_message_at(e.commit_log_offset, Some(mid as i64)).ok()
                })
                // Expired/reclaimed CommitLog entries are older than any live timestamp.
                .map_or(i64::MIN, |m| m.store_timestamp);
            if ts < timestamp_ms {
                low = mid + 1;
            } else {
                right = mid;
            }
        }
        low as i64
    }

    /// Resets consumer group offsets for every queue of `topic` to `search_offset_by_timestamp`.
    pub fn reset_consumer_offset(
        &self,
        group: &str,
        topic: &str,
        timestamp_ms: i64,
    ) -> BrokerResult<HashMap<MessageQueue, i64>> {
        let Some(cfg) = self.get_topic(topic) else {
            return Err(BrokerError::TopicNotExist(topic.to_string()));
        };

        // Clear any in-flight Pop checkpoints and FIFO locks for `(group, topic)` so Pop
        // consumers can immediately resume from the reset offset without deadlocking.
        let mut ck_deletes = Vec::new();
        for ck in self.pop_checkpoints.remove_for_group_topic(group, topic) {
            self.release_fifo_lock(&ck);
            ck_deletes.push(KvBatchOp::Delete {
                namespace: KvNamespace::RocketMqMeta,
                key: format!("{KV_PREFIX_POP_CK}{}", ck.receipt_handle).into_bytes(),
            });
        }
        let fifo_keys: Vec<(String, String, String)> = self
            .pop_fifo_locks
            .iter()
            .filter(|e| e.key().0 == group && e.key().1 == topic)
            .map(|e| e.key().clone())
            .collect();
        for k in fifo_keys {
            self.pop_fifo_locks.remove(&k);
        }
        if !ck_deletes.is_empty() {
            self.meta_kv.write_batch(&ck_deletes)?;
        }

        let mut updated = HashMap::new();
        for qid in 0..cfg.read_queue_nums as i32 {
            let new_off = if timestamp_ms < 0 {
                self.get_max_offset(topic, qid)
            } else {
                self.search_offset_by_timestamp(topic, qid, timestamp_ms)
            };
            self.update_consumer_offset(group, topic, qid, new_off)?;
            // Keep Pop consumption cursors in sync when offsets are reset.
            let pop_key = format!("{KV_PREFIX_POP_OFFSET}{group}/{topic}/{qid}");
            self.meta_kv.put(
                KvNamespace::RocketMqMeta,
                pop_key.as_bytes(),
                &new_off.to_be_bytes(),
            )?;
            self.pop_offsets
                .insert((group.to_string(), topic.to_string(), qid), new_off);
            updated.insert(
                MessageQueue {
                    topic: topic.to_string(),
                    broker_name: self.broker_name.clone(),
                    queue_id: qid,
                },
                new_off,
            );
        }
        Ok(updated)
    }

    /// Reads a message directly by its CommitLog physical offset (`VIEW_MESSAGE_BY_ID`).
    pub fn view_message_by_offset(&self, physical_offset: i64) -> BrokerResult<MessageExt> {
        self.read_message_at(physical_offset, None)
    }

    /// Resolves a message by broker offset `MessageId` or `UNIQ_KEY` using `HashIndexLog`.
    pub fn view_message_by_id(&self, topic: Option<&str>, msg_id: &str) -> BrokerResult<MessageExt> {
        let topic_filter = topic.filter(|t| !t.is_empty());
        if let Ok((_, physical_offset)) = decode_message_id(msg_id)
            && let Ok(msg) = self.read_message_at(physical_offset, None)
            && topic_filter.is_none_or(|t| msg.topic == t)
        {
            return Ok(msg);
        }

        let lookup_key = match topic {
            Some(t) if !t.is_empty() => format!("{t}#{msg_id}"),
            _ => format!("{UNIQ_INDEX_PREFIX}{msg_id}"),
        };
        let offsets = self
            .key_indexer
            .query_merged(&lookup_key, 32, 0, i64::MAX)?;
        let mut seen = HashSet::new();
        for phy_offset in offsets {
            if !seen.insert(phy_offset) {
                continue;
            }
            if let Ok(msg) = self.read_message_at(phy_offset as i64, None) {
                let topic_matches = topic.is_none_or(|t| t.is_empty() || msg.topic == t);
                if topic_matches && msg.uniq_key() == Some(msg_id) {
                    return Ok(msg);
                }
            }
        }

        Err(BrokerError::QueryNotFound(format!(
            "message '{msg_id}' not found"
        )))
    }

    /// Queries messages indexed by `KEYS` or `UNIQ_KEY` in `HashIndexLog` within an optional
    /// millisecond timestamp window (`QUERY_MESSAGE`).
    pub fn query_messages_by_key(
        &self,
        topic: &str,
        key: &str,
        max_num: usize,
        begin_timestamp: i64,
        end_timestamp: i64,
    ) -> BrokerResult<Vec<MessageExt>> {
        if topic.is_empty() || key.is_empty() {
            return Ok(Vec::new());
        }
        let limit = max_num.clamp(1, 256);
        let fetch_limit = (limit * 8).max(64);
        // HashIndexLog stores 1-second truncated time_diff; widen coarse bounds by 1s and
        // enforce exact millisecond bounds after reading MessageExt from CommitLog.
        let idx_begin = if begin_timestamp <= 0 {
            0
        } else {
            begin_timestamp.saturating_sub(1_000)
        };
        let idx_end = if end_timestamp <= 0 {
            i64::MAX
        } else {
            end_timestamp.saturating_add(1_000)
        };

        let index_key = format!("{topic}#{key}");
        let candidate_offsets = self
            .key_indexer
            .query_merged(&index_key, fetch_limit, idx_begin, idx_end)?;

        let mut seen = HashSet::new();
        let mut msgs = Vec::with_capacity(limit.min(candidate_offsets.len()));
        for phy_offset in candidate_offsets {
            if !seen.insert(phy_offset) {
                continue;
            }
            if let Ok(msg) = self.read_message_at(phy_offset as i64, None) {
                if msg.topic != topic {
                    continue;
                }
                let exact_key_match = msg.uniq_key() == Some(key)
                    || msg
                        .properties
                        .get(PROPERTY_KEYS)
                        .is_some_and(|ks| ks.split_whitespace().any(|tok| tok == key));
                if !exact_key_match {
                    continue;
                }
                let in_range = (begin_timestamp <= 0 || msg.store_timestamp >= begin_timestamp)
                    && (end_timestamp <= 0 || msg.store_timestamp <= end_timestamp);
                if in_range {
                    msgs.push(msg);
                    if msgs.len() >= limit {
                        break;
                    }
                }
            }
        }
        Ok(msgs)
    }

    // -------------------------------------------------------------------------
    // Client Registry & MQ Lock Facade
    // -------------------------------------------------------------------------

    pub fn record_heartbeat(&self, hb: &ClientHeartbeat) {
        self.client_registry.record_heartbeat(hb);
    }

    pub fn unregister_client(
        &self,
        client_id: &str,
        producer_group: Option<&str>,
        consumer_group: Option<&str>,
    ) {
        self.client_registry
            .unregister_client(client_id, producer_group, consumer_group);
    }

    pub fn consumer_ids_by_group(&self, group: &str) -> Vec<String> {
        self.client_registry.consumer_ids_by_group(group)
    }

    pub fn consumer_connection(&self, group: &str) -> Option<ConsumerGroupState> {
        self.client_registry.consumer_connection(group)
    }

    pub fn producer_connections(&self, group: &str) -> Vec<ClientConnectionInfo> {
        self.client_registry.producer_connections(group)
    }

    pub fn lock_batch_mq(
        &self,
        group: &str,
        client_id: &str,
        mqs: &[MessageQueue],
    ) -> HashSet<MessageQueue> {
        self.client_registry.lock_batch_mq(group, client_id, mqs)
    }

    pub fn unlock_batch_mq(&self, group: &str, client_id: &str, mqs: &[MessageQueue]) {
        self.client_registry.unlock_batch_mq(group, client_id, mqs);
    }

    // -------------------------------------------------------------------------
    // Admin Stats (`GET_TOPIC_STATS_INFO`, `GET_CONSUME_STATS`, `GET_BROKER_RUNTIME_INFO`)
    // -------------------------------------------------------------------------

    pub fn topic_stats(&self, topic: &str) -> BrokerResult<HashMap<MessageQueue, TopicOffsetInfo>> {
        let Some(cfg) = self.get_topic(topic) else {
            return Err(BrokerError::TopicNotExist(topic.to_string()));
        };
        let mut table = HashMap::new();
        for qid in 0..cfg.read_queue_nums as i32 {
            let (min_offset, max_offset, last_update_timestamp) =
                match self.get_existing_consume_queue(topic, qid) {
                    Some(cq) => (
                        cq.log.min_index() as i64,
                        cq.log.next_index() as i64,
                        cq.last_update_ms.load(Ordering::Acquire) as i64,
                    ),
                    None => (0, 0, 0),
                };
            table.insert(
                MessageQueue {
                    topic: topic.to_string(),
                    broker_name: self.broker_name.clone(),
                    queue_id: qid,
                },
                TopicOffsetInfo {
                    min_offset,
                    max_offset,
                    last_update_timestamp,
                },
            );
        }
        Ok(table)
    }

    pub fn consume_stats(&self, group: &str, topic_filter: Option<&str>) -> ConsumeStatsInfo {
        let mut offset_table = HashMap::new();
        for entry in self.offsets.iter() {
            let (g, t, qid) = entry.key();
            if g != group {
                continue;
            }
            if let Some(filter_topic) = topic_filter
                && !filter_topic.is_empty()
                && t != filter_topic
            {
                continue;
            }
            let broker_offset = self.get_max_offset(t, *qid);
            let last_ts = self
                .get_existing_consume_queue(t, *qid)
                .map_or(0, |cq| cq.last_update_ms.load(Ordering::Acquire) as i64);
            offset_table.insert(
                MessageQueue {
                    topic: t.clone(),
                    broker_name: self.broker_name.clone(),
                    queue_id: *qid,
                },
                OffsetWrapper {
                    broker_offset,
                    consumer_offset: *entry.value(),
                    last_timestamp: last_ts,
                },
            );
        }
        ConsumeStatsInfo {
            offset_table,
            consume_tps: 0.0,
        }
    }

    pub fn runtime_stats(&self) -> BrokerRuntimeStats {
        let cl = self.commit_log.stats();
        BrokerRuntimeStats {
            broker_name: self.broker_name.clone(),
            cluster_name: self.cluster_name.clone(),
            msg_put_total: self.msg_put_total.load(Ordering::Relaxed),
            msg_get_total: self.msg_get_total.load(Ordering::Relaxed),
            commit_log_min_offset: cl.min_offset,
            commit_log_max_offset: cl.committed_offset,
            topic_count: self.topics.len(),
            group_count: self.sub_groups.len(),
            boot_timestamp_ms: self.boot_timestamp_ms,
        }
    }

    /// Returns live RocketMQ broker configuration properties (`GET_BROKER_CONFIG`).
    pub fn get_broker_config_properties(&self) -> BTreeMap<String, String> {
        let mut props = BTreeMap::new();
        props.insert("brokerClusterName".into(), self.cluster_name.clone());
        props.insert("brokerName".into(), self.broker_name.clone());
        props.insert("brokerId".into(), "0".into());
        props.insert("listenPort".into(), self.store_host.port().to_string());
        props.insert(
            "autoCreateTopicEnable".into(),
            self.auto_create_topic.load(Ordering::Acquire).to_string(),
        );
        props.insert(
            "autoCreateSubscriptionGroup".into(),
            self.auto_create_sub_group.load(Ordering::Acquire).to_string(),
        );
        props.insert("aclEnable".into(), self.acl_enabled().to_string());
        props.insert("enableLmq".into(), self.enable_lmq().to_string());
        props.insert(
            "namespaceIsolation".into(),
            self.namespace_isolation().to_string(),
        );
        props.insert(
            "fileReservedTime".into(),
            self.message_retention_hours
                .load(Ordering::Acquire)
                .to_string(),
        );
        props.insert(
            "messageDelayLevel".into(),
            self.delay_levels_str.read().clone(),
        );
        for entry in self.dynamic_broker_config.iter() {
            props.insert(entry.key().clone(), entry.value().clone());
        }
        props
    }

    /// Dynamically updates broker runtime configuration properties (`UPDATE_BROKER_CONFIG`).
    pub fn update_broker_config(&self, updates: BTreeMap<String, String>) {
        let mut ops = Vec::with_capacity(updates.len());
        for (k, v) in updates {
            if !self.apply_dynamic_config_entry(&k, &v) {
                warn!(key = %k, value = %v, "ignoring invalid dynamic broker config update");
                continue;
            }
            let kv_key = format!("{KV_PREFIX_BROKER_CFG}{k}");
            ops.push(KvBatchOp::Put {
                namespace: KvNamespace::RocketMqMeta,
                key: kv_key.into_bytes(),
                value: v.as_bytes().to_vec(),
            });
            self.dynamic_broker_config.insert(k, v);
        }
        if !ops.is_empty()
            && let Err(e) = self.meta_kv.write_batch(&ops)
        {
            warn!(error = %e, "failed to persist dynamic broker config updates");
        }
    }

    fn apply_dynamic_config_entry(&self, key: &str, value: &str) -> bool {
        match key {
            "autoCreateTopicEnable" => {
                if let Ok(b) = value.trim().parse::<bool>() {
                    self.auto_create_topic.store(b, Ordering::Release);
                    true
                } else {
                    false
                }
            }
            "autoCreateSubscriptionGroup" => {
                if let Ok(b) = value.trim().parse::<bool>() {
                    self.auto_create_sub_group.store(b, Ordering::Release);
                    true
                } else {
                    false
                }
            }
            "aclEnable" => {
                if let Ok(b) = value.trim().parse::<bool>() {
                    self.acl_enabled.store(b, Ordering::Release);
                    true
                } else {
                    false
                }
            }
            "enableLmq" => {
                if let Ok(b) = value.trim().parse::<bool>() {
                    self.enable_lmq.store(b, Ordering::Release);
                    true
                } else {
                    false
                }
            }
            "namespaceIsolation" => {
                if let Ok(b) = value.trim().parse::<bool>() {
                    self.namespace_isolation.store(b, Ordering::Release);
                    true
                } else {
                    false
                }
            }
            "fileReservedTime" => {
                if let Ok(hours) = value.trim().parse::<u64>()
                    && hours > 0
                {
                    self.message_retention_hours.store(hours, Ordering::Release);
                    true
                } else {
                    false
                }
            }
            "messageDelayLevel" => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    return false;
                }
                if let Ok(parsed) = rustmq_common::parse_delay_levels(trimmed) {
                    let level_count = parsed.len().max(1) as u32;
                    *self.delay_levels.write() = parsed;
                    *self.delay_levels_str.write() = trimmed.to_string();
                    if let Some(mut sched) = self.get_topic(SCHEDULE_TOPIC)
                        && (sched.read_queue_nums != level_count
                            || sched.write_queue_nums != level_count)
                    {
                        sched.read_queue_nums = level_count;
                        sched.write_queue_nums = level_count;
                        let _ = self.upsert_topic_inner(sched, false);
                    }
                    true
                } else {
                    false
                }
            }
            _ => true,
        }
    }

    /// Clones consumer offsets for `topic` from `src_group` to `dest_group` (`CLONE_GROUP_OFFSET`).
    pub fn clone_group_offset(
        &self,
        src_group: &str,
        dest_group: &str,
        topic: &str,
        _is_offline: bool,
    ) -> BrokerResult<()> {
        if src_group.trim().is_empty()
            || dest_group.trim().is_empty()
            || topic.trim().is_empty()
        {
            return Err(BrokerError::InvalidArgument(
                "src_group, dest_group, and topic must be non-empty".into(),
            ));
        }
        let src_offsets: Vec<(i32, i64)> = self
            .offsets
            .iter()
            .filter_map(|e| {
                let (g, t, qid) = e.key();
                (g == src_group && t == topic).then_some((*qid, *e.value()))
            })
            .collect();
        if src_offsets.is_empty() && self.get_topic(topic).is_none() {
            return Err(BrokerError::TopicNotExist(topic.to_string()));
        }
        for (qid, off) in src_offsets {
            self.update_consumer_offset(dest_group, topic, qid, off)?;
            let pop_key = format!("{KV_PREFIX_POP_OFFSET}{dest_group}/{topic}/{qid}");
            self.meta_kv.put(
                KvNamespace::RocketMqMeta,
                pop_key.as_bytes(),
                &off.to_be_bytes(),
            )?;
            self.pop_offsets
                .insert((dest_group.to_string(), topic.to_string(), qid), off);
        }
        Ok(())
    }

    /// Returns all consumer groups subscribed to or holding offsets for `topic`
    /// (`QUERY_TOPIC_CONSUME_BY_WHO`).
    pub fn query_topic_consume_by_who(&self, topic: &str) -> Vec<String> {
        let mut groups = BTreeSet::new();
        for g in self.client_registry.groups_subscribing_topic(topic) {
            groups.insert(g);
        }
        for entry in self.offsets.iter() {
            let (g, t, _) = entry.key();
            if t == topic {
                groups.insert(g.clone());
            }
        }
        groups.into_iter().collect()
    }

    /// Returns all consumer offsets in Apache RocketMQ `topic@group -> {queueId -> offset}` format
    /// (`GET_ALL_CONSUMER_OFFSET`).
    pub fn all_consumer_offsets(&self) -> BTreeMap<String, BTreeMap<i32, i64>> {
        let mut table: BTreeMap<String, BTreeMap<i32, i64>> = BTreeMap::new();
        for entry in self.offsets.iter() {
            let (group, topic, qid) = entry.key();
            let key = format!("{topic}@{group}");
            table.entry(key).or_default().insert(*qid, *entry.value());
        }
        table
    }

    /// Returns per-delay-level queue offsets (`1..=delay_levels.len()`) (`GET_ALL_DELAY_OFFSET`).
    pub fn all_delay_offsets(&self) -> BTreeMap<i32, i64> {
        let mut table = BTreeMap::new();
        let level_count = self.delay_levels.read().len();
        for level in 1..=level_count as i32 {
            let off = self.get_max_offset(SCHEDULE_TOPIC, level - 1);
            table.insert(level, off);
        }
        table
    }

    /// Computes per-queue min/max/consume timestamps and consumption delay (`QUERY_CONSUME_TIME_SPAN`).
    pub fn query_consume_time_span(&self, topic: &str, group: &str) -> Vec<QueueTimeSpan> {
        let Some(cfg) = self.get_topic(topic) else {
            return Vec::new();
        };
        let mut spans = Vec::with_capacity(cfg.read_queue_nums as usize);
        for qid in 0..cfg.read_queue_nums as i32 {
            let (min_ts, max_ts, consume_ts) =
                if let Some(cq) = self.get_existing_consume_queue(topic, qid) {
                    let min_idx = cq.log.min_index();
                    let max_idx = cq.log.next_index();
                    if min_idx >= max_idx {
                        (0, 0, 0)
                    } else {
                        let min_ts = self
                            .read_queue_msg_timestamp(&cq, min_idx)
                            .unwrap_or(0);
                        let max_ts = self
                            .read_queue_msg_timestamp(&cq, max_idx - 1)
                            .unwrap_or(min_ts);
                        let consume_ts = match self.query_consumer_offset(group, topic, qid) {
                            Some(off) if off >= max_idx as i64 => max_ts,
                            Some(off) if off >= min_idx as i64 => self
                                .read_queue_msg_timestamp(&cq, off as u64)
                                .unwrap_or(min_ts),
                            _ => min_ts,
                        };
                        (min_ts, max_ts, consume_ts)
                    }
                } else {
                    (0, 0, 0)
                };
            let delay_time = (max_ts - consume_ts).max(0);
            spans.push(QueueTimeSpan {
                message_queue: MessageQueue {
                    topic: topic.to_string(),
                    broker_name: self.broker_name.clone(),
                    queue_id: qid,
                },
                min_timestamp: min_ts,
                max_timestamp: max_ts,
                consume_timestamp: consume_ts,
                delay_time,
            });
        }
        spans
    }

    fn read_queue_msg_timestamp(&self, cq: &ConsumeQueueHandle, index: u64) -> Option<i64> {
        let raw = cq.log.read(index).ok()?;
        let entry = ConsumeQueueEntry::from_bytes(&raw);
        let msg = self
            .read_message_at(entry.commit_log_offset, Some(index as i64))
            .ok()?;
        Some(msg.store_timestamp)
    }

    /// Returns sorted list of RocketMQ system topics managed by this broker
    /// (`GET_SYSTEM_TOPIC_LIST_FROM_NS` / `GET_SYSTEM_TOPIC_LIST_FROM_BROKER`).
    pub fn system_topics(&self) -> Vec<String> {
        let mut set = BTreeSet::new();
        set.insert(AUTO_CREATE_TOPIC_KEY_TOPIC.to_string());
        set.insert(SCHEDULE_TOPIC.to_string());
        set.insert(RMQ_SYS_TRANS_HALF_TOPIC.to_string());
        set.insert(RMQ_SYS_TRANS_OP_HALF_TOPIC.to_string());
        set.insert(RMQ_SYS_TIMER_TOPIC.to_string());
        set.insert(self.cluster_name.clone());
        set.into_iter().collect()
    }

    // -------------------------------------------------------------------------
    // Internal helpers: storage recovery, ConsumeQueues, indexing, background workers
    // -------------------------------------------------------------------------

    fn load_persisted_state(&self) -> Result<()> {
        for (_, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_TOPIC.as_bytes())?
        {
            if let Ok(cfg) = serde_json::from_slice::<TopicConfig>(&v) {
                self.topics.insert(cfg.topic_name.clone(), cfg);
            }
        }

        for (k, v) in self.meta_kv.scan_prefix(
            KvNamespace::RocketMqMeta,
            KV_PREFIX_TOPIC_TOMBSTONE.as_bytes(),
        )? {
            if v.len() == 8
                && let Ok(ks) = std::str::from_utf8(&k)
                && let Some(topic) = ks.strip_prefix(KV_PREFIX_TOPIC_TOMBSTONE)
            {
                let cut = u64::from_be_bytes(v.try_into().unwrap());
                self.topic_tombstones.insert(topic.to_string(), cut);
            }
        }

        for (_, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_SUB_GROUP.as_bytes())?
        {
            if let Ok(cfg) = serde_json::from_slice::<SubscriptionGroupConfig>(&v) {
                self.sub_groups.insert(cfg.group_name.clone(), cfg);
            }
        }

        for (k, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_KV_CONFIG.as_bytes())?
        {
            if let Ok(ks) = std::str::from_utf8(&k)
                && let Some(rest) = ks.strip_prefix(KV_PREFIX_KV_CONFIG)
                && let Some((ns, key)) = rest.split_once('/')
                && let Ok(val) = String::from_utf8(v)
            {
                self.kv_configs
                    .insert((ns.to_string(), key.to_string()), val);
            }
        }

        for (_, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_ACL.as_bytes())?
        {
            if let Ok(cred) = serde_json::from_slice::<AclCredential>(&v) {
                self.acls.insert(cred.access_key.clone(), cred);
            }
        }

        for (k, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_BROKER_CFG.as_bytes())?
        {
            if let Ok(ks) = std::str::from_utf8(&k)
                && let Some(prop_key) = ks.strip_prefix(KV_PREFIX_BROKER_CFG)
                && let Ok(val) = String::from_utf8(v)
                && self.apply_dynamic_config_entry(prop_key, &val)
            {
                self.dynamic_broker_config
                    .insert(prop_key.to_string(), val);
            }
        }

        for (k, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqOffsets, KV_PREFIX_OFFSET.as_bytes())?
        {
            if v.len() == 8
                && let Ok(ks) = std::str::from_utf8(&k)
                && let Some((g, t, q)) = parse_offset_key(ks, KV_PREFIX_OFFSET)
            {
                let off = i64::from_be_bytes(v.try_into().unwrap());
                self.offsets.insert((g, t, q), off);
            }
        }

        for (k, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_POP_OFFSET.as_bytes())?
        {
            if v.len() == 8
                && let Ok(ks) = std::str::from_utf8(&k)
                && let Some((g, t, q)) = parse_offset_key(ks, KV_PREFIX_POP_OFFSET)
            {
                let off = i64::from_be_bytes(v.try_into().unwrap());
                self.pop_offsets.insert((g, t, q), off);
            }
        }

        for (_, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_POP_CK.as_bytes())?
        {
            if let Ok(ck) = serde_json::from_slice::<PopCheckPoint>(&v) {
                if let Some(ref mg) = ck.message_group {
                    self.pop_fifo_locks.insert(
                        (ck.group.clone(), ck.topic.clone(), mg.clone()),
                        ck.receipt_handle.clone(),
                    );
                }
                self.pop_checkpoints.insert(ck);
            }
        }

        let mut max_delay_seq = 0u64;
        {
            let mut heap = self.delay_heap.lock();
            for (k, v) in self
                .meta_kv
                .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_DELAY.as_bytes())?
            {
                if let (Ok(ks), Ok(task)) =
                    (String::from_utf8(k), serde_json::from_slice::<DelayedTask>(&v))
                {
                    max_delay_seq = max_delay_seq.max(task.seq);
                    heap.push(Reverse((task.deliver_ms, task.seq, ks)));
                }
            }
        }
        self.delay_seq.store(max_delay_seq + 1, Ordering::Release);

        for (_, v) in self
            .meta_kv
            .scan_prefix(KvNamespace::RocketMqMeta, KV_PREFIX_TX_HALF.as_bytes())?
        {
            if let Ok(entry) = serde_json::from_slice::<HalfTxEntry>(&v) {
                self.insert_half_tx(entry);
            }
        }

        Ok(())
    }

    fn ensure_system_topics(&self) -> Result<()> {
        let mut defaults = vec![
            TopicConfig {
                topic_name: AUTO_CREATE_TOPIC_KEY_TOPIC.to_string(),
                read_queue_nums: 8,
                write_queue_nums: 8,
                perm: PERM_READ | PERM_WRITE | PERM_INHERIT,
                topic_filter_type: "SINGLE_TAG".to_string(),
                topic_sys_flag: 0,
                order: false,
                attributes: BTreeMap::new(),
            },
            TopicConfig::new(
                SCHEDULE_TOPIC,
                self.delay_levels.read().len().max(1) as u32,
                self.delay_levels.read().len().max(1) as u32,
            ),
            TopicConfig::new(RMQ_SYS_TRANS_HALF_TOPIC, 1, 1),
            TopicConfig::new(RMQ_SYS_TRANS_OP_HALF_TOPIC, 1, 1),
            TopicConfig::new(RMQ_SYS_TIMER_TOPIC, 1, 1),
            TopicConfig::new(&self.cluster_name, 1, 1),
            TopicConfig::new(format!("{}_REPLY_TOPIC", self.cluster_name), 4, 4),
        ];

        for cfg in defaults.drain(..) {
            if !self.topics.contains_key(&cfg.topic_name) {
                self.upsert_topic_inner(cfg, false)
                    .map_err(|e| RustMqError::Kv(e.to_string()))?;
            }
        }
        Ok(())
    }

    fn recover_consume_queues_and_indexes(&self, index_dir_had_files: bool) -> Result<()> {
        // 1. Discover and open all existing ConsumeQueue directories on disk.
        if let Ok(topic_dirs) = fs::read_dir(&self.consume_queue_dir) {
            for topic_entry in topic_dirs.flatten() {
                let topic_path = topic_entry.path();
                if !topic_path.is_dir() {
                    continue;
                }
                let Some(topic_name) = topic_path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                if !self.topics.contains_key(topic_name)
                    && !is_system_topic(topic_name)
                    && !is_lmq(topic_name)
                {
                    continue;
                }
                if let Ok(q_dirs) = fs::read_dir(&topic_path) {
                    for q_entry in q_dirs.flatten() {
                        let q_path = q_entry.path();
                        if !q_path.is_dir() {
                            continue;
                        }
                        let Some(qid) = q_path
                            .file_name()
                            .and_then(|s| s.to_str())
                            .and_then(|s| s.parse::<i32>().ok())
                        else {
                            continue;
                        };
                        let _ = self.get_or_open_consume_queue(topic_name, qid);
                    }
                }
            }
        }

        // 2. Check clean shutdown checkpoint; if behind CommitLog committed_offset (or if either
        //    ConsumeQueue or HashIndex directories were wiped), replay missing ConsumeQueue entries,
        //    LMQ entries, and HashIndexLog entries without duplicating existing CQ entries.
        let committed = self.commit_log.committed_offset();
        let min_commit = self.commit_log.min_offset();
        let clean_offset =
            if committed > min_commit && (self.consume_queues.is_empty() || !index_dir_had_files) {
                None
            } else {
                self.meta_kv
                    .get(KvNamespace::RocketMqMeta, KV_KEY_CLEAN_COMMIT_OFFSET)?
                    .and_then(|raw| {
                        (raw.len() == 8).then(|| u64::from_be_bytes(raw.try_into().unwrap()))
                    })
            };

        if clean_offset == Some(committed) {
            return Ok(());
        }

        let mut scan_cursor = clean_offset.unwrap_or(min_commit).max(min_commit);
        let mut rebuilt_count = 0usize;
        let lmq_enabled = self.enable_lmq();
        // `%LMQ%` ConsumeQueues fan in messages from multiple topics concurrently so their
        // `commit_log_offset` sequence is not monotonic; deduplicate recovered LMQ entries via
        // an exact per-LMQ offset set instead of assuming monotonic tail comparison.
        let mut lmq_existing_offsets: HashMap<String, HashSet<i64>> = HashMap::new();

        while scan_cursor < committed {
            let batch = self.commit_log.scan_from(scan_cursor, 256)?;
            if batch.is_empty() {
                break;
            }
            for rec in batch {
                scan_cursor = rec.offset + u64::from(rec.total_bytes);
                let Ok((mut msg, _)) = MessageExt::decode(&rec.payload) else {
                    warn!(offset = rec.offset, "skipping corrupted MessageExt during recovery");
                    continue;
                };
                let phys_off = rec.offset as i64;
                msg.physical_offset = phys_off;

                // Never resurrect ConsumeQueue / HashIndex / LMQ entries for deleted or recreated topics.
                if !self.topics.contains_key(&msg.topic) && !is_system_topic(&msg.topic) {
                    continue;
                }
                if self
                    .topic_tombstones
                    .get(&msg.topic)
                    .is_some_and(|cut| rec.offset < *cut)
                {
                    continue;
                }

                let entry = ConsumeQueueEntry {
                    commit_log_offset: phys_off,
                    size: rec.payload.len() as i32,
                    tags_code: msg.tags_code(),
                };

                let cq = self
                    .get_or_open_consume_queue(&msg.topic, msg.queue_id)
                    .map_err(|e| RustMqError::Io(std::io::Error::other(e.to_string())))?;

                if consume_queue_accepts_append(&cq.log, phys_off) {
                    cq.log.append(&entry.to_bytes())?;
                    cq.last_update_ms
                        .store(msg.store_timestamp as u64, Ordering::Release);
                    rebuilt_count += 1;
                }

                let staging_topic = is_internal_staging_topic(&msg.topic);
                if !staging_topic
                    && lmq_enabled
                    && let Some(raw_targets) = msg.properties.get(PROPERTY_INNER_MULTI_DISPATCH)
                {
                    const MAX_LMQ_TARGETS: usize = 64;
                    let mut seen = HashSet::new();
                    for token in raw_targets.split(',') {
                        if seen.len() >= MAX_LMQ_TARGETS {
                            break;
                        }
                        let lmq_name = token.trim();
                        if !is_lmq(lmq_name)
                            || lmq_name == msg.topic
                            || !seen.insert(lmq_name)
                            || validate_topic_name(lmq_name).is_err()
                            || self
                                .topic_tombstones
                                .get(lmq_name)
                                .is_some_and(|cut| rec.offset < *cut)
                        {
                            continue;
                        }
                        if let Ok(lmq_cq) = self.get_or_open_consume_queue(lmq_name, 0) {
                            let existing = lmq_existing_offsets
                                .entry(lmq_name.to_owned())
                                .or_insert_with(|| collect_consume_queue_offsets(&lmq_cq.log));
                            if existing.insert(phys_off) {
                                lmq_cq.log.append(&entry.to_bytes())?;
                                lmq_cq
                                    .last_update_ms
                                    .store(msg.store_timestamp as u64, Ordering::Release);
                                rebuilt_count += 1;
                            }
                        }
                    }
                }

                if !staging_topic {
                    let _ = self.index_message_keys(
                        &msg.topic,
                        &msg.properties,
                        phys_off,
                        msg.store_timestamp,
                    );
                }
            }
        }

        if rebuilt_count > 0 {
            info!(
                rebuilt_count,
                "rebuilt ConsumeQueue and HashIndex entries from CommitLog"
            );
        }
        Ok(())
    }

    fn spawn_background_workers(self: &Arc<Self>, shutdown_rx: watch::Receiver<bool>) {
        let mut workers = self.workers.lock();

        // 1. Delay & TimerWheel worker
        {
            let broker = Arc::clone(self);
            let mut rx = shutdown_rx.clone();
            workers.push(tokio::spawn(async move {
                broker.run_delay_worker(&mut rx).await;
            }));
        }

        // 2. 2PC Transaction Check worker
        {
            let broker = Arc::clone(self);
            let mut rx = shutdown_rx.clone();
            workers.push(tokio::spawn(async move {
                broker.run_transaction_check_worker(&mut rx).await;
            }));
        }

        // 3. 5.x Pop Revive worker
        {
            let broker = Arc::clone(self);
            let mut rx = shutdown_rx.clone();
            workers.push(tokio::spawn(async move {
                broker.run_pop_revive_worker(&mut rx).await;
            }));
        }

        // 4. Stale client & MQ lock reaper
        {
            let broker = Arc::clone(self);
            let mut rx = shutdown_rx.clone();
            workers.push(tokio::spawn(async move {
                broker.run_reaper_worker(&mut rx).await;
            }));
        }

        // 5. Automatic retention GC worker
        {
            let broker = Arc::clone(self);
            let mut rx = shutdown_rx;
            workers.push(tokio::spawn(async move {
                broker.run_retention_worker(&mut rx).await;
            }));
        }
    }

    async fn run_delay_worker(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let next_due = {
                let heap = self.delay_heap.lock();
                heap.peek().map(|Reverse((ms, _, _))| *ms)
            };

            let now = now_millis();
            match next_due {
                Some(deliver_ms) if deliver_ms <= now => {
                    let popped = {
                        let mut heap = self.delay_heap.lock();
                        heap.pop()
                    };
                    if let Some(Reverse((_, _, kv_key))) = popped {
                        self.fire_delayed_task(&kv_key).await;
                    }
                }
                Some(deliver_ms) => {
                    let wait = Duration::from_millis(deliver_ms.saturating_sub(now).min(1000));
                    let notified = self.delay_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    tokio::select! {
                        () = notified => {},
                        () = tokio::time::sleep(wait) => {},
                        _ = shutdown.changed() => break,
                    }
                }
                None => {
                    let notified = self.delay_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    tokio::select! {
                        () = notified => {},
                        _ = shutdown.changed() => break,
                    }
                }
            }
        }
    }

    async fn fire_delayed_task(&self, kv_key: &str) {
        let Ok(Some(raw)) = self
            .meta_kv
            .get(KvNamespace::RocketMqMeta, kv_key.as_bytes())
        else {
            return;
        };
        let Ok(task) = serde_json::from_slice::<DelayedTask>(&raw) else {
            let _ = self
                .meta_kv
                .delete(KvNamespace::RocketMqMeta, kv_key.as_bytes());
            return;
        };

        // Do not resurrect ConsumeQueue directories for deleted target topics.
        if !self.topics.contains_key(&task.real_topic) {
            debug!(
                topic = %task.real_topic,
                "discarding delayed message because target topic was deleted"
            );
            let _ = self
                .meta_kv
                .delete(KvNamespace::RocketMqMeta, kv_key.as_bytes());
            return;
        }

        let orig = match self.read_message_at(task.commit_log_offset, None) {
            Ok(m) => m,
            Err(BrokerError::QueryNotFound(_)) => {
                // CommitLog record was reclaimed by retention GC; permanently drop task.
                let _ = self
                    .meta_kv
                    .delete(KvNamespace::RocketMqMeta, kv_key.as_bytes());
                return;
            }
            Err(e) => {
                warn!(
                    topic = %task.real_topic,
                    error = %e,
                    "transient error reading delayed message from CommitLog; retrying"
                );
                self.delay_heap.lock().push(Reverse((
                    now_millis().saturating_add(1_000),
                    task.seq,
                    kv_key.to_string(),
                )));
                return;
            }
        };

        let mut props = orig.properties;
        props.remove(PROPERTY_DELAY_TIME_LEVEL);
        props.remove(PROPERTY_TIMER_DELIVER_MS);
        props.remove(PROPERTY_TIMER_DELAY_SEC);
        props.remove(PROPERTY_TIMER_DELAY_MS);
        props.remove(PROPERTY_REAL_TOPIC);
        props.remove(PROPERTY_REAL_QUEUE_ID);
        props.insert(
            PROPERTY_TIMER_DEQUEUE_MS.to_string(),
            now_millis().to_string(),
        );

        if let Err(e) = self
            .put_direct_message(
                &task.real_topic,
                task.real_queue_id,
                orig.sys_flag,
                orig.flag,
                orig.born_timestamp,
                orig.born_host,
                orig.reconsume_times,
                0,
                orig.body,
                props,
            )
            .await
        {
            warn!(
                topic = %task.real_topic,
                error = %e,
                "failed to deliver delayed message to target topic; retaining task for retry"
            );
            self.delay_heap.lock().push(Reverse((
                now_millis().saturating_add(1_000),
                task.seq,
                kv_key.to_string(),
            )));
            return;
        }

        debug!(
            topic = %task.real_topic,
            queue_id = task.real_queue_id,
            "delivered delayed message"
        );
        let _ = self
            .meta_kv
            .delete(KvNamespace::RocketMqMeta, kv_key.as_bytes());
    }

    async fn run_transaction_check_worker(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let interval =
                Duration::from_millis(self.tx_check_interval_ms.load(Ordering::Acquire).max(20));
            tokio::select! {
                () = tokio::time::sleep(interval) => {},
                _ = shutdown.changed() => break,
            }

            let now = now_millis();
            let timeout_ms = self.tx_timeout_ms.load(Ordering::Acquire);
            let due_offsets: Vec<i64> = self
                .half_txs
                .iter()
                .filter(|e| e.value().next_check_ms <= now)
                .map(|e| *e.key())
                .collect();

            for offset in due_offsets {
                let mut discard = false;
                let snapshot = {
                    if let Some(mut entry) = self.half_txs.get_mut(&offset) {
                        if entry.check_times >= DEFAULT_TRANSACTION_CHECK_MAX {
                            discard = true;
                            None
                        } else {
                            entry.check_times += 1;
                            entry.next_check_ms = now.saturating_add(timeout_ms);
                            Some(entry.clone())
                        }
                    } else {
                        None
                    }
                };

                if discard {
                    let _kv_guard = self.tx_kv_lock.lock();
                    self.remove_half_tx(offset);
                    let kv_key = format!("{KV_PREFIX_TX_HALF}{offset:020}");
                    let _ = self
                        .meta_kv
                        .delete(KvNamespace::RocketMqMeta, kv_key.as_bytes());
                    continue;
                }

                // Perform blocking redb & CommitLog reads AFTER releasing DashMap shard guard,
                // serialized against `end_transaction` deletion via `tx_kv_lock` so a resolved
                // transaction can never be resurrected on disk.
                if let Some(snapshot) = snapshot {
                    let kv_key = format!("{KV_PREFIX_TX_HALF}{:020}", snapshot.commit_log_offset);
                    let still_pending = {
                        let _kv_guard = self.tx_kv_lock.lock();
                        if self.half_txs.contains_key(&offset) {
                            if let Ok(raw) = serde_json::to_vec(&snapshot) {
                                let _ = self.meta_kv.put(
                                    KvNamespace::RocketMqMeta,
                                    kv_key.as_bytes(),
                                    &raw,
                                );
                            }
                            true
                        } else {
                            false
                        }
                    };
                    if !still_pending {
                        continue;
                    }
                    if let Ok(mut msg) = self.read_message_at(
                        snapshot.commit_log_offset,
                        Some(snapshot.tran_state_table_offset),
                    ) {
                        msg.topic = snapshot.real_topic.clone();
                        msg.queue_id = snapshot.real_queue_id;
                        self.dispatch_tx_check_event(TransactionCheckEvent {
                            producer_group: snapshot.producer_group,
                            tran_state_table_offset: snapshot.tran_state_table_offset,
                            commit_log_offset: snapshot.commit_log_offset,
                            msg_id: snapshot.msg_id,
                            offset_msg_id: snapshot.offset_msg_id,
                            transaction_id: snapshot.transaction_id,
                            message: msg,
                        });
                    }
                }
            }
        }
    }

    fn try_dispatch_tx_listeners(&self, key: &str, event: &TransactionCheckEvent) -> bool {
        let acl_on = self.acl_enabled();
        let mut dispatched = false;
        let mut is_empty = false;
        if let Some(mut listeners) = self.tx_check_listeners.get_mut(key) {
            listeners.retain(|item| !item.tx.is_closed());
            let len = listeners.len();
            if len > 0 {
                let start = (self.tx_check_rr.fetch_add(1, Ordering::Relaxed) as usize) % len;
                for offset in 0..len {
                    let item = &listeners[(start + offset) % len];
                    if acl_on
                        && self
                            .authorize_access_key(
                                item.access_key.as_deref(),
                                Some(&event.message.topic),
                                None,
                                true,
                                false,
                            )
                            .is_err()
                    {
                        continue;
                    }
                    if item.tx.send(event.clone()).is_ok() {
                        dispatched = true;
                        break;
                    }
                }
            }
            is_empty = listeners.is_empty();
        }
        if is_empty {
            self.tx_check_listeners
                .remove_if(key, |_, v| v.is_empty());
        }
        dispatched
    }

    fn dispatch_tx_check_event(&self, event: TransactionCheckEvent) {
        if self.try_dispatch_tx_listeners(&event.producer_group, &event) {
            return;
        }
        // Fallback: if producer registered under wildcard/topic group (5.x gRPC Telemetry),
        // also check listeners registered under topic name.
        let topic_key = event.message.topic.clone();
        let _ = self.try_dispatch_tx_listeners(&topic_key, &event);
    }

    async fn run_pop_revive_worker(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(50)) => {},
                _ = shutdown.changed() => break,
            }

            let now = now_millis();
            let expired_checkpoints = self.pop_checkpoints.claim_expired(now);

            for mut ck in expired_checkpoints {
                // Serialize against concurrent pop_message for the same (group, topic) so
                // a revived FIFO predecessor is durably in %RETRY% before the FIFO lock opens.
                let lock_key = (ck.group.clone(), ck.topic.clone());
                let group_lock = self
                    .pop_locks
                    .entry(lock_key)
                    .or_insert_with(|| Arc::new(AsyncMutex::new(())))
                    .clone();
                let _guard = group_lock.lock().await;

                // Re-verify topic & group still exist under `group_lock` so deleting a topic
                // or group never gets resurrected by an in-flight revive pass.
                if (!self.topics.contains_key(&ck.topic) && !is_lmq(&ck.topic))
                    || !self.sub_groups.contains_key(&ck.group)
                {
                    self.pop_checkpoints.finish_claimed(&ck.receipt_handle);
                    let ck_key = format!("{KV_PREFIX_POP_CK}{}", ck.receipt_handle);
                    let _ = self
                        .meta_kv
                        .delete(KvNamespace::RocketMqMeta, ck_key.as_bytes());
                    self.release_fifo_lock(&ck);
                    continue;
                }

                let Ok(orig) = self.read_message_at(ck.commit_log_offset, Some(ck.queue_offset))
                else {
                    if self.pop_checkpoints.finish_claimed(&ck.receipt_handle) {
                        let _ = self.delete_checkpoint_and_converge_watermark(&ck);
                    }
                    self.release_fifo_lock(&ck);
                    continue;
                };

                let max_retries = self
                    .get_subscription_group(&ck.group)
                    .map_or(crate::constants::DEFAULT_MAX_RECONSUME_TIMES, |g| g.retry_max_times);
                let next_reconsume = ck.reconsume_times.saturating_add(1);

                // Write %DLQ% or %RETRY% BEFORE releasing the queue reservation or deleting
                // the checkpoint from meta_kv so concurrent acks never jump committed offsets.
                let write_res = if ck.reconsume_times >= max_retries {
                    self.write_to_dlq(&ck.group, &ck.topic, orig, next_reconsume)
                        .await
                        .map(|_| ())
                } else {
                    let retry_t = retry_topic(&ck.group);
                    if self.get_topic(&retry_t).is_none() {
                        let _ = self.upsert_topic(TopicConfig::new(&retry_t, 1, 1));
                    }
                    let mut props = orig.properties;
                    props.insert(PROPERTY_RETRY_TOPIC.to_string(), ck.topic.clone());
                    props.insert(
                        PROPERTY_REAL_QUEUE_ID.to_string(),
                        ck.origin_queue_id.unwrap_or(ck.queue_id).to_string(),
                    );
                    props.insert(PROPERTY_ORIGIN_MESSAGE_ID.to_string(), ck.msg_id.clone());
                    props.remove(PROPERTY_POP_CK);

                    self.put_direct_message(
                        &retry_t,
                        0,
                        orig.sys_flag & !SYS_FLAG_TRANSACTION_TYPE_MASK,
                        orig.flag,
                        orig.born_timestamp,
                        orig.born_host,
                        next_reconsume,
                        0,
                        orig.body,
                        props,
                    )
                    .await
                    .map(|_| ())
                };

                if let Err(e) = write_res {
                    warn!(
                        group = %ck.group,
                        topic = %ck.topic,
                        error = %e,
                        "failed to revive expired pop message; retaining checkpoint for retry"
                    );
                    ck.expire_at_ms = now_millis().saturating_add(1_000);
                    self.pop_checkpoints.restore_claimed(ck);
                    continue;
                }

                if self.pop_checkpoints.finish_claimed(&ck.receipt_handle)
                    && let Err(e) = self.delete_checkpoint_and_converge_watermark(&ck)
                {
                    warn!(
                        group = %ck.group,
                        topic = %ck.topic,
                        error = %e,
                        "failed to delete pop checkpoint after revive write"
                    );
                }

                // Release FIFO lock ONLY AFTER the revived message is durably appended to
                // %RETRY% (or %DLQ%) while still holding `group_lock`.
                self.release_fifo_lock(&ck);
            }
        }
    }

    async fn run_reaper_worker(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(5)) => {
                    self.client_registry.reap_expired();
                }
                _ = shutdown.changed() => break,
            }
        }
    }

    async fn run_retention_worker(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        let interval = Duration::from_secs(self.retention_check_interval_secs.max(1));
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                () = tokio::time::sleep(interval) => {
                    let hours = self.message_retention_hours.load(Ordering::Acquire).max(1);
                    let max_age = Duration::from_secs(hours.saturating_mul(3600));
                    if let Err(e) = self.run_retention_gc(max_age).await {
                        warn!(error = %e, "background retention GC failed");
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    }

    fn resolve_or_create_topic(
        &self,
        topic: &str,
        default_topic: Option<&str>,
        default_queue_nums: Option<u32>,
    ) -> BrokerResult<TopicConfig> {
        if let Some(cfg) = self.get_topic(topic) {
            return Ok(cfg);
        }
        if !self.auto_create_topic.load(Ordering::Acquire) {
            return Err(BrokerError::TopicNotExist(topic.to_string()));
        }
        let template_queues = default_topic
            .and_then(|dt| self.get_topic(dt))
            .filter(|t| (t.perm & PERM_INHERIT) != 0)
            .map(|t| t.write_queue_nums)
            .unwrap_or(crate::constants::DEFAULT_TOPIC_QUEUE_NUMS);
        let qnums = default_queue_nums
            .filter(|&n| n > 0)
            .map(|n| n.min(template_queues))
            .unwrap_or(template_queues)
            .max(1);
        let cfg = TopicConfig::new(topic, qnums, qnums);
        self.upsert_topic(cfg.clone())?;
        Ok(cfg)
    }

    fn pick_write_queue_id(&self, cfg: &TopicConfig, requested: Option<i32>) -> i32 {
        let max_q = cfg.write_queue_nums.max(1) as i32;
        match requested {
            Some(qid) if qid >= 0 && qid < max_q => qid,
            _ => (self.write_queue_rr.fetch_add(1, Ordering::Relaxed) % (max_q as u64)) as i32,
        }
    }

    fn extract_delay_schedule(
        &self,
        props: &BTreeMap<String, String>,
    ) -> Option<(u64, &'static str, i32)> {
        const MAX_TIMER_DELAY_MS: u64 = 30 * 24 * 60 * 60 * 1000;
        let now = now_millis();
        let max_deliver_ms = now.saturating_add(MAX_TIMER_DELAY_MS);

        if let Some(v) = props.get(PROPERTY_TIMER_DELIVER_MS)
            && let Ok(deliver_ms) = v.parse::<u64>()
            && deliver_ms > now
        {
            return Some((deliver_ms.min(max_deliver_ms), RMQ_SYS_TIMER_TOPIC, 0));
        }

        if let Some(v) = props.get(PROPERTY_TIMER_DELAY_MS)
            && let Ok(delay_ms) = v.parse::<u64>()
            && delay_ms > 0
        {
            return Some((
                now.saturating_add(delay_ms.min(MAX_TIMER_DELAY_MS)),
                RMQ_SYS_TIMER_TOPIC,
                0,
            ));
        }

        if let Some(v) = props.get(PROPERTY_TIMER_DELAY_SEC)
            && let Ok(delay_sec) = v.parse::<u64>()
            && delay_sec > 0
        {
            let bounded_ms = delay_sec.saturating_mul(1000).min(MAX_TIMER_DELAY_MS);
            return Some((now.saturating_add(bounded_ms), RMQ_SYS_TIMER_TOPIC, 0));
        }

        if let Some(v) = props.get(PROPERTY_DELAY_TIME_LEVEL)
            && let Ok(level) = v.parse::<usize>()
            && level >= 1
        {
            let levels = self.delay_levels.read();
            if !levels.is_empty() {
                let clamped = level.min(levels.len());
                let dur = levels[clamped - 1];
                let deliver_ms = now.saturating_add(dur.as_millis() as u64);
                return Some((deliver_ms, SCHEDULE_TOPIC, (clamped - 1) as i32));
            }
        }

        None
    }

    fn get_or_create_notifier(&self, topic: &str, queue_id: i32) -> Arc<Notify> {
        self.queue_notifiers
            .entry((topic.to_string(), queue_id))
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    fn get_existing_consume_queue(&self, topic: &str, queue_id: i32) -> Option<Arc<ConsumeQueueHandle>> {
        self.consume_queues
            .get(&(topic.to_string(), queue_id))
            .map(|h| Arc::clone(h.value()))
    }

    fn get_or_open_consume_queue(
        &self,
        topic: &str,
        queue_id: i32,
    ) -> BrokerResult<Arc<ConsumeQueueHandle>> {
        let key = (topic.to_string(), queue_id);
        if let Some(existing) = self.consume_queues.get(&key) {
            return Ok(Arc::clone(existing.value()));
        }
        // Serialize cold first-time opens against concurrent writers and topic deletion.
        let _open_guard = self.cq_open_lock.lock();
        if let Some(existing) = self.consume_queues.get(&key) {
            return Ok(Arc::clone(existing.value()));
        }
        let dir = self
            .consume_queue_dir
            .join(topic)
            .join(queue_id.to_string());
        let log = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(
            &dir,
            self.cq_entries_per_segment,
        )?;
        let initial_last_update_ms = if log.next_index() > log.min_index() {
            let tail_idx = log.next_index() - 1;
            log.read(tail_idx)
                .ok()
                .and_then(|raw| {
                    let e = ConsumeQueueEntry::from_bytes(&raw);
                    self.read_message_at(e.commit_log_offset, Some(tail_idx as i64))
                        .ok()
                })
                .map_or(0, |m| m.store_timestamp.max(0) as u64)
        } else {
            0
        };
        let notify = self.get_or_create_notifier(topic, queue_id);
        let handle = Arc::new(ConsumeQueueHandle {
            log,
            write_lock: AsyncMutex::new(()),
            pending_puts: Mutex::new(VecDeque::new()),
            notify,
            last_update_ms: AtomicU64::new(initial_last_update_ms),
        });
        let entry = self.consume_queues.entry(key).or_insert(handle);
        Ok(Arc::clone(entry.value()))
    }

    fn read_message_at(
        &self,
        commit_log_offset: i64,
        queue_offset_override: Option<i64>,
    ) -> BrokerResult<MessageExt> {
        if commit_log_offset < 0 {
            return Err(BrokerError::QueryNotFound(format!(
                "invalid negative physical offset {commit_log_offset}"
            )));
        }
        let rec = self
            .commit_log
            .read_at(commit_log_offset as u64)
            .map_err(|e| match e {
                RustMqError::OffsetOutOfRange { .. } => {
                    BrokerError::QueryNotFound(format!("offset {commit_log_offset} not found"))
                }
                other => BrokerError::from(other),
            })?;
        let (mut msg, _) = MessageExt::decode(&rec.payload)?;
        msg.physical_offset = rec.offset as i64;
        if let Some(q_off) = queue_offset_override {
            msg.queue_offset = q_off;
        }
        Ok(msg)
    }

    fn index_message_keys(
        &self,
        topic: &str,
        props: &BTreeMap<String, String>,
        physical_offset: i64,
        store_timestamp: i64,
    ) -> BrokerResult<()> {
        if physical_offset < 0 {
            return Ok(());
        }
        let phy_u64 = physical_offset as u64;
        let uniq_opt = props
            .get(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .map(String::as_str)
            .filter(|s| !s.is_empty());
        let keys_opt = props.get(PROPERTY_KEYS).map(String::as_str);
        if uniq_opt.is_none() && keys_opt.is_none() {
            return Ok(());
        }
        let topic_arc: Arc<str> = Arc::from(topic);
        let mut entries = Vec::with_capacity(4);
        if let Some(uniq) = uniq_opt {
            entries.push(PendingKeyEntry {
                topic: Arc::clone(&topic_arc),
                key: Arc::from(uniq),
                is_uniq: true,
                phy_offset: phy_u64,
                store_ts: store_timestamp,
            });
        }
        if let Some(keys) = keys_opt {
            for extra in extract_extra_index_keys(keys, uniq_opt) {
                entries.push(PendingKeyEntry {
                    topic: Arc::clone(&topic_arc),
                    key: extra,
                    is_uniq: false,
                    phy_offset: phy_u64,
                    store_ts: store_timestamp,
                });
            }
        }
        self.key_indexer.enqueue(entries);
        Ok(())
    }
}

struct ScannedRawBatchProps<'a> {
    tags: Option<&'a str>,
    uniq_key: Option<&'a str>,
    keys: Option<&'a str>,
    lmq_targets: Option<&'a str>,
    has_cluster: bool,
    has_pgroup: bool,
}

enum RawPropsScan<'a> {
    Clean(ScannedRawBatchProps<'a>),
    Fallback,
}

fn scan_raw_batch_properties(raw: &str) -> BrokerResult<RawPropsScan<'_>> {
    let mut out = ScannedRawBatchProps {
        tags: None,
        uniq_key: None,
        keys: None,
        lmq_targets: None,
        has_cluster: false,
        has_pgroup: false,
    };
    if raw.is_empty() {
        return Ok(RawPropsScan::Clean(out));
    }
    for entry in raw.split(PROPERTY_SEPARATOR) {
        if entry.is_empty() {
            continue;
        }
        let Some((k, v)) = entry.split_once(NAME_VALUE_SEPARATOR) else {
            return Ok(RawPropsScan::Fallback);
        };
        if k.is_empty() || v.contains(NAME_VALUE_SEPARATOR) {
            return Err(BrokerError::InvalidArgument(
                "message property key/value must not be empty or contain wire delimiter bytes (0x01/0x02)".into(),
            ));
        }
        match k {
            PROPERTY_REAL_TOPIC
            | PROPERTY_REAL_QUEUE_ID
            | PROPERTY_RETRY_TOPIC
            | PROPERTY_DLQ_ORIGIN_TOPIC
            | PROPERTY_DLQ_ORIGIN_MESSAGE_ID
            | PROPERTY_POP_CK
            | PROPERTY_FIRST_POP_TIME
            | PROPERTY_MESSAGE_TYPE => return Ok(RawPropsScan::Fallback),
            PROPERTY_TRANSACTION_PREPARED if v.eq_ignore_ascii_case("true") => {
                return Err(BrokerError::InvalidArgument(
                    "batch messages cannot carry transaction or delay properties".into(),
                ));
            }
            PROPERTY_DELAY_TIME_LEVEL
            | PROPERTY_TIMER_DELIVER_MS
            | PROPERTY_TIMER_DELAY_MS
            | PROPERTY_TIMER_DELAY_SEC => {
                return Err(BrokerError::InvalidArgument(
                    "batch messages cannot carry transaction or delay properties".into(),
                ));
            }
            PROPERTY_TAGS => out.tags = Some(v),
            PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX if !v.is_empty() => out.uniq_key = Some(v),
            PROPERTY_KEYS => out.keys = Some(v),
            PROPERTY_INNER_MULTI_DISPATCH => out.lmq_targets = Some(v),
            PROPERTY_CLUSTER => out.has_cluster = true,
            PROPERTY_PRODUCER_GROUP => out.has_pgroup = true,
            _ => {}
        }
    }
    Ok(RawPropsScan::Clean(out))
}

fn extract_extra_index_keys(keys: &str, uniq_opt: Option<&str>) -> Vec<Arc<str>> {
    const MAX_INDEXED_KEYS_PER_MESSAGE: usize = 64;
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for token in keys.split_whitespace() {
        if seen.len() >= MAX_INDEXED_KEYS_PER_MESSAGE {
            break;
        }
        if token.is_empty() || uniq_opt == Some(token) || !seen.insert(token) {
            continue;
        }
        out.push(Arc::from(token));
    }
    out
}

/// Internal staging, retry, and dead-letter topics whose CommitLog writes must never
/// trigger user-facing LMQ fanout, request-reply client push-back, or `#UNIQ#`/KEYS indexing.
fn is_internal_staging_topic(topic: &str) -> bool {
    matches!(
        topic,
        RMQ_SYS_TRANS_HALF_TOPIC
            | RMQ_SYS_TRANS_OP_HALF_TOPIC
            | SCHEDULE_TOPIC
            | RMQ_SYS_TIMER_TOPIC
    ) || topic.starts_with(RETRY_GROUP_TOPIC_PREFIX)
        || topic.starts_with(DLQ_GROUP_TOPIC_PREFIX)
}

enum CompiledFilter {
    All,
    SingleTag { tag: String, hash: i64 },
    MultiTag { tags: Vec<String>, hashes: Vec<i64> },
    Sql92(Arc<Sql92Expr>),
}

impl CompiledFilter {
    fn compile(filter: &SubscriptionFilter) -> BrokerResult<Self> {
        match filter {
            SubscriptionFilter::Tag(expr) => {
                let t = expr.trim();
                if t.is_empty() || t == "*" {
                    Ok(Self::All)
                } else if !t.contains("||") {
                    Ok(Self::SingleTag {
                        tag: t.to_string(),
                        hash: crate::message::java_string_hash_code(t) as i64,
                    })
                } else {
                    let mut tags = Vec::new();
                    let mut hashes = Vec::new();
                    for part in t.split("||") {
                        let branch = part.trim();
                        if branch == "*" {
                            return Ok(Self::All);
                        }
                        if !branch.is_empty() && !tags.iter().any(|existing| existing == branch) {
                            hashes.push(crate::message::java_string_hash_code(branch) as i64);
                            tags.push(branch.to_string());
                        }
                    }
                    if tags.is_empty() {
                        Ok(Self::All)
                    } else if tags.len() == 1 {
                        Ok(Self::SingleTag {
                            tag: tags.remove(0),
                            hash: hashes[0],
                        })
                    } else {
                        Ok(Self::MultiTag { tags, hashes })
                    }
                }
            }
            SubscriptionFilter::Sql92(expr) => {
                let compiled = Sql92Expr::parse_cached(expr)?;
                Ok(Self::Sql92(compiled))
            }
        }
    }

    fn fast_tag_hash_might_match(&self, tags_code: i64) -> bool {
        match self {
            Self::SingleTag { hash, .. } => *hash == tags_code,
            Self::MultiTag { hashes, .. } => hashes.contains(&tags_code),
            _ => true,
        }
    }

    fn matches(&self, msg: &MessageExt) -> bool {
        match self {
            Self::All => true,
            Self::SingleTag { tag, .. } => msg.tags() == Some(tag.as_str()),
            Self::MultiTag { tags, .. } => msg
                .tags()
                .is_some_and(|t| tags.iter().any(|cand| cand == t)),
            Self::Sql92(sql) => sql.evaluate(&msg.properties),
        }
    }
}

fn validate_topic_name(topic: &str) -> BrokerResult<()> {
    let max_len = if topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) {
        RETRY_GROUP_TOPIC_PREFIX.len() + 127
    } else if topic.starts_with(DLQ_GROUP_TOPIC_PREFIX) {
        DLQ_GROUP_TOPIC_PREFIX.len() + 127
    } else {
        127
    };
    if topic.is_empty() || topic.len() > max_len {
        return Err(BrokerError::InvalidArgument(format!(
            "invalid topic name length: '{}'",
            topic
        )));
    }
    if topic == RETRY_GROUP_TOPIC_PREFIX || topic == DLQ_GROUP_TOPIC_PREFIX {
        return Err(BrokerError::InvalidArgument(format!(
            "invalid bare retry/DLQ topic name: '{topic}'"
        )));
    }
    if topic.contains('/') || topic.contains('\\') || topic.contains('\0') || topic.contains("..") {
        return Err(BrokerError::InvalidArgument(format!(
            "illegal path characters in topic name '{topic}'"
        )));
    }
    // Require a single Normal path component (rejects ".", "..", "/", drive prefixes).
    let mut comps = Path::new(topic).components();
    match (comps.next(), comps.next()) {
        (Some(std::path::Component::Normal(_)), None) => Ok(()),
        _ => Err(BrokerError::InvalidArgument(format!(
            "invalid topic name '{topic}'"
        ))),
    }
}

fn validate_group_name(group: &str) -> BrokerResult<()> {
    if group.trim().is_empty() || group.len() > 127 {
        return Err(BrokerError::InvalidArgument(format!(
            "invalid subscription group name length: '{group}'"
        )));
    }
    if group.contains('/') || group.contains('\\') || group.contains('\0') || group.contains("..") {
        return Err(BrokerError::InvalidArgument(format!(
            "illegal characters in group name '{group}'"
        )));
    }
    let mut comps = Path::new(group).components();
    match (comps.next(), comps.next()) {
        (Some(std::path::Component::Normal(_)), None) => Ok(()),
        _ => Err(BrokerError::InvalidArgument(format!(
            "invalid group name '{group}'"
        ))),
    }
}

fn parse_offset_key(full_key: &str, prefix: &str) -> Option<(String, String, i32)> {
    let rest = full_key.strip_prefix(prefix)?;
    let (group_topic, q_str) = rest.rsplit_once('/')?;
    let (group, topic) = group_topic.split_once('/')?;
    let qid: i32 = q_str.parse().ok()?;
    Some((group.to_string(), topic.to_string(), qid))
}

fn dir_has_hidx_files(dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|e| {
        let p = e.path();
        p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("hidx")
    })
}

fn broker_err_to_common(err: BrokerError) -> RustMqError {
    match err {
        BrokerError::InvalidArgument(msg)
        | BrokerError::InvalidReceiptHandle(msg)
        | BrokerError::TopicNotExist(msg)
        | BrokerError::NoPermission(msg) => RustMqError::Protocol(msg),
        other => RustMqError::Io(std::io::Error::other(other.to_string())),
    }
}

/// Collects all `commit_log_offset` values currently present in `cq` (used for non-monotonic
/// `%LMQ%` ConsumeQueues during crash recovery).
fn collect_consume_queue_offsets(cq: &FixedIndexLog<CONSUME_QUEUE_ENTRY_SIZE>) -> HashSet<i64> {
    let min_idx = cq.min_index();
    let max_idx = cq.next_index();
    let mut offsets = HashSet::with_capacity(max_idx.saturating_sub(min_idx) as usize);
    for idx in min_idx..max_idx {
        if let Ok(raw) = cq.read(idx) {
            offsets.insert(ConsumeQueueEntry::from_bytes(&raw).commit_log_offset);
        }
    }
    offsets
}

/// Returns true iff appending `commit_log_offset` preserves strict monotonic ordering
/// in `cq` (i.e. `cq` is empty or `commit_log_offset > last_entry.commit_log_offset`).
fn consume_queue_accepts_append(
    cq: &FixedIndexLog<CONSUME_QUEUE_ENTRY_SIZE>,
    commit_log_offset: i64,
) -> bool {
    let min_idx = cq.min_index();
    let max_idx = cq.next_index();
    if min_idx >= max_idx {
        return true;
    }
    let last_idx = max_idx - 1;
    match cq.read(last_idx) {
        Ok(last_raw) => commit_log_offset > ConsumeQueueEntry::from_bytes(&last_raw).commit_log_offset,
        Err(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::PROPERTY_TAGS;

    fn sample_ck(handle: &str, queue_offset: i64, expire_at_ms: u64) -> PopCheckPoint {
        PopCheckPoint {
            receipt_handle: handle.to_string(),
            group: "g1".to_string(),
            topic: "t1".to_string(),
            source_topic: "t1".to_string(),
            queue_id: 0,
            queue_offset,
            commit_log_offset: queue_offset * 100,
            pop_time_ms: 1000,
            invisible_time_ms: 5000,
            expire_at_ms,
            reconsume_times: 0,
            msg_id: format!("m-{queue_offset}"),
            message_group: None,
            origin_queue_id: Some(0),
        }
    }

    #[test]
    fn pop_checkpoint_store_tracks_oldest_offset_and_expiry_indices() {
        let store = PopCheckpointStore::default();
        store.insert(sample_ck("h1", 5, 200));
        store.insert(sample_ck("h2", 8, 100));
        store.insert(sample_ck("h3", 12, 300));

        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(5));

        // Wrong group/topic must fail without removing h1.
        assert!(store.remove_matching("h1", "wrong-g", "t1").is_err());
        assert!(store.remove_matching("h1", "g1", "wrong-t").is_err());
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(5));

        // Nothing due before 100.
        assert!(store.claim_expired(99).is_empty());

        // Claim h2 (offset 8, expire 100) only: remains reserved in by_queue until finalized!
        let exp1 = store.claim_expired(100);
        assert_eq!(exp1.len(), 1);
        assert_eq!(exp1[0].receipt_handle, "h2");
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(5));

        // Claim h1 (offset 5) for rotation: min_inflight_offset MUST stay 5 (no watermark jump!).
        let claimed_h1 = store.claim_matching("h1", "g1", "t1").unwrap();
        assert_eq!(claimed_h1.queue_offset, 5);
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(5));
        assert!(store.complete_rotation("h1", sample_ck("h1-rot", 5, 500)));
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(5));

        // Remove h1-rot (offset 5) -> oldest inflight advances to 8 (h2 still claimed/in-transition!).
        assert!(store.remove_matching("h1-rot", "g1", "t1").is_ok());
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(8));
        assert!(store.finish_claimed("h2"));
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(12));

        // Expire remaining h3 and finish it.
        let exp2 = store.claim_expired(300);
        assert_eq!(exp2.len(), 1);
        assert_eq!(exp2[0].receipt_handle, "h3");
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(12));
        assert!(store.finish_claimed("h3"));
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), None);
        assert!(store.claim_expired(u64::MAX).is_empty());
    }

    #[test]
    fn compiled_filter_multi_tag_fast_hash_and_wildcard_collapse() {
        let f = CompiledFilter::compile(&SubscriptionFilter::Tag("TagA || TagB".into())).unwrap();
        let h_a = crate::message::java_string_hash_code("TagA") as i64;
        let h_b = crate::message::java_string_hash_code("TagB") as i64;
        let h_c = crate::message::java_string_hash_code("TagC") as i64;
        assert!(f.fast_tag_hash_might_match(h_a));
        assert!(f.fast_tag_hash_might_match(h_b));
        assert!(!f.fast_tag_hash_might_match(h_c));

        let wild = CompiledFilter::compile(&SubscriptionFilter::Tag("TagA || *".into())).unwrap();
        assert!(matches!(wild, CompiledFilter::All));
        assert!(wild.fast_tag_hash_might_match(h_c));

        // Empty-only branches collapse to All; deduplicated single branch collapses to SingleTag.
        let empty_or = CompiledFilter::compile(&SubscriptionFilter::Tag(" || ".into())).unwrap();
        assert!(matches!(empty_or, CompiledFilter::All));
        let dedup = CompiledFilter::compile(&SubscriptionFilter::Tag("TagA || TagA".into())).unwrap();
        assert!(matches!(dedup, CompiledFilter::SingleTag { ref tag, .. } if tag == "TagA"));

        // MultiTag::matches verifies actual tag string (matched, unmatched, and missing tag).
        let addr: SocketAddr = "127.0.0.1:10911".parse().unwrap();
        let make_msg_with_tag = |tag: Option<&str>| {
            let mut props = BTreeMap::new();
            if let Some(t) = tag {
                props.insert(PROPERTY_TAGS.to_string(), t.to_string());
            }
            MessageExt {
                topic: "t1".into(),
                queue_id: 0,
                flag: 0,
                queue_offset: 0,
                physical_offset: 0,
                sys_flag: 0,
                born_timestamp: 1000,
                born_host: addr,
                store_timestamp: 1000,
                store_host: addr,
                reconsume_times: 0,
                prepared_transaction_offset: 0,
                body: Bytes::new(),
                body_crc: 0,
                properties: props,
            }
        };
        assert!(f.matches(&make_msg_with_tag(Some("TagA"))));
        assert!(f.matches(&make_msg_with_tag(Some("TagB"))));
        assert!(!f.matches(&make_msg_with_tag(Some("TagC"))));
        assert!(!f.matches(&make_msg_with_tag(None)));
    }

    #[test]
    fn pop_checkpoint_store_replace_and_bulk_removals() {
        let store = PopCheckpointStore::default();
        store.insert(sample_ck("h1", 1, 100));
        // Re-inserting same receipt handle replaces old indices cleanly.
        store.insert(sample_ck("h1", 2, 500));
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(2));
        assert!(store.claim_expired(200).is_empty());

        let mut ck_retry = sample_ck("h-retry", 3, 600);
        ck_retry.group = "g2".into();
        ck_retry.topic = "logical-a".into();
        ck_retry.source_topic = "%RETRY%g2".into();
        store.insert(ck_retry);

        let mut ck_other = sample_ck("h-other", 4, 700);
        ck_other.group = "g2".into();
        ck_other.topic = "logical-b".into();
        ck_other.source_topic = "logical-b".into();
        store.insert(ck_other);

        // remove_for_topic matches logical topic and cleans its indices.
        let removed_topic = store.remove_for_topic("logical-a");
        assert_eq!(removed_topic.len(), 1);
        assert_eq!(removed_topic[0].receipt_handle, "h-retry");
        assert!(store.remove_for_topic("logical-a").is_empty());

        // remove_for_group removes remaining checkpoints for g2 while leaving g1 intact.
        let removed_group = store.remove_for_group("g2");
        assert_eq!(removed_group.len(), 1);
        assert_eq!(removed_group[0].receipt_handle, "h-other");
        assert_eq!(store.min_inflight_offset("g1", "t1", 0), Some(2));
    }

    #[test]
    fn validation_error_mapping_offset_key_and_cq_binary_search() {
        // Topic & group validation edge cases.
        let long_name = "a".repeat(128);
        for bad in ["", long_name.as_str(), "a/b", "a\\b", "a\0b", "a..b", "."] {
            assert!(validate_topic_name(bad).is_err(), "bad topic: {bad:?}");
            assert!(validate_group_name(bad).is_err(), "bad group: {bad:?}");
        }
        assert!(validate_group_name("   ").is_err());
        assert!(validate_topic_name("valid-topic_1").is_ok());
        assert!(validate_group_name("valid-group_1").is_ok());

        // broker_err_to_common mapping (non-fatal semantic conflicts -> Protocol; storage -> Io).
        assert!(matches!(
            broker_err_to_common(BrokerError::InvalidArgument("a".into())),
            RustMqError::Protocol(_)
        ));
        assert!(matches!(
            broker_err_to_common(BrokerError::InvalidReceiptHandle("b".into())),
            RustMqError::Protocol(_)
        ));
        assert!(matches!(
            broker_err_to_common(BrokerError::NoPermission("c".into())),
            RustMqError::Protocol(_)
        ));
        assert!(matches!(
            broker_err_to_common(BrokerError::TopicNotExist("d".into())),
            RustMqError::Protocol(_)
        ));
        assert!(matches!(
            broker_err_to_common(BrokerError::Internal("disk failure".into())),
            RustMqError::Io(_)
        ));

        // parse_offset_key valid & invalid inputs.
        assert_eq!(
            parse_offset_key("offset/g1/t1/3", "offset/"),
            Some(("g1".into(), "t1".into(), 3))
        );
        assert!(parse_offset_key("wrong/g1/t1/3", "offset/").is_none());
        assert!(parse_offset_key("offset/g1/t1/notint", "offset/").is_none());
        assert!(parse_offset_key("offset/noslash", "offset/").is_none());

        // consume_queue_accepts_append enforces strict CommitLog offset monotonicity, while
        // collect_consume_queue_offsets tracks arbitrary non-monotonic `%LMQ%` offset sets.
        let dir = tempfile::tempdir().unwrap();
        let cq = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(dir.path(), 64).unwrap();
        assert!(consume_queue_accepts_append(&cq, 100));

        for off in [100i64, 200, 300, 400, 500] {
            let entry = ConsumeQueueEntry {
                commit_log_offset: off,
                size: 50,
                tags_code: 0,
            };
            cq.append(&entry.to_bytes()).unwrap();
        }
        assert!(consume_queue_accepts_append(&cq, 600)); // > last
        assert!(!consume_queue_accepts_append(&cq, 500)); // == last
        assert!(!consume_queue_accepts_append(&cq, 100)); // < last
        assert!(!consume_queue_accepts_append(&cq, 50)); // < first
        let seen = collect_consume_queue_offsets(&cq);
        assert_eq!(seen.len(), 5);
        assert!(seen.contains(&100) && seen.contains(&500) && !seen.contains(&250));
    }
}
