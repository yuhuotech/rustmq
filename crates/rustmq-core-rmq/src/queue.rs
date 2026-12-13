use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_QUEUE_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

use bytes::Bytes;
use rustmq_common::now_millis;
use serde_json::Value as JsonValue;

use crate::types::{
    BasicProperties, FieldTable, FieldValue, OverflowBehavior, PolicyMeta, QueueMeta,
};

#[derive(Debug, Clone)]
pub struct InMemoryPayload {
    pub properties: BasicProperties,
    pub body: Bytes,
}

/// Either an on-disk `SegmentLog` reference (with optional hot payload cache) or an in-memory payload.
#[derive(Debug, Clone)]
pub enum MessageStorage {
    Disk {
        log_offset: u64,
        log_bytes: u32,
        body_len: usize,
        cached: Option<Arc<InMemoryPayload>>,
    },
    Memory(Arc<InMemoryPayload>),
}

impl MessageStorage {
    pub fn body_len(&self) -> usize {
        match self {
            Self::Disk { body_len, .. } => *body_len,
            Self::Memory(m) => m.body.len(),
        }
    }

    pub fn is_disk(&self) -> bool {
        matches!(self, Self::Disk { .. })
    }
}

/// An item residing inside a queue (or held unacked on a channel).
#[derive(Debug, Clone)]
pub struct QueueItem {
    pub msg_id: u64,
    pub exchange: String,
    pub routing_key: String,
    pub priority: u8,
    pub redelivered: bool,
    pub delivery_count: u64,
    pub origin_connection_id: Option<u64>,
    pub enqueue_ts_ms: u64,
    pub expire_at_ms: Option<u64>,
    pub persisted_in_kv: bool,
    pub storage: MessageStorage,
}

/// Active consumer registered on a queue.
#[derive(Debug, Clone)]
pub struct ConsumerEntry {
    pub consumer_tag: String,
    pub connection_id: u64,
    pub channel_id: u16,
    pub no_local: bool,
    pub no_ack: bool,
    pub exclusive: bool,
    pub priority: i32,
    pub prefetch_count: u16,
    pub prefetch_size: u32,
    pub arguments: FieldTable,
    /// Independent non-destructive read cursor for `QueueType::Stream` consumers.
    pub stream_offset: Option<u64>,
}

/// Effective queue policy/argument parameters merged from queue arguments and matching policies.
#[derive(Debug, Clone, Default)]
pub struct EffectiveQueueLimits {
    pub max_priority: u8,
    pub message_ttl_ms: Option<u64>,
    pub expires_ms: Option<u64>,
    pub max_length: Option<usize>,
    pub max_length_bytes: Option<usize>,
    pub delivery_limit: Option<u64>,
    pub single_active_consumer: bool,
    pub overflow: OverflowBehavior,
    pub dlx: Option<String>,
    pub dlx_routing_key: Option<String>,
}

impl EffectiveQueueLimits {
    pub fn compute(meta: &QueueMeta, policy: Option<&PolicyMeta>) -> Self {
        let arg_u64 = |k: &str| meta.arguments.get(k).and_then(FieldValue::as_u64);
        let arg_str = |k: &str| meta.arguments.get(k).and_then(FieldValue::as_str);

        let pol_u64 = |k: &str| {
            policy
                .and_then(|p| p.definition.get(k))
                .and_then(JsonValue::as_u64)
        };
        let pol_str = |k: &str| {
            policy
                .and_then(|p| p.definition.get(k))
                .and_then(JsonValue::as_str)
        };

        let max_priority = arg_u64("x-max-priority")
            .or_else(|| pol_u64("max-priority"))
            .unwrap_or(0)
            .min(255) as u8;

        // Per RabbitMQ spec: when both queue arg and policy specify numeric limit, the smaller wins.
        let min_opt = |a: Option<u64>, b: Option<u64>| match (a, b) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (Some(x), None) => Some(x),
            (None, Some(y)) => Some(y),
            (None, None) => None,
        };

        let message_ttl_ms = min_opt(arg_u64("x-message-ttl"), pol_u64("message-ttl"));
        let expires_ms = min_opt(arg_u64("x-expires"), pol_u64("expires"));
        let max_length = min_opt(arg_u64("x-max-length"), pol_u64("max-length"))
            .map(|v| usize::try_from(v).unwrap_or(usize::MAX));
        let max_length_bytes =
            min_opt(arg_u64("x-max-length-bytes"), pol_u64("max-length-bytes"))
                .map(|v| usize::try_from(v).unwrap_or(usize::MAX));
        let delivery_limit = min_opt(arg_u64("x-delivery-limit"), pol_u64("delivery-limit"));
        let single_active_consumer = meta
            .arguments
            .get("x-single-active-consumer")
            .and_then(FieldValue::as_bool)
            .unwrap_or(false);

        let overflow = arg_str("x-overflow")
            .or_else(|| pol_str("overflow"))
            .and_then(OverflowBehavior::parse)
            .unwrap_or(OverflowBehavior::DropHead);

        let dlx = arg_str("x-dead-letter-exchange")
            .or_else(|| pol_str("dead-letter-exchange"))
            .map(ToOwned::to_owned);

        let dlx_routing_key = arg_str("x-dead-letter-routing-key")
            .or_else(|| pol_str("dead-letter-routing-key"))
            .map(ToOwned::to_owned);

        Self {
            max_priority,
            message_ttl_ms,
            expires_ms,
            max_length,
            max_length_bytes,
            delivery_limit,
            single_active_consumer,
            overflow,
            dlx,
            dlx_routing_key,
        }
    }
}

/// Priority-aware FIFO message buffer for a queue.
///
/// Uses a single `VecDeque` when `max_priority == 0`, and priority-bucketed `BTreeMap`
/// when `max_priority > 0` so high-priority messages are dispatched first in O(1)/O(log P).
#[derive(Debug, Default)]
pub struct PriorityMessageStore {
    fifo: VecDeque<QueueItem>,
    buckets: BTreeMap<u8, VecDeque<QueueItem>>,
    len: usize,
    total_bytes: usize,
    expiring_count: usize,
    /// Sound lower bound on `expire_at_ms` across all items currently in the store.
    /// Allows `drain_expired` to return in O(1) with zero allocations when nothing is due.
    min_expire_at_ms: Option<u64>,
}

impl PriorityMessageStore {
    fn record_push_expiry(&mut self, expire_at_ms: Option<u64>) {
        if let Some(exp) = expire_at_ms {
            self.expiring_count += 1;
            self.min_expire_at_ms = Some(self.min_expire_at_ms.map_or(exp, |m| m.min(exp)));
        }
    }

    fn record_pop_expiry(&mut self, expire_at_ms: Option<u64>) {
        if expire_at_ms.is_some() {
            self.expiring_count = self.expiring_count.saturating_sub(1);
            if self.expiring_count == 0 {
                self.min_expire_at_ms = None;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    pub fn push_back(&mut self, item: QueueItem, max_priority: u8) {
        self.len += 1;
        self.total_bytes += item.storage.body_len();
        self.record_push_expiry(item.expire_at_ms);
        if max_priority == 0 {
            self.fifo.push_back(item);
        } else {
            let prio = item.priority.min(max_priority);
            self.buckets.entry(prio).or_default().push_back(item);
        }
    }

    pub fn push_front(&mut self, item: QueueItem, max_priority: u8) {
        self.len += 1;
        self.total_bytes += item.storage.body_len();
        self.record_push_expiry(item.expire_at_ms);
        if max_priority == 0 {
            self.fifo.push_front(item);
        } else {
            let prio = item.priority.min(max_priority);
            self.buckets.entry(prio).or_default().push_front(item);
        }
    }

    /// Pop highest-priority (and oldest within that priority) message.
    /// Correctly handles mixed `fifo` + `buckets` state across dynamic `max-priority` policy changes:
    /// items in `fifo` carry effective priority 0, so buckets with priority > 0 preempt `fifo` and
    /// priority 0 ties break by smaller `msg_id`.
    pub fn pop_front(&mut self) -> Option<QueueItem> {
        if self.len == 0 {
            return None;
        }
        let highest_bucket_prio = self.buckets.keys().next_back().copied();
        let take_from_fifo = match (self.fifo.front(), highest_bucket_prio) {
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return None,
            (Some(fifo_item), Some(prio)) => {
                if prio > 0 {
                    false
                } else {
                    self.buckets
                        .get(&0)
                        .and_then(|q| q.front())
                        .is_none_or(|b_item| fifo_item.msg_id <= b_item.msg_id)
                }
            }
        };

        if take_from_fifo {
            let item = self.fifo.pop_front()?;
            self.len -= 1;
            self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
            self.record_pop_expiry(item.expire_at_ms);
            return Some(item);
        }
        let highest_prio = highest_bucket_prio?;
        let item = self.buckets.get_mut(&highest_prio)?.pop_front()?;
        if self
            .buckets
            .get(&highest_prio)
            .is_some_and(VecDeque::is_empty)
        {
            self.buckets.remove(&highest_prio);
        }
        self.len -= 1;
        self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
        self.record_pop_expiry(item.expire_at_ms);
        Some(item)
    }

    /// Pop the globally oldest message by `msg_id` across both `fifo` and `buckets` (used for `x-overflow = drop-head`).
    pub fn pop_oldest(&mut self) -> Option<QueueItem> {
        if self.len == 0 {
            return None;
        }
        let fifo_oldest = self.fifo.front().map(|it| it.msg_id);
        let bucket_oldest = self
            .buckets
            .iter()
            .filter_map(|(&p, q)| q.front().map(|it| (it.msg_id, p)))
            .min_by_key(|&(id, _)| id);

        let take_from_fifo = match (fifo_oldest, bucket_oldest) {
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return None,
            (Some(fid), Some((bid, _))) => fid <= bid,
        };

        if take_from_fifo {
            let item = self.fifo.pop_front()?;
            self.len -= 1;
            self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
            self.record_pop_expiry(item.expire_at_ms);
            return Some(item);
        }
        let (_, oldest_prio) = bucket_oldest?;
        let item = self.buckets.get_mut(&oldest_prio)?.pop_front()?;
        if self
            .buckets
            .get(&oldest_prio)
            .is_some_and(VecDeque::is_empty)
        {
            self.buckets.remove(&oldest_prio);
        }
        self.len -= 1;
        self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
        self.record_pop_expiry(item.expire_at_ms);
        Some(item)
    }

    /// Drain all messages whose `expire_at_ms <= now_ms`.
    pub fn drain_expired(&mut self, now_ms: u64) -> Vec<QueueItem> {
        if self.expiring_count == 0
            || self.min_expire_at_ms.is_some_and(|min_exp| min_exp > now_ms)
        {
            return Vec::new();
        }

        let mut expired = Vec::new();
        let mut remaining_expiring = 0usize;
        let mut next_min_expire: Option<u64> = None;

        if !self.fifo.is_empty() {
            let mut kept = VecDeque::with_capacity(self.fifo.len());
            while let Some(item) = self.fifo.pop_front() {
                if item.expire_at_ms.is_some_and(|exp| exp <= now_ms) {
                    self.len -= 1;
                    self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
                    expired.push(item);
                } else {
                    if let Some(exp) = item.expire_at_ms {
                        remaining_expiring += 1;
                        next_min_expire = Some(next_min_expire.map_or(exp, |m| m.min(exp)));
                    }
                    kept.push_back(item);
                }
            }
            self.fifo = kept;
        }
        if !self.buckets.is_empty() {
            let mut empty_keys = Vec::new();
            for (&prio, q) in &mut self.buckets {
                let mut kept = VecDeque::with_capacity(q.len());
                while let Some(item) = q.pop_front() {
                    if item.expire_at_ms.is_some_and(|exp| exp <= now_ms) {
                        self.len -= 1;
                        self.total_bytes =
                            self.total_bytes.saturating_sub(item.storage.body_len());
                        expired.push(item);
                    } else {
                        if let Some(exp) = item.expire_at_ms {
                            remaining_expiring += 1;
                            next_min_expire = Some(next_min_expire.map_or(exp, |m| m.min(exp)));
                        }
                        kept.push_back(item);
                    }
                }
                *q = kept;
                if q.is_empty() {
                    empty_keys.push(prio);
                }
            }
            for k in empty_keys {
                self.buckets.remove(&k);
            }
        }
        self.expiring_count = remaining_expiring;
        self.min_expire_at_ms = next_min_expire;
        expired
    }

    pub fn drain_all(&mut self) -> Vec<QueueItem> {
        let mut all = Vec::with_capacity(self.len);
        while let Some(item) = self.pop_front() {
            all.push(item);
        }
        self.expiring_count = 0;
        self.min_expire_at_ms = None;
        all
    }

    /// Returns the minimum on-disk `SegmentLog` offset referenced by ready items in this store.
    pub fn min_disk_offset(&self) -> Option<u64> {
        let mut min_off: Option<u64> = None;
        for item in &self.fifo {
            if let MessageStorage::Disk { log_offset, .. } = item.storage {
                min_off = Some(min_off.map_or(log_offset, |m| m.min(log_offset)));
            }
        }
        for q in self.buckets.values() {
            for item in q {
                if let MessageStorage::Disk { log_offset, .. } = item.storage {
                    min_off = Some(min_off.map_or(log_offset, |m| m.min(log_offset)));
                }
            }
        }
        min_off
    }

    /// Pop the first item in priority-FIFO order matching `pred` (used when `no_local` consumers
    /// must skip messages published on their own connection without blocking messages from peers).
    pub fn pop_first_matching<F>(&mut self, mut pred: F) -> Option<QueueItem>
    where
        F: FnMut(&QueueItem) -> bool,
    {
        if self.len == 0 {
            return None;
        }

        // Check highest-priority bucket first so higher-priority messages are never overtaken by
        // priority-0 items in `fifo` (matching `pop_front` semantics).
        let mut matched_bucket: Option<(u8, usize, u64)> = None;
        for (&prio, q) in self.buckets.iter().rev() {
            if let Some(pos) = q.iter().position(&mut pred) {
                matched_bucket = Some((prio, pos, q[pos].msg_id));
                break;
            }
        }

        let take_from_fifo = match matched_bucket {
            Some((prio, _, _)) if prio > 0 => None,
            Some((0, _, bucket_msg_id)) => self
                .fifo
                .iter()
                .position(&mut pred)
                .filter(|&fpos| self.fifo[fpos].msg_id <= bucket_msg_id),
            Some(_) => unreachable!(),
            None => self.fifo.iter().position(&mut pred),
        };

        if let Some(pos) = take_from_fifo {
            let item = self.fifo.remove(pos)?;
            self.len -= 1;
            self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
            self.record_pop_expiry(item.expire_at_ms);
            return Some(item);
        }

        let (prio, pos, _) = matched_bucket?;
        let item = self.buckets.get_mut(&prio)?.remove(pos)?;
        if self.buckets.get(&prio).is_some_and(VecDeque::is_empty) {
            self.buckets.remove(&prio);
        }
        self.len -= 1;
        self.total_bytes = self.total_bytes.saturating_sub(item.storage.body_len());
        self.record_pop_expiry(item.expire_at_ms);
        Some(item)
    }
}

/// Live runtime state of a RabbitMQ queue.
#[derive(Debug)]
pub struct QueueRuntime {
    /// Monotonic identifier distinguishing queue instances across delete-and-recreate cycles.
    pub instance_id: u64,
    pub meta: QueueMeta,
    pub store: PriorityMessageStore,
    pub unacked_count: usize,
    /// In-flight Quorum publishes currently awaiting Raft commit, counted against
    /// `x-overflow: reject-publish` limits to eliminate concurrent TOCTOU split-brain.
    pub pending_quorum_enqueues: usize,
    pub pending_quorum_bytes: usize,
    /// Cached `(policy_version, EffectiveQueueLimits)` so hot-path publish/dispatch/GC ticks
    /// avoid re-running policy regex matching until a policy mutation bumps `policy_version`.
    pub cached_limits: Option<(u64, EffectiveQueueLimits)>,
    pub consumers: Vec<ConsumerEntry>,
    pub next_consumer_idx: usize,
    pub had_consumers: bool,
    pub exclusive_consumer: Option<(u64, u16, String)>,
    /// Currently active consumer `(conn_id, channel_id, consumer_tag)` when `x-single-active-consumer = true`.
    pub active_consumer: Option<(u64, u16, String)>,
    pub last_activity_ms: u64,
    pub messages_published: u64,
    pub messages_delivered: u64,
    pub messages_acked: u64,
    pub messages_redelivered: u64,
    pub messages_get: u64,
}

impl QueueRuntime {
    pub fn new(meta: QueueMeta) -> Self {
        Self {
            instance_id: NEXT_QUEUE_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            meta,
            store: PriorityMessageStore::default(),
            unacked_count: 0,
            pending_quorum_enqueues: 0,
            pending_quorum_bytes: 0,
            cached_limits: None,
            consumers: Vec::new(),
            next_consumer_idx: 0,
            had_consumers: false,
            exclusive_consumer: None,
            active_consumer: None,
            last_activity_ms: now_millis(),
            messages_published: 0,
            messages_delivered: 0,
            messages_acked: 0,
            messages_redelivered: 0,
            messages_get: 0,
        }
    }

    pub fn touch(&mut self) {
        self.last_activity_ms = now_millis();
    }
}

/// Prepare properties for dead-lettering according to RabbitMQ DLX specification.
///
/// Returns `None` if an infinite automatic dead-letter cycle is detected (message should be dropped).
pub fn prepare_dead_letter_properties(
    props: &BasicProperties,
    source_queue: &str,
    original_exchange: &str,
    original_routing_key: &str,
    reason: &str,
    now_ms: u64,
) -> Option<BasicProperties> {
    let mut new_props = props.clone();
    let original_expiration = new_props.expiration.take();

    let headers = new_props.headers.get_or_insert_with(FieldTable::new);

    let mut existing_deaths: Vec<FieldValue> = match headers.get("x-death") {
        Some(FieldValue::FieldArray(arr)) => arr.clone(),
        _ => Vec::new(),
    };

    // Infinite dead-letter loop detection (matches RabbitMQ spec):
    // If all deaths since the previous death in `source_queue` (including the current one)
    // were automatic (`expired`, `maxlen`, or `delivery_limit`), drop the message to prevent an infinite cycle.
    let is_auto = matches!(reason, "expired" | "maxlen" | "delivery_limit");
    if is_auto {
        for entry in &existing_deaths {
            if let FieldValue::FieldTable(tbl) = entry {
                let prev_q = tbl.get("queue").and_then(FieldValue::as_str);
                let prev_r = tbl.get("reason").and_then(FieldValue::as_str);
                if !matches!(prev_r, Some("expired" | "maxlen" | "delivery_limit")) {
                    break;
                }
                if prev_q == Some(source_queue) {
                    return None;
                }
            }
        }
    }

    // Check whether an entry with same (queue, reason, exchange) already exists.
    let mut prev_count: i64 = 0;
    let mut match_idx: Option<usize> = None;
    for (idx, entry) in existing_deaths.iter().enumerate() {
        if let FieldValue::FieldTable(tbl) = entry {
            let q = tbl.get("queue").and_then(FieldValue::as_str);
            let r = tbl.get("reason").and_then(FieldValue::as_str);
            let ex = tbl.get("exchange").and_then(FieldValue::as_str);
            if q == Some(source_queue) && r == Some(reason) && ex == Some(original_exchange) {
                prev_count = tbl.get("count").and_then(FieldValue::as_i64).unwrap_or(1);
                match_idx = Some(idx);
                break;
            }
        }
    }

    if let Some(idx) = match_idx {
        existing_deaths.remove(idx);
    }

    let mut routing_keys = vec![FieldValue::LongString(original_routing_key.to_owned())];
    if let Some(FieldValue::FieldArray(cc)) = headers.get("CC") {
        for k in cc {
            if let Some(s) = k.as_str() {
                routing_keys.push(FieldValue::LongString(s.to_owned()));
            }
        }
    }

    let mut death_entry = FieldTable::new();
    death_entry.insert(
        "count".into(),
        FieldValue::LongLongInt(prev_count.saturating_add(1)),
    );
    death_entry.insert(
        "exchange".into(),
        FieldValue::LongString(original_exchange.to_owned()),
    );
    death_entry.insert(
        "queue".into(),
        FieldValue::LongString(source_queue.to_owned()),
    );
    death_entry.insert("reason".into(), FieldValue::LongString(reason.to_owned()));
    death_entry.insert(
        "routing-keys".into(),
        FieldValue::FieldArray(routing_keys),
    );
    death_entry.insert("time".into(), FieldValue::Timestamp(now_ms / 1000));
    if let Some(exp) = original_expiration {
        death_entry.insert("original-expiration".into(), FieldValue::LongString(exp));
    }

    existing_deaths.insert(0, FieldValue::FieldTable(death_entry));
    headers.insert("x-death".into(), FieldValue::FieldArray(existing_deaths));

    headers
        .entry("x-first-death-exchange".into())
        .or_insert_with(|| FieldValue::LongString(original_exchange.to_owned()));
    headers
        .entry("x-first-death-queue".into())
        .or_insert_with(|| FieldValue::LongString(source_queue.to_owned()));
    headers
        .entry("x-first-death-reason".into())
        .or_insert_with(|| FieldValue::LongString(reason.to_owned()));

    headers.insert(
        "x-last-death-exchange".into(),
        FieldValue::LongString(original_exchange.to_owned()),
    );
    headers.insert(
        "x-last-death-queue".into(),
        FieldValue::LongString(source_queue.to_owned()),
    );
    headers.insert(
        "x-last-death-reason".into(),
        FieldValue::LongString(reason.to_owned()),
    );

    Some(new_props)
}

#[cfg(test)]
mod tests {
    use super::prepare_dead_letter_properties;
    use crate::types::{BasicProperties, FieldTable, FieldValue};

    #[test]
    fn dlx_saturates_extreme_count_and_does_not_drop_rejected_then_expired() {
        // 1) Crafted x-death with count = i64::MAX must saturate instead of panicking.
        let mut death = FieldTable::new();
        death.insert("queue".into(), FieldValue::LongString("q1".into()));
        death.insert("reason".into(), FieldValue::LongString("rejected".into()));
        death.insert("exchange".into(), FieldValue::LongString("ex".into()));
        death.insert("count".into(), FieldValue::LongLongInt(i64::MAX));
        let mut headers = FieldTable::new();
        headers.insert(
            "x-death".into(),
            FieldValue::FieldArray(vec![FieldValue::FieldTable(death)]),
        );
        let props = BasicProperties {
            headers: Some(headers),
            ..Default::default()
        };
        let next = prepare_dead_letter_properties(&props, "q1", "ex", "rk", "rejected", 1000)
            .expect("manual reject should not be dropped");
        let arr = match next.headers.unwrap().get("x-death").unwrap() {
            FieldValue::FieldArray(a) => a.clone(),
            _ => panic!("expected x-death array"),
        };
        if let FieldValue::FieldTable(t) = &arr[0] {
            assert_eq!(t.get("count").and_then(FieldValue::as_i64), Some(i64::MAX));
        }

        // 2) Previous death on q1 was manual "rejected", current death is auto "expired":
        //    NOT an all-auto cycle, so it must NOT be dropped!
        assert!(
            prepare_dead_letter_properties(&props, "q1", "ex", "rk", "expired", 2000).is_some(),
            "rejected followed by expired on same queue is not an auto-only DLX loop"
        );
    }

    #[test]
    fn priority_store_pop_first_matching_checks_buckets_when_fifo_has_no_match() {
        use std::sync::Arc;

        use bytes::Bytes;

        use super::{InMemoryPayload, MessageStorage, PriorityMessageStore, QueueItem};

        let mut store = PriorityMessageStore::default();
        let make_item = |id: u64, conn: u64| QueueItem {
            msg_id: id,
            exchange: String::new(),
            routing_key: "rk".into(),
            priority: 3,
            redelivered: false,
            delivery_count: 0,
            origin_connection_id: Some(conn),
            enqueue_ts_ms: 0,
            expire_at_ms: None,
            persisted_in_kv: false,
            storage: MessageStorage::Memory(Arc::new(InMemoryPayload {
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"x"),
            })),
        };
        store.push_back(make_item(1, 10), 0);
        store.push_back(make_item(2, 20), 5);

        let got = store.pop_first_matching(|it| it.origin_connection_id != Some(10));
        assert_eq!(got.map(|it| it.msg_id), Some(2));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn priority_store_drain_expired_tracks_min_expiry_across_pushes_and_pops() {
        use std::sync::Arc;

        use bytes::Bytes;

        use super::{InMemoryPayload, MessageStorage, PriorityMessageStore, QueueItem};

        let mut store = PriorityMessageStore::default();
        let make_item = |id: u64, exp: Option<u64>| QueueItem {
            msg_id: id,
            exchange: String::new(),
            routing_key: "rk".into(),
            priority: 0,
            redelivered: false,
            delivery_count: 0,
            origin_connection_id: None,
            enqueue_ts_ms: 0,
            expire_at_ms: exp,
            persisted_in_kv: false,
            storage: MessageStorage::Memory(Arc::new(InMemoryPayload {
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"x"),
            })),
        };
        store.push_back(make_item(1, None), 0);
        assert!(store.drain_expired(u64::MAX).is_empty());

        store.push_back(make_item(2, Some(100)), 0);
        store.push_back(make_item(3, Some(200)), 5);
        assert!(store.drain_expired(99).is_empty());

        // Pop item 2 (min expiry 100); remaining item 3 still expires cleanly at 200.
        assert_eq!(store.pop_front().map(|i| i.msg_id), Some(1));
        assert_eq!(store.pop_front().map(|i| i.msg_id), Some(2));
        assert!(store.drain_expired(150).is_empty());
        let expired = store.drain_expired(200);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].msg_id, 3);
        assert!(store.is_empty());
        assert!(store.drain_expired(300).is_empty());
    }

    #[test]
    fn priority_store_handles_dynamic_max_priority_transition_in_pop_front_and_pop_oldest() {
        use super::{InMemoryPayload, MessageStorage, PriorityMessageStore, QueueItem};
        let make = |msg_id: u64, priority: u8| QueueItem {
            msg_id,
            exchange: String::new(),
            routing_key: String::new(),
            priority,
            redelivered: false,
            delivery_count: 0,
            origin_connection_id: None,
            enqueue_ts_ms: 0,
            expire_at_ms: None,
            persisted_in_kv: false,
            storage: MessageStorage::Memory(std::sync::Arc::new(InMemoryPayload {
                properties: BasicProperties::default(),
                body: bytes::Bytes::from_static(b"x"),
            })),
        };

        let mut store = PriorityMessageStore::default();
        store.push_back(make(1, 0), 0);
        store.push_back(make(2, 5), 5);
        assert_eq!(store.pop_front().unwrap().msg_id, 2);
        assert_eq!(store.pop_front().unwrap().msg_id, 1);

        store.push_back(make(10, 3), 5);
        store.push_back(make(11, 0), 0);
        assert_eq!(store.pop_oldest().unwrap().msg_id, 10);
        assert_eq!(store.pop_oldest().unwrap().msg_id, 11);
    }

    #[test]
    fn priority_store_pop_first_matching_respects_priority_before_fifo() {
        use super::{InMemoryPayload, MessageStorage, PriorityMessageStore, QueueItem};
        let make = |msg_id: u64, priority: u8, conn: u64| QueueItem {
            msg_id,
            exchange: String::new(),
            routing_key: String::new(),
            priority,
            redelivered: false,
            delivery_count: 0,
            origin_connection_id: Some(conn),
            enqueue_ts_ms: 0,
            expire_at_ms: None,
            persisted_in_kv: false,
            storage: MessageStorage::Memory(std::sync::Arc::new(InMemoryPayload {
                properties: BasicProperties::default(),
                body: bytes::Bytes::from_static(b"x"),
            })),
        };

        let mut store = PriorityMessageStore::default();
        // Low-priority item lands in fifo (max_priority=0), high-priority item lands in bucket[5].
        store.push_back(make(1, 0, 20), 0);
        store.push_back(make(2, 5, 20), 5);
        // Both match the predicate; priority 5 MUST be popped before fifo priority 0.
        let first = store
            .pop_first_matching(|it| it.origin_connection_id != Some(10))
            .unwrap();
        assert_eq!(first.msg_id, 2, "higher priority bucket item must precede fifo item");
        let second = store
            .pop_first_matching(|it| it.origin_connection_id != Some(10))
            .unwrap();
        assert_eq!(second.msg_id, 1);

        // When priority 0 exists in both fifo and bucket[0], smaller msg_id wins.
        store.push_back(make(10, 0, 20), 5); // bucket[0]
        store.push_back(make(11, 0, 20), 0); // fifo
        assert_eq!(store.pop_first_matching(|_| true).unwrap().msg_id, 10);
        assert_eq!(store.pop_first_matching(|_| true).unwrap().msg_id, 11);
    }
}
