use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use rustmq_common::{Result, RustMqError, now_millis};
use rustmq_config::{RabbitMqConfig, RustMqConfig};
use rustmq_storage::{
    KvBatchOp, KvCommitReceipt, KvNamespace, KvStore, RedbKvStore, SegmentLog, SegmentLogConfig,
    StorageHub,
};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::auth::{
    JwtPermAction, JwtPermissionGrant, RABBIT_HASH_ALGO, VHostMatch, VerifiedJwt, hash_password,
    is_jwt_token, jwt_has_permission, jwt_has_vhost_access, regex_is_match, verify_hs256_jwt,
    verify_password,
};
use crate::error::{AmqpError, RmqResult, reply_code};
use crate::persistence::{
    KEY_BOOTSTRAPPED, PersistedDelayedEntry, PersistedQueueEntry, decode_log_payload, del_meta_op,
    del_qmsg_op, encode_log_payload, key_binding, key_delayed, key_exchange, key_mqtt_session,
    key_mqtt_session_vhost_prefix, key_param, key_perm, key_policy, key_qmsg_prefix, key_queue,
    key_stream_offset, key_stream_offset_prefix, key_stream_pub_seq, key_stream_pub_seq_prefix,
    key_user, key_vhost, load_log_payload, put_meta_op, put_qmsg_op, recover_all,
};
use crate::queue::{
    ConsumerEntry, EffectiveQueueLimits, InMemoryPayload, MessageStorage, QueueItem, QueueRuntime,
    prepare_dead_letter_properties,
};
use crate::routing::{
    ConsistentHashRing, extract_cc_bcc_and_strip, extract_consistent_hash_key, match_headers,
    match_topic, select_random_binding,
};
use crate::stream::{StreamEntry, StreamInfo, StreamOffsetSpec, StreamQueueLog};
use crate::types::{
    BasicProperties, BindingDestinationType, BindingMeta, BrokerOverview, ChannelEvent,
    ChannelSnapshot, ConnectionRegistration, ConnectionSnapshot, ConsumeOptions, ConsumerSnapshot,
    DeliveredMessage, ExchangeDeclareOptions, ExchangeMeta, ExchangeType, FieldTable, FieldValue,
    GetMessageResult, OverflowBehavior, PermissionMeta, PolicyMeta, PublishOutcome, PublishRequest,
    QueueDeclareOptions, QueueDeclareResult, QueueMeta, QueueStatsSnapshot, QueueType,
    ReturnedMessage, RmqCommand, RmqQuorumCommitHook, RmqReplicationHook, RuntimeParameter,
    UserMeta, VHostMeta, compute_properties_key,
};

const BUILTIN_EXCHANGES: [(&str, ExchangeType); 6] = [
    ("", ExchangeType::Direct),
    ("amq.direct", ExchangeType::Direct),
    ("amq.fanout", ExchangeType::Fanout),
    ("amq.topic", ExchangeType::Topic),
    ("amq.headers", ExchangeType::Headers),
    ("amq.match", ExchangeType::Headers),
];

/// Maximum body size cached in memory alongside an on-disk `SegmentLog` reference.
const MAX_HOT_CACHED_DISK_BODY: usize = 256 * 1024;
/// Maximum ready queue depth for retaining hot decoded payloads on `Disk` queue items.
const MAX_HOT_CACHED_QUEUE_DEPTH: usize = 4096;

#[derive(Debug, Clone, Copy)]
pub enum PermissionKind {
    Configure,
    Write,
    Read,
}

#[derive(Debug, Clone)]
enum TxAction {
    Publish(Box<PublishRequest>),
    Ack {
        delivery_tag: u64,
        multiple: bool,
    },
    Nack {
        delivery_tag: u64,
        multiple: bool,
        requeue: bool,
    },
    Reject {
        delivery_tag: u64,
        requeue: bool,
    },
}

#[derive(Debug, Clone)]
struct UnackedEntry {
    queue_name: String,
    queue_instance_id: u64,
    consumer_tag: String,
    item: QueueItem,
}

struct ConnectionRuntime {
    id: u64,
    name: String,
    vhost: String,
    user: String,
    jwt: Option<VerifiedJwt>,
    peer_host: String,
    peer_port: u16,
    client_properties: FieldTable,
    connected_at: u64,
    frame_max: u32,
    heartbeat: u16,
    channels: HashSet<u16>,
    exclusive_queues: Vec<(String, String)>,
    force_close_tx: watch::Sender<bool>,
}

const MAX_TX_ACTIONS: usize = 10_000;
const MAX_TX_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_MANAGEMENT_GET_BYTES: usize = 64 * 1024 * 1024;

struct ChannelRuntime {
    conn_id: u64,
    channel_id: u16,
    generation: u64,
    vhost: String,
    user: String,
    prefetch_count: u16,
    prefetch_size: u32,
    global_prefetch_count: u16,
    global_prefetch_size: u32,
    flow_active: bool,
    confirm_mode: bool,
    next_publish_seq: u64,
    tx_mode: bool,
    tx_actions: Vec<TxAction>,
    tx_bytes: usize,
    next_delivery_tag: u64,
    unacked: BTreeMap<u64, UnackedEntry>,
    /// O(1) total unacked payload bytes across all deliveries on this channel.
    unacked_bytes: usize,
    /// O(1) per-consumer `(unacked_count, unacked_bytes)` replacing O(P) scans during dispatch.
    consumer_unacked: HashMap<String, (usize, usize)>,
    consumers: HashMap<String, String>,
    direct_reply_queue: Option<String>,
    event_tx: mpsc::UnboundedSender<(u16, u64, ChannelEvent)>,
}

impl ChannelRuntime {
    fn insert_unacked(&mut self, delivery_tag: u64, entry: UnackedEntry) {
        let bytes = entry.item.storage.body_len();
        self.unacked_bytes = self.unacked_bytes.saturating_add(bytes);
        if !entry.consumer_tag.is_empty() {
            let slot = self
                .consumer_unacked
                .entry(entry.consumer_tag.clone())
                .or_insert((0, 0));
            slot.0 += 1;
            slot.1 = slot.1.saturating_add(bytes);
        }
        if let Some(prev) = self.unacked.insert(delivery_tag, entry) {
            self.dec_unacked_stats(&prev);
        }
    }

    fn dec_unacked_stats(&mut self, entry: &UnackedEntry) {
        let bytes = entry.item.storage.body_len();
        self.unacked_bytes = self.unacked_bytes.saturating_sub(bytes);
        if !entry.consumer_tag.is_empty()
            && let Some(slot) = self.consumer_unacked.get_mut(&entry.consumer_tag)
        {
            slot.0 = slot.0.saturating_sub(1);
            slot.1 = slot.1.saturating_sub(bytes);
            if slot.0 == 0 {
                self.consumer_unacked.remove(&entry.consumer_tag);
            }
        }
    }

    fn take_all_unacked(&mut self) -> BTreeMap<u64, UnackedEntry> {
        self.unacked_bytes = 0;
        self.consumer_unacked.clear();
        std::mem::take(&mut self.unacked)
    }
}

struct DelayedItem {
    id: u64,
    deliver_at_ms: u64,
    vhost: String,
    exchange: String,
    routing_key: String,
    mandatory: bool,
    immediate: bool,
    origin_connection_id: Option<u64>,
    persisted_in_kv: bool,
    storage: MessageStorage,
}

#[derive(Debug)]
struct DeadLetterTask {
    vhost: String,
    dlx_exchange: String,
    dlx_routing_key: String,
    source_queue: String,
    original_exchange: String,
    original_routing_key: String,
    reason: &'static str,
    storage: MessageStorage,
}

struct ExchangeRuntime {
    meta: ExchangeMeta,
    had_source_bindings: bool,
}

type OutboundEvent = (
    mpsc::UnboundedSender<(u16, u64, ChannelEvent)>,
    (u16, u64, ChannelEvent),
);

struct BrokerState {
    vhosts: BTreeMap<String, VHostMeta>,
    users: BTreeMap<String, UserMeta>,
    /// Key: `(vhost, user)`
    permissions: BTreeMap<(String, String), PermissionMeta>,
    /// Key: `username` for currently authenticated OAuth2/JWT sessions.
    jwt_grants: HashMap<String, VerifiedJwt>,
    /// Key: `(vhost, policy_name)`
    policies: BTreeMap<(String, String), PolicyMeta>,
    /// Monotonic version incremented whenever `policies` changes, invalidating per-queue limit caches.
    policy_version: u64,
    /// Key: `(component, vhost, name)`
    parameters: BTreeMap<(String, String, String), RuntimeParameter>,
    /// Key: `(vhost, exchange_name)`
    exchanges: BTreeMap<(String, String), ExchangeRuntime>,
    /// Key: `(vhost, queue_name)`
    queues: BTreeMap<(String, String), QueueRuntime>,
    /// Key: `(vhost, source, dest_type, destination, properties_key)`
    bindings: BTreeMap<(String, String, BindingDestinationType, String, String), BindingMeta>,
    /// Key: `(deliver_at_ms, delayed_id)`
    delayed: BTreeMap<(u64, u64), DelayedItem>,
    connections: BTreeMap<u64, ConnectionRuntime>,
    channels: BTreeMap<(u64, u16), ChannelRuntime>,
    next_channel_generation: u64,
    /// Key: `(vhost, exchange_name)` -> cached sorted ring for `x-consistent-hash` exchanges.
    consistent_hash_rings: HashMap<(String, String), Arc<ConsistentHashRing>>,
    /// Dead-letter tasks queued by synchronous paths (e.g. channel close exceeding `x-delivery-limit`).
    pending_dead_letters: Vec<DeadLetterTask>,
    /// Replication commands queued under the broker mutex and flushed immediately after unlock.
    pending_replicated_cmds: Vec<RmqCommand>,
}

impl BrokerState {
    fn new() -> Self {
        Self {
            vhosts: BTreeMap::new(),
            users: BTreeMap::new(),
            permissions: BTreeMap::new(),
            jwt_grants: HashMap::new(),
            policies: BTreeMap::new(),
            policy_version: 1,
            parameters: BTreeMap::new(),
            exchanges: BTreeMap::new(),
            queues: BTreeMap::new(),
            bindings: BTreeMap::new(),
            delayed: BTreeMap::new(),
            connections: BTreeMap::new(),
            channels: BTreeMap::new(),
            next_channel_generation: 1,
            consistent_hash_rings: HashMap::new(),
            pending_dead_letters: Vec::new(),
            pending_replicated_cmds: Vec::new(),
        }
    }

    fn invalidate_consistent_hash_ring(&mut self, vhost: &str, exchange: &str) {
        self.consistent_hash_rings
            .remove(&(vhost.to_owned(), exchange.to_owned()));
    }

    fn get_or_build_consistent_hash_ring(
        &mut self,
        vhost: &str,
        exchange_name: &str,
    ) -> Arc<ConsistentHashRing> {
        let key = (vhost.to_owned(), exchange_name.to_owned());
        if let Some(ring) = self.consistent_hash_rings.get(&key) {
            return Arc::clone(ring);
        }
        let binding_range_start = (
            vhost.to_owned(),
            exchange_name.to_owned(),
            BindingDestinationType::Queue,
            String::new(),
            String::new(),
        );
        let bindings: Vec<&BindingMeta> = self
            .bindings
            .range(binding_range_start..)
            .take_while(|((bv, bs, _, _, _), _)| bv == vhost && bs == exchange_name)
            .map(|(_, b)| b)
            .collect();
        let ring = Arc::new(ConsistentHashRing::build(&bindings));
        self.consistent_hash_rings.insert(key, Arc::clone(&ring));
        ring
    }

    fn matching_policy(
        &self,
        vhost: &str,
        name: &str,
        kind: &str,
        queue_type: Option<QueueType>,
    ) -> Option<&PolicyMeta> {
        let mut best: Option<&PolicyMeta> = None;
        for ((pv, _), policy) in &self.policies {
            if pv != vhost {
                continue;
            }
            let applies = match policy.apply_to.as_str() {
                "all" => true,
                "queues" => kind == "queues",
                "exchanges" => kind == "exchanges",
                "classic_queues" => kind == "queues" && queue_type == Some(QueueType::Classic),
                "quorum_queues" => kind == "queues" && queue_type == Some(QueueType::Quorum),
                "streams" => kind == "queues" && queue_type == Some(QueueType::Stream),
                _ => false,
            };
            if !applies {
                continue;
            }
            if regex_is_match(&policy.pattern, name)
                && best.is_none_or(|b| policy.priority > b.priority)
            {
                best = Some(policy);
            }
        }
        best
    }

    fn effective_queue_limits(
        &mut self,
        vhost: &str,
        queue_name: &str,
    ) -> Option<EffectiveQueueLimits> {
        let key = (vhost.to_owned(), queue_name.to_owned());
        let policy_ver = self.policy_version;
        if let Some(q) = self.queues.get(&key)
            && let Some((ver, ref limits)) = q.cached_limits
            && ver == policy_ver
        {
            return Some(limits.clone());
        }
        let q_meta = self.queues.get(&key)?.meta.clone();
        let policy = self.matching_policy(vhost, queue_name, "queues", Some(q_meta.queue_type));
        let computed = EffectiveQueueLimits::compute(&q_meta, policy);
        if let Some(q) = self.queues.get_mut(&key) {
            q.cached_limits = Some((policy_ver, computed.clone()));
        }
        Some(computed)
    }

    fn alternate_exchange(&self, vhost: &str, exchange: &ExchangeMeta) -> Option<String> {
        if let Some(ae) = exchange
            .arguments
            .get("alternate-exchange")
            .and_then(FieldValue::as_str)
            && !ae.is_empty()
        {
            return Some(ae.to_owned());
        }
        self.matching_policy(vhost, &exchange.name, "exchanges", None)
            .and_then(|p| p.definition.get("alternate-exchange"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    }

    fn check_jwt_permission(
        jwt: &VerifiedJwt,
        username: &str,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<()> {
        let now_secs = now_millis() / 1000;
        if now_secs >= jwt.exp {
            return Err(AmqpError::access_refused(
                class_id,
                method_id,
                format!("ACCESS_REFUSED - JWT token expired for user '{username}'"),
            ));
        }
        let action = match kind {
            PermissionKind::Configure => JwtPermAction::Configure,
            PermissionKind::Write => JwtPermAction::Write,
            PermissionKind::Read => JwtPermAction::Read,
        };
        if jwt_has_permission(jwt, vhost, resource, action) {
            return Ok(());
        }
        let op_name = match kind {
            PermissionKind::Configure => "configure",
            PermissionKind::Write => "write",
            PermissionKind::Read => "read",
        };
        Err(AmqpError::access_refused(
            class_id,
            method_id,
            format!(
                "ACCESS_REFUSED - JWT {op_name} access to '{resource}' in vhost '{vhost}' refused for user '{username}'"
            ),
        ))
    }

    fn check_local_permission(
        &self,
        username: &str,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<()> {
        let Some(perm) = self
            .permissions
            .get(&(vhost.to_owned(), username.to_owned()))
        else {
            return Err(AmqpError::access_refused(
                class_id,
                method_id,
                format!("ACCESS_REFUSED - user '{username}' has no permissions on vhost '{vhost}'"),
            ));
        };
        let pattern = match kind {
            PermissionKind::Configure => &perm.configure,
            PermissionKind::Write => &perm.write,
            PermissionKind::Read => &perm.read,
        };
        if regex_is_match(pattern, resource) {
            Ok(())
        } else {
            let op_name = match kind {
                PermissionKind::Configure => "configure",
                PermissionKind::Write => "write",
                PermissionKind::Read => "read",
            };
            Err(AmqpError::access_refused(
                class_id,
                method_id,
                format!(
                    "ACCESS_REFUSED - {op_name} access to '{resource}' in vhost '{vhost}' refused for user '{username}'"
                ),
            ))
        }
    }

    fn check_permission(
        &self,
        user: Option<&str>,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<()> {
        let Some(username) = user else {
            return Ok(());
        };
        if let Some(jwt) = self.jwt_grants.get(username) {
            return Self::check_jwt_permission(
                jwt, username, vhost, resource, kind, class_id, method_id,
            );
        }
        self.check_local_permission(username, vhost, resource, kind, class_id, method_id)
    }

    fn check_conn_permission(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        reply: (u16, u16),
    ) -> RmqResult<()> {
        let Some(username) = user else {
            return Ok(());
        };
        let (class_id, method_id) = reply;
        if let Some(cid) = conn_id
            && let Some(conn) = self.connections.get(&cid)
        {
            return if let Some(jwt) = &conn.jwt {
                Self::check_jwt_permission(
                    jwt, username, vhost, resource, kind, class_id, method_id,
                )
            } else {
                self.check_local_permission(username, vhost, resource, kind, class_id, method_id)
            };
        }
        self.check_permission(user, vhost, resource, kind, class_id, method_id)
    }

    fn check_conn_any_permission(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        resource: &str,
        reply: (u16, u16),
    ) -> RmqResult<()> {
        if user.is_none() {
            return Ok(());
        }
        let read_err = match self.check_conn_permission(
            conn_id,
            user,
            vhost,
            resource,
            PermissionKind::Read,
            reply,
        ) {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        if self
            .check_conn_permission(conn_id, user, vhost, resource, PermissionKind::Write, reply)
            .is_ok()
            || self
                .check_conn_permission(
                    conn_id,
                    user,
                    vhost,
                    resource,
                    PermissionKind::Configure,
                    reply,
                )
                .is_ok()
        {
            return Ok(());
        }
        Err(read_err)
    }

    fn check_user_meta_permission(
        &self,
        user: &UserMeta,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<()> {
        if let Some(jwt) = &user.jwt {
            Self::check_jwt_permission(jwt, &user.name, vhost, resource, kind, class_id, method_id)
        } else {
            self.check_local_permission(&user.name, vhost, resource, kind, class_id, method_id)
        }
    }

    /// Resolve target queue names for a message published to `(vhost, exchange_name)` using
    /// Check if publishing to `(vhost, exchange_name)` should be delayed by `x-delayed-message`.
    fn check_delayed_publish(
        &self,
        vhost: &str,
        exchange_name: &str,
        headers: Option<&FieldTable>,
        bypass_delay_check: bool,
    ) -> RmqResult<Option<(u64, bool)>> {
        let Some(root_ex) = self
            .exchanges
            .get(&(vhost.to_owned(), exchange_name.to_owned()))
        else {
            return Err(AmqpError::not_found(
                60,
                40,
                format!("NOT_FOUND - no exchange '{exchange_name}' in vhost '{vhost}'"),
            ));
        };
        if root_ex.meta.exchange_type == ExchangeType::DelayedMessage && !bypass_delay_check {
            let delay_ms = headers
                .and_then(|h| h.get("x-delay"))
                .and_then(FieldValue::as_i64)
                .unwrap_or(0);
            if delay_ms > 0 {
                return Ok(Some((delay_ms as u64, root_ex.meta.durable)));
            }
        }
        Ok(None)
    }

    /// BFS with visited-set cycle detection for Exchange-to-Exchange bindings and
    /// `alternate-exchange` fallback.
    fn resolve_routes(
        &mut self,
        vhost: &str,
        exchange_name: &str,
        routing_keys: &[String],
        headers: Option<&FieldTable>,
        bypass_delay_check: bool,
    ) -> RmqResult<RouteResolution> {
        if let Some((delay_ms, exchange_durable)) =
            self.check_delayed_publish(vhost, exchange_name, headers, bypass_delay_check)?
        {
            return Ok(RouteResolution::Delayed {
                delay_ms,
                exchange_durable,
            });
        }

        let mut ts = E2eTarjanState::default();
        self.tarjan_pure_e2e(vhost, exchange_name, routing_keys, headers, &mut ts);
        self.resolve_scc_alternate_exchanges(vhost, routing_keys, headers, 0, &mut ts);
        Ok(RouteResolution::Queues(ts.target_queues))
    }

    /// Phase 1: strictly O(V + E) Tarjan SCC condensation over pure Exchange-to-Exchange bindings
    /// ONLY (never evaluating `alternate-exchange` while `ts.stack` is non-empty).
    ///
    /// Settled SCCs are appended to `ts.sccs` in Tarjan pop (reverse-topological) order so every
    /// downstream SCC appears before its upstream callers.
    fn tarjan_pure_e2e(
        &mut self,
        vhost: &str,
        exchange_name: &str,
        routing_keys: &[String],
        headers: Option<&FieldTable>,
        ts: &mut E2eTarjanState,
    ) {
        if ts.memo.contains_key(exchange_name) || ts.dfn.contains_key(exchange_name) {
            return;
        }
        let Some(ex_meta) = self
            .exchanges
            .get(&(vhost.to_owned(), exchange_name.to_owned()))
            .map(|e| e.meta.clone())
        else {
            ts.memo.insert(exchange_name.to_owned(), false);
            return;
        };

        let idx = ts.next_index;
        ts.next_index += 1;
        let ex_key = exchange_name.to_owned();
        ts.dfn.insert(ex_key.clone(), idx);
        ts.low.insert(ex_key.clone(), idx);
        ts.stack.push(ex_key.clone());
        ts.on_stack.insert(ex_key.clone());

        let mut direct_matched = false;
        let mut matched_exchanges: Vec<String> = Vec::new();

        // Default exchange "" routes directly to the queue whose name equals any routing key.
        if exchange_name.is_empty() {
            for rk in routing_keys {
                if self.queues.contains_key(&(vhost.to_owned(), rk.clone())) {
                    direct_matched = true;
                    if ts.target_set.insert(rk.clone()) {
                        ts.target_queues.push(rk.clone());
                    }
                }
            }
        } else {
            let effective_type = match ex_meta.exchange_type {
                ExchangeType::DelayedMessage => ex_meta
                    .arguments
                    .get("x-delayed-type")
                    .and_then(FieldValue::as_str)
                    .and_then(ExchangeType::parse)
                    .unwrap_or(ExchangeType::Direct),
                other => other,
            };

            let binding_range_start = (
                vhost.to_owned(),
                ex_key.clone(),
                BindingDestinationType::Queue,
                String::new(),
                String::new(),
            );

            match effective_type {
                ExchangeType::ConsistentHash => {
                    let ring = self.get_or_build_consistent_hash_ring(vhost, exchange_name);
                    if !ring.is_empty() {
                        let keys: Vec<&str> = if routing_keys.is_empty() {
                            vec![""]
                        } else {
                            routing_keys.iter().map(String::as_str).collect()
                        };
                        for rk in keys {
                            let hash_input =
                                extract_consistent_hash_key(&ex_meta.arguments, rk, headers);
                            if let Some((dt, dest)) = ring.select(&hash_input) {
                                match dt {
                                    BindingDestinationType::Queue => {
                                        if self
                                            .queues
                                            .contains_key(&(vhost.to_owned(), dest.to_owned()))
                                        {
                                            direct_matched = true;
                                            if ts.target_set.insert(dest.to_owned()) {
                                                ts.target_queues.push(dest.to_owned());
                                            }
                                        }
                                    }
                                    BindingDestinationType::Exchange => {
                                        matched_exchanges.push(dest.to_owned());
                                    }
                                }
                            }
                        }
                    }
                }
                ExchangeType::Random => {
                    let bindings: Vec<&BindingMeta> = self
                        .bindings
                        .range(binding_range_start..)
                        .take_while(|((bv, bs, _, _, _), _)| bv == vhost && bs == exchange_name)
                        .map(|(_, b)| b)
                        .collect();
                    if let Some(binding) = select_random_binding(&bindings) {
                        match binding.destination_type {
                            BindingDestinationType::Queue => {
                                if self
                                    .queues
                                    .contains_key(&(vhost.to_owned(), binding.destination.clone()))
                                {
                                    direct_matched = true;
                                    if ts.target_set.insert(binding.destination.clone()) {
                                        ts.target_queues.push(binding.destination.clone());
                                    }
                                }
                            }
                            BindingDestinationType::Exchange => {
                                matched_exchanges.push(binding.destination.clone());
                            }
                        }
                    }
                }
                _ => {
                    for (_, binding) in self
                        .bindings
                        .range(binding_range_start..)
                        .take_while(|((bv, bs, _, _, _), _)| bv == vhost && bs == exchange_name)
                    {
                        let matched = match effective_type {
                            ExchangeType::Fanout => true,
                            ExchangeType::Direct => {
                                routing_keys.iter().any(|rk| rk == &binding.routing_key)
                            }
                            ExchangeType::Topic => routing_keys
                                .iter()
                                .any(|rk| match_topic(&binding.routing_key, rk)),
                            ExchangeType::Headers => match_headers(&binding.arguments, headers),
                            ExchangeType::DelayedMessage
                            | ExchangeType::ConsistentHash
                            | ExchangeType::Random => false,
                        };
                        if !matched {
                            continue;
                        }
                        match binding.destination_type {
                            BindingDestinationType::Queue => {
                                if self
                                    .queues
                                    .contains_key(&(vhost.to_owned(), binding.destination.clone()))
                                {
                                    direct_matched = true;
                                    if ts.target_set.insert(binding.destination.clone()) {
                                        ts.target_queues.push(binding.destination.clone());
                                    }
                                }
                            }
                            BindingDestinationType::Exchange => {
                                matched_exchanges.push(binding.destination.clone());
                            }
                        }
                    }
                }
            }
        }

        ts.node_matched.insert(ex_key.clone(), direct_matched);
        ts.node_ae
            .insert(ex_key.clone(), self.alternate_exchange(vhost, &ex_meta));
        ts.node_out_exchanges
            .insert(ex_key.clone(), matched_exchanges.clone());

        for next_ex in matched_exchanges {
            if let Some(&cached) = ts.memo.get(&next_ex) {
                if cached {
                    ts.node_matched.insert(ex_key.clone(), true);
                }
            } else if ts.on_stack.contains(&next_ex) {
                let next_dfn = ts.dfn[&next_ex];
                let cur_low = ts.low[&ex_key];
                if next_dfn < cur_low {
                    ts.low.insert(ex_key.clone(), next_dfn);
                }
            } else {
                self.tarjan_pure_e2e(vhost, &next_ex, routing_keys, headers, ts);
                if ts.on_stack.contains(&next_ex) {
                    let next_low = ts.low[&next_ex];
                    let cur_low = ts.low[&ex_key];
                    if next_low < cur_low {
                        ts.low.insert(ex_key.clone(), next_low);
                    }
                } else if ts.memo.get(&next_ex).copied().unwrap_or(false) {
                    ts.node_matched.insert(ex_key.clone(), true);
                }
            }
        }

        // Settle the pure-E2E SCC once its root completes all outgoing edges.
        if ts.low[&ex_key] == ts.dfn[&ex_key] {
            let mut scc_nodes = Vec::new();
            while let Some(node) = ts.stack.pop() {
                ts.on_stack.remove(&node);
                let is_root = node == ex_key;
                scc_nodes.push(node);
                if is_root {
                    break;
                }
            }

            let scc_matched = scc_nodes
                .iter()
                .any(|n| ts.node_matched.get(n).copied().unwrap_or(false));
            let mut out_exchanges = Vec::new();
            let mut aes = Vec::new();
            for n in scc_nodes.iter().rev() {
                if let Some(outs) = ts.node_out_exchanges.remove(n) {
                    out_exchanges.extend(outs);
                }
                if let Some(Some(ae)) = ts.node_ae.remove(n) {
                    aes.push(ae);
                }
                ts.memo.insert(n.clone(), scc_matched);
            }
            ts.sccs.push(SettledScc {
                nodes: scc_nodes,
                out_exchanges,
                aes,
                matched: scc_matched,
            });
        }
    }

    /// Phase 2: evaluate `alternate-exchange` fallbacks bottom-up over `ts.sccs[start_idx..]`
    /// ONLY when the pure-E2E Tarjan stack is completely empty.
    ///
    /// Because every node in the pure-E2E subgraph is already settled in `ts.memo`, an AE subgraph
    /// targeting any previously discovered exchange observes its exact settled reachability and
    /// can never poison an unsettled ancestor; reverse-topological ordering propagates AE matches
    /// upward to upstream SCCs before their own AEs are considered.
    fn resolve_scc_alternate_exchanges(
        &mut self,
        vhost: &str,
        routing_keys: &[String],
        headers: Option<&FieldTable>,
        start_idx: usize,
        ts: &mut E2eTarjanState,
    ) {
        let end_idx = ts.sccs.len();
        for idx in start_idx..end_idx {
            if ts.sccs[idx].matched {
                continue;
            }
            // Re-check outgoing pure-E2E edges in case a downstream SCC matched via its AE.
            if ts.sccs[idx]
                .out_exchanges
                .iter()
                .any(|dst| ts.memo.get(dst).copied().unwrap_or(false))
            {
                ts.sccs[idx].matched = true;
                for n in &ts.sccs[idx].nodes {
                    ts.memo.insert(n.clone(), true);
                }
                continue;
            }

            let aes = std::mem::take(&mut ts.sccs[idx].aes);
            let mut ae_matched = false;
            for ae in aes {
                if !ts.memo.contains_key(&ae) {
                    let sub_start = ts.sccs.len();
                    self.tarjan_pure_e2e(vhost, &ae, routing_keys, headers, ts);
                    self.resolve_scc_alternate_exchanges(
                        vhost,
                        routing_keys,
                        headers,
                        sub_start,
                        ts,
                    );
                }
                if ts.memo.get(&ae).copied().unwrap_or(false) {
                    ae_matched = true;
                }
            }
            if ae_matched {
                ts.sccs[idx].matched = true;
                for n in &ts.sccs[idx].nodes {
                    ts.memo.insert(n.clone(), true);
                }
            }
        }
    }
}

struct SettledScc {
    nodes: Vec<String>,
    out_exchanges: Vec<String>,
    aes: Vec<String>,
    matched: bool,
}

#[derive(Default)]
struct E2eTarjanState {
    next_index: u32,
    dfn: HashMap<String, u32>,
    low: HashMap<String, u32>,
    stack: Vec<String>,
    on_stack: HashSet<String>,
    node_matched: HashMap<String, bool>,
    node_ae: HashMap<String, Option<String>>,
    node_out_exchanges: HashMap<String, Vec<String>>,
    sccs: Vec<SettledScc>,
    memo: HashMap<String, bool>,
    target_set: HashSet<String>,
    target_queues: Vec<String>,
}

enum RouteResolution {
    Delayed {
        delay_ms: u64,
        exchange_durable: bool,
    },
    Queues(Vec<String>),
}

struct InFlightDiskGuard<'a>(&'a AtomicUsize);

impl Drop for InFlightDiskGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Releases reserved Quorum queue overflow capacity even if an async publish errors or is cancelled
/// while awaiting `quorum_commit_hook` or `SegmentLog::append`.
struct QuorumReservationGuard<'a> {
    state: &'a Mutex<BrokerState>,
    reserved: Vec<(String, String, u64, usize)>,
}

impl<'a> QuorumReservationGuard<'a> {
    fn release_locked(&mut self, state: &mut BrokerState) {
        for (vhost, qname, instance_id, bytes) in self.reserved.drain(..) {
            if let Some(q) = state.queues.get_mut(&(vhost, qname))
                && q.instance_id == instance_id
            {
                q.pending_quorum_enqueues = q.pending_quorum_enqueues.saturating_sub(1);
                q.pending_quorum_bytes = q.pending_quorum_bytes.saturating_sub(bytes);
            }
        }
    }
}

impl Drop for QuorumReservationGuard<'_> {
    fn drop(&mut self) {
        if !self.reserved.is_empty() {
            let mut state = self.state.lock();
            self.release_locked(&mut state);
        }
    }
}

type VhostDeletedHook = Arc<dyn Fn(&str) + Send + Sync>;

/// Core RabbitMQ-compatible message broker engine backed by `RedbKvStore` + `SegmentLog`.
pub struct RabbitMqBroker {
    config: RabbitMqConfig,
    node_name: String,
    cluster_name: RwLock<String>,
    kv: Arc<RedbKvStore>,
    log: Arc<SegmentLog>,
    streams_dir: PathBuf,
    storage_log_cfg: SegmentLogConfig,
    streams: RwLock<HashMap<(String, String), Arc<StreamQueueLog>>>,
    state: Mutex<BrokerState>,
    next_msg_id: AtomicU64,
    next_conn_id: AtomicU64,
    next_delayed_id: AtomicU64,
    in_flight_disk_publishes: AtomicUsize,
    in_flight_dead_letters: AtomicUsize,
    mem_alarm: AtomicBool,
    disk_free_alarm: AtomicBool,
    blocked_tx: watch::Sender<(bool, String)>,
    params_changed_tx: watch::Sender<u64>,
    params_revision: AtomicU64,
    replication_hook: RwLock<Option<RmqReplicationHook>>,
    quorum_commit_hook: RwLock<Option<RmqQuorumCommitHook>>,
    vhost_deleted_hooks: Mutex<Vec<VhostDeletedHook>>,
    shutdown_tx: watch::Sender<bool>,
    maintenance_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl RabbitMqBroker {
    /// Open or recover the RabbitMQ engine from the isolated RabbitMQ storage namespaces.
    pub fn open(cfg: &RustMqConfig, storage: Arc<StorageHub>) -> Result<Arc<Self>> {
        let log = storage.rabbitmq_log().ok_or_else(|| {
            RustMqError::Config(
                "cannot open RabbitMqBroker: rabbitmq storage log is disabled in StorageHub".into(),
            )
        })?;
        let kv = storage.meta_kv();
        let streams_dir = cfg.rabbitmq_data_dir().join("streams");
        let storage_log_cfg = SegmentLogConfig::from_storage_config(&cfg.storage)?;

        let recovered = recover_all(&kv)?;
        let mut state = BrokerState::new();
        let mut streams_map: HashMap<(String, String), Arc<StreamQueueLog>> = HashMap::new();
        let mut max_msg_id: u64 = 0;
        let mut max_delayed_id: u64 = 0;

        for vh in recovered.vhosts {
            state.vhosts.insert(vh.name.clone(), vh);
        }
        for u in recovered.users {
            state.users.insert(u.name.clone(), u);
        }
        for p in recovered.permissions {
            state
                .permissions
                .insert((p.vhost.clone(), p.user.clone()), p);
        }
        for pol in recovered.policies {
            state
                .policies
                .insert((pol.vhost.clone(), pol.name.clone()), pol);
        }
        for param in recovered.parameters {
            state.parameters.insert(
                (
                    param.component.clone(),
                    param.vhost.clone(),
                    param.name.clone(),
                ),
                param,
            );
        }
        for ex in recovered.exchanges {
            state.exchanges.insert(
                (ex.vhost.clone(), ex.name.clone()),
                ExchangeRuntime {
                    meta: ex,
                    had_source_bindings: false,
                },
            );
        }
        // Clean up any `.deleting-*` stream tombstones left over from a prior crash mid-delete.
        if let Ok(entries) = fs::read_dir(&streams_dir) {
            for entry in entries.flatten() {
                if let Some(fname) = entry.file_name().to_str()
                    && fname.starts_with(".deleting-")
                {
                    let _ = fs::remove_dir_all(entry.path());
                }
            }
        }
        for q in recovered.queues {
            if q.queue_type == QueueType::Stream {
                let slog = StreamQueueLog::open(
                    &streams_dir,
                    &q.vhost,
                    &q.name,
                    storage_log_cfg.clone(),
                )?;
                streams_map.insert((q.vhost.clone(), q.name.clone()), Arc::new(slog));
            }
            state
                .queues
                .insert((q.vhost.clone(), q.name.clone()), QueueRuntime::new(q));
        }
        for b in recovered.bindings {
            if let Some(ex) = state
                .exchanges
                .get_mut(&(b.vhost.clone(), b.source.clone()))
            {
                ex.had_source_bindings = true;
            }
            state.bindings.insert(
                (
                    b.vhost.clone(),
                    b.source.clone(),
                    b.destination_type,
                    b.destination.clone(),
                    b.properties_key.clone(),
                ),
                b,
            );
        }

        // Recover durable queue index pointers referencing SegmentLog offsets.
        let min_off = log.min_offset();
        let committed_off = log.committed_offset();
        let mut stale_kv_ops = Vec::new();
        let mut recovered_msgs = 0usize;

        for (vhost, queue_name, entry) in recovered.queue_entries {
            max_msg_id = max_msg_id.max(entry.msg_id);
            if entry.log_offset < min_off || entry.log_offset >= committed_off {
                stale_kv_ops.push(del_qmsg_op(&vhost, &queue_name, entry.msg_id));
                continue;
            }
            let limits = state
                .effective_queue_limits(&vhost, &queue_name)
                .unwrap_or_default();
            if let Some(q) = state.queues.get_mut(&(vhost.clone(), queue_name.clone())) {
                let item = QueueItem {
                    msg_id: entry.msg_id,
                    exchange: entry.exchange,
                    routing_key: entry.routing_key,
                    priority: entry.priority,
                    redelivered: entry.redelivered,
                    delivery_count: entry.delivery_count,
                    origin_connection_id: None,
                    enqueue_ts_ms: entry.enqueue_ts_ms,
                    expire_at_ms: entry.expire_at_ms,
                    persisted_in_kv: true,
                    storage: MessageStorage::Disk {
                        log_offset: entry.log_offset,
                        log_bytes: entry.log_bytes,
                        body_len: entry.body_len,
                        cached: None,
                    },
                };
                q.store.push_back(item, limits.max_priority);
                recovered_msgs += 1;
            } else {
                stale_kv_ops.push(del_qmsg_op(&vhost, &queue_name, entry.msg_id));
            }
        }

        for d in recovered.delayed {
            max_delayed_id = max_delayed_id.max(d.id);
            if d.log_offset < min_off || d.log_offset >= committed_off {
                stale_kv_ops.push(del_meta_op(key_delayed(d.deliver_at_ms, d.id)));
                continue;
            }
            state.delayed.insert(
                (d.deliver_at_ms, d.id),
                DelayedItem {
                    id: d.id,
                    deliver_at_ms: d.deliver_at_ms,
                    vhost: d.vhost,
                    exchange: d.exchange,
                    routing_key: d.routing_key,
                    mandatory: d.mandatory,
                    immediate: d.immediate,
                    origin_connection_id: None,
                    persisted_in_kv: true,
                    storage: MessageStorage::Disk {
                        log_offset: d.log_offset,
                        log_bytes: d.log_bytes,
                        body_len: d.body_len,
                        cached: None,
                    },
                },
            );
        }

        // Bootstrap default vhost, default user, and default permissions ONLY on initial
        // setup so operator hardening (deleting 'guest' or revoking '/' permissions) persists
        // across restarts.
        let mut init_ops = stale_kv_ops;
        let already_bootstrapped = kv
            .get(KvNamespace::RabbitMqMeta, KEY_BOOTSTRAPPED)?
            .is_some();
        let default_vhost = cfg.rabbitmq.default_vhost.clone();
        if !already_bootstrapped && !state.vhosts.contains_key(&default_vhost) {
            let vh = VHostMeta {
                name: default_vhost.clone(),
                description: "Default virtual host".into(),
                tags: Vec::new(),
                default_queue_type: "classic".into(),
                tracing: false,
            };
            init_ops.push(put_meta_op(key_vhost(&vh.name), &vh)?);
            state.vhosts.insert(vh.name.clone(), vh);
        }

        let default_user = cfg.rabbitmq.default_user.clone();
        if !already_bootstrapped && state.users.is_empty() {
            let user = UserMeta {
                name: default_user.clone(),
                password_hash: hash_password(&cfg.rabbitmq.default_pass),
                hashing_algorithm: RABBIT_HASH_ALGO.into(),
                tags: vec!["administrator".into()],
                jwt: None,
            };
            init_ops.push(put_meta_op(key_user(&user.name), &user)?);
            state.users.insert(user.name.clone(), user);

            if state.vhosts.contains_key(&default_vhost)
                && !state
                    .permissions
                    .contains_key(&(default_vhost.clone(), default_user.clone()))
            {
                let perm = PermissionMeta {
                    user: default_user.clone(),
                    vhost: default_vhost.clone(),
                    configure: ".*".into(),
                    write: ".*".into(),
                    read: ".*".into(),
                };
                init_ops.push(put_meta_op(key_perm(&perm.vhost, &perm.user), &perm)?);
                state
                    .permissions
                    .insert((perm.vhost.clone(), perm.user.clone()), perm);
            }
        }

        if !already_bootstrapped {
            init_ops.push(KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqMeta,
                key: KEY_BOOTSTRAPPED.to_vec(),
                value: vec![1],
            });
        }

        let vhost_names: Vec<String> = state.vhosts.keys().cloned().collect();
        for vh in &vhost_names {
            ensure_builtin_exchanges(&mut state, vh, &mut init_ops)?;
        }

        if !init_ops.is_empty() {
            kv.write_batch(&init_ops)?;
        }

        let (blocked_tx, _) = watch::channel((false, String::new()));
        let (params_changed_tx, _) = watch::channel(0u64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let broker = Arc::new(Self {
            config: cfg.rabbitmq.clone(),
            node_name: format!("rabbit@node-{}", cfg.node.node_id),
            cluster_name: RwLock::new(format!("rustmq-node-{}", cfg.node.node_id)),
            kv,
            log,
            streams_dir,
            storage_log_cfg,
            streams: RwLock::new(streams_map),
            state: Mutex::new(state),
            next_msg_id: AtomicU64::new(max_msg_id + 1),
            next_conn_id: AtomicU64::new(1),
            next_delayed_id: AtomicU64::new(max_delayed_id + 1),
            in_flight_disk_publishes: AtomicUsize::new(0),
            in_flight_dead_letters: AtomicUsize::new(0),
            mem_alarm: AtomicBool::new(false),
            disk_free_alarm: AtomicBool::new(false),
            blocked_tx,
            params_changed_tx,
            params_revision: AtomicU64::new(0),
            replication_hook: RwLock::new(None),
            quorum_commit_hook: RwLock::new(None),
            vhost_deleted_hooks: Mutex::new(Vec::new()),
            shutdown_tx,
            maintenance_handle: Mutex::new(None),
        });

        info!(
            vhosts = vhost_names.len(),
            recovered_messages = recovered_msgs,
            "RabbitMQ broker engine initialized"
        );

        // Spawn background maintenance task when running inside a Tokio runtime.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let b = Arc::clone(&broker);
            let task = handle.spawn(async move {
                b.run_maintenance_loop(shutdown_rx).await;
            });
            *broker.maintenance_handle.lock() = Some(task);
        }

        Ok(broker)
    }

    pub fn config(&self) -> &RabbitMqConfig {
        &self.config
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    pub fn cluster_name(&self) -> String {
        self.cluster_name.read().clone()
    }

    pub fn set_cluster_name(&self, name: impl Into<String>) {
        *self.cluster_name.write() = name.into();
    }

    /// Gracefully stop background maintenance, requeue in-flight messages, and flush log.
    pub async fn shutdown(&self) -> Result<()> {
        let _ = self.shutdown_tx.send_replace(true);
        let handle = self.maintenance_handle.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }

        let conn_ids: Vec<u64> = self.state.lock().connections.keys().copied().collect();
        for conn_id in conn_ids {
            self.close_connection(conn_id);
        }

        // Flush any dead-letters queued before shutdown or produced while closing connections.
        let pending_dl = {
            let mut state = self.state.lock();
            std::mem::take(&mut state.pending_dead_letters)
        };
        if !pending_dl.is_empty() {
            self.process_dead_letters(pending_dl).await;
        }

        let open_streams: Vec<Arc<StreamQueueLog>> = self.streams.read().values().cloned().collect();
        for s in open_streams {
            s.close().await?;
        }

        self.log.sync().await?;
        info!("RabbitMQ broker engine stopped cleanly");
        Ok(())
    }

    /// Set or clear the broker backpressure blocked state (`Connection.Blocked`/`Unblocked`).
    pub fn set_blocked(&self, blocked: bool, reason: impl Into<String>) {
        let reason_str = if blocked { reason.into() } else { String::new() };
        let (mem_alarm, disk_alarm) = if !blocked {
            (false, false)
        } else if reason_str.to_ascii_lowercase().contains("disk") {
            (false, true)
        } else {
            (true, false)
        };
        self.set_resource_alarms(mem_alarm, disk_alarm, reason_str);
    }

    /// Explicitly set individual memory and disk alarms alongside the aggregate blocked state.
    pub fn set_resource_alarms(
        &self,
        mem_alarm: bool,
        disk_free_alarm: bool,
        reason: impl Into<String>,
    ) {
        self.mem_alarm.store(mem_alarm, Ordering::Release);
        self.disk_free_alarm
            .store(disk_free_alarm, Ordering::Release);
        let blocked = mem_alarm || disk_free_alarm;
        let reason_str = if blocked { reason.into() } else { String::new() };
        let _ = self.blocked_tx.send_replace((blocked, reason_str));
    }

    /// Return `(mem_alarm, disk_free_alarm)` flags for `/api/nodes` and health reporting.
    pub fn resource_alarms(&self) -> (bool, bool) {
        (
            self.mem_alarm.load(Ordering::Acquire),
            self.disk_free_alarm.load(Ordering::Acquire),
        )
    }

    pub fn is_blocked(&self) -> (bool, String) {
        self.blocked_tx.borrow().clone()
    }

    pub fn subscribe_blocked(&self) -> watch::Receiver<(bool, String)> {
        self.blocked_tx.subscribe()
    }

    /// Install or clear an optional replication hook invoked on local replicated mutations.
    pub fn set_replication_hook(&self, hook: Option<RmqReplicationHook>) {
        *self.replication_hook.write() = hook;
    }

    /// Install or clear a synchronous Raft majority commit hook for `QueueType::Quorum` publishes.
    pub fn set_quorum_commit_hook(&self, hook: Option<RmqQuorumCommitHook>) {
        *self.quorum_commit_hook.write() = hook;
    }

    fn has_replication_hook(&self) -> bool {
        self.replication_hook.read().is_some()
    }

    fn emit_replication(&self, cmd: RmqCommand) -> RmqResult<()> {
        let hook = self.replication_hook.read().clone();
        if let Some(cb) = hook {
            cb(cmd).map_err(AmqpError::from)?;
        }
        Ok(())
    }

    fn flush_replicated_cmds(&self, cmds: Vec<RmqCommand>) {
        if cmds.is_empty() {
            return;
        }
        let Some(cb) = self.replication_hook.read().clone() else {
            return;
        };
        for cmd in cmds {
            if let Err(e) = cb(cmd) {
                warn!(error = %e, "failed to emit RabbitMQ replication command");
            }
        }
    }

    /// Apply a replicated state transition command (Phase 4 Multi-Raft integration).
    pub async fn apply_replicated_command(&self, cmd: RmqCommand) -> Result<()> {
        match cmd {
            RmqCommand::CreateVHost(meta) => {
                self.put_vhost_inner(meta, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeleteVHost { name } => {
                self.delete_vhost_inner(&name, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::PutUser(meta) => {
                self.put_user_meta_inner(meta, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeleteUser { name } => {
                self.delete_user_inner(&name, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::SetPermission(meta) => {
                self.set_permission_inner(meta, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeletePermission { vhost, user } => {
                self.delete_permission_inner(&vhost, &user, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::PutPolicy(meta) => {
                self.put_policy_inner(meta, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeletePolicy { vhost, name } => {
                self.delete_policy_inner(&vhost, &name, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeclareExchange(meta) => {
                self.declare_exchange_inner(
                    None,
                    None,
                    &meta.vhost,
                    &meta.name,
                    ExchangeDeclareOptions {
                        exchange_type: meta.exchange_type.as_str().to_owned(),
                        passive: false,
                        durable: meta.durable,
                        auto_delete: meta.auto_delete,
                        internal: meta.internal,
                        arguments: meta.arguments,
                    },
                    false,
                )
                .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeleteExchange { vhost, name } => {
                self.delete_exchange_inner(None, None, &vhost, &name, false, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeclareQueue(meta) => {
                self.declare_queue_inner(
                    None,
                    None,
                    &meta.vhost,
                    &meta.name,
                    QueueDeclareOptions {
                        passive: false,
                        durable: meta.durable,
                        exclusive: meta.exclusive,
                        auto_delete: meta.auto_delete,
                        arguments: meta.arguments,
                    },
                    false,
                )
                .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::DeleteQueue { vhost, name } => {
                self.delete_queue_inner(None, None, &vhost, &name, false, false, false, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::PurgeQueue { vhost, name } => {
                self.purge_queue_inner(None, None, &vhost, &name, false)
                    .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::Bind(meta) => {
                match meta.destination_type {
                    BindingDestinationType::Queue => {
                        self.bind_queue_inner(
                            None,
                            None,
                            &meta.vhost,
                            &meta.destination,
                            &meta.source,
                            &meta.routing_key,
                            meta.arguments,
                            false,
                        )
                        .map_err(AmqpError::into_rustmq_error)?;
                    }
                    BindingDestinationType::Exchange => {
                        self.bind_exchange_inner(
                            None,
                            None,
                            &meta.vhost,
                            &meta.destination,
                            &meta.source,
                            &meta.routing_key,
                            meta.arguments,
                            false,
                        )
                        .map_err(AmqpError::into_rustmq_error)?;
                    }
                }
            }
            RmqCommand::Unbind {
                vhost,
                source,
                destination,
                destination_type,
                routing_key,
                arguments,
            } => match destination_type {
                BindingDestinationType::Queue => {
                    self.unbind_queue_inner(
                        None,
                        None,
                        &vhost,
                        &destination,
                        &source,
                        &routing_key,
                        &arguments,
                        false,
                    )
                    .map_err(AmqpError::into_rustmq_error)?;
                }
                BindingDestinationType::Exchange => {
                    self.unbind_exchange_inner(
                        None,
                        None,
                        &vhost,
                        &destination,
                        &source,
                        &routing_key,
                        &arguments,
                        false,
                    )
                    .map_err(AmqpError::into_rustmq_error)?;
                }
            },
            RmqCommand::Enqueue {
                vhost,
                queue,
                exchange,
                routing_key,
                properties,
                body,
                message_id,
                expire_at_ms,
            } => {
                self.enqueue_direct_replicated(
                    &vhost,
                    &queue,
                    &exchange,
                    &routing_key,
                    *properties,
                    Bytes::from(body),
                    message_id,
                    expire_at_ms,
                )
                .await
                .map_err(AmqpError::into_rustmq_error)?;
            }
            RmqCommand::Ack {
                vhost,
                queue,
                message_id,
            } => {
                self.remove_replicated_queue_message(&vhost, &queue, message_id)?;
            }
            RmqCommand::Nack {
                vhost,
                queue,
                message_id,
                requeue,
            } => {
                if !requeue {
                    self.remove_replicated_queue_message(&vhost, &queue, message_id)?;
                }
            }
        }
        Ok(())
    }

    fn remove_replicated_queue_message(
        &self,
        vhost: &str,
        queue: &str,
        message_id: u64,
    ) -> Result<()> {
        let mut state = self.state.lock();
        let mut kv_ops = Vec::new();
        let mut removed_persisted = false;
        if let Some(limits) = state.effective_queue_limits(vhost, queue)
            && let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned()))
        {
            let all = q.store.drain_all();
            for item in all {
                if item.msg_id == message_id {
                    if item.persisted_in_kv {
                        kv_ops.push(del_qmsg_op(vhost, queue, item.msg_id));
                        removed_persisted = true;
                    }
                } else {
                    q.store.push_back(item, limits.max_priority);
                }
            }
        }
        if !removed_persisted {
            kv_ops.push(del_qmsg_op(vhost, queue, message_id));
        }
        if !kv_ops.is_empty() {
            self.kv.write_batch(&kv_ops)?;
        }
        Ok(())
    }

    // =========================================================================
    // Authentication, VHosts, Users, Permissions, Policies
    // =========================================================================

    pub fn authenticate(&self, username: &str, password: &str) -> Option<UserMeta> {
        let mut state = self.state.lock();

        if self.config.jwt_auth.enabled && is_jwt_token(password) {
            let now_secs = now_millis() / 1000;
            if let Some(verified) = verify_hs256_jwt(password, &self.config.jwt_auth, now_secs) {
                let effective_name = if !verified.subject.is_empty() {
                    verified.subject.clone()
                } else if !username.is_empty() {
                    username.to_owned()
                } else {
                    "jwt-user".into()
                };
                let tags = verified.tags.clone();
                // Never overwrite or shadow a local user, and never cache subject-less JWTs under
                // attacker-chosen usernames (per-connection/request UserMeta already isolates them).
                const MAX_JWT_GRANTS_CACHE: usize = 4096;
                if !verified.subject.is_empty() && !state.users.contains_key(&effective_name) {
                    state.jwt_grants.retain(|_, jwt| now_secs < jwt.exp);
                    if !state.jwt_grants.contains_key(&effective_name)
                        && state.jwt_grants.len() >= MAX_JWT_GRANTS_CACHE
                        && let Some(evict_key) = state
                            .jwt_grants
                            .iter()
                            .min_by_key(|(_, jwt)| jwt.exp)
                            .map(|(k, _)| k.clone())
                    {
                        state.jwt_grants.remove(&evict_key);
                    }
                    state
                        .jwt_grants
                        .insert(effective_name.clone(), verified.clone());
                }
                return Some(UserMeta {
                    name: effective_name,
                    password_hash: String::new(),
                    hashing_algorithm: "oauth2_jwt_hs256".into(),
                    tags,
                    jwt: Some(verified),
                });
            }
            // Reject invalid/expired JWT unless an explicit local user has a matching salted hash.
        }

        let user = state.users.get(username)?.clone();
        if verify_password(password, &user.password_hash) {
            state.jwt_grants.remove(username);
            Some(user)
        } else {
            None
        }
    }

    pub fn user_meta_has_vhost_access(&self, user: &UserMeta, vhost: &str) -> RmqResult<()> {
        let state = self.state.lock();
        if !state.vhosts.contains_key(vhost) {
            return Err(AmqpError::invalid_path(format!(
                "NOT_ALLOWED - vhost '{vhost}' not found"
            )));
        }
        if let Some(jwt) = &user.jwt {
            let now_secs = now_millis() / 1000;
            if now_secs < jwt.exp && jwt_has_vhost_access(jwt, vhost) {
                return Ok(());
            }
            return Err(AmqpError::not_allowed(
                10,
                40,
                format!(
                    "NOT_ALLOWED - JWT access to vhost '{vhost}' refused for user '{}'",
                    user.name
                ),
            ));
        }
        if !state
            .permissions
            .contains_key(&(vhost.to_owned(), user.name.clone()))
        {
            return Err(AmqpError::not_allowed(
                10,
                40,
                format!(
                    "NOT_ALLOWED - access to vhost '{vhost}' refused for user '{}'",
                    user.name
                ),
            ));
        }
        Ok(())
    }

    pub fn check_user_permission(
        &self,
        user: &UserMeta,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<()> {
        let state = self.state.lock();
        state.check_user_meta_permission(user, vhost, resource, kind, class_id, method_id)
    }

    /// Check permission for an active connection (honoring per-session JWT grants when present).
    pub fn check_connection_permission(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
        class_method: (u16, u16),
    ) -> RmqResult<()> {
        let state = self.state.lock();
        state.check_conn_permission(conn_id, user, vhost, resource, kind, class_method)
    }

    /// Pre-validate that publishing on `(conn_id, channel_id)` to `(exchange, routing_key)`
    /// satisfies exchange existence, non-internal, write permission, and `user_id` rules
    /// without mutating broker state.
    pub fn validate_channel_publish(
        &self,
        conn_id: u64,
        channel_id: u16,
        exchange: &str,
        routing_key: &str,
        properties: &BasicProperties,
    ) -> RmqResult<()> {
        let state = self.state.lock();
        let Some(ch) = state.channels.get(&(conn_id, channel_id)) else {
            return Err(AmqpError::channel_error(60, 40, "channel not open"));
        };
        let vhost = ch.vhost.as_str();
        let user = ch.user.as_str();
        let ex_key = (vhost.to_owned(), exchange.to_owned());
        let Some(ex) = state.exchanges.get(&ex_key) else {
            return Err(AmqpError::not_found(
                60,
                40,
                format!("NOT_FOUND - no exchange '{exchange}' in vhost '{vhost}'"),
            ));
        };
        if ex.meta.internal {
            return Err(AmqpError::access_refused(
                60,
                40,
                format!("ACCESS_REFUSED - cannot publish to internal exchange '{exchange}'"),
            ));
        }
        let target = if !exchange.is_empty() {
            exchange
        } else {
            routing_key
        };
        state.check_conn_permission(
            Some(conn_id),
            Some(user),
            vhost,
            target,
            PermissionKind::Write,
            (60, 40),
        )?;
        validate_published_user_id(&state, Some(conn_id), None, user, properties)?;
        Ok(())
    }

    /// Pre-validate `declare_queue` rules (NUL bytes, vhost existence, permissions,
    /// queue arguments, exclusive lock, and full property/argument equivalence) without
    /// mutating broker state.
    pub fn validate_queue_declare(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        opts: &QueueDeclareOptions,
    ) -> RmqResult<()> {
        validate_no_nul("vhost name", vhost, 50, 10)?;
        validate_no_nul("queue name", name, 50, 10)?;
        let state = self.state.lock();
        if !state.vhosts.contains_key(vhost) {
            return Err(AmqpError::not_found(
                50,
                10,
                format!("NOT_FOUND - vhost '{vhost}' not found"),
            ));
        }
        if opts.passive {
            state.check_conn_any_permission(conn_id, user, vhost, name, (50, 10))?;
            let Some(existing) = state.queues.get(&(vhost.to_owned(), name.to_owned())) else {
                return Err(AmqpError::not_found(
                    50,
                    10,
                    format!("NOT_FOUND - no queue '{name}' in vhost '{vhost}'"),
                ));
            };
            if existing.meta.exclusive && existing.meta.owner_connection_id != conn_id {
                return Err(AmqpError::resource_locked(
                    50,
                    10,
                    format!(
                        "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{name}'"
                    ),
                ));
            }
            return Ok(());
        }
        let check_name = if name.is_empty() { "amq.gen-" } else { name };
        state.check_conn_permission(
            conn_id,
            user,
            vhost,
            check_name,
            PermissionKind::Configure,
            (50, 10),
        )?;
        let default_qt = state
            .vhosts
            .get(vhost)
            .map(|vh| vh.default_queue_type.as_str())
            .unwrap_or("");
        validate_queue_arguments(opts, default_qt)?;
        if !name.is_empty()
            && let Some(existing) = state.queues.get(&(vhost.to_owned(), name.to_owned()))
        {
            if existing.meta.exclusive && existing.meta.owner_connection_id != conn_id {
                return Err(AmqpError::resource_locked(
                    50,
                    10,
                    format!(
                        "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{name}'"
                    ),
                ));
            }
            let m = &existing.meta;
            if m.durable != opts.durable
                || m.exclusive != opts.exclusive
                || m.auto_delete != opts.auto_delete
                || m.arguments != opts.arguments
            {
                return Err(AmqpError::precondition_failed(
                    50,
                    10,
                    format!(
                        "PRECONDITION_FAILED - inequivalent arg for queue '{name}' in vhost '{vhost}'"
                    ),
                ));
            }
            return Ok(());
        }
        if !name.is_empty() && name.starts_with("amq.") {
            return Err(AmqpError::access_refused(
                50,
                10,
                format!("ACCESS_REFUSED - queue name '{name}' contains reserved prefix 'amq.'"),
            ));
        }
        Ok(())
    }

    pub fn check_user_any_permission(
        &self,
        user: &UserMeta,
        vhost: &str,
        resource: &str,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<()> {
        let state = self.state.lock();
        let read_err = match state.check_user_meta_permission(
            user,
            vhost,
            resource,
            PermissionKind::Read,
            class_id,
            method_id,
        ) {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        if state
            .check_user_meta_permission(
                user,
                vhost,
                resource,
                PermissionKind::Write,
                class_id,
                method_id,
            )
            .is_ok()
            || state
                .check_user_meta_permission(
                    user,
                    vhost,
                    resource,
                    PermissionKind::Configure,
                    class_id,
                    method_id,
                )
                .is_ok()
        {
            return Ok(());
        }
        Err(read_err)
    }

    pub fn user_has_vhost_access(&self, username: &str, vhost: &str) -> RmqResult<()> {
        let state = self.state.lock();
        if !state.vhosts.contains_key(vhost) {
            return Err(AmqpError::invalid_path(format!(
                "NOT_ALLOWED - vhost '{vhost}' not found"
            )));
        }
        if let Some(jwt) = state.jwt_grants.get(username) {
            let now_secs = now_millis() / 1000;
            if now_secs < jwt.exp && jwt_has_vhost_access(jwt, vhost) {
                return Ok(());
            }
            return Err(AmqpError::not_allowed(
                10,
                40,
                format!("NOT_ALLOWED - JWT access to vhost '{vhost}' refused for user '{username}'"),
            ));
        }
        if !state
            .permissions
            .contains_key(&(vhost.to_owned(), username.to_owned()))
        {
            return Err(AmqpError::not_allowed(
                10,
                40,
                format!("NOT_ALLOWED - access to vhost '{vhost}' refused for user '{username}'"),
            ));
        }
        Ok(())
    }

    pub fn list_vhosts(&self) -> Vec<VHostMeta> {
        self.state.lock().vhosts.values().cloned().collect()
    }

    pub fn get_vhost(&self, name: &str) -> Option<VHostMeta> {
        self.state.lock().vhosts.get(name).cloned()
    }

    /// Returns persisted MQTT session metadata (owner user + subscriptions) if present.
    pub fn get_mqtt_session_meta(&self, vhost: &str, client_id: &str) -> Option<Vec<u8>> {
        self.kv
            .get(KvNamespace::RabbitMqMeta, &key_mqtt_session(vhost, client_id))
            .ok()
            .flatten()
    }

    /// Registers a callback invoked whenever a virtual host is deleted (used by protocol
    /// adapters such as MQTT to purge in-memory retained messages and persistent sessions).
    pub fn register_vhost_deleted_hook(&self, hook: Arc<dyn Fn(&str) + Send + Sync>) {
        self.vhost_deleted_hooks.lock().push(hook);
    }

    /// Persists MQTT session metadata (owner user + subscriptions) durably in `RabbitMqMeta`.
    /// Serialized against `delete_vhost` so a force-closed connection cannot write metadata back
    /// after its vhost has been deleted.
    pub fn put_mqtt_session_meta(
        &self,
        vhost: &str,
        client_id: &str,
        value: &[u8],
    ) -> RmqResult<()> {
        let state = self.state.lock();
        if !state.vhosts.contains_key(vhost) {
            return Err(AmqpError::invalid_path(format!(
                "NOT_ALLOWED - vhost '{vhost}' no longer exists"
            )));
        }
        self.kv
            .put(
                KvNamespace::RabbitMqMeta,
                &key_mqtt_session(vhost, client_id),
                value,
            )
            .map_err(AmqpError::from)
    }

    /// Deletes persisted MQTT session metadata for `(vhost, client_id)`.
    pub fn delete_mqtt_session_meta(&self, vhost: &str, client_id: &str) -> RmqResult<()> {
        let _ = self
            .kv
            .delete(KvNamespace::RabbitMqMeta, &key_mqtt_session(vhost, client_id))
            .map_err(AmqpError::from)?;
        Ok(())
    }

    pub fn put_vhost(&self, meta: VHostMeta) -> RmqResult<()> {
        self.put_vhost_inner(meta, true)
    }

    fn put_vhost_inner(&self, meta: VHostMeta, replicate: bool) -> RmqResult<()> {
        validate_no_nul("vhost name", &meta.name, 0, 0)?;
        let mut kv_ops = Vec::new();
        {
            let mut state = self.state.lock();
            kv_ops.push(put_meta_op(key_vhost(&meta.name), &meta)?);
            state.vhosts.insert(meta.name.clone(), meta.clone());
            ensure_builtin_exchanges(&mut state, &meta.name, &mut kv_ops)?;
            self.kv.write_batch(&kv_ops)?;
        }
        if replicate {
            self.emit_replication(RmqCommand::CreateVHost(meta))?;
        }
        Ok(())
    }

    pub fn delete_vhost(&self, name: &str) -> RmqResult<bool> {
        self.delete_vhost_inner(name, true)
    }

    fn delete_vhost_inner(&self, name: &str, replicate: bool) -> RmqResult<bool> {
        let mut events = Vec::new();
        let mut force_close_txs = Vec::new();
        let mut retired_streams: Vec<Arc<StreamQueueLog>> = Vec::new();
        let (existed, removed_params) = {
            let mut state = self.state.lock();
            if state.vhosts.remove(name).is_none() {
                return Ok(false);
            }
            let mut kv_ops = vec![del_meta_op(key_vhost(name))];

            // Force-close all live connections attached to this vhost and purge their channels/exclusive queues.
            let vhost_conn_ids: Vec<u64> = state
                .connections
                .values()
                .filter(|c| c.vhost == name)
                .map(|c| c.id)
                .collect();
            for cid in vhost_conn_ids {
                if let Some(conn) = state.connections.remove(&cid) {
                    force_close_txs.push(conn.force_close_tx);
                    for ch_id in conn.channels {
                        self.close_channel_locked(&mut state, cid, ch_id, false, &mut events);
                    }
                }
            }
            for conn in state.connections.values_mut() {
                conn.exclusive_queues.retain(|(v, _)| v != name);
            }
            state.pending_dead_letters.retain(|dl| dl.vhost != name);
            state
                .pending_replicated_cmds
                .retain(|cmd| rmq_command_vhost(cmd) != Some(name));

            let perm_keys: Vec<_> = state
                .permissions
                .keys()
                .filter(|(v, _)| v == name)
                .cloned()
                .collect();
            for (v, u) in perm_keys {
                state.permissions.remove(&(v.clone(), u.clone()));
                kv_ops.push(del_meta_op(key_perm(&v, &u)));
            }

            let pol_keys: Vec<_> = state
                .policies
                .keys()
                .filter(|(v, _)| v == name)
                .cloned()
                .collect();
            let removed_policies = !pol_keys.is_empty();
            for (v, p) in pol_keys {
                state.policies.remove(&(v.clone(), p.clone()));
                kv_ops.push(del_meta_op(key_policy(&v, &p)));
            }
            if removed_policies {
                state.policy_version = state.policy_version.wrapping_add(1);
            }

            let param_keys: Vec<_> = state
                .parameters
                .keys()
                .filter(|(_, v, _)| v == name)
                .cloned()
                .collect();
            let removed_params = !param_keys.is_empty();
            for (comp, v, pname) in param_keys {
                state
                    .parameters
                    .remove(&(comp.clone(), v.clone(), pname.clone()));
                kv_ops.push(del_meta_op(key_param(&comp, &v, &pname)));
            }

            let mqtt_sess_prefix = key_mqtt_session_vhost_prefix(name);
            if let Ok(entries) = self
                .kv
                .scan_prefix(KvNamespace::RabbitMqMeta, &mqtt_sess_prefix)
            {
                for (k, _) in entries {
                    kv_ops.push(del_meta_op(k));
                }
            }

            // Purge any pending delayed messages belonging to the deleted vhost.
            let delayed_keys: Vec<(u64, u64)> = state
                .delayed
                .iter()
                .filter(|(_, d)| d.vhost == name)
                .map(|(&k, _)| k)
                .collect();
            for dk in delayed_keys {
                if let Some(d) = state.delayed.remove(&dk)
                    && d.persisted_in_kv
                {
                    kv_ops.push(del_meta_op(key_delayed(d.deliver_at_ms, d.id)));
                }
            }

            let ex_keys: Vec<_> = state
                .exchanges
                .keys()
                .filter(|(v, _)| v == name)
                .cloned()
                .collect();
            for (v, e) in ex_keys {
                state.exchanges.remove(&(v.clone(), e.clone()));
                state.invalidate_consistent_hash_ring(&v, &e);
                kv_ops.push(del_meta_op(key_exchange(&v, &e)));
            }

            let q_keys: Vec<_> = state
                .queues
                .keys()
                .filter(|(v, _)| v == name)
                .cloned()
                .collect();
            for (v, qname) in q_keys {
                if let Some(q) = state.queues.remove(&(v.clone(), qname.clone())) {
                    for c in &q.consumers {
                        if let Some(ch) = state.channels.get_mut(&(c.connection_id, c.channel_id)) {
                            ch.consumers.remove(&c.consumer_tag);
                            if ch.direct_reply_queue.as_deref() == Some(qname.as_str()) {
                                ch.direct_reply_queue = None;
                            }
                            events.push((
                                ch.event_tx.clone(),
                                (
                                    ch.channel_id,
                                    ch.generation,
                                    ChannelEvent::ConsumerCancelled {
                                        consumer_tag: c.consumer_tag.clone(),
                                    },
                                ),
                            ));
                        }
                    }
                    kv_ops.push(del_meta_op(key_queue(&v, &qname)));
                    let prefix = key_qmsg_prefix(&v, &qname);
                    for (k, _) in self
                        .kv
                        .scan_prefix(KvNamespace::RabbitMqQueueState, &prefix)?
                    {
                        kv_ops.push(KvBatchOp::Delete {
                            namespace: KvNamespace::RabbitMqQueueState,
                            key: k,
                        });
                    }
                    if q.meta.queue_type == QueueType::Stream {
                        for sprefix in [
                            key_stream_offset_prefix(&v, &qname),
                            key_stream_pub_seq_prefix(&v, &qname),
                        ] {
                            for (k, _) in self
                                .kv
                                .scan_prefix(KvNamespace::RabbitMqQueueState, &sprefix)?
                            {
                                kv_ops.push(KvBatchOp::Delete {
                                    namespace: KvNamespace::RabbitMqQueueState,
                                    key: k,
                                });
                            }
                        }
                        if let Some(slog) = self.streams.write().remove(&(v.clone(), qname.clone()))
                        {
                            retired_streams.push(stage_stream_log_tombstone(&self.streams_dir, slog));
                        }
                    }
                }
            }

            let b_keys: Vec<_> = state
                .bindings
                .keys()
                .filter(|(v, _, _, _, _)| v == name)
                .cloned()
                .collect();
            for bk in b_keys {
                if let Some(b) = state.bindings.remove(&bk) {
                    kv_ops.push(del_meta_op(key_binding(
                        &b.vhost,
                        &b.source,
                        b.destination_type,
                        &b.destination,
                        &b.properties_key,
                    )));
                }
            }

            self.kv.write_batch(&kv_ops)?;
            (true, removed_params)
        };
        for tx in force_close_txs {
            let _ = tx.send_replace(true);
        }
        let hooks: Vec<VhostDeletedHook> = self.vhost_deleted_hooks.lock().clone();
        for hook in hooks {
            hook(name);
        }
        if removed_params {
            self.params_changed_tx.send_modify(|v| *v = v.wrapping_add(1));
        }
        spawn_stream_tombstone_cleanup(retired_streams);
        flush_events(events);
        if replicate && existed {
            self.emit_replication(RmqCommand::DeleteVHost {
                name: name.to_owned(),
            })?;
        }
        Ok(existed)
    }

    pub fn list_users(&self) -> Vec<UserMeta> {
        self.state.lock().users.values().cloned().collect()
    }

    pub fn get_user(&self, name: &str) -> Option<UserMeta> {
        self.state.lock().users.get(name).cloned()
    }

    pub fn put_user(
        &self,
        name: &str,
        password: Option<&str>,
        password_hash: Option<&str>,
        tags: Vec<String>,
    ) -> RmqResult<UserMeta> {
        validate_no_nul("user name", name, 0, 0)?;
        let existing_hash = self
            .state
            .lock()
            .users
            .get(name)
            .map(|u| u.password_hash.clone());
        let final_hash = if let Some(pw) = password {
            hash_password(pw)
        } else if let Some(h) = password_hash {
            h.to_owned()
        } else {
            // Preserve existing hash on metadata-only update; new passwordless accounts
            // store an empty hash that verify_password always rejects.
            existing_hash.unwrap_or_default()
        };
        let meta = UserMeta {
            name: name.to_owned(),
            password_hash: final_hash,
            hashing_algorithm: RABBIT_HASH_ALGO.into(),
            tags,
            jwt: None,
        };
        self.put_user_meta_inner(meta.clone(), true)?;
        Ok(meta)
    }

    fn put_user_meta_inner(&self, meta: UserMeta, replicate: bool) -> RmqResult<()> {
        validate_no_nul("user name", &meta.name, 0, 0)?;
        {
            let mut state = self.state.lock();
            let op = put_meta_op(key_user(&meta.name), &meta)?;
            self.kv.write_batch(&[op])?;
            state.jwt_grants.remove(&meta.name);
            state.users.insert(meta.name.clone(), meta.clone());
        }
        if replicate {
            self.emit_replication(RmqCommand::PutUser(meta))?;
        }
        Ok(())
    }

    pub fn delete_user(&self, name: &str) -> RmqResult<bool> {
        self.delete_user_inner(name, true)
    }

    fn delete_user_inner(&self, name: &str, replicate: bool) -> RmqResult<bool> {
        let existed = {
            let mut state = self.state.lock();
            state.jwt_grants.remove(name);
            if state.users.remove(name).is_none() {
                return Ok(false);
            }
            let mut ops = vec![del_meta_op(key_user(name))];
            let perm_keys: Vec<_> = state
                .permissions
                .keys()
                .filter(|(_, u)| u == name)
                .cloned()
                .collect();
            for (v, u) in perm_keys {
                state.permissions.remove(&(v.clone(), u.clone()));
                ops.push(del_meta_op(key_perm(&v, &u)));
            }
            self.kv.write_batch(&ops)?;
            true
        };
        if replicate && existed {
            self.emit_replication(RmqCommand::DeleteUser {
                name: name.to_owned(),
            })?;
        }
        Ok(existed)
    }

    pub fn list_permissions(&self) -> Vec<PermissionMeta> {
        self.state.lock().permissions.values().cloned().collect()
    }

    pub fn get_permission(&self, vhost: &str, user: &str) -> Option<PermissionMeta> {
        self.state
            .lock()
            .permissions
            .get(&(vhost.to_owned(), user.to_owned()))
            .cloned()
    }

    pub fn set_permission(&self, perm: PermissionMeta) -> RmqResult<()> {
        self.set_permission_inner(perm, true)
    }

    fn set_permission_inner(&self, perm: PermissionMeta, replicate: bool) -> RmqResult<()> {
        validate_no_nul("vhost name", &perm.vhost, 0, 0)?;
        validate_no_nul("user name", &perm.user, 0, 0)?;
        {
            let mut state = self.state.lock();
            if !state.vhosts.contains_key(&perm.vhost) {
                return Err(AmqpError::not_found(
                    0,
                    0,
                    format!("vhost '{}' not found", perm.vhost),
                ));
            }
            if !state.users.contains_key(&perm.user) {
                return Err(AmqpError::not_found(
                    0,
                    0,
                    format!("user '{}' not found", perm.user),
                ));
            }
            let op = put_meta_op(key_perm(&perm.vhost, &perm.user), &perm)?;
            self.kv.write_batch(&[op])?;
            state
                .permissions
                .insert((perm.vhost.clone(), perm.user.clone()), perm.clone());
        }
        if replicate {
            self.emit_replication(RmqCommand::SetPermission(perm))?;
        }
        Ok(())
    }

    pub fn delete_permission(&self, vhost: &str, user: &str) -> RmqResult<bool> {
        self.delete_permission_inner(vhost, user, true)
    }

    fn delete_permission_inner(&self, vhost: &str, user: &str, replicate: bool) -> RmqResult<bool> {
        let existed = {
            let mut state = self.state.lock();
            if state
                .permissions
                .remove(&(vhost.to_owned(), user.to_owned()))
                .is_none()
            {
                return Ok(false);
            }
            self.kv
                .write_batch(&[del_meta_op(key_perm(vhost, user))])?;
            true
        };
        if replicate && existed {
            self.emit_replication(RmqCommand::DeletePermission {
                vhost: vhost.to_owned(),
                user: user.to_owned(),
            })?;
        }
        Ok(existed)
    }

    pub fn list_policies(&self, vhost: Option<&str>) -> Vec<PolicyMeta> {
        self.state
            .lock()
            .policies
            .values()
            .filter(|p| vhost.is_none_or(|v| p.vhost == v))
            .cloned()
            .collect()
    }

    pub fn get_policy(&self, vhost: &str, name: &str) -> Option<PolicyMeta> {
        self.state
            .lock()
            .policies
            .get(&(vhost.to_owned(), name.to_owned()))
            .cloned()
    }

    pub fn put_policy(&self, policy: PolicyMeta) -> RmqResult<()> {
        self.put_policy_inner(policy, true)
    }

    fn put_policy_inner(&self, policy: PolicyMeta, replicate: bool) -> RmqResult<()> {
        validate_no_nul("vhost name", &policy.vhost, 0, 0)?;
        validate_no_nul("policy name", &policy.name, 0, 0)?;
        {
            let mut state = self.state.lock();
            if !state.vhosts.contains_key(&policy.vhost) {
                return Err(AmqpError::not_found(
                    0,
                    0,
                    format!("vhost '{}' not found", policy.vhost),
                ));
            }
            let op = put_meta_op(key_policy(&policy.vhost, &policy.name), &policy)?;
            self.kv.write_batch(&[op])?;
            state
                .policies
                .insert((policy.vhost.clone(), policy.name.clone()), policy.clone());
            state.policy_version = state.policy_version.wrapping_add(1);
        }
        if replicate {
            self.emit_replication(RmqCommand::PutPolicy(policy))?;
        }
        Ok(())
    }

    pub fn delete_policy(&self, vhost: &str, name: &str) -> RmqResult<bool> {
        self.delete_policy_inner(vhost, name, true)
    }

    fn delete_policy_inner(&self, vhost: &str, name: &str, replicate: bool) -> RmqResult<bool> {
        let existed = {
            let mut state = self.state.lock();
            if state
                .policies
                .remove(&(vhost.to_owned(), name.to_owned()))
                .is_none()
            {
                return Ok(false);
            }
            self.kv
                .write_batch(&[del_meta_op(key_policy(vhost, name))])?;
            state.policy_version = state.policy_version.wrapping_add(1);
            true
        };
        if replicate && existed {
            self.emit_replication(RmqCommand::DeletePolicy {
                vhost: vhost.to_owned(),
                name: name.to_owned(),
            })?;
        }
        Ok(existed)
    }

    // =========================================================================
    // Runtime Parameters (Dynamic Shovel / Federation / Plugin Configuration)
    // =========================================================================

    pub fn list_parameters(
        &self,
        component: Option<&str>,
        vhost: Option<&str>,
    ) -> Vec<RuntimeParameter> {
        self.state
            .lock()
            .parameters
            .values()
            .filter(|p| {
                component.is_none_or(|c| p.component == c) && vhost.is_none_or(|v| p.vhost == v)
            })
            .cloned()
            .collect()
    }

    pub fn get_parameter(
        &self,
        component: &str,
        vhost: &str,
        name: &str,
    ) -> Option<RuntimeParameter> {
        self.state
            .lock()
            .parameters
            .get(&(component.to_owned(), vhost.to_owned(), name.to_owned()))
            .cloned()
    }

    pub fn put_parameter(&self, param: RuntimeParameter) -> RmqResult<()> {
        validate_no_nul("parameter component", &param.component, 0, 0)?;
        validate_no_nul("vhost name", &param.vhost, 0, 0)?;
        validate_no_nul("parameter name", &param.name, 0, 0)?;
        {
            let mut state = self.state.lock();
            if !state.vhosts.contains_key(&param.vhost) {
                return Err(AmqpError::not_found(
                    0,
                    0,
                    format!("vhost '{}' not found", param.vhost),
                ));
            }
            let op = put_meta_op(
                key_param(&param.component, &param.vhost, &param.name),
                &param,
            )?;
            self.kv.write_batch(&[op])?;
            state.parameters.insert(
                (
                    param.component.clone(),
                    param.vhost.clone(),
                    param.name.clone(),
                ),
                param,
            );
        }
        let rev = self.params_revision.fetch_add(1, Ordering::Relaxed) + 1;
        let _ = self.params_changed_tx.send_replace(rev);
        Ok(())
    }

    pub fn delete_parameter(&self, component: &str, vhost: &str, name: &str) -> RmqResult<bool> {
        let existed = {
            let mut state = self.state.lock();
            if state
                .parameters
                .remove(&(component.to_owned(), vhost.to_owned(), name.to_owned()))
                .is_none()
            {
                return Ok(false);
            }
            self.kv
                .write_batch(&[del_meta_op(key_param(component, vhost, name))])?;
            true
        };
        if existed {
            let rev = self.params_revision.fetch_add(1, Ordering::Relaxed) + 1;
            let _ = self.params_changed_tx.send_replace(rev);
        }
        Ok(existed)
    }

    pub fn subscribe_parameters_changed(&self) -> watch::Receiver<u64> {
        self.params_changed_tx.subscribe()
    }

    // =========================================================================
    // Connections & Channels Lifecycle
    // =========================================================================

    pub fn register_connection(&self, reg: ConnectionRegistration) -> u64 {
        self.register_connection_with_jwt(reg, None)
    }

    pub fn register_connection_with_jwt(
        &self,
        reg: ConnectionRegistration,
        jwt: Option<VerifiedJwt>,
    ) -> u64 {
        let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        let name = format!(
            "{}:{} -> :{}",
            reg.peer_host,
            reg.peer_port,
            self.config.amqp_listen_addr.port()
        );
        let (force_close_tx, _) = watch::channel(false);
        let conn = ConnectionRuntime {
            id,
            name,
            vhost: reg.vhost,
            user: reg.user,
            jwt,
            peer_host: reg.peer_host,
            peer_port: reg.peer_port,
            client_properties: reg.client_properties,
            connected_at: now_millis(),
            frame_max: reg.frame_max,
            heartbeat: reg.heartbeat,
            channels: HashSet::new(),
            exclusive_queues: Vec::new(),
            force_close_tx,
        };
        self.state.lock().connections.insert(id, conn);
        id
    }

    /// Registers an internal broker link connection (Shovel/Federation) strictly scoped to `vhost`.
    /// Independent of `default_user` so deleting `guest` or restricting `guest` never breaks links,
    /// while preventing the link from accessing any other vhost.
    pub fn register_internal_link_connection(&self, vhost: &str, link_name: &str) -> u64 {
        let scoped_grant = VerifiedJwt {
            subject: format!("rustmq.internal.{link_name}"),
            exp: u64::MAX,
            issuer: None,
            grants: vec![JwtPermissionGrant {
                vhost_pattern: VHostMatch::Literal(vhost.to_owned()),
                resource_regex: ".*".into(),
                configure: true,
                write: true,
                read: true,
            }],
            tags: Vec::new(),
        };
        self.register_connection_with_jwt(
            ConnectionRegistration {
                vhost: vhost.to_owned(),
                user: format!("rustmq.internal.{link_name}"),
                peer_host: "127.0.0.1".into(),
                peer_port: 0,
                client_properties: FieldTable::new(),
                frame_max: 131_072,
                heartbeat: 0,
            },
            Some(scoped_grant),
        )
    }

    pub fn subscribe_connection_close(&self, conn_id: u64) -> Option<watch::Receiver<bool>> {
        self.state
            .lock()
            .connections
            .get(&conn_id)
            .map(|c| c.force_close_tx.subscribe())
    }

    /// Force-close a live connection by its Management API connection name (`DELETE /api/connections/{name}`).
    pub fn force_close_connection_by_name(&self, name: &str) -> bool {
        let target = {
            let state = self.state.lock();
            state
                .connections
                .values()
                .find(|c| c.name == name)
                .map(|c| (c.id, c.force_close_tx.clone()))
        };
        let Some((conn_id, tx)) = target else {
            return false;
        };
        let has_listeners = tx.receiver_count() > 0;
        let _ = tx.send_replace(true);
        if !has_listeners {
            self.close_connection(conn_id);
        }
        true
    }

    pub fn open_channel(
        &self,
        conn_id: u64,
        channel_id: u16,
        event_tx: mpsc::UnboundedSender<(u16, u64, ChannelEvent)>,
    ) -> RmqResult<u64> {
        let mut state = self.state.lock();
        let (vhost, user) = {
            let Some(conn) = state.connections.get_mut(&conn_id) else {
                return Err(AmqpError::channel_error(
                    20,
                    10,
                    "CHANNEL_ERROR - connection not registered",
                ));
            };
            if !conn.channels.insert(channel_id) {
                return Err(AmqpError::channel_error(
                    20,
                    10,
                    format!("CHANNEL_ERROR - second 'channel.open' seen on channel {channel_id}"),
                ));
            }
            (conn.vhost.clone(), conn.user.clone())
        };

        let generation = state.next_channel_generation;
        state.next_channel_generation = state.next_channel_generation.wrapping_add(1).max(1);
        state.channels.insert(
            (conn_id, channel_id),
            ChannelRuntime {
                conn_id,
                channel_id,
                generation,
                vhost,
                user,
                prefetch_count: 0,
                prefetch_size: 0,
                global_prefetch_count: 0,
                global_prefetch_size: 0,
                flow_active: true,
                confirm_mode: false,
                next_publish_seq: 1,
                tx_mode: false,
                tx_actions: Vec::new(),
                tx_bytes: 0,
                next_delivery_tag: 1,
                unacked: BTreeMap::new(),
                unacked_bytes: 0,
                consumer_unacked: HashMap::new(),
                consumers: HashMap::new(),
                direct_reply_queue: None,
                event_tx,
            },
        );
        Ok(generation)
    }

    pub fn set_channel_flow(&self, conn_id: u64, channel_id: u16, active: bool) -> RmqResult<bool> {
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                return Err(AmqpError::channel_error(20, 20, "channel not open"));
            };
            ch.flow_active = active;
            let vhost = ch.vhost.clone();
            let queues: Vec<String> = ch.consumers.values().cloned().collect();
            if active {
                for qname in queues {
                    self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
                }
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(active)
    }

    /// Close a channel: cancel its consumers, requeue all unacked messages to head of their
    /// queues with `redelivered = true`, and clean up auto-delete queues.
    pub fn close_channel(&self, conn_id: u64, channel_id: u16) {
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            self.close_channel_locked(&mut state, conn_id, channel_id, true, &mut events);
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
    }

    /// Close a connection: close all channels, delete exclusive queues owned by this connection,
    /// requeue unacked messages, and clean up auto-delete resources.
    pub fn close_connection(&self, conn_id: u64) {
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let Some(conn) = state.connections.remove(&conn_id) else {
                return;
            };
            let chan_ids: Vec<u16> = conn.channels.into_iter().collect();
            for ch_id in chan_ids {
                self.close_channel_locked(&mut state, conn_id, ch_id, true, &mut events);
            }
            for (vhost, qname) in conn.exclusive_queues {
                let still_owned_by_conn = state
                    .queues
                    .get(&(vhost.clone(), qname.clone()))
                    .is_some_and(|q| q.meta.exclusive && q.meta.owner_connection_id == Some(conn_id));
                if still_owned_by_conn {
                    let _ = self.delete_queue_locked(
                        &mut state,
                        &vhost,
                        &qname,
                        false,
                        false,
                        true,
                        &mut events,
                    );
                }
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
    }

    fn close_channel_locked(
        &self,
        state: &mut BrokerState,
        conn_id: u64,
        channel_id: u16,
        replicate: bool,
        events: &mut Vec<OutboundEvent>,
    ) {
        if let Some(conn) = state.connections.get_mut(&conn_id) {
            conn.channels.remove(&channel_id);
        }
        let Some(ch) = state.channels.remove(&(conn_id, channel_id)) else {
            return;
        };

        let mut affected_queues: HashSet<String> = HashSet::new();

        // Remove consumers registered on this channel and check auto_delete queues.
        for (tag, qname) in ch.consumers {
            affected_queues.insert(qname.clone());
            let mut should_auto_delete = false;
            if let Some(q) = state.queues.get_mut(&(ch.vhost.clone(), qname.clone())) {
                q.consumers.retain(|c| {
                    !(c.connection_id == conn_id
                        && c.channel_id == channel_id
                        && c.consumer_tag == tag)
                });
                if q.exclusive_consumer.as_ref() == Some(&(conn_id, channel_id, tag.clone())) {
                    q.exclusive_consumer = None;
                }
                if q.active_consumer.as_ref() == Some(&(conn_id, channel_id, tag.clone())) {
                    q.active_consumer = pick_next_active_consumer(&q.consumers);
                }
                if q.consumers.is_empty() {
                    q.next_consumer_idx = 0;
                    q.active_consumer = None;
                    if q.meta.auto_delete && q.had_consumers {
                        should_auto_delete = true;
                    }
                } else {
                    q.next_consumer_idx %= q.consumers.len();
                }
                q.touch();
            }
            if should_auto_delete {
                let _ = self.delete_queue_locked(
                    state,
                    &ch.vhost,
                    &qname,
                    false,
                    false,
                    replicate,
                    events,
                );
            }
        }

        // Requeue all unacked messages to head of their queues in reverse delivery order so
        // earlier messages end up at the very front, marked `redelivered = true`.
        let track_repl = replicate && self.has_replication_hook();
        let mut kv_ops = Vec::new();
        for (_, entry) in ch.unacked.into_iter().rev() {
            affected_queues.insert(entry.queue_name.clone());
            let limits = state
                .effective_queue_limits(&ch.vhost, &entry.queue_name)
                .unwrap_or_default();
            let mut dropped_msg_id: Option<(String, u64)> = None;
            if let Some(q) = state
                .queues
                .get_mut(&(ch.vhost.clone(), entry.queue_name.clone()))
            {
                // Ignore stale unacked entries from a queue instance that was deleted & recreated.
                if q.instance_id != entry.queue_instance_id {
                    continue;
                }
                q.unacked_count = q.unacked_count.saturating_sub(1);
                if q.meta.queue_type == QueueType::Stream {
                    continue;
                }
                let mut item = entry.item;
                item.redelivered = true;
                item.delivery_count = item.delivery_count.saturating_add(1);
                if limits
                    .delivery_limit
                    .is_some_and(|lim| item.delivery_count >= lim)
                {
                    if item.persisted_in_kv {
                        kv_ops.push(del_qmsg_op(&ch.vhost, &entry.queue_name, item.msg_id));
                    }
                    if track_repl {
                        dropped_msg_id = Some((entry.queue_name.clone(), item.msg_id));
                    }
                    if let Some(dlx) = limits.dlx {
                        state.pending_dead_letters.push(DeadLetterTask {
                            vhost: ch.vhost.clone(),
                            dlx_exchange: dlx,
                            dlx_routing_key: limits
                                .dlx_routing_key
                                .unwrap_or_else(|| item.routing_key.clone()),
                            source_queue: entry.queue_name,
                            original_exchange: item.exchange,
                            original_routing_key: item.routing_key,
                            reason: "delivery_limit",
                            storage: item.storage,
                        });
                    }
                } else {
                    if item.persisted_in_kv
                        && let MessageStorage::Disk {
                            log_offset,
                            log_bytes,
                            body_len,
                            ..
                        } = item.storage
                    {
                        let pe = PersistedQueueEntry {
                            msg_id: item.msg_id,
                            log_offset,
                            log_bytes,
                            exchange: item.exchange.clone(),
                            routing_key: item.routing_key.clone(),
                            priority: item.priority,
                            redelivered: true,
                            delivery_count: item.delivery_count,
                            enqueue_ts_ms: item.enqueue_ts_ms,
                            expire_at_ms: item.expire_at_ms,
                            body_len,
                        };
                        if let Ok(op) = put_qmsg_op(&ch.vhost, &entry.queue_name, &pe) {
                            kv_ops.push(op);
                        }
                    }
                    q.messages_redelivered += 1;
                    q.store.push_front(item, limits.max_priority);
                }
            }
            if let Some((qname, msg_id)) = dropped_msg_id {
                state.pending_replicated_cmds.push(RmqCommand::Ack {
                    vhost: ch.vhost.clone(),
                    queue: qname,
                    message_id: msg_id,
                });
            }
        }

        if !kv_ops.is_empty()
            && let Err(e) = self.kv.write_batch(&kv_ops)
        {
            warn!(error = %e, "failed to update persisted redelivered state on channel close");
        }

        for qname in affected_queues {
            self.dispatch_queue_locked_inner(
                state,
                &ch.vhost,
                &qname,
                now_millis(),
                replicate,
                events,
            );
        }
    }

    // =========================================================================
    // Exchanges
    // =========================================================================

    pub fn list_exchanges(&self, vhost: Option<&str>) -> Vec<ExchangeMeta> {
        self.state
            .lock()
            .exchanges
            .values()
            .filter(|e| vhost.is_none_or(|v| e.meta.vhost == v))
            .map(|e| e.meta.clone())
            .collect()
    }

    pub fn get_exchange(&self, vhost: &str, name: &str) -> Option<ExchangeMeta> {
        self.state
            .lock()
            .exchanges
            .get(&(vhost.to_owned(), name.to_owned()))
            .map(|e| e.meta.clone())
    }

    pub fn declare_exchange(
        &self,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        opts: ExchangeDeclareOptions,
    ) -> RmqResult<()> {
        self.declare_exchange_inner(None, user, vhost, name, opts, true)
    }

    pub fn declare_exchange_for_conn(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        opts: ExchangeDeclareOptions,
    ) -> RmqResult<()> {
        self.declare_exchange_inner(conn_id, user, vhost, name, opts, true)
    }

    fn declare_exchange_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        opts: ExchangeDeclareOptions,
        replicate: bool,
    ) -> RmqResult<()> {
        validate_no_nul("vhost name", vhost, 40, 10)?;
        validate_no_nul("exchange name", name, 40, 10)?;
        let created_meta = {
            let mut state = self.state.lock();
            if !state.vhosts.contains_key(vhost) {
                return Err(AmqpError::not_found(
                    40,
                    10,
                    format!("NOT_FOUND - vhost '{vhost}' not found"),
                ));
            }

            if opts.passive {
                state.check_conn_any_permission(conn_id, user, vhost, name, (40, 10))?;
                if !state.exchanges.contains_key(&(vhost.to_owned(), name.to_owned())) {
                    return Err(AmqpError::not_found(
                        40,
                        10,
                        format!("NOT_FOUND - no exchange '{name}' in vhost '{vhost}'"),
                    ));
                }
                return Ok(());
            }

            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                name,
                PermissionKind::Configure,
                (40, 10),
            )?;

            let Some(ex_type) = ExchangeType::parse(&opts.exchange_type) else {
                return Err(AmqpError::command_invalid(
                    40,
                    10,
                    format!(
                        "COMMAND_INVALID - unknown exchange type '{}'",
                        opts.exchange_type
                    ),
                ));
            };

            if ex_type == ExchangeType::ConsistentHash
                && !self.config.enable_consistent_hash_exchange
            {
                return Err(AmqpError::precondition_failed(
                    40,
                    10,
                    "PRECONDITION_FAILED - x-consistent-hash exchange is disabled",
                ));
            }
            if ex_type == ExchangeType::Random && !self.config.enable_random_exchange {
                return Err(AmqpError::precondition_failed(
                    40,
                    10,
                    "PRECONDITION_FAILED - x-random exchange is disabled",
                ));
            }
            if ex_type == ExchangeType::DelayedMessage {
                if !self.config.enable_delayed_exchange {
                    return Err(AmqpError::precondition_failed(
                        40,
                        10,
                        "PRECONDITION_FAILED - x-delayed-message exchange is disabled",
                    ));
                }
                let underlying = opts
                    .arguments
                    .get("x-delayed-type")
                    .and_then(FieldValue::as_str);
                match underlying.and_then(ExchangeType::parse) {
                    Some(
                        ExchangeType::Direct
                        | ExchangeType::Fanout
                        | ExchangeType::Topic
                        | ExchangeType::Headers,
                    ) => {}
                    Some(ExchangeType::ConsistentHash) => {
                        if !self.config.enable_consistent_hash_exchange {
                            return Err(AmqpError::precondition_failed(
                                40,
                                10,
                                "PRECONDITION_FAILED - x-consistent-hash exchange is disabled",
                            ));
                        }
                    }
                    Some(ExchangeType::Random) => {
                        if !self.config.enable_random_exchange {
                            return Err(AmqpError::precondition_failed(
                                40,
                                10,
                                "PRECONDITION_FAILED - x-random exchange is disabled",
                            ));
                        }
                    }
                    _ => {
                        return Err(AmqpError::precondition_failed(
                            40,
                            10,
                            "PRECONDITION_FAILED - x-delayed-message requires valid 'x-delayed-type' argument (direct|fanout|topic|headers|x-consistent-hash|x-random)",
                        ));
                    }
                }
            }

            if let Some(existing) = state.exchanges.get(&(vhost.to_owned(), name.to_owned())) {
                let m = &existing.meta;
                if m.exchange_type != ex_type
                    || m.durable != opts.durable
                    || m.auto_delete != opts.auto_delete
                    || m.internal != opts.internal
                    || m.arguments != opts.arguments
                {
                    return Err(AmqpError::precondition_failed(
                        40,
                        10,
                        format!(
                            "PRECONDITION_FAILED - inequivalent arg for exchange '{name}' in vhost '{vhost}'"
                        ),
                    ));
                }
                return Ok(());
            }

            if name.is_empty() || name.starts_with("amq.") {
                return Err(AmqpError::access_refused(
                    40,
                    10,
                    format!(
                        "ACCESS_REFUSED - exchange name '{name}' contains reserved prefix 'amq.'"
                    ),
                ));
            }

            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                name,
                PermissionKind::Configure,
                (40, 10),
            )?;

            let meta = ExchangeMeta {
                vhost: vhost.to_owned(),
                name: name.to_owned(),
                exchange_type: ex_type,
                durable: opts.durable,
                auto_delete: opts.auto_delete,
                internal: opts.internal,
                arguments: opts.arguments,
            };

            if meta.durable {
                let op = put_meta_op(key_exchange(vhost, name), &meta)?;
                self.kv.write_batch(&[op])?;
            }

            state.exchanges.insert(
                (vhost.to_owned(), name.to_owned()),
                ExchangeRuntime {
                    meta: meta.clone(),
                    had_source_bindings: false,
                },
            );
            meta
        };

        if replicate {
            self.emit_replication(RmqCommand::DeclareExchange(created_meta))?;
        }
        Ok(())
    }

    pub fn delete_exchange(
        &self,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        if_unused: bool,
    ) -> RmqResult<bool> {
        self.delete_exchange_inner(None, user, vhost, name, if_unused, true)
    }

    pub fn delete_exchange_for_conn(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        if_unused: bool,
    ) -> RmqResult<bool> {
        self.delete_exchange_inner(conn_id, user, vhost, name, if_unused, true)
    }

    fn delete_exchange_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        if_unused: bool,
        replicate: bool,
    ) -> RmqResult<bool> {
        let existed = {
            let mut state = self.state.lock();
            if name.is_empty() || is_builtin_exchange(name) {
                return Err(AmqpError::access_refused(
                    40,
                    20,
                    format!("ACCESS_REFUSED - cannot delete built-in exchange '{name}'"),
                ));
            }
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                name,
                PermissionKind::Configure,
                (40, 20),
            )?;

            if !state
                .exchanges
                .contains_key(&(vhost.to_owned(), name.to_owned()))
            {
                return Ok(false);
            }

            if if_unused {
                let has_bindings = state.bindings.values().any(|b| {
                    b.vhost == vhost
                        && (b.source == name
                            || (b.destination_type == BindingDestinationType::Exchange
                                && b.destination == name))
                });
                if has_bindings {
                    return Err(AmqpError::precondition_failed(
                        40,
                        20,
                        format!("PRECONDITION_FAILED - exchange '{name}' in vhost '{vhost}' in use"),
                    ));
                }
            }

            let ex = state
                .exchanges
                .remove(&(vhost.to_owned(), name.to_owned()));
            state.invalidate_consistent_hash_ring(vhost, name);
            let mut kv_ops = Vec::new();
            if ex.is_some_and(|e| e.meta.durable) {
                kv_ops.push(del_meta_op(key_exchange(vhost, name)));
            }

            // Purge any delayed messages targeting the deleted exchange.
            let delayed_keys: Vec<(u64, u64)> = state
                .delayed
                .iter()
                .filter(|(_, d)| d.vhost == vhost && d.exchange == name)
                .map(|(&k, _)| k)
                .collect();
            for dk in delayed_keys {
                if let Some(d) = state.delayed.remove(&dk)
                    && d.persisted_in_kv
                {
                    kv_ops.push(del_meta_op(key_delayed(d.deliver_at_ms, d.id)));
                }
            }

            let to_remove: Vec<_> = state
                .bindings
                .iter()
                .filter(|(_, b)| {
                    b.vhost == vhost
                        && (b.source == name
                            || (b.destination_type == BindingDestinationType::Exchange
                                && b.destination == name))
                })
                .map(|(k, _)| k.clone())
                .collect();
            let mut upstream_sources = HashSet::new();
            for bk in to_remove {
                if let Some(b) = state.bindings.remove(&bk) {
                    if b.destination_type == BindingDestinationType::Exchange
                        && b.destination == name
                        && b.source != name
                    {
                        upstream_sources.insert(b.source.clone());
                    }
                    kv_ops.push(del_meta_op(key_binding(
                        &b.vhost,
                        &b.source,
                        b.destination_type,
                        &b.destination,
                        &b.properties_key,
                    )));
                }
            }

            for src_ex in upstream_sources {
                state.invalidate_consistent_hash_ring(vhost, &src_ex);
                maybe_auto_delete_exchange(&mut state, vhost, &src_ex, &mut kv_ops);
            }

            if !kv_ops.is_empty() {
                self.kv.write_batch(&kv_ops)?;
            }
            true
        };
        if replicate && existed {
            self.emit_replication(RmqCommand::DeleteExchange {
                vhost: vhost.to_owned(),
                name: name.to_owned(),
            })?;
        }
        Ok(existed)
    }

    // =========================================================================
    // Queues
    // =========================================================================

    pub fn list_queues(&self, vhost: Option<&str>) -> Vec<QueueStatsSnapshot> {
        let state = self.state.lock();
        let streams = self.streams.read();
        state
            .queues
            .values()
            .filter(|q| vhost.is_none_or(|v| q.meta.vhost == v))
            .map(|q| {
                let sinfo = if q.meta.queue_type == QueueType::Stream {
                    streams
                        .get(&(q.meta.vhost.clone(), q.meta.name.clone()))
                        .map(|s| s.info())
                } else {
                    None
                };
                queue_stats_snapshot(q, sinfo.as_ref())
            })
            .collect()
    }

    pub fn get_queue_stats(&self, vhost: &str, name: &str) -> Option<QueueStatsSnapshot> {
        let state = self.state.lock();
        let q = state.queues.get(&(vhost.to_owned(), name.to_owned()))?;
        let sinfo = if q.meta.queue_type == QueueType::Stream {
            self.streams
                .read()
                .get(&(vhost.to_owned(), name.to_owned()))
                .map(|s| s.info())
        } else {
            None
        };
        Some(queue_stats_snapshot(q, sinfo.as_ref()))
    }

    pub fn declare_queue(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        opts: QueueDeclareOptions,
    ) -> RmqResult<QueueDeclareResult> {
        self.declare_queue_inner(conn_id, user, vhost, name, opts, true)
    }

    fn declare_queue_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        opts: QueueDeclareOptions,
        replicate: bool,
    ) -> RmqResult<QueueDeclareResult> {
        validate_no_nul("vhost name", vhost, 50, 10)?;
        validate_no_nul("queue name", name, 50, 10)?;
        let (result, created_meta) = {
            let mut state = self.state.lock();
            if !state.vhosts.contains_key(vhost) {
                return Err(AmqpError::not_found(
                    50,
                    10,
                    format!("NOT_FOUND - vhost '{vhost}' not found"),
                ));
            }

            let queue_name = if name.is_empty() {
                format!("amq.gen-{}", Uuid::new_v4().simple())
            } else {
                name.to_owned()
            };

            if opts.passive {
                state.check_conn_any_permission(conn_id, user, vhost, &queue_name, (50, 10))?;
                let Some(q) = state
                    .queues
                    .get(&(vhost.to_owned(), queue_name.clone()))
                else {
                    return Err(AmqpError::not_found(
                        50,
                        10,
                        format!("NOT_FOUND - no queue '{queue_name}' in vhost '{vhost}'"),
                    ));
                };
                if q.meta.exclusive && q.meta.owner_connection_id != conn_id {
                    return Err(AmqpError::resource_locked(
                        50,
                        10,
                        format!(
                            "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{queue_name}'"
                        ),
                    ));
                }
                let msg_count = if q.meta.queue_type == QueueType::Stream {
                    self.streams
                        .read()
                        .get(&(vhost.to_owned(), queue_name.clone()))
                        .map(|s| s.next_offset().saturating_sub(s.first_offset()) as u32)
                        .unwrap_or(0)
                } else {
                    q.store.len() as u32
                };
                return Ok(QueueDeclareResult {
                    queue: queue_name,
                    message_count: msg_count,
                    consumer_count: q.consumers.len() as u32,
                });
            }

            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                &queue_name,
                PermissionKind::Configure,
                (50, 10),
            )?;

            // Validate queue arguments (honoring vhost default_queue_type when x-queue-type is omitted).
            let default_qt = state
                .vhosts
                .get(vhost)
                .map(|vh| vh.default_queue_type.as_str())
                .unwrap_or("");
            let queue_type = validate_queue_arguments(&opts, default_qt)?;

            if let Some(existing) = state
                .queues
                .get_mut(&(vhost.to_owned(), queue_name.clone()))
            {
                if existing.meta.exclusive && existing.meta.owner_connection_id != conn_id {
                    return Err(AmqpError::resource_locked(
                        50,
                        10,
                        format!(
                            "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{queue_name}'"
                        ),
                    ));
                }
                let m = &existing.meta;
                if m.durable != opts.durable
                    || m.exclusive != opts.exclusive
                    || m.auto_delete != opts.auto_delete
                    || m.arguments != opts.arguments
                {
                    return Err(AmqpError::precondition_failed(
                        50,
                        10,
                        format!(
                            "PRECONDITION_FAILED - inequivalent arg for queue '{queue_name}' in vhost '{vhost}'"
                        ),
                    ));
                }
                existing.touch();
                let msg_count = if existing.meta.queue_type == QueueType::Stream {
                    self.streams
                        .read()
                        .get(&(vhost.to_owned(), queue_name.clone()))
                        .map(|s| s.next_offset().saturating_sub(s.first_offset()) as u32)
                        .unwrap_or(0)
                } else {
                    existing.store.len() as u32
                };
                return Ok(QueueDeclareResult {
                    queue: queue_name,
                    message_count: msg_count,
                    consumer_count: existing.consumers.len() as u32,
                });
            }

            // Allow replicated server-generated `amq.gen-*` names when replaying Multi-Raft
            // commands on followers (`replicate == false`), while rejecting client-declared `amq.*`.
            if replicate && !name.is_empty() && name.starts_with("amq.") {
                return Err(AmqpError::access_refused(
                    50,
                    10,
                    format!("ACCESS_REFUSED - queue name '{name}' contains reserved prefix 'amq.'"),
                ));
            }

            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                &queue_name,
                PermissionKind::Configure,
                (50, 10),
            )?;

            let meta = QueueMeta {
                vhost: vhost.to_owned(),
                name: queue_name.clone(),
                durable: opts.durable,
                exclusive: opts.exclusive,
                auto_delete: opts.auto_delete,
                arguments: opts.arguments,
                owner_connection_id: if opts.exclusive { conn_id } else { None },
                queue_type,
            };

            if meta.durable && !meta.exclusive {
                let op = put_meta_op(key_queue(vhost, &queue_name), &meta)?;
                self.kv.write_batch(&[op])?;
            }

            if queue_type == QueueType::Stream {
                let slog = StreamQueueLog::open(
                    &self.streams_dir,
                    vhost,
                    &queue_name,
                    self.storage_log_cfg.clone(),
                )?;
                self.streams
                    .write()
                    .insert((vhost.to_owned(), queue_name.clone()), Arc::new(slog));
            }

            if meta.exclusive
                && let Some(cid) = conn_id
                && let Some(conn) = state.connections.get_mut(&cid)
            {
                conn.exclusive_queues
                    .push((vhost.to_owned(), queue_name.clone()));
            }

            state.queues.insert(
                (vhost.to_owned(), queue_name.clone()),
                QueueRuntime::new(meta.clone()),
            );

            (
                QueueDeclareResult {
                    queue: queue_name,
                    message_count: 0,
                    consumer_count: 0,
                },
                meta,
            )
        };

        if replicate {
            self.emit_replication(RmqCommand::DeclareQueue(created_meta))?;
        }
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn delete_queue(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        if_unused: bool,
        if_empty: bool,
        require_exists: bool,
    ) -> RmqResult<u32> {
        self.delete_queue_inner(
            conn_id,
            user,
            vhost,
            name,
            if_unused,
            if_empty,
            require_exists,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn delete_queue_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        if_unused: bool,
        if_empty: bool,
        require_exists: bool,
        replicate: bool,
    ) -> RmqResult<u32> {
        let mut events = Vec::new();
        let (purged, repl_cmds) = {
            let mut state = self.state.lock();
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                name,
                PermissionKind::Configure,
                (50, 40),
            )?;
            if let Some(q) = state.queues.get(&(vhost.to_owned(), name.to_owned())) {
                if q.meta.exclusive && q.meta.owner_connection_id != conn_id {
                    return Err(AmqpError::resource_locked(
                        50,
                        40,
                        format!("RESOURCE_LOCKED - cannot delete exclusive queue '{name}'"),
                    ));
                }
            } else if require_exists {
                return Err(AmqpError::not_found(
                    50,
                    40,
                    format!("NOT_FOUND - no queue '{name}' in vhost '{vhost}'"),
                ));
            } else {
                return Ok(0);
            }

            let count = self.delete_queue_locked(
                &mut state,
                vhost,
                name,
                if_unused,
                if_empty,
                replicate,
                &mut events,
            )?;
            let cmds = std::mem::take(&mut state.pending_replicated_cmds);
            (count, cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(purged)
    }

    #[allow(clippy::too_many_arguments)]
    fn delete_queue_locked(
        &self,
        state: &mut BrokerState,
        vhost: &str,
        name: &str,
        if_unused: bool,
        if_empty: bool,
        replicate: bool,
        events: &mut Vec<OutboundEvent>,
    ) -> RmqResult<u32> {
        let Some(q) = state.queues.get(&(vhost.to_owned(), name.to_owned())) else {
            return Ok(0);
        };
        if if_unused && !q.consumers.is_empty() {
            return Err(AmqpError::precondition_failed(
                50,
                40,
                format!("PRECONDITION_FAILED - queue '{name}' in vhost '{vhost}' in use"),
            ));
        }
        let is_non_empty = if q.meta.queue_type == QueueType::Stream {
            self.streams
                .read()
                .get(&(vhost.to_owned(), name.to_owned()))
                .is_some_and(|slog| slog.next_offset() > slog.first_offset())
        } else {
            !q.store.is_empty()
        };
        if if_empty && is_non_empty {
            return Err(AmqpError::precondition_failed(
                50,
                40,
                format!("PRECONDITION_FAILED - queue '{name}' in vhost '{vhost}' not empty"),
            ));
        }

        let Some(q) = state.queues.remove(&(vhost.to_owned(), name.to_owned())) else {
            return Ok(0);
        };
        if q.meta.exclusive
            && let Some(owner_id) = q.meta.owner_connection_id
            && let Some(owner_conn) = state.connections.get_mut(&owner_id)
        {
            owner_conn
                .exclusive_queues
                .retain(|(v, n)| !(v == vhost && n == name));
        }
        let msg_count = if q.meta.queue_type == QueueType::Stream {
            self.streams
                .read()
                .get(&(vhost.to_owned(), name.to_owned()))
                .map(|slog| {
                    slog.next_offset()
                        .saturating_sub(slog.first_offset())
                        .min(u64::from(u32::MAX)) as u32
                })
                .unwrap_or(0)
        } else {
            q.store.len() as u32
        };

        // Notify active consumers that the queue was deleted.
        for c in &q.consumers {
            if let Some(ch) = state.channels.get_mut(&(c.connection_id, c.channel_id)) {
                ch.consumers.remove(&c.consumer_tag);
                if ch.direct_reply_queue.as_deref() == Some(name) {
                    ch.direct_reply_queue = None;
                }
                events.push((
                    ch.event_tx.clone(),
                    (
                        ch.channel_id,
                        ch.generation,
                        ChannelEvent::ConsumerCancelled {
                            consumer_tag: c.consumer_tag.clone(),
                        },
                    ),
                ));
            }
        }

        let mut kv_ops = Vec::new();
        if q.meta.durable {
            kv_ops.push(del_meta_op(key_queue(vhost, name)));
            let prefix = key_qmsg_prefix(vhost, name);
            for (k, _) in self
                .kv
                .scan_prefix(KvNamespace::RabbitMqQueueState, &prefix)?
            {
                kv_ops.push(KvBatchOp::Delete {
                    namespace: KvNamespace::RabbitMqQueueState,
                    key: k,
                });
            }
        }
        if q.meta.queue_type == QueueType::Stream {
            for prefix in [
                key_stream_offset_prefix(vhost, name),
                key_stream_pub_seq_prefix(vhost, name),
            ] {
                for (k, _) in self
                    .kv
                    .scan_prefix(KvNamespace::RabbitMqQueueState, &prefix)?
                {
                    kv_ops.push(KvBatchOp::Delete {
                        namespace: KvNamespace::RabbitMqQueueState,
                        key: k,
                    });
                }
            }
            if let Some(slog) = self
                .streams
                .write()
                .remove(&(vhost.to_owned(), name.to_owned()))
            {
                // Stage tombstone & mark deleted so concurrent appends fail and directory cleanup
                // runs strictly after the final Arc<StreamQueueLog> reference drops.
                let retired = stage_stream_log_tombstone(&self.streams_dir, slog);
                spawn_stream_tombstone_cleanup(vec![retired]);
            }
        }

        // Remove bindings pointing to this queue and check auto_delete source exchanges.
        let binding_keys: Vec<_> = state
            .bindings
            .iter()
            .filter(|(_, b)| {
                b.vhost == vhost
                    && b.destination_type == BindingDestinationType::Queue
                    && b.destination == name
            })
            .map(|(k, _)| k.clone())
            .collect();
        let mut source_exchanges = HashSet::new();
        for bk in binding_keys {
            if let Some(b) = state.bindings.remove(&bk) {
                source_exchanges.insert(b.source.clone());
                kv_ops.push(del_meta_op(key_binding(
                    &b.vhost,
                    &b.source,
                    b.destination_type,
                    &b.destination,
                    &b.properties_key,
                )));
            }
        }

        for src_ex in source_exchanges {
            state.invalidate_consistent_hash_ring(vhost, &src_ex);
            maybe_auto_delete_exchange(state, vhost, &src_ex, &mut kv_ops);
        }

        if !kv_ops.is_empty() {
            self.kv.write_batch(&kv_ops)?;
        }
        if replicate && self.has_replication_hook() {
            state.pending_replicated_cmds.push(RmqCommand::DeleteQueue {
                vhost: vhost.to_owned(),
                name: name.to_owned(),
            });
        }
        Ok(msg_count)
    }

    pub fn purge_queue(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
    ) -> RmqResult<u32> {
        self.purge_queue_inner(conn_id, user, vhost, name, true)
    }

    fn purge_queue_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        name: &str,
        replicate: bool,
    ) -> RmqResult<u32> {
        let count = {
            let mut state = self.state.lock();
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                name,
                PermissionKind::Read,
                (50, 30),
            )?;
            let Some(q) = state.queues.get_mut(&(vhost.to_owned(), name.to_owned())) else {
                return Err(AmqpError::not_found(
                    50,
                    30,
                    format!("NOT_FOUND - no queue '{name}' in vhost '{vhost}'"),
                ));
            };
            if q.meta.exclusive && q.meta.owner_connection_id != conn_id {
                return Err(AmqpError::resource_locked(
                    50,
                    30,
                    format!("RESOURCE_LOCKED - cannot purge exclusive queue '{name}'"),
                ));
            }
            if q.meta.queue_type == QueueType::Stream {
                return Err(AmqpError::precondition_failed(
                    50,
                    30,
                    format!("PRECONDITION_FAILED - cannot purge stream queue '{name}'"),
                ));
            }
            let drained = q.store.drain_all();
            let count = drained.len() as u32;
            let kv_ops: Vec<KvBatchOp> = drained
                .into_iter()
                .filter(|it| it.persisted_in_kv)
                .map(|it| del_qmsg_op(vhost, name, it.msg_id))
                .collect();
            if !kv_ops.is_empty() {
                self.kv.write_batch(&kv_ops)?;
            }
            q.touch();
            count
        };
        if replicate {
            self.emit_replication(RmqCommand::PurgeQueue {
                vhost: vhost.to_owned(),
                name: name.to_owned(),
            })?;
        }
        Ok(count)
    }

    // =========================================================================
    // Stream Queue Engine Public API (AMQP 0-9-1 + Stream Protocol Port 5552)
    // =========================================================================

    fn get_stream_log(
        &self,
        vhost: &str,
        queue: &str,
        class_id: u16,
        method_id: u16,
    ) -> RmqResult<Arc<StreamQueueLog>> {
        if let Some(s) = self
            .streams
            .read()
            .get(&(vhost.to_owned(), queue.to_owned()))
            .cloned()
        {
            return Ok(s);
        }
        let state = self.state.lock();
        match state.queues.get(&(vhost.to_owned(), queue.to_owned())) {
            Some(q) if q.meta.queue_type != QueueType::Stream => Err(
                AmqpError::precondition_failed(
                    class_id,
                    method_id,
                    format!("PRECONDITION_FAILED - queue '{queue}' in vhost '{vhost}' is not a stream queue"),
                ),
            ),
            _ => Err(AmqpError::not_found(
                class_id,
                method_id,
                format!("NOT_FOUND - no stream queue '{queue}' in vhost '{vhost}'"),
            )),
        }
    }

    pub async fn stream_append(
        &self,
        vhost: &str,
        queue: &str,
        properties: BasicProperties,
        body: Bytes,
    ) -> RmqResult<u64> {
        let stream = self.get_stream_log(vhost, queue, 60, 40)?;
        let offset = stream
            .append("", queue, &properties, &body)
            .await
            .map_err(|e| match e {
                RustMqError::Shutdown(msg) => AmqpError::not_found(60, 40, format!("NOT_FOUND - {msg}")),
                other => AmqpError::from(other),
            })?;

        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let still_live = !stream.is_deleted()
                && self
                    .streams
                    .read()
                    .get(&(vhost.to_owned(), queue.to_owned()))
                    .is_some_and(|cur| cur.instance_id() == stream.instance_id());
            if !still_live {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - stream queue '{queue}' in vhost '{vhost}' was deleted"),
                ));
            }
            if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) {
                q.messages_published += 1;
                q.touch();
            }
            self.dispatch_stream_queue_locked(&mut state, vhost, queue, &stream, &mut events);
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        if self.has_replication_hook() {
            self.emit_replication(RmqCommand::Enqueue {
                vhost: vhost.to_owned(),
                queue: queue.to_owned(),
                exchange: String::new(),
                routing_key: queue.to_owned(),
                properties: Box::new(properties),
                body: body.to_vec(),
                message_id: None,
                expire_at_ms: None,
            })?;
        }
        Ok(offset)
    }

    /// Appends a batch of messages to a stream queue in a single coalesced log/index write
    /// and a single broker dispatch pass, returning the first assigned offset.
    pub async fn stream_append_batch(
        &self,
        vhost: &str,
        queue: &str,
        entries: &[(BasicProperties, Bytes)],
    ) -> RmqResult<u64> {
        if entries.is_empty() {
            let stream = self.get_stream_log(vhost, queue, 60, 40)?;
            return Ok(stream.next_offset());
        }
        let stream = self.get_stream_log(vhost, queue, 60, 40)?;
        let first_offset = stream
            .append_batch("", queue, entries)
            .await
            .map_err(|e| match e {
                RustMqError::Shutdown(msg) => {
                    AmqpError::not_found(60, 40, format!("NOT_FOUND - {msg}"))
                }
                other => AmqpError::from(other),
            })?;

        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let still_live = !stream.is_deleted()
                && self
                    .streams
                    .read()
                    .get(&(vhost.to_owned(), queue.to_owned()))
                    .is_some_and(|cur| cur.instance_id() == stream.instance_id());
            if !still_live {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - stream queue '{queue}' in vhost '{vhost}' was deleted"),
                ));
            }
            if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) {
                q.messages_published += entries.len() as u64;
                q.touch();
            }
            self.dispatch_stream_queue_locked(&mut state, vhost, queue, &stream, &mut events);
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        if self.has_replication_hook() {
            for (properties, body) in entries {
                self.emit_replication(RmqCommand::Enqueue {
                    vhost: vhost.to_owned(),
                    queue: queue.to_owned(),
                    exchange: String::new(),
                    routing_key: queue.to_owned(),
                    properties: Box::new(properties.clone()),
                    body: body.to_vec(),
                    message_id: None,
                    expire_at_ms: None,
                })?;
            }
        }
        Ok(first_offset)
    }

    /// Atomically deduplicates a batch of named stream publisher entries in one dedup lock,
    /// one `append_batch`, and one KV sequence commit.
    pub async fn stream_append_dedup_batch(
        &self,
        vhost: &str,
        queue: &str,
        publisher_ref: &str,
        items: &[(u64, BasicProperties, Vec<Bytes>)],
    ) -> RmqResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        validate_no_nul("vhost name", vhost, 60, 40)?;
        validate_no_nul("stream name", queue, 60, 40)?;
        validate_no_nul("publisher reference", publisher_ref, 60, 40)?;
        let stream = self.get_stream_log(vhost, queue, 60, 40)?;
        let _dedup_guard = stream.pub_dedup_lock().lock().await;

        let key = key_stream_pub_seq(vhost, queue, publisher_ref);
        let prev_seq = {
            let _state = self.state.lock();
            let still_live_pre = !stream.is_deleted()
                && self
                    .streams
                    .read()
                    .get(&(vhost.to_owned(), queue.to_owned()))
                    .is_some_and(|cur| cur.instance_id() == stream.instance_id());
            if !still_live_pre {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - stream queue '{queue}' in vhost '{vhost}' was deleted"),
                ));
            }
            self.kv
                .get(KvNamespace::RabbitMqQueueState, &key)?
                .filter(|raw| raw.len() == 8)
                .map(|raw| {
                    u64::from_be_bytes([
                        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
                    ])
                })
        };

        let mut high_seq = prev_seq;
        let mut to_append: Vec<(BasicProperties, Bytes)> = Vec::new();
        for (pub_id, props, bodies) in items {
            if high_seq.is_some_and(|prev| *pub_id <= prev) {
                continue;
            }
            for body in bodies {
                to_append.push((props.clone(), body.clone()));
            }
            high_seq = Some(high_seq.map_or(*pub_id, |p| p.max(*pub_id)));
        }

        if to_append.is_empty() && high_seq == prev_seq {
            return Ok(());
        }

        if !to_append.is_empty() {
            stream
                .append_batch("", queue, &to_append)
                .await
                .map_err(|e| match e {
                    RustMqError::Shutdown(msg) => {
                        AmqpError::not_found(60, 40, format!("NOT_FOUND - {msg}"))
                    }
                    other => AmqpError::from(other),
                })?;
        }

        let next_seq = high_seq.expect("high_seq advanced");
        let mut events = Vec::new();
        let (kv_receipt, repl_cmds) = {
            let mut state = self.state.lock();
            let still_live = !stream.is_deleted()
                && self
                    .streams
                    .read()
                    .get(&(vhost.to_owned(), queue.to_owned()))
                    .is_some_and(|cur| cur.instance_id() == stream.instance_id());
            if !still_live {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - stream queue '{queue}' in vhost '{vhost}' was deleted"),
                ));
            }
            let receipt = self.kv.enqueue_batch(vec![KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqQueueState,
                key,
                value: next_seq.to_be_bytes().to_vec(),
            }])?;
            if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) {
                q.messages_published += to_append.len() as u64;
                q.touch();
            }
            self.dispatch_stream_queue_locked(&mut state, vhost, queue, &stream, &mut events);
            (receipt, std::mem::take(&mut state.pending_replicated_cmds))
        };
        kv_receipt.wait().await?;
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        if self.has_replication_hook() {
            for (props, body) in &to_append {
                self.emit_replication(RmqCommand::Enqueue {
                    vhost: vhost.to_owned(),
                    queue: queue.to_owned(),
                    exchange: String::new(),
                    routing_key: queue.to_owned(),
                    properties: Box::new(props.clone()),
                    body: body.to_vec(),
                    message_id: None,
                    expire_at_ms: None,
                })?;
            }
        }
        Ok(())
    }

    pub fn stream_read_batch(
        &self,
        vhost: &str,
        queue: &str,
        start_offset: u64,
        max_count: usize,
    ) -> RmqResult<Vec<StreamEntry>> {
        let stream = self.get_stream_log(vhost, queue, 60, 70)?;
        Ok(stream.read_batch(start_offset, max_count)?)
    }

    pub fn stream_resolve_offset(
        &self,
        vhost: &str,
        queue: &str,
        spec: StreamOffsetSpec,
    ) -> RmqResult<u64> {
        let stream = self.get_stream_log(vhost, queue, 60, 20)?;
        Ok(stream.resolve_offset(spec)?)
    }

    pub fn stream_store_offset(
        &self,
        vhost: &str,
        queue: &str,
        reference: &str,
        offset: u64,
    ) -> RmqResult<()> {
        validate_no_nul("vhost name", vhost, 60, 80)?;
        validate_no_nul("stream name", queue, 60, 80)?;
        validate_no_nul("stream offset reference", reference, 60, 80)?;
        let _ = self.get_stream_log(vhost, queue, 60, 80)?;
        let key = key_stream_offset(vhost, queue, reference);
        self.kv
            .put(KvNamespace::RabbitMqQueueState, &key, &offset.to_be_bytes())?;
        Ok(())
    }

    pub fn stream_query_offset(
        &self,
        vhost: &str,
        queue: &str,
        reference: &str,
    ) -> RmqResult<Option<u64>> {
        validate_no_nul("vhost name", vhost, 60, 80)?;
        validate_no_nul("stream name", queue, 60, 80)?;
        validate_no_nul("stream offset reference", reference, 60, 80)?;
        let _ = self.get_stream_log(vhost, queue, 60, 80)?;
        let key = key_stream_offset(vhost, queue, reference);
        let Some(raw) = self.kv.get(KvNamespace::RabbitMqQueueState, &key)? else {
            return Ok(None);
        };
        if raw.len() != 8 {
            return Ok(None);
        }
        let offset = u64::from_be_bytes([
            raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
        ]);
        Ok(Some(offset))
    }

    pub fn stream_store_publisher_seq(
        &self,
        vhost: &str,
        queue: &str,
        publisher_ref: &str,
        seq: u64,
    ) -> RmqResult<()> {
        validate_no_nul("vhost name", vhost, 60, 80)?;
        validate_no_nul("stream name", queue, 60, 80)?;
        validate_no_nul("publisher reference", publisher_ref, 60, 80)?;
        let _ = self.get_stream_log(vhost, queue, 60, 80)?;
        let key = key_stream_pub_seq(vhost, queue, publisher_ref);
        self.kv
            .put(KvNamespace::RabbitMqQueueState, &key, &seq.to_be_bytes())?;
        Ok(())
    }

    pub fn stream_query_publisher_seq(
        &self,
        vhost: &str,
        queue: &str,
        publisher_ref: &str,
    ) -> RmqResult<Option<u64>> {
        validate_no_nul("vhost name", vhost, 60, 80)?;
        validate_no_nul("stream name", queue, 60, 80)?;
        validate_no_nul("publisher reference", publisher_ref, 60, 80)?;
        let _ = self.get_stream_log(vhost, queue, 60, 80)?;
        let key = key_stream_pub_seq(vhost, queue, publisher_ref);
        let Some(raw) = self.kv.get(KvNamespace::RabbitMqQueueState, &key)? else {
            return Ok(None);
        };
        if raw.len() != 8 {
            return Ok(None);
        }
        let seq = u64::from_be_bytes([
            raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
        ]);
        Ok(Some(seq))
    }

    /// Atomically deduplicates a named stream publisher entry (or sub-entry batch) by
    /// `publishing_id`, appends all payloads if unseen, and monotonically persists `last_seq`
    /// under the stream's per-stream dedup lock. Returns `Ok(true)` if newly appended, `Ok(false)`
    /// if deduplicated (`publishing_id <= last_seq`), or `Err` if append or KV commit fails.
    pub async fn stream_append_dedup(
        &self,
        vhost: &str,
        queue: &str,
        publisher_ref: &str,
        publishing_id: u64,
        properties: BasicProperties,
        entries: &[Bytes],
    ) -> RmqResult<bool> {
        validate_no_nul("vhost name", vhost, 60, 40)?;
        validate_no_nul("stream name", queue, 60, 40)?;
        validate_no_nul("publisher reference", publisher_ref, 60, 40)?;
        let stream = self.get_stream_log(vhost, queue, 60, 40)?;
        let _dedup_guard = stream.pub_dedup_lock().lock().await;

        let key = key_stream_pub_seq(vhost, queue, publisher_ref);
        // Read persisted sequence AND verify this stream instance is still live under `self.state`
        // so a concurrent delete-and-recreate cannot interleave between the liveness check and the
        // KV read (which would let a stale instance observe the new stream's sequence and falsely
        // confirm `Ok(false)`).
        let prev_seq = {
            let _state = self.state.lock();
            let still_live_pre = !stream.is_deleted()
                && self
                    .streams
                    .read()
                    .get(&(vhost.to_owned(), queue.to_owned()))
                    .is_some_and(|cur| cur.instance_id() == stream.instance_id());
            if !still_live_pre {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - stream queue '{queue}' in vhost '{vhost}' was deleted"),
                ));
            }
            self.kv
                .get(KvNamespace::RabbitMqQueueState, &key)?
                .filter(|raw| raw.len() == 8)
                .map(|raw| {
                    u64::from_be_bytes([
                        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
                    ])
                })
        };
        if prev_seq.is_some_and(|prev| publishing_id <= prev) {
            return Ok(false);
        }

        for body in entries {
            stream
                .append("", queue, &properties, body)
                .await
                .map_err(|e| match e {
                    RustMqError::Shutdown(msg) => {
                        AmqpError::not_found(60, 40, format!("NOT_FOUND - {msg}"))
                    }
                    other => AmqpError::from(other),
                })?;
        }

        let next_seq = prev_seq.map_or(publishing_id, |prev| prev.max(publishing_id));

        let mut events = Vec::new();
        let (kv_receipt, repl_cmds) = {
            let mut state = self.state.lock();
            let still_live = !stream.is_deleted()
                && self
                    .streams
                    .read()
                    .get(&(vhost.to_owned(), queue.to_owned()))
                    .is_some_and(|cur| cur.instance_id() == stream.instance_id());
            if !still_live {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - stream queue '{queue}' in vhost '{vhost}' was deleted"),
                ));
            }
            let receipt = self.kv.enqueue_batch(vec![KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqQueueState,
                key,
                value: next_seq.to_be_bytes().to_vec(),
            }])?;
            if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) {
                q.messages_published += entries.len() as u64;
                q.touch();
            }
            self.dispatch_stream_queue_locked(&mut state, vhost, queue, &stream, &mut events);
            (receipt, std::mem::take(&mut state.pending_replicated_cmds))
        };
        kv_receipt.wait().await?;
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        if self.has_replication_hook() {
            for body in entries {
                self.emit_replication(RmqCommand::Enqueue {
                    vhost: vhost.to_owned(),
                    queue: queue.to_owned(),
                    exchange: String::new(),
                    routing_key: queue.to_owned(),
                    properties: Box::new(properties.clone()),
                    body: body.to_vec(),
                    message_id: None,
                    expire_at_ms: None,
                })?;
            }
        }
        Ok(true)
    }

    pub fn stream_subscribe_notify(&self, vhost: &str, queue: &str) -> RmqResult<Arc<Notify>> {
        let stream = self.get_stream_log(vhost, queue, 60, 20)?;
        Ok(stream.notify_handle())
    }

    /// Atomically resolves `spec` and returns `(resolved_offset, notify, instance_id)` from the
    /// exact same `Arc<StreamQueueLog>` instance, preventing subscribe-time delete-and-recreate races.
    pub fn stream_subscribe_snapshot(
        &self,
        vhost: &str,
        queue: &str,
        spec: StreamOffsetSpec,
    ) -> RmqResult<(u64, Arc<Notify>, u64)> {
        let stream = self.get_stream_log(vhost, queue, 60, 20)?;
        let offset = stream.resolve_offset(spec)?;
        Ok((offset, stream.notify_handle(), stream.instance_id()))
    }

    /// Returns the monotonic instance ID of the currently live `StreamQueueLog` for `(vhost, queue)`,
    /// allowing subscribers to detect delete-and-recreate races reliably.
    pub fn stream_instance_id(&self, vhost: &str, queue: &str) -> Option<u64> {
        self.streams
            .read()
            .get(&(vhost.to_owned(), queue.to_owned()))
            .map(|s| s.instance_id())
    }

    pub fn stream_info(&self, vhost: &str, queue: &str) -> RmqResult<StreamInfo> {
        let stream = self.get_stream_log(vhost, queue, 50, 10)?;
        Ok(stream.info())
    }

    // =========================================================================
    // Bindings (Queue-to-Exchange & Exchange-to-Exchange)
    // =========================================================================

    pub fn list_explicit_bindings(&self, vhost: Option<&str>) -> Vec<BindingMeta> {
        self.state
            .lock()
            .bindings
            .values()
            .filter(|b| vhost.is_none_or(|v| b.vhost == v))
            .cloned()
            .collect()
    }

    pub fn delete_binding_by_props_key(
        &self,
        user: Option<&str>,
        vhost: &str,
        source: &str,
        dest_type: BindingDestinationType,
        destination: &str,
        properties_key: &str,
    ) -> RmqResult<bool> {
        if source.is_empty() {
            return Err(AmqpError::access_refused(
                50,
                50,
                "ACCESS_REFUSED - operation not permitted on the default exchange",
            ));
        }
        let removed = {
            let mut state = self.state.lock();
            state.check_permission(user, vhost, destination, PermissionKind::Write, 50, 50)?;
            state.check_permission(user, vhost, source, PermissionKind::Read, 50, 50)?;

            if dest_type == BindingDestinationType::Queue
                && let Some(q) = state.queues.get(&(vhost.to_owned(), destination.to_owned()))
                && q.meta.exclusive
                && q.meta.owner_connection_id.is_some()
            {
                return Err(AmqpError::resource_locked(
                    50,
                    50,
                    format!("RESOURCE_LOCKED - cannot unbind exclusive queue '{destination}'"),
                ));
            }

            let key = (
                vhost.to_owned(),
                source.to_owned(),
                dest_type,
                destination.to_owned(),
                properties_key.to_owned(),
            );
            let Some(binding) = state.bindings.remove(&key) else {
                return Ok(false);
            };
            state.invalidate_consistent_hash_ring(vhost, source);
            let mut kv_ops = vec![del_meta_op(key_binding(
                vhost,
                source,
                dest_type,
                destination,
                properties_key,
            ))];
            maybe_auto_delete_exchange(&mut state, vhost, source, &mut kv_ops);
            if !kv_ops.is_empty() {
                self.kv.write_batch(&kv_ops)?;
            }
            binding
        };

        self.emit_replication(RmqCommand::Unbind {
            vhost: removed.vhost,
            source: removed.source,
            destination: removed.destination,
            destination_type: removed.destination_type,
            routing_key: removed.routing_key,
            arguments: removed.arguments,
        })?;
        Ok(true)
    }

    pub fn list_bindings(&self, vhost: Option<&str>) -> Vec<BindingMeta> {
        let state = self.state.lock();
        let mut out: Vec<BindingMeta> = state
            .bindings
            .values()
            .filter(|b| vhost.is_none_or(|v| b.vhost == v))
            .cloned()
            .collect();

        // Include implicit default-exchange "" bindings for every queue per RabbitMQ API.
        for q in state.queues.values() {
            if vhost.is_none_or(|v| q.meta.vhost == v) {
                out.push(BindingMeta {
                    vhost: q.meta.vhost.clone(),
                    source: String::new(),
                    destination: q.meta.name.clone(),
                    destination_type: BindingDestinationType::Queue,
                    routing_key: q.meta.name.clone(),
                    arguments: FieldTable::new(),
                    properties_key: compute_properties_key(&q.meta.name, &FieldTable::new()),
                });
            }
        }
        out
    }

    pub fn list_queue_bindings(&self, vhost: &str, queue: &str) -> Vec<BindingMeta> {
        self.list_bindings(Some(vhost))
            .into_iter()
            .filter(|b| {
                b.destination_type == BindingDestinationType::Queue && b.destination == queue
            })
            .collect()
    }

    pub fn list_exchange_source_bindings(&self, vhost: &str, exchange: &str) -> Vec<BindingMeta> {
        self.list_bindings(Some(vhost))
            .into_iter()
            .filter(|b| b.source == exchange)
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_queue(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: FieldTable,
    ) -> RmqResult<()> {
        self.bind_queue_inner(conn_id, user, vhost, queue, exchange, routing_key, arguments, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_queue_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: FieldTable,
        replicate: bool,
    ) -> RmqResult<()> {
        validate_no_nul("routing key", routing_key, 50, 20)?;
        if exchange.is_empty() {
            return Err(AmqpError::access_refused(
                50,
                20,
                "ACCESS_REFUSED - operation not permitted on the default exchange",
            ));
        }

        let binding = {
            let mut state = self.state.lock();
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                queue,
                PermissionKind::Write,
                (50, 20),
            )?;
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                exchange,
                PermissionKind::Read,
                (50, 20),
            )?;

            let ex_durable = {
                let Some(ex) = state
                    .exchanges
                    .get(&(vhost.to_owned(), exchange.to_owned()))
                else {
                    return Err(AmqpError::not_found(
                        50,
                        20,
                        format!("NOT_FOUND - no exchange '{exchange}' in vhost '{vhost}'"),
                    ));
                };
                ex.meta.durable
            };

            let q_durable = {
                let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) else {
                    return Err(AmqpError::not_found(
                        50,
                        20,
                        format!("NOT_FOUND - no queue '{queue}' in vhost '{vhost}'"),
                    ));
                };
                if q.meta.exclusive && q.meta.owner_connection_id != conn_id {
                    return Err(AmqpError::resource_locked(
                        50,
                        20,
                        format!("RESOURCE_LOCKED - cannot bind exclusive queue '{queue}'"),
                    ));
                }
                q.touch();
                q.meta.durable && !q.meta.exclusive
            };

            let props_key = compute_properties_key(routing_key, &arguments);
            let meta = BindingMeta {
                vhost: vhost.to_owned(),
                source: exchange.to_owned(),
                destination: queue.to_owned(),
                destination_type: BindingDestinationType::Queue,
                routing_key: routing_key.to_owned(),
                arguments,
                properties_key: props_key.clone(),
            };

            if ex_durable && q_durable {
                let op = put_meta_op(
                    key_binding(
                        vhost,
                        exchange,
                        BindingDestinationType::Queue,
                        queue,
                        &props_key,
                    ),
                    &meta,
                )?;
                self.kv.write_batch(&[op])?;
            }

            if let Some(ex) = state
                .exchanges
                .get_mut(&(vhost.to_owned(), exchange.to_owned()))
            {
                ex.had_source_bindings = true;
            }
            state.invalidate_consistent_hash_ring(vhost, exchange);
            state.bindings.insert(
                (
                    vhost.to_owned(),
                    exchange.to_owned(),
                    BindingDestinationType::Queue,
                    queue.to_owned(),
                    props_key,
                ),
                meta.clone(),
            );
            meta
        };

        if replicate {
            self.emit_replication(RmqCommand::Bind(binding))?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn unbind_queue(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: &FieldTable,
    ) -> RmqResult<()> {
        self.unbind_queue_inner(conn_id, user, vhost, queue, exchange, routing_key, arguments, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn unbind_queue_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: &FieldTable,
        replicate: bool,
    ) -> RmqResult<()> {
        validate_no_nul("routing key", routing_key, 50, 20)?;
        if exchange.is_empty() {
            return Err(AmqpError::access_refused(
                50,
                50,
                "ACCESS_REFUSED - operation not permitted on the default exchange",
            ));
        }
        {
            let mut state = self.state.lock();
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                queue,
                PermissionKind::Write,
                (50, 50),
            )?;
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                exchange,
                PermissionKind::Read,
                (50, 50),
            )?;

            if let Some(q) = state.queues.get(&(vhost.to_owned(), queue.to_owned()))
                && q.meta.exclusive
                && q.meta.owner_connection_id != conn_id
            {
                return Err(AmqpError::resource_locked(
                    50,
                    50,
                    format!("RESOURCE_LOCKED - cannot unbind exclusive queue '{queue}'"),
                ));
            }

            let props_key = compute_properties_key(routing_key, arguments);
            let mut kv_ops = Vec::new();
            if state
                .bindings
                .remove(&(
                    vhost.to_owned(),
                    exchange.to_owned(),
                    BindingDestinationType::Queue,
                    queue.to_owned(),
                    props_key.clone(),
                ))
                .is_some()
            {
                state.invalidate_consistent_hash_ring(vhost, exchange);
                kv_ops.push(del_meta_op(key_binding(
                    vhost,
                    exchange,
                    BindingDestinationType::Queue,
                    queue,
                    &props_key,
                )));
                maybe_auto_delete_exchange(&mut state, vhost, exchange, &mut kv_ops);
                if !kv_ops.is_empty() {
                    self.kv.write_batch(&kv_ops)?;
                }
            }
        }
        if replicate {
            self.emit_replication(RmqCommand::Unbind {
                vhost: vhost.to_owned(),
                source: exchange.to_owned(),
                destination: queue.to_owned(),
                destination_type: BindingDestinationType::Queue,
                routing_key: routing_key.to_owned(),
                arguments: arguments.clone(),
            })?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_exchange(
        &self,
        user: Option<&str>,
        vhost: &str,
        destination: &str,
        source: &str,
        routing_key: &str,
        arguments: FieldTable,
    ) -> RmqResult<()> {
        self.bind_exchange_inner(
            None,
            user,
            vhost,
            destination,
            source,
            routing_key,
            arguments,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_exchange_for_conn(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        destination: &str,
        source: &str,
        routing_key: &str,
        arguments: FieldTable,
    ) -> RmqResult<()> {
        self.bind_exchange_inner(
            conn_id,
            user,
            vhost,
            destination,
            source,
            routing_key,
            arguments,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_exchange_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        destination: &str,
        source: &str,
        routing_key: &str,
        arguments: FieldTable,
        replicate: bool,
    ) -> RmqResult<()> {
        validate_no_nul("routing key", routing_key, 40, 30)?;
        if source.is_empty() || destination.is_empty() {
            return Err(AmqpError::access_refused(
                40,
                30,
                "ACCESS_REFUSED - operation not permitted on the default exchange",
            ));
        }

        let binding = {
            let mut state = self.state.lock();
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                destination,
                PermissionKind::Write,
                (40, 30),
            )?;
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                source,
                PermissionKind::Read,
                (40, 30),
            )?;

            let src_durable = {
                let Some(ex) = state
                    .exchanges
                    .get(&(vhost.to_owned(), source.to_owned()))
                else {
                    return Err(AmqpError::not_found(
                        40,
                        30,
                        format!("NOT_FOUND - no exchange '{source}' in vhost '{vhost}'"),
                    ));
                };
                ex.meta.durable
            };

            let dst_durable = {
                let Some(ex) = state
                    .exchanges
                    .get(&(vhost.to_owned(), destination.to_owned()))
                else {
                    return Err(AmqpError::not_found(
                        40,
                        30,
                        format!("NOT_FOUND - no exchange '{destination}' in vhost '{vhost}'"),
                    ));
                };
                ex.meta.durable
            };

            let props_key = compute_properties_key(routing_key, &arguments);
            let meta = BindingMeta {
                vhost: vhost.to_owned(),
                source: source.to_owned(),
                destination: destination.to_owned(),
                destination_type: BindingDestinationType::Exchange,
                routing_key: routing_key.to_owned(),
                arguments,
                properties_key: props_key.clone(),
            };

            if src_durable && dst_durable {
                let op = put_meta_op(
                    key_binding(
                        vhost,
                        source,
                        BindingDestinationType::Exchange,
                        destination,
                        &props_key,
                    ),
                    &meta,
                )?;
                self.kv.write_batch(&[op])?;
            }

            if let Some(ex) = state
                .exchanges
                .get_mut(&(vhost.to_owned(), source.to_owned()))
            {
                ex.had_source_bindings = true;
            }
            state.invalidate_consistent_hash_ring(vhost, source);
            state.bindings.insert(
                (
                    vhost.to_owned(),
                    source.to_owned(),
                    BindingDestinationType::Exchange,
                    destination.to_owned(),
                    props_key,
                ),
                meta.clone(),
            );
            meta
        };

        if replicate {
            self.emit_replication(RmqCommand::Bind(binding))?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn unbind_exchange(
        &self,
        user: Option<&str>,
        vhost: &str,
        destination: &str,
        source: &str,
        routing_key: &str,
        arguments: &FieldTable,
    ) -> RmqResult<()> {
        self.unbind_exchange_inner(
            None,
            user,
            vhost,
            destination,
            source,
            routing_key,
            arguments,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn unbind_exchange_for_conn(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        destination: &str,
        source: &str,
        routing_key: &str,
        arguments: &FieldTable,
    ) -> RmqResult<()> {
        self.unbind_exchange_inner(
            conn_id,
            user,
            vhost,
            destination,
            source,
            routing_key,
            arguments,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn unbind_exchange_inner(
        &self,
        conn_id: Option<u64>,
        user: Option<&str>,
        vhost: &str,
        destination: &str,
        source: &str,
        routing_key: &str,
        arguments: &FieldTable,
        replicate: bool,
    ) -> RmqResult<()> {
        validate_no_nul("routing key", routing_key, 40, 30)?;
        if source.is_empty() || destination.is_empty() {
            return Err(AmqpError::access_refused(
                40,
                40,
                "ACCESS_REFUSED - operation not permitted on the default exchange",
            ));
        }
        {
            let mut state = self.state.lock();
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                destination,
                PermissionKind::Write,
                (40, 40),
            )?;
            state.check_conn_permission(
                conn_id,
                user,
                vhost,
                source,
                PermissionKind::Read,
                (40, 40),
            )?;

            let props_key = compute_properties_key(routing_key, arguments);
            let mut kv_ops = Vec::new();
            if state
                .bindings
                .remove(&(
                    vhost.to_owned(),
                    source.to_owned(),
                    BindingDestinationType::Exchange,
                    destination.to_owned(),
                    props_key.clone(),
                ))
                .is_some()
            {
                state.invalidate_consistent_hash_ring(vhost, source);
                kv_ops.push(del_meta_op(key_binding(
                    vhost,
                    source,
                    BindingDestinationType::Exchange,
                    destination,
                    &props_key,
                )));
                maybe_auto_delete_exchange(&mut state, vhost, source, &mut kv_ops);
                if !kv_ops.is_empty() {
                    self.kv.write_batch(&kv_ops)?;
                }
            }
        }
        if replicate {
            self.emit_replication(RmqCommand::Unbind {
                vhost: vhost.to_owned(),
                source: source.to_owned(),
                destination: destination.to_owned(),
                destination_type: BindingDestinationType::Exchange,
                routing_key: routing_key.to_owned(),
                arguments: arguments.clone(),
            })?;
        }
        Ok(())
    }

    // =========================================================================
    // QoS, Consumers, Publishing, Confirm, Transactions, Ack/Nack/Reject/Get
    // =========================================================================

    pub fn set_qos(
        &self,
        conn_id: u64,
        channel_id: u16,
        prefetch_size: u32,
        prefetch_count: u16,
        global: bool,
    ) -> RmqResult<()> {
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                return Err(AmqpError::channel_error(60, 10, "channel not open"));
            };
            if global {
                ch.global_prefetch_count = prefetch_count;
                ch.global_prefetch_size = prefetch_size;
            } else {
                ch.prefetch_count = prefetch_count;
                ch.prefetch_size = prefetch_size;
            }
            let vhost = ch.vhost.clone();
            let queues: Vec<String> = ch.consumers.values().cloned().collect();
            for qname in queues {
                self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(())
    }

    pub fn confirm_select(&self, conn_id: u64, channel_id: u16) -> RmqResult<()> {
        let mut state = self.state.lock();
        let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
            return Err(AmqpError::channel_error(85, 10, "channel not open"));
        };
        if ch.tx_mode {
            return Err(AmqpError::precondition_failed(
                85,
                10,
                "PRECONDITION_FAILED - cannot switch from tx to confirm mode",
            ));
        }
        ch.confirm_mode = true;
        Ok(())
    }

    pub fn tx_select(&self, conn_id: u64, channel_id: u16) -> RmqResult<()> {
        let mut state = self.state.lock();
        let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
            return Err(AmqpError::channel_error(90, 10, "channel not open"));
        };
        if ch.confirm_mode {
            return Err(AmqpError::precondition_failed(
                90,
                10,
                "PRECONDITION_FAILED - cannot switch from confirm to tx mode",
            ));
        }
        ch.tx_mode = true;
        Ok(())
    }

    pub async fn tx_commit(&self, conn_id: u64, channel_id: u16) -> RmqResult<()> {
        let (vhost, user, actions) = {
            let mut state = self.state.lock();
            let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                return Err(AmqpError::channel_error(90, 20, "channel not open"));
            };
            if !ch.tx_mode {
                return Err(AmqpError::precondition_failed(
                    90,
                    20,
                    "PRECONDITION_FAILED - channel is not transactional",
                ));
            }
            // Pre-validate EVERY buffered Publish target (exchange existence, non-internal,
            // write permission, user_id) AND every Ack/Nack/Reject delivery tag BEFORE taking or
            // executing any action so failures never half-commit earlier transaction operations.
            let mut sim_unacked: BTreeSet<u64> = ch.unacked.keys().copied().collect();
            let vhost_clone = ch.vhost.clone();
            let user_clone = ch.user.clone();
            let mut pub_checks: Vec<(String, String, BasicProperties)> = Vec::new();
            for action in &ch.tx_actions {
                let (tag, multiple, class_id, method_id) = match action {
                    TxAction::Publish(req) => {
                        pub_checks.push((
                            req.exchange.clone(),
                            req.routing_key.clone(),
                            req.properties.clone(),
                        ));
                        continue;
                    }
                    TxAction::Ack {
                        delivery_tag,
                        multiple,
                    } => (*delivery_tag, *multiple, 60, 80),
                    TxAction::Nack {
                        delivery_tag,
                        multiple,
                        ..
                    } => (*delivery_tag, *multiple, 60, 120),
                    TxAction::Reject { delivery_tag, .. } => (*delivery_tag, false, 60, 90),
                };
                if tag == 0 && multiple {
                    sim_unacked.clear();
                } else if !sim_unacked.contains(&tag) {
                    return Err(AmqpError::precondition_failed(
                        class_id,
                        method_id,
                        format!("PRECONDITION_FAILED - unknown or duplicate delivery tag {tag} in tx.commit"),
                    ));
                } else if multiple {
                    let drop_keys: Vec<u64> = sim_unacked.range(..=tag).copied().collect();
                    for k in drop_keys {
                        sim_unacked.remove(&k);
                    }
                } else {
                    sim_unacked.remove(&tag);
                }
            }
            for (exchange, routing_key, props) in &pub_checks {
                validate_channel_publish_locked(
                    &state,
                    conn_id,
                    &vhost_clone,
                    &user_clone,
                    exchange,
                    routing_key,
                    props,
                )?;
            }
            let ch = state
                .channels
                .get_mut(&(conn_id, channel_id))
                .expect("channel checked open");
            ch.tx_bytes = 0;
            (
                ch.vhost.clone(),
                ch.user.clone(),
                std::mem::take(&mut ch.tx_actions),
            )
        };

        for action in actions {
            match action {
                TxAction::Publish(req) => {
                    let outcome = self
                        .publish_internal(Some(&user), &vhost, *req, false, true, Some(conn_id))
                        .await?;
                    if let Some(ret) = outcome.returned {
                        let sender = self
                            .state
                            .lock()
                            .channels
                            .get(&(conn_id, channel_id))
                            .map(|c| (c.event_tx.clone(), c.generation));
                        if let Some((tx, generation)) = sender {
                            let _ = tx.send((channel_id, generation, ChannelEvent::Return(ret)));
                        }
                    }
                }
                TxAction::Ack {
                    delivery_tag,
                    multiple,
                } => {
                    self.apply_ack(conn_id, channel_id, delivery_tag, multiple)?;
                }
                TxAction::Nack {
                    delivery_tag,
                    multiple,
                    requeue,
                } => {
                    self.apply_nack(conn_id, channel_id, delivery_tag, multiple, requeue)
                        .await?;
                }
                TxAction::Reject {
                    delivery_tag,
                    requeue,
                } => {
                    self.apply_nack(conn_id, channel_id, delivery_tag, false, requeue)
                        .await?;
                }
            }
        }
        Ok(())
    }

    pub fn tx_rollback(&self, conn_id: u64, channel_id: u16) -> RmqResult<()> {
        let mut state = self.state.lock();
        let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
            return Err(AmqpError::channel_error(90, 30, "channel not open"));
        };
        if !ch.tx_mode {
            return Err(AmqpError::precondition_failed(
                90,
                30,
                "PRECONDITION_FAILED - channel is not transactional",
            ));
        }
        ch.tx_actions.clear();
        ch.tx_bytes = 0;
        Ok(())
    }

    pub fn basic_consume(
        &self,
        conn_id: u64,
        channel_id: u16,
        opts: ConsumeOptions,
    ) -> RmqResult<String> {
        let mut events = Vec::new();
        let (consumer_tag, repl_cmds) = {
            let mut state = self.state.lock();
            let (vhost, user, prefetch_count, prefetch_size) = {
                let Some(ch) = state.channels.get(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 20, "channel not open"));
                };
                (
                    ch.vhost.clone(),
                    ch.user.clone(),
                    ch.prefetch_count,
                    ch.prefetch_size,
                )
            };

            let tag = if opts.consumer_tag.is_empty() {
                format!("amq.ctag-{}", Uuid::new_v4().simple())
            } else {
                opts.consumer_tag.clone()
            };

            // Validate duplicate consumer_tag BEFORE mutating state (prevents direct reply-to ghost queues).
            if let Some(ch) = state.channels.get(&(conn_id, channel_id))
                && ch.consumers.contains_key(&tag)
            {
                return Err(AmqpError::not_allowed(
                    60,
                    20,
                    format!("NOT_ALLOWED - attempt to reuse consumer tag '{tag}'"),
                ));
            }

            // Direct reply-to pseudo-queue support.
            let is_direct_reply = opts.queue == "amq.rabbitmq.reply-to";
            let target_queue = if is_direct_reply {
                if !opts.no_ack {
                    return Err(AmqpError::precondition_failed(
                        60,
                        20,
                        "PRECONDITION_FAILED - reply consumer cannot acknowledge",
                    ));
                }
                if state
                    .channels
                    .get(&(conn_id, channel_id))
                    .is_some_and(|ch| ch.direct_reply_queue.is_some())
                {
                    return Err(AmqpError::precondition_failed(
                        60,
                        20,
                        "PRECONDITION_FAILED - channel already has a direct reply-to consumer",
                    ));
                }
                let reply_q = format!("amq.rabbitmq.reply-to.{}", Uuid::new_v4().simple());
                let meta = QueueMeta {
                    vhost: vhost.clone(),
                    name: reply_q.clone(),
                    durable: false,
                    exclusive: true,
                    auto_delete: true,
                    arguments: FieldTable::new(),
                    owner_connection_id: Some(conn_id),
                    queue_type: QueueType::Classic,
                };
                if let Some(conn) = state.connections.get_mut(&conn_id) {
                    conn.exclusive_queues.push((vhost.clone(), reply_q.clone()));
                }
                state
                    .queues
                    .insert((vhost.clone(), reply_q.clone()), QueueRuntime::new(meta));
                reply_q
            } else {
                state.check_conn_permission(
                    Some(conn_id),
                    Some(&user),
                    &vhost,
                    &opts.queue,
                    PermissionKind::Read,
                    (60, 20),
                )?;
                opts.queue.clone()
            };

            {
                let is_sac = state
                    .effective_queue_limits(&vhost, &target_queue)
                    .is_some_and(|l| l.single_active_consumer);
                let Some(q) = state.queues.get_mut(&(vhost.clone(), target_queue.clone())) else {
                    return Err(AmqpError::not_found(
                        60,
                        20,
                        format!("NOT_FOUND - no queue '{}' in vhost '{vhost}'", opts.queue),
                    ));
                };
                if q.meta.exclusive && q.meta.owner_connection_id != Some(conn_id) {
                    return Err(AmqpError::resource_locked(
                        60,
                        20,
                        format!(
                            "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{}'",
                            opts.queue
                        ),
                    ));
                }
                if q.exclusive_consumer.is_some()
                    || (opts.exclusive && !q.consumers.is_empty())
                {
                    return Err(AmqpError::access_refused(
                        60,
                        20,
                        format!(
                            "ACCESS_REFUSED - queue '{}' in vhost '{vhost}' in exclusive use",
                            opts.queue
                        ),
                    ));
                }

                let stream_offset = if q.meta.queue_type == QueueType::Stream {
                    let spec = parse_stream_offset_arg(&opts.arguments)?;
                    let slog = self
                        .streams
                        .read()
                        .get(&(vhost.clone(), target_queue.clone()))
                        .cloned()
                        .ok_or_else(|| {
                            AmqpError::internal(format!(
                                "stream log missing for queue '{target_queue}'"
                            ))
                        })?;
                    Some(slog.resolve_offset(spec)?)
                } else {
                    None
                };

                let consumer_priority = opts
                    .arguments
                    .get("x-priority")
                    .and_then(FieldValue::as_i64)
                    .unwrap_or(0)
                    .clamp(i64::from(i32::MIN), i64::from(i32::MAX))
                    as i32;

                if opts.exclusive {
                    q.exclusive_consumer = Some((conn_id, channel_id, tag.clone()));
                }
                if is_sac && q.active_consumer.is_none() {
                    q.active_consumer = Some((conn_id, channel_id, tag.clone()));
                }
                q.had_consumers = true;
                q.touch();
                q.consumers.push(ConsumerEntry {
                    consumer_tag: tag.clone(),
                    connection_id: conn_id,
                    channel_id,
                    no_local: opts.no_local,
                    no_ack: opts.no_ack,
                    exclusive: opts.exclusive,
                    priority: consumer_priority,
                    prefetch_count,
                    prefetch_size,
                    arguments: opts.arguments,
                    stream_offset,
                });
            }

            if let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) {
                ch.consumers.insert(tag.clone(), target_queue.clone());
                if is_direct_reply {
                    ch.direct_reply_queue = Some(target_queue.clone());
                }
            }

            self.dispatch_queue_locked(&mut state, &vhost, &target_queue, &mut events);
            (tag, std::mem::take(&mut state.pending_replicated_cmds))
        };

        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(consumer_tag)
    }

    pub fn basic_cancel(
        &self,
        conn_id: u64,
        channel_id: u16,
        consumer_tag: &str,
    ) -> RmqResult<String> {
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let (vhost, qname) = {
                let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 30, "channel not open"));
                };
                let Some(qname) = ch.consumers.remove(consumer_tag) else {
                    return Ok(consumer_tag.to_owned());
                };
                if ch.direct_reply_queue.as_deref() == Some(qname.as_str()) {
                    ch.direct_reply_queue = None;
                }
                (ch.vhost.clone(), qname)
            };

            let mut should_auto_delete = false;
            let mut should_dispatch = false;
            if let Some(q) = state.queues.get_mut(&(vhost.clone(), qname.clone())) {
                q.consumers.retain(|c| {
                    !(c.connection_id == conn_id
                        && c.channel_id == channel_id
                        && c.consumer_tag == consumer_tag)
                });
                if q.exclusive_consumer.as_ref()
                    == Some(&(conn_id, channel_id, consumer_tag.to_owned()))
                {
                    q.exclusive_consumer = None;
                }
                if q.active_consumer.as_ref()
                    == Some(&(conn_id, channel_id, consumer_tag.to_owned()))
                {
                    q.active_consumer = pick_next_active_consumer(&q.consumers);
                    should_dispatch = true;
                }
                if q.consumers.is_empty() {
                    q.next_consumer_idx = 0;
                    q.active_consumer = None;
                    if q.meta.auto_delete && q.had_consumers {
                        should_auto_delete = true;
                    }
                } else {
                    q.next_consumer_idx %= q.consumers.len();
                }
                q.touch();
            }

            if should_auto_delete {
                let _ = self.delete_queue_locked(
                    &mut state,
                    &vhost,
                    &qname,
                    false,
                    false,
                    true,
                    &mut events,
                );
            } else if should_dispatch {
                self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(consumer_tag.to_owned())
    }

    /// Channel publish entry point (honors `Tx` buffering, `Confirm` acks/nacks, and `Basic.Return`).
    pub async fn basic_publish(
        &self,
        conn_id: u64,
        channel_id: u16,
        req: PublishRequest,
    ) -> RmqResult<()> {
        self.basic_publish_detailed(conn_id, channel_id, req)
            .await
            .map(|_| ())
    }

    /// Pipelined batch publish entry point for consecutive AMQP 0-9-1 `Basic.Publish` requests on
    /// the same channel. Coalesces disk log appends, KV queue-state writes, and dispatch into one
    /// batch while preserving exact FIFO publish/confirm order and falling back per-item for
    /// special paths (tx mode, delayed exchanges, streams, overflow limits, mandatory unroutable,
    /// zero-TTL, replication hooks, or validation errors).
    pub async fn basic_publish_batch(
        &self,
        conn_id: u64,
        channel_id: u16,
        reqs: Vec<PublishRequest>,
    ) -> RmqResult<()> {
        if reqs.is_empty() {
            return Ok(());
        }
        if reqs.len() == 1
            || self.has_replication_hook()
            || self.quorum_commit_hook.read().is_some()
        {
            for req in reqs {
                self.basic_publish(conn_id, channel_id, req).await?;
            }
            return Ok(());
        }

        struct FastPrepared {
            req: PublishRequest,
            target_queues: Vec<String>,
            needs_disk: bool,
        }

        let mut iter = reqs.into_iter().peekable();
        while iter.peek().is_some() {
            let mut prepared: Vec<FastPrepared> = Vec::new();
            let mut fallback_item: Option<PublishRequest> = None;

            // Phase 1 (single lock): validate & resolve routes for the longest fast-path prefix.
            let vhost_opt: Option<String> = {
                let mut state = self.state.lock();
                let Some(ch) = state.channels.get(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 40, "channel not open"));
                };
                if ch.tx_mode {
                    None
                } else {
                    let vhost = ch.vhost.clone();
                    let user = ch.user.clone();
                    let direct_reply_queue = ch.direct_reply_queue.clone();

                    for mut req in iter.by_ref() {
                        if req.immediate {
                            fallback_item = Some(req);
                            break;
                        }
                        if req.properties.reply_to.as_deref() == Some("amq.rabbitmq.reply-to") {
                            let Some(reply_q) = direct_reply_queue.as_ref() else {
                                fallback_item = Some(req);
                                break;
                            };
                            req.properties.reply_to = Some(reply_q.clone());
                        }
                        if validate_channel_publish_locked(
                            &state,
                            conn_id,
                            &vhost,
                            &user,
                            &req.exchange,
                            &req.routing_key,
                            &req.properties,
                        )
                        .is_err()
                        {
                            fallback_item = Some(req);
                            break;
                        }
                        let delayed = match state.check_delayed_publish(
                            &vhost,
                            &req.exchange,
                            req.properties.headers.as_ref(),
                            false,
                        ) {
                            Ok(d) => d,
                            Err(_) => {
                                fallback_item = Some(req);
                                break;
                            }
                        };
                        if delayed.is_some() {
                            fallback_item = Some(req);
                            break;
                        }

                        // Save headers in case we need to fall back before stripping BCC.
                        let orig_headers = req.properties.headers.clone();
                        let extra_rks = extract_cc_bcc_and_strip(&mut req.properties.headers);
                        let mut all_rks = Vec::with_capacity(1 + extra_rks.len());
                        all_rks.push(req.routing_key.clone());
                        all_rks.extend(extra_rks);
                        let RouteResolution::Queues(target_queues) = (match state.resolve_routes(
                            &vhost,
                            &req.exchange,
                            &all_rks,
                            req.properties.headers.as_ref(),
                            true,
                        ) {
                            Ok(res) => res,
                            Err(_) => {
                                req.properties.headers = orig_headers;
                                fallback_item = Some(req);
                                break;
                            }
                        }) else {
                            req.properties.headers = orig_headers;
                            fallback_item = Some(req);
                            break;
                        };

                        if target_queues.is_empty() && req.mandatory {
                            req.properties.headers = orig_headers;
                            fallback_item = Some(req);
                            break;
                        }

                        let msg_exp_ms = req.properties.expiration_ms();
                        let mut can_fast = true;
                        let mut needs_disk = false;
                        for qname in &target_queues {
                            let Some(limits) = state.effective_queue_limits(&vhost, qname) else {
                                continue;
                            };
                            let Some(q) = state.queues.get(&(vhost.clone(), qname.clone())) else {
                                continue;
                            };
                            if q.meta.queue_type == QueueType::Stream
                                || limits.max_length.is_some()
                                || limits.max_length_bytes.is_some()
                                || limits.message_ttl_ms == Some(0)
                                || msg_exp_ms == Some(0)
                            {
                                can_fast = false;
                                break;
                            }
                            if q.meta.durable
                                && !q.meta.exclusive
                                && (req.properties.is_persistent()
                                    || q.meta.queue_type == QueueType::Quorum)
                            {
                                needs_disk = true;
                            }
                        }

                        if !can_fast {
                            req.properties.headers = orig_headers;
                            fallback_item = Some(req);
                            break;
                        }

                        prepared.push(FastPrepared {
                            req,
                            target_queues,
                            needs_disk,
                        });
                    }
                    Some(vhost)
                }
            };

            let Some(vhost) = vhost_opt else {
                // Transaction mode: execute sequentially.
                for req in iter {
                    self.basic_publish(conn_id, channel_id, req).await?;
                }
                return Ok(());
            };

            if !prepared.is_empty() {
                // Phase 2 (unlocked async): batch-encode and append ALL persistent payloads in 1 call.
                let mut disk_indices: Vec<usize> = Vec::new();
                let mut encoded_batch: Vec<Bytes> = Vec::new();
                for (i, item) in prepared.iter().enumerate() {
                    if item.needs_disk {
                        encoded_batch
                            .push(encode_log_payload(&item.req.properties, &item.req.body)?);
                        disk_indices.push(i);
                    }
                }
                let disk_guard = if !encoded_batch.is_empty() {
                    self.in_flight_disk_publishes.fetch_add(1, Ordering::AcqRel);
                    Some(InFlightDiskGuard(&self.in_flight_disk_publishes))
                } else {
                    None
                };
                let disk_locs = if !encoded_batch.is_empty() {
                    self.log.append_batch(encoded_batch).await?
                } else {
                    Vec::new()
                };
                let mut locs_by_item: Vec<Option<rustmq_storage::LogLocation>> =
                    vec![None; prepared.len()];
                for (slot, loc) in disk_indices.into_iter().zip(disk_locs) {
                    locs_by_item[slot] = Some(loc);
                }

                // Phase 3 (single lock): enqueue all prepared items, enqueue 1 KV batch, dispatch.
                let now_ms = now_millis();
                let mut events: Vec<OutboundEvent> = Vec::new();
                let kv_receipt: Option<KvCommitReceipt> = {
                    let mut state = self.state.lock();
                    let (confirm_mode, first_confirm_seq, event_tx, channel_gen) = {
                        let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                            return Err(AmqpError::channel_error(60, 40, "channel not open"));
                        };
                        let seq = if ch.confirm_mode {
                            let start = ch.next_publish_seq;
                            ch.next_publish_seq += prepared.len() as u64;
                            Some(start)
                        } else {
                            None
                        };
                        (ch.confirm_mode, seq, ch.event_tx.clone(), ch.generation)
                    };

                    let mut kv_ops: Vec<KvBatchOp> = Vec::new();
                    let mut touched_queues: HashSet<String> = HashSet::new();

                    for (idx, item) in prepared.into_iter().enumerate() {
                        let disk_loc = locs_by_item[idx];
                        let in_mem_payload = Arc::new(InMemoryPayload {
                            properties: item.req.properties.clone(),
                            body: item.req.body.clone(),
                        });
                        let msg_exp_ms = item.req.properties.expiration_ms();
                        let priority = item.req.properties.priority.unwrap_or(0);
                        let mut rejected_any = false;

                        for qname in &item.target_queues {
                            let Some(limits) = state.effective_queue_limits(&vhost, qname) else {
                                continue;
                            };
                            let Some(q) = state.queues.get_mut(&(vhost.clone(), qname.clone()))
                            else {
                                continue;
                            };
                            if q.meta.queue_type == QueueType::Stream {
                                continue;
                            }
                            let will_exceed_len = limits
                                .max_length
                                .is_some_and(|ml| q.store.len() + 1 > ml);
                            let will_exceed_bytes = limits
                                .max_length_bytes
                                .is_some_and(|mb| q.store.total_bytes() + item.req.body.len() > mb);
                            if (will_exceed_len || will_exceed_bytes)
                                && matches!(
                                    limits.overflow,
                                    OverflowBehavior::RejectPublish
                                        | OverflowBehavior::RejectPublishDlx
                                )
                            {
                                rejected_any = true;
                                continue;
                            }

                            let effective_ttl = match (limits.message_ttl_ms, msg_exp_ms) {
                                (Some(a), Some(b)) => Some(a.min(b)),
                                (Some(a), None) => Some(a),
                                (None, Some(b)) => Some(b),
                                (None, None) => None,
                            };
                            let msg_id = self.next_msg_id.fetch_add(1, Ordering::Relaxed);
                            let expire_at_ms =
                                effective_ttl.map(|t| now_ms.saturating_add(t));
                            let persist_here = q.meta.durable
                                && !q.meta.exclusive
                                && (item.req.properties.is_persistent()
                                    || q.meta.queue_type == QueueType::Quorum);

                            let (persisted_in_kv, storage) = match (persist_here, disk_loc) {
                                (true, Some(loc)) => {
                                    let pe = PersistedQueueEntry {
                                        msg_id,
                                        log_offset: loc.offset,
                                        log_bytes: loc.total_bytes,
                                        exchange: item.req.exchange.clone(),
                                        routing_key: item.req.routing_key.clone(),
                                        priority,
                                        redelivered: false,
                                        delivery_count: 0,
                                        enqueue_ts_ms: now_ms,
                                        expire_at_ms,
                                        body_len: item.req.body.len(),
                                    };
                                    kv_ops.push(put_qmsg_op(&vhost, qname, &pe)?);
                                    let cached = if item.req.body.len() <= MAX_HOT_CACHED_DISK_BODY
                                        && q.store.len() < MAX_HOT_CACHED_QUEUE_DEPTH
                                    {
                                        Some(Arc::clone(&in_mem_payload))
                                    } else {
                                        None
                                    };
                                    (
                                        true,
                                        MessageStorage::Disk {
                                            log_offset: loc.offset,
                                            log_bytes: loc.total_bytes,
                                            body_len: item.req.body.len(),
                                            cached,
                                        },
                                    )
                                }
                                _ => (false, MessageStorage::Memory(Arc::clone(&in_mem_payload))),
                            };

                            q.store.push_back(
                                QueueItem {
                                    msg_id,
                                    exchange: item.req.exchange.clone(),
                                    routing_key: item.req.routing_key.clone(),
                                    priority,
                                    redelivered: false,
                                    delivery_count: 0,
                                    origin_connection_id: Some(conn_id),
                                    enqueue_ts_ms: now_ms,
                                    expire_at_ms,
                                    persisted_in_kv,
                                    storage,
                                },
                                limits.max_priority,
                            );
                            q.messages_published += 1;
                            q.touch();
                            touched_queues.insert(qname.clone());
                        }

                        if confirm_mode && let Some(start_seq) = first_confirm_seq {
                            let seq = start_seq + idx as u64;
                            let ev = if rejected_any {
                                ChannelEvent::ConfirmNack {
                                    delivery_tag: seq,
                                    multiple: false,
                                }
                            } else {
                                ChannelEvent::ConfirmAck {
                                    delivery_tag: seq,
                                    multiple: false,
                                }
                            };
                            events.push((event_tx.clone(), (channel_id, channel_gen, ev)));
                        }
                    }

                    let mut receipt = if !kv_ops.is_empty() {
                        Some(self.kv.enqueue_batch(kv_ops)?)
                    } else {
                        None
                    };
                    for qname in &touched_queues {
                        if let Some(r) = self.dispatch_queue_locked_at(
                            &mut state,
                            &vhost,
                            qname,
                            now_ms,
                            &mut events,
                        ) {
                            receipt = Some(r);
                        }
                    }
                    receipt
                };

                if let Some(receipt) = kv_receipt {
                    receipt.wait().await?;
                }
                drop(disk_guard);
                flush_events(events);
            }

            if let Some(req) = fallback_item {
                self.basic_publish(conn_id, channel_id, req).await?;
            }
        }
        Ok(())
    }

    /// Channel publish entry point returning the detailed `PublishOutcome` (including overflow rejection).
    pub async fn basic_publish_detailed(
        &self,
        conn_id: u64,
        channel_id: u16,
        mut req: PublishRequest,
    ) -> RmqResult<PublishOutcome> {
        let (vhost, user, confirm_seq, tx_buffered, event_tx, channel_gen) = {
            if req.immediate {
                return Err(AmqpError::not_implemented(
                    60,
                    40,
                    "NOT_IMPLEMENTED - immediate=true",
                ));
            }
            let mut state = self.state.lock();
            let (vhost, user, event_tx, channel_gen, direct_reply_queue) = {
                let Some(ch) = state.channels.get(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 40, "channel not open"));
                };
                (
                    ch.vhost.clone(),
                    ch.user.clone(),
                    ch.event_tx.clone(),
                    ch.generation,
                    ch.direct_reply_queue.clone(),
                )
            };

            // Rewrite Direct Reply-To pseudo-queue address on publish (or fail if none registered).
            if req.properties.reply_to.as_deref() == Some("amq.rabbitmq.reply-to") {
                let Some(reply_q) = direct_reply_queue else {
                    return Err(AmqpError::precondition_failed(
                        60,
                        40,
                        "PRECONDITION_FAILED - fast reply consumer does not exist on channel",
                    ));
                };
                req.properties.reply_to = Some(reply_q);
            }

            // Validate exchange existence, non-internal, write permission, and user_id up front.
            validate_channel_publish_locked(
                &state,
                conn_id,
                &vhost,
                &user,
                &req.exchange,
                &req.routing_key,
                &req.properties,
            )?;

            // Re-borrow channel mutably after validation.
            let ch = state
                .channels
                .get_mut(&(conn_id, channel_id))
                .expect("channel verified open");
            if ch.tx_mode {
                let body_len = req.body.len();
                if ch.tx_actions.len() >= MAX_TX_ACTIONS
                    || ch.tx_bytes.saturating_add(body_len) > MAX_TX_BYTES
                {
                    return Err(AmqpError::resource_locked(
                        60,
                        40,
                        "RESOURCE_LOCKED - transaction buffer limit exceeded",
                    ));
                }
                ch.tx_bytes += body_len;
                ch.tx_actions.push(TxAction::Publish(Box::new(req)));
                return Ok(PublishOutcome {
                    routed: false,
                    rejected_by_overflow: false,
                    delayed: false,
                    returned: None,
                });
            }

            let confirm_seq = if ch.confirm_mode {
                let seq = ch.next_publish_seq;
                ch.next_publish_seq += 1;
                Some(seq)
            } else {
                None
            };
            (vhost, user, confirm_seq, false, event_tx, channel_gen)
        };

        let _ = tx_buffered;
        let (outcome, quorum_err) = self
            .publish_internal_detailed(Some(&user), &vhost, req, false, true, Some(conn_id))
            .await?;

        // Per RabbitMQ spec: send Basic.Return BEFORE Basic.Ack/Nack (Publisher Confirm).
        if let Some(ret) = outcome.returned.clone() {
            let _ = event_tx.send((channel_id, channel_gen, ChannelEvent::Return(ret)));
        }

        if let Some(seq) = confirm_seq {
            let ev = if outcome.rejected_by_overflow || quorum_err.is_some() {
                ChannelEvent::ConfirmNack {
                    delivery_tag: seq,
                    multiple: false,
                }
            } else {
                ChannelEvent::ConfirmAck {
                    delivery_tag: seq,
                    multiple: false,
                }
            };
            let _ = event_tx.send((channel_id, channel_gen, ev));
            return Ok(outcome);
        }

        if let Some(err) = quorum_err {
            return Err(err);
        }

        Ok(outcome)
    }

    /// Management API publish entry point (no AMQP channel required).
    pub async fn management_publish(
        &self,
        user: &str,
        vhost: &str,
        req: PublishRequest,
    ) -> RmqResult<PublishOutcome> {
        {
            let state = self.state.lock();
            if !state.vhosts.contains_key(vhost) {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - vhost '{vhost}' not found"),
                ));
            }
            let Some(ex) = state.exchanges.get(&(vhost.to_owned(), req.exchange.clone())) else {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!(
                        "NOT_FOUND - no exchange '{}' in vhost '{vhost}'",
                        req.exchange
                    ),
                ));
            };
            if ex.meta.internal {
                return Err(AmqpError::access_refused(
                    60,
                    40,
                    format!(
                        "ACCESS_REFUSED - cannot publish to internal exchange '{}'",
                        req.exchange
                    ),
                ));
            }
            if !req.exchange.is_empty() {
                state.check_permission(
                    Some(user),
                    vhost,
                    &req.exchange,
                    PermissionKind::Write,
                    60,
                    40,
                )?;
            } else {
                state.check_permission(
                    Some(user),
                    vhost,
                    &req.routing_key,
                    PermissionKind::Write,
                    60,
                    40,
                )?;
            }
            validate_published_user_id(&state, None, None, user, &req.properties)?;
        }
        self.publish_internal(Some(user), vhost, req, false, true, None)
            .await
    }

    /// Trusted internal link publish entry point (Shovel / Federation) scoped to `vhost`.
    /// Preserves original `properties.user_id` without failing user impersonation checks.
    pub async fn internal_link_publish(
        &self,
        vhost: &str,
        req: PublishRequest,
    ) -> RmqResult<PublishOutcome> {
        {
            let state = self.state.lock();
            if !state.vhosts.contains_key(vhost) {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - vhost '{vhost}' not found"),
                ));
            }
            let Some(ex) = state.exchanges.get(&(vhost.to_owned(), req.exchange.clone())) else {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!(
                        "NOT_FOUND - no exchange '{}' in vhost '{vhost}'",
                        req.exchange
                    ),
                ));
            };
            if ex.meta.internal {
                return Err(AmqpError::access_refused(
                    60,
                    40,
                    format!(
                        "ACCESS_REFUSED - cannot publish to internal exchange '{}'",
                        req.exchange
                    ),
                ));
            }
        }
        self.publish_internal(None, vhost, req, false, true, None)
            .await
    }

    /// Management API publish entry point authenticated with a full `UserMeta` (session-isolated JWT).
    pub async fn management_publish_as(
        &self,
        user: &UserMeta,
        vhost: &str,
        req: PublishRequest,
    ) -> RmqResult<PublishOutcome> {
        {
            let state = self.state.lock();
            if !state.vhosts.contains_key(vhost) {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!("NOT_FOUND - vhost '{vhost}' not found"),
                ));
            }
            let Some(ex) = state.exchanges.get(&(vhost.to_owned(), req.exchange.clone())) else {
                return Err(AmqpError::not_found(
                    60,
                    40,
                    format!(
                        "NOT_FOUND - no exchange '{}' in vhost '{vhost}'",
                        req.exchange
                    ),
                ));
            };
            if ex.meta.internal {
                return Err(AmqpError::access_refused(
                    60,
                    40,
                    format!(
                        "ACCESS_REFUSED - cannot publish to internal exchange '{}'",
                        req.exchange
                    ),
                ));
            }
            let target = if !req.exchange.is_empty() {
                req.exchange.as_str()
            } else {
                req.routing_key.as_str()
            };
            state.check_user_meta_permission(user, vhost, target, PermissionKind::Write, 60, 40)?;
            validate_published_user_id(&state, None, Some(user), &user.name, &req.properties)?;
        }
        self.publish_internal(Some(&user.name), vhost, req, false, true, None)
            .await
    }

    async fn publish_internal(
        &self,
        user: Option<&str>,
        vhost: &str,
        req: PublishRequest,
        bypass_delay: bool,
        replicate: bool,
        origin_conn_id: Option<u64>,
    ) -> RmqResult<PublishOutcome> {
        let (outcome, quorum_err) = self
            .publish_internal_detailed(user, vhost, req, bypass_delay, replicate, origin_conn_id)
            .await?;
        if let Some(err) = quorum_err {
            return Err(err);
        }
        Ok(outcome)
    }

    async fn publish_internal_detailed(
        &self,
        user: Option<&str>,
        vhost: &str,
        req: PublishRequest,
        bypass_delay: bool,
        replicate: bool,
        origin_conn_id: Option<u64>,
    ) -> RmqResult<(PublishOutcome, Option<AmqpError>)> {
        let (outcome, dead_letters, dl_guard, quorum_err) = self
            .publish_once(user, vhost, req, bypass_delay, replicate, origin_conn_id)
            .await?;
        if !dead_letters.is_empty() {
            self.process_dead_letters(dead_letters).await;
        }
        drop(dl_guard);
        Ok((outcome, quorum_err))
    }

    async fn publish_once(
        &self,
        _user: Option<&str>,
        vhost: &str,
        mut req: PublishRequest,
        bypass_delay: bool,
        replicate: bool,
        origin_conn_id: Option<u64>,
    ) -> RmqResult<(
        PublishOutcome,
        Vec<DeadLetterTask>,
        Option<InFlightDiskGuard<'_>>,
        Option<AmqpError>,
    )> {
        let orig_exchange = req.exchange.clone();
        let orig_routing_key = req.routing_key.clone();

        // Phase 1 (locked): check delayed exchange BEFORE extracting/stripping BCC so delayed
        // messages preserve BCC routing keys until delayed delivery actually fires!
        let phase1_now_ms = now_millis();
        let (
            resolution,
            needs_disk_log,
            stream_targets,
            quorum_targets,
            quorum_prealloc,
            quorum_pre_rejected,
            reserved_quorum,
        ) = {
            let mut state = self.state.lock();
            let delayed_opt = state.check_delayed_publish(
                vhost,
                &req.exchange,
                req.properties.headers.as_ref(),
                bypass_delay,
            )?;
            let res = if let Some((delay_ms, exchange_durable)) = delayed_opt {
                RouteResolution::Delayed {
                    delay_ms,
                    exchange_durable,
                }
            } else {
                // Extract CC/BCC extra routing keys and strip BCC before storing/delivering!
                let extra_rks = extract_cc_bcc_and_strip(&mut req.properties.headers);
                let mut all_rks = Vec::with_capacity(1 + extra_rks.len());
                all_rks.push(req.routing_key.clone());
                all_rks.extend(extra_rks);
                state.resolve_routes(
                    vhost,
                    &req.exchange,
                    &all_rks,
                    req.properties.headers.as_ref(),
                    true,
                )?
            };
            let msg_exp_ms_p1 = req.properties.expiration_ms();
            let mut stream_qs = Vec::new();
            let mut quorum_qs: Vec<(String, u64, Option<u64>)> = Vec::new();
            let mut quorum_pre: HashMap<String, (u64, Option<u64>)> = HashMap::new();
            let mut quorum_rejected = HashSet::new();
            let mut reserved_q: Vec<(String, String, u64, usize)> = Vec::new();
            let needs_disk = match &res {
                RouteResolution::Delayed {
                    exchange_durable, ..
                } => *exchange_durable && req.properties.is_persistent(),
                RouteResolution::Queues(qs) => {
                    let mut any_disk = false;
                    for qname in qs {
                        let limits_opt = state.effective_queue_limits(vhost, qname);
                        if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), qname.clone())) {
                            match q.meta.queue_type {
                                QueueType::Stream => stream_qs.push(qname.clone()),
                                QueueType::Quorum => {
                                    // Reserve reject-publish capacity atomically under the broker
                                    // mutex BEFORE invoking async `quorum_commit_hook` so concurrent
                                    // publishes cannot bypass max-length and cause leader/follower split-brain.
                                    let will_reject = limits_opt.as_ref().is_some_and(|limits| {
                                        matches!(
                                            limits.overflow,
                                            OverflowBehavior::RejectPublish
                                                | OverflowBehavior::RejectPublishDlx
                                        ) && (limits.max_length.is_some_and(|ml| {
                                            q.store.len() + q.pending_quorum_enqueues + 1 > ml
                                        }) || limits.max_length_bytes.is_some_and(|mb| {
                                            q.store.total_bytes()
                                                + q.pending_quorum_bytes
                                                + req.body.len()
                                                > mb
                                        }))
                                    });
                                    if will_reject {
                                        quorum_rejected.insert(qname.clone());
                                    } else {
                                        q.pending_quorum_enqueues += 1;
                                        q.pending_quorum_bytes += req.body.len();
                                        reserved_q.push((
                                            vhost.to_owned(),
                                            qname.clone(),
                                            q.instance_id,
                                            req.body.len(),
                                        ));
                                        let effective_ttl = match (
                                            limits_opt.as_ref().and_then(|l| l.message_ttl_ms),
                                            msg_exp_ms_p1,
                                        ) {
                                            (Some(a), Some(b)) => Some(a.min(b)),
                                            (Some(a), None) => Some(a),
                                            (None, Some(b)) => Some(b),
                                            (None, None) => None,
                                        };
                                        let pre_exp =
                                            effective_ttl.map(|t| phase1_now_ms.saturating_add(t));
                                        let pre_id =
                                            self.next_msg_id.fetch_add(1, Ordering::Relaxed);
                                        quorum_qs.push((qname.clone(), pre_id, pre_exp));
                                        quorum_pre.insert(qname.clone(), (pre_id, pre_exp));
                                        if q.meta.durable && !q.meta.exclusive {
                                            any_disk = true;
                                        }
                                    }
                                }
                                QueueType::Classic => {
                                    if q.meta.durable
                                        && !q.meta.exclusive
                                        && req.properties.is_persistent()
                                    {
                                        any_disk = true;
                                    }
                                }
                            }
                        }
                    }
                    any_disk
                }
            };
            (
                res,
                needs_disk,
                stream_qs,
                quorum_qs,
                quorum_pre,
                quorum_rejected,
                reserved_q,
            )
        };
        let mut quorum_res_guard = QuorumReservationGuard {
            state: &self.state,
            reserved: reserved_quorum,
        };

        // Phase 1.5 (unlocked async): Synchronous Quorum Queue majority commit hook BEFORE
        // writing/enqueuing or acknowledging Publisher Confirms!
        let mut quorum_committed: HashSet<String> = HashSet::new();
        let mut quorum_failed: HashSet<String> = HashSet::new();
        let mut quorum_commit_err: Option<AmqpError> = None;
        let quorum_hook = if replicate && !quorum_targets.is_empty() {
            self.quorum_commit_hook.read().clone()
        } else {
            None
        };
        if let Some(hook) = quorum_hook {
            for (qname, pre_msg_id, pre_expire_at) in &quorum_targets {
                let cmd = RmqCommand::Enqueue {
                    vhost: vhost.to_owned(),
                    queue: qname.clone(),
                    exchange: orig_exchange.clone(),
                    routing_key: orig_routing_key.clone(),
                    properties: Box::new(req.properties.clone()),
                    body: req.body.to_vec(),
                    message_id: Some(*pre_msg_id),
                    expire_at_ms: *pre_expire_at,
                };
                match hook(cmd).await {
                    Ok(()) => {
                        quorum_committed.insert(qname.clone());
                    }
                    Err(e) => {
                        quorum_failed.insert(qname.clone());
                        if quorum_commit_err.is_none() {
                            quorum_commit_err = Some(AmqpError::from(e));
                        }
                    }
                }
            }
        }

        // Phase 1.75 (unlocked async): Non-destructive append to dedicated StreamQueueLog(s).
        let mut appended_streams: Vec<(String, Arc<StreamQueueLog>)> = Vec::new();
        for qname in &stream_targets {
            let slog_opt = self
                .streams
                .read()
                .get(&(vhost.to_owned(), qname.clone()))
                .cloned();
            if let Some(slog) = slog_opt {
                let _ = slog
                    .append(&orig_exchange, &orig_routing_key, &req.properties, &req.body)
                    .await?;
                appended_streams.push((qname.clone(), slog));
            }
        }

        // Phase 2 (unlocked async): append payload ONCE to shared SegmentLog if needed by classic/quorum/delayed.
        let disk_guard = if needs_disk_log {
            self.in_flight_disk_publishes.fetch_add(1, Ordering::AcqRel);
            Some(InFlightDiskGuard(&self.in_flight_disk_publishes))
        } else {
            None
        };
        let disk_loc = if needs_disk_log {
            let encoded = encode_log_payload(&req.properties, &req.body)?;
            Some(self.log.append(encoded).await?)
        } else {
            None
        };

        let in_mem_payload = Arc::new(InMemoryPayload {
            properties: req.properties.clone(),
            body: req.body.clone(),
        });
        let now_ms = now_millis();

        // Phase 3 (locked): schedule delayed message OR enqueue into target queues.
        let mut events = Vec::new();
        let mut dead_letters = Vec::new();
        let mut dl_guard: Option<InFlightDiskGuard<'_>> = None;
        let mut replicated_enqueues: Vec<(String, Option<u64>, Option<u64>)> = Vec::new();
        let mut pending_repl_cmds: Vec<RmqCommand> = Vec::new();
        let mut kv_receipt: Option<KvCommitReceipt> = None;

        let outcome = match resolution {
            RouteResolution::Delayed {
                delay_ms,
                exchange_durable,
            } => {
                let id = self.next_delayed_id.fetch_add(1, Ordering::Relaxed);
                let deliver_at_ms = now_ms.saturating_add(delay_ms);
                let (persisted_in_kv, storage) =
                    if let (true, Some(loc)) = (exchange_durable && req.properties.is_persistent(), disk_loc) {
                        let pe = PersistedDelayedEntry {
                            id,
                            deliver_at_ms,
                            vhost: vhost.to_owned(),
                            exchange: req.exchange.clone(),
                            routing_key: req.routing_key.clone(),
                            mandatory: req.mandatory,
                            immediate: req.immediate,
                            log_offset: loc.offset,
                            log_bytes: loc.total_bytes,
                            body_len: req.body.len(),
                        };
                        let op = put_meta_op(key_delayed(deliver_at_ms, id), &pe)?;
                        self.kv.write_batch_async(vec![op]).await?;
                        let cached = if req.body.len() <= MAX_HOT_CACHED_DISK_BODY {
                            Some(Arc::clone(&in_mem_payload))
                        } else {
                            None
                        };
                        (
                            true,
                            MessageStorage::Disk {
                                log_offset: loc.offset,
                                log_bytes: loc.total_bytes,
                                body_len: req.body.len(),
                                cached,
                            },
                        )
                    } else {
                        (false, MessageStorage::Memory(Arc::clone(&in_mem_payload)))
                    };

                self.state.lock().delayed.insert(
                    (deliver_at_ms, id),
                    DelayedItem {
                        id,
                        deliver_at_ms,
                        vhost: vhost.to_owned(),
                        exchange: req.exchange,
                        routing_key: req.routing_key,
                        mandatory: req.mandatory,
                        immediate: req.immediate,
                        origin_connection_id: origin_conn_id,
                        persisted_in_kv,
                        storage,
                    },
                );

                PublishOutcome {
                    routed: true,
                    rejected_by_overflow: false,
                    delayed: true,
                    returned: None,
                }
            }
            RouteResolution::Queues(target_queues) => {
                if target_queues.is_empty() {
                    let returned = if req.mandatory {
                        Some(ReturnedMessage {
                            reply_code: reply_code::NO_ROUTE,
                            reply_text: "NO_ROUTE".into(),
                            exchange: req.exchange,
                            routing_key: req.routing_key,
                            properties: req.properties,
                            body: req.body,
                        })
                    } else {
                        None
                    };
                    PublishOutcome {
                        routed: false,
                        rejected_by_overflow: false,
                        delayed: false,
                        returned,
                    }
                } else {
                    let mut rejected_any = false;
                    let mut kv_ops = Vec::new();
                    let stream_set: HashSet<&str> =
                        appended_streams.iter().map(|(n, _)| n.as_str()).collect();
                    let track_repl = self.has_replication_hook();

                    {
                        let mut state = self.state.lock();
                        quorum_res_guard.release_locked(&mut state);
                        let msg_exp_ms = req.properties.expiration_ms();
                        let priority = req.properties.priority.unwrap_or(0);

                        for (qname, slog) in &appended_streams {
                            if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), qname.clone()))
                            {
                                q.messages_published += 1;
                                q.touch();
                            }
                            self.dispatch_stream_queue_locked(
                                &mut state,
                                vhost,
                                qname,
                                slog,
                                &mut events,
                            );
                            if replicate {
                                replicated_enqueues.push((qname.clone(), None, None));
                            }
                        }

                        let mut zero_ttl_queues: Vec<String> = Vec::new();
                        for qname in &target_queues {
                            if stream_set.contains(qname.as_str()) || quorum_failed.contains(qname)
                            {
                                continue;
                            }
                            let Some(limits) = state.effective_queue_limits(vhost, qname) else {
                                continue;
                            };
                            let Some(q) = state.queues.get_mut(&(vhost.to_owned(), qname.clone()))
                            else {
                                continue;
                            };
                            if q.meta.queue_type == QueueType::Stream {
                                continue;
                            }

                            let will_exceed_len = limits
                                .max_length
                                .is_some_and(|ml| q.store.len() + 1 > ml);
                            let will_exceed_bytes = limits
                                .max_length_bytes
                                .is_some_and(|mb| q.store.total_bytes() + req.body.len() > mb);

                            if quorum_pre_rejected.contains(qname)
                                || ((will_exceed_len || will_exceed_bytes)
                                    && matches!(
                                        limits.overflow,
                                        OverflowBehavior::RejectPublish
                                            | OverflowBehavior::RejectPublishDlx
                                    ))
                            {
                                rejected_any = true;
                                // If Phase 1.5 already committed `pre_id` to Raft followers before
                                // a concurrent requeue or policy change filled the queue, emit a
                                // compensating Ack so followers discard the rejected entry too.
                                if quorum_committed.contains(qname)
                                    && track_repl
                                    && let Some(&(pre_id, _)) = quorum_prealloc.get(qname)
                                {
                                    state.pending_replicated_cmds.push(RmqCommand::Ack {
                                        vhost: vhost.to_owned(),
                                        queue: qname.clone(),
                                        message_id: pre_id,
                                    });
                                }
                                if limits.overflow == OverflowBehavior::RejectPublishDlx
                                    && let Some(dlx) = &limits.dlx
                                {
                                    dead_letters.push(DeadLetterTask {
                                        vhost: vhost.to_owned(),
                                        dlx_exchange: dlx.clone(),
                                        dlx_routing_key: limits
                                            .dlx_routing_key
                                            .clone()
                                            .unwrap_or_else(|| req.routing_key.clone()),
                                        source_queue: qname.clone(),
                                        original_exchange: req.exchange.clone(),
                                        original_routing_key: req.routing_key.clone(),
                                        reason: "maxlen",
                                        storage: MessageStorage::Memory(Arc::clone(
                                            &in_mem_payload,
                                        )),
                                    });
                                }
                                continue;
                            }

                            let effective_ttl = match (limits.message_ttl_ms, msg_exp_ms) {
                                (Some(a), Some(b)) => Some(a.min(b)),
                                (Some(a), None) => Some(a),
                                (None, Some(b)) => Some(b),
                                (None, None) => None,
                            };
                            let (msg_id, expire_at_ms) =
                                if let Some(&(pre_id, pre_exp)) = quorum_prealloc.get(qname) {
                                    // For TTL=0, anchor expiry to Phase 3 `now_ms` so a >=1ms
                                    // `quorum_hook` commit never expires the message before
                                    // immediate delivery to a waiting consumer.
                                    let exp = if effective_ttl == Some(0) {
                                        Some(now_ms)
                                    } else {
                                        pre_exp
                                    };
                                    (pre_id, exp)
                                } else {
                                    (
                                        self.next_msg_id.fetch_add(1, Ordering::Relaxed),
                                        effective_ttl.map(|t| now_ms.saturating_add(t)),
                                    )
                                };
                            if effective_ttl == Some(0) {
                                zero_ttl_queues.push(qname.clone());
                            }

                            let persist_here = q.meta.durable
                                && !q.meta.exclusive
                                && (req.properties.is_persistent()
                                    || q.meta.queue_type == QueueType::Quorum);

                            let (persisted_in_kv, storage) = match (persist_here, disk_loc) {
                                (true, Some(loc)) => {
                                    let pe = PersistedQueueEntry {
                                        msg_id,
                                        log_offset: loc.offset,
                                        log_bytes: loc.total_bytes,
                                        exchange: req.exchange.clone(),
                                        routing_key: req.routing_key.clone(),
                                        priority,
                                        redelivered: false,
                                        delivery_count: 0,
                                        enqueue_ts_ms: now_ms,
                                        expire_at_ms,
                                        body_len: req.body.len(),
                                    };
                                    kv_ops.push(put_qmsg_op(vhost, qname, &pe)?);
                                    let cached = if req.body.len() <= MAX_HOT_CACHED_DISK_BODY
                                        && q.store.len() < MAX_HOT_CACHED_QUEUE_DEPTH
                                    {
                                        Some(Arc::clone(&in_mem_payload))
                                    } else {
                                        None
                                    };
                                    (
                                        true,
                                        MessageStorage::Disk {
                                            log_offset: loc.offset,
                                            log_bytes: loc.total_bytes,
                                            body_len: req.body.len(),
                                            cached,
                                        },
                                    )
                                }
                                _ => (false, MessageStorage::Memory(Arc::clone(&in_mem_payload))),
                            };

                            q.store.push_back(
                                QueueItem {
                                    msg_id,
                                    exchange: req.exchange.clone(),
                                    routing_key: req.routing_key.clone(),
                                    priority,
                                    redelivered: false,
                                    delivery_count: 0,
                                    origin_connection_id: origin_conn_id,
                                    enqueue_ts_ms: now_ms,
                                    expire_at_ms,
                                    persisted_in_kv,
                                    storage,
                                },
                                limits.max_priority,
                            );
                            q.messages_published += 1;
                            q.touch();

                            if replicate && !quorum_committed.contains(qname) {
                                replicated_enqueues.push((
                                    qname.clone(),
                                    Some(msg_id),
                                    expire_at_ms,
                                ));
                            }

                            // Enforce drop-head overflow limits.
                            if limits.overflow == OverflowBehavior::DropHead {
                                let mut dropped_ids = Vec::new();
                                while limits.max_length.is_some_and(|ml| q.store.len() > ml)
                                    || limits
                                        .max_length_bytes
                                        .is_some_and(|mb| q.store.total_bytes() > mb)
                                {
                                    let Some(dropped) = q.store.pop_oldest() else {
                                        break;
                                    };
                                    if dropped.persisted_in_kv {
                                        kv_ops.push(del_qmsg_op(vhost, qname, dropped.msg_id));
                                    }
                                    if track_repl {
                                        dropped_ids.push(dropped.msg_id);
                                    }
                                    if let Some(dlx) = &limits.dlx {
                                        dead_letters.push(DeadLetterTask {
                                            vhost: vhost.to_owned(),
                                            dlx_exchange: dlx.clone(),
                                            dlx_routing_key: limits
                                                .dlx_routing_key
                                                .clone()
                                                .unwrap_or_else(|| dropped.routing_key.clone()),
                                            source_queue: qname.clone(),
                                            original_exchange: dropped.exchange,
                                            original_routing_key: dropped.routing_key,
                                            reason: "maxlen",
                                            storage: dropped.storage,
                                        });
                                    }
                                }
                                for dropped_id in dropped_ids {
                                    state.pending_replicated_cmds.push(RmqCommand::Ack {
                                        vhost: vhost.to_owned(),
                                        queue: qname.clone(),
                                        message_id: dropped_id,
                                    });
                                }
                            }
                        }

                        if !kv_ops.is_empty() {
                            kv_receipt = Some(self.kv.enqueue_batch(kv_ops)?);
                        }

                        let dispatch_now = if zero_ttl_queues.is_empty() {
                            now_ms
                        } else {
                            // Allow `x-message-ttl = 0` messages to deliver immediately to ready consumers.
                            now_ms.saturating_sub(1)
                        };
                        for qname in &target_queues {
                            if !stream_set.contains(qname.as_str())
                                && let Some(r) = self.dispatch_queue_locked_at(
                                    &mut state,
                                    vhost,
                                    qname,
                                    dispatch_now,
                                    &mut events,
                                )
                            {
                                kv_receipt = Some(r);
                            }
                        }
                        // Expire any `x-message-ttl = 0` messages that could not be delivered immediately.
                        if !zero_ttl_queues.is_empty() {
                            let mut z_kv_ops = Vec::new();
                            for qname in &zero_ttl_queues {
                                let Some(limits) = state.effective_queue_limits(vhost, qname) else {
                                    continue;
                                };
                                let mut expired_ids = Vec::new();
                                if let Some(q) =
                                    state.queues.get_mut(&(vhost.to_owned(), qname.clone()))
                                {
                                    for ex_item in q.store.drain_expired(now_ms) {
                                        if ex_item.persisted_in_kv {
                                            z_kv_ops.push(del_qmsg_op(vhost, qname, ex_item.msg_id));
                                        }
                                        if track_repl {
                                            expired_ids.push(ex_item.msg_id);
                                        }
                                        if let Some(dlx) = &limits.dlx {
                                            dead_letters.push(DeadLetterTask {
                                                vhost: vhost.to_owned(),
                                                dlx_exchange: dlx.clone(),
                                                dlx_routing_key: limits
                                                    .dlx_routing_key
                                                    .clone()
                                                    .unwrap_or_else(|| ex_item.routing_key.clone()),
                                                source_queue: qname.clone(),
                                                original_exchange: ex_item.exchange,
                                                original_routing_key: ex_item.routing_key,
                                                reason: "expired",
                                                storage: ex_item.storage,
                                            });
                                        }
                                    }
                                }
                                for expired_id in expired_ids {
                                    state.pending_replicated_cmds.push(RmqCommand::Ack {
                                        vhost: vhost.to_owned(),
                                        queue: qname.clone(),
                                        message_id: expired_id,
                                    });
                                }
                            }
                            if !z_kv_ops.is_empty() {
                                kv_receipt = Some(self.kv.enqueue_batch(z_kv_ops)?);
                            }
                        }
                        if !dead_letters.is_empty() {
                            self.in_flight_dead_letters.fetch_add(1, Ordering::AcqRel);
                            dl_guard = Some(InFlightDiskGuard(&self.in_flight_dead_letters));
                        }
                        pending_repl_cmds = std::mem::take(&mut state.pending_replicated_cmds);
                    }

                    PublishOutcome {
                        routed: true,
                        rejected_by_overflow: rejected_any,
                        delayed: false,
                        returned: None,
                    }
                }
            }
        };

        if let Some(receipt) = kv_receipt {
            receipt.wait().await?;
        }
        drop(quorum_res_guard);
        drop(disk_guard);
        flush_events(events);

        // Emit Enqueue BEFORE any Ack/Drop/Expiry commands generated during the same publish so
        // followers observe exact causal ordering!
        if replicate && self.has_replication_hook() {
            for (qname, msg_id, expire_at_ms) in replicated_enqueues {
                self.emit_replication(RmqCommand::Enqueue {
                    vhost: vhost.to_owned(),
                    queue: qname,
                    exchange: orig_exchange.clone(),
                    routing_key: orig_routing_key.clone(),
                    properties: Box::new(in_mem_payload.properties.clone()),
                    body: in_mem_payload.body.to_vec(),
                    message_id: msg_id,
                    expire_at_ms,
                })?;
            }
        }
        self.flush_replicated_cmds(pending_repl_cmds);

        Ok((outcome, dead_letters, dl_guard, quorum_commit_err))
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue_direct_replicated(
        &self,
        vhost: &str,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        properties: BasicProperties,
        body: Bytes,
        replicated_msg_id: Option<u64>,
        replicated_expire_at_ms: Option<u64>,
    ) -> RmqResult<()> {
        let (is_stream, needs_disk) = {
            let state = self.state.lock();
            match state.queues.get(&(vhost.to_owned(), queue.to_owned())) {
                Some(q) if q.meta.queue_type == QueueType::Stream => (true, false),
                Some(q) => (
                    false,
                    q.meta.durable
                        && !q.meta.exclusive
                        && (properties.is_persistent() || q.meta.queue_type == QueueType::Quorum),
                ),
                None => (false, false),
            }
        };

        if is_stream {
            let slog_opt = self
                .streams
                .read()
                .get(&(vhost.to_owned(), queue.to_owned()))
                .cloned();
            if let Some(slog) = slog_opt {
                match slog.append(exchange, routing_key, &properties, &body).await {
                    Ok(_) => {}
                    // Benign concurrent delete of this stream queue (matches Classic/Quorum
                    // concurrent-delete behavior below and avoids misclassifying a deleted
                    // stream as a fatal AMQP 541 error in ClusterBridge).
                    Err(RustMqError::Shutdown(_)) if slog.is_deleted() => return Ok(()),
                    Err(e) => return Err(e.into()),
                }
                let mut events = Vec::new();
                {
                    let mut state = self.state.lock();
                    if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) {
                        q.messages_published += 1;
                        q.touch();
                    }
                    self.dispatch_stream_queue_locked(&mut state, vhost, queue, &slog, &mut events);
                }
                flush_events(events);
            }
            return Ok(());
        }

        let disk_guard = if needs_disk {
            self.in_flight_disk_publishes.fetch_add(1, Ordering::AcqRel);
            Some(InFlightDiskGuard(&self.in_flight_disk_publishes))
        } else {
            None
        };
        let disk_loc = if needs_disk {
            let encoded = encode_log_payload(&properties, &body)?;
            Some(self.log.append(encoded).await?)
        } else {
            None
        };

        let mut events = Vec::new();
        let kv_receipt: Option<KvCommitReceipt> = {
            let mut state = self.state.lock();
            let Some(limits) = state.effective_queue_limits(vhost, queue) else {
                return Ok(());
            };
            let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) else {
                return Ok(());
            };
            let msg_id = match replicated_msg_id {
                Some(id) => {
                    self.next_msg_id
                        .fetch_max(id.saturating_add(1), Ordering::Relaxed);
                    id
                }
                None => self.next_msg_id.fetch_add(1, Ordering::Relaxed),
            };
            let now_ms = now_millis();
            let priority = properties.priority.unwrap_or(0);
            let expire_at_ms = replicated_expire_at_ms.or_else(|| {
                let effective_ttl = match (limits.message_ttl_ms, properties.expiration_ms()) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                effective_ttl.map(|t| now_ms.saturating_add(t))
            });
            let mut receipt: Option<KvCommitReceipt> = None;
            let (persisted, storage) = match disk_loc {
                Some(loc) => {
                    let body_len = body.len();
                    let pe = PersistedQueueEntry {
                        msg_id,
                        log_offset: loc.offset,
                        log_bytes: loc.total_bytes,
                        exchange: exchange.to_owned(),
                        routing_key: routing_key.to_owned(),
                        priority,
                        redelivered: false,
                        delivery_count: 0,
                        enqueue_ts_ms: now_ms,
                        expire_at_ms,
                        body_len,
                    };
                    let op = put_qmsg_op(vhost, queue, &pe)?;
                    receipt = Some(self.kv.enqueue_batch(vec![op])?);
                    let cached = if body_len <= MAX_HOT_CACHED_DISK_BODY
                        && q.store.len() < MAX_HOT_CACHED_QUEUE_DEPTH
                    {
                        Some(Arc::new(InMemoryPayload { properties, body }))
                    } else {
                        None
                    };
                    (
                        true,
                        MessageStorage::Disk {
                            log_offset: loc.offset,
                            log_bytes: loc.total_bytes,
                            body_len,
                            cached,
                        },
                    )
                }
                None => (
                    false,
                    MessageStorage::Memory(Arc::new(InMemoryPayload { properties, body })),
                ),
            };
            q.store.push_back(
                QueueItem {
                    msg_id,
                    exchange: exchange.to_owned(),
                    routing_key: routing_key.to_owned(),
                    priority,
                    redelivered: false,
                    delivery_count: 0,
                    origin_connection_id: None,
                    enqueue_ts_ms: now_ms,
                    expire_at_ms,
                    persisted_in_kv: persisted,
                    storage,
                },
                limits.max_priority,
            );
            q.messages_published += 1;
            if let Some(r) = self.dispatch_queue_locked_inner(
                &mut state,
                vhost,
                queue,
                now_ms,
                false,
                &mut events,
            ) {
                receipt = Some(r);
            }
            receipt
        };
        if let Some(receipt) = kv_receipt {
            receipt.wait().await?;
        }
        drop(disk_guard);
        flush_events(events);
        Ok(())
    }

    pub async fn basic_get(
        &self,
        conn_id: u64,
        channel_id: u16,
        queue: &str,
        no_ack: bool,
    ) -> RmqResult<Option<GetMessageResult>> {
        let mut dead_letters = Vec::new();
        let mut dl_guard: Option<InFlightDiskGuard<'_>> = None;
        let res = {
            let mut state = self.state.lock();
            let (vhost, user) = {
                let Some(ch) = state.channels.get(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 70, "channel not open"));
                };
                (ch.vhost.clone(), ch.user.clone())
            };
            state.check_conn_permission(
                Some(conn_id),
                Some(&user),
                &vhost,
                queue,
                PermissionKind::Read,
                (60, 70),
            )?;

            let Some(limits) = state.effective_queue_limits(&vhost, queue) else {
                return Err(AmqpError::not_found(
                    60,
                    70,
                    format!("NOT_FOUND - no queue '{queue}' in vhost '{vhost}'"),
                ));
            };

            let now_ms = now_millis();
            let track_repl = self.has_replication_hook();
            let mut kv_ops = Vec::new();
            let mut repl_acks = Vec::new();
            let popped = {
                let q = state
                    .queues
                    .get_mut(&(vhost.clone(), queue.to_owned()))
                    .expect("queue checked");
                if q.meta.exclusive && q.meta.owner_connection_id != Some(conn_id) {
                    return Err(AmqpError::resource_locked(
                        60,
                        70,
                        format!("RESOURCE_LOCKED - cannot get from exclusive queue '{queue}'"),
                    ));
                }
                if q.meta.queue_type == QueueType::Stream {
                    return Err(AmqpError::precondition_failed(
                        60,
                        70,
                        format!("PRECONDITION_FAILED - cannot basic.get from stream queue '{queue}'"),
                    ));
                }

                // Lazily expire head items before returning.
                let expired = q.store.drain_expired(now_ms);
                for ex_item in expired {
                    if ex_item.persisted_in_kv {
                        kv_ops.push(del_qmsg_op(&vhost, queue, ex_item.msg_id));
                    }
                    if track_repl {
                        repl_acks.push(ex_item.msg_id);
                    }
                    if let Some(dlx) = &limits.dlx {
                        dead_letters.push(DeadLetterTask {
                            vhost: vhost.clone(),
                            dlx_exchange: dlx.clone(),
                            dlx_routing_key: limits
                                .dlx_routing_key
                                .clone()
                                .unwrap_or_else(|| ex_item.routing_key.clone()),
                            source_queue: queue.to_owned(),
                            original_exchange: ex_item.exchange,
                            original_routing_key: ex_item.routing_key,
                            reason: "expired",
                            storage: ex_item.storage,
                        });
                    }
                }

                let item = q.store.pop_front();
                let remaining = q.store.len() as u32;
                let instance_id = q.instance_id;
                // Per RabbitMQ spec, basic.get counts as queue usage even when the queue is empty.
                q.touch();
                item.map(|it| (it, remaining, instance_id))
            };

            let out = if let Some((item, remaining, queue_instance_id)) = popped {
                // Load payload BEFORE incrementing unacked_count so a storage read failure never
                // leaks unacked_count or strands KV entries.
                let (mut properties, body) = match self.load_storage_payload(&item.storage) {
                    Ok(pair) => pair,
                    Err(e) => {
                        if item.persisted_in_kv {
                            kv_ops.push(del_qmsg_op(&vhost, queue, item.msg_id));
                        }
                        if track_repl {
                            repl_acks.push(item.msg_id);
                        }
                        if !kv_ops.is_empty() {
                            let _ = self.kv.write_batch(&kv_ops);
                        }
                        for msg_id in repl_acks {
                            state.pending_replicated_cmds.push(RmqCommand::Ack {
                                vhost: vhost.clone(),
                                queue: queue.to_owned(),
                                message_id: msg_id,
                            });
                        }
                        let repl_cmds = std::mem::take(&mut state.pending_replicated_cmds);
                        drop(state);
                        self.flush_replicated_cmds(repl_cmds);
                        return Err(e);
                    }
                };
                if let Some(q) = state.queues.get_mut(&(vhost.clone(), queue.to_owned())) {
                    q.messages_get += 1;
                    if !no_ack {
                        q.unacked_count += 1;
                    }
                }
                if item.delivery_count > 0 {
                    properties
                        .headers
                        .get_or_insert_with(FieldTable::new)
                        .insert(
                            "x-delivery-count".into(),
                            FieldValue::LongLongInt(item.delivery_count as i64),
                        );
                }
                let ch = state
                    .channels
                    .get_mut(&(conn_id, channel_id))
                    .expect("channel open");
                let delivery_tag = ch.next_delivery_tag;
                ch.next_delivery_tag += 1;

                if no_ack {
                    if item.persisted_in_kv {
                        kv_ops.push(del_qmsg_op(&vhost, queue, item.msg_id));
                    }
                    if track_repl {
                        repl_acks.push(item.msg_id);
                    }
                } else {
                    ch.insert_unacked(
                        delivery_tag,
                        UnackedEntry {
                            queue_name: queue.to_owned(),
                            queue_instance_id,
                            consumer_tag: String::new(),
                            item: item.clone(),
                        },
                    );
                }

                Some(GetMessageResult {
                    delivery_tag,
                    redelivered: item.redelivered,
                    exchange: item.exchange,
                    routing_key: item.routing_key,
                    message_count: remaining,
                    properties,
                    body,
                })
            } else {
                None
            };

            let kv_receipt = if !kv_ops.is_empty() {
                Some(self.kv.enqueue_batch(kv_ops)?)
            } else {
                None
            };
            for msg_id in repl_acks {
                state.pending_replicated_cmds.push(RmqCommand::Ack {
                    vhost: vhost.clone(),
                    queue: queue.to_owned(),
                    message_id: msg_id,
                });
            }
            if !dead_letters.is_empty() {
                self.in_flight_dead_letters.fetch_add(1, Ordering::AcqRel);
                dl_guard = Some(InFlightDiskGuard(&self.in_flight_dead_letters));
            }
            (out, kv_receipt, std::mem::take(&mut state.pending_replicated_cmds))
        };

        let (res, kv_receipt, repl_cmds) = res;
        if let Some(receipt) = kv_receipt {
            receipt.wait().await?;
        }
        self.flush_replicated_cmds(repl_cmds);
        if !dead_letters.is_empty() {
            self.process_dead_letters(dead_letters).await;
        }
        drop(dl_guard);
        Ok(res)
    }

    /// Management API `POST /api/queues/{vhost}/{name}/get` supporting count & ackmode.
    pub async fn management_get_messages(
        &self,
        user: &str,
        vhost: &str,
        queue: &str,
        count: usize,
        requeue: bool,
        reject: bool,
    ) -> RmqResult<Vec<GetMessageResult>> {
        self.management_get_messages_inner(
            Some(user),
            None,
            vhost,
            queue,
            count,
            requeue,
            reject,
            MAX_MANAGEMENT_GET_BYTES,
        )
        .await
    }

    /// Management API queue get authenticated with a full `UserMeta` (session-isolated JWT).
    pub async fn management_get_messages_as(
        &self,
        user: &UserMeta,
        vhost: &str,
        queue: &str,
        count: usize,
        requeue: bool,
        reject: bool,
    ) -> RmqResult<Vec<GetMessageResult>> {
        self.management_get_messages_as_bounded(
            user,
            vhost,
            queue,
            count,
            requeue,
            reject,
            MAX_MANAGEMENT_GET_BYTES,
        )
        .await
    }

    /// Bounded variant of `management_get_messages_as` capping total returned payload bytes
    /// before popping additional messages so unreturned messages are never lost.
    #[allow(clippy::too_many_arguments)]
    pub async fn management_get_messages_as_bounded(
        &self,
        user: &UserMeta,
        vhost: &str,
        queue: &str,
        count: usize,
        requeue: bool,
        reject: bool,
        max_bytes: usize,
    ) -> RmqResult<Vec<GetMessageResult>> {
        self.management_get_messages_inner(
            None,
            Some(user),
            vhost,
            queue,
            count,
            requeue,
            reject,
            max_bytes,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn management_get_messages_inner(
        &self,
        user: Option<&str>,
        user_meta: Option<&UserMeta>,
        vhost: &str,
        queue: &str,
        count: usize,
        requeue: bool,
        reject: bool,
        max_bytes: usize,
    ) -> RmqResult<Vec<GetMessageResult>> {
        let mut dead_letters = Vec::new();
        let mut results = Vec::new();
        let dl_guard = {
            let mut state = self.state.lock();
            if let Some(um) = user_meta {
                state.check_user_meta_permission(um, vhost, queue, PermissionKind::Read, 60, 70)?;
            } else {
                state.check_permission(user, vhost, queue, PermissionKind::Read, 60, 70)?;
            }
            let Some(limits) = state.effective_queue_limits(vhost, queue) else {
                return Err(AmqpError::not_found(
                    60,
                    70,
                    format!("NOT_FOUND - no queue '{queue}' in vhost '{vhost}'"),
                ));
            };

            let now_ms = now_millis();
            let track_repl = self.has_replication_hook();
            let mut kv_ops = Vec::new();
            let mut repl_acks = Vec::new();
            let mut to_requeue = Vec::new();

            if let Some(q) = state.queues.get_mut(&(vhost.to_owned(), queue.to_owned())) {
                if q.meta.exclusive {
                    return Err(AmqpError::resource_locked(
                        60,
                        70,
                        format!("RESOURCE_LOCKED - cannot get from exclusive queue '{queue}'"),
                    ));
                }
                if q.meta.queue_type == QueueType::Stream {
                    if let Some(slog) = self
                        .streams
                        .read()
                        .get(&(vhost.to_owned(), queue.to_owned()))
                        .cloned()
                    {
                        let mut cursor = slog.first_offset();
                        let next = slog.next_offset();
                        let mut total_bytes = 0usize;
                        while results.len() < count && cursor < next {
                            if !results.is_empty() && total_bytes >= max_bytes {
                                break;
                            }
                            let batch_want = (count - results.len()).min(64);
                            let records = slog.read_records(cursor, batch_want)?;
                            if records.is_empty() {
                                break;
                            }
                            for rec in records {
                                if !results.is_empty()
                                    && total_bytes.saturating_add(rec.entry.body.len()) > max_bytes
                                {
                                    cursor = next;
                                    break;
                                }
                                cursor = rec.entry.offset + 1;
                                total_bytes = total_bytes.saturating_add(rec.entry.body.len());
                                let remaining = next.saturating_sub(rec.entry.offset + 1) as u32;
                                q.messages_get += 1;
                                let dtag = (results.len() + 1) as u64;
                                results.push(GetMessageResult {
                                    delivery_tag: dtag,
                                    redelivered: false,
                                    exchange: rec.exchange,
                                    routing_key: rec.routing_key,
                                    message_count: remaining,
                                    properties: rec.entry.properties,
                                    body: rec.entry.body,
                                });
                            }
                        }
                        if !results.is_empty() {
                            q.touch();
                        }
                    }
                    return Ok(results);
                }
                let expired = q.store.drain_expired(now_ms);
                for ex_item in expired {
                    if ex_item.persisted_in_kv {
                        kv_ops.push(del_qmsg_op(vhost, queue, ex_item.msg_id));
                    }
                    if track_repl {
                        repl_acks.push(ex_item.msg_id);
                    }
                    if let Some(dlx) = &limits.dlx {
                        dead_letters.push(DeadLetterTask {
                            vhost: vhost.to_owned(),
                            dlx_exchange: dlx.clone(),
                            dlx_routing_key: limits
                                .dlx_routing_key
                                .clone()
                                .unwrap_or_else(|| ex_item.routing_key.clone()),
                            source_queue: queue.to_owned(),
                            original_exchange: ex_item.exchange,
                            original_routing_key: ex_item.routing_key,
                            reason: "expired",
                            storage: ex_item.storage,
                        });
                    }
                }

                let mut load_err = None;
                let mut total_bytes = 0usize;
                for i in 0..count {
                    if !results.is_empty() && total_bytes >= max_bytes {
                        break;
                    }
                    let Some(mut item) = q.store.pop_front() else {
                        break;
                    };
                    let (mut properties, body) = match self.load_storage_payload(&item.storage) {
                        Ok(pair) => pair,
                        Err(e) => {
                            if requeue {
                                to_requeue.push(item);
                            } else {
                                if item.persisted_in_kv {
                                    kv_ops.push(del_qmsg_op(vhost, queue, item.msg_id));
                                }
                                if track_repl {
                                    repl_acks.push(item.msg_id);
                                }
                            }
                            load_err = Some(e);
                            break;
                        }
                    };
                    if !results.is_empty()
                        && total_bytes.saturating_add(body.len()) > max_bytes
                    {
                        // Leave this message untouched in the queue so requeue=false never loses data.
                        q.store.push_front(item, limits.max_priority);
                        break;
                    }
                    total_bytes = total_bytes.saturating_add(body.len());
                    if item.delivery_count > 0 {
                        properties
                            .headers
                            .get_or_insert_with(FieldTable::new)
                            .insert(
                                "x-delivery-count".into(),
                                FieldValue::LongLongInt(item.delivery_count as i64),
                            );
                    }
                    let remaining = q.store.len() as u32;
                    q.messages_get += 1;

                    results.push(GetMessageResult {
                        delivery_tag: (i + 1) as u64,
                        redelivered: item.redelivered,
                        exchange: item.exchange.clone(),
                        routing_key: item.routing_key.clone(),
                        message_count: remaining,
                        properties,
                        body,
                    });

                    if requeue {
                        item.redelivered = true;
                        if q.meta.queue_type == QueueType::Quorum {
                            item.delivery_count = item.delivery_count.saturating_add(1);
                            if limits
                                .delivery_limit
                                .is_some_and(|dl| item.delivery_count >= dl)
                            {
                                if item.persisted_in_kv {
                                    kv_ops.push(del_qmsg_op(vhost, queue, item.msg_id));
                                }
                                if track_repl {
                                    repl_acks.push(item.msg_id);
                                }
                                if let Some(dlx) = &limits.dlx {
                                    dead_letters.push(DeadLetterTask {
                                        vhost: vhost.to_owned(),
                                        dlx_exchange: dlx.clone(),
                                        dlx_routing_key: limits
                                            .dlx_routing_key
                                            .clone()
                                            .unwrap_or_else(|| item.routing_key.clone()),
                                        source_queue: queue.to_owned(),
                                        original_exchange: item.exchange,
                                        original_routing_key: item.routing_key,
                                        reason: "delivery_limit",
                                        storage: item.storage,
                                    });
                                }
                                continue;
                            }
                        }
                        // Persist updated redelivered / delivery_count metadata to KV so durable
                        // queues do not lose redelivery state across broker restarts.
                        if item.persisted_in_kv
                            && let MessageStorage::Disk {
                                log_offset,
                                log_bytes,
                                body_len,
                                ..
                            } = item.storage
                        {
                            let pe = PersistedQueueEntry {
                                msg_id: item.msg_id,
                                log_offset,
                                log_bytes,
                                exchange: item.exchange.clone(),
                                routing_key: item.routing_key.clone(),
                                priority: item.priority,
                                redelivered: item.redelivered,
                                delivery_count: item.delivery_count,
                                enqueue_ts_ms: item.enqueue_ts_ms,
                                expire_at_ms: item.expire_at_ms,
                                body_len,
                            };
                            kv_ops.push(put_qmsg_op(vhost, queue, &pe)?);
                        }
                        to_requeue.push(item);
                    } else {
                        if item.persisted_in_kv {
                            kv_ops.push(del_qmsg_op(vhost, queue, item.msg_id));
                        }
                        if track_repl {
                            repl_acks.push(item.msg_id);
                        }
                        if reject && let Some(dlx) = &limits.dlx {
                            dead_letters.push(DeadLetterTask {
                                vhost: vhost.to_owned(),
                                dlx_exchange: dlx.clone(),
                                dlx_routing_key: limits
                                    .dlx_routing_key
                                    .clone()
                                    .unwrap_or_else(|| item.routing_key.clone()),
                                source_queue: queue.to_owned(),
                                original_exchange: item.exchange,
                                original_routing_key: item.routing_key,
                                reason: "rejected",
                                storage: item.storage,
                            });
                        }
                    }
                }

                for item in to_requeue.into_iter().rev() {
                    q.store.push_front(item, limits.max_priority);
                }
                q.touch();
                if let Some(err) = load_err {
                    if !kv_ops.is_empty() {
                        let _ = self.kv.write_batch(&kv_ops);
                    }
                    for msg_id in repl_acks {
                        state.pending_replicated_cmds.push(RmqCommand::Ack {
                            vhost: vhost.to_owned(),
                            queue: queue.to_owned(),
                            message_id: msg_id,
                        });
                    }
                    let repl_cmds = std::mem::take(&mut state.pending_replicated_cmds);
                    drop(state);
                    self.flush_replicated_cmds(repl_cmds);
                    return Err(err);
                }
            }

            let kv_receipt = if !kv_ops.is_empty() {
                Some(self.kv.enqueue_batch(kv_ops)?)
            } else {
                None
            };
            for msg_id in repl_acks {
                state.pending_replicated_cmds.push(RmqCommand::Ack {
                    vhost: vhost.to_owned(),
                    queue: queue.to_owned(),
                    message_id: msg_id,
                });
            }
            let repl_cmds = std::mem::take(&mut state.pending_replicated_cmds);
            let guard = if !dead_letters.is_empty() {
                self.in_flight_dead_letters.fetch_add(1, Ordering::AcqRel);
                Some(InFlightDiskGuard(&self.in_flight_dead_letters))
            } else {
                None
            };
            (guard, kv_receipt, repl_cmds)
        };

        let (dl_guard, kv_receipt, repl_cmds) = dl_guard;
        if let Some(receipt) = kv_receipt {
            receipt.wait().await?;
        }
        self.flush_replicated_cmds(repl_cmds);
        if !dead_letters.is_empty() {
            self.process_dead_letters(dead_letters).await;
        }
        drop(dl_guard);
        Ok(results)
    }

    pub fn basic_ack(
        &self,
        conn_id: u64,
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
    ) -> RmqResult<()> {
        {
            let mut state = self.state.lock();
            let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                return Err(AmqpError::channel_error(60, 80, "channel not open"));
            };
            if ch.tx_mode {
                validate_delivery_tag(ch, delivery_tag, multiple, 60, 80)?;
                if ch.tx_actions.len() >= MAX_TX_ACTIONS {
                    return Err(AmqpError::resource_locked(
                        60,
                        80,
                        "RESOURCE_LOCKED - transaction buffer limit exceeded",
                    ));
                }
                ch.tx_actions.push(TxAction::Ack {
                    delivery_tag,
                    multiple,
                });
                return Ok(());
            }
        }
        self.apply_ack(conn_id, channel_id, delivery_tag, multiple)
    }

    /// Pipelined batch `Basic.Ack` handler that processes consecutive acks on the same channel
    /// under one lock acquisition and enqueues KV deletes non-blockingly onto the WAL writer.
    pub fn basic_ack_batch(
        &self,
        conn_id: u64,
        channel_id: u16,
        acks: &[(u64, bool)],
    ) -> RmqResult<()> {
        if acks.is_empty() {
            return Ok(());
        }
        if acks.len() == 1 {
            let (dtag, mult) = acks[0];
            return self.basic_ack(conn_id, channel_id, dtag, mult);
        }
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let is_tx = {
                let Some(ch) = state.channels.get(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 80, "channel not open"));
                };
                ch.tx_mode
            };
            if is_tx {
                drop(state);
                for &(dtag, mult) in acks {
                    self.basic_ack(conn_id, channel_id, dtag, mult)?;
                }
                return Ok(());
            }

            let mut all_acked = Vec::new();
            let (vhost, subscribed_queues) = {
                let ch = state
                    .channels
                    .get_mut(&(conn_id, channel_id))
                    .expect("channel open");
                for &(delivery_tag, multiple) in acks {
                    validate_delivery_tag(ch, delivery_tag, multiple, 60, 80)?;
                    all_acked.extend(take_unacked_entries(ch, delivery_tag, multiple));
                }
                let subs: Vec<String> = ch.consumers.values().cloned().collect();
                (ch.vhost.clone(), subs)
            };

            let track_repl = self.has_replication_hook();
            let mut kv_ops = Vec::new();
            let mut affected_queues: HashSet<String> = subscribed_queues.into_iter().collect();

            for entry in all_acked {
                affected_queues.insert(entry.queue_name.clone());
                let mut replicated_ack: Option<(String, u64)> = None;
                if let Some(q) = state
                    .queues
                    .get_mut(&(vhost.clone(), entry.queue_name.clone()))
                {
                    if q.instance_id != entry.queue_instance_id {
                        continue;
                    }
                    q.unacked_count = q.unacked_count.saturating_sub(1);
                    q.messages_acked += 1;
                    if q.meta.queue_type != QueueType::Stream {
                        if entry.item.persisted_in_kv {
                            kv_ops.push(del_qmsg_op(&vhost, &entry.queue_name, entry.item.msg_id));
                        }
                        if track_repl {
                            replicated_ack = Some((entry.queue_name.clone(), entry.item.msg_id));
                        }
                    }
                }
                if let Some((qname, msg_id)) = replicated_ack {
                    state.pending_replicated_cmds.push(RmqCommand::Ack {
                        vhost: vhost.clone(),
                        queue: qname,
                        message_id: msg_id,
                    });
                }
            }

            if !kv_ops.is_empty() {
                let _ = self.kv.enqueue_batch(kv_ops)?;
            }

            for qname in affected_queues {
                self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(())
    }

    fn apply_ack(
        &self,
        conn_id: u64,
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
    ) -> RmqResult<()> {
        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let (vhost, acked, subscribed_queues) = {
                let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 80, "channel not open"));
                };
                validate_delivery_tag(ch, delivery_tag, multiple, 60, 80)?;
                let removed = take_unacked_entries(ch, delivery_tag, multiple);
                let subs: Vec<String> = ch.consumers.values().cloned().collect();
                (ch.vhost.clone(), removed, subs)
            };

            let track_repl = self.has_replication_hook();
            let mut kv_ops = Vec::new();
            let mut affected_queues: HashSet<String> = subscribed_queues.into_iter().collect();

            for entry in acked {
                affected_queues.insert(entry.queue_name.clone());
                let mut replicated_ack: Option<(String, u64)> = None;
                if let Some(q) = state
                    .queues
                    .get_mut(&(vhost.clone(), entry.queue_name.clone()))
                {
                    if q.instance_id != entry.queue_instance_id {
                        // Queue was deleted and recreated; stale ack must not touch new instance.
                        continue;
                    }
                    q.unacked_count = q.unacked_count.saturating_sub(1);
                    q.messages_acked += 1;
                    if q.meta.queue_type != QueueType::Stream {
                        if entry.item.persisted_in_kv {
                            kv_ops.push(del_qmsg_op(&vhost, &entry.queue_name, entry.item.msg_id));
                        }
                        if track_repl {
                            replicated_ack = Some((entry.queue_name.clone(), entry.item.msg_id));
                        }
                    }
                }
                if let Some((qname, msg_id)) = replicated_ack {
                    state.pending_replicated_cmds.push(RmqCommand::Ack {
                        vhost: vhost.clone(),
                        queue: qname,
                        message_id: msg_id,
                    });
                }
            }

            if !kv_ops.is_empty() {
                // `Basic.Ack` is one-way in AMQP 0-9-1; enqueueing applies the delete to the
                // linearizable overlay immediately and lets the WAL Group Commit writer batch it
                // with concurrent publishes/acks without stalling `self.state.lock()`.
                let _ = self.kv.enqueue_batch(kv_ops)?;
            }

            for qname in affected_queues {
                self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(())
    }

    pub async fn basic_nack(
        &self,
        conn_id: u64,
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
        requeue: bool,
    ) -> RmqResult<()> {
        {
            let mut state = self.state.lock();
            let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                return Err(AmqpError::channel_error(60, 120, "channel not open"));
            };
            if ch.tx_mode {
                validate_delivery_tag(ch, delivery_tag, multiple, 60, 120)?;
                if ch.tx_actions.len() >= MAX_TX_ACTIONS {
                    return Err(AmqpError::resource_locked(
                        60,
                        120,
                        "RESOURCE_LOCKED - transaction buffer limit exceeded",
                    ));
                }
                ch.tx_actions.push(TxAction::Nack {
                    delivery_tag,
                    multiple,
                    requeue,
                });
                return Ok(());
            }
        }
        self.apply_nack(conn_id, channel_id, delivery_tag, multiple, requeue)
            .await
    }

    pub async fn basic_reject(
        &self,
        conn_id: u64,
        channel_id: u16,
        delivery_tag: u64,
        requeue: bool,
    ) -> RmqResult<()> {
        {
            let mut state = self.state.lock();
            let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                return Err(AmqpError::channel_error(60, 90, "channel not open"));
            };
            if ch.tx_mode {
                validate_delivery_tag(ch, delivery_tag, false, 60, 90)?;
                if ch.tx_actions.len() >= MAX_TX_ACTIONS {
                    return Err(AmqpError::resource_locked(
                        60,
                        90,
                        "RESOURCE_LOCKED - transaction buffer limit exceeded",
                    ));
                }
                ch.tx_actions.push(TxAction::Reject {
                    delivery_tag,
                    requeue,
                });
                return Ok(());
            }
        }
        self.apply_nack(conn_id, channel_id, delivery_tag, false, requeue)
            .await
    }

    async fn apply_nack(
        &self,
        conn_id: u64,
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
        requeue: bool,
    ) -> RmqResult<()> {
        let mut events = Vec::new();
        let mut dead_letters = Vec::new();

        let (dl_guard, kv_receipt, repl_cmds) = {
            let mut state = self.state.lock();
            let (vhost, removed, subscribed_queues) = {
                let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 120, "channel not open"));
                };
                validate_delivery_tag(ch, delivery_tag, multiple, 60, 120)?;
                let removed = take_unacked_entries(ch, delivery_tag, multiple);
                let subs: Vec<String> = ch.consumers.values().cloned().collect();
                (ch.vhost.clone(), removed, subs)
            };

            let track_repl = self.has_replication_hook();
            let mut kv_ops = Vec::new();
            let mut affected_queues: HashSet<String> = subscribed_queues.into_iter().collect();

            if requeue {
                for entry in removed.into_iter().rev() {
                    affected_queues.insert(entry.queue_name.clone());
                    let limits = state
                        .effective_queue_limits(&vhost, &entry.queue_name)
                        .unwrap_or_default();
                    let mut dropped_repl: Option<(String, u64)> = None;
                    if let Some(q) = state
                        .queues
                        .get_mut(&(vhost.clone(), entry.queue_name.clone()))
                    {
                        if q.instance_id != entry.queue_instance_id {
                            continue;
                        }
                        q.unacked_count = q.unacked_count.saturating_sub(1);
                        if q.meta.queue_type == QueueType::Stream {
                            continue;
                        }
                        let mut item = entry.item;
                        item.redelivered = true;
                        item.delivery_count = item.delivery_count.saturating_add(1);
                        if limits
                            .delivery_limit
                            .is_some_and(|lim| item.delivery_count >= lim)
                        {
                            if item.persisted_in_kv {
                                kv_ops.push(del_qmsg_op(&vhost, &entry.queue_name, item.msg_id));
                            }
                            if track_repl {
                                dropped_repl = Some((entry.queue_name.clone(), item.msg_id));
                            }
                            if let Some(dlx) = limits.dlx {
                                dead_letters.push(DeadLetterTask {
                                    vhost: vhost.clone(),
                                    dlx_exchange: dlx,
                                    dlx_routing_key: limits
                                        .dlx_routing_key
                                        .unwrap_or_else(|| item.routing_key.clone()),
                                    source_queue: entry.queue_name,
                                    original_exchange: item.exchange,
                                    original_routing_key: item.routing_key,
                                    reason: "delivery_limit",
                                    storage: item.storage,
                                });
                            }
                        } else {
                            q.messages_redelivered += 1;
                            if item.persisted_in_kv
                                && let MessageStorage::Disk {
                                    log_offset,
                                    log_bytes,
                                    body_len,
                                    ..
                                } = item.storage
                            {
                                let pe = PersistedQueueEntry {
                                    msg_id: item.msg_id,
                                    log_offset,
                                    log_bytes,
                                    exchange: item.exchange.clone(),
                                    routing_key: item.routing_key.clone(),
                                    priority: item.priority,
                                    redelivered: true,
                                    delivery_count: item.delivery_count,
                                    enqueue_ts_ms: item.enqueue_ts_ms,
                                    expire_at_ms: item.expire_at_ms,
                                    body_len,
                                };
                                kv_ops.push(put_qmsg_op(&vhost, &entry.queue_name, &pe)?);
                            }
                            q.store.push_front(item, limits.max_priority);
                        }
                    }
                    if let Some((qname, msg_id)) = dropped_repl {
                        state.pending_replicated_cmds.push(RmqCommand::Ack {
                            vhost: vhost.clone(),
                            queue: qname,
                            message_id: msg_id,
                        });
                    }
                }
            } else {
                for entry in removed {
                    affected_queues.insert(entry.queue_name.clone());
                    let limits = state
                        .effective_queue_limits(&vhost, &entry.queue_name)
                        .unwrap_or_default();
                    let matches_live = if let Some(q) = state
                        .queues
                        .get_mut(&(vhost.clone(), entry.queue_name.clone()))
                    {
                        if q.instance_id != entry.queue_instance_id {
                            continue;
                        }
                        q.unacked_count = q.unacked_count.saturating_sub(1);
                        q.meta.queue_type != QueueType::Stream
                    } else {
                        false
                    };
                    if !matches_live {
                        continue;
                    }
                    if entry.item.persisted_in_kv {
                        kv_ops.push(del_qmsg_op(&vhost, &entry.queue_name, entry.item.msg_id));
                    }
                    if track_repl {
                        state.pending_replicated_cmds.push(RmqCommand::Ack {
                            vhost: vhost.clone(),
                            queue: entry.queue_name.clone(),
                            message_id: entry.item.msg_id,
                        });
                    }
                    if let Some(dlx) = limits.dlx {
                        dead_letters.push(DeadLetterTask {
                            vhost: vhost.clone(),
                            dlx_exchange: dlx,
                            dlx_routing_key: limits
                                .dlx_routing_key
                                .unwrap_or_else(|| entry.item.routing_key.clone()),
                            source_queue: entry.queue_name,
                            original_exchange: entry.item.exchange,
                            original_routing_key: entry.item.routing_key,
                            reason: "rejected",
                            storage: entry.item.storage,
                        });
                    }
                }
            }

            let kv_receipt = if !kv_ops.is_empty() {
                Some(self.kv.enqueue_batch(kv_ops)?)
            } else {
                None
            };

            for qname in affected_queues {
                self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
            }
            let repl_cmds = std::mem::take(&mut state.pending_replicated_cmds);
            let guard = if !dead_letters.is_empty() {
                self.in_flight_dead_letters.fetch_add(1, Ordering::AcqRel);
                Some(InFlightDiskGuard(&self.in_flight_dead_letters))
            } else {
                None
            };
            (guard, kv_receipt, repl_cmds)
        };

        if let Some(receipt) = kv_receipt {
            receipt.wait().await?;
        }
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        if !dead_letters.is_empty() {
            self.process_dead_letters(dead_letters).await;
        }
        drop(dl_guard);
        Ok(())
    }

    pub fn basic_recover(&self, conn_id: u64, channel_id: u16, requeue: bool) -> RmqResult<()> {
        if !requeue {
            return Err(AmqpError::not_implemented(
                60,
                110,
                "NOT_IMPLEMENTED - requeue=false",
            ));
        }

        let mut events = Vec::new();
        let repl_cmds = {
            let mut state = self.state.lock();
            let (vhost, unacked) = {
                let Some(ch) = state.channels.get_mut(&(conn_id, channel_id)) else {
                    return Err(AmqpError::channel_error(60, 110, "channel not open"));
                };
                (ch.vhost.clone(), ch.take_all_unacked())
            };

            let track_repl = self.has_replication_hook();
            let mut affected_queues = HashSet::new();
            let mut kv_ops = Vec::new();

            for (_, entry) in unacked.into_iter().rev() {
                affected_queues.insert(entry.queue_name.clone());
                let limits = state
                    .effective_queue_limits(&vhost, &entry.queue_name)
                    .unwrap_or_default();
                let mut dropped_repl: Option<(String, u64)> = None;
                if let Some(q) = state
                    .queues
                    .get_mut(&(vhost.clone(), entry.queue_name.clone()))
                {
                    if q.instance_id != entry.queue_instance_id {
                        continue;
                    }
                    q.unacked_count = q.unacked_count.saturating_sub(1);
                    if q.meta.queue_type == QueueType::Stream {
                        continue;
                    }
                    let mut item = entry.item;
                    item.redelivered = true;
                    item.delivery_count = item.delivery_count.saturating_add(1);
                    if limits
                        .delivery_limit
                        .is_some_and(|lim| item.delivery_count >= lim)
                    {
                        if item.persisted_in_kv {
                            kv_ops.push(del_qmsg_op(&vhost, &entry.queue_name, item.msg_id));
                        }
                        if track_repl {
                            dropped_repl = Some((entry.queue_name.clone(), item.msg_id));
                        }
                        if let Some(dlx) = limits.dlx {
                            state.pending_dead_letters.push(DeadLetterTask {
                                vhost: vhost.clone(),
                                dlx_exchange: dlx,
                                dlx_routing_key: limits
                                    .dlx_routing_key
                                    .unwrap_or_else(|| item.routing_key.clone()),
                                source_queue: entry.queue_name,
                                original_exchange: item.exchange,
                                original_routing_key: item.routing_key,
                                reason: "delivery_limit",
                                storage: item.storage,
                            });
                        }
                    } else {
                        q.messages_redelivered += 1;
                        if item.persisted_in_kv
                            && let MessageStorage::Disk {
                                log_offset,
                                log_bytes,
                                body_len,
                                ..
                            } = item.storage
                        {
                            let pe = PersistedQueueEntry {
                                msg_id: item.msg_id,
                                log_offset,
                                log_bytes,
                                exchange: item.exchange.clone(),
                                routing_key: item.routing_key.clone(),
                                priority: item.priority,
                                redelivered: true,
                                delivery_count: item.delivery_count,
                                enqueue_ts_ms: item.enqueue_ts_ms,
                                expire_at_ms: item.expire_at_ms,
                                body_len,
                            };
                            kv_ops.push(put_qmsg_op(&vhost, &entry.queue_name, &pe)?);
                        }
                        q.store.push_front(item, limits.max_priority);
                    }
                }
                if let Some((qname, msg_id)) = dropped_repl {
                    state.pending_replicated_cmds.push(RmqCommand::Ack {
                        vhost: vhost.clone(),
                        queue: qname,
                        message_id: msg_id,
                    });
                }
            }

            if !kv_ops.is_empty() {
                self.kv.write_batch(&kv_ops)?;
            }

            for qname in affected_queues {
                self.dispatch_queue_locked(&mut state, &vhost, &qname, &mut events);
            }
            std::mem::take(&mut state.pending_replicated_cmds)
        };
        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        Ok(())
    }

    // =========================================================================
    // Dispatch Engine (Fair Round-Robin + Per-Consumer & Global Prefetch QoS)
    // =========================================================================

    fn dispatch_queue_locked(
        &self,
        state: &mut BrokerState,
        vhost: &str,
        queue_name: &str,
        events: &mut Vec<OutboundEvent>,
    ) {
        let _ = self.dispatch_queue_locked_inner(state, vhost, queue_name, now_millis(), true, events);
    }

    fn dispatch_queue_locked_at(
        &self,
        state: &mut BrokerState,
        vhost: &str,
        queue_name: &str,
        now_ms: u64,
        events: &mut Vec<OutboundEvent>,
    ) -> Option<KvCommitReceipt> {
        self.dispatch_queue_locked_inner(state, vhost, queue_name, now_ms, true, events)
    }

    fn dispatch_queue_locked_inner(
        &self,
        state: &mut BrokerState,
        vhost: &str,
        queue_name: &str,
        now_ms: u64,
        replicate: bool,
        events: &mut Vec<OutboundEvent>,
    ) -> Option<KvCommitReceipt> {
        let is_stream = state
            .queues
            .get(&(vhost.to_owned(), queue_name.to_owned()))
            .is_some_and(|q| q.meta.queue_type == QueueType::Stream);
        if is_stream {
            if let Some(slog) = self
                .streams
                .read()
                .get(&(vhost.to_owned(), queue_name.to_owned()))
                .cloned()
            {
                self.dispatch_stream_queue_locked(state, vhost, queue_name, &slog, events);
            }
            return None;
        }

        // Compute effective queue limits ONCE outside the delivery loop (hot-path optimization).
        let limits = state.effective_queue_limits(vhost, queue_name)?;
        let track_repl = replicate && self.has_replication_hook();
        let mut kv_deletes = Vec::new();
        let mut repl_acks = Vec::new();

        loop {
            let (consumer_count, start_idx, active_key, queue_instance_id) = {
                let Some(q) = state.queues.get(&(vhost.to_owned(), queue_name.to_owned())) else {
                    break;
                };
                if q.store.is_empty() || q.consumers.is_empty() {
                    break;
                }
                let len = q.consumers.len();
                (
                    len,
                    q.next_consumer_idx % len,
                    q.active_consumer.clone(),
                    q.instance_id,
                )
            };

            // Collect lightweight Copy descriptors of consumers currently eligible to accept a
            // delivery (avoiding per-message deep clones of ConsumerEntry + FieldTable).
            #[derive(Clone, Copy)]
            struct ReadyConsumer {
                idx: usize,
                connection_id: u64,
                channel_id: u16,
                no_local: bool,
                no_ack: bool,
                priority: i32,
            }
            let mut ready_consumers: Vec<ReadyConsumer> = Vec::new();
            {
                let q = &state.queues[&(vhost.to_owned(), queue_name.to_owned())];
                for step in 0..consumer_count {
                    let idx = (start_idx + step) % consumer_count;
                    let consumer = &q.consumers[idx];
                    if limits.single_active_consumer {
                        let matches_active = active_key.as_ref().is_some_and(|(cid, chid, tag)| {
                            *cid == consumer.connection_id
                                && *chid == consumer.channel_id
                                && tag == &consumer.consumer_tag
                        });
                        if !matches_active {
                            continue;
                        }
                    }
                    if consumer_can_accept(state, consumer) {
                        ready_consumers.push(ReadyConsumer {
                            idx,
                            connection_id: consumer.connection_id,
                            channel_id: consumer.channel_id,
                            no_local: consumer.no_local,
                            no_ack: consumer.no_ack,
                            priority: consumer.priority,
                        });
                    }
                }
            }

            if ready_consumers.is_empty() {
                break;
            }

            let any_no_local = ready_consumers.iter().any(|c| c.no_local);

            // Pop highest-priority non-expired message deliverable to at least one ready consumer.
            // Queue expired DLX items into `pending_dead_letters` instead of pushing back to front
            // so expired head items never stall unexpired messages behind them!
            let item = if !any_no_local {
                let mut expired_dlx = Vec::new();
                let popped = {
                    let q = state
                        .queues
                        .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
                        .expect("queue exists");
                    let mut found = None;
                    while let Some(candidate) = q.store.pop_front() {
                        if candidate.expire_at_ms.is_some_and(|exp| exp <= now_ms) {
                            if candidate.persisted_in_kv {
                                kv_deletes.push(del_qmsg_op(vhost, queue_name, candidate.msg_id));
                            }
                            if track_repl {
                                repl_acks.push(candidate.msg_id);
                            }
                            if let Some(dlx) = &limits.dlx {
                                expired_dlx.push(DeadLetterTask {
                                    vhost: vhost.to_owned(),
                                    dlx_exchange: dlx.clone(),
                                    dlx_routing_key: limits
                                        .dlx_routing_key
                                        .clone()
                                        .unwrap_or_else(|| candidate.routing_key.clone()),
                                    source_queue: queue_name.to_owned(),
                                    original_exchange: candidate.exchange,
                                    original_routing_key: candidate.routing_key,
                                    reason: "expired",
                                    storage: candidate.storage,
                                });
                            }
                            continue;
                        }
                        found = Some(candidate);
                        break;
                    }
                    found
                };
                if !expired_dlx.is_empty() {
                    state.pending_dead_letters.extend(expired_dlx);
                }
                popped
            } else {
                let mut expired_dlx = Vec::new();
                {
                    let q = state
                        .queues
                        .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
                        .expect("queue exists");
                    for ex_item in q.store.drain_expired(now_ms) {
                        if ex_item.persisted_in_kv {
                            kv_deletes.push(del_qmsg_op(vhost, queue_name, ex_item.msg_id));
                        }
                        if track_repl {
                            repl_acks.push(ex_item.msg_id);
                        }
                        if let Some(dlx) = &limits.dlx {
                            expired_dlx.push(DeadLetterTask {
                                vhost: vhost.to_owned(),
                                dlx_exchange: dlx.clone(),
                                dlx_routing_key: limits
                                    .dlx_routing_key
                                    .clone()
                                    .unwrap_or_else(|| ex_item.routing_key.clone()),
                                source_queue: queue_name.to_owned(),
                                original_exchange: ex_item.exchange,
                                original_routing_key: ex_item.routing_key,
                                reason: "expired",
                                storage: ex_item.storage,
                            });
                        }
                    }
                }
                if !expired_dlx.is_empty() {
                    state.pending_dead_letters.extend(expired_dlx);
                }
                let q = state
                    .queues
                    .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
                    .expect("queue exists");
                q.store.pop_first_matching(|candidate| {
                    if candidate.expire_at_ms.is_some_and(|exp| exp <= now_ms) {
                        return false;
                    }
                    ready_consumers.iter().any(|c| {
                        !(c.no_local && candidate.origin_connection_id == Some(c.connection_id))
                    })
                })
            };

            let Some(item) = item else {
                break;
            };

            // Choose highest x-priority eligible consumer for this item; round-robin order is
            // already preserved in `ready_consumers` starting at `start_idx`.
            let Some(chosen) = ready_consumers
                .iter()
                .filter(|c| !(c.no_local && item.origin_connection_id == Some(c.connection_id)))
                .max_by(|ca, cb| {
                    ca.priority.cmp(&cb.priority).then_with(|| {
                        let dist_a = (ca.idx + consumer_count - start_idx) % consumer_count;
                        let dist_b = (cb.idx + consumer_count - start_idx) % consumer_count;
                        dist_b.cmp(&dist_a)
                    })
                })
                .copied()
            else {
                if let Some(q) = state
                    .queues
                    .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
                {
                    q.store.push_front(item, limits.max_priority);
                }
                break;
            };
            let chosen_idx = chosen.idx;
            let chosen_tag = state
                .queues
                .get(&(vhost.to_owned(), queue_name.to_owned()))
                .and_then(|q| q.consumers.get(chosen_idx))
                .map(|c| c.consumer_tag.clone())
                .unwrap_or_default();

            let Ok((mut properties, body)) = self.load_storage_payload(&item.storage) else {
                warn!(
                    vhost,
                    queue = queue_name,
                    msg_id = item.msg_id,
                    "failed to load message payload from SegmentLog; skipping corrupt item"
                );
                if item.persisted_in_kv {
                    kv_deletes.push(del_qmsg_op(vhost, queue_name, item.msg_id));
                }
                if track_repl {
                    repl_acks.push(item.msg_id);
                }
                continue;
            };

            if item.delivery_count > 0 {
                properties
                    .headers
                    .get_or_insert_with(FieldTable::new)
                    .insert(
                        "x-delivery-count".into(),
                        FieldValue::LongLongInt(item.delivery_count as i64),
                    );
            }

            let delivery_tag = {
                let Some(ch) = state
                    .channels
                    .get_mut(&(chosen.connection_id, chosen.channel_id))
                else {
                    if let Some(q) = state
                        .queues
                        .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
                    {
                        q.store.push_front(item, limits.max_priority);
                    }
                    break;
                };

                let dtag = ch.next_delivery_tag;
                ch.next_delivery_tag += 1;

                let delivered = DeliveredMessage {
                    consumer_tag: chosen_tag.clone(),
                    delivery_tag: dtag,
                    redelivered: item.redelivered,
                    exchange: item.exchange.clone(),
                    routing_key: item.routing_key.clone(),
                    properties,
                    body,
                    queue_name: queue_name.to_owned(),
                    message_id: item.msg_id,
                };

                if chosen.no_ack {
                    if item.persisted_in_kv {
                        kv_deletes.push(del_qmsg_op(vhost, queue_name, item.msg_id));
                    }
                    if track_repl {
                        repl_acks.push(item.msg_id);
                    }
                } else {
                    ch.insert_unacked(
                        dtag,
                        UnackedEntry {
                            queue_name: queue_name.to_owned(),
                            queue_instance_id,
                            consumer_tag: chosen_tag,
                            item,
                        },
                    );
                }

                events.push((
                    ch.event_tx.clone(),
                    (
                        chosen.channel_id,
                        ch.generation,
                        ChannelEvent::Deliver(delivered),
                    ),
                ));
                dtag
            };
            let _ = delivery_tag;

            if let Some(q) = state
                .queues
                .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
            {
                q.messages_delivered += 1;
                if !chosen.no_ack {
                    q.unacked_count += 1;
                }
                if !q.consumers.is_empty() {
                    q.next_consumer_idx = (chosen_idx + 1) % q.consumers.len();
                }
                q.touch();
            }
        }

        let receipt = if !kv_deletes.is_empty() {
            match self.kv.enqueue_batch(kv_deletes) {
                Ok(r) => Some(r),
                Err(e) => {
                    warn!(error = %e, "failed to delete auto-acked message entries from KV");
                    None
                }
            }
        } else {
            None
        };
        for msg_id in repl_acks {
            state.pending_replicated_cmds.push(RmqCommand::Ack {
                vhost: vhost.to_owned(),
                queue: queue_name.to_owned(),
                message_id: msg_id,
            });
        }
        receipt
    }

    /// Non-destructive independent-cursor delivery for AMQP 0-9-1 consumers attached to a `Stream` queue.
    fn dispatch_stream_queue_locked(
        &self,
        state: &mut BrokerState,
        vhost: &str,
        queue_name: &str,
        stream: &StreamQueueLog,
        events: &mut Vec<OutboundEvent>,
    ) {
        let next_offset = stream.next_offset();
        let first_offset = stream.first_offset();
        let (consumer_count, queue_instance_id) =
            match state.queues.get(&(vhost.to_owned(), queue_name.to_owned())) {
                Some(q) => (q.consumers.len(), q.instance_id),
                None => return,
            };

        for idx in 0..consumer_count {
            loop {
                let consumer = {
                    let Some(q) = state.queues.get(&(vhost.to_owned(), queue_name.to_owned()))
                    else {
                        return;
                    };
                    let Some(c) = q.consumers.get(idx) else {
                        break;
                    };
                    c.clone()
                };

                let cursor = consumer.stream_offset.unwrap_or(first_offset).max(first_offset);
                if cursor >= next_offset || !consumer_can_accept(state, &consumer) {
                    break;
                }

                let Ok(records) = stream.read_records(cursor, 1) else {
                    break;
                };
                let Some(rec) = records.into_iter().next() else {
                    break;
                };

                let mut props = rec.entry.properties;
                props
                    .headers
                    .get_or_insert_with(FieldTable::new)
                    .insert(
                        "x-stream-offset".into(),
                        FieldValue::LongLongInt(rec.entry.offset as i64),
                    );

                let Some(ch) = state
                    .channels
                    .get_mut(&(consumer.connection_id, consumer.channel_id))
                else {
                    break;
                };
                let dtag = ch.next_delivery_tag;
                ch.next_delivery_tag += 1;

                let delivered = DeliveredMessage {
                    consumer_tag: consumer.consumer_tag.clone(),
                    delivery_tag: dtag,
                    redelivered: false,
                    exchange: rec.exchange.clone(),
                    routing_key: rec.routing_key.clone(),
                    properties: props.clone(),
                    body: rec.entry.body.clone(),
                    queue_name: queue_name.to_owned(),
                    message_id: rec.entry.offset,
                };

                if !consumer.no_ack {
                    ch.insert_unacked(
                        dtag,
                        UnackedEntry {
                            queue_name: queue_name.to_owned(),
                            queue_instance_id,
                            consumer_tag: consumer.consumer_tag.clone(),
                            item: QueueItem {
                                msg_id: rec.entry.offset,
                                exchange: rec.exchange,
                                routing_key: rec.routing_key,
                                priority: 0,
                                redelivered: false,
                                delivery_count: 0,
                                origin_connection_id: None,
                                enqueue_ts_ms: rec.entry.timestamp_ms,
                                expire_at_ms: None,
                                persisted_in_kv: false,
                                storage: MessageStorage::Memory(Arc::new(InMemoryPayload {
                                    properties: props,
                                    body: rec.entry.body,
                                })),
                            },
                        },
                    );
                }

                events.push((
                    ch.event_tx.clone(),
                    (
                        consumer.channel_id,
                        ch.generation,
                        ChannelEvent::Deliver(delivered),
                    ),
                ));

                if let Some(q) = state
                    .queues
                    .get_mut(&(vhost.to_owned(), queue_name.to_owned()))
                {
                    if let Some(c_mut) = q.consumers.get_mut(idx) {
                        c_mut.stream_offset = Some(rec.entry.offset + 1);
                    }
                    q.messages_delivered += 1;
                    if !consumer.no_ack {
                        q.unacked_count += 1;
                    }
                    q.touch();
                }
            }
        }
    }

    // =========================================================================
    // Dead-Lettering & Background Maintenance (TTL, Delayed Exchanges, x-expires)
    // =========================================================================

    async fn process_dead_letters(&self, initial: Vec<DeadLetterTask>) {
        self.in_flight_dead_letters.fetch_add(1, Ordering::AcqRel);
        let _guard = InFlightDiskGuard(&self.in_flight_dead_letters);
        let mut queue = std::collections::VecDeque::from(initial);
        while let Some(task) = queue.pop_front() {
            let now_ms = now_millis();
            let Ok((props, body)) = self.load_storage_payload(&task.storage) else {
                continue;
            };
            let Some(dlx_props) = prepare_dead_letter_properties(
                &props,
                &task.source_queue,
                &task.original_exchange,
                &task.original_routing_key,
                task.reason,
                now_ms,
            ) else {
                debug!(
                    queue = %task.source_queue,
                    reason = task.reason,
                    "dropping dead-lettered message due to automatic DLX cycle detection"
                );
                continue;
            };

            let req = PublishRequest {
                exchange: task.dlx_exchange,
                routing_key: task.dlx_routing_key,
                mandatory: false,
                immediate: false,
                properties: dlx_props,
                body,
            };

            // Silently ignore missing DLX exchange per RabbitMQ spec; replicate dead-lettered
            // deliveries to followers so DLQ contents stay consistent across Multi-Raft nodes.
            if let Ok((_, more, more_guard, _)) = self
                .publish_once(None, &task.vhost, req, false, true, None)
                .await
            {
                queue.extend(more);
                drop(more_guard);
            }
        }
    }

    async fn run_maintenance_loop(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(Duration::from_millis(25));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tick_count: u64 = 0;

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    tick_count = tick_count.wrapping_add(1);
                    // Throttle automatic SegmentLog GC to every 10 ticks (250ms) instead of 40x/sec
                    // so we don't scan all ready & unacked messages under the global mutex on every tick.
                    self.run_maintenance_tick_inner(tick_count.is_multiple_of(10)).await;
                }
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    }

    /// Execute one maintenance sweep (due delayed messages, expired queue messages, `x-expires` queues, and GC).
    pub async fn run_maintenance_tick(&self) {
        self.run_maintenance_tick_inner(true).await;
    }

    async fn run_maintenance_tick_inner(&self, run_gc: bool) {
        let now_ms = now_millis();

        // 1. Pop due delayed messages.
        let mut due_delayed = Vec::new();
        let mut dead_letters = Vec::new();
        let mut events = Vec::new();
        let mut kv_ops = Vec::new();
        let mut expired_jwt_force_closes = Vec::new();

        let (maintenance_gc_guard, repl_cmds) = {
            let mut state = self.state.lock();
            let track_repl = self.has_replication_hook();
            let now_secs = now_ms / 1000;
            state.jwt_grants.retain(|_, jwt| now_secs < jwt.exp);
            for conn in state.connections.values() {
                if conn.jwt.as_ref().is_some_and(|jwt| now_secs >= jwt.exp) {
                    expired_jwt_force_closes.push(conn.force_close_tx.clone());
                }
            }
            dead_letters.append(&mut state.pending_dead_letters);

            let due_keys: Vec<(u64, u64)> = state
                .delayed
                .range(..=(now_ms, u64::MAX))
                .map(|(k, _)| *k)
                .collect();
            for k in due_keys {
                if let Some(item) = state.delayed.remove(&k) {
                    if item.persisted_in_kv {
                        kv_ops.push(del_meta_op(key_delayed(item.deliver_at_ms, item.id)));
                    }
                    due_delayed.push(item);
                }
            }

            // 2. Sweep expired messages and x-expires queues.
            let q_keys: Vec<(String, String)> = state.queues.keys().cloned().collect();
            let mut queues_to_expire = Vec::new();
            let mut expired_repl_acks: Vec<(String, String, u64)> = Vec::new();

            for (vhost, qname) in q_keys {
                let Some(limits) = state.effective_queue_limits(&vhost, &qname) else {
                    continue;
                };
                if let Some(q) = state.queues.get_mut(&(vhost.clone(), qname.clone())) {
                    let expired = q.store.drain_expired(now_ms);
                    for ex_item in expired {
                        if ex_item.persisted_in_kv {
                            kv_ops.push(del_qmsg_op(&vhost, &qname, ex_item.msg_id));
                        }
                        if track_repl {
                            expired_repl_acks.push((vhost.clone(), qname.clone(), ex_item.msg_id));
                        }
                        if let Some(dlx) = &limits.dlx {
                            dead_letters.push(DeadLetterTask {
                                vhost: vhost.clone(),
                                dlx_exchange: dlx.clone(),
                                dlx_routing_key: limits
                                    .dlx_routing_key
                                    .clone()
                                    .unwrap_or_else(|| ex_item.routing_key.clone()),
                                source_queue: qname.clone(),
                                original_exchange: ex_item.exchange,
                                original_routing_key: ex_item.routing_key,
                                reason: "expired",
                                storage: ex_item.storage,
                            });
                        }
                    }

                    if let Some(exp_ms) = limits.expires_ms
                        && q.consumers.is_empty()
                        && now_ms.saturating_sub(q.last_activity_ms) >= exp_ms
                    {
                        queues_to_expire.push((vhost.clone(), qname.clone()));
                    }
                }
            }
            for (vhost, qname, msg_id) in expired_repl_acks {
                state.pending_replicated_cmds.push(RmqCommand::Ack {
                    vhost,
                    queue: qname,
                    message_id: msg_id,
                });
            }

            for (vhost, qname) in queues_to_expire {
                let _ = self.delete_queue_locked(
                    &mut state,
                    &vhost,
                    &qname,
                    false,
                    false,
                    true,
                    &mut events,
                );
            }

            if !kv_ops.is_empty()
                && let Err(e) = self.kv.write_batch(&kv_ops)
            {
                warn!(error = %e, "maintenance KV batch failed");
            }
            let repl_cmds = std::mem::take(&mut state.pending_replicated_cmds);
            let guard = if !due_delayed.is_empty() || !dead_letters.is_empty() {
                self.in_flight_dead_letters.fetch_add(1, Ordering::AcqRel);
                Some(InFlightDiskGuard(&self.in_flight_dead_letters))
            } else {
                None
            };
            (guard, repl_cmds)
        };

        flush_events(events);
        self.flush_replicated_cmds(repl_cmds);
        for tx in expired_jwt_force_closes {
            let _ = tx.send(true);
        }

        // Route due delayed messages bypassing delay check and negating x-delay per RabbitMQ plugin spec.
        for d in due_delayed {
            let Ok((mut props, body)) = self.load_storage_payload(&d.storage) else {
                continue;
            };
            if let Some(hdrs) = props.headers.as_mut()
                && let Some(delay_val) = hdrs.get("x-delay").and_then(FieldValue::as_i64)
                && delay_val > 0
            {
                hdrs.insert(
                    "x-delay".into(),
                    FieldValue::LongLongInt(delay_val.saturating_neg()),
                );
            }
            let req = PublishRequest {
                exchange: d.exchange,
                routing_key: d.routing_key,
                mandatory: d.mandatory,
                immediate: d.immediate,
                properties: props,
                body,
            };
            let _ = self
                .publish_internal(None, &d.vhost, req, true, true, d.origin_connection_id)
                .await;
        }

        if !dead_letters.is_empty() {
            self.process_dead_letters(dead_letters).await;
        }
        drop(maintenance_gc_guard);

        // 3. Automatic background SegmentLog GC: reclaim fully acked sealed segments.
        if run_gc && let Err(e) = self.run_segment_gc().await {
            warn!(error = %e, "automatic RabbitMQ SegmentLog GC failed");
        }
    }

    /// Reclaim fully sealed `SegmentLog` files whose offsets precede all live classic/quorum
    /// ready, unacked, delayed, and pending dead-letter disk messages.
    pub async fn run_segment_gc(&self) -> Result<usize> {
        if self.in_flight_disk_publishes.load(Ordering::Acquire) > 0
            || self.in_flight_dead_letters.load(Ordering::Acquire) > 0
        {
            return Ok(0);
        }
        let sealed = self.log.sealed_segments();
        if sealed.is_empty() {
            return Ok(0);
        }

        let target = {
            let state = self.state.lock();
            if self.in_flight_disk_publishes.load(Ordering::Acquire) > 0
                || self.in_flight_dead_letters.load(Ordering::Acquire) > 0
            {
                return Ok(0);
            }

            let mut min_live: Option<u64> = None;
            for q in state.queues.values() {
                if q.meta.queue_type == QueueType::Stream {
                    continue;
                }
                if let Some(off) = q.store.min_disk_offset() {
                    min_live = Some(min_live.map_or(off, |m| m.min(off)));
                }
            }
            for ch in state.channels.values() {
                for u in ch.unacked.values() {
                    if let MessageStorage::Disk { log_offset, .. } = u.item.storage {
                        min_live = Some(min_live.map_or(log_offset, |m| m.min(log_offset)));
                    }
                }
            }
            for d in state.delayed.values() {
                if let MessageStorage::Disk { log_offset, .. } = d.storage {
                    min_live = Some(min_live.map_or(log_offset, |m| m.min(log_offset)));
                }
            }
            for dl in &state.pending_dead_letters {
                if let MessageStorage::Disk { log_offset, .. } = dl.storage {
                    min_live = Some(min_live.map_or(log_offset, |m| m.min(log_offset)));
                }
            }

            min_live.unwrap_or_else(|| self.log.committed_offset())
        };

        if target > self.log.min_offset() && sealed.iter().any(|&(_, end)| end <= target) {
            let deleted = self.log.truncate_before(target).await?;
            if deleted > 0 {
                debug!(deleted, target, "reclaimed acked RabbitMQ SegmentLog segments");
            }
            return Ok(deleted);
        }
        Ok(0)
    }

    // =========================================================================
    // Management Inspection & Aliveness Test
    // =========================================================================

    pub fn list_connections(&self) -> Vec<ConnectionSnapshot> {
        let (blocked, _) = self.is_blocked();
        let state = self.state.lock();
        state
            .connections
            .values()
            .map(|c| ConnectionSnapshot {
                id: c.id,
                name: c.name.clone(),
                vhost: c.vhost.clone(),
                user: c.user.clone(),
                is_jwt: c.jwt.is_some(),
                peer_host: c.peer_host.clone(),
                peer_port: c.peer_port,
                protocol: "AMQP 0-9-1".into(),
                channels: c.channels.len(),
                state: if blocked {
                    "blocked".into()
                } else {
                    "running".into()
                },
                client_properties: c.client_properties.clone(),
                connected_at: c.connected_at,
                frame_max: c.frame_max,
                heartbeat: c.heartbeat,
            })
            .collect()
    }

    pub fn list_channels(&self) -> Vec<ChannelSnapshot> {
        let state = self.state.lock();
        state
            .channels
            .values()
            .map(|ch| {
                let (conn_name, is_jwt) = state
                    .connections
                    .get(&ch.conn_id)
                    .map(|c| (c.name.clone(), c.jwt.is_some()))
                    .unwrap_or_else(|| (format!("conn-{}", ch.conn_id), false));
                ChannelSnapshot {
                    connection_id: ch.conn_id,
                    connection_name: conn_name.clone(),
                    number: ch.channel_id,
                    name: format!("{conn_name} ({})", ch.channel_id),
                    vhost: ch.vhost.clone(),
                    user: ch.user.clone(),
                    is_jwt,
                    confirm: ch.confirm_mode,
                    transactional: ch.tx_mode,
                    prefetch_count: ch.prefetch_count,
                    global_prefetch_count: ch.global_prefetch_count,
                    consumer_count: ch.consumers.len(),
                    messages_unacknowledged: ch.unacked.len(),
                    state: if ch.flow_active {
                        "running".into()
                    } else {
                        "flow".into()
                    },
                }
            })
            .collect()
    }

    pub fn list_consumers(&self) -> Vec<ConsumerSnapshot> {
        let state = self.state.lock();
        let mut out = Vec::new();
        for q in state.queues.values() {
            for c in &q.consumers {
                let conn_name = state
                    .connections
                    .get(&c.connection_id)
                    .map(|conn| conn.name.clone())
                    .unwrap_or_else(|| format!("conn-{}", c.connection_id));
                out.push(ConsumerSnapshot {
                    consumer_tag: c.consumer_tag.clone(),
                    vhost: q.meta.vhost.clone(),
                    queue_name: q.meta.name.clone(),
                    connection_id: c.connection_id,
                    connection_name: conn_name,
                    channel_number: c.channel_id,
                    ack_required: !c.no_ack,
                    exclusive: c.exclusive,
                    prefetch_count: c.prefetch_count,
                    arguments: c.arguments.clone(),
                });
            }
        }
        out
    }

    pub fn overview(&self) -> BrokerOverview {
        let state = self.state.lock();
        let streams = self.streams.read();
        let mut messages_ready = 0usize;
        let mut messages_unacknowledged = 0usize;
        let mut consumer_count = 0usize;
        let mut total_published = 0u64;
        let mut total_delivered = 0u64;
        let mut total_acked = 0u64;

        for q in state.queues.values() {
            let ready = if q.meta.queue_type == QueueType::Stream {
                streams
                    .get(&(q.meta.vhost.clone(), q.meta.name.clone()))
                    .map(|s| s.next_offset().saturating_sub(s.first_offset()) as usize)
                    .unwrap_or(0)
            } else {
                q.store.len()
            };
            messages_ready += ready;
            messages_unacknowledged += q.unacked_count;
            consumer_count += q.consumers.len();
            total_published += q.messages_published;
            total_delivered += q.messages_delivered;
            total_acked += q.messages_acked;
        }

        BrokerOverview {
            node_name: self.node_name.clone(),
            cluster_name: self.cluster_name(),
            vhost_count: state.vhosts.len(),
            exchange_count: state.exchanges.len(),
            queue_count: state.queues.len(),
            binding_count: state.bindings.len() + state.queues.len(),
            connection_count: state.connections.len(),
            channel_count: state.channels.len(),
            consumer_count,
            messages_ready,
            messages_unacknowledged,
            messages_total: messages_ready + messages_unacknowledged,
            total_published,
            total_delivered,
            total_acked,
            amqp_port: self.config.amqp_listen_addr.port(),
            management_port: self.config.management_listen_addr.port(),
            delayed_exchange_enabled: self.config.enable_delayed_exchange,
        }
    }

    fn aliveness_queue_args(&self, vhost: &str) -> FieldTable {
        let mut args = FieldTable::new();
        let needs_explicit_classic = self
            .state
            .lock()
            .vhosts
            .get(vhost)
            .is_some_and(|vh| !vh.default_queue_type.is_empty() && vh.default_queue_type != "classic");
        if needs_explicit_classic {
            args.insert(
                "x-queue-type".into(),
                FieldValue::LongString("classic".into()),
            );
        }
        args
    }

    /// Implements RabbitMQ `GET /api/aliveness-test/{vhost}`: declares `aliveness-test` queue,
    /// publishes a test message, consumes it, and verifies delivery.
    pub async fn aliveness_test(&self, user: &str, vhost: &str) -> RmqResult<()> {
        let queue_name = "aliveness-test";
        let args = self.aliveness_queue_args(vhost);
        self.declare_queue(
            None,
            Some(user),
            vhost,
            queue_name,
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                arguments: args,
            },
        )?;

        let payload = Bytes::from_static(b"aliveness-test");
        let outcome = self
            .management_publish(
                user,
                vhost,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: queue_name.into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: payload.clone(),
                },
            )
            .await?;
        if !outcome.routed {
            return Err(AmqpError::internal("aliveness-test publish was not routed"));
        }

        let msgs = self
            .management_get_messages(user, vhost, queue_name, 1, false, false)
            .await?;
        if msgs.is_empty() {
            return Err(AmqpError::internal(
                "aliveness-test failed to consume test message",
            ));
        }
        Ok(())
    }

    pub async fn aliveness_test_as(&self, user: &UserMeta, vhost: &str) -> RmqResult<()> {
        let queue_name = "aliveness-test";
        self.check_user_permission(user, vhost, queue_name, PermissionKind::Configure, 50, 10)?;
        let args = self.aliveness_queue_args(vhost);
        self.declare_queue(
            None,
            None,
            vhost,
            queue_name,
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                arguments: args,
            },
        )?;

        let payload = Bytes::from_static(b"aliveness-test");
        let outcome = self
            .management_publish_as(
                user,
                vhost,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: queue_name.into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: payload,
                },
            )
            .await?;
        if !outcome.routed {
            return Err(AmqpError::internal("aliveness-test publish was not routed"));
        }

        let msgs = self
            .management_get_messages_as(user, vhost, queue_name, 1, false, false)
            .await?;
        if msgs.is_empty() {
            return Err(AmqpError::internal(
                "aliveness-test failed to consume test message",
            ));
        }
        Ok(())
    }

    fn load_storage_payload(&self, storage: &MessageStorage) -> RmqResult<(BasicProperties, Bytes)> {
        match storage {
            MessageStorage::Disk {
                cached: Some(mem), ..
            } => Ok((mem.properties.clone(), mem.body.clone())),
            MessageStorage::Disk { log_offset, .. } => {
                let (props, body) = load_log_payload(&self.log, *log_offset)?;
                Ok((props, body))
            }
            MessageStorage::Memory(mem) => Ok((mem.properties.clone(), mem.body.clone())),
        }
    }

    /// Utility helper exposed for tests to verify log decoding directly if needed.
    pub fn decode_persisted_record(raw: Bytes) -> Result<(BasicProperties, Bytes)> {
        decode_log_payload(raw)
    }
}

fn ensure_builtin_exchanges(
    state: &mut BrokerState,
    vhost: &str,
    kv_ops: &mut Vec<KvBatchOp>,
) -> Result<()> {
    for (name, ex_type) in BUILTIN_EXCHANGES {
        let key = (vhost.to_owned(), name.to_owned());
        if let std::collections::btree_map::Entry::Vacant(e) = state.exchanges.entry(key) {
            let meta = ExchangeMeta {
                vhost: vhost.to_owned(),
                name: name.to_owned(),
                exchange_type: ex_type,
                durable: true,
                auto_delete: false,
                internal: false,
                arguments: FieldTable::new(),
            };
            kv_ops.push(put_meta_op(key_exchange(vhost, name), &meta)?);
            e.insert(ExchangeRuntime {
                meta,
                had_source_bindings: false,
            });
        }
    }
    Ok(())
}

fn is_builtin_exchange(name: &str) -> bool {
    BUILTIN_EXCHANGES.iter().any(|(n, _)| *n == name)
}

/// Atomically renames a removed stream queue's directory to a unique tombstone path and marks
/// the `StreamQueueLog` deleted so concurrent appends fail immediately and recursive directory
/// cleanup runs strictly when the final `Arc<StreamQueueLog>` reference drops.
fn stage_stream_log_tombstone(
    streams_dir: &Path,
    slog: Arc<StreamQueueLog>,
) -> Arc<StreamQueueLog> {
    let dir = slog.dir().to_path_buf();
    let tombstone = streams_dir.join(format!(".deleting-{}", Uuid::new_v4().simple()));
    // Only schedule recursive cleanup for a uniquely renamed tombstone path — NEVER fall back to
    // removing the live `dir`, which could wipe a newly recreated stream of the same name.
    let target = fs::rename(&dir, &tombstone).ok().map(|()| tombstone);
    slog.mark_deleted(target);
    slog
}

fn rmq_command_vhost(cmd: &RmqCommand) -> Option<&str> {
    match cmd {
        RmqCommand::CreateVHost(m) => Some(m.name.as_str()),
        RmqCommand::DeleteVHost { name } => Some(name.as_str()),
        RmqCommand::PutUser(_) | RmqCommand::DeleteUser { .. } => None,
        RmqCommand::SetPermission(m) => Some(m.vhost.as_str()),
        RmqCommand::DeletePermission { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::PutPolicy(m) => Some(m.vhost.as_str()),
        RmqCommand::DeletePolicy { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::DeclareExchange(m) => Some(m.vhost.as_str()),
        RmqCommand::DeleteExchange { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::DeclareQueue(m) => Some(m.vhost.as_str()),
        RmqCommand::DeleteQueue { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::PurgeQueue { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::Bind(m) => Some(m.vhost.as_str()),
        RmqCommand::Unbind { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::Enqueue { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::Ack { vhost, .. } => Some(vhost.as_str()),
        RmqCommand::Nack { vhost, .. } => Some(vhost.as_str()),
    }
}

/// Releases the broker's `StreamQueueLog` references off the global broker mutex so `Drop`
/// (and tombstone directory removal once all in-flight holders drop) runs on a blocking worker.
fn spawn_stream_tombstone_cleanup(retired: Vec<Arc<StreamQueueLog>>) {
    if retired.is_empty() {
        return;
    }
    let cleanup = move || {
        drop(retired);
    };
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn_blocking(cleanup);
    } else {
        std::thread::spawn(cleanup);
    }
}

fn maybe_auto_delete_exchange(
    state: &mut BrokerState,
    vhost: &str,
    exchange: &str,
    kv_ops: &mut Vec<KvBatchOp>,
) {
    let mut queue = VecDeque::new();
    queue.push_back(exchange.to_owned());

    while let Some(ex_name) = queue.pop_front() {
        if is_builtin_exchange(&ex_name) {
            continue;
        }
        let should_delete = match state.exchanges.get(&(vhost.to_owned(), ex_name.clone())) {
            Some(ex) if ex.meta.auto_delete && ex.had_source_bindings => !state
                .bindings
                .values()
                .any(|b| b.vhost == vhost && b.source == ex_name),
            _ => false,
        };
        if !should_delete {
            continue;
        }
        if let Some(ex) = state.exchanges.remove(&(vhost.to_owned(), ex_name.clone())) {
            state.invalidate_consistent_hash_ring(vhost, &ex_name);
            if ex.meta.durable {
                kv_ops.push(del_meta_op(key_exchange(vhost, &ex_name)));
            }
        }

        // Purge pending delayed messages targeting the auto-deleted exchange.
        let delayed_keys: Vec<(u64, u64)> = state
            .delayed
            .iter()
            .filter(|(_, d)| d.vhost == vhost && d.exchange == ex_name)
            .map(|(&k, _)| k)
            .collect();
        for dk in delayed_keys {
            if let Some(d) = state.delayed.remove(&dk)
                && d.persisted_in_kv
            {
                kv_ops.push(del_meta_op(key_delayed(d.deliver_at_ms, d.id)));
            }
        }

        // Remove inbound E2E bindings pointing to this deleted exchange and cascade upward.
        let inbound_keys: Vec<_> = state
            .bindings
            .iter()
            .filter(|(_, b)| {
                b.vhost == vhost
                    && b.destination_type == BindingDestinationType::Exchange
                    && b.destination == ex_name
            })
            .map(|(k, _)| k.clone())
            .collect();
        for bk in inbound_keys {
            if let Some(b) = state.bindings.remove(&bk) {
                kv_ops.push(del_meta_op(key_binding(
                    &b.vhost,
                    &b.source,
                    b.destination_type,
                    &b.destination,
                    &b.properties_key,
                )));
                if b.source != ex_name {
                    state.invalidate_consistent_hash_ring(vhost, &b.source);
                    queue.push_back(b.source);
                }
            }
        }
    }
}

fn consumer_can_accept(state: &BrokerState, consumer: &ConsumerEntry) -> bool {
    let Some(ch) = state
        .channels
        .get(&(consumer.connection_id, consumer.channel_id))
    else {
        return false;
    };
    if !ch.flow_active {
        return false;
    }
    if consumer.no_ack {
        return true;
    }

    if consumer.prefetch_count > 0 || consumer.prefetch_size > 0 {
        let (c_count, c_bytes) = ch
            .consumer_unacked
            .get(&consumer.consumer_tag)
            .copied()
            .unwrap_or((0, 0));
        if consumer.prefetch_count > 0 && c_count >= usize::from(consumer.prefetch_count) {
            return false;
        }
        if consumer.prefetch_size > 0 && c_bytes >= consumer.prefetch_size as usize {
            return false;
        }
    }

    if ch.global_prefetch_count > 0 && ch.unacked.len() >= usize::from(ch.global_prefetch_count) {
        return false;
    }
    if ch.global_prefetch_size > 0 && ch.unacked_bytes >= ch.global_prefetch_size as usize {
        return false;
    }

    true
}

fn validate_delivery_tag(
    ch: &ChannelRuntime,
    delivery_tag: u64,
    multiple: bool,
    class_id: u16,
    method_id: u16,
) -> RmqResult<()> {
    if delivery_tag == 0 && multiple {
        return Ok(());
    }
    if !ch.unacked.contains_key(&delivery_tag) {
        return Err(AmqpError::precondition_failed(
            class_id,
            method_id,
            format!("PRECONDITION_FAILED - unknown delivery tag {delivery_tag}"),
        ));
    }
    Ok(())
}

fn take_unacked_entries(
    ch: &mut ChannelRuntime,
    delivery_tag: u64,
    multiple: bool,
) -> Vec<UnackedEntry> {
    if multiple {
        let keys: Vec<u64> = if delivery_tag == 0 {
            ch.unacked.keys().copied().collect()
        } else {
            ch.unacked
                .range(..=delivery_tag)
                .map(|(k, _)| *k)
                .collect()
        };
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(e) = ch.unacked.remove(&k) {
                ch.dec_unacked_stats(&e);
                out.push(e);
            }
        }
        out
    } else if let Some(e) = ch.unacked.remove(&delivery_tag) {
        ch.dec_unacked_stats(&e);
        vec![e]
    } else {
        Vec::new()
    }
}

fn pick_next_active_consumer(consumers: &[ConsumerEntry]) -> Option<(u64, u16, String)> {
    consumers
        .iter()
        .enumerate()
        .max_by(|(idx_a, a), (idx_b, b)| a.priority.cmp(&b.priority).then_with(|| idx_b.cmp(idx_a)))
        .map(|(_, c)| (c.connection_id, c.channel_id, c.consumer_tag.clone()))
}

fn parse_stream_offset_arg(args: &FieldTable) -> RmqResult<StreamOffsetSpec> {
    let Some(val) = args.get("x-stream-offset") else {
        return Ok(StreamOffsetSpec::Next);
    };
    match val {
        FieldValue::LongString(s) => match s.as_str() {
            "first" => Ok(StreamOffsetSpec::First),
            "last" => Ok(StreamOffsetSpec::Last),
            "next" => Ok(StreamOffsetSpec::Next),
            other => other.parse::<u64>().map(StreamOffsetSpec::Offset).map_err(|_| {
                AmqpError::precondition_failed(
                    60,
                    20,
                    format!("PRECONDITION_FAILED - invalid x-stream-offset '{other}'"),
                )
            }),
        },
        FieldValue::Timestamp(secs) => Ok(StreamOffsetSpec::Timestamp(
            i64::try_from(secs.saturating_mul(1000)).unwrap_or(i64::MAX),
        )),
        other => other.as_u64().map(StreamOffsetSpec::Offset).ok_or_else(|| {
            AmqpError::precondition_failed(
                60,
                20,
                "PRECONDITION_FAILED - unsupported x-stream-offset value type",
            )
        }),
    }
}

fn queue_stats_snapshot(q: &QueueRuntime, stream_info: Option<&StreamInfo>) -> QueueStatsSnapshot {
    let (ready, ready_bytes) = if let Some(info) = stream_info {
        (
            info.next_offset.saturating_sub(info.first_offset) as usize,
            info.total_bytes as usize,
        )
    } else {
        (q.store.len(), q.store.total_bytes())
    };
    let unacked = q.unacked_count;
    QueueStatsSnapshot {
        meta: q.meta.clone(),
        messages_ready: ready,
        messages_unacknowledged: unacked,
        messages: ready + unacked,
        message_bytes_ready: ready_bytes,
        consumers: q.consumers.len(),
        state: "running".into(),
        messages_published: q.messages_published,
        messages_delivered: q.messages_delivered,
        messages_acked: q.messages_acked,
        messages_redelivered: q.messages_redelivered,
        messages_get: q.messages_get,
    }
}

fn validate_no_nul(field: &str, value: &str, class_id: u16, method_id: u16) -> RmqResult<()> {
    if value.contains('\0') {
        return Err(AmqpError::precondition_failed(
            class_id,
            method_id,
            format!("PRECONDITION_FAILED - {field} must not contain NUL byte"),
        ));
    }
    Ok(())
}

fn validate_queue_arguments(
    opts: &QueueDeclareOptions,
    vhost_default_queue_type: &str,
) -> RmqResult<QueueType> {
    let queue_type = match opts.arguments.get("x-queue-type") {
        Some(val) => {
            let Some(t) = val.as_str() else {
                return Err(AmqpError::precondition_failed(
                    50,
                    10,
                    "PRECONDITION_FAILED - x-queue-type must be a string",
                ));
            };
            QueueType::parse(t).ok_or_else(|| {
                AmqpError::precondition_failed(
                    50,
                    10,
                    format!("PRECONDITION_FAILED - unsupported x-queue-type '{t}'"),
                )
            })?
        }
        None => {
            if vhost_default_queue_type.is_empty() {
                QueueType::Classic
            } else {
                QueueType::parse(vhost_default_queue_type).unwrap_or(QueueType::Classic)
            }
        }
    };

    if matches!(queue_type, QueueType::Quorum | QueueType::Stream) {
        if !opts.durable {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                format!(
                    "PRECONDITION_FAILED - {} queue must be durable",
                    queue_type.as_str()
                ),
            ));
        }
        if opts.exclusive {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                format!(
                    "PRECONDITION_FAILED - {} queue cannot be exclusive",
                    queue_type.as_str()
                ),
            ));
        }
        if opts.auto_delete {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                format!(
                    "PRECONDITION_FAILED - {} queue cannot be auto-delete",
                    queue_type.as_str()
                ),
            ));
        }
    }

    if let Some(dlx_val) = opts.arguments.get("x-dead-letter-exchange")
        && dlx_val.as_str().is_none()
    {
        return Err(AmqpError::precondition_failed(
            50,
            10,
            "PRECONDITION_FAILED - x-dead-letter-exchange must be a string",
        ));
    }
    if let Some(dlrk_val) = opts.arguments.get("x-dead-letter-routing-key") {
        if dlrk_val.as_str().is_none() {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-dead-letter-routing-key must be a string",
            ));
        }
        if !opts.arguments.contains_key("x-dead-letter-exchange") {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - invalid arg 'x-dead-letter-routing-key': x-dead-letter-exchange must be set",
            ));
        }
    }

    if let Some(val) = opts.arguments.get("x-expires") {
        let Some(exp) = val.as_i64() else {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-expires must be a positive integer",
            ));
        };
        if exp <= 0 {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-expires must be a positive integer",
            ));
        }
    }
    if let Some(val) = opts.arguments.get("x-message-ttl") {
        let Some(ttl) = val.as_i64() else {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-message-ttl must be a non-negative integer",
            ));
        };
        if ttl < 0 {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-message-ttl must be a non-negative integer",
            ));
        }
    }
    if let Some(val) = opts.arguments.get("x-max-length") {
        let Some(ml) = val.as_i64() else {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-max-length must be a non-negative integer",
            ));
        };
        if ml < 0 {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-max-length must be a non-negative integer",
            ));
        }
    }
    if let Some(val) = opts.arguments.get("x-max-length-bytes") {
        let Some(mb) = val.as_i64() else {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-max-length-bytes must be a non-negative integer",
            ));
        };
        if mb < 0 {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-max-length-bytes must be a non-negative integer",
            ));
        }
    }
    if let Some(val) = opts.arguments.get("x-overflow") {
        let Some(ov) = val.as_str() else {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-overflow must be a string",
            ));
        };
        if OverflowBehavior::parse(ov).is_none() {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                format!("PRECONDITION_FAILED - invalid x-overflow '{ov}'"),
            ));
        }
    }
    if let Some(val) = opts.arguments.get("x-max-priority") {
        let Some(mp) = val.as_i64() else {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-max-priority must be between 0 and 255",
            ));
        };
        if !(0..=255).contains(&mp) {
            return Err(AmqpError::precondition_failed(
                50,
                10,
                "PRECONDITION_FAILED - x-max-priority must be between 0 and 255",
            ));
        }
    }
    Ok(queue_type)
}

fn validate_channel_publish_locked(
    state: &BrokerState,
    conn_id: u64,
    vhost: &str,
    user: &str,
    exchange: &str,
    routing_key: &str,
    properties: &BasicProperties,
) -> RmqResult<()> {
    let ex_key = (vhost.to_owned(), exchange.to_owned());
    let Some(ex) = state.exchanges.get(&ex_key) else {
        return Err(AmqpError::not_found(
            60,
            40,
            format!("NOT_FOUND - no exchange '{exchange}' in vhost '{vhost}'"),
        ));
    };
    if ex.meta.internal {
        return Err(AmqpError::access_refused(
            60,
            40,
            format!("ACCESS_REFUSED - cannot publish to internal exchange '{exchange}'"),
        ));
    }
    if !exchange.is_empty() {
        state.check_conn_permission(
            Some(conn_id),
            Some(user),
            vhost,
            exchange,
            PermissionKind::Write,
            (60, 40),
        )?;
    } else {
        let is_direct_reply_target = routing_key.starts_with("amq.rabbitmq.reply-to.")
            && state
                .queues
                .contains_key(&(vhost.to_owned(), routing_key.to_owned()));
        if !is_direct_reply_target {
            state.check_conn_permission(
                Some(conn_id),
                Some(user),
                vhost,
                routing_key,
                PermissionKind::Write,
                (60, 40),
            )?;
        }
    }
    validate_published_user_id(state, Some(conn_id), None, user, properties)?;
    Ok(())
}

fn validate_published_user_id(
    state: &BrokerState,
    conn_id: Option<u64>,
    user_meta: Option<&UserMeta>,
    user: &str,
    props: &BasicProperties,
) -> RmqResult<()> {
    if let Some(ref uid) = props.user_id
        && !uid.is_empty()
        && uid != user
    {
        let is_impersonator = if let Some(um) = user_meta {
            um.tags.iter().any(|t| t == "impersonator")
        } else if let Some(cid) = conn_id
            && let Some(conn) = state.connections.get(&cid)
            && let Some(jwt) = &conn.jwt
        {
            jwt.tags.iter().any(|t| t == "impersonator")
        } else {
            state
                .users
                .get(user)
                .is_some_and(|u| u.tags.iter().any(|t| t == "impersonator"))
        };
        if !is_impersonator {
            return Err(AmqpError::precondition_failed(
                60,
                40,
                format!(
                    "PRECONDITION_FAILED - user_id property set to '{uid}' but authenticated user was '{user}'"
                ),
            ));
        }
    }
    Ok(())
}

fn flush_events(events: Vec<OutboundEvent>) {
    for (tx, ev) in events {
        let _ = tx.send(ev);
    }
}
