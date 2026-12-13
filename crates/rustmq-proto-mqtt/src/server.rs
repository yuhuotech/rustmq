//! MQTT 3.1 / 3.1.1 / 5.0 TCP server backed directly by `RabbitMqBroker` (RabbitMQ MQTT semantics).

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use parking_lot::Mutex;
use rustmq_common::{Result, RustMqError, now_millis};
use rustmq_core_rmq::{
    BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions, DeliveredMessage,
    FieldTable, FieldValue, PublishRequest, QueueDeclareOptions, RabbitMqBroker,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::codec::{
    ConnAckPacket, ConnectDecodeError, ConnectPacket, DisconnectPacket, LastWill, MqttPacket,
    MqttProperties, ProtocolVersion, PubAckLike, PublishPacket, QoS, SUBACK_FAILURE, SubAckPacket,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, connack_v3, encode_packet_to_bytes,
    reason_v5, try_decode_connect, try_decode_packet,
};
use crate::topic::{
    amqp_routing_key_to_mqtt_topic, is_valid_topic_filter, is_valid_topic_name,
    mqtt_filter_to_amqp_binding_key, mqtt_topic_matches, mqtt_topic_to_amqp_routing_key,
};

/// Built-in RabbitMQ topic exchange used by the MQTT protocol adapter.
pub const MQTT_EXCHANGE: &str = "amq.topic";

const CHANNEL_ID: u16 = 1;
const QOS0_CONSUMER_TAG: &str = "mqtt-qos0";
const QOS1_CONSUMER_TAG: &str = "mqtt-qos1";
const CONNECT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_PACKET_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONNECT_PACKET_BYTES: usize = 64 * 1024;
const MAX_INBOUND_QOS2_INFLIGHT: usize = 1024;
const MAX_INBOUND_QOS2_BYTES: usize = 32 * 1024 * 1024;
const MAX_RETAINED_PER_VHOST: usize = 10_000;
const MAX_RETAINED_BYTES_PER_VHOST: usize = 64 * 1024 * 1024;
const PERSISTED_MQTT_SESSION_VERSION_V1: u8 = 1;
const PERSISTED_MQTT_SESSION_VERSION: u8 = 2;

const HDR_MQTT_QOS: &str = "x-mqtt-qos";
const HDR_MQTT_TOPIC: &str = "x-mqtt-topic";
const HDR_MQTT_ORIGIN_CONN: &str = "x-mqtt-origin-conn";
const HDR_MQTT_ORIGIN_CLIENT_ID: &str = "x-mqtt-origin-client-id";
const HDR_MQTT_RETAIN: &str = "x-mqtt-retain";
const HDR_MQTT_PAYLOAD_FORMAT: &str = "x-mqtt-payload-format";
const HDR_MQTT_CORRELATION_DATA: &str = "x-mqtt-correlation-data";
const HDR_MQTT_USER_PROPS: &str = "x-mqtt-user-properties";
const HDR_MQTT_EXPIRE_AT_MS: &str = "x-mqtt-expire-at-ms";

/// A retained MQTT message stored per `(vhost, mqtt_topic)`.
#[derive(Debug, Clone)]
pub struct RetainedMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub properties: MqttProperties,
}

impl RetainedMessage {
    fn estimated_bytes(&self) -> usize {
        self.topic
            .len()
            .saturating_add(self.payload.len())
            .saturating_add(self.properties.estimated_bytes())
    }
}

#[derive(Debug, Clone)]
struct StoredRetained {
    msg: RetainedMessage,
    expires_at: Option<Instant>,
    size_bytes: usize,
}

#[derive(Default)]
struct VhostRetainedBucket {
    entries: HashMap<String, StoredRetained>,
    total_bytes: usize,
}

impl VhostRetainedBucket {
    fn evict_expired(&mut self, now: Instant) {
        let mut removed_bytes = 0usize;
        self.entries.retain(|_, stored| {
            if stored.expires_at.is_some_and(|exp| exp <= now) {
                removed_bytes = removed_bytes.saturating_add(stored.size_bytes);
                false
            } else {
                true
            }
        });
        self.total_bytes = self.total_bytes.saturating_sub(removed_bytes);
    }
}

#[derive(Debug, Clone)]
struct SubscriptionEntry {
    qos: QoS,
    no_local: bool,
    retain_as_published: bool,
    subscription_id: Option<u32>,
}

#[derive(Debug, Clone)]
struct PendingInboundQos2 {
    topic: String,
    payload: Bytes,
    retain: bool,
    properties: MqttProperties,
}

impl PendingInboundQos2 {
    fn estimated_bytes(&self) -> usize {
        self.topic
            .len()
            .saturating_add(self.payload.len())
            .saturating_add(self.properties.estimated_bytes())
    }
}

#[derive(Debug, Clone, Copy)]
enum OutboundQos2State {
    /// `PUBLISH(qos=2)` sent, awaiting client's `PUBREC`.
    AwaitPubRec { delivery_tag: Option<u64> },
    /// `PUBREC` received (broker message already acked to guarantee exactly-once delivery) and
    /// `PUBREL` sent, awaiting client's `PUBCOMP`.
    AwaitPubComp,
}

#[derive(Debug, Clone)]
struct PersistentSession {
    owner_user: String,
    subscriptions: HashMap<String, SubscriptionEntry>,
    inbound_qos2: HashMap<u16, PendingInboundQos2>,
    outbound_pubrel: Vec<u16>,
    next_packet_id: u16,
}

impl Default for PersistentSession {
    fn default() -> Self {
        Self {
            owner_user: String::new(),
            subscriptions: HashMap::new(),
            inbound_qos2: HashMap::new(),
            outbound_pubrel: Vec::new(),
            next_packet_id: 1,
        }
    }
}

struct ActiveClientEntry {
    token: u64,
    owner_user: String,
    broker_conn_id: u64,
    kick_tx: watch::Sender<bool>,
}

#[derive(Default)]
struct ClientSlot {
    active: Option<ActiveClientEntry>,
    persistent: Option<PersistentSession>,
    removed: bool,
}

/// Shared broker-scoped MQTT runtime state (retained messages, persistent sessions, active clients).
#[derive(Default)]
pub struct MqttServerState {
    /// Retained messages partitioned by `vhost` with O(1) tracked counts and byte totals.
    retained_by_vhost: DashMap<String, Arc<Mutex<VhostRetainedBucket>>>,
    /// Keyed by `(vhost, client_id)` with per-client mutexes so active ownership, persistent
    /// snapshots, and redb KV writes serialize atomically per client without blocking other clients
    /// or holding DashMap shard locks across I/O.
    clients: DashMap<(String, String), Arc<Mutex<ClientSlot>>>,
    next_session_token: AtomicU64,
}

fn encode_persisted_session_meta(
    owner_user: &str,
    subs: &HashMap<String, SubscriptionEntry>,
    next_packet_id: u16,
    outbound_pubrel: &[u16],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        72 + owner_user.len() + subs.len() * 32 + outbound_pubrel.len() * 2,
    );
    out.push(PERSISTED_MQTT_SESSION_VERSION);
    let owner_bytes = owner_user.as_bytes();
    out.extend_from_slice(&(owner_bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(owner_bytes);
    out.extend_from_slice(&(subs.len() as u32).to_be_bytes());
    for (filter, entry) in subs {
        let fb = filter.as_bytes();
        out.extend_from_slice(&(fb.len() as u32).to_be_bytes());
        out.extend_from_slice(fb);
        out.push(entry.qos.as_u8());
        let flags = u8::from(entry.no_local)
            | (u8::from(entry.retain_as_published) << 1)
            | (u8::from(entry.subscription_id.is_some()) << 2);
        out.push(flags);
        if let Some(id) = entry.subscription_id {
            out.extend_from_slice(&id.to_be_bytes());
        }
    }
    out.extend_from_slice(&next_packet_id.max(1).to_be_bytes());
    out.extend_from_slice(&(outbound_pubrel.len() as u32).to_be_bytes());
    for &pid in outbound_pubrel {
        out.extend_from_slice(&pid.to_be_bytes());
    }
    out
}

type DecodedSessionMeta = (String, HashMap<String, SubscriptionEntry>, u16, Vec<u16>);

fn decode_persisted_session_meta(raw: &[u8]) -> Option<DecodedSessionMeta> {
    let mut cur = 0usize;
    let ver = *raw.get(cur)?;
    cur += 1;
    if ver != PERSISTED_MQTT_SESSION_VERSION_V1 && ver != PERSISTED_MQTT_SESSION_VERSION {
        return None;
    }
    let owner_len = u32::from_be_bytes(raw.get(cur..cur + 4)?.try_into().ok()?) as usize;
    cur += 4;
    let owner = std::str::from_utf8(raw.get(cur..cur + owner_len)?).ok()?.to_owned();
    cur += owner_len;
    let sub_count = u32::from_be_bytes(raw.get(cur..cur + 4)?.try_into().ok()?) as usize;
    cur += 4;
    let mut subs = HashMap::with_capacity(sub_count.min(4096));
    for _ in 0..sub_count {
        let flen = u32::from_be_bytes(raw.get(cur..cur + 4)?.try_into().ok()?) as usize;
        cur += 4;
        let filter = std::str::from_utf8(raw.get(cur..cur + flen)?).ok()?.to_owned();
        cur += flen;
        let qos = QoS::from_u8(*raw.get(cur)?).ok()?;
        cur += 1;
        let flags = *raw.get(cur)?;
        cur += 1;
        let no_local = (flags & 1) != 0;
        let retain_as_published = (flags & 2) != 0;
        let subscription_id = if (flags & 4) != 0 {
            let id = u32::from_be_bytes(raw.get(cur..cur + 4)?.try_into().ok()?);
            cur += 4;
            Some(id)
        } else {
            None
        };
        subs.insert(
            filter,
            SubscriptionEntry {
                qos,
                no_local,
                retain_as_published,
                subscription_id,
            },
        );
    }
    let (next_packet_id, outbound_pubrel) = if ver >= PERSISTED_MQTT_SESSION_VERSION {
        let next_pid = u16::from_be_bytes(raw.get(cur..cur + 2)?.try_into().ok()?).max(1);
        cur += 2;
        let pr_count = u32::from_be_bytes(raw.get(cur..cur + 4)?.try_into().ok()?) as usize;
        cur += 4;
        let mut pubrels = Vec::with_capacity(pr_count.min(4096));
        for _ in 0..pr_count {
            let pid = u16::from_be_bytes(raw.get(cur..cur + 2)?.try_into().ok()?);
            cur += 2;
            if pid != 0 {
                pubrels.push(pid);
            }
        }
        (next_pid, pubrels)
    } else {
        (1, Vec::new())
    };
    Some((owner, subs, next_packet_id, outbound_pubrel))
}

impl MqttServerState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Purges all in-memory retained messages and persistent/active client slots for a deleted vhost.
    pub fn purge_vhost(&self, vhost: &str) {
        self.retained_by_vhost.remove(vhost);
        let keys: Vec<(String, String)> = self
            .clients
            .iter()
            .filter(|e| e.key().0 == vhost)
            .map(|e| e.key().clone())
            .collect();
        for key in keys {
            if let Some((_, slot_arc)) = self.clients.remove(&key) {
                let mut slot = slot_arc.lock();
                slot.removed = true;
                slot.persistent = None;
                if let Some(active) = slot.active.take() {
                    let _ = active.kick_tx.send(true);
                }
            }
        }
    }

    /// Look up a retained message for `(vhost, topic)`, evicting if expired.
    pub fn get_retained(&self, vhost: &str, topic: &str) -> Option<RetainedMessage> {
        let bucket_arc = self.retained_by_vhost.get(vhost)?.value().clone();
        let now = Instant::now();
        let mut bucket = bucket_arc.lock();
        let expired = bucket
            .entries
            .get(topic)
            .and_then(|s| s.expires_at)
            .is_some_and(|exp| exp <= now);
        if expired {
            if let Some(old) = bucket.entries.remove(topic) {
                bucket.total_bytes = bucket.total_bytes.saturating_sub(old.size_bytes);
            }
            return None;
        }
        let stored = bucket.entries.get(topic)?;
        let mut msg = stored.msg.clone();
        if let Some(exp) = stored.expires_at {
            let rem_secs = exp
                .saturating_duration_since(now)
                .as_millis()
                .div_ceil(1000)
                .max(1);
            msg.properties.message_expiry_interval = Some(rem_secs.min(u32::MAX as u128) as u32);
        }
        Some(msg)
    }

    /// Count non-expired retained messages currently stored in `vhost`.
    pub fn retained_count(&self, vhost: &str) -> usize {
        let Some(bucket_arc) = self.retained_by_vhost.get(vhost).map(|e| e.value().clone()) else {
            return 0;
        };
        let now = Instant::now();
        let mut bucket = bucket_arc.lock();
        bucket.evict_expired(now);
        bucket.entries.len()
    }

    fn set_retained(&self, vhost: &str, mut msg: RetainedMessage) {
        msg.properties = msg.properties.sanitized_for_retain();
        if msg.payload.is_empty() || msg.properties.message_expiry_interval == Some(0) {
            if let Some(bucket_arc) = self.retained_by_vhost.get(vhost).map(|e| e.value().clone()) {
                let mut bucket = bucket_arc.lock();
                if let Some(old) = bucket.entries.remove(&msg.topic) {
                    bucket.total_bytes = bucket.total_bytes.saturating_sub(old.size_bytes);
                }
            }
            return;
        }
        let now = Instant::now();
        let expires_at = msg
            .properties
            .message_expiry_interval
            .map(|secs| now + Duration::from_secs(u64::from(secs)));
        let size_bytes = msg.estimated_bytes();
        let bucket_arc = self
            .retained_by_vhost
            .entry(vhost.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(VhostRetainedBucket::default())))
            .value()
            .clone();
        let mut bucket = bucket_arc.lock();
        let existing_bytes = bucket.entries.get(&msg.topic).map(|e| e.size_bytes);
        let projected_count = if existing_bytes.is_some() {
            bucket.entries.len()
        } else {
            bucket.entries.len() + 1
        };
        let projected_bytes = bucket
            .total_bytes
            .saturating_sub(existing_bytes.unwrap_or(0))
            .saturating_add(size_bytes);
        // Lazy per-vhost expiry sweep only when approaching quota (O(1) steady-state).
        if projected_count > MAX_RETAINED_PER_VHOST
            || projected_bytes > MAX_RETAINED_BYTES_PER_VHOST
        {
            bucket.evict_expired(now);
            let existing_after = bucket.entries.get(&msg.topic).map(|e| e.size_bytes);
            let new_count = if existing_after.is_some() {
                bucket.entries.len()
            } else {
                bucket.entries.len() + 1
            };
            let new_bytes = bucket
                .total_bytes
                .saturating_sub(existing_after.unwrap_or(0))
                .saturating_add(size_bytes);
            if new_count > MAX_RETAINED_PER_VHOST || new_bytes > MAX_RETAINED_BYTES_PER_VHOST {
                warn!(
                    vhost = %vhost,
                    topic = %msg.topic,
                    new_count,
                    new_bytes,
                    "dropping MQTT retained message: vhost retained quota exceeded"
                );
                return;
            }
        }
        let topic = msg.topic.clone();
        if let Some(old) = bucket.entries.insert(
            topic,
            StoredRetained {
                msg,
                expires_at,
                size_bytes,
            },
        ) {
            bucket.total_bytes = bucket.total_bytes.saturating_sub(old.size_bytes);
        }
        bucket.total_bytes = bucket.total_bytes.saturating_add(size_bytes);
    }

    fn matching_retained(&self, vhost: &str, filter: &str) -> Vec<RetainedMessage> {
        let Some(bucket_arc) = self.retained_by_vhost.get(vhost).map(|e| e.value().clone()) else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut bucket = bucket_arc.lock();
        bucket.evict_expired(now);
        let mut out = Vec::new();
        for (entry_topic, stored) in &bucket.entries {
            if mqtt_topic_matches(filter, entry_topic) {
                let mut msg = stored.msg.clone();
                if let Some(exp) = stored.expires_at {
                    let rem_secs = exp
                        .saturating_duration_since(now)
                        .as_millis()
                        .div_ceil(1000)
                        .max(1);
                    msg.properties.message_expiry_interval =
                        Some(rem_secs.min(u32::MAX as u128) as u32);
                }
                out.push(msg);
            }
        }
        out.sort_by(|a, b| a.topic.cmp(&b.topic));
        out
    }

    fn with_client_slot<R>(
        &self,
        vhost: &str,
        client_id: &str,
        f: impl FnOnce(&mut ClientSlot) -> R,
    ) -> R {
        let key = (vhost.to_owned(), client_id.to_owned());
        loop {
            let slot_arc = self
                .clients
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(ClientSlot::default())))
                .value()
                .clone();
            let mut slot = slot_arc.lock();
            if !slot.removed {
                return f(&mut slot);
            }
        }
    }

    fn with_existing_client_slot<R>(
        &self,
        vhost: &str,
        client_id: &str,
        f: impl FnOnce(&mut ClientSlot) -> R,
    ) -> Option<(Arc<Mutex<ClientSlot>>, R)> {
        let key = (vhost.to_owned(), client_id.to_owned());
        let slot_arc = self.clients.get(&key)?.value().clone();
        let mut slot = slot_arc.lock();
        if slot.removed {
            return None;
        }
        let res = f(&mut slot);
        drop(slot);
        Some((slot_arc, res))
    }

    fn maybe_remove_empty_slot(
        &self,
        vhost: &str,
        client_id: &str,
        slot_arc: &Arc<Mutex<ClientSlot>>,
    ) {
        let key = (vhost.to_owned(), client_id.to_owned());
        // Never block on `slot_arc` while holding a DashMap shard lock (`try_lock` avoids AB-BA
        // deadlock; if a concurrent reconnect currently holds the slot lock, the slot is active).
        self.clients.remove_if(&key, |_, current| {
            if !Arc::ptr_eq(current, slot_arc) {
                return false;
            }
            if let Some(mut s) = current.try_lock()
                && s.active.is_none()
                && s.persistent.is_none()
            {
                s.removed = true;
                return true;
            }
            false
        });
    }

    #[allow(clippy::type_complexity)]
    fn register_active_client(
        &self,
        vhost: &str,
        client_id: &str,
        username: &str,
        broker_conn_id: u64,
    ) -> std::result::Result<(u64, watch::Receiver<bool>, Option<u64>), ()> {
        let token = self.next_session_token.fetch_add(1, Ordering::Relaxed) + 1;
        let (kick_tx, kick_rx) = watch::channel(false);
        self.with_client_slot(vhost, client_id, |slot| {
            if let Some(ref saved) = slot.persistent
                && !saved.owner_user.is_empty()
                && saved.owner_user != username
            {
                return Err(());
            }
            if let Some(ref active) = slot.active
                && active.owner_user != username
            {
                return Err(());
            }
            let prev_conn_id = if let Some(prev) = slot.active.replace(ActiveClientEntry {
                token,
                owner_user: username.to_owned(),
                broker_conn_id,
                kick_tx,
            }) {
                let _ = prev.kick_tx.send(true);
                Some(prev.broker_conn_id)
            } else {
                None
            };
            Ok((token, kick_rx, prev_conn_id))
        })
    }

    fn with_active_owner<F>(&self, vhost: &str, client_id: &str, token: u64, f: F) -> bool
    where
        F: FnOnce(),
    {
        self.with_existing_client_slot(vhost, client_id, |slot| {
            if slot.active.as_ref().is_some_and(|a| a.token == token) {
                f();
                return true;
            }
            false
        })
        .is_some_and(|(_, owned)| owned)
    }

    fn load_persistent_session(&self, vhost: &str, client_id: &str) -> Option<PersistentSession> {
        self.with_existing_client_slot(vhost, client_id, |slot| slot.persistent.clone())
            .and_then(|(_, saved)| saved)
    }

    fn clear_persistent_session<F>(
        &self,
        vhost: &str,
        client_id: &str,
        token: u64,
        on_clear: F,
    ) -> bool
    where
        F: FnOnce(),
    {
        self.with_existing_client_slot(vhost, client_id, |slot| {
            if slot.active.as_ref().is_some_and(|a| a.token == token) {
                slot.persistent = None;
                on_clear();
                return true;
            }
            false
        })
        .is_some_and(|(_, cleared)| cleared)
    }

    /// Atomically updates persistent session state and invokes `on_update` (e.g. redb KV write)
    /// under the per-client mutex, preventing stale connections from overwriting a newer session
    /// or resurrecting a `clean_session=true` wipe while keeping unrelated clients unblocked.
    fn update_persistent_session<F>(
        &self,
        vhost: &str,
        client_id: &str,
        token: u64,
        saved: PersistentSession,
        on_update: F,
    ) -> bool
    where
        F: FnOnce(),
    {
        self.with_existing_client_slot(vhost, client_id, |slot| {
            if slot.active.as_ref().is_some_and(|a| a.token == token) {
                slot.persistent = Some(saved);
                on_update();
                return true;
            }
            false
        })
        .is_some_and(|(_, updated)| updated)
    }

    /// Remove our active entry only if no newer connection replaced it.
    fn unregister_active_client(&self, vhost: &str, client_id: &str, token: u64) -> bool {
        let Some((slot_arc, (removed_active, empty))) =
            self.with_existing_client_slot(vhost, client_id, |slot| {
                if slot.active.as_ref().is_some_and(|a| a.token == token) {
                    slot.active = None;
                    (true, slot.persistent.is_none())
                } else {
                    (false, slot.active.is_none() && slot.persistent.is_none())
                }
            })
        else {
            return false;
        };
        if empty {
            self.maybe_remove_empty_slot(vhost, client_id, &slot_arc);
        }
        removed_active
    }

    /// Atomically finalize a disconnecting session while holding the per-client mutex:
    /// if no newer connection took ownership, either save `persist` + run `on_persist` (KV write)
    /// or clear persistent state + run `on_non_persistent_cleanup` BEFORE releasing ownership to
    /// any fast-reconnecting client.
    fn finish_client_session<Fp, Fc>(
        &self,
        vhost: &str,
        client_id: &str,
        token: u64,
        persist: Option<PersistentSession>,
        on_persist: Fp,
        on_non_persistent_cleanup: Fc,
    ) -> bool
    where
        Fp: FnOnce(),
        Fc: FnOnce(),
    {
        let Some((slot_arc, (finished, empty))) =
            self.with_existing_client_slot(vhost, client_id, |slot| {
                if slot.active.as_ref().is_some_and(|a| a.token == token) {
                    slot.active = None;
                    match persist {
                        Some(saved) => {
                            slot.persistent = Some(saved);
                            on_persist();
                        }
                        None => {
                            slot.persistent = None;
                            on_non_persistent_cleanup();
                        }
                    }
                    (true, slot.active.is_none() && slot.persistent.is_none())
                } else {
                    (false, slot.active.is_none() && slot.persistent.is_none())
                }
            })
        else {
            return false;
        };
        if empty {
            self.maybe_remove_empty_slot(vhost, client_id, &slot_arc);
        }
        finished
    }
}

/// Parse RabbitMQ MQTT plugin credentials: `"vhost:username"` or plain `"username"` (uses `default_vhost`).
pub fn parse_mqtt_credentials(
    raw_username: Option<&str>,
    default_vhost: &str,
) -> Option<(String, String)> {
    let raw = raw_username?;
    if raw.is_empty() {
        return None;
    }
    if let Some((vhost, user)) = raw.split_once(':') {
        if vhost.is_empty() || user.is_empty() {
            return None;
        }
        return Some((vhost.to_owned(), user.to_owned()));
    }
    Some((default_vhost.to_owned(), raw.to_owned()))
}

/// Compute the RabbitMQ MQTT session queue name (`mqtt-subscription-{client_id}qos{0|1}`).
pub fn mqtt_queue_name(client_id: &str, qos_tier: u8) -> String {
    format!("mqtt-subscription-{client_id}qos{qos_tier}")
}

/// Start the MQTT 3.1.1 & MQTT 5.0 TCP server (default port `1883`) until `shutdown` signals `true`.
pub async fn start_mqtt_server(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let state = Arc::new(MqttServerState::new());
    start_mqtt_server_with_state(listener, broker, state, shutdown).await
}

/// Start the MQTT TCP server with a caller-provided `MqttServerState`.
pub async fn start_mqtt_server_with_state(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    state: Arc<MqttServerState>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    let weak_state = Arc::downgrade(&state);
    broker.register_vhost_deleted_hook(Arc::new(move |deleted_vhost| {
        if let Some(st) = weak_state.upgrade() {
            st.purge_vhost(deleted_vhost);
        }
    }));
    info!(addr = %local_addr, "MQTT 3.1.1 / 5.0 TCP listener started");
    let mut conns = tokio::task::JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let state_ref = Arc::clone(&state);
                        let conn_shutdown = shutdown.clone();
                        conns.spawn(async move {
                            if let Err(e) = handle_mqtt_stream(
                                stream,
                                peer_addr,
                                broker_ref,
                                state_ref,
                                conn_shutdown,
                            ).await {
                                debug!(peer = %peer_addr, error = %e, "MQTT connection ended");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "MQTT accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    info!(addr = %local_addr, "MQTT listener shutting down");
                    break;
                }
            }
        }
    }

    let drain = async { while conns.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_millis(500), drain)
        .await
        .is_err()
    {
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }

    Ok(())
}

/// Handle a single MQTT stream (TCP or TLS) end-to-end.
pub async fn handle_mqtt_stream<S>(
    mut stream: S,
    peer_addr: SocketAddr,
    broker: Arc<RabbitMqBroker>,
    state: Arc<MqttServerState>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut read_buf = BytesMut::with_capacity(4096);

    // 1. Read and decode the initial CONNECT packet with handshake timeout.
    let connect = match read_connect_handshake(&mut stream, &mut read_buf, &mut shutdown).await? {
        HandshakeOutcome::Connected(pkt) => pkt,
        HandshakeOutcome::UnsupportedProtocol { name, level } => {
            let (resp_ver, code) = if name == "MQTT" && level >= 5 {
                (ProtocolVersion::V5, reason_v5::UNSUPPORTED_PROTOCOL_VERSION)
            } else {
                (
                    ProtocolVersion::V311,
                    connack_v3::UNACCEPTABLE_PROTOCOL_VERSION,
                )
            };
            let _ = send_connack(&mut stream, resp_ver, false, code, MqttProperties::default()).await;
            return Ok(());
        }
        HandshakeOutcome::PayloadFormatInvalid { version } => {
            if version.is_v5() {
                let _ = send_connack(
                    &mut stream,
                    version,
                    false,
                    reason_v5::PAYLOAD_FORMAT_INVALID,
                    MqttProperties::default(),
                )
                .await;
            }
            return Ok(());
        }
        HandshakeOutcome::Closed => return Ok(()),
    };

    let version = connect.version;

    // MQTT 5.0 §3.1.2.11.9: reject unsupported enhanced authentication methods explicitly.
    if version.is_v5() && connect.properties.authentication_method.is_some() {
        let _ = send_connack(
            &mut stream,
            version,
            false,
            reason_v5::BAD_AUTHENTICATION_METHOD,
            MqttProperties::default(),
        )
        .await;
        return Ok(());
    }

    // 2. Validate Client Identifier (assign one when empty if allowed).
    let (client_id, assigned_client_id) = if connect.client_id.is_empty() {
        if !version.is_v5() && !connect.clean_session {
            let _ = send_connack(
                &mut stream,
                version,
                false,
                connack_v3::IDENTIFIER_REJECTED,
                MqttProperties::default(),
            )
            .await;
            return Ok(());
        }
        let generated = format!("mqtt-client-{}", Uuid::new_v4().simple());
        (generated.clone(), Some(generated))
    } else {
        (connect.client_id.clone(), None)
    };

    // Validate Will topic if provided.
    if let Some(ref will) = connect.will
        && !is_valid_topic_name(&will.topic)
    {
        let code = if version.is_v5() {
            reason_v5::TOPIC_NAME_INVALID
        } else {
            connack_v3::NOT_AUTHORIZED
        };
        let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
        return Ok(());
    }

    // 3. Authenticate via RabbitMqBroker (supports "username", "vhost:username", and MQTT 5.0
    //    omitted/empty username with OAuth2/JWT bearer token in password).
    let default_vhost = broker.config().default_vhost.as_str();
    let password_str = match connect.password.as_deref() {
        Some(raw) => match std::str::from_utf8(raw) {
            Ok(s) => s,
            Err(_) => {
                let code = if version.is_v5() {
                    reason_v5::BAD_USER_NAME_OR_PASSWORD
                } else {
                    connack_v3::BAD_USERNAME_OR_PASSWORD
                };
                let _ = send_connack(&mut stream, version, false, code, MqttProperties::default())
                    .await;
                return Ok(());
            }
        },
        None => "",
    };

    let (vhost, raw_user) = match parse_mqtt_credentials(connect.username.as_deref(), default_vhost)
    {
        Some(pair) => pair,
        None if connect.username.as_deref().unwrap_or("").is_empty()
            && !password_str.is_empty() =>
        {
            (default_vhost.to_owned(), String::new())
        }
        None => {
            let code = if version.is_v5() {
                reason_v5::BAD_USER_NAME_OR_PASSWORD
            } else {
                connack_v3::BAD_USERNAME_OR_PASSWORD
            };
            let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
            return Ok(());
        }
    };

    let Some(user_meta) = broker.authenticate(&raw_user, password_str) else {
        let code = if version.is_v5() {
            reason_v5::BAD_USER_NAME_OR_PASSWORD
        } else {
            connack_v3::BAD_USERNAME_OR_PASSWORD
        };
        let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
        return Ok(());
    };

    if broker.user_meta_has_vhost_access(&user_meta, &vhost).is_err() {
        let code = if version.is_v5() {
            reason_v5::NOT_AUTHORIZED
        } else {
            connack_v3::NOT_AUTHORIZED
        };
        let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
        return Ok(());
    }
    let username = user_meta.name;
    let user_jwt = user_meta.jwt;

    // 3b. Enforce persisted cross-restart MQTT session ownership BEFORE taking over `client_id`.
    let persisted_disk_session = broker
        .get_mqtt_session_meta(&vhost, &client_id)
        .and_then(|raw| decode_persisted_session_meta(&raw));
    if let Some((ref persisted_owner, _, _, _)) = persisted_disk_session
        && !persisted_owner.is_empty()
        && persisted_owner != &username
    {
        let code = if version.is_v5() {
            reason_v5::NOT_AUTHORIZED
        } else {
            connack_v3::NOT_AUTHORIZED
        };
        let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
        return Ok(());
    }

    // 4. Register broker connection & channel BEFORE claiming the active client slot so any
    //    concurrent takeover ALWAYS observes a real non-zero `broker_conn_id` to cancel/recover.
    let mut client_props = FieldTable::new();
    client_props.insert(
        "protocol".into(),
        FieldValue::LongString(version.label().into()),
    );
    client_props.insert(
        "client_id".into(),
        FieldValue::LongString(client_id.clone()),
    );
    let conn_id = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: vhost.clone(),
            user: username.clone(),
            peer_host: peer_addr.ip().to_string(),
            peer_port: peer_addr.port(),
            client_properties: client_props,
            frame_max: 131_072,
            heartbeat: connect.keep_alive,
        },
        user_jwt,
    );

    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    if let Err(e) = broker.open_channel(conn_id, CHANNEL_ID, event_tx) {
        broker.close_connection(conn_id);
        let code = if version.is_v5() {
            reason_v5::SERVER_UNAVAILABLE
        } else {
            connack_v3::SERVER_UNAVAILABLE
        };
        let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
        return Err(RustMqError::Protocol(e.to_string()));
    }

    let Ok((session_token, mut kick_rx, prev_conn_id)) =
        state.register_active_client(&vhost, &client_id, &username, conn_id)
    else {
        broker.close_connection(conn_id);
        let code = if version.is_v5() {
            reason_v5::NOT_AUTHORIZED
        } else {
            connack_v3::NOT_AUTHORIZED
        };
        let _ = send_connack(&mut stream, version, false, code, MqttProperties::default()).await;
        return Ok(());
    };

    // Synchronously detach the displaced connection's consumers and requeue its unacked deliveries
    // BEFORE cleaning or re-attaching session queues so old & new sessions never race on the same
    // durable queue (while leaving the old connection's channel briefly open to emit DISCONNECT/LWT).
    if let Some(prev_cid) = prev_conn_id {
        let _ = broker.basic_cancel(prev_cid, CHANNEL_ID, QOS0_CONSUMER_TAG);
        let _ = broker.basic_cancel(prev_cid, CHANNEL_ID, QOS1_CONSUMER_TAG);
        let _ = broker.basic_recover(prev_cid, CHANNEL_ID, true);
    }

    struct MqttConnCleanupGuard {
        state: Arc<MqttServerState>,
        broker: Arc<RabbitMqBroker>,
        vhost: String,
        client_id: String,
        session_token: u64,
        conn_id: Option<u64>,
        active: bool,
    }
    impl MqttConnCleanupGuard {
        fn disarm_and_cleanup(&mut self) -> bool {
            self.active = false;
            let still_owner = self.state.unregister_active_client(
                &self.vhost,
                &self.client_id,
                self.session_token,
            );
            if let Some(cid) = self.conn_id.take() {
                self.broker.close_connection(cid);
            }
            still_owner
        }
    }
    impl Drop for MqttConnCleanupGuard {
        fn drop(&mut self) {
            if self.active {
                let _ = self.disarm_and_cleanup();
            }
        }
    }
    let mut cleanup_guard = MqttConnCleanupGuard {
        state: Arc::clone(&state),
        broker: Arc::clone(&broker),
        vhost: vhost.clone(),
        client_id: client_id.clone(),
        session_token,
        conn_id: Some(conn_id),
        active: true,
    };

    let client_receive_maximum = version
        .is_v5()
        .then(|| connect.properties.receive_maximum.filter(|&v| v > 0))
        .flatten();
    if let Some(recv_max) = client_receive_maximum {
        // Use `global = true` so dynamic `set_qos` adjustments immediately take effect on the
        // already-attached `QOS1_CONSUMER_TAG` (`QOS0_CONSUMER_TAG` is `no_ack = true` and does
        // not occupy `ch.unacked`).
        let _ = broker.set_qos(conn_id, CHANNEL_ID, 0, recv_max, true);
    }
    let mut force_close_rx = broker.subscribe_connection_close(conn_id);

    // 5. Session persistence setup (clean_session vs persistent durable queue).
    let qos0_queue = mqtt_queue_name(&client_id, 0);
    let qos1_queue = mqtt_queue_name(&client_id, 1);

    // Per MQTT 5.0 §3.1.2.11.2, omitted Session Expiry Interval defaults to 0 (non-persistent).
    let connect_session_expiry_zero = version.is_v5()
        && connect.properties.session_expiry_interval.unwrap_or(0) == 0;
    let mut persist_session = if version.is_v5() {
        connect.properties.session_expiry_interval.unwrap_or(0) > 0
    } else {
        !connect.clean_session
    };

    let mut subscriptions: HashMap<String, SubscriptionEntry> = HashMap::new();
    let mut inbound_qos2: HashMap<u16, PendingInboundQos2> = HashMap::new();
    let mut restored_outbound_pubrel: Vec<u16> = Vec::new();
    let mut restored_next_packet_id: u16 = 1;
    let mut session_present = false;
    let mut restore_qos1_queue = false;

    if connect.clean_session {
        state.clear_persistent_session(&vhost, &client_id, session_token, || {
            let _ = broker.delete_mqtt_session_meta(&vhost, &client_id);
            let _ = broker.delete_queue(
                Some(conn_id),
                Some(&username),
                &vhost,
                &qos0_queue,
                false,
                false,
                false,
            );
            let _ = broker.delete_queue(
                Some(conn_id),
                Some(&username),
                &vhost,
                &qos1_queue,
                false,
                false,
                false,
            );
        });
    } else {
        if let Some(saved) = state.load_persistent_session(&vhost, &client_id) {
            session_present = true;
            subscriptions = saved.subscriptions;
            inbound_qos2 = saved.inbound_qos2;
            restored_outbound_pubrel = saved.outbound_pubrel;
            restored_next_packet_id = saved.next_packet_id.max(1);
        } else if let Some((_, saved_subs, saved_next_pid, saved_pubrels)) = persisted_disk_session
        {
            session_present = true;
            subscriptions = saved_subs;
            restored_next_packet_id = saved_next_pid.max(1);
            restored_outbound_pubrel = saved_pubrels;
        }
        if broker.get_queue_stats(&vhost, &qos1_queue).is_some() {
            session_present = true;
            restore_qos1_queue = true;
            if subscriptions.is_empty() {
                for binding in broker.list_queue_bindings(&vhost, &qos1_queue) {
                    if binding.source == MQTT_EXCHANGE && !binding.routing_key.is_empty() {
                        let filter = binding
                            .routing_key
                            .split('.')
                            .map(|w| if w == "*" { "+" } else { w })
                            .collect::<Vec<_>>()
                            .join("/");
                        subscriptions.insert(
                            filter,
                            SubscriptionEntry {
                                qos: QoS::AtLeastOnce,
                                no_local: false,
                                retain_as_published: false,
                                subscription_id: None,
                            },
                        );
                    }
                }
            }
        }
    }

    // MQTT 3.1 §3.2: connect acknowledge flags byte is reserved and MUST be 0 (no session_present).
    if version == ProtocolVersion::V31 {
        session_present = false;
    }

    // Abort cleanly if a newer connection already superseded us before sending CONNACK
    // (avoiding CONNACK, Will publication, or creating duplicate queues/consumers).
    if *kick_rx.borrow() {
        debug!(client_id = %client_id, "MQTT connection superseded before CONNACK");
        return Ok(());
    }

    // 6. Send CONNACK (for MQTT 5.0, explicitly advertise Receive Maximum and Shared Subscription
    // Available = 0 per MQTT 5.0 §3.2.2.3, plus AssignedClientIdentifier if generated).
    let mut connack_props = MqttProperties::default();
    if version.is_v5() {
        connack_props.receive_maximum = Some(MAX_INBOUND_QOS2_INFLIGHT as u16);
        connack_props.shared_subscription_available = Some(0);
        if let Some(assigned) = assigned_client_id {
            connack_props.assigned_client_identifier = Some(assigned);
        }
    }
    let ok_code = if version.is_v5() {
        reason_v5::SUCCESS
    } else {
        connack_v3::ACCEPTED
    };
    let (mut reader, raw_writer) = tokio::io::split(stream);
    let mut writer = BufWriter::with_capacity(32 * 1024, raw_writer);
    send_connack(&mut writer, version, session_present, ok_code, connack_props).await?;

    // Check takeover again immediately after CONNACK before attaching queues/consumers.
    if *kick_rx.borrow() {
        debug!(client_id = %client_id, "MQTT connection superseded right after CONNACK");
        if version.is_v5() {
            let _ = write_packet_out(
                &mut writer,
                &MqttPacket::Disconnect(DisconnectPacket {
                    reason_code: reason_v5::SESSION_TAKEN_OVER,
                    properties: MqttProperties::default(),
                }),
                version,
            )
            .await;
        }
        return Ok(());
    }

    let mut outbound_qos2: HashMap<u16, OutboundQos2State> =
        HashMap::with_capacity(restored_outbound_pubrel.len());
    for &pid in &restored_outbound_pubrel {
        outbound_qos2.insert(pid, OutboundQos2State::AwaitPubComp);
    }

    let mut session = MqttSession {
        version,
        vhost: vhost.clone(),
        username: username.clone(),
        client_id: client_id.clone(),
        session_token,
        conn_id,
        persist_session,
        client_max_packet_size: connect.properties.maximum_packet_size,
        client_receive_maximum,
        applied_broker_prefetch: client_receive_maximum,
        channel_flow_paused: false,
        qos0_queue: qos0_queue.clone(),
        qos1_queue: qos1_queue.clone(),
        qos0_declared: false,
        qos1_declared: false,
        qos0_consuming: false,
        qos1_consuming: false,
        subscriptions,
        inbound_qos2,
        outbound_qos1: HashMap::new(),
        outbound_qos2,
        pending_retained: VecDeque::new(),
        pending_broker_deliveries: VecDeque::new(),
        next_packet_id: restored_next_packet_id,
        will: connect.will,
        broker: Arc::clone(&broker),
        state: Arc::clone(&state),
    };
    // Account for any restored AwaitPubComp entries against MQTT 5.0 Receive Maximum BEFORE
    // attaching consumers so queued deliveries cannot exceed the client's quota on reconnect.
    session.refresh_receive_maximum_flow();

    // Per MQTT 3.1.1/5.0 §4.4: resend any unacknowledged outbound PUBREL packets strictly AFTER
    // CONNACK and BEFORE attaching consumers to pull new deliveries.
    for pid in restored_outbound_pubrel {
        write_packet_out(
            &mut writer,
            &MqttPacket::PubRel(PubAckLike::success(pid)),
            version,
        )
        .await?;
    }

    // Re-attach durable QoS 1/2 consumer (and restore any persisted QoS 0 bindings) atomically
    // under `ClientSlot` ownership so a connection superseded during CONNACK/PUBREL writes can
    // NEVER resurrect deleted durable queues or attach a competing consumer.
    let restored_qos0_filters: Vec<String> = session
        .subscriptions
        .iter()
        .filter(|(_, s)| s.qos == QoS::AtMostOnce)
        .map(|(f, _)| f.clone())
        .collect();
    let needs_qos1_restore = restore_qos1_queue
        || session
            .subscriptions
            .values()
            .any(|s| s.qos >= QoS::AtLeastOnce);
    let still_owner_on_restore = state.with_active_owner(&vhost, &client_id, session_token, || {
        if !restored_qos0_filters.is_empty() {
            if let Err(e) = session.ensure_qos0_queue() {
                warn!(
                    client_id = %client_id,
                    error = %e,
                    "failed to re-declare persistent MQTT qos0 queue"
                );
            } else {
                for filter in &restored_qos0_filters {
                    let amqp_key = mqtt_filter_to_amqp_binding_key(filter);
                    let _ = broker.bind_queue(
                        Some(conn_id),
                        Some(&username),
                        &vhost,
                        &qos0_queue,
                        MQTT_EXCHANGE,
                        &amqp_key,
                        FieldTable::new(),
                    );
                }
                if let Err(e) = session.ensure_qos0_consumer() {
                    warn!(
                        client_id = %client_id,
                        error = %e,
                        "failed to re-attach persistent MQTT qos0 consumer"
                    );
                }
            }
        }

        if needs_qos1_restore && let Err(e) = session.ensure_qos1_queue_and_consumer() {
            warn!(
                client_id = %client_id,
                error = %e,
                "failed to re-attach persistent MQTT qos1 queue"
            );
        }
    });
    if !still_owner_on_restore || *kick_rx.borrow() {
        debug!(
            client_id = %client_id,
            "MQTT connection superseded before attaching restored queues/consumers"
        );
        if version.is_v5() {
            let _ = write_packet_out(
                &mut writer,
                &MqttPacket::Disconnect(DisconnectPacket {
                    reason_code: reason_v5::SESSION_TAKEN_OVER,
                    properties: MqttProperties::default(),
                }),
                version,
            )
            .await;
        }
        return Ok(());
    }

    // 7. Main event loop (client packets, broker deliveries, keepalive watchdog, shutdown, takeover).
    let keep_alive_secs = connect.keep_alive;
    let keep_alive_timeout = Duration::from_millis(u64::from(keep_alive_secs) * 1500);
    let keep_alive_sleep = tokio::time::sleep(if keep_alive_secs > 0 {
        keep_alive_timeout
    } else {
        Duration::from_secs(3600)
    });
    tokio::pin!(keep_alive_sleep);

    let mut graceful_disconnect = false;
    let mut publish_will_on_exit = true;

    'session_loop: loop {
        // First drain any already-buffered complete packets in read_buf.
        loop {
            if *kick_rx.borrow() {
                if version.is_v5() {
                    let _ = write_packet_out(
                        &mut writer,
                        &MqttPacket::Disconnect(DisconnectPacket {
                            reason_code: reason_v5::SESSION_TAKEN_OVER,
                            properties: MqttProperties::default(),
                        }),
                        version,
                    )
                    .await;
                }
                break 'session_loop;
            }
            match try_decode_packet(&mut read_buf, version) {
                Ok(Some(packet)) => {
                    if keep_alive_secs > 0 {
                        keep_alive_sleep
                            .as_mut()
                            .reset(tokio::time::Instant::now() + keep_alive_timeout);
                    }
                    match session.handle_client_packet(packet, &mut writer).await {
                        Ok(ClientAction::Continue) => {}
                        Ok(ClientAction::Disconnect {
                            suppress_will,
                            session_expiry_override,
                        }) => {
                            // MQTT 5.0 §3.14.2.2.2: cannot change CONNECT session_expiry=0 to non-zero on DISCONNECT.
                            if connect_session_expiry_zero
                                && session_expiry_override.is_some_and(|exp| exp > 0)
                            {
                                let _ = write_packet_out(
                                    &mut writer,
                                    &MqttPacket::Disconnect(DisconnectPacket {
                                        reason_code: reason_v5::PROTOCOL_ERROR,
                                        properties: MqttProperties::default(),
                                    }),
                                    version,
                                )
                                .await;
                                break 'session_loop;
                            }
                            graceful_disconnect = true;
                            publish_will_on_exit = !suppress_will;
                            if let Some(exp) = session_expiry_override {
                                persist_session = exp > 0;
                                session.persist_session = persist_session;
                            }
                            break 'session_loop;
                        }
                        Err(e) => {
                            debug!(
                                client_id = %client_id,
                                error = %e,
                                "closing MQTT session due to packet handling error"
                            );
                            break 'session_loop;
                        }
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    debug!(
                        client_id = %client_id,
                        error = %e,
                        "closing MQTT session due to malformed packet"
                    );
                    if version.is_v5() {
                        let reason_code = if e.to_string().contains("Payload Format Indicator=1") {
                            reason_v5::PAYLOAD_FORMAT_INVALID
                        } else {
                            reason_v5::MALFORMED_PACKET
                        };
                        let _ = write_packet_out(
                            &mut writer,
                            &MqttPacket::Disconnect(DisconnectPacket {
                                reason_code,
                                properties: MqttProperties::default(),
                            }),
                            version,
                        )
                        .await;
                    }
                    break 'session_loop;
                }
            }
        }

        tokio::select! {
            read_res = reader.read_buf(&mut read_buf) => {
                match read_res {
                    Ok(0) => {
                        // Peer closed TCP stream without sending DISCONNECT -> abnormal!
                        break 'session_loop;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        debug!(client_id = %client_id, error = %e, "MQTT read error");
                        break 'session_loop;
                    }
                }
            }
            ev = event_rx.recv() => {
                if *kick_rx.borrow() {
                    if version.is_v5() {
                        let _ = write_packet_out(
                            &mut writer,
                            &MqttPacket::Disconnect(DisconnectPacket {
                                reason_code: reason_v5::SESSION_TAKEN_OVER,
                                properties: MqttProperties::default(),
                            }),
                            version,
                        )
                        .await;
                    }
                    break 'session_loop;
                }
                match ev {
                    Some((_ch, _gen, ChannelEvent::Deliver(delivered))) => {
                        if let Err(e) = session.handle_broker_delivery(delivered, &mut writer).await {
                            debug!(client_id = %client_id, error = %e, "MQTT delivery write failed");
                            break 'session_loop;
                        }
                    }
                    Some((_ch, _gen, ChannelEvent::ConsumerCancelled { consumer_tag })) => {
                        if consumer_tag == QOS0_CONSUMER_TAG {
                            session.qos0_declared = false;
                            session.qos0_consuming = false;
                        } else if consumer_tag == QOS1_CONSUMER_TAG {
                            session.qos1_declared = false;
                            session.qos1_consuming = false;
                        }
                        debug!(
                            client_id = %client_id,
                            consumer_tag = %consumer_tag,
                            "MQTT session queue consumer cancelled externally; disconnecting client"
                        );
                        if version.is_v5() {
                            let _ = write_packet_out(
                                &mut writer,
                                &MqttPacket::Disconnect(DisconnectPacket {
                                    reason_code: reason_v5::ADMINISTRATIVE_ACTION,
                                    properties: MqttProperties::default(),
                                }),
                                version,
                            )
                            .await;
                        }
                        break 'session_loop;
                    }
                    Some(_) => {}
                    None => break 'session_loop,
                }
            }
            () = &mut keep_alive_sleep, if keep_alive_secs > 0 => {
                warn!(
                    client_id = %client_id,
                    keep_alive = keep_alive_secs,
                    "MQTT keep-alive timeout exceeded"
                );
                if version.is_v5() {
                    let _ = write_packet_out(
                        &mut writer,
                        &MqttPacket::Disconnect(DisconnectPacket {
                            reason_code: reason_v5::KEEP_ALIVE_TIMEOUT,
                            properties: MqttProperties::default(),
                        }),
                        version,
                    ).await;
                }
                break 'session_loop;
            }
            res = kick_rx.changed() => {
                if res.is_err() {
                    break 'session_loop;
                }
                if *kick_rx.borrow() {
                    debug!(client_id = %client_id, "MQTT client taken over by newer connection");
                    if version.is_v5() {
                        let _ = write_packet_out(
                            &mut writer,
                            &MqttPacket::Disconnect(DisconnectPacket {
                                reason_code: reason_v5::SESSION_TAKEN_OVER,
                                properties: MqttProperties::default(),
                            }),
                            version,
                        ).await;
                    }
                    break 'session_loop;
                }
            }
            res = async {
                match force_close_rx.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                if res.is_err() {
                    break 'session_loop;
                }
                if force_close_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    debug!(client_id = %client_id, "MQTT connection force-closed by broker");
                    if version.is_v5() {
                        let _ = write_packet_out(
                            &mut writer,
                            &MqttPacket::Disconnect(DisconnectPacket {
                                reason_code: reason_v5::ADMINISTRATIVE_ACTION,
                                properties: MqttProperties::default(),
                            }),
                            version,
                        ).await;
                    }
                    break 'session_loop;
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    if version.is_v5() {
                        let _ = write_packet_out(
                            &mut writer,
                            &MqttPacket::Disconnect(DisconnectPacket {
                                reason_code: reason_v5::SERVER_SHUTTING_DOWN,
                                properties: MqttProperties::default(),
                            }),
                            version,
                        ).await;
                    }
                    // Server shutdown is not an abnormal client crash; suppress LWT.
                    publish_will_on_exit = false;
                    break 'session_loop;
                }
            }
        }
    }

    // 8. Cancel active consumers BEFORE publishing LWT so the disconnecting session does not
    //    consume its own Will message, then publish LWT on abnormal disconnect (or v5 code 0x04).
    if session.qos0_consuming {
        let _ = broker.basic_cancel(conn_id, CHANNEL_ID, QOS0_CONSUMER_TAG);
        session.qos0_consuming = false;
    }
    if session.qos1_consuming {
        let _ = broker.basic_cancel(conn_id, CHANNEL_ID, QOS1_CONSUMER_TAG);
        session.qos1_consuming = false;
    }
    if publish_will_on_exit
        && let Some(will) = session.will.take()
    {
        debug!(
            client_id = %client_id,
            will_topic = %will.topic,
            will_qos = will.qos.as_u8(),
            will_retain = will.retain,
            "publishing MQTT Last Will and Testament"
        );
        if let Err(e) = session
            .publish_to_broker(
                &will.topic,
                will.payload,
                will.qos,
                will.retain,
                will.properties,
                false,
            )
            .await
        {
            warn!(client_id = %client_id, error = %e, "failed to publish MQTT Will message");
        }
    }

    // 9. Atomically finalize session state and transient queues BEFORE releasing
    //    `(vhost, client_id)` ownership or closing `conn_id` (so per-session JWT grants and
    //    Configure ACL remain enforced and a fast reconnect cannot race with queue deletion).
    cleanup_guard.active = false;
    broker.close_channel(conn_id, CHANNEL_ID);

    let vhost_alive = broker.get_vhost(&vhost).is_some();
    let (persist_payload, encoded_meta) = if session.persist_session && vhost_alive {
        let outbound_pubrel = session.pending_outbound_pubrels();
        let encoded_meta = encode_persisted_session_meta(
            &username,
            &session.subscriptions,
            session.next_packet_id,
            &outbound_pubrel,
        );
        (
            Some(PersistentSession {
                owner_user: username.clone(),
                subscriptions: session.subscriptions,
                inbound_qos2: session.inbound_qos2,
                outbound_pubrel,
                next_packet_id: session.next_packet_id,
            }),
            Some(encoded_meta),
        )
    } else {
        (None, None)
    };

    let _ = state.finish_client_session(
        &vhost,
        &client_id,
        session_token,
        persist_payload,
        || {
            if let Some(ref encoded) = encoded_meta
                && broker.get_vhost(&vhost).is_some()
            {
                let _ = broker.put_mqtt_session_meta(&vhost, &client_id, encoded);
            }
        },
        || {
            let _ = broker.delete_mqtt_session_meta(&vhost, &client_id);
            // Connection `conn_id` is still open (channel already closed), so both local and
            // per-session JWT Configure permissions are enforced and `if_unused=true` prevents
            // removing queues actively consumed by another connection.
            if session.qos0_declared {
                let _ = broker.delete_queue(
                    Some(conn_id),
                    Some(&username),
                    &vhost,
                    &qos0_queue,
                    true,
                    false,
                    false,
                );
            }
            if session.qos1_declared {
                let _ = broker.delete_queue(
                    Some(conn_id),
                    Some(&username),
                    &vhost,
                    &qos1_queue,
                    true,
                    false,
                    false,
                );
            }
        },
    );

    if let Some(cid) = cleanup_guard.conn_id.take() {
        broker.close_connection(cid);
    }

    let _ = graceful_disconnect;
    let _ = writer.shutdown().await;
    Ok(())
}

enum HandshakeOutcome {
    Connected(Box<ConnectPacket>),
    UnsupportedProtocol { name: String, level: u8 },
    PayloadFormatInvalid { version: ProtocolVersion },
    Closed,
}

async fn read_connect_handshake<S: AsyncRead + Unpin>(
    stream: &mut S,
    read_buf: &mut BytesMut,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<HandshakeOutcome> {
    let deadline = tokio::time::sleep(CONNECT_HANDSHAKE_TIMEOUT);
    tokio::pin!(deadline);

    loop {
        match try_decode_connect(read_buf) {
            Ok(Some(pkt)) => return Ok(HandshakeOutcome::Connected(Box::new(pkt))),
            Ok(None) => {}
            Err(ConnectDecodeError::UnsupportedProtocol { name, level }) => {
                return Ok(HandshakeOutcome::UnsupportedProtocol { name, level });
            }
            Err(ConnectDecodeError::PayloadFormatInvalid { version, .. }) => {
                return Ok(HandshakeOutcome::PayloadFormatInvalid { version });
            }
            Err(ConnectDecodeError::Other(e)) => return Err(e),
        }

        tokio::select! {
            res = stream.read_buf(read_buf) => {
                match res {
                    Ok(0) => return Ok(HandshakeOutcome::Closed),
                    Ok(_) => {
                        if read_buf.len() > MAX_CONNECT_PACKET_BYTES {
                            return Err(RustMqError::Protocol(format!(
                                "MQTT pre-auth CONNECT packet exceeds {MAX_CONNECT_PACKET_BYTES} byte limit"
                            )));
                        }
                    }
                    Err(e) => return Err(RustMqError::Io(e)),
                }
            }
            () = &mut deadline => {
                return Err(RustMqError::Protocol("MQTT CONNECT handshake timed out".into()));
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    return Ok(HandshakeOutcome::Closed);
                }
            }
        }
    }
}

enum ClientAction {
    Continue,
    Disconnect {
        suppress_will: bool,
        session_expiry_override: Option<u32>,
    },
}

struct MqttSession {
    version: ProtocolVersion,
    vhost: String,
    username: String,
    client_id: String,
    session_token: u64,
    conn_id: u64,
    persist_session: bool,
    client_max_packet_size: Option<u32>,
    client_receive_maximum: Option<u16>,
    applied_broker_prefetch: Option<u16>,
    channel_flow_paused: bool,
    qos0_queue: String,
    qos1_queue: String,
    qos0_declared: bool,
    qos1_declared: bool,
    qos0_consuming: bool,
    qos1_consuming: bool,
    subscriptions: HashMap<String, SubscriptionEntry>,
    inbound_qos2: HashMap<u16, PendingInboundQos2>,
    outbound_qos1: HashMap<u16, Option<u64>>,
    outbound_qos2: HashMap<u16, OutboundQos2State>,
    pending_retained: VecDeque<(RetainedMessage, QoS, Option<u32>)>,
    pending_broker_deliveries: VecDeque<DeliveredMessage>,
    next_packet_id: u16,
    will: Option<LastWill>,
    broker: Arc<RabbitMqBroker>,
    state: Arc<MqttServerState>,
}

impl MqttSession {
    fn receive_maximum_reached(&self) -> bool {
        self.client_receive_maximum.is_some_and(|rm| {
            self.outbound_qos1.len() + self.outbound_qos2.len() >= usize::from(rm)
        })
    }

    /// Synchronizes the underlying AMQP channel global prefetch & flow gate with MQTT 5.0 §4.9
    /// Receive Maximum accounting.
    ///
    /// Channel `global_prefetch_count` (`set_qos(..., global = true)`) dynamically governs the
    /// active `QOS1_CONSUMER_TAG` on every dispatch (`QOS0_CONSUMER_TAG` is `no_ack = true` and
    /// never enters `ch.unacked`). Subtracting non-broker in-flight items (`AwaitPubComp` and
    /// retained QoS 1/2 publishes) — and pausing broker dispatch while `pending_retained` or
    /// `pending_broker_deliveries` is queued — ensures total outbound QoS 1+2 in-flight packets
    /// never exceed `Receive Maximum`.
    fn refresh_receive_maximum_flow(&mut self) {
        let Some(rm) = self.client_receive_maximum else {
            return;
        };
        let non_broker_inflight = self
            .outbound_qos1
            .values()
            .filter(|tag| tag.is_none())
            .count()
            + self
                .outbound_qos2
                .values()
                .filter(|st| {
                    matches!(
                        st,
                        OutboundQos2State::AwaitPubComp
                            | OutboundQos2State::AwaitPubRec { delivery_tag: None }
                    )
                })
                .count();
        let remaining_broker_quota =
            if !self.pending_retained.is_empty() || !self.pending_broker_deliveries.is_empty() {
                0
            } else {
                usize::from(rm).saturating_sub(non_broker_inflight)
            };
        if remaining_broker_quota == 0 {
            if !self.channel_flow_paused
                && self
                    .broker
                    .set_channel_flow(self.conn_id, CHANNEL_ID, false)
                    .is_ok()
            {
                self.channel_flow_paused = true;
            }
        } else {
            let target_prefetch = remaining_broker_quota.min(usize::from(u16::MAX)) as u16;
            if self.applied_broker_prefetch != Some(target_prefetch)
                && self
                    .broker
                    .set_qos(self.conn_id, CHANNEL_ID, 0, target_prefetch, true)
                    .is_ok()
            {
                self.applied_broker_prefetch = Some(target_prefetch);
            }
            if self.channel_flow_paused
                && self
                    .broker
                    .set_channel_flow(self.conn_id, CHANNEL_ID, true)
                    .is_ok()
            {
                self.channel_flow_paused = false;
            }
        }
    }

    /// Delivers queued retained messages and deferred broker deliveries while strictly enforcing
    /// MQTT 5.0 `Receive Maximum` for every QoS 1/2 outbound PUBLISH.
    async fn drain_pending_outbound<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> Result<()> {
        while let Some((_, deliver_qos, _)) = self.pending_retained.front() {
            if *deliver_qos >= QoS::AtLeastOnce && self.receive_maximum_reached() {
                break;
            }
            let (retained_msg, deliver_qos, matched_sub_id) =
                self.pending_retained.pop_front().expect("checked non-empty");
            let mut props = if self.version.is_v5() {
                retained_msg.properties
            } else {
                MqttProperties::default()
            };
            if self.version.is_v5()
                && let Some(sid) = matched_sub_id
            {
                props.subscription_identifiers = vec![sid];
            }
            self.send_outbound_publish(
                writer,
                retained_msg.topic,
                retained_msg.payload,
                deliver_qos,
                true,
                false,
                props,
                None,
            )
            .await?;
        }
        while !self.receive_maximum_reached() {
            let Some(delivered) = self.pending_broker_deliveries.pop_front() else {
                break;
            };
            self.deliver_broker_message(delivered, writer, false)
                .await?;
        }
        self.refresh_receive_maximum_flow();
        Ok(())
    }

    fn alloc_packet_id(&mut self) -> Result<u16> {
        for _ in 0..u16::MAX {
            let candidate = self.next_packet_id;
            self.next_packet_id = if self.next_packet_id == u16::MAX {
                1
            } else {
                self.next_packet_id + 1
            };
            if !self.outbound_qos1.contains_key(&candidate)
                && !self.outbound_qos2.contains_key(&candidate)
            {
                return Ok(candidate);
            }
        }
        Err(RustMqError::Capacity(
            "exhausted all 65535 in-flight MQTT packet identifiers".into(),
        ))
    }

    fn ensure_qos0_queue(&mut self) -> Result<()> {
        if !self.qos0_declared {
            self.broker
                .declare_queue(
                    Some(self.conn_id),
                    Some(&self.username),
                    &self.vhost,
                    &self.qos0_queue,
                    QueueDeclareOptions {
                        passive: false,
                        durable: false,
                        exclusive: false,
                        auto_delete: true,
                        arguments: FieldTable::new(),
                    },
                )
                .map_err(|e| RustMqError::Protocol(e.to_string()))?;
            self.qos0_declared = true;
        }
        Ok(())
    }

    fn ensure_qos0_consumer(&mut self) -> Result<()> {
        if !self.qos0_consuming {
            self.broker
                .basic_consume(
                    self.conn_id,
                    CHANNEL_ID,
                    ConsumeOptions {
                        queue: self.qos0_queue.clone(),
                        consumer_tag: QOS0_CONSUMER_TAG.into(),
                        no_local: false,
                        no_ack: true,
                        exclusive: false,
                        arguments: FieldTable::new(),
                    },
                )
                .map_err(|e| RustMqError::Protocol(e.to_string()))?;
            self.qos0_consuming = true;
        }
        Ok(())
    }

    fn ensure_qos1_queue(&mut self) -> Result<()> {
        if !self.qos1_declared {
            // If resuming an existing durable qos1 queue (including MQTT 5.0 clean_start=false
            // with session_expiry_interval=0), attach passively instead of failing on durable/auto_delete mismatch.
            let opts = if self
                .broker
                .get_queue_stats(&self.vhost, &self.qos1_queue)
                .is_some()
            {
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                }
            } else {
                QueueDeclareOptions {
                    passive: false,
                    durable: self.persist_session,
                    exclusive: false,
                    auto_delete: !self.persist_session,
                    arguments: FieldTable::new(),
                }
            };
            self.broker
                .declare_queue(
                    Some(self.conn_id),
                    Some(&self.username),
                    &self.vhost,
                    &self.qos1_queue,
                    opts,
                )
                .map_err(|e| RustMqError::Protocol(e.to_string()))?;
            self.qos1_declared = true;
        }
        Ok(())
    }

    fn ensure_qos1_consumer(&mut self) -> Result<()> {
        if !self.qos1_consuming {
            self.broker
                .basic_consume(
                    self.conn_id,
                    CHANNEL_ID,
                    ConsumeOptions {
                        queue: self.qos1_queue.clone(),
                        consumer_tag: QOS1_CONSUMER_TAG.into(),
                        no_local: false,
                        no_ack: false,
                        exclusive: false,
                        arguments: FieldTable::new(),
                    },
                )
                .map_err(|e| RustMqError::Protocol(e.to_string()))?;
            self.qos1_consuming = true;
        }
        Ok(())
    }

    fn ensure_qos1_queue_and_consumer(&mut self) -> Result<()> {
        self.ensure_qos1_queue()?;
        self.ensure_qos1_consumer()
    }

    async fn handle_client_packet<W: AsyncWrite + Unpin>(
        &mut self,
        packet: MqttPacket,
        writer: &mut W,
    ) -> Result<ClientAction> {
        match packet {
            MqttPacket::Connect(_) => {
                if self.version.is_v5() {
                    let _ = write_packet_out(
                        writer,
                        &MqttPacket::Disconnect(DisconnectPacket {
                            reason_code: reason_v5::PROTOCOL_ERROR,
                            properties: MqttProperties::default(),
                        }),
                        self.version,
                    )
                    .await;
                }
                Err(RustMqError::Protocol(
                    "duplicate CONNECT packet received on active MQTT session".into(),
                ))
            }
            MqttPacket::Publish(pub_pkt) => {
                self.handle_inbound_publish(pub_pkt, writer).await?;
                Ok(ClientAction::Continue)
            }
            MqttPacket::PubAck(ack) => {
                if let Some(tag_opt) = self.outbound_qos1.remove(&ack.packet_id) {
                    self.refresh_receive_maximum_flow();
                    if let Some(delivery_tag) = tag_opt {
                        let _ = self
                            .broker
                            .basic_ack(self.conn_id, CHANNEL_ID, delivery_tag, false);
                    }
                    if !self.pending_retained.is_empty()
                        || !self.pending_broker_deliveries.is_empty()
                    {
                        self.drain_pending_outbound(writer).await?;
                    }
                }
                Ok(ClientAction::Continue)
            }
            MqttPacket::PubRec(rec) => {
                self.handle_client_pubrec(rec, writer).await?;
                Ok(ClientAction::Continue)
            }
            MqttPacket::PubRel(rel) => {
                self.handle_client_pubrel(rel, writer).await?;
                Ok(ClientAction::Continue)
            }
            MqttPacket::PubComp(comp) => {
                // Only settle & remove QoS 2 tracking once PUBREC has transitioned state to AwaitPubComp.
                if matches!(
                    self.outbound_qos2.get(&comp.packet_id),
                    Some(OutboundQos2State::AwaitPubComp)
                ) {
                    self.outbound_qos2.remove(&comp.packet_id);
                    let _ = self.sync_persistent_session_snapshot(true);
                    self.drain_pending_outbound(writer).await?;
                }
                Ok(ClientAction::Continue)
            }
            MqttPacket::Subscribe(sub) => {
                self.handle_subscribe(sub, writer).await?;
                Ok(ClientAction::Continue)
            }
            MqttPacket::Unsubscribe(unsub) => {
                self.handle_unsubscribe(unsub, writer).await?;
                Ok(ClientAction::Continue)
            }
            MqttPacket::PingReq => {
                write_packet_out(writer, &MqttPacket::PingResp, self.version).await?;
                Ok(ClientAction::Continue)
            }
            MqttPacket::Disconnect(disc) => {
                let suppress_will = if self.version.is_v5() {
                    disc.reason_code != reason_v5::DISCONNECT_WITH_WILL_MESSAGE
                } else {
                    true
                };
                Ok(ClientAction::Disconnect {
                    suppress_will,
                    session_expiry_override: disc.properties.session_expiry_interval,
                })
            }
            MqttPacket::ConnAck(_)
            | MqttPacket::SubAck(_)
            | MqttPacket::UnsubAck(_)
            | MqttPacket::PingResp => {
                if self.version.is_v5() {
                    let _ = write_packet_out(
                        writer,
                        &MqttPacket::Disconnect(DisconnectPacket {
                            reason_code: reason_v5::PROTOCOL_ERROR,
                            properties: MqttProperties::default(),
                        }),
                        self.version,
                    )
                    .await;
                }
                Err(RustMqError::Protocol(
                    "client sent server-only MQTT control packet".into(),
                ))
            }
        }
    }

    async fn handle_inbound_publish<W: AsyncWrite + Unpin>(
        &mut self,
        pub_pkt: PublishPacket,
        writer: &mut W,
    ) -> Result<()> {
        // Server advertises topic_alias_maximum=0 (omitted); any Topic Alias is invalid per MQTT 5.0 §3.3.2.3.4.
        if self.version.is_v5() && pub_pkt.properties.topic_alias.is_some() {
            let _ = write_packet_out(
                writer,
                &MqttPacket::Disconnect(DisconnectPacket {
                    reason_code: reason_v5::TOPIC_ALIAS_INVALID,
                    properties: MqttProperties::default(),
                }),
                self.version,
            )
            .await;
            return Err(RustMqError::Protocol(
                "MQTT 5.0 Topic Alias received while topic_alias_maximum is 0".into(),
            ));
        }

        // MQTT 5.0 §3.3.4: Client-to-Server PUBLISH must NOT include Subscription Identifiers.
        if self.version.is_v5() && !pub_pkt.properties.subscription_identifiers.is_empty() {
            let _ = write_packet_out(
                writer,
                &MqttPacket::Disconnect(DisconnectPacket {
                    reason_code: reason_v5::PROTOCOL_ERROR,
                    properties: MqttProperties::default(),
                }),
                self.version,
            )
            .await;
            return Err(RustMqError::Protocol(
                "MQTT 5.0 client PUBLISH must not contain Subscription Identifiers".into(),
            ));
        }

        if !is_valid_topic_name(&pub_pkt.topic) {
            if self.version.is_v5() {
                let _ = write_packet_out(
                    writer,
                    &MqttPacket::Disconnect(DisconnectPacket {
                        reason_code: reason_v5::TOPIC_NAME_INVALID,
                        properties: MqttProperties::default(),
                    }),
                    self.version,
                )
                .await;
            }
            return Err(RustMqError::Protocol(format!(
                "invalid MQTT publish topic name: {:?}",
                pub_pkt.topic
            )));
        }

        match pub_pkt.qos {
            QoS::AtMostOnce => {
                self.publish_to_broker(
                    &pub_pkt.topic,
                    pub_pkt.payload,
                    QoS::AtMostOnce,
                    pub_pkt.retain,
                    pub_pkt.properties,
                    true,
                )
                .await?;
            }
            QoS::AtLeastOnce => {
                let packet_id = pub_pkt
                    .packet_id
                    .ok_or_else(|| RustMqError::Protocol("QoS 1 PUBLISH missing packet_id".into()))?;
                let res = self
                    .publish_to_broker(
                        &pub_pkt.topic,
                        pub_pkt.payload,
                        QoS::AtLeastOnce,
                        pub_pkt.retain,
                        pub_pkt.properties,
                        true,
                    )
                    .await;
                let ack = match res {
                    Ok(()) => PubAckLike::success(packet_id),
                    Err(e) => {
                        if self.version.is_v5() {
                            PubAckLike::with_reason(packet_id, reason_v5::NOT_AUTHORIZED)
                        } else {
                            return Err(e);
                        }
                    }
                };
                write_packet_out(writer, &MqttPacket::PubAck(ack), self.version).await?;
            }
            QoS::ExactlyOnce => {
                let packet_id = pub_pkt
                    .packet_id
                    .ok_or_else(|| RustMqError::Protocol("QoS 2 PUBLISH missing packet_id".into()))?;
                // Authorize publish permission up front BEFORE buffering payload in inbound_qos2.
                let routing_key = mqtt_topic_to_amqp_routing_key(&pub_pkt.topic);
                if let Err(err) = self.broker.validate_channel_publish(
                    self.conn_id,
                    CHANNEL_ID,
                    MQTT_EXCHANGE,
                    &routing_key,
                    &BasicProperties::default(),
                ) {
                    if self.version.is_v5() {
                        write_packet_out(
                            writer,
                            &MqttPacket::PubRec(PubAckLike::with_reason(
                                packet_id,
                                reason_v5::NOT_AUTHORIZED,
                            )),
                            self.version,
                        )
                        .await?;
                        return Ok(());
                    }
                    return Err(err.into_rustmq_error());
                }

                if self.inbound_qos2.contains_key(&packet_id) {
                    if !pub_pkt.dup && self.version.is_v5() {
                        write_packet_out(
                            writer,
                            &MqttPacket::PubRec(PubAckLike::with_reason(
                                packet_id,
                                reason_v5::PACKET_IDENTIFIER_IN_USE,
                            )),
                            self.version,
                        )
                        .await?;
                        return Ok(());
                    }
                } else {
                    let cur_bytes: usize = self
                        .inbound_qos2
                        .values()
                        .map(PendingInboundQos2::estimated_bytes)
                        .sum();
                    let incoming_bytes = pub_pkt
                        .topic
                        .len()
                        .saturating_add(pub_pkt.payload.len())
                        .saturating_add(pub_pkt.properties.estimated_bytes());
                    if self.inbound_qos2.len() >= MAX_INBOUND_QOS2_INFLIGHT
                        || cur_bytes.saturating_add(incoming_bytes) > MAX_INBOUND_QOS2_BYTES
                    {
                        if self.version.is_v5() {
                            write_packet_out(
                                writer,
                                &MqttPacket::PubRec(PubAckLike::with_reason(
                                    packet_id,
                                    reason_v5::SERVER_BUSY,
                                )),
                                self.version,
                            )
                            .await?;
                            return Ok(());
                        }
                        return Err(RustMqError::Protocol(
                            "MQTT inbound QoS 2 inflight quota exceeded".into(),
                        ));
                    }
                    self.inbound_qos2.insert(
                        packet_id,
                        PendingInboundQos2 {
                            topic: pub_pkt.topic,
                            payload: pub_pkt.payload,
                            retain: pub_pkt.retain,
                            properties: pub_pkt.properties,
                        },
                    );
                    self.sync_persistent_session_snapshot(false);
                }
                write_packet_out(
                    writer,
                    &MqttPacket::PubRec(PubAckLike::success(packet_id)),
                    self.version,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn handle_client_pubrel<W: AsyncWrite + Unpin>(
        &mut self,
        rel: PubAckLike,
        writer: &mut W,
    ) -> Result<()> {
        let comp = if let Some(pending) = self.inbound_qos2.remove(&rel.packet_id) {
            self.sync_persistent_session_snapshot(false);
            self.publish_to_broker(
                &pending.topic,
                pending.payload,
                QoS::ExactlyOnce,
                pending.retain,
                pending.properties,
                true,
            )
            .await?;
            PubAckLike::success(rel.packet_id)
        } else if self.version.is_v5() {
            PubAckLike::with_reason(rel.packet_id, reason_v5::PACKET_IDENTIFIER_NOT_FOUND)
        } else {
            // MQTT 3.1.1: idempotent PUBCOMP even on duplicate PUBREL (never re-publishes!).
            PubAckLike::success(rel.packet_id)
        };
        write_packet_out(writer, &MqttPacket::PubComp(comp), self.version).await
    }

    async fn handle_client_pubrec<W: AsyncWrite + Unpin>(
        &mut self,
        rec: PubAckLike,
        writer: &mut W,
    ) -> Result<()> {
        if self.version.is_v5() && rec.reason_code >= 0x80 {
            // Client rejected the QoS 2 publish; terminate flow without sending PUBREL.
            if let Some(removed) = self.outbound_qos2.remove(&rec.packet_id) {
                self.refresh_receive_maximum_flow();
                if let OutboundQos2State::AwaitPubRec {
                    delivery_tag: Some(tag),
                } = removed
                {
                    let _ = self.broker.basic_ack(self.conn_id, CHANNEL_ID, tag, false);
                }
                if !self.pending_retained.is_empty() || !self.pending_broker_deliveries.is_empty() {
                    self.drain_pending_outbound(writer).await?;
                }
            }
            return Ok(());
        }

        let Some(entry) = self.outbound_qos2.get_mut(&rec.packet_id) else {
            let rel = if self.version.is_v5() {
                PubAckLike::with_reason(rec.packet_id, reason_v5::PACKET_IDENTIFIER_NOT_FOUND)
            } else {
                PubAckLike::success(rec.packet_id)
            };
            return write_packet_out(writer, &MqttPacket::PubRel(rel), self.version).await;
        };

        // Per MQTT 3.1.1/5.0 §4.3.3: once PUBREC is accepted, transition to AwaitPubComp,
        // persist `outbound_pubrel`, tighten Receive Maximum flow, AND ack the broker delivery
        // atomically under the per-client `ClientSlot` mutex so a concurrent takeover can NEVER
        // see persisted `outbound_pubrel` while also recovering the unacked broker delivery!
        let pending_tag = match *entry {
            OutboundQos2State::AwaitPubRec { delivery_tag } => {
                *entry = OutboundQos2State::AwaitPubComp;
                Some(delivery_tag)
            }
            OutboundQos2State::AwaitPubComp => None,
        };
        if let Some(delivery_tag) = pending_tag {
            let still_owner = self.sync_persistent_session_snapshot_with(true, |sess| {
                sess.refresh_receive_maximum_flow();
                if let Some(tag) = delivery_tag {
                    let _ = sess.broker.basic_ack(sess.conn_id, CHANNEL_ID, tag, false);
                }
            });
            if !still_owner {
                return Err(RustMqError::Protocol(
                    "MQTT session superseded while persisting QoS 2 PUBREL".into(),
                ));
            }
        }
        write_packet_out(
            writer,
            &MqttPacket::PubRel(PubAckLike::success(rec.packet_id)),
            self.version,
        )
        .await
    }

    async fn handle_subscribe<W: AsyncWrite + Unpin>(
        &mut self,
        sub: SubscribePacket,
        writer: &mut W,
    ) -> Result<()> {
        let sub_id = sub.properties.subscription_identifiers.first().copied();
        let mut return_codes = Vec::with_capacity(sub.filters.len());
        let mut retained_to_deliver: Vec<(RetainedMessage, QoS, Option<u32>)> = Vec::new();

        for filter in sub.filters {
            if self.version.is_v5() && filter.topic_filter.starts_with("$share/") {
                return_codes.push(reason_v5::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED);
                continue;
            }
            if !is_valid_topic_filter(&filter.topic_filter) {
                return_codes.push(if self.version.is_v5() {
                    reason_v5::TOPIC_FILTER_INVALID
                } else {
                    SUBACK_FAILURE
                });
                continue;
            }

            let amqp_key = mqtt_filter_to_amqp_binding_key(&filter.topic_filter);
            let is_qos0 = filter.qos == QoS::AtMostOnce;

            let bind_result = if is_qos0 {
                self.ensure_qos0_queue().and_then(|()| {
                    self.broker
                        .bind_queue(
                            Some(self.conn_id),
                            Some(&self.username),
                            &self.vhost,
                            &self.qos0_queue,
                            MQTT_EXCHANGE,
                            &amqp_key,
                            FieldTable::new(),
                        )
                        .map_err(|e| RustMqError::Protocol(e.to_string()))?;
                    self.ensure_qos0_consumer()
                })
            } else {
                self.ensure_qos1_queue().and_then(|()| {
                    self.broker
                        .bind_queue(
                            Some(self.conn_id),
                            Some(&self.username),
                            &self.vhost,
                            &self.qos1_queue,
                            MQTT_EXCHANGE,
                            &amqp_key,
                            FieldTable::new(),
                        )
                        .map_err(|e| RustMqError::Protocol(e.to_string()))?;
                    self.ensure_qos1_consumer()
                })
            };

            if let Err(e) = bind_result {
                warn!(
                    client_id = %self.client_id,
                    filter = %filter.topic_filter,
                    error = %e,
                    "MQTT SUBSCRIBE bind failed"
                );
                return_codes.push(if self.version.is_v5() {
                    reason_v5::NOT_AUTHORIZED
                } else {
                    SUBACK_FAILURE
                });
                continue;
            }

            let prev = self.subscriptions.insert(
                filter.topic_filter.clone(),
                SubscriptionEntry {
                    qos: filter.qos,
                    no_local: filter.no_local,
                    retain_as_published: filter.retain_as_published,
                    subscription_id: sub_id,
                },
            );

            // If this filter moved between qos0 and qos1 queues, unbind the old queue if unused.
            if let Some(old_entry) = &prev {
                let old_is_qos0 = old_entry.qos == QoS::AtMostOnce;
                if old_is_qos0 != is_qos0
                    && let Err(e) = self.maybe_unbind_key(&amqp_key, old_is_qos0)
                {
                    warn!(
                        client_id = %self.client_id,
                        filter = %filter.topic_filter,
                        error = %e,
                        "MQTT SUBSCRIBE failed to unbind previous QoS tier queue"
                    );
                }
            }

            return_codes.push(filter.qos.as_u8());

            // Collect matching retained messages per retain_handling rules.
            let send_retained = match filter.retain_handling {
                0 => true,
                1 => prev.is_none(),
                _ => false,
            };
            if send_retained {
                for msg in self
                    .state
                    .matching_retained(&self.vhost, &filter.topic_filter)
                {
                    let deliver_qos = msg.qos.min(filter.qos);
                    retained_to_deliver.push((msg, deliver_qos, sub_id));
                }
            }
        }

        // Send SUBACK strictly before delivering any matching retained messages.
        self.sync_persistent_session_snapshot(true);
        write_packet_out(
            writer,
            &MqttPacket::SubAck(SubAckPacket {
                packet_id: sub.packet_id,
                properties: MqttProperties::default(),
                return_codes,
            }),
            self.version,
        )
        .await?;

        self.pending_retained.extend(retained_to_deliver);
        self.drain_pending_outbound(writer).await?;

        Ok(())
    }

    async fn handle_unsubscribe<W: AsyncWrite + Unpin>(
        &mut self,
        unsub: UnsubscribePacket,
        writer: &mut W,
    ) -> Result<()> {
        let mut reason_codes = Vec::with_capacity(unsub.filters.len());
        for filter in unsub.filters {
            if !is_valid_topic_filter(&filter) {
                reason_codes.push(reason_v5::TOPIC_FILTER_INVALID);
                continue;
            }
            if let Some(removed) = self.subscriptions.remove(&filter) {
                let amqp_key = mqtt_filter_to_amqp_binding_key(&filter);
                if let Err(e) = self.maybe_unbind_key(&amqp_key, removed.qos == QoS::AtMostOnce) {
                    warn!(
                        client_id = %self.client_id,
                        filter = %filter,
                        error = %e,
                        "MQTT UNSUBSCRIBE unbind_queue failed"
                    );
                    self.subscriptions.insert(filter, removed);
                    reason_codes.push(reason_v5::NOT_AUTHORIZED);
                } else {
                    reason_codes.push(reason_v5::SUCCESS);
                }
            } else {
                reason_codes.push(reason_v5::NO_SUBSCRIPTION_EXISTED);
            }
        }

        let unsuback = UnsubAckPacket {
            packet_id: unsub.packet_id,
            properties: MqttProperties::default(),
            reason_codes: if self.version.is_v5() {
                reason_codes
            } else {
                Vec::new()
            },
        };
        self.sync_persistent_session_snapshot(true);
        write_packet_out(writer, &MqttPacket::UnsubAck(unsuback), self.version).await
    }

    fn pending_outbound_pubrels(&self) -> Vec<u16> {
        let mut out: Vec<u16> = self
            .outbound_qos2
            .iter()
            .filter_map(|(&pid, st)| matches!(st, OutboundQos2State::AwaitPubComp).then_some(pid))
            .collect();
        out.sort_unstable();
        out
    }

    fn sync_persistent_session_snapshot(&mut self, persist_to_kv: bool) -> bool {
        self.sync_persistent_session_snapshot_with(persist_to_kv, |_| {})
    }

    fn sync_persistent_session_snapshot_with<F>(
        &mut self,
        persist_to_kv: bool,
        after_persist: F,
    ) -> bool
    where
        F: FnOnce(&mut Self),
    {
        let state = Arc::clone(&self.state);
        if !self.persist_session {
            let vhost = self.vhost.clone();
            let client_id = self.client_id.clone();
            let token = self.session_token;
            return state.with_active_owner(&vhost, &client_id, token, || {
                after_persist(self);
            });
        }
        let outbound_pubrel = self.pending_outbound_pubrels();
        let encoded_meta = persist_to_kv.then(|| {
            encode_persisted_session_meta(
                &self.username,
                &self.subscriptions,
                self.next_packet_id,
                &outbound_pubrel,
            )
        });
        let vhost = self.vhost.clone();
        let client_id = self.client_id.clone();
        let token = self.session_token;
        let saved = PersistentSession {
            owner_user: self.username.clone(),
            subscriptions: self.subscriptions.clone(),
            inbound_qos2: self.inbound_qos2.clone(),
            outbound_pubrel,
            next_packet_id: self.next_packet_id,
        };
        state.update_persistent_session(&vhost, &client_id, token, saved, || {
            if let Some(ref encoded) = encoded_meta
                && self.broker.get_vhost(&self.vhost).is_some()
            {
                let _ = self
                    .broker
                    .put_mqtt_session_meta(&self.vhost, &self.client_id, encoded);
            }
            after_persist(self);
        })
    }

    fn maybe_unbind_key(&self, amqp_key: &str, is_qos0: bool) -> Result<()> {
        let still_needed = self.subscriptions.iter().any(|(f, entry)| {
            (entry.qos == QoS::AtMostOnce) == is_qos0
                && mqtt_filter_to_amqp_binding_key(f) == amqp_key
        });
        if still_needed {
            return Ok(());
        }
        let queue_name = if is_qos0 {
            &self.qos0_queue
        } else {
            &self.qos1_queue
        };
        self.broker
            .unbind_queue(
                Some(self.conn_id),
                Some(&self.username),
                &self.vhost,
                queue_name,
                MQTT_EXCHANGE,
                amqp_key,
                &FieldTable::new(),
            )
            .map_err(|e| RustMqError::Protocol(e.to_string()))
    }

    async fn publish_to_broker(
        &self,
        topic: &str,
        payload: Bytes,
        qos: QoS,
        retain: bool,
        properties: MqttProperties,
        tag_origin_conn: bool,
    ) -> Result<()> {
        let routing_key = mqtt_topic_to_amqp_routing_key(topic);
        let basic_props = mqtt_to_amqp_properties(
            topic,
            qos,
            retain,
            &properties,
            tag_origin_conn.then_some(self.conn_id),
            tag_origin_conn.then_some(self.client_id.as_str()),
        );

        self.broker
            .basic_publish(
                self.conn_id,
                CHANNEL_ID,
                PublishRequest {
                    exchange: MQTT_EXCHANGE.into(),
                    routing_key,
                    mandatory: false,
                    immediate: false,
                    properties: basic_props,
                    body: payload.clone(),
                },
            )
            .await
            .map_err(|e| RustMqError::Protocol(e.to_string()))?;

        // Update retained store only after the broker authorized and accepted the publish.
        if retain {
            self.state.set_retained(
                &self.vhost,
                RetainedMessage {
                    topic: topic.to_owned(),
                    payload,
                    qos,
                    properties,
                },
            );
        }
        Ok(())
    }

    async fn handle_broker_delivery<W: AsyncWrite + Unpin>(
        &mut self,
        delivered: DeliveredMessage,
        writer: &mut W,
    ) -> Result<()> {
        self.deliver_broker_message(delivered, writer, true).await
    }

    async fn deliver_broker_message<W: AsyncWrite + Unpin>(
        &mut self,
        delivered: DeliveredMessage,
        writer: &mut W,
        allow_defer: bool,
    ) -> Result<()> {
        let needs_broker_ack = delivered.consumer_tag == QOS1_CONSUMER_TAG;
        let headers = delivered.properties.headers.as_ref();

        let mqtt_topic = headers
            .and_then(|h| h.get(HDR_MQTT_TOPIC))
            .and_then(FieldValue::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| amqp_routing_key_to_mqtt_topic(&delivered.routing_key));

        let origin_conn = headers
            .and_then(|h| h.get(HDR_MQTT_ORIGIN_CONN))
            .and_then(FieldValue::as_u64);
        let origin_client_id = headers
            .and_then(|h| h.get(HDR_MQTT_ORIGIN_CLIENT_ID))
            .and_then(FieldValue::as_str);

        let is_self_origin =
            origin_conn == Some(self.conn_id) || origin_client_id == Some(self.client_id.as_str());
        let mut max_sub_qos: Option<QoS> = None;
        let mut qos0_matched = false;
        let mut qos1_matched = false;
        let mut retain_as_published = false;
        let mut sub_ids: Vec<u32> = Vec::new();

        for (filter, entry) in &self.subscriptions {
            if !mqtt_topic_matches(filter, &mqtt_topic) {
                continue;
            }
            if entry.no_local && is_self_origin {
                continue;
            }
            if entry.qos == QoS::AtMostOnce {
                qos0_matched = true;
            } else {
                qos1_matched = true;
            }
            max_sub_qos = Some(match max_sub_qos {
                Some(prev) => prev.max(entry.qos),
                None => entry.qos,
            });
            if entry.retain_as_published {
                retain_as_published = true;
            }
            if let Some(sid) = entry.subscription_id
                && !sub_ids.contains(&sid)
            {
                sub_ids.push(sid);
            }
        }

        let Some(sub_qos) = max_sub_qos else {
            // Unsubscribed or blocked by MQTT '$'-prefix / no_local rules.
            if needs_broker_ack {
                let _ = self.broker.basic_ack(
                    self.conn_id,
                    CHANNEL_ID,
                    delivered.delivery_tag,
                    false,
                );
            }
            return Ok(());
        };

        // Prevent duplicate delivery when overlapping subscriptions exist (or previously existed)
        // across qos0 and qos1 queues:
        // - If any QoS >= 1 subscription matches, deliver once via qos1 and suppress qos0.
        // - If no QoS >= 1 subscription matches (e.g. blocked by no_local or already unsubscribed
        //   while a stale copy remained in qos1_queue), ack/suppress the qos1 copy so qos0 delivers once.
        if !needs_broker_ack && (!qos0_matched || qos1_matched) {
            return Ok(());
        }
        if needs_broker_ack && !qos1_matched {
            let _ = self.broker.basic_ack(
                self.conn_id,
                CHANNEL_ID,
                delivered.delivery_tag,
                false,
            );
            return Ok(());
        }

        // Enforce MQTT 5.0 Message Expiry Interval remaining time on queued delivery.
        let mut remaining_expiry_override: Option<u32> = None;
        if let Some(exp_ms) = headers
            .and_then(|h| h.get(HDR_MQTT_EXPIRE_AT_MS))
            .and_then(FieldValue::as_u64)
        {
            let now = now_millis();
            if now >= exp_ms {
                if needs_broker_ack {
                    let _ = self.broker.basic_ack(
                        self.conn_id,
                        CHANNEL_ID,
                        delivered.delivery_tag,
                        false,
                    );
                }
                return Ok(());
            }
            let rem_secs = (exp_ms - now).div_ceil(1000).max(1);
            remaining_expiry_override = Some(rem_secs.min(u64::from(u32::MAX)) as u32);
        }

        let publish_qos = headers
            .and_then(|h| h.get(HDR_MQTT_QOS))
            .and_then(FieldValue::as_u64)
            .and_then(|v| u8::try_from(v).ok())
            .and_then(|v| QoS::from_u8(v).ok())
            .unwrap_or(QoS::ExactlyOnce);

        let effective_qos = publish_qos.min(sub_qos);

        // Enforce MQTT 5.0 §4.9 Receive Maximum strictly at the wire egress boundary even when
        // deliveries were already buffered in `event_rx` before channel flow was paused (e.g.
        // pipelined SUBSCRIBE with retained QoS 1/2 messages alongside queued offline deliveries).
        if allow_defer
            && effective_qos >= QoS::AtLeastOnce
            && (self.receive_maximum_reached() || !self.pending_broker_deliveries.is_empty())
        {
            self.pending_broker_deliveries.push_back(delivered);
            self.refresh_receive_maximum_flow();
            return Ok(());
        }

        let orig_retain = headers
            .and_then(|h| h.get(HDR_MQTT_RETAIN))
            .and_then(FieldValue::as_bool)
            .unwrap_or(false);
        let out_retain = self.version.is_v5() && retain_as_published && orig_retain;

        let mut out_props = if self.version.is_v5() {
            amqp_to_mqtt_properties(&delivered.properties, sub_ids)
        } else {
            MqttProperties::default()
        };
        if self.version.is_v5()
            && let Some(rem) = remaining_expiry_override
        {
            out_props.message_expiry_interval = Some(rem);
        }

        let ack_tag = needs_broker_ack.then_some(delivered.delivery_tag);
        self.send_outbound_publish(
            writer,
            mqtt_topic,
            delivered.body,
            effective_qos,
            out_retain,
            delivered.redelivered,
            out_props,
            ack_tag,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_outbound_publish<W: AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
        topic: String,
        payload: Bytes,
        qos: QoS,
        retain: bool,
        dup: bool,
        properties: MqttProperties,
        broker_delivery_tag: Option<u64>,
    ) -> Result<()> {
        let packet_id = match qos {
            QoS::AtMostOnce => None,
            QoS::AtLeastOnce | QoS::ExactlyOnce => Some(self.alloc_packet_id()?),
        };
        let pkt = MqttPacket::Publish(PublishPacket {
            dup: if qos == QoS::AtMostOnce { false } else { dup },
            qos,
            retain,
            topic,
            packet_id,
            properties,
            payload,
        });
        let encoded = encode_packet_to_bytes(&pkt, self.version)?;
        // Per MQTT 5.0 §3.1.2.11.4: never send a packet exceeding client Maximum Packet Size.
        if self.version.is_v5()
            && let Some(max_sz) = self.client_max_packet_size
            && encoded.len() > max_sz as usize
        {
            if let Some(tag) = broker_delivery_tag {
                let _ = self
                    .broker
                    .basic_ack(self.conn_id, CHANNEL_ID, tag, false);
            }
            return Ok(());
        }

        match qos {
            QoS::AtMostOnce => {
                write_encoded_out(writer, &encoded).await?;
                if let Some(tag) = broker_delivery_tag {
                    let _ = self
                        .broker
                        .basic_ack(self.conn_id, CHANNEL_ID, tag, false);
                }
            }
            QoS::AtLeastOnce => {
                let pid = packet_id.expect("QoS 1 has packet_id");
                self.outbound_qos1.insert(pid, broker_delivery_tag);
                if broker_delivery_tag.is_none() {
                    self.refresh_receive_maximum_flow();
                }
                write_encoded_out(writer, &encoded).await?;
            }
            QoS::ExactlyOnce => {
                let pid = packet_id.expect("QoS 2 has packet_id");
                self.outbound_qos2.insert(
                    pid,
                    OutboundQos2State::AwaitPubRec {
                        delivery_tag: broker_delivery_tag,
                    },
                );
                if broker_delivery_tag.is_none() {
                    self.refresh_receive_maximum_flow();
                }
                write_encoded_out(writer, &encoded).await?;
            }
        }
        Ok(())
    }
}

fn mqtt_to_amqp_properties(
    topic: &str,
    qos: QoS,
    retain: bool,
    props: &MqttProperties,
    origin_conn: Option<u64>,
    origin_client_id: Option<&str>,
) -> BasicProperties {
    let mut headers = FieldTable::new();
    headers.insert(HDR_MQTT_QOS.into(), FieldValue::ShortShortUint(qos.as_u8()));
    headers.insert(
        HDR_MQTT_TOPIC.into(),
        FieldValue::LongString(topic.to_owned()),
    );
    headers.insert(HDR_MQTT_RETAIN.into(), FieldValue::Bool(retain));
    if let Some(cid) = origin_conn {
        headers.insert(
            HDR_MQTT_ORIGIN_CONN.into(),
            FieldValue::LongLongInt(cid as i64),
        );
    }
    if let Some(client_id) = origin_client_id {
        headers.insert(
            HDR_MQTT_ORIGIN_CLIENT_ID.into(),
            FieldValue::LongString(client_id.to_owned()),
        );
    }
    if let Some(pfi) = props.payload_format_indicator {
        headers.insert(
            HDR_MQTT_PAYLOAD_FORMAT.into(),
            FieldValue::ShortShortUint(pfi),
        );
    }
    if let Some(ref corr) = props.correlation_data {
        headers.insert(
            HDR_MQTT_CORRELATION_DATA.into(),
            FieldValue::ByteArray(corr.to_vec()),
        );
    }
    if !props.user_properties.is_empty() {
        let pairs = props
            .user_properties
            .iter()
            .map(|(k, v)| {
                FieldValue::FieldArray(vec![
                    FieldValue::LongString(k.clone()),
                    FieldValue::LongString(v.clone()),
                ])
            })
            .collect();
        headers.insert(HDR_MQTT_USER_PROPS.into(), FieldValue::FieldArray(pairs));
    }

    if let Some(secs) = props.message_expiry_interval {
        let exp_ms = now_millis().saturating_add(u64::from(secs).saturating_mul(1000));
        headers.insert(
            HDR_MQTT_EXPIRE_AT_MS.into(),
            FieldValue::LongLongInt(exp_ms.min(i64::MAX as u64) as i64),
        );
    }

    BasicProperties {
        content_type: props.content_type.clone(),
        headers: Some(headers),
        delivery_mode: Some(if qos == QoS::AtMostOnce { 1 } else { 2 }),
        correlation_id: props
            .correlation_data
            .as_deref()
            .and_then(|b| std::str::from_utf8(b).ok())
            .map(ToOwned::to_owned),
        reply_to: props.response_topic.clone(),
        expiration: props
            .message_expiry_interval
            .map(|secs| (u64::from(secs) * 1000).to_string()),
        ..Default::default()
    }
}

fn amqp_to_mqtt_properties(basic: &BasicProperties, sub_ids: Vec<u32>) -> MqttProperties {
    let mut props = MqttProperties {
        content_type: basic.content_type.clone(),
        response_topic: basic.reply_to.clone(),
        subscription_identifiers: sub_ids,
        message_expiry_interval: basic
            .expiration_ms()
            .and_then(|ms| u32::try_from(ms / 1000).ok()),
        ..Default::default()
    };

    if let Some(headers) = basic.headers.as_ref() {
        if let Some(pfi) = headers
            .get(HDR_MQTT_PAYLOAD_FORMAT)
            .and_then(FieldValue::as_u64)
            .and_then(|v| u8::try_from(v).ok())
        {
            props.payload_format_indicator = Some(pfi);
        }
        if let Some(FieldValue::ByteArray(raw)) = headers.get(HDR_MQTT_CORRELATION_DATA) {
            props.correlation_data = Some(Bytes::copy_from_slice(raw));
        }
        if let Some(FieldValue::FieldArray(pairs)) = headers.get(HDR_MQTT_USER_PROPS) {
            for item in pairs {
                if let FieldValue::FieldArray(kv) = item
                    && kv.len() == 2
                    && let (Some(k), Some(v)) = (kv[0].as_str(), kv[1].as_str())
                {
                    props.user_properties.push((k.to_owned(), v.to_owned()));
                }
            }
        }
    }

    if props.correlation_data.is_none()
        && let Some(ref cid) = basic.correlation_id
    {
        props.correlation_data = Some(Bytes::copy_from_slice(cid.as_bytes()));
    }

    props
}

async fn send_connack<W: AsyncWrite + Unpin>(
    writer: &mut W,
    version: ProtocolVersion,
    session_present: bool,
    code: u8,
    properties: MqttProperties,
) -> Result<()> {
    let pkt = MqttPacket::ConnAck(ConnAckPacket {
        session_present,
        code,
        properties,
    });
    write_packet_out(writer, &pkt, version).await
}

async fn write_encoded_out<W: AsyncWrite + Unpin>(writer: &mut W, bytes: &[u8]) -> Result<()> {
    tokio::time::timeout(WRITE_PACKET_TIMEOUT, async {
        writer.write_all(bytes).await?;
        writer.flush().await
    })
    .await
    .map_err(|_| RustMqError::Protocol("MQTT outbound write timed out".into()))??;
    Ok(())
}

async fn write_packet_out<W: AsyncWrite + Unpin>(
    writer: &mut W,
    packet: &MqttPacket,
    version: ProtocolVersion,
) -> Result<()> {
    let bytes = encode_packet_to_bytes(packet, version)?;
    write_encoded_out(writer, &bytes).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_vhost_prefixed_credentials() {
        assert_eq!(
            parse_mqtt_credentials(Some("guest"), "/"),
            Some(("/".into(), "guest".into()))
        );
        assert_eq!(
            parse_mqtt_credentials(Some("prod:alice"), "/"),
            Some(("prod".into(), "alice".into()))
        );
        assert_eq!(
            parse_mqtt_credentials(Some("/:guest"), "/"),
            Some(("/".into(), "guest".into()))
        );
        assert_eq!(parse_mqtt_credentials(None, "/"), None);
        assert_eq!(parse_mqtt_credentials(Some(""), "/"), None);
        assert_eq!(parse_mqtt_credentials(Some(":guest"), "/"), None);
        assert_eq!(parse_mqtt_credentials(Some("prod:"), "/"), None);
    }

    #[test]
    fn clean_session_cleanup_is_skipped_when_superseded_by_newer_connection() {
        let state = MqttServerState::new();
        let (tok_a, _kick_a, prev_a) = state.register_active_client("/", "c1", "alice", 101).unwrap();
        assert_eq!(prev_a, None);
        let (tok_b, _kick_b, prev_b) = state.register_active_client("/", "c1", "alice", 202).unwrap();
        assert_eq!(
            prev_b,
            Some(101),
            "takeover must always observe the displaced connection's real broker_conn_id"
        );
        let mut stale_kv_written = false;
        assert!(!state.update_persistent_session(
            "/",
            "c1",
            tok_a,
            PersistentSession {
                owner_user: "alice".into(),
                ..Default::default()
            },
            || stale_kv_written = true,
        ));
        assert!(
            !stale_kv_written,
            "superseded connection must never run KV persistence callback"
        );

        let mut owner_kv_written = false;
        assert!(state.update_persistent_session(
            "/",
            "c1",
            tok_b,
            PersistentSession {
                owner_user: "alice".into(),
                ..Default::default()
            },
            || owner_kv_written = true,
        ));
        assert!(owner_kv_written);

        let mut deleted_by_stale = false;
        let cleared_a = state.clear_persistent_session("/", "c1", tok_a, || {
            deleted_by_stale = true;
        });
        assert!(!cleared_a);
        assert!(
            !deleted_by_stale,
            "superseded connection must not run clean_session queue deletion"
        );
        assert!(
            state.load_persistent_session("/", "c1").is_some(),
            "superseded connection must not clear active connection's persistent state"
        );

        let mut deleted_by_owner = false;
        let cleared_b = state.clear_persistent_session("/", "c1", tok_b, || {
            deleted_by_owner = true;
        });
        assert!(cleared_b);
        assert!(deleted_by_owner);
        assert!(state.load_persistent_session("/", "c1").is_none());

        // Simulate empty ClientSlot left behind when contender held lock during owner cleanup:
        // stale unregister_active_client(tok_a) must return false AND still prune the empty slot!
        let (tok_c, _kick_c, _) = state.register_active_client("/", "c2", "alice", 301).unwrap();
        let (tok_d, _kick_d, _) = state.register_active_client("/", "c2", "alice", 302).unwrap();
        // Force slot empty while keeping map entry (simulating failed try_lock during tok_d cleanup).
        {
            let slot_arc = state.clients.get(&("/".into(), "c2".into())).unwrap().value().clone();
            let mut s = slot_arc.lock();
            s.active = None;
            s.persistent = None;
        }
        assert!(!state.unregister_active_client("/", "c2", tok_c));
        assert!(
            !state.clients.contains_key(&("/".into(), "c2".into())),
            "superseded connection unregistering against an already-empty slot must prune it"
        );
        let _ = tok_d;
    }
}
