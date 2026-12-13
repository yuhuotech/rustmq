use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use rustmq_common::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as JsonValue};

use crate::auth::VerifiedJwt;

/// Deterministic AMQP 0-9-1 FieldTable mapping short string keys to typed `FieldValue`s.
pub type FieldTable = BTreeMap<String, FieldValue>;

/// AMQP 0-9-1 FieldValue covering all RabbitMQ AMQP 0-9-1 Errata types.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum FieldValue {
    /// `'t'` boolean
    Bool(bool),
    /// `'b'` signed 8-bit integer
    ShortShortInt(i8),
    /// `'B'` unsigned 8-bit integer
    ShortShortUint(u8),
    /// `'s'` signed 16-bit integer (RabbitMQ Errata)
    ShortInt(i16),
    /// `'u'` unsigned 16-bit integer
    ShortUint(u16),
    /// `'I'` signed 32-bit integer
    LongInt(i32),
    /// `'i'` unsigned 32-bit integer
    LongUint(u32),
    /// `'l'` signed 64-bit integer
    LongLongInt(i64),
    /// `'f'` 32-bit IEEE 754 float
    Float(f32),
    /// `'d'` 64-bit IEEE 754 float
    Double(f64),
    /// `'D'` fixed-point decimal (`scale`, signed 32-bit `value` per AMQP 0-9-1 Errata)
    Decimal { scale: u8, value: i32 },
    /// `'S'` long string
    LongString(String),
    /// `'A'` field array
    FieldArray(Vec<FieldValue>),
    /// `'T'` 64-bit POSIX timestamp (seconds)
    Timestamp(u64),
    /// `'F'` nested field table
    FieldTable(FieldTable),
    /// `'V'` void
    Void,
    /// `'x'` raw byte array
    ByteArray(Vec<u8>),
}

impl FieldValue {
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::ShortShortInt(v) => Some(i64::from(*v)),
            Self::ShortShortUint(v) => Some(i64::from(*v)),
            Self::ShortInt(v) => Some(i64::from(*v)),
            Self::ShortUint(v) => Some(i64::from(*v)),
            Self::LongInt(v) => Some(i64::from(*v)),
            Self::LongUint(v) => Some(i64::from(*v)),
            Self::LongLongInt(v) => Some(*v),
            Self::Timestamp(v) => i64::try_from(*v).ok(),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::ShortShortInt(v) => u64::try_from(*v).ok(),
            Self::ShortShortUint(v) => Some(u64::from(*v)),
            Self::ShortInt(v) => u64::try_from(*v).ok(),
            Self::ShortUint(v) => Some(u64::from(*v)),
            Self::LongInt(v) => u64::try_from(*v).ok(),
            Self::LongUint(v) => Some(u64::from(*v)),
            Self::LongLongInt(v) => u64::try_from(*v).ok(),
            Self::Timestamp(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::LongString(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_table(&self) -> Option<&FieldTable> {
        match self {
            Self::FieldTable(t) => Some(t),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[FieldValue]> {
        match self {
            Self::FieldArray(a) => Some(a.as_slice()),
            _ => None,
        }
    }

    pub fn to_json(&self) -> JsonValue {
        match self {
            Self::Bool(b) => JsonValue::Bool(*b),
            Self::ShortShortInt(v) => JsonValue::Number((*v).into()),
            Self::ShortShortUint(v) => JsonValue::Number((*v).into()),
            Self::ShortInt(v) => JsonValue::Number((*v).into()),
            Self::ShortUint(v) => JsonValue::Number((*v).into()),
            Self::LongInt(v) => JsonValue::Number((*v).into()),
            Self::LongUint(v) => JsonValue::Number((*v).into()),
            Self::LongLongInt(v) => JsonValue::Number((*v).into()),
            Self::Float(v) => JsonNumber::from_f64(f64::from(*v))
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null),
            Self::Double(v) => JsonNumber::from_f64(*v)
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null),
            Self::Decimal { scale, value } => {
                let denom = 10f64.powi(i32::from(*scale));
                JsonNumber::from_f64(f64::from(*value) / denom)
                    .map(JsonValue::Number)
                    .unwrap_or(JsonValue::Null)
            }
            Self::LongString(s) => JsonValue::String(s.clone()),
            Self::FieldArray(arr) => JsonValue::Array(arr.iter().map(Self::to_json).collect()),
            Self::Timestamp(ts) => JsonValue::Number((*ts).into()),
            Self::FieldTable(tbl) => field_table_to_json(tbl),
            Self::Void => JsonValue::Null,
            Self::ByteArray(bytes) => {
                JsonValue::Array(bytes.iter().map(|b| JsonValue::Number((*b).into())).collect())
            }
        }
    }

    pub fn from_json(val: &JsonValue) -> Self {
        match val {
            JsonValue::Null => Self::Void,
            JsonValue::Bool(b) => Self::Bool(*b),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    if let Ok(i32_v) = i32::try_from(i) {
                        Self::LongInt(i32_v)
                    } else {
                        Self::LongLongInt(i)
                    }
                } else if let Some(u) = n.as_u64() {
                    if let Ok(u32_v) = u32::try_from(u) {
                        Self::LongUint(u32_v)
                    } else if let Ok(i64_v) = i64::try_from(u) {
                        Self::LongLongInt(i64_v)
                    } else {
                        Self::Timestamp(u)
                    }
                } else if let Some(f) = n.as_f64() {
                    Self::Double(f)
                } else {
                    Self::Void
                }
            }
            JsonValue::String(s) => Self::LongString(s.clone()),
            JsonValue::Array(arr) => Self::FieldArray(arr.iter().map(Self::from_json).collect()),
            JsonValue::Object(map) => Self::FieldTable(json_map_to_field_table(map)),
        }
    }
}

pub fn field_table_to_json(table: &FieldTable) -> JsonValue {
    let mut map = JsonMap::with_capacity(table.len());
    for (k, v) in table {
        map.insert(k.clone(), v.to_json());
    }
    JsonValue::Object(map)
}

pub fn json_map_to_field_table(map: &JsonMap<String, JsonValue>) -> FieldTable {
    let mut out = FieldTable::new();
    for (k, v) in map {
        out.insert(k.clone(), FieldValue::from_json(v));
    }
    out
}

pub fn json_value_to_field_table(val: &JsonValue) -> FieldTable {
    match val {
        JsonValue::Object(map) => json_map_to_field_table(map),
        _ => FieldTable::new(),
    }
}

/// AMQP 0-9-1 Basic Content Properties (all 14 standard properties).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BasicProperties {
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub headers: Option<FieldTable>,
    /// 1 = non-persistent, 2 = persistent
    pub delivery_mode: Option<u8>,
    pub priority: Option<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    /// Per-message TTL in milliseconds encoded as decimal ASCII string.
    pub expiration: Option<String>,
    pub message_id: Option<String>,
    pub timestamp: Option<u64>,
    /// AMQP `type` field.
    pub kind: Option<String>,
    pub user_id: Option<String>,
    pub app_id: Option<String>,
    pub cluster_id: Option<String>,
    /// Preserved AMQP 1.0 non-Data body section wire bytes (`AmqpValue` / `AmqpSequence`)
    /// for RabbitMQ 4.0 native AMQP 1.0 round-trip fidelity (never emitted on AMQP 0-9-1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amqp10_body_section: Option<Vec<u8>>,
}

impl BasicProperties {
    pub fn is_persistent(&self) -> bool {
        self.delivery_mode == Some(2)
    }

    pub fn expiration_ms(&self) -> Option<u64> {
        self.expiration
            .as_deref()
            .and_then(|s| s.trim().parse::<u64>().ok())
    }

    pub fn to_json(&self) -> JsonValue {
        let mut map = JsonMap::new();
        if let Some(v) = &self.content_type {
            map.insert("content_type".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.content_encoding {
            map.insert("content_encoding".into(), JsonValue::String(v.clone()));
        }
        if let Some(h) = &self.headers {
            map.insert("headers".into(), field_table_to_json(h));
        }
        if let Some(v) = self.delivery_mode {
            map.insert("delivery_mode".into(), JsonValue::Number(v.into()));
        }
        if let Some(v) = self.priority {
            map.insert("priority".into(), JsonValue::Number(v.into()));
        }
        if let Some(v) = &self.correlation_id {
            map.insert("correlation_id".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.reply_to {
            map.insert("reply_to".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.expiration {
            map.insert("expiration".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.message_id {
            map.insert("message_id".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = self.timestamp {
            map.insert("timestamp".into(), JsonValue::Number(v.into()));
        }
        if let Some(v) = &self.kind {
            map.insert("type".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.user_id {
            map.insert("user_id".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.app_id {
            map.insert("app_id".into(), JsonValue::String(v.clone()));
        }
        if let Some(v) = &self.cluster_id {
            map.insert("cluster_id".into(), JsonValue::String(v.clone()));
        }
        JsonValue::Object(map)
    }

    pub fn from_json(val: &JsonValue) -> Self {
        let Some(map) = val.as_object() else {
            return Self::default();
        };
        Self {
            content_type: map
                .get("content_type")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            content_encoding: map
                .get("content_encoding")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            headers: map.get("headers").map(json_value_to_field_table),
            delivery_mode: map
                .get("delivery_mode")
                .and_then(JsonValue::as_u64)
                .and_then(|v| u8::try_from(v).ok()),
            priority: map
                .get("priority")
                .and_then(JsonValue::as_u64)
                .and_then(|v| u8::try_from(v).ok()),
            correlation_id: map
                .get("correlation_id")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            reply_to: map
                .get("reply_to")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            expiration: map.get("expiration").and_then(|v| {
                v.as_str()
                    .map(ToOwned::to_owned)
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
            }),
            message_id: map
                .get("message_id")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            timestamp: map.get("timestamp").and_then(JsonValue::as_u64),
            kind: map
                .get("type")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            user_id: map
                .get("user_id")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            app_id: map
                .get("app_id")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            cluster_id: map
                .get("cluster_id")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned),
            amqp10_body_section: None,
        }
    }
}

/// Outbound publish payload supplied by AMQP or Management API.
#[derive(Debug, Clone)]
pub struct PublishRequest {
    pub exchange: String,
    pub routing_key: String,
    pub mandatory: bool,
    pub immediate: bool,
    pub properties: BasicProperties,
    pub body: Bytes,
}

/// Outcome of routing/publishing a message.
#[derive(Debug, Clone)]
pub struct PublishOutcome {
    pub routed: bool,
    pub rejected_by_overflow: bool,
    pub delayed: bool,
    pub returned: Option<ReturnedMessage>,
}

/// Message pushed to a consumer via `Basic.Deliver`.
#[derive(Debug, Clone)]
pub struct DeliveredMessage {
    pub consumer_tag: String,
    pub delivery_tag: u64,
    pub redelivered: bool,
    pub exchange: String,
    pub routing_key: String,
    pub properties: BasicProperties,
    pub body: Bytes,
    pub queue_name: String,
    pub message_id: u64,
}

/// Unroutable mandatory message returned via `Basic.Return`.
#[derive(Debug, Clone)]
pub struct ReturnedMessage {
    pub reply_code: u16,
    pub reply_text: String,
    pub exchange: String,
    pub routing_key: String,
    pub properties: BasicProperties,
    pub body: Bytes,
}

/// Result of a synchronous `Basic.Get`.
#[derive(Debug, Clone)]
pub struct GetMessageResult {
    pub delivery_tag: u64,
    pub redelivered: bool,
    pub exchange: String,
    pub routing_key: String,
    pub message_count: u32,
    pub properties: BasicProperties,
    pub body: Bytes,
}

/// Asynchronous events pushed from the broker to an active AMQP connection channel.
#[derive(Debug, Clone)]
pub enum ChannelEvent {
    Deliver(DeliveredMessage),
    Return(ReturnedMessage),
    ConfirmAck { delivery_tag: u64, multiple: bool },
    ConfirmNack { delivery_tag: u64, multiple: bool },
    ConsumerCancelled { consumer_tag: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VHostMeta {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "default_queue_type_str")]
    pub default_queue_type: String,
    #[serde(default)]
    pub tracing: bool,
}

fn default_queue_type_str() -> String {
    "classic".into()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserMeta {
    pub name: String,
    pub password_hash: String,
    pub hashing_algorithm: String,
    #[serde(default)]
    pub tags: Vec<String>,
    /// Populated only for runtime OAuth2/JWT sessions so each connection/request carries its own
    /// isolated grants without colliding with local users or sibling JWT sessions.
    #[serde(skip)]
    pub jwt: Option<VerifiedJwt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionMeta {
    pub user: String,
    pub vhost: String,
    pub configure: String,
    pub write: String,
    pub read: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PolicyMeta {
    pub vhost: String,
    pub name: String,
    pub pattern: String,
    #[serde(rename = "apply-to", default = "default_apply_to")]
    pub apply_to: String,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub definition: BTreeMap<String, JsonValue>,
}

fn default_apply_to() -> String {
    "all".into()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeParameter {
    pub component: String,
    pub vhost: String,
    pub name: String,
    pub value: JsonValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ExchangeType {
    Direct,
    Fanout,
    Topic,
    Headers,
    #[serde(rename = "x-delayed-message")]
    DelayedMessage,
    #[serde(rename = "x-consistent-hash")]
    ConsistentHash,
    #[serde(rename = "x-random")]
    Random,
}

impl ExchangeType {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "direct" => Some(Self::Direct),
            "fanout" => Some(Self::Fanout),
            "topic" => Some(Self::Topic),
            "headers" => Some(Self::Headers),
            "x-delayed-message" => Some(Self::DelayedMessage),
            "x-consistent-hash" => Some(Self::ConsistentHash),
            "x-random" => Some(Self::Random),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Fanout => "fanout",
            Self::Topic => "topic",
            Self::Headers => "headers",
            Self::DelayedMessage => "x-delayed-message",
            Self::ConsistentHash => "x-consistent-hash",
            Self::Random => "x-random",
        }
    }
}

impl fmt::Display for ExchangeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExchangeMeta {
    pub vhost: String,
    pub name: String,
    pub exchange_type: ExchangeType,
    pub durable: bool,
    pub auto_delete: bool,
    pub internal: bool,
    pub arguments: FieldTable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BindingDestinationType {
    Queue,
    Exchange,
}

impl BindingDestinationType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Exchange => "exchange",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BindingMeta {
    pub vhost: String,
    pub source: String,
    pub destination: String,
    pub destination_type: BindingDestinationType,
    pub routing_key: String,
    pub arguments: FieldTable,
    pub properties_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum QueueType {
    #[default]
    Classic,
    Quorum,
    Stream,
}

impl QueueType {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "classic" => Some(Self::Classic),
            "quorum" => Some(Self::Quorum),
            "stream" => Some(Self::Stream),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Classic => "classic",
            Self::Quorum => "quorum",
            Self::Stream => "stream",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverflowBehavior {
    #[default]
    DropHead,
    RejectPublish,
    RejectPublishDlx,
}

impl OverflowBehavior {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "drop-head" => Some(Self::DropHead),
            "reject-publish" => Some(Self::RejectPublish),
            "reject-publish-dlx" => Some(Self::RejectPublishDlx),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueMeta {
    pub vhost: String,
    pub name: String,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub arguments: FieldTable,
    #[serde(default)]
    pub owner_connection_id: Option<u64>,
    #[serde(default)]
    pub queue_type: QueueType,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueDeclareResult {
    pub queue: String,
    pub message_count: u32,
    pub consumer_count: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueStatsSnapshot {
    pub meta: QueueMeta,
    pub messages_ready: usize,
    pub messages_unacknowledged: usize,
    pub messages: usize,
    pub message_bytes_ready: usize,
    pub consumers: usize,
    pub state: String,
    pub messages_published: u64,
    pub messages_delivered: u64,
    pub messages_acked: u64,
    pub messages_redelivered: u64,
    pub messages_get: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionSnapshot {
    pub id: u64,
    pub name: String,
    pub vhost: String,
    pub user: String,
    pub is_jwt: bool,
    pub peer_host: String,
    pub peer_port: u16,
    pub protocol: String,
    pub channels: usize,
    pub state: String,
    pub client_properties: FieldTable,
    pub connected_at: u64,
    pub frame_max: u32,
    pub heartbeat: u16,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChannelSnapshot {
    pub connection_id: u64,
    pub connection_name: String,
    pub number: u16,
    pub name: String,
    pub vhost: String,
    pub user: String,
    pub is_jwt: bool,
    pub confirm: bool,
    pub transactional: bool,
    pub prefetch_count: u16,
    pub global_prefetch_count: u16,
    pub consumer_count: usize,
    pub messages_unacknowledged: usize,
    pub state: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsumerSnapshot {
    pub consumer_tag: String,
    pub vhost: String,
    pub queue_name: String,
    pub connection_id: u64,
    pub connection_name: String,
    pub channel_number: u16,
    pub ack_required: bool,
    pub exclusive: bool,
    pub prefetch_count: u16,
    pub arguments: FieldTable,
}

#[derive(Debug, Clone, Serialize)]
pub struct BrokerOverview {
    pub node_name: String,
    pub cluster_name: String,
    pub vhost_count: usize,
    pub exchange_count: usize,
    pub queue_count: usize,
    pub binding_count: usize,
    pub connection_count: usize,
    pub channel_count: usize,
    pub consumer_count: usize,
    pub messages_ready: usize,
    pub messages_unacknowledged: usize,
    pub messages_total: usize,
    pub total_published: u64,
    pub total_delivered: u64,
    pub total_acked: u64,
    pub amqp_port: u16,
    pub management_port: u16,
    pub delayed_exchange_enabled: bool,
}

/// Serializable replication commands for Phase 4 Multi-Raft integration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RmqCommand {
    CreateVHost(VHostMeta),
    DeleteVHost {
        name: String,
    },
    PutUser(UserMeta),
    DeleteUser {
        name: String,
    },
    SetPermission(PermissionMeta),
    DeletePermission {
        vhost: String,
        user: String,
    },
    PutPolicy(PolicyMeta),
    DeletePolicy {
        vhost: String,
        name: String,
    },
    DeclareExchange(ExchangeMeta),
    DeleteExchange {
        vhost: String,
        name: String,
    },
    DeclareQueue(QueueMeta),
    DeleteQueue {
        vhost: String,
        name: String,
    },
    PurgeQueue {
        vhost: String,
        name: String,
    },
    Bind(BindingMeta),
    Unbind {
        vhost: String,
        source: String,
        destination: String,
        destination_type: BindingDestinationType,
        routing_key: String,
        arguments: FieldTable,
    },
    Enqueue {
        vhost: String,
        queue: String,
        exchange: String,
        routing_key: String,
        properties: Box<BasicProperties>,
        body: Vec<u8>,
        #[serde(default)]
        message_id: Option<u64>,
        #[serde(default)]
        expire_at_ms: Option<u64>,
    },
    Ack {
        vhost: String,
        queue: String,
        message_id: u64,
    },
    Nack {
        vhost: String,
        queue: String,
        message_id: u64,
        requeue: bool,
    },
}

/// Optional replication callback invoked for replicated state transitions.
pub type RmqReplicationHook = Arc<dyn Fn(RmqCommand) -> Result<()> + Send + Sync>;

/// Async Raft majority commit hook awaited before acknowledging Quorum Queue publishes.
pub type RmqQuorumCommitHook = Arc<
    dyn Fn(
            RmqCommand,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = rustmq_common::Result<()>> + Send>,
        > + Send
        + Sync,
>;

/// Options for declaring an exchange.
#[derive(Debug, Clone, Default)]
pub struct ExchangeDeclareOptions {
    pub exchange_type: String,
    pub passive: bool,
    pub durable: bool,
    pub auto_delete: bool,
    pub internal: bool,
    pub arguments: FieldTable,
}

/// Options for declaring a queue.
#[derive(Debug, Clone, Default)]
pub struct QueueDeclareOptions {
    pub passive: bool,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub arguments: FieldTable,
}

/// Options for registering a push consumer (`Basic.Consume`).
#[derive(Debug, Clone, Default)]
pub struct ConsumeOptions {
    pub queue: String,
    pub consumer_tag: String,
    pub no_local: bool,
    pub no_ack: bool,
    pub exclusive: bool,
    pub arguments: FieldTable,
}

/// Options for registering an AMQP connection in broker state.
#[derive(Debug, Clone)]
pub struct ConnectionRegistration {
    pub vhost: String,
    pub user: String,
    pub peer_host: String,
    pub peer_port: u16,
    pub client_properties: FieldTable,
    pub frame_max: u32,
    pub heartbeat: u16,
}

/// Compute RabbitMQ-compatible `properties_key` for a binding.
pub fn compute_properties_key(routing_key: &str, arguments: &FieldTable) -> String {
    if arguments.is_empty() {
        if routing_key.is_empty() {
            return "~".into();
        }
        return routing_key.replace('%', "%25").replace('~', "%7E");
    }
    let encoded_args = serde_json::to_vec(arguments).unwrap_or_default();
    let hash = rustmq_common::crc32(&encoded_args);
    let prefix = if routing_key.is_empty() {
        String::new()
    } else {
        routing_key.replace('%', "%25").replace('~', "%7E")
    };
    format!("{prefix}~{hash:08x}")
}
