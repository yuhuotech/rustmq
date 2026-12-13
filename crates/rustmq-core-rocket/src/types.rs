//! Core domain models, configuration records, and request/response types for RocketMQ.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use rustmq_storage::HashIndexConfig;
use serde::{Deserialize, Serialize};

use crate::constants::{
    DEFAULT_MAX_RECONSUME_TIMES, DEFAULT_TOPIC_QUEUE_NUMS, PERM_READ, PERM_WRITE,
};
use crate::message::MessageExt;

/// Cluster broker endpoint metadata fed from Multi-Raft or standalone startup into
/// the Embedded NameServer and RocketMQ 5.x `QueryRoute`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBrokerEndpoint {
    pub broker_name: String,
    pub broker_id: u64,
    pub broker_addr: String,
    pub grpc_addr: String,
}

/// Persistent RocketMQ Topic configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicConfig {
    pub topic_name: String,
    pub read_queue_nums: u32,
    pub write_queue_nums: u32,
    pub perm: u32,
    pub topic_filter_type: String,
    pub topic_sys_flag: u32,
    pub order: bool,
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
}

impl TopicConfig {
    pub fn new(topic_name: impl Into<String>, read_queues: u32, write_queues: u32) -> Self {
        Self {
            topic_name: topic_name.into(),
            read_queue_nums: read_queues.max(1),
            write_queue_nums: write_queues.max(1),
            perm: PERM_READ | PERM_WRITE,
            topic_filter_type: "SINGLE_TAG".to_string(),
            topic_sys_flag: 0,
            order: false,
            attributes: BTreeMap::new(),
        }
    }

    pub fn default_user_topic(topic_name: impl Into<String>) -> Self {
        Self::new(topic_name, DEFAULT_TOPIC_QUEUE_NUMS, DEFAULT_TOPIC_QUEUE_NUMS)
    }
}

/// Persistent RocketMQ SubscriptionGroup configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionGroupConfig {
    pub group_name: String,
    pub consume_enable: bool,
    pub consume_from_min_enable: bool,
    pub consume_broadcast_enable: bool,
    pub consume_message_orderly: bool,
    pub retry_queue_nums: u32,
    pub retry_max_times: i32,
    pub broker_id: u64,
    pub which_broker_when_consume_slowly: u64,
    pub notify_consumer_ids_changed_enable: bool,
}

impl SubscriptionGroupConfig {
    pub fn default_for_group(group_name: impl Into<String>) -> Self {
        Self {
            group_name: group_name.into(),
            consume_enable: true,
            consume_from_min_enable: true,
            consume_broadcast_enable: true,
            consume_message_orderly: false,
            retry_queue_nums: 1,
            retry_max_times: DEFAULT_MAX_RECONSUME_TIMES,
            broker_id: 0,
            which_broker_when_consume_slowly: 1,
            notify_consumer_ids_changed_enable: true,
        }
    }
}

/// MessageQueue identifier (matches RocketMQ `MessageQueue` JSON serialization).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageQueue {
    pub topic: String,
    pub broker_name: String,
    pub queue_id: i32,
}

/// Consumer subscription expression (`TAG` or `SQL92`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubscriptionFilter {
    Tag(String),
    Sql92(String),
}

impl SubscriptionFilter {
    pub fn from_type_and_expr(expr_type: Option<&str>, expr: Option<&str>) -> Self {
        let e = expr.unwrap_or("*").trim();
        match expr_type.map(|s| s.to_ascii_uppercase()).as_deref() {
            Some("SQL92") | Some("SQL") => Self::Sql92(e.to_string()),
            _ => Self::Tag(if e.is_empty() { "*".to_string() } else { e.to_string() }),
        }
    }
}

/// Domain-level error codes mapped to RocketMQ Remoting response codes and gRPC status codes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrokerError {
    SystemBusy(String),
    TopicNotExist(String),
    NoPermission(String),
    AuthFailed(String),
    QueryNotFound(String),
    InvalidArgument(String),
    MessageTooLarge(String),
    InvalidReceiptHandle(String),
    Internal(String),
}

impl std::fmt::Display for BrokerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SystemBusy(msg) => write!(f, "system busy: {msg}"),
            Self::TopicNotExist(msg) => write!(f, "topic not exist: {msg}"),
            Self::NoPermission(msg) => write!(f, "no permission: {msg}"),
            Self::AuthFailed(msg) => write!(f, "authentication failed: {msg}"),
            Self::QueryNotFound(msg) => write!(f, "query not found: {msg}"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::MessageTooLarge(msg) => write!(f, "message too large: {msg}"),
            Self::InvalidReceiptHandle(msg) => write!(f, "invalid receipt handle: {msg}"),
            Self::Internal(msg) => write!(f, "internal storage error: {msg}"),
        }
    }
}

impl std::error::Error for BrokerError {}

impl From<rustmq_common::RustMqError> for BrokerError {
    fn from(err: rustmq_common::RustMqError) -> Self {
        match err {
            rustmq_common::RustMqError::RecordTooLarge { size, max_size } => {
                Self::MessageTooLarge(format!("size {size} exceeds max {max_size}"))
            }
            rustmq_common::RustMqError::Protocol(msg) => Self::InvalidArgument(msg),
            other => Self::Internal(other.to_string()),
        }
    }
}

pub type BrokerResult<T> = std::result::Result<T, BrokerError>;

/// Input request for publishing a single message.
#[derive(Debug, Clone)]
pub struct PutMessageRequest {
    pub producer_group: String,
    pub topic: String,
    pub default_topic: Option<String>,
    pub default_topic_queue_nums: Option<u32>,
    pub queue_id: Option<i32>,
    pub sys_flag: i32,
    pub flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddr,
    pub reconsume_times: i32,
    pub body: Bytes,
    pub properties: BTreeMap<String, String>,
}

/// Input item for batch message publishing.
#[derive(Debug, Clone)]
pub struct BatchMessageItem {
    pub flag: i32,
    pub body: Bytes,
    pub properties: BTreeMap<String, String>,
}

/// Request parameters for batch message publishing (`SEND_BATCH_MESSAGE`).
#[derive(Debug, Clone)]
pub struct PutBatchRequest {
    pub producer_group: String,
    pub topic: String,
    pub default_topic: Option<String>,
    pub default_topic_queue_nums: Option<u32>,
    pub queue_id: Option<i32>,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddr,
    pub items: Vec<BatchMessageItem>,
}

/// Zero-`BTreeMap` raw-wire batch publish request for Remoting `SEND_BATCH_MESSAGE`.
#[derive(Debug, Clone)]
pub struct PutBatchRawRequest {
    pub producer_group: String,
    pub topic: String,
    pub default_topic: Option<String>,
    pub default_topic_queue_nums: Option<u32>,
    pub queue_id: Option<i32>,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddr,
    pub raw_body: Bytes,
}

/// Compact result for Remoting `SEND_BATCH_MESSAGE` containing the pre-joined comma-separated
/// `offset_msg_id` list without allocating per-item `PutMessageResult` structs or unused `msg_id`s.
#[derive(Debug, Clone)]
pub struct PutBatchRawResult {
    pub queue_id: i32,
    pub first_queue_offset: i64,
    pub offset_msg_ids: String,
    pub message_count: usize,
}

/// Result of publishing a message.
#[derive(Debug, Clone)]
pub struct PutMessageResult {
    pub msg_id: String,
    pub offset_msg_id: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub commit_log_offset: i64,
    pub transaction_id: Option<String>,
}

/// Status of a Pull operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullStatus {
    Found,
    NoNewMsg,
    NoMatchedMsg,
    OffsetIllegal,
}

/// Request parameters for PullMessage.
#[derive(Debug, Clone)]
pub struct PullMessageRequest {
    pub consumer_group: String,
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub max_msg_nums: u32,
    pub sys_flag: i32,
    pub commit_offset: i64,
    pub suspend_timeout_ms: u64,
    pub filter: SubscriptionFilter,
}

/// Result of PullMessage.
#[derive(Debug, Clone)]
pub struct PullMessageResult {
    pub status: PullStatus,
    pub next_begin_offset: i64,
    pub min_offset: i64,
    pub max_offset: i64,
    pub messages: Vec<MessageExt>,
}

/// Wire-ready result of `PullMessage` for Remoting 4.x consumers, skipping redundant
/// `MessageExt::decode` + `MessageExt::encode` round-trips on the hot pull path.
#[derive(Debug, Clone)]
pub struct PullRawMessageResult {
    pub status: PullStatus,
    pub next_begin_offset: i64,
    pub min_offset: i64,
    pub max_offset: i64,
    pub body: Bytes,
    pub message_count: usize,
}

/// Request parameters for 5.x PopMessage.
#[derive(Debug, Clone)]
pub struct PopMessageRequest {
    pub consumer_group: String,
    pub topic: String,
    /// Specific queue id, or `-1` to pop across all readable queues of the topic.
    pub queue_id: i32,
    pub max_msg_nums: u32,
    pub invisible_time_ms: u64,
    pub poll_time_ms: u64,
    pub filter: SubscriptionFilter,
    /// Enforce strict sequential (FIFO) consumption per `MessageGroup` (or per queue when unset).
    pub order: bool,
}

/// One popped message paired with its opaque receipt handle.
#[derive(Debug, Clone)]
pub struct PopMessageItem {
    pub message: MessageExt,
    pub receipt_handle: String,
    pub pop_time_ms: u64,
    pub invisible_time_ms: u64,
}

/// Result of PopMessage.
#[derive(Debug, Clone)]
pub struct PopMessageResult {
    pub items: Vec<PopMessageItem>,
    pub rest_num: i64,
    pub pop_time_ms: u64,
    pub invisible_time_ms: u64,
}

/// Persisted in-flight Pop checkpoint used by the Revive worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PopCheckPoint {
    pub receipt_handle: String,
    pub group: String,
    pub topic: String,
    pub source_topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub commit_log_offset: i64,
    pub pop_time_ms: u64,
    pub invisible_time_ms: u64,
    pub expire_at_ms: u64,
    pub reconsume_times: i32,
    pub msg_id: String,
    #[serde(default)]
    pub message_group: Option<String>,
    #[serde(default)]
    pub origin_queue_id: Option<i32>,
}

/// Request for `CONSUMER_SEND_MSG_BACK`.
#[derive(Debug, Clone)]
pub struct SendMsgBackRequest {
    pub commit_log_offset: i64,
    pub group: String,
    pub delay_level: i32,
    pub origin_msg_id: Option<String>,
    pub origin_topic: Option<String>,
    pub max_reconsume_times: Option<i32>,
}

/// Resolution state for 2PC transactions (`END_TRANSACTION`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionCommitState {
    Commit,
    Rollback,
    Unknown,
}

/// Request for `END_TRANSACTION`.
#[derive(Debug, Clone)]
pub struct EndTransactionRequest {
    pub producer_group: String,
    pub tran_state_table_offset: i64,
    pub commit_log_offset: i64,
    pub commit_or_rollback: TransactionCommitState,
    pub from_transaction_check: bool,
    pub msg_id: Option<String>,
    pub transaction_id: Option<String>,
    /// When set (e.g., RocketMQ 5.x gRPC), verify the target half-tx belongs to this topic.
    pub expected_topic: Option<String>,
    /// Require non-empty matching `producer_group` (true for Remoting 4.x; false for gRPC 5.x
    /// where ephemeral client IDs change across producer restarts/replicas and ownership is
    /// verified via `expected_topic` + PUB ACL).
    pub enforce_producer_group: bool,
}

/// Event emitted to live producer connections (Remoting `CHECK_TRANSACTION_STATE` or gRPC Telemetry).
#[derive(Debug, Clone)]
pub struct TransactionCheckEvent {
    pub producer_group: String,
    pub tran_state_table_offset: i64,
    pub commit_log_offset: i64,
    pub msg_id: String,
    pub offset_msg_id: String,
    pub transaction_id: String,
    pub message: MessageExt,
}

/// Subscription data reported by consumer heartbeat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionData {
    pub topic: String,
    #[serde(default = "default_sub_string")]
    pub sub_string: String,
    #[serde(default = "default_expr_type")]
    pub expression_type: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub tags_set: HashSet<String>,
    #[serde(default, deserialize_with = "deserialize_flexible_i32_set")]
    pub code_set: HashSet<i32>,
    #[serde(default, deserialize_with = "deserialize_flexible_i64")]
    pub sub_version: i64,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + serde::Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn deserialize_flexible_i32_set<'de, D>(
    deserializer: D,
) -> std::result::Result<HashSet<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IntOrStr {
        Int(i32),
        Int64(i64),
        Str(String),
    }

    let Some(items) = Option::<Vec<IntOrStr>>::deserialize(deserializer)? else {
        return Ok(HashSet::new());
    };
    let mut set = HashSet::with_capacity(items.len());
    for item in items {
        let v = match item {
            IntOrStr::Int(n) => n,
            IntOrStr::Int64(n) => n as i32,
            IntOrStr::Str(s) => s.trim().parse::<i32>().map_err(serde::de::Error::custom)?,
        };
        set.insert(v);
    }
    Ok(set)
}

fn deserialize_flexible_i64<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum LongOrStr {
        Int(i64),
        Str(String),
    }
    match Option::<LongOrStr>::deserialize(deserializer)? {
        None => Ok(0),
        Some(LongOrStr::Int(n)) => Ok(n),
        Some(LongOrStr::Str(s)) => s.trim().parse::<i64>().map_err(serde::de::Error::custom),
    }
}

fn default_sub_string() -> String {
    "*".to_string()
}

fn default_expr_type() -> String {
    "TAG".to_string()
}

/// Live client heartbeat payload.
#[derive(Debug, Clone)]
pub struct ClientHeartbeat {
    pub client_id: String,
    pub client_addr: String,
    pub language: String,
    pub version: i32,
    pub producer_groups: Vec<String>,
    pub consumer_groups: Vec<ConsumerGroupHeartbeat>,
}

#[derive(Debug, Clone)]
pub struct ConsumerGroupHeartbeat {
    pub group_name: String,
    pub consume_type: String,
    pub message_model: String,
    pub consume_from_where: String,
    pub subscriptions: Vec<SubscriptionData>,
}

/// Connected client entry returned by admin queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientConnectionInfo {
    pub client_id: String,
    pub client_addr: String,
    pub language: String,
    pub version: i32,
    pub last_heartbeat_ms: u64,
}

/// Per-queue offset statistics for `GET_TOPIC_STATS_INFO`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicOffsetInfo {
    pub min_offset: i64,
    pub max_offset: i64,
    pub last_update_timestamp: i64,
}

/// Per-queue consumer progress for `GET_CONSUME_STATS`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OffsetWrapper {
    pub broker_offset: i64,
    pub consumer_offset: i64,
    pub last_timestamp: i64,
}

/// Aggregated consumer stats for `GET_CONSUME_STATS`.
#[derive(Debug, Clone)]
pub struct ConsumeStatsInfo {
    pub offset_table: HashMap<MessageQueue, OffsetWrapper>,
    pub consume_tps: f64,
}

/// Broker runtime metrics snapshot for `GET_BROKER_RUNTIME_INFO`.
#[derive(Debug, Clone, Serialize)]
pub struct BrokerRuntimeStats {
    pub broker_name: String,
    pub cluster_name: String,
    pub msg_put_total: u64,
    pub msg_get_total: u64,
    pub commit_log_min_offset: u64,
    pub commit_log_max_offset: u64,
    pub topic_count: usize,
    pub group_count: usize,
    pub boot_timestamp_ms: u64,
}

/// Per-queue time-span progress returned by `QUERY_CONSUME_TIME_SPAN`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueTimeSpan {
    pub message_queue: MessageQueue,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
    pub consume_timestamp: i64,
    pub delay_time: i64,
}

/// Optional low-level storage tuning parameters for `RocketMqBroker::open_with_storage_options`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerStorageOptions {
    pub hash_index_config: HashIndexConfig,
    pub cq_entries_per_segment: u64,
}

impl Default for BrokerStorageOptions {
    fn default() -> Self {
        Self {
            hash_index_config: HashIndexConfig::default(),
            cq_entries_per_segment: crate::constants::DEFAULT_CQ_ENTRIES_PER_SEGMENT,
        }
    }
}

/// Serializable state machine command replicated across Multi-Raft metadata & data groups.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RocketReplicatedCommand {
    UpsertTopic(TopicConfig),
    DeleteTopic {
        topic: String,
    },
    UpsertGroup(SubscriptionGroupConfig),
    DeleteGroup {
        group: String,
    },
    UpdateOffset {
        group: String,
        topic: String,
        queue_id: i32,
        offset: i64,
    },
    ReplicateMessage {
        topic: String,
        queue_id: i32,
        wire_bytes: Vec<u8>,
    },
    ReplicateBatch {
        topic: String,
        queue_id: i32,
        wire_messages: Vec<Vec<u8>>,
    },
}

/// Asynchronous / fire-and-enqueue metadata replication hook for topics, groups, and offsets.
pub type RocketMetaReplicationHook =
    Arc<dyn Fn(RocketReplicatedCommand) -> rustmq_common::Result<()> + Send + Sync>;

/// Synchronous data replication commit hook awaited before returning `SEND_OK` to producers.
pub type RocketSyncDataCommitHook = Arc<
    dyn Fn(
            RocketReplicatedCommand,
        ) -> Pin<Box<dyn Future<Output = rustmq_common::Result<()>> + Send>>
        + Send
        + Sync,
>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_config_and_storage_options_defaults() {
        let clamped = TopicConfig::new("t-zero", 0, 0);
        assert_eq!(clamped.read_queue_nums, 1);
        assert_eq!(clamped.write_queue_nums, 1);
        assert_eq!(clamped.perm, PERM_READ | PERM_WRITE);

        let user = TopicConfig::default_user_topic("orders");
        assert_eq!(user.topic_name, "orders");
        assert_eq!(user.read_queue_nums, DEFAULT_TOPIC_QUEUE_NUMS);
        assert_eq!(user.write_queue_nums, DEFAULT_TOPIC_QUEUE_NUMS);

        let opts = BrokerStorageOptions::default();
        assert_eq!(
            opts.cq_entries_per_segment,
            crate::constants::DEFAULT_CQ_ENTRIES_PER_SEGMENT
        );
    }

    #[test]
    fn subscription_filter_from_type_and_expr_variants() {
        assert_eq!(
            SubscriptionFilter::from_type_and_expr(Some("SQL92"), Some(" a = 1 ")),
            SubscriptionFilter::Sql92("a = 1".into())
        );
        assert_eq!(
            SubscriptionFilter::from_type_and_expr(Some("sql"), Some("b > 2")),
            SubscriptionFilter::Sql92("b > 2".into())
        );
        assert_eq!(
            SubscriptionFilter::from_type_and_expr(Some("TAG"), Some("  ")),
            SubscriptionFilter::Tag("*".into())
        );
        assert_eq!(
            SubscriptionFilter::from_type_and_expr(None, Some("TagA || TagB")),
            SubscriptionFilter::Tag("TagA || TagB".into())
        );
        assert_eq!(
            SubscriptionFilter::from_type_and_expr(None, None),
            SubscriptionFilter::Tag("*".into())
        );
    }

    #[test]
    fn broker_error_display_and_from_common_error() {
        let cases = [
            (BrokerError::SystemBusy("wm".into()), "system busy: wm"),
            (
                BrokerError::TopicNotExist("t1".into()),
                "topic not exist: t1",
            ),
            (
                BrokerError::NoPermission("denied".into()),
                "no permission: denied",
            ),
            (
                BrokerError::AuthFailed("bad sig".into()),
                "authentication failed: bad sig",
            ),
            (
                BrokerError::QueryNotFound("missing".into()),
                "query not found: missing",
            ),
            (
                BrokerError::InvalidArgument("bad arg".into()),
                "invalid argument: bad arg",
            ),
            (
                BrokerError::MessageTooLarge("big".into()),
                "message too large: big",
            ),
            (
                BrokerError::InvalidReceiptHandle("bad rh".into()),
                "invalid receipt handle: bad rh",
            ),
            (
                BrokerError::Internal("io fail".into()),
                "internal storage error: io fail",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected);
        }

        let too_large = BrokerError::from(rustmq_common::RustMqError::RecordTooLarge {
            size: 5000,
            max_size: 4096,
        });
        assert_eq!(
            too_large,
            BrokerError::MessageTooLarge("size 5000 exceeds max 4096".into())
        );

        let proto = BrokerError::from(rustmq_common::RustMqError::Protocol("bad wire".into()));
        assert_eq!(proto, BrokerError::InvalidArgument("bad wire".into()));

        let other = BrokerError::from(rustmq_common::RustMqError::Kv("kv down".into()));
        assert!(matches!(other, BrokerError::Internal(msg) if msg.contains("kv down")));
    }

    #[test]
    fn subscription_data_deserializes_null_defaults_and_flexible_numbers() {
        // Minimal payload triggers default_sub_string & default_expr_type & empty collections.
        let minimal: SubscriptionData = serde_json::from_str(r#"{"topic":"orders"}"#).unwrap();
        assert_eq!(minimal.topic, "orders");
        assert_eq!(minimal.sub_string, "*");
        assert_eq!(minimal.expression_type, "TAG");
        assert!(minimal.tags_set.is_empty());
        assert!(minimal.code_set.is_empty());
        assert_eq!(minimal.sub_version, 0);

        // Explicit nulls for tagsSet, codeSet, subVersion.
        let nulls: SubscriptionData = serde_json::from_str(
            r#"{"topic":"orders","tagsSet":null,"codeSet":null,"subVersion":null}"#,
        )
        .unwrap();
        assert!(nulls.tags_set.is_empty());
        assert!(nulls.code_set.is_empty());
        assert_eq!(nulls.sub_version, 0);

        // Mixed i32, i64 (> i32::MAX), and whitespace-padded string in codeSet, plus string subVersion.
        let mixed: SubscriptionData = serde_json::from_str(
            r#"{
                "topic": "orders",
                "subString": "TagA || TagB",
                "expressionType": "TAG",
                "tagsSet": ["TagA", "TagB"],
                "codeSet": [42, 2147483648, " -7 "],
                "subVersion": " 1700000123 "
            }"#,
        )
        .unwrap();
        assert!(mixed.tags_set.contains("TagA"));
        assert!(mixed.tags_set.contains("TagB"));
        assert!(mixed.code_set.contains(&42));
        assert!(mixed.code_set.contains(&i32::MIN)); // 2147483648_i64 as i32
        assert!(mixed.code_set.contains(&-7));
        assert_eq!(mixed.sub_version, 1_700_000_123);

        // Numeric subVersion.
        let num_ver: SubscriptionData =
            serde_json::from_str(r#"{"topic":"orders","subVersion":999}"#).unwrap();
        assert_eq!(num_ver.sub_version, 999);

        // Invalid string values in codeSet and subVersion must fail deserialization.
        assert!(
            serde_json::from_str::<SubscriptionData>(r#"{"topic":"t","codeSet":["bad"]}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<SubscriptionData>(r#"{"topic":"t","subVersion":"nan"}"#)
                .is_err()
        );
    }
}
