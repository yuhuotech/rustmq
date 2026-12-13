use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::Result;
use rustmq_core_rmq::{
    BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions, DeliveredMessage,
    ExchangeType, FieldTable, FieldValue, PermissionKind, PublishRequest, QueueDeclareOptions,
    RabbitMqBroker, RmqResult, reply_code,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::frame::{
    StompCommand, StompFrame, StompFrameDecoder, StompPacket, StompVersion, serialize_frame,
};

/// Default STOMP TCP listen port matching the official RabbitMQ STOMP plugin.
pub const DEFAULT_STOMP_PORT: u16 = 61613;

/// `server` header emitted in STOMP `CONNECTED` frames.
pub const STOMP_SERVER_HEADER: &str = "RustMQ-STOMP/1.0";

/// Default publish/control channel ID opened per STOMP connection.
const CONTROL_CHANNEL_ID: u16 = 1;

/// Initial read buffer capacity per STOMP connection.
const READ_BUF_CAPACITY: usize = 16 * 1024;

/// Maximum time to wait for the initial `CONNECT` / `STOMP` frame after TCP accept.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum time allowed for a single STOMP socket write/flush before disconnecting a stalled peer.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Representative `amq.gen-<32hex>` queue name used when pre-validating temp-queue permissions.
const TEMP_QUEUE_PERM_SAMPLE: &str = "amq.gen-00000000000000000000000000000000";
/// Maximum concurrent open transactions per STOMP connection.
const MAX_STOMP_TRANSACTIONS: usize = 64;
/// Maximum buffered actions per STOMP transaction.
const MAX_STOMP_TX_ACTIONS: usize = 10_000;
/// Maximum total buffered SEND payload bytes across all open transactions on one connection.
const MAX_STOMP_TX_BYTES: usize = 64 * 1024 * 1024;

/// Parsed RabbitMQ STOMP destination path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StompDestination {
    /// `/queue/{name}` — auto-declares durable queue `{name}`, publishes to `""` with rk `{name}`.
    Queue(String),
    /// `/amq/queue/{name}` — uses existing queue `{name}` without auto-declaring.
    AmqQueue(String),
    /// `/topic/{routing_key}` — publishes/subscribes via `amq.topic` with `{routing_key}`.
    Topic(String),
    /// `/exchange/{exchange}/{routing_key}` or `/exchange/{exchange}` (empty routing key).
    Exchange {
        exchange: String,
        routing_key: String,
    },
    /// `/temp-queue/{name}` — per-connection exclusive auto-delete reply queue.
    TempQueue(String),
    /// `/reply-queue/{queue}` — direct reply target referencing an existing reply queue name.
    ReplyQueue(String),
}

impl StompDestination {
    /// Parse a RabbitMQ STOMP destination header value.
    pub fn parse(raw: &str) -> std::result::Result<Self, String> {
        if let Some(name) = raw.strip_prefix("/queue/") {
            if name.is_empty() {
                return Err("destination '/queue/' requires a non-empty queue name".to_owned());
            }
            return Ok(Self::Queue(name.to_owned()));
        }
        if let Some(name) = raw.strip_prefix("/amq/queue/") {
            if name.is_empty() {
                return Err("destination '/amq/queue/' requires a non-empty queue name".to_owned());
            }
            return Ok(Self::AmqQueue(name.to_owned()));
        }
        if let Some(rk) = raw.strip_prefix("/topic/") {
            return Ok(Self::Topic(rk.to_owned()));
        }
        if let Some(rest) = raw.strip_prefix("/exchange/") {
            let (exchange, routing_key) = match rest.split_once('/') {
                Some((ex, rk)) => (ex.to_owned(), rk.to_owned()),
                None => (rest.to_owned(), String::new()),
            };
            return Ok(Self::Exchange {
                exchange,
                routing_key,
            });
        }
        if let Some(name) = raw.strip_prefix("/temp-queue/") {
            if name.is_empty() {
                return Err(
                    "destination '/temp-queue/' requires a non-empty temp queue name".to_owned(),
                );
            }
            return Ok(Self::TempQueue(name.to_owned()));
        }
        if let Some(name) = raw.strip_prefix("/reply-queue/") {
            if name.is_empty() {
                return Err(
                    "destination '/reply-queue/' requires a non-empty queue name".to_owned(),
                );
            }
            return Ok(Self::ReplyQueue(name.to_owned()));
        }
        Err(format!(
            "unknown destination '{raw}'; expected /queue/, /amq/queue/, /topic/, /exchange/, /temp-queue/, or /reply-queue/"
        ))
    }
}

/// STOMP subscription acknowledgement mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckMode {
    Auto,
    Client,
    ClientIndividual,
}

impl AckMode {
    fn parse(s: &str) -> std::result::Result<Self, String> {
        match s {
            "auto" => Ok(Self::Auto),
            "client" => Ok(Self::Client),
            "client-individual" => Ok(Self::ClientIndividual),
            other => Err(format!(
                "invalid ack mode '{other}'; expected auto, client, or client-individual"
            )),
        }
    }

    const fn is_cumulative(self) -> bool {
        matches!(self, Self::Client)
    }
}

#[derive(Debug, Clone)]
struct SubscriptionEntry {
    id: String,
    channel_id: u16,
    consumer_tag: String,
    ack_mode: AckMode,
    /// Underlying broker queue name for this subscription.
    actual_queue: String,
    /// When set (e.g. `/temp-queue/{name}`), used as the `destination` header on delivered frames.
    logical_destination: Option<String>,
    /// Original `destination` header value (used by STOMP 1.0 `UNSUBSCRIBE` without `id`).
    raw_destination: String,
}

#[derive(Debug, Clone)]
struct TempQueueEntry {
    actual_queue: String,
    /// Auto-created subscription ID when the client used `reply-to:/temp-queue/{name}` before
    /// explicitly subscribing.
    auto_sub_id: Option<String>,
}

#[derive(Debug, Clone)]
struct PendingAck {
    channel_id: u16,
    delivery_tag: u64,
    subscription_id: String,
    message_id: String,
    ack_token: String,
    ack_mode: AckMode,
}

#[derive(Default)]
struct PendingAckStore {
    by_channel_tag: BTreeMap<(u16, u64), PendingAck>,
    by_token: HashMap<String, (u16, u64)>,
    by_sub_msg_id: HashMap<(String, String), (u16, u64)>,
    by_msg_id: HashMap<String, (u16, u64)>,
}

impl PendingAckStore {
    fn insert(&mut self, entry: PendingAck) {
        let key = (entry.channel_id, entry.delivery_tag);
        self.by_token.insert(entry.ack_token.clone(), key);
        self.by_sub_msg_id.insert(
            (entry.subscription_id.clone(), entry.message_id.clone()),
            key,
        );
        self.by_msg_id.insert(entry.message_id.clone(), key);
        self.by_channel_tag.insert(key, entry);
    }

    fn resolve(
        &self,
        version: StompVersion,
        frame: &StompFrame,
    ) -> std::result::Result<&PendingAck, String> {
        let key = if let Some(ack_id) = frame.header("id") {
            self.by_token
                .get(ack_id)
                .copied()
                .ok_or_else(|| format!("unknown ack id '{ack_id}'"))?
        } else if version == StompVersion::V1_2 {
            return Err("missing required 'id' header for STOMP 1.2 ACK/NACK".to_owned());
        } else {
            let msg_id = frame
                .header("message-id")
                .ok_or_else(|| "missing required 'message-id' header in ACK/NACK".to_owned())?;
            if let Some(sub_id) = frame.header("subscription") {
                self.by_sub_msg_id
                    .get(&(sub_id.to_owned(), msg_id.to_owned()))
                    .copied()
                    .ok_or_else(|| {
                        format!("unknown message-id '{msg_id}' for subscription '{sub_id}'")
                    })?
            } else if version == StompVersion::V1_1 {
                return Err(
                    "missing required 'subscription' header for STOMP 1.1 ACK/NACK".to_owned(),
                );
            } else {
                self.by_msg_id
                    .get(msg_id)
                    .copied()
                    .ok_or_else(|| format!("unknown message-id '{msg_id}'"))?
            }
        };

        self.by_channel_tag
            .get(&key)
            .ok_or_else(|| format!("delivery tag {} is no longer unacknowledged", key.1))
    }

    fn contains(&self, channel_id: u16, delivery_tag: u64) -> bool {
        self.by_channel_tag.contains_key(&(channel_id, delivery_tag))
    }

    fn remove(&mut self, channel_id: u16, delivery_tag: u64, multiple: bool) -> Vec<PendingAck> {
        let keys: Vec<(u16, u64)> = if multiple {
            self.by_channel_tag
                .range((channel_id, 0)..=(channel_id, delivery_tag))
                .map(|(&k, _)| k)
                .collect()
        } else if self.by_channel_tag.contains_key(&(channel_id, delivery_tag)) {
            vec![(channel_id, delivery_tag)]
        } else {
            Vec::new()
        };

        let mut removed = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.by_channel_tag.remove(&key) {
                self.by_token.remove(&entry.ack_token);
                self.by_sub_msg_id
                    .remove(&(entry.subscription_id.clone(), entry.message_id.clone()));
                if self.by_msg_id.get(&entry.message_id) == Some(&key) {
                    self.by_msg_id.remove(&entry.message_id);
                }
                removed.push(entry);
            }
        }
        removed
    }

    fn has_channel(&self, channel_id: u16) -> bool {
        self.by_channel_tag
            .range((channel_id, 0)..=(channel_id, u64::MAX))
            .next()
            .is_some()
    }
}

/// Optional explicit queue declaration headers supplied on a `SEND` frame.
#[derive(Debug, Clone, Default)]
struct SendQueueOverride {
    has_explicit_flags: bool,
    durable: bool,
    auto_delete: bool,
    exclusive: bool,
    arguments: FieldTable,
}

#[derive(Debug, Clone)]
struct PreparedSend {
    destination: StompDestination,
    properties: BasicProperties,
    reply_to_temp_queue: Option<String>,
    body: Bytes,
    queue_override: SendQueueOverride,
}

impl PreparedSend {
    fn estimated_bytes(&self) -> usize {
        let mut total = self.body.len();
        total = total.saturating_add(match &self.destination {
            StompDestination::Queue(s)
            | StompDestination::AmqQueue(s)
            | StompDestination::Topic(s)
            | StompDestination::TempQueue(s)
            | StompDestination::ReplyQueue(s) => s.len(),
            StompDestination::Exchange {
                exchange,
                routing_key,
            } => exchange.len().saturating_add(routing_key.len()),
        });
        if let Some(ref rq) = self.reply_to_temp_queue {
            total = total.saturating_add(rq.len());
        }
        total = total.saturating_add(estimated_properties_bytes(&self.properties));
        total = total.saturating_add(estimated_field_table_bytes(&self.queue_override.arguments));
        total
    }
}

fn estimated_field_table_bytes(table: &FieldTable) -> usize {
    table.iter().fold(0usize, |acc, (k, v)| {
        let vlen = match v {
            FieldValue::LongString(s) => s.len(),
            FieldValue::ByteArray(b) => b.len(),
            FieldValue::FieldTable(sub) => estimated_field_table_bytes(sub),
            _ => 8,
        };
        acc.saturating_add(k.len()).saturating_add(vlen)
    })
}

fn estimated_properties_bytes(props: &BasicProperties) -> usize {
    let mut total = 0usize;
    for s in [
        &props.content_type,
        &props.content_encoding,
        &props.correlation_id,
        &props.reply_to,
        &props.expiration,
        &props.message_id,
        &props.kind,
        &props.user_id,
        &props.app_id,
        &props.cluster_id,
    ]
    .into_iter()
    .flatten()
    {
        total = total.saturating_add(s.len());
    }
    if let Some(ref hdrs) = props.headers {
        total = total.saturating_add(estimated_field_table_bytes(hdrs));
    }
    total
}

#[derive(Debug, Clone)]
enum StompTxAction {
    Send(Box<PreparedSend>),
    Ack {
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
    },
    Nack {
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
        requeue: bool,
    },
}

/// Ensures `broker.close_connection(conn_id)` is always called on task exit, requeueing unacked
/// messages and deleting exclusive queues.
struct ConnectionGuard {
    broker: Arc<RabbitMqBroker>,
    conn_id: u64,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.broker.close_connection(self.conn_id);
    }
}

/// Protocol error raised while handling a client STOMP frame.
struct StompCommandError {
    summary: String,
    detail: String,
    receipt_id: Option<String>,
    extra_headers: Vec<(String, String)>,
}

impl StompCommandError {
    fn new(
        summary: impl Into<String>,
        detail: impl Into<String>,
        receipt_id: Option<String>,
    ) -> Self {
        Self {
            summary: summary.into(),
            detail: detail.into(),
            receipt_id,
            extra_headers: Vec::new(),
        }
    }

    fn into_frame(self) -> StompFrame {
        let mut frame = StompFrame::new(StompCommand::Error)
            .with_header("message", self.summary)
            .with_header("content-type", "text/plain");
        if let Some(rid) = self.receipt_id {
            frame.push_header("receipt-id", rid);
        }
        for (k, v) in self.extra_headers {
            frame.push_header(k, v);
        }
        frame.with_body(Bytes::from(self.detail))
    }
}

/// Per-connection STOMP session state.
struct StompSession {
    broker: Arc<RabbitMqBroker>,
    conn_id: u64,
    version: StompVersion,
    vhost: String,
    user: String,
    session_id: String,
    event_tx: mpsc::UnboundedSender<(u16, u64, ChannelEvent)>,
    next_channel_id: u16,
    in_use_channels: HashMap<u16, u64>,
    next_msg_seq: u64,
    subscriptions_by_id: HashMap<String, SubscriptionEntry>,
    subscriptions_by_channel: HashMap<u16, String>,
    cancelled_channels: HashMap<u16, AckMode>,
    temp_queues: HashMap<String, TempQueueEntry>,
    pending_acks: PendingAckStore,
    transactions: HashMap<String, Vec<StompTxAction>>,
    tx_buffered_bytes: usize,
}

impl StompSession {
    fn new(
        broker: Arc<RabbitMqBroker>,
        conn_id: u64,
        version: StompVersion,
        vhost: String,
        user: String,
        session_id: String,
        control_events: (mpsc::UnboundedSender<(u16, u64, ChannelEvent)>, u64),
    ) -> Self {
        let (event_tx, control_generation) = control_events;
        let mut in_use_channels = HashMap::new();
        in_use_channels.insert(CONTROL_CHANNEL_ID, control_generation);
        Self {
            broker,
            conn_id,
            version,
            vhost,
            user,
            session_id,
            event_tx,
            next_channel_id: CONTROL_CHANNEL_ID + 1,
            in_use_channels,
            next_msg_seq: 1,
            subscriptions_by_id: HashMap::new(),
            subscriptions_by_channel: HashMap::new(),
            cancelled_channels: HashMap::new(),
            temp_queues: HashMap::new(),
            pending_acks: PendingAckStore::default(),
            transactions: HashMap::new(),
            tx_buffered_bytes: 0,
        }
    }

    fn alloc_channel(&mut self) -> std::result::Result<u16, String> {
        for _ in 0..(u16::MAX as usize) {
            let candidate = self.next_channel_id;
            self.next_channel_id = if self.next_channel_id == u16::MAX {
                CONTROL_CHANNEL_ID + 1
            } else {
                self.next_channel_id + 1
            };
            if !self.in_use_channels.contains_key(&candidate) {
                match self
                    .broker
                    .open_channel(self.conn_id, candidate, self.event_tx.clone())
                {
                    Ok(generation) => {
                        self.in_use_channels.insert(candidate, generation);
                        return Ok(candidate);
                    }
                    Err(err) => {
                        return Err(err.text);
                    }
                }
            }
        }
        Err("exhausted available broker channels on STOMP connection".to_owned())
    }

    fn release_channel(&mut self, channel_id: u16) {
        self.broker.close_channel(self.conn_id, channel_id);
        self.in_use_channels.remove(&channel_id);
        self.cancelled_channels.remove(&channel_id);
    }

    fn maybe_reclaim_cancelled_channel(&mut self, channel_id: u16) {
        if self.cancelled_channels.contains_key(&channel_id)
            && !self.pending_acks.has_channel(channel_id)
        {
            self.release_channel(channel_id);
        }
    }

    fn ensure_temp_queue(&mut self, name: &str) -> RmqResult<String> {
        if let Some(existing) = self.temp_queues.get(name)
            && self
                .broker
                .get_queue_stats(&self.vhost, &existing.actual_queue)
                .is_some()
        {
            return Ok(existing.actual_queue.clone());
        }
        // If a previous temp queue was externally deleted before ConsumerCancelled drained,
        // clean up stale subscriptions pointing at that dead queue name before recreating.
        if let Some(stale) = self.temp_queues.remove(name) {
            let dead_subs: Vec<String> = self
                .subscriptions_by_id
                .iter()
                .filter(|(_, s)| s.actual_queue == stale.actual_queue)
                .map(|(id, _)| id.clone())
                .collect();
            for dead_id in dead_subs {
                if let Some(old_sub) = self.subscriptions_by_id.remove(&dead_id) {
                    self.subscriptions_by_channel.remove(&old_sub.channel_id);
                    if self.pending_acks.has_channel(old_sub.channel_id) {
                        self.cancelled_channels
                            .insert(old_sub.channel_id, old_sub.ack_mode);
                    } else {
                        self.release_channel(old_sub.channel_id);
                    }
                }
            }
        }
        let decl = self.broker.declare_queue(
            Some(self.conn_id),
            Some(&self.user),
            &self.vhost,
            "",
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: true,
                auto_delete: true,
                arguments: FieldTable::new(),
            },
        )?;
        self.temp_queues.insert(
            name.to_owned(),
            TempQueueEntry {
                actual_queue: decl.queue.clone(),
                auto_sub_id: None,
            },
        );
        Ok(decl.queue)
    }

    fn ensure_temp_queue_auto_subscribed(&mut self, name: &str) -> std::result::Result<String, String> {
        let actual_queue = self.ensure_temp_queue(name).map_err(|e| e.text)?;

        // Skip auto-subscribe only if an active subscription already consumes `actual_queue`.
        let logical = format!("/temp-queue/{name}");
        let already_subscribed = self
            .temp_queues
            .get(name)
            .is_some_and(|t| t.auto_sub_id.is_some())
            || self
                .subscriptions_by_id
                .values()
                .any(|s| s.actual_queue == actual_queue);

        if !already_subscribed {
            // Generate a unique auto-subscription ID so it never collides with user-chosen `id:` headers.
            let sub_id = format!("stomp-temp-sub-{}", Uuid::new_v4().simple());
            let ch_id = self.alloc_channel()?;
            let ctag = match self.broker.basic_consume(
                self.conn_id,
                ch_id,
                ConsumeOptions {
                    queue: actual_queue.clone(),
                    consumer_tag: format!("stomp-temp-{}", Uuid::new_v4().simple()),
                    no_local: false,
                    no_ack: true,
                    exclusive: false,
                    arguments: FieldTable::new(),
                },
            ) {
                Ok(tag) => tag,
                Err(err) => {
                    self.release_channel(ch_id);
                    return Err(err.text);
                }
            };

            self.subscriptions_by_id.insert(
                sub_id.clone(),
                SubscriptionEntry {
                    id: sub_id.clone(),
                    channel_id: ch_id,
                    consumer_tag: ctag,
                    ack_mode: AckMode::Auto,
                    actual_queue: actual_queue.clone(),
                    logical_destination: Some(logical.clone()),
                    raw_destination: logical,
                },
            );
            self.subscriptions_by_channel.insert(ch_id, sub_id.clone());
            if let Some(entry) = self.temp_queues.get_mut(name) {
                entry.auto_sub_id = Some(sub_id);
            }
        }

        Ok(actual_queue)
    }

    fn prepare_send(&self, frame: &StompFrame) -> std::result::Result<PreparedSend, String> {
        let raw_dest = frame
            .header("destination")
            .ok_or_else(|| "missing required 'destination' header in SEND".to_owned())?;
        let destination = StompDestination::parse(raw_dest)?;

        let mut props = BasicProperties::default();
        let mut reply_to_temp_queue: Option<String> = None;
        let mut custom_headers = FieldTable::new();
        let mut queue_args = FieldTable::new();
        let is_queue_dest = matches!(destination, StompDestination::Queue(_));
        let mut seen_keys: HashSet<&str> = HashSet::new();

        let mut explicit_durable: Option<bool> = None;
        let mut explicit_auto_delete: Option<bool> = None;
        let mut explicit_exclusive: Option<bool> = None;

        for (k, v) in &frame.headers {
            // STOMP 1.1/1.2: only the first occurrence of repeated headers is used.
            if !seen_keys.insert(k.as_str()) {
                continue;
            }
            if is_queue_dest && try_parse_queue_argument(k, v, &mut queue_args)? {
                continue;
            }
            match k.as_str() {
                "destination" | "content-length" | "receipt" | "transaction" => {}
                "durable" => {
                    explicit_durable = Some(parse_bool_header("durable", v)?);
                }
                "auto-delete" => {
                    explicit_auto_delete = Some(parse_bool_header("auto-delete", v)?);
                }
                "exclusive" => {
                    explicit_exclusive = Some(parse_bool_header("exclusive", v)?);
                }
                "content-type" => {
                    props.content_type = Some(v.clone());
                }
                "content-encoding" => {
                    props.content_encoding = Some(v.clone());
                }
                "correlation-id" => {
                    props.correlation_id = Some(v.clone());
                }
                "reply-to" => {
                    if let Some(temp_name) = v.strip_prefix("/temp-queue/") {
                        if temp_name.is_empty() {
                            return Err(
                                "reply-to '/temp-queue/' requires a non-empty queue name".to_owned()
                            );
                        }
                        // Defer queue creation & auto-subscription until execute_send so invalid
                        // or aborted transactions never leave broker side effects behind.
                        reply_to_temp_queue = Some(temp_name.to_owned());
                    } else {
                        props.reply_to = Some(v.clone());
                    }
                }
                "persistent" => {
                    let is_persistent = match v.to_ascii_lowercase().as_str() {
                        "true" | "2" => true,
                        "false" | "1" => false,
                        _ => {
                            return Err(format!(
                                "invalid persistent header '{v}'; expected true or false"
                            ));
                        }
                    };
                    props.delivery_mode = Some(if is_persistent { 2 } else { 1 });
                }
                "delivery-mode" => {
                    if props.delivery_mode.is_none() {
                        let dm = v
                            .parse::<u8>()
                            .map_err(|_| format!("invalid delivery-mode header '{v}'"))?;
                        if dm != 1 && dm != 2 {
                            return Err(format!(
                                "invalid delivery-mode header '{v}'; expected 1 or 2"
                            ));
                        }
                        props.delivery_mode = Some(dm);
                    }
                }
                "priority" => {
                    let prio = v
                        .parse::<u8>()
                        .map_err(|_| format!("invalid priority header '{v}'; expected 0..=255"))?;
                    props.priority = Some(prio);
                }
                "expiration" => {
                    props.expiration = Some(v.clone());
                }
                "amqp-message-id" | "message-id" => {
                    props.message_id = Some(v.clone());
                }
                "timestamp" => {
                    let ts = v
                        .parse::<u64>()
                        .map_err(|_| format!("invalid timestamp header '{v}'"))?;
                    props.timestamp = Some(ts);
                }
                "type" => {
                    props.kind = Some(v.clone());
                }
                "user-id" => {
                    props.user_id = Some(v.clone());
                }
                "app-id" => {
                    props.app_id = Some(v.clone());
                }
                "cluster-id" => {
                    props.cluster_id = Some(v.clone());
                }
                _ => {
                    custom_headers.insert(k.clone(), FieldValue::LongString(v.clone()));
                }
            }
        }

        if !custom_headers.is_empty() {
            props.headers = Some(custom_headers);
        }

        let has_explicit_flags = explicit_durable.is_some()
            || explicit_auto_delete.is_some()
            || explicit_exclusive.is_some()
            || !queue_args.is_empty();
        let queue_override = SendQueueOverride {
            has_explicit_flags,
            durable: explicit_durable.unwrap_or(true),
            auto_delete: explicit_auto_delete.unwrap_or(false),
            exclusive: explicit_exclusive.unwrap_or(false),
            arguments: queue_args,
        };

        Ok(PreparedSend {
            destination,
            properties: props,
            reply_to_temp_queue,
            body: frame.body.clone(),
            queue_override,
        })
    }

    async fn execute_send(&mut self, mut prepared: PreparedSend) -> std::result::Result<(), String> {
        if let Some(temp_name) = prepared.reply_to_temp_queue.take() {
            let actual_q = self.ensure_temp_queue_auto_subscribed(&temp_name)?;
            prepared.properties.reply_to = Some(actual_q);
        }
        let (exchange, routing_key) = match &prepared.destination {
            StompDestination::Queue(name) => {
                if prepared.queue_override.has_explicit_flags {
                    self.broker
                        .declare_queue(
                            Some(self.conn_id),
                            Some(&self.user),
                            &self.vhost,
                            name,
                            QueueDeclareOptions {
                                passive: false,
                                durable: prepared.queue_override.durable,
                                exclusive: prepared.queue_override.exclusive,
                                auto_delete: prepared.queue_override.auto_delete,
                                arguments: prepared.queue_override.arguments.clone(),
                            },
                        )
                        .map_err(|e| e.text)?;
                } else {
                    match self.broker.declare_queue(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        name,
                        QueueDeclareOptions {
                            passive: true,
                            ..Default::default()
                        },
                    ) {
                        Ok(_) => {}
                        Err(err) if err.code == reply_code::NOT_FOUND => {
                            self.broker
                                .declare_queue(
                                    Some(self.conn_id),
                                    Some(&self.user),
                                    &self.vhost,
                                    name,
                                    QueueDeclareOptions {
                                        passive: false,
                                        durable: true,
                                        exclusive: false,
                                        auto_delete: false,
                                        arguments: FieldTable::new(),
                                    },
                                )
                                .map_err(|e| e.text)?;
                        }
                        Err(err) => return Err(err.text),
                    }
                }
                (String::new(), name.clone())
            }
            StompDestination::AmqQueue(name) => {
                // Must use existing queue without auto-declaring.
                self.broker
                    .declare_queue(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        name,
                        QueueDeclareOptions {
                            passive: true,
                            ..Default::default()
                        },
                    )
                    .map_err(|e| e.text)?;
                (String::new(), name.clone())
            }
            StompDestination::Topic(rk) => ("amq.topic".to_owned(), rk.clone()),
            StompDestination::Exchange {
                exchange,
                routing_key,
            } => (exchange.clone(), routing_key.clone()),
            StompDestination::TempQueue(name) => {
                let actual = self.ensure_temp_queue(name).map_err(|e| e.text)?;
                (String::new(), actual)
            }
            StompDestination::ReplyQueue(actual) => (String::new(), actual.clone()),
        };

        let req = PublishRequest {
            exchange,
            routing_key,
            mandatory: false,
            immediate: false,
            properties: prepared.properties,
            body: prepared.body,
        };
        self.broker
            .basic_publish(self.conn_id, CONTROL_CHANNEL_ID, req)
            .await
            .map_err(|e| e.text)?;
        Ok(())
    }

    fn validate_send_destination(
        &self,
        prepared: &PreparedSend,
        simulated_queues: &mut HashMap<String, (bool, bool, bool, FieldTable)>,
    ) -> std::result::Result<(), String> {
        if let Some(temp_name) = prepared.reply_to_temp_queue.as_deref() {
            let has_live_temp = self.temp_queues.get(temp_name).is_some_and(|e| {
                self.broker
                    .get_queue_stats(&self.vhost, &e.actual_queue)
                    .is_some()
            });
            if !has_live_temp {
                self.broker
                    .check_connection_permission(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        TEMP_QUEUE_PERM_SAMPLE,
                        PermissionKind::Configure,
                        (50, 10),
                    )
                    .map_err(|e| e.text)?;
                self.broker
                    .check_connection_permission(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        TEMP_QUEUE_PERM_SAMPLE,
                        PermissionKind::Read,
                        (60, 20),
                    )
                    .map_err(|e| e.text)?;
            }
        }
        match &prepared.destination {
            StompDestination::Queue(name) => {
                if let Some((sim_durable, sim_exclusive, sim_auto_delete, sim_args)) =
                    simulated_queues.get(name)
                {
                    if prepared.queue_override.has_explicit_flags
                        && (prepared.queue_override.durable != *sim_durable
                            || prepared.queue_override.exclusive != *sim_exclusive
                            || prepared.queue_override.auto_delete != *sim_auto_delete
                            || prepared.queue_override.arguments != *sim_args)
                    {
                        return Err(format!(
                            "PRECONDITION_FAILED - inequivalent queue declaration for '{name}' within transaction"
                        ));
                    }
                    return self
                        .broker
                        .validate_channel_publish(
                            self.conn_id,
                            CONTROL_CHANNEL_ID,
                            "",
                            name,
                            &prepared.properties,
                        )
                        .map_err(|e| e.text);
                }
                let exists = self.broker.get_queue_stats(&self.vhost, name).is_some();
                let decl_opts = if prepared.queue_override.has_explicit_flags {
                    QueueDeclareOptions {
                        passive: false,
                        durable: prepared.queue_override.durable,
                        exclusive: prepared.queue_override.exclusive,
                        auto_delete: prepared.queue_override.auto_delete,
                        arguments: prepared.queue_override.arguments.clone(),
                    }
                } else if exists {
                    QueueDeclareOptions {
                        passive: true,
                        ..Default::default()
                    }
                } else {
                    QueueDeclareOptions {
                        passive: false,
                        durable: true,
                        exclusive: false,
                        auto_delete: false,
                        arguments: FieldTable::new(),
                    }
                };
                self.broker
                    .validate_queue_declare(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        name,
                        &decl_opts,
                    )
                    .map_err(|e| e.text)?;
                if !exists {
                    simulated_queues.insert(
                        name.clone(),
                        (
                            decl_opts.durable,
                            decl_opts.exclusive,
                            decl_opts.auto_delete,
                            decl_opts.arguments,
                        ),
                    );
                }
                self.broker
                    .validate_channel_publish(
                        self.conn_id,
                        CONTROL_CHANNEL_ID,
                        "",
                        name,
                        &prepared.properties,
                    )
                    .map_err(|e| e.text)
            }
            StompDestination::AmqQueue(name) => {
                if !simulated_queues.contains_key(name) {
                    self.broker
                        .declare_queue(
                            Some(self.conn_id),
                            Some(&self.user),
                            &self.vhost,
                            name,
                            QueueDeclareOptions {
                                passive: true,
                                ..Default::default()
                            },
                        )
                        .map_err(|e| e.text)?;
                }
                self.broker
                    .validate_channel_publish(
                        self.conn_id,
                        CONTROL_CHANNEL_ID,
                        "",
                        name,
                        &prepared.properties,
                    )
                    .map_err(|e| e.text)
            }
            StompDestination::Topic(rk) => self
                .broker
                .validate_channel_publish(
                    self.conn_id,
                    CONTROL_CHANNEL_ID,
                    "amq.topic",
                    rk,
                    &prepared.properties,
                )
                .map_err(|e| e.text),
            StompDestination::Exchange {
                exchange,
                routing_key,
            } => self
                .broker
                .validate_channel_publish(
                    self.conn_id,
                    CONTROL_CHANNEL_ID,
                    exchange,
                    routing_key,
                    &prepared.properties,
                )
                .map_err(|e| e.text),
            StompDestination::TempQueue(name) => {
                if let Some(existing) = self.temp_queues.get(name)
                    && self
                        .broker
                        .get_queue_stats(&self.vhost, &existing.actual_queue)
                        .is_some()
                {
                    self.broker
                        .validate_channel_publish(
                            self.conn_id,
                            CONTROL_CHANNEL_ID,
                            "",
                            &existing.actual_queue,
                            &prepared.properties,
                        )
                        .map_err(|e| e.text)
                } else {
                    self.broker
                        .check_connection_permission(
                            Some(self.conn_id),
                            Some(&self.user),
                            &self.vhost,
                            TEMP_QUEUE_PERM_SAMPLE,
                            PermissionKind::Configure,
                            (50, 10),
                        )
                        .map_err(|e| e.text)?;
                    self.broker
                        .validate_channel_publish(
                            self.conn_id,
                            CONTROL_CHANNEL_ID,
                            "",
                            TEMP_QUEUE_PERM_SAMPLE,
                            &prepared.properties,
                        )
                        .map_err(|e| e.text)
                }
            }
            StompDestination::ReplyQueue(actual) => self
                .broker
                .validate_channel_publish(
                    self.conn_id,
                    CONTROL_CHANNEL_ID,
                    "",
                    actual,
                    &prepared.properties,
                )
                .map_err(|e| e.text),
        }
    }

    async fn handle_send(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let prepared = self.prepare_send(frame)?;
        if let Some(tx_id) = frame.header("transaction") {
            let entry_bytes = prepared.estimated_bytes();
            if self.tx_buffered_bytes.saturating_add(entry_bytes) > MAX_STOMP_TX_BYTES {
                return Err("transaction buffer byte limit exceeded".to_owned());
            }
            let Some(actions) = self.transactions.get_mut(tx_id) else {
                return Err(format!("unknown transaction '{tx_id}'"));
            };
            if actions.len() >= MAX_STOMP_TX_ACTIONS {
                return Err(format!("transaction '{tx_id}' action limit exceeded"));
            }
            self.tx_buffered_bytes = self.tx_buffered_bytes.saturating_add(entry_bytes);
            actions.push(StompTxAction::Send(Box::new(prepared)));
            return Ok(());
        }
        self.execute_send(prepared).await
    }

    fn handle_subscribe(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let raw_dest = frame
            .header("destination")
            .ok_or_else(|| "missing required 'destination' header in SUBSCRIBE".to_owned())?;
        let destination = StompDestination::parse(raw_dest)?;

        let sub_id = match frame.header("id") {
            Some(id) if !id.is_empty() => id.to_owned(),
            Some(_) => return Err("empty 'id' header in SUBSCRIBE".to_owned()),
            None => {
                if self.version == StompVersion::V1_0 {
                    raw_dest.to_owned()
                } else {
                    return Err("missing required 'id' header in SUBSCRIBE".to_owned());
                }
            }
        };

        if self.subscriptions_by_id.contains_key(&sub_id) {
            return Err(format!("subscription id '{sub_id}' already exists"));
        }

        let ack_mode = match frame.header("ack") {
            Some(v) => AckMode::parse(v)?,
            None => AckMode::Auto,
        };

        let prefetch_count = match frame.header("prefetch-count") {
            Some(v) => Some(
                v.parse::<u16>()
                    .map_err(|_| format!("invalid prefetch-count '{v}'; expected 0..=65535"))?,
            ),
            None => None,
        };

        let explicit_durable = frame
            .header("durable")
            .map(|v| parse_bool_header("durable", v))
            .transpose()?;
        let explicit_auto_delete = frame
            .header("auto-delete")
            .map(|v| parse_bool_header("auto-delete", v))
            .transpose()?;
        let explicit_exclusive = frame
            .header("exclusive")
            .map(|v| parse_bool_header("exclusive", v))
            .transpose()?;

        let (queue_args, consumer_args) = extract_subscribe_arguments(frame)?;
        let has_explicit_queue_opts = explicit_durable.is_some()
            || explicit_auto_delete.is_some()
            || explicit_exclusive.is_some()
            || !queue_args.is_empty();

        let mut newly_created_sub_queue = false;
        let mut temp_auto_sub_to_replace: Option<(String, String)> = None;
        let (target_queue, logical_destination, consume_exclusive) = match destination {
            StompDestination::Queue(name) => {
                if has_explicit_queue_opts {
                    self.broker
                        .declare_queue(
                            Some(self.conn_id),
                            Some(&self.user),
                            &self.vhost,
                            &name,
                            QueueDeclareOptions {
                                passive: false,
                                durable: explicit_durable.unwrap_or(true),
                                exclusive: explicit_exclusive.unwrap_or(false),
                                auto_delete: explicit_auto_delete.unwrap_or(false),
                                arguments: queue_args,
                            },
                        )
                        .map_err(|e| e.text)?;
                } else {
                    match self.broker.declare_queue(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        &name,
                        QueueDeclareOptions {
                            passive: true,
                            ..Default::default()
                        },
                    ) {
                        Ok(_) => {}
                        Err(err) if err.code == reply_code::NOT_FOUND => {
                            self.broker
                                .declare_queue(
                                    Some(self.conn_id),
                                    Some(&self.user),
                                    &self.vhost,
                                    &name,
                                    QueueDeclareOptions {
                                        passive: false,
                                        durable: true,
                                        exclusive: false,
                                        auto_delete: false,
                                        arguments: FieldTable::new(),
                                    },
                                )
                                .map_err(|e| e.text)?;
                        }
                        Err(err) => return Err(err.text),
                    }
                }
                (name, None, false)
            }
            StompDestination::AmqQueue(name) => {
                // Verify queue exists without auto-declaring.
                self.broker
                    .declare_queue(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        &name,
                        QueueDeclareOptions {
                            passive: true,
                            ..Default::default()
                        },
                    )
                    .map_err(|e| e.text)?;
                (name, None, explicit_exclusive.unwrap_or(false))
            }
            StompDestination::Topic(routing_key) => {
                let (qname, created) = self.declare_and_bind_subscription_queue(
                    "amq.topic",
                    &routing_key,
                    &sub_id,
                    frame,
                    frame.header("x-queue-name"),
                    explicit_durable,
                    explicit_auto_delete,
                    explicit_exclusive,
                    queue_args,
                )?;
                newly_created_sub_queue = created;
                (qname, None, false)
            }
            StompDestination::Exchange {
                exchange,
                routing_key,
            } => {
                let (qname, created) = self.declare_and_bind_subscription_queue(
                    &exchange,
                    &routing_key,
                    &sub_id,
                    frame,
                    frame.header("x-queue-name"),
                    explicit_durable,
                    explicit_auto_delete,
                    explicit_exclusive,
                    queue_args,
                )?;
                newly_created_sub_queue = created;
                (qname, None, false)
            }
            StompDestination::TempQueue(name) => {
                let actual = self.ensure_temp_queue(&name).map_err(|e| e.text)?;
                // Defer cancelling the implicit auto-subscription until AFTER basic_consume
                // attaches the new consumer so the auto_delete temp queue never hits 0 consumers.
                if let Some(auto_id) = self
                    .temp_queues
                    .get(&name)
                    .and_then(|t| t.auto_sub_id.clone())
                {
                    temp_auto_sub_to_replace = Some((name.clone(), auto_id));
                }
                (actual, Some(format!("/temp-queue/{name}")), false)
            }
            StompDestination::ReplyQueue(name) => {
                return Err(format!(
                    "cannot subscribe directly to '/reply-queue/{name}'; use '/temp-queue/<name>'"
                ));
            }
        };

        let ch_id = match self.alloc_channel() {
            Ok(id) => id,
            Err(err) => {
                if newly_created_sub_queue {
                    let _ = self.broker.delete_queue(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        &target_queue,
                        true,
                        true,
                        false,
                    );
                }
                return Err(err);
            }
        };
        if let Some(prefetch) = prefetch_count
            && let Err(err) = self.broker.set_qos(self.conn_id, ch_id, 0, prefetch, false)
        {
            self.release_channel(ch_id);
            if newly_created_sub_queue {
                let _ = self.broker.delete_queue(
                    Some(self.conn_id),
                    Some(&self.user),
                    &self.vhost,
                    &target_queue,
                    true,
                    true,
                    false,
                );
            }
            return Err(err.text);
        }

        let consumer_tag = format!("stomp-{}-{}", ch_id, Uuid::new_v4().simple());
        let registered_tag = match self.broker.basic_consume(
            self.conn_id,
            ch_id,
            ConsumeOptions {
                queue: target_queue.clone(),
                consumer_tag,
                no_local: false,
                no_ack: matches!(ack_mode, AckMode::Auto),
                exclusive: consume_exclusive,
                arguments: consumer_args,
            },
        ) {
            Ok(tag) => tag,
            Err(err) => {
                self.release_channel(ch_id);
                if newly_created_sub_queue {
                    let _ = self.broker.delete_queue(
                        Some(self.conn_id),
                        Some(&self.user),
                        &self.vhost,
                        &target_queue,
                        true,
                        true,
                        false,
                    );
                }
                return Err(err.text);
            }
        };

        // Now that the explicit consumer is attached, safely cancel any replaced auto-consumer.
        if let Some((temp_name, auto_id)) = temp_auto_sub_to_replace {
            if let Some(t) = self.temp_queues.get_mut(&temp_name)
                && t.auto_sub_id.as_deref() == Some(auto_id.as_str())
            {
                t.auto_sub_id = None;
            }
            if let Some(old_sub) = self.subscriptions_by_id.remove(&auto_id) {
                self.subscriptions_by_channel.remove(&old_sub.channel_id);
                let _ = self.broker.basic_cancel(
                    self.conn_id,
                    old_sub.channel_id,
                    &old_sub.consumer_tag,
                );
                self.release_channel(old_sub.channel_id);
            }
        }

        self.subscriptions_by_id.insert(
            sub_id.clone(),
            SubscriptionEntry {
                id: sub_id.clone(),
                channel_id: ch_id,
                consumer_tag: registered_tag,
                ack_mode,
                actual_queue: target_queue,
                logical_destination,
                raw_destination: raw_dest.to_owned(),
            },
        );
        self.subscriptions_by_channel.insert(ch_id, sub_id);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn declare_and_bind_subscription_queue(
        &self,
        exchange: &str,
        routing_key: &str,
        sub_id: &str,
        frame: &StompFrame,
        explicit_queue_name: Option<&str>,
        explicit_durable: Option<bool>,
        explicit_auto_delete: Option<bool>,
        explicit_exclusive: Option<bool>,
        queue_args: FieldTable,
    ) -> std::result::Result<(String, bool), String> {
        let durable = explicit_durable.unwrap_or(false);
        let auto_delete = explicit_auto_delete.unwrap_or(!durable);
        let exclusive = explicit_exclusive.unwrap_or(!durable);

        let queue_name = if let Some(name) = explicit_queue_name.filter(|s| !s.is_empty()) {
            name.to_owned()
        } else if durable && !auto_delete {
            durable_subscription_queue_name(exchange, routing_key, sub_id)
        } else {
            String::new()
        };

        let binding_args = if self
            .broker
            .get_exchange(&self.vhost, exchange)
            .is_some_and(|ex| ex.exchange_type == ExchangeType::Headers)
        {
            extract_headers_binding_arguments(frame)
        } else {
            FieldTable::new()
        };

        let existed_before = !queue_name.is_empty()
            && self
                .broker
                .get_queue_stats(&self.vhost, &queue_name)
                .is_some();

        let decl = self
            .broker
            .declare_queue(
                Some(self.conn_id),
                Some(&self.user),
                &self.vhost,
                &queue_name,
                QueueDeclareOptions {
                    passive: false,
                    durable,
                    exclusive,
                    auto_delete,
                    arguments: queue_args,
                },
            )
            .map_err(|e| e.text)?;

        if let Err(err) = self.broker.bind_queue(
            Some(self.conn_id),
            Some(&self.user),
            &self.vhost,
            &decl.queue,
            exchange,
            routing_key,
            binding_args,
        ) {
            if !existed_before {
                let _ = self.broker.delete_queue(
                    Some(self.conn_id),
                    Some(&self.user),
                    &self.vhost,
                    &decl.queue,
                    true,
                    true,
                    false,
                );
            }
            return Err(err.text);
        }

        Ok((decl.queue, !existed_before))
    }

    fn handle_unsubscribe(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let sub_id = if let Some(id) = frame.header("id") {
            id.to_owned()
        } else if self.version == StompVersion::V1_0 {
            let dest = frame.header("destination").ok_or_else(|| {
                "missing 'id' or 'destination' header in UNSUBSCRIBE".to_owned()
            })?;
            self.subscriptions_by_id
                .values()
                .find(|s| s.raw_destination == dest)
                .map(|s| s.id.clone())
                .ok_or_else(|| format!("no subscription found for destination '{dest}'"))?
        } else {
            return Err("missing required 'id' header in UNSUBSCRIBE".to_owned());
        };

        let Some(sub) = self.subscriptions_by_id.remove(&sub_id) else {
            return Err(format!("no active subscription with id '{sub_id}'"));
        };
        self.subscriptions_by_channel.remove(&sub.channel_id);
        for temp in self.temp_queues.values_mut() {
            if temp.auto_sub_id.as_deref() == Some(sub_id.as_str()) {
                temp.auto_sub_id = None;
            }
        }

        self.broker
            .basic_cancel(self.conn_id, sub.channel_id, &sub.consumer_tag)
            .map_err(|e| e.text)?;

        if self.pending_acks.has_channel(sub.channel_id) {
            self.cancelled_channels.insert(sub.channel_id, sub.ack_mode);
        } else {
            self.release_channel(sub.channel_id);
        }
        Ok(())
    }

    fn handle_ack(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let entry = self.pending_acks.resolve(self.version, frame)?.clone();
        let multiple = entry.ack_mode.is_cumulative();

        if let Some(tx_id) = frame.header("transaction") {
            let Some(actions) = self.transactions.get_mut(tx_id) else {
                return Err(format!("unknown transaction '{tx_id}'"));
            };
            if actions.len() >= MAX_STOMP_TX_ACTIONS {
                return Err(format!("transaction '{tx_id}' action limit exceeded"));
            }
            actions.push(StompTxAction::Ack {
                channel_id: entry.channel_id,
                delivery_tag: entry.delivery_tag,
                multiple,
            });
            return Ok(());
        }

        self.apply_ack(entry.channel_id, entry.delivery_tag, multiple)
    }

    fn apply_ack(
        &mut self,
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
    ) -> std::result::Result<(), String> {
        self.broker
            .basic_ack(self.conn_id, channel_id, delivery_tag, multiple)
            .map_err(|e| e.text)?;
        self.pending_acks.remove(channel_id, delivery_tag, multiple);
        self.maybe_reclaim_cancelled_channel(channel_id);
        Ok(())
    }

    async fn handle_nack(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let entry = self.pending_acks.resolve(self.version, frame)?.clone();
        let multiple = entry.ack_mode.is_cumulative();
        let requeue = match frame.header("requeue") {
            Some(v) => parse_bool_header("requeue", v)?,
            None => true,
        };

        if let Some(tx_id) = frame.header("transaction") {
            let Some(actions) = self.transactions.get_mut(tx_id) else {
                return Err(format!("unknown transaction '{tx_id}'"));
            };
            if actions.len() >= MAX_STOMP_TX_ACTIONS {
                return Err(format!("transaction '{tx_id}' action limit exceeded"));
            }
            actions.push(StompTxAction::Nack {
                channel_id: entry.channel_id,
                delivery_tag: entry.delivery_tag,
                multiple,
                requeue,
            });
            return Ok(());
        }

        self.apply_nack(entry.channel_id, entry.delivery_tag, multiple, requeue)
            .await
    }

    async fn apply_nack(
        &mut self,
        channel_id: u16,
        delivery_tag: u64,
        multiple: bool,
        requeue: bool,
    ) -> std::result::Result<(), String> {
        self.broker
            .basic_nack(self.conn_id, channel_id, delivery_tag, multiple, requeue)
            .await
            .map_err(|e| e.text)?;
        self.pending_acks.remove(channel_id, delivery_tag, multiple);
        self.maybe_reclaim_cancelled_channel(channel_id);
        Ok(())
    }

    fn handle_begin(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let tx_id = frame
            .header("transaction")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing required 'transaction' header in BEGIN".to_owned())?;
        if self.transactions.contains_key(tx_id) {
            return Err(format!("transaction '{tx_id}' already exists"));
        }
        if self.transactions.len() >= MAX_STOMP_TRANSACTIONS {
            return Err(format!(
                "maximum concurrent transactions ({MAX_STOMP_TRANSACTIONS}) exceeded"
            ));
        }
        self.transactions.insert(tx_id.to_owned(), Vec::new());
        Ok(())
    }

    async fn handle_commit(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let tx_id = frame
            .header("transaction")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing required 'transaction' header in COMMIT".to_owned())?;
        let Some(actions) = self.transactions.remove(tx_id) else {
            return Err(format!("unknown transaction '{tx_id}'"));
        };
        let tx_bytes: usize = actions
            .iter()
            .map(|a| match a {
                StompTxAction::Send(p) => p.estimated_bytes(),
                _ => 0,
            })
            .sum();
        self.tx_buffered_bytes = self.tx_buffered_bytes.saturating_sub(tx_bytes);

        // Pre-validate all buffered actions so failures are caught before mutating broker state.
        let mut simulated_resolved: HashSet<(u16, u64)> = HashSet::new();
        let mut simulated_queues: HashMap<String, (bool, bool, bool, FieldTable)> = HashMap::new();
        for action in &actions {
            match action {
                StompTxAction::Send(prepared) => {
                    self.validate_send_destination(prepared, &mut simulated_queues)?;
                }
                StompTxAction::Ack {
                    channel_id,
                    delivery_tag,
                    multiple,
                }
                | StompTxAction::Nack {
                    channel_id,
                    delivery_tag,
                    multiple,
                    ..
                } => {
                    if !self.pending_acks.contains(*channel_id, *delivery_tag)
                        || simulated_resolved.contains(&(*channel_id, *delivery_tag))
                    {
                        return Err(format!(
                            "delivery tag {delivery_tag} on channel {channel_id} is no longer unacknowledged"
                        ));
                    }
                    if *multiple {
                        for (&(ch, tag), _) in self
                            .pending_acks
                            .by_channel_tag
                            .range((*channel_id, 0)..=(*channel_id, *delivery_tag))
                        {
                            simulated_resolved.insert((ch, tag));
                        }
                    } else {
                        simulated_resolved.insert((*channel_id, *delivery_tag));
                    }
                }
            }
        }

        for action in actions {
            match action {
                StompTxAction::Send(prepared) => {
                    self.execute_send(*prepared).await?;
                }
                StompTxAction::Ack {
                    channel_id,
                    delivery_tag,
                    multiple,
                } => {
                    self.apply_ack(channel_id, delivery_tag, multiple)?;
                }
                StompTxAction::Nack {
                    channel_id,
                    delivery_tag,
                    multiple,
                    requeue,
                } => {
                    self.apply_nack(channel_id, delivery_tag, multiple, requeue)
                        .await?;
                }
            }
        }
        Ok(())
    }

    fn handle_abort(&mut self, frame: &StompFrame) -> std::result::Result<(), String> {
        let tx_id = frame
            .header("transaction")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing required 'transaction' header in ABORT".to_owned())?;
        let Some(actions) = self.transactions.remove(tx_id) else {
            return Err(format!("unknown transaction '{tx_id}'"));
        };
        let tx_bytes: usize = actions
            .iter()
            .map(|a| match a {
                StompTxAction::Send(p) => p.estimated_bytes(),
                _ => 0,
            })
            .sum();
        self.tx_buffered_bytes = self.tx_buffered_bytes.saturating_sub(tx_bytes);
        Ok(())
    }

    async fn build_message_frame(
        &mut self,
        channel_id: u16,
        msg: DeliveredMessage,
    ) -> Option<StompFrame> {
        let Some(sub_id) = self.subscriptions_by_channel.get(&channel_id).cloned() else {
            // Delivery raced with UNSUBSCRIBE: requeue if manual-ack and drop stale event.
            if let Some(ack_mode) = self.cancelled_channels.get(&channel_id).copied()
                && !matches!(ack_mode, AckMode::Auto)
            {
                let _ = self
                    .broker
                    .basic_nack(self.conn_id, channel_id, msg.delivery_tag, false, true)
                    .await;
            }
            return None;
        };
        let sub = self.subscriptions_by_id.get(&sub_id).cloned()?;
        if msg.consumer_tag != sub.consumer_tag {
            return None;
        }

        let seq = self.next_msg_seq;
        self.next_msg_seq = self.next_msg_seq.wrapping_add(1);

        // Match official RabbitMQ `rabbitmq_stomp`: `message-id` and `ack` carry the same unique
        // per-delivery identifier so STOMP 1.2 clients (including `stomp-php`) that pass either
        // header to ACK/NACK work identically to RabbitMQ.
        let ack_token = format!("{}-{}-{}-{}", self.session_id, channel_id, msg.delivery_tag, seq);
        let message_id = ack_token.clone();

        let dest_header = if let Some(ref logical) = sub.logical_destination {
            logical.clone()
        } else if msg.exchange.is_empty() {
            format!("/queue/{}", msg.routing_key)
        } else if msg.exchange == "amq.topic" {
            format!("/topic/{}", msg.routing_key)
        } else if msg.routing_key.is_empty() {
            format!("/exchange/{}", msg.exchange)
        } else {
            format!("/exchange/{}/{}", msg.exchange, msg.routing_key)
        };

        let mut frame = StompFrame::new(StompCommand::Message)
            .with_header("subscription", sub.id.clone())
            .with_header("message-id", message_id.clone())
            .with_header("destination", dest_header)
            .with_header("redelivered", if msg.redelivered { "true" } else { "false" });

        if !matches!(sub.ack_mode, AckMode::Auto) {
            frame.push_header("ack", ack_token.clone());
            self.pending_acks.insert(PendingAck {
                channel_id,
                delivery_tag: msg.delivery_tag,
                subscription_id: sub.id,
                message_id,
                ack_token,
                ack_mode: sub.ack_mode,
            });
        }

        frame.push_header("content-length", msg.body.len().to_string());
        append_amqp_properties(&mut frame, &msg.properties, self.version);
        frame.body = msg.body;

        Some(frame)
    }

    fn handle_consumer_cancelled(&mut self, channel_id: u16, consumer_tag: &str) {
        if let Some(sub_id) = self.subscriptions_by_channel.get(&channel_id).cloned()
            && let Some(sub) = self.subscriptions_by_id.get(&sub_id)
            && sub.consumer_tag == consumer_tag
        {
            let ack_mode = sub.ack_mode;
            self.subscriptions_by_id.remove(&sub_id);
            self.subscriptions_by_channel.remove(&channel_id);
            for temp in self.temp_queues.values_mut() {
                if temp.auto_sub_id.as_deref() == Some(sub_id.as_str()) {
                    temp.auto_sub_id = None;
                }
            }
            if self.pending_acks.has_channel(channel_id) {
                self.cancelled_channels.insert(channel_id, ack_mode);
            } else {
                self.release_channel(channel_id);
            }
        }
    }
}

/// Start the STOMP 1.0 / 1.1 / 1.2 TCP server accepting connections until `shutdown` signals `true`.
pub async fn start_stomp_server(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "STOMP 1.0/1.1/1.2 TCP listener started");
    let mut conns = tokio::task::JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let conn_shutdown = shutdown.clone();
                        conns.spawn(async move {
                            if let Err(e) = handle_stomp_stream(
                                stream,
                                peer_addr,
                                broker_ref,
                                conn_shutdown,
                            ).await {
                                debug!(peer = %peer_addr, error = %e, "STOMP connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "STOMP accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    info!(addr = %local_addr, "STOMP listener shutting down");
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

/// Handle a single STOMP 1.0 / 1.1 / 1.2 client stream.
pub async fn handle_stomp_stream<S>(
    stream: S,
    peer_addr: SocketAddr,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, raw_writer) = tokio::io::split(stream);
    let mut writer = BufWriter::new(raw_writer);
    let mut read_buf = BytesMut::with_capacity(READ_BUF_CAPACITY);

    // 1. Handshake: read the first non-heartbeat frame (`CONNECT` or `STOMP`).
    let connect_frame = match read_connect_frame(&mut reader, &mut read_buf, &mut shutdown).await {
        Ok(Some(frame)) => frame,
        Ok(None) => return Ok(()),
        Err(err) => {
            let _ = write_frame(&mut writer, &err.into_frame(), StompVersion::V1_2).await;
            let _ = writer.shutdown().await;
            return Ok(());
        }
    };

    if !matches!(
        connect_frame.command,
        StompCommand::Connect | StompCommand::Stomp
    ) {
        let err = StompCommandError::new(
            "Expected CONNECT",
            format!(
                "expected CONNECT or STOMP frame, got {}",
                connect_frame.command
            ),
            None,
        );
        let _ = write_frame(&mut writer, &err.into_frame(), StompVersion::V1_2).await;
        let _ = writer.shutdown().await;
        return Ok(());
    }

    let version = match StompVersion::negotiate(connect_frame.header("accept-version")) {
        Ok(v) => v,
        Err(msg) => {
            let mut err = StompCommandError::new("Supported protocol version mismatch", msg, None);
            err.extra_headers
                .push(("version".to_owned(), "1.2,1.1,1.0".to_owned()));
            let _ = write_frame(&mut writer, &err.into_frame(), StompVersion::V1_2).await;
            let _ = writer.shutdown().await;
            return Ok(());
        }
    };

    let (server_send_ms, client_recv_ms, hb_header) =
        match negotiate_heartbeat(version, connect_frame.header("heart-beat")) {
            Ok(hb) => hb,
            Err(msg) => {
                let err = StompCommandError::new("Invalid heart-beat header", msg, None);
                let _ = write_frame(&mut writer, &err.into_frame(), version).await;
                let _ = writer.shutdown().await;
                return Ok(());
            }
        };

    let vhost = connect_frame
        .header("host")
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| broker.config().default_vhost.as_str())
        .to_owned();
    let login = connect_frame.header("login").unwrap_or("");
    let passcode = connect_frame.header("passcode").unwrap_or("");

    let Some(user_meta) = broker.authenticate(login, passcode) else {
        let err = StompCommandError::new(
            "Access refused",
            format!("Bad login or passcode for user '{login}'"),
            None,
        );
        let _ = write_frame(&mut writer, &err.into_frame(), version).await;
        let _ = writer.shutdown().await;
        return Ok(());
    };

    if let Err(amqp_err) = broker.user_meta_has_vhost_access(&user_meta, &vhost) {
        let err = StompCommandError::new("Access refused", amqp_err.text, None);
        let _ = write_frame(&mut writer, &err.into_frame(), version).await;
        let _ = writer.shutdown().await;
        return Ok(());
    }

    let session_id = format!("session-{}", Uuid::new_v4().simple());
    let mut client_props = FieldTable::new();
    client_props.insert(
        "protocol".to_owned(),
        FieldValue::LongString(format!("STOMP {version}")),
    );
    client_props.insert(
        "product".to_owned(),
        FieldValue::LongString("STOMP Client".to_owned()),
    );
    client_props.insert(
        "session".to_owned(),
        FieldValue::LongString(session_id.clone()),
    );

    let conn_id = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: vhost.clone(),
            user: user_meta.name.clone(),
            peer_host: peer_addr.ip().to_string(),
            peer_port: peer_addr.port(),
            client_properties: client_props,
            frame_max: 0,
            heartbeat: u16::try_from(client_recv_ms / 1000).unwrap_or(u16::MAX),
        },
        user_meta.jwt,
    );
    let _guard = ConnectionGuard {
        broker: Arc::clone(&broker),
        conn_id,
    };
    let mut force_close_rx = broker.subscribe_connection_close(conn_id);

    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let control_gen = match broker.open_channel(conn_id, CONTROL_CHANNEL_ID, event_tx.clone()) {
        Ok(generation) => generation,
        Err(amqp_err) => {
            let err = StompCommandError::new("Internal broker error", amqp_err.text, None);
            let _ = write_frame(&mut writer, &err.into_frame(), version).await;
            let _ = writer.shutdown().await;
            return Ok(());
        }
    };

    let connected = StompFrame::new(StompCommand::Connected)
        .with_header("version", version.as_str())
        .with_header("session", session_id.clone())
        .with_header("server", STOMP_SERVER_HEADER)
        .with_header("heart-beat", hb_header);
    write_frame(&mut writer, &connected, version).await?;

    let mut session = StompSession::new(
        Arc::clone(&broker),
        conn_id,
        version,
        vhost,
        user_meta.name,
        session_id,
        (event_tx, control_gen),
    );

    let server_send_dur = (server_send_ms > 0).then(|| Duration::from_millis(server_send_ms));
    // Allow 2x tolerance (with at least +100ms jitter margin) before timing out a silent peer.
    let client_timeout_dur = (client_recv_ms > 0).then(|| {
        let grace_ms = client_recv_ms
            .saturating_mul(2)
            .max(client_recv_ms.saturating_add(100));
        Duration::from_millis(grace_ms)
    });

    let mut last_sent = Instant::now();
    let mut last_recv = Instant::now();
    let mut frame_decoder = StompFrameDecoder::default();

    // 2. Main session loop.
    loop {
        // First drain all complete frames/heartbeats already present in `read_buf`.
        loop {
            match frame_decoder.decode(&mut read_buf, session.version) {
                Ok(Some(StompPacket::Heartbeat)) => {
                    last_recv = Instant::now();
                }
                Ok(Some(StompPacket::Frame(frame))) => {
                    last_recv = Instant::now();
                    match dispatch_client_frame(&mut session, &frame).await {
                        Ok(FrameOutcome::Continue { receipt }) => {
                            if let Some(receipt_frame) = receipt {
                                write_frame(&mut writer, &receipt_frame, session.version).await?;
                                last_sent = Instant::now();
                            }
                        }
                        Ok(FrameOutcome::Disconnect { receipt }) => {
                            broker.close_connection(conn_id);
                            if let Some(receipt_frame) = receipt {
                                write_frame(&mut writer, &receipt_frame, session.version).await?;
                            }
                            let _ = writer.shutdown().await;
                            return Ok(());
                        }
                        Err(cmd_err) => {
                            broker.close_connection(conn_id);
                            let _ =
                                write_frame(&mut writer, &cmd_err.into_frame(), session.version)
                                    .await;
                            let _ = writer.shutdown().await;
                            return Ok(());
                        }
                    }
                }
                Ok(None) => break,
                Err(parse_err) => {
                    broker.close_connection(conn_id);
                    let err = StompCommandError::new(
                        "Malformed frame received",
                        parse_err.to_string(),
                        None,
                    );
                    let _ = write_frame(&mut writer, &err.into_frame(), session.version).await;
                    let _ = writer.shutdown().await;
                    return Ok(());
                }
            }
        }

        let server_hb_sleep = async {
            match server_send_dur.and_then(|dur| last_sent.checked_add(dur)) {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };

        let client_timeout_sleep = async {
            match client_timeout_dur.and_then(|dur| last_recv.checked_add(dur)) {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };

        enum ForceCloseSignal {
            Forced,
            Closed,
            Idle,
        }
        let force_close_fut = async {
            match &mut force_close_rx {
                Some(rx) => match rx.changed().await {
                    Ok(()) => {
                        if *rx.borrow() {
                            ForceCloseSignal::Forced
                        } else {
                            ForceCloseSignal::Idle
                        }
                    }
                    Err(_) => ForceCloseSignal::Closed,
                },
                None => std::future::pending::<ForceCloseSignal>().await,
            }
        };

        tokio::select! {
            event = event_rx.recv() => {
                match event {
                    Some((ch_id, ch_gen, ChannelEvent::Deliver(delivered))) => {
                        let mut wrote_any = false;
                        if session.in_use_channels.get(&ch_id).copied() == Some(ch_gen)
                            && let Some(msg_frame) = session.build_message_frame(ch_id, delivered).await
                        {
                            write_frame_unflushed(&mut writer, &msg_frame, session.version).await?;
                            wrote_any = true;
                        }
                        // Drain a bounded batch of immediately available deliveries without
                        // starving incoming client frames or shutdown signals.
                        for _ in 0..64 {
                            let Ok((next_ch, next_gen, next_ev)) = event_rx.try_recv() else {
                                break;
                            };
                            if session.in_use_channels.get(&next_ch).copied() != Some(next_gen) {
                                continue;
                            }
                            match next_ev {
                                ChannelEvent::Deliver(delivered) => {
                                    if let Some(msg_frame) = session.build_message_frame(next_ch, delivered).await {
                                        write_frame_unflushed(&mut writer, &msg_frame, session.version).await?;
                                        wrote_any = true;
                                    }
                                }
                                ChannelEvent::ConsumerCancelled { consumer_tag } => {
                                    session.handle_consumer_cancelled(next_ch, &consumer_tag);
                                }
                                ChannelEvent::Return(_)
                                | ChannelEvent::ConfirmAck { .. }
                                | ChannelEvent::ConfirmNack { .. } => {}
                            }
                        }
                        if wrote_any {
                            flush_writer(&mut writer).await?;
                            last_sent = Instant::now();
                        }
                    }
                    Some((ch_id, ch_gen, ChannelEvent::ConsumerCancelled { consumer_tag })) => {
                        if session.in_use_channels.get(&ch_id).copied() == Some(ch_gen) {
                            session.handle_consumer_cancelled(ch_id, &consumer_tag);
                        }
                    }
                    Some((_, _, ChannelEvent::Return(_) | ChannelEvent::ConfirmAck { .. } | ChannelEvent::ConfirmNack { .. })) => {}
                    None => break,
                }
            }

            read_res = reader.read_buf(&mut read_buf) => {
                match read_res {
                    Ok(0) => {
                        // Peer closed TCP stream cleanly.
                        break;
                    }
                    Ok(_) => {
                        last_recv = Instant::now();
                    }
                    Err(e) => {
                        debug!(peer = %peer_addr, error = %e, "STOMP read error");
                        break;
                    }
                }
            }

            _ = server_hb_sleep => {
                write_raw_timed(&mut writer, b"\n").await?;
                flush_writer(&mut writer).await?;
                last_sent = Instant::now();
            }

            _ = client_timeout_sleep => {
                warn!(peer = %peer_addr, "STOMP client heartbeat timeout; disconnecting peer");
                let err = StompCommandError::new(
                    "Heartbeat timeout",
                    "No heartbeat received from client within negotiated interval",
                    None,
                );
                let _ = write_frame(&mut writer, &err.into_frame(), session.version).await;
                break;
            }

            signal = force_close_fut => {
                match signal {
                    ForceCloseSignal::Forced => {
                        let err = StompCommandError::new(
                            "Connection forced closed",
                            "Connection closed by broker administrator",
                            None,
                        );
                        let _ = write_frame(&mut writer, &err.into_frame(), session.version).await;
                        break;
                    }
                    ForceCloseSignal::Closed => break,
                    ForceCloseSignal::Idle => {}
                }
            }

            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    broker.close_connection(conn_id);
    let _ = writer.shutdown().await;
    Ok(())
}

enum FrameOutcome {
    Continue { receipt: Option<StompFrame> },
    Disconnect { receipt: Option<StompFrame> },
}

async fn dispatch_client_frame(
    session: &mut StompSession,
    frame: &StompFrame,
) -> std::result::Result<FrameOutcome, StompCommandError> {
    let receipt_id = frame.header("receipt").map(ToOwned::to_owned);

    let res = match frame.command {
        StompCommand::Send => session.handle_send(frame).await,
        StompCommand::Subscribe => session.handle_subscribe(frame),
        StompCommand::Unsubscribe => session.handle_unsubscribe(frame),
        StompCommand::Ack => session.handle_ack(frame),
        StompCommand::Nack => session.handle_nack(frame).await,
        StompCommand::Begin => session.handle_begin(frame),
        StompCommand::Commit => session.handle_commit(frame).await,
        StompCommand::Abort => session.handle_abort(frame),
        StompCommand::Disconnect => {
            let receipt = receipt_id.map(build_receipt_frame);
            return Ok(FrameOutcome::Disconnect { receipt });
        }
        StompCommand::Connect | StompCommand::Stomp => {
            Err("unexpected CONNECT/STOMP frame after session already established".to_owned())
        }
        StompCommand::Connected
        | StompCommand::Message
        | StompCommand::Receipt
        | StompCommand::Error => Err(format!(
            "server command '{}' is not valid from a STOMP client",
            frame.command
        )),
    };

    match res {
        Ok(()) => Ok(FrameOutcome::Continue {
            receipt: receipt_id.map(build_receipt_frame),
        }),
        Err(detail) => Err(StompCommandError::new(
            format!("{} failed", frame.command),
            detail,
            receipt_id,
        )),
    }
}

fn build_receipt_frame(receipt_id: String) -> StompFrame {
    StompFrame::new(StompCommand::Receipt).with_header("receipt-id", receipt_id)
}

async fn read_connect_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    read_buf: &mut BytesMut,
    shutdown: &mut watch::Receiver<bool>,
) -> std::result::Result<Option<StompFrame>, StompCommandError> {
    const MAX_PREAUTH_CONNECT_BYTES: usize = 64 * 1024;
    let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
    let mut connect_decoder = StompFrameDecoder::default();
    loop {
        if read_buf.len() > MAX_PREAUTH_CONNECT_BYTES {
            return Err(StompCommandError::new(
                "Malformed CONNECT frame",
                "CONNECT frame exceeds maximum pre-authentication size (64 KiB)",
                None,
            ));
        }
        match connect_decoder.decode(read_buf, StompVersion::V1_2) {
            Ok(Some(StompPacket::Heartbeat)) => continue,
            Ok(Some(StompPacket::Frame(frame))) => return Ok(Some(frame)),
            Ok(None) => {}
            Err(err) => {
                return Err(StompCommandError::new(
                    "Malformed CONNECT frame",
                    err.to_string(),
                    None,
                ));
            }
        }

        tokio::select! {
            read_res = reader.read_buf(read_buf) => {
                match read_res {
                    Ok(0) => return Ok(None),
                    Ok(_) => {}
                    Err(e) => {
                        return Err(StompCommandError::new(
                            "I/O error during handshake",
                            e.to_string(),
                            None,
                        ));
                    }
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Err(StompCommandError::new(
                    "Handshake timeout",
                    "Timed out waiting for CONNECT frame",
                    None,
                ));
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    return Ok(None);
                }
            }
        }
    }
}

async fn write_raw_timed<W: AsyncWrite + Unpin>(
    writer: &mut BufWriter<W>,
    bytes: &[u8],
) -> std::io::Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.write_all(bytes))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "STOMP socket write timed out")
        })?
}

async fn flush_writer<W: AsyncWrite + Unpin>(writer: &mut BufWriter<W>) -> std::io::Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.flush())
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "STOMP socket flush timed out")
        })?
}

async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut BufWriter<W>,
    frame: &StompFrame,
    version: StompVersion,
) -> std::io::Result<()> {
    write_frame_unflushed(writer, frame, version).await?;
    flush_writer(writer).await
}

async fn write_frame_unflushed<W: AsyncWrite + Unpin>(
    writer: &mut BufWriter<W>,
    frame: &StompFrame,
    version: StompVersion,
) -> std::io::Result<()> {
    let encoded = serialize_frame(frame, version);
    write_raw_timed(writer, &encoded).await
}

/// Negotiate STOMP heart-beat intervals matching RabbitMQ's STOMP plugin (`sx = cy`, `sy = cx`).
///
/// Returns `(server_send_ms, client_recv_ms, connected_header_value)`.
fn negotiate_heartbeat(
    version: StompVersion,
    header: Option<&str>,
) -> std::result::Result<(u64, u64, String), String> {
    if version == StompVersion::V1_0 {
        return Ok((0, 0, "0,0".to_owned()));
    }
    let Some(raw) = header else {
        return Ok((0, 0, "0,0".to_owned()));
    };
    let Some((cx_str, cy_str)) = raw.split_once(',') else {
        return Err(format!("invalid heart-beat '{raw}'; expected '<cx>,<cy>'"));
    };
    if cy_str.contains(',') {
        return Err(format!("invalid heart-beat '{raw}'; expected '<cx>,<cy>'"));
    }
    let cx = cx_str
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("invalid client heartbeat interval '{cx_str}'"))?;
    let cy = cy_str
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("invalid server heartbeat interval '{cy_str}'"))?;

    // Clamp non-zero heartbeat intervals to [50ms, 24h] to prevent tight-loop DoS and
    // Instant + Duration overflow panics.
    const MIN_HEARTBEAT_MS: u64 = 50;
    const MAX_HEARTBEAT_MS: u64 = 86_400_000;
    let clamp_hb = |v: u64| {
        if v == 0 {
            0
        } else {
            v.clamp(MIN_HEARTBEAT_MS, MAX_HEARTBEAT_MS)
        }
    };
    let sx = clamp_hb(cy);
    let sy = clamp_hb(cx);
    let server_send_ms = sx;
    let client_recv_ms = sy;

    Ok((server_send_ms, client_recv_ms, format!("{sx},{sy}")))
}

fn parse_bool_header(name: &str, value: &str) -> std::result::Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!(
            "invalid boolean value '{value}' for header '{name}'; expected true or false"
        )),
    }
}

fn try_parse_queue_argument(
    k: &str,
    v: &str,
    queue_args: &mut FieldTable,
) -> std::result::Result<bool, String> {
    match k {
        "x-message-ttl"
        | "x-expires"
        | "x-max-length"
        | "x-max-length-bytes"
        | "x-max-priority"
        | "x-delivery-limit" => {
            let parsed = v
                .parse::<i64>()
                .map_err(|_| format!("invalid integer value '{v}' for header '{k}'"))?;
            queue_args.insert(k.to_owned(), FieldValue::LongLongInt(parsed));
            Ok(true)
        }
        "x-dead-letter-exchange"
        | "x-dead-letter-routing-key"
        | "x-overflow"
        | "x-queue-type" => {
            queue_args.insert(k.to_owned(), FieldValue::LongString(v.to_owned()));
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn durable_subscription_queue_name(exchange: &str, routing_key: &str, sub_id: &str) -> String {
    // Scope durable subscription queues by destination so identical client subscription IDs
    // targeting different /topic/ or /exchange/ destinations never collide.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for part in [exchange.as_bytes(), b"\0", routing_key.as_bytes()] {
        for &b in part {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    let candidate = format!("stomp-subscription-{hash:016x}-{sub_id}");
    if candidate.len() <= 255 {
        candidate
    } else {
        let mut sub_hash: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in sub_id.as_bytes() {
            sub_hash ^= u64::from(b);
            sub_hash = sub_hash.wrapping_mul(0x0100_0000_01b3);
        }
        format!("stomp-subscription-{hash:016x}-{sub_hash:016x}")
    }
}

fn extract_headers_binding_arguments(frame: &StompFrame) -> FieldTable {
    let mut args = FieldTable::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for (k, v) in &frame.headers {
        if !seen.insert(k.as_str()) {
            continue;
        }
        if matches!(
            k.as_str(),
            "destination"
                | "id"
                | "ack"
                | "receipt"
                | "prefetch-count"
                | "durable"
                | "auto-delete"
                | "exclusive"
                | "x-queue-name"
                | "x-priority"
                | "x-message-ttl"
                | "x-expires"
                | "x-max-length"
                | "x-max-length-bytes"
                | "x-max-priority"
                | "x-delivery-limit"
                | "x-dead-letter-exchange"
                | "x-dead-letter-routing-key"
                | "x-overflow"
                | "x-queue-type"
                | "content-length"
                | "content-type"
                | "transaction"
        ) {
            continue;
        }
        args.insert(k.clone(), FieldValue::LongString(v.clone()));
    }
    args
}

fn extract_subscribe_arguments(
    frame: &StompFrame,
) -> std::result::Result<(FieldTable, FieldTable), String> {
    let mut queue_args = FieldTable::new();
    let mut consumer_args = FieldTable::new();
    let mut seen: HashSet<&str> = HashSet::new();

    for (k, v) in &frame.headers {
        if !seen.insert(k.as_str()) {
            continue;
        }
        if try_parse_queue_argument(k, v, &mut queue_args)? {
            continue;
        }
        if k == "x-priority" {
            let parsed = v
                .parse::<i64>()
                .map_err(|_| format!("invalid integer value '{v}' for header '{k}'"))?;
            consumer_args.insert(k.clone(), FieldValue::LongLongInt(parsed));
        }
    }

    Ok((queue_args, consumer_args))
}

fn append_amqp_properties(frame: &mut StompFrame, props: &BasicProperties, version: StompVersion) {
    if let Some(ct) = &props.content_type {
        frame.push_header("content-type", ct.clone());
    }
    if let Some(ce) = &props.content_encoding {
        frame.push_header("content-encoding", ce.clone());
    }
    if let Some(dm) = props.delivery_mode {
        frame.push_header("persistent", if dm == 2 { "true" } else { "false" });
    }
    if let Some(prio) = props.priority {
        frame.push_header("priority", prio.to_string());
    }
    if let Some(corr) = &props.correlation_id {
        frame.push_header("correlation-id", corr.clone());
    }
    if let Some(reply_to) = &props.reply_to
        && !reply_to.is_empty()
    {
        if reply_to.starts_with('/') {
            frame.push_header("reply-to", reply_to.clone());
        } else {
            frame.push_header("reply-to", format!("/reply-queue/{reply_to}"));
        }
    }
    if let Some(exp) = &props.expiration {
        frame.push_header("expiration", exp.clone());
    }
    if let Some(mid) = &props.message_id {
        frame.push_header("amqp-message-id", mid.clone());
    }
    if let Some(ts) = props.timestamp {
        frame.push_header("timestamp", ts.to_string());
    }
    if let Some(kind) = &props.kind {
        frame.push_header("type", kind.clone());
    }
    if let Some(uid) = &props.user_id {
        frame.push_header("user-id", uid.clone());
    }
    if let Some(aid) = &props.app_id {
        frame.push_header("app-id", aid.clone());
    }
    if let Some(cid) = &props.cluster_id {
        frame.push_header("cluster-id", cid.clone());
    }

    if let Some(headers) = &props.headers {
        for (k, v) in headers {
            let wire_key = crate::frame::wire_header_key(k, StompCommand::Message, version);
            if wire_key.is_empty()
                || matches!(
                    wire_key.as_str(),
                    "subscription"
                        | "message-id"
                        | "ack"
                        | "destination"
                        | "content-length"
                        | "redelivered"
                )
            {
                continue;
            }
            frame.push_header(k.clone(), field_value_to_stomp_string(v));
        }
    }
}

fn field_value_to_stomp_string(val: &FieldValue) -> String {
    match val {
        FieldValue::LongString(s) => s.clone(),
        FieldValue::Bool(b) => b.to_string(),
        FieldValue::ShortShortInt(v) => v.to_string(),
        FieldValue::ShortShortUint(v) => v.to_string(),
        FieldValue::ShortInt(v) => v.to_string(),
        FieldValue::ShortUint(v) => v.to_string(),
        FieldValue::LongInt(v) => v.to_string(),
        FieldValue::LongUint(v) => v.to_string(),
        FieldValue::LongLongInt(v) => v.to_string(),
        FieldValue::Float(v) => v.to_string(),
        FieldValue::Double(v) => v.to_string(),
        FieldValue::Decimal { scale, value } => {
            let denom = 10f64.powi(i32::from(*scale));
            (f64::from(*value) / denom).to_string()
        }
        FieldValue::Timestamp(ts) => ts.to_string(),
        FieldValue::ByteArray(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        FieldValue::Void => String::new(),
        FieldValue::FieldArray(_) | FieldValue::FieldTable(_) => val.to_json().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_mapping_parses_all_rabbitmq_stomp_prefixes() {
        assert_eq!(
            StompDestination::parse("/queue/orders").unwrap(),
            StompDestination::Queue("orders".into())
        );
        assert_eq!(
            StompDestination::parse("/amq/queue/predeclared").unwrap(),
            StompDestination::AmqQueue("predeclared".into())
        );
        assert_eq!(
            StompDestination::parse("/topic/news.sports.*").unwrap(),
            StompDestination::Topic("news.sports.*".into())
        );
        assert_eq!(
            StompDestination::parse("/exchange/logs/app.err").unwrap(),
            StompDestination::Exchange {
                exchange: "logs".into(),
                routing_key: "app.err".into(),
            }
        );
        assert_eq!(
            StompDestination::parse("/exchange/fanout.ex").unwrap(),
            StompDestination::Exchange {
                exchange: "fanout.ex".into(),
                routing_key: String::new(),
            }
        );
        assert_eq!(
            StompDestination::parse("/temp-queue/rpc-1").unwrap(),
            StompDestination::TempQueue("rpc-1".into())
        );
        assert_eq!(
            StompDestination::parse("/reply-queue/amq.gen-abc").unwrap(),
            StompDestination::ReplyQueue("amq.gen-abc".into())
        );

        assert!(StompDestination::parse("/queue/").is_err());
        assert!(StompDestination::parse("/amq/queue/").is_err());
        assert!(StompDestination::parse("/temp-queue/").is_err());
        assert!(StompDestination::parse("/invalid/foo").is_err());
    }

    #[test]
    fn heartbeat_negotiation_matches_rabbitmq_stomp() {
        assert_eq!(
            negotiate_heartbeat(StompVersion::V1_2, Some("1000,2000")).unwrap(),
            (2000, 1000, "2000,1000".to_owned())
        );
        assert_eq!(
            negotiate_heartbeat(StompVersion::V1_2, None).unwrap(),
            (0, 0, "0,0".to_owned())
        );
        assert_eq!(
            negotiate_heartbeat(StompVersion::V1_0, Some("1000,2000")).unwrap(),
            (0, 0, "0,0".to_owned())
        );
        assert!(negotiate_heartbeat(StompVersion::V1_2, Some("bad")).is_err());

        // Extreme heartbeat values must be clamped safely (never overflowing Instant + Duration).
        let (srv_ms, cli_ms, _) = negotiate_heartbeat(
            StompVersion::V1_2,
            Some("18446744073709551615,18446744073709551615"),
        )
        .unwrap();
        assert!(srv_ms <= 86_400_000 && cli_ms <= 86_400_000);
        let (srv_lo, cli_lo, _) = negotiate_heartbeat(StompVersion::V1_2, Some("1,1")).unwrap();
        assert!(srv_lo >= 50 && cli_lo >= 50);

        // STOMP 1.0 header serialization must strip raw CR/LF to prevent frame injection.
        let escaped = crate::frame::encode_header_value("ok\r\ninjected:header", StompVersion::V1_0);
        assert!(
            !escaped.contains('\r') && !escaped.contains('\n'),
            "STOMP 1.0 header value must not contain raw CR/LF: {escaped:?}"
        );
    }
}
