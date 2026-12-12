use bytes::{BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_storage::{KvBatchOp, KvNamespace, KvStore, RedbKvStore, SegmentLog};
use serde::{Deserialize, Serialize};

use crate::types::{
    BasicProperties, BindingDestinationType, BindingMeta, ExchangeMeta, PermissionMeta, PolicyMeta,
    QueueMeta, RuntimeParameter, UserMeta, VHostMeta,
};

const PAYLOAD_FORMAT_VERSION: u8 = 1;

pub const KEY_BOOTSTRAPPED: &[u8] = b"meta/bootstrapped";
pub const PREFIX_VHOST: &[u8] = b"vhost/";
pub const PREFIX_USER: &[u8] = b"user/";
pub const PREFIX_PERM: &[u8] = b"perm/";
pub const PREFIX_POLICY: &[u8] = b"policy/";
pub const PREFIX_PARAM: &[u8] = b"param/";
pub const PREFIX_EXCHANGE: &[u8] = b"exchange/";
pub const PREFIX_QUEUE: &[u8] = b"queue/";
pub const PREFIX_BINDING: &[u8] = b"binding/";
pub const PREFIX_DELAYED: &[u8] = b"delayed/";
pub const PREFIX_QMSG: &[u8] = b"qmsg/";
pub const PREFIX_STREAM_OFFSET: &[u8] = b"soff/";
pub const PREFIX_STREAM_PUB_SEQ: &[u8] = b"spubseq/";
pub const PREFIX_MQTT_SESSION: &[u8] = b"mqtt_sess/";

/// Lightweight index pointer persisted in `KvNamespace::RabbitMqQueueState`.
/// Full message properties + body live in `SegmentLog` at `log_offset`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedQueueEntry {
    pub msg_id: u64,
    pub log_offset: u64,
    pub log_bytes: u32,
    pub exchange: String,
    pub routing_key: String,
    pub priority: u8,
    pub redelivered: bool,
    #[serde(default)]
    pub delivery_count: u64,
    pub enqueue_ts_ms: u64,
    pub expire_at_ms: Option<u64>,
    pub body_len: usize,
}

/// Durable delayed message entry stored in `KvNamespace::RabbitMqMeta`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedDelayedEntry {
    pub id: u64,
    pub deliver_at_ms: u64,
    pub vhost: String,
    pub exchange: String,
    pub routing_key: String,
    pub mandatory: bool,
    pub immediate: bool,
    pub log_offset: u64,
    pub log_bytes: u32,
    pub body_len: usize,
}

/// Encode `BasicProperties` + raw body into a compact `SegmentLog` payload record.
pub fn encode_log_payload(props: &BasicProperties, body: &[u8]) -> Result<Bytes> {
    let props_json = serde_json::to_vec(props)
        .map_err(|e| RustMqError::StorageCorrupt(format!("failed to serialize properties: {e}")))?;
    let props_len = u32::try_from(props_json.len())
        .map_err(|_| RustMqError::Protocol("message properties exceed u32 length".into()))?;

    let mut buf = BytesMut::with_capacity(1 + 4 + props_json.len() + body.len());
    buf.put_u8(PAYLOAD_FORMAT_VERSION);
    buf.put_u32(props_len);
    buf.put_slice(&props_json);
    buf.put_slice(body);
    Ok(buf.freeze())
}

/// Decode `BasicProperties` + zero-copy `Bytes` body from a `SegmentLog` record payload.
pub fn decode_log_payload(raw: Bytes) -> Result<(BasicProperties, Bytes)> {
    if raw.len() < 5 {
        return Err(RustMqError::StorageCorrupt(
            "truncated RabbitMQ log payload header".into(),
        ));
    }
    let version = raw[0];
    if version != PAYLOAD_FORMAT_VERSION {
        return Err(RustMqError::StorageCorrupt(format!(
            "unsupported RabbitMQ log payload version {version}"
        )));
    }
    let props_len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
    let body_start = 5usize.saturating_add(props_len);
    if body_start > raw.len() {
        return Err(RustMqError::StorageCorrupt(
            "RabbitMQ log payload properties length exceeds record size".into(),
        ));
    }
    let props: BasicProperties = serde_json::from_slice(&raw[5..body_start])
        .map_err(|e| RustMqError::StorageCorrupt(format!("corrupt message properties JSON: {e}")))?;
    let body = raw.slice(body_start..);
    Ok((props, body))
}

pub fn load_log_payload(log: &SegmentLog, offset: u64) -> Result<(BasicProperties, Bytes)> {
    let rec = log.read_at(offset)?;
    decode_log_payload(rec.payload)
}

// --- Key builders ---

pub fn key_vhost(name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_VHOST.len() + name.len());
    k.extend_from_slice(PREFIX_VHOST);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn key_user(name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_USER.len() + name.len());
    k.extend_from_slice(PREFIX_USER);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn key_perm(vhost: &str, user: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_PERM.len() + vhost.len() + 1 + user.len());
    k.extend_from_slice(PREFIX_PERM);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(user.as_bytes());
    k
}

pub fn key_policy(vhost: &str, name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_POLICY.len() + vhost.len() + 1 + name.len());
    k.extend_from_slice(PREFIX_POLICY);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn key_param(component: &str, vhost: &str, name: &str) -> Vec<u8> {
    let mut k =
        Vec::with_capacity(PREFIX_PARAM.len() + component.len() + 1 + vhost.len() + 1 + name.len());
    k.extend_from_slice(PREFIX_PARAM);
    k.extend_from_slice(component.as_bytes());
    k.push(0);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn key_exchange(vhost: &str, name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_EXCHANGE.len() + vhost.len() + 1 + name.len());
    k.extend_from_slice(PREFIX_EXCHANGE);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn key_queue(vhost: &str, name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_QUEUE.len() + vhost.len() + 1 + name.len());
    k.extend_from_slice(PREFIX_QUEUE);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn key_binding(
    vhost: &str,
    source: &str,
    dest_type: BindingDestinationType,
    destination: &str,
    properties_key: &str,
) -> Vec<u8> {
    let dt = match dest_type {
        BindingDestinationType::Queue => b'q',
        BindingDestinationType::Exchange => b'e',
    };
    let mut k = Vec::with_capacity(
        PREFIX_BINDING.len() + vhost.len() + source.len() + destination.len() + properties_key.len() + 5,
    );
    k.extend_from_slice(PREFIX_BINDING);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(source.as_bytes());
    k.push(0);
    k.push(dt);
    k.push(0);
    k.extend_from_slice(destination.as_bytes());
    k.push(0);
    k.extend_from_slice(properties_key.as_bytes());
    k
}

pub fn key_delayed(deliver_at_ms: u64, id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_DELAYED.len() + 16);
    k.extend_from_slice(PREFIX_DELAYED);
    k.extend_from_slice(&deliver_at_ms.to_be_bytes());
    k.extend_from_slice(&id.to_be_bytes());
    k
}

pub fn key_qmsg_prefix(vhost: &str, queue: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_QMSG.len() + vhost.len() + 1 + queue.len() + 1);
    k.extend_from_slice(PREFIX_QMSG);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(queue.as_bytes());
    k.push(0);
    k
}

pub fn key_qmsg(vhost: &str, queue: &str, msg_id: u64) -> Vec<u8> {
    let mut k = key_qmsg_prefix(vhost, queue);
    k.extend_from_slice(&msg_id.to_be_bytes());
    k
}

pub fn key_stream_offset_prefix(vhost: &str, queue: &str) -> Vec<u8> {
    let mut k =
        Vec::with_capacity(PREFIX_STREAM_OFFSET.len() + vhost.len() + 1 + queue.len() + 1);
    k.extend_from_slice(PREFIX_STREAM_OFFSET);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(queue.as_bytes());
    k.push(0);
    k
}

pub fn key_stream_offset(vhost: &str, queue: &str, reference: &str) -> Vec<u8> {
    let mut k = key_stream_offset_prefix(vhost, queue);
    k.extend_from_slice(reference.as_bytes());
    k
}

pub fn key_stream_pub_seq_prefix(vhost: &str, queue: &str) -> Vec<u8> {
    let mut k =
        Vec::with_capacity(PREFIX_STREAM_PUB_SEQ.len() + vhost.len() + 1 + queue.len() + 1);
    k.extend_from_slice(PREFIX_STREAM_PUB_SEQ);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k.extend_from_slice(queue.as_bytes());
    k.push(0);
    k
}

pub fn key_mqtt_session_vhost_prefix(vhost: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_MQTT_SESSION.len() + vhost.len() + 1);
    k.extend_from_slice(PREFIX_MQTT_SESSION);
    k.extend_from_slice(vhost.as_bytes());
    k.push(0);
    k
}

pub fn key_mqtt_session(vhost: &str, client_id: &str) -> Vec<u8> {
    let mut k = key_mqtt_session_vhost_prefix(vhost);
    k.extend_from_slice(client_id.as_bytes());
    k
}

pub fn key_stream_pub_seq(vhost: &str, queue: &str, publisher_ref: &str) -> Vec<u8> {
    let mut k = key_stream_pub_seq_prefix(vhost, queue);
    k.extend_from_slice(publisher_ref.as_bytes());
    k
}

pub fn put_meta_op<T: Serialize>(key: Vec<u8>, value: &T) -> Result<KvBatchOp> {
    let bytes = serde_json::to_vec(value)
        .map_err(|e| RustMqError::Kv(format!("failed to serialize metadata: {e}")))?;
    Ok(KvBatchOp::Put {
        namespace: KvNamespace::RabbitMqMeta,
        key,
        value: bytes,
    })
}

pub fn del_meta_op(key: Vec<u8>) -> KvBatchOp {
    KvBatchOp::Delete {
        namespace: KvNamespace::RabbitMqMeta,
        key,
    }
}

pub fn put_qmsg_op(vhost: &str, queue: &str, entry: &PersistedQueueEntry) -> Result<KvBatchOp> {
    let bytes = serde_json::to_vec(entry)
        .map_err(|e| RustMqError::Kv(format!("failed to serialize queue entry: {e}")))?;
    Ok(KvBatchOp::Put {
        namespace: KvNamespace::RabbitMqQueueState,
        key: key_qmsg(vhost, queue, entry.msg_id),
        value: bytes,
    })
}

pub fn del_qmsg_op(vhost: &str, queue: &str, msg_id: u64) -> KvBatchOp {
    KvBatchOp::Delete {
        namespace: KvNamespace::RabbitMqQueueState,
        key: key_qmsg(vhost, queue, msg_id),
    }
}

/// Snapshot loaded from `RedbKvStore` during broker recovery.
pub struct RecoveredState {
    pub vhosts: Vec<VHostMeta>,
    pub users: Vec<UserMeta>,
    pub permissions: Vec<PermissionMeta>,
    pub policies: Vec<PolicyMeta>,
    pub parameters: Vec<RuntimeParameter>,
    pub exchanges: Vec<ExchangeMeta>,
    pub queues: Vec<QueueMeta>,
    pub bindings: Vec<BindingMeta>,
    pub delayed: Vec<PersistedDelayedEntry>,
    pub queue_entries: Vec<(String, String, PersistedQueueEntry)>,
}

pub fn recover_all(kv: &RedbKvStore) -> Result<RecoveredState> {
    let vhosts = scan_json::<VHostMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_VHOST)?;
    let users = scan_json::<UserMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_USER)?;
    let permissions = scan_json::<PermissionMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_PERM)?;
    let policies = scan_json::<PolicyMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_POLICY)?;
    let parameters = scan_json::<RuntimeParameter>(kv, KvNamespace::RabbitMqMeta, PREFIX_PARAM)?;
    let exchanges = scan_json::<ExchangeMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_EXCHANGE)?;
    let queues = scan_json::<QueueMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_QUEUE)?;
    let bindings = scan_json::<BindingMeta>(kv, KvNamespace::RabbitMqMeta, PREFIX_BINDING)?;
    let delayed = scan_json::<PersistedDelayedEntry>(kv, KvNamespace::RabbitMqMeta, PREFIX_DELAYED)?;

    let raw_qmsgs = kv.scan_prefix(KvNamespace::RabbitMqQueueState, PREFIX_QMSG)?;
    let mut queue_entries = Vec::with_capacity(raw_qmsgs.len());
    for (k, v) in raw_qmsgs {
        let rest = &k[PREFIX_QMSG.len()..];
        let Some(first_nul) = rest.iter().position(|&b| b == 0) else {
            continue;
        };
        let after_vhost = &rest[first_nul + 1..];
        let Some(second_nul) = after_vhost.iter().position(|&b| b == 0) else {
            continue;
        };
        let vhost = String::from_utf8_lossy(&rest[..first_nul]).into_owned();
        let queue = String::from_utf8_lossy(&after_vhost[..second_nul]).into_owned();
        let entry: PersistedQueueEntry = serde_json::from_slice(&v)
            .map_err(|e| RustMqError::StorageCorrupt(format!("corrupt queue state entry: {e}")))?;
        queue_entries.push((vhost, queue, entry));
    }

    Ok(RecoveredState {
        vhosts,
        users,
        permissions,
        policies,
        parameters,
        exchanges,
        queues,
        bindings,
        delayed,
        queue_entries,
    })
}

fn scan_json<T: for<'de> Deserialize<'de>>(
    kv: &RedbKvStore,
    ns: KvNamespace,
    prefix: &[u8],
) -> Result<Vec<T>> {
    let rows = kv.scan_prefix(ns, prefix)?;
    let mut out = Vec::with_capacity(rows.len());
    for (_, val) in rows {
        let item = serde_json::from_slice::<T>(&val)
            .map_err(|e| RustMqError::StorageCorrupt(format!("corrupt RabbitMQ meta JSON: {e}")))?;
        out.push(item);
    }
    Ok(out)
}
