//! 100% Wire-Compatible Apache RocketMQ 4.x Remoting Codec supporting BOTH
//! `SerializeType::Json (0)` and `SerializeType::RocketMq (1)` compact binary headers.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum Remoting frame payload allowed (64 MiB) to guard against malformed/DoS frames.
pub const MAX_REMOTING_FRAME_SIZE: usize = 64 * 1024 * 1024;

/// `flag` bit 0: 0 = request, 1 = response.
pub const RPC_RESPONSE_FLAG: i32 = 1 << 0;
/// `flag` bit 1: 1 = oneway (no response expected).
pub const RPC_ONEWAY_FLAG: i32 = 1 << 1;

/// RocketMQ Remoting RequestCodes (4.x & 5.x Remoting).
pub mod request_code {
    pub const SEND_MESSAGE: i32 = 10;
    pub const PULL_MESSAGE: i32 = 11;
    pub const QUERY_MESSAGE: i32 = 12;
    pub const QUERY_CONSUMER_OFFSET: i32 = 14;
    pub const UPDATE_CONSUMER_OFFSET: i32 = 15;
    pub const UPDATE_AND_CREATE_TOPIC: i32 = 17;
    pub const GET_ALL_TOPIC_CONFIG: i32 = 21;
    pub const GET_TOPIC_NAME_LIST: i32 = 23;
    pub const UPDATE_BROKER_CONFIG: i32 = 25;
    pub const GET_BROKER_CONFIG: i32 = 26;
    pub const GET_BROKER_RUNTIME_INFO: i32 = 28;
    pub const SEARCH_OFFSET_BY_TIMESTAMP: i32 = 29;
    pub const GET_MAX_OFFSET: i32 = 30;
    pub const GET_MIN_OFFSET: i32 = 31;
    pub const GET_EARLIEST_MSG_STORETIME: i32 = 32;
    pub const VIEW_MESSAGE_BY_ID: i32 = 33;
    pub const HEART_BEAT: i32 = 34;
    pub const UNREGISTER_CLIENT: i32 = 35;
    pub const CONSUMER_SEND_MSG_BACK: i32 = 36;
    pub const END_TRANSACTION: i32 = 37;
    pub const GET_CONSUMER_LIST_BY_GROUP: i32 = 38;
    pub const CHECK_TRANSACTION_STATE: i32 = 39;
    pub const LOCK_BATCH_MQ: i32 = 41;
    pub const UNLOCK_BATCH_MQ: i32 = 42;
    pub const GET_ALL_CONSUMER_OFFSET: i32 = 43;
    pub const GET_ALL_DELAY_OFFSET: i32 = 45;
    pub const CHECK_CLIENT_CONFIG: i32 = 46;
    pub const UPDATE_AND_CREATE_ACCESS_CONFIG: i32 = 50;
    pub const DELETE_ACCESS_CONFIG: i32 = 51;
    pub const GET_BROKER_CLUSTER_ACL_INFO: i32 = 52;

    // NameServer request codes
    pub const PUT_KV_CONFIG: i32 = 100;
    pub const GET_KV_CONFIG: i32 = 101;
    pub const DELETE_KV_CONFIG: i32 = 102;
    pub const REGISTER_BROKER: i32 = 103;
    pub const UNREGISTER_BROKER: i32 = 104;
    pub const GET_ROUTEINFO_BY_TOPIC: i32 = 105;
    pub const GET_BROKER_CLUSTER_INFO: i32 = 106;

    // Admin / Broker & NameServer management codes
    pub const UPDATE_AND_CREATE_SUBSCRIPTIONGROUP: i32 = 200;
    pub const GET_ALL_SUBSCRIPTIONGROUP_CONFIG: i32 = 201;
    pub const GET_TOPIC_STATS_INFO: i32 = 202;
    pub const GET_CONSUMER_CONNECTION_LIST: i32 = 203;
    pub const GET_PRODUCER_CONNECTION_LIST: i32 = 204;
    pub const WIPE_WRITE_PERM_OF_BROKER: i32 = 205;
    pub const GET_ALL_TOPIC_LIST_FROM_NAMESERVER: i32 = 206;
    pub const DELETE_SUBSCRIPTIONGROUP: i32 = 207;
    pub const GET_CONSUME_STATS: i32 = 208;
    pub const DELETE_TOPIC_IN_BROKER: i32 = 215;
    pub const DELETE_TOPIC_IN_NAMESRV: i32 = 216;
    pub const RESET_CONSUMER_CLIENT_OFFSET: i32 = 220;
    pub const INVOKE_BROKER_TO_RESET_OFFSET: i32 = 222;
    pub const GET_TOPICS_BY_CLUSTER: i32 = 224;

    // Extended mqadmin / runtime query codes
    pub const QUERY_TOPIC_CONSUME_BY_WHO: i32 = 300;
    pub const QUERY_CONSUME_TIME_SPAN: i32 = 303;
    pub const GET_SYSTEM_TOPIC_LIST_FROM_NS: i32 = 304;
    pub const GET_SYSTEM_TOPIC_LIST_FROM_BROKER: i32 = 305;
    pub const GET_CONSUMER_RUNNING_INFO: i32 = 307;
    pub const CONSUME_MESSAGE_DIRECTLY: i32 = 309;
    pub const CLONE_GROUP_OFFSET: i32 = 314;
    pub const GET_TOPIC_LIST_FROM_BROKER: i32 = 315;

    // Compact V2 / Batch / Reply produce & push codes
    pub const SEND_MESSAGE_V2: i32 = 310;
    pub const SEND_BATCH_MESSAGE: i32 = 320;
    pub const SEND_REPLY_MESSAGE: i32 = 324;
    pub const SEND_REPLY_MESSAGE_V2: i32 = 325;
    pub const PUSH_REPLY_MESSAGE_TO_CLIENT: i32 = 326;

    // RocketMQ 5.x Pop Remoting codes
    pub const POP_MESSAGE: i32 = 200_050;
    pub const ACK_MESSAGE: i32 = 200_051;
    pub const CHANGE_MESSAGE_INVISIBILITY_TIME: i32 = 200_053;
}

/// RocketMQ Remoting ResponseCodes.
pub mod response_code {
    pub const SUCCESS: i32 = 0;
    pub const SYSTEM_ERROR: i32 = 1;
    pub const SYSTEM_BUSY: i32 = 2;
    pub const REQUEST_CODE_NOT_SUPPORTED: i32 = 3;
    pub const TRANSACTION_FAILED: i32 = 4;
    pub const MESSAGE_ILLEGAL: i32 = 13;
    pub const SERVICE_NOT_AVAILABLE: i32 = 14;
    pub const NO_PERMISSION: i32 = 16;
    pub const TOPIC_NOT_EXIST: i32 = 17;
    pub const PULL_NOT_FOUND: i32 = 19;
    pub const PULL_RETRY_IMMEDIATELY: i32 = 20;
    pub const PULL_OFFSET_MOVED: i32 = 21;
    pub const QUERY_NOT_FOUND: i32 = 22;
    pub const SUBSCRIPTION_GROUP_NOT_EXIST: i32 = 26;
    pub const NO_MESSAGE: i32 = 208;
}

/// RocketMQ Remoting header serialization type (upper 8 bits of header_len_and_type).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SerializeType {
    #[default]
    Json = 0,
    RocketMq = 1,
}

impl SerializeType {
    pub fn from_byte(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::Json),
            1 => Ok(Self::RocketMq),
            other => Err(RustMqError::Protocol(format!(
                "unsupported RocketMQ Remoting SerializeType byte: {other}"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "JSON",
            Self::RocketMq => "ROCKETMQ",
        }
    }
}

/// RocketMQ Remoting Command frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotingCommand {
    pub code: i32,
    pub language: String,
    pub version: i32,
    pub opaque: i32,
    pub flag: i32,
    pub remark: Option<String>,
    pub ext_fields: BTreeMap<String, String>,
    pub serialize_type: SerializeType,
    pub body: Bytes,
}

impl RemotingCommand {
    pub fn new_request(code: i32, opaque: i32, serialize_type: SerializeType) -> Self {
        Self {
            code,
            language: "RUST".to_string(),
            version: 401,
            opaque,
            flag: 0,
            remark: None,
            ext_fields: BTreeMap::new(),
            serialize_type,
            body: Bytes::new(),
        }
    }

    pub fn new_oneway_request(code: i32, opaque: i32, serialize_type: SerializeType) -> Self {
        let mut cmd = Self::new_request(code, opaque, serialize_type);
        cmd.flag = RPC_ONEWAY_FLAG;
        cmd
    }

    /// Creates a response preserving the caller's `opaque`, `version`, and `serialize_type`.
    pub fn create_response(req: &Self, code: i32, remark: Option<String>) -> Self {
        Self {
            code,
            language: "JAVA".to_string(),
            version: req.version,
            opaque: req.opaque,
            flag: RPC_RESPONSE_FLAG,
            remark,
            ext_fields: BTreeMap::new(),
            serialize_type: req.serialize_type,
            body: Bytes::new(),
        }
    }

    pub fn is_response(&self) -> bool {
        (self.flag & RPC_RESPONSE_FLAG) != 0
    }

    pub fn is_oneway(&self) -> bool {
        (self.flag & RPC_ONEWAY_FLAG) != 0
    }

    pub fn with_ext(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.ext_fields.insert(key.into(), value.into());
        self
    }

    pub fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    /// Encodes the full RocketMQ wire frame:
    /// `[4B total_len BE][4B (serialize_type << 24 | header_len) BE][header][body]`.
    pub fn encode_frame(&self) -> Result<Bytes> {
        match self.serialize_type {
            SerializeType::Json => {
                let header_bytes = self.encode_json_header()?;
                if header_bytes.len() > 0x00FF_FFFF {
                    return Err(RustMqError::Protocol(format!(
                        "Remoting header length {} exceeds 24-bit limit",
                        header_bytes.len()
                    )));
                }
                let total_len = 4 + header_bytes.len() + self.body.len();
                if total_len > MAX_REMOTING_FRAME_SIZE {
                    return Err(RustMqError::RecordTooLarge {
                        size: total_len,
                        max_size: MAX_REMOTING_FRAME_SIZE,
                    });
                }
                let header_len_and_type = ((SerializeType::Json as u32) << 24)
                    | ((header_bytes.len() as u32) & 0x00FF_FFFF);
                let mut buf = BytesMut::with_capacity(4 + total_len);
                buf.put_u32(total_len as u32);
                buf.put_u32(header_len_and_type);
                buf.put_slice(&header_bytes);
                buf.put_slice(&self.body);
                Ok(buf.freeze())
            }
            SerializeType::RocketMq => {
                let (header_len, ext_len) = self.measure_rocketmq_header()?;
                if header_len > 0x00FF_FFFF {
                    return Err(RustMqError::Protocol(format!(
                        "Remoting header length {header_len} exceeds 24-bit limit"
                    )));
                }
                let total_len = 4 + header_len + self.body.len();
                if total_len > MAX_REMOTING_FRAME_SIZE {
                    return Err(RustMqError::RecordTooLarge {
                        size: total_len,
                        max_size: MAX_REMOTING_FRAME_SIZE,
                    });
                }
                let header_len_and_type = ((SerializeType::RocketMq as u32) << 24)
                    | ((header_len as u32) & 0x00FF_FFFF);
                let mut buf = BytesMut::with_capacity(4 + total_len);
                buf.put_u32(total_len as u32);
                buf.put_u32(header_len_and_type);
                self.write_rocketmq_header_to_buf(&mut buf, ext_len)?;
                buf.put_slice(&self.body);
                Ok(buf.freeze())
            }
        }
    }

    /// Decodes a Remoting frame given the payload AFTER the 4-byte `total_len` prefix.
    pub fn decode_payload(payload: &[u8]) -> Result<Self> {
        let (serialize_type, header_len) = Self::parse_payload_header_prefix(payload)?;
        let header_slice = &payload[4..4 + header_len];
        let body = Bytes::copy_from_slice(&payload[4 + header_len..]);

        match serialize_type {
            SerializeType::Json => Self::decode_json_header(header_slice, body),
            SerializeType::RocketMq => Self::decode_rocketmq_header(header_slice, body),
        }
    }

    /// Zero-copy variant of `decode_payload` that slices the message `body` directly out of
    /// owned `Bytes` without an extra allocation or memcpy on the Remoting read hot path.
    pub fn decode_payload_bytes(payload: Bytes) -> Result<Self> {
        let (serialize_type, header_len) = Self::parse_payload_header_prefix(&payload)?;
        let body = payload.slice(4 + header_len..);
        let header_slice = &payload[4..4 + header_len];

        match serialize_type {
            SerializeType::Json => Self::decode_json_header(header_slice, body),
            SerializeType::RocketMq => Self::decode_rocketmq_header(header_slice, body),
        }
    }

    fn parse_payload_header_prefix(payload: &[u8]) -> Result<(SerializeType, usize)> {
        if payload.len() < 4 {
            return Err(RustMqError::Protocol(
                "truncated RocketMQ Remoting frame: missing header length".into(),
            ));
        }
        let ori_header_len =
            u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
        let serialize_type = SerializeType::from_byte((ori_header_len >> 24) as u8)?;
        let header_len = (ori_header_len & 0x00FF_FFFF) as usize;

        if 4 + header_len > payload.len() {
            return Err(RustMqError::Protocol(format!(
                "Remoting header length {header_len} exceeds frame payload length {}",
                payload.len()
            )));
        }
        Ok((serialize_type, header_len))
    }

    /// Decodes a full wire frame including the leading 4-byte `total_len` prefix.
    pub fn decode_frame(frame: &[u8]) -> Result<Self> {
        if frame.len() < 4 {
            return Err(RustMqError::Protocol(
                "truncated RocketMQ frame: missing total_len".into(),
            ));
        }
        let total_len = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
        if frame.len() < 4 + total_len {
            return Err(RustMqError::Protocol(format!(
                "truncated RocketMQ frame: declared {total_len}, have {}",
                frame.len() - 4
            )));
        }
        Self::decode_payload(&frame[4..4 + total_len])
    }

    fn encode_json_header(&self) -> Result<Vec<u8>> {
        let header = JsonRemotingHeader {
            code: self.code,
            language: self.language.clone(),
            version: self.version,
            opaque: self.opaque,
            flag: self.flag,
            remark: self.remark.clone(),
            ext_fields: if self.ext_fields.is_empty() {
                None
            } else {
                Some(self.ext_fields.clone())
            },
            serialize_type_current_rpc: Some(self.serialize_type.as_str().to_string()),
        };
        serde_json::to_vec(&header)
            .map_err(|e| RustMqError::Protocol(format!("failed to encode JSON Remoting header: {e}")))
    }

    fn decode_json_header(slice: &[u8], body: Bytes) -> Result<Self> {
        let val: serde_json::Value = serde_json::from_slice(slice)
            .map_err(|e| RustMqError::Protocol(format!("invalid JSON Remoting header: {e}")))?;
        let obj = val
            .as_object()
            .ok_or_else(|| RustMqError::Protocol("JSON Remoting header must be an object".into()))?;

        let code = obj
            .get("code")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| RustMqError::Protocol("JSON Remoting header missing 'code'".into()))?
            as i32;
        let language = obj
            .get("language")
            .and_then(|v| v.as_str())
            .unwrap_or("JAVA")
            .to_string();
        let version = obj.get("version").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
        let opaque = obj.get("opaque").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
        let flag = obj.get("flag").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
        let remark = obj
            .get("remark")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);

        let mut ext_fields = BTreeMap::new();
        if let Some(ext_obj) = obj.get("extFields").and_then(|v| v.as_object()) {
            for (k, v) in ext_obj {
                let s = match v {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Null => continue,
                    other => other.to_string(),
                };
                ext_fields.insert(k.clone(), s);
            }
        }

        Ok(Self {
            code,
            language,
            version,
            opaque,
            flag,
            remark,
            ext_fields,
            serialize_type: SerializeType::Json,
            body,
        })
    }

    /// Measures `(header_len, ext_len)` for Apache RocketMQ `RocketMQSerializable` compact binary
    /// layout without allocating intermediate buffers.
    fn measure_rocketmq_header(&self) -> Result<(usize, usize)> {
        let remark_bytes = self.remark.as_deref().unwrap_or("").as_bytes();
        let mut ext_len: usize = 0;
        for (k, v) in &self.ext_fields {
            let kb = k.as_bytes();
            let vb = v.as_bytes();
            if i16::try_from(kb.len()).is_err() {
                return Err(RustMqError::Protocol(format!(
                    "extField key '{}' exceeds i16::MAX",
                    k
                )));
            }
            if i32::try_from(vb.len()).is_err() {
                return Err(RustMqError::Protocol(format!(
                    "extField value for '{}' exceeds i32::MAX",
                    k
                )));
            }
            ext_len = ext_len
                .checked_add(2 + kb.len() + 4 + vb.len())
                .ok_or_else(|| {
                    RustMqError::Protocol("RocketMQ binary header extFields exceeds i32::MAX".into())
                })?;
        }
        if i32::try_from(remark_bytes.len()).is_err() {
            return Err(RustMqError::Protocol(
                "RocketMQ binary header remark exceeds i32::MAX".into(),
            ));
        }
        if i32::try_from(ext_len).is_err() {
            return Err(RustMqError::Protocol(
                "RocketMQ binary header extFields exceeds i32::MAX".into(),
            ));
        }
        if i16::try_from(self.code).is_err() {
            return Err(RustMqError::Protocol(format!(
                "RocketMQ binary header code {} exceeds i16 range",
                self.code
            )));
        }
        if i16::try_from(self.version).is_err() {
            return Err(RustMqError::Protocol(format!(
                "RocketMQ binary header version {} exceeds i16 range",
                self.version
            )));
        }
        Ok((21 + remark_bytes.len() + ext_len, ext_len))
    }

    /// Writes Apache RocketMQ `RocketMQSerializable` compact binary header directly into `out`:
    /// `code(i16 BE) + language(u8) + version(i16 BE) + opaque(i32 BE) + flag(i32 BE) +
    ///  remarkLen(i32 BE) + remarkBytes + extFieldsLen(i32 BE) +
    ///  repeated[keyLen(i16 BE) + keyBytes + valLen(i32 BE) + valBytes]`.
    fn write_rocketmq_header_to_buf<B: BufMut>(&self, out: &mut B, ext_len: usize) -> Result<()> {
        let remark_bytes = self.remark.as_deref().unwrap_or("").as_bytes();
        out.put_i16(self.code as i16);
        out.put_u8(language_to_byte(&self.language));
        out.put_i16(self.version as i16);
        out.put_i32(self.opaque);
        out.put_i32(self.flag);
        out.put_i32(remark_bytes.len() as i32);
        out.put_slice(remark_bytes);
        out.put_i32(ext_len as i32);
        for (k, v) in &self.ext_fields {
            let kb = k.as_bytes();
            let vb = v.as_bytes();
            out.put_i16(kb.len() as i16);
            out.put_slice(kb);
            out.put_i32(vb.len() as i32);
            out.put_slice(vb);
        }
        Ok(())
    }

    fn decode_rocketmq_header(slice: &[u8], body: Bytes) -> Result<Self> {
        let mut cur = 0usize;
        let code = i32::from(read_i16(slice, &mut cur)?);
        let lang_byte = read_u8(slice, &mut cur)?;
        let language = byte_to_language(lang_byte).to_string();
        let version = i32::from(read_i16(slice, &mut cur)?);
        let opaque = read_i32(slice, &mut cur)?;
        let flag = read_i32(slice, &mut cur)?;

        let remark_len = read_i32(slice, &mut cur)?;
        if remark_len < 0 || cur + (remark_len as usize) > slice.len() {
            return Err(RustMqError::Protocol(format!(
                "invalid RocketMQ header remarkLen: {remark_len}"
            )));
        }
        let remark = if remark_len > 0 {
            let s = std::str::from_utf8(&slice[cur..cur + (remark_len as usize)])
                .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 remark: {e}")))?
                .to_string();
            cur += remark_len as usize;
            Some(s)
        } else {
            None
        };

        let ext_len = read_i32(slice, &mut cur)?;
        if ext_len < 0 || cur + (ext_len as usize) > slice.len() {
            return Err(RustMqError::Protocol(format!(
                "invalid RocketMQ header extFieldsLen: {ext_len}"
            )));
        }
        let ext_end = cur + (ext_len as usize);
        let mut ext_fields = BTreeMap::new();
        while cur < ext_end {
            let k_len = read_i16(slice, &mut cur)?;
            if k_len < 0 || cur + (k_len as usize) > ext_end {
                return Err(RustMqError::Protocol(format!(
                    "invalid extField keyLen: {k_len}"
                )));
            }
            let key = std::str::from_utf8(&slice[cur..cur + (k_len as usize)])
                .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 extField key: {e}")))?
                .to_string();
            cur += k_len as usize;

            let v_len = read_i32(slice, &mut cur)?;
            if v_len < 0 || cur + (v_len as usize) > ext_end {
                return Err(RustMqError::Protocol(format!(
                    "invalid extField valLen: {v_len}"
                )));
            }
            let val = std::str::from_utf8(&slice[cur..cur + (v_len as usize)])
                .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 extField value: {e}")))?
                .to_string();
            cur += v_len as usize;

            ext_fields.insert(key, val);
        }

        Ok(Self {
            code,
            language,
            version,
            opaque,
            flag,
            remark,
            ext_fields,
            serialize_type: SerializeType::RocketMq,
            body,
        })
    }
}

/// Slab-buffered variant of [`read_command`] that reads directly into a reusable `BytesMut`
/// without per-frame `vec![0u8; n]` zero-filling or `BufReader` intermediate copies.
pub async fn read_command_from_buf<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
) -> Result<Option<RemotingCommand>> {
    while buf.len() < 4 {
        if buf.capacity() - buf.len() < 4096 {
            buf.reserve(64 * 1024);
        }
        let n = reader.read_buf(buf).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(RustMqError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated RocketMQ Remoting frame length",
            )));
        }
    }

    let total_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if !(4..=MAX_REMOTING_FRAME_SIZE).contains(&total_len) {
        return Err(RustMqError::Protocol(format!(
            "invalid RocketMQ Remoting frame length: {total_len}"
        )));
    }

    let frame_len = 4 + total_len;
    if buf.len() < frame_len {
        let missing = frame_len - buf.len();
        if total_len <= 1024 * 1024 {
            buf.reserve(missing.max(64 * 1024));
        }
        while buf.len() < frame_len {
            if buf.capacity() - buf.len() < 4096 {
                buf.reserve((frame_len - buf.len()).min(64 * 1024));
            }
            let n = reader.read_buf(buf).await?;
            if n == 0 {
                return Err(RustMqError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated RocketMQ Remoting frame payload",
                )));
            }
        }
    }

    buf.advance(4);
    let payload = buf.split_to(total_len).freeze();
    let cmd = RemotingCommand::decode_payload_bytes(payload)?;
    Ok(Some(cmd))
}

/// Reads one length-prefixed RocketMQ Remoting frame asynchronously.
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_command<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<RemotingCommand>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(RustMqError::Io(e)),
    }
    let total_len = u32::from_be_bytes(len_buf) as usize;
    if !(4..=MAX_REMOTING_FRAME_SIZE).contains(&total_len) {
        return Err(RustMqError::Protocol(format!(
            "invalid RocketMQ Remoting frame length: {total_len}"
        )));
    }
    let payload = if total_len <= 1024 * 1024 {
        let mut buf = vec![0u8; total_len];
        reader.read_exact(&mut buf).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                RustMqError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated RocketMQ Remoting frame payload",
                ))
            } else {
                RustMqError::Io(e)
            }
        })?;
        buf
    } else {
        // Large frames read incrementally to avoid huge upfront allocations on truncated inputs.
        let mut buf = Vec::with_capacity(64 * 1024);
        reader.take(total_len as u64).read_to_end(&mut buf).await?;
        if buf.len() < total_len {
            return Err(RustMqError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated RocketMQ Remoting frame payload",
            )));
        }
        buf
    };
    let cmd = RemotingCommand::decode_payload_bytes(Bytes::from(payload))?;
    Ok(Some(cmd))
}

/// Writes one RocketMQ Remoting frame asynchronously into `writer` without flushing,
/// writing the frame header directly (stack buffer for <=512B RocketMQ headers) and streaming
/// `cmd.body` directly without copying large pull response bodies into a temporary buffer.
pub async fn write_command_buffered<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cmd: &RemotingCommand,
) -> Result<()> {
    match cmd.serialize_type {
        SerializeType::RocketMq => {
            let (header_len, ext_len) = cmd.measure_rocketmq_header()?;
            if header_len > 0x00FF_FFFF {
                return Err(RustMqError::Protocol(format!(
                    "Remoting header length {header_len} exceeds 24-bit limit"
                )));
            }
            let total_len = 4 + header_len + cmd.body.len();
            if total_len > MAX_REMOTING_FRAME_SIZE {
                return Err(RustMqError::RecordTooLarge {
                    size: total_len,
                    max_size: MAX_REMOTING_FRAME_SIZE,
                });
            }
            let header_len_and_type =
                ((SerializeType::RocketMq as u32) << 24) | ((header_len as u32) & 0x00FF_FFFF);
            let prefix_len = 8 + header_len;
            if prefix_len <= 512 {
                let mut stack_buf = [0u8; 512];
                {
                    let mut slice = &mut stack_buf[..prefix_len];
                    slice.put_u32(total_len as u32);
                    slice.put_u32(header_len_and_type);
                    cmd.write_rocketmq_header_to_buf(&mut slice, ext_len)?;
                }
                writer.write_all(&stack_buf[..prefix_len]).await?;
            } else {
                let mut hdr_buf = BytesMut::with_capacity(prefix_len);
                hdr_buf.put_u32(total_len as u32);
                hdr_buf.put_u32(header_len_and_type);
                cmd.write_rocketmq_header_to_buf(&mut hdr_buf, ext_len)?;
                writer.write_all(&hdr_buf).await?;
            }
            if !cmd.body.is_empty() {
                writer.write_all(&cmd.body).await?;
            }
            Ok(())
        }
        SerializeType::Json => {
            let header_bytes = cmd.encode_json_header()?;
            if header_bytes.len() > 0x00FF_FFFF {
                return Err(RustMqError::Protocol(format!(
                    "Remoting header length {} exceeds 24-bit limit",
                    header_bytes.len()
                )));
            }
            let total_len = 4 + header_bytes.len() + cmd.body.len();
            if total_len > MAX_REMOTING_FRAME_SIZE {
                return Err(RustMqError::RecordTooLarge {
                    size: total_len,
                    max_size: MAX_REMOTING_FRAME_SIZE,
                });
            }
            let header_len_and_type =
                ((SerializeType::Json as u32) << 24) | ((header_bytes.len() as u32) & 0x00FF_FFFF);
            let mut prefix = [0u8; 8];
            prefix[0..4].copy_from_slice(&(total_len as u32).to_be_bytes());
            prefix[4..8].copy_from_slice(&header_len_and_type.to_be_bytes());
            writer.write_all(&prefix).await?;
            writer.write_all(&header_bytes).await?;
            if !cmd.body.is_empty() {
                writer.write_all(&cmd.body).await?;
            }
            Ok(())
        }
    }
}

/// Writes one RocketMQ Remoting frame asynchronously and flushes the stream.
pub async fn write_command<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cmd: &RemotingCommand,
) -> Result<()> {
    write_command_buffered(writer, cmd).await?;
    writer.flush().await?;
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonRemotingHeader {
    code: i32,
    language: String,
    version: i32,
    opaque: i32,
    flag: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    remark: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ext_fields: Option<BTreeMap<String, String>>,
    #[serde(
        rename = "serializeTypeCurrentRPC",
        skip_serializing_if = "Option::is_none"
    )]
    serialize_type_current_rpc: Option<String>,
}

fn language_to_byte(lang: &str) -> u8 {
    match lang.to_ascii_uppercase().as_str() {
        "JAVA" => 0,
        "CPP" => 1,
        "DOTNET" => 2,
        "PYTHON" => 3,
        "DELPHI" => 4,
        "ERLANG" => 5,
        "RUBY" => 6,
        "HTTP" => 8,
        "GO" => 9,
        "PHP" => 10,
        "OMS" => 11,
        "RUST" => 12,
        _ => 7, // OTHER
    }
}

fn byte_to_language(code: u8) -> &'static str {
    match code {
        0 => "JAVA",
        1 => "CPP",
        2 => "DOTNET",
        3 => "PYTHON",
        4 => "DELPHI",
        5 => "ERLANG",
        6 => "RUBY",
        8 => "HTTP",
        9 => "GO",
        10 => "PHP",
        11 => "OMS",
        12 => "RUST",
        _ => "OTHER",
    }
}

fn read_u8(slice: &[u8], cur: &mut usize) -> Result<u8> {
    if *cur + 1 > slice.len() {
        return Err(RustMqError::Protocol(
            "unexpected EOF in RocketMQ compact header (u8)".into(),
        ));
    }
    let v = slice[*cur];
    *cur += 1;
    Ok(v)
}

fn read_i16(slice: &[u8], cur: &mut usize) -> Result<i16> {
    if *cur + 2 > slice.len() {
        return Err(RustMqError::Protocol(
            "unexpected EOF in RocketMQ compact header (i16)".into(),
        ));
    }
    let v = i16::from_be_bytes([slice[*cur], slice[*cur + 1]]);
    *cur += 2;
    Ok(v)
}

fn read_i32(slice: &[u8], cur: &mut usize) -> Result<i32> {
    if *cur + 4 > slice.len() {
        return Err(RustMqError::Protocol(
            "unexpected EOF in RocketMQ compact header (i32)".into(),
        ));
    }
    let v = i32::from_be_bytes([
        slice[*cur],
        slice[*cur + 1],
        slice[*cur + 2],
        slice[*cur + 3],
    ]);
    *cur += 4;
    Ok(v)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{RemotingCommand, SerializeType, request_code};

    #[test]
    fn remoting_codec_roundtrip_json_and_rocketmq_compact_binary() {
        for serialize_type in [SerializeType::Json, SerializeType::RocketMq] {
            let mut cmd = RemotingCommand::new_request(
                request_code::SEND_MESSAGE_V2,
                42,
                serialize_type,
            );
            cmd.language = "JAVA".to_string();
            cmd.version = 433;
            cmd.remark = Some("ok-remark".to_string());
            cmd.ext_fields.insert("a".into(), "pg-test".into());
            cmd.ext_fields.insert("b".into(), "orders".into());
            cmd.ext_fields.insert("i".into(), "TAGS\x01TagA\x02".into());
            cmd.body = Bytes::from_static(b"rocketmq-payload");

            let wire = cmd.encode_frame().unwrap();
            // Verify upper byte of header_len_and_type carries SerializeType
            assert_eq!(wire[4], serialize_type as u8);

            let decoded = RemotingCommand::decode_frame(&wire).unwrap();
            assert_eq!(decoded, cmd);

            // Zero-copy decode_payload_bytes must match decode_frame identically.
            let zero_copy = RemotingCommand::decode_payload_bytes(wire.slice(4..)).unwrap();
            assert_eq!(zero_copy, cmd);

            // Response preserves SerializeType
            let resp = RemotingCommand::create_response(&decoded, 0, None);
            assert_eq!(resp.serialize_type, serialize_type);
            assert_eq!(resp.opaque, 42);
            assert!(resp.is_response());
        }
        assert!(RemotingCommand::decode_payload_bytes(Bytes::from_static(&[0, 1])).is_err());
    }

    #[tokio::test]
    async fn read_command_from_buf_and_write_buffered_cover_stack_heap_and_json() {
        use super::{read_command_from_buf, write_command_buffered};
        use bytes::BytesMut;

        let mut wire = Vec::new();
        let small_rk = RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 1, SerializeType::RocketMq)
            .with_ext("a", "pg")
            .with_body(Bytes::from_static(b"small-body"));
        let mut large_hdr_rk =
            RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 2, SerializeType::RocketMq)
                .with_body(Bytes::from_static(b"large-hdr-body"));
        large_hdr_rk.remark = Some("r".repeat(600));
        let json_cmd = RemotingCommand::new_request(request_code::HEART_BEAT, 3, SerializeType::Json)
            .with_ext("k", "v")
            .with_body(Bytes::from_static(b"json-body"));

        write_command_buffered(&mut wire, &small_rk).await.unwrap();
        write_command_buffered(&mut wire, &large_hdr_rk).await.unwrap();
        write_command_buffered(&mut wire, &json_cmd).await.unwrap();

        let mut cursor: &[u8] = &wire;
        let mut buf = BytesMut::with_capacity(64);
        assert_eq!(read_command_from_buf(&mut cursor, &mut buf).await.unwrap().unwrap(), small_rk);
        assert_eq!(read_command_from_buf(&mut cursor, &mut buf).await.unwrap().unwrap(), large_hdr_rk);
        assert_eq!(read_command_from_buf(&mut cursor, &mut buf).await.unwrap().unwrap(), json_cmd);
        assert!(read_command_from_buf(&mut cursor, &mut buf).await.unwrap().is_none());

        // Truncated length prefix and truncated payload return IO error.
        let mut trunc_len: &[u8] = &[0, 0];
        let mut buf2 = BytesMut::new();
        assert!(read_command_from_buf(&mut trunc_len, &mut buf2).await.is_err());

        let mut trunc_body: &[u8] = &[0, 0, 0, 20, 1, 0, 0, 4];
        let mut buf3 = BytesMut::new();
        assert!(read_command_from_buf(&mut trunc_body, &mut buf3).await.is_err());
    }
}
