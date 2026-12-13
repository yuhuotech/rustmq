//! Authentic Apache RocketMQ `MessageExt` binary wire format, properties encoding,
//! zlib compression, batch message unpacking, Java `String::hashCode`, and `MessageId`.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use bytes::{BufMut, Bytes, BytesMut};
use flate2::Compression;
use flate2::read::{GzDecoder, ZlibDecoder};
use flate2::write::{GzEncoder, ZlibEncoder};
use rustmq_common::{Result, RustMqError, crc32};

use crate::constants::{
    MESSAGE_MAGIC_CODE, MESSAGE_MAGIC_CODE_V2, NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR,
    PROPERTY_TAGS, PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, SYS_FLAG_BORNHOST_V6,
    SYS_FLAG_COMPRESSED, SYS_FLAG_STOREHOST_V6,
};
use crate::types::BatchMessageItem;

/// Full RocketMQ persisted & wire message (`MessageExt`), matching Apache RocketMQ
/// `MessageDecoder` byte-for-byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageExt {
    pub topic: String,
    pub queue_id: i32,
    pub flag: i32,
    pub queue_offset: i64,
    pub physical_offset: i64,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddr,
    pub store_timestamp: i64,
    pub store_host: SocketAddr,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    pub body: Bytes,
    pub body_crc: i32,
    pub properties: BTreeMap<String, String>,
}

impl MessageExt {
    /// Returns the `TAGS` property if present.
    pub fn tags(&self) -> Option<&str> {
        self.properties.get(PROPERTY_TAGS).map(String::as_str)
    }

    /// Returns the `UNIQ_KEY` (client-generated unique message ID) if present.
    pub fn uniq_key(&self) -> Option<&str> {
        self.properties
            .get(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .map(String::as_str)
    }

    /// Returns the broker-assigned offset `MessageId` (uppercase hex of storeHost + port + physicalOffset).
    pub fn offset_msg_id(&self) -> String {
        encode_message_id(self.store_host, self.physical_offset)
    }

    /// Returns `UNIQ_KEY` if set, otherwise falls back to the broker offset `MessageId`.
    pub fn msg_id(&self) -> String {
        self.uniq_key()
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| self.offset_msg_id())
    }

    /// Computes RocketMQ `tags_code` (`i64`) using Java-exact `String::hashCode`.
    pub fn tags_code(&self) -> i64 {
        match self.tags() {
            Some(tag) if !tag.is_empty() => java_string_hash_code(tag) as i64,
            _ => 0,
        }
    }

    /// Returns the decompressed body if `SYS_FLAG_COMPRESSED` is set, or clones `body` directly.
    pub fn decompressed_body(&self) -> Result<Bytes> {
        if (self.sys_flag & SYS_FLAG_COMPRESSED) != 0 {
            let raw = decompress_zlib(&self.body)?;
            Ok(Bytes::from(raw))
        } else {
            Ok(self.body.clone())
        }
    }

    /// Compresses `self.body` using zlib, sets `SYS_FLAG_COMPRESSED`, and recomputes `body_crc`.
    pub fn compress_in_place(&mut self) -> Result<()> {
        if (self.sys_flag & SYS_FLAG_COMPRESSED) != 0 {
            return Ok(());
        }
        let compressed = compress_zlib(&self.body)?;
        self.body = Bytes::from(compressed);
        self.sys_flag |= SYS_FLAG_COMPRESSED;
        self.body_crc = crc32(&self.body) as i32;
        Ok(())
    }

    /// Encodes this message in authentic Apache RocketMQ V1 `MessageDecoder` big-endian binary format.
    pub fn encode(&self) -> Result<Bytes> {
        self.encode_mut().map(BytesMut::freeze)
    }

    /// Encodes this message into a mutable `BytesMut` buffer so callers can encode in parallel
    /// outside queue locks and patch `queue_offset`/`born_timestamp`/`store_timestamp` in place.
    pub fn encode_mut(&self) -> Result<BytesMut> {
        let topic_bytes = self.topic.as_bytes();
        if topic_bytes.len() > u8::MAX as usize {
            return Err(RustMqError::Protocol(format!(
                "RocketMQ topic length {} exceeds 255 bytes",
                topic_bytes.len()
            )));
        }

        let mut props_len: usize = 0;
        for (k, v) in &self.properties {
            if k.is_empty()
                || k.contains(NAME_VALUE_SEPARATOR)
                || k.contains(PROPERTY_SEPARATOR)
                || v.contains(NAME_VALUE_SEPARATOR)
                || v.contains(PROPERTY_SEPARATOR)
            {
                return Err(RustMqError::Protocol(
                    "RocketMQ message property key/value must not be empty or contain delimiter bytes (0x01/0x02)".into(),
                ));
            }
            props_len += k.len() + 1 + v.len() + 1;
        }
        if props_len > i16::MAX as usize {
            return Err(RustMqError::Protocol(format!(
                "RocketMQ properties length {} exceeds 32767 bytes",
                props_len
            )));
        }

        let mut sys_flag = self.sys_flag;
        let born_v6 = self.born_host.is_ipv6();
        let store_v6 = self.store_host.is_ipv6();
        if born_v6 {
            sys_flag |= SYS_FLAG_BORNHOST_V6;
        } else {
            sys_flag &= !SYS_FLAG_BORNHOST_V6;
        }
        if store_v6 {
            sys_flag |= SYS_FLAG_STOREHOST_V6;
        } else {
            sys_flag &= !SYS_FLAG_STOREHOST_V6;
        }

        let born_host_len = if born_v6 { 20 } else { 8 };
        let store_host_len = if store_v6 { 20 } else { 8 };
        let body_len = self.body.len();
        let total_size = 4 // totalSize
            + 4 // magicCode
            + 4 // bodyCRC
            + 4 // queueId
            + 4 // flag
            + 8 // queueOffset
            + 8 // physicalOffset
            + 4 // sysFlag
            + 8 // bornTimestamp
            + born_host_len
            + 8 // storeTimestamp
            + store_host_len
            + 4 // reconsumeTimes
            + 8 // preparedTransactionOffset
            + 4 // bodyLength
            + body_len
            + 1 // topicLength
            + topic_bytes.len()
            + 2 // propertiesLength
            + props_len;

        let total_size_i32 = i32::try_from(total_size).map_err(|_| {
            RustMqError::RecordTooLarge {
                size: total_size,
                max_size: i32::MAX as usize,
            }
        })?;
        let body_crc = if self.body_crc == 0 && !self.body.is_empty() {
            crc32(&self.body) as i32
        } else {
            self.body_crc
        };

        let mut buf = BytesMut::with_capacity(total_size);
        buf.put_i32(total_size_i32);
        buf.put_i32(MESSAGE_MAGIC_CODE);
        buf.put_i32(body_crc);
        buf.put_i32(self.queue_id);
        buf.put_i32(self.flag);
        buf.put_i64(self.queue_offset);
        buf.put_i64(self.physical_offset);
        buf.put_i32(sys_flag);
        buf.put_i64(self.born_timestamp);
        put_socket_addr(&mut buf, self.born_host);
        buf.put_i64(self.store_timestamp);
        put_socket_addr(&mut buf, self.store_host);
        buf.put_i32(self.reconsume_times);
        buf.put_i64(self.prepared_transaction_offset);
        buf.put_i32(body_len as i32);
        buf.put_slice(&self.body);
        buf.put_u8(topic_bytes.len() as u8);
        buf.put_slice(topic_bytes);
        buf.put_i16(props_len as i16);
        for (k, v) in &self.properties {
            buf.put_slice(k.as_bytes());
            buf.put_u8(NAME_VALUE_SEPARATOR as u8);
            buf.put_slice(v.as_bytes());
            buf.put_u8(PROPERTY_SEPARATOR as u8);
        }

        debug_assert_eq!(buf.len(), total_size);
        Ok(buf)
    }

    /// Encodes a V1 `MessageExt` directly into `buf` from raw validated `key\x01value\x02`
    /// property bytes plus up to a few extra `(key, value)` pairs without building a `BTreeMap`.
    #[allow(clippy::too_many_arguments)]
    pub fn encode_raw_props_into(
        buf: &mut BytesMut,
        topic: &str,
        queue_id: i32,
        flag: i32,
        sys_flag_in: i32,
        born_timestamp: i64,
        born_host: SocketAddr,
        store_host: SocketAddr,
        body: &[u8],
        body_crc: i32,
        raw_props: &[u8],
        extra_props: &[(&str, &str)],
    ) -> Result<usize> {
        let topic_bytes = topic.as_bytes();
        if topic_bytes.len() > u8::MAX as usize {
            return Err(RustMqError::Protocol(format!(
                "RocketMQ topic length {} exceeds 255 bytes",
                topic_bytes.len()
            )));
        }

        let need_sep = !raw_props.is_empty() && *raw_props.last().unwrap() != PROPERTY_SEPARATOR as u8;
        let mut props_len = raw_props.len() + usize::from(need_sep);
        for &(k, v) in extra_props {
            props_len += k.len() + 1 + v.len() + 1;
        }
        if props_len > i16::MAX as usize {
            return Err(RustMqError::Protocol(format!(
                "RocketMQ properties length {} exceeds 32767 bytes",
                props_len
            )));
        }

        let mut sys_flag = sys_flag_in;
        let born_v6 = born_host.is_ipv6();
        let store_v6 = store_host.is_ipv6();
        if born_v6 {
            sys_flag |= SYS_FLAG_BORNHOST_V6;
        } else {
            sys_flag &= !SYS_FLAG_BORNHOST_V6;
        }
        if store_v6 {
            sys_flag |= SYS_FLAG_STOREHOST_V6;
        } else {
            sys_flag &= !SYS_FLAG_STOREHOST_V6;
        }

        let born_host_len = if born_v6 { 20 } else { 8 };
        let store_host_len = if store_v6 { 20 } else { 8 };
        let body_len = body.len();
        let total_size = 4
            + 4
            + 4
            + 4
            + 4
            + 8
            + 8
            + 4
            + 8
            + born_host_len
            + 8
            + store_host_len
            + 4
            + 8
            + 4
            + body_len
            + 1
            + topic_bytes.len()
            + 2
            + props_len;

        let total_size_i32 = i32::try_from(total_size).map_err(|_| RustMqError::RecordTooLarge {
            size: total_size,
            max_size: i32::MAX as usize,
        })?;

        let start_len = buf.len();
        buf.reserve(total_size);
        buf.put_i32(total_size_i32);
        buf.put_i32(MESSAGE_MAGIC_CODE);
        buf.put_i32(body_crc);
        buf.put_i32(queue_id);
        buf.put_i32(flag);
        buf.put_i64(0); // queueOffset patched in place
        buf.put_i64(0); // physicalOffset patched on read
        buf.put_i32(sys_flag);
        buf.put_i64(born_timestamp);
        put_socket_addr(buf, born_host);
        buf.put_i64(0); // storeTimestamp patched in place
        put_socket_addr(buf, store_host);
        buf.put_i32(0); // reconsumeTimes
        buf.put_i64(0); // preparedTransactionOffset
        buf.put_i32(body_len as i32);
        buf.put_slice(body);
        buf.put_u8(topic_bytes.len() as u8);
        buf.put_slice(topic_bytes);
        buf.put_i16(props_len as i16);
        buf.put_slice(raw_props);
        if need_sep {
            buf.put_u8(PROPERTY_SEPARATOR as u8);
        }
        for &(k, v) in extra_props {
            buf.put_slice(k.as_bytes());
            buf.put_u8(NAME_VALUE_SEPARATOR as u8);
            buf.put_slice(v.as_bytes());
            buf.put_u8(PROPERTY_SEPARATOR as u8);
        }

        debug_assert_eq!(buf.len() - start_len, total_size);
        Ok(total_size)
    }

    /// Patches `queueOffset`, `bornTimestamp`, and `storeTimestamp` in an encoded V1 `MessageExt`
    /// buffer in O(1) without re-encoding body or properties.
    #[inline]
    pub fn patch_offsets_and_timestamps(
        buf: &mut [u8],
        queue_offset: i64,
        born_timestamp: i64,
        store_timestamp: i64,
        born_v6: bool,
    ) {
        buf[20..28].copy_from_slice(&queue_offset.to_be_bytes());
        buf[40..48].copy_from_slice(&born_timestamp.to_be_bytes());
        let store_ts_off = if born_v6 { 48 + 20 } else { 48 + 8 };
        buf[store_ts_off..store_ts_off + 8].copy_from_slice(&store_timestamp.to_be_bytes());
    }

    /// Patches `queueOffset` and `physicalOffset` in an already-encoded `MessageExt` wire record.
    /// Returns `false` if the slice header does not match a valid `MessageExt` frame.
    #[inline]
    pub fn patch_wire_queue_and_physical_offset(
        buf: &mut [u8],
        queue_offset: i64,
        physical_offset: i64,
    ) -> bool {
        if buf.len() < 36 {
            return false;
        }
        let total_size = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let magic = i32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        if total_size < 91
            || total_size as usize != buf.len()
            || (magic != MESSAGE_MAGIC_CODE && magic != MESSAGE_MAGIC_CODE_V2)
        {
            return false;
        }
        buf[20..28].copy_from_slice(&queue_offset.to_be_bytes());
        buf[28..36].copy_from_slice(&physical_offset.to_be_bytes());
        true
    }

    /// Decodes a single `MessageExt` from the start of `data`, returning `(message, bytes_consumed)`.
    pub fn decode(data: &[u8]) -> Result<(Self, usize)> {
        if data.len() < 4 {
            return Err(RustMqError::Protocol(
                "truncated MessageExt: missing totalSize".into(),
            ));
        }
        let total_size = i32::from_be_bytes([data[0], data[1], data[2], data[3]]);
        if total_size < 91 {
            return Err(RustMqError::Protocol(format!(
                "invalid MessageExt totalSize: {total_size}"
            )));
        }
        let total_usize = total_size as usize;
        if data.len() < total_usize {
            return Err(RustMqError::Protocol(format!(
                "truncated MessageExt: expected {total_usize} bytes, got {}",
                data.len()
            )));
        }

        let slice = &data[..total_usize];
        let mut cur = 4usize;

        let magic_code = read_i32(slice, &mut cur)?;
        let is_v2 = match magic_code {
            MESSAGE_MAGIC_CODE => false,
            MESSAGE_MAGIC_CODE_V2 => true,
            other => {
                return Err(RustMqError::Protocol(format!(
                    "invalid MessageExt magicCode: 0x{:08X}",
                    other as u32
                )));
            }
        };

        let body_crc = read_i32(slice, &mut cur)?;
        let queue_id = read_i32(slice, &mut cur)?;
        let flag = read_i32(slice, &mut cur)?;
        let queue_offset = read_i64(slice, &mut cur)?;
        let physical_offset = read_i64(slice, &mut cur)?;
        let sys_flag = read_i32(slice, &mut cur)?;
        let born_timestamp = read_i64(slice, &mut cur)?;
        let born_host = read_socket_addr(slice, &mut cur, (sys_flag & SYS_FLAG_BORNHOST_V6) != 0)?;
        let store_timestamp = read_i64(slice, &mut cur)?;
        let store_host =
            read_socket_addr(slice, &mut cur, (sys_flag & SYS_FLAG_STOREHOST_V6) != 0)?;
        let reconsume_times = read_i32(slice, &mut cur)?;
        let prepared_transaction_offset = read_i64(slice, &mut cur)?;

        let body_len = read_i32(slice, &mut cur)?;
        if body_len < 0 || cur.checked_add(body_len as usize).is_none_or(|end| end > total_usize) {
            return Err(RustMqError::Protocol(format!(
                "invalid MessageExt bodyLength: {body_len}"
            )));
        }
        let body = Bytes::copy_from_slice(&slice[cur..cur + (body_len as usize)]);
        cur += body_len as usize;

        if body_crc != 0 {
            let computed = crc32(&body) as i32;
            if computed != body_crc {
                return Err(RustMqError::StorageCorrupt(format!(
                    "MessageExt bodyCRC mismatch: expected 0x{:08X}, computed 0x{:08X}",
                    body_crc as u32, computed as u32
                )));
            }
        }

        let topic_len = if is_v2 {
            let raw = read_i16(slice, &mut cur)?;
            if raw < 0 {
                return Err(RustMqError::Protocol(format!(
                    "invalid MessageExt V2 topicLength: {raw}"
                )));
            }
            raw as usize
        } else {
            read_u8(slice, &mut cur)? as usize
        };
        if cur.checked_add(topic_len).is_none_or(|end| end > total_usize) {
            return Err(RustMqError::Protocol(format!(
                "invalid MessageExt topicLength: {topic_len}"
            )));
        }
        let topic = std::str::from_utf8(&slice[cur..cur + topic_len])
            .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 topic: {e}")))?
            .to_string();
        cur += topic_len;

        let props_len_raw = read_i16(slice, &mut cur)?;
        if props_len_raw < 0 || cur + (props_len_raw as usize) > total_usize {
            return Err(RustMqError::Protocol(format!(
                "invalid MessageExt propertiesLength: {props_len_raw}"
            )));
        }
        let props_len = props_len_raw as usize;
        let properties = if props_len > 0 {
            let props_str = std::str::from_utf8(&slice[cur..cur + props_len])
                .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 properties: {e}")))?;
            decode_properties(props_str)
        } else {
            BTreeMap::new()
        };
        cur += props_len;

        if cur != total_usize {
            return Err(RustMqError::Protocol(format!(
                "MessageExt length mismatch: parsed {cur} bytes, header declared {total_usize}"
            )));
        }

        Ok((
            Self {
                topic,
                queue_id,
                flag,
                queue_offset,
                physical_offset,
                sys_flag,
                born_timestamp,
                born_host,
                store_timestamp,
                store_host,
                reconsume_times,
                prepared_transaction_offset,
                body,
                body_crc,
                properties,
            },
            total_usize,
        ))
    }

    /// Decodes a sequence of concatenated `MessageExt` frames (as returned in `PULL_MESSAGE` body).
    pub fn decode_many(mut data: &[u8]) -> Result<Vec<Self>> {
        let mut out = Vec::new();
        while !data.is_empty() {
            let (msg, consumed) = Self::decode(data)?;
            out.push(msg);
            data = &data[consumed..];
        }
        Ok(out)
    }
}

/// Validates that message properties contain no empty keys or wire separator bytes (`0x01`/`0x02`).
pub fn validate_properties(props: &BTreeMap<String, String>) -> crate::types::BrokerResult<()> {
    for (k, v) in props {
        if k.is_empty()
            || k.contains(NAME_VALUE_SEPARATOR)
            || k.contains(PROPERTY_SEPARATOR)
            || v.contains(NAME_VALUE_SEPARATOR)
            || v.contains(PROPERTY_SEPARATOR)
        {
            return Err(crate::types::BrokerError::InvalidArgument(
                "message property key/value must not be empty or contain wire delimiter bytes (0x01/0x02)".into(),
            ));
        }
    }
    Ok(())
}

/// Encodes RocketMQ properties map to `key\x01value\x02` wire format.
pub fn encode_properties(props: &BTreeMap<String, String>) -> String {
    if props.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for (k, v) in props {
        out.push_str(k);
        out.push(NAME_VALUE_SEPARATOR);
        out.push_str(v);
        out.push(PROPERTY_SEPARATOR);
    }
    out
}

/// Decodes RocketMQ properties wire string (`key\x01value\x02`) into a `BTreeMap`.
pub fn decode_properties(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    if raw.is_empty() {
        return map;
    }
    for entry in raw.split(PROPERTY_SEPARATOR) {
        if entry.is_empty() {
            continue;
        }
        if let Some((k, v)) = entry.split_once(NAME_VALUE_SEPARATOR) {
            map.insert(k.to_string(), v.to_string());
        }
    }
    map
}

/// Exact Java `java.lang.String.hashCode()` implementation (UTF-16 code units, `h = 31*h + c`).
pub fn java_string_hash_code(s: &str) -> i32 {
    let mut h: i32 = 0;
    for unit in s.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(i32::from(unit));
    }
    h
}

/// Appends an authentic RocketMQ offset `MessageId` directly into `out` without extra allocation.
#[inline]
pub fn encode_message_id_into(store_host: SocketAddr, physical_offset: i64, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut raw = [0u8; 28];
    let len = match store_host.ip() {
        IpAddr::V4(v4) => {
            raw[0..4].copy_from_slice(&v4.octets());
            raw[4..8].copy_from_slice(&(i32::from(store_host.port())).to_be_bytes());
            raw[8..16].copy_from_slice(&physical_offset.to_be_bytes());
            16
        }
        IpAddr::V6(v6) => {
            raw[0..16].copy_from_slice(&v6.octets());
            raw[16..20].copy_from_slice(&(i32::from(store_host.port())).to_be_bytes());
            raw[20..28].copy_from_slice(&physical_offset.to_be_bytes());
            28
        }
    };
    out.reserve(len * 2);
    for &b in &raw[..len] {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
}

/// Authentic RocketMQ offset `MessageId`: uppercase hex of
/// `storeHost(4B IPv4 or 16B IPv6) + port(4B BE) + commitLogOffset(8B BE)`.
pub fn encode_message_id(store_host: SocketAddr, physical_offset: i64) -> String {
    let mut out = String::with_capacity(if store_host.is_ipv6() { 56 } else { 32 });
    encode_message_id_into(store_host, physical_offset, &mut out);
    out
}

/// Decodes an authentic RocketMQ offset `MessageId` (32 hex chars for IPv4, 56 hex chars for IPv6).
pub fn decode_message_id(msg_id: &str) -> Result<(SocketAddr, i64)> {
    let raw = hex::decode(msg_id)
        .map_err(|e| RustMqError::Protocol(format!("invalid MessageId hex '{msg_id}': {e}")))?;
    match raw.len() {
        16 => {
            let ip = Ipv4Addr::new(raw[0], raw[1], raw[2], raw[3]);
            let port_i32 = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
            let port = u16::try_from(port_i32).map_err(|_| {
                RustMqError::Protocol(format!("invalid port {port_i32} in MessageId"))
            })?;
            let offset = i64::from_be_bytes(raw[8..16].try_into().unwrap());
            Ok((SocketAddr::new(IpAddr::V4(ip), port), offset))
        }
        28 => {
            let octets: [u8; 16] = raw[0..16].try_into().unwrap();
            let ip = Ipv6Addr::from(octets);
            let port_i32 = i32::from_be_bytes([raw[16], raw[17], raw[18], raw[19]]);
            let port = u16::try_from(port_i32).map_err(|_| {
                RustMqError::Protocol(format!("invalid port {port_i32} in MessageId"))
            })?;
            let offset = i64::from_be_bytes(raw[20..28].try_into().unwrap());
            Ok((SocketAddr::new(IpAddr::V6(ip), port), offset))
        }
        len => Err(RustMqError::Protocol(format!(
            "invalid MessageId byte length {len}: expected 16 (IPv4) or 28 (IPv6)"
        ))),
    }
}

/// Compresses bytes using zlib (matching Java `java.util.zip.Deflater`).
pub fn compress_zlib(data: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data)?;
    Ok(encoder.finish()?)
}

/// Maximum allowed decompressed zlib payload size (64 MiB) to guard against decompression bombs.
const MAX_ZLIB_DECOMPRESS_BYTES: usize = 64 * 1024 * 1024;

/// Decompresses zlib bytes (matching Java `java.util.zip.Inflater`) with a hard output cap.
pub fn decompress_zlib(data: &[u8]) -> Result<Vec<u8>> {
    let decoder = ZlibDecoder::new(data);
    let mut limited = decoder.take((MAX_ZLIB_DECOMPRESS_BYTES + 1) as u64);
    let mut out = Vec::new();
    limited.read_to_end(&mut out)?;
    if out.len() > MAX_ZLIB_DECOMPRESS_BYTES {
        return Err(RustMqError::RecordTooLarge {
            size: out.len(),
            max_size: MAX_ZLIB_DECOMPRESS_BYTES,
        });
    }
    Ok(out)
}

/// Compresses bytes using RFC 1952 GZIP (used by RocketMQ 5.x gRPC `Encoding::Gzip`).
pub fn compress_gzip(data: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data)?;
    Ok(encoder.finish()?)
}

/// Decompresses RFC 1952 GZIP bytes with a hard output cap against decompression bombs.
pub fn decompress_gzip(data: &[u8]) -> Result<Vec<u8>> {
    decompress_gzip_bounded(data, MAX_ZLIB_DECOMPRESS_BYTES)
}

/// Decompresses RFC 1952 GZIP bytes enforcing a caller-specified `max_bytes` decompressed cap.
pub fn decompress_gzip_bounded(data: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let cap = max_bytes.min(MAX_ZLIB_DECOMPRESS_BYTES);
    let decoder = GzDecoder::new(data);
    let mut limited = decoder.take((cap.saturating_add(1)) as u64);
    let mut out = Vec::new();
    limited.read_to_end(&mut out)?;
    if out.len() > cap {
        return Err(RustMqError::RecordTooLarge {
            size: out.len(),
            max_size: cap,
        });
    }
    Ok(out)
}

/// Transcodes RocketMQ 5.x gRPC GZIP payload to 4.x/CommitLog ZLIB format.
pub fn gzip_to_zlib(data: &[u8]) -> Result<Vec<u8>> {
    gzip_to_zlib_bounded(data, MAX_ZLIB_DECOMPRESS_BYTES)
}

/// Transcodes RocketMQ 5.x gRPC GZIP payload to ZLIB while enforcing `max_decompressed_bytes`.
pub fn gzip_to_zlib_bounded(data: &[u8], max_decompressed_bytes: usize) -> Result<Vec<u8>> {
    let raw = decompress_gzip_bounded(data, max_decompressed_bytes)?;
    compress_zlib(&raw)
}

/// Transcodes CommitLog ZLIB payload to RocketMQ 5.x gRPC GZIP format.
pub fn zlib_to_gzip(data: &[u8]) -> Result<Vec<u8>> {
    // Pass through legacy records already stored in GZIP format.
    if data.len() >= 2 && data[0] == 0x1f && data[1] == 0x8b {
        return Ok(data.to_vec());
    }
    let raw = decompress_zlib(data)?;
    compress_gzip(&raw)
}

/// Encodes messages into RocketMQ's `SEND_BATCH_MESSAGE` wire body format (`MessageDecoder.encodeMessages`).
///
/// Each item layout (big-endian):
/// `totalSize(4B) + magicCode(4B=0) + bodyCRC(4B=0) + flag(4B) + bodyLen(4B) + body + propsLen(2B) + props`.
pub fn encode_batch_messages(items: &[BatchMessageItem]) -> Result<Bytes> {
    let mut buf = BytesMut::new();
    for item in items {
        validate_properties(&item.properties).map_err(|e| RustMqError::Protocol(e.to_string()))?;
        let props_str = encode_properties(&item.properties);
        let props_bytes = props_str.as_bytes();
        if props_bytes.len() > i16::MAX as usize {
            return Err(RustMqError::Protocol(
                "batch item properties exceed 32767 bytes".into(),
            ));
        }
        let store_size = 4 + 4 + 4 + 4 + 4 + item.body.len() + 2 + props_bytes.len();
        let store_size_i32 = i32::try_from(store_size).map_err(|_| {
            RustMqError::RecordTooLarge {
                size: store_size,
                max_size: i32::MAX as usize,
            }
        })?;
        buf.put_i32(store_size_i32);
        buf.put_i32(0); // magicCode
        buf.put_i32(0); // bodyCRC
        buf.put_i32(item.flag);
        buf.put_i32(item.body.len() as i32);
        buf.put_slice(&item.body);
        buf.put_i16(props_bytes.len() as i16);
        buf.put_slice(props_bytes);
    }
    Ok(buf.freeze())
}

/// Borrowed wire slice for a single item inside a RocketMQ `SEND_BATCH_MESSAGE` payload.
#[derive(Debug, Clone, Copy)]
pub struct RawBatchItem<'a> {
    pub flag: i32,
    pub body: &'a [u8],
    pub props_str: &'a str,
}

/// Zero-allocation parser for RocketMQ `SEND_BATCH_MESSAGE` payloads returning borrowed body and
/// property string slices.
pub fn parse_raw_batch_items(data: &[u8]) -> Result<Vec<RawBatchItem<'_>>> {
    let mut items = Vec::with_capacity(16);
    let mut cur = 0usize;
    while cur < data.len() {
        let item_start = cur;
        let total_size = read_i32(data, &mut cur)?;
        if total_size < 22 {
            return Err(RustMqError::Protocol(format!(
                "invalid batch message item totalSize: {total_size}"
            )));
        }
        let item_end = item_start + (total_size as usize);
        if item_end > data.len() {
            return Err(RustMqError::Protocol(format!(
                "truncated batch message item: expected end {item_end}, len {}",
                data.len()
            )));
        }
        let _magic = read_i32(data, &mut cur)?;
        let _crc = read_i32(data, &mut cur)?;
        let flag = read_i32(data, &mut cur)?;
        let body_len = read_i32(data, &mut cur)?;
        if body_len < 0 || cur + (body_len as usize) > item_end {
            return Err(RustMqError::Protocol(format!(
                "invalid batch item bodyLength: {body_len}"
            )));
        }
        let body = &data[cur..cur + (body_len as usize)];
        cur += body_len as usize;

        let props_len = read_i16(data, &mut cur)?;
        if props_len < 0 || cur + (props_len as usize) > item_end {
            return Err(RustMqError::Protocol(format!(
                "invalid batch item propertiesLength: {props_len}"
            )));
        }
        let props_str = std::str::from_utf8(&data[cur..cur + (props_len as usize)])
            .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 batch properties: {e}")))?;
        cur += props_len as usize;

        if cur != item_end {
            return Err(RustMqError::Protocol(format!(
                "batch item size mismatch: consumed {}, declared {total_size}",
                cur - item_start
            )));
        }

        items.push(RawBatchItem {
            flag,
            body,
            props_str,
        });
    }
    Ok(items)
}

/// Unpacks RocketMQ `SEND_BATCH_MESSAGE` payload into individual `BatchMessageItem` records.
pub fn decode_batch_messages(data: &[u8]) -> Result<Vec<BatchMessageItem>> {
    decode_batch_messages_impl(data, |start, end| Bytes::copy_from_slice(&data[start..end]))
}

/// Zero-copy variant of `decode_batch_messages` that slices each item's `body` directly from `Bytes`.
pub fn decode_batch_messages_bytes(data: &Bytes) -> Result<Vec<BatchMessageItem>> {
    decode_batch_messages_impl(data.as_ref(), |start, end| data.slice(start..end))
}

fn decode_batch_messages_impl<F>(data: &[u8], mut slice_body: F) -> Result<Vec<BatchMessageItem>>
where
    F: FnMut(usize, usize) -> Bytes,
{
    let mut items = Vec::new();
    let mut cur = 0usize;
    while cur < data.len() {
        let item_start = cur;
        let total_size = read_i32(data, &mut cur)?;
        if total_size < 22 {
            return Err(RustMqError::Protocol(format!(
                "invalid batch message item totalSize: {total_size}"
            )));
        }
        let item_end = item_start + (total_size as usize);
        if item_end > data.len() {
            return Err(RustMqError::Protocol(format!(
                "truncated batch message item: expected end {item_end}, len {}",
                data.len()
            )));
        }
        let _magic = read_i32(data, &mut cur)?;
        let _crc = read_i32(data, &mut cur)?;
        let flag = read_i32(data, &mut cur)?;
        let body_len = read_i32(data, &mut cur)?;
        if body_len < 0 || cur + (body_len as usize) > item_end {
            return Err(RustMqError::Protocol(format!(
                "invalid batch item bodyLength: {body_len}"
            )));
        }
        let body = slice_body(cur, cur + (body_len as usize));
        cur += body_len as usize;

        let props_len = read_i16(data, &mut cur)?;
        if props_len < 0 || cur + (props_len as usize) > item_end {
            return Err(RustMqError::Protocol(format!(
                "invalid batch item propertiesLength: {props_len}"
            )));
        }
        let props_str = std::str::from_utf8(&data[cur..cur + (props_len as usize)])
            .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 batch properties: {e}")))?;
        let properties = decode_properties(props_str);
        cur += props_len as usize;

        if cur != item_end {
            return Err(RustMqError::Protocol(format!(
                "batch item size mismatch: consumed {}, declared {total_size}",
                cur - item_start
            )));
        }

        items.push(BatchMessageItem {
            flag,
            body,
            properties,
        });
    }
    Ok(items)
}

fn put_socket_addr(buf: &mut BytesMut, addr: SocketAddr) {
    match addr.ip() {
        IpAddr::V4(v4) => buf.put_slice(&v4.octets()),
        IpAddr::V6(v6) => buf.put_slice(&v6.octets()),
    }
    buf.put_i32(i32::from(addr.port()));
}

fn read_socket_addr(data: &[u8], cur: &mut usize, is_v6: bool) -> Result<SocketAddr> {
    let ip = if is_v6 {
        if *cur + 16 > data.len() {
            return Err(RustMqError::Protocol("truncated IPv6 host in MessageExt".into()));
        }
        let octets: [u8; 16] = data[*cur..*cur + 16].try_into().unwrap();
        *cur += 16;
        IpAddr::V6(Ipv6Addr::from(octets))
    } else {
        if *cur + 4 > data.len() {
            return Err(RustMqError::Protocol("truncated IPv4 host in MessageExt".into()));
        }
        let ip = Ipv4Addr::new(data[*cur], data[*cur + 1], data[*cur + 2], data[*cur + 3]);
        *cur += 4;
        IpAddr::V4(ip)
    };
    let port_i32 = read_i32(data, cur)?;
    let port = u16::try_from(port_i32)
        .map_err(|_| RustMqError::Protocol(format!("invalid socket port {port_i32} in MessageExt")))?;
    Ok(SocketAddr::new(ip, port))
}

fn read_u8(data: &[u8], cur: &mut usize) -> Result<u8> {
    if *cur + 1 > data.len() {
        return Err(RustMqError::Protocol("unexpected EOF reading u8".into()));
    }
    let v = data[*cur];
    *cur += 1;
    Ok(v)
}

fn read_i16(data: &[u8], cur: &mut usize) -> Result<i16> {
    if *cur + 2 > data.len() {
        return Err(RustMqError::Protocol("unexpected EOF reading i16".into()));
    }
    let v = i16::from_be_bytes([data[*cur], data[*cur + 1]]);
    *cur += 2;
    Ok(v)
}

fn read_i32(data: &[u8], cur: &mut usize) -> Result<i32> {
    if *cur + 4 > data.len() {
        return Err(RustMqError::Protocol("unexpected EOF reading i32".into()));
    }
    let v = i32::from_be_bytes([data[*cur], data[*cur + 1], data[*cur + 2], data[*cur + 3]]);
    *cur += 4;
    Ok(v)
}

fn read_i64(data: &[u8], cur: &mut usize) -> Result<i64> {
    if *cur + 8 > data.len() {
        return Err(RustMqError::Protocol("unexpected EOF reading i64".into()));
    }
    let v = i64::from_be_bytes(data[*cur..*cur + 8].try_into().unwrap());
    *cur += 8;
    Ok(v)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;

    use bytes::Bytes;
    use rustmq_common::crc32;

    use super::{
        MessageExt, compress_zlib, decode_batch_messages, decode_message_id, decode_properties,
        decompress_zlib, encode_batch_messages, encode_message_id, encode_properties,
        java_string_hash_code,
    };
    use crate::constants::{MESSAGE_MAGIC_CODE, PROPERTY_KEYS, PROPERTY_TAGS, SYS_FLAG_COMPRESSED};
    use crate::types::BatchMessageItem;

    #[test]
    fn message_ext_binary_roundtrip_and_crc_and_zlib() {
        let mut props = BTreeMap::new();
        props.insert(PROPERTY_TAGS.to_string(), "TagA".to_string());
        props.insert(PROPERTY_KEYS.to_string(), "order-42".to_string());

        let raw_body = Bytes::from_static(b"hello rocketmq binary wire format payload repeated payload");
        let mut msg = MessageExt {
            topic: "orders-topic".to_string(),
            queue_id: 3,
            flag: 7,
            queue_offset: 1024,
            physical_offset: 65536,
            sys_flag: 0,
            born_timestamp: 1_700_000_000_000,
            born_host: "127.0.0.1:54321".parse::<SocketAddr>().unwrap(),
            store_timestamp: 1_700_000_000_123,
            store_host: "10.0.0.5:10911".parse::<SocketAddr>().unwrap(),
            reconsume_times: 2,
            prepared_transaction_offset: 4096,
            body: raw_body.clone(),
            body_crc: crc32(&raw_body) as i32,
            properties: props,
        };

        // Uncompressed IPv4 round-trip
        let wire = msg.encode().unwrap();
        assert_eq!(i32::from_be_bytes(wire[0..4].try_into().unwrap()) as usize, wire.len());
        assert_eq!(i32::from_be_bytes(wire[4..8].try_into().unwrap()), MESSAGE_MAGIC_CODE);
        let (decoded, consumed) = MessageExt::decode(&wire).unwrap();
        assert_eq!(consumed, wire.len());
        assert_eq!(decoded, msg);

        // Zlib compressed round-trip
        msg.compress_in_place().unwrap();
        assert_ne!(msg.sys_flag & SYS_FLAG_COMPRESSED, 0);
        let wire_z = msg.encode().unwrap();
        let (decoded_z, _) = MessageExt::decode(&wire_z).unwrap();
        assert_eq!(decoded_z.decompressed_body().unwrap(), raw_body);

        // IPv6 host round-trip
        msg.born_host = "[::1]:55555".parse().unwrap();
        msg.store_host = "[2001:db8::1]:10911".parse().unwrap();
        let wire_v6 = msg.encode().unwrap();
        let (decoded_v6, _) = MessageExt::decode(&wire_v6).unwrap();
        assert_eq!(decoded_v6.born_host, msg.born_host);
        assert_eq!(decoded_v6.store_host, msg.store_host);
    }

    #[test]
    fn properties_and_java_hashcode_and_message_id() {
        let mut props = BTreeMap::new();
        props.insert("TAGS".into(), "TagA".into());
        props.insert("k2".into(), "v2".into());
        let encoded = encode_properties(&props);
        assert_eq!(encoded, "TAGS\x01TagA\x02k2\x01v2\x02");
        assert_eq!(decode_properties(&encoded), props);

        // Exact Java String.hashCode() values
        assert_eq!(java_string_hash_code(""), 0);
        assert_eq!(java_string_hash_code("TagA"), 2_598_919);
        assert_eq!(java_string_hash_code("hello"), 99_162_322);

        let v4: SocketAddr = "127.0.0.1:10911".parse().unwrap();
        let id4 = encode_message_id(v4, 0x0102_0304_0506_0708);
        assert_eq!(id4.len(), 32);
        assert_eq!(decode_message_id(&id4).unwrap(), (v4, 0x0102_0304_0506_0708));

        let v6: SocketAddr = "[::1]:10911".parse().unwrap();
        let id6 = encode_message_id(v6, 999_999);
        assert_eq!(id6.len(), 56);
        assert_eq!(decode_message_id(&id6).unwrap(), (v6, 999_999));

        let c = compress_zlib(b"rustmq-zlib-check").unwrap();
        assert_eq!(decompress_zlib(&c).unwrap(), b"rustmq-zlib-check");
    }

    #[test]
    fn batch_message_pack_unpack_roundtrip() {
        let mut p1 = BTreeMap::new();
        p1.insert("TAGS".into(), "T1".into());
        let mut p2 = BTreeMap::new();
        p2.insert("TAGS".into(), "T2".into());

        let items = vec![
            BatchMessageItem {
                flag: 0,
                body: Bytes::from_static(b"msg-1"),
                properties: p1,
            },
            BatchMessageItem {
                flag: 1,
                body: Bytes::from_static(b"msg-2-longer"),
                properties: p2,
            },
        ];
        let encoded = encode_batch_messages(&items).unwrap();
        let decoded = decode_batch_messages(&encoded).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].body, Bytes::from_static(b"msg-1"));
        assert_eq!(decoded[0].properties.get("TAGS").map(String::as_str), Some("T1"));
        assert_eq!(decoded[1].flag, 1);
        assert_eq!(decoded[1].body, Bytes::from_static(b"msg-2-longer"));
        assert_eq!(decoded[1].properties.get("TAGS").map(String::as_str), Some("T2"));
    }

    #[test]
    fn decode_rejects_negative_v2_topic_len_bad_crc_and_zlib_bomb() {
        // 1) Crafted V2 MessageExt with negative i16 topic_len (-1) must return Err, never panic.
        let addr: SocketAddr = "127.0.0.1:10911".parse().unwrap();
        let mut props = BTreeMap::new();
        props.insert("k".into(), "v".into());
        let msg = MessageExt {
            topic: "t".into(),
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
            body: Bytes::from_static(b"ok"),
            body_crc: 0,
            properties: props,
        };
        let mut wire = msg.encode().unwrap().to_vec();
        // Flip magic code to V2 and overwrite topic_len bytes with 0xFF 0xFF (-1i16).
        wire[4..8].copy_from_slice(&super::MESSAGE_MAGIC_CODE_V2.to_be_bytes());
        let body_pos = wire.windows(2).position(|w| w == b"ok").unwrap();
        let topic_len_pos = body_pos + 2;
        wire[topic_len_pos] = 0xFF;
        wire[topic_len_pos + 1] = 0xFF;
        assert!(
            MessageExt::decode(&wire).is_err(),
            "negative V2 topic_len must return Err without panic"
        );

        // 2) Corrupted body_crc must be rejected when body_crc != 0.
        let mut corrupted = msg.encode().unwrap().to_vec();
        corrupted[8] ^= 0xFF; // flip byte in bodyCRC
        assert!(
            MessageExt::decode(&corrupted).is_err(),
            "corrupted bodyCRC must fail verification on decode"
        );

        // 3) Zlib decompression bomb exceeding 64 MiB must be rejected.
        let zeros = vec![0u8; 65 * 1024 * 1024];
        let bomb = compress_zlib(&zeros).unwrap();
        assert!(
            decompress_zlib(&bomb).is_err(),
            "zlib bomb > 64 MiB must be rejected"
        );
    }

    #[test]
    fn message_ext_encode_decode_errors_v2_and_helpers() {
        let addr: SocketAddr = "127.0.0.1:10911".parse().unwrap();
        let make_msg = || MessageExt {
            topic: "orders".into(),
            queue_id: 1,
            flag: 0,
            queue_offset: 7,
            physical_offset: 256,
            sys_flag: 0,
            born_timestamp: 1_700_000_000_000,
            born_host: addr,
            store_timestamp: 1_700_000_000_001,
            store_host: addr,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: Bytes::from_static(b"hello"),
            body_crc: 0,
            properties: BTreeMap::new(),
        };

        // Uncompressed decompressed_body(), idempotent compress_in_place(), tags_code=0, msg_id fallback.
        let mut m = make_msg();
        assert_eq!(m.decompressed_body().unwrap(), Bytes::from_static(b"hello"));
        assert_eq!(m.tags_code(), 0);
        assert_eq!(m.msg_id(), m.offset_msg_id());
        m.compress_in_place().unwrap();
        let compressed_copy = m.body.clone();
        m.compress_in_place().unwrap();
        assert_eq!(m.body, compressed_copy);

        // Encode errors: topic > 255 bytes, invalid property key/value, properties > 32767 bytes.
        let mut long_topic = make_msg();
        long_topic.topic = "t".repeat(256);
        assert!(long_topic.encode().is_err());

        for (k, v) in [
            ("", "v"),
            ("k\x01", "v"),
            ("k\x02", "v"),
            ("k", "v\x01"),
            ("k", "v\x02"),
        ] {
            let mut bad_prop = make_msg();
            bad_prop.properties.insert(k.into(), v.into());
            assert!(bad_prop.encode().is_err());
            assert!(super::validate_properties(&bad_prop.properties).is_err());
        }

        let mut huge_props = make_msg();
        huge_props.properties.insert("big".into(), "x".repeat(33_000));
        assert!(huge_props.encode().is_err());

        // Empty properties encode/decode & malformed properties entry without '\x01'.
        assert_eq!(encode_properties(&BTreeMap::new()), "");
        assert!(decode_properties("").is_empty());
        let partial = decode_properties("orphan\x02k1\x01v1\x02");
        assert_eq!(partial.len(), 1);
        assert_eq!(partial.get("k1").map(String::as_str), Some("v1"));

        // Encode/decode with empty properties + body_crc == 0 on wire (skips CRC check).
        let empty_prop_msg = make_msg();
        let mut wire0 = empty_prop_msg.encode().unwrap().to_vec();
        wire0[8..12].copy_from_slice(&0i32.to_be_bytes()); // body_crc = 0
        let (dec0, consumed0) = MessageExt::decode(&wire0).unwrap();
        assert_eq!(consumed0, wire0.len());
        assert!(dec0.properties.is_empty());
        assert_eq!(dec0.body_crc, 0);

        // Valid RocketMQ V2 MessageExt (2-byte big-endian topic length).
        let mut v2_wire = Vec::new();
        let v1_wire = empty_prop_msg.encode().unwrap();
        // Copy header through body (totalSize + 1 extra byte for 2-byte topic len).
        let body_end = v1_wire.len() - (1 + empty_prop_msg.topic.len() + 2);
        let v2_total = (v1_wire.len() + 1) as i32;
        v2_wire.extend_from_slice(&v2_total.to_be_bytes());
        v2_wire.extend_from_slice(&super::MESSAGE_MAGIC_CODE_V2.to_be_bytes());
        v2_wire.extend_from_slice(&v1_wire[8..body_end]);
        v2_wire.extend_from_slice(&(empty_prop_msg.topic.len() as i16).to_be_bytes());
        v2_wire.extend_from_slice(empty_prop_msg.topic.as_bytes());
        v2_wire.extend_from_slice(&0i16.to_be_bytes());
        let (dec_v2, consumed_v2) = MessageExt::decode(&v2_wire).unwrap();
        assert_eq!(consumed_v2, v2_wire.len());
        assert_eq!(dec_v2.topic, "orders");
        assert_eq!(dec_v2.body, Bytes::from_static(b"hello"));

        // decode_many round-trip on 2 concatenated frames.
        let mut concat = v1_wire.to_vec();
        concat.extend_from_slice(&v2_wire);
        let many = MessageExt::decode_many(&concat).unwrap();
        assert_eq!(many.len(), 2);

        // Decode error paths: <4 bytes, total_size < 91, truncated frame, bad magic,
        // bad body_len, bad topic_len, bad props_len, trailing bytes inside total_size,
        // truncated IPv6 host inside minimum 91-byte frame.
        assert!(MessageExt::decode(&[0, 1]).is_err());
        assert!(MessageExt::decode(&40i32.to_be_bytes()).is_err());
        assert!(MessageExt::decode(&v1_wire[..v1_wire.len() - 1]).is_err());

        let mut bad_magic = v1_wire.to_vec();
        bad_magic[4..8].copy_from_slice(&0x1234_5678i32.to_be_bytes());
        assert!(MessageExt::decode(&bad_magic).is_err());

        // bodyLength offset for IPv4/IPv4 is 4+4+4+4+4+8+8+4+8+8+8+8+4+8 = 84
        let mut bad_body_len = v1_wire.to_vec();
        bad_body_len[84..88].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(MessageExt::decode(&bad_body_len).is_err());
        bad_body_len[84..88].copy_from_slice(&9999i32.to_be_bytes());
        assert!(MessageExt::decode(&bad_body_len).is_err());

        // topic_len overflow beyond total_size.
        let mut bad_topic_len = v1_wire.to_vec();
        bad_topic_len[body_end] = 250;
        assert!(MessageExt::decode(&bad_topic_len).is_err());

        // props_len negative & overflow.
        let props_len_pos = v1_wire.len() - 2;
        let mut bad_props_neg = v1_wire.to_vec();
        bad_props_neg[props_len_pos..props_len_pos + 2].copy_from_slice(&(-1i16).to_be_bytes());
        assert!(MessageExt::decode(&bad_props_neg).is_err());
        let mut bad_props_ovf = v1_wire.to_vec();
        bad_props_ovf[props_len_pos..props_len_pos + 2].copy_from_slice(&50i16.to_be_bytes());
        assert!(MessageExt::decode(&bad_props_ovf).is_err());

        // Declared totalSize larger than actual consumed fields (trailing garbage inside frame).
        let mut trailing = v1_wire.to_vec();
        trailing.push(0xAA);
        let new_total = trailing.len() as i32;
        trailing[0..4].copy_from_slice(&new_total.to_be_bytes());
        assert!(MessageExt::decode(&trailing).is_err());

        // IPv6 flag set on a minimal 91-byte buffer causes truncated IPv6 host error.
        let mut trunc_v6 = vec![0u8; 91];
        trunc_v6[0..4].copy_from_slice(&91i32.to_be_bytes());
        trunc_v6[4..8].copy_from_slice(&MESSAGE_MAGIC_CODE.to_be_bytes());
        // sysFlag offset is 36..40
        let v6_flags = super::SYS_FLAG_BORNHOST_V6 | super::SYS_FLAG_STOREHOST_V6;
        trunc_v6[36..40].copy_from_slice(&v6_flags.to_be_bytes());
        assert!(MessageExt::decode(&trunc_v6).is_err());

        // Low-level reader EOF checks.
        let mut cur = 0usize;
        assert!(super::read_socket_addr(&[1, 2], &mut cur, false).is_err());
        assert!(super::read_socket_addr(&[1; 10], &mut cur, true).is_err());
        assert!(super::read_u8(&[], &mut cur).is_err());
        assert!(super::read_i16(&[1], &mut cur).is_err());
        assert!(super::read_i32(&[1, 2, 3], &mut cur).is_err());
        assert!(super::read_i64(&[1, 2, 3, 4], &mut cur).is_err());
    }

    #[test]
    fn message_id_gzip_transcoding_and_batch_error_paths() {
        // decode_message_id invalid hex, invalid length, invalid IPv4 port, invalid IPv6 port.
        assert!(decode_message_id("zzzz").is_err());
        assert!(decode_message_id("AABBCC").is_err());

        let mut bad_v4_port = [0u8; 16];
        bad_v4_port[4..8].copy_from_slice(&70_000i32.to_be_bytes());
        assert!(decode_message_id(&hex::encode_upper(bad_v4_port)).is_err());

        let mut bad_v6_port = [0u8; 28];
        bad_v6_port[16..20].copy_from_slice(&(-5i32).to_be_bytes());
        assert!(decode_message_id(&hex::encode_upper(bad_v6_port)).is_err());

        // GZIP compress/decompress, gzip_to_zlib, zlib_to_gzip, and already-GZIP passthrough.
        let raw = b"rocketmq-5x-grpc-gzip-zlib-roundtrip-payload";
        let gz = super::compress_gzip(raw).unwrap();
        assert_eq!(super::decompress_gzip(&gz).unwrap(), raw);
        let zl = super::gzip_to_zlib(&gz).unwrap();
        assert_eq!(decompress_zlib(&zl).unwrap(), raw);
        let gz2 = super::zlib_to_gzip(&zl).unwrap();
        assert_eq!(super::decompress_gzip(&gz2).unwrap(), raw);
        // Legacy already-gzipped input passes through zlib_to_gzip untouched.
        assert_eq!(super::zlib_to_gzip(&gz).unwrap(), gz);

        // GZIP decompression bomb > 64 MiB must be rejected.
        let zeros = vec![0u8; 65 * 1024 * 1024];
        let gz_bomb = super::compress_gzip(&zeros).unwrap();
        assert!(super::decompress_gzip(&gz_bomb).is_err());

        // encode_batch_messages rejects properties > 32767 bytes.
        let bad_batch = vec![BatchMessageItem {
            flag: 0,
            body: Bytes::from_static(b"x"),
            properties: BTreeMap::from([("k".into(), "v".repeat(33_000))]),
        }];
        assert!(encode_batch_messages(&bad_batch).is_err());

        // decode_batch_messages error paths.
        // 1) totalSize < 22
        assert!(decode_batch_messages(&10i32.to_be_bytes()).is_err());
        // 2) truncated item (declared 100 bytes, only 22 present)
        let mut trunc_item = vec![0u8; 22];
        trunc_item[0..4].copy_from_slice(&100i32.to_be_bytes());
        assert!(decode_batch_messages(&trunc_item).is_err());
        // 3) negative / overflowing body_len
        let mut bad_body = vec![0u8; 22];
        bad_body[0..4].copy_from_slice(&22i32.to_be_bytes());
        bad_body[16..20].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(decode_batch_messages(&bad_body).is_err());
        bad_body[16..20].copy_from_slice(&50i32.to_be_bytes());
        assert!(decode_batch_messages(&bad_body).is_err());
        // 4) negative / overflowing props_len
        let mut bad_props = vec![0u8; 22];
        bad_props[0..4].copy_from_slice(&22i32.to_be_bytes());
        bad_props[20..22].copy_from_slice(&(-1i16).to_be_bytes());
        assert!(decode_batch_messages(&bad_props).is_err());
        bad_props[20..22].copy_from_slice(&10i16.to_be_bytes());
        assert!(decode_batch_messages(&bad_props).is_err());
        // 5) item size mismatch (trailing byte inside totalSize)
        let mut size_mismatch = vec![0u8; 23];
        size_mismatch[0..4].copy_from_slice(&23i32.to_be_bytes());
        assert!(decode_batch_messages(&size_mismatch).is_err());
    }
}
