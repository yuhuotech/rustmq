use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::StreamOffsetSpec;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::chunk::decode_sub_entry_batch;
use crate::protocol::{
    BrokerInfo, CommandVersion, PROTOCOL_VERSION_1, PROTOCOL_VERSION_2, PublishErrorEntry,
    PublishMessage, ResponseCode, StreamCommand, StreamMetadata, command_key, offset_type,
};

/// Hard safety cap when negotiated `frame_max == 0` (unlimited per spec) to prevent OOM DoS.
pub const HARD_FRAME_SIZE_CAP: u32 = 128 * 1024 * 1024;

/// Error returned while reading an outer length-prefixed RabbitMQ Stream frame.
#[derive(Debug)]
pub enum FrameReadError {
    TooLarge { size: u32, max: u32 },
    UnexpectedEof,
    Io(std::io::Error),
}

impl std::fmt::Display for FrameReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge { size, max } => {
                write!(f, "stream frame size {size} exceeds max {max}")
            }
            Self::UnexpectedEof => write!(f, "unexpected EOF while reading stream frame"),
            Self::Io(e) => write!(f, "I/O error reading stream frame: {e}"),
        }
    }
}

impl std::error::Error for FrameReadError {}

/// Read a single outer frame `[size: u32 BE][payload: size bytes]`.
///
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_size: u32,
) -> std::result::Result<Option<Bytes>, FrameReadError> {
    let mut len_buf = [0u8; 4];
    let first_read = reader.read(&mut len_buf[..1]).await.map_err(FrameReadError::Io)?;
    if first_read == 0 {
        return Ok(None);
    }
    match reader.read_exact(&mut len_buf[1..]).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Err(FrameReadError::UnexpectedEof);
        }
        Err(e) => return Err(FrameReadError::Io(e)),
    }

    let size = u32::from_be_bytes(len_buf);
    let effective_cap = if max_frame_size == 0 {
        HARD_FRAME_SIZE_CAP
    } else {
        max_frame_size
    };
    if size > effective_cap {
        return Err(FrameReadError::TooLarge {
            size,
            max: effective_cap,
        });
    }

    let target_len = size as usize;
    let mut payload = Vec::with_capacity(target_len.min(64 * 1024));
    if target_len > 0 {
        reader
            .take(target_len as u64)
            .read_to_end(&mut payload)
            .await
            .map_err(FrameReadError::Io)?;
        if payload.len() < target_len {
            return Err(FrameReadError::UnexpectedEof);
        }
    }

    Ok(Some(Bytes::from(payload)))
}

/// Cancel-safe outer frame reader backed by a caller-owned `BytesMut` buffer.
///
/// Safe to use directly inside `tokio::select!`: every suspension point awaits only
/// `AsyncReadExt::read_buf`, so partial bytes are preserved in `buf` if another branch wins.
pub async fn read_frame_buffered<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    max_frame_size: u32,
) -> std::result::Result<Option<Bytes>, FrameReadError> {
    let effective_cap = if max_frame_size == 0 {
        HARD_FRAME_SIZE_CAP
    } else {
        max_frame_size
    };

    loop {
        if buf.len() >= 4 {
            let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
            if size > effective_cap {
                return Err(FrameReadError::TooLarge {
                    size,
                    max: effective_cap,
                });
            }
            let total = 4usize.saturating_add(size as usize);
            if buf.len() >= total {
                buf.advance(4);
                return Ok(Some(buf.split_to(size as usize).freeze()));
            }
            // Reserve incrementally (up to 64 KiB at a time) to avoid eager allocation from bogus headers.
            let needed = total.saturating_sub(buf.len()).min(64 * 1024);
            if buf.capacity().saturating_sub(buf.len()) < needed {
                buf.reserve(needed);
            }
        }

        let n = reader.read_buf(buf).await.map_err(FrameReadError::Io)?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(FrameReadError::UnexpectedEof);
        }
    }
}

/// Wrap a command payload with its 4-byte big-endian outer frame length prefix.
///
/// Per RabbitMQ Stream spec, `size` does NOT include the 4-byte length field itself.
pub fn frame_bytes(payload: &[u8]) -> Result<Bytes> {
    let len = u32::try_from(payload.len())
        .map_err(|_| RustMqError::Protocol("stream frame payload exceeds u32::MAX".into()))?;
    let mut out = BytesMut::with_capacity(4 + payload.len());
    out.put_u32(len);
    out.put_slice(payload);
    Ok(out.freeze())
}

/// Encode a `StreamCommand` directly into a length-prefixed outer wire frame.
pub fn encode_framed_command(cmd: &StreamCommand) -> Result<Bytes> {
    let payload = encode_command(cmd)?;
    frame_bytes(&payload)
}

/// Write a single length-prefixed frame and flush.
pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8]) -> Result<()> {
    let framed = frame_bytes(payload)?;
    writer.write_all(&framed).await?;
    writer.flush().await?;
    Ok(())
}

/// Big-endian wire reader operating over a `Bytes` payload slice.
pub struct WireReader {
    buf: Bytes,
    pos: usize,
}

impl WireReader {
    pub fn new(buf: Bytes) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn take_slice(&mut self, n: usize) -> Result<&[u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| RustMqError::Protocol("stream wire offset overflow".into()))?;
        if end > self.buf.len() {
            return Err(RustMqError::Protocol(format!(
                "truncated stream frame: need {n} bytes, {} remaining",
                self.remaining()
            )));
        }
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    pub fn take_remaining_bytes(&mut self) -> Bytes {
        let out = self.buf.slice(self.pos..);
        self.pos = self.buf.len();
        out
    }

    pub fn read_u8(&mut self) -> Result<u8> {
        Ok(self.take_slice(1)?[0])
    }

    pub fn read_u16(&mut self) -> Result<u16> {
        let b = self.take_slice(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    pub fn read_i16(&mut self) -> Result<i16> {
        let b = self.take_slice(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    pub fn read_u32(&mut self) -> Result<u32> {
        let b = self.take_slice(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_i32(&mut self) -> Result<i32> {
        let b = self.take_slice(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_u64(&mut self) -> Result<u64> {
        let b = self.take_slice(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        let b = self.take_slice(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    /// Read a RabbitMQ Stream string: `[len: i16 BE][utf8 bytes]`, where `-1` denotes null.
    pub fn read_nullable_string(&mut self) -> Result<Option<String>> {
        let len = self.read_i16()?;
        if len == -1 {
            return Ok(None);
        }
        if len < -1 {
            return Err(RustMqError::Protocol(format!(
                "invalid negative string length {len}"
            )));
        }
        let raw = self.take_slice(len as usize)?;
        let s = std::str::from_utf8(raw)
            .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 string in stream frame: {e}")))?;
        Ok(Some(s.to_owned()))
    }

    /// Read a RabbitMQ Stream string, mapping `-1` (null) to an empty string.
    pub fn read_string(&mut self) -> Result<String> {
        Ok(self.read_nullable_string()?.unwrap_or_default())
    }

    /// Read a RabbitMQ Stream byte array: `[len: i32 BE][bytes]`, where `-1` denotes null/empty.
    pub fn read_bytes(&mut self) -> Result<Bytes> {
        let len = self.read_i32()?;
        if len == -1 {
            return Ok(Bytes::new());
        }
        if len < -1 {
            return Err(RustMqError::Protocol(format!(
                "invalid negative byte array length {len}"
            )));
        }
        let len_usize = len as usize;
        let end = self
            .pos
            .checked_add(len_usize)
            .ok_or_else(|| RustMqError::Protocol("byte array offset overflow".into()))?;
        if end > self.buf.len() {
            return Err(RustMqError::Protocol(format!(
                "truncated byte array: need {len_usize} bytes, {} remaining",
                self.remaining()
            )));
        }
        let out = self.buf.slice(self.pos..end);
        self.pos = end;
        Ok(out)
    }

    /// Read a length-prefixed message body `[len: u32 BE][bytes]` as used in `Publish`.
    pub fn read_u32_bytes(&mut self) -> Result<Bytes> {
        let len = self.read_u32()? as usize;
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| RustMqError::Protocol("publish payload offset overflow".into()))?;
        if end > self.buf.len() {
            return Err(RustMqError::Protocol(format!(
                "truncated publish payload: need {len} bytes, {} remaining",
                self.remaining()
            )));
        }
        let out = self.buf.slice(self.pos..end);
        self.pos = end;
        Ok(out)
    }

    /// Read a `Publish` entry payload: either a simple `[len: u32 BE (bit 31 = 0)][bytes]` or
    /// an Osiris sub-entry batch `[0x80|(codec<<4)][count:u16][uncompressed:u32][compressed:u32][bytes]`.
    pub fn read_publish_payload(&mut self) -> Result<(Bytes, Vec<Bytes>)> {
        if self.remaining() == 0 {
            return Err(RustMqError::Protocol(
                "truncated publish entry payload".into(),
            ));
        }
        let first_byte = self.buf[self.pos];
        if (first_byte & 0x80) != 0 {
            let (entries, consumed) = decode_sub_entry_batch(first_byte, &self.buf[self.pos + 1..])?;
            self.pos += 1 + consumed;
            Ok((Bytes::new(), entries))
        } else {
            let data = self.read_u32_bytes()?;
            Ok((data, Vec::new()))
        }
    }

    pub fn read_kv_pairs(&mut self) -> Result<Vec<(String, String)>> {
        let count = self.read_u32()? as usize;
        let cap = count.min(self.remaining() / 4);
        let mut out = Vec::with_capacity(cap);
        for _ in 0..count {
            let k = self.read_string()?;
            let v = self.read_string()?;
            out.push((k, v));
        }
        Ok(out)
    }

    pub fn read_string_list(&mut self) -> Result<Vec<String>> {
        let count = self.read_u32()? as usize;
        let cap = count.min(self.remaining() / 2);
        let mut out = Vec::with_capacity(cap);
        for _ in 0..count {
            out.push(self.read_string()?);
        }
        Ok(out)
    }

    pub fn read_response_code(&mut self) -> Result<ResponseCode> {
        let raw = self.read_u16()?;
        ResponseCode::from_u16(raw).ok_or_else(|| {
            RustMqError::Protocol(format!("unknown RabbitMQ Stream response code 0x{raw:04x}"))
        })
    }

    pub fn read_offset_spec(&mut self) -> Result<StreamOffsetSpec> {
        let kind = self.read_u16()?;
        match kind {
            offset_type::FIRST => Ok(StreamOffsetSpec::First),
            offset_type::LAST => Ok(StreamOffsetSpec::Last),
            offset_type::NEXT => Ok(StreamOffsetSpec::Next),
            offset_type::OFFSET => Ok(StreamOffsetSpec::Offset(self.read_u64()?)),
            offset_type::TIMESTAMP => Ok(StreamOffsetSpec::Timestamp(self.read_i64()?)),
            other => Err(RustMqError::Protocol(format!(
                "unsupported RabbitMQ Stream offset type 0x{other:04x}"
            ))),
        }
    }
}

/// Big-endian wire writer constructing a command payload.
pub struct WireWriter {
    buf: BytesMut,
}

impl WireWriter {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(cap),
        }
    }

    pub fn into_bytes(self) -> Bytes {
        self.buf.freeze()
    }

    pub fn write_header(&mut self, key: u16, version: u16) {
        self.buf.put_u16(key);
        self.buf.put_u16(version);
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.put_u8(v);
    }

    pub fn write_u16(&mut self, v: u16) {
        self.buf.put_u16(v);
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.put_u32(v);
    }

    pub fn write_u64(&mut self, v: u64) {
        self.buf.put_u64(v);
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.put_i64(v);
    }

    pub fn write_string(&mut self, s: &str) -> Result<()> {
        let len = i16::try_from(s.len())
            .map_err(|_| RustMqError::Protocol("stream string exceeds i16::MAX bytes".into()))?;
        self.buf.put_i16(len);
        self.buf.put_slice(s.as_bytes());
        Ok(())
    }

    pub fn write_nullable_string(&mut self, s: Option<&str>) -> Result<()> {
        match s {
            Some(v) => self.write_string(v),
            None => {
                self.buf.put_i16(-1);
                Ok(())
            }
        }
    }

    pub fn write_bytes(&mut self, b: &[u8]) -> Result<()> {
        let len = i32::try_from(b.len())
            .map_err(|_| RustMqError::Protocol("stream byte array exceeds i32::MAX".into()))?;
        self.buf.put_i32(len);
        self.buf.put_slice(b);
        Ok(())
    }

    pub fn write_u32_bytes(&mut self, b: &[u8]) -> Result<()> {
        let len = u32::try_from(b.len())
            .map_err(|_| RustMqError::Protocol("publish payload exceeds u32::MAX".into()))?;
        self.buf.put_u32(len);
        self.buf.put_slice(b);
        Ok(())
    }

    pub fn write_raw(&mut self, b: &[u8]) {
        self.buf.put_slice(b);
    }

    pub fn write_kv_pairs(&mut self, pairs: &[(String, String)]) -> Result<()> {
        let count = u32::try_from(pairs.len())
            .map_err(|_| RustMqError::Protocol("kv map count exceeds u32::MAX".into()))?;
        self.write_u32(count);
        for (k, v) in pairs {
            self.write_string(k)?;
            self.write_string(v)?;
        }
        Ok(())
    }

    pub fn write_string_list(&mut self, list: &[String]) -> Result<()> {
        let count = u32::try_from(list.len())
            .map_err(|_| RustMqError::Protocol("string list count exceeds u32::MAX".into()))?;
        self.write_u32(count);
        for item in list {
            self.write_string(item)?;
        }
        Ok(())
    }

    pub fn write_offset_spec(&mut self, spec: StreamOffsetSpec) {
        match spec {
            StreamOffsetSpec::First => self.write_u16(offset_type::FIRST),
            StreamOffsetSpec::Last => self.write_u16(offset_type::LAST),
            StreamOffsetSpec::Next => self.write_u16(offset_type::NEXT),
            StreamOffsetSpec::Offset(off) => {
                self.write_u16(offset_type::OFFSET);
                self.write_u64(off);
            }
            StreamOffsetSpec::Timestamp(ts) => {
                self.write_u16(offset_type::TIMESTAMP);
                self.write_i64(ts);
            }
        }
    }
}

/// Encode a `StreamCommand` into its binary command payload (without outer 4-byte frame length).
pub fn encode_command(cmd: &StreamCommand) -> Result<Bytes> {
    let mut w = WireWriter::with_capacity(64);
    match cmd {
        StreamCommand::DeclarePublisher {
            correlation_id,
            publisher_id,
            publisher_reference,
            stream,
        } => {
            w.write_header(command_key::DECLARE_PUBLISHER, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u8(*publisher_id);
            w.write_string(publisher_reference)?;
            w.write_string(stream)?;
        }
        StreamCommand::DeclarePublisherResponse {
            correlation_id,
            code,
        } => {
            w.write_header(
                command_key::response(command_key::DECLARE_PUBLISHER),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Publish {
            version,
            publisher_id,
            messages,
        } => {
            w.write_header(command_key::PUBLISH, *version);
            w.write_u8(*publisher_id);
            let count = u32::try_from(messages.len())
                .map_err(|_| RustMqError::Protocol("publish count exceeds u32::MAX".into()))?;
            w.write_u32(count);
            for msg in messages {
                w.write_u64(msg.publishing_id);
                if *version >= PROTOCOL_VERSION_2 {
                    w.write_nullable_string(msg.filter_value.as_deref())?;
                }
                w.write_u32_bytes(&msg.data)?;
            }
        }
        StreamCommand::PublishConfirm {
            publisher_id,
            publishing_ids,
        } => {
            w.write_header(command_key::PUBLISH_CONFIRM, PROTOCOL_VERSION_1);
            w.write_u8(*publisher_id);
            let count = u32::try_from(publishing_ids.len())
                .map_err(|_| RustMqError::Protocol("confirm count exceeds u32::MAX".into()))?;
            w.write_u32(count);
            for &id in publishing_ids {
                w.write_u64(id);
            }
        }
        StreamCommand::PublishError {
            publisher_id,
            errors,
        } => {
            w.write_header(command_key::PUBLISH_ERROR, PROTOCOL_VERSION_1);
            w.write_u8(*publisher_id);
            let count = u32::try_from(errors.len())
                .map_err(|_| RustMqError::Protocol("publish error count exceeds u32::MAX".into()))?;
            w.write_u32(count);
            for err in errors {
                w.write_u64(err.publishing_id);
                w.write_u16(err.code.as_u16());
            }
        }
        StreamCommand::QueryPublisherSequence {
            correlation_id,
            publisher_reference,
            stream,
        } => {
            w.write_header(command_key::QUERY_PUBLISHER_SEQUENCE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(publisher_reference)?;
            w.write_string(stream)?;
        }
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id,
            code,
            sequence,
        } => {
            w.write_header(
                command_key::response(command_key::QUERY_PUBLISHER_SEQUENCE),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            w.write_u64(*sequence);
        }
        StreamCommand::DeletePublisher {
            correlation_id,
            publisher_id,
        } => {
            w.write_header(command_key::DELETE_PUBLISHER, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u8(*publisher_id);
        }
        StreamCommand::DeletePublisherResponse {
            correlation_id,
            code,
        } => {
            w.write_header(
                command_key::response(command_key::DELETE_PUBLISHER),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Subscribe {
            correlation_id,
            subscription_id,
            stream,
            offset,
            credit,
            properties,
        } => {
            w.write_header(command_key::SUBSCRIBE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u8(*subscription_id);
            w.write_string(stream)?;
            w.write_offset_spec(*offset);
            w.write_u16(*credit);
            w.write_kv_pairs(properties)?;
        }
        StreamCommand::SubscribeResponse {
            correlation_id,
            code,
        } => {
            w.write_header(
                command_key::response(command_key::SUBSCRIBE),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Deliver {
            subscription_id,
            chunk,
        } => {
            w.write_header(command_key::DELIVER, PROTOCOL_VERSION_1);
            w.write_u8(*subscription_id);
            w.write_raw(chunk);
        }
        StreamCommand::Credit {
            subscription_id,
            credit,
        } => {
            w.write_header(command_key::CREDIT, PROTOCOL_VERSION_1);
            w.write_u8(*subscription_id);
            w.write_u16(*credit);
        }
        StreamCommand::CreditResponse {
            code,
            subscription_id,
        } => {
            w.write_header(
                command_key::response(command_key::CREDIT),
                PROTOCOL_VERSION_1,
            );
            w.write_u16(code.as_u16());
            w.write_u8(*subscription_id);
        }
        StreamCommand::StoreOffset {
            reference,
            stream,
            offset,
        } => {
            w.write_header(command_key::STORE_OFFSET, PROTOCOL_VERSION_1);
            w.write_string(reference)?;
            w.write_string(stream)?;
            w.write_u64(*offset);
        }
        StreamCommand::QueryOffset {
            correlation_id,
            reference,
            stream,
        } => {
            w.write_header(command_key::QUERY_OFFSET, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(reference)?;
            w.write_string(stream)?;
        }
        StreamCommand::QueryOffsetResponse {
            correlation_id,
            code,
            offset,
        } => {
            w.write_header(
                command_key::response(command_key::QUERY_OFFSET),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            w.write_u64(*offset);
        }
        StreamCommand::Unsubscribe {
            correlation_id,
            subscription_id,
        } => {
            w.write_header(command_key::UNSUBSCRIBE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u8(*subscription_id);
        }
        StreamCommand::UnsubscribeResponse {
            correlation_id,
            code,
        } => {
            w.write_header(
                command_key::response(command_key::UNSUBSCRIBE),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Create {
            correlation_id,
            stream,
            arguments,
        } => {
            w.write_header(command_key::CREATE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(stream)?;
            w.write_kv_pairs(arguments)?;
        }
        StreamCommand::CreateResponse {
            correlation_id,
            code,
        } => {
            w.write_header(command_key::response(command_key::CREATE), PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Delete {
            correlation_id,
            stream,
        } => {
            w.write_header(command_key::DELETE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(stream)?;
        }
        StreamCommand::DeleteResponse {
            correlation_id,
            code,
        } => {
            w.write_header(command_key::response(command_key::DELETE), PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Metadata {
            correlation_id,
            streams,
        } => {
            w.write_header(command_key::METADATA, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string_list(streams)?;
        }
        StreamCommand::MetadataResponse {
            correlation_id,
            brokers,
            streams,
        } => {
            w.write_header(
                command_key::response(command_key::METADATA),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            let b_count = u32::try_from(brokers.len())
                .map_err(|_| RustMqError::Protocol("broker list exceeds u32::MAX".into()))?;
            w.write_u32(b_count);
            for b in brokers {
                w.write_u16(b.reference);
                w.write_string(&b.host)?;
                w.write_u32(b.port);
            }
            let s_count = u32::try_from(streams.len())
                .map_err(|_| RustMqError::Protocol("stream metadata exceeds u32::MAX".into()))?;
            w.write_u32(s_count);
            for s in streams {
                w.write_string(&s.stream)?;
                w.write_u16(s.code.as_u16());
                w.write_u16(s.leader_ref);
                let r_count = u32::try_from(s.replica_refs.len())
                    .map_err(|_| RustMqError::Protocol("replica list exceeds u32::MAX".into()))?;
                w.write_u32(r_count);
                for &rep in &s.replica_refs {
                    w.write_u16(rep);
                }
            }
        }
        StreamCommand::MetadataUpdate { code, stream } => {
            w.write_header(command_key::METADATA_UPDATE, PROTOCOL_VERSION_1);
            w.write_u16(code.as_u16());
            w.write_string(stream)?;
        }
        StreamCommand::PeerProperties {
            correlation_id,
            properties,
        } => {
            w.write_header(command_key::PEER_PROPERTIES, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_kv_pairs(properties)?;
        }
        StreamCommand::PeerPropertiesResponse {
            correlation_id,
            code,
            properties,
        } => {
            w.write_header(
                command_key::response(command_key::PEER_PROPERTIES),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            w.write_kv_pairs(properties)?;
        }
        StreamCommand::SaslHandshake { correlation_id } => {
            w.write_header(command_key::SASL_HANDSHAKE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
        }
        StreamCommand::SaslHandshakeResponse {
            correlation_id,
            code,
            mechanisms,
        } => {
            w.write_header(
                command_key::response(command_key::SASL_HANDSHAKE),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            w.write_string_list(mechanisms)?;
        }
        StreamCommand::SaslAuthenticate {
            correlation_id,
            mechanism,
            sasl_opaque_data,
        } => {
            w.write_header(command_key::SASL_AUTHENTICATE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(mechanism)?;
            w.write_bytes(sasl_opaque_data)?;
        }
        StreamCommand::SaslAuthenticateResponse {
            correlation_id,
            code,
            sasl_opaque_data,
        } => {
            w.write_header(
                command_key::response(command_key::SASL_AUTHENTICATE),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            if let Some(opaque) = sasl_opaque_data {
                w.write_bytes(opaque)?;
            }
        }
        StreamCommand::Tune {
            frame_max,
            heartbeat,
        } => {
            w.write_header(command_key::TUNE, PROTOCOL_VERSION_1);
            w.write_u32(*frame_max);
            w.write_u32(*heartbeat);
        }
        StreamCommand::TuneResponse {
            frame_max,
            heartbeat,
        } => {
            w.write_header(command_key::response(command_key::TUNE), PROTOCOL_VERSION_1);
            w.write_u32(*frame_max);
            w.write_u32(*heartbeat);
        }
        StreamCommand::Open {
            correlation_id,
            virtual_host,
        } => {
            w.write_header(command_key::OPEN, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(virtual_host)?;
        }
        StreamCommand::OpenResponse {
            correlation_id,
            code,
            connection_properties,
        } => {
            w.write_header(command_key::response(command_key::OPEN), PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            if *code == ResponseCode::Ok {
                w.write_kv_pairs(connection_properties)?;
            }
        }
        StreamCommand::Close {
            correlation_id,
            closing_code,
            closing_reason,
        } => {
            w.write_header(command_key::CLOSE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u16(*closing_code);
            w.write_string(closing_reason)?;
        }
        StreamCommand::CloseResponse {
            correlation_id,
            code,
        } => {
            w.write_header(command_key::response(command_key::CLOSE), PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Heartbeat => {
            w.write_header(command_key::HEARTBEAT, PROTOCOL_VERSION_1);
        }
        StreamCommand::Route {
            correlation_id,
            routing_key,
            super_stream,
        } => {
            w.write_header(command_key::ROUTE, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(routing_key)?;
            w.write_string(super_stream)?;
        }
        StreamCommand::RouteResponse {
            correlation_id,
            code,
            streams,
        } => {
            w.write_header(command_key::response(command_key::ROUTE), PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            w.write_string_list(streams)?;
        }
        StreamCommand::Partitions {
            correlation_id,
            super_stream,
        } => {
            w.write_header(command_key::PARTITIONS, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(super_stream)?;
        }
        StreamCommand::PartitionsResponse {
            correlation_id,
            code,
            streams,
        } => {
            w.write_header(
                command_key::response(command_key::PARTITIONS),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            w.write_string_list(streams)?;
        }
        StreamCommand::ExchangeCommandVersions {
            correlation_id,
            commands,
        } => {
            w.write_header(command_key::EXCHANGE_COMMAND_VERSIONS, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            let count = u32::try_from(commands.len())
                .map_err(|_| RustMqError::Protocol("command version count exceeds u32::MAX".into()))?;
            w.write_u32(count);
            for cv in commands {
                w.write_u16(cv.key);
                w.write_u16(cv.min_version);
                w.write_u16(cv.max_version);
            }
        }
        StreamCommand::ExchangeCommandVersionsResponse {
            correlation_id,
            code,
            commands,
        } => {
            w.write_header(
                command_key::response(command_key::EXCHANGE_COMMAND_VERSIONS),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            let count = u32::try_from(commands.len())
                .map_err(|_| RustMqError::Protocol("command version count exceeds u32::MAX".into()))?;
            w.write_u32(count);
            for cv in commands {
                w.write_u16(cv.key);
                w.write_u16(cv.min_version);
                w.write_u16(cv.max_version);
            }
        }
        StreamCommand::StreamStats {
            correlation_id,
            stream,
        } => {
            w.write_header(command_key::STREAM_STATS, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(stream)?;
        }
        StreamCommand::StreamStatsResponse {
            correlation_id,
            code,
            stats,
        } => {
            w.write_header(
                command_key::response(command_key::STREAM_STATS),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
            let count = u32::try_from(stats.len())
                .map_err(|_| RustMqError::Protocol("stats count exceeds u32::MAX".into()))?;
            w.write_u32(count);
            for (k, v) in stats {
                w.write_string(k)?;
                w.write_i64(*v);
            }
        }
        StreamCommand::CreateSuperStream {
            correlation_id,
            name,
            partitions,
            binding_keys,
            arguments,
        } => {
            w.write_header(command_key::CREATE_SUPER_STREAM, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(name)?;
            w.write_string_list(partitions)?;
            w.write_string_list(binding_keys)?;
            w.write_kv_pairs(arguments)?;
        }
        StreamCommand::CreateSuperStreamResponse {
            correlation_id,
            code,
        } => {
            w.write_header(
                command_key::response(command_key::CREATE_SUPER_STREAM),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::DeleteSuperStream {
            correlation_id,
            name,
        } => {
            w.write_header(command_key::DELETE_SUPER_STREAM, PROTOCOL_VERSION_1);
            w.write_u32(*correlation_id);
            w.write_string(name)?;
        }
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id,
            code,
        } => {
            w.write_header(
                command_key::response(command_key::DELETE_SUPER_STREAM),
                PROTOCOL_VERSION_1,
            );
            w.write_u32(*correlation_id);
            w.write_u16(code.as_u16());
        }
        StreamCommand::Unknown { key, version } => {
            w.write_header(*key, *version);
        }
    }
    Ok(w.into_bytes())
}

/// Decode a single command payload (without the outer 4-byte frame length) into a `StreamCommand`.
pub fn decode_command(payload: Bytes) -> Result<StreamCommand> {
    let mut r = WireReader::new(payload);
    let key = r.read_u16()?;
    let version = r.read_u16()?;

    let cmd = match key {
        command_key::DECLARE_PUBLISHER => StreamCommand::DeclarePublisher {
            correlation_id: r.read_u32()?,
            publisher_id: r.read_u8()?,
            publisher_reference: r.read_string()?,
            stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::DECLARE_PUBLISHER) => {
            StreamCommand::DeclarePublisherResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
            }
        }
        command_key::PUBLISH => {
            let publisher_id = r.read_u8()?;
            let count = r.read_u32()? as usize;
            let min_entry_bytes = if version >= PROTOCOL_VERSION_2 { 14 } else { 12 };
            let mut messages = Vec::with_capacity(count.min(r.remaining() / min_entry_bytes));
            for _ in 0..count {
                let publishing_id = r.read_u64()?;
                let filter_value = if version >= PROTOCOL_VERSION_2 {
                    r.read_nullable_string()?
                } else {
                    None
                };
                let (data, sub_entries) = r.read_publish_payload()?;
                messages.push(PublishMessage {
                    publishing_id,
                    filter_value,
                    data,
                    sub_entries,
                });
            }
            StreamCommand::Publish {
                version,
                publisher_id,
                messages,
            }
        }
        command_key::PUBLISH_CONFIRM => {
            let publisher_id = r.read_u8()?;
            let count = r.read_u32()? as usize;
            let mut publishing_ids = Vec::with_capacity(count.min(r.remaining() / 8));
            for _ in 0..count {
                publishing_ids.push(r.read_u64()?);
            }
            StreamCommand::PublishConfirm {
                publisher_id,
                publishing_ids,
            }
        }
        command_key::PUBLISH_ERROR => {
            let publisher_id = r.read_u8()?;
            let count = r.read_u32()? as usize;
            let mut errors = Vec::with_capacity(count.min(r.remaining() / 10));
            for _ in 0..count {
                let publishing_id = r.read_u64()?;
                let code = r.read_response_code()?;
                errors.push(PublishErrorEntry {
                    publishing_id,
                    code,
                });
            }
            StreamCommand::PublishError {
                publisher_id,
                errors,
            }
        }
        command_key::QUERY_PUBLISHER_SEQUENCE => StreamCommand::QueryPublisherSequence {
            correlation_id: r.read_u32()?,
            publisher_reference: r.read_string()?,
            stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::QUERY_PUBLISHER_SEQUENCE) => {
            StreamCommand::QueryPublisherSequenceResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
                sequence: r.read_u64()?,
            }
        }
        command_key::DELETE_PUBLISHER => StreamCommand::DeletePublisher {
            correlation_id: r.read_u32()?,
            publisher_id: r.read_u8()?,
        },
        k if k == command_key::response(command_key::DELETE_PUBLISHER) => {
            StreamCommand::DeletePublisherResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
            }
        }
        command_key::SUBSCRIBE => StreamCommand::Subscribe {
            correlation_id: r.read_u32()?,
            subscription_id: r.read_u8()?,
            stream: r.read_string()?,
            offset: r.read_offset_spec()?,
            credit: r.read_u16()?,
            // Official RabbitMQ Stream clients (e.g. rabbitmq-stream-go-client) omit the
            // trailing properties count entirely when no subscription properties are set.
            properties: if r.remaining() == 0 {
                Vec::new()
            } else {
                r.read_kv_pairs()?
            },
        },
        k if k == command_key::response(command_key::SUBSCRIBE) => {
            StreamCommand::SubscribeResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
            }
        }
        command_key::DELIVER => StreamCommand::Deliver {
            subscription_id: r.read_u8()?,
            chunk: r.take_remaining_bytes(),
        },
        command_key::CREDIT => StreamCommand::Credit {
            subscription_id: r.read_u8()?,
            credit: r.read_u16()?,
        },
        k if k == command_key::response(command_key::CREDIT) => StreamCommand::CreditResponse {
            code: r.read_response_code()?,
            subscription_id: r.read_u8()?,
        },
        command_key::STORE_OFFSET => StreamCommand::StoreOffset {
            reference: r.read_string()?,
            stream: r.read_string()?,
            offset: r.read_u64()?,
        },
        command_key::QUERY_OFFSET => StreamCommand::QueryOffset {
            correlation_id: r.read_u32()?,
            reference: r.read_string()?,
            stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::QUERY_OFFSET) => {
            StreamCommand::QueryOffsetResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
                offset: r.read_u64()?,
            }
        }
        command_key::UNSUBSCRIBE => StreamCommand::Unsubscribe {
            correlation_id: r.read_u32()?,
            subscription_id: r.read_u8()?,
        },
        k if k == command_key::response(command_key::UNSUBSCRIBE) => {
            StreamCommand::UnsubscribeResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
            }
        }
        command_key::CREATE => StreamCommand::Create {
            correlation_id: r.read_u32()?,
            stream: r.read_string()?,
            arguments: r.read_kv_pairs()?,
        },
        k if k == command_key::response(command_key::CREATE) => StreamCommand::CreateResponse {
            correlation_id: r.read_u32()?,
            code: r.read_response_code()?,
        },
        command_key::DELETE => StreamCommand::Delete {
            correlation_id: r.read_u32()?,
            stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::DELETE) => StreamCommand::DeleteResponse {
            correlation_id: r.read_u32()?,
            code: r.read_response_code()?,
        },
        command_key::METADATA => StreamCommand::Metadata {
            correlation_id: r.read_u32()?,
            streams: r.read_string_list()?,
        },
        k if k == command_key::response(command_key::METADATA) => {
            let correlation_id = r.read_u32()?;
            let b_count = r.read_u32()? as usize;
            let mut brokers = Vec::with_capacity(b_count.min(r.remaining() / 8));
            for _ in 0..b_count {
                let reference = r.read_u16()?;
                let host = r.read_string()?;
                let port = r.read_u32()?;
                brokers.push(BrokerInfo {
                    reference,
                    host,
                    port,
                });
            }
            let s_count = r.read_u32()? as usize;
            let mut streams = Vec::with_capacity(s_count.min(r.remaining() / 10));
            for _ in 0..s_count {
                let stream = r.read_string()?;
                let code = r.read_response_code()?;
                let leader_ref = r.read_u16()?;
                let r_count = r.read_u32()? as usize;
                let mut replica_refs = Vec::with_capacity(r_count.min(r.remaining() / 2));
                for _ in 0..r_count {
                    replica_refs.push(r.read_u16()?);
                }
                streams.push(StreamMetadata {
                    stream,
                    code,
                    leader_ref,
                    replica_refs,
                });
            }
            StreamCommand::MetadataResponse {
                correlation_id,
                brokers,
                streams,
            }
        }
        command_key::METADATA_UPDATE => StreamCommand::MetadataUpdate {
            code: r.read_response_code()?,
            stream: r.read_string()?,
        },
        command_key::PEER_PROPERTIES => StreamCommand::PeerProperties {
            correlation_id: r.read_u32()?,
            properties: r.read_kv_pairs()?,
        },
        k if k == command_key::response(command_key::PEER_PROPERTIES) => {
            StreamCommand::PeerPropertiesResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
                properties: r.read_kv_pairs()?,
            }
        }
        command_key::SASL_HANDSHAKE => StreamCommand::SaslHandshake {
            correlation_id: r.read_u32()?,
        },
        k if k == command_key::response(command_key::SASL_HANDSHAKE) => {
            StreamCommand::SaslHandshakeResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
                mechanisms: r.read_string_list()?,
            }
        }
        command_key::SASL_AUTHENTICATE => StreamCommand::SaslAuthenticate {
            correlation_id: r.read_u32()?,
            mechanism: r.read_string()?,
            sasl_opaque_data: r.read_bytes()?,
        },
        k if k == command_key::response(command_key::SASL_AUTHENTICATE) => {
            let correlation_id = r.read_u32()?;
            let code = r.read_response_code()?;
            let sasl_opaque_data = if r.remaining() > 0 {
                Some(r.read_bytes()?)
            } else {
                None
            };
            StreamCommand::SaslAuthenticateResponse {
                correlation_id,
                code,
                sasl_opaque_data,
            }
        }
        command_key::TUNE => StreamCommand::Tune {
            frame_max: r.read_u32()?,
            heartbeat: r.read_u32()?,
        },
        k if k == command_key::response(command_key::TUNE) => StreamCommand::TuneResponse {
            frame_max: r.read_u32()?,
            heartbeat: r.read_u32()?,
        },
        command_key::OPEN => StreamCommand::Open {
            correlation_id: r.read_u32()?,
            virtual_host: r.read_string()?,
        },
        k if k == command_key::response(command_key::OPEN) => {
            let correlation_id = r.read_u32()?;
            let code = r.read_response_code()?;
            let connection_properties = if code == ResponseCode::Ok && r.remaining() > 0 {
                r.read_kv_pairs()?
            } else {
                Vec::new()
            };
            StreamCommand::OpenResponse {
                correlation_id,
                code,
                connection_properties,
            }
        }
        command_key::CLOSE => StreamCommand::Close {
            correlation_id: r.read_u32()?,
            closing_code: r.read_u16()?,
            closing_reason: r.read_string()?,
        },
        k if k == command_key::response(command_key::CLOSE) => StreamCommand::CloseResponse {
            correlation_id: r.read_u32()?,
            code: r.read_response_code()?,
        },
        command_key::HEARTBEAT => StreamCommand::Heartbeat,
        command_key::ROUTE => StreamCommand::Route {
            correlation_id: r.read_u32()?,
            routing_key: r.read_string()?,
            super_stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::ROUTE) => StreamCommand::RouteResponse {
            correlation_id: r.read_u32()?,
            code: r.read_response_code()?,
            streams: r.read_string_list()?,
        },
        command_key::PARTITIONS => StreamCommand::Partitions {
            correlation_id: r.read_u32()?,
            super_stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::PARTITIONS) => {
            StreamCommand::PartitionsResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
                streams: r.read_string_list()?,
            }
        }
        command_key::EXCHANGE_COMMAND_VERSIONS => {
            let correlation_id = r.read_u32()?;
            let count = r.read_u32()? as usize;
            let mut commands = Vec::with_capacity(count.min(r.remaining() / 6));
            for _ in 0..count {
                commands.push(CommandVersion {
                    key: r.read_u16()?,
                    min_version: r.read_u16()?,
                    max_version: r.read_u16()?,
                });
            }
            StreamCommand::ExchangeCommandVersions {
                correlation_id,
                commands,
            }
        }
        k if k == command_key::response(command_key::EXCHANGE_COMMAND_VERSIONS) => {
            let correlation_id = r.read_u32()?;
            let code = r.read_response_code()?;
            let count = r.read_u32()? as usize;
            let mut commands = Vec::with_capacity(count.min(r.remaining() / 6));
            for _ in 0..count {
                commands.push(CommandVersion {
                    key: r.read_u16()?,
                    min_version: r.read_u16()?,
                    max_version: r.read_u16()?,
                });
            }
            StreamCommand::ExchangeCommandVersionsResponse {
                correlation_id,
                code,
                commands,
            }
        }
        command_key::STREAM_STATS => StreamCommand::StreamStats {
            correlation_id: r.read_u32()?,
            stream: r.read_string()?,
        },
        k if k == command_key::response(command_key::STREAM_STATS) => {
            let correlation_id = r.read_u32()?;
            let code = r.read_response_code()?;
            let count = r.read_u32()? as usize;
            let mut stats = Vec::with_capacity(count.min(r.remaining() / 10));
            for _ in 0..count {
                let stat_key = r.read_string()?;
                let stat_val = r.read_i64()?;
                stats.push((stat_key, stat_val));
            }
            StreamCommand::StreamStatsResponse {
                correlation_id,
                code,
                stats,
            }
        }
        command_key::CREATE_SUPER_STREAM => StreamCommand::CreateSuperStream {
            correlation_id: r.read_u32()?,
            name: r.read_string()?,
            partitions: r.read_string_list()?,
            binding_keys: r.read_string_list()?,
            arguments: r.read_kv_pairs()?,
        },
        k if k == command_key::response(command_key::CREATE_SUPER_STREAM) => {
            StreamCommand::CreateSuperStreamResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
            }
        }
        command_key::DELETE_SUPER_STREAM => StreamCommand::DeleteSuperStream {
            correlation_id: r.read_u32()?,
            name: r.read_string()?,
        },
        k if k == command_key::response(command_key::DELETE_SUPER_STREAM) => {
            StreamCommand::DeleteSuperStreamResponse {
                correlation_id: r.read_u32()?,
                code: r.read_response_code()?,
            }
        }
        other => StreamCommand::Unknown {
            key: other,
            version,
        },
    };

    Ok(cmd)
}
