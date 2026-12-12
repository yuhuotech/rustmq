use std::io;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_core_rmq::AmqpError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const AMQP_PROTOCOL_HEADER: [u8; 8] = *b"AMQP\x00\x00\x09\x01";

pub const FRAME_METHOD: u8 = 1;
pub const FRAME_HEADER: u8 = 2;
pub const FRAME_BODY: u8 = 3;
pub const FRAME_HEARTBEAT: u8 = 8;
pub const FRAME_END: u8 = 0xCE;
pub const FRAME_OVERHEAD: usize = 8; // type(1) + channel(2) + size(4) + end(1)
pub const MIN_FRAME_MAX: u32 = 4096;
pub const HARD_FRAME_MAX: usize = 64 * 1024 * 1024;
const INITIAL_FRAME_READ_CAP: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFrame {
    pub frame_type: u8,
    pub channel: u16,
    pub payload: Bytes,
}

impl RawFrame {
    pub fn method(channel: u16, payload: Bytes) -> Self {
        Self {
            frame_type: FRAME_METHOD,
            channel,
            payload,
        }
    }

    pub fn header(channel: u16, payload: Bytes) -> Self {
        Self {
            frame_type: FRAME_HEADER,
            channel,
            payload,
        }
    }

    pub fn body(channel: u16, payload: Bytes) -> Self {
        Self {
            frame_type: FRAME_BODY,
            channel,
            payload,
        }
    }

    pub fn heartbeat() -> Self {
        Self {
            frame_type: FRAME_HEARTBEAT,
            channel: 0,
            payload: Bytes::new(),
        }
    }
}

#[derive(Debug)]
pub enum FrameReadError {
    Eof,
    Io(io::Error),
    Protocol(AmqpError),
}

/// Encode a single AMQP 0-9-1 frame into `buf`.
pub fn encode_frame(frame: &RawFrame, buf: &mut BytesMut) {
    let size = frame.payload.len() as u32;
    buf.reserve(FRAME_OVERHEAD + frame.payload.len());
    buf.put_u8(frame.frame_type);
    buf.put_u16(frame.channel);
    buf.put_u32(size);
    buf.put_slice(&frame.payload);
    buf.put_u8(FRAME_END);
}

/// Split an outbound message body into `ContentBody` frames bounded by `frame_max - 8`.
/// Per AMQP 0-9-1, a zero-length body produces zero ContentBody frames.
pub fn split_body_frames(channel: u16, body: &Bytes, frame_max: u32) -> Vec<RawFrame> {
    if body.is_empty() {
        return Vec::new();
    }
    let max_chunk = (frame_max as usize)
        .saturating_sub(FRAME_OVERHEAD)
        .max(1);
    let mut frames = Vec::with_capacity(body.len().div_ceil(max_chunk));
    let mut offset = 0;
    while offset < body.len() {
        let end = (offset + max_chunk).min(body.len());
        frames.push(RawFrame::body(channel, body.slice(offset..end)));
        offset = end;
    }
    frames
}

/// Read a single AMQP 0-9-1 frame from `reader`, validating `frame_max`, frame type, and `0xCE` marker.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    frame_max: u32,
) -> Result<RawFrame, FrameReadError> {
    let mut hdr = [0u8; 7];
    match reader.read_exact(&mut hdr).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Err(FrameReadError::Eof),
        Err(e) => return Err(FrameReadError::Io(e)),
    }

    let frame_type = hdr[0];
    let channel = u16::from_be_bytes([hdr[1], hdr[2]]);
    let size = u32::from_be_bytes([hdr[3], hdr[4], hdr[5], hdr[6]]) as usize;

    if !matches!(
        frame_type,
        FRAME_METHOD | FRAME_HEADER | FRAME_BODY | FRAME_HEARTBEAT
    ) {
        return Err(FrameReadError::Protocol(AmqpError::frame_error(format!(
            "FRAME_ERROR - unknown frame type {frame_type}"
        ))));
    }

    let effective_max = if frame_max == 0 {
        HARD_FRAME_MAX
    } else {
        (frame_max as usize).min(HARD_FRAME_MAX)
    };
    if size.saturating_add(FRAME_OVERHEAD) > effective_max {
        return Err(FrameReadError::Protocol(AmqpError::frame_error(format!(
            "FRAME_ERROR - frame size {} exceeds negotiated frame_max {effective_max}",
            size.saturating_add(FRAME_OVERHEAD)
        ))));
    }

    if frame_type == FRAME_HEARTBEAT && (channel != 0 || size != 0) {
        return Err(FrameReadError::Protocol(AmqpError::frame_error(
            "FRAME_ERROR - heartbeat frame must have channel=0 and size=0",
        )));
    }

    let mut payload = Vec::with_capacity(size.min(INITIAL_FRAME_READ_CAP));
    if size > 0 {
        reader
            .take(size as u64)
            .read_to_end(&mut payload)
            .await
            .map_err(FrameReadError::Io)?;
        if payload.len() < size {
            return Err(FrameReadError::Eof);
        }
    }

    let mut end = [0u8; 1];
    reader.read_exact(&mut end).await.map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            FrameReadError::Eof
        } else {
            FrameReadError::Io(e)
        }
    })?;

    if end[0] != FRAME_END {
        return Err(FrameReadError::Protocol(AmqpError::frame_error(format!(
            "FRAME_ERROR - expected frame end 0xCE, got 0x{:02X}",
            end[0]
        ))));
    }

    Ok(RawFrame {
        frame_type,
        channel,
        payload: Bytes::from(payload),
    })
}

/// Cancel-safe AMQP 0-9-1 frame reader backed by a caller-owned `BytesMut` buffer.
///
/// Safe to poll inside `tokio::select!`: every suspension point awaits only
/// `AsyncReadExt::read_buf`, preserving partial frame bytes across cancellations.
pub async fn read_frame_buffered<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    frame_max: u32,
) -> Result<RawFrame, FrameReadError> {
    let effective_max = if frame_max == 0 {
        HARD_FRAME_MAX
    } else {
        (frame_max as usize).min(HARD_FRAME_MAX)
    };

    loop {
        if buf.len() >= 7 {
            let frame_type = buf[0];
            let channel = u16::from_be_bytes([buf[1], buf[2]]);
            let size = u32::from_be_bytes([buf[3], buf[4], buf[5], buf[6]]) as usize;

            if !matches!(
                frame_type,
                FRAME_METHOD | FRAME_HEADER | FRAME_BODY | FRAME_HEARTBEAT
            ) {
                return Err(FrameReadError::Protocol(AmqpError::frame_error(format!(
                    "FRAME_ERROR - unknown frame type {frame_type}"
                ))));
            }

            if size.saturating_add(FRAME_OVERHEAD) > effective_max {
                return Err(FrameReadError::Protocol(AmqpError::frame_error(format!(
                    "FRAME_ERROR - frame size {} exceeds negotiated frame_max {effective_max}",
                    size.saturating_add(FRAME_OVERHEAD)
                ))));
            }

            if frame_type == FRAME_HEARTBEAT && (channel != 0 || size != 0) {
                return Err(FrameReadError::Protocol(AmqpError::frame_error(
                    "FRAME_ERROR - heartbeat frame must have channel=0 and size=0",
                )));
            }

            let total = 7usize.saturating_add(size).saturating_add(1);
            if buf.len() >= total {
                buf.advance(7);
                let payload = buf.split_to(size).freeze();
                let end = buf.split_to(1)[0];
                if end != FRAME_END {
                    return Err(FrameReadError::Protocol(AmqpError::frame_error(format!(
                        "FRAME_ERROR - expected frame end 0xCE, got 0x{end:02X}"
                    ))));
                }
                return Ok(RawFrame {
                    frame_type,
                    channel,
                    payload,
                });
            }

            let needed = total.saturating_sub(buf.len()).min(INITIAL_FRAME_READ_CAP);
            if buf.capacity().saturating_sub(buf.len()) < needed {
                buf.reserve(needed);
            }
        }

        let n = reader.read_buf(buf).await.map_err(FrameReadError::Io)?;
        if n == 0 {
            return Err(FrameReadError::Eof);
        }
    }
}

/// Write a single frame to `writer` (caller controls flushing for batch efficiency).
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &RawFrame,
) -> io::Result<()> {
    let mut buf = BytesMut::with_capacity(FRAME_OVERHEAD + frame.payload.len());
    encode_frame(frame, &mut buf);
    writer.write_all(&buf).await
}
