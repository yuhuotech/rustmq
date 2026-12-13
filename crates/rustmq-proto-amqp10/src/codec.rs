use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// AMQP 1.0 transport protocol header (protocol-id = 0, version 1.0.0).
pub const AMQP10_HEADER: [u8; 8] = *b"AMQP\x00\x01\x00\x00";

/// AMQP 1.0 SASL security layer protocol header (protocol-id = 3, version 1.0.0).
pub const AMQP10_SASL_HEADER: [u8; 8] = *b"AMQP\x03\x01\x00\x00";

/// Frame type byte for AMQP 1.0 transport performatives.
pub const FRAME_TYPE_AMQP: u8 = 0x00;

/// Frame type byte for AMQP 1.0 SASL performatives.
pub const FRAME_TYPE_SASL: u8 = 0x01;

/// Minimum allowed `max-frame-size` per ISO/IEC 19464 §2.7.1.
pub const MIN_MAX_FRAME_SIZE: u32 = 512;

/// Minimum frame size (8-byte header with `doff = 2` and empty body).
pub const MIN_FRAME_HEADER_LEN: usize = 8;

/// Maximum nesting depth permitted during AMQP 1.0 value decoding.
const MAX_DECODE_DEPTH: usize = 64;

/// Returns `true` if `hdr` is an ISO/IEC 19464 AMQP 1.0 header (transport or SASL).
pub fn is_amqp10_header(hdr: &[u8; 8]) -> bool {
    hdr == &AMQP10_HEADER || hdr == &AMQP10_SASL_HEADER
}

/// Raw AMQP 1.0 wire frame (`[size:u32][doff:u8][type:u8][channel:u16][ext_header][body]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Amqp10Frame {
    pub frame_type: u8,
    pub channel: u16,
    pub body: Bytes,
}

impl Amqp10Frame {
    /// Construct an empty AMQP heartbeat frame (`size == 8`).
    pub fn heartbeat() -> Self {
        Self {
            frame_type: FRAME_TYPE_AMQP,
            channel: 0,
            body: Bytes::new(),
        }
    }

    /// Returns `true` if this is an empty keepalive/heartbeat frame.
    pub fn is_empty_heartbeat(&self) -> bool {
        self.body.is_empty()
    }

    /// Encode this frame into `out`.
    pub fn encode(&self, out: &mut BytesMut) -> Result<()> {
        let total_len = MIN_FRAME_HEADER_LEN
            .checked_add(self.body.len())
            .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 frame length overflow".into()))?;
        let size = u32::try_from(total_len)
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 frame exceeds u32::MAX".into()))?;
        out.reserve(total_len);
        out.put_u32(size);
        out.put_u8(2); // doff = 2 (8-byte header, no extended header)
        out.put_u8(self.frame_type);
        out.put_u16(self.channel);
        out.extend_from_slice(&self.body);
        Ok(())
    }

    /// Encode this frame into a fresh `Bytes` buffer.
    pub fn to_bytes(&self) -> Result<Bytes> {
        let mut buf = BytesMut::with_capacity(MIN_FRAME_HEADER_LEN + self.body.len());
        self.encode(&mut buf)?;
        Ok(buf.freeze())
    }
}

/// Attempt to decode a single complete AMQP 1.0 frame from `buf`.
///
/// Returns `Ok(None)` if more bytes are needed; returns `Err` on framing errors.
/// Leaves unconsumed bytes intact so this is safe to pair with cancel-safe `read_buf`.
pub fn try_decode_frame(buf: &mut BytesMut, max_frame_size: u32) -> Result<Option<Amqp10Frame>> {
    if buf.len() < MIN_FRAME_HEADER_LEN {
        return Ok(None);
    }

    let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let doff = buf[4];
    let frame_type = buf[5];
    let channel = u16::from_be_bytes([buf[6], buf[7]]);

    if doff < 2 {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 invalid frame doff {doff} (< 2)"
        )));
    }
    let header_len = usize::from(doff) * 4;
    if (size as usize) < header_len {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 frame size {size} smaller than header length {header_len}"
        )));
    }
    if size > max_frame_size {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 frame size {size} exceeds max_frame_size {max_frame_size}"
        )));
    }
    if frame_type != FRAME_TYPE_AMQP && frame_type != FRAME_TYPE_SASL {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 unsupported frame type 0x{frame_type:02x}"
        )));
    }

    let size_usize = size as usize;
    if buf.len() < size_usize {
        return Ok(None);
    }

    let mut raw = buf.split_to(size_usize);
    raw.advance(header_len);
    Ok(Some(Amqp10Frame {
        frame_type,
        channel,
        body: raw.freeze(),
    }))
}

/// Read one AMQP 1.0 frame from an async reader. Returns `Ok(None)` on clean EOF.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_size: u32,
) -> Result<Option<Amqp10Frame>> {
    let mut header = [0u8; MIN_FRAME_HEADER_LEN];
    let mut read = 0usize;
    while read < MIN_FRAME_HEADER_LEN {
        let n = reader.read(&mut header[read..]).await?;
        if n == 0 {
            if read == 0 {
                return Ok(None);
            }
            return Err(RustMqError::Protocol(
                "AMQP 1.0 unexpected EOF while reading frame header".into(),
            ));
        }
        read += n;
    }

    let size = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let doff = header[4];
    let frame_type = header[5];
    let channel = u16::from_be_bytes([header[6], header[7]]);

    if doff < 2 {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 invalid frame doff {doff} (< 2)"
        )));
    }
    let header_len = usize::from(doff) * 4;
    if (size as usize) < header_len {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 frame size {size} smaller than header length {header_len}"
        )));
    }
    if size > max_frame_size {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 frame size {size} exceeds max_frame_size {max_frame_size}"
        )));
    }
    if frame_type != FRAME_TYPE_AMQP && frame_type != FRAME_TYPE_SASL {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 unsupported frame type 0x{frame_type:02x}"
        )));
    }

    let remaining = (size as usize) - MIN_FRAME_HEADER_LEN;
    let mut payload = Vec::with_capacity(remaining.min(64 * 1024));
    if remaining > 0 {
        reader.take(remaining as u64).read_to_end(&mut payload).await?;
        if payload.len() < remaining {
            return Err(RustMqError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated AMQP 1.0 frame payload",
            )));
        }
    }
    let ext_len = header_len - MIN_FRAME_HEADER_LEN;
    let body = Bytes::from(payload).slice(ext_len..);
    Ok(Some(Amqp10Frame {
        frame_type,
        channel,
        body,
    }))
}

/// Write and flush one AMQP 1.0 frame to an async writer.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &Amqp10Frame,
) -> Result<()> {
    let raw = frame.to_bytes()?;
    writer.write_all(&raw).await?;
    writer.flush().await?;
    Ok(())
}

// =========================================================================
// AMQP 1.0 Binary Type System (ISO/IEC 19464 Part 1 §1.6)
// =========================================================================

/// Complete ISO/IEC 19464 AMQP 1.0 dynamic value representation.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Ubyte(u8),
    Ushort(u16),
    Uint(u32),
    Ulong(u64),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Char(char),
    Timestamp(i64),
    Uuid([u8; 16]),
    Binary(Bytes),
    String(String),
    Symbol(String),
    List(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Array(Vec<Value>),
    Described(Box<Value>, Box<Value>),
}

impl Value {
    pub fn described_ulong(code: u64, value: Value) -> Self {
        Self::Described(Box::new(Self::Ulong(code)), Box::new(value))
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_u8(&self) -> Option<u8> {
        match self {
            Self::Ubyte(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_u16(&self) -> Option<u16> {
        match self {
            Self::Ushort(v) => Some(*v),
            Self::Ubyte(v) => Some(u16::from(*v)),
            _ => None,
        }
    }

    pub fn as_u32(&self) -> Option<u32> {
        match self {
            Self::Uint(v) => Some(*v),
            Self::Ushort(v) => Some(u32::from(*v)),
            Self::Ubyte(v) => Some(u32::from(*v)),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Ulong(v) => Some(*v),
            Self::Uint(v) => Some(u64::from(*v)),
            Self::Ushort(v) => Some(u64::from(*v)),
            Self::Ubyte(v) => Some(u64::from(*v)),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Long(v) => Some(*v),
            Self::Int(v) => Some(i64::from(*v)),
            Self::Short(v) => Some(i64::from(*v)),
            Self::Byte(v) => Some(i64::from(*v)),
            Self::Timestamp(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) | Self::Symbol(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&Bytes> {
        match self {
            Self::Binary(b) => Some(b),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Self::List(items) => Some(items.as_slice()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&[(Value, Value)]> {
        match self {
            Self::Map(entries) => Some(entries.as_slice()),
            _ => None,
        }
    }

    /// Extract a field with `multiple="true"` (accepts single value, Array, or List).
    pub fn as_symbol_list(&self) -> Option<Vec<String>> {
        match self {
            Self::Null => Some(Vec::new()),
            Self::Symbol(s) | Self::String(s) => Some(vec![s.clone()]),
            Self::Array(items) | Self::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.as_str()?.to_owned());
                }
                Some(out)
            }
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

/// Encode an AMQP 1.0 `Value` into `out` using canonical compact wire representations.
pub fn encode_value(val: &Value, out: &mut BytesMut) -> Result<()> {
    match val {
        Value::Null => out.put_u8(0x40),
        Value::Bool(true) => out.put_u8(0x41),
        Value::Bool(false) => out.put_u8(0x42),
        Value::Ubyte(v) => {
            out.put_u8(0x50);
            out.put_u8(*v);
        }
        Value::Byte(v) => {
            out.put_u8(0x51);
            out.put_i8(*v);
        }
        Value::Ushort(v) => {
            out.put_u8(0x60);
            out.put_u16(*v);
        }
        Value::Short(v) => {
            out.put_u8(0x61);
            out.put_i16(*v);
        }
        Value::Uint(0) => out.put_u8(0x43),
        Value::Uint(v) if *v <= u32::from(u8::MAX) => {
            out.put_u8(0x52);
            out.put_u8(*v as u8);
        }
        Value::Uint(v) => {
            out.put_u8(0x70);
            out.put_u32(*v);
        }
        Value::Ulong(0) => out.put_u8(0x44),
        Value::Ulong(v) if *v <= u64::from(u8::MAX) => {
            out.put_u8(0x53);
            out.put_u8(*v as u8);
        }
        Value::Ulong(v) => {
            out.put_u8(0x80);
            out.put_u64(*v);
        }
        Value::Int(v) if (i32::from(i8::MIN)..=i32::from(i8::MAX)).contains(v) => {
            out.put_u8(0x54);
            out.put_i8(*v as i8);
        }
        Value::Int(v) => {
            out.put_u8(0x71);
            out.put_i32(*v);
        }
        Value::Long(v) if (i64::from(i8::MIN)..=i64::from(i8::MAX)).contains(v) => {
            out.put_u8(0x55);
            out.put_i8(*v as i8);
        }
        Value::Long(v) => {
            out.put_u8(0x81);
            out.put_i64(*v);
        }
        Value::Float(v) => {
            out.put_u8(0x72);
            out.put_u32(v.to_bits());
        }
        Value::Double(v) => {
            out.put_u8(0x82);
            out.put_u64(v.to_bits());
        }
        Value::Char(c) => {
            out.put_u8(0x73);
            out.put_u32(*c as u32);
        }
        Value::Timestamp(ms) => {
            out.put_u8(0x83);
            out.put_i64(*ms);
        }
        Value::Uuid(bytes) => {
            out.put_u8(0x98);
            out.extend_from_slice(bytes);
        }
        Value::Binary(b) => encode_variable(0xa0, 0xb0, b, out)?,
        Value::String(s) => encode_variable(0xa1, 0xb1, s.as_bytes(), out)?,
        Value::Symbol(s) => encode_variable(0xa3, 0xb3, s.as_bytes(), out)?,
        Value::List(items) => encode_list(items, out)?,
        Value::Map(entries) => encode_map(entries, out)?,
        Value::Array(items) => encode_array(items, out)?,
        Value::Described(desc, inner) => {
            out.put_u8(0x00);
            encode_value(desc, out)?;
            encode_value(inner, out)?;
        }
    }
    Ok(())
}

/// Encode a `Value` into a freshly allocated `Bytes`.
pub fn encode_value_to_bytes(val: &Value) -> Result<Bytes> {
    let mut out = BytesMut::with_capacity(64);
    encode_value(val, &mut out)?;
    Ok(out.freeze())
}

fn encode_variable(code8: u8, code32: u8, data: &[u8], out: &mut BytesMut) -> Result<()> {
    if let Ok(len8) = u8::try_from(data.len()) {
        out.put_u8(code8);
        out.put_u8(len8);
    } else {
        let len32 = u32::try_from(data.len())
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 variable value exceeds u32::MAX".into()))?;
        out.put_u8(code32);
        out.put_u32(len32);
    }
    out.extend_from_slice(data);
    Ok(())
}

fn encode_list(items: &[Value], out: &mut BytesMut) -> Result<()> {
    if items.is_empty() {
        out.put_u8(0x45);
        return Ok(());
    }
    let mut body = BytesMut::new();
    for item in items {
        encode_value(item, &mut body)?;
    }
    let count = items.len();
    if count <= usize::from(u8::MAX) && body.len() < usize::from(u8::MAX) {
        out.put_u8(0xc0);
        out.put_u8((1 + body.len()) as u8);
        out.put_u8(count as u8);
    } else {
        let size32 = u32::try_from(4 + body.len())
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 list exceeds u32::MAX".into()))?;
        let count32 = u32::try_from(count)
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 list count exceeds u32::MAX".into()))?;
        out.put_u8(0xd0);
        out.put_u32(size32);
        out.put_u32(count32);
    }
    out.extend_from_slice(&body);
    Ok(())
}

fn encode_map(entries: &[(Value, Value)], out: &mut BytesMut) -> Result<()> {
    let mut body = BytesMut::new();
    for (k, v) in entries {
        encode_value(k, &mut body)?;
        encode_value(v, &mut body)?;
    }
    let elem_count = entries
        .len()
        .checked_mul(2)
        .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 map element count overflow".into()))?;
    if elem_count <= usize::from(u8::MAX) && body.len() < usize::from(u8::MAX) {
        out.put_u8(0xc1);
        out.put_u8((1 + body.len()) as u8);
        out.put_u8(elem_count as u8);
    } else {
        let size32 = u32::try_from(4 + body.len())
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 map exceeds u32::MAX".into()))?;
        let count32 = u32::try_from(elem_count)
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 map count exceeds u32::MAX".into()))?;
        out.put_u8(0xd1);
        out.put_u32(size32);
        out.put_u32(count32);
    }
    out.extend_from_slice(&body);
    Ok(())
}

fn encode_array(items: &[Value], out: &mut BytesMut) -> Result<()> {
    let mut ctor_and_elems = BytesMut::new();
    if items.is_empty() {
        // Empty array with Null constructor.
        ctor_and_elems.put_u8(0x40);
    } else {
        let ctor = choose_array_element_format(items)?;
        ctor_and_elems.put_u8(ctor);
        for item in items {
            encode_array_element(ctor, item, &mut ctor_and_elems)?;
        }
    }

    let count = items.len();
    if count <= usize::from(u8::MAX) && ctor_and_elems.len() < usize::from(u8::MAX) {
        out.put_u8(0xe0);
        out.put_u8((1 + ctor_and_elems.len()) as u8);
        out.put_u8(count as u8);
    } else {
        let size32 = u32::try_from(4 + ctor_and_elems.len())
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 array exceeds u32::MAX".into()))?;
        let count32 = u32::try_from(count)
            .map_err(|_| RustMqError::Protocol("AMQP 1.0 array count exceeds u32::MAX".into()))?;
        out.put_u8(0xf0);
        out.put_u32(size32);
        out.put_u32(count32);
    }
    out.extend_from_slice(&ctor_and_elems);
    Ok(())
}

fn choose_array_element_format(items: &[Value]) -> Result<u8> {
    let first = &items[0];
    let code = match first {
        Value::Null => 0x40,
        Value::Bool(_) => 0x56,
        Value::Ubyte(_) => 0x50,
        Value::Byte(_) => 0x51,
        Value::Ushort(_) => 0x60,
        Value::Short(_) => 0x61,
        Value::Uint(_) => {
            if items
                .iter()
                .all(|v| matches!(v, Value::Uint(n) if *n <= u32::from(u8::MAX)))
            {
                0x52
            } else {
                0x70
            }
        }
        Value::Ulong(_) => {
            if items
                .iter()
                .all(|v| matches!(v, Value::Ulong(n) if *n <= u64::from(u8::MAX)))
            {
                0x53
            } else {
                0x80
            }
        }
        Value::Int(_) => 0x71,
        Value::Long(_) => 0x81,
        Value::Float(_) => 0x72,
        Value::Double(_) => 0x82,
        Value::Char(_) => 0x73,
        Value::Timestamp(_) => 0x83,
        Value::Uuid(_) => 0x98,
        Value::Binary(_) => {
            if items
                .iter()
                .all(|v| matches!(v, Value::Binary(b) if b.len() <= usize::from(u8::MAX)))
            {
                0xa0
            } else {
                0xb0
            }
        }
        Value::String(_) => {
            if items
                .iter()
                .all(|v| matches!(v, Value::String(s) if s.len() <= usize::from(u8::MAX)))
            {
                0xa1
            } else {
                0xb1
            }
        }
        Value::Symbol(_) => {
            if items
                .iter()
                .all(|v| matches!(v, Value::Symbol(s) if s.len() <= usize::from(u8::MAX)))
            {
                0xa3
            } else {
                0xb3
            }
        }
        Value::List(_) => 0xd0,
        Value::Map(_) => 0xd1,
        Value::Array(_) | Value::Described(_, _) => {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 encoding nested array or described array elements is not supported"
                    .into(),
            ));
        }
    };
    Ok(code)
}

fn encode_array_element(ctor: u8, val: &Value, out: &mut BytesMut) -> Result<()> {
    match (ctor, val) {
        (0x40, Value::Null) => {}
        (0x56, Value::Bool(b)) => out.put_u8(u8::from(*b)),
        (0x50, Value::Ubyte(v)) => out.put_u8(*v),
        (0x51, Value::Byte(v)) => out.put_i8(*v),
        (0x60, Value::Ushort(v)) => out.put_u16(*v),
        (0x61, Value::Short(v)) => out.put_i16(*v),
        (0x52, Value::Uint(v)) => out.put_u8(*v as u8),
        (0x70, Value::Uint(v)) => out.put_u32(*v),
        (0x53, Value::Ulong(v)) => out.put_u8(*v as u8),
        (0x80, Value::Ulong(v)) => out.put_u64(*v),
        (0x71, Value::Int(v)) => out.put_i32(*v),
        (0x81, Value::Long(v)) => out.put_i64(*v),
        (0x72, Value::Float(v)) => out.put_u32(v.to_bits()),
        (0x82, Value::Double(v)) => out.put_u64(v.to_bits()),
        (0x73, Value::Char(c)) => out.put_u32(*c as u32),
        (0x83, Value::Timestamp(ms)) => out.put_i64(*ms),
        (0x98, Value::Uuid(u)) => out.extend_from_slice(u),
        (0xa0, Value::Binary(b)) => {
            out.put_u8(b.len() as u8);
            out.extend_from_slice(b);
        }
        (0xb0, Value::Binary(b)) => {
            let len = u32::try_from(b.len())
                .map_err(|_| RustMqError::Protocol("AMQP 1.0 binary too large".into()))?;
            out.put_u32(len);
            out.extend_from_slice(b);
        }
        (0xa1, Value::String(s)) | (0xa3, Value::Symbol(s)) => {
            out.put_u8(s.len() as u8);
            out.extend_from_slice(s.as_bytes());
        }
        (0xb1, Value::String(s)) | (0xb3, Value::Symbol(s)) => {
            let len = u32::try_from(s.len())
                .map_err(|_| RustMqError::Protocol("AMQP 1.0 string too large".into()))?;
            out.put_u32(len);
            out.extend_from_slice(s.as_bytes());
        }
        (0xd0, Value::List(items)) => {
            let mut body = BytesMut::new();
            for item in items {
                encode_value(item, &mut body)?;
            }
            let size32 = u32::try_from(4 + body.len())
                .map_err(|_| RustMqError::Protocol("AMQP 1.0 list too large".into()))?;
            let count32 = u32::try_from(items.len())
                .map_err(|_| RustMqError::Protocol("AMQP 1.0 list too large".into()))?;
            out.put_u32(size32);
            out.put_u32(count32);
            out.extend_from_slice(&body);
        }
        (0xd1, Value::Map(entries)) => {
            let mut body = BytesMut::new();
            for (k, v) in entries {
                encode_value(k, &mut body)?;
                encode_value(v, &mut body)?;
            }
            let size32 = u32::try_from(4 + body.len())
                .map_err(|_| RustMqError::Protocol("AMQP 1.0 map too large".into()))?;
            let count32 = u32::try_from(entries.len() * 2)
                .map_err(|_| RustMqError::Protocol("AMQP 1.0 map too large".into()))?;
            out.put_u32(size32);
            out.put_u32(count32);
            out.extend_from_slice(&body);
        }
        _ => {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 heterogeneous array element for constructor 0x{ctor:02x}"
            )));
        }
    }
    Ok(())
}

const MAX_DECODE_NODES: usize = 65_536;
const MAX_DECODE_CLONE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
struct DecodeBudget {
    nodes: usize,
    clone_bytes: usize,
}

impl DecodeBudget {
    fn new() -> Self {
        Self {
            nodes: MAX_DECODE_NODES,
            clone_bytes: MAX_DECODE_CLONE_BYTES,
        }
    }

    fn consume_node(&mut self) -> Result<()> {
        if self.nodes == 0 {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 decoded value exceeds maximum node budget ({MAX_DECODE_NODES})"
            )));
        }
        self.nodes -= 1;
        Ok(())
    }

    fn consume_nodes(&mut self, count: usize) -> Result<()> {
        if self.nodes < count {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 value exceeds maximum decoded element budget".into(),
            ));
        }
        self.nodes -= count;
        Ok(())
    }

    fn consume_clone_bytes(&mut self, bytes: usize) -> Result<()> {
        if self.clone_bytes < bytes {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 described array exceeds maximum descriptor clone memory budget ({MAX_DECODE_CLONE_BYTES} bytes)"
            )));
        }
        self.clone_bytes -= bytes;
        Ok(())
    }
}

fn value_clone_cost(val: &Value) -> (usize, usize) {
    match val {
        Value::String(s) | Value::Symbol(s) => (1, s.len()),
        Value::Binary(b) => (1, b.len()),
        Value::List(items) | Value::Array(items) => {
            let mut nodes = 1usize;
            let mut bytes = 0usize;
            for item in items {
                let (n, b) = value_clone_cost(item);
                nodes = nodes.saturating_add(n);
                bytes = bytes.saturating_add(b);
            }
            (nodes, bytes)
        }
        Value::Map(entries) => {
            let mut nodes = 1usize;
            let mut bytes = 0usize;
            for (k, v) in entries {
                let (kn, kb) = value_clone_cost(k);
                let (vn, vb) = value_clone_cost(v);
                nodes = nodes.saturating_add(kn).saturating_add(vn);
                bytes = bytes.saturating_add(kb).saturating_add(vb);
            }
            (nodes, bytes)
        }
        Value::Described(d, inner) => {
            let (dn, db) = value_clone_cost(d);
            let (in_, ib) = value_clone_cost(inner);
            (
                1usize.saturating_add(dn).saturating_add(in_),
                db.saturating_add(ib),
            )
        }
        _ => (1, 0),
    }
}

/// Decode a single AMQP 1.0 `Value` from `input`, advancing `input` past the consumed bytes.
pub fn decode_value(input: &mut &[u8]) -> Result<Value> {
    let mut budget = DecodeBudget::new();
    decode_value_depth(input, 0, &mut budget)
}

/// Decode all concatenated AMQP 1.0 `Value`s from a slice (e.g., Message sections).
pub fn decode_all_values(mut input: &[u8]) -> Result<Vec<Value>> {
    let mut budget = DecodeBudget::new();
    let mut values = Vec::new();
    while !input.is_empty() {
        values.push(decode_value_depth(&mut input, 0, &mut budget)?);
    }
    Ok(values)
}

fn take_bytes<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if input.len() < n {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 truncated value: need {n} bytes, have {}",
            input.len()
        )));
    }
    let (head, tail) = input.split_at(n);
    *input = tail;
    Ok(head)
}

fn take_u8(input: &mut &[u8]) -> Result<u8> {
    Ok(take_bytes(input, 1)?[0])
}

fn take_u16(input: &mut &[u8]) -> Result<u16> {
    let b = take_bytes(input, 2)?;
    Ok(u16::from_be_bytes([b[0], b[1]]))
}

fn take_u32(input: &mut &[u8]) -> Result<u32> {
    let b = take_bytes(input, 4)?;
    Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
}

fn take_u64(input: &mut &[u8]) -> Result<u64> {
    let b = take_bytes(input, 8)?;
    Ok(u64::from_be_bytes([
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
    ]))
}

fn decode_value_depth(
    input: &mut &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value> {
    if depth >= MAX_DECODE_DEPTH {
        return Err(RustMqError::Protocol(
            "AMQP 1.0 value exceeds maximum nesting depth".into(),
        ));
    }
    budget.consume_node()?;
    let code = take_u8(input)?;
    if code == 0x00 {
        let descriptor = decode_value_depth(input, depth + 1, budget)?;
        let described = decode_value_depth(input, depth + 1, budget)?;
        return Ok(Value::Described(Box::new(descriptor), Box::new(described)));
    }
    decode_body_for_code(code, input, depth, budget)
}

#[derive(Debug, Clone)]
enum ArrayCtor {
    Primitive(u8),
    Described {
        desc: Value,
        desc_nodes: usize,
        desc_bytes: usize,
        inner: Box<ArrayCtor>,
    },
}

impl ArrayCtor {
    fn is_zero_width(&self) -> bool {
        match self {
            Self::Primitive(code) => matches!(code, 0x40..=0x45),
            Self::Described { inner, .. } => inner.is_zero_width(),
        }
    }

    fn per_element_cost(&self) -> (usize, usize) {
        match self {
            Self::Primitive(_) => (1, 0),
            Self::Described {
                desc_nodes,
                desc_bytes,
                inner,
                ..
            } => {
                let (in_, ib) = inner.per_element_cost();
                (
                    1usize.saturating_add(*desc_nodes).saturating_add(in_),
                    desc_bytes.saturating_add(ib),
                )
            }
        }
    }
}

fn decode_array_ctor(
    input: &mut &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ArrayCtor> {
    if depth >= MAX_DECODE_DEPTH {
        return Err(RustMqError::Protocol(
            "AMQP 1.0 array constructor exceeds maximum nesting depth".into(),
        ));
    }
    budget.consume_node()?;
    let code = take_u8(input)?;
    if code == 0x00 {
        let desc = decode_value_depth(input, depth + 1, budget)?;
        let (desc_nodes, desc_bytes) = value_clone_cost(&desc);
        let inner = decode_array_ctor(input, depth + 1, budget)?;
        Ok(ArrayCtor::Described {
            desc,
            desc_nodes,
            desc_bytes,
            inner: Box::new(inner),
        })
    } else {
        Ok(ArrayCtor::Primitive(code))
    }
}

fn decode_array_element(
    ctor: &ArrayCtor,
    input: &mut &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value> {
    budget.consume_node()?;
    match ctor {
        ArrayCtor::Primitive(code) => decode_body_for_code(*code, input, depth, budget),
        ArrayCtor::Described {
            desc,
            desc_nodes,
            inner,
            ..
        } => {
            budget.consume_nodes(*desc_nodes)?;
            let val = decode_array_element(inner, input, depth + 1, budget)?;
            Ok(Value::Described(Box::new(desc.clone()), Box::new(val)))
        }
    }
}

fn decode_body_for_code(
    code: u8,
    input: &mut &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value> {
    match code {
        // Fixed 0-byte
        0x40 => Ok(Value::Null),
        0x41 => Ok(Value::Bool(true)),
        0x42 => Ok(Value::Bool(false)),
        0x43 => Ok(Value::Uint(0)),
        0x44 => Ok(Value::Ulong(0)),
        0x45 => Ok(Value::List(Vec::new())),

        // Fixed 1-byte
        0x50 => Ok(Value::Ubyte(take_u8(input)?)),
        0x51 => Ok(Value::Byte(take_u8(input)? as i8)),
        0x52 => Ok(Value::Uint(u32::from(take_u8(input)?))),
        0x53 => Ok(Value::Ulong(u64::from(take_u8(input)?))),
        0x54 => Ok(Value::Int(i32::from(take_u8(input)? as i8))),
        0x55 => Ok(Value::Long(i64::from(take_u8(input)? as i8))),
        0x56 => {
            let b = take_u8(input)?;
            match b {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                other => Err(RustMqError::Protocol(format!(
                    "AMQP 1.0 invalid boolean byte 0x{other:02x}; expected 0x00 or 0x01"
                ))),
            }
        }

        // Fixed 2-byte
        0x60 => Ok(Value::Ushort(take_u16(input)?)),
        0x61 => Ok(Value::Short(take_u16(input)? as i16)),

        // Fixed 4-byte
        0x70 => Ok(Value::Uint(take_u32(input)?)),
        0x71 => Ok(Value::Int(take_u32(input)? as i32)),
        0x72 => Ok(Value::Float(f32::from_bits(take_u32(input)?))),
        0x73 => {
            let cp = take_u32(input)?;
            let ch = char::from_u32(cp).ok_or_else(|| {
                RustMqError::Protocol(format!("AMQP 1.0 invalid UTF-32 char 0x{cp:08x}"))
            })?;
            Ok(Value::Char(ch))
        }
        0x74 => {
            // decimal32 -> raw 4-byte binary fallback
            let raw = take_bytes(input, 4)?;
            Ok(Value::Binary(Bytes::copy_from_slice(raw)))
        }

        // Fixed 8-byte
        0x80 => Ok(Value::Ulong(take_u64(input)?)),
        0x81 => Ok(Value::Long(take_u64(input)? as i64)),
        0x82 => Ok(Value::Double(f64::from_bits(take_u64(input)?))),
        0x83 => Ok(Value::Timestamp(take_u64(input)? as i64)),
        0x84 => {
            // decimal64 -> raw 8-byte binary fallback
            let raw = take_bytes(input, 8)?;
            Ok(Value::Binary(Bytes::copy_from_slice(raw)))
        }

        // Fixed 16-byte
        0x94 => {
            // decimal128 -> raw 16-byte binary fallback
            let raw = take_bytes(input, 16)?;
            Ok(Value::Binary(Bytes::copy_from_slice(raw)))
        }
        0x98 => {
            let raw = take_bytes(input, 16)?;
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(raw);
            Ok(Value::Uuid(uuid))
        }

        // Variable 1-byte length
        0xa0 => {
            let len = usize::from(take_u8(input)?);
            let raw = take_bytes(input, len)?;
            Ok(Value::Binary(Bytes::copy_from_slice(raw)))
        }
        0xa1 => {
            let len = usize::from(take_u8(input)?);
            let raw = take_bytes(input, len)?;
            let s = std::str::from_utf8(raw)
                .map_err(|e| RustMqError::Protocol(format!("AMQP 1.0 invalid UTF-8 string: {e}")))?;
            Ok(Value::String(s.to_owned()))
        }
        0xa3 => {
            let len = usize::from(take_u8(input)?);
            let raw = take_bytes(input, len)?;
            let s = std::str::from_utf8(raw)
                .map_err(|e| RustMqError::Protocol(format!("AMQP 1.0 invalid symbol: {e}")))?;
            Ok(Value::Symbol(s.to_owned()))
        }

        // Variable 4-byte length
        0xb0 => {
            let len = take_u32(input)? as usize;
            let raw = take_bytes(input, len)?;
            Ok(Value::Binary(Bytes::copy_from_slice(raw)))
        }
        0xb1 => {
            let len = take_u32(input)? as usize;
            let raw = take_bytes(input, len)?;
            let s = std::str::from_utf8(raw)
                .map_err(|e| RustMqError::Protocol(format!("AMQP 1.0 invalid UTF-8 string: {e}")))?;
            Ok(Value::String(s.to_owned()))
        }
        0xb3 => {
            let len = take_u32(input)? as usize;
            let raw = take_bytes(input, len)?;
            let s = std::str::from_utf8(raw)
                .map_err(|e| RustMqError::Protocol(format!("AMQP 1.0 invalid symbol: {e}")))?;
            Ok(Value::Symbol(s.to_owned()))
        }

        // Compound: List
        0xc0 => {
            let size = usize::from(take_u8(input)?);
            if size < 1 {
                return Err(RustMqError::Protocol("AMQP 1.0 list8 size < 1".into()));
            }
            let count = usize::from(take_u8(input)?);
            let mut sub = take_bytes(input, size - 1)?;
            decode_list_items(&mut sub, count, depth + 1, budget)
        }
        0xd0 => {
            let size = take_u32(input)? as usize;
            if size < 4 {
                return Err(RustMqError::Protocol("AMQP 1.0 list32 size < 4".into()));
            }
            let count = take_u32(input)? as usize;
            let mut sub = take_bytes(input, size - 4)?;
            decode_list_items(&mut sub, count, depth + 1, budget)
        }

        // Compound: Map
        0xc1 => {
            let size = usize::from(take_u8(input)?);
            if size < 1 {
                return Err(RustMqError::Protocol("AMQP 1.0 map8 size < 1".into()));
            }
            let count = usize::from(take_u8(input)?);
            let mut sub = take_bytes(input, size - 1)?;
            decode_map_entries(&mut sub, count, depth + 1, budget)
        }
        0xd1 => {
            let size = take_u32(input)? as usize;
            if size < 4 {
                return Err(RustMqError::Protocol("AMQP 1.0 map32 size < 4".into()));
            }
            let count = take_u32(input)? as usize;
            let mut sub = take_bytes(input, size - 4)?;
            decode_map_entries(&mut sub, count, depth + 1, budget)
        }

        // Array
        0xe0 => {
            let size = usize::from(take_u8(input)?);
            if size < 1 {
                return Err(RustMqError::Protocol("AMQP 1.0 array8 size < 1".into()));
            }
            let count = usize::from(take_u8(input)?);
            let mut sub = take_bytes(input, size - 1)?;
            decode_array_items(&mut sub, count, depth + 1, budget)
        }
        0xf0 => {
            let size = take_u32(input)? as usize;
            if size < 4 {
                return Err(RustMqError::Protocol("AMQP 1.0 array32 size < 4".into()));
            }
            let count = take_u32(input)? as usize;
            let mut sub = take_bytes(input, size - 4)?;
            decode_array_items(&mut sub, count, depth + 1, budget)
        }

        other => Err(RustMqError::Protocol(format!(
            "AMQP 1.0 unsupported format code 0x{other:02x}"
        ))),
    }
}

fn decode_list_items(
    sub: &mut &[u8],
    count: usize,
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value> {
    if count > sub.len() || count > budget.nodes {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 list count {count} exceeds remaining {} bytes or decode budget",
            sub.len()
        )));
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(decode_value_depth(sub, depth, budget)?);
    }
    if !sub.is_empty() {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 list has {} unexpected trailing bytes",
            sub.len()
        )));
    }
    Ok(Value::List(items))
}

fn decode_map_entries(
    sub: &mut &[u8],
    count: usize,
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value> {
    if !count.is_multiple_of(2) {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 map count {count} is odd"
        )));
    }
    if count > sub.len() || count > budget.nodes {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 map count {count} exceeds remaining {} bytes or decode budget",
            sub.len()
        )));
    }
    let pair_count = count / 2;
    let mut entries = Vec::with_capacity(pair_count);
    for _ in 0..pair_count {
        let k = decode_value_depth(sub, depth, budget)?;
        let v = decode_value_depth(sub, depth, budget)?;
        entries.push((k, v));
    }
    if !sub.is_empty() {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 map has {} unexpected trailing bytes",
            sub.len()
        )));
    }
    Ok(Value::Map(entries))
}

fn decode_array_items(
    sub: &mut &[u8],
    count: usize,
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value> {
    let ctor = decode_array_ctor(sub, depth, budget)?;
    let is_zero_width = ctor.is_zero_width();
    let (nodes_per_elem, bytes_per_elem) = ctor.per_element_cost();
    if count.saturating_mul(nodes_per_elem) > budget.nodes {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 array count {count} (cost {nodes_per_elem}/elem) exceeds remaining decode budget ({})",
            budget.nodes
        )));
    }
    budget.consume_clone_bytes(count.saturating_mul(bytes_per_elem))?;
    if !is_zero_width && count > sub.len() {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 array count {count} exceeds remaining {} bytes",
            sub.len()
        )));
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(decode_array_element(&ctor, sub, depth, budget)?);
    }
    if !sub.is_empty() {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 array has {} unexpected trailing bytes",
            sub.len()
        )));
    }
    Ok(Value::Array(items))
}

#[cfg(test)]
mod tests {
    use super::{Value, decode_value};

    #[test]
    fn decode_handles_described_zero_width_array_and_blocks_amplification_bomb() {
        // Valid small described zero-width array: array8(size=4, count=3, ctor=0x00 0x44 0x40)
        let small: &[u8] = &[0xe0, 0x04, 0x03, 0x00, 0x44, 0x40];
        let mut cur = small;
        let val = decode_value(&mut cur).expect("valid described zero-width array must decode");
        assert!(matches!(val, Value::Array(ref items) if items.len() == 3));

        // Amplification bomb: list of 16 zero-width arrays each claiming 10,000 elements -> 160,000 nodes
        // in ~160 bytes! Must be rejected by total decoded node budget.
        let mut bomb = vec![0xd0, 0, 0, 0, 0, 0, 0, 0, 16]; // list32, count=16
        for _ in 0..16 {
            // array32: size=5, count=10_000, ctor=0x40 (Null)
            bomb.push(0xf0);
            bomb.extend_from_slice(&5u32.to_be_bytes());
            bomb.extend_from_slice(&10_000u32.to_be_bytes());
            bomb.push(0x40);
        }
        let body_size = (bomb.len() - 5) as u32;
        bomb[1..5].copy_from_slice(&body_size.to_be_bytes());
        let mut bomb_cur = bomb.as_slice();
        assert!(
            decode_value(&mut bomb_cur).is_err(),
            "AMQP 1.0 zero-width array amplification bomb must be rejected by node budget"
        );

        // Deep-clone amplification bomb: 29-byte outer array32(count=24_000) whose descriptor is
        // an inner array32(count=16_000, Null) -> 384M nodes if cloned without charging desc cost!
        let mut inner = vec![0xf0];
        inner.extend_from_slice(&5u32.to_be_bytes());
        inner.extend_from_slice(&16_000u32.to_be_bytes());
        inner.push(0x40);
        let mut outer = vec![0xf0];
        let outer_size = (4 + 1 + inner.len() + 1) as u32;
        outer.extend_from_slice(&outer_size.to_be_bytes());
        outer.extend_from_slice(&24_000u32.to_be_bytes());
        outer.push(0x00); // described ctor
        outer.extend_from_slice(&inner);
        outer.push(0x40); // zero-width Null element
        let mut outer_cur = outer.as_slice();
        assert!(
            decode_value(&mut outer_cur).is_err(),
            "described array deep-clone OOM bomb must be rejected before allocation"
        );

        // Large string descriptor clone bomb: 30_000 * 60 KiB string descriptor (~1.8 GiB)
        let mut str_desc = vec![0xb1]; // str32
        let big_str = vec![b'A'; 60_000];
        str_desc.extend_from_slice(&(big_str.len() as u32).to_be_bytes());
        str_desc.extend_from_slice(&big_str);
        let mut str_outer = vec![0xf0];
        let str_outer_size = (4 + 1 + str_desc.len() + 1) as u32;
        str_outer.extend_from_slice(&str_outer_size.to_be_bytes());
        str_outer.extend_from_slice(&30_000u32.to_be_bytes());
        str_outer.push(0x00);
        str_outer.extend_from_slice(&str_desc);
        str_outer.push(0x40);
        let mut str_cur = str_outer.as_slice();
        assert!(
            decode_value(&mut str_cur).is_err(),
            "described array large-string clone bomb must be rejected before allocation"
        );

        // Multi-array cumulative clone bomb within a single 64 KiB pre-auth frame:
        // 16 described arrays each cloning 1_048 * 4_000 bytes (~4.19 MiB each -> ~67 MiB total)
        // stays under MAX_DECODE_NODES and per-array 4 MiB cap unless clone budget is shared.
        let mut multi_list = vec![0xd0, 0, 0, 0, 0, 0, 0, 0, 16]; // list32, count=16
        let mut item_desc = vec![0xb1];
        let chunk_str = vec![b'B'; 4_000];
        item_desc.extend_from_slice(&(chunk_str.len() as u32).to_be_bytes());
        item_desc.extend_from_slice(&chunk_str);
        let item_size = (4 + 1 + item_desc.len() + 1) as u32;
        for _ in 0..16 {
            multi_list.push(0xf0); // array32
            multi_list.extend_from_slice(&item_size.to_be_bytes());
            multi_list.extend_from_slice(&1_048u32.to_be_bytes());
            multi_list.push(0x00);
            multi_list.extend_from_slice(&item_desc);
            multi_list.push(0x40);
        }
        let multi_body_size = (multi_list.len() - 5) as u32;
        multi_list[1..5].copy_from_slice(&multi_body_size.to_be_bytes());
        assert!(multi_list.len() < 65_536);
        let mut multi_cur = multi_list.as_slice();
        assert!(
            decode_value(&mut multi_cur).is_err(),
            "multi-array cumulative descriptor clone bomb must be rejected by shared clone budget"
        );
    }

    #[test]
    fn codec_rejects_invalid_bool_byte_and_trailing_composite_bytes() {
        // 0x56 boolean byte must be 0x00 or 0x01 only (AMQP 1.0 §1.6.2).
        let mut bad_bool: &[u8] = &[0x56, 0x02];
        assert!(
            decode_value(&mut bad_bool).is_err(),
            "0x56 boolean with value 2 must be rejected"
        );
        let mut ok_true: &[u8] = &[0x56, 0x01];
        assert_eq!(decode_value(&mut ok_true).unwrap(), Value::Bool(true));

        // list8(size=3, count=1, item=0x41, trailing=0x99)
        let mut bad_list: &[u8] = &[0xc0, 0x03, 0x01, 0x41, 0x99];
        assert!(
            decode_value(&mut bad_list).is_err(),
            "list8 with trailing garbage byte inside size must be rejected"
        );

        // map8(size=4, count=2, k=0x41, v=0x42, trailing=0x99)
        let mut bad_map: &[u8] = &[0xc1, 0x04, 0x02, 0x41, 0x42, 0x99];
        assert!(
            decode_value(&mut bad_map).is_err(),
            "map8 with trailing garbage byte inside size must be rejected"
        );

        // array8(size=3, count=1, ctor=0x41 (zero-width true), trailing=0x99)
        let mut bad_arr: &[u8] = &[0xe0, 0x03, 0x01, 0x41, 0x99];
        assert!(
            decode_value(&mut bad_arr).is_err(),
            "array8 with trailing garbage byte inside size must be rejected"
        );
    }
}
