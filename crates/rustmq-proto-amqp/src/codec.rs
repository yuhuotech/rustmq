use bytes::{BufMut, Bytes, BytesMut};
use rustmq_core_rmq::{AmqpError, BasicProperties, FieldTable, FieldValue, RmqResult};

const MAX_DECODE_DEPTH: usize = 64;
const MAX_FIELD_ELEMENTS: usize = 16_384;

/// Zero-copy binary cursor for decoding AMQP 0-9-1 frames.
pub struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
    depth: usize,
    remaining_elements: usize,
}

impl<'a> WireReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self {
            buf,
            pos: 0,
            depth: 0,
            remaining_elements: MAX_FIELD_ELEMENTS,
        }
    }

    fn with_limits(buf: &'a [u8], depth: usize, remaining_elements: usize) -> Self {
        Self {
            buf,
            pos: 0,
            depth,
            remaining_elements,
        }
    }

    fn consume_element(&mut self) -> RmqResult<()> {
        if self.remaining_elements == 0 {
            return Err(AmqpError::frame_error(
                "FRAME_ERROR - field table/array exceeds maximum element count",
            ));
        }
        self.remaining_elements -= 1;
        Ok(())
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> RmqResult<&'a [u8]> {
        if self.remaining() < n {
            return Err(AmqpError::frame_error(format!(
                "FRAME_ERROR - truncated AMQP payload (need {n} bytes, have {})",
                self.remaining()
            )));
        }
        let start = self.pos;
        self.pos += n;
        Ok(&self.buf[start..start + n])
    }

    pub fn read_u8(&mut self) -> RmqResult<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn read_i8(&mut self) -> RmqResult<i8> {
        Ok(self.take(1)?[0] as i8)
    }

    pub fn read_u16(&mut self) -> RmqResult<u16> {
        let s = self.take(2)?;
        Ok(u16::from_be_bytes([s[0], s[1]]))
    }

    pub fn read_i16(&mut self) -> RmqResult<i16> {
        let s = self.take(2)?;
        Ok(i16::from_be_bytes([s[0], s[1]]))
    }

    pub fn read_u32(&mut self) -> RmqResult<u32> {
        let s = self.take(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub fn read_i32(&mut self) -> RmqResult<i32> {
        let s = self.take(4)?;
        Ok(i32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub fn read_u64(&mut self) -> RmqResult<u64> {
        let s = self.take(8)?;
        Ok(u64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub fn read_i64(&mut self) -> RmqResult<i64> {
        let s = self.take(8)?;
        Ok(i64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub fn read_f32(&mut self) -> RmqResult<f32> {
        let s = self.take(4)?;
        Ok(f32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub fn read_f64(&mut self) -> RmqResult<f64> {
        let s = self.take(8)?;
        Ok(f64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub fn read_short_str(&mut self) -> RmqResult<String> {
        let len = self.read_u8()? as usize;
        let raw = self.take(len)?;
        Ok(String::from_utf8_lossy(raw).into_owned())
    }

    pub fn read_long_str_bytes(&mut self) -> RmqResult<Vec<u8>> {
        let len = self.read_u32()? as usize;
        let raw = self.take(len)?;
        Ok(raw.to_vec())
    }

    pub fn read_long_str(&mut self) -> RmqResult<String> {
        let bytes = self.read_long_str_bytes()?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    pub fn read_field_table(&mut self) -> RmqResult<FieldTable> {
        if self.depth >= MAX_DECODE_DEPTH {
            return Err(AmqpError::frame_error(
                "FRAME_ERROR - field table exceeds maximum nesting depth",
            ));
        }
        let byte_len = self.read_u32()? as usize;
        let slice = self.take(byte_len)?;
        decode_field_table_entries_inner(slice, self.depth + 1, &mut self.remaining_elements)
    }

    pub fn read_field_array(&mut self) -> RmqResult<Vec<FieldValue>> {
        if self.depth >= MAX_DECODE_DEPTH {
            return Err(AmqpError::frame_error(
                "FRAME_ERROR - field array exceeds maximum nesting depth",
            ));
        }
        let byte_len = self.read_u32()? as usize;
        let slice = self.take(byte_len)?;
        let mut sub = WireReader::with_limits(slice, self.depth + 1, self.remaining_elements);
        let mut items = Vec::new();
        while sub.remaining() > 0 {
            sub.consume_element()?;
            items.push(sub.read_field_value()?);
        }
        self.remaining_elements = sub.remaining_elements;
        Ok(items)
    }

    /// Decode a single `FieldValue` following RabbitMQ AMQP 0-9-1 Errata tags.
    pub fn read_field_value(&mut self) -> RmqResult<FieldValue> {
        let tag = self.read_u8()?;
        match tag {
            b't' => Ok(FieldValue::Bool(self.read_u8()? != 0)),
            b'b' => Ok(FieldValue::ShortShortInt(self.read_i8()?)),
            b'B' => Ok(FieldValue::ShortShortUint(self.read_u8()?)),
            // RabbitMQ AMQP 0-9-1 Errata: lowercase 's' is signed 16-bit integer!
            // Also accept spec 'U' on decode for compatibility.
            b's' | b'U' => Ok(FieldValue::ShortInt(self.read_i16()?)),
            b'u' => Ok(FieldValue::ShortUint(self.read_u16()?)),
            b'I' => Ok(FieldValue::LongInt(self.read_i32()?)),
            b'i' => Ok(FieldValue::LongUint(self.read_u32()?)),
            b'l' => Ok(FieldValue::LongLongInt(self.read_i64()?)),
            b'f' => Ok(FieldValue::Float(self.read_f32()?)),
            b'd' => Ok(FieldValue::Double(self.read_f64()?)),
            b'D' => {
                let scale = self.read_u8()?;
                let value = self.read_i32()?;
                Ok(FieldValue::Decimal { scale, value })
            }
            b'S' => Ok(FieldValue::LongString(self.read_long_str()?)),
            b'A' => Ok(FieldValue::FieldArray(self.read_field_array()?)),
            b'T' => Ok(FieldValue::Timestamp(self.read_u64()?)),
            b'F' => Ok(FieldValue::FieldTable(self.read_field_table()?)),
            b'V' => Ok(FieldValue::Void),
            b'x' => Ok(FieldValue::ByteArray(self.read_long_str_bytes()?)),
            other => Err(AmqpError::frame_error(format!(
                "FRAME_ERROR - unsupported field value tag '{}' (0x{other:02X})",
                other as char
            ))),
        }
    }
}

/// Decode raw field-table key/value entries without a leading 4-byte byte-length prefix
/// (used by both `read_field_table` and `AMQPLAIN` SASL response parsing).
pub fn decode_field_table_entries(slice: &[u8]) -> RmqResult<FieldTable> {
    let mut remaining = MAX_FIELD_ELEMENTS;
    decode_field_table_entries_inner(slice, 0, &mut remaining)
}

fn decode_field_table_entries_inner(
    slice: &[u8],
    depth: usize,
    remaining_elements: &mut usize,
) -> RmqResult<FieldTable> {
    if depth > MAX_DECODE_DEPTH {
        return Err(AmqpError::frame_error(
            "FRAME_ERROR - field table exceeds maximum nesting depth",
        ));
    }
    let mut sub = WireReader::with_limits(slice, depth, *remaining_elements);
    let mut table = FieldTable::new();
    while sub.remaining() > 0 {
        sub.consume_element()?;
        let key = sub.read_short_str()?;
        let val = sub.read_field_value()?;
        table.insert(key, val);
    }
    *remaining_elements = sub.remaining_elements;
    Ok(table)
}

/// Binary encoder for AMQP 0-9-1 frames.
pub struct WireWriter {
    buf: BytesMut,
}

impl WireWriter {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(cap),
        }
    }

    pub fn finish(self) -> Bytes {
        self.buf.freeze()
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.put_u8(v);
    }

    pub fn write_i8(&mut self, v: i8) {
        self.buf.put_i8(v);
    }

    pub fn write_u16(&mut self, v: u16) {
        self.buf.put_u16(v);
    }

    pub fn write_i16(&mut self, v: i16) {
        self.buf.put_i16(v);
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.put_u32(v);
    }

    pub fn write_i32(&mut self, v: i32) {
        self.buf.put_i32(v);
    }

    pub fn write_u64(&mut self, v: u64) {
        self.buf.put_u64(v);
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.put_i64(v);
    }

    pub fn write_f32(&mut self, v: f32) {
        self.buf.put_f32(v);
    }

    pub fn write_f64(&mut self, v: f64) {
        self.buf.put_f64(v);
    }

    pub fn write_short_str(&mut self, s: &str) {
        let mut len = s.len().min(u8::MAX as usize);
        while len > 0 && !s.is_char_boundary(len) {
            len -= 1;
        }
        self.buf.put_u8(len as u8);
        self.buf.put_slice(&s.as_bytes()[..len]);
    }

    pub fn write_long_str_bytes(&mut self, bytes: &[u8]) {
        self.buf.put_u32(bytes.len() as u32);
        self.buf.put_slice(bytes);
    }

    pub fn write_long_str(&mut self, s: &str) {
        self.write_long_str_bytes(s.as_bytes());
    }

    pub fn write_field_table(&mut self, table: &FieldTable) {
        let mut inner = WireWriter::with_capacity(table.len() * 16);
        for (k, v) in table {
            inner.write_short_str(k);
            inner.write_field_value(v);
        }
        let encoded = inner.finish();
        self.write_u32(encoded.len() as u32);
        self.buf.put_slice(&encoded);
    }

    pub fn write_field_array(&mut self, items: &[FieldValue]) {
        let mut inner = WireWriter::with_capacity(items.len() * 8);
        for item in items {
            inner.write_field_value(item);
        }
        let encoded = inner.finish();
        self.write_u32(encoded.len() as u32);
        self.buf.put_slice(&encoded);
    }

    /// Encode a single `FieldValue` using exact RabbitMQ AMQP 0-9-1 Errata tags.
    pub fn write_field_value(&mut self, val: &FieldValue) {
        match val {
            FieldValue::Bool(b) => {
                self.write_u8(b't');
                self.write_u8(u8::from(*b));
            }
            FieldValue::ShortShortInt(v) => {
                self.write_u8(b'b');
                self.write_i8(*v);
            }
            FieldValue::ShortShortUint(v) => {
                self.write_u8(b'B');
                self.write_u8(*v);
            }
            FieldValue::ShortInt(v) => {
                // RabbitMQ AMQP 0-9-1 Errata: lowercase 's' for signed 16-bit integer!
                self.write_u8(b's');
                self.write_i16(*v);
            }
            FieldValue::ShortUint(v) => {
                self.write_u8(b'u');
                self.write_u16(*v);
            }
            FieldValue::LongInt(v) => {
                self.write_u8(b'I');
                self.write_i32(*v);
            }
            FieldValue::LongUint(v) => {
                self.write_u8(b'i');
                self.write_u32(*v);
            }
            FieldValue::LongLongInt(v) => {
                self.write_u8(b'l');
                self.write_i64(*v);
            }
            FieldValue::Float(v) => {
                self.write_u8(b'f');
                self.write_f32(*v);
            }
            FieldValue::Double(v) => {
                self.write_u8(b'd');
                self.write_f64(*v);
            }
            FieldValue::Decimal { scale, value } => {
                self.write_u8(b'D');
                self.write_u8(*scale);
                self.write_i32(*value);
            }
            FieldValue::LongString(s) => {
                self.write_u8(b'S');
                self.write_long_str(s);
            }
            FieldValue::FieldArray(arr) => {
                self.write_u8(b'A');
                self.write_field_array(arr);
            }
            FieldValue::Timestamp(ts) => {
                self.write_u8(b'T');
                self.write_u64(*ts);
            }
            FieldValue::FieldTable(tbl) => {
                self.write_u8(b'F');
                self.write_field_table(tbl);
            }
            FieldValue::Void => {
                self.write_u8(b'V');
            }
            FieldValue::ByteArray(bytes) => {
                self.write_u8(b'x');
                self.write_long_str_bytes(bytes);
            }
        }
    }
}

/// Pack consecutive AMQP method boolean flags into a single octet (LSB first).
#[inline]
pub fn pack_bits(flags: &[bool]) -> u8 {
    let mut byte = 0u8;
    for (idx, &flag) in flags.iter().enumerate().take(8) {
        if flag {
            byte |= 1u8 << idx;
        }
    }
    byte
}

/// Unpack a single boolean flag at bit index `idx` (0 = LSB).
#[inline]
pub fn unpack_bit(byte: u8, idx: u8) -> bool {
    idx < 8 && (byte & (1u8 << idx)) != 0
}

// =========================================================================
// Content Header (`BasicProperties` wire codec)
// =========================================================================

pub const BASIC_CLASS_ID: u16 = 60;

const FLAG_CONTENT_TYPE: u16 = 1 << 15;
const FLAG_CONTENT_ENCODING: u16 = 1 << 14;
const FLAG_HEADERS: u16 = 1 << 13;
const FLAG_DELIVERY_MODE: u16 = 1 << 12;
const FLAG_PRIORITY: u16 = 1 << 11;
const FLAG_CORRELATION_ID: u16 = 1 << 10;
const FLAG_REPLY_TO: u16 = 1 << 9;
const FLAG_EXPIRATION: u16 = 1 << 8;
const FLAG_MESSAGE_ID: u16 = 1 << 7;
const FLAG_TIMESTAMP: u16 = 1 << 6;
const FLAG_TYPE: u16 = 1 << 5;
const FLAG_USER_ID: u16 = 1 << 4;
const FLAG_APP_ID: u16 = 1 << 3;
const FLAG_CLUSTER_ID: u16 = 1 << 2;
const FLAG_CONTINUATION: u16 = 1 << 0;

#[derive(Debug, Clone, PartialEq)]
pub struct ContentHeader {
    pub class_id: u16,
    pub weight: u16,
    pub body_size: u64,
    pub properties: BasicProperties,
}

pub fn encode_content_header(header: &ContentHeader) -> Bytes {
    encode_content_header_parts(header.class_id, header.weight, header.body_size, &header.properties)
}

/// Encodes an AMQP 0-9-1 Content Header frame payload by borrowing `properties` directly,
/// avoiding deep cloning `BasicProperties` and its `FieldTable` headers on the delivery hot path.
pub fn encode_content_header_parts(
    class_id: u16,
    weight: u16,
    body_size: u64,
    properties: &BasicProperties,
) -> Bytes {
    let mut w = WireWriter::with_capacity(64);
    w.write_u16(class_id);
    w.write_u16(weight);
    w.write_u64(body_size);

    let p = properties;
    let mut flags: u16 = 0;
    if p.content_type.is_some() {
        flags |= FLAG_CONTENT_TYPE;
    }
    if p.content_encoding.is_some() {
        flags |= FLAG_CONTENT_ENCODING;
    }
    if p.headers.is_some() {
        flags |= FLAG_HEADERS;
    }
    if p.delivery_mode.is_some() {
        flags |= FLAG_DELIVERY_MODE;
    }
    if p.priority.is_some() {
        flags |= FLAG_PRIORITY;
    }
    if p.correlation_id.is_some() {
        flags |= FLAG_CORRELATION_ID;
    }
    if p.reply_to.is_some() {
        flags |= FLAG_REPLY_TO;
    }
    if p.expiration.is_some() {
        flags |= FLAG_EXPIRATION;
    }
    if p.message_id.is_some() {
        flags |= FLAG_MESSAGE_ID;
    }
    if p.timestamp.is_some() {
        flags |= FLAG_TIMESTAMP;
    }
    if p.kind.is_some() {
        flags |= FLAG_TYPE;
    }
    if p.user_id.is_some() {
        flags |= FLAG_USER_ID;
    }
    if p.app_id.is_some() {
        flags |= FLAG_APP_ID;
    }
    if p.cluster_id.is_some() {
        flags |= FLAG_CLUSTER_ID;
    }

    w.write_u16(flags);

    if let Some(v) = &p.content_type {
        w.write_short_str(v);
    }
    if let Some(v) = &p.content_encoding {
        w.write_short_str(v);
    }
    if let Some(h) = &p.headers {
        w.write_field_table(h);
    }
    if let Some(v) = p.delivery_mode {
        w.write_u8(v);
    }
    if let Some(v) = p.priority {
        w.write_u8(v);
    }
    if let Some(v) = &p.correlation_id {
        w.write_short_str(v);
    }
    if let Some(v) = &p.reply_to {
        w.write_short_str(v);
    }
    if let Some(v) = &p.expiration {
        w.write_short_str(v);
    }
    if let Some(v) = &p.message_id {
        w.write_short_str(v);
    }
    if let Some(v) = p.timestamp {
        w.write_u64(v);
    }
    if let Some(v) = &p.kind {
        w.write_short_str(v);
    }
    if let Some(v) = &p.user_id {
        w.write_short_str(v);
    }
    if let Some(v) = &p.app_id {
        w.write_short_str(v);
    }
    if let Some(v) = &p.cluster_id {
        w.write_short_str(v);
    }

    w.finish()
}

pub fn decode_content_header(payload: &[u8]) -> RmqResult<ContentHeader> {
    let mut r = WireReader::new(payload);
    let class_id = r.read_u16()?;
    let weight = r.read_u16()?;
    let body_size = r.read_u64()?;
    let flags = r.read_u16()?;

    // Consume any continuation flag words (bit 0 set).
    let mut cur_flags = flags;
    while (cur_flags & FLAG_CONTINUATION) != 0 {
        cur_flags = r.read_u16()?;
    }

    let mut props = BasicProperties::default();
    if (flags & FLAG_CONTENT_TYPE) != 0 {
        props.content_type = Some(r.read_short_str()?);
    }
    if (flags & FLAG_CONTENT_ENCODING) != 0 {
        props.content_encoding = Some(r.read_short_str()?);
    }
    if (flags & FLAG_HEADERS) != 0 {
        props.headers = Some(r.read_field_table()?);
    }
    if (flags & FLAG_DELIVERY_MODE) != 0 {
        props.delivery_mode = Some(r.read_u8()?);
    }
    if (flags & FLAG_PRIORITY) != 0 {
        props.priority = Some(r.read_u8()?);
    }
    if (flags & FLAG_CORRELATION_ID) != 0 {
        props.correlation_id = Some(r.read_short_str()?);
    }
    if (flags & FLAG_REPLY_TO) != 0 {
        props.reply_to = Some(r.read_short_str()?);
    }
    if (flags & FLAG_EXPIRATION) != 0 {
        props.expiration = Some(r.read_short_str()?);
    }
    if (flags & FLAG_MESSAGE_ID) != 0 {
        props.message_id = Some(r.read_short_str()?);
    }
    if (flags & FLAG_TIMESTAMP) != 0 {
        props.timestamp = Some(r.read_u64()?);
    }
    if (flags & FLAG_TYPE) != 0 {
        props.kind = Some(r.read_short_str()?);
    }
    if (flags & FLAG_USER_ID) != 0 {
        props.user_id = Some(r.read_short_str()?);
    }
    if (flags & FLAG_APP_ID) != 0 {
        props.app_id = Some(r.read_short_str()?);
    }
    if (flags & FLAG_CLUSTER_ID) != 0 {
        props.cluster_id = Some(r.read_short_str()?);
    }

    Ok(ContentHeader {
        class_id,
        weight,
        body_size,
        properties: props,
    })
}

#[cfg(test)]
mod tests {
    use super::{WireReader, WireWriter, unpack_bit};

    #[test]
    fn codec_guards_nesting_depth_utf8_short_str_and_unpack_bit() {
        // 1) Deeply nested field-tables (>64) must fail with Err, never overflow stack.
        let mut payload = Vec::new();
        for _ in 0..80 {
            payload.extend_from_slice(&[1, b'k', b'F', 0, 0, 0, 0]);
        }
        // Patch nested lengths from innermost outward.
        let mut len = 0u32;
        for depth in (0..80).rev() {
            let offset = depth * 7 + 3;
            payload[offset..offset + 4].copy_from_slice(&len.to_be_bytes());
            len += 7;
        }
        let mut wrapped = Vec::with_capacity(4 + payload.len());
        wrapped.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        wrapped.extend_from_slice(&payload);
        let mut r = WireReader::new(&wrapped);
        assert!(
            r.read_field_table().is_err(),
            "deeply nested AMQP 0-9-1 field table must be rejected"
        );

        // 2) write_short_str truncates on UTF-8 char boundary instead of slicing mid-codepoint.
        let multi = "中".repeat(100); // 300 bytes
        let mut w = WireWriter::with_capacity(260);
        w.write_short_str(&multi);
        let out = w.finish();
        let slen = out[0] as usize;
        assert!(slen <= 255);
        assert!(
            std::str::from_utf8(&out[1..1 + slen]).is_ok(),
            "truncated short-str must remain valid UTF-8"
        );

        // 3) unpack_bit with idx >= 8 returns false without shifting overflow panic.
        assert!(!unpack_bit(0xFF, 8));
        assert!(!unpack_bit(0xFF, 99));
    }

    #[test]
    fn codec_rejects_excessive_field_array_and_table_element_count() {
        // 20,000 Void ('V') entries in a single FieldArray (~20 KB wire payload) must be rejected
        // to bound heap amplification during AMQP frame decoding.
        let count = 20_000usize;
        let mut arr_wire = Vec::with_capacity(4 + count);
        arr_wire.extend_from_slice(&(count as u32).to_be_bytes());
        arr_wire.resize(4 + count, b'V');
        let mut r = WireReader::new(&arr_wire);
        assert!(
            r.read_field_array().is_err(),
            "field array exceeding element budget must be rejected"
        );

        // 20,000 1-byte-key Void entries in a FieldTable must also be rejected.
        let mut tbl_entries = Vec::with_capacity(count * 3);
        for i in 0..count {
            let k = format!("{i:05}");
            tbl_entries.push(k.len() as u8);
            tbl_entries.extend_from_slice(k.as_bytes());
            tbl_entries.push(b'V');
        }
        let mut tbl_wire = Vec::with_capacity(4 + tbl_entries.len());
        tbl_wire.extend_from_slice(&(tbl_entries.len() as u32).to_be_bytes());
        tbl_wire.extend_from_slice(&tbl_entries);
        let mut r2 = WireReader::new(&tbl_wire);
        assert!(
            r2.read_field_table().is_err(),
            "field table exceeding element budget must be rejected"
        );
    }
}
