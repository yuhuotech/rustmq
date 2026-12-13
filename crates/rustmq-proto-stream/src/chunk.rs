use std::io::Read;

use bytes::{BufMut, Bytes, BytesMut};
use flate2::read::GzDecoder;
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::StreamEntry;

/// Hard decompression cap for a single Osiris / Stream sub-entry batch (64 MiB) to prevent zip bombs.
pub const MAX_SUB_ENTRY_UNCOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// Magic (`5 << 4`) | version (`0`) = `0x50`.
pub const OSIRIS_MAGIC_VERSION: u8 = 0x50;

/// User data chunk type (`0x00`).
pub const OSIRIS_CHUNK_TYPE_USER: u8 = 0x00;

/// Fixed Osiris chunk header size in bytes.
pub const OSIRIS_HEADER_LEN: usize = 48;

/// Bit 31 set on entry length indicates a sub-batch; clear (`0`) indicates a simple entry.
pub const OSIRIS_SUB_BATCH_FLAG: u32 = 0x8000_0000;

/// Default leader epoch for single-node / primary Osiris chunks.
pub const DEFAULT_OSIRIS_EPOCH: u64 = 1;

/// Fixed 48-byte Osiris chunk header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OsirisChunkHeader {
    pub magic_version: u8,
    pub chunk_type: u8,
    pub num_entries: u16,
    pub num_records: u32,
    pub timestamp: i64,
    pub epoch: u64,
    pub chunk_id: u64,
    pub crc: u32,
    pub data_length: u32,
    pub trailer_length: u32,
    pub reserved: u32,
}

/// Decoded Osiris user-data chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OsirisChunk {
    pub header: OsirisChunkHeader,
    pub entries: Vec<Bytes>,
}

/// Encode raw message payloads into an authentic RabbitMQ Osiris user-data chunk.
///
/// Format:
/// - `magic_version: u8 = 0x50` (`magic=5 << 4 | version=0`)
/// - `chunk_type: u8 = 0x00` (user data)
/// - `num_entries: u16 BE`
/// - `num_records: u32 BE`
/// - `timestamp: i64 BE` (ms)
/// - `epoch: u64 BE`
/// - `chunk_id: u64 BE` (first message stream offset)
/// - `crc: u32 BE` (IEEE CRC32 over the entries section)
/// - `data_length: u32 BE`
/// - `trailer_length: u32 BE = 0`
/// - `reserved: u32 BE = 0`
/// - Entries: repeated `[entry_len: u32 BE (bit 31 = 0)][entry_bytes]`
pub fn encode_osiris_chunk(
    chunk_id: u64,
    timestamp_ms: i64,
    epoch: u64,
    entries: &[Bytes],
) -> Result<Bytes> {
    if entries.is_empty() {
        return Err(RustMqError::Protocol(
            "cannot encode empty Osiris chunk".into(),
        ));
    }
    let num_entries = u16::try_from(entries.len())
        .map_err(|_| RustMqError::Protocol("Osiris chunk entry count exceeds u16::MAX".into()))?;
    let num_records = u32::from(num_entries);

    let mut data_len: usize = 0;
    for entry in entries {
        if entry.len() > (i32::MAX as usize) {
            return Err(RustMqError::Protocol(
                "Osiris simple entry exceeds 31-bit length limit".into(),
            ));
        }
        data_len = data_len
            .checked_add(4 + entry.len())
            .ok_or_else(|| RustMqError::Protocol("Osiris chunk data length overflow".into()))?;
    }
    let data_length_u32 = u32::try_from(data_len)
        .map_err(|_| RustMqError::Protocol("Osiris chunk data length exceeds u32::MAX".into()))?;

    let mut out = BytesMut::with_capacity(OSIRIS_HEADER_LEN + data_len);
    out.put_u8(OSIRIS_MAGIC_VERSION);
    out.put_u8(OSIRIS_CHUNK_TYPE_USER);
    out.put_u16(num_entries);
    out.put_u32(num_records);
    out.put_i64(timestamp_ms);
    out.put_u64(epoch);
    out.put_u64(chunk_id);
    out.put_u32(0); // CRC32 patched in place below after writing data section
    out.put_u32(data_length_u32);
    out.put_u32(0); // trailer_length
    out.put_u32(0); // reserved
    for entry in entries {
        let len_u32 = (entry.len() as u32) & !OSIRIS_SUB_BATCH_FLAG;
        out.put_u32(len_u32);
        out.put_slice(entry);
    }

    let crc = crc32fast::hash(&out[OSIRIS_HEADER_LEN..]);
    out[32..36].copy_from_slice(&crc.to_be_bytes());

    Ok(out.freeze())
}

/// Determine how many contiguous leading `StreamEntry` items fit into a single Osiris chunk
/// under `max_chunk_bytes` (always at least 1 if `entries` is non-empty so delivery never stalls).
pub fn select_chunk_entry_count(
    entries: &[StreamEntry],
    max_chunk_bytes: Option<usize>,
) -> usize {
    let Some(first) = entries.first() else {
        return 0;
    };
    let mut count = 0usize;
    let mut chunk_bytes_so_far = OSIRIS_HEADER_LEN;
    let mut expected_offset = first.offset;

    for entry in entries {
        if entry.offset != expected_offset {
            break;
        }
        if count >= usize::from(u16::MAX) {
            break;
        }
        let entry_wire_len = 4usize.saturating_add(entry.body.len());
        if let Some(limit) = max_chunk_bytes
            && count > 0
            && chunk_bytes_so_far.saturating_add(entry_wire_len) > limit
        {
            break;
        }
        chunk_bytes_so_far = chunk_bytes_so_far.saturating_add(entry_wire_len);
        count += 1;
        expected_offset = expected_offset.saturating_add(1);
    }
    count
}

/// Pack a contiguous prefix of `StreamEntry` values into an Osiris chunk without exceeding
/// `max_chunk_bytes` (when `Some`, while still allowing at least 1 entry so delivery never stalls).
///
/// Returns `Ok(Some((chunk_bytes, packed_count, next_offset)))` or `Ok(None)` if `entries` is empty.
pub fn pack_stream_entries_into_chunk(
    entries: &[StreamEntry],
    max_chunk_bytes: Option<usize>,
) -> Result<Option<(Bytes, usize, u64)>> {
    let packed_count = select_chunk_entry_count(entries, max_chunk_bytes);
    if packed_count == 0 {
        return Ok(None);
    }
    let first = &entries[0];
    let chunk_id = first.offset;
    let timestamp_ms = i64::try_from(first.timestamp_ms).unwrap_or(i64::MAX);
    let payloads: Vec<Bytes> = entries[..packed_count]
        .iter()
        .map(|e| e.body.clone())
        .collect();
    let next_offset = chunk_id.saturating_add(packed_count as u64);
    let chunk = encode_osiris_chunk(chunk_id, timestamp_ms, DEFAULT_OSIRIS_EPOCH, &payloads)?;
    Ok(Some((chunk, packed_count, next_offset)))
}

/// Decode an Osiris / RabbitMQ Stream sub-entry batch starting at `first_byte` (which has bit 7 set).
///
/// `rest` begins immediately after `first_byte` and contains:
/// `[sub_count: u16 BE][uncompressed_len: u32 BE][compressed_len: u32 BE][payload: compressed_len bytes]`.
///
/// Returns `(decoded_entries, bytes_consumed_from_rest)`.
pub fn decode_sub_entry_batch(first_byte: u8, rest: &[u8]) -> Result<(Vec<Bytes>, usize)> {
    if (first_byte & 0x80) == 0 {
        return Err(RustMqError::Protocol(
            "expected sub-entry batch marker with bit 7 set".into(),
        ));
    }
    if rest.len() < 10 {
        return Err(RustMqError::Protocol(format!(
            "truncated stream sub-entry batch header: need 10 bytes, have {}",
            rest.len()
        )));
    }
    let compression = (first_byte >> 4) & 0x07;
    let sub_count = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    let uncompressed_len = u32::from_be_bytes([rest[2], rest[3], rest[4], rest[5]]) as usize;
    let compressed_len = u32::from_be_bytes([rest[6], rest[7], rest[8], rest[9]]) as usize;

    if sub_count == 0 {
        return Err(RustMqError::Protocol(
            "stream sub-entry batch must contain at least 1 entry".into(),
        ));
    }
    if uncompressed_len > MAX_SUB_ENTRY_UNCOMPRESSED_BYTES {
        return Err(RustMqError::Protocol(format!(
            "stream sub-entry uncompressed size {uncompressed_len} exceeds limit {MAX_SUB_ENTRY_UNCOMPRESSED_BYTES}"
        )));
    }
    let payload_end = 10usize
        .checked_add(compressed_len)
        .ok_or_else(|| RustMqError::Protocol("sub-entry compressed length overflow".into()))?;
    if payload_end > rest.len() {
        return Err(RustMqError::Protocol(format!(
            "truncated stream sub-entry batch payload: need {compressed_len} bytes, have {}",
            rest.len().saturating_sub(10)
        )));
    }
    let compressed_slice = &rest[10..payload_end];

    let uncompressed: Vec<u8> = match compression {
        0 => {
            if compressed_slice.len() != uncompressed_len {
                return Err(RustMqError::Protocol(format!(
                    "uncompressed sub-entry length mismatch: header={uncompressed_len}, actual={}",
                    compressed_slice.len()
                )));
            }
            compressed_slice.to_vec()
        }
        1 => {
            let mut decoder = GzDecoder::new(compressed_slice)
                .take((MAX_SUB_ENTRY_UNCOMPRESSED_BYTES as u64).saturating_add(1));
            let mut out = Vec::with_capacity(uncompressed_len.min(64 * 1024));
            decoder.read_to_end(&mut out).map_err(|e| {
                RustMqError::Protocol(format!("failed to gunzip stream sub-entry batch: {e}"))
            })?;
            if out.len() > MAX_SUB_ENTRY_UNCOMPRESSED_BYTES {
                return Err(RustMqError::Protocol(format!(
                    "gunzipped stream sub-entry batch exceeds limit {MAX_SUB_ENTRY_UNCOMPRESSED_BYTES}"
                )));
            }
            if out.len() != uncompressed_len {
                return Err(RustMqError::Protocol(format!(
                    "gunzipped sub-entry length mismatch: header={uncompressed_len}, actual={}",
                    out.len()
                )));
            }
            out
        }
        other => {
            return Err(RustMqError::Protocol(format!(
                "unsupported stream sub-entry compression codec {other}"
            )));
        }
    };

    let mut entries = Vec::with_capacity(sub_count.min(uncompressed.len() / 4 + 1));
    let mut pos = 0usize;
    for _ in 0..sub_count {
        if pos + 4 > uncompressed.len() {
            return Err(RustMqError::Protocol(
                "truncated entry length prefix inside sub-entry batch".into(),
            ));
        }
        let len_raw = u32::from_be_bytes([
            uncompressed[pos],
            uncompressed[pos + 1],
            uncompressed[pos + 2],
            uncompressed[pos + 3],
        ]);
        pos += 4;
        if (len_raw & OSIRIS_SUB_BATCH_FLAG) != 0 {
            return Err(RustMqError::Protocol(
                "nested sub-entry batches are not allowed".into(),
            ));
        }
        let len = len_raw as usize;
        let end = pos
            .checked_add(len)
            .ok_or_else(|| RustMqError::Protocol("sub-entry inner length overflow".into()))?;
        if end > uncompressed.len() {
            return Err(RustMqError::Protocol(
                "truncated entry payload inside sub-entry batch".into(),
            ));
        }
        entries.push(Bytes::copy_from_slice(&uncompressed[pos..end]));
        pos = end;
    }
    if pos != uncompressed.len() {
        return Err(RustMqError::Protocol(format!(
            "unexpected {} trailing bytes in sub-entry batch",
            uncompressed.len() - pos
        )));
    }
    Ok((entries, payload_end))
}

/// Decode and CRC32-verify an Osiris user-data chunk.
pub fn decode_osiris_chunk(raw: &[u8]) -> Result<OsirisChunk> {
    if raw.len() < OSIRIS_HEADER_LEN {
        return Err(RustMqError::Protocol(format!(
            "truncated Osiris chunk header: {} < {}",
            raw.len(),
            OSIRIS_HEADER_LEN
        )));
    }

    let magic_version = raw[0];
    if magic_version != OSIRIS_MAGIC_VERSION {
        return Err(RustMqError::Protocol(format!(
            "unsupported Osiris magic_version 0x{magic_version:02x}"
        )));
    }
    let chunk_type = raw[1];
    if chunk_type != OSIRIS_CHUNK_TYPE_USER {
        return Err(RustMqError::Protocol(format!(
            "unsupported Osiris chunk_type 0x{chunk_type:02x}"
        )));
    }

    let num_entries = u16::from_be_bytes([raw[2], raw[3]]);
    let num_records = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let timestamp = i64::from_be_bytes([
        raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
    ]);
    let epoch = u64::from_be_bytes([
        raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
    ]);
    let chunk_id = u64::from_be_bytes([
        raw[24], raw[25], raw[26], raw[27], raw[28], raw[29], raw[30], raw[31],
    ]);
    let crc = u32::from_be_bytes([raw[32], raw[33], raw[34], raw[35]]);
    let data_length = u32::from_be_bytes([raw[36], raw[37], raw[38], raw[39]]);
    let trailer_length = u32::from_be_bytes([raw[40], raw[41], raw[42], raw[43]]);
    let reserved = u32::from_be_bytes([raw[44], raw[45], raw[46], raw[47]]);

    let data_end = OSIRIS_HEADER_LEN
        .checked_add(data_length as usize)
        .ok_or_else(|| RustMqError::Protocol("Osiris chunk data_length overflow".into()))?;
    let total_end = data_end
        .checked_add(trailer_length as usize)
        .ok_or_else(|| RustMqError::Protocol("Osiris chunk trailer_length overflow".into()))?;
    if total_end > raw.len() {
        return Err(RustMqError::Protocol(format!(
            "truncated Osiris chunk payload: need {total_end} bytes, got {}",
            raw.len()
        )));
    }

    let data_section = &raw[OSIRIS_HEADER_LEN..data_end];
    let computed_crc = crc32fast::hash(data_section);
    if computed_crc != crc {
        return Err(RustMqError::Protocol(format!(
            "Osiris chunk CRC32 mismatch: expected 0x{crc:08x}, computed 0x{computed_crc:08x}"
        )));
    }

    let mut entries = Vec::with_capacity(usize::from(num_entries));
    let mut pos = 0usize;
    for _ in 0..num_entries {
        if pos >= data_section.len() {
            return Err(RustMqError::Protocol(
                "truncated Osiris entry length prefix".into(),
            ));
        }
        let first_byte = data_section[pos];
        if (first_byte & 0x80) != 0 {
            let (sub_entries, consumed) =
                decode_sub_entry_batch(first_byte, &data_section[pos + 1..])?;
            pos += 1 + consumed;
            entries.extend(sub_entries);
            continue;
        }
        if pos + 4 > data_section.len() {
            return Err(RustMqError::Protocol(
                "truncated Osiris entry length prefix".into(),
            ));
        }
        let raw_len = u32::from_be_bytes([
            data_section[pos],
            data_section[pos + 1],
            data_section[pos + 2],
            data_section[pos + 3],
        ]);
        pos += 4;
        let len = raw_len as usize;
        let end = pos
            .checked_add(len)
            .ok_or_else(|| RustMqError::Protocol("Osiris entry length overflow".into()))?;
        if end > data_section.len() {
            return Err(RustMqError::Protocol(
                "truncated Osiris entry payload".into(),
            ));
        }
        entries.push(Bytes::copy_from_slice(&data_section[pos..end]));
        pos = end;
    }

    if pos != data_section.len() {
        return Err(RustMqError::Protocol(format!(
            "trailing bytes in Osiris data section: {} unread",
            data_section.len() - pos
        )));
    }

    Ok(OsirisChunk {
        header: OsirisChunkHeader {
            magic_version,
            chunk_type,
            num_entries,
            num_records,
            timestamp,
            epoch,
            chunk_id,
            crc,
            data_length,
            trailer_length,
            reserved,
        },
        entries,
    })
}
