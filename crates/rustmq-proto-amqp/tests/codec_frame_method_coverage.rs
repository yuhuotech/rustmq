use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{BufMut, Bytes, BytesMut};
use rustmq_core_rmq::{BasicProperties, FieldTable, FieldValue, reply_code};
use rustmq_proto_amqp::codec::{
    BASIC_CLASS_ID, ContentHeader, WireReader, WireWriter, decode_content_header,
    decode_field_table_entries, encode_content_header, pack_bits, unpack_bit,
};
use rustmq_proto_amqp::frame::{
    FRAME_BODY, FRAME_END, FRAME_HEARTBEAT, FrameReadError, MIN_FRAME_MAX, RawFrame,
    encode_frame, read_frame, read_frame_buffered, split_body_frames, write_frame,
};
use rustmq_proto_amqp::method::{
    AmqpMethod, CLASS_BASIC, CLASS_CHANNEL, CLASS_CONFIRM, CLASS_CONNECTION, CLASS_EXCHANGE,
    CLASS_QUEUE, CLASS_TX,
};
use tokio::io::{AsyncRead, ReadBuf};

// =========================================================================
// Helper AsyncRead that serves scripted bytes then optionally returns an IO error
// =========================================================================

struct ScriptedReader {
    chunks: Vec<Result<Vec<u8>, ErrorKind>>,
    idx: usize,
    offset: usize,
}

impl ScriptedReader {
    fn from_chunks(chunks: Vec<Result<Vec<u8>, ErrorKind>>) -> Self {
        Self {
            chunks,
            idx: 0,
            offset: 0,
        }
    }
}

impl AsyncRead for ScriptedReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        while self.idx < self.chunks.len() {
            match &self.chunks[self.idx] {
                Err(kind) => {
                    let k = *kind;
                    self.idx += 1;
                    self.offset = 0;
                    return Poll::Ready(Err(io::Error::new(k, "injected io error")));
                }
                Ok(data) => {
                    if self.offset >= data.len() {
                        self.idx += 1;
                        self.offset = 0;
                        continue;
                    }
                    let take = (data.len() - self.offset).min(buf.remaining());
                    buf.put_slice(&data[self.offset..self.offset + take]);
                    self.offset += take;
                    return Poll::Ready(Ok(()));
                }
            }
        }
        Poll::Ready(Ok(()))
    }
}

// =========================================================================
// Codec edge cases & error paths
// =========================================================================

#[test]
fn codec_truncated_reads_unknown_tag_deep_array_and_continuation_flags() {
    // 1. Truncated scalar / string / table reads hit WireReader::take error.
    let mut r = WireReader::new(&[0x01]);
    let err = r.read_u16().unwrap_err();
    assert_eq!(err.code, reply_code::FRAME_ERROR);

    let mut r = WireReader::new(&[5, b'a', b'b']);
    assert_eq!(
        r.read_short_str().unwrap_err().code,
        reply_code::FRAME_ERROR
    );

    let mut r = WireReader::new(&[0, 0, 0, 10, b'a']);
    assert_eq!(r.read_long_str().unwrap_err().code, reply_code::FRAME_ERROR);

    // 2. Unsupported field value tag hits error branch.
    let mut r = WireReader::new(&[b'?', 0x00]);
    let err = r.read_field_value().unwrap_err();
    assert_eq!(err.code, reply_code::FRAME_ERROR);
    assert!(err.text.contains("unsupported field value tag"));

    // 3. Field array nesting depth > MAX_DECODE_DEPTH (64) rejected.
    // Construct 66 nested empty field arrays: tag 'A' + u32 len + inner...
    let mut nested = vec![0u8, 0, 0, 0]; // innermost empty array body
    for _ in 0..66 {
        let mut outer = Vec::with_capacity(5 + nested.len());
        outer.extend_from_slice(&((1 + nested.len()) as u32).to_be_bytes());
        outer.push(b'A');
        outer.extend_from_slice(&nested);
        nested = outer;
    }
    let mut r = WireReader::new(&nested);
    let err = r.read_field_array().unwrap_err();
    assert_eq!(err.code, reply_code::FRAME_ERROR);
    assert!(err.text.contains("maximum nesting depth"));

    // 4. ContentHeader with continuation flag bit (bit 0) consumes extension flag words.
    let mut w = WireWriter::with_capacity(64);
    w.write_u16(BASIC_CLASS_ID);
    w.write_u16(0); // weight
    w.write_u64(42); // body_size
    // Bit 15 (content_type) | Bit 0 (continuation)
    w.write_u16((1 << 15) | (1 << 0));
    // Second flag word also with continuation bit set
    w.write_u16(1 << 0);
    // Final flag word with continuation bit cleared
    w.write_u16(0);
    w.write_short_str("application/octet-stream");
    let raw = w.finish();

    let hdr = decode_content_header(&raw).unwrap();
    assert_eq!(hdr.class_id, BASIC_CLASS_ID);
    assert_eq!(hdr.body_size, 42);
    assert_eq!(
        hdr.properties.content_type.as_deref(),
        Some("application/octet-stream")
    );

    // Truncated continuation flag word returns FRAME_ERROR.
    let mut w_trunc = WireWriter::with_capacity(16);
    w_trunc.write_u16(BASIC_CLASS_ID);
    w_trunc.write_u16(0);
    w_trunc.write_u64(0);
    w_trunc.write_u16(1 << 0); // continuation bit set, but no next u16!
    assert_eq!(
        decode_content_header(&w_trunc.finish()).unwrap_err().code,
        reply_code::FRAME_ERROR
    );

    // Round-trip encode_content_header with empty properties & bit helpers sanity.
    let empty_hdr = ContentHeader {
        class_id: BASIC_CLASS_ID,
        weight: 0,
        body_size: 0,
        properties: BasicProperties::default(),
    };
    assert_eq!(
        decode_content_header(&encode_content_header(&empty_hdr)).unwrap(),
        empty_hdr
    );
    assert_eq!(pack_bits(&[true, false, true]), 0b0000_0101);
    assert!(unpack_bit(0b0000_0101, 0));
    assert!(!unpack_bit(0b0000_0101, 1));
    assert!(!unpack_bit(0xFF, 8));

    // decode_field_table_entries with empty slice returns empty table.
    assert!(decode_field_table_entries(&[]).unwrap().is_empty());
}

// =========================================================================
// Frame encode / read_frame / read_frame_buffered / write_frame edge cases
// =========================================================================

#[tokio::test]
async fn frame_encode_decode_errors_and_buffered_chunked_reads() {
    // 1. encode_frame + read_frame round-trip for method, header, body, heartbeat.
    let frames = vec![
        RawFrame::method(1, Bytes::from_static(b"\x00\x0A\x00\x0A")),
        RawFrame::header(2, Bytes::from_static(b"hdr-bytes")),
        RawFrame::body(3, Bytes::from(vec![b'x'; 1024])),
        RawFrame::heartbeat(),
    ];
    let mut wire = BytesMut::new();
    for f in &frames {
        encode_frame(f, &mut wire);
    }
    let wire_bytes = wire.freeze();

    // Decode all using read_frame with frame_max = 0 (HARD_FRAME_MAX).
    let mut cur = &wire_bytes[..];
    for expected in &frames {
        let got = read_frame(&mut cur, 0).await.unwrap();
        assert_eq!(&got, expected);
    }
    assert!(matches!(
        read_frame(&mut cur, 0).await,
        Err(FrameReadError::Eof)
    ));

    // 2. read_frame error paths:
    // 2a. IO error reading 7-byte header
    let mut io_hdr = ScriptedReader::from_chunks(vec![Err(ErrorKind::BrokenPipe)]);
    assert!(matches!(
        read_frame(&mut io_hdr, MIN_FRAME_MAX).await,
        Err(FrameReadError::Io(e)) if e.kind() == ErrorKind::BrokenPipe
    ));

    // 2b. Unknown frame type
    let bad_type = [99u8, 0, 0, 0, 0, 0, 0, FRAME_END];
    let mut cur = &bad_type[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 2c. Oversized frame (> frame_max)
    let oversized = [FRAME_BODY, 0, 1, 0, 0, 0x20, 0x00, FRAME_END]; // size = 8192
    let mut cur = &oversized[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 2d. Heartbeat with non-zero channel
    let hb_bad_ch = [FRAME_HEARTBEAT, 0, 1, 0, 0, 0, 0, FRAME_END];
    let mut cur = &hb_bad_ch[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 2e. Heartbeat with non-zero payload size
    let hb_bad_sz = [FRAME_HEARTBEAT, 0, 0, 0, 0, 0, 1, 0x00, FRAME_END];
    let mut cur = &hb_bad_sz[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 2f. EOF mid-payload
    let eof_payload = [FRAME_BODY, 0, 1, 0, 0, 0, 10, b'a', b'b'];
    let mut cur = &eof_payload[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Eof)
    ));

    // 2g. EOF before frame end byte
    let eof_end = [FRAME_BODY, 0, 1, 0, 0, 0, 2, b'a', b'b'];
    let mut cur = &eof_end[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Eof)
    ));

    // 2h. IO error reading frame end byte
    let mut io_end = ScriptedReader::from_chunks(vec![
        Ok(vec![FRAME_BODY, 0, 1, 0, 0, 0, 2, b'a', b'b']),
        Err(ErrorKind::ConnectionReset),
    ]);
    assert!(matches!(
        read_frame(&mut io_end, MIN_FRAME_MAX).await,
        Err(FrameReadError::Io(e)) if e.kind() == ErrorKind::ConnectionReset
    ));

    // 2i. Bad frame end marker (0xFF != 0xCE)
    let bad_end = [FRAME_BODY, 0, 1, 0, 0, 0, 2, b'a', b'b', 0xFF];
    let mut cur = &bad_end[..];
    assert!(matches!(
        read_frame(&mut cur, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 3. read_frame_buffered edge & error paths:
    // 3a. frame_max == 0 with chunked delivery larger than tiny initial buffer (triggers reserve loop)
    let big_body = RawFrame::body(7, Bytes::from(vec![0x5Au8; 10_000]));
    let mut encoded_big = BytesMut::new();
    encode_frame(&big_body, &mut encoded_big);
    let chunks: Vec<Result<Vec<u8>, ErrorKind>> = encoded_big
        .chunks(64)
        .map(|c| Ok(c.to_vec()))
        .collect();
    let mut chunked_reader = ScriptedReader::from_chunks(chunks);
    let mut tiny_buf = BytesMut::with_capacity(8);
    let decoded_big = read_frame_buffered(&mut chunked_reader, &mut tiny_buf, 0)
        .await
        .unwrap();
    assert_eq!(decoded_big, big_body);

    // 3b. Unknown frame type in read_frame_buffered
    let mut cur = &bad_type[..];
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_frame_buffered(&mut cur, &mut buf, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 3c. Oversized frame in read_frame_buffered
    let mut cur = &oversized[..];
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_frame_buffered(&mut cur, &mut buf, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 3d. Bad heartbeat in read_frame_buffered
    let mut cur = &hb_bad_ch[..];
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_frame_buffered(&mut cur, &mut buf, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 3e. Bad frame end marker in read_frame_buffered
    let mut cur = &bad_end[..];
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_frame_buffered(&mut cur, &mut buf, MIN_FRAME_MAX).await,
        Err(FrameReadError::Protocol(e)) if e.code == reply_code::FRAME_ERROR
    ));

    // 3f. IO error in read_frame_buffered
    let mut io_buf = ScriptedReader::from_chunks(vec![Err(ErrorKind::BrokenPipe)]);
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_frame_buffered(&mut io_buf, &mut buf, MIN_FRAME_MAX).await,
        Err(FrameReadError::Io(e)) if e.kind() == ErrorKind::BrokenPipe
    ));

    // 4. write_frame small (<= 512) and large (> 512) + split_body_frames empty & multi-chunk.
    let mut out = Vec::new();
    write_frame(&mut out, &RawFrame::heartbeat()).await.unwrap();
    write_frame(&mut out, &big_body).await.unwrap();
    let mut cur = &out[..];
    assert_eq!(read_frame(&mut cur, 0).await.unwrap(), RawFrame::heartbeat());
    assert_eq!(read_frame(&mut cur, 0).await.unwrap(), big_body);

    assert!(split_body_frames(1, &Bytes::new(), MIN_FRAME_MAX).is_empty());
    let parts = split_body_frames(4, &Bytes::from(vec![1u8; 5000]), MIN_FRAME_MAX);
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].payload.len(), (MIN_FRAME_MAX as usize) - 8);
    assert_eq!(parts[1].payload.len(), 5000 - ((MIN_FRAME_MAX as usize) - 8));
}

// =========================================================================
// Complete AmqpMethod round-trip coverage for all 7 AMQP 0-9-1 classes
// =========================================================================

#[test]
fn amqp_method_round_trip_all_variants_and_invalid_method_rejection() {
    let mut sample_table = FieldTable::new();
    sample_table.insert("k".into(), FieldValue::LongString("v".into()));
    sample_table.insert("n".into(), FieldValue::LongInt(7));

    let all_methods: Vec<((u16, u16), AmqpMethod)> = vec![
        // Class 10: Connection
        (
            (CLASS_CONNECTION, 10),
            AmqpMethod::ConnectionStart {
                version_major: 0,
                version_minor: 9,
                server_properties: sample_table.clone(),
                mechanisms: "PLAIN AMQPLAIN".into(),
                locales: "en_US".into(),
            },
        ),
        (
            (CLASS_CONNECTION, 11),
            AmqpMethod::ConnectionStartOk {
                client_properties: sample_table.clone(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        ),
        (
            (CLASS_CONNECTION, 20),
            AmqpMethod::ConnectionSecure {
                challenge: b"nonce-123".to_vec(),
            },
        ),
        (
            (CLASS_CONNECTION, 21),
            AmqpMethod::ConnectionSecureOk {
                response: b"signed-123".to_vec(),
            },
        ),
        (
            (CLASS_CONNECTION, 30),
            AmqpMethod::ConnectionTune {
                channel_max: 2047,
                frame_max: 131_072,
                heartbeat: 60,
            },
        ),
        (
            (CLASS_CONNECTION, 31),
            AmqpMethod::ConnectionTuneOk {
                channel_max: 128,
                frame_max: 65_536,
                heartbeat: 30,
            },
        ),
        (
            (CLASS_CONNECTION, 40),
            AmqpMethod::ConnectionOpen {
                virtual_host: "/prod".into(),
                reserved_1: String::new(),
                reserved_2: true,
            },
        ),
        (
            (CLASS_CONNECTION, 41),
            AmqpMethod::ConnectionOpenOk {
                reserved_1: "known".into(),
            },
        ),
        (
            (CLASS_CONNECTION, 50),
            AmqpMethod::ConnectionClose {
                reply_code: 320,
                reply_text: "CONNECTION_FORCED".into(),
                class_id: 10,
                method_id: 40,
            },
        ),
        ((CLASS_CONNECTION, 51), AmqpMethod::ConnectionCloseOk),
        (
            (CLASS_CONNECTION, 60),
            AmqpMethod::ConnectionBlocked {
                reason: "low memory".into(),
            },
        ),
        ((CLASS_CONNECTION, 61), AmqpMethod::ConnectionUnblocked),
        // Class 20: Channel
        (
            (CLASS_CHANNEL, 10),
            AmqpMethod::ChannelOpen {
                reserved_1: String::new(),
            },
        ),
        (
            (CLASS_CHANNEL, 11),
            AmqpMethod::ChannelOpenOk {
                reserved_1: b"ok".to_vec(),
            },
        ),
        ((CLASS_CHANNEL, 20), AmqpMethod::ChannelFlow { active: true }),
        (
            (CLASS_CHANNEL, 21),
            AmqpMethod::ChannelFlowOk { active: false },
        ),
        (
            (CLASS_CHANNEL, 40),
            AmqpMethod::ChannelClose {
                reply_code: 404,
                reply_text: "NOT_FOUND".into(),
                class_id: 50,
                method_id: 10,
            },
        ),
        ((CLASS_CHANNEL, 41), AmqpMethod::ChannelCloseOk),
        // Class 40: Exchange
        (
            (CLASS_EXCHANGE, 10),
            AmqpMethod::ExchangeDeclare {
                reserved_1: 0,
                exchange: "ex.orders".into(),
                exchange_type: "topic".into(),
                passive: false,
                durable: true,
                auto_delete: true,
                internal: true,
                nowait: true,
                arguments: sample_table.clone(),
            },
        ),
        ((CLASS_EXCHANGE, 11), AmqpMethod::ExchangeDeclareOk),
        (
            (CLASS_EXCHANGE, 20),
            AmqpMethod::ExchangeDelete {
                reserved_1: 0,
                exchange: "ex.orders".into(),
                if_unused: true,
                nowait: true,
            },
        ),
        ((CLASS_EXCHANGE, 21), AmqpMethod::ExchangeDeleteOk),
        (
            (CLASS_EXCHANGE, 30),
            AmqpMethod::ExchangeBind {
                reserved_1: 0,
                destination: "ex.dst".into(),
                source: "ex.src".into(),
                routing_key: "rk.*".into(),
                nowait: true,
                arguments: sample_table.clone(),
            },
        ),
        ((CLASS_EXCHANGE, 31), AmqpMethod::ExchangeBindOk),
        (
            (CLASS_EXCHANGE, 40),
            AmqpMethod::ExchangeUnbind {
                reserved_1: 0,
                destination: "ex.dst".into(),
                source: "ex.src".into(),
                routing_key: "rk.*".into(),
                nowait: false,
                arguments: sample_table.clone(),
            },
        ),
        // Per RabbitMQ AMQP 0-9-1 exchange-to-exchange extension spec, Exchange.Unbind-Ok is method 51.
        ((CLASS_EXCHANGE, 51), AmqpMethod::ExchangeUnbindOk),
        // Class 50: Queue
        (
            (CLASS_QUEUE, 10),
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "q.events".into(),
                passive: false,
                durable: true,
                exclusive: true,
                auto_delete: false,
                nowait: true,
                arguments: sample_table.clone(),
            },
        ),
        (
            (CLASS_QUEUE, 11),
            AmqpMethod::QueueDeclareOk {
                queue: "q.events".into(),
                message_count: 12,
                consumer_count: 3,
            },
        ),
        (
            (CLASS_QUEUE, 20),
            AmqpMethod::QueueBind {
                reserved_1: 0,
                queue: "q.events".into(),
                exchange: "ex.orders".into(),
                routing_key: "order.created".into(),
                nowait: false,
                arguments: sample_table.clone(),
            },
        ),
        ((CLASS_QUEUE, 21), AmqpMethod::QueueBindOk),
        (
            (CLASS_QUEUE, 30),
            AmqpMethod::QueuePurge {
                reserved_1: 0,
                queue: "q.events".into(),
                nowait: true,
            },
        ),
        (
            (CLASS_QUEUE, 31),
            AmqpMethod::QueuePurgeOk { message_count: 99 },
        ),
        (
            (CLASS_QUEUE, 40),
            AmqpMethod::QueueDelete {
                reserved_1: 0,
                queue: "q.events".into(),
                if_unused: true,
                if_empty: true,
                nowait: false,
            },
        ),
        (
            (CLASS_QUEUE, 41),
            AmqpMethod::QueueDeleteOk { message_count: 5 },
        ),
        (
            (CLASS_QUEUE, 50),
            AmqpMethod::QueueUnbind {
                reserved_1: 0,
                queue: "q.events".into(),
                exchange: "ex.orders".into(),
                routing_key: "order.created".into(),
                arguments: sample_table.clone(),
            },
        ),
        ((CLASS_QUEUE, 51), AmqpMethod::QueueUnbindOk),
        // Class 60: Basic
        (
            (CLASS_BASIC, 10),
            AmqpMethod::BasicQos {
                prefetch_size: 4096,
                prefetch_count: 32,
                global: true,
            },
        ),
        ((CLASS_BASIC, 11), AmqpMethod::BasicQosOk),
        (
            (CLASS_BASIC, 20),
            AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: "q.events".into(),
                consumer_tag: "ctag-1".into(),
                no_local: true,
                no_ack: false,
                exclusive: true,
                nowait: false,
                arguments: sample_table,
            },
        ),
        (
            (CLASS_BASIC, 21),
            AmqpMethod::BasicConsumeOk {
                consumer_tag: "ctag-1".into(),
            },
        ),
        (
            (CLASS_BASIC, 30),
            AmqpMethod::BasicCancel {
                consumer_tag: "ctag-1".into(),
                nowait: true,
            },
        ),
        (
            (CLASS_BASIC, 31),
            AmqpMethod::BasicCancelOk {
                consumer_tag: "ctag-1".into(),
            },
        ),
        (
            (CLASS_BASIC, 40),
            AmqpMethod::BasicPublish {
                reserved_1: 0,
                exchange: "ex.orders".into(),
                routing_key: "order.created".into(),
                mandatory: true,
                immediate: true,
            },
        ),
        (
            (CLASS_BASIC, 50),
            AmqpMethod::BasicReturn {
                reply_code: 312,
                reply_text: "NO_ROUTE".into(),
                exchange: "ex.orders".into(),
                routing_key: "orphan".into(),
            },
        ),
        (
            (CLASS_BASIC, 60),
            AmqpMethod::BasicDeliver {
                consumer_tag: "ctag-1".into(),
                delivery_tag: 77,
                redelivered: true,
                exchange: "ex.orders".into(),
                routing_key: "order.created".into(),
            },
        ),
        (
            (CLASS_BASIC, 70),
            AmqpMethod::BasicGet {
                reserved_1: 0,
                queue: "q.events".into(),
                no_ack: true,
            },
        ),
        (
            (CLASS_BASIC, 71),
            AmqpMethod::BasicGetOk {
                delivery_tag: 88,
                redelivered: false,
                exchange: "ex.orders".into(),
                routing_key: "order.created".into(),
                message_count: 10,
            },
        ),
        (
            (CLASS_BASIC, 72),
            AmqpMethod::BasicGetEmpty {
                reserved_1: String::new(),
            },
        ),
        (
            (CLASS_BASIC, 80),
            AmqpMethod::BasicAck {
                delivery_tag: 88,
                multiple: true,
            },
        ),
        (
            (CLASS_BASIC, 90),
            AmqpMethod::BasicReject {
                delivery_tag: 89,
                requeue: true,
            },
        ),
        (
            (CLASS_BASIC, 100),
            AmqpMethod::BasicRecoverAsync { requeue: true },
        ),
        (
            (CLASS_BASIC, 110),
            AmqpMethod::BasicRecover { requeue: false },
        ),
        ((CLASS_BASIC, 111), AmqpMethod::BasicRecoverOk),
        (
            (CLASS_BASIC, 120),
            AmqpMethod::BasicNack {
                delivery_tag: 90,
                multiple: true,
                requeue: false,
            },
        ),
        // Class 85: Confirm
        ((CLASS_CONFIRM, 10), AmqpMethod::ConfirmSelect { nowait: true }),
        ((CLASS_CONFIRM, 11), AmqpMethod::ConfirmSelectOk),
        // Class 90: Tx
        ((CLASS_TX, 10), AmqpMethod::TxSelect),
        ((CLASS_TX, 11), AmqpMethod::TxSelectOk),
        ((CLASS_TX, 20), AmqpMethod::TxCommit),
        ((CLASS_TX, 21), AmqpMethod::TxCommitOk),
        ((CLASS_TX, 30), AmqpMethod::TxRollback),
        ((CLASS_TX, 31), AmqpMethod::TxRollbackOk),
    ];

    for (expected_ids, method) in all_methods {
        assert_eq!(method.class_method_ids(), expected_ids);
        let encoded = method.encode();
        let decoded = AmqpMethod::decode(&encoded).unwrap();
        assert_eq!(decoded, method);
    }

    // Unsupported (class_id, method_id) returns NOT_IMPLEMENTED.
    let mut bad = BytesMut::new();
    bad.put_u16(99);
    bad.put_u16(42);
    let err = AmqpMethod::decode(&bad).unwrap_err();
    assert_eq!(err.code, reply_code::NOT_IMPLEMENTED);
    assert_eq!((err.class_id, err.method_id), (99, 42));

    // Truncated method header (< 4 bytes) returns FRAME_ERROR.
    assert_eq!(
        AmqpMethod::decode(&[0x00, 0x0A]).unwrap_err().code,
        reply_code::FRAME_ERROR
    );
}
