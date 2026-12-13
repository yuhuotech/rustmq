use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, FieldTable, FieldValue, RabbitMqBroker, reply_code,
};
use rustmq_proto_amqp::{
    AMQP_PROTOCOL_HEADER, AmqpMethod, BASIC_CLASS_ID, ContentHeader, FRAME_BODY, FRAME_HEADER,
    FRAME_HEARTBEAT, FRAME_METHOD, RawFrame, WireReader, WireWriter, decode_content_header,
    encode_content_header, pack_bits, read_frame, split_body_frames, start_amqp_server,
    unpack_bit, write_frame,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

// =========================================================================
// Minimal Wire-Accurate AMQP 0-9-1 Test Client
// =========================================================================

struct RawAmqpClient {
    stream: TcpStream,
    frame_max: u32,
}

impl RawAmqpClient {
    async fn connect(
        addr: SocketAddr,
        user: &str,
        pass: &str,
        vhost: &str,
        mechanism: &str,
        frame_max: u32,
        heartbeat: u16,
    ) -> Self {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        stream.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();

        let start = read_frame(&mut stream, 131_072).await.unwrap();
        assert_eq!(start.frame_type, FRAME_METHOD);
        match AmqpMethod::decode(&start.payload).unwrap() {
            AmqpMethod::ConnectionStart {
                version_major,
                version_minor,
                server_properties,
                ..
            } => {
                assert_eq!((version_major, version_minor), (0, 9));
                assert_eq!(
                    server_properties.get("product").and_then(FieldValue::as_str),
                    Some("RabbitMQ")
                );
            }
            other => panic!("expected ConnectionStart, got {other:?}"),
        }

        let response = match mechanism {
            "PLAIN" => format!("\0{user}\0{pass}").into_bytes(),
            "AMQPLAIN" => {
                let mut w = WireWriter::with_capacity(64);
                w.write_short_str("LOGIN");
                w.write_field_value(&FieldValue::LongString(user.into()));
                w.write_short_str("PASSWORD");
                w.write_field_value(&FieldValue::LongString(pass.into()));
                w.finish().to_vec()
            }
            "EXTERNAL" => Vec::new(),
            other => panic!("unsupported test mechanism {other}"),
        };

        let mut caps = FieldTable::new();
        caps.insert("connection.blocked".into(), FieldValue::Bool(true));
        caps.insert("consumer_cancel_notify".into(), FieldValue::Bool(true));
        caps.insert("authentication_failure_close".into(), FieldValue::Bool(true));
        let mut client_props = FieldTable::new();
        client_props.insert("capabilities".into(), FieldValue::FieldTable(caps));

        let start_ok = AmqpMethod::ConnectionStartOk {
            client_properties: client_props,
            mechanism: mechanism.into(),
            response,
            locale: "en_US".into(),
        };
        write_frame(&mut stream, &RawFrame::method(0, start_ok.encode()))
            .await
            .unwrap();
        stream.flush().await.unwrap();

        let tune = read_frame(&mut stream, 131_072).await.unwrap();
        assert!(matches!(
            AmqpMethod::decode(&tune.payload).unwrap(),
            AmqpMethod::ConnectionTune { .. }
        ));

        let tune_ok = AmqpMethod::ConnectionTuneOk {
            channel_max: 2047,
            frame_max,
            heartbeat,
        };
        write_frame(&mut stream, &RawFrame::method(0, tune_ok.encode()))
            .await
            .unwrap();

        let open = AmqpMethod::ConnectionOpen {
            virtual_host: vhost.into(),
            reserved_1: String::new(),
            reserved_2: false,
        };
        write_frame(&mut stream, &RawFrame::method(0, open.encode()))
            .await
            .unwrap();
        stream.flush().await.unwrap();

        let open_ok = read_frame(&mut stream, frame_max.max(4096)).await.unwrap();
        assert!(matches!(
            AmqpMethod::decode(&open_ok.payload).unwrap(),
            AmqpMethod::ConnectionOpenOk { .. }
        ));

        Self {
            stream,
            frame_max: if frame_max == 0 { 131_072 } else { frame_max },
        }
    }

    async fn send_method(&mut self, channel: u16, method: AmqpMethod) {
        write_frame(&mut self.stream, &RawFrame::method(channel, method.encode()))
            .await
            .unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn publish(
        &mut self,
        channel: u16,
        exchange: &str,
        routing_key: &str,
        mandatory: bool,
        properties: BasicProperties,
        body: Bytes,
    ) {
        let m = AmqpMethod::BasicPublish {
            reserved_1: 0,
            exchange: exchange.into(),
            routing_key: routing_key.into(),
            mandatory,
            immediate: false,
        };
        write_frame(&mut self.stream, &RawFrame::method(channel, m.encode()))
            .await
            .unwrap();
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: body.len() as u64,
            properties,
        });
        write_frame(&mut self.stream, &RawFrame::header(channel, hdr))
            .await
            .unwrap();
        for f in split_body_frames(channel, &body, self.frame_max) {
            write_frame(&mut self.stream, &f).await.unwrap();
        }
        self.stream.flush().await.unwrap();
    }

    async fn next_method(&mut self) -> (u16, AmqpMethod) {
        loop {
            let f = tokio::time::timeout(
                Duration::from_secs(5),
                read_frame(&mut self.stream, self.frame_max),
            )
            .await
            .expect("timed out waiting for AMQP method")
            .unwrap();
            if f.frame_type == FRAME_HEARTBEAT {
                continue;
            }
            assert_eq!(f.frame_type, FRAME_METHOD);
            return (f.channel, AmqpMethod::decode(&f.payload).unwrap());
        }
    }

    async fn read_content(&mut self, expected_channel: u16) -> (BasicProperties, Bytes, usize) {
        let hdr_frame = tokio::time::timeout(
            Duration::from_secs(5),
            read_frame(&mut self.stream, self.frame_max),
        )
        .await
        .expect("timed out waiting for header frame")
        .unwrap();
        assert_eq!(hdr_frame.channel, expected_channel);
        assert_eq!(hdr_frame.frame_type, FRAME_HEADER);
        let hdr = decode_content_header(&hdr_frame.payload).unwrap();

        let mut body = BytesMut::with_capacity(hdr.body_size as usize);
        let mut body_frame_count = 0usize;
        while (body.len() as u64) < hdr.body_size {
            let bf = tokio::time::timeout(
                Duration::from_secs(5),
                read_frame(&mut self.stream, self.frame_max),
            )
            .await
            .expect("timed out waiting for body frame")
            .unwrap();
            assert_eq!(bf.channel, expected_channel);
            assert_eq!(bf.frame_type, FRAME_BODY);
            body.extend_from_slice(&bf.payload);
            body_frame_count += 1;
        }
        (hdr.properties, body.freeze(), body_frame_count)
    }

    async fn open_channel(&mut self, ch: u16) {
        self.send_method(
            ch,
            AmqpMethod::ChannelOpen {
                reserved_1: String::new(),
            },
        )
        .await;
        let (c, m) = self.next_method().await;
        assert_eq!(c, ch);
        assert!(matches!(m, AmqpMethod::ChannelOpenOk { .. }));
    }
}

async fn spawn_test_amqp_server(
    dir: &Path,
    heartbeat_secs: u16,
) -> (
    SocketAddr,
    Arc<RabbitMqBroker>,
    Arc<StorageHub>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.heartbeat_secs = heartbeat_secs;
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let handle = tokio::spawn(async move {
        start_amqp_server(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });
    (addr, broker, storage, shutdown_tx, handle)
}

// =========================================================================
// 1. Codec Unit Tests (RabbitMQ Errata FieldTable, Bit-Packing, Multi-Frame)
// =========================================================================

#[test]
fn amqp_codec_round_trip_all_errata_field_types_and_bit_packing() {
    let mut nested = FieldTable::new();
    nested.insert("k".into(), FieldValue::LongString("v".into()));

    let mut table = FieldTable::new();
    table.insert("bool_t".into(), FieldValue::Bool(true));
    table.insert("bool_f".into(), FieldValue::Bool(false));
    table.insert("i8".into(), FieldValue::ShortShortInt(-42));
    table.insert("u8".into(), FieldValue::ShortShortUint(250));
    table.insert("i16".into(), FieldValue::ShortInt(-12_345));
    table.insert("u16".into(), FieldValue::ShortUint(60_000));
    table.insert("i32".into(), FieldValue::LongInt(-1_000_000));
    table.insert("u32".into(), FieldValue::LongUint(3_000_000_000));
    table.insert("i64".into(), FieldValue::LongLongInt(-9_000_000_000_000));
    table.insert("f32".into(), FieldValue::Float(3.5));
    table.insert("f64".into(), FieldValue::Double(1_234.567_89));
    table.insert(
        "dec".into(),
        FieldValue::Decimal {
            scale: 2,
            value: 12345,
        },
    );
    table.insert(
        "dec_neg".into(),
        FieldValue::Decimal {
            scale: 2,
            value: -12345,
        },
    );
    assert_eq!(
        table["dec_neg"].to_json(),
        serde_json::json!(-123.45)
    );
    table.insert("str".into(), FieldValue::LongString("hello-amqp".into()));
    table.insert(
        "arr".into(),
        FieldValue::FieldArray(vec![
            FieldValue::ShortInt(7),
            FieldValue::LongString("elem".into()),
            FieldValue::Void,
        ]),
    );
    table.insert("ts".into(), FieldValue::Timestamp(1_700_000_000));
    table.insert("tbl".into(), FieldValue::FieldTable(nested));
    table.insert("void".into(), FieldValue::Void);
    table.insert("bytes".into(), FieldValue::ByteArray(vec![0, 1, 2, 0xCE, 0xFF]));

    let mut w = WireWriter::with_capacity(256);
    w.write_field_table(&table);
    let encoded = w.finish();

    // Verify RabbitMQ Errata lowercase 's' tag for ShortInt (i16)!
    let mut sw = WireWriter::with_capacity(8);
    sw.write_field_value(&FieldValue::ShortInt(-123));
    let s_bytes = sw.finish();
    assert_eq!(s_bytes[0], b's');
    assert_eq!(i16::from_be_bytes([s_bytes[1], s_bytes[2]]), -123);

    let mut r = WireReader::new(&encoded);
    let decoded = r.read_field_table().unwrap();
    assert_eq!(r.remaining(), 0);
    assert_eq!(decoded, table);

    // ContentHeader round-trip with all 14 BasicProperties.
    let props = BasicProperties {
        content_type: Some("application/octet-stream".into()),
        content_encoding: Some("gzip".into()),
        headers: Some(table),
        delivery_mode: Some(2),
        priority: Some(7),
        correlation_id: Some("corr-1".into()),
        reply_to: Some("reply-q".into()),
        expiration: Some("30000".into()),
        message_id: Some("mid-99".into()),
        timestamp: Some(1_700_000_123),
        kind: Some("order.created".into()),
        user_id: Some("guest".into()),
        app_id: Some("rustmq-test".into()),
        cluster_id: Some("cluster-1".into()),
        ..Default::default()
    };
    let hdr = ContentHeader {
        class_id: BASIC_CLASS_ID,
        weight: 0,
        body_size: 4096,
        properties: props,
    };
    let enc_hdr = encode_content_header(&hdr);
    let dec_hdr = decode_content_header(&enc_hdr).unwrap();
    assert_eq!(dec_hdr, hdr);

    // Bit-packing verification (LSB first).
    let packed = pack_bits(&[true, false, true, false, true]);
    assert_eq!(packed, 0b0001_0101);
    assert!(unpack_bit(packed, 0));
    assert!(!unpack_bit(packed, 1));
    assert!(unpack_bit(packed, 2));
    assert!(!unpack_bit(packed, 3));
    assert!(unpack_bit(packed, 4));

    // Method round-trip with bit-packed booleans.
    let decl = AmqpMethod::QueueDeclare {
        reserved_1: 0,
        queue: "my-q".into(),
        passive: false,
        durable: true,
        exclusive: false,
        auto_delete: true,
        nowait: false,
        arguments: FieldTable::new(),
    };
    assert_eq!(AmqpMethod::decode(&decl.encode()).unwrap(), decl);

    // Multi-frame body splitting.
    let big = Bytes::from(vec![0xABu8; 10_000]);
    let frames = split_body_frames(1, &big, 4096);
    assert_eq!(frames.len(), 3); // 4088 + 4088 + 1824 = 10000
    assert_eq!(frames[0].payload.len(), 4088);
    assert_eq!(frames[1].payload.len(), 4088);
    assert_eq!(frames[2].payload.len(), 1824);
    assert!(split_body_frames(1, &Bytes::new(), 4096).is_empty());
}

// =========================================================================
// 2. TCP Handshake, Auth Modes, Routing, Multi-Frame Body, Mandatory Return
// =========================================================================

#[tokio::test]
async fn tcp_protocol_header_auth_routing_and_multiframe_body() {
    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, handle) = spawn_test_amqp_server(dir.path(), 60).await;

    // 1. Mismatched protocol header replies with AMQP 0-9-1 header and closes.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"AMQP\x00\x00\x08\x00").await.unwrap();
        let mut reply = [0u8; 8];
        s.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply, AMQP_PROTOCOL_HEADER);
    }

    // 2. Invalid credentials close connection with 403 ACCESS_REFUSED.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _start = read_frame(&mut s, 131_072).await.unwrap();
        let mut caps = FieldTable::new();
        caps.insert("authentication_failure_close".into(), FieldValue::Bool(true));
        let mut cprops = FieldTable::new();
        cprops.insert("capabilities".into(), FieldValue::FieldTable(caps));
        let start_ok = AmqpMethod::ConnectionStartOk {
            client_properties: cprops,
            mechanism: "PLAIN".into(),
            response: b"\0guest\0wrongpass".to_vec(),
            locale: "en_US".into(),
        };
        write_frame(&mut s, &RawFrame::method(0, start_ok.encode()))
            .await
            .unwrap();
        s.flush().await.unwrap();
        let close = read_frame(&mut s, 131_072).await.unwrap();
        assert!(matches!(
            AmqpMethod::decode(&close.payload).unwrap(),
            AmqpMethod::ConnectionClose {
                reply_code: reply_code::ACCESS_REFUSED,
                ..
            }
        ));
    }

    // 3. AMQPLAIN auth succeeds (EXTERNAL is restricted to mTLS connections with mapped client certs).
    let mut c_amqplain = RawAmqpClient::connect(addr, "guest", "guest", "/", "AMQPLAIN", 4096, 60).await;
    c_amqplain.open_channel(1).await;

    // 4. Test Topic, Fanout, Headers, E2E bindings, Mandatory Basic.Return, and 20KiB multi-frame body!
    c_amqplain
        .send_method(
            1,
            AmqpMethod::ExchangeDeclare {
                reserved_1: 0,
                exchange: "e.topic".into(),
                exchange_type: "topic".into(),
                passive: false,
                durable: true,
                auto_delete: false,
                internal: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert_eq!(c_amqplain.next_method().await, (1, AmqpMethod::ExchangeDeclareOk));

    c_amqplain
        .send_method(
            1,
            AmqpMethod::ExchangeDeclare {
                reserved_1: 0,
                exchange: "e.headers".into(),
                exchange_type: "headers".into(),
                passive: false,
                durable: true,
                auto_delete: false,
                internal: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert_eq!(c_amqplain.next_method().await, (1, AmqpMethod::ExchangeDeclareOk));

    // E2E bind: e.topic -> e.headers on "events.#"
    c_amqplain
        .send_method(
            1,
            AmqpMethod::ExchangeBind {
                reserved_1: 0,
                destination: "e.headers".into(),
                source: "e.topic".into(),
                routing_key: "events.#".into(),
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert_eq!(c_amqplain.next_method().await, (1, AmqpMethod::ExchangeBindOk));

    // Declare queue + headers binding (x-match=all, env=prod).
    c_amqplain
        .send_method(
            1,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "q.large".into(),
                passive: false,
                durable: true,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert!(matches!(
        c_amqplain.next_method().await,
        (1, AmqpMethod::QueueDeclareOk { .. })
    ));

    let mut hdr_bind_args = FieldTable::new();
    hdr_bind_args.insert("x-match".into(), FieldValue::LongString("all".into()));
    hdr_bind_args.insert("env".into(), FieldValue::LongString("prod".into()));
    c_amqplain
        .send_method(
            1,
            AmqpMethod::QueueBind {
                reserved_1: 0,
                queue: "q.large".into(),
                exchange: "e.headers".into(),
                routing_key: String::new(),
                nowait: false,
                arguments: hdr_bind_args,
            },
        )
        .await;
    assert_eq!(c_amqplain.next_method().await, (1, AmqpMethod::QueueBindOk));

    // Start consuming on c_amqplain (frame_max = 4096).
    c_amqplain
        .send_method(
            1,
            AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: "q.large".into(),
                consumer_tag: "ct-large".into(),
                no_local: false,
                no_ack: false,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert_eq!(
        c_amqplain.next_method().await,
        (
            1,
            AmqpMethod::BasicConsumeOk {
                consumer_tag: "ct-large".into()
            }
        )
    );

    // Publish 20 KiB payload (requires 5 ContentBody frames at frame_max = 4096!).
    let big_body = Bytes::from((0..20_000usize).map(|i| (i % 251) as u8).collect::<Vec<u8>>());
    let mut msg_hdrs = FieldTable::new();
    msg_hdrs.insert("env".into(), FieldValue::LongString("prod".into()));
    c_amqplain
        .publish(
            1,
            "e.topic",
            "events.order.paid",
            true,
            BasicProperties {
                delivery_mode: Some(2),
                headers: Some(msg_hdrs),
                ..Default::default()
            },
            big_body.clone(),
        )
        .await;

    let (ch, m) = c_amqplain.next_method().await;
    assert_eq!(ch, 1);
    let dtag = match m {
        AmqpMethod::BasicDeliver {
            consumer_tag,
            delivery_tag,
            exchange,
            routing_key,
            ..
        } => {
            assert_eq!(consumer_tag, "ct-large");
            assert_eq!(exchange, "e.topic");
            assert_eq!(routing_key, "events.order.paid");
            delivery_tag
        }
        other => panic!("expected BasicDeliver, got {other:?}"),
    };
    let (_props, received_body, frame_count) = c_amqplain.read_content(1).await;
    assert_eq!(received_body, big_body);
    assert!(frame_count >= 5, "expected >=5 frames at frame_max=4096, got {frame_count}");
    c_amqplain
        .send_method(
            1,
            AmqpMethod::BasicAck {
                delivery_tag: dtag,
                multiple: false,
            },
        )
        .await;

    // Mandatory unroutable publish returns Basic.Return(312 NO_ROUTE).
    c_amqplain
        .publish(
            1,
            "e.topic",
            "unmatched.key",
            true,
            BasicProperties::default(),
            Bytes::from_static(b"lost-letter"),
        )
        .await;
    let (ret_ch, ret_m) = c_amqplain.next_method().await;
    assert_eq!(ret_ch, 1);
    assert!(matches!(
        ret_m,
        AmqpMethod::BasicReturn {
            reply_code: reply_code::NO_ROUTE,
            ..
        }
    ));
    let (_p, ret_body, _) = c_amqplain.read_content(1).await;
    assert_eq!(ret_body, Bytes::from_static(b"lost-letter"));

    // Channel Soft Error isolation: channel 2 triggers 406 on q.large, channel 1 stays healthy!
    c_amqplain.open_channel(2).await;
    c_amqplain
        .send_method(
            2,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "q.large".into(),
                passive: false,
                durable: false, // mismatches durable=true!
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    let (err_ch, err_m) = c_amqplain.next_method().await;
    assert_eq!(err_ch, 2);
    assert!(matches!(
        err_m,
        AmqpMethod::ChannelClose {
            reply_code: reply_code::PRECONDITION_FAILED,
            ..
        }
    ));
    c_amqplain.send_method(2, AmqpMethod::ChannelCloseOk).await;

    // Channel 1 still works!
    c_amqplain
        .send_method(
            1,
            AmqpMethod::QueuePurge {
                reserved_1: 0,
                queue: "q.large".into(),
                nowait: false,
            },
        )
        .await;
    assert!(matches!(
        c_amqplain.next_method().await,
        (1, AmqpMethod::QueuePurgeOk { message_count: 0 })
    ));

    // Clean Connection.Close
    c_amqplain
        .send_method(
            0,
            AmqpMethod::ConnectionClose {
                reply_code: 200,
                reply_text: "Normal shutdown".into(),
                class_id: 0,
                method_id: 0,
            },
        )
        .await;
    assert_eq!(c_amqplain.next_method().await, (0, AmqpMethod::ConnectionCloseOk));

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// 3. QoS, DLX Reject, Confirms, Transactions, Disconnect Requeue, Blocked, Heartbeat
// =========================================================================

#[tokio::test]
async fn tcp_tx_confirms_dlx_disconnect_requeue_blocked_and_heartbeat() {
    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, handle) = spawn_test_amqp_server(dir.path(), 60).await;

    let mut client = RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 60).await;
    client.open_channel(1).await;
    client.open_channel(2).await;

    // Setup DLX + main queue.
    client
        .send_method(
            1,
            AmqpMethod::ExchangeDeclare {
                reserved_1: 0,
                exchange: "dlx.ex".into(),
                exchange_type: "direct".into(),
                passive: false,
                durable: true,
                auto_delete: false,
                internal: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert_eq!(client.next_method().await, (1, AmqpMethod::ExchangeDeclareOk));

    client
        .send_method(
            1,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "dlx.q".into(),
                passive: false,
                durable: true,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert!(matches!(client.next_method().await, (1, AmqpMethod::QueueDeclareOk { .. })));

    client
        .send_method(
            1,
            AmqpMethod::QueueBind {
                reserved_1: 0,
                queue: "dlx.q".into(),
                exchange: "dlx.ex".into(),
                routing_key: "dead.key".into(),
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert_eq!(client.next_method().await, (1, AmqpMethod::QueueBindOk));

    let mut q_args = FieldTable::new();
    q_args.insert(
        "x-dead-letter-exchange".into(),
        FieldValue::LongString("dlx.ex".into()),
    );
    q_args.insert(
        "x-dead-letter-routing-key".into(),
        FieldValue::LongString("dead.key".into()),
    );
    client
        .send_method(
            1,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "jobs.q".into(),
                passive: false,
                durable: true,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: q_args,
            },
        )
        .await;
    assert!(matches!(client.next_method().await, (1, AmqpMethod::QueueDeclareOk { .. })));

    // Channel 1: Publisher Confirms.
    client
        .send_method(1, AmqpMethod::ConfirmSelect { nowait: false })
        .await;
    assert_eq!(client.next_method().await, (1, AmqpMethod::ConfirmSelectOk));

    client
        .publish(
            1,
            "",
            "jobs.q",
            false,
            BasicProperties {
                delivery_mode: Some(2),
                ..Default::default()
            },
            Bytes::from_static(b"job-reject-me"),
        )
        .await;
    assert_eq!(
        client.next_method().await,
        (
            1,
            AmqpMethod::BasicAck {
                delivery_tag: 1,
                multiple: false
            }
        )
    );

    // Channel 2: Transactions (Tx.Rollback discards; Tx.Commit publishes).
    client.send_method(2, AmqpMethod::TxSelect).await;
    assert_eq!(client.next_method().await, (2, AmqpMethod::TxSelectOk));

    client
        .publish(
            2,
            "",
            "jobs.q",
            false,
            BasicProperties::default(),
            Bytes::from_static(b"rolled-back-job"),
        )
        .await;
    client.send_method(2, AmqpMethod::TxRollback).await;
    assert_eq!(client.next_method().await, (2, AmqpMethod::TxRollbackOk));

    client
        .publish(
            2,
            "",
            "jobs.q",
            false,
            BasicProperties::default(),
            Bytes::from_static(b"committed-job"),
        )
        .await;
    client.send_method(2, AmqpMethod::TxCommit).await;
    assert_eq!(client.next_method().await, (2, AmqpMethod::TxCommitOk));

    // Basic.Get first message -> Basic.Reject(requeue=false) -> arrives in dlx.q with x-death!
    client
        .send_method(
            1,
            AmqpMethod::BasicGet {
                reserved_1: 0,
                queue: "jobs.q".into(),
                no_ack: false,
            },
        )
        .await;
    let (ch, gm) = client.next_method().await;
    assert_eq!(ch, 1);
    let dtag = match gm {
        AmqpMethod::BasicGetOk {
            delivery_tag,
            message_count,
            ..
        } => {
            assert_eq!(message_count, 1); // only "committed-job" left (rolled-back never enqueued!)
            delivery_tag
        }
        other => panic!("expected BasicGetOk, got {other:?}"),
    };
    let (_p, body, _) = client.read_content(1).await;
    assert_eq!(body, Bytes::from_static(b"job-reject-me"));

    client
        .send_method(
            1,
            AmqpMethod::BasicReject {
                delivery_tag: dtag,
                requeue: false,
            },
        )
        .await;

    // Fetch dead-lettered message from dlx.q.
    tokio::time::sleep(Duration::from_millis(30)).await;
    client
        .send_method(
            1,
            AmqpMethod::BasicGet {
                reserved_1: 0,
                queue: "dlx.q".into(),
                no_ack: true,
            },
        )
        .await;
    let (_, dl_gm) = client.next_method().await;
    assert!(matches!(dl_gm, AmqpMethod::BasicGetOk { .. }));
    let (dl_props, dl_body, _) = client.read_content(1).await;
    assert_eq!(dl_body, Bytes::from_static(b"job-reject-me"));
    let dl_hdrs = dl_props.headers.unwrap();
    assert_eq!(
        dl_hdrs.get("x-first-death-reason").and_then(FieldValue::as_str),
        Some("rejected")
    );
    assert!(dl_hdrs.contains_key("x-death"));

    // Connection.Blocked / Unblocked notification over live TCP!
    broker.set_blocked(true, "high memory watermark");
    assert_eq!(
        client.next_method().await,
        (
            0,
            AmqpMethod::ConnectionBlocked {
                reason: "high memory watermark".into()
            }
        )
    );
    broker.set_blocked(false, "");
    assert_eq!(client.next_method().await, (0, AmqpMethod::ConnectionUnblocked));

    // Disconnect auto-requeue: consumer receives "committed-job", drops TCP without acking!
    client
        .send_method(
            1,
            AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: "jobs.q".into(),
                consumer_tag: "c-drop".into(),
                no_local: false,
                no_ack: false,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert!(matches!(
        client.next_method().await,
        (1, AmqpMethod::BasicConsumeOk { .. })
    ));
    let (_, deliv) = client.next_method().await;
    assert!(matches!(
        deliv,
        AmqpMethod::BasicDeliver {
            redelivered: false,
            ..
        }
    ));
    let (_p, deliv_body, _) = client.read_content(1).await;
    assert_eq!(deliv_body, Bytes::from_static(b"committed-job"));

    // Abruptly drop TCP socket without sending Basic.Ack!
    drop(client);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Second client connects and gets exact message with redelivered = true!
    let mut client2 = RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 60).await;
    client2.open_channel(1).await;
    client2
        .send_method(
            1,
            AmqpMethod::BasicGet {
                reserved_1: 0,
                queue: "jobs.q".into(),
                no_ack: true,
            },
        )
        .await;
    let (_, m2) = client2.next_method().await;
    match m2 {
        AmqpMethod::BasicGetOk { redelivered, .. } => {
            assert!(redelivered, "message requeued after TCP drop must be redelivered=true");
        }
        other => panic!("expected BasicGetOk, got {other:?}"),
    }
    let (_p, body2, _) = client2.read_content(1).await;
    assert_eq!(body2, Bytes::from_static(b"committed-job"));
    drop(client2);

    // Heartbeat test: negotiate heartbeat = 1s, observe server Heartbeat frame, and disconnect on timeout!
    {
        let mut hb_client =
            RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 1).await;
        let hb_frame = tokio::time::timeout(
            Duration::from_secs(3),
            read_frame(&mut hb_client.stream, 131_072),
        )
        .await
        .expect("expected server heartbeat frame")
        .unwrap();
        assert_eq!(hb_frame.frame_type, FRAME_HEARTBEAT);
        assert_eq!(hb_frame.channel, 0);
        assert!(hb_frame.payload.is_empty());

        // Stop sending anything: server must close connection after >2s missed heartbeats.
        let closed_res = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match read_frame(&mut hb_client.stream, 131_072).await {
                    Ok(f) if f.frame_type == FRAME_HEARTBEAT => continue,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        })
        .await;
        assert!(closed_res.is_ok(), "server must disconnect silent client after heartbeat timeout");
    }

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn sasl_external_without_client_cert_is_rejected() {
    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, handle) = spawn_test_amqp_server(dir.path(), 60).await;

    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
    let start_f = read_frame(&mut s, 131_072).await.unwrap();
    match AmqpMethod::decode(&start_f.payload).unwrap() {
        AmqpMethod::ConnectionStart { mechanisms, .. } => {
            assert!(
                !mechanisms.split_whitespace().any(|m| m == "EXTERNAL"),
                "plaintext listener must not advertise EXTERNAL SASL: {mechanisms}"
            );
        }
        other => panic!("expected ConnectionStart, got {other:?}"),
    }

    let mut caps = FieldTable::new();
    caps.insert("authentication_failure_close".into(), FieldValue::Bool(true));
    let mut client_props = FieldTable::new();
    client_props.insert("capabilities".into(), FieldValue::FieldTable(caps));
    let start_ok = AmqpMethod::ConnectionStartOk {
        client_properties: client_props,
        mechanism: "EXTERNAL".into(),
        response: Vec::new(),
        locale: "en_US".into(),
    };
    write_frame(&mut s, &RawFrame::method(0, start_ok.encode()))
        .await
        .unwrap();
    s.flush().await.unwrap();
    let close = read_frame(&mut s, 131_072).await.unwrap();
    assert!(matches!(
        AmqpMethod::decode(&close.payload).unwrap(),
        AmqpMethod::ConnectionClose {
            reply_code: reply_code::ACCESS_REFUSED,
            ..
        }
    ));

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp091_simultaneous_channel_close_and_unsolicited_close_ok() {
    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, handle) = spawn_test_amqp_server(dir.path(), 60).await;

    let mut client = RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 60).await;
    client.open_channel(1).await;

    // 1) Trigger a soft channel error on channel 1 (passive declare of missing queue),
    //    so server transitions channel 1 into `closing_channels` and sends Channel.Close.
    client
        .send_method(
            1,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "does-not-exist-simul".into(),
                passive: true,
                durable: false,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    let (ch, m) = client.next_method().await;
    assert_eq!(ch, 1);
    assert!(matches!(m, AmqpMethod::ChannelClose { .. }));

    // Simulate simultaneous close: client sends Channel.Close before Channel.CloseOk.
    // Per AMQP 0-9-1 §2.2.4, server must reply with Channel.CloseOk so client does not deadlock.
    client
        .send_method(
            1,
            AmqpMethod::ChannelClose {
                reply_code: 200,
                reply_text: "normal".into(),
                class_id: 0,
                method_id: 0,
            },
        )
        .await;
    let reply = tokio::time::timeout(Duration::from_secs(2), client.next_method())
        .await
        .expect("server must reply Channel.CloseOk to simultaneous Channel.Close");
    assert_eq!(reply, (1, AmqpMethod::ChannelCloseOk));

    // Complete server-initiated close handshake and verify channel 1 can be reopened.
    client.send_method(1, AmqpMethod::ChannelCloseOk).await;
    client.open_channel(1).await;

    // 2) Open channel 2 with a consumer, then send unsolicited Channel.CloseOk.
    //    Broker must close channel 2 (releasing its consumer) rather than leaking a zombie channel.
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "closeok.q",
            rustmq_core_rmq::QueueDeclareOptions::default(),
        )
        .unwrap();
    client.open_channel(2).await;
    client
        .send_method(
            2,
            AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: "closeok.q".into(),
                consumer_tag: "c-closeok".into(),
                no_local: false,
                no_ack: false,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert!(matches!(
        client.next_method().await,
        (2, AmqpMethod::BasicConsumeOk { .. })
    ));
    assert_eq!(broker.get_queue_stats("/", "closeok.q").unwrap().consumers, 1);

    client.send_method(2, AmqpMethod::ChannelCloseOk).await;
    // Synchronize via a roundtrip on channel 1 so server has processed channel 2's CloseOk.
    client
        .send_method(
            1,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "closeok.q".into(),
                passive: true,
                durable: false,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
    assert!(matches!(
        client.next_method().await,
        (1, AmqpMethod::QueueDeclareOk { .. })
    ));
    assert_eq!(
        broker.get_queue_stats("/", "closeok.q").unwrap().consumers,
        0,
        "unsolicited Channel.CloseOk must close the broker channel and release its consumer"
    );

    drop(client);
    let _ = shutdown_tx.send(true);
    let _ = handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp091_hardens_body_cap_handshake_frames_heartbeat_and_empty_queue_name() {
    let dir = tempdir().unwrap();
    // Server heartbeat_secs = 0 so we also test client-proposed heartbeat negotiation.
    let (addr, broker, storage, shutdown_tx, handle) = spawn_test_amqp_server(dir.path(), 0).await;

    // 1) Non-method frame sent in place of Connection.TuneOk must be rejected with UNEXPECTED_FRAME.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _start = read_frame(&mut s, 131_072).await.unwrap();
        let start_ok = AmqpMethod::ConnectionStartOk {
            client_properties: FieldTable::new(),
            mechanism: "PLAIN".into(),
            response: b"\0guest\0guest".to_vec(),
            locale: "en_US".into(),
        };
        write_frame(&mut s, &RawFrame::method(0, start_ok.encode()))
            .await
            .unwrap();
        s.flush().await.unwrap();
        let _tune = read_frame(&mut s, 131_072).await.unwrap();
        // Send a FRAME_HEADER (type=2) carrying valid TuneOk bytes on channel 0!
        let fake_tune_ok = AmqpMethod::ConnectionTuneOk {
            channel_max: 2047,
            frame_max: 131_072,
            heartbeat: 0,
        };
        write_frame(&mut s, &RawFrame::header(0, fake_tune_ok.encode()))
            .await
            .unwrap();
        s.flush().await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut s, 131_072))
            .await
            .expect("server must reject non-method TuneOk frame")
            .unwrap();
        assert!(
            matches!(
                AmqpMethod::decode(&reply.payload).unwrap(),
                AmqpMethod::ConnectionClose {
                    reply_code: reply_code::UNEXPECTED_FRAME,
                    ..
                }
            ),
            "expected UNEXPECTED_FRAME for non-method TuneOk"
        );
    }

    // 2) Server heartbeat=0 + client TuneOk(heartbeat=1) must honor client's 1s heartbeat and send heartbeats.
    {
        let mut hb_client =
            RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 1).await;
        let hb_frame = tokio::time::timeout(
            Duration::from_millis(1500),
            read_frame(&mut hb_client.stream, 131_072),
        )
        .await
        .expect("server must honor client-proposed heartbeat when server heartbeat_secs=0")
        .unwrap();
        assert_eq!(hb_frame.frame_type, FRAME_HEARTBEAT);
        assert_eq!(hb_frame.channel, 0);
        drop(hb_client);
    }

    // 3) Per-channel last_declared_queue resolution for empty queue name "".
    {
        let mut client =
            RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 0).await;
        client.open_channel(1).await;
        client.open_channel(2).await;

        // Channel 2 has never declared a queue -> Basic.Get("") must soft-error with NOT_FOUND (404).
        client
            .send_method(
                2,
                AmqpMethod::BasicGet {
                    reserved_1: 0,
                    queue: String::new(),
                    no_ack: true,
                },
            )
            .await;
        let (ch, m) = client.next_method().await;
        assert_eq!(ch, 2);
        assert!(
            matches!(
                m,
                AmqpMethod::ChannelClose {
                    reply_code: reply_code::NOT_FOUND,
                    ..
                }
            ),
            "empty queue name without prior declare must return NOT_FOUND, got {m:?}"
        );
        client.send_method(2, AmqpMethod::ChannelCloseOk).await;

        // Channel 1 declares server-named queue "".
        client
            .send_method(
                1,
                AmqpMethod::QueueDeclare {
                    reserved_1: 0,
                    queue: String::new(),
                    passive: false,
                    durable: false,
                    exclusive: true,
                    auto_delete: true,
                    nowait: false,
                    arguments: FieldTable::new(),
                },
            )
            .await;
        let gen_name = match client.next_method().await {
            (1, AmqpMethod::QueueDeclareOk { queue, .. }) => queue,
            other => panic!("expected QueueDeclareOk, got {other:?}"),
        };
        assert!(gen_name.starts_with("amq.gen-"));

        // Bind, publish, Basic.Get, Purge, and Delete using queue = "".
        client
            .send_method(
                1,
                AmqpMethod::QueueBind {
                    reserved_1: 0,
                    queue: String::new(),
                    exchange: "amq.direct".into(),
                    routing_key: "empty-q-rk".into(),
                    nowait: false,
                    arguments: FieldTable::new(),
                },
            )
            .await;
        assert_eq!(client.next_method().await, (1, AmqpMethod::QueueBindOk));

        client
            .publish(
                1,
                "amq.direct",
                "empty-q-rk",
                false,
                BasicProperties::default(),
                Bytes::from_static(b"via-empty-name"),
            )
            .await;
        client
            .send_method(
                1,
                AmqpMethod::BasicGet {
                    reserved_1: 0,
                    queue: String::new(),
                    no_ack: true,
                },
            )
            .await;
        assert!(matches!(
            client.next_method().await,
            (1, AmqpMethod::BasicGetOk { .. })
        ));
        let (_p, body, _) = client.read_content(1).await;
        assert_eq!(body, Bytes::from_static(b"via-empty-name"));

        client
            .send_method(
                1,
                AmqpMethod::QueuePurge {
                    reserved_1: 0,
                    queue: String::new(),
                    nowait: false,
                },
            )
            .await;
        assert_eq!(
            client.next_method().await,
            (1, AmqpMethod::QueuePurgeOk { message_count: 0 })
        );

        client
            .send_method(
                1,
                AmqpMethod::QueueDelete {
                    reserved_1: 0,
                    queue: String::new(),
                    if_unused: false,
                    if_empty: false,
                    nowait: false,
                },
            )
            .await;
        assert_eq!(
            client.next_method().await,
            (1, AmqpMethod::QueueDeleteOk { message_count: 0 })
        );
        drop(client);
    }

    // 4) Oversized Basic.Publish ContentHeader (> 64 MiB) must be rejected immediately.
    {
        let mut client =
            RawAmqpClient::connect(addr, "guest", "guest", "/", "PLAIN", 131_072, 0).await;
        client.open_channel(1).await;
        client
            .send_method(
                1,
                AmqpMethod::BasicPublish {
                    reserved_1: 0,
                    exchange: String::new(),
                    routing_key: "oversized".into(),
                    mandatory: false,
                    immediate: false,
                },
            )
            .await;
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: 64 * 1024 * 1024 + 1,
            properties: BasicProperties::default(),
        });
        write_frame(&mut client.stream, &RawFrame::header(1, hdr))
            .await
            .unwrap();
        client.stream.flush().await.unwrap();
        let (ch, m) = tokio::time::timeout(Duration::from_secs(2), client.next_method())
            .await
            .expect("server must close connection on >64MiB ContentHeader");
        assert_eq!(ch, 0);
        assert!(
            matches!(
                m,
                AmqpMethod::ConnectionClose {
                    reply_code: reply_code::CONTENT_TOO_LARGE,
                    ..
                }
            ),
            "expected CONTENT_TOO_LARGE Connection.Close, got {m:?}"
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
