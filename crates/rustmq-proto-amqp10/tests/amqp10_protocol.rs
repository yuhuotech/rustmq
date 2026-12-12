use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ConnectionRegistration, ExchangeDeclareOptions, FieldTable, FieldValue,
    PermissionMeta, PublishRequest, QueueDeclareOptions, RabbitMqBroker, VHostMeta,
};
use rustmq_proto_amqp10::{
    AMQP10_HEADER, AMQP10_SASL_HEADER, Amqp10Address, Amqp10Error, Amqp10Frame, Amqp10Message,
    Attach, Begin, Close, DeliveryState, Detach, Disposition, End, FRAME_TYPE_AMQP,
    FRAME_TYPE_SASL, Flow, MessageBody, MessageHeader, MessageProperties, Open, Performative,
    SaslCode, SaslPerformative, Source, Target, Transfer, Value, decode_value, encode_value,
    encode_value_to_bytes, is_amqp10_header, parse_amqp10_address, parse_vhost_hostname,
    read_frame, start_amqp10_server, try_decode_frame, write_frame,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

// =========================================================================
// Test Broker Harness & Wire-Accurate AMQP 1.0 Client
// =========================================================================

async fn start_test_broker(
    dir: &Path,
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
    cfg.rabbitmq.heartbeat_secs = 0;
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let handle = tokio::spawn(async move {
        start_amqp10_server(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });
    (addr, broker, storage, shutdown_tx, handle)
}

struct TestAmqp10Client {
    stream: TcpStream,
    max_frame_size: u32,
}

impl TestAmqp10Client {
    async fn connect_sasl_plain(
        addr: SocketAddr,
        user: &str,
        pass: &str,
        hostname: Option<&str>,
        max_frame_size: Option<u32>,
    ) -> Self {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();

        // SASL header exchange
        stream.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        stream.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr, AMQP10_SASL_HEADER);

        // Read SaslMechanisms
        let mechs_frame = read_frame(&mut stream, 131_072).await.unwrap().unwrap();
        assert_eq!(mechs_frame.frame_type, FRAME_TYPE_SASL);
        match SaslPerformative::decode(&mechs_frame.body).unwrap() {
            SaslPerformative::Mechanisms { mechanisms } => {
                assert!(mechanisms.contains(&"PLAIN".to_owned()));
                assert!(!mechanisms.contains(&"ANONYMOUS".to_owned()));
            }
            other => panic!("expected SaslMechanisms, got {other:?}"),
        }

        // Send SaslInit(PLAIN)
        let init_resp = format!("\0{user}\0{pass}").into_bytes();
        let init = SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from(init_resp)),
            hostname: hostname.map(ToOwned::to_owned),
        };
        write_frame(
            &mut stream,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();

        // Read SaslOutcome
        let outcome_frame = read_frame(&mut stream, 131_072).await.unwrap().unwrap();
        assert_eq!(outcome_frame.frame_type, FRAME_TYPE_SASL);
        match SaslPerformative::decode(&outcome_frame.body).unwrap() {
            SaslPerformative::Outcome { code, .. } => assert_eq!(code, SaslCode::Ok),
            other => panic!("expected SaslOutcome, got {other:?}"),
        }

        // AMQP 1.0 transport header exchange
        stream.write_all(&AMQP10_HEADER).await.unwrap();
        stream.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr, AMQP10_HEADER);

        let mut client = Self {
            stream,
            max_frame_size: max_frame_size.unwrap_or(131_072),
        };

        // Open
        client
            .send_perf(
                0,
                &Performative::Open(Open {
                    container_id: "test-amqp10-client".into(),
                    hostname: hostname.map(ToOwned::to_owned),
                    max_frame_size,
                    channel_max: Some(64),
                    idle_time_out: None,
                    ..Default::default()
                }),
            )
            .await;

        let (ch, perf, _) = client.recv_perf().await;
        assert_eq!(ch, 0);
        match perf {
            Performative::Open(server_open) => {
                assert!(!server_open.container_id.is_empty());
            }
            other => panic!("expected server Open, got {other:?}"),
        }

        client
    }

    async fn send_perf(&mut self, channel: u16, perf: &Performative) {
        let frame = Amqp10Frame {
            frame_type: FRAME_TYPE_AMQP,
            channel,
            body: perf.encode().unwrap(),
        };
        write_frame(&mut self.stream, &frame).await.unwrap();
    }

    async fn send_transfer(&mut self, channel: u16, transfer: &Transfer, payload: &[u8]) {
        let perf_bytes = Performative::Transfer(transfer.clone()).encode().unwrap();
        let mut body = BytesMut::with_capacity(perf_bytes.len() + payload.len());
        body.extend_from_slice(&perf_bytes);
        body.extend_from_slice(payload);
        let frame = Amqp10Frame {
            frame_type: FRAME_TYPE_AMQP,
            channel,
            body: body.freeze(),
        };
        write_frame(&mut self.stream, &frame).await.unwrap();
    }

    async fn recv_perf(&mut self) -> (u16, Performative, Bytes) {
        loop {
            let frame = tokio::time::timeout(
                Duration::from_secs(5),
                read_frame(&mut self.stream, self.max_frame_size.max(131_072)),
            )
            .await
            .expect("timed out waiting for AMQP 1.0 frame")
            .unwrap()
            .expect("unexpected EOF from AMQP 1.0 server");
            if frame.is_empty_heartbeat() {
                continue;
            }
            assert_eq!(frame.frame_type, FRAME_TYPE_AMQP);
            let (perf, payload) = Performative::decode_with_payload(&frame.body).unwrap();
            return (frame.channel, perf, payload);
        }
    }

    /// Receive a complete AMQP 1.0 Transfer (reassembling any `more=true` continuation frames).
    async fn recv_complete_transfer(&mut self) -> (u16, Transfer, Amqp10Message) {
        let (ch, perf, first_payload) = self.recv_perf().await;
        let first_tr = match perf {
            Performative::Transfer(t) => t,
            other => panic!("expected Transfer, got {other:?}"),
        };
        let mut buf = BytesMut::from(first_payload.as_ref());
        let mut more = first_tr.more;
        while more {
            let (c2, p2, chunk) = self.recv_perf().await;
            assert_eq!(c2, ch);
            match p2 {
                Performative::Transfer(t2) => {
                    assert_eq!(t2.handle, first_tr.handle);
                    buf.extend_from_slice(&chunk);
                    more = t2.more;
                }
                other => panic!("expected continuation Transfer, got {other:?}"),
            }
        }
        let msg = Amqp10Message::decode(&buf).unwrap();
        (ch, first_tr, msg)
    }

    async fn assert_no_frame_for(&mut self, wait: Duration) {
        let res = tokio::time::timeout(
            wait,
            read_frame(&mut self.stream, self.max_frame_size.max(131_072)),
        )
        .await;
        assert!(
            res.is_err(),
            "expected no frame during {wait:?}, but received: {res:?}"
        );
    }
}

// =========================================================================
// Test 1: Full AMQP 1.0 Type System, Framing & Message Section Round-Trip
// =========================================================================

#[test]
fn amqp10_type_system_and_message_roundtrip() {
    // Protocol header checks
    assert!(is_amqp10_header(&AMQP10_HEADER));
    assert!(is_amqp10_header(&AMQP10_SASL_HEADER));
    assert!(!is_amqp10_header(b"AMQP\x00\x00\x09\x01"));

    // Framing checks: heartbeat + extended header + normal frame
    let hb = Amqp10Frame::heartbeat();
    assert!(hb.is_empty_heartbeat());
    let mut hb_raw = BytesMut::from(hb.to_bytes().unwrap().as_ref());
    assert_eq!(hb_raw.len(), 8);
    let decoded_hb = try_decode_frame(&mut hb_raw, 512).unwrap().unwrap();
    assert!(decoded_hb.is_empty_heartbeat());

    // Extended header (doff = 3 => 12-byte header, 4 bytes ext header, 3 bytes body)
    let mut ext_buf = BytesMut::new();
    ext_buf.extend_from_slice(&15u32.to_be_bytes());
    ext_buf.extend_from_slice(&[3u8, FRAME_TYPE_AMQP, 0x00, 0x05]);
    ext_buf.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]); // ext header skipped
    ext_buf.extend_from_slice(b"abc");
    let ext_frame = try_decode_frame(&mut ext_buf, 512).unwrap().unwrap();
    assert_eq!(ext_frame.channel, 5);
    assert_eq!(ext_frame.body.as_ref(), b"abc");

    // Full AMQP 1.0 value type round-trip
    let uuid_bytes = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc,
        0xfe,
    ];
    let long_str = "x".repeat(300);
    let long_bin = Bytes::from(vec![0xab; 320]);
    let long_sym = "s".repeat(280);

    let values = vec![
        Value::Null,
        Value::Bool(true),
        Value::Bool(false),
        Value::Ubyte(0),
        Value::Ubyte(255),
        Value::Byte(-128),
        Value::Byte(127),
        Value::Ushort(0),
        Value::Ushort(65_535),
        Value::Short(-32_768),
        Value::Short(32_767),
        Value::Uint(0),           // 0x43 uint0
        Value::Uint(42),          // 0x52 smalluint
        Value::Uint(100_000),     // 0x70 uint32
        Value::Ulong(0),          // 0x44 ulong0
        Value::Ulong(200),        // 0x53 smallulong
        Value::Ulong(u64::MAX),   // 0x80 ulong64
        Value::Int(-12),          // 0x54 smallint
        Value::Int(-100_000),     // 0x71 int32
        Value::Long(99),          // 0x55 smalllong
        Value::Long(i64::MIN),    // 0x81 long64
        Value::Float(3.5_f32),    // 0x72
        Value::Double(-123.456),  // 0x82
        Value::Char('λ'),         // 0x73
        Value::Timestamp(1_734_000_000_000), // 0x83
        Value::Uuid(uuid_bytes),  // 0x98
        Value::Binary(Bytes::from_static(b"short-bin")), // 0xa0
        Value::Binary(long_bin),  // 0xb0
        Value::String("hello 世界".into()), // 0xa1
        Value::String(long_str),  // 0xb1
        Value::Symbol("PLAIN".into()), // 0xa3
        Value::Symbol(long_sym),  // 0xb3
        Value::List(Vec::new()),  // 0x45
        Value::List(vec![Value::Uint(1), Value::String("two".into()), Value::Null]), // 0xc0
        Value::List((0..300u32).map(Value::Uint).collect()), // 0xd0
        Value::Map(vec![
            (Value::Symbol("k1".into()), Value::Int(7)),
            (Value::String("k2".into()), Value::Bool(true)),
        ]), // 0xc1
        Value::Map(
            (0..200u32)
                .map(|i| (Value::String(format!("key-{i}")), Value::Uint(i)))
                .collect(),
        ), // 0xd1
        Value::Array(vec![
            Value::Symbol("PLAIN".into()),
            Value::Symbol("ANONYMOUS".into()),
        ]), // 0xe0
        Value::Array(vec![Value::Bool(true), Value::Bool(false), Value::Bool(true)]),
        Value::Array((0..300u32).map(Value::Uint).collect()), // 0xf0
        Value::described_ulong(0x24, Value::List(Vec::new())),
        Value::Described(
            Box::new(Value::Symbol("amqp:accepted:list".into())),
            Box::new(Value::List(Vec::new())),
        ),
    ];

    for val in &values {
        let encoded = encode_value_to_bytes(val).unwrap();
        let mut slice = encoded.as_ref();
        let decoded = decode_value(&mut slice).unwrap();
        assert!(slice.is_empty(), "trailing bytes for {val:?}");
        assert_eq!(&decoded, val, "round-trip mismatch for {val:?}");
    }

    // Explicit 1-byte boolean (0x56) decoding check
    let mut b_true: &[u8] = &[0x56, 0x01];
    assert_eq!(decode_value(&mut b_true).unwrap(), Value::Bool(true));
    let mut b_false: &[u8] = &[0x56, 0x00];
    assert_eq!(decode_value(&mut b_false).unwrap(), Value::Bool(false));

    // Full AMQP 1.0 Message sections round-trip
    let msg = Amqp10Message {
        header: Some(MessageHeader {
            durable: Some(true),
            priority: Some(7),
            ttl: Some(60_000),
            first_acquirer: Some(true),
            delivery_count: Some(2),
        }),
        delivery_annotations: Some(vec![(
            Value::Symbol("x-opt-da".into()),
            Value::String("v1".into()),
        )]),
        message_annotations: Some(vec![(
            Value::Symbol("x-opt-ma".into()),
            Value::Int(42),
        )]),
        properties: Some(MessageProperties {
            message_id: Some(Value::String("msg-123".into())),
            user_id: Some(Bytes::from_static(b"guest")),
            to: Some("/queues/demo".into()),
            subject: Some("orders.created".into()),
            reply_to: Some("/queues/replies".into()),
            correlation_id: Some(Value::String("corr-99".into())),
            content_type: Some("application/json".into()),
            content_encoding: Some("utf-8".into()),
            absolute_expiry_time: Some(1_800_000_000_000),
            creation_time: Some(1_734_000_000_000),
            group_id: Some("grp-1".into()),
            group_sequence: Some(3),
            reply_to_group_id: Some("rgrp-1".into()),
        }),
        application_properties: Some(vec![
            ("tenant".into(), Value::String("acme".into())),
            ("attempt".into(), Value::Int(3)),
            ("vip".into(), Value::Bool(true)),
        ]),
        body: MessageBody::Data(vec![
            Bytes::from_static(b"hello "),
            Bytes::from_static(b"amqp10"),
        ]),
        footer: Some(vec![(
            Value::Symbol("sig".into()),
            Value::Binary(Bytes::from_static(b"\x01\x02")),
        )]),
    };
    let encoded_msg = msg.encode().unwrap();
    let decoded_msg = Amqp10Message::decode(&encoded_msg).unwrap();
    assert_eq!(decoded_msg, msg);
    assert_eq!(decoded_msg.body_bytes().unwrap().as_ref(), b"hello amqp10");

    // AmqpValue section round-trip
    let val_msg = Amqp10Message {
        body: MessageBody::AmqpValue(Value::String("text-payload".into())),
        ..Default::default()
    };
    let dec_val_msg = Amqp10Message::decode(&val_msg.encode().unwrap()).unwrap();
    assert_eq!(
        dec_val_msg.body_bytes().unwrap().as_ref(),
        b"text-payload"
    );

    // Performative & DeliveryState round-trips
    let states = vec![
        DeliveryState::Received {
            section_number: 1,
            section_offset: 128,
        },
        DeliveryState::Accepted,
        DeliveryState::Rejected {
            error: Some(Amqp10Error::new("amqp:not-found", "missing")),
        },
        DeliveryState::Released,
        DeliveryState::Modified {
            delivery_failed: Some(true),
            undeliverable_here: Some(true),
            message_annotations: None,
        },
    ];
    for st in &states {
        let mut raw = BytesMut::new();
        encode_value(&st.to_value(), &mut raw).unwrap();
        let mut sl = raw.as_ref();
        let v = decode_value(&mut sl).unwrap();
        assert_eq!(&DeliveryState::from_value(&v).unwrap(), st);
    }

    // Address & vhost parsing
    assert_eq!(parse_vhost_hostname(None, "/"), "/");
    assert_eq!(parse_vhost_hostname(Some("localhost"), "/"), "/");
    assert_eq!(parse_vhost_hostname(Some("vhost:/"), "/"), "/");
    assert_eq!(parse_vhost_hostname(Some("vhost:prod"), "/"), "prod");
    assert_eq!(
        parse_amqp10_address("/queues/amqp10.q").unwrap(),
        Amqp10Address::Queue("amqp10.q".into())
    );
    assert_eq!(
        parse_amqp10_address("/queues/my%2Fqueue").unwrap(),
        Amqp10Address::Queue("my/queue".into())
    );
    assert_eq!(
        parse_amqp10_address("/exchanges/amq.topic/orders.v1").unwrap(),
        Amqp10Address::Exchange {
            exchange: "amq.topic".into(),
            routing_key: Some("orders.v1".into()),
        }
    );
    assert_eq!(
        parse_amqp10_address("/exchanges/amq.topic").unwrap(),
        Amqp10Address::Exchange {
            exchange: "amq.topic".into(),
            routing_key: None,
        }
    );
    assert_eq!(
        parse_amqp10_address("bare.queue").unwrap(),
        Amqp10Address::Queue("bare.queue".into())
    );
}

// =========================================================================
// Test 2: Live TCP Full Lifecycle (SASL PLAIN -> Open -> Begin -> Attach
//         Sender/Receiver -> Flow Credit -> Transfer -> Accepted/Rejected/
//         Released/Modified -> DLX & Requeue -> Detach -> End -> Close)
// =========================================================================

#[tokio::test]
async fn live_tcp_amqp10_full_lifecycle_queue_exchange_flow_settlements_dlx() {
    let dir = tempdir().unwrap();
    let (addr, broker, _storage, shutdown_tx, server_handle) = start_test_broker(dir.path()).await;

    // Prepare DLX + DLQ + amqp10.q (with x-dead-letter-exchange) + topic queue bound to amq.topic.
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "dlx.ex",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "dlq.q",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    broker
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "dlq.q",
            "dlx.ex",
            "",
            FieldTable::new(),
        )
        .unwrap();

    let mut q_args = FieldTable::new();
    q_args.insert(
        "x-dead-letter-exchange".into(),
        FieldValue::LongString("dlx.ex".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "amqp10.q",
            QueueDeclareOptions {
                durable: true,
                arguments: q_args,
                ..Default::default()
            },
        )
        .unwrap();

    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "orders.q",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    broker
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "orders.q",
            "amq.topic",
            "orders.*",
            FieldTable::new(),
        )
        .unwrap();

    // Connect with SASL PLAIN + Open(vhost:/)
    let mut client =
        TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", Some("vhost:/"), None).await;

    // Begin session on channel 0
    client
        .send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 1000,
                outgoing_window: 1000,
                handle_max: Some(64),
            }),
        )
        .await;
    let (ch, perf, _) = client.recv_perf().await;
    assert_eq!(ch, 0);
    match perf {
        Performative::Begin(b) => {
            assert_eq!(b.remote_channel, Some(0));
            assert!(b.incoming_window > 0);
            assert!(b.outgoing_window > 0);
        }
        other => panic!("expected Begin, got {other:?}"),
    }

    // Attach Sender 0 -> /queues/amqp10.q
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-queue".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/amqp10.q".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let (_, p1, _) = client.recv_perf().await;
    assert!(matches!(p1, Performative::Attach(a) if a.role && a.handle == 0));
    let (_, p2, _) = client.recv_perf().await;
    assert!(matches!(
        p2,
        Performative::Flow(f) if f.handle == Some(0) && f.link_credit == Some(1000)
    ));

    // Attach Sender 1 -> /exchanges/amq.topic/orders.v1
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-topic".into(),
                handle: 1,
                role: false,
                target: Some(Target {
                    address: Some("/exchanges/amq.topic/orders.v1".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let (_, p1, _) = client.recv_perf().await;
    assert!(matches!(p1, Performative::Attach(a) if a.role && a.handle == 1));
    let (_, p2, _) = client.recv_perf().await;
    assert!(matches!(
        p2,
        Performative::Flow(f) if f.handle == Some(1) && f.link_credit == Some(1000)
    ));

    // Attach Sender 2 -> /exchanges/amq.topic (routing key comes from Properties.subject!)
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-topic-subj".into(),
                handle: 2,
                role: false,
                target: Some(Target {
                    address: Some("/exchanges/amq.topic".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let (_, p1, _) = client.recv_perf().await;
    assert!(matches!(p1, Performative::Attach(a) if a.role && a.handle == 2));
    let (_, p2, _) = client.recv_perf().await;
    assert!(matches!(
        p2,
        Performative::Flow(f) if f.handle == Some(2) && f.link_credit == Some(1000)
    ));

    // Publish 3 messages to /queues/amqp10.q
    let payloads = ["msg-1-accept", "msg-2-reject-dlx", "msg-3-release-mod"];
    for (idx, text) in payloads.iter().enumerate() {
        let msg = Amqp10Message {
            header: Some(MessageHeader {
                durable: Some(true),
                priority: Some(5),
                ..Default::default()
            }),
            properties: Some(MessageProperties {
                message_id: Some(Value::String(format!("id-{idx}"))),
                content_type: Some("text/plain".into()),
                ..Default::default()
            }),
            application_properties: Some(vec![("seq".into(), Value::Int(idx as i32))]),
            body: if idx == 2 {
                MessageBody::AmqpValue(Value::String((*text).into()))
            } else {
                MessageBody::Data(vec![Bytes::copy_from_slice(text.as_bytes())])
            },
            ..Default::default()
        };
        let encoded = msg.encode().unwrap();
        client
            .send_transfer(
                0,
                &Transfer {
                    handle: 0,
                    delivery_id: Some(idx as u32),
                    delivery_tag: Some(Bytes::from(vec![idx as u8])),
                    message_format: Some(0),
                    settled: Some(false),
                    ..Default::default()
                },
                &encoded,
            )
            .await;

        let (_, disp_perf, _) = client.recv_perf().await;
        match disp_perf {
            Performative::Disposition(d) => {
                assert!(d.role);
                assert_eq!(d.first, idx as u32);
                assert!(d.settled);
                assert_eq!(d.state, Some(DeliveryState::Accepted));
            }
            other => panic!("expected Disposition(Accepted), got {other:?}"),
        }
    }

    // Publish 1 message to /exchanges/amq.topic/orders.v1 and 1 via /exchanges/amq.topic (subject=orders.v2)
    let topic_msg1 = Amqp10Message {
        body: MessageBody::Data(vec![Bytes::from_static(b"order-v1-body")]),
        ..Default::default()
    };
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 1,
                delivery_id: Some(3),
                delivery_tag: Some(Bytes::from_static(b"t1")),
                message_format: Some(0),
                settled: Some(false),
                ..Default::default()
            },
            &topic_msg1.encode().unwrap(),
        )
        .await;
    let (_, disp_t1, _) = client.recv_perf().await;
    assert!(matches!(
        disp_t1,
        Performative::Disposition(d) if d.first == 3 && d.state == Some(DeliveryState::Accepted)
    ));

    let topic_msg2 = Amqp10Message {
        properties: Some(MessageProperties {
            subject: Some("orders.v2".into()),
            ..Default::default()
        }),
        body: MessageBody::Data(vec![Bytes::from_static(b"order-v2-body")]),
        ..Default::default()
    };
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 2,
                delivery_id: Some(4),
                delivery_tag: Some(Bytes::from_static(b"t2")),
                message_format: Some(0),
                settled: Some(false),
                ..Default::default()
            },
            &topic_msg2.encode().unwrap(),
        )
        .await;
    let (_, disp_t2, _) = client.recv_perf().await;
    assert!(matches!(
        disp_t2,
        Performative::Disposition(d) if d.first == 4 && d.state == Some(DeliveryState::Accepted)
    ));

    assert_eq!(
        broker.get_queue_stats("/", "orders.q").unwrap().messages_ready,
        2
    );

    // Attach Receiver 10 -> /queues/amqp10.q
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "rcv-queue".into(),
                handle: 10,
                role: true,
                source: Some(Source {
                    address: Some("/queues/amqp10.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
    let (_, rcv_attach, _) = client.recv_perf().await;
    assert!(matches!(
        rcv_attach,
        Performative::Attach(a) if !a.role && a.handle == 10
    ));

    // Zero credit -> server MUST NOT push any Transfer yet!
    client.assert_no_frame_for(Duration::from_millis(80)).await;

    // Grant credit = 2 -> expect EXACTLY 2 Transfer frames!
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 5,
                outgoing_window: 100,
                handle: Some(10),
                delivery_count: Some(0),
                link_credit: Some(2),
                ..Default::default()
            }),
        )
        .await;

    let (_, tr1, msg1) = client.recv_complete_transfer().await;
    assert_eq!(tr1.handle, 10);
    assert_eq!(msg1.body_bytes().unwrap().as_ref(), b"msg-1-accept");
    assert_eq!(
        msg1.properties
            .as_ref()
            .and_then(|p| p.content_type.as_deref()),
        Some("text/plain")
    );
    assert_eq!(msg1.header.as_ref().and_then(|h| h.durable), Some(true));
    assert_eq!(msg1.header.as_ref().and_then(|h| h.priority), Some(5));

    let (_, tr2, msg2) = client.recv_complete_transfer().await;
    assert_eq!(tr2.handle, 10);
    assert_eq!(msg2.body_bytes().unwrap().as_ref(), b"msg-2-reject-dlx");

    // 3rd message MUST NOT arrive because credit is exhausted!
    client.assert_no_frame_for(Duration::from_millis(80)).await;

    // Settle msg 1 with Accepted -> basic_ack
    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: tr1.delivery_id.unwrap(),
                last: None,
                settled: true,
                state: Some(DeliveryState::Accepted),
                batchable: false,
            }),
        )
        .await;

    // Settle msg 2 with Rejected -> basic_reject(requeue=false) -> routes to dlq.q via DLX!
    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: tr2.delivery_id.unwrap(),
                last: None,
                settled: true,
                state: Some(DeliveryState::Rejected { error: None }),
                batchable: false,
            }),
        )
        .await;

    // Still credit == 0 after ack/reject -> 3rd message still held in queue!
    client.assert_no_frame_for(Duration::from_millis(80)).await;
    assert_eq!(
        broker.get_queue_stats("/", "dlq.q").unwrap().messages_ready,
        1
    );
    assert_eq!(
        broker
            .get_queue_stats("/", "amqp10.q")
            .unwrap()
            .messages_ready,
        1
    );

    // Grant credit = 1 (delivery_count=2, link_credit=1) -> receive 3rd message
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(2),
                incoming_window: 100,
                next_outgoing_id: 5,
                outgoing_window: 100,
                handle: Some(10),
                delivery_count: Some(2),
                link_credit: Some(1),
                ..Default::default()
            }),
        )
        .await;
    let (_, tr3, msg3) = client.recv_complete_transfer().await;
    assert_eq!(msg3.body_bytes().unwrap().as_ref(), b"msg-3-release-mod");
    assert_eq!(
        msg3.header.as_ref().and_then(|h| h.delivery_count),
        Some(0)
    );

    // Settle msg 3 with Released -> basic_nack(requeue=true) -> stays in queue until new credit!
    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: tr3.delivery_id.unwrap(),
                last: None,
                settled: true,
                state: Some(DeliveryState::Released),
                batchable: false,
            }),
        )
        .await;
    client.assert_no_frame_for(Duration::from_millis(80)).await;
    assert_eq!(
        broker
            .get_queue_stats("/", "amqp10.q")
            .unwrap()
            .messages_ready,
        1
    );

    // Grant credit = 1 again (delivery_count=3, link_credit=1) -> redelivered!
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(3),
                incoming_window: 100,
                next_outgoing_id: 5,
                outgoing_window: 100,
                handle: Some(10),
                delivery_count: Some(3),
                link_credit: Some(1),
                ..Default::default()
            }),
        )
        .await;
    let (_, tr3_redel, msg3_redel) = client.recv_complete_transfer().await;
    assert_eq!(
        msg3_redel.body_bytes().unwrap().as_ref(),
        b"msg-3-release-mod"
    );
    assert_eq!(
        msg3_redel.header.as_ref().and_then(|h| h.first_acquirer),
        Some(false)
    );
    assert!(
        msg3_redel
            .header
            .as_ref()
            .and_then(|h| h.delivery_count)
            .unwrap_or(0)
            >= 1
    );

    // Settle with Modified(undeliverable_here=true) -> basic_nack(requeue=false) -> DLX!
    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: tr3_redel.delivery_id.unwrap(),
                last: None,
                settled: true,
                state: Some(DeliveryState::Modified {
                    delivery_failed: Some(true),
                    undeliverable_here: Some(true),
                    message_annotations: None,
                }),
                batchable: false,
            }),
        )
        .await;

    // Detach -> End -> Close
    for handle in [0u32, 1, 2, 10] {
        client
            .send_perf(
                0,
                &Performative::Detach(Detach {
                    handle,
                    closed: true,
                    error: None,
                }),
            )
            .await;
        let (_, dp, _) = client.recv_perf().await;
        assert!(matches!(dp, Performative::Detach(d) if d.handle == handle && d.closed));
    }

    client
        .send_perf(0, &Performative::End(End::default()))
        .await;
    let (_, ep, _) = client.recv_perf().await;
    assert!(matches!(ep, Performative::End(_)));

    client
        .send_perf(0, &Performative::Close(Close::default()))
        .await;
    let (_, cp, _) = client.recv_perf().await;
    assert!(matches!(cp, Performative::Close(_)));

    // Verify DLQ received both rejected and modified(undeliverable_here=true) messages
    assert_eq!(
        broker.get_queue_stats("/", "dlq.q").unwrap().messages_ready,
        2
    );
    assert_eq!(
        broker
            .get_queue_stats("/", "amqp10.q")
            .unwrap()
            .messages_ready,
        0
    );

    let _ = shutdown_tx.send(true);
    let _ = server_handle.await;
}

// =========================================================================
// Test 3: Cross-Protocol Proof (AMQP 1.0 <-> RabbitMqBroker::basic_get/publish)
// =========================================================================

#[tokio::test]
async fn live_tcp_cross_protocol_amqp10_and_broker_interop() {
    let dir = tempdir().unwrap();
    let (addr, broker, _storage, shutdown_tx, server_handle) = start_test_broker(dir.path()).await;

    let mut client =
        TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", Some("vhost:/"), None).await;
    client
        .send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 1000,
                outgoing_window: 1000,
                handle_max: Some(64),
            }),
        )
        .await;
    let _ = client.recv_perf().await;

    // Direction A: AMQP 1.0 publishes to /queues/shared.q (auto-created!) -> consumed via broker.basic_get
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "cross-snd".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/shared.q".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let _ = client.recv_perf().await; // Attach
    let _ = client.recv_perf().await; // Flow

    let out_msg = Amqp10Message {
        header: Some(MessageHeader {
            durable: Some(true),
            priority: Some(6),
            ..Default::default()
        }),
        properties: Some(MessageProperties {
            message_id: Some(Value::String("amqp10-to-rmq".into())),
            correlation_id: Some(Value::String("corr-1".into())),
            content_type: Some("application/json".into()),
            ..Default::default()
        }),
        application_properties: Some(vec![("source".into(), Value::String("amqp10".into()))]),
        body: MessageBody::Data(vec![Bytes::from_static(br#"{"from":"amqp10"}"#)]),
        ..Default::default()
    };
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(0),
                delivery_tag: Some(Bytes::from_static(b"x1")),
                message_format: Some(0),
                settled: Some(false),
                ..Default::default()
            },
            &out_msg.encode().unwrap(),
        )
        .await;
    let (_, disp, _) = client.recv_perf().await;
    assert!(matches!(
        disp,
        Performative::Disposition(d) if d.state == Some(DeliveryState::Accepted)
    ));

    // Register a classic broker channel to call basic_get / basic_publish directly
    let rmq_conn = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 55555,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 0,
    });
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    broker.open_channel(rmq_conn, 1, ev_tx).unwrap();

    let got = broker
        .basic_get(rmq_conn, 1, "shared.q", true)
        .await
        .unwrap()
        .expect("message published over AMQP 1.0 must be readable via RabbitMqBroker::basic_get");
    assert_eq!(got.body.as_ref(), br#"{"from":"amqp10"}"#);
    assert_eq!(got.properties.message_id.as_deref(), Some("amqp10-to-rmq"));
    assert_eq!(got.properties.correlation_id.as_deref(), Some("corr-1"));
    assert_eq!(
        got.properties.content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(got.properties.delivery_mode, Some(2));
    assert_eq!(got.properties.priority, Some(6));
    assert_eq!(
        got.properties
            .headers
            .as_ref()
            .and_then(|h| h.get("source"))
            .and_then(FieldValue::as_str),
        Some("amqp10")
    );

    // Direction B: Publish via RabbitMqBroker::basic_publish -> consume via AMQP 1.0 Receiver
    let mut headers = FieldTable::new();
    headers.insert("origin".into(), FieldValue::LongString("amqp091-core".into()));
    broker
        .basic_publish(
            rmq_conn,
            1,
            PublishRequest {
                exchange: String::new(),
                routing_key: "shared.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    content_type: Some("application/octet-stream".into()),
                    message_id: Some("rmq-to-amqp10".into()),
                    delivery_mode: Some(2),
                    priority: Some(3),
                    headers: Some(headers),
                    ..Default::default()
                },
                body: Bytes::from_static(b"hello-from-broker-core"),
            },
        )
        .await
        .unwrap();

    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "cross-rcv".into(),
                handle: 1,
                role: true,
                source: Some(Source {
                    address: Some("shared.q".into()), // bare queue address!
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
    let (_, ra, _) = client.recv_perf().await;
    assert!(matches!(ra, Performative::Attach(a) if !a.role && a.handle == 1));

    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 1,
                outgoing_window: 100,
                handle: Some(1),
                delivery_count: Some(0),
                link_credit: Some(1),
                ..Default::default()
            }),
        )
        .await;

    let (_, tr, received) = client.recv_complete_transfer().await;
    assert_eq!(received.body_bytes().unwrap().as_ref(), b"hello-from-broker-core");
    assert_eq!(
        received.properties.as_ref().and_then(|p| p.message_id.clone()),
        Some(Value::String("rmq-to-amqp10".into()))
    );
    assert_eq!(
        received
            .properties
            .as_ref()
            .and_then(|p| p.content_type.as_deref()),
        Some("application/octet-stream")
    );
    let app_props = received.application_properties.as_ref().unwrap();
    assert!(
        app_props
            .iter()
            .any(|(k, v)| k == "origin" && v == &Value::String("amqp091-core".into()))
    );

    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: tr.delivery_id.unwrap(),
                last: None,
                settled: true,
                state: Some(DeliveryState::Accepted),
                batchable: false,
            }),
        )
        .await;
    client
        .send_perf(0, &Performative::Close(Close::default()))
        .await;
    let _ = client.recv_perf().await;

    broker.close_connection(rmq_conn);
    assert_eq!(
        broker.get_queue_stats("/", "shared.q").unwrap().messages_ready,
        0
    );

    let _ = shutdown_tx.send(true);
    let _ = server_handle.await;
}

// =========================================================================
// Test 4: Multi-Frame Transfer Reassembly & Fragmentation, VHost Isolation,
//         SASL Auth Failure, SASL ANONYMOUS, and Unacked Requeue on Close
// =========================================================================

#[tokio::test]
async fn live_tcp_multiframe_transfer_vhost_sasl_and_requeue_on_close() {
    let dir = tempdir().unwrap();
    let (addr, broker, _storage, shutdown_tx, server_handle) = start_test_broker(dir.path()).await;

    // 1) SASL PLAIN wrong password -> SaslOutcome(Auth = 1)
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        s.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut s, 65_536).await.unwrap().unwrap(); // SaslMechanisms
        let bad_init = SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from_static(b"\0guest\0wrongpass")),
            hostname: None,
        };
        write_frame(
            &mut s,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: bad_init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let out = read_frame(&mut s, 65_536).await.unwrap().unwrap();
        assert_eq!(
            SaslPerformative::decode(&out.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Auth,
                additional_data: None,
            }
        );
    }

    // 2) SASL ANONYMOUS login is rejected (authentication required)
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        s.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut s, 65_536).await.unwrap().unwrap();
        let anon_init = SaslPerformative::Init {
            mechanism: "ANONYMOUS".into(),
            initial_response: None,
            hostname: None,
        };
        write_frame(
            &mut s,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: anon_init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let out = read_frame(&mut s, 65_536).await.unwrap().unwrap();
        assert_eq!(
            SaslPerformative::decode(&out.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Auth,
                additional_data: None,
            }
        );
    }

    // 3) Create custom vhost "tenant1" + grant guest full permissions
    broker
        .put_vhost(VHostMeta {
            name: "tenant1".into(),
            description: "Tenant 1".into(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "guest".into(),
            vhost: "tenant1".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    // Connect to vhost:tenant1 with small max_frame_size = 512 to exercise outbound fragmentation!
    let mut client = TestAmqp10Client::connect_sasl_plain(
        addr,
        "guest",
        "guest",
        Some("vhost:tenant1"),
        Some(512),
    )
    .await;

    client
        .send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 1000,
                outgoing_window: 1000,
                handle_max: Some(64),
            }),
        )
        .await;
    let _ = client.recv_perf().await;

    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "frag-snd".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/big.q".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let _ = client.recv_perf().await; // Attach
    let _ = client.recv_perf().await; // Flow

    // Build a 1500-byte message and send it across 3 inbound multi-frame Transfers (`more=true`)!
    let big_body: Vec<u8> = (0..1500).map(|i| (i % 251) as u8).collect();
    let big_msg = Amqp10Message {
        properties: Some(MessageProperties {
            message_id: Some(Value::String("big-1".into())),
            ..Default::default()
        }),
        body: MessageBody::Data(vec![Bytes::from(big_body.clone())]),
        ..Default::default()
    };
    let encoded = big_msg.encode().unwrap();
    let c1 = &encoded[..400];
    let c2 = &encoded[400..800];
    let c3 = &encoded[800..];

    client
        .send_transfer(
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(0),
                delivery_tag: Some(Bytes::from_static(b"big")),
                message_format: Some(0),
                settled: Some(false),
                more: true,
                ..Default::default()
            },
            c1,
        )
        .await;
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 0,
                more: true,
                ..Default::default()
            },
            c2,
        )
        .await;
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 0,
                more: false,
                ..Default::default()
            },
            c3,
        )
        .await;

    let (_, disp, _) = client.recv_perf().await;
    assert!(matches!(
        disp,
        Performative::Disposition(d) if d.first == 0 && d.state == Some(DeliveryState::Accepted)
    ));

    // Verify queue was created strictly in vhost "tenant1" (not "/")
    assert!(broker.get_queue_stats("/", "big.q").is_none());
    assert_eq!(
        broker
            .get_queue_stats("tenant1", "big.q")
            .unwrap()
            .messages_ready,
        1
    );

    // Receive the 1500-byte message over max_frame_size=512 -> MUST arrive fragmented (more=true)!
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "frag-rcv".into(),
                handle: 1,
                role: true,
                source: Some(Source {
                    address: Some("/queues/big.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
    let _ = client.recv_perf().await;

    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 3,
                outgoing_window: 100,
                handle: Some(1),
                delivery_count: Some(0),
                link_credit: Some(1),
                ..Default::default()
            }),
        )
        .await;

    // Verify first frame has `more == true` and respects 512-byte max_frame_size!
    let (_, first_tr, received_msg) = client.recv_complete_transfer().await;
    assert!(first_tr.more, "outbound 1500B payload must be fragmented at max_frame_size=512");
    assert_eq!(received_msg.body_bytes().unwrap().as_ref(), big_body.as_slice());

    // Close WITHOUT settling -> broker MUST requeue the unacked message!
    client
        .send_perf(0, &Performative::Close(Close::default()))
        .await;
    let (_, cp, _) = client.recv_perf().await;
    assert!(matches!(cp, Performative::Close(_)));

    let stats = broker.get_queue_stats("tenant1", "big.q").unwrap();
    assert_eq!(stats.messages_ready, 1);
    assert_eq!(stats.messages_unacknowledged, 0);

    let _ = shutdown_tx.send(true);
    let _ = server_handle.await;
}

// =========================================================================
// Test 5: Direct `handle_amqp10_stream` Multiplexing, Heartbeat, Anonymous
//         Relay, Attach/Publish Errors, Range Two-Phase Disposition & Drain
// =========================================================================

#[tokio::test]
async fn live_tcp_multiplexed_stream_anonymous_relay_drain_errors_and_range_disposition() {
    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.heartbeat_secs = 0;
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Simulate shared port-5672 multiplexer reading the first 8 bytes and dispatching to handle_amqp10_stream.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let mux_task = tokio::spawn(async move {
        let (mut stream, peer) = listener.accept().await.unwrap();
        let mut first8 = [0u8; 8];
        stream.read_exact(&mut first8).await.unwrap();
        assert!(is_amqp10_header(&first8));
        rustmq_proto_amqp10::handle_amqp10_stream(stream, first8, peer, None, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    // Connect via SASL PLAIN on the multiplexed AMQP 1.0 stream handler
    let mut raw = TcpStream::connect(addr).await.unwrap();
    raw.set_nodelay(true).unwrap();
    raw.write_all(&AMQP10_SASL_HEADER).await.unwrap();
    let mut hdr = [0u8; 8];
    raw.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr, AMQP10_SASL_HEADER);
    let _mechs = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
    let init = SaslPerformative::Init {
        mechanism: "PLAIN".into(),
        initial_response: Some(Bytes::from_static(b"\0guest\0guest")),
        hostname: None,
    };
    write_frame(
        &mut raw,
        &Amqp10Frame {
            frame_type: FRAME_TYPE_SASL,
            channel: 0,
            body: init.encode().unwrap(),
        },
    )
    .await
    .unwrap();
    let out = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
    assert_eq!(
        SaslPerformative::decode(&out.body).unwrap(),
        SaslPerformative::Outcome {
            code: SaslCode::Ok,
            additional_data: None,
        }
    );
    raw.write_all(&AMQP10_HEADER).await.unwrap();
    raw.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr, AMQP10_HEADER);

    let mut client = TestAmqp10Client {
        stream: raw,
        max_frame_size: 131_072,
    };

    // Send an empty heartbeat frame before Open (must be tolerated)
    write_frame(&mut client.stream, &Amqp10Frame::heartbeat())
        .await
        .unwrap();

    client
        .send_perf(
            0,
            &Performative::Open(Open {
                container_id: "mux-client".into(),
                hostname: Some("localhost".into()), // non-vhost hostname => defaults to "/"
                ..Default::default()
            }),
        )
        .await;
    let (_, op, _) = client.recv_perf().await;
    assert!(matches!(op, Performative::Open(_)));

    client
        .send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 100,
                outgoing_window: 100,
                handle_max: Some(32),
            }),
        )
        .await;
    let _ = client.recv_perf().await;

    // 1) Attach to non-existent exchange -> Attach(target=None) + Detach(error=amqp:not-found)
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "bad-ex".into(),
                handle: 99,
                role: false,
                target: Some(Target {
                    address: Some("/exchanges/no.such.exchange/k".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let (_, a_refuse, _) = client.recv_perf().await;
    assert!(matches!(a_refuse, Performative::Attach(a) if a.target.is_none()));
    let (_, d_refuse, _) = client.recv_perf().await;
    assert!(matches!(
        d_refuse,
        Performative::Detach(d)
            if d.closed
                && d.error
                    .as_ref()
                    .is_some_and(|e| e.condition == rustmq_proto_amqp10::error_condition::NOT_FOUND)
    ));

    // 2) Anonymous relay sender (target.address = None -> routes by Properties.to)
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "anon-relay".into(),
                handle: 0,
                role: false,
                target: Some(Target::default()),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let _ = client.recv_perf().await; // Attach
    let _ = client.recv_perf().await; // Flow

    for (id, body) in [(0u32, b"anon-1".as_slice()), (1u32, b"anon-2".as_slice())] {
        let msg = Amqp10Message {
            properties: Some(MessageProperties {
                to: Some("/queues/anon.q".into()),
                ..Default::default()
            }),
            body: MessageBody::Data(vec![Bytes::copy_from_slice(body)]),
            ..Default::default()
        };
        client
            .send_transfer(
                0,
                &Transfer {
                    handle: 0,
                    delivery_id: Some(id),
                    delivery_tag: Some(Bytes::from(vec![id as u8])),
                    message_format: Some(0),
                    settled: Some(false),
                    ..Default::default()
                },
                &msg.encode().unwrap(),
            )
            .await;
        let (_, disp, _) = client.recv_perf().await;
        assert!(matches!(
            disp,
            Performative::Disposition(d) if d.first == id && d.state == Some(DeliveryState::Accepted)
        ));
    }

    // Publish via anonymous relay to missing exchange -> Disposition(Rejected)
    let bad_msg = Amqp10Message {
        properties: Some(MessageProperties {
            to: Some("/exchanges/missing.ex/rk".into()),
            ..Default::default()
        }),
        body: MessageBody::Data(vec![Bytes::from_static(b"nope")]),
        ..Default::default()
    };
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(2),
                delivery_tag: Some(Bytes::from_static(b"bad")),
                message_format: Some(0),
                settled: Some(false),
                ..Default::default()
            },
            &bad_msg.encode().unwrap(),
        )
        .await;
    let (_, bad_disp, _) = client.recv_perf().await;
    assert!(matches!(
        bad_disp,
        Performative::Disposition(d)
            if d.first == 2 && matches!(d.state, Some(DeliveryState::Rejected { .. }))
    ));

    // 3) Receive both messages from anon.q, settle with range Disposition (settled=false -> two-phase!)
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "anon-rcv".into(),
                handle: 1,
                role: true,
                source: Some(Source {
                    address: Some("/queues/anon.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
    let _ = client.recv_perf().await;

    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 3,
                outgoing_window: 100,
                handle: Some(1),
                delivery_count: Some(0),
                link_credit: Some(2),
                ..Default::default()
            }),
        )
        .await;

    let (_, tr_a, m_a) = client.recv_complete_transfer().await;
    let (_, tr_b, m_b) = client.recv_complete_transfer().await;
    assert_eq!(m_a.body_bytes().unwrap().as_ref(), b"anon-1");
    assert_eq!(m_b.body_bytes().unwrap().as_ref(), b"anon-2");

    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: tr_a.delivery_id.unwrap(),
                last: Some(tr_b.delivery_id.unwrap()),
                settled: false,
                state: Some(DeliveryState::Accepted),
                batchable: false,
            }),
        )
        .await;
    // Server completes two-phase settlement with Disposition(role=false, settled=true) for each delivery
    let (_, s1, _) = client.recv_perf().await;
    let (_, s2, _) = client.recv_perf().await;
    assert!(matches!(
        s1,
        Performative::Disposition(d) if !d.role && d.settled && d.first == tr_a.delivery_id.unwrap()
    ));
    assert!(matches!(
        s2,
        Performative::Disposition(d) if !d.role && d.settled && d.first == tr_b.delivery_id.unwrap()
    ));

    // 4) Flow(drain=true) on empty queue -> advances delivery_count and resets link_credit to 0
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(2),
                incoming_window: 100,
                next_outgoing_id: 3,
                outgoing_window: 100,
                handle: Some(1),
                delivery_count: Some(2),
                link_credit: Some(5),
                drain: true,
                ..Default::default()
            }),
        )
        .await;
    let (_, drain_flow, _) = client.recv_perf().await;
    match drain_flow {
        Performative::Flow(f) => {
            assert_eq!(f.handle, Some(1));
            assert_eq!(f.delivery_count, Some(7));
            assert_eq!(f.link_credit, Some(0));
            assert!(f.drain);
        }
        other => panic!("expected drain Flow reply, got {other:?}"),
    }

    // Close cleanly
    client
        .send_perf(0, &Performative::Close(Close::default()))
        .await;
    let (_, cp, _) = client.recv_perf().await;
    assert!(matches!(cp, Performative::Close(_)));

    let _ = shutdown_tx.send(true);
    let _ = mux_task.await;
    assert_eq!(
        broker.get_queue_stats("/", "anon.q").unwrap().messages_ready,
        0
    );
    assert_eq!(
        broker
            .get_queue_stats("/", "anon.q")
            .unwrap()
            .messages_unacknowledged,
        0
    );
}

#[tokio::test]
async fn unauthenticated_amqp10_header_and_sasl_anonymous_are_rejected() {
    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, server_task) = start_test_broker(dir.path()).await;

    // 1) Bare AMQP 1.0 header without SASL must be rejected with AMQP10_SASL_HEADER per ISO 19464 §5.3.1.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&AMQP10_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        s.read_exact(&mut hdr).await.unwrap();
        assert_eq!(
            hdr, AMQP10_SASL_HEADER,
            "server must reply with AMQP10_SASL_HEADER when rejecting unauthenticated bare AMQP 1.0 header"
        );
        let mut eof = [0u8; 1];
        assert_eq!(s.read(&mut eof).await.unwrap(), 0);
    }

    // 2) SASL ANONYMOUS must NOT be advertised and must be rejected with SaslCode::Auth.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        s.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr, AMQP10_SASL_HEADER);
        let mechs_frame = read_frame(&mut s, 65_536).await.unwrap().unwrap();
        match SaslPerformative::decode(&mechs_frame.body).unwrap() {
            SaslPerformative::Mechanisms { mechanisms } => {
                assert!(
                    !mechanisms.contains(&"ANONYMOUS".to_owned()),
                    "AMQP 1.0 must not advertise ANONYMOUS: {mechanisms:?}"
                );
            }
            other => panic!("expected SaslMechanisms, got {other:?}"),
        }

        let anon_init = SaslPerformative::Init {
            mechanism: "ANONYMOUS".into(),
            initial_response: None,
            hostname: None,
        };
        write_frame(
            &mut s,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: anon_init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let out = read_frame(&mut s, 65_536).await.unwrap().unwrap();
        assert_eq!(
            SaslPerformative::decode(&out.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Auth,
                additional_data: None,
            }
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp10_state_machine_delivery_ids_interleaved_transfers_flow_disposition_overflow_timestamps_and_handle_reuse()
{
    use rustmq_proto_amqp10::{
        error_condition, field_value_to_value, value_to_field_value,
    };

    // 1) Timestamp unit conversion: AMQP 1.0 uses ms while AMQP 0-9-1 FieldValue uses seconds.
    assert_eq!(
        value_to_field_value(&Value::Timestamp(1_700_000_000_000)),
        FieldValue::Timestamp(1_700_000_000)
    );
    assert_eq!(
        field_value_to_value(&FieldValue::Timestamp(1_700_000_000)),
        Value::Timestamp(1_700_000_000_000)
    );

    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, server_task) = start_test_broker(dir.path()).await;

    // Prepare queues: multi.q, inter.a, inter.b, and overflow.q (x-max-length=1, reject-publish)
    for q in ["multi.q", "inter.a", "inter.b"] {
        broker
            .declare_queue(None, Some("guest"), "/", q, QueueDeclareOptions::default())
            .unwrap();
    }
    let mut ov_args = FieldTable::new();
    ov_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    ov_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "overflow.q",
            QueueDeclareOptions {
                arguments: ov_args,
                ..Default::default()
            },
        )
        .unwrap();

    // Seed two messages into multi.q: one 2000-byte payload (multi-frame at 512B) + one small payload.
    let big_body = Bytes::from(vec![b'X'; 2000]);
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "multi.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: big_body.clone(),
            },
        )
        .await
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "multi.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"second-small"),
            },
        )
        .await
        .unwrap();

    let mut client =
        TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", None, Some(512)).await;

    // Begin session with incoming_window = 0 so outgoing link must wait for session Flow!
    client
        .send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 0,
                outgoing_window: 100,
                handle_max: Some(64),
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Begin(_)));

    // Attach receiver handle 0 to /queues/multi.q
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "multi-rcv".into(),
                handle: 0,
                role: true,
                source: Some(Source {
                    address: Some("/queues/multi.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Attach(_)));

    // Grant link credit = 2 while keeping session incoming_window = 0 (must buffer, not send).
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 0,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: Some(0),
                delivery_count: Some(0),
                link_credit: Some(2),
                ..Default::default()
            }),
        )
        .await;

    // 2) Send session-level Flow (handle=None) opening incoming_window -> MUST wake paused link!
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 20,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: None,
                ..Default::default()
            }),
        )
        .await;

    let (_, tr1, msg1) = tokio::time::timeout(
        Duration::from_secs(3),
        client.recv_complete_transfer(),
    )
    .await
    .expect("session-level Flow must wake paused outgoing link");
    let (_, tr2, msg2) = tokio::time::timeout(
        Duration::from_secs(3),
        client.recv_complete_transfer(),
    )
    .await
    .expect("second delivery should follow");
    assert_eq!(msg1.body_bytes().unwrap(), big_body);
    assert_eq!(msg2.body_bytes().unwrap().as_ref(), b"second-small");
    // Multi-frame delivery 0 must advance delivery_id by 1 (not by frame count!).
    assert_eq!(tr1.delivery_id, Some(0));
    assert_eq!(
        tr2.delivery_id,
        Some(1),
        "delivery_id must increment by 1 per delivery even after multi-frame transfer"
    );

    // 3) Non-settling state-less Disposition(state=None, settled=false) must NOT drop deliveries!
    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: 0,
                last: Some(1),
                settled: false,
                state: None,
                batchable: false,
            }),
        )
        .await;
    // Sync with a Flow echo so server has definitely processed the Disposition above.
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(20),
                incoming_window: 20,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: None,
                echo: true,
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    assert_eq!(
        broker
            .get_queue_stats("/", "multi.q")
            .unwrap()
            .messages_unacknowledged,
        2,
        "non-settling state-less Disposition must not remove outgoing deliveries"
    );

    // Now actually Accept deliveries 0..=1.
    client
        .send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: 0,
                last: Some(1),
                settled: true,
                state: Some(DeliveryState::Accepted),
                batchable: false,
            }),
        )
        .await;
    client
        .send_perf(
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(20),
                incoming_window: 20,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: None,
                echo: true,
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    assert_eq!(
        broker
            .get_queue_stats("/", "multi.q")
            .unwrap()
            .messages_unacknowledged,
        0,
        "subsequent Accepted Disposition must settle both deliveries"
    );

    // 4) Interleaved multi-frame Transfers on two links (handle 10 and handle 11) in the same session.
    for (h, name, q) in [(10u32, "snd-a", "/queues/inter.a"), (11u32, "snd-b", "/queues/inter.b")] {
        client
            .send_perf(
                0,
                &Performative::Attach(Attach {
                    name: name.into(),
                    handle: h,
                    role: false,
                    target: Some(Target {
                        address: Some(q.into()),
                        ..Default::default()
                    }),
                    initial_delivery_count: Some(0),
                    ..Default::default()
                }),
            )
            .await;
        assert!(matches!(client.recv_perf().await.1, Performative::Attach(_)));
        assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    }
    let payload_a = Amqp10Message {
        body: MessageBody::Data(vec![Bytes::from_static(b"interleaved-alpha-payload")]),
        ..Default::default()
    }
    .encode()
    .unwrap();
    let payload_b = Amqp10Message {
        body: MessageBody::Data(vec![Bytes::from_static(b"interleaved-beta-payload")]),
        ..Default::default()
    }
    .encode()
    .unwrap();
    let mid_a = payload_a.len() / 2;
    let mid_b = payload_b.len() / 2;
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 10,
                delivery_id: Some(0),
                delivery_tag: Some(Bytes::from_static(b"a")),
                message_format: Some(0),
                settled: Some(false),
                more: true,
                ..Default::default()
            },
            &payload_a[..mid_a],
        )
        .await;
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 11,
                delivery_id: Some(1),
                delivery_tag: Some(Bytes::from_static(b"b")),
                message_format: Some(0),
                settled: Some(false),
                more: true,
                ..Default::default()
            },
            &payload_b[..mid_b],
        )
        .await;
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 10,
                more: false,
                ..Default::default()
            },
            &payload_a[mid_a..],
        )
        .await;
    let (_, da, _) = client.recv_perf().await;
    assert!(
        matches!(da, Performative::Disposition(ref d) if d.first == 0 && matches!(d.state, Some(DeliveryState::Accepted))),
        "interleaved transfer A must be Accepted, got {da:?}"
    );
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 11,
                more: false,
                ..Default::default()
            },
            &payload_b[mid_b..],
        )
        .await;
    let (_, db, _) = client.recv_perf().await;
    assert!(
        matches!(db, Performative::Disposition(ref d) if d.first == 1 && matches!(d.state, Some(DeliveryState::Accepted))),
        "interleaved transfer B must be Accepted, got {db:?}"
    );
    assert_eq!(broker.get_queue_stats("/", "inter.a").unwrap().messages_ready, 1);
    assert_eq!(broker.get_queue_stats("/", "inter.b").unwrap().messages_ready, 1);

    // 5) Overflow reject-publish must return DeliveryState::Rejected(RESOURCE_LIMIT_EXCEEDED).
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-ov".into(),
                handle: 12,
                role: false,
                target: Some(Target {
                    address: Some("/queues/overflow.q".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Attach(_)));
    assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    let ov_bytes = Amqp10Message {
        body: MessageBody::Data(vec![Bytes::from_static(b"ov-msg")]),
        ..Default::default()
    }
    .encode()
    .unwrap();
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 12,
                delivery_id: Some(2),
                delivery_tag: Some(Bytes::from_static(b"ov1")),
                message_format: Some(0),
                settled: Some(false),
                more: false,
                ..Default::default()
            },
            &ov_bytes,
        )
        .await;
    let (_, ov_d1, _) = client.recv_perf().await;
    assert!(matches!(
        ov_d1,
        Performative::Disposition(d) if d.first == 2 && matches!(d.state, Some(DeliveryState::Accepted))
    ));
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 12,
                delivery_id: Some(3),
                delivery_tag: Some(Bytes::from_static(b"ov2")),
                message_format: Some(0),
                settled: Some(false),
                more: false,
                ..Default::default()
            },
            &ov_bytes,
        )
        .await;
    let (_, ov_d2, _) = client.recv_perf().await;
    assert!(
        matches!(
            ov_d2,
            Performative::Disposition(ref d)
                if d.first == 3
                    && matches!(
                        d.state,
                        Some(DeliveryState::Rejected { error: Some(ref e) })
                            if e.condition == error_condition::RESOURCE_LIMIT_EXCEEDED
                    )
        ),
        "reject-publish overflow must return Rejected(RESOURCE_LIMIT_EXCEEDED), got {ov_d2:?}"
    );

    // 6) Reusing active remote handle 10 must end the session with amqp:session:handle-in-use.
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "dup-handle".into(),
                handle: 10,
                role: false,
                target: Some(Target {
                    address: Some("/queues/inter.a".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let (_, dup_resp, _) = client.recv_perf().await;
    assert!(
        matches!(
            dup_resp,
            Performative::End(End { error: Some(ref e) })
                if e.condition == "amqp:session:handle-in-use"
        ),
        "duplicate remote handle must trigger session End(handle-in-use), got {dup_resp:?}"
    );

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp10_rejects_unattached_transfer_and_streams_multiframe_across_small_window() {
    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, server_task) = start_test_broker(dir.path()).await;

    // 1) Transfer with more=true on an unattached handle must be rejected immediately (not buffered).
    {
        let mut c = TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", None, Some(512)).await;
        c.send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 10,
                outgoing_window: 10,
                handle_max: Some(64),
            }),
        )
        .await;
        assert!(matches!(c.recv_perf().await.1, Performative::Begin(_)));

        // Send Transfer(more=true) on handle 999 which was NEVER attached.
        c.send_transfer(
            0,
            &Transfer {
                handle: 999,
                delivery_id: Some(0),
                delivery_tag: Some(Bytes::from_static(b"bad")),
                more: true,
                ..Default::default()
            },
            b"fake-payload-bytes",
        )
        .await;
        // Connection must close (EOF or Close performative), NOT keep alive buffering unattached handles.
        let mut buf = [0u8; 64];
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match c.stream.read(&mut buf).await {
                    Ok(0) | Err(_) => return true,
                    Ok(_) => continue,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(closed, "Transfer on unattached handle must terminate connection instead of buffering");
    }

    // 2) Multi-frame message needing >= 5 frames at max_frame_size=512 delivered across tiny incoming_window=2!
    broker
        .declare_queue(None, Some("guest"), "/", "smallwin.q", QueueDeclareOptions::default())
        .unwrap();
    let big_payload = Bytes::from(vec![b'Z'; 2200]);
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "smallwin.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: big_payload.clone(),
            },
        )
        .await
        .unwrap();

    let mut c = TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", None, Some(512)).await;
    c.send_perf(
        0,
        &Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 0,
            incoming_window: 2,
            outgoing_window: 10,
            handle_max: Some(64),
        }),
    )
    .await;
    assert!(matches!(c.recv_perf().await.1, Performative::Begin(_)));
    c.send_perf(
        0,
        &Performative::Attach(Attach {
            name: "smallwin-rcv".into(),
            handle: 0,
            role: true,
            source: Some(Source {
                address: Some("/queues/smallwin.q".into()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(c.recv_perf().await.1, Performative::Attach(_)));

    // Grant credit=1 with incoming_window=2 -> server sends first 2 frames (more=true), pauses,
    // and resumes remaining frames as client sends Flow replenishing incoming_window!
    c.send_perf(
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 2,
            next_outgoing_id: 0,
            outgoing_window: 10,
            handle: Some(0),
            delivery_count: Some(0),
            link_credit: Some(1),
            ..Default::default()
        }),
    )
    .await;

    let mut reassembled = BytesMut::new();
    let mut frames_received = 0u32;
    loop {
        let (_, perf, payload) = tokio::time::timeout(Duration::from_secs(2), c.recv_perf())
            .await
            .expect("multi-frame delivery must make progress across small incoming_window");
        let Performative::Transfer(tr) = perf else {
            panic!("expected Transfer frame, got {perf:?}");
        };
        reassembled.extend_from_slice(&payload);
        frames_received += 1;
        if !tr.more {
            break;
        }
        // Replenish incoming_window by 2 after every 2 frames received.
        if frames_received.is_multiple_of(2) {
            c.send_perf(
                0,
                &Performative::Flow(Flow {
                    next_incoming_id: Some(frames_received),
                    incoming_window: 2,
                    next_outgoing_id: 0,
                    outgoing_window: 10,
                    handle: None,
                    ..Default::default()
                }),
            )
            .await;
        }
    }
    assert!(
        frames_received >= 5,
        "expected >= 5 frames at max_frame_size=512, got {frames_received}"
    );
    let decoded = Amqp10Message::decode(&reassembled).unwrap();
    assert_eq!(decoded.body_bytes().unwrap(), big_payload);

    // 3) Settling via Disposition while remote_incoming_window == 0 must NOT creep broker prefetch.
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "disp-window.q",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    for i in 0..15u32 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "disp-window.q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("m-{i}")),
                },
            )
            .await
            .unwrap();
    }

    let mut d = TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", None, None).await;
    d.send_perf(
        0,
        &Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 0,
            incoming_window: 2,
            outgoing_window: 10,
            handle_max: Some(64),
        }),
    )
    .await;
    assert!(matches!(d.recv_perf().await.1, Performative::Begin(_)));
    d.send_perf(
        0,
        &Performative::Attach(Attach {
            name: "disp-win-rcv".into(),
            handle: 0,
            role: true,
            source: Some(Source {
                address: Some("/queues/disp-window.q".into()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(d.recv_perf().await.1, Performative::Attach(_)));
    d.send_perf(
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 2,
            next_outgoing_id: 0,
            outgoing_window: 10,
            handle: Some(0),
            delivery_count: Some(0),
            link_credit: Some(5),
            ..Default::default()
        }),
    )
    .await;

    // Receive the 2 messages permitted by incoming_window=2; server buffers up to remaining credit (3).
    let mut del_ids = Vec::new();
    for _ in 0..2 {
        let (_, perf, _) = tokio::time::timeout(Duration::from_secs(2), d.recv_perf())
            .await
            .expect("expected initial windowed Transfer");
        let Performative::Transfer(tr) = perf else {
            panic!("expected Transfer, got {perf:?}");
        };
        del_ids.push(tr.delivery_id.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Settle both deliveries WITHOUT sending Flow to reopen incoming_window.
    for id in del_ids {
        d.send_perf(
            0,
            &Performative::Disposition(Disposition {
                role: true,
                first: id,
                last: None,
                settled: true,
                state: Some(DeliveryState::Accepted),
                batchable: false,
            }),
        )
        .await;
    }
    tokio::time::sleep(Duration::from_millis(120)).await;

    let stats = broker.get_queue_stats("/", "disp-window.q").unwrap();
    assert!(
        stats.messages_unacknowledged <= 3,
        "Disposition with remote_incoming_window==0 must not creep broker prefetch beyond buffered credit (unacked={}, ready={})",
        stats.messages_unacknowledged,
        stats.messages_ready
    );
    assert!(
        stats.messages_ready >= 10,
        "at least 10 of 15 messages must remain ready in queue (ready={}, unacked={})",
        stats.messages_ready,
        stats.messages_unacknowledged
    );

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp10_sasl_external_supports_peer_cert_and_rejects_mismatched_authzid() {
    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.heartbeat_secs = 0;
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    let cert_fp = "x509:sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    broker
        .put_user(cert_fp, Some("unused-secret"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(rustmq_core_rmq::PermissionMeta {
            user: cert_fp.into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Spawn 2 sequential multiplexed accepts carrying peer_cert_id.
    let srv = tokio::spawn({
        let b = Arc::clone(&broker);
        let rx = shutdown_rx.clone();
        let fp = cert_fp.to_owned();
        async move {
            for _ in 0..2 {
                let (mut s, peer) = listener.accept().await.unwrap();
                let mut first8 = [0u8; 8];
                s.read_exact(&mut first8).await.unwrap();
                let _ = rustmq_proto_amqp10::handle_amqp10_stream(
                    s,
                    first8,
                    peer,
                    Some(fp.clone()),
                    Arc::clone(&b),
                    rx.clone(),
                )
                .await;
            }
        }
    });

    // 1) Mismatched authzid ("guest") must fail SASL EXTERNAL with SaslCode::Auth.
    {
        let mut raw = TcpStream::connect(addr).await.unwrap();
        raw.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        raw.read_exact(&mut hdr).await.unwrap();
        let mechs_f = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        match SaslPerformative::decode(&mechs_f.body).unwrap() {
            SaslPerformative::Mechanisms { mechanisms } => {
                assert!(mechanisms.iter().any(|m| m == "EXTERNAL"));
            }
            other => panic!("expected SaslMechanisms, got {other:?}"),
        }
        let init = SaslPerformative::Init {
            mechanism: "EXTERNAL".into(),
            initial_response: Some(Bytes::from_static(b"guest")),
            hostname: None,
        };
        write_frame(
            &mut raw,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let outcome_f = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        assert!(matches!(
            SaslPerformative::decode(&outcome_f.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Auth,
                ..
            }
        ));
    }

    // 2) Matching/empty authzid succeeds with SaslCode::Ok.
    {
        let mut raw = TcpStream::connect(addr).await.unwrap();
        raw.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        raw.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        let init = SaslPerformative::Init {
            mechanism: "EXTERNAL".into(),
            initial_response: Some(Bytes::copy_from_slice(cert_fp.as_bytes())),
            hostname: None,
        };
        write_frame(
            &mut raw,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let outcome_f = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        assert!(matches!(
            SaslPerformative::decode(&outcome_f.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Ok,
                ..
            }
        ));
    }

    let _ = shutdown_tx.send(true);
    let _ = srv.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp10_fixes_timestamp_vhost_priority_deleted_queue_dynamic_detach_drain_and_window() {
    use rustmq_core_rmq::{DeliveredMessage, PermissionMeta, VHostMeta};

    // 1) Extreme BasicProperties.timestamp must clamp to i64::MAX instead of wrapping negative.
    let extreme = DeliveredMessage {
        consumer_tag: "c".into(),
        delivery_tag: 1,
        redelivered: false,
        exchange: String::new(),
        routing_key: "q".into(),
        properties: BasicProperties {
            timestamp: Some(u64::MAX),
            ..Default::default()
        },
        body: Bytes::from_static(b"hi"),
        queue_name: "q".into(),
        message_id: 1,
    };
    let amqp_msg = Amqp10Message::from_delivered(&extreme);
    assert_eq!(
        amqp_msg.properties.as_ref().unwrap().creation_time,
        Some(i64::MAX),
        "extreme timestamp must clamp to i64::MAX without wrapping negative"
    );

    let dir = tempdir().unwrap();
    let (addr, broker, storage, shutdown_tx, handle) = start_test_broker(dir.path()).await;

    // 2) SaslInit hostname="vhost:team-x" must not be shadowed by non-vhost Open.hostname="broker.local".
    broker
        .put_vhost(VHostMeta {
            name: "team-x".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "guest".into(),
            vhost: "team-x".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    {
        let mut raw = TcpStream::connect(addr).await.unwrap();
        raw.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        let mut hdr = [0u8; 8];
        raw.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        let init = SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from_static(b"\0guest\0guest")),
            hostname: Some("vhost:team-x".into()),
        };
        write_frame(
            &mut raw,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let _ = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        raw.write_all(&AMQP10_HEADER).await.unwrap();
        raw.read_exact(&mut hdr).await.unwrap();
        let open = Open {
            container_id: "vhost-priority-client".into(),
            hostname: Some("broker.local".into()),
            max_frame_size: Some(65_536),
            channel_max: Some(16),
            idle_time_out: None,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
        };
        write_frame(
            &mut raw,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_AMQP,
                channel: 0,
                body: Performative::Open(open).encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let _open_reply = read_frame(&mut raw, 131_072).await.unwrap().unwrap();
        let conns = broker.list_connections();
        assert!(
            conns.iter().any(|c| c.vhost == "team-x"),
            "SaslInit vhost:team-x must take precedence over non-vhost Open.hostname, got {conns:?}"
        );
    }

    // 3) Publish to a deleted /queues/{q} must return Rejected(NOT_FOUND), not Accepted.
    let mut client = TestAmqp10Client::connect_sasl_plain(addr, "guest", "guest", None, None).await;
    client
        .send_perf(
            0,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 100,
                outgoing_window: 100,
                handle_max: Some(64),
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Begin(_)));
    broker
        .declare_queue(None, Some("guest"), "/", "vanish.q", QueueDeclareOptions::default())
        .unwrap();
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-vanish".into(),
                handle: 1,
                role: false,
                target: Some(Target {
                    address: Some("/queues/vanish.q".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Attach(_)));
    assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    broker
        .delete_queue(None, Some("guest"), "/", "vanish.q", false, false, false)
        .unwrap();
    let msg_bytes = Amqp10Message {
        body: MessageBody::Data(vec![Bytes::from_static(b"lost?")]),
        ..Default::default()
    }
    .encode()
    .unwrap();
    client
        .send_transfer(
            0,
            &Transfer {
                handle: 1,
                delivery_id: Some(0),
                delivery_tag: Some(Bytes::from_static(b"v0")),
                message_format: Some(0),
                settled: Some(false),
                more: false,
                ..Default::default()
            },
            &msg_bytes,
        )
        .await;
    let (_, disp, _) = client.recv_perf().await;
    assert!(
        matches!(
            disp,
            Performative::Disposition(ref d)
                if matches!(d.state, Some(DeliveryState::Rejected { .. }))
        ),
        "publish to deleted queue must be Rejected, got {disp:?}"
    );

    // 4) Dynamic target queue must be deleted upon Detach(closed=true).
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-dyn".into(),
                handle: 2,
                role: false,
                target: Some(Target {
                    dynamic: true,
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    let dyn_q = match client.recv_perf().await.1 {
        Performative::Attach(a) => a
            .target
            .and_then(|t| t.address)
            .and_then(|s| s.strip_prefix("/queues/").map(ToOwned::to_owned))
            .expect("dynamic target address"),
        other => panic!("expected Attach, got {other:?}"),
    };
    assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    assert!(broker.get_queue_stats("/", &dyn_q).is_some());
    client
        .send_perf(
            0,
            &Performative::Detach(Detach {
                handle: 2,
                closed: true,
                error: None,
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Detach(_)));
    assert!(
        broker.get_queue_stats("/", &dyn_q).is_none(),
        "dynamic target queue {dyn_q} must be deleted on Detach(closed=true)"
    );

    // 5) Persisted drain=true completes after session window opens and buffered message finishes.
    broker
        .declare_queue(None, Some("guest"), "/", "drain.persist.q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            rustmq_core_rmq::PublishRequest {
                exchange: String::new(),
                routing_key: "drain.persist.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"one-item"),
            },
        )
        .await
        .unwrap();
    // Open session 1 with incoming_window = 0 so server cannot deliver until window opens.
    client
        .send_perf(
            1,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 0,
                outgoing_window: 100,
                handle_max: Some(64),
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Begin(_)));
    client
        .send_perf(
            1,
            &Performative::Attach(Attach {
                name: "rcv-drain".into(),
                handle: 0,
                role: true,
                source: Some(Source {
                    address: Some("/queues/drain.persist.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Attach(_)));
    // Send Flow with drain=true and credit=5 while incoming_window is still 0.
    client
        .send_perf(
            1,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 0,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: Some(0),
                delivery_count: Some(0),
                link_credit: Some(5),
                available: None,
                drain: true,
                echo: false,
            }),
        )
        .await;
    // Server may reply intermediate Flow; now open session incoming_window (without resending drain=true!).
    client
        .send_perf(
            1,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 10,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: None,
                delivery_count: None,
                link_credit: None,
                available: None,
                drain: false,
                echo: false,
            }),
        )
        .await;
    // Expect the 1 Transfer followed by completing drain Flow(link_credit=0, delivery_count=5, drain=true).
    let mut saw_transfer = false;
    let mut saw_drain_done = false;
    for _ in 0..5 {
        let (_, perf, _) = tokio::time::timeout(Duration::from_secs(2), client.recv_perf())
            .await
            .expect("timed out waiting for persisted drain completion");
        match perf {
            Performative::Transfer(_) => saw_transfer = true,
            Performative::Flow(f) if f.drain && f.link_credit == Some(0) && f.delivery_count == Some(5) => {
                saw_drain_done = true;
                break;
            }
            _ => {}
        }
    }
    assert!(saw_transfer, "expected queued message to be delivered");
    assert!(saw_drain_done, "expected persisted drain Flow(credit=0, dc=5, drain=true)");

    // 6) Session incoming_window must be replenished during multi-frame (more=true) transfers.
    broker
        .declare_queue(None, Some("guest"), "/", "win.q", QueueDeclareOptions::default())
        .unwrap();
    client
        .send_perf(
            0,
            &Performative::Attach(Attach {
                name: "snd-win".into(),
                handle: 3,
                role: false,
                target: Some(Target {
                    address: Some("/queues/win.q".into()),
                    ..Default::default()
                }),
                initial_delivery_count: Some(0),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(client.recv_perf().await.1, Performative::Attach(_)));
    assert!(matches!(client.recv_perf().await.1, Performative::Flow(_)));
    // Send 33,000 empty continuation frames (more=true) on handle 3 (> DEFAULT_SESSION_WINDOW / 2).
    let mut batch = BytesMut::new();
    for i in 0..33_000u32 {
        let tf = Transfer {
            handle: 3,
            delivery_id: if i == 0 { Some(1) } else { None },
            delivery_tag: if i == 0 {
                Some(Bytes::from_static(b"mf"))
            } else {
                None
            },
            message_format: if i == 0 { Some(0) } else { None },
            settled: if i == 0 { Some(true) } else { None },
            more: true,
            ..Default::default()
        };
        let frame = Amqp10Frame {
            frame_type: FRAME_TYPE_AMQP,
            channel: 0,
            body: Performative::Transfer(tf).encode().unwrap(),
        };
        batch.extend_from_slice(&frame.to_bytes().unwrap());
        if batch.len() >= 64 * 1024 {
            client.stream.write_all(&batch).await.unwrap();
            batch.clear();
        }
    }
    if !batch.is_empty() {
        client.stream.write_all(&batch).await.unwrap();
    }
    client.stream.flush().await.unwrap();
    // Server must emit a session Flow advancing next_incoming_id BEFORE the multi-frame transfer ends!
    let (_, win_flow, _) = tokio::time::timeout(Duration::from_secs(3), client.recv_perf())
        .await
        .expect("server must replenish session incoming_window during multi-frame more=true transfer");
    assert!(
        matches!(win_flow, Performative::Flow(ref f) if f.incoming_window > 0 && f.next_incoming_id.is_some()),
        "expected session Flow replenishment during more=true transfer, got {win_flow:?}"
    );

    drop(client);
    let _ = shutdown_tx.send(true);
    let _ = handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
