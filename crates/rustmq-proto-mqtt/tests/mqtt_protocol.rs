use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions, FieldTable,
    PermissionMeta, PublishRequest, QueueDeclareOptions, RabbitMqBroker, VHostMeta,
};
use rustmq_proto_mqtt::{
    ConnAckPacket, ConnectPacket, DisconnectPacket, LastWill, MQTT_EXCHANGE, MqttPacket,
    MqttProperties, ProtocolVersion, PubAckLike, PublishPacket, QoS, SubAckPacket,
    SubscribeFilter, SubscribePacket, UnsubAckPacket, UnsubscribePacket, connack_v3,
    encode_packet_to_bytes, mqtt_queue_name, read_packet_buffered, reason_v5, start_mqtt_server,
    write_packet,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn test_config(dir: &Path) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();
    cfg
}

struct TestMqttEnv {
    _dir: tempfile::TempDir,
    _storage: Arc<StorageHub>,
    broker: Arc<RabbitMqBroker>,
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<()>,
}

impl TestMqttEnv {
    async fn start() -> Self {
        let dir = tempdir().unwrap();
        let cfg = test_config(dir.path());
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let broker_ref = Arc::clone(&broker);
        let server_task = tokio::spawn(async move {
            let _ = start_mqtt_server(listener, broker_ref, shutdown_rx).await;
        });

        Self {
            _dir: dir,
            _storage: storage,
            broker,
            addr,
            shutdown_tx,
            server_task,
        }
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = timeout(IO_TIMEOUT, self.server_task).await;
        let _ = self.broker.shutdown().await;
    }
}

struct MqttTestClient {
    stream: TcpStream,
    buf: BytesMut,
    version: ProtocolVersion,
}

impl MqttTestClient {
    async fn connect(addr: SocketAddr, connect: ConnectPacket) -> (Self, ConnAckPacket) {
        let version = connect.version;
        let mut client = Self {
            stream: TcpStream::connect(addr).await.unwrap(),
            buf: BytesMut::with_capacity(4096),
            version,
        };
        client.send(&MqttPacket::Connect(Box::new(connect))).await;
        let ack = match client.recv().await {
            MqttPacket::ConnAck(a) => a,
            other => panic!("expected CONNACK, got {other:?}"),
        };
        (client, ack)
    }

    async fn send(&mut self, packet: &MqttPacket) {
        timeout(
            IO_TIMEOUT,
            write_packet(&mut self.stream, packet, self.version),
        )
        .await
        .expect("write timed out")
        .expect("write failed");
    }

    async fn recv(&mut self) -> MqttPacket {
        timeout(
            IO_TIMEOUT,
            read_packet_buffered(&mut self.stream, &mut self.buf, self.version),
        )
        .await
        .expect("read timed out")
        .expect("read failed")
        .expect("unexpected EOF")
    }

    async fn try_recv_within(&mut self, wait: Duration) -> Option<MqttPacket> {
        match timeout(
            wait,
            read_packet_buffered(&mut self.stream, &mut self.buf, self.version),
        )
        .await
        {
            Ok(Ok(pkt)) => pkt,
            Ok(Err(e)) => panic!("unexpected decode error: {e}"),
            Err(_) => None,
        }
    }
}

fn connect_pkt(version: ProtocolVersion, client_id: &str, clean_session: bool) -> ConnectPacket {
    ConnectPacket {
        version,
        clean_session,
        keep_alive: 60,
        client_id: client_id.into(),
        will: None,
        username: Some("guest".into()),
        password: Some(Bytes::from_static(b"guest")),
        properties: MqttProperties::default(),
    }
}

#[tokio::test]
async fn mqtt_311_live_tcp_full_qos0_qos1_qos2_ping_unsub_disconnect() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V311;

    let (mut sub_client, ack) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "sub-v311", true)).await;
    assert!(!ack.session_present);
    assert_eq!(ack.code, connack_v3::ACCEPTED);

    let (mut pub_client, ack) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "pub-v311", true)).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);

    // SUBSCRIBE to sensors/+/temp (QoS 1) and alerts/# (QoS 2)
    sub_client
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("sensors/+/temp", QoS::AtLeastOnce),
                SubscribeFilter::simple("alerts/#", QoS::ExactlyOnce),
            ],
        }))
        .await;
    assert_eq!(
        sub_client.recv().await,
        MqttPacket::SubAck(SubAckPacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            return_codes: vec![1, 2],
        })
    );

    // 1) QoS 0 publish -> delivered at QoS 0 (min(0, 1) == 0) and auto-acked in broker.
    pub_client
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "sensors/room1/temp".into(),
            packet_id: None,
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"21.5"),
        }))
        .await;

    let delivered0 = match sub_client.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected QoS 0 PUBLISH, got {other:?}"),
    };
    assert_eq!(delivered0.topic, "sensors/room1/temp");
    assert_eq!(delivered0.qos, QoS::AtMostOnce);
    assert_eq!(delivered0.packet_id, None);
    assert_eq!(delivered0.payload, Bytes::from_static(b"21.5"));

    // 2) QoS 1 publish -> PUBACK on publisher + QoS 1 delivery on subscriber -> subscriber PUBACK -> broker acked.
    pub_client
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "sensors/room2/temp".into(),
            packet_id: Some(10),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"24.0"),
        }))
        .await;
    assert_eq!(
        pub_client.recv().await,
        MqttPacket::PubAck(PubAckLike::success(10))
    );

    let delivered1 = match sub_client.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected QoS 1 PUBLISH, got {other:?}"),
    };
    assert_eq!(delivered1.topic, "sensors/room2/temp");
    assert_eq!(delivered1.qos, QoS::AtLeastOnce);
    let sub_pid1 = delivered1.packet_id.expect("QoS 1 requires packet_id");
    assert_eq!(delivered1.payload, Bytes::from_static(b"24.0"));
    sub_client
        .send(&MqttPacket::PubAck(PubAckLike::success(sub_pid1)))
        .await;

    // 3) QoS 2 publish with duplicate retransmission -> PUBREC -> PUBREL -> PUBCOMP (deduplicated!)
    //    Subscriber completes full 4-way QoS 2 handshake (PUBLISH -> PUBREC -> PUBREL -> PUBCOMP).
    let qos2_pkt = PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: "alerts/cpu/high".into(),
        packet_id: Some(20),
        properties: MqttProperties::default(),
        payload: Bytes::from_static(b"99%"),
    };
    pub_client
        .send(&MqttPacket::Publish(qos2_pkt.clone()))
        .await;
    assert_eq!(
        pub_client.recv().await,
        MqttPacket::PubRec(PubAckLike::success(20))
    );

    // Retransmit duplicate PUBLISH with dup=true before PUBREL: must NOT double-publish!
    let mut dup_pkt = qos2_pkt;
    dup_pkt.dup = true;
    pub_client.send(&MqttPacket::Publish(dup_pkt)).await;
    assert_eq!(
        pub_client.recv().await,
        MqttPacket::PubRec(PubAckLike::success(20))
    );

    // Verify subscriber has NOT received anything before PUBREL!
    assert!(
        sub_client
            .try_recv_within(Duration::from_millis(80))
            .await
            .is_none()
    );

    // Now send PUBREL -> server publishes ONCE and replies PUBCOMP.
    pub_client
        .send(&MqttPacket::PubRel(PubAckLike::success(20)))
        .await;
    assert_eq!(
        pub_client.recv().await,
        MqttPacket::PubComp(PubAckLike::success(20))
    );

    // Subscriber receives QoS 2 PUBLISH and runs full 4-way handshake.
    let delivered2 = match sub_client.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected QoS 2 PUBLISH, got {other:?}"),
    };
    assert_eq!(delivered2.topic, "alerts/cpu/high");
    assert_eq!(delivered2.qos, QoS::ExactlyOnce);
    let sub_pid2 = delivered2.packet_id.expect("QoS 2 requires packet_id");
    assert_eq!(delivered2.payload, Bytes::from_static(b"99%"));

    sub_client
        .send(&MqttPacket::PubRec(PubAckLike::success(sub_pid2)))
        .await;
    assert_eq!(
        sub_client.recv().await,
        MqttPacket::PubRel(PubAckLike::success(sub_pid2))
    );
    sub_client
        .send(&MqttPacket::PubComp(PubAckLike::success(sub_pid2)))
        .await;

    // Ensure no duplicate delivery occurred!
    assert!(
        sub_client
            .try_recv_within(Duration::from_millis(100))
            .await
            .is_none()
    );

    // 4) PINGREQ -> PINGRESP
    sub_client.send(&MqttPacket::PingReq).await;
    assert_eq!(sub_client.recv().await, MqttPacket::PingResp);

    // Check broker queue stats: all messages acked!
    let qname = mqtt_queue_name("sub-v311", 1);
    let stats = env.broker.get_queue_stats("/", &qname).unwrap();
    assert_eq!(stats.messages_ready, 0);
    assert_eq!(stats.messages_unacknowledged, 0);

    // 5) UNSUBSCRIBE -> UNSUBACK, subsequent publish is NOT delivered
    sub_client
        .send(&MqttPacket::Unsubscribe(UnsubscribePacket {
            packet_id: 30,
            properties: MqttProperties::default(),
            filters: vec!["alerts/#".into()],
        }))
        .await;
    assert_eq!(
        sub_client.recv().await,
        MqttPacket::UnsubAck(UnsubAckPacket {
            packet_id: 30,
            properties: MqttProperties::default(),
            reason_codes: Vec::new(),
        })
    );

    pub_client
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "alerts/disk".into(),
            packet_id: None,
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"full"),
        }))
        .await;
    assert!(
        sub_client
            .try_recv_within(Duration::from_millis(100))
            .await
            .is_none()
    );

    // 6) Graceful DISCONNECT deletes clean_session queue
    sub_client
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    pub_client
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(sub_client);
    drop(pub_client);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(env.broker.get_queue_stats("/", &qname).is_none());

    env.shutdown().await;
}

#[tokio::test]
async fn mqtt_50_live_tcp_handshake_properties_and_pubsub_roundtrip() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V5;

    // Verify raw wire bytes of MQTT 5.0 CONNACK include Shared Subscription Available = 0 (0x2A, 0x00).
    let mut raw_stream = TcpStream::connect(env.addr).await.unwrap();
    let mut conn_pkt = connect_pkt(v, "v5-sub", true);
    conn_pkt.properties.receive_maximum = Some(64);
    conn_pkt
        .properties
        .user_properties
        .push(("sdk".into(), "rustmq-test".into()));
    let conn_bytes = encode_packet_to_bytes(&MqttPacket::Connect(Box::new(conn_pkt)), v).unwrap();
    raw_stream.write_all(&conn_bytes).await.unwrap();
    raw_stream.flush().await.unwrap();

    let mut connack_raw = [0u8; 10];
    timeout(IO_TIMEOUT, raw_stream.read_exact(&mut connack_raw))
        .await
        .unwrap()
        .unwrap();
    // MQTT 5.0 CONNACK: Receive Maximum = 1024 (0x21, 0x04, 0x00) + Shared Subscription Available = 0 (0x2A, 0x00).
    assert_eq!(
        connack_raw,
        [0x20, 0x08, 0x00, 0x00, 0x05, 0x21, 0x04, 0x00, 0x2A, 0x00]
    );

    let mut sub_client = MqttTestClient {
        stream: raw_stream,
        buf: BytesMut::with_capacity(4096),
        version: v,
    };

    // Test MQTT 5.0 AssignedClientIdentifier when client sends empty client_id.
    let (mut pub_client, pub_ack) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "", true)).await;
    assert_eq!(pub_ack.code, reason_v5::SUCCESS);
    assert!(
        pub_ack
            .properties
            .assigned_client_identifier
            .as_deref()
            .is_some_and(|s| s.starts_with("mqtt-client-"))
    );

    // Subscribe with MQTT 5.0 Subscription Identifier = 77
    sub_client
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties {
                subscription_identifiers: vec![77],
                ..Default::default()
            },
            filters: vec![SubscribeFilter {
                topic_filter: "telemetry/+/metrics".into(),
                qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: true,
                retain_handling: 0,
            }],
        }))
        .await;
    assert_eq!(
        sub_client.recv().await,
        MqttPacket::SubAck(SubAckPacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            return_codes: vec![1],
        })
    );

    // Publish with MQTT 5.0 properties
    let mut pub_props = MqttProperties {
        payload_format_indicator: Some(1),
        content_type: Some("application/json".into()),
        response_topic: Some("telemetry/reply".into()),
        correlation_data: Some(Bytes::from_static(b"req-501")),
        ..Default::default()
    };
    pub_props
        .user_properties
        .push(("region".into(), "us-east".into()));

    pub_client
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "telemetry/node1/metrics".into(),
            packet_id: Some(5),
            properties: pub_props,
            payload: Bytes::from_static(br#"{"cpu":42}"#),
        }))
        .await;
    assert_eq!(
        pub_client.recv().await,
        MqttPacket::PubAck(PubAckLike::success(5))
    );

    let delivered = match sub_client.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected v5 PUBLISH, got {other:?}"),
    };
    assert_eq!(delivered.topic, "telemetry/node1/metrics");
    assert_eq!(delivered.qos, QoS::AtLeastOnce);
    assert_eq!(delivered.payload, Bytes::from_static(br#"{"cpu":42}"#));
    assert_eq!(delivered.properties.payload_format_indicator, Some(1));
    assert_eq!(
        delivered.properties.content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(
        delivered.properties.response_topic.as_deref(),
        Some("telemetry/reply")
    );
    assert_eq!(
        delivered.properties.correlation_data,
        Some(Bytes::from_static(b"req-501"))
    );
    assert_eq!(delivered.properties.subscription_identifiers, vec![77]);
    assert_eq!(
        delivered.properties.user_properties,
        vec![("region".into(), "us-east".into())]
    );
    sub_client
        .send(&MqttPacket::PubAck(PubAckLike::success(
            delivered.packet_id.unwrap(),
        )))
        .await;

    // MQTT 5.0 UNSUBSCRIBE returns reason codes (0x00 for existing, 0x11 for non-existent)
    sub_client
        .send(&MqttPacket::Unsubscribe(UnsubscribePacket {
            packet_id: 2,
            properties: MqttProperties::default(),
            filters: vec![
                "telemetry/+/metrics".into(),
                "nonexistent/filter".into(),
            ],
        }))
        .await;
    assert_eq!(
        sub_client.recv().await,
        MqttPacket::UnsubAck(UnsubAckPacket {
            packet_id: 2,
            properties: MqttProperties::default(),
            reason_codes: vec![reason_v5::SUCCESS, reason_v5::NO_SUBSCRIPTION_EXISTED],
        })
    );

    sub_client
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    pub_client
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;

    env.shutdown().await;
}

#[tokio::test]
async fn retained_messages_immediate_delivery_and_clear_on_empty_payload() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V311;

    let (mut publisher, _) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "ret-pub", true)).await;

    // Publish two retained messages
    publisher
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "home/living/temp".into(),
            packet_id: Some(1),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"23.4"),
        }))
        .await;
    assert_eq!(
        publisher.recv().await,
        MqttPacket::PubAck(PubAckLike::success(1))
    );

    publisher
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: true,
            topic: "home/kitchen/status".into(),
            packet_id: None,
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"ok"),
        }))
        .await;

    // Ensure QoS 0 retained publish is processed before subscriber connects
    publisher.send(&MqttPacket::PingReq).await;
    assert_eq!(publisher.recv().await, MqttPacket::PingResp);

    // Late subscriber connects and subscribes to home/+/temp -> immediately receives retained message!
    let (mut sub1, _) = MqttTestClient::connect(env.addr, connect_pkt(v, "ret-sub1", true)).await;
    sub1.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 1,
        properties: MqttProperties::default(),
        filters: vec![SubscribeFilter::simple("home/+/temp", QoS::AtLeastOnce)],
    }))
    .await;
    assert_eq!(
        sub1.recv().await,
        MqttPacket::SubAck(SubAckPacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            return_codes: vec![1],
        })
    );

    let retained = match sub1.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected retained PUBLISH, got {other:?}"),
    };
    assert!(retained.retain);
    assert_eq!(retained.topic, "home/living/temp");
    assert_eq!(retained.qos, QoS::AtLeastOnce);
    assert_eq!(retained.payload, Bytes::from_static(b"23.4"));
    sub1.send(&MqttPacket::PubAck(PubAckLike::success(
        retained.packet_id.unwrap(),
    )))
    .await;

    // Clear home/living/temp with an empty retained payload
    publisher
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "home/living/temp".into(),
            packet_id: Some(2),
            properties: MqttProperties::default(),
            payload: Bytes::new(),
        }))
        .await;
    assert_eq!(
        publisher.recv().await,
        MqttPacket::PubAck(PubAckLike::success(2))
    );

    // New subscriber to home/# must ONLY receive home/kitchen/status (NOT cleared home/living/temp)
    let (mut sub2, _) = MqttTestClient::connect(env.addr, connect_pkt(v, "ret-sub2", true)).await;
    sub2.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 1,
        properties: MqttProperties::default(),
        filters: vec![SubscribeFilter::simple("home/#", QoS::AtLeastOnce)],
    }))
    .await;
    let _ = sub2.recv().await; // SUBACK

    let only_retained = match sub2.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected kitchen retained PUBLISH, got {other:?}"),
    };
    assert!(only_retained.retain);
    assert_eq!(only_retained.topic, "home/kitchen/status");
    assert_eq!(only_retained.qos, QoS::AtMostOnce); // min(pub=0, sub=1) == 0
    assert_eq!(only_retained.payload, Bytes::from_static(b"ok"));

    assert!(
        sub2.try_recv_within(Duration::from_millis(120))
            .await
            .is_none()
    );

    env.shutdown().await;
}

#[tokio::test]
async fn last_will_published_on_abnormal_drop_and_suppressed_on_graceful_disconnect() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V311;

    let (mut observer, _) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "lwt-observer", true)).await;
    observer
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("devices/+/status", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = observer.recv().await; // SUBACK

    // Client A connects with retained LWT and abruptly drops TCP without sending DISCONNECT!
    let mut crash_conn = connect_pkt(v, "device-crash", true);
    crash_conn.will = Some(LastWill {
        topic: "devices/crash/status".into(),
        payload: Bytes::from_static(b"offline-unexpected"),
        qos: QoS::AtLeastOnce,
        retain: true,
        properties: MqttProperties::default(),
    });
    let (crash_client, ack) = MqttTestClient::connect(env.addr, crash_conn).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);
    drop(crash_client);

    // Observer automatically receives the Will message!
    let will_delivery = match observer.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected LWT PUBLISH, got {other:?}"),
    };
    assert_eq!(will_delivery.topic, "devices/crash/status");
    assert_eq!(will_delivery.payload, Bytes::from_static(b"offline-unexpected"));
    assert_eq!(will_delivery.qos, QoS::AtLeastOnce);
    observer
        .send(&MqttPacket::PubAck(PubAckLike::success(
            will_delivery.packet_id.unwrap(),
        )))
        .await;

    // Verify will_retain=true stored the Will in the retained store for later subscribers!
    let (mut late_sub, _) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "lwt-late", true)).await;
    late_sub
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple(
                "devices/crash/status",
                QoS::AtLeastOnce,
            )],
        }))
        .await;
    let _ = late_sub.recv().await; // SUBACK
    let retained_will = match late_sub.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected retained Will PUBLISH, got {other:?}"),
    };
    assert!(retained_will.retain);
    assert_eq!(retained_will.payload, Bytes::from_static(b"offline-unexpected"));

    // Client B connects with LWT, sends graceful DISCONNECT -> Will MUST be suppressed!
    let mut clean_conn = connect_pkt(v, "device-clean", true);
    clean_conn.will = Some(LastWill {
        topic: "devices/clean/status".into(),
        payload: Bytes::from_static(b"must-not-publish"),
        qos: QoS::AtLeastOnce,
        retain: false,
        properties: MqttProperties::default(),
    });
    let (mut clean_client, ack) = MqttTestClient::connect(env.addr, clean_conn).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);
    clean_client
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(clean_client);

    assert!(
        observer
            .try_recv_within(Duration::from_millis(150))
            .await
            .is_none()
    );

    env.shutdown().await;
}

#[tokio::test]
async fn cross_protocol_mqtt_and_amqp_interop_via_amq_topic() {
    let env = TestMqttEnv::start().await;

    // 1) Set up an AMQP consumer bound to `amq.topic` with routing key `orders.*`
    let amqp_conn_id = env.broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 56720,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (amqp_tx, mut amqp_rx) = mpsc::unbounded_channel();
    env.broker.open_channel(amqp_conn_id, 1, amqp_tx).unwrap();
    env.broker
        .declare_queue(
            Some(amqp_conn_id),
            Some("guest"),
            "/",
            "amqp-orders-q",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    env.broker
        .bind_queue(
            Some(amqp_conn_id),
            Some("guest"),
            "/",
            "amqp-orders-q",
            MQTT_EXCHANGE,
            "orders.*",
            FieldTable::new(),
        )
        .unwrap();
    env.broker
        .basic_consume(
            amqp_conn_id,
            1,
            ConsumeOptions {
                queue: "amqp-orders-q".into(),
                consumer_tag: "amqp-ctag".into(),
                no_local: false,
                no_ack: true,
                exclusive: false,
                arguments: FieldTable::new(),
            },
        )
        .unwrap();

    // 2) MQTT client publishes to `orders/created` -> AMQP consumer receives exact message!
    let (mut mqtt_client, _) = MqttTestClient::connect(
        env.addr,
        connect_pkt(ProtocolVersion::V311, "xproto-mqtt", true),
    )
    .await;

    mqtt_client
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "orders/created".into(),
            packet_id: Some(1),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"order-1001"),
        }))
        .await;
    assert_eq!(
        mqtt_client.recv().await,
        MqttPacket::PubAck(PubAckLike::success(1))
    );

    let (_ch, _gen, amqp_ev) = timeout(IO_TIMEOUT, amqp_rx.recv())
        .await
        .expect("AMQP consumer timed out")
        .expect("AMQP channel closed");
    match amqp_ev {
        ChannelEvent::Deliver(msg) => {
            assert_eq!(msg.exchange, MQTT_EXCHANGE);
            assert_eq!(msg.routing_key, "orders.created");
            assert_eq!(msg.body, Bytes::from_static(b"order-1001"));
        }
        other => panic!("expected AMQP Deliver, got {other:?}"),
    }

    // 3) Reverse direction: AMQP publishes to `amq.topic` with `notifications.billing.email`
    //    -> MQTT client subscribed to `notifications/+/email` receives it!
    mqtt_client
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 2,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple(
                "notifications/+/email",
                QoS::AtLeastOnce,
            )],
        }))
        .await;
    let _ = mqtt_client.recv().await; // SUBACK

    env.broker
        .basic_publish(
            amqp_conn_id,
            1,
            PublishRequest {
                exchange: MQTT_EXCHANGE.into(),
                routing_key: "notifications.billing.email".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"invoice-ready"),
            },
        )
        .await
        .unwrap();

    let delivered = match mqtt_client.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected MQTT PUBLISH from AMQP, got {other:?}"),
    };
    assert_eq!(delivered.topic, "notifications/billing/email");
    assert_eq!(delivered.qos, QoS::AtLeastOnce);
    assert_eq!(delivered.payload, Bytes::from_static(b"invoice-ready"));

    env.broker.close_connection(amqp_conn_id);
    env.shutdown().await;
}

#[tokio::test]
async fn persistent_session_retains_offline_qos1_messages_and_delivers_on_reconnect() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V311;

    // 1) Connect with clean_session = false and subscribe at QoS 1
    let (mut durable, ack) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "durable-01", false)).await;
    assert!(!ack.session_present);
    assert_eq!(ack.code, connack_v3::ACCEPTED);

    durable
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("commands/#", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = durable.recv().await; // SUBACK

    let qname = mqtt_queue_name("durable-01", 1);
    let qstats = env.broker.get_queue_stats("/", &qname).unwrap();
    assert!(qstats.meta.durable);
    assert!(!qstats.meta.auto_delete);

    // 2) Disconnect durable client gracefully
    durable
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(durable);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 3) Another client publishes two QoS 1 messages while durable-01 is offline
    let (mut sender, _) = MqttTestClient::connect(env.addr, connect_pkt(v, "cmd-pub", true)).await;
    for (pid, topic, payload) in [
        (1u16, "commands/reboot", &b"now"[..]),
        (2u16, "commands/sync", &b"full"[..]),
    ] {
        sender
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: topic.into(),
                packet_id: Some(pid),
                properties: MqttProperties::default(),
                payload: Bytes::copy_from_slice(payload),
            }))
            .await;
        assert_eq!(
            sender.recv().await,
            MqttPacket::PubAck(PubAckLike::success(pid))
        );
    }

    let offline_stats = env.broker.get_queue_stats("/", &qname).unwrap();
    assert_eq!(offline_stats.messages_ready, 2);

    // 4) Reconnect with clean_session = false -> session_present = true and receives both queued messages!
    let (mut durable_reconn, ack2) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "durable-01", false)).await;
    assert!(ack2.session_present);
    assert_eq!(ack2.code, connack_v3::ACCEPTED);

    let mut received = Vec::new();
    for _ in 0..2 {
        let p = match durable_reconn.recv().await {
            MqttPacket::Publish(p) => p,
            other => panic!("expected queued PUBLISH, got {other:?}"),
        };
        assert_eq!(p.qos, QoS::AtLeastOnce);
        let pid = p.packet_id.unwrap();
        received.push((p.topic, p.payload));
        durable_reconn
            .send(&MqttPacket::PubAck(PubAckLike::success(pid)))
            .await;
    }
    assert_eq!(
        received,
        vec![
            ("commands/reboot".into(), Bytes::from_static(b"now")),
            ("commands/sync".into(), Bytes::from_static(b"full")),
        ]
    );

    durable_reconn.send(&MqttPacket::PingReq).await;
    assert_eq!(durable_reconn.recv().await, MqttPacket::PingResp);

    let after_stats = env.broker.get_queue_stats("/", &qname).unwrap();
    assert_eq!(after_stats.messages_ready, 0);
    assert_eq!(after_stats.messages_unacknowledged, 0);

    durable_reconn
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(durable_reconn);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 5) Reconnect with clean_session = true -> discards persistent session & deletes queue
    let (mut clean_reconn, ack3) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "durable-01", true)).await;
    assert!(!ack3.session_present);
    assert_eq!(ack3.code, connack_v3::ACCEPTED);
    assert!(env.broker.get_queue_stats("/", &qname).is_none());
    clean_reconn
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;

    env.shutdown().await;
}

#[tokio::test]
async fn vhost_username_auth_and_error_return_codes() {
    let env = TestMqttEnv::start().await;

    // Provision vhost "iot" and user "alice" authorized ONLY on "iot"
    env.broker
        .put_vhost(VHostMeta {
            name: "iot".into(),
            description: "IoT vhost".into(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    env.broker
        .put_user("alice", Some("s3cr3t"), None, Vec::new())
        .unwrap();
    env.broker
        .set_permission(PermissionMeta {
            user: "alice".into(),
            vhost: "iot".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    // 1) Wrong password -> BAD_USERNAME_OR_PASSWORD (v3.1.1: 0x04, v5.0: 0x86)
    let mut bad_pass = connect_pkt(ProtocolVersion::V311, "auth-1", true);
    bad_pass.username = Some("iot:alice".into());
    bad_pass.password = Some(Bytes::from_static(b"wrong"));
    let (_, ack) = MqttTestClient::connect(env.addr, bad_pass).await;
    assert_eq!(ack.code, connack_v3::BAD_USERNAME_OR_PASSWORD);

    let mut bad_pass_v5 = connect_pkt(ProtocolVersion::V5, "auth-2", true);
    bad_pass_v5.username = Some("iot:alice".into());
    bad_pass_v5.password = Some(Bytes::from_static(b"wrong"));
    let (_, ack) = MqttTestClient::connect(env.addr, bad_pass_v5).await;
    assert_eq!(ack.code, reason_v5::BAD_USER_NAME_OR_PASSWORD);

    // 2) Valid user without vhost prefix (defaults to "/") -> NOT_AUTHORIZED (0x05 / 0x87)
    let mut no_vhost_access = connect_pkt(ProtocolVersion::V311, "auth-3", true);
    no_vhost_access.username = Some("alice".into());
    no_vhost_access.password = Some(Bytes::from_static(b"s3cr3t"));
    let (_, ack) = MqttTestClient::connect(env.addr, no_vhost_access).await;
    assert_eq!(ack.code, connack_v3::NOT_AUTHORIZED);

    // 3) Valid "iot:alice" -> ACCEPTED and isolated inside vhost "iot"
    let mut ok_iot = connect_pkt(ProtocolVersion::V311, "iot-sub", true);
    ok_iot.username = Some("iot:alice".into());
    ok_iot.password = Some(Bytes::from_static(b"s3cr3t"));
    let (mut iot_sub, ack) = MqttTestClient::connect(env.addr, ok_iot).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);

    iot_sub
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("factory/line1", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = iot_sub.recv().await; // SUBACK

    // Verify queue was created in vhost "iot" and NOT in "/"
    let qname = mqtt_queue_name("iot-sub", 1);
    assert!(env.broker.get_queue_stats("iot", &qname).is_some());
    assert!(env.broker.get_queue_stats("/", &qname).is_none());

    // 4) Unsupported protocol version (level 6) -> CONNACK 0x84
    let mut raw = TcpStream::connect(env.addr).await.unwrap();
    // CONNECT header: type=1, rem_len=12, "MQTT", level=6, flags=0x02, keep_alive=60, client_id=""
    let bad_proto: &[u8] = &[
        0x10, 0x0C, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x06, 0x02, 0x00, 0x3C, 0x00, 0x00,
    ];
    raw.write_all(bad_proto).await.unwrap();
    raw.flush().await.unwrap();
    let mut resp = [0u8; 5];
    timeout(IO_TIMEOUT, raw.read_exact(&mut resp))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resp,
        [0x20, 0x03, 0x00, reason_v5::UNSUPPORTED_PROTOCOL_VERSION, 0x00]
    );

    env.shutdown().await;
}

#[tokio::test]
async fn keep_alive_watchdog_disconnects_idle_client_and_publishes_will() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V311;

    let (mut observer, _) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "ka-observer", true)).await;
    observer
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("watchdog/status", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = observer.recv().await; // SUBACK

    // Client connects with keep_alive = 1s (watchdog = 1.5s) and Will message, then goes silent.
    let mut idle_conn = connect_pkt(v, "ka-idle", true);
    idle_conn.keep_alive = 1;
    idle_conn.will = Some(LastWill {
        topic: "watchdog/status".into(),
        payload: Bytes::from_static(b"keepalive-expired"),
        qos: QoS::AtLeastOnce,
        retain: false,
        properties: MqttProperties::default(),
    });
    let (mut idle_client, ack) = MqttTestClient::connect(env.addr, idle_conn).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);

    // Observer should receive the Will message shortly after 1.5s!
    let will_pkt = match observer.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected watchdog Will PUBLISH, got {other:?}"),
    };
    assert_eq!(will_pkt.topic, "watchdog/status");
    assert_eq!(will_pkt.payload, Bytes::from_static(b"keepalive-expired"));

    // Idle client should observe clean EOF from the server closing the connection.
    let eof_check = timeout(
        Duration::from_secs(2),
        read_packet_buffered(&mut idle_client.stream, &mut idle_client.buf, v),
    )
    .await
    .expect("idle client did not observe disconnect in time")
    .expect("read error");
    assert!(eof_check.is_none());

    env.shutdown().await;
}

#[tokio::test]
async fn mqtt_unauthorized_retained_publish_and_cross_user_takeover_rejected() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V311;

    env.broker
        .put_user("alice", Some("apw"), None, Vec::new())
        .unwrap();
    env.broker
        .set_permission(PermissionMeta {
            user: "alice".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    env.broker
        .put_user("mallory", Some("mpw"), None, Vec::new())
        .unwrap();
    env.broker
        .set_permission(PermissionMeta {
            user: "mallory".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: "^$".into(),
        })
        .unwrap();

    // Alice connects persistently with client_id = "device-1" and publishes a retained message.
    let mut alice_conn = connect_pkt(v, "device-1", false);
    alice_conn.username = Some("alice".into());
    alice_conn.password = Some(Bytes::from_static(b"apw"));
    let (mut alice, ack) = MqttTestClient::connect(env.addr, alice_conn).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);

    alice
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "sensors/temp".into(),
            packet_id: Some(1),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"21C"),
        }))
        .await;
    assert!(matches!(alice.recv().await, MqttPacket::PubAck(_)));

    // Mallory (no write permission on amq.topic) tries to overwrite the retained message.
    let mut mal_pub = connect_pkt(v, "mallory-pub", true);
    mal_pub.username = Some("mallory".into());
    mal_pub.password = Some(Bytes::from_static(b"mpw"));
    let (mut mal, ack) = MqttTestClient::connect(env.addr, mal_pub).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);
    mal.send(&MqttPacket::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: true,
        topic: "sensors/temp".into(),
        packet_id: None,
        properties: MqttProperties::default(),
        payload: Bytes::from_static(b"HACKED"),
    }))
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // A fresh authorized observer subscribing to "sensors/temp" must still receive "21C", not "HACKED".
    let (mut observer, ack) =
        MqttTestClient::connect(env.addr, connect_pkt(v, "retained-observer", true)).await;
    assert_eq!(ack.code, connack_v3::ACCEPTED);
    observer
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("sensors/temp", QoS::AtMostOnce)],
        }))
        .await;
    assert!(matches!(observer.recv().await, MqttPacket::SubAck(_)));
    match observer.recv().await {
        MqttPacket::Publish(p) => {
            assert_eq!(
                p.payload,
                Bytes::from_static(b"21C"),
                "unauthorized user must not overwrite retained message"
            );
        }
        other => panic!("expected retained PUBLISH, got {other:?}"),
    }

    // Mallory tries to hijack/kick Alice's client_id "device-1" (clean_session=true).
    let mut mal_hijack = connect_pkt(v, "device-1", true);
    mal_hijack.username = Some("mallory".into());
    mal_hijack.password = Some(Bytes::from_static(b"mpw"));
    let (_, hijack_ack) = MqttTestClient::connect(env.addr, mal_hijack).await;
    assert_eq!(
        hijack_ack.code,
        connack_v3::NOT_AUTHORIZED,
        "different user must not be allowed to hijack or wipe another user's client_id"
    );

    // Verify Alice's connection is still alive (PINGREQ -> PINGRESP).
    alice.send(&MqttPacket::PingReq).await;
    assert_eq!(alice.recv().await, MqttPacket::PingResp);

    env.shutdown().await;
}

#[tokio::test]
async fn mqtt_qos2_premature_pubcomp_v5_zero_expiry_resume_shared_sub_and_overlapping_no_local() {
    let env = TestMqttEnv::start().await;
    let v = ProtocolVersion::V5;

    // 1) MQTT 5.0 CONNACK must advertise shared_subscription_available = Some(0),
    //    and subscribing to $share/... must be rejected with 0x9E.
    let (mut c, ack) = MqttTestClient::connect(env.addr, connect_pkt(v, "v5-check", true)).await;
    assert_eq!(ack.code, reason_v5::SUCCESS);
    assert_eq!(
        ack.properties.shared_subscription_available,
        Some(0),
        "MQTT 5.0 CONNACK must explicitly advertise shared_subscription_available=0"
    );
    c.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 1,
        properties: MqttProperties::default(),
        filters: vec![SubscribeFilter {
            topic_filter: "$share/grp/a/b".into(),
            qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match c.recv().await {
        MqttPacket::SubAck(sa) => {
            assert_eq!(sa.return_codes, vec![0x9E]);
        }
        other => panic!("expected SubAck, got {other:?}"),
    }

    // 2) Premature PUBCOMP while in AwaitPubRec must NOT drop QoS 2 delivery tracking.
    c.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 2,
        properties: MqttProperties::default(),
        filters: vec![SubscribeFilter {
            topic_filter: "q2/premature".into(),
            qos: QoS::ExactlyOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(c.recv().await, MqttPacket::SubAck(_)));

    let (mut pub_c, _) = MqttTestClient::connect(env.addr, connect_pkt(v, "v5-pub", true)).await;
    pub_c
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "q2/premature".into(),
            packet_id: Some(10),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"q2-data"),
        }))
        .await;
    assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));

    // Wait for QoS 1/2 publish to reach subscriber; publish QoS 2 for exact QoS 2 outbound flow.
    // Consume the QoS 1 above first.
    match c.recv().await {
        MqttPacket::Publish(p) => {
            c.send(&MqttPacket::PubAck(PubAckLike::success(
                p.packet_id.unwrap(),
            )))
            .await;
        }
        other => panic!("expected Publish, got {other:?}"),
    }

    // Now publish QoS 2 -> subscriber receives QoS 2 PUBLISH.
    pub_c
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "q2/premature".into(),
            packet_id: Some(11),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"q2-exact"),
        }))
        .await;
    assert!(matches!(pub_c.recv().await, MqttPacket::PubRec(_)));
    pub_c
        .send(&MqttPacket::PubRel(PubAckLike::success(11)))
        .await;
    assert!(matches!(pub_c.recv().await, MqttPacket::PubComp(_)));

    let out_pid = match c.recv().await {
        MqttPacket::Publish(p) => {
            assert_eq!(p.qos, QoS::ExactlyOnce);
            p.packet_id.unwrap()
        }
        other => panic!("expected QoS 2 Publish, got {other:?}"),
    };

    // Send premature PUBCOMP before PUBREC -> must be ignored!
    c.send(&MqttPacket::PubComp(PubAckLike::success(out_pid)))
        .await;
    // Now send legitimate PUBREC -> server MUST reply PUBREL(SUCCESS), not PACKET_IDENTIFIER_NOT_FOUND!
    c.send(&MqttPacket::PubRec(PubAckLike::success(out_pid)))
        .await;
    match c.recv().await {
        MqttPacket::PubRel(rel) => {
            assert_eq!(rel.packet_id, out_pid);
            assert_eq!(
                rel.reason_code,
                reason_v5::SUCCESS,
                "premature PUBCOMP must not delete AwaitPubRec entry"
            );
        }
        other => panic!("expected PubRel, got {other:?}"),
    }
    // Complete properly with PUBCOMP.
    c.send(&MqttPacket::PubComp(PubAckLike::success(out_pid)))
        .await;
    c.send(&MqttPacket::PingReq).await;
    assert_eq!(c.recv().await, MqttPacket::PingResp);
    assert_eq!(
        env.broker
            .get_queue_stats("/", &mqtt_queue_name("v5-check", 1))
            .unwrap()
            .messages_unacknowledged,
        0
    );

    // 3) Overlapping QoS 0 (no_local=false) + QoS 1 (no_local=true): self-publish delivers ONCE.
    c.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 3,
        properties: MqttProperties::default(),
        filters: vec![
            SubscribeFilter {
                topic_filter: "overlap/#".into(),
                qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
            SubscribeFilter {
                topic_filter: "overlap/self".into(),
                qos: QoS::AtLeastOnce,
                no_local: true,
                retain_as_published: false,
                retain_handling: 0,
            },
        ],
    }))
    .await;
    assert!(matches!(c.recv().await, MqttPacket::SubAck(_)));

    c.send(&MqttPacket::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "overlap/self".into(),
        packet_id: Some(20),
        properties: MqttProperties::default(),
        payload: Bytes::from_static(b"once-only"),
    }))
    .await;
    let mut got_puback = false;
    let mut got_publishes = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
    while tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match c.try_recv_within(rem).await {
            Some(MqttPacket::PubAck(a)) if a.packet_id == 20 => got_puback = true,
            Some(MqttPacket::Publish(p)) if p.topic == "overlap/self" => {
                got_publishes += 1;
                if let Some(pid) = p.packet_id {
                    c.send(&MqttPacket::PubAck(PubAckLike::success(pid))).await;
                }
            }
            Some(_) => {}
            None => break,
        }
    }
    assert!(got_puback);
    assert_eq!(
        got_publishes, 1,
        "overlapping QoS 0 (no_local=false) + QoS 1 (no_local=true) must deliver self-publish exactly once"
    );

    // 4) MQTT 5.0 clean_start=false with session_expiry_interval=Some(0) reuses durable qos1 queue
    //    and deletes it on disconnect.
    let mut c1_pkt = connect_pkt(v, "v5-zero-exp", true);
    c1_pkt.properties.session_expiry_interval = Some(60);
    let (mut z1, z1_ack) = MqttTestClient::connect(env.addr, c1_pkt).await;
    assert_eq!(z1_ack.code, reason_v5::SUCCESS);
    z1.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 1,
        properties: MqttProperties::default(),
        filters: vec![SubscribeFilter {
            topic_filter: "offline/zero".into(),
            qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(z1.recv().await, MqttPacket::SubAck(_)));
    z1.send(&MqttPacket::Disconnect(DisconnectPacket {
        reason_code: reason_v5::SUCCESS,
        properties: MqttProperties::default(),
    }))
    .await;
    drop(z1);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Publish while v5-zero-exp is offline.
    pub_c
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "offline/zero".into(),
            packet_id: Some(30),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"offline-msg"),
        }))
        .await;
    assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));

    // Reconnect with clean_start=false and session_expiry_interval=Some(0).
    let mut c2_pkt = connect_pkt(v, "v5-zero-exp", false);
    c2_pkt.properties.session_expiry_interval = Some(0);
    let (mut z2, z2_ack) = MqttTestClient::connect(env.addr, c2_pkt).await;
    assert_eq!(z2_ack.code, reason_v5::SUCCESS);
    assert!(z2_ack.session_present, "existing persistent session must be resumed");
    match z2.recv().await {
        MqttPacket::Publish(p) => {
            assert_eq!(p.topic, "offline/zero");
            assert_eq!(p.payload.as_ref(), b"offline-msg");
            if let Some(pid) = p.packet_id {
                z2.send(&MqttPacket::PubAck(PubAckLike::success(pid))).await;
            }
        }
        other => panic!("expected queued offline Publish, got {other:?}"),
    }
    z2.send(&MqttPacket::Disconnect(DisconnectPacket {
        reason_code: reason_v5::SUCCESS,
        properties: MqttProperties::default(),
    }))
    .await;
    drop(z2);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        env.broker
            .get_queue_stats("/", &mqtt_queue_name("v5-zero-exp", 1))
            .is_none(),
        "session_expiry_interval=0 must delete durable qos1 queue on disconnect"
    );

    // 5) Read-only user (configure = ^$) connecting with MQTT 5.0 clean_start=false and
    //    session_expiry_interval=0 must NOT be able to delete a pre-existing durable queue on disconnect!
    let victim_q = mqtt_queue_name("victim-ro", 1);
    env.broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            &victim_q,
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    env.broker
        .put_user("rouser", Some("ropw"), None, Vec::new())
        .unwrap();
    env.broker
        .set_permission(PermissionMeta {
            user: "rouser".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: ".*".into(),
        })
        .unwrap();
    let mut ro_pkt = connect_pkt(v, "victim-ro", false);
    ro_pkt.username = Some("rouser".into());
    ro_pkt.password = Some(Bytes::from_static(b"ropw"));
    ro_pkt.properties.session_expiry_interval = Some(0);
    let (mut ro_c, ro_ack) = MqttTestClient::connect(env.addr, ro_pkt).await;
    assert_eq!(ro_ack.code, reason_v5::SUCCESS);
    ro_c.send(&MqttPacket::Disconnect(DisconnectPacket {
        reason_code: reason_v5::SUCCESS,
        properties: MqttProperties::default(),
    }))
    .await;
    drop(ro_c);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        env.broker.get_queue_stats("/", &victim_q).is_some(),
        "user without Configure permission must NOT delete pre-existing durable queue on MQTT 5.0 disconnect"
    );

    drop(c);
    drop(pub_c);
    env.shutdown().await;
}

#[tokio::test]
async fn mqtt_v5_jwt_session_cleans_up_own_queues_with_configure_scope_on_disconnect() {
    fn b64url(input: &[u8]) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
        for chunk in input.chunks(3) {
            let b0 = chunk[0];
            let b1 = chunk.get(1).copied().unwrap_or(0);
            let b2 = chunk.get(2).copied().unwrap_or(0);
            out.push(TABLE[(b0 >> 2) as usize] as char);
            out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
            if chunk.len() > 1 {
                out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
            }
            if chunk.len() > 2 {
                out.push(TABLE[(b2 & 0x3f) as usize] as char);
            }
        }
        out
    }

    fn test_hs256_jwt(secret: &str, payload_json: &str) -> String {
        let header_b64 = b64url(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload_b64 = b64url(payload_json.as_bytes());
        let input = format!("{header_b64}.{payload_b64}");
        let mut key_block = [0u8; 64];
        if secret.len() > 64 {
            key_block[..32].copy_from_slice(&rustmq_core_rmq::auth::sha256(secret.as_bytes()));
        } else {
            key_block[..secret.len()].copy_from_slice(secret.as_bytes());
        }
        let mut inner = Vec::with_capacity(64 + input.len());
        inner.extend(key_block.iter().map(|b| b ^ 0x36));
        inner.extend_from_slice(input.as_bytes());
        let inner_hash = rustmq_core_rmq::auth::sha256(&inner);
        let mut outer = Vec::with_capacity(64 + 32);
        outer.extend(key_block.iter().map(|b| b ^ 0x5c));
        outer.extend_from_slice(&inner_hash);
        let sig = rustmq_core_rmq::auth::sha256(&outer);
        format!("{input}.{}", b64url(&sig))
    }

    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "mqtt-jwt-secret".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rustmq".into();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let broker_ref = Arc::clone(&broker);
    let server_task = tokio::spawn(async move {
        let _ = start_mqtt_server(listener, broker_ref, shutdown_rx).await;
    });

    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let payload = format!(
        r#"{{"sub":"jwt-mqtt-user","exp":{exp},"scope":"rustmq.configure:*/* rustmq.write:*/* rustmq.read:*/*"}}"#
    );
    let token = test_hs256_jwt("mqtt-jwt-secret", &payload);

    let mut pkt = connect_pkt(ProtocolVersion::V5, "jwt-zero-exp", true);
    pkt.username = Some("jwt-mqtt-user".into());
    pkt.password = Some(Bytes::from(token.clone()));
    pkt.properties.session_expiry_interval = Some(0);
    let (mut client, ack) = MqttTestClient::connect(addr, pkt).await;
    assert_eq!(ack.code, reason_v5::SUCCESS);

    client
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("jwt/test", QoS::AtLeastOnce)],
        }))
        .await;
    assert!(matches!(client.recv().await, MqttPacket::SubAck(_)));
    let q1 = mqtt_queue_name("jwt-zero-exp", 1);
    assert!(broker.get_queue_stats("/", &q1).is_some());

    client
        .send(&MqttPacket::Disconnect(DisconnectPacket {
            reason_code: reason_v5::SUCCESS,
            properties: MqttProperties::default(),
        }))
        .await;
    drop(client);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        broker.get_queue_stats("/", &q1).is_none(),
        "JWT user with Configure scope must still have session_expiry_interval=0 queue cleaned up on disconnect"
    );

    // Fast same-client_id reconnect race: old disconnecting non-persistent session must NOT
    // delete the newly reconnected session's live queue.
    let race_q = mqtt_queue_name("fast-race", 1);
    let mut active_client = None;
    for i in 0..8u16 {
        let mut r_pkt = connect_pkt(ProtocolVersion::V5, "fast-race", true);
        r_pkt.username = Some("jwt-mqtt-user".into());
        r_pkt.password = Some(Bytes::from(token.clone()));
        r_pkt.properties.session_expiry_interval = Some(0);
        let (mut next_c, r_ack) = MqttTestClient::connect(addr, r_pkt).await;
        assert_eq!(r_ack.code, reason_v5::SUCCESS);
        drop(active_client.take());
        next_c
            .send(&MqttPacket::Subscribe(SubscribePacket {
                packet_id: i + 1,
                properties: MqttProperties::default(),
                filters: vec![SubscribeFilter::simple("race/topic", QoS::AtLeastOnce)],
            }))
            .await;
        assert!(matches!(next_c.recv().await, MqttPacket::SubAck(_)));
        active_client = Some(next_c);
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        broker.get_queue_stats("/", &race_q).is_some(),
        "fast reconnect must retain its live qos1 queue without being deleted by prior disconnecting session"
    );
    drop(active_client);

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn mqtt_restart_preserves_session_ownership_enforces_qos2_auth_caps_preauth_and_supports_password_jwt() {
    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "mqtt-sec-jwt-key".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rustmq".into();
    cfg.validate().unwrap();

    // Boot 1: alice establishes a persistent QoS 1 session on client_id "alice-device".
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        for (u, p, read_rx, write_rx) in [
            ("alice", "alicepw", ".*", ".*"),
            ("bob", "bobpw", "^mqtt-subscription-.*", "^$"),
        ] {
            broker.put_user(u, Some(p), None, vec![]).unwrap();
            broker
                .set_permission(rustmq_core_rmq::PermissionMeta {
                    user: u.into(),
                    vhost: "/".into(),
                    configure: ".*".into(),
                    write: write_rx.into(),
                    read: read_rx.into(),
                })
                .unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let b_ref = Arc::clone(&broker);
        let srv = tokio::spawn(async move {
            let _ = start_mqtt_server(listener, b_ref, shutdown_rx).await;
        });

        let mut pkt = connect_pkt(ProtocolVersion::V311, "alice-device", false);
        pkt.username = Some("alice".into());
        pkt.password = Some(Bytes::from_static(b"alicepw"));
        let (mut c, ack) = MqttTestClient::connect(addr, pkt).await;
        assert_eq!(ack.code, connack_v3::ACCEPTED);
        c.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("secrets/vault", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(c.recv().await, MqttPacket::SubAck(_)));
        c.send(&MqttPacket::Disconnect(DisconnectPacket::default()))
            .await;
        drop(c);
        tokio::time::sleep(Duration::from_millis(80)).await;

        let _ = shutdown_tx.send(true);
        let _ = srv.await;
        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Boot 2 (fresh in-memory MqttServerState after restart):
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let srv = tokio::spawn(async move {
        let _ = start_mqtt_server(listener, b_ref, shutdown_rx).await;
    });

    // 1) bob must NOT hijack alice's persisted session after restart!
    let mut bob_hijack = connect_pkt(ProtocolVersion::V311, "alice-device", false);
    bob_hijack.username = Some("bob".into());
    bob_hijack.password = Some(Bytes::from_static(b"bobpw"));
    let (_, bob_ack) = MqttTestClient::connect(addr, bob_hijack).await;
    assert_eq!(
        bob_ack.code,
        connack_v3::NOT_AUTHORIZED,
        "different user must not hijack persisted MQTT session after restart"
    );

    // 2) bob (zero write permission) publishing QoS 2 in MQTT 5.0 must be rejected at PUBREC immediately.
    let mut bob_v5 = connect_pkt(ProtocolVersion::V5, "bob-dev", true);
    bob_v5.username = Some("bob".into());
    bob_v5.password = Some(Bytes::from_static(b"bobpw"));
    let (mut bob_c, ack2) = MqttTestClient::connect(addr, bob_v5).await;
    assert_eq!(ack2.code, reason_v5::SUCCESS);
    bob_c
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "denied/topic".into(),
            packet_id: Some(7),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"unauthorized-qos2"),
        }))
        .await;
    match bob_c.recv().await {
        MqttPacket::PubRec(rec) => {
            assert_eq!(rec.packet_id, 7);
            assert_eq!(
                rec.reason_code,
                reason_v5::NOT_AUTHORIZED,
                "unauthorized QoS 2 publish must be rejected at PUBREC, not buffered until PUBREL"
            );
        }
        other => panic!("expected PubRec(NOT_AUTHORIZED), got {other:?}"),
    }
    drop(bob_c);

    // 3) Oversized (> 64 KiB) pre-auth CONNECT must be rejected by closing connection without CONNACK.
    {
        let mut raw_stream = TcpStream::connect(addr).await.unwrap();
        let mut huge_conn = connect_pkt(ProtocolVersion::V5, "huge-preauth", true);
        huge_conn.username = Some("alice".into());
        huge_conn.password = Some(Bytes::from(vec![b'x'; 40 * 1024]));
        huge_conn.will = Some(rustmq_proto_mqtt::LastWill {
            topic: "will/huge".into(),
            payload: Bytes::from(vec![b'y'; 40 * 1024]),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: MqttProperties::default(),
        });
        let wire = encode_packet_to_bytes(&MqttPacket::Connect(Box::new(huge_conn)), ProtocolVersion::V5).unwrap();
        assert!(wire.len() > 64 * 1024);
        let _ = raw_stream.write_all(&wire).await;
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(2), raw_stream.read(&mut buf))
            .await
            .expect("server must promptly close oversized pre-auth CONNECT")
            .unwrap_or(0);
        assert_eq!(n, 0, "oversized pre-auth CONNECT must close without CONNACK");
    }

    // 4) MQTT 5.0 password-only JWT (omitted username) must authenticate consistently with STOMP/Stream.
    fn b64url(data: &[u8]) -> String {
        const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut out = String::new();
        for chunk in data.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
            let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
            let triple = (b0 << 16) | (b1 << 8) | b2;
            out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
            if chunk.len() > 1 {
                out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
            }
            if chunk.len() > 2 {
                out.push(TABLE[(triple & 0x3f) as usize] as char);
            }
        }
        out
    }
    let exp = (rustmq_common::now_millis() / 1000) + 3600;
    let payload_str = format!(
        r#"{{"sub":"pw-only-jwt","exp":{exp},"scope":"rustmq.configure:*/* rustmq.write:*/* rustmq.read:*/*"}}"#
    );
    let signing_input = format!(
        "{}.{}",
        b64url(br#"{"alg":"HS256","typ":"JWT"}"#),
        b64url(payload_str.as_bytes())
    );
    let mut key_block = [0u8; 64];
    key_block[..b"mqtt-sec-jwt-key".len()].copy_from_slice(b"mqtt-sec-jwt-key");
    let mut inner = Vec::with_capacity(64 + signing_input.len());
    inner.extend(key_block.iter().map(|b| b ^ 0x36));
    inner.extend_from_slice(signing_input.as_bytes());
    let inner_hash = rustmq_core_rmq::auth::sha256(&inner);
    let mut outer = Vec::with_capacity(96);
    outer.extend(key_block.iter().map(|b| b ^ 0x5c));
    outer.extend_from_slice(&inner_hash);
    let jwt_token = format!("{signing_input}.{}", b64url(&rustmq_core_rmq::auth::sha256(&outer)));
    let mut jwt_conn = connect_pkt(ProtocolVersion::V5, "pw-jwt-dev", true);
    jwt_conn.username = None;
    jwt_conn.password = Some(Bytes::from(jwt_token));
    let (_jwt_c, jwt_ack) = MqttTestClient::connect(addr, jwt_conn).await;
    assert_eq!(
        jwt_ack.code,
        reason_v5::SUCCESS,
        "MQTT 5.0 omitted username + JWT password must authenticate"
    );

    let _ = shutdown_tx.send(true);
    let _ = srv.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn mqtt_fixes_dotted_topics_v5_expiry_topic_alias_max_packet_size_and_retained_expiry() {
    let env = TestMqttEnv::start().await;

    // 1) Dotted topic levels (sensors/room.1/temp) must match sensors/+/temp, while sensors/a/b/temp must not.
    {
        let (mut sub, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "dot-sub", true))
                .await;
        sub.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("sensors/+/temp", QoS::AtLeastOnce),
                SubscribeFilter::simple("literal/*/x", QoS::AtMostOnce),
            ],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::SubAck(_)));

        let (mut pub_c, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "dot-pub", true))
                .await;
        // Should NOT match sensors/+/temp (two levels between sensors and temp).
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "sensors/a/b/temp".into(),
                packet_id: None,
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"wrong-depth"),
            }))
            .await;
        // MUST match sensors/+/temp (single level "room.1" containing a literal dot).
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "sensors/room.1/temp".into(),
                packet_id: Some(1),
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"22.5C"),
            }))
            .await;
        assert_eq!(
            pub_c.recv().await,
            MqttPacket::PubAck(PubAckLike::success(1))
        );
        let got = sub.recv().await;
        match got {
            MqttPacket::Publish(p) => {
                assert_eq!(p.topic, "sensors/room.1/temp");
                assert_eq!(p.payload, Bytes::from_static(b"22.5C"));
            }
            other => panic!("expected dotted topic Publish, got {other:?}"),
        }

        // Literal '*' topic must only match literal '*', not arbitrary word.
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "literal/foo/x".into(),
                packet_id: None,
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"nope"),
            }))
            .await;
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "literal/*/x".into(),
                packet_id: None,
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"star-ok"),
            }))
            .await;
        match sub.recv().await {
            MqttPacket::Publish(p) => {
                assert_eq!(p.topic, "literal/*/x");
                assert_eq!(p.payload, Bytes::from_static(b"star-ok"));
            }
            other => panic!("expected literal '*' Publish, got {other:?}"),
        }
    }

    // 2) MQTT 5.0 clean_start=false with omitted session_expiry_interval defaults to 0 (non-persistent),
    //    and DISCONNECT attempting to change 0 -> 60 must be rejected with PROTOCOL_ERROR (0x82).
    {
        let mut c1 = connect_pkt(ProtocolVersion::V5, "v5-zero-exp", false);
        c1.properties.session_expiry_interval = None;
        let (mut cli, ack) = MqttTestClient::connect(env.addr, c1).await;
        assert!(!ack.session_present);
        cli.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("v5exp/t", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(cli.recv().await, MqttPacket::SubAck(_)));

        // Attempt illegal 0 -> 60 upgrade in DISCONNECT!
        cli.send(&MqttPacket::Disconnect(DisconnectPacket {
            reason_code: reason_v5::NORMAL_DISCONNECTION,
            properties: MqttProperties {
                session_expiry_interval: Some(60),
                ..Default::default()
            },
        }))
        .await;
        let disc = cli.recv().await;
        assert!(
            matches!(
                disc,
                MqttPacket::Disconnect(DisconnectPacket {
                    reason_code: reason_v5::PROTOCOL_ERROR,
                    ..
                })
            ),
            "DISCONNECT extending session_expiry 0->60 must elicit PROTOCOL_ERROR, got {disc:?}"
        );
        drop(cli);
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Reconnect: session must NOT have persisted!
        let mut c2 = connect_pkt(ProtocolVersion::V5, "v5-zero-exp", false);
        c2.properties.session_expiry_interval = None;
        let (_cli2, ack2) = MqttTestClient::connect(env.addr, c2).await;
        assert!(
            !ack2.session_present,
            "MQTT 5.0 omitted session_expiry_interval must default to 0 and not persist"
        );
    }

    // 3) Non-zero topic_alias when server advertises topic_alias_maximum=0 must disconnect with 0x94.
    {
        let (mut cli, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "alias-bad", true))
                .await;
        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "a/b".into(),
            packet_id: None,
            properties: MqttProperties {
                topic_alias: Some(1),
                ..Default::default()
            },
            payload: Bytes::from_static(b"hi"),
        }))
        .await;
        let disc = cli.recv().await;
        assert!(
            matches!(
                disc,
                MqttPacket::Disconnect(DisconnectPacket {
                    reason_code: 0x94,
                    ..
                })
            ),
            "non-zero topic_alias must trigger DISCONNECT(TOPIC_ALIAS_INVALID=0x94), got {disc:?}"
        );
    }

    // 4) Client maximum_packet_size must prevent oversized outbound PUBLISH packets.
    {
        let mut c = connect_pkt(ProtocolVersion::V5, "max-pkt-sub", true);
        c.properties.maximum_packet_size = Some(40);
        let (mut sub, _) = MqttTestClient::connect(env.addr, c).await;
        sub.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("sized/t", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::SubAck(_)));

        let (mut pub_c, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "max-pkt-pub", true))
                .await;
        // 100-byte payload exceeds client's 40-byte maximum_packet_size -> must be skipped.
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "sized/t".into(),
                packet_id: Some(1),
                properties: MqttProperties::default(),
                payload: Bytes::from(vec![b'X'; 100]),
            }))
            .await;
        assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));
        // Small 4-byte payload fits within 40 bytes -> must arrive first!
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "sized/t".into(),
                packet_id: Some(2),
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"tiny"),
            }))
            .await;
        assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));

        match sub.recv().await {
            MqttPacket::Publish(p) => {
                assert_eq!(
                    p.payload,
                    Bytes::from_static(b"tiny"),
                    "oversized PUBLISH exceeding client maximum_packet_size must be dropped"
                );
            }
            other => panic!("expected small Publish, got {other:?}"),
        }
    }

    // 5) Retained message expiry: expired retained message must not be delivered to late subscriber.
    {
        let (mut pub_c, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "ret-exp-pub", true))
                .await;
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: true,
                topic: "ret/expiring".into(),
                packet_id: Some(1),
                properties: MqttProperties {
                    message_expiry_interval: Some(1),
                    ..Default::default()
                },
                payload: Bytes::from_static(b"ephemeral"),
            }))
            .await;
        assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));
        tokio::time::sleep(Duration::from_millis(1150)).await;

        let (mut late, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "ret-exp-sub", true))
                .await;
        late.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("ret/expiring", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(late.recv().await, MqttPacket::SubAck(_)));
        // Send a ping so if any retained packet were sent it would arrive before PINGRESP.
        late.send(&MqttPacket::PingReq).await;
        assert_eq!(
            late.recv().await,
            MqttPacket::PingResp,
            "expired retained message must not be delivered"
        );
    }

    env.shutdown().await;
}

#[test]
fn topic_and_codec_v5_all_properties_and_error_paths() {
    use rustmq_proto_mqtt::{
        ConnectDecodeError, MAX_PACKET_REMAINING_LEN, MAX_VARINT, decode_packet, decode_varint,
        encode_packet, encode_varint, mqtt_topic_matches, try_decode_connect, try_decode_packet,
    };

    // topic.rs line 42: invalid filter or invalid topic returns false.
    assert!(!mqtt_topic_matches("bad/#/filter", "bad/a/filter"));
    assert!(!mqtt_topic_matches("#", "bad/+/topic"));

    // ProtocolVersion::label and QoS::from_u8 invalid.
    assert_eq!(ProtocolVersion::V31.label(), "MQTT 3.1");
    assert_eq!(ProtocolVersion::V311.label(), "MQTT 3.1.1");
    assert_eq!(ProtocolVersion::V5.label(), "MQTT 5.0");
    assert!(QoS::from_u8(3).is_err());

    // Roundtrip ALL MQTT 5.0 properties (including previously uncovered property IDs).
    let full_props = MqttProperties {
        payload_format_indicator: Some(1),
        message_expiry_interval: Some(120),
        content_type: Some("application/octet-stream".into()),
        response_topic: Some("reply/topic".into()),
        correlation_data: Some(Bytes::from_static(b"corr-1")),
        subscription_identifiers: vec![1, 42],
        session_expiry_interval: Some(600),
        assigned_client_identifier: Some("assigned-123".into()),
        server_keep_alive: Some(45),
        authentication_method: Some("SCRAM-SHA-256".into()),
        authentication_data: Some(Bytes::from_static(b"nonce")),
        request_problem_information: Some(1),
        will_delay_interval: Some(15),
        request_response_information: Some(1),
        response_information: Some("resp/prefix".into()),
        server_reference: Some("other.broker:1883".into()),
        reason_string: Some("details".into()),
        receive_maximum: Some(32),
        topic_alias_maximum: Some(8),
        topic_alias: Some(2),
        maximum_qos: Some(1),
        retain_available: Some(1),
        user_properties: vec![("k1".into(), "v1".into()), ("k2".into(), "v2".into())],
        maximum_packet_size: Some(65_536),
        wildcard_subscription_available: Some(1),
        subscription_identifier_available: Some(1),
        shared_subscription_available: Some(0),
    };
    let mut prop_buf = BytesMut::new();
    full_props.encode(&mut prop_buf).unwrap();
    let mut cur = &prop_buf[..];
    let decoded_props = MqttProperties::decode(&mut cur).unwrap();
    assert_eq!(decoded_props, full_props);
    assert!(cur.is_empty());

    // Property encode error: subscription_id == 0 or > MAX_VARINT.
    for bad_sub_id in [0u32, MAX_VARINT + 1] {
        let bad = MqttProperties {
            subscription_identifiers: vec![bad_sub_id],
            ..Default::default()
        };
        assert!(bad.encode(&mut BytesMut::new()).is_err());
    }

    // Property decode error paths: truncated length, sub_id=0, receive_max=0, topic_alias=0,
    // max_packet_size=0, unknown property id, truncated u8/u16/u32/utf8/binary.
    let prop_err_cases: &[&[u8]] = &[
        &[10, 0x01, 0x00],                   // declared prop_len 10 > available 2
        &[2, 0x0B, 0x00],                    // subscription_identifier == 0
        &[3, 0x21, 0x00, 0x00],              // receive_maximum == 0
        &[3, 0x23, 0x00, 0x00],              // topic_alias == 0
        &[5, 0x27, 0x00, 0x00, 0x00, 0x00],  // maximum_packet_size == 0
        &[2, 0x7F, 0x00],                    // unknown property id
        &[1, 0x01],                          // truncated u8 inside property
        &[2, 0x13, 0x00],                    // truncated u16 inside server_keep_alive
        &[3, 0x02, 0x00, 0x01],              // truncated u32 inside message_expiry_interval
        &[4, 0x03, 0x00, 0x05, b'a'],        // truncated utf8 string
        &[5, 0x03, 0x00, 0x02, b'a', 0x00],  // utf8 string containing NUL
        &[4, 0x09, 0x00, 0x05, 0xAA],        // truncated binary data
    ];
    for raw in prop_err_cases {
        let mut s = *raw;
        assert!(
            MqttProperties::decode(&mut s).is_err(),
            "expected property decode error for {raw:02X?}"
        );
    }

    // Varint & framing error paths.
    let mut empty: &[u8] = &[];
    assert!(decode_varint(&mut empty).is_err());

    // Incomplete varint -> try_decode_packet returns Ok(None).
    let mut partial_varint = BytesMut::from(&[0x10u8, 0x80][..]);
    assert_eq!(
        try_decode_packet(&mut partial_varint, ProtocolVersion::V311).unwrap(),
        None
    );

    // Malformed > 4-byte varint in fixed header -> error.
    let mut bad_varint = BytesMut::from(&[0x10u8, 0x80, 0x80, 0x80, 0x80, 0x00][..]);
    assert!(try_decode_packet(&mut bad_varint, ProtocolVersion::V311).is_err());

    // Remaining length > MAX_PACKET_REMAINING_LEN (64 MiB + 1).
    let mut too_big = BytesMut::new();
    too_big.extend_from_slice(&[0x30]);
    encode_varint((MAX_PACKET_REMAINING_LEN as u32) + 1, &mut too_big).unwrap();
    assert!(try_decode_packet(&mut too_big, ProtocolVersion::V311).is_err());

    // Encode errors: NUL in UTF-8 string, string > 65535 bytes, binary > 65535 bytes.
    let nul_pub = MqttPacket::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: "bad\0topic".into(),
        packet_id: None,
        properties: MqttProperties::default(),
        payload: Bytes::new(),
    });
    assert!(encode_packet_to_bytes(&nul_pub, ProtocolVersion::V311).is_err());

    let huge_topic_pub = MqttPacket::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: "a".repeat(65_536),
        packet_id: None,
        properties: MqttProperties::default(),
        payload: Bytes::new(),
    });
    assert!(encode_packet_to_bytes(&huge_topic_pub, ProtocolVersion::V311).is_err());

    let huge_pass_conn = MqttPacket::Connect(Box::new(ConnectPacket {
        version: ProtocolVersion::V311,
        clean_session: true,
        keep_alive: 0,
        client_id: "c".into(),
        will: None,
        username: Some("u".into()),
        password: Some(Bytes::from(vec![b'p'; 65_536])),
        properties: MqttProperties::default(),
    }));
    assert!(encode_packet_to_bytes(&huge_pass_conn, ProtocolVersion::V311).is_err());

    // Encode errors for missing/zero packet_id and empty filter lists.
    assert!(
        encode_packet_to_bytes(
            &MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "t".into(),
                packet_id: None,
                properties: MqttProperties::default(),
                payload: Bytes::new(),
            }),
            ProtocolVersion::V311,
        )
        .is_err()
    );
    assert!(
        encode_packet_to_bytes(
            &MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "t".into(),
                packet_id: Some(0),
                properties: MqttProperties::default(),
                payload: Bytes::new(),
            }),
            ProtocolVersion::V311,
        )
        .is_err()
    );
    assert!(
        encode_packet_to_bytes(
            &MqttPacket::Subscribe(SubscribePacket {
                packet_id: 0,
                properties: MqttProperties::default(),
                filters: vec![SubscribeFilter::simple("a", QoS::AtMostOnce)],
            }),
            ProtocolVersion::V311,
        )
        .is_err()
    );
    assert!(
        encode_packet_to_bytes(
            &MqttPacket::Subscribe(SubscribePacket {
                packet_id: 1,
                properties: MqttProperties::default(),
                filters: vec![],
            }),
            ProtocolVersion::V311,
        )
        .is_err()
    );
    assert!(
        encode_packet_to_bytes(
            &MqttPacket::Unsubscribe(UnsubscribePacket {
                packet_id: 0,
                properties: MqttProperties::default(),
                filters: vec!["a".into()],
            }),
            ProtocolVersion::V311,
        )
        .is_err()
    );
    assert!(
        encode_packet_to_bytes(
            &MqttPacket::Unsubscribe(UnsubscribePacket {
                packet_id: 1,
                properties: MqttProperties::default(),
                filters: vec![],
            }),
            ProtocolVersion::V311,
        )
        .is_err()
    );
    assert!(
        encode_packet(
            &MqttPacket::PubAck(PubAckLike::success(0)),
            ProtocolVersion::V311,
            &mut BytesMut::new(),
        )
        .is_err()
    );

    // try_decode_connect error paths: non-CONNECT first packet, invalid CONNECT flags, ConnectDecodeError::Other.
    let mut ping_buf = BytesMut::from(&[0xC0u8, 0x00][..]);
    assert!(matches!(
        try_decode_connect(&mut ping_buf),
        Err(ConnectDecodeError::Other(_))
    ));
    let mut bad_conn_flags = BytesMut::from(&[0x11u8, 0x00][..]);
    assert!(matches!(
        try_decode_connect(&mut bad_conn_flags),
        Err(ConnectDecodeError::Other(_))
    ));

    // decode_packet trailing bytes error.
    assert!(decode_packet(&[0xC0, 0x00, 0xFF], ProtocolVersion::V311).is_err());

    // decode_frame malformed packet cases across v3.1.1 and v5.0.
    let bad_v311_packets: &[&[u8]] = &[
        &[0x11, 0x00],                                   // CONNECT non-zero flags
        &[0x10, 0x06, 0x00, 0x03, b'B', b'A', b'D', 9],  // CONNECT unsupported protocol
        &[0x10, 0x0A, 0x00, 0x04, b'M', b'Q', b'T', b'T', 4, 0x01, 0, 10], // CONNECT reserved bit 0
        &[0x10, 0x0A, 0x00, 0x04, b'M', b'Q', b'T', b'T', 4, 0x20, 0, 10], // will_retain without will_flag
        &[0x10, 0x0A, 0x00, 0x04, b'M', b'Q', b'T', b'T', 4, 0x40, 0, 10], // password without username in v3.1.1
        &[0x20, 0x02, 0x02, 0x00],                       // CONNACK invalid ack flags
        &[0x38, 0x03, 0x00, 0x01, b'a'],                 // PUBLISH QoS 0 with DUP=1
        &[0x32, 0x05, 0x00, 0x01, b'a', 0x00, 0x00],     // PUBLISH QoS 1 packet_id == 0
        &[0x41, 0x02, 0x00, 0x01],                       // PUBACK bad flags
        &[0x40, 0x02, 0x00, 0x00],                       // PUBACK packet_id == 0
        &[0x51, 0x02, 0x00, 0x01],                       // PUBREC bad flags
        &[0x60, 0x02, 0x00, 0x01],                       // PUBREL bad flags
        &[0x71, 0x02, 0x00, 0x01],                       // PUBCOMP bad flags
        &[0x82, 0x02, 0x00, 0x00],                       // SUBSCRIBE packet_id == 0
        &[0x82, 0x02, 0x00, 0x01],                       // SUBSCRIBE empty filters
        &[0x82, 0x06, 0x00, 0x01, 0x00, 0x01, b'a', 0x04], // SUBSCRIBE v3.1.1 reserved QoS bits
        &[0x90, 0x02, 0x00, 0x01],                       // SUBACK empty return codes
        &[0xA2, 0x02, 0x00, 0x00],                       // UNSUBSCRIBE packet_id == 0
        &[0xA2, 0x02, 0x00, 0x01],                       // UNSUBSCRIBE empty filters
        &[0xC0, 0x01, 0x00],                             // PINGREQ trailing byte
        &[0xF0, 0x00],                                   // unsupported packet type 15
        &[0x00, 0x00],                                   // unsupported packet type 0
    ];
    for raw in bad_v311_packets {
        assert!(
            decode_packet(raw, ProtocolVersion::V311).is_err(),
            "expected v3.1.1 decode error for {raw:02X?}"
        );
    }

    // MQTT 5.0 SUBSCRIBE options reserved bits (0xC0) & retain_handling == 3 (0x30).
    assert!(
        decode_packet(
            &[0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, b'a', 0x40],
            ProtocolVersion::V5
        )
        .is_err()
    );
    assert!(
        decode_packet(
            &[0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, b'a', 0x30],
            ProtocolVersion::V5
        )
        .is_err()
    );
}

#[tokio::test]
async fn codec_read_packet_buffered_eof_and_mid_packet_eof() {
    let mut empty = std::io::Cursor::new(Vec::<u8>::new());
    let mut buf = BytesMut::new();
    assert_eq!(
        read_packet_buffered(&mut empty, &mut buf, ProtocolVersion::V311)
            .await
            .unwrap(),
        None
    );

    // Mid-packet EOF: fixed header says remaining length 5, only 2 bytes follow.
    let mut truncated = std::io::Cursor::new(vec![0x30u8, 0x05, 0x00, 0x01]);
    let mut buf2 = BytesMut::new();
    assert!(
        read_packet_buffered(&mut truncated, &mut buf2, ProtocolVersion::V311)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn mqtt_server_auth_connect_errors_retained_state_and_persisted_restart() {
    use rustmq_proto_mqtt::{MqttServerState, start_mqtt_server_with_state};

    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Create a second vhost and users to test vhost access & cross-user hijack.
    broker
        .put_vhost(VHostMeta {
            name: "other".into(),
            description: String::new(),
            tags: vec![],
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .put_user("alice", Some("apass"), None, vec![])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "alice".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker
        .put_user("bob", Some("bpass"), None, vec![])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "bob".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    let state = Arc::new(MqttServerState::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_mqtt_server_with_state(
        listener,
        Arc::clone(&broker),
        Arc::clone(&state),
        shutdown_rx,
    ));

    // 1. Legacy unsupported protocol (non-MQTT name, level 3) -> v3.1.1 UNACCEPTABLE_PROTOCOL_VERSION.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let raw_bad_proto = [
            0x10u8, 0x0C, 0x00, 0x04, b'B', b'A', b'D', b'!', 0x03, 0x02, 0x00, 0x3C, 0x00, 0x00,
        ];
        s.write_all(&raw_bad_proto).await.unwrap();
        let mut b = BytesMut::new();
        let ack = read_packet_buffered(&mut s, &mut b, ProtocolVersion::V311)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ack,
            MqttPacket::ConnAck(ConnAckPacket {
                session_present: false,
                code: connack_v3::UNACCEPTABLE_PROTOCOL_VERSION,
                properties: MqttProperties::default(),
            })
        );
    }

    // 2. Empty client_id with clean_session=false in v3.1.1 -> IDENTIFIER_REJECTED.
    {
        let (_cli, ack) =
            MqttTestClient::connect(addr, connect_pkt(ProtocolVersion::V311, "", false)).await;
        assert_eq!(ack.code, connack_v3::IDENTIFIER_REJECTED);
    }

    // 3. Invalid Will topic in both v3.1.1 (NOT_AUTHORIZED) and v5 (TOPIC_NAME_INVALID).
    for (ver, expected) in [
        (ProtocolVersion::V311, connack_v3::NOT_AUTHORIZED),
        (ProtocolVersion::V5, reason_v5::TOPIC_NAME_INVALID),
    ] {
        let mut c = connect_pkt(ver, "bad-will", true);
        c.will = Some(LastWill {
            topic: "bad/#/will".into(),
            payload: Bytes::from_static(b"bye"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: MqttProperties::default(),
        });
        let (_cli, ack) = MqttTestClient::connect(addr, c).await;
        assert_eq!(ack.code, expected);
    }

    // 4. Non-UTF8 password bytes in v3.1.1 and v5 -> BAD_USERNAME_OR_PASSWORD.
    for (ver, expected) in [
        (ProtocolVersion::V311, connack_v3::BAD_USERNAME_OR_PASSWORD),
        (ProtocolVersion::V5, reason_v5::BAD_USER_NAME_OR_PASSWORD),
    ] {
        let mut c = connect_pkt(ver, "bad-utf8-pass", true);
        c.password = Some(Bytes::from_static(&[0xFF, 0xFE]));
        let (_cli, ack) = MqttTestClient::connect(addr, c).await;
        assert_eq!(ack.code, expected);
    }

    // 5. Missing username and password in v3.1.1 and v5 -> BAD_USERNAME_OR_PASSWORD.
    for (ver, expected) in [
        (ProtocolVersion::V311, connack_v3::BAD_USERNAME_OR_PASSWORD),
        (ProtocolVersion::V5, reason_v5::BAD_USER_NAME_OR_PASSWORD),
    ] {
        let mut c = connect_pkt(ver, "no-creds", true);
        c.username = None;
        c.password = None;
        let (_cli, ack) = MqttTestClient::connect(addr, c).await;
        assert_eq!(ack.code, expected);
    }

    // 6. Unauthorized vhost in v5 -> NOT_AUTHORIZED.
    {
        let mut c = connect_pkt(ProtocolVersion::V5, "bad-vhost-v5", true);
        c.username = Some("other:alice".into());
        c.password = Some(Bytes::from_static(b"apass"));
        let (_cli, ack) = MqttTestClient::connect(addr, c).await;
        assert_eq!(ack.code, reason_v5::NOT_AUTHORIZED);
    }

    // 7. Pre-auth oversized CONNECT (> 64 KiB) rejected before decode completes.
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut oversized = vec![0x10, 0xFF, 0xFF, 0x03]; // remaining length > 64 KiB
        oversized.extend(std::iter::repeat_n(0x41u8, 66_000));
        let _ = s.write_all(&oversized).await;
        let mut tmp = [0u8; 16];
        let n = timeout(IO_TIMEOUT, s.read(&mut tmp)).await.unwrap().unwrap();
        assert_eq!(n, 0, "server must close oversized pre-auth CONNECT");
    }

    // 8. Retained store inspection via MqttServerState::get_retained & retained_count + expiry eviction.
    {
        let (mut p, _) =
            MqttTestClient::connect(addr, connect_pkt(ProtocolVersion::V5, "ret-pub", true)).await;
        // Permanent retained message on vhost "/".
        p.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "state/perm".into(),
            packet_id: Some(1),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"forever"),
        }))
        .await;
        assert!(matches!(p.recv().await, MqttPacket::PubAck(_)));

        // Expiring retained message (1s) on vhost "/".
        p.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "state/temp".into(),
            packet_id: Some(2),
            properties: MqttProperties {
                message_expiry_interval: Some(1),
                ..Default::default()
            },
            payload: Bytes::from_static(b"short"),
        }))
        .await;
        assert!(matches!(p.recv().await, MqttPacket::PubAck(_)));

        // Non-expiring retained message on vhost "other" (exercises cross-vhost filtering in matching_retained).
        broker
            .set_permission(PermissionMeta {
                user: "guest".into(),
                vhost: "other".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap();
        let mut other_conn = connect_pkt(ProtocolVersion::V5, "ret-pub-other", true);
        other_conn.username = Some("other:guest".into());
        let (mut p_other, _) = MqttTestClient::connect(addr, other_conn).await;
        p_other
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: true,
                topic: "state/perm".into(),
                packet_id: Some(1),
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"other-vhost"),
            }))
            .await;
        assert!(matches!(p_other.recv().await, MqttPacket::PubAck(_)));

        assert_eq!(state.retained_count("/"), 2);
        assert_eq!(state.retained_count("other"), 1);
        assert!(state.get_retained("/", "state/missing").is_none());
        let perm = state.get_retained("/", "state/perm").unwrap();
        assert_eq!(perm.payload, Bytes::from_static(b"forever"));
        let temp = state.get_retained("/", "state/temp").unwrap();
        assert!(temp.properties.message_expiry_interval.unwrap() >= 1);

        // Subscribe on "/" while state/temp is still unexpired -> receives remaining expiry > 0 and filters out "other" vhost!
        let (mut s_unexp, _) =
            MqttTestClient::connect(addr, connect_pkt(ProtocolVersion::V5, "ret-sub-1", true))
                .await;
        s_unexp
            .send(&MqttPacket::Subscribe(SubscribePacket {
                packet_id: 1,
                properties: MqttProperties {
                    subscription_identifiers: vec![9],
                    ..Default::default()
                },
                filters: vec![SubscribeFilter {
                    topic_filter: "state/#".into(),
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 1,
                }],
            }))
            .await;
        assert!(matches!(s_unexp.recv().await, MqttPacket::SubAck(_)));
        let r1 = match s_unexp.recv().await {
            MqttPacket::Publish(pkt) => pkt,
            other => panic!("expected first retained publish, got {other:?}"),
        };
        let r2 = match s_unexp.recv().await {
            MqttPacket::Publish(pkt) => pkt,
            other => panic!("expected second retained publish, got {other:?}"),
        };
        assert_eq!(r1.properties.subscription_identifiers, vec![9]);
        assert_eq!(r2.properties.subscription_identifiers, vec![9]);
        assert_eq!(r1.topic, "state/perm");
        assert_eq!(r2.topic, "state/temp");
        assert!(r2.properties.message_expiry_interval.unwrap() >= 1);

        // Re-subscribing with retain_handling=1 must NOT re-deliver retained messages;
        // subscribing new filter with retain_handling=2 must NOT deliver retained messages either.
        s_unexp
            .send(&MqttPacket::Subscribe(SubscribePacket {
                packet_id: 2,
                properties: MqttProperties::default(),
                filters: vec![
                    SubscribeFilter {
                        topic_filter: "state/#".into(),
                        qos: QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 1,
                    },
                    SubscribeFilter {
                        topic_filter: "state/perm".into(),
                        qos: QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 2,
                    },
                ],
            }))
            .await;
        assert!(matches!(s_unexp.recv().await, MqttPacket::SubAck(_)));
        s_unexp.send(&MqttPacket::PingReq).await;
        assert_eq!(s_unexp.recv().await, MqttPacket::PingResp);

        // Wait for state/temp to expire -> get_retained evicts it; another retained publish triggers set_retained expiry sweep.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(state.get_retained("/", "state/temp").is_none());
        assert_eq!(state.retained_count("/"), 1);

        // Store another 1s retained, let it expire, then publish a new retained to hit set_retained's expired_keys eviction.
        p.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "state/temp2".into(),
            packet_id: Some(3),
            properties: MqttProperties {
                message_expiry_interval: Some(1),
                ..Default::default()
            },
            payload: Bytes::from_static(b"bye"),
        }))
        .await;
        assert!(matches!(p.recv().await, MqttPacket::PubAck(_)));
        tokio::time::sleep(Duration::from_millis(1100)).await;
        p.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "state/fresh".into(),
            packet_id: Some(4),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"ok"),
        }))
        .await;
        assert!(matches!(p.recv().await, MqttPacket::PubAck(_)));
        assert_eq!(state.retained_count("/"), 2);
    }

    // 9. Persistent session with QoS 0 subscription + v5 subscription_id, cross-user hijack rejection (in-memory & post-restart),
    //    and broker-only qos1 queue binding recovery.
    {
        let mut c = connect_pkt(ProtocolVersion::V5, "persist-alice", false);
        c.username = Some("alice".into());
        c.password = Some(Bytes::from_static(b"apass"));
        c.properties.session_expiry_interval = Some(300);
        let (mut cli, ack) = MqttTestClient::connect(addr, c).await;
        assert_eq!(ack.code, reason_v5::SUCCESS);
        cli.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties {
                subscription_identifiers: vec![77],
                ..Default::default()
            },
            filters: vec![SubscribeFilter::simple("persisted/q0", QoS::AtMostOnce)],
        }))
        .await;
        assert!(matches!(cli.recv().await, MqttPacket::SubAck(_)));
        cli.send(&MqttPacket::Disconnect(DisconnectPacket::default()))
            .await;
        drop(cli);
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Bob trying to hijack Alice's in-memory persistent session in v5 -> NOT_AUTHORIZED.
        let mut hijack = connect_pkt(ProtocolVersion::V5, "persist-alice", false);
        hijack.username = Some("bob".into());
        hijack.password = Some(Bytes::from_static(b"bpass"));
        let (_bob_cli, bob_ack) = MqttTestClient::connect(addr, hijack).await;
        assert_eq!(bob_ack.code, reason_v5::NOT_AUTHORIZED);
    }

    // Stop server #1 and start server #2 with a FRESH MqttServerState (simulating broker restart with persisted disk session).
    let _ = shutdown_tx.send(true);
    let _ = timeout(IO_TIMEOUT, server_task).await.unwrap();

    let state2 = Arc::new(MqttServerState::new());
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let (shutdown_tx2, shutdown_rx2) = watch::channel(false);
    let server_task2 = tokio::spawn(start_mqtt_server_with_state(
        listener2,
        Arc::clone(&broker),
        Arc::clone(&state2),
        shutdown_rx2,
    ));

    // Bob trying to hijack Alice's DISK-persisted session in v5 -> NOT_AUTHORIZED!
    {
        let mut hijack_disk = connect_pkt(ProtocolVersion::V5, "persist-alice", false);
        hijack_disk.username = Some("bob".into());
        hijack_disk.password = Some(Bytes::from_static(b"bpass"));
        let (_bob_cli, bob_ack) = MqttTestClient::connect(addr2, hijack_disk).await;
        assert_eq!(bob_ack.code, reason_v5::NOT_AUTHORIZED);
    }

    // Alice reconnects after restart -> resumes QoS 0 subscription + subscription_id=77 from persisted disk metadata!
    {
        let mut resume = connect_pkt(ProtocolVersion::V5, "persist-alice", false);
        resume.username = Some("alice".into());
        resume.password = Some(Bytes::from_static(b"apass"));
        resume.properties.session_expiry_interval = Some(300);
        let (mut cli, ack) = MqttTestClient::connect(addr2, resume).await;
        assert_eq!(ack.code, reason_v5::SUCCESS);
        assert!(ack.session_present);

        // Publish to "persisted/q0" -> restored QoS 0 queue & consumer delivers it with subscription_id=77!
        let (mut pub_c, _) =
            MqttTestClient::connect(addr2, connect_pkt(ProtocolVersion::V5, "pub-r", true)).await;
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "persisted/q0".into(),
                packet_id: None,
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"after-restart"),
            }))
            .await;
        let msg = match cli.recv().await {
            MqttPacket::Publish(p) => p,
            other => panic!("expected restored QoS 0 publish, got {other:?}"),
        };
        assert_eq!(msg.payload, Bytes::from_static(b"after-restart"));
        assert_eq!(msg.properties.subscription_identifiers, vec![77]);
    }

    // Fallback qos1 binding recovery when qos1 queue exists in broker without persisted meta (e.g. legacy queue).
    {
        let legacy_q = mqtt_queue_name("legacy-q1", 1);
        broker
            .declare_queue(
                None,
                None,
                "/",
                &legacy_q,
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .bind_queue(
                None,
                None,
                "/",
                &legacy_q,
                MQTT_EXCHANGE,
                "legacy.*.ev",
                FieldTable::new(),
            )
            .unwrap();
        let (mut cli, ack) =
            MqttTestClient::connect(addr2, connect_pkt(ProtocolVersion::V311, "legacy-q1", false))
                .await;
        assert!(ack.session_present);
        let (mut pub_c, _) =
            MqttTestClient::connect(addr2, connect_pkt(ProtocolVersion::V311, "legacy-pub", true))
                .await;
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "legacy/node1/ev".into(),
                packet_id: Some(1),
                properties: MqttProperties::default(),
                payload: Bytes::from_static(b"recovered"),
            }))
            .await;
        assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));
        let got = match cli.recv().await {
            MqttPacket::Publish(p) => p,
            other => panic!("expected recovered qos1 publish, got {other:?}"),
        };
        assert_eq!(got.payload, Bytes::from_static(b"recovered"));
    }

    let _ = shutdown_tx2.send(true);
    let _ = timeout(IO_TIMEOUT, server_task2).await.unwrap();
    let _ = broker.shutdown().await;
}

#[tokio::test]
async fn mqtt_server_qos2_errors_sub_unsub_overlaps_expiry_keepalive_and_disconnects() {
    let env = TestMqttEnv::start().await;

    // Restricted user with no write/configure/read permissions for testing ACL rejections.
    env.broker
        .put_user("noperm", Some("npass"), None, vec![])
        .unwrap();
    env.broker
        .set_permission(PermissionMeta {
            user: "noperm".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: "^$".into(),
        })
        .unwrap();

    // 1. Unauthorized QoS 1 & QoS 2 publish and SUBSCRIBE in v5 (reason codes) vs v3.1.1 (disconnect / SUBACK_FAILURE).
    {
        let mut c5 = connect_pkt(ProtocolVersion::V5, "noperm-v5", true);
        c5.username = Some("noperm".into());
        c5.password = Some(Bytes::from_static(b"npass"));
        let (mut cli, _) = MqttTestClient::connect(env.addr, c5).await;

        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "denied/q1".into(),
            packet_id: Some(1),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"x"),
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubAck(PubAckLike::with_reason(1, reason_v5::NOT_AUTHORIZED))
        );

        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "denied/q2".into(),
            packet_id: Some(2),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"x"),
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubRec(PubAckLike::with_reason(2, reason_v5::NOT_AUTHORIZED))
        );

        cli.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 3,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("bad/#/filter", QoS::AtMostOnce),
                SubscribeFilter::simple("denied/sub", QoS::AtLeastOnce),
            ],
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::SubAck(SubAckPacket {
                packet_id: 3,
                properties: MqttProperties::default(),
                return_codes: vec![reason_v5::TOPIC_FILTER_INVALID, reason_v5::NOT_AUTHORIZED],
            })
        );

        // Unsubscribe invalid filter -> TOPIC_FILTER_INVALID.
        cli.send(&MqttPacket::Unsubscribe(UnsubscribePacket {
            packet_id: 4,
            properties: MqttProperties::default(),
            filters: vec!["bad/#/filter".into()],
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::UnsubAck(UnsubAckPacket {
                packet_id: 4,
                properties: MqttProperties::default(),
                reason_codes: vec![reason_v5::TOPIC_FILTER_INVALID],
            })
        );
    }

    // v3.1.1 unauthorized SUBSCRIBE returns SUBACK_FAILURE (0x80), invalid filter returns 0x80,
    // unauthorized QoS 1/2 publish closes connection.
    {
        let mut c3 = connect_pkt(ProtocolVersion::V311, "noperm-v3-sub", true);
        c3.username = Some("noperm".into());
        c3.password = Some(Bytes::from_static(b"npass"));
        let (mut cli, _) = MqttTestClient::connect(env.addr, c3).await;
        cli.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("bad/#/filter", QoS::AtMostOnce),
                SubscribeFilter::simple("denied/sub", QoS::AtLeastOnce),
            ],
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::SubAck(SubAckPacket {
                packet_id: 1,
                properties: MqttProperties::default(),
                return_codes: vec![0x80, 0x80],
            })
        );
        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "denied/q1".into(),
            packet_id: Some(2),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"x"),
        }))
        .await;
        assert!(cli.try_recv_within(Duration::from_millis(500)).await.is_none());

        let mut c3_q2 = connect_pkt(ProtocolVersion::V311, "noperm-v3-q2", true);
        c3_q2.username = Some("noperm".into());
        c3_q2.password = Some(Bytes::from_static(b"npass"));
        let (mut cli2, _) = MqttTestClient::connect(env.addr, c3_q2).await;
        cli2.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "denied/q2".into(),
            packet_id: Some(1),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"x"),
        }))
        .await;
        assert!(cli2.try_recv_within(Duration::from_millis(500)).await.is_none());
    }

    // 2. QoS 2 protocol edge cases: duplicate packet_id (dup=false -> PACKET_IDENTIFIER_IN_USE),
    //    unknown PUBREL / PUBREC in both v5 and v3.1.1, and client PUBREC error >= 0x80 aborting outbound QoS 2.
    {
        let (mut cli, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "q2-v5-edge", true))
                .await;
        cli.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("q2/edge", QoS::ExactlyOnce)],
        }))
        .await;
        assert!(matches!(cli.recv().await, MqttPacket::SubAck(_)));

        // First QoS 2 publish with pid=55 -> PUBREC(SUCCESS).
        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "q2/edge".into(),
            packet_id: Some(55),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"first"),
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubRec(PubAckLike::success(55))
        );

        // Second QoS 2 publish with SAME pid=55 and dup=false -> PUBREC(PACKET_IDENTIFIER_IN_USE).
        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "q2/edge".into(),
            packet_id: Some(55),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"dup-err"),
        }))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubRec(PubAckLike::with_reason(
                55,
                reason_v5::PACKET_IDENTIFIER_IN_USE
            ))
        );

        // Unknown PUBREL pid=999 -> PUBCOMP(PACKET_IDENTIFIER_NOT_FOUND).
        cli.send(&MqttPacket::PubRel(PubAckLike::success(999)))
            .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubComp(PubAckLike::with_reason(
                999,
                reason_v5::PACKET_IDENTIFIER_NOT_FOUND
            ))
        );

        // Unknown PUBREC pid=888 -> PUBREL(PACKET_IDENTIFIER_NOT_FOUND).
        cli.send(&MqttPacket::PubRec(PubAckLike::success(888)))
            .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubRel(PubAckLike::with_reason(
                888,
                reason_v5::PACKET_IDENTIFIER_NOT_FOUND
            ))
        );

        // Complete inbound pid=55 -> server delivers outbound QoS 2 to cli; cli rejects with PUBREC(0x80) -> no PUBREL!
        cli.send(&MqttPacket::PubRel(PubAckLike::success(55))).await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubComp(PubAckLike::success(55))
        );
        let out_pid = match cli.recv().await {
            MqttPacket::Publish(p) => p.packet_id.unwrap(),
            other => panic!("expected outbound QoS 2 publish, got {other:?}"),
        };
        cli.send(&MqttPacket::PubRec(PubAckLike::with_reason(
            out_pid,
            reason_v5::UNSPECIFIED_ERROR,
        )))
        .await;
        cli.send(&MqttPacket::PingReq).await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PingResp,
            "client PUBREC >= 0x80 must terminate outbound QoS 2 without sending PUBREL"
        );
    }

    // v3.1.1 unknown PUBREL -> idempotent PUBCOMP(SUCCESS), unknown PUBREC -> PUBREL(SUCCESS).
    {
        let (mut cli, _) = MqttTestClient::connect(
            env.addr,
            connect_pkt(ProtocolVersion::V311, "q2-v3-edge", true),
        )
        .await;
        cli.send(&MqttPacket::PubRel(PubAckLike::success(77))).await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubComp(PubAckLike::success(77))
        );
        cli.send(&MqttPacket::PubRec(PubAckLike::success(88))).await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::PubRel(PubAckLike::success(88))
        );
    }

    // 3. Overlapping subscriptions (QoS 0 + QoS 1), re-subscribing across QoS tiers (maybe_unbind_key),
    //    shared AMQP binding key unsub (`ov/+` and `ov/#` both map to `ov.#`), and AMQP correlation_id fallback.
    {
        let (mut sub, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "overlap-sub", true))
                .await;
        sub.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("ov/+", QoS::AtMostOnce),
                SubscribeFilter::simple("ov/#", QoS::AtLeastOnce),
                SubscribeFilter::simple("ov/same", QoS::AtMostOnce),
            ],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::SubAck(_)));

        // Upgrade "ov/same" from QoS 0 to QoS 1 -> triggers maybe_unbind_key on qos0 queue.
        sub.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 2,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("ov/same", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::SubAck(_)));

        // Also subscribe "shared/+" and "shared/#" at QoS 0 so unsubscribing one keeps AMQP binding "shared.#".
        sub.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 3,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("shared/+", QoS::AtMostOnce),
                SubscribeFilter::simple("shared/#", QoS::AtMostOnce),
            ],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::SubAck(_)));
        sub.send(&MqttPacket::Unsubscribe(UnsubscribePacket {
            packet_id: 4,
            properties: MqttProperties::default(),
            filters: vec!["shared/+".into()],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::UnsubAck(_)));

        // Publish via AMQP directly with correlation_id (no x-mqtt-correlation-data header) + message on "ov/x"
        // (matches both QoS 0 "ov/+" and QoS 1 "ov/#" -> delivered ONCE at QoS 1 with correlation_data from correlation_id!).
        let amqp_conn = env.broker.register_connection(ConnectionRegistration {
            vhost: "/".into(),
            user: "guest".into(),
            peer_host: "127.0.0.1".into(),
            peer_port: 1,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 0,
        });
        let (tx, _rx) = mpsc::unbounded_channel::<(u16, u64, ChannelEvent)>();
        env.broker.open_channel(amqp_conn, 1, tx).unwrap();
        env.broker
            .basic_publish(
                amqp_conn,
                1,
                PublishRequest {
                    exchange: MQTT_EXCHANGE.into(),
                    routing_key: "ov.x".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        correlation_id: Some("amqp-corr".into()),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"dedup-once"),
                },
            )
            .await
            .unwrap();
        env.broker.close_connection(amqp_conn);

        let delivered = match sub.recv().await {
            MqttPacket::Publish(p) => p,
            other => panic!("expected deduplicated QoS 1 publish, got {other:?}"),
        };
        assert_eq!(delivered.qos, QoS::AtLeastOnce);
        assert_eq!(delivered.payload, Bytes::from_static(b"dedup-once"));
        assert_eq!(
            delivered.properties.correlation_data,
            Some(Bytes::from_static(b"amqp-corr"))
        );
        sub.send(&MqttPacket::PubAck(PubAckLike::success(
            delivered.packet_id.unwrap(),
        )))
        .await;
        sub.send(&MqttPacket::PingReq).await;
        assert_eq!(sub.recv().await, MqttPacket::PingResp);
    }

    // 4. MQTT 5.0 Message Expiry Interval on queued delivery: non-expired gets decremented expiry, expired is dropped.
    {
        let mut c = connect_pkt(ProtocolVersion::V5, "exp-offline", false);
        c.properties.session_expiry_interval = Some(300);
        let (mut sub, _) = MqttTestClient::connect(env.addr, c.clone()).await;
        sub.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("exp/q", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(sub.recv().await, MqttPacket::SubAck(_)));
        sub.send(&MqttPacket::Disconnect(DisconnectPacket::default()))
            .await;
        drop(sub);
        tokio::time::sleep(Duration::from_millis(50)).await;

        let (mut pub_c, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "exp-pub", true))
                .await;
        // One message expires in 1s, another lasts 60s.
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "exp/q".into(),
                packet_id: Some(1),
                properties: MqttProperties {
                    message_expiry_interval: Some(1),
                    user_properties: vec![("tag".into(), "gone".into())],
                    ..Default::default()
                },
                payload: Bytes::from_static(b"expired-msg"),
            }))
            .await;
        assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));
        pub_c
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "exp/q".into(),
                packet_id: Some(2),
                properties: MqttProperties {
                    message_expiry_interval: Some(60),
                    user_properties: vec![("tag".into(), "live".into())],
                    ..Default::default()
                },
                payload: Bytes::from_static(b"live-msg"),
            }))
            .await;
        assert!(matches!(pub_c.recv().await, MqttPacket::PubAck(_)));

        tokio::time::sleep(Duration::from_millis(1150)).await;

        // Reconnect: expired-msg must be dropped & acked, live-msg must arrive with expiry <= 60 and user_properties intact!
        let (mut sub2, ack2) = MqttTestClient::connect(env.addr, c).await;
        assert!(ack2.session_present);
        let got = match sub2.recv().await {
            MqttPacket::Publish(p) => p,
            other => panic!("expected live-msg, got {other:?}"),
        };
        assert_eq!(got.payload, Bytes::from_static(b"live-msg"));
        assert!(got.properties.message_expiry_interval.unwrap() <= 60);
        assert_eq!(
            got.properties.user_properties,
            vec![("tag".into(), "live".into())]
        );
    }

    // 5. Protocol errors on active session: duplicate CONNECT -> DISCONNECT(PROTOCOL_ERROR),
    //    server-only packet (PINGRESP) -> DISCONNECT(PROTOCOL_ERROR),
    //    invalid publish topic -> DISCONNECT(TOPIC_NAME_INVALID),
    //    malformed packet in v5 -> DISCONNECT(MALFORMED_PACKET).
    {
        let (mut cli, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "proto-err-1", true))
                .await;
        cli.send(&MqttPacket::Connect(Box::new(connect_pkt(
            ProtocolVersion::V5,
            "proto-err-1",
            true,
        ))))
        .await;
        assert_eq!(
            cli.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::PROTOCOL_ERROR,
                properties: MqttProperties::default(),
            })
        );

        let (mut cli2, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "proto-err-2", true))
                .await;
        cli2.send(&MqttPacket::PingResp).await;
        assert_eq!(
            cli2.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::PROTOCOL_ERROR,
                properties: MqttProperties::default(),
            })
        );

        let (mut cli3, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "proto-err-3", true))
                .await;
        cli3.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "bad/+/topic".into(),
            packet_id: None,
            properties: MqttProperties::default(),
            payload: Bytes::new(),
        }))
        .await;
        assert_eq!(
            cli3.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::TOPIC_NAME_INVALID,
                properties: MqttProperties::default(),
            })
        );

        // Malformed packet (PINGREQ with non-zero remaining length) -> v5 DISCONNECT(MALFORMED_PACKET).
        let (mut cli4, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "proto-err-4", true))
                .await;
        cli4.stream.write_all(&[0xC0, 0x01, 0xFF]).await.unwrap();
        assert_eq!(
            cli4.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::MALFORMED_PACKET,
                properties: MqttProperties::default(),
            })
        );
    }

    // 6. Keep-alive timeout (keep_alive=1s -> 1.5s timeout -> v5 DISCONNECT(KEEP_ALIVE_TIMEOUT)),
    //    same-user takeover (SESSION_TAKEN_OVER), administrative force-close (ADMINISTRATIVE_ACTION),
    //    and graceful server shutdown (SERVER_SHUTTING_DOWN).
    {
        // Keep-alive timeout with keep_alive=1s + zero keep_alive client.
        let mut ka_conn = connect_pkt(ProtocolVersion::V5, "ka-timeout", true);
        ka_conn.keep_alive = 1;
        let (mut ka_cli, _) = MqttTestClient::connect(env.addr, ka_conn).await;
        assert_eq!(
            ka_cli.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::KEEP_ALIVE_TIMEOUT,
                properties: MqttProperties::default(),
            })
        );

        // Same-user takeover in v5 -> older client gets DISCONNECT(SESSION_TAKEN_OVER).
        let mut t_conn = connect_pkt(ProtocolVersion::V5, "takeover-v5", true);
        t_conn.keep_alive = 0;
        let (mut old_cli, _) = MqttTestClient::connect(env.addr, t_conn.clone()).await;
        let (_new_cli, _) = MqttTestClient::connect(env.addr, t_conn).await;
        assert_eq!(
            old_cli.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::SESSION_TAKEN_OVER,
                properties: MqttProperties::default(),
            })
        );

        // Broker force-close -> v5 client gets DISCONNECT(ADMINISTRATIVE_ACTION).
        let (mut admin_cli, _) =
            MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "admin-kick", true))
                .await;
        let target_name = env
            .broker
            .list_connections()
            .into_iter()
            .find(|c| {
                c.client_properties
                    .get("client_id")
                    .and_then(|v| v.as_str())
                    == Some("admin-kick")
            })
            .expect("admin-kick connection must be registered")
            .name;
        assert!(env.broker.force_close_connection_by_name(&target_name));
        assert_eq!(
            admin_cli.recv().await,
            MqttPacket::Disconnect(DisconnectPacket {
                reason_code: reason_v5::ADMINISTRATIVE_ACTION,
                properties: MqttProperties::default(),
            })
        );
    }

    // Active v5 client receives DISCONNECT(SERVER_SHUTTING_DOWN) on broker shutdown.
    let (mut shut_cli, _) =
        MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "shut-v5", true)).await;
    let _ = env.shutdown_tx.send(true);
    assert_eq!(
        shut_cli.recv().await,
        MqttPacket::Disconnect(DisconnectPacket {
            reason_code: reason_v5::SERVER_SHUTTING_DOWN,
            properties: MqttProperties::default(),
        })
    );
    let _ = timeout(IO_TIMEOUT, env.server_task).await;
    let _ = env.broker.shutdown().await;
}

#[tokio::test]
async fn mqtt_v5_rejects_disallowed_packet_properties_multi_sub_id_wildcard_response_topic_invalid_utf8_and_auth_method() {
    use rustmq_proto_mqtt::decode_packet;

    // 1. SUBSCRIBE with multiple Subscription Identifiers must be rejected (MQTT 5.0 §3.8.2.1.2).
    let multi_sub_props = MqttProperties {
        subscription_identifiers: vec![1, 2],
        ..Default::default()
    };
    let raw_multi_sub = encode_packet_to_bytes(
        &MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: multi_sub_props,
            filters: vec![SubscribeFilter::simple("a/b", QoS::AtMostOnce)],
        }),
        ProtocolVersion::V5,
    )
    .unwrap();
    assert!(
        decode_packet(&raw_multi_sub, ProtocolVersion::V5).is_err(),
        "SUBSCRIBE with multiple subscription identifiers must be rejected"
    );

    // 2. SUBSCRIBE carrying CONNECT-only Session Expiry Interval must be rejected.
    let illegal_sub_props = MqttProperties {
        session_expiry_interval: Some(60),
        ..Default::default()
    };
    let raw_illegal_sub = encode_packet_to_bytes(
        &MqttPacket::Subscribe(SubscribePacket {
            packet_id: 2,
            properties: illegal_sub_props,
            filters: vec![SubscribeFilter::simple("a/b", QoS::AtMostOnce)],
        }),
        ProtocolVersion::V5,
    )
    .unwrap();
    assert!(
        decode_packet(&raw_illegal_sub, ProtocolVersion::V5).is_err(),
        "SUBSCRIBE with disallowed Session Expiry Interval property must be rejected"
    );

    // 3. PUBLISH with wildcard Response Topic must be rejected (MQTT 5.0 §3.3.2.3.5).
    let wild_resp = MqttProperties {
        response_topic: Some("reply/+/bad".into()),
        ..Default::default()
    };
    let raw_wild_resp = encode_packet_to_bytes(
        &MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "req/1".into(),
            packet_id: None,
            properties: wild_resp,
            payload: Bytes::from_static(b"hi"),
        }),
        ProtocolVersion::V5,
    )
    .unwrap();
    assert!(
        decode_packet(&raw_wild_resp, ProtocolVersion::V5).is_err(),
        "PUBLISH with wildcard Response Topic must be rejected"
    );

    // 4. PUBLISH with payload_format_indicator=1 and invalid UTF-8 payload must be rejected.
    let utf8_props = MqttProperties {
        payload_format_indicator: Some(1),
        ..Default::default()
    };
    let raw_bad_utf8 = encode_packet_to_bytes(
        &MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "utf8/test".into(),
            packet_id: None,
            properties: utf8_props,
            payload: Bytes::from_static(&[0xFF, 0xFE]),
        }),
        ProtocolVersion::V5,
    )
    .unwrap();
    assert!(
        decode_packet(&raw_bad_utf8, ProtocolVersion::V5).is_err(),
        "PUBLISH with payload_format_indicator=1 and non-UTF-8 bytes must be rejected"
    );

    // 5. CONNECT with unsupported authentication_method must return CONNACK(BAD_AUTHENTICATION_METHOD = 0x8C).
    let env = TestMqttEnv::start().await;
    let mut auth_conn = connect_pkt(ProtocolVersion::V5, "auth-method-cli", true);
    auth_conn.properties.authentication_method = Some("SCRAM-SHA-256".into());
    let (_, ack) = MqttTestClient::connect(env.addr, auth_conn).await;
    assert_eq!(
        ack.code,
        reason_v5::BAD_AUTHENTICATION_METHOD,
        "unsupported CONNECT Authentication Method must return 0x8C BAD_AUTHENTICATION_METHOD"
    );

    // 6. CONNECT with authentication_data without authentication_method is a protocol error.
    let mut stray_auth = connect_pkt(ProtocolVersion::V5, "stray-auth-data", true);
    stray_auth.properties.authentication_data = Some(Bytes::from_static(b"data"));
    let raw_stray = encode_packet_to_bytes(
        &MqttPacket::Connect(Box::new(stray_auth)),
        ProtocolVersion::V5,
    )
    .unwrap();
    assert!(
        decode_packet(&raw_stray, ProtocolVersion::V5).is_err(),
        "CONNECT with authentication_data but no authentication_method must be rejected"
    );

    let _ = env.shutdown_tx.send(true);
    let _ = timeout(IO_TIMEOUT, env.server_task).await;
    let _ = env.broker.shutdown().await;
}

#[tokio::test]
async fn mqtt_quotas_count_properties_and_delete_vhost_purges_retained_and_sessions() {
    use rustmq_proto_mqtt::{MqttServerState, start_mqtt_server_with_state};

    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, storage).unwrap();

    broker
        .put_vhost(rustmq_core_rmq::VHostMeta {
            name: "vh-del".into(),
            description: String::new(),
            tags: vec![],
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "guest".into(),
            vhost: "vh-del".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    let state = Arc::new(MqttServerState::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn(start_mqtt_server_with_state(
        listener,
        Arc::clone(&broker),
        Arc::clone(&state),
        shutdown_rx,
    ));

    // 1. Property-bloated QoS 2 inbound messages (tiny payload, ~512 KiB user_properties each)
    //    must hit MAX_INBOUND_QOS2_BYTES (16 MiB) before 40 packets.
    {
        let (mut cli, ack) =
            MqttTestClient::connect(addr, connect_pkt(ProtocolVersion::V5, "prop-quota-cli", true))
                .await;
        assert_eq!(ack.code, reason_v5::SUCCESS);
        let big_val = "x".repeat(32 * 1024);
        let mut big_props = MqttProperties::default();
        for i in 0..16 {
            big_props
                .user_properties
                .push((format!("k{i}"), big_val.clone()));
        }
        let mut hit_busy = false;
        for pid in 1u16..=70 {
            cli.send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "quota/q2".into(),
                packet_id: Some(pid),
                properties: big_props.clone(),
                payload: Bytes::from_static(b"a"),
            }))
            .await;
            if let MqttPacket::PubRec(rec) = cli.recv().await
                && rec.reason_code == reason_v5::SERVER_BUSY
            {
                hit_busy = true;
                break;
            }
        }
        assert!(
            hit_busy,
            "QoS 2 inflight byte quota must account for user_properties, not just payload.len()"
        );
    }

    // 2. Persistent session + retained message in vh-del must be purged when vh-del is deleted,
    //    and recreated vh-del must not resurrect old session or retained message.
    {
        let mut c = connect_pkt(ProtocolVersion::V5, "vh-del-cli", false);
        c.username = Some("vh-del:guest".into());
        c.properties.session_expiry_interval = Some(3600);
        let (mut cli, ack) = MqttTestClient::connect(addr, c).await;
        assert_eq!(ack.code, reason_v5::SUCCESS);
        assert!(!ack.session_present);

        cli.send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("vh/ret", QoS::AtLeastOnce)],
        }))
        .await;
        assert!(matches!(cli.recv().await, MqttPacket::SubAck(_)));

        cli.send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "vh/ret".into(),
            packet_id: Some(2),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"stale-retained"),
        }))
        .await;
        assert!(matches!(cli.recv().await, MqttPacket::PubAck(_)));
        assert_eq!(state.retained_count("vh-del"), 1);

        // Delete vhost while client is still connected (force-closes client and must NOT write back meta).
        assert!(broker.delete_vhost("vh-del").unwrap());
        // Wait briefly for force-closed connection teardown.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            state.retained_count("vh-del"),
            0,
            "delete_vhost must purge retained messages for deleted vhost"
        );
        assert!(
            broker.get_mqtt_session_meta("vh-del", "vh-del-cli").is_none(),
            "disconnecting connection must NOT write MQTT session meta back for deleted vhost"
        );

        // Recreate vh-del and reconnect same client_id -> must be clean (session_present=false).
        broker
            .put_vhost(rustmq_core_rmq::VHostMeta {
                name: "vh-del".into(),
                description: String::new(),
                tags: vec![],
                default_queue_type: "classic".into(),
                tracing: false,
            })
            .unwrap();
        broker
            .set_permission(PermissionMeta {
                user: "guest".into(),
                vhost: "vh-del".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap();
        let mut c2 = connect_pkt(ProtocolVersion::V5, "vh-del-cli", false);
        c2.username = Some("vh-del:guest".into());
        c2.properties.session_expiry_interval = Some(3600);
        let (_cli2, ack2) = MqttTestClient::connect(addr, c2).await;
        assert_eq!(ack2.code, reason_v5::SUCCESS);
        assert!(
            !ack2.session_present,
            "recreated vhost must NOT resurrect old MQTT persistent session"
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = timeout(IO_TIMEOUT, srv).await;
    let _ = broker.shutdown().await;
}

#[tokio::test]
async fn r3_mqtt_qos2_reconnect_no_dup_overlong_varint_v31_session_present_recv_max_and_cancel() {
    use rustmq_proto_mqtt::{decode_packet, decode_varint, mqtt_queue_name};

    // 1) Overlong MQTT variable byte integer ([0x80, 0x00] for 0) must be rejected.
    let mut overlong: &[u8] = &[0x80, 0x00];
    assert!(
        decode_varint(&mut overlong).is_err(),
        "overlong MQTT varint [0x80, 0x00] must be rejected"
    );
    // PINGREQ with overlong Remaining Length [0x80, 0x00] must also fail packet decode.
    assert!(
        decode_packet(&[0xC0, 0x80, 0x00], ProtocolVersion::V311).is_err(),
        "packet with overlong remaining length must be rejected"
    );

    let env = TestMqttEnv::start().await;

    // 2) MQTT 5.0 CONNACK must advertise server receive_maximum, and client receive_maximum=1
    //    must throttle in-flight outbound QoS 1 deliveries until PUBACK arrives.
    let mut sub_c = connect_pkt(ProtocolVersion::V5, "rmax-cli", true);
    sub_c.properties.receive_maximum = Some(1);
    let (mut sub_cli, sub_ack) = MqttTestClient::connect(env.addr, sub_c).await;
    assert!(
        sub_ack.properties.receive_maximum.is_some_and(|v| v > 0),
        "MQTT 5.0 CONNACK must advertise server receive_maximum"
    );
    sub_cli
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("rmax/test", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = sub_cli.recv().await; // SUBACK

    let (mut pub_cli, _) =
        MqttTestClient::connect(env.addr, connect_pkt(ProtocolVersion::V5, "rmax-pub", true)).await;
    for i in 1u16..=2 {
        pub_cli
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "rmax/test".into(),
                packet_id: Some(i),
                properties: MqttProperties::default(),
                payload: Bytes::from(format!("m{i}")),
            }))
            .await;
        let _ = pub_cli.recv().await; // PUBACK
    }
    let first_deliv = match sub_cli.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected first QoS 1 PUBLISH, got {other:?}"),
    };
    // Second message MUST NOT arrive before we PUBACK the first because receive_maximum = 1!
    assert!(
        timeout(Duration::from_millis(120), sub_cli.recv())
            .await
            .is_err(),
        "receive_maximum=1 must throttle 2nd outbound QoS 1 PUBLISH until 1st is PUBACKed"
    );
    sub_cli
        .send(&MqttPacket::PubAck(PubAckLike::success(
            first_deliv.packet_id.unwrap(),
        )))
        .await;
    let second_deliv = match sub_cli.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected second QoS 1 PUBLISH after PUBACK, got {other:?}"),
    };
    sub_cli
        .send(&MqttPacket::PubAck(PubAckLike::success(
            second_deliv.packet_id.unwrap(),
        )))
        .await;
    drop(sub_cli);

    // 3) Outbound QoS 2 reconnect after PUBREC: must resend PUBREL (NEVER duplicate PUBLISH)!
    let mut q2_c = connect_pkt(ProtocolVersion::V5, "qos2-recon", false);
    q2_c.properties.session_expiry_interval = Some(3600);
    let (mut q2_sub, _) = MqttTestClient::connect(env.addr, q2_c.clone()).await;
    q2_sub
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 10,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("qos2/once", QoS::ExactlyOnce)],
        }))
        .await;
    let _ = q2_sub.recv().await; // SUBACK

    pub_cli
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "qos2/once".into(),
            packet_id: Some(10),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"exactly-once-payload"),
        }))
        .await;
    let _ = pub_cli.recv().await; // PUBREC
    pub_cli
        .send(&MqttPacket::PubRel(PubAckLike::success(10)))
        .await;
    let _ = pub_cli.recv().await; // PUBCOMP

    let q2_pub = match q2_sub.recv().await {
        MqttPacket::Publish(p) => p,
        other => panic!("expected QoS 2 PUBLISH, got {other:?}"),
    };
    let pid = q2_pub.packet_id.expect("QoS 2 has packet_id");
    // Client sends PUBREC, receives PUBREL, then drops TCP WITHOUT sending PUBCOMP!
    q2_sub
        .send(&MqttPacket::PubRec(PubAckLike::success(pid)))
        .await;
    let rel1 = q2_sub.recv().await;
    assert_eq!(rel1, MqttPacket::PubRel(PubAckLike::success(pid)));
    drop(q2_sub);
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Reconnect with clean_start=false: server MUST resend PUBREL(pid), NOT a duplicate PUBLISH!
    let (mut q2_sub2, ack2) = MqttTestClient::connect(env.addr, q2_c).await;
    assert!(ack2.session_present);
    let next_pkt = q2_sub2.recv().await;
    assert_eq!(
        next_pkt,
        MqttPacket::PubRel(PubAckLike::success(pid)),
        "after PUBREC+disconnect, reconnect MUST resend PUBREL(pid) instead of duplicate PUBLISH"
    );
    q2_sub2
        .send(&MqttPacket::PubComp(PubAckLike::success(pid)))
        .await;
    // Confirm no duplicate PUBLISH follows.
    assert!(
        timeout(Duration::from_millis(120), q2_sub2.recv())
            .await
            .is_err(),
        "no duplicate PUBLISH may be delivered after QoS 2 PUBREC"
    );
    drop(q2_sub2);

    // 4) MQTT 3.1 (level 3) CONNACK must ALWAYS set session_present = false.
    let v31_c = connect_pkt(ProtocolVersion::V31, "v31-sess", false);
    let (mut v31_1, v31_ack1) = MqttTestClient::connect(env.addr, v31_c.clone()).await;
    assert!(!v31_ack1.session_present);
    v31_1
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("v31/topic", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = v31_1.recv().await;
    v31_1
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(v31_1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_v31_2, v31_ack2) = MqttTestClient::connect(env.addr, v31_c).await;
    assert!(
        !v31_ack2.session_present,
        "MQTT 3.1 CONNACK byte 0 is reserved and MUST have session_present = false"
    );

    // 5) Admin deleting MQTT session queue triggers ConsumerCancelled -> v5 DISCONNECT(ADMINISTRATIVE_ACTION).
    let (mut cancel_cli, _) = MqttTestClient::connect(
        env.addr,
        connect_pkt(ProtocolVersion::V5, "cancel-watch", true),
    )
    .await;
    cancel_cli
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("cancel/topic", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = cancel_cli.recv().await;
    env.broker
        .delete_queue(
            None,
            Some("guest"),
            "/",
            &mqtt_queue_name("cancel-watch", 1),
            false,
            false,
            true,
        )
        .unwrap();
    assert_eq!(
        cancel_cli.recv().await,
        MqttPacket::Disconnect(DisconnectPacket {
            reason_code: reason_v5::ADMINISTRATIVE_ACTION,
            properties: MqttProperties::default(),
        }),
        "deleting MQTT session queue externally must send v5 DISCONNECT(ADMINISTRATIVE_ACTION)"
    );

    // 6) Persistent no_local=true must suppress self-published messages even across reconnects.
    let mut nl_c = connect_pkt(ProtocolVersion::V5, "nolocal-persist", false);
    nl_c.properties.session_expiry_interval = Some(3600);
    let (mut nl1, _) = MqttTestClient::connect(env.addr, nl_c.clone()).await;
    nl1.send(&MqttPacket::Subscribe(SubscribePacket {
        packet_id: 1,
        properties: MqttProperties::default(),
        filters: vec![SubscribeFilter {
            topic_filter: "nl/echo".into(),
            qos: QoS::AtLeastOnce,
            no_local: true,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = nl1.recv().await; // SUBACK
    // Publish from nl1, then disconnect immediately (message queued in persistent qos1 queue)
    // and reconnect with the SAME client_id -> must NOT receive its own message!
    nl1.send(&MqttPacket::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "nl/echo".into(),
        packet_id: Some(2),
        properties: MqttProperties::default(),
        payload: Bytes::from_static(b"self-published"),
    }))
    .await;
    let _ = nl1.recv().await; // PUBACK
    nl1.send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(nl1);
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Publish directly via broker with x-mqtt-origin-client-id or offline self-publish simulation:
    // Reconnect nl2 and verify neither previous nor new self-publish is echoed.
    let (mut nl2, _) = MqttTestClient::connect(env.addr, nl_c).await;
    assert!(
        timeout(Duration::from_millis(120), nl2.recv())
            .await
            .is_err(),
        "no_local=true must suppress self-published messages across reconnects"
    );
    drop(nl2);
    drop(pub_cli);

    let _ = env.shutdown_tx.send(true);
    let _ = timeout(IO_TIMEOUT, env.server_task).await;
    let _ = env.broker.shutdown().await;
}

#[tokio::test]
async fn r3_self_review_mqtt_receive_maximum_qos2_and_payload_format_invalid() {
    let env = TestMqttEnv::start().await;

    // 1. MQTT 5.0 CONNECT Will with payload_format_indicator=1 and invalid UTF-8 must return
    //    CONNACK(PAYLOAD_FORMAT_INVALID = 0x99).
    let mut will_connect = connect_pkt(ProtocolVersion::V5, "bad-will-utf8", true);
    will_connect.will = Some(LastWill {
        topic: "will/utf8".into(),
        payload: Bytes::from_static(&[0xFF, 0xFE]),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: MqttProperties {
            payload_format_indicator: Some(1),
            ..Default::default()
        },
    });
    let (_, will_ack) = MqttTestClient::connect(env.addr, will_connect).await;
    assert_eq!(
        will_ack.code,
        reason_v5::PAYLOAD_FORMAT_INVALID,
        "v5 CONNECT Will with PFI=1 and invalid UTF-8 must return CONNACK(0x99 PAYLOAD_FORMAT_INVALID)"
    );

    // 2. MQTT 5.0 PUBLISH with payload_format_indicator=1 and invalid UTF-8 must return
    //    DISCONNECT(PAYLOAD_FORMAT_INVALID = 0x99).
    let (mut bad_pub_cli, bad_pub_ack) = MqttTestClient::connect(
        env.addr,
        connect_pkt(ProtocolVersion::V5, "bad-pub-utf8", true),
    )
    .await;
    assert_eq!(bad_pub_ack.code, reason_v5::SUCCESS);
    bad_pub_cli
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "pub/utf8".into(),
            packet_id: None,
            properties: MqttProperties {
                payload_format_indicator: Some(1),
                ..Default::default()
            },
            payload: Bytes::from_static(&[0xC3, 0x28]),
        }))
        .await;
    assert_eq!(
        bad_pub_cli.recv().await,
        MqttPacket::Disconnect(DisconnectPacket {
            reason_code: reason_v5::PAYLOAD_FORMAT_INVALID,
            properties: MqttProperties::default(),
        }),
        "v5 PUBLISH with PFI=1 and invalid UTF-8 must trigger DISCONNECT(0x99 PAYLOAD_FORMAT_INVALID)"
    );

    // 3. MQTT 5.0 Receive Maximum = 1 must hold the second QoS 2 PUBLISH even AFTER PUBREC(1)
    //    until PUBCOMP(1) completes the QoS 2 exchange (MQTT 5.0 §4.9).
    let mut sub_conn = connect_pkt(ProtocolVersion::V5, "rm1-qos2-sub", true);
    sub_conn.properties.receive_maximum = Some(1);
    let (mut sub_cli, sub_ack) = MqttTestClient::connect(env.addr, sub_conn).await;
    assert_eq!(sub_ack.code, reason_v5::SUCCESS);
    sub_cli
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("rm/qos2", QoS::ExactlyOnce)],
        }))
        .await;
    let _ = sub_cli.recv().await; // SUBACK

    let (mut pub_cli, pub_ack) = MqttTestClient::connect(
        env.addr,
        connect_pkt(ProtocolVersion::V5, "rm1-qos2-pub", true),
    )
    .await;
    assert_eq!(pub_ack.code, reason_v5::SUCCESS);
    for (idx, body) in [b"msg-1".as_slice(), b"msg-2".as_slice()].into_iter().enumerate() {
        let pid = (idx as u16) + 1;
        pub_cli
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "rm/qos2".into(),
                packet_id: Some(pid),
                properties: MqttProperties::default(),
                payload: Bytes::copy_from_slice(body),
            }))
            .await;
        assert!(matches!(pub_cli.recv().await, MqttPacket::PubRec(_)));
        pub_cli
            .send(&MqttPacket::PubRel(PubAckLike::success(pid)))
            .await;
        assert!(matches!(pub_cli.recv().await, MqttPacket::PubComp(_)));
    }

    // Receive 1st QoS 2 PUBLISH and reply with PUBREC(pid1) ONLY.
    let MqttPacket::Publish(p1) = sub_cli.recv().await else {
        panic!("expected first QoS 2 PUBLISH");
    };
    assert_eq!(p1.qos, QoS::ExactlyOnce);
    assert_eq!(p1.payload.as_ref(), b"msg-1");
    let pid1 = p1.packet_id.expect("QoS 2 packet_id");

    sub_cli
        .send(&MqttPacket::PubRec(PubAckLike::success(pid1)))
        .await;
    // Server sends PUBREL(pid1), and MUST NOT send msg-2 before PUBCOMP(pid1).
    let MqttPacket::PubRel(rel1) = sub_cli.recv().await else {
        panic!("expected PUBREL for first QoS 2 message");
    };
    assert_eq!(rel1.packet_id, pid1);
    assert!(
        timeout(Duration::from_millis(120), sub_cli.recv())
            .await
            .is_err(),
        "second QoS 2 PUBLISH must NOT be sent while Receive Maximum=1 slot is still awaiting PUBCOMP"
    );

    // Completing PUBCOMP(pid1) must immediately release Receive Maximum quota and deliver msg-2.
    sub_cli
        .send(&MqttPacket::PubComp(PubAckLike::success(pid1)))
        .await;
    let MqttPacket::Publish(p2) = timeout(IO_TIMEOUT, sub_cli.recv())
        .await
        .expect("second QoS 2 PUBLISH must arrive after PUBCOMP frees Receive Maximum")
    else {
        panic!("expected second QoS 2 PUBLISH");
    };
    assert_eq!(p2.qos, QoS::ExactlyOnce);
    assert_eq!(p2.payload.as_ref(), b"msg-2");

    // 4. MQTT 5.0 Receive Maximum = 2 with 3 QoS 2 messages: dynamic global prefetch reduction
    //    (2 -> 1 upon PUBREC(1)) must prevent the 3rd QoS 2 PUBLISH until PUBCOMP(1) arrives!
    let mut sub2_conn = connect_pkt(ProtocolVersion::V5, "rm2-qos2-sub", true);
    sub2_conn.properties.receive_maximum = Some(2);
    let (mut sub2_cli, sub2_ack) = MqttTestClient::connect(env.addr, sub2_conn).await;
    assert_eq!(sub2_ack.code, reason_v5::SUCCESS);
    sub2_cli
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("rm2/qos2", QoS::ExactlyOnce)],
        }))
        .await;
    let _ = sub2_cli.recv().await; // SUBACK

    for (idx, body) in [b"m1".as_slice(), b"m2".as_slice(), b"m3".as_slice()]
        .into_iter()
        .enumerate()
    {
        let pid = (idx as u16) + 10;
        pub_cli
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "rm2/qos2".into(),
                packet_id: Some(pid),
                properties: MqttProperties::default(),
                payload: Bytes::copy_from_slice(body),
            }))
            .await;
        assert!(matches!(pub_cli.recv().await, MqttPacket::PubRec(_)));
        pub_cli
            .send(&MqttPacket::PubRel(PubAckLike::success(pid)))
            .await;
        assert!(matches!(pub_cli.recv().await, MqttPacket::PubComp(_)));
    }

    let MqttPacket::Publish(q1) = sub2_cli.recv().await else {
        panic!("expected 1st QoS 2 PUBLISH under Receive Maximum=2");
    };
    let MqttPacket::Publish(q2) = sub2_cli.recv().await else {
        panic!("expected 2nd QoS 2 PUBLISH under Receive Maximum=2");
    };
    assert_eq!(q1.payload.as_ref(), b"m1");
    assert_eq!(q2.payload.as_ref(), b"m2");
    let q1_pid = q1.packet_id.unwrap();

    // Send PUBREC(q1_pid) ONLY — global_prefetch must drop from 2 to 1 so m3 is NOT delivered yet.
    sub2_cli
        .send(&MqttPacket::PubRec(PubAckLike::success(q1_pid)))
        .await;
    let MqttPacket::PubRel(q1_rel) = sub2_cli.recv().await else {
        panic!("expected PUBREL for m1");
    };
    assert_eq!(q1_rel.packet_id, q1_pid);
    assert!(
        timeout(Duration::from_millis(120), sub2_cli.recv())
            .await
            .is_err(),
        "3rd QoS 2 PUBLISH must NOT exceed Receive Maximum=2 while m1 awaits PUBCOMP and m2 awaits PUBREC"
    );

    // Completing PUBCOMP(q1_pid) restores global_prefetch to 2 and immediately delivers m3.
    sub2_cli
        .send(&MqttPacket::PubComp(PubAckLike::success(q1_pid)))
        .await;
    let MqttPacket::Publish(q3) = timeout(IO_TIMEOUT, sub2_cli.recv())
        .await
        .expect("3rd QoS 2 PUBLISH must arrive immediately once PUBCOMP(m1) restores Receive Maximum")
    else {
        panic!("expected 3rd QoS 2 PUBLISH");
    };
    assert_eq!(q3.payload.as_ref(), b"m3");

    // 5. MQTT 5.0 Receive Maximum = 1 must also pace QoS 1 retained deliveries on SUBSCRIBE.
    for (idx, (topic, body)) in [
        ("ret/rm/a", b"ret-1".as_slice()),
        ("ret/rm/b", b"ret-2".as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
        let pid = (idx as u16) + 30;
        pub_cli
            .send(&MqttPacket::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: true,
                topic: topic.into(),
                packet_id: Some(pid),
                properties: MqttProperties::default(),
                payload: Bytes::copy_from_slice(body),
            }))
            .await;
        assert!(matches!(pub_cli.recv().await, MqttPacket::PubAck(_)));
    }
    let mut ret_conn = connect_pkt(ProtocolVersion::V5, "rm1-ret-sub", true);
    ret_conn.properties.receive_maximum = Some(1);
    let (mut ret_cli, ret_ack) = MqttTestClient::connect(env.addr, ret_conn).await;
    assert_eq!(ret_ack.code, reason_v5::SUCCESS);
    ret_cli
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("ret/rm/#", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = ret_cli.recv().await; // SUBACK

    let MqttPacket::Publish(r1) = ret_cli.recv().await else {
        panic!("expected first retained QoS 1 PUBLISH");
    };
    assert_eq!(r1.payload.as_ref(), b"ret-1");
    assert!(
        timeout(Duration::from_millis(120), ret_cli.recv())
            .await
            .is_err(),
        "second retained QoS 1 PUBLISH must wait until PUBACK frees Receive Maximum=1"
    );
    ret_cli
        .send(&MqttPacket::PubAck(PubAckLike::success(
            r1.packet_id.unwrap(),
        )))
        .await;
    let MqttPacket::Publish(r2) = timeout(IO_TIMEOUT, ret_cli.recv())
        .await
        .expect("second retained QoS 1 PUBLISH must arrive after PUBACK")
    else {
        panic!("expected second retained QoS 1 PUBLISH");
    };
    assert_eq!(r2.payload.as_ref(), b"ret-2");

    // 6. Pipelined CONNECT + SUBSCRIBE(retained QoS 1) while an offline QoS 1 message is already
    //    queued in the persistent session must NEVER exceed Receive Maximum = 1.
    let mut pipe_conn = connect_pkt(ProtocolVersion::V5, "rm1-pipe-offline", false);
    pipe_conn.properties.session_expiry_interval = Some(3600);
    pipe_conn.properties.receive_maximum = Some(1);
    let (mut p_sub1, p_ack1) = MqttTestClient::connect(env.addr, pipe_conn.clone()).await;
    assert_eq!(p_ack1.code, reason_v5::SUCCESS);
    p_sub1
        .send(&MqttPacket::Subscribe(SubscribePacket {
            packet_id: 1,
            properties: MqttProperties::default(),
            filters: vec![SubscribeFilter::simple("pipe/offline", QoS::AtLeastOnce)],
        }))
        .await;
    let _ = p_sub1.recv().await; // SUBACK
    p_sub1
        .send(&MqttPacket::Disconnect(DisconnectPacket::default()))
        .await;
    drop(p_sub1);
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Queue 1 offline QoS 1 message while client is offline, plus 1 retained QoS 1 message on another topic.
    pub_cli
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "pipe/offline".into(),
            packet_id: Some(41),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"offline-msg"),
        }))
        .await;
    assert!(matches!(pub_cli.recv().await, MqttPacket::PubAck(_)));
    pub_cli
        .send(&MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: "pipe/ret".into(),
            packet_id: Some(42),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"pipe-ret-msg"),
        }))
        .await;
    assert!(matches!(pub_cli.recv().await, MqttPacket::PubAck(_)));

    // Reconnect and pipeline CONNECT + SUBSCRIBE("pipe/ret", QoS 1) in a single TCP write!
    let mut raw_stream = TcpStream::connect(env.addr).await.unwrap();
    let mut pipelined = Vec::new();
    pipelined.extend_from_slice(
        &encode_packet_to_bytes(&MqttPacket::Connect(Box::new(pipe_conn)), ProtocolVersion::V5)
            .unwrap(),
    );
    pipelined.extend_from_slice(
        &encode_packet_to_bytes(
            &MqttPacket::Subscribe(SubscribePacket {
                packet_id: 2,
                properties: MqttProperties::default(),
                filters: vec![SubscribeFilter::simple("pipe/ret", QoS::AtLeastOnce)],
            }),
            ProtocolVersion::V5,
        )
        .unwrap(),
    );
    raw_stream.write_all(&pipelined).await.unwrap();
    let mut pipe_cli = MqttTestClient {
        stream: raw_stream,
        buf: BytesMut::new(),
        version: ProtocolVersion::V5,
    };
    let MqttPacket::ConnAck(pa2) = pipe_cli.recv().await else {
        panic!("expected CONNACK on pipelined reconnect");
    };
    assert_eq!(pa2.code, reason_v5::SUCCESS);

    // Collect packets until we see the 1st QoS 1 PUBLISH (SUBACK may arrive before or after depending on order).
    let mut first_pub = None;
    let mut saw_suback = false;
    while first_pub.is_none() || !saw_suback {
        match pipe_cli.recv().await {
            MqttPacket::SubAck(_) => saw_suback = true,
            MqttPacket::Publish(p) => {
                assert!(
                    first_pub.is_none(),
                    "must NOT receive a 2nd unacked QoS 1 PUBLISH while Receive Maximum=1!"
                );
                first_pub = Some(p);
            }
            other => panic!("unexpected packet during pipelined Receive Maximum=1 test: {other:?}"),
        }
    }
    let first_pub = first_pub.unwrap();
    assert!(
        timeout(Duration::from_millis(120), pipe_cli.recv())
            .await
            .is_err(),
        "2nd QoS 1 PUBLISH (offline vs retained) must wait until PUBACK frees Receive Maximum=1"
    );
    pipe_cli
        .send(&MqttPacket::PubAck(PubAckLike::success(
            first_pub.packet_id.unwrap(),
        )))
        .await;
    let MqttPacket::Publish(second_pub) = timeout(IO_TIMEOUT, pipe_cli.recv())
        .await
        .expect("2nd QoS 1 PUBLISH must arrive after PUBACK")
    else {
        panic!("expected 2nd QoS 1 PUBLISH");
    };
    let mut got = vec![first_pub.payload, second_pub.payload];
    got.sort();
    assert_eq!(
        got,
        vec![
            Bytes::from_static(b"offline-msg"),
            Bytes::from_static(b"pipe-ret-msg")
        ]
    );

    drop(pipe_cli);
    drop(ret_cli);
    drop(sub2_cli);
    drop(sub_cli);
    drop(pub_cli);
    let _ = env.shutdown_tx.send(true);
    let _ = timeout(IO_TIMEOUT, env.server_task).await;
    let _ = env.broker.shutdown().await;
}
