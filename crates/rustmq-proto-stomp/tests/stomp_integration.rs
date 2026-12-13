use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ConnectionRegistration, ExchangeDeclareOptions, FieldTable, FieldValue,
    PublishRequest, QueueDeclareOptions, RabbitMqBroker,
};
use rustmq_proto_stomp::{
    STOMP_SERVER_HEADER, StompCommand, StompFrame, StompPacket, StompVersion,
    parse_frame_with_version, serialize_frame, start_stomp_server,
};
use rustmq_storage::StorageHub;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

struct TestHarness {
    addr: SocketAddr,
    broker: Arc<RabbitMqBroker>,
    _storage: Arc<StorageHub>,
    _dir: TempDir,
    shutdown_tx: watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<()>,
}

impl TestHarness {
    async fn start() -> Self {
        let dir = TempDir::new().expect("tempdir");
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

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let broker_ref = Arc::clone(&broker);
        let server_task = tokio::spawn(async move {
            start_stomp_server(listener, broker_ref, shutdown_rx)
                .await
                .unwrap();
        });

        Self {
            addr,
            broker,
            _storage: storage,
            _dir: dir,
            shutdown_tx,
            server_task,
        }
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(2), self.server_task).await;
        let _ = self.broker.shutdown().await;
    }
}

struct StompTestClient {
    stream: TcpStream,
    buf: BytesMut,
    version: StompVersion,
}

impl StompTestClient {
    async fn connect_raw(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            buf: BytesMut::with_capacity(4096),
            version: StompVersion::V1_2,
        }
    }

    async fn connect_v12(addr: SocketAddr) -> (Self, StompFrame) {
        let mut client = Self::connect_raw(addr).await;
        let connect = StompFrame::new(StompCommand::Connect)
            .with_header("accept-version", "1.0,1.1,1.2")
            .with_header("host", "/")
            .with_header("login", "guest")
            .with_header("passcode", "guest")
            .with_header("heart-beat", "0,0");
        client.send_frame(&connect).await;
        let connected = client.read_frame().await;
        assert_eq!(connected.command, StompCommand::Connected);
        (client, connected)
    }

    async fn send_frame(&mut self, frame: &StompFrame) {
        let wire = serialize_frame(frame, self.version);
        self.stream.write_all(&wire).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    /// Read the next non-heartbeat STOMP frame (panics on timeout or EOF).
    async fn read_frame(&mut self) -> StompFrame {
        self.try_read_frame(Duration::from_secs(3))
            .await
            .expect("expected STOMP frame before timeout")
    }

    async fn try_read_frame(&mut self, timeout: Duration) -> Option<StompFrame> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match parse_frame_with_version(&mut self.buf, self.version).unwrap() {
                Some(StompPacket::Heartbeat) => continue,
                Some(StompPacket::Frame(frame)) => return Some(frame),
                None => {}
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, self.stream.read_buf(&mut self.buf)).await {
                Ok(Ok(0)) => return None,
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => return None,
            }
        }
    }

    async fn try_read_packet(&mut self, timeout: Duration) -> Option<StompPacket> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(pkt) = parse_frame_with_version(&mut self.buf, self.version).unwrap() {
                return Some(pkt);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, self.stream.read_buf(&mut self.buf)).await {
                Ok(Ok(0)) => return None,
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => return None,
            }
        }
    }

    async fn wait_eof(&mut self, timeout: Duration) -> bool {
        let mut tmp = [0u8; 64];
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match tokio::time::timeout(remaining, self.stream.read(&mut tmp)).await {
                Ok(Ok(0)) => return true,
                Ok(Ok(_)) => continue,
                Ok(Err(_)) => return true,
                Err(_) => return false,
            }
        }
    }
}

/// 1. Exhaustive STOMP 1.2 frame codec test: header escaping, binary payload with `\0` via
///    `content-length`, NUL-terminated payload, `\r\n` EOLs, heartbeats, and fragmented reads.
#[test]
fn stomp_1_2_codec_escaping_binary_nul_and_heartbeats() {
    let binary_payload = Bytes::from_static(b"\x00header\x00middle\xff\xfe\x00tail");
    let frame = StompFrame::new(StompCommand::Message)
        .with_header("subscription", "sub:1\\a")
        .with_header("message-id", "m-1")
        .with_header("destination", "/queue/bin")
        .with_header("x-escaped", "colon:slash\\lf\ncr\rend")
        .with_body(binary_payload.clone());

    let encoded = serialize_frame(&frame, StompVersion::V1_2);
    let encoded_text = String::from_utf8_lossy(&encoded);
    assert!(encoded_text.contains(r"subscription:sub\c1\\a"));
    assert!(encoded_text.contains(r"x-escaped:colon\cslash\\lf\ncr\rend"));
    assert!(encoded_text.contains(&format!("content-length:{}", binary_payload.len())));

    // Feed 1 byte at a time with leading heartbeats and CRLF line endings.
    let mut stream = Vec::new();
    stream.extend_from_slice(b"\n\r\n");
    stream.extend_from_slice(&encoded);
    stream.extend_from_slice(b"SEND\r\ndestination:/queue/txt\r\n\r\nplain text\x00\r\n");

    let mut buf = BytesMut::new();
    let mut packets = Vec::new();
    for &b in &stream {
        buf.extend_from_slice(&[b]);
        while let Some(pkt) = parse_frame_with_version(&mut buf, StompVersion::V1_2).unwrap() {
            packets.push(pkt);
        }
    }
    assert!(buf.is_empty());
    assert_eq!(packets.len(), 5);
    assert_eq!(packets[0], StompPacket::Heartbeat);
    assert_eq!(packets[1], StompPacket::Heartbeat);

    let StompPacket::Frame(decoded_msg) = &packets[2] else {
        panic!("expected MESSAGE frame");
    };
    assert_eq!(decoded_msg.command, StompCommand::Message);
    assert_eq!(decoded_msg.header("subscription"), Some("sub:1\\a"));
    assert_eq!(
        decoded_msg.header("x-escaped"),
        Some("colon:slash\\lf\ncr\rend")
    );
    assert_eq!(decoded_msg.body, binary_payload);

    let StompPacket::Frame(decoded_send) = &packets[3] else {
        panic!("expected SEND frame");
    };
    assert_eq!(decoded_send.command, StompCommand::Send);
    assert_eq!(decoded_send.body.as_ref(), b"plain text");
    assert_eq!(packets[4], StompPacket::Heartbeat);
}

/// 2. Full live TCP STOMP 1.2 session:
///    CONNECT auth -> SUBSCRIBE (/queue/stomp.q with ack:client-individual) -> SEND with receipt:r1
///    -> RECEIPT & MESSAGE -> ACK -> NACK (requeue) -> BEGIN/SEND/ABORT (discarded)
///    -> BEGIN/SEND/COMMIT (delivered) -> /topic/news.* pub/sub -> DISCONNECT with receipt:bye.
#[tokio::test]
async fn live_tcp_stomp_1_2_full_lifecycle() {
    let h = TestHarness::start().await;
    let (mut client, connected) = StompTestClient::connect_v12(h.addr).await;

    assert_eq!(connected.header("version"), Some("1.2"));
    assert_eq!(connected.header("server"), Some(STOMP_SERVER_HEADER));
    assert_eq!(connected.header("heart-beat"), Some("0,0"));
    assert!(connected.header("session").is_some_and(|s| !s.is_empty()));

    // SUBSCRIBE to /queue/stomp.q with ack:client-individual
    client
        .send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "sub-q")
                .with_header("destination", "/queue/stomp.q")
                .with_header("ack", "client-individual")
                .with_header("receipt", "r-sub"),
        )
        .await;
    let sub_receipt = client.read_frame().await;
    assert_eq!(sub_receipt.command, StompCommand::Receipt);
    assert_eq!(sub_receipt.header("receipt-id"), Some("r-sub"));

    // SEND with receipt:r1
    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/stomp.q")
                .with_header("receipt", "r1")
                .with_header("content-type", "text/plain")
                .with_header("x-tag", "first:msg")
                .with_body(Bytes::from_static(b"hello stomp 1.2")),
        )
        .await;

    let f1 = client.read_frame().await;
    let f2 = client.read_frame().await;
    let (receipt1, msg1) = if f1.command == StompCommand::Receipt {
        (f1, f2)
    } else {
        (f2, f1)
    };
    assert_eq!(receipt1.command, StompCommand::Receipt);
    assert_eq!(receipt1.header("receipt-id"), Some("r1"));
    assert_eq!(msg1.command, StompCommand::Message);
    assert_eq!(msg1.header("subscription"), Some("sub-q"));
    assert_eq!(msg1.header("destination"), Some("/queue/stomp.q"));
    assert_eq!(msg1.header("content-type"), Some("text/plain"));
    assert_eq!(msg1.header("x-tag"), Some("first:msg"));
    assert_eq!(msg1.header("content-length"), Some("15"));
    assert_eq!(msg1.header("redelivered"), Some("false"));
    assert_eq!(msg1.body.as_ref(), b"hello stomp 1.2");
    let ack1 = msg1.header("ack").expect("STOMP 1.2 ack token").to_owned();
    assert_eq!(
        msg1.header("message-id"),
        Some(ack1.as_str()),
        "RabbitMQ STOMP 1.2 uses the same per-delivery token for both ack and message-id"
    );

    // ACK msg1
    client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", ack1)
                .with_header("receipt", "r-ack1"),
        )
        .await;
    let ack_rcpt = client.read_frame().await;
    assert_eq!(ack_rcpt.command, StompCommand::Receipt);
    assert_eq!(ack_rcpt.header("receipt-id"), Some("r-ack1"));

    // SEND msg2 -> NACK (default requeue=true) -> verify redelivered -> ACK
    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/stomp.q")
                .with_body(Bytes::from_static(b"retry-me")),
        )
        .await;
    let msg2 = client.read_frame().await;
    assert_eq!(msg2.command, StompCommand::Message);
    assert_eq!(msg2.body.as_ref(), b"retry-me");
    assert_eq!(msg2.header("redelivered"), Some("false"));
    let ack2 = msg2.header("ack").unwrap().to_owned();

    client
        .send_frame(&StompFrame::new(StompCommand::Nack).with_header("id", ack2))
        .await;
    let msg2_redelivered = client.read_frame().await;
    assert_eq!(msg2_redelivered.command, StompCommand::Message);
    assert_eq!(msg2_redelivered.body.as_ref(), b"retry-me");
    assert_eq!(msg2_redelivered.header("redelivered"), Some("true"));
    let ack2_redel = msg2_redelivered.header("ack").unwrap().to_owned();

    client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", ack2_redel)
                .with_header("receipt", "r-ack2"),
        )
        .await;
    assert_eq!(
        client.read_frame().await.header("receipt-id"),
        Some("r-ack2")
    );

    // SEND msg3 -> NACK with requeue:false -> must NOT redeliver!
    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/stomp.q")
                .with_body(Bytes::from_static(b"drop-me")),
        )
        .await;
    let msg3 = client.read_frame().await;
    assert_eq!(msg3.body.as_ref(), b"drop-me");
    let ack3 = msg3.header("ack").unwrap().to_owned();
    client
        .send_frame(
            &StompFrame::new(StompCommand::Nack)
                .with_header("id", ack3)
                .with_header("requeue", "false")
                .with_header("receipt", "r-nack-drop"),
        )
        .await;
    assert_eq!(
        client.read_frame().await.header("receipt-id"),
        Some("r-nack-drop")
    );
    assert!(
        client
            .try_read_frame(Duration::from_millis(100))
            .await
            .is_none(),
        "NACK with requeue:false must not redeliver"
    );

    // BEGIN -> SEND -> ABORT (must be discarded!)
    client
        .send_frame(
            &StompFrame::new(StompCommand::Begin)
                .with_header("transaction", "tx-abort")
                .with_header("receipt", "r-begin-a"),
        )
        .await;
    assert_eq!(
        client.read_frame().await.header("receipt-id"),
        Some("r-begin-a")
    );

    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/stomp.q")
                .with_header("transaction", "tx-abort")
                .with_body(Bytes::from_static(b"discarded-tx")),
        )
        .await;

    client
        .send_frame(
            &StompFrame::new(StompCommand::Abort)
                .with_header("transaction", "tx-abort")
                .with_header("receipt", "r-abort"),
        )
        .await;
    assert_eq!(
        client.read_frame().await.header("receipt-id"),
        Some("r-abort")
    );
    assert!(
        client
            .try_read_frame(Duration::from_millis(120))
            .await
            .is_none(),
        "aborted transaction message must NOT be delivered"
    );

    // BEGIN -> SEND -> COMMIT (must be delivered!)
    client
        .send_frame(
            &StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-commit"),
        )
        .await;
    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/stomp.q")
                .with_header("transaction", "tx-commit")
                .with_body(Bytes::from_static(b"committed-tx")),
        )
        .await;
    // Nothing delivered before COMMIT.
    assert!(
        client
            .try_read_frame(Duration::from_millis(80))
            .await
            .is_none(),
        "uncommitted transaction message must wait for COMMIT"
    );

    client
        .send_frame(
            &StompFrame::new(StompCommand::Commit)
                .with_header("transaction", "tx-commit")
                .with_header("receipt", "r-commit"),
        )
        .await;

    let c1 = client.read_frame().await;
    let c2 = client.read_frame().await;
    let (commit_rcpt, tx_msg) = if c1.command == StompCommand::Receipt {
        (c1, c2)
    } else {
        (c2, c1)
    };
    assert_eq!(commit_rcpt.header("receipt-id"), Some("r-commit"));
    assert_eq!(tx_msg.command, StompCommand::Message);
    assert_eq!(tx_msg.body.as_ref(), b"committed-tx");
    let tx_ack = tx_msg.header("ack").unwrap().to_owned();
    client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", tx_ack)
                .with_header("receipt", "r-ack-tx"),
        )
        .await;
    assert_eq!(
        client.read_frame().await.header("receipt-id"),
        Some("r-ack-tx")
    );

    // /topic/news.* pub/sub
    client
        .send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "sub-news")
                .with_header("destination", "/topic/news.*")
                .with_header("ack", "auto")
                .with_header("receipt", "r-sub-news"),
        )
        .await;
    assert_eq!(
        client.read_frame().await.header("receipt-id"),
        Some("r-sub-news")
    );

    // Non-matching topic should not be delivered.
    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/topic/weather.rain")
                .with_body(Bytes::from_static(b"umbrella")),
        )
        .await;
    // Matching topic should be delivered.
    client
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/topic/news.tech")
                .with_body(Bytes::from_static(b"rustmq rocks")),
        )
        .await;

    let news_msg = client.read_frame().await;
    assert_eq!(news_msg.command, StompCommand::Message);
    assert_eq!(news_msg.header("subscription"), Some("sub-news"));
    assert_eq!(news_msg.header("destination"), Some("/topic/news.tech"));
    assert_eq!(news_msg.body.as_ref(), b"rustmq rocks");

    // DISCONNECT with receipt:bye
    client
        .send_frame(&StompFrame::new(StompCommand::Disconnect).with_header("receipt", "bye"))
        .await;
    let bye_rcpt = client.read_frame().await;
    assert_eq!(bye_rcpt.command, StompCommand::Receipt);
    assert_eq!(bye_rcpt.header("receipt-id"), Some("bye"));
    assert!(client.wait_eof(Duration::from_secs(2)).await);

    h.shutdown().await;
}

/// 3. Cross-protocol proof: STOMP client sends binary payload + AMQP properties + custom headers
///    to `/queue/cross.stomp`, and AMQP `basic_get` reads the exact payload and headers.
///    Also verifies the reverse direction (AMQP `basic_publish` -> STOMP `MESSAGE`).
#[tokio::test]
async fn cross_protocol_stomp_to_amqp_and_back() {
    let h = TestHarness::start().await;
    let (mut stomp, _) = StompTestClient::connect_v12(h.addr).await;

    let binary_payload = Bytes::from_static(b"bin\x00payload\x01\x02\x00end");
    stomp
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/cross.stomp")
                .with_header("content-type", "application/octet-stream")
                .with_header("correlation-id", "corr-777")
                .with_header("reply-to", "/queue/replies")
                .with_header("persistent", "true")
                .with_header("priority", "6")
                .with_header("expiration", "60000")
                .with_header("x-tenant", "acme")
                .with_header("x-colon", "a:b\\c")
                .with_header("receipt", "cross-r1")
                .with_body(binary_payload.clone()),
        )
        .await;
    let rcpt = stomp.read_frame().await;
    assert_eq!(rcpt.command, StompCommand::Receipt);
    assert_eq!(rcpt.header("receipt-id"), Some("cross-r1"));

    // Open an AMQP connection + channel directly on the shared RabbitMqBroker and call basic_get.
    let amqp_conn = h.broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 5672,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 0,
    });
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    h.broker.open_channel(amqp_conn, 1, ev_tx).unwrap();

    let got = h
        .broker
        .basic_get(amqp_conn, 1, "cross.stomp", true)
        .await
        .unwrap()
        .expect("AMQP basic_get should read STOMP message");

    assert_eq!(got.body, binary_payload);
    assert_eq!(got.exchange, "");
    assert_eq!(got.routing_key, "cross.stomp");
    assert_eq!(
        got.properties.content_type.as_deref(),
        Some("application/octet-stream")
    );
    assert_eq!(got.properties.correlation_id.as_deref(), Some("corr-777"));
    assert_eq!(got.properties.reply_to.as_deref(), Some("/queue/replies"));
    assert_eq!(got.properties.delivery_mode, Some(2));
    assert_eq!(got.properties.priority, Some(6));
    assert_eq!(got.properties.expiration.as_deref(), Some("60000"));
    let hdrs = got.properties.headers.expect("custom AMQP headers");
    assert_eq!(
        hdrs.get("x-tenant"),
        Some(&FieldValue::LongString("acme".into()))
    );
    assert_eq!(
        hdrs.get("x-colon"),
        Some(&FieldValue::LongString("a:b\\c".into()))
    );

    // Reverse direction: AMQP publishes -> STOMP subscriber receives.
    stomp
        .send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "sub-from-amqp")
                .with_header("destination", "/queue/cross.amqp")
                .with_header("ack", "auto")
                .with_header("receipt", "sub-amqp-r"),
        )
        .await;
    assert_eq!(
        stomp.read_frame().await.header("receipt-id"),
        Some("sub-amqp-r")
    );

    let mut amqp_headers = FieldTable::new();
    amqp_headers.insert("x-num".into(), FieldValue::LongInt(42));
    amqp_headers.insert("x-flag".into(), FieldValue::Bool(true));
    amqp_headers.insert("x-origin".into(), FieldValue::LongString("amqp:0-9-1".into()));

    h.broker
        .basic_publish(
            amqp_conn,
            1,
            PublishRequest {
                exchange: String::new(),
                routing_key: "cross.amqp".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    content_type: Some("application/json".into()),
                    correlation_id: Some("amqp-corr".into()),
                    delivery_mode: Some(2),
                    priority: Some(3),
                    headers: Some(amqp_headers),
                    ..Default::default()
                },
                body: Bytes::from_static(b"{\"from\":\"amqp\"}"),
            },
        )
        .await
        .unwrap();

    let delivered = stomp.read_frame().await;
    assert_eq!(delivered.command, StompCommand::Message);
    assert_eq!(delivered.header("destination"), Some("/queue/cross.amqp"));
    assert_eq!(delivered.header("content-type"), Some("application/json"));
    assert_eq!(delivered.header("correlation-id"), Some("amqp-corr"));
    assert_eq!(delivered.header("persistent"), Some("true"));
    assert_eq!(delivered.header("priority"), Some("3"));
    assert_eq!(delivered.header("x-num"), Some("42"));
    assert_eq!(delivered.header("x-flag"), Some("true"));
    assert_eq!(delivered.header("x-origin"), Some("amqp:0-9-1"));
    assert_eq!(delivered.body.as_ref(), b"{\"from\":\"amqp\"}");

    h.broker.close_connection(amqp_conn);
    h.shutdown().await;
}

/// 4. RabbitMQ destination mapping: `/amq/queue/{name}`, `/exchange/{ex}/{rk}`,
///    `/exchange/{ex}`, and `/temp-queue/{name}` request-reply.
#[tokio::test]
async fn destinations_amq_queue_exchange_and_temp_queue_rpc() {
    let h = TestHarness::start().await;

    // `/amq/queue/missing` MUST fail with ERROR on both SUBSCRIBE and SEND without auto-declaring.
    {
        let (mut bad, _) = StompTestClient::connect_v12(h.addr).await;
        bad.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "s1")
                .with_header("destination", "/amq/queue/does.not.exist")
                .with_header("receipt", "err-r1"),
        )
        .await;
        let err = bad.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("receipt-id"), Some("err-r1"));
        assert!(bad.wait_eof(Duration::from_secs(2)).await);
        assert!(h.broker.get_queue_stats("/", "does.not.exist").is_none());

        let (mut bad_send, _) = StompTestClient::connect_v12(h.addr).await;
        bad_send
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/amq/queue/does.not.exist")
                    .with_header("receipt", "err-r2")
                    .with_body(Bytes::from_static(b"nope")),
            )
            .await;
        let err = bad_send.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("receipt-id"), Some("err-r2"));
        assert!(bad_send.wait_eof(Duration::from_secs(2)).await);
        assert!(h.broker.get_queue_stats("/", "does.not.exist").is_none());
    }

    // Pre-declare queue and custom exchanges via broker.
    h.broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "existing.amq.q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    h.broker
        .declare_exchange(
            Some("guest"),
            "/",
            "custom.direct",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    h.broker
        .declare_exchange(
            Some("guest"),
            "/",
            "custom.fanout",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();

    let (mut c1, _) = StompTestClient::connect_v12(h.addr).await;
    let (mut c2, _) = StompTestClient::connect_v12(h.addr).await;

    // `/amq/queue/existing.amq.q`
    c1.send_frame(
        &StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "amq-q")
            .with_header("destination", "/amq/queue/existing.amq.q")
            .with_header("receipt", "r-amq"),
    )
    .await;
    assert_eq!(c1.read_frame().await.header("receipt-id"), Some("r-amq"));

    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/amq/queue/existing.amq.q")
            .with_body(Bytes::from_static(b"via-amq-queue")),
    )
    .await;
    let m_amq = c1.read_frame().await;
    assert_eq!(m_amq.body.as_ref(), b"via-amq-queue");

    // `/exchange/custom.direct/rk.one` and `/exchange/custom.fanout`
    c1.send_frame(
        &StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "ex-dir")
            .with_header("destination", "/exchange/custom.direct/rk.one")
            .with_header("receipt", "r-dir"),
    )
    .await;
    assert_eq!(c1.read_frame().await.header("receipt-id"), Some("r-dir"));

    c1.send_frame(
        &StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "ex-fan")
            .with_header("destination", "/exchange/custom.fanout")
            .with_header("receipt", "r-fan"),
    )
    .await;
    assert_eq!(c1.read_frame().await.header("receipt-id"), Some("r-fan"));

    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/exchange/custom.direct/rk.one")
            .with_body(Bytes::from_static(b"direct-hit")),
    )
    .await;
    let m_dir = c1.read_frame().await;
    assert_eq!(m_dir.header("destination"), Some("/exchange/custom.direct/rk.one"));
    assert_eq!(m_dir.body.as_ref(), b"direct-hit");

    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/exchange/custom.fanout")
            .with_body(Bytes::from_static(b"fanout-hit")),
    )
    .await;
    let m_fan = c1.read_frame().await;
    assert_eq!(m_fan.header("destination"), Some("/exchange/custom.fanout"));
    assert_eq!(m_fan.body.as_ref(), b"fanout-hit");

    // `/temp-queue/rpc` request-reply between c1 (requester) and c2 (responder).
    c2.send_frame(
        &StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "rpc-srv")
            .with_header("destination", "/queue/rpc.service")
            .with_header("receipt", "r-rpc"),
    )
    .await;
    assert_eq!(c2.read_frame().await.header("receipt-id"), Some("r-rpc"));

    c1.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/rpc.service")
            .with_header("reply-to", "/temp-queue/my-replies")
            .with_header("correlation-id", "rpc-99")
            .with_body(Bytes::from_static(b"ping")),
    )
    .await;

    let req = c2.read_frame().await;
    assert_eq!(req.body.as_ref(), b"ping");
    assert_eq!(req.header("correlation-id"), Some("rpc-99"));
    let reply_dest = req
        .header("reply-to")
        .expect("responder should receive reply-to")
        .to_owned();
    assert!(reply_dest.starts_with("/reply-queue/"));
    let temp_actual_queue = reply_dest.strip_prefix("/reply-queue/").unwrap().to_owned();

    // Responder replies to the received `reply-to` destination.
    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", reply_dest)
            .with_header("correlation-id", "rpc-99")
            .with_body(Bytes::from_static(b"pong")),
    )
    .await;

    let resp = c1.read_frame().await;
    assert_eq!(resp.command, StompCommand::Message);
    assert_eq!(resp.header("destination"), Some("/temp-queue/my-replies"));
    assert_eq!(resp.header("correlation-id"), Some("rpc-99"));
    assert_eq!(resp.body.as_ref(), b"pong");

    // Disconnect requester c1 -> exclusive temp queue must be automatically deleted.
    c1.send_frame(&StompFrame::new(StompCommand::Disconnect).with_header("receipt", "c1-bye"))
        .await;
    assert_eq!(c1.read_frame().await.header("receipt-id"), Some("c1-bye"));
    assert!(h.broker.get_queue_stats("/", &temp_actual_queue).is_none());

    h.shutdown().await;
}

/// 5. QoS `prefetch-count`, cumulative `ack:client`, `UNSUBSCRIBE`, transactional `ACK`, and
///    `DISCONNECT` requeueing of unacked messages.
#[tokio::test]
async fn qos_prefetch_cumulative_ack_tx_ack_unsubscribe_and_disconnect_requeue() {
    let h = TestHarness::start().await;

    // Seed 3 messages into `/queue/qos.q` before subscribing.
    let (mut pub_client, _) = StompTestClient::connect_v12(h.addr).await;
    for i in 1..=3 {
        pub_client
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/queue/qos.q")
                    .with_header("receipt", format!("p-{i}"))
                    .with_body(Bytes::from(format!("msg-{i}"))),
            )
            .await;
        assert_eq!(
            pub_client.read_frame().await.header("receipt-id"),
            Some(format!("p-{i}").as_str())
        );
    }

    // Subscribe with `prefetch-count:1` and `ack:client-individual`.
    let (mut qos_client, _) = StompTestClient::connect_v12(h.addr).await;
    qos_client
        .send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "q-1")
                .with_header("destination", "/queue/qos.q")
                .with_header("ack", "client-individual")
                .with_header("prefetch-count", "1")
                .with_header("receipt", "sub-qos"),
        )
        .await;

    let first = qos_client.read_frame().await;
    let second = qos_client.read_frame().await;
    let (_rcpt, m1) = if first.command == StompCommand::Receipt {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(m1.body.as_ref(), b"msg-1");
    // With prefetch-count:1, msg-2 MUST NOT arrive until msg-1 is acked!
    assert!(
        qos_client
            .try_read_frame(Duration::from_millis(120))
            .await
            .is_none(),
        "prefetch-count:1 must hold back second message until first is acked"
    );

    // Transactional ACK + ABORT on msg-1 must keep msg-1 unacked (msg-2 still held back!).
    let m1_ack = m1.header("ack").unwrap().to_owned();
    qos_client
        .send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-a"))
        .await;
    qos_client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", m1_ack.clone())
                .with_header("transaction", "tx-a"),
        )
        .await;
    qos_client
        .send_frame(
            &StompFrame::new(StompCommand::Abort)
                .with_header("transaction", "tx-a")
                .with_header("receipt", "ab-a"),
        )
        .await;
    assert_eq!(
        qos_client.read_frame().await.header("receipt-id"),
        Some("ab-a")
    );
    assert!(
        qos_client
            .try_read_frame(Duration::from_millis(100))
            .await
            .is_none()
    );

    // Now transactional ACK + COMMIT on msg-1 -> unlocks msg-2 immediately!
    qos_client
        .send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-c"))
        .await;
    qos_client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", m1_ack)
                .with_header("transaction", "tx-c"),
        )
        .await;
    qos_client
        .send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-c"))
        .await;

    let m2 = qos_client.read_frame().await;
    assert_eq!(m2.body.as_ref(), b"msg-2");

    // UNSUBSCRIBE while msg-2 is acked -> msg-3 must NOT be delivered to qos_client.
    let m2_ack = m2.header("ack").unwrap().to_owned();
    qos_client
        .send_frame(
            &StompFrame::new(StompCommand::Unsubscribe)
                .with_header("id", "q-1")
                .with_header("receipt", "unsub-1"),
        )
        .await;
    assert_eq!(
        qos_client.read_frame().await.header("receipt-id"),
        Some("unsub-1")
    );
    qos_client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", m2_ack)
                .with_header("receipt", "ack-after-unsub"),
        )
        .await;
    assert_eq!(
        qos_client.read_frame().await.header("receipt-id"),
        Some("ack-after-unsub")
    );
    assert!(
        qos_client
            .try_read_frame(Duration::from_millis(100))
            .await
            .is_none(),
        "no more deliveries after UNSUBSCRIBE"
    );
    assert_eq!(
        h.broker.get_queue_stats("/", "qos.q").unwrap().messages_ready,
        1
    );

    // Now test cumulative `ack:client` + DISCONNECT requeueing of unacked messages.
    for i in 1..=3 {
        pub_client
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/queue/cumul.q")
                    .with_header("receipt", format!("c-{i}"))
                    .with_body(Bytes::from(format!("cmsg-{i}"))),
            )
            .await;
        assert_eq!(
            pub_client.read_frame().await.header("receipt-id"),
            Some(format!("c-{i}").as_str())
        );
    }

    let (mut cumul_client, _) = StompTestClient::connect_v12(h.addr).await;
    cumul_client
        .send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "cum-1")
                .with_header("destination", "/queue/cumul.q")
                .with_header("ack", "client"),
        )
        .await;
    let cm1 = cumul_client.read_frame().await;
    let cm2 = cumul_client.read_frame().await;
    let cm3 = cumul_client.read_frame().await;
    assert_eq!(cm1.body.as_ref(), b"cmsg-1");
    assert_eq!(cm2.body.as_ref(), b"cmsg-2");
    assert_eq!(cm3.body.as_ref(), b"cmsg-3");

    // Cumulative ACK on cm2 must ack BOTH cm1 and cm2, leaving ONLY cm3 unacked!
    let cm2_ack = cm2.header("ack").unwrap().to_owned();
    cumul_client
        .send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", cm2_ack)
                .with_header("receipt", "cum-ack"),
        )
        .await;
    assert_eq!(
        cumul_client.read_frame().await.header("receipt-id"),
        Some("cum-ack")
    );

    // DISCONNECT without acking cm3 -> broker must requeue ONLY cm3 with redelivered=true.
    cumul_client
        .send_frame(&StompFrame::new(StompCommand::Disconnect).with_header("receipt", "cum-bye"))
        .await;
    assert_eq!(
        cumul_client.read_frame().await.header("receipt-id"),
        Some("cum-bye")
    );

    let stats = h.broker.get_queue_stats("/", "cumul.q").unwrap();
    assert_eq!(stats.messages_ready, 1);
    assert_eq!(stats.messages_unacknowledged, 0);

    // Reconnect and confirm ONLY cmsg-3 is redelivered with redelivered:true.
    let (mut check_client, _) = StompTestClient::connect_v12(h.addr).await;
    check_client
        .send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "chk")
                .with_header("destination", "/queue/cumul.q")
                .with_header("ack", "auto"),
        )
        .await;
    let redel = check_client.read_frame().await;
    assert_eq!(redel.body.as_ref(), b"cmsg-3");
    assert_eq!(redel.header("redelivered"), Some("true"));

    h.shutdown().await;
}

/// 6. STOMP 1.0 & 1.1 compatibility (`STOMP` command, `message-id` + `subscription` ACK)
///    and authentication / vhost / version negotiation rejections.
#[tokio::test]
async fn stomp_1_0_and_1_1_ack_and_auth_rejections() {
    let h = TestHarness::start().await;

    // Bad credentials -> ERROR
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("login", "guest")
                .with_header("passcode", "wrong"),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert!(c.wait_eof(Duration::from_secs(2)).await);
    }

    // Nonexistent vhost -> ERROR
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("host", "/missing-vhost")
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert!(c.wait_eof(Duration::from_secs(2)).await);
    }

    // Unsupported version -> ERROR with `version:1.2,1.1,1.0`
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "9.9")
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("version"), Some("1.2,1.1,1.0"));
        assert!(c.wait_eof(Duration::from_secs(2)).await);
    }

    // STOMP 1.1 session using `STOMP` frame and `ACK` with `message-id` + `subscription`.
    {
        let mut c11 = StompTestClient::connect_raw(h.addr).await;
        c11.version = StompVersion::V1_1;
        c11.send_frame(
            &StompFrame::new(StompCommand::Stomp)
                .with_header("accept-version", "1.1")
                .with_header("host", "/")
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        let connected = c11.read_frame().await;
        assert_eq!(connected.command, StompCommand::Connected);
        assert_eq!(connected.header("version"), Some("1.1"));

        c11.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "sub-11")
                .with_header("destination", "/queue/v11.q")
                .with_header("ack", "client-individual"),
        )
        .await;
        c11.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/v11.q")
                .with_body(Bytes::from_static(b"stomp-1.1-msg")),
        )
        .await;
        let msg = c11.read_frame().await;
        assert_eq!(msg.body.as_ref(), b"stomp-1.1-msg");
        let mid = msg.header("message-id").unwrap().to_owned();

        // STOMP 1.1 ACK uses `message-id` + `subscription` (no `id` header).
        c11.send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("message-id", mid)
                .with_header("subscription", "sub-11")
                .with_header("receipt", "ack-11"),
        )
        .await;
        assert_eq!(c11.read_frame().await.header("receipt-id"), Some("ack-11"));
    }

    // STOMP 1.0 session (no `accept-version` header) and `ACK` with only `message-id`.
    {
        let mut c10 = StompTestClient::connect_raw(h.addr).await;
        c10.version = StompVersion::V1_0;
        c10.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        let connected = c10.read_frame().await;
        assert_eq!(connected.command, StompCommand::Connected);
        assert_eq!(connected.header("version"), Some("1.0"));

        c10.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("destination", "/queue/v10.q")
                .with_header("ack", "client"),
        )
        .await;
        c10.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/v10.q")
                .with_body(Bytes::from_static(b"stomp-1.0-msg")),
        )
        .await;
        let msg = c10.read_frame().await;
        assert_eq!(msg.body.as_ref(), b"stomp-1.0-msg");
        let mid = msg.header("message-id").unwrap().to_owned();

        c10.send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("message-id", mid)
                .with_header("receipt", "ack-10"),
        )
        .await;
        assert_eq!(c10.read_frame().await.header("receipt-id"), Some("ack-10"));
    }

    h.shutdown().await;
}

/// 7. Heartbeats: verifies server emits `\n` at negotiated interval and disconnects silent peers
///    that fail to send heartbeats within the negotiated grace interval.
#[tokio::test]
async fn heartbeats_server_emits_and_disconnects_dead_peer() {
    let h = TestHarness::start().await;

    // A) Server -> Client heartbeats (`heart-beat:0,60`).
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("host", "/")
                .with_header("login", "guest")
                .with_header("passcode", "guest")
                .with_header("heart-beat", "0,60"),
        )
        .await;
        let connected = c.read_frame().await;
        assert_eq!(connected.command, StompCommand::Connected);
        assert_eq!(connected.header("heart-beat"), Some("60,0"));

        let hb1 = c.try_read_packet(Duration::from_millis(500)).await;
        assert_eq!(hb1, Some(StompPacket::Heartbeat));
        let hb2 = c.try_read_packet(Duration::from_millis(500)).await;
        assert_eq!(hb2, Some(StompPacket::Heartbeat));
    }

    // B) Client -> Server heartbeat timeout (`heart-beat:60,0`): silent peer gets disconnected.
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("host", "/")
                .with_header("login", "guest")
                .with_header("passcode", "guest")
                .with_header("heart-beat", "60,0"),
        )
        .await;
        let connected = c.read_frame().await;
        assert_eq!(connected.command, StompCommand::Connected);
        assert_eq!(connected.header("heart-beat"), Some("0,60"));

        // Send one heartbeat to verify liveness keeps the session open, then go silent.
        tokio::time::sleep(Duration::from_millis(40)).await;
        c.send_raw(b"\n").await;

        // Now stay silent past grace window (~160ms) and verify server sends ERROR + closes.
        let timeout_frame = c.try_read_frame(Duration::from_secs(2)).await;
        assert!(
            matches!(
                timeout_frame,
                Some(StompFrame {
                    command: StompCommand::Error,
                    ..
                })
            ),
            "expected ERROR on heartbeat timeout, got {timeout_frame:?}"
        );
        assert!(c.wait_eof(Duration::from_secs(2)).await);
    }

    h.shutdown().await;
}

#[tokio::test]
async fn stomp_temp_queue_sub_id_collision_unsubscribe_resubscribe_and_atomic_tx_commit() {
    use rustmq_core_rmq::{ExchangeDeclareOptions, PermissionMeta};

    let h = TestHarness::start().await;

    // 1) Temp-queue auto-subscribe must not collide with user subscription id "/temp-queue/rpc",
    //    and unsubscribing must clear auto_sub_id so subsequent SEND reply-to re-subscribes.
    let (mut c1, _) = StompTestClient::connect_v12(h.addr).await;
    let (mut c2, _) = StompTestClient::connect_v12(h.addr).await;

    // c1 subscribes with id literally equal to "/temp-queue/rpc" on /queue/other.q.
    c1.send_frame(
        &StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "/temp-queue/rpc")
            .with_header("destination", "/queue/other.q")
            .with_header("receipt", "r-other"),
    )
    .await;
    assert_eq!(c1.read_frame().await.header("receipt-id"), Some("r-other"));

    c2.send_frame(
        &StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "srv")
            .with_header("destination", "/queue/rpc.collide")
            .with_header("receipt", "r-srv"),
    )
    .await;
    assert_eq!(c2.read_frame().await.header("receipt-id"), Some("r-srv"));

    // c1 sends with reply-to:/temp-queue/rpc -> must NOT clobber c1's /queue/other.q subscription!
    c1.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/rpc.collide")
            .with_header("reply-to", "/temp-queue/rpc")
            .with_body(Bytes::from_static(b"req-1")),
    )
    .await;
    let req1 = c2.read_frame().await;
    let reply_dest1 = req1.header("reply-to").unwrap().to_owned();
    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", &reply_dest1)
            .with_body(Bytes::from_static(b"resp-1")),
    )
    .await;
    let resp1 = c1.read_frame().await;
    assert_eq!(resp1.command, StompCommand::Message);
    assert_eq!(resp1.header("destination"), Some("/temp-queue/rpc"));
    assert_eq!(resp1.body.as_ref(), b"resp-1");
    let auto_sub_id = resp1.header("subscription").unwrap().to_owned();
    assert_ne!(
        auto_sub_id, "/temp-queue/rpc",
        "auto temp-queue subscription id must not collide with user id"
    );

    // Verify user's /queue/other.q subscription is still intact!
    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/other.q")
            .with_body(Bytes::from_static(b"still-alive")),
    )
    .await;
    let other_msg = c1.read_frame().await;
    assert_eq!(other_msg.header("subscription"), Some("/temp-queue/rpc"));
    assert_eq!(other_msg.body.as_ref(), b"still-alive");

    // Unsubscribe the auto temp-queue subscription; next SEND reply-to:/temp-queue/rpc must re-subscribe!
    c1.send_frame(
        &StompFrame::new(StompCommand::Unsubscribe)
            .with_header("id", &auto_sub_id)
            .with_header("receipt", "r-unsub"),
    )
    .await;
    assert_eq!(c1.read_frame().await.header("receipt-id"), Some("r-unsub"));

    c1.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/rpc.collide")
            .with_header("reply-to", "/temp-queue/rpc")
            .with_body(Bytes::from_static(b"req-2")),
    )
    .await;
    let req2 = c2.read_frame().await;
    let reply_dest2 = req2.header("reply-to").unwrap().to_owned();
    c2.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", &reply_dest2)
            .with_body(Bytes::from_static(b"resp-2")),
    )
    .await;
    let resp2 = tokio::time::timeout(Duration::from_secs(2), c1.read_frame())
        .await
        .expect("subsequent reply-to after UNSUBSCRIBE must auto-resubscribe temp-queue");
    assert_eq!(resp2.body.as_ref(), b"resp-2");

    // 2) Atomic COMMIT pre-validation: internal exchange & write permission failures must NOT commit earlier SENDs.
    h.broker
        .declare_exchange(
            Some("guest"),
            "/",
            "internal.ex",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                internal: true,
                ..Default::default()
            },
        )
        .unwrap();
    h.broker
        .declare_queue(None, Some("guest"), "/", "tx.ok.q", QueueDeclareOptions::default())
        .unwrap();
    h.broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "tx.forbidden.q",
            QueueDeclareOptions::default(),
        )
        .unwrap();

    // 2a) Internal exchange in second SEND of a TX -> entire TX must fail without publishing SEND #1.
    let (mut tx_c, _) = StompTestClient::connect_v12(h.addr).await;
    tx_c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-int"))
        .await;
    tx_c.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/tx.ok.q")
            .with_header("transaction", "tx-int")
            .with_body(Bytes::from_static(b"must-not-publish-1")),
    )
    .await;
    tx_c.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/exchange/internal.ex/k")
            .with_header("transaction", "tx-int")
            .with_body(Bytes::from_static(b"internal-bad")),
    )
    .await;
    tx_c.send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-int"))
        .await;
    let err1 = tx_c.read_frame().await;
    assert_eq!(err1.command, StompCommand::Error);
    assert_eq!(
        h.broker.get_queue_stats("/", "tx.ok.q").unwrap().messages_ready,
        0,
        "COMMIT failure on internal exchange must not leave earlier TX SEND published"
    );

    // 2b) Write-denied queue in second SEND of a TX -> entire TX must fail without publishing SEND #1.
    h.broker
        .put_user("txuser", Some("txpass"), None, vec![])
        .unwrap();
    h.broker
        .set_permission(PermissionMeta {
            user: "txuser".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^tx\\.ok\\.q$".into(),
            read: ".*".into(),
        })
        .unwrap();
    let mut tx_u = StompTestClient::connect_raw(h.addr).await;
    tx_u.send_frame(
        &StompFrame::new(StompCommand::Connect)
            .with_header("accept-version", "1.2")
            .with_header("host", "/")
            .with_header("login", "txuser")
            .with_header("passcode", "txpass")
            .with_header("heart-beat", "0,0"),
    )
    .await;
    assert_eq!(tx_u.read_frame().await.command, StompCommand::Connected);
    tx_u.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-perm"))
        .await;
    tx_u.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/amq/queue/tx.ok.q")
            .with_header("transaction", "tx-perm")
            .with_body(Bytes::from_static(b"must-not-publish-2")),
    )
    .await;
    tx_u.send_frame(
        &StompFrame::new(StompCommand::Send)
            .with_header("destination", "/amq/queue/tx.forbidden.q")
            .with_header("transaction", "tx-perm")
            .with_body(Bytes::from_static(b"forbidden-bad")),
    )
    .await;
    tx_u.send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-perm"))
        .await;
    let err2 = tx_u.read_frame().await;
    assert_eq!(err2.command, StompCommand::Error);
    assert_eq!(
        h.broker.get_queue_stats("/", "tx.ok.q").unwrap().messages_ready,
        0,
        "COMMIT failure on permission-denied queue must not leave earlier TX SEND published"
    );

    // 2c) Queue property mismatch (durable:true on existing non-durable queue) in second SEND of TX
    //     must fail pre-validation atomically without publishing SEND #1!
    h.broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "tx.transient.q",
            QueueDeclareOptions {
                durable: false,
                ..Default::default()
            },
        )
        .unwrap();
    let (mut tx_eq, _) = StompTestClient::connect_v12(h.addr).await;
    tx_eq
        .send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-flag"))
        .await;
    tx_eq
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.ok.q")
                .with_header("transaction", "tx-flag")
                .with_body(Bytes::from_static(b"must-not-publish-3")),
        )
        .await;
    tx_eq
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.transient.q")
                .with_header("durable", "true")
                .with_header("transaction", "tx-flag")
                .with_body(Bytes::from_static(b"mismatch-flags")),
        )
        .await;
    tx_eq
        .send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-flag"))
        .await;
    let err3 = tx_eq.read_frame().await;
    assert_eq!(err3.command, StompCommand::Error);
    assert_eq!(
        h.broker.get_queue_stats("/", "tx.ok.q").unwrap().messages_ready,
        0,
        "COMMIT failure on queue property mismatch must not leave earlier TX SEND published"
    );

    // 2d) Queue arguments mismatch (e.g. x-max-length on existing durable queue) in second SEND of TX
    //     must ALSO fail pre-validation atomically without publishing SEND #1!
    let mut args = rustmq_core_rmq::FieldTable::new();
    args.insert("x-max-length".into(), rustmq_core_rmq::FieldValue::LongInt(100));
    h.broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "tx.withargs.q",
            QueueDeclareOptions {
                durable: true,
                arguments: args,
                ..Default::default()
            },
        )
        .unwrap();
    let (mut tx_args, _) = StompTestClient::connect_v12(h.addr).await;
    tx_args
        .send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-args"))
        .await;
    tx_args
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.ok.q")
                .with_header("transaction", "tx-args")
                .with_body(Bytes::from_static(b"must-not-publish-4")),
        )
        .await;
    tx_args
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.withargs.q")
                .with_header("durable", "true")
                .with_header("transaction", "tx-args")
                .with_body(Bytes::from_static(b"mismatch-args")),
        )
        .await;
    tx_args
        .send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-args"))
        .await;
    let err4 = tx_args.read_frame().await;
    assert_eq!(err4.command, StompCommand::Error);
    assert_eq!(
        h.broker.get_queue_stats("/", "tx.ok.q").unwrap().messages_ready,
        0,
        "COMMIT failure on queue arguments mismatch must not leave earlier TX SEND published"
    );

    // 2e) Reserved `amq.` queue prefix for a non-existent queue in second SEND of TX
    //     must fail pre-validation atomically without publishing SEND #1!
    let (mut tx_amq, _) = StompTestClient::connect_v12(h.addr).await;
    tx_amq
        .send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-amq"))
        .await;
    tx_amq
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.ok.q")
                .with_header("transaction", "tx-amq")
                .with_body(Bytes::from_static(b"must-not-publish-5")),
        )
        .await;
    tx_amq
        .send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/amq.reserved")
                .with_header("transaction", "tx-amq")
                .with_body(Bytes::from_static(b"reserved-prefix")),
        )
        .await;
    tx_amq
        .send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-amq"))
        .await;
    let err5 = tx_amq.read_frame().await;
    assert_eq!(err5.command, StompCommand::Error);
    assert_eq!(
        h.broker.get_queue_stats("/", "tx.ok.q").unwrap().messages_ready,
        0,
        "COMMIT failure on reserved amq. prefix queue must not leave earlier TX SEND published"
    );

    h.shutdown().await;
}

#[tokio::test]
async fn stomp_fixes_temp_queue_explicit_sub_tx_side_effects_in_tx_conflict_tx_caps_and_bind_cleanup() {
    let h = TestHarness::start().await;

    // 1) SEND with reply-to:/temp-queue/rpc-keep followed by explicit SUBSCRIBE must preserve the queue!
    {
        let (mut c1, _) = StompTestClient::connect_v12(h.addr).await;
        let (mut c2, _) = StompTestClient::connect_v12(h.addr).await;
        c2.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "srv")
                .with_header("destination", "/queue/rpc.keep.srv")
                .with_header("receipt", "r-srv"),
        )
        .await;
        assert_eq!(c2.read_frame().await.header("receipt-id"), Some("r-srv"));

        c1.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/rpc.keep.srv")
                .with_header("reply-to", "/temp-queue/rpc-keep")
                .with_body(Bytes::from_static(b"req")),
        )
        .await;
        let req = c2.read_frame().await;
        let reply_dest = req.header("reply-to").unwrap().to_owned();

        // Explicit SUBSCRIBE to /temp-queue/rpc-keep MUST NOT destroy the auto_delete queue!
        c1.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "explicit-rpc")
                .with_header("destination", "/temp-queue/rpc-keep")
                .with_header("ack", "client")
                .with_header("receipt", "r-sub"),
        )
        .await;
        let sub_resp = c1.read_frame().await;
        assert_eq!(
            sub_resp.command,
            StompCommand::Receipt,
            "explicit SUBSCRIBE after SEND reply-to must succeed without destroying auto_delete temp queue, got {sub_resp:?}"
        );

        // Server replies to original reply_dest -> c1 receives it on subscription "explicit-rpc"!
        c2.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", &reply_dest)
                .with_body(Bytes::from_static(b"pong")),
        )
        .await;
        let reply = c1.read_frame().await;
        assert_eq!(reply.command, StompCommand::Message);
        assert_eq!(reply.header("subscription"), Some("explicit-rpc"));
        assert_eq!(reply.body, Bytes::from_static(b"pong"));
    }

    // 2) SEND with reply-to:/temp-queue/tx-abort inside an aborted TX must NOT create any broker queue.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        let before_queues = h.broker.list_queues(Some("/")).len();
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-abort"))
            .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.abort.dest")
                .with_header("reply-to", "/temp-queue/tx-abort-reply")
                .with_header("transaction", "tx-abort")
                .with_body(Bytes::from_static(b"never-sent")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Abort)
                .with_header("transaction", "tx-abort")
                .with_header("receipt", "r-abort"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-abort"));
        let after_queues = h.broker.list_queues(Some("/")).len();
        assert_eq!(
            after_queues, before_queues,
            "aborted TX SEND with reply-to:/temp-queue/ must not eagerly create temp queues"
        );
    }

    // 3) Conflicting in-TX queue declarations for a brand-new queue must fail COMMIT atomically.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-conf"))
            .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.conflict.new")
                .with_header("durable", "true")
                .with_header("transaction", "tx-conf")
                .with_body(Bytes::from_static(b"first")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.conflict.new")
                .with_header("durable", "false")
                .with_header("transaction", "tx-conf")
                .with_body(Bytes::from_static(b"second-conflict")),
        )
        .await;
        c.send_frame(&StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-conf"))
            .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert!(
            h.broker.get_queue_stats("/", "tx.conflict.new").is_none(),
            "conflicting in-TX queue declarations must fail pre-validation without creating queue"
        );
    }

    // 4) Failed bind_queue on durable subscription must clean up newly created queue.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "leak-sub")
                .with_header("destination", "/exchange/no.such.exchange/rk")
                .with_header("durable", "true")
                .with_header("auto-delete", "false"),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert!(
            h.broker
                .list_queues(Some("/"))
                .iter()
                .all(|q| !q.meta.name.starts_with("stomp-subscription-")),
            "failed bind_queue must delete newly declared durable subscription queue"
        );
    }

    // 5) Active transactions cap (> 64) must fail with ERROR.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        for i in 0..64 {
            c.send_frame(
                &StompFrame::new(StompCommand::Begin).with_header("transaction", format!("t-{i}")),
            )
            .await;
        }
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "t-64"))
            .await;
        let err = c.read_frame().await;
        assert_eq!(
            err.command,
            StompCommand::Error,
            "exceeding active STOMP transaction cap must return ERROR"
        );
    }

    h.shutdown().await;
}

#[test]
fn stomp_frame_errors_display_and_edge_cases() {
    use rustmq_proto_stomp::{
        MAX_BODY_BYTES, MAX_HEADER_SECTION_BYTES, MAX_HEADERS, StompDestination, StompFrameDecoder,
        StompParseError, decode_header_value, encode_header_value, parse_frame,
    };

    // Unknown command & StompFrame::encode convenience method.
    assert_eq!(StompCommand::parse("NOT_A_CMD"), None);
    let encoded = StompFrame::new(StompCommand::Disconnect)
        .with_header("receipt", "r1")
        .encode(StompVersion::V1_2);
    assert!(encoded.starts_with(b"DISCONNECT\n"));

    // Empty /reply-queue/ destination rejected.
    assert!(StompDestination::parse("/reply-queue/").is_err());

    // Display formatting for all StompParseError variants.
    let all_errs = [
        StompParseError::MalformedEol,
        StompParseError::InvalidUtf8,
        StompParseError::UnknownCommand("FOO".into()),
        StompParseError::InvalidHeader("bad".into()),
        StompParseError::InvalidEscape("\\z".into()),
        StompParseError::InvalidContentLength("abc".into()),
        StompParseError::MissingNullTerminator,
        StompParseError::HeaderTooLarge,
        StompParseError::TooManyHeaders,
        StompParseError::BodyTooLarge,
    ];
    for err in &all_errs {
        assert!(!err.to_string().is_empty());
    }

    // Header encoding strips NUL in v1.2 and strips \r & NUL in v1.1; trailing '\' fails decode.
    assert_eq!(
        encode_header_value("a\0b\rc", StompVersion::V1_1),
        "abc"
    );
    assert_eq!(
        encode_header_value("a\0b\rc", StompVersion::V1_2),
        r"ab\rc"
    );
    assert_eq!(
        decode_header_value("trailing\\", StompVersion::V1_2),
        Err(StompParseError::InvalidEscape("\\".into()))
    );

    // Malformed CR without LF at start of stream.
    let mut bad_cr = BytesMut::from(&b"\rX"[..]);
    assert_eq!(parse_frame(&mut bad_cr), Err(StompParseError::MalformedEol));

    // Command line exceeding MAX_HEADER_SECTION_BYTES (both without and with LF).
    let mut big_cmd_no_lf = BytesMut::from(vec![b'A'; MAX_HEADER_SECTION_BYTES + 10].as_slice());
    assert_eq!(
        parse_frame(&mut big_cmd_no_lf),
        Err(StompParseError::HeaderTooLarge)
    );
    let mut big_cmd_lf = BytesMut::from(vec![b'A'; MAX_HEADER_SECTION_BYTES + 2].as_slice());
    big_cmd_lf.extend_from_slice(b"\n\n\0");
    assert_eq!(
        parse_frame(&mut big_cmd_lf),
        Err(StompParseError::HeaderTooLarge)
    );

    // Header section exceeding MAX_HEADER_SECTION_BYTES (without and with LF).
    let mut big_hdr_no_lf = BytesMut::from(&b"SEND\nx:"[..]);
    big_hdr_no_lf.extend_from_slice(&vec![b'v'; MAX_HEADER_SECTION_BYTES + 10]);
    assert_eq!(
        parse_frame(&mut big_hdr_no_lf),
        Err(StompParseError::HeaderTooLarge)
    );
    let mut big_hdr_lf = BytesMut::from(&b"SEND\nx:"[..]);
    big_hdr_lf.extend_from_slice(&vec![b'v'; MAX_HEADER_SECTION_BYTES + 2]);
    big_hdr_lf.extend_from_slice(b"\n\n\0");
    assert_eq!(
        parse_frame(&mut big_hdr_lf),
        Err(StompParseError::HeaderTooLarge)
    );

    // Too many headers (> MAX_HEADERS).
    let mut many_hdrs = BytesMut::from(&b"SEND\n"[..]);
    for i in 0..=MAX_HEADERS {
        many_hdrs.extend_from_slice(format!("h{i}:v\n").as_bytes());
    }
    many_hdrs.extend_from_slice(b"\n\0");
    assert_eq!(
        parse_frame(&mut many_hdrs),
        Err(StompParseError::TooManyHeaders)
    );

    // Missing colon in header and empty header key.
    let mut no_colon = BytesMut::from(&b"SEND\nbadheader\n\n\0"[..]);
    assert!(matches!(
        parse_frame(&mut no_colon),
        Err(StompParseError::InvalidHeader(_))
    ));
    let mut empty_key = BytesMut::from(&b"SEND\n:value\n\n\0"[..]);
    assert!(matches!(
        parse_frame(&mut empty_key),
        Err(StompParseError::InvalidHeader(_))
    ));

    // Invalid content-length (non-digit & exceeding MAX_BODY_BYTES).
    let mut bad_cl = BytesMut::from(&b"SEND\ncontent-length:abc\n\n\0"[..]);
    assert!(matches!(
        parse_frame(&mut bad_cl),
        Err(StompParseError::InvalidContentLength(_))
    ));
    let mut huge_cl = BytesMut::from(
        format!("SEND\ncontent-length:{}\n\n\0", MAX_BODY_BYTES + 1).as_bytes(),
    );
    assert_eq!(parse_frame(&mut huge_cl), Err(StompParseError::BodyTooLarge));

    // Missing NUL terminator after content-length body.
    let mut no_nul = BytesMut::from(&b"SEND\ncontent-length:3\n\nabcX"[..]);
    let mut dec = StompFrameDecoder::default();
    assert_eq!(
        dec.decode(&mut no_nul, StompVersion::V1_2),
        Err(StompParseError::MissingNullTerminator)
    );
}

#[tokio::test]
async fn stomp_handshake_protocol_errors_versions_10_11_12_and_force_close() {
    let h = TestHarness::start().await;

    // 1. Leading heartbeat before STOMP frame, then valid STOMP 1.2 handshake + DISCONNECT without receipt.
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_raw(b"\n\r\n").await;
        c.send_frame(
            &StompFrame::new(StompCommand::Stomp)
                .with_header("accept-version", "1.2")
                .with_header("host", "/")
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        let conn = c.read_frame().await;
        assert_eq!(conn.command, StompCommand::Connected);
        assert_eq!(conn.header("version"), Some("1.2"));
        c.send_frame(&StompFrame::new(StompCommand::Disconnect))
            .await;
        assert!(c.wait_eof(Duration::from_secs(2)).await);
    }

    // 2. Handshake errors: non-CONNECT first frame, malformed CONNECT frame, oversized CONNECT (>64 KiB),
    //    bad heart-beat (extra comma & non-numeric).
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send).with_header("destination", "/queue/x"),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("message"), Some("Expected CONNECT"));
    }
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_raw(b"BOGUS\n\n\0").await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("message"), Some("Malformed CONNECT frame"));
    }
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        let mut big = b"CONNECT\nx:".to_vec();
        big.extend(std::iter::repeat_n(b'a', 66 * 1024));
        big.extend_from_slice(b"\n\n\0");
        let _ = c.stream.write_all(&big).await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("message"), Some("Malformed CONNECT frame"));
    }
    for bad_hb in ["100,200,300", "abc,100"] {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("host", "/")
                .with_header("login", "guest")
                .with_header("passcode", "guest")
                .with_header("heart-beat", bad_hb),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("message"), Some("Invalid heart-beat header"));
    }

    // 3. Active session protocol errors: duplicate CONNECT, client sending server-only MESSAGE, malformed frame.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&StompFrame::new(StompCommand::Connect)).await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
    }
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&StompFrame::new(StompCommand::Message)).await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
    }
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_raw(b"NOTACMD\n\n\0").await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("message"), Some("Malformed frame received"));
    }

    // 4. STOMP 1.0 SUBSCRIBE without id, ACK by message-id only, UNSUBSCRIBE by destination + errors.
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.version = StompVersion::V1_0;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        let conn = c.read_frame().await;
        assert_eq!(conn.command, StompCommand::Connected);
        assert_eq!(conn.header("version"), Some("1.0"));

        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("destination", "/queue/stomp10.q")
                .with_header("ack", "client")
                .with_header("receipt", "r-sub10"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-sub10"));

        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/stomp10.q")
                .with_body(Bytes::from_static(b"v10-msg")),
        )
        .await;
        let msg = c.read_frame().await;
        assert_eq!(msg.command, StompCommand::Message);
        let mid = msg.header("message-id").unwrap().to_owned();

        // ACK in STOMP 1.0 using only message-id (no id, no subscription).
        c.send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("message-id", &mid)
                .with_header("receipt", "r-ack10"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-ack10"));

        // UNSUBSCRIBE in STOMP 1.0 using destination only.
        c.send_frame(
            &StompFrame::new(StompCommand::Unsubscribe)
                .with_header("destination", "/queue/stomp10.q")
                .with_header("receipt", "r-unsub10"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-unsub10"));

        // UNSUBSCRIBE in STOMP 1.0 for unknown destination -> ERROR.
        c.send_frame(
            &StompFrame::new(StompCommand::Unsubscribe)
                .with_header("destination", "/queue/nonexistent"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Error);
    }

    // 5. STOMP 1.1 ACK validation errors: missing subscription header & unknown message-id for subscription.
    for (include_sub, expected_substr) in [(false, "subscription"), (true, "unknown message-id")] {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.version = StompVersion::V1_1;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.1")
                .with_header("host", "/")
                .with_header("login", "guest")
                .with_header("passcode", "guest"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Connected);

        let mut ack = StompFrame::new(StompCommand::Ack).with_header("message-id", "bogus-mid");
        if include_sub {
            ack.push_header("subscription", "s1");
        }
        c.send_frame(&ack).await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        let body = String::from_utf8_lossy(&err.body);
        assert!(
            body.contains(expected_substr),
            "expected '{expected_substr}' in '{body}'"
        );
    }

    // 6. STOMP 1.2 ACK missing required 'id' header -> ERROR.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&StompFrame::new(StompCommand::Ack).with_header("message-id", "m1"))
            .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert!(String::from_utf8_lossy(&err.body).contains("'id'"));
    }

    // 7. Broker administrative force-close sends ERROR("Connection forced closed") to active STOMP client.
    {
        let (mut c, connected) = StompTestClient::connect_v12(h.addr).await;
        let sess_id = connected.header("session").unwrap().to_owned();
        let conn_name = h
            .broker
            .list_connections()
            .into_iter()
            .find(|ci| {
                ci.client_properties.get("session").and_then(|v| v.as_str())
                    == Some(sess_id.as_str())
            })
            .expect("STOMP connection must be registered")
            .name;
        assert!(h.broker.force_close_connection_by_name(&conn_name));
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert_eq!(err.header("message"), Some("Connection forced closed"));
    }

    // 8. Active connection cleanly exits when server shuts down.
    let (mut shut_c, _) = StompTestClient::connect_v12(h.addr).await;
    let _ = h.shutdown_tx.send(true);
    assert!(shut_c.wait_eof(Duration::from_secs(2)).await);
    let _ = tokio::time::timeout(Duration::from_secs(2), h.server_task).await;
    let _ = h.broker.shutdown().await;
}

#[tokio::test]
async fn stomp_all_send_properties_field_values_sub_args_tx_variants_and_consumer_cancelled() {
    use rustmq_core_rmq::PermissionMeta;

    let h = TestHarness::start().await;

    // 1. SEND with ALL standard AMQP properties + duplicate header (first wins) + explicit queue flags,
    //    and AMQP -> STOMP delivery covering EVERY FieldValue variant + skipped reserved header.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "props-sub")
                .with_header("destination", "/queue/props.full")
                .with_header("durable", "true")
                .with_header("auto-delete", "false")
                .with_header("exclusive", "false")
                .with_header("x-message-ttl", "60000")
                .with_header("x-overflow", "drop-head")
                .with_header("x-priority", "3")
                .with_header("x-priority", "9") // duplicate ignored
                .with_header("receipt", "r-sub"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-sub"));

        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/props.explicit")
                .with_header("durable", "false")
                .with_header("auto-delete", "true")
                .with_header("exclusive", "false")
                .with_header("content-type", "text/plain")
                .with_header("content-type", "ignored/dup")
                .with_header("content-encoding", "utf-8")
                .with_header("correlation-id", "corr-1")
                .with_header("reply-to", "/queue/reply.target")
                .with_header("persistent", "false")
                .with_header("delivery-mode", "2") // ignored because persistent already set
                .with_header("priority", "4")
                .with_header("expiration", "30000")
                .with_header("amqp-message-id", "amid-9")
                .with_header("timestamp", "1700000000")
                .with_header("type", "evt.test")
                .with_header("user-id", "guest")
                .with_header("app-id", "stomp-test")
                .with_header("cluster-id", "cl-1")
                .with_header("receipt", "r-exp"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-exp"));

        // Send using delivery-mode (without persistent) to /queue/props.full so subscriber receives all properties!
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/props.full")
                .with_header("content-type", "application/json")
                .with_header("content-encoding", "gzip")
                .with_header("delivery-mode", "2")
                .with_header("reply-to", "/queue/custom.reply")
                .with_header("expiration", "60000")
                .with_header("amqp-message-id", "amid-10")
                .with_header("timestamp", "1700000001")
                .with_header("type", "order.v1")
                .with_header("user-id", "guest")
                .with_header("app-id", "app-x")
                .with_header("cluster-id", "cl-2")
                .with_body(Bytes::from_static(b"{}")),
        )
        .await;
        let got = c.read_frame().await;
        assert_eq!(got.command, StompCommand::Message);
        assert_eq!(got.header("content-type"), Some("application/json"));
        assert_eq!(got.header("content-encoding"), Some("gzip"));
        assert_eq!(got.header("persistent"), Some("true"));
        assert_eq!(got.header("reply-to"), Some("/queue/custom.reply"));
        assert_eq!(got.header("expiration"), Some("60000"));
        assert_eq!(got.header("amqp-message-id"), Some("amid-10"));
        assert_eq!(got.header("timestamp"), Some("1700000001"));
        assert_eq!(got.header("type"), Some("order.v1"));
        assert_eq!(got.header("user-id"), Some("guest"));
        assert_eq!(got.header("app-id"), Some("app-x"));
        assert_eq!(got.header("cluster-id"), Some("cl-2"));

        // Publish via AMQP with EVERY FieldValue variant + reserved header "subscription" (skipped).
        let amqp_conn = h.broker.register_connection(ConnectionRegistration {
            vhost: "/".into(),
            user: "guest".into(),
            peer_host: "127.0.0.1".into(),
            peer_port: 1,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 0,
        });
        let (tx, _rx) = mpsc::unbounded_channel();
        h.broker.open_channel(amqp_conn, 1, tx).unwrap();
        let mut hdrs = FieldTable::new();
        hdrs.insert("subscription".into(), FieldValue::LongString("skip-me".into()));
        hdrs.insert("fv-bool".into(), FieldValue::Bool(true));
        hdrs.insert("fv-i8".into(), FieldValue::ShortShortInt(-5));
        hdrs.insert("fv-u8".into(), FieldValue::ShortShortUint(5));
        hdrs.insert("fv-i16".into(), FieldValue::ShortInt(-500));
        hdrs.insert("fv-u16".into(), FieldValue::ShortUint(500));
        hdrs.insert("fv-i32".into(), FieldValue::LongInt(-50_000));
        hdrs.insert("fv-u32".into(), FieldValue::LongUint(50_000));
        hdrs.insert("fv-i64".into(), FieldValue::LongLongInt(-5_000_000));
        hdrs.insert("fv-f32".into(), FieldValue::Float(1.5));
        hdrs.insert("fv-f64".into(), FieldValue::Double(2.5));
        hdrs.insert(
            "fv-dec".into(),
            FieldValue::Decimal {
                scale: 2,
                value: 1234,
            },
        );
        hdrs.insert("fv-ts".into(), FieldValue::Timestamp(1_700_000_000));
        hdrs.insert("fv-bytes".into(), FieldValue::ByteArray(b"raw".to_vec()));
        hdrs.insert("fv-void".into(), FieldValue::Void);
        hdrs.insert(
            "fv-arr".into(),
            FieldValue::FieldArray(vec![FieldValue::LongInt(1)]),
        );
        h.broker
            .basic_publish(
                amqp_conn,
                1,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "props.full".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        headers: Some(hdrs),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"fv-body"),
                },
            )
            .await
            .unwrap();
        h.broker.close_connection(amqp_conn);

        let fv_msg = c.read_frame().await;
        assert_eq!(fv_msg.header("subscription"), Some("props-sub"));
        assert_eq!(fv_msg.header("fv-bool"), Some("true"));
        assert_eq!(fv_msg.header("fv-i8"), Some("-5"));
        assert_eq!(fv_msg.header("fv-u8"), Some("5"));
        assert_eq!(fv_msg.header("fv-i16"), Some("-500"));
        assert_eq!(fv_msg.header("fv-u16"), Some("500"));
        assert_eq!(fv_msg.header("fv-i32"), Some("-50000"));
        assert_eq!(fv_msg.header("fv-u32"), Some("50000"));
        assert_eq!(fv_msg.header("fv-i64"), Some("-5000000"));
        assert_eq!(fv_msg.header("fv-f32"), Some("1.5"));
        assert_eq!(fv_msg.header("fv-f64"), Some("2.5"));
        assert_eq!(fv_msg.header("fv-dec"), Some("12.34"));
        assert_eq!(fv_msg.header("fv-ts"), Some("1700000000"));
        assert_eq!(fv_msg.header("fv-bytes"), Some("raw"));
        assert_eq!(fv_msg.header("fv-void"), Some(""));
        assert!(fv_msg.header("fv-arr").unwrap().contains('1'));
    }

    // 2. SEND & SUBSCRIBE header validation error cases.
    let bad_frames: Vec<StompFrame> = vec![
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("reply-to", "/temp-queue/"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("persistent", "maybe"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("delivery-mode", "9"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("delivery-mode", "abc"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("priority", "999"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("timestamp", "not-a-num"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("durable", "not-a-bool"),
        StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "")
            .with_header("destination", "/queue/err"),
        StompFrame::new(StompCommand::Subscribe).with_header("destination", "/queue/err"),
        StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "s1")
            .with_header("destination", "/queue/err")
            .with_header("ack", "invalid-mode"),
        StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "s1")
            .with_header("destination", "/reply-queue/some.q"),
        StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "s1")
            .with_header("destination", "/queue/err")
            .with_header("x-message-ttl", "nan"),
        StompFrame::new(StompCommand::Subscribe)
            .with_header("id", "s1")
            .with_header("destination", "/queue/err")
            .with_header("x-priority", "nan"),
        StompFrame::new(StompCommand::Unsubscribe),
        StompFrame::new(StompCommand::Unsubscribe).with_header("id", "no-such-sub"),
        StompFrame::new(StompCommand::Send)
            .with_header("destination", "/queue/err")
            .with_header("transaction", "no-such-tx"),
        StompFrame::new(StompCommand::Commit).with_header("transaction", "no-such-tx"),
        StompFrame::new(StompCommand::Abort).with_header("transaction", "no-such-tx"),
    ];
    for frame in bad_frames {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&frame).await;
        let err = c.read_frame().await;
        assert_eq!(
            err.command,
            StompCommand::Error,
            "expected ERROR for {frame:?}, got {err:?}"
        );
    }

    // Duplicate subscription id & duplicate transaction id -> ERROR.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "dup-sub")
                .with_header("destination", "/queue/dup.sub.q")
                .with_header("receipt", "r1"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Receipt);
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "dup-sub")
                .with_header("destination", "/queue/dup.sub.q"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Error);
    }
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "dup-tx"))
            .await;
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "dup-tx"))
            .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Error);
    }

    // 3. Explicit x-queue-name on /topic/ + ConsumerCancelled on external queue deletion (both auto & manual ack)
    //    + stale temp-queue recreation after external deletion + direct SEND to /temp-queue/.
    {
        let (mut c, connected) = StompTestClient::connect_v12(h.addr).await;
        let sess_id = connected.header("session").unwrap().to_owned();
        let c_conn_id = h
            .broker
            .list_connections()
            .into_iter()
            .find(|ci| {
                ci.client_properties.get("session").and_then(|v| v.as_str())
                    == Some(sess_id.as_str())
            })
            .expect("STOMP connection must be registered")
            .id;

        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "named-topic")
                .with_header("destination", "/topic/named.rk")
                .with_header("x-queue-name", "custom.stomp.q")
                .with_header("exclusive", "false")
                .with_header("ack", "client")
                .with_header("receipt", "r-nt"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-nt"));

        // Publish one message so channel has pending ack, then delete queue externally -> ConsumerCancelled!
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/topic/named.rk")
                .with_body(Bytes::from_static(b"before-cancel")),
        )
        .await;
        let msg = c.read_frame().await;
        assert_eq!(msg.body, Bytes::from_static(b"before-cancel"));
        h.broker
            .delete_queue(None, None, "/", "custom.stomp.q", false, false, true)
            .unwrap();
        // Give event loop a tick to process ConsumerCancelled, then verify same sub id can be reused!
        tokio::time::sleep(Duration::from_millis(40)).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "named-topic")
                .with_header("destination", "/queue/reused.after.cancel")
                .with_header("receipt", "r-reused"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-reused"));

        // Direct SEND to /temp-queue/t1 + SUBSCRIBE + delete exclusive temp queue + re-SEND triggers stale temp cleanup!
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "tq-sub")
                .with_header("destination", "/temp-queue/t1")
                .with_header("receipt", "r-tq"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-tq"));
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/temp-queue/t1")
                .with_body(Bytes::from_static(b"direct-temp")),
        )
        .await;
        let tmsg = c.read_frame().await;
        assert_eq!(tmsg.header("destination"), Some("/temp-queue/t1"));
        assert_eq!(tmsg.body, Bytes::from_static(b"direct-temp"));

        // Delete the underlying exclusive temp queue as the owning connection, then SEND to /temp-queue/t1 again to recreate.
        let gen_queues: Vec<String> = h
            .broker
            .list_queues(Some("/"))
            .into_iter()
            .filter(|q| q.meta.name.starts_with("amq.gen-"))
            .map(|q| q.meta.name)
            .collect();
        assert!(!gen_queues.is_empty());
        for gq in gen_queues {
            h.broker
                .delete_queue(Some(c_conn_id), Some("guest"), "/", &gq, false, false, true)
                .unwrap();
        }
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/temp-queue/t1")
                .with_header("receipt", "r-tq2")
                .with_body(Bytes::from_static(b"recreated-temp")),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-tq2"));
    }

    // 4. Transactional SEND across ALL destination variants (Queue x2 same flags, AmqQueue, Topic, Exchange,
    //    live TempQueue, new TempQueue, ReplyQueue, reply-to:/temp-queue/) + transactional NACK + unknown TX ACK/NACK
    //    + double-ACK inside TX error.
    {
        h.broker
            .declare_queue(
                None,
                Some("guest"),
                "/",
                "tx.predeclared.q",
                QueueDeclareOptions::default(),
            )
            .unwrap();
        h.broker
            .declare_exchange(
                None,
                "/",
                "tx.ex",
                ExchangeDeclareOptions {
                    exchange_type: "direct".into(),
                    ..Default::default()
                },
            )
            .unwrap();

        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        // Create a live temp queue first so validate_send_destination exercises both live & new TempQueue branches.
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/temp-queue/live-tq")
                .with_header("receipt", "r-ltq")
                .with_body(Bytes::from_static(b"seed")),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-ltq"));

        // Subscribe with ack:client to test transactional cumulative NACK & double-ACK validation.
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "tx-nack-sub")
                .with_header("destination", "/queue/tx.nack.q")
                .with_header("ack", "client")
                .with_header("receipt", "r-nsub"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-nsub"));
        for body in [b"m1", b"m2"] {
            c.send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/queue/tx.nack.q")
                    .with_body(Bytes::from_static(body)),
            )
            .await;
        }
        let d1 = c.read_frame().await;
        let d2 = c.read_frame().await;
        let ack1 = d1.header("ack").unwrap().to_owned();
        let ack2 = d2.header("ack").unwrap().to_owned();

        // Commit a transaction with ALL destination types + cumulative NACK(requeue=false) of ack2 (covers d1 & d2).
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-all"))
            .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.same.q")
                .with_header("durable", "true")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"s1")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.same.q")
                .with_header("durable", "true")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"s2")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/amq/queue/tx.predeclared.q")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"amqq")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/topic/tx.topic.rk")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"top")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/exchange/tx.ex/rk")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"ex")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/temp-queue/live-tq")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"ltq")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/temp-queue/new-tq")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"ntq")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/reply-queue/tx.predeclared.q")
                .with_header("reply-to", "/temp-queue/tx-reply-auto")
                .with_header("transaction", "tx-all")
                .with_body(Bytes::from_static(b"rq")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Nack)
                .with_header("id", &ack2)
                .with_header("requeue", "false")
                .with_header("transaction", "tx-all"),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Commit)
                .with_header("transaction", "tx-all")
                .with_header("receipt", "r-txall"),
        )
        .await;
        assert_eq!(c.read_frame().await.header("receipt-id"), Some("r-txall"));
        assert_eq!(
            h.broker.get_queue_stats("/", "tx.same.q").unwrap().messages_ready,
            2
        );

        // Unknown TX on ACK and NACK -> ERROR (need fresh unacked message first).
        let _ = ack1;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.nack.q")
                .with_body(Bytes::from_static(b"m3")),
        )
        .await;
        let d3 = c.read_frame().await;
        let ack3 = d3.header("ack").unwrap().to_owned();

        // Double ACK of same delivery tag inside a single TX must fail COMMIT validation.
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-dup-ack"))
            .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", &ack3)
                .with_header("transaction", "tx-dup-ack"),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Ack)
                .with_header("id", &ack3)
                .with_header("transaction", "tx-dup-ack"),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Commit).with_header("transaction", "tx-dup-ack"),
        )
        .await;
        let dup_err = c.read_frame().await;
        assert_eq!(dup_err.command, StompCommand::Error);
        assert!(String::from_utf8_lossy(&dup_err.body).contains("no longer unacknowledged"));
    }

    // Unknown TX on ACK & NACK each trigger ERROR (use distinct queues so iteration 1's
    // disconnect-requeued message cannot race ahead of iteration 2's ERROR frame).
    for (idx, cmd) in [StompCommand::Ack, StompCommand::Nack].into_iter().enumerate() {
        let dest = format!("/queue/u.tx.q.{idx}");
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "u-sub")
                .with_header("destination", &dest)
                .with_header("ack", "client-individual")
                .with_header("receipt", "r-u"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Receipt);
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", &dest)
                .with_body(Bytes::from_static(b"x")),
        )
        .await;
        let m = c.read_frame().await;
        let aid = m.header("ack").unwrap().to_owned();
        c.send_frame(
            &StompFrame::new(cmd)
                .with_header("id", &aid)
                .with_header("transaction", "missing-tx"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Error);
    }

    // 5. SUBSCRIBE where Configure+Write succeed on newly created queue but Read is denied -> basic_consume fails & cleans up queue!
    {
        h.broker
            .put_user("noread", Some("nrpass"), None, vec![])
            .unwrap();
        h.broker
            .set_permission(PermissionMeta {
                user: "noread".into(),
                vhost: "/".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: "^$".into(),
            })
            .unwrap();
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("host", "/")
                .with_header("login", "noread")
                .with_header("passcode", "nrpass"),
        )
        .await;
        assert_eq!(c.read_frame().await.command, StompCommand::Connected);
        c.send_frame(
            &StompFrame::new(StompCommand::Subscribe)
                .with_header("id", "nr-sub")
                .with_header("destination", "/topic/nr.rk")
                .with_header("x-queue-name", "nr.temp.q"),
        )
        .await;
        let err = c.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
        assert!(
            h.broker.get_queue_stats("/", "nr.temp.q").is_none(),
            "failed basic_consume must clean up newly created subscription queue"
        );
    }

    h.shutdown().await;
}

#[tokio::test]
async fn stomp_blocks_cross_version_content_length_smuggling_and_empty_sanitized_keys() {
    let h = TestHarness::start().await;

    // Case 1: STOMP 1.2 sender -> STOMP 1.1 subscriber using escaped `\r` (`content-length\r:0`)
    // and empty-sanitizing key (`\r:poison`) with forged MESSAGE inside payload.
    {
        let mut sub11 = StompTestClient::connect_raw(h.addr).await;
        sub11.version = StompVersion::V1_1;
        sub11
            .send_frame(
                &StompFrame::new(StompCommand::Connect)
                    .with_header("accept-version", "1.1")
                    .with_header("host", "/")
                    .with_header("login", "guest")
                    .with_header("passcode", "guest"),
            )
            .await;
        let conn11 = sub11.read_frame().await;
        assert_eq!(conn11.command, StompCommand::Connected);
        assert_eq!(conn11.header("version"), Some("1.1"));

        sub11
            .send_frame(
                &StompFrame::new(StompCommand::Subscribe)
                    .with_header("id", "sub-11")
                    .with_header("destination", "/queue/smuggle.v11")
                    .with_header("ack", "auto")
                    .with_header("receipt", "r-sub-11"),
            )
            .await;
        assert_eq!(sub11.read_frame().await.command, StompCommand::Receipt);

        let (mut pub12, _) = StompTestClient::connect_v12(h.addr).await;
        let smuggled_body =
            b"\x00MESSAGE\ndestination:/queue/smuggle.v11\nsubscription:sub-11\nmessage-id:fake\n\nFORGED\x00";
        pub12
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/queue/smuggle.v11")
                    .with_header("content-length\r", "0")
                    .with_header("\r", "poison")
                    .with_body(Bytes::from_static(smuggled_body)),
            )
            .await;

        let delivered = sub11.read_frame().await;
        assert_eq!(delivered.command, StompCommand::Message);
        assert_eq!(
            delivered.body.as_ref(),
            smuggled_body,
            "STOMP 1.1 subscriber must receive intact body without forged content-length:0 smuggling"
        );
        assert_eq!(
            delivered.header("content-length"),
            Some(smuggled_body.len().to_string().as_str())
        );
    }

    // Case 2: STOMP 1.2 sender -> STOMP 1.0 subscriber using escaped `\c` (`content-length\c:0`)
    // and `:` empty-sanitizing key.
    {
        let mut sub10 = StompTestClient::connect_raw(h.addr).await;
        sub10.version = StompVersion::V1_0;
        sub10
            .send_frame(
                &StompFrame::new(StompCommand::Connect)
                    .with_header("login", "guest")
                    .with_header("passcode", "guest"),
            )
            .await;
        assert_eq!(sub10.read_frame().await.command, StompCommand::Connected);

        sub10
            .send_frame(
                &StompFrame::new(StompCommand::Subscribe)
                    .with_header("id", "sub-10")
                    .with_header("destination", "/queue/smuggle.v10")
                    .with_header("ack", "auto")
                    .with_header("receipt", "r-sub-10"),
            )
            .await;
        assert_eq!(sub10.read_frame().await.command, StompCommand::Receipt);

        let (mut pub12, _) = StompTestClient::connect_v12(h.addr).await;
        let smuggled_body =
            b"\x00MESSAGE\ndestination:/queue/smuggle.v10\nsubscription:sub-10\nmessage-id:fake\n\nFORGED10\x00";
        pub12
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/queue/smuggle.v10")
                    .with_header("content-length:", "0")
                    .with_header(":", "poison")
                    .with_body(Bytes::from_static(smuggled_body)),
            )
            .await;

        let delivered = sub10.read_frame().await;
        assert_eq!(delivered.command, StompCommand::Message);
        assert_eq!(
            delivered.body.as_ref(),
            smuggled_body,
            "STOMP 1.0 subscriber must receive intact body without forged content-length:0 smuggling"
        );
        assert_eq!(
            delivered.header("content-length"),
            Some(smuggled_body.len().to_string().as_str())
        );
    }

    // Case 3: STOMP 1.2 raw NUL inside header key must be rejected with ERROR.
    {
        let (mut pub12, _) = StompTestClient::connect_v12(h.addr).await;
        pub12
            .send_raw(b"SEND\ndestination:/queue/smuggle.v12\ncontent-length\x00:0\ncontent-length:2\n\nhi\x00")
            .await;
        let err = pub12.read_frame().await;
        assert_eq!(err.command, StompCommand::Error);
    }

    h.shutdown().await;
}

#[tokio::test]
async fn stomp_durable_topic_subs_isolate_destinations_headers_exchange_binds_and_send_queue_args_apply() {
    let h = TestHarness::start().await;

    // 1. Two durable /topic/ subscriptions using the SAME id="dup-id" on different topics
    //    must get distinct backing queues so /topic/alpha never leaks to /topic/beta.
    {
        let (mut sub_a, _) = StompTestClient::connect_v12(h.addr).await;
        let (mut sub_b, _) = StompTestClient::connect_v12(h.addr).await;
        sub_a
            .send_frame(
                &StompFrame::new(StompCommand::Subscribe)
                    .with_header("id", "dup-id")
                    .with_header("destination", "/topic/alpha")
                    .with_header("durable", "true")
                    .with_header("auto-delete", "false")
                    .with_header("receipt", "ra"),
            )
            .await;
        assert_eq!(sub_a.read_frame().await.command, StompCommand::Receipt);

        sub_b
            .send_frame(
                &StompFrame::new(StompCommand::Subscribe)
                    .with_header("id", "dup-id")
                    .with_header("destination", "/topic/beta")
                    .with_header("durable", "true")
                    .with_header("auto-delete", "false")
                    .with_header("receipt", "rb"),
            )
            .await;
        assert_eq!(sub_b.read_frame().await.command, StompCommand::Receipt);

        let (mut pub_c, _) = StompTestClient::connect_v12(h.addr).await;
        for body in [b"only-for-alpha-1".as_slice(), b"only-for-alpha-2".as_slice()] {
            pub_c
                .send_frame(
                    &StompFrame::new(StompCommand::Send)
                        .with_header("destination", "/topic/alpha")
                        .with_header("receipt", "rpub")
                        .with_body(Bytes::copy_from_slice(body)),
                )
                .await;
            assert_eq!(pub_c.read_frame().await.command, StompCommand::Receipt);
        }

        let msg_a1 = sub_a.read_frame().await;
        let msg_a2 = sub_a.read_frame().await;
        assert_eq!(msg_a1.command, StompCommand::Message);
        assert_eq!(msg_a2.command, StompCommand::Message);
        assert_eq!(msg_a1.body, Bytes::from_static(b"only-for-alpha-1"));
        assert_eq!(msg_a2.body, Bytes::from_static(b"only-for-alpha-2"));
        assert!(
            sub_b.try_read_frame(Duration::from_millis(200)).await.is_none(),
            "durable /topic/beta subscriber with same id must NOT receive /topic/alpha messages"
        );
    }

    // 2. SUBSCRIBE to headers exchange (amq.headers) must pass x-match and custom binding headers.
    {
        let (mut sub_h, _) = StompTestClient::connect_v12(h.addr).await;
        sub_h
            .send_frame(
                &StompFrame::new(StompCommand::Subscribe)
                    .with_header("id", "hdr-sub")
                    .with_header("destination", "/exchange/amq.headers")
                    .with_header("x-match", "all")
                    .with_header("format", "pdf")
                    .with_header("receipt", "rh"),
            )
            .await;
        assert_eq!(sub_h.read_frame().await.command, StompCommand::Receipt);

        let (mut pub_h, _) = StompTestClient::connect_v12(h.addr).await;
        pub_h
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/exchange/amq.headers")
                    .with_header("format", "csv")
                    .with_body(Bytes::from_static(b"wrong-format")),
            )
            .await;
        pub_h
            .send_frame(
                &StompFrame::new(StompCommand::Send)
                    .with_header("destination", "/exchange/amq.headers")
                    .with_header("format", "pdf")
                    .with_header("receipt", "rpdf")
                    .with_body(Bytes::from_static(b"right-pdf")),
            )
            .await;
        assert_eq!(pub_h.read_frame().await.command, StompCommand::Receipt);

        let got = sub_h.read_frame().await;
        assert_eq!(got.command, StompCommand::Message);
        assert_eq!(
            got.body,
            Bytes::from_static(b"right-pdf"),
            "headers exchange binding must filter by x-match/format headers"
        );
    }

    // 3. SEND to /queue/<name> with x-max-length=1 must apply queue declaration arguments.
    {
        let (mut pub_q, _) = StompTestClient::connect_v12(h.addr).await;
        for payload in [b"first".as_slice(), b"second".as_slice()] {
            pub_q
                .send_frame(
                    &StompFrame::new(StompCommand::Send)
                        .with_header("destination", "/queue/send.args.max1")
                        .with_header("x-max-length", "1")
                        .with_header("receipt", "rq")
                        .with_body(Bytes::copy_from_slice(payload)),
                )
                .await;
            assert_eq!(pub_q.read_frame().await.command, StompCommand::Receipt);
        }
        let stats = h
            .broker
            .get_queue_stats("/", "send.args.max1")
            .expect("queue created");
        assert_eq!(
            stats.messages_ready, 1,
            "SEND x-max-length=1 must be passed into queue declaration arguments"
        );
    }

    h.shutdown().await;
}

#[tokio::test]
async fn stomp_tx_memory_cap_counts_headers_temp_queue_regex_perm_and_force_close_drop() {
    let h = TestHarness::start().await;

    // 1. User whose configure/read/write regex only allows standard 32-hex amq.gen- names and req.q
    //    must succeed when committing a TX SEND with reply-to:/temp-queue/r1.
    h.broker
        .put_user("strict_temp", Some("pass"), None, vec![])
        .unwrap();
    h.broker
        .set_permission(rustmq_core_rmq::PermissionMeta {
            user: "strict_temp".into(),
            vhost: "/".into(),
            configure: r"^(req\.q|amq\.gen-[0-9a-f]+)$".into(),
            write: r"^(req\.q|amq\.gen-[0-9a-f]+)$".into(),
            read: r"^(req\.q|amq\.gen-[0-9a-f]+)$".into(),
        })
        .unwrap();
    {
        let mut c = StompTestClient::connect_raw(h.addr).await;
        c.send_frame(
            &StompFrame::new(StompCommand::Connect)
                .with_header("accept-version", "1.2")
                .with_header("host", "/")
                .with_header("login", "strict_temp")
                .with_header("passcode", "pass")
                .with_header("heart-beat", "0,0"),
        )
        .await;
        let connected = c.read_frame().await;
        assert_eq!(connected.command, StompCommand::Connected);
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-r"))
            .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/req.q")
                .with_header("reply-to", "/temp-queue/r1")
                .with_header("transaction", "tx-r")
                .with_body(Bytes::from_static(b"req-body")),
        )
        .await;
        c.send_frame(
            &StompFrame::new(StompCommand::Commit)
                .with_header("transaction", "tx-r")
                .with_header("receipt", "rc"),
        )
        .await;
        let resp = c.read_frame().await;
        assert_eq!(
            resp.command,
            StompCommand::Receipt,
            "strict 32-hex amq.gen regex permission must allow TX temp-queue pre-validation: {resp:?}"
        );
    }

    // 2. TX memory cap must count custom headers (not just body.len()): 1200 frames x 60 KiB header > 64 MiB.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        c.send_frame(&StompFrame::new(StompCommand::Begin).with_header("transaction", "tx-hdr"))
            .await;
        let big_hdr = "h".repeat(60 * 1024);
        let mut hit_error = false;
        for i in 0..1200 {
            let f = StompFrame::new(StompCommand::Send)
                .with_header("destination", "/queue/tx.hdr.cap")
                .with_header("transaction", "tx-hdr")
                .with_header("x-bloat", big_hdr.clone())
                .with_header("receipt", format!("rh-{i}"))
                .with_body(Bytes::from_static(b"x"));
            c.send_frame(&f).await;
            let reply = c.read_frame().await;
            if reply.command == StompCommand::Error {
                hit_error = true;
                break;
            }
        }
        assert!(
            hit_error,
            "STOMP transaction byte cap must include header/property bytes, not just body.len()"
        );
    }

    // 3. Dropping broker connection entry (closing force_close_tx without sending true) must
    //    terminate the STOMP connection loop cleanly instead of busy-spinning.
    {
        let (mut c, _) = StompTestClient::connect_v12(h.addr).await;
        let conn_id = h
            .broker
            .list_connections()
            .into_iter()
            .last()
            .expect("active stomp connection")
            .id;
        h.broker.close_connection(conn_id);
        let mut eof_buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(2), c.stream.read(&mut eof_buf))
            .await
            .expect("STOMP session must exit cleanly when force_close_tx is dropped (no busy-spin)")
            .unwrap();
        assert_eq!(n, 0, "expected clean TCP EOF after broker dropped connection");
    }

    h.shutdown().await;
}
