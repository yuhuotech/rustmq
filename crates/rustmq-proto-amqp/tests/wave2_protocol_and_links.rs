use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::{Bytes, BytesMut};
use rcgen::generate_simple_self_signed;
use rustmq_common::ByteSize;
use rustmq_common::tls::{
    TlsClientOptions, TlsServerOptions, build_tls_acceptor, build_tls_connector,
    server_name_from_host,
};
use rustmq_config::{FederationUpstreamConfig, RustMqConfig, ShovelConfig};
use rustmq_core_rmq::{
    BasicProperties, ExchangeDeclareOptions, FieldTable, FieldValue, PermissionMeta, PolicyMeta,
    PublishRequest, QueueDeclareOptions, RabbitMqBroker, RuntimeParameter, VHostMeta, reply_code,
};
use rustmq_proto_amqp::{
    AMQP_PROTOCOL_HEADER, AmqpMethod, BASIC_CLASS_ID, ContentHeader, FRAME_BODY, FRAME_HEADER,
    FRAME_METHOD, LinkSupervisor, RawFrame, decode_content_header, encode_content_header,
    handle_amqp091_stream, read_frame, split_body_frames, start_amqp_server, start_amqps_server,
    start_management_server, start_management_tls_server, write_frame,
};
use rustmq_storage::StorageHub;
use serde_json::{Value as JsonValue, json};
use tempfile::tempdir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

fn make_cfg(dir: &Path, node_id: u64) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = node_id;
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

async fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<(&str, &str)>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    send_http_on_stream(&mut stream, method, path, auth, body).await
}

async fn send_http_on_stream<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    method: &str,
    path: &str,
    auth: Option<(&str, &str)>,
    body: Option<&str>,
) -> (u16, String) {
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some((user, pass)) = auth {
        let token = BASE64.encode(format!("{user}:{pass}"));
        req.push_str(&format!("Authorization: Basic {token}\r\n"));
    }
    if let Some(b) = body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", b.len()));
        req.push_str("\r\n");
        req.push_str(b);
    } else {
        req.push_str("\r\n");
    }
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();

    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (headers, resp_body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status_line = headers.lines().next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    (status, resp_body.to_owned())
}

async fn amqp_handshake_and_open_channel<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    user: &str,
    pass: &str,
    vhost: &str,
) {
    stream.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
    stream.flush().await.unwrap();

    let start = read_frame(stream, 131_072).await.unwrap();
    assert!(matches!(
        AmqpMethod::decode(&start.payload).unwrap(),
        AmqpMethod::ConnectionStart { .. }
    ));

    let start_ok = AmqpMethod::ConnectionStartOk {
        client_properties: FieldTable::new(),
        mechanism: "PLAIN".into(),
        response: format!("\0{user}\0{pass}").into_bytes(),
        locale: "en_US".into(),
    };
    write_frame(stream, &RawFrame::method(0, start_ok.encode()))
        .await
        .unwrap();
    stream.flush().await.unwrap();

    let tune = read_frame(stream, 131_072).await.unwrap();
    assert!(matches!(
        AmqpMethod::decode(&tune.payload).unwrap(),
        AmqpMethod::ConnectionTune { .. }
    ));

    write_frame(
        stream,
        &RawFrame::method(
            0,
            AmqpMethod::ConnectionTuneOk {
                channel_max: 2047,
                frame_max: 131_072,
                heartbeat: 0,
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    write_frame(
        stream,
        &RawFrame::method(
            0,
            AmqpMethod::ConnectionOpen {
                virtual_host: vhost.into(),
                reserved_1: String::new(),
                reserved_2: false,
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    stream.flush().await.unwrap();

    let open_ok = read_frame(stream, 131_072).await.unwrap();
    assert!(matches!(
        AmqpMethod::decode(&open_ok.payload).unwrap(),
        AmqpMethod::ConnectionOpenOk { .. }
    ));

    write_frame(
        stream,
        &RawFrame::method(
            1,
            AmqpMethod::ChannelOpen {
                reserved_1: String::new(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    stream.flush().await.unwrap();

    let ch_ok = read_frame(stream, 131_072).await.unwrap();
    assert!(matches!(
        AmqpMethod::decode(&ch_ok.payload).unwrap(),
        AmqpMethod::ChannelOpenOk { .. }
    ));
}

async fn amqp_publish_and_consume_check<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    queue: &str,
    payload: &[u8],
) {
    write_frame(
        stream,
        &RawFrame::method(
            1,
            AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: queue.into(),
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    stream.flush().await.unwrap();
    let decl_ok = read_frame(stream, 131_072).await.unwrap();
    assert!(matches!(
        AmqpMethod::decode(&decl_ok.payload).unwrap(),
        AmqpMethod::QueueDeclareOk { .. }
    ));

    // Publish message.
    write_frame(
        stream,
        &RawFrame::method(
            1,
            AmqpMethod::BasicPublish {
                reserved_1: 0,
                exchange: String::new(),
                routing_key: queue.into(),
                mandatory: false,
                immediate: false,
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    let body = Bytes::copy_from_slice(payload);
    let hdr = encode_content_header(&ContentHeader {
        class_id: BASIC_CLASS_ID,
        weight: 0,
        body_size: body.len() as u64,
        properties: BasicProperties::default(),
    });
    write_frame(stream, &RawFrame::header(1, hdr)).await.unwrap();
    for bf in split_body_frames(1, &body, 131_072) {
        write_frame(stream, &bf).await.unwrap();
    }

    // Consume message.
    write_frame(
        stream,
        &RawFrame::method(
            1,
            AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: queue.into(),
                consumer_tag: "tls-ctag".into(),
                no_local: false,
                no_ack: true,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::new(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    stream.flush().await.unwrap();

    let mut got_consume_ok = false;
    let mut delivered_body: Option<Bytes> = None;
    while !got_consume_ok || delivered_body.is_none() {
        let f = read_frame(stream, 131_072).await.unwrap();
        assert_eq!(f.frame_type, FRAME_METHOD);
        match AmqpMethod::decode(&f.payload).unwrap() {
            AmqpMethod::BasicConsumeOk { .. } => got_consume_ok = true,
            AmqpMethod::BasicDeliver { .. } => {
                let hf = read_frame(stream, 131_072).await.unwrap();
                assert_eq!(hf.frame_type, FRAME_HEADER);
                let ch = decode_content_header(&hf.payload).unwrap();
                let mut buf = BytesMut::new();
                while (buf.len() as u64) < ch.body_size {
                    let bf = read_frame(stream, 131_072).await.unwrap();
                    assert_eq!(bf.frame_type, FRAME_BODY);
                    buf.extend_from_slice(&bf.payload);
                }
                delivered_body = Some(buf.freeze());
            }
            other => panic!("unexpected method: {other:?}"),
        }
    }
    assert_eq!(delivered_body.unwrap().as_ref(), payload);
}

// =========================================================================
// 5. Real AMQPS TLS, Pre-Sniffed Protocol Multiplexing, Management HTTPS
// =========================================================================

#[tokio::test]
async fn amqps_tls_handshake_publish_consume_multiplex_and_https_management() {
    let dir = tempdir().unwrap();
    let cert_dir = dir.path().join("certs");
    fs::create_dir_all(&cert_dir).unwrap();

    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = cert_dir.join("server.pem");
    let key_path = cert_dir.join("server.key");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path,
        client_ca_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();
    let connector = build_tls_connector(&TlsClientOptions {
        ca_cert_path: Some(cert_path),
        client_cert_path: None,
        client_key_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();

    let cfg = make_cfg(dir.path(), 1);
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // A. Real AMQPS TLS server
    let amqps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let amqps_addr = amqps_listener.local_addr().unwrap();
    let b_amqps = Arc::clone(&broker);
    let rx_amqps = shutdown_rx.clone();
    let acc_amqps = acceptor.clone();
    let amqps_srv = tokio::spawn(async move {
        start_amqps_server(amqps_listener, acc_amqps, b_amqps, rx_amqps)
            .await
            .unwrap();
    });

    let tcp = TcpStream::connect(amqps_addr).await.unwrap();
    let mut tls_client = connector
        .connect(server_name_from_host("localhost").unwrap(), tcp)
        .await
        .unwrap();
    amqp_handshake_and_open_channel(&mut tls_client, "guest", "guest", "/").await;
    amqp_publish_and_consume_check(&mut tls_client, "amqps.q", b"encrypted-hello").await;
    drop(tls_client);

    // B. Pre-sniffed protocol header multiplexing path (`handle_amqp091_stream` with `first_8_bytes = Some(...)`)
    let mux_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mux_addr = mux_listener.local_addr().unwrap();
    let b_mux = Arc::clone(&broker);
    let rx_mux = shutdown_rx.clone();
    let mux_task = tokio::spawn(async move {
        let (mut sock, peer) = mux_listener.accept().await.unwrap();
        let mut first8 = [0u8; 8];
        sock.read_exact(&mut first8).await.unwrap();
        assert_eq!(first8, AMQP_PROTOCOL_HEADER);
        handle_amqp091_stream(sock, Some(first8), peer, None, b_mux, rx_mux)
            .await
            .unwrap();
    });

    let mut mux_client = TcpStream::connect(mux_addr).await.unwrap();
    amqp_handshake_and_open_channel(&mut mux_client, "guest", "guest", "/").await;
    amqp_publish_and_consume_check(&mut mux_client, "mux.q", b"muxed-amqp091").await;
    drop(mux_client);
    mux_task.await.unwrap();

    // C. Management HTTPS (TLS) server
    let https_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let https_addr = https_listener.local_addr().unwrap();
    let b_https = Arc::clone(&broker);
    let rx_https = shutdown_rx.clone();
    let https_srv = tokio::spawn(async move {
        start_management_tls_server(https_listener, acceptor, b_https, rx_https)
            .await
            .unwrap();
    });

    let https_tcp = TcpStream::connect(https_addr).await.unwrap();
    let mut https_client = connector
        .connect(server_name_from_host("localhost").unwrap(), https_tcp)
        .await
        .unwrap();
    let (status, body) = send_http_on_stream(
        &mut https_client,
        "GET",
        "/api/overview",
        Some(("guest", "guest")),
        None,
    )
    .await;
    assert_eq!(status, 200);
    let ov: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(ov["product_name"], "RabbitMQ");
    let ex_types: Vec<&str> = ov["exchange_types"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["name"].as_str())
        .collect();
    assert!(ex_types.contains(&"x-consistent-hash"));
    assert!(ex_types.contains(&"x-random"));

    let _ = shutdown_tx.send(true);
    amqps_srv.await.unwrap();
    https_srv.await.unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// 6. Real TCP AMQP 0-9-1 Shovel & Federation Between Two Live Brokers
// =========================================================================

#[tokio::test]
async fn real_tcp_shovel_and_federation_with_loop_prevention() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();

    let cfg_a = make_cfg(dir_a.path(), 1);
    let storage_a = Arc::new(StorageHub::open(&cfg_a).unwrap());
    let broker_a = RabbitMqBroker::open(&cfg_a, Arc::clone(&storage_a)).unwrap();
    broker_a.set_cluster_name("cluster-a");

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let (shut_a_tx, shut_a_rx) = watch::channel(false);
    let ba_srv = Arc::clone(&broker_a);
    let srv_a = tokio::spawn(async move {
        start_amqp_server(listener_a, ba_srv, shut_a_rx)
            .await
            .unwrap();
    });

    // Declare source queue + federated exchange on Broker A.
    broker_a
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "shovel.src",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "fed.events",
            ExchangeDeclareOptions {
                exchange_type: "topic".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "fed.a.sink",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "fed.a.sink",
            "fed.events",
            "order.#",
            FieldTable::new(),
        )
        .unwrap();

    // Configure Broker B with:
    //  1) Remote TCP Shovel pulling from Broker A `shovel.src` -> Broker B `shovel.dest`
    //  2) Local Shovel moving `local.src` -> `local.dest` (added dynamically via parameter!)
    //  3) Remote TCP Federation upstream pulling `fed.events` from Broker A with max_hops = 1
    let mut cfg_b = make_cfg(dir_b.path(), 2);
    cfg_b.rabbitmq.shovels.push(ShovelConfig {
        name: "a-to-b".into(),
        vhost: "/".into(),
        src_uri: format!("amqp://guest:guest@127.0.0.1:{}/%2F", addr_a.port()),
        src_queue: "shovel.src".into(),
        dest_uri: "local".into(),
        dest_exchange: String::new(),
        dest_routing_key: String::new(),
        dest_queue: "shovel.dest".into(),
    });
    cfg_b.rabbitmq.federation_upstreams.push(FederationUpstreamConfig {
        name: "upstream-a".into(),
        vhost: "/".into(),
        uri: format!("amqp://guest:guest@127.0.0.1:{}/%2F", addr_a.port()),
        exchange: "fed.events".into(),
        queue: String::new(),
        max_hops: 1,
    });

    let storage_b = Arc::new(StorageHub::open(&cfg_b).unwrap());
    let broker_b = RabbitMqBroker::open(&cfg_b, Arc::clone(&storage_b)).unwrap();
    broker_b.set_cluster_name("cluster-b");

    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let (shut_b_tx, shut_b_rx) = watch::channel(false);
    let bb_srv = Arc::clone(&broker_b);
    let shut_b_srv = shut_b_rx.clone();
    let srv_b = tokio::spawn(async move {
        start_amqp_server(listener_b, bb_srv, shut_b_srv)
            .await
            .unwrap();
    });

    // Declare destination queues & federated exchange on Broker B.
    for q in ["shovel.dest", "local.src", "local.dest", "fed.b.sink"] {
        broker_b
            .declare_queue(
                None,
                Some("guest"),
                "/",
                q,
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
    }
    broker_b
        .declare_exchange(
            Some("guest"),
            "/",
            "fed.events",
            ExchangeDeclareOptions {
                exchange_type: "topic".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker_b
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "fed.b.sink",
            "fed.events",
            "order.#",
            FieldTable::new(),
        )
        .unwrap();

    // Also install reverse federation on Broker A -> Broker B (bidirectional loop test!).
    let mut cfg_a_links = cfg_a.clone();
    cfg_a_links
        .rabbitmq
        .federation_upstreams
        .push(FederationUpstreamConfig {
            name: "upstream-b".into(),
            vhost: "/".into(),
            uri: format!("amqp://guest:guest@127.0.0.1:{}/%2F", addr_b.port()),
            exchange: "fed.events".into(),
            queue: String::new(),
            max_hops: 1,
        });

    let links_b = LinkSupervisor::start(&cfg_b, Arc::clone(&broker_b), shut_b_rx.clone());
    let links_a = LinkSupervisor::start(&cfg_a_links, Arc::clone(&broker_a), shut_a_rx_from(&shut_a_tx));

    // Give remote links a moment to connect & subscribe.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 1. Test Remote TCP Shovel: publish on Broker A -> arrives in Broker B `shovel.dest`!
    broker_a
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "shovel.src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    message_id: Some("shv-1".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"across-tcp-shovel"),
            },
        )
        .await
        .unwrap();

    let mut received_shovel = None;
    for _ in 0..40 {
        let msgs = broker_b
            .management_get_messages("guest", "/", "shovel.dest", 1, false, false)
            .await
            .unwrap();
        if let Some(m) = msgs.into_iter().next() {
            received_shovel = Some(m);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let shv_msg = received_shovel.expect("remote TCP shovel must deliver message to Broker B");
    assert_eq!(shv_msg.body, Bytes::from_static(b"across-tcp-shovel"));
    assert_eq!(shv_msg.properties.message_id.as_deref(), Some("shv-1"));
    assert_eq!(broker_a.get_queue_stats("/", "shovel.src").unwrap().messages, 0);

    // 2. Test Dynamic Local Shovel via RuntimeParameter!
    broker_b
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "dyn-local".into(),
            value: json!({
                "src-uri": "local",
                "src-queue": "local.src",
                "dest-uri": "local",
                "dest-queue": "local.dest"
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    broker_b
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "local.src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"fast-local-shovel"),
            },
        )
        .await
        .unwrap();
    let mut local_got = None;
    for _ in 0..40 {
        let msgs = broker_b
            .management_get_messages("guest", "/", "local.dest", 1, false, false)
            .await
            .unwrap();
        if let Some(m) = msgs.into_iter().next() {
            local_got = Some(m);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        local_got.expect("dynamic local shovel must move message").body,
        Bytes::from_static(b"fast-local-shovel")
    );

    // 3. Test Real TCP Federation + x-received-from + bidirectional loop prevention (max_hops=1)!
    broker_a
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "fed.events".into(),
                routing_key: "order.created".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"federated-event-1"),
            },
        )
        .await
        .unwrap();

    let mut fed_got = None;
    for _ in 0..40 {
        let msgs = broker_b
            .management_get_messages("guest", "/", "fed.b.sink", 1, false, false)
            .await
            .unwrap();
        if let Some(m) = msgs.into_iter().next() {
            fed_got = Some(m);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let fed_msg = fed_got.expect("federated message must reach Broker B");
    assert_eq!(fed_msg.body, Bytes::from_static(b"federated-event-1"));
    assert_eq!(fed_msg.routing_key, "order.created");
    let recv_from = fed_msg
        .properties
        .headers
        .as_ref()
        .and_then(|h| h.get("x-received-from"))
        .and_then(FieldValue::as_array)
        .expect("federated message must carry x-received-from header");
    assert_eq!(recv_from.len(), 1);
    let hop0 = recv_from[0].as_table().unwrap();
    assert_eq!(hop0.get("exchange").and_then(FieldValue::as_str), Some("fed.events"));
    assert_eq!(
        hop0.get("cluster-name").and_then(FieldValue::as_str),
        Some("cluster-a")
    );

    // Wait briefly and verify reverse federation B -> A did NOT loop the message back to A!
    tokio::time::sleep(Duration::from_millis(200)).await;
    let a_msgs = broker_a
        .management_get_messages("guest", "/", "fed.a.sink", 10, false, false)
        .await
        .unwrap();
    assert_eq!(
        a_msgs.len(),
        1,
        "Broker A should have ONLY the original publish, zero looped-back copies"
    );

    let _ = shut_a_tx.send(true);
    let _ = shut_b_tx.send(true);
    links_a.join().await;
    links_b.join().await;
    srv_a.await.unwrap();
    srv_b.await.unwrap();
    broker_a.shutdown().await.unwrap();
    broker_b.shutdown().await.unwrap();
    storage_a.shutdown().await.unwrap();
    storage_b.shutdown().await.unwrap();
}

fn shut_a_rx_from(tx: &watch::Sender<bool>) -> watch::Receiver<bool> {
    tx.subscribe()
}

// =========================================================================
// 7. Management HTTP API: /api/definitions, /api/parameters, DELETE bindings & connections
// =========================================================================

#[tokio::test]
async fn management_definitions_roundtrip_parameters_delete_bindings_and_close_connection() {
    let dir1 = tempdir().unwrap();
    let cfg1 = make_cfg(dir1.path(), 1);
    let storage1 = Arc::new(StorageHub::open(&cfg1).unwrap());
    let broker1 = RabbitMqBroker::open(&cfg1, Arc::clone(&storage1)).unwrap();

    // Populate broker1 with full topology: vhost, user, permission, parameter, policy, exchanges, queues, bindings.
    broker1
        .put_vhost(VHostMeta {
            name: "shop".into(),
            description: "Shop vhost".into(),
            tags: vec!["prod".into()],
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker1
        .put_user("app", Some("pass123"), None, vec!["management".into()])
        .unwrap();
    broker1
        .set_permission(PermissionMeta {
            user: "app".into(),
            vhost: "shop".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    let mut pol_def = BTreeMap::new();
    pol_def.insert("max-length".into(), json!(500));
    broker1
        .put_policy(PolicyMeta {
            vhost: "shop".into(),
            name: "cap500".into(),
            pattern: "^orders\\..*".into(),
            apply_to: "queues".into(),
            priority: 5,
            definition: pol_def,
        })
        .unwrap();
    broker1
        .declare_exchange(
            None,
            "shop",
            "orders.hash",
            ExchangeDeclareOptions {
                exchange_type: "x-consistent-hash".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker1
        .declare_exchange(
            None,
            "shop",
            "orders.fanout",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    let mut stream_args = FieldTable::new();
    stream_args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker1
        .declare_queue(
            None,
            None,
            "shop",
            "orders.stream",
            QueueDeclareOptions {
                durable: true,
                arguments: stream_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker1
        .bind_queue(
            None,
            None,
            "shop",
            "orders.stream",
            "orders.hash",
            "10",
            FieldTable::new(),
        )
        .unwrap();
    broker1
        .bind_exchange(
            None,
            "shop",
            "orders.hash",
            "orders.fanout",
            "e2e",
            FieldTable::new(),
        )
        .unwrap();

    // Start AMQP + Management HTTP on broker1.
    let (shut1_tx, shut1_rx) = watch::channel(false);
    let amqp_l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let amqp_addr1 = amqp_l1.local_addr().unwrap();
    let b1_a = Arc::clone(&broker1);
    let s1_a = shut1_rx.clone();
    let amqp_srv1 = tokio::spawn(async move {
        start_amqp_server(amqp_l1, b1_a, s1_a).await.unwrap();
    });

    let mgmt_l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mgmt_addr1 = mgmt_l1.local_addr().unwrap();
    let b1_m = Arc::clone(&broker1);
    let s1_m = shut1_rx.clone();
    let mgmt_srv1 = tokio::spawn(async move {
        start_management_server(mgmt_l1, b1_m, s1_m).await.unwrap();
    });

    let auth = Some(("guest", "guest"));

    // 1. Parameters CRUD via HTTP
    let (st, _) = http_request(
        mgmt_addr1,
        "PUT",
        "/api/parameters/shovel/shop/my-shovel",
        auth,
        Some(r#"{"value":{"src-uri":"local","src-queue":"q1","dest-uri":"local","dest-queue":"q2"}}"#),
    )
    .await;
    assert_eq!(st, 201);

    let (st, body) = http_request(mgmt_addr1, "GET", "/api/parameters", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, body) = http_request(mgmt_addr1, "GET", "/api/parameters/shovel", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, body) = http_request(
        mgmt_addr1,
        "GET",
        "/api/parameters/shovel/shop/my-shovel",
        auth,
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["name"], "my-shovel");

    // 2. Export full definitions from broker1!
    let (st, defs_body) = http_request(mgmt_addr1, "GET", "/api/definitions", auth, None).await;
    assert_eq!(st, 200);
    let defs: JsonValue = serde_json::from_str(&defs_body).unwrap();
    assert!(defs["vhosts"].as_array().unwrap().iter().any(|v| v["name"] == "shop"));
    assert!(defs["users"].as_array().unwrap().iter().any(|u| u["name"] == "app"));
    assert!(defs["parameters"].as_array().unwrap().iter().any(|p| p["name"] == "my-shovel"));
    assert!(defs["policies"].as_array().unwrap().iter().any(|p| p["name"] == "cap500"));
    assert!(defs["exchanges"].as_array().unwrap().iter().any(|e| e["name"] == "orders.hash"));
    assert!(defs["queues"].as_array().unwrap().iter().any(|q| q["name"] == "orders.stream"));
    assert_eq!(defs["bindings"].as_array().unwrap().len(), 2);

    // 3. Test DELETE /api/bindings for both queue and exchange bindings!
    // Unpermitted user on vhost "shop" receives 403; permitted user "app" deletes with 204.
    let (st, _) = http_request(
        mgmt_addr1,
        "DELETE",
        "/api/bindings/shop/e/orders.hash/q/orders.stream/10",
        auth,
        None,
    )
    .await;
    assert_eq!(st, 403);

    let app_auth = Some(("app", "pass123"));
    let (st, _) = http_request(
        mgmt_addr1,
        "DELETE",
        "/api/bindings/shop/e/orders.hash/q/orders.stream/10",
        app_auth,
        None,
    )
    .await;
    assert_eq!(st, 204);
    let (st, _) = http_request(
        mgmt_addr1,
        "DELETE",
        "/api/bindings/shop/e/orders.fanout/e/orders.hash/e2e",
        app_auth,
        None,
    )
    .await;
    assert_eq!(st, 204);
    assert!(broker1.list_explicit_bindings(Some("shop")).is_empty());

    // Delete parameter via HTTP
    let (st, _) = http_request(
        mgmt_addr1,
        "DELETE",
        "/api/parameters/shovel/shop/my-shovel",
        auth,
        None,
    )
    .await;
    assert_eq!(st, 204);
    assert!(broker1.list_parameters(None, None).is_empty());

    // 4. Test DELETE /api/connections/{name} closes live AMQP TCP connection!
    let mut live_client = TcpStream::connect(amqp_addr1).await.unwrap();
    amqp_handshake_and_open_channel(&mut live_client, "guest", "guest", "/").await;

    let (st, conns_body) = http_request(mgmt_addr1, "GET", "/api/connections", auth, None).await;
    assert_eq!(st, 200);
    let conns: JsonValue = serde_json::from_str(&conns_body).unwrap();
    let conn_name = conns[0]["name"].as_str().unwrap().to_owned();
    let encoded_name = conn_name
        .replace(':', "%3A")
        .replace(' ', "%20")
        .replace('>', "%3E");

    let (st, _) = http_request(
        mgmt_addr1,
        "DELETE",
        &format!("/api/connections/{encoded_name}"),
        auth,
        None,
    )
    .await;
    assert_eq!(st, 204);

    // Live TCP client receives Connection.Close(320 CONNECTION_FORCED)!
    let close_frame = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut live_client, 131_072))
        .await
        .expect("client should receive Connection.Close")
        .unwrap();
    assert!(matches!(
        AmqpMethod::decode(&close_frame.payload).unwrap(),
        AmqpMethod::ConnectionClose {
            reply_code: reply_code::CONNECTION_FORCED,
            ..
        }
    ));

    // Wait briefly for broker cleanup -> /api/connections is now empty!
    let mut empty = false;
    for _ in 0..20 {
        if broker1.list_connections().is_empty() {
            empty = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(empty, "force-closed connection must be removed from broker");

    // 5. Import exported definitions into a BRAND-NEW fresh broker2 and verify 100% fidelity + idempotency!
    let dir2 = tempdir().unwrap();
    let cfg2 = make_cfg(dir2.path(), 2);
    let storage2 = Arc::new(StorageHub::open(&cfg2).unwrap());
    let broker2 = RabbitMqBroker::open(&cfg2, Arc::clone(&storage2)).unwrap();

    let mgmt_l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mgmt_addr2 = mgmt_l2.local_addr().unwrap();
    let (shut2_tx, shut2_rx) = watch::channel(false);
    let b2_m = Arc::clone(&broker2);
    let mgmt_srv2 = tokio::spawn(async move {
        start_management_server(mgmt_l2, b2_m, shut2_rx)
            .await
            .unwrap();
    });

    // First import -> 204
    let (st, _) = http_request(mgmt_addr2, "POST", "/api/definitions", auth, Some(&defs_body)).await;
    assert_eq!(st, 204);
    // Second identical import (idempotency check) -> 204
    let (st, _) = http_request(mgmt_addr2, "POST", "/api/definitions", auth, Some(&defs_body)).await;
    assert_eq!(st, 204);

    assert!(broker2.get_vhost("shop").is_some());
    assert!(broker2.authenticate("app", "pass123").is_some());
    assert!(broker2.get_permission("shop", "app").is_some());
    assert!(broker2.get_policy("shop", "cap500").is_some());
    assert!(broker2.get_parameter("shovel", "shop", "my-shovel").is_some());
    assert!(broker2.get_exchange("shop", "orders.hash").is_some());
    assert!(broker2.stream_info("shop", "orders.stream").is_ok());
    assert_eq!(broker2.list_explicit_bindings(Some("shop")).len(), 2);

    let _ = shut1_tx.send(true);
    let _ = shut2_tx.send(true);
    amqp_srv1.await.unwrap();
    mgmt_srv1.await.unwrap();
    mgmt_srv2.await.unwrap();
    broker1.shutdown().await.unwrap();
    broker2.shutdown().await.unwrap();
    storage1.shutdown().await.unwrap();
    storage2.shutdown().await.unwrap();
}

#[test]
fn federation_redacts_uri_credentials_and_parses_query_params() {
    use rustmq_proto_amqp::shovel_federation::{
        AmqpEndpoint, parse_amqp_uri, stamp_and_check_federation_headers,
    };

    // 1) x-received-from must redact credentials from upstream URI and record upstream_cluster
    //    so a 2-broker bidirectional federation loop (cluster-a -> cluster-b -> cluster-a) is
    //    blocked even when max_hops > 1.
    let mut props = BasicProperties::default();
    assert!(stamp_and_check_federation_headers(
        &mut props,
        "amqp://admin:supersecret@10.0.0.1:5672/prod?heartbeat=30",
        "events",
        "cluster-a",
        "cluster-b",
        false,
        2,
    ));
    let hist = props
        .headers
        .as_ref()
        .and_then(|h| h.get("x-received-from"))
        .and_then(|v| match v {
            FieldValue::FieldArray(a) => Some(a),
            _ => None,
        })
        .unwrap();
    let (hop_uri, hop_cluster) = match &hist[0] {
        FieldValue::FieldTable(t) => (
            t.get("uri").and_then(FieldValue::as_str).unwrap(),
            t.get("cluster-name").and_then(FieldValue::as_str).unwrap(),
        ),
        _ => panic!("expected hop table"),
    };
    assert!(
        !hop_uri.contains("supersecret") && !hop_uri.contains("admin:"),
        "x-received-from uri must not leak credentials: {hop_uri}"
    );
    assert_eq!(hop_uri, "amqp://10.0.0.1:5672/prod?heartbeat=30");
    assert_eq!(hop_cluster, "cluster-a");
    // When cluster-a pulls the message back from cluster-b, cycle detection must drop it!
    assert!(
        !stamp_and_check_federation_headers(
            &mut props,
            "amqp://10.0.0.2:5672/prod",
            "events",
            "cluster-b",
            "cluster-a",
            false,
            2,
        ),
        "A -> B -> A federation loop must be blocked by x-received-from even when max_hops=2"
    );

    // 2) parse_amqp_uri strips ?query params and supports case-insensitive scheme/local host.
    assert_eq!(
        parse_amqp_uri("amqp://u:p@127.0.0.1:5672/tenant?heartbeat=30").unwrap(),
        AmqpEndpoint::Remote {
            host: "127.0.0.1".into(),
            port: 5672,
            user: "u".into(),
            pass: "p".into(),
            vhost: "tenant".into(),
        }
    );
    assert_eq!(
        parse_amqp_uri("amqp://u:p@127.0.0.1:5672?heartbeat=30").unwrap(),
        AmqpEndpoint::Remote {
            host: "127.0.0.1".into(),
            port: 5672,
            user: "u".into(),
            pass: "p".into(),
            vhost: "/".into(),
        }
    );
    assert_eq!(
        parse_amqp_uri("AmQp://LOCAL/myvh?x=1").unwrap(),
        AmqpEndpoint::Local {
            vhost: Some("myvh".into())
        }
    );

    // 3) parse_amqp_uri error messages must never echo plaintext password.
    let err = parse_amqp_uri("amqp://alice:topsecret@127.0.0.1:badport/").unwrap_err();
    assert!(
        !err.to_string().contains("topsecret"),
        "error message leaked password: {err}"
    );
}

#[tokio::test]
async fn shovel_uses_publisher_confirms_and_federation_retries_failed_republish() {
    use rustmq_proto_amqp::shovel_federation::{FederationManager, ShovelManager};

    let open_broker = |dir: &Path, node_id: u64| {
        let cfg = make_cfg(dir, node_id);
        let st = Arc::new(StorageHub::open(&cfg).unwrap());
        let b = RabbitMqBroker::open(&cfg, Arc::clone(&st)).unwrap();
        (st, b)
    };

    // --- Part 1: Remote Shovel must enable Publisher Confirms and NOT ack source on Nack ---
    let src_dir = tempdir().unwrap();
    let dst_dir = tempdir().unwrap();
    let (_src_st, src_broker) = open_broker(src_dir.path(), 1);
    let (_dst_st, dst_broker) = open_broker(dst_dir.path(), 2);

    // Start AMQP TCP server for destination broker.
    let dst_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_addr = dst_listener.local_addr().unwrap();
    let (dst_stop_tx, dst_stop_rx) = watch::channel(false);
    let dst_srv = tokio::spawn({
        let b = Arc::clone(&dst_broker);
        async move {
            let _ = start_amqp_server(dst_listener, b, dst_stop_rx).await;
        }
    });

    // Source queue on src_broker.
    src_broker
        .declare_queue(None, None, "/", "shovel.src", QueueDeclareOptions::default())
        .unwrap();

    // Destination queue on dst_broker with max-length=1 and overflow=reject-publish, pre-filled!
    let mut dst_args = FieldTable::new();
    dst_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    dst_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    dst_broker
        .declare_queue(
            None,
            None,
            "/",
            "shovel.dst",
            QueueDeclareOptions {
                arguments: dst_args,
                ..Default::default()
            },
        )
        .unwrap();
    dst_broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "shovel.dst".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"blocker"),
            },
        )
        .await
        .unwrap();

    // Start local->remote shovel while destination is full.
    let (sh_stop_tx, sh_stop_rx) = watch::channel(false);
    let shovel = ShovelManager::start(
        vec![ShovelConfig {
            name: "confirm-test".into(),
            vhost: "/".into(),
            src_uri: "local".into(),
            src_queue: "shovel.src".into(),
            dest_uri: format!("amqp://guest:guest@127.0.0.1:{}/", dst_addr.port()),
            dest_exchange: String::new(),
            dest_routing_key: String::new(),
            dest_queue: "shovel.dst".into(),
        }],
        Arc::clone(&src_broker),
        sh_stop_rx,
    );

    src_broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "shovel.src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"precious-payload"),
            },
        )
        .await
        .unwrap();

    // Wait long enough for shovel to attempt delivery and get NACKed by reject-publish.
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Drain the blocker from destination; the shoveled message must NOT have been lost!
    let drained = dst_broker
        .management_get_messages("guest", "/", "shovel.dst", 1, false, false)
        .await
        .unwrap();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].body, Bytes::from_static(b"blocker"));

    let mut received_precious = false;
    for _ in 0..40 {
        let msgs = dst_broker
            .management_get_messages("guest", "/", "shovel.dst", 1, false, false)
            .await
            .unwrap();
        if let Some(m) = msgs.first() {
            assert_eq!(m.body, Bytes::from_static(b"precious-payload"));
            received_precious = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        received_precious,
        "shovel must wait for Publisher Confirm and preserve message after destination Nack"
    );

    let _ = sh_stop_tx.send(true);
    shovel.join().await;
    let _ = dst_stop_tx.send(true);
    let _ = dst_srv.await;

    // --- Part 2: Federation must NOT ack upstream if local republish fails/rejects ---
    let up_dir = tempdir().unwrap();
    let dn_dir = tempdir().unwrap();
    let (_up_st, up_broker) = open_broker(up_dir.path(), 3);
    let (_dn_st, dn_broker) = open_broker(dn_dir.path(), 4);
    up_broker.set_cluster_name("upstream-cluster");
    dn_broker.set_cluster_name("downstream-cluster");

    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let (up_stop_tx, up_stop_rx) = watch::channel(false);
    let up_srv = tokio::spawn({
        let b = Arc::clone(&up_broker);
        async move {
            let _ = start_amqp_server(up_listener, b, up_stop_rx).await;
        }
    });

    up_broker
        .declare_queue(None, None, "/", "fed.q", QueueDeclareOptions::default())
        .unwrap();

    // Downstream queue "fed.q" has max-length=1 + reject-publish, pre-filled with a blocker!
    let mut dn_args = FieldTable::new();
    dn_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    dn_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    dn_broker
        .declare_queue(
            None,
            None,
            "/",
            "fed.q",
            QueueDeclareOptions {
                arguments: dn_args,
                ..Default::default()
            },
        )
        .unwrap();
    dn_broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "fed.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"dn-blocker"),
            },
        )
        .await
        .unwrap();

    let (fed_stop_tx, fed_stop_rx) = watch::channel(false);
    let fed = FederationManager::start(
        vec![FederationUpstreamConfig {
            name: "up-q".into(),
            vhost: "/".into(),
            uri: format!("amqp://guest:guest@127.0.0.1:{}/", up_addr.port()),
            exchange: String::new(),
            queue: "fed.q".into(),
            max_hops: 2,
        }],
        Arc::clone(&dn_broker),
        fed_stop_rx,
    );

    up_broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "fed.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"fed-precious"),
            },
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(250)).await;

    // Drain blocker from downstream; fed-precious must arrive on retry!
    let b = dn_broker
        .management_get_messages("guest", "/", "fed.q", 1, false, false)
        .await
        .unwrap();
    assert_eq!(b[0].body, Bytes::from_static(b"dn-blocker"));

    let mut got_fed = false;
    for _ in 0..40 {
        let msgs = dn_broker
            .management_get_messages("guest", "/", "fed.q", 1, false, false)
            .await
            .unwrap();
        if let Some(m) = msgs.first() {
            assert_eq!(m.body, Bytes::from_static(b"fed-precious"));
            got_fed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        got_fed,
        "federation must propagate local republish errors/rejects instead of swallowing and ACKing upstream"
    );

    let _ = fed_stop_tx.send(true);
    fed.join().await;
    let _ = up_stop_tx.send(true);
    let _ = up_srv.await;
}

#[tokio::test]
async fn amqps_mtls_sasl_external_sha256_auth_and_authzid_validation() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path(), 1);
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, certified.cert.pem()).unwrap();
    std::fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    let cert_fp = rustmq_common::tls::cert_der_fingerprint(certified.cert.der().as_ref());
    assert!(cert_fp.starts_with("x509:sha256:") && cert_fp.len() == "x509:sha256:".len() + 64);

    // Register broker user matching the exact SHA-256 certificate fingerprint.
    broker
        .put_user(
            &cert_fp,
            Some("unused-random-secret"),
            None,
            vec!["management".into()],
        )
        .unwrap();
    broker
        .set_permission(rustmq_core_rmq::PermissionMeta {
            user: cert_fp.clone(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path: key_path.clone(),
        client_ca_path: Some(cert_path.clone()),
        alpn_protocols: Vec::new(),
    })
    .unwrap();
    let connector = build_tls_connector(&TlsClientOptions {
        ca_cert_path: Some(cert_path.clone()),
        client_cert_path: Some(cert_path),
        client_key_path: Some(key_path),
        alpn_protocols: Vec::new(),
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn({
        let b = Arc::clone(&broker);
        async move { start_amqps_server(listener, acceptor, b, shutdown_rx).await.unwrap() }
    });

    // 1) Mismatched authzid ("guest") must be rejected even with a valid mTLS client cert.
    {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = connector
            .connect(server_name_from_host("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let start_f = read_frame(&mut tls, 131_072).await.unwrap();
        match AmqpMethod::decode(&start_f.payload).unwrap() {
            AmqpMethod::ConnectionStart { mechanisms, .. } => {
                assert!(mechanisms.split_whitespace().any(|m| m == "EXTERNAL"));
            }
            other => panic!("expected ConnectionStart, got {other:?}"),
        }
        let mut caps = FieldTable::new();
        caps.insert("authentication_failure_close".into(), FieldValue::Bool(true));
        let mut props = FieldTable::new();
        props.insert("capabilities".into(), FieldValue::FieldTable(caps));
        write_frame(
            &mut tls,
            &RawFrame::method(
                0,
                AmqpMethod::ConnectionStartOk {
                    client_properties: props,
                    mechanism: "EXTERNAL".into(),
                    response: b"guest".to_vec(),
                    locale: "en_US".into(),
                }
                .encode(),
            ),
        )
        .await
        .unwrap();
        tls.flush().await.unwrap();
        let close_f = read_frame(&mut tls, 131_072).await.unwrap();
        assert!(matches!(
            AmqpMethod::decode(&close_f.payload).unwrap(),
            AmqpMethod::ConnectionClose {
                reply_code: rustmq_core_rmq::reply_code::ACCESS_REFUSED,
                ..
            }
        ));
    }

    // 2) Empty authzid succeeds via SHA-256 fingerprint user.
    {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = connector
            .connect(server_name_from_host("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = read_frame(&mut tls, 131_072).await.unwrap();
        write_frame(
            &mut tls,
            &RawFrame::method(
                0,
                AmqpMethod::ConnectionStartOk {
                    client_properties: FieldTable::new(),
                    mechanism: "EXTERNAL".into(),
                    response: Vec::new(),
                    locale: "en_US".into(),
                }
                .encode(),
            ),
        )
        .await
        .unwrap();
        tls.flush().await.unwrap();
        let tune_f = read_frame(&mut tls, 131_072).await.unwrap();
        assert!(matches!(
            AmqpMethod::decode(&tune_f.payload).unwrap(),
            AmqpMethod::ConnectionTune { .. }
        ));
    }

    let _ = shutdown_tx.send(true);
    let _ = srv.await;
}

#[tokio::test]
async fn shovel_preserves_non_guest_user_id_and_does_not_ack_unroutable_dest_queue() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path(), 1);
    cfg.rabbitmq.shovels = vec![rustmq_config::ShovelConfig {
        name: "user-id-and-dest-guard".into(),
        vhost: "/".into(),
        src_uri: "local".into(),
        src_queue: "shovel.src".into(),
        dest_uri: "local".into(),
        dest_exchange: String::new(),
        dest_routing_key: String::new(),
        dest_queue: "shovel.delayed.dest".into(),
    }];
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Create normal user 'alice' who sets properties.user_id = Some("alice").
    broker
        .put_user("alice", Some("alicepass"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(rustmq_core_rmq::PermissionMeta {
            user: "alice".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker
        .declare_queue(
            None,
            Some("alice"),
            "/",
            "shovel.src",
            QueueDeclareOptions::default(),
        )
        .unwrap();

    // Start shovel BEFORE destination queue exists.
    let (stop_tx, stop_rx) = watch::channel(false);
    let links = LinkSupervisor::start(&cfg, Arc::clone(&broker), stop_rx);

    broker
        .management_publish(
            "alice",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "shovel.src".into(),
                mandatory: true,
                immediate: false,
                properties: BasicProperties {
                    user_id: Some("alice".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"must-not-drop-or-poison"),
            },
        )
        .await
        .unwrap();

    // Wait long enough for shovel to attempt delivery while dest queue does not exist.
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Now create destination queue; shovel must deliver the un-ACKed message with user_id intact.
    broker
        .declare_queue(
            None,
            Some("alice"),
            "/",
            "shovel.delayed.dest",
            QueueDeclareOptions::default(),
        )
        .unwrap();

    let mut received = None;
    for _ in 0..40 {
        let msgs = broker
            .management_get_messages("alice", "/", "shovel.delayed.dest", 1, false, false)
            .await
            .unwrap();
        if let Some(m) = msgs.into_iter().next() {
            received = Some(m);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let msg = received.expect("shovel must retry unroutable dest-queue and preserve alice user_id");
    assert_eq!(msg.body, Bytes::from_static(b"must-not-drop-or-poison"));
    assert_eq!(msg.properties.user_id.as_deref(), Some("alice"));

    let _ = stop_tx.send(true);
    links.join().await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
