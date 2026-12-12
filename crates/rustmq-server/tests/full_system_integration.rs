use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use rustmq_common::ByteSize;
use rustmq_config::{ClusterMode, PeerConfig, RustMqConfig};
use rustmq_core_rmq::{BasicProperties, FieldTable};
use rustmq_core_rocket::MessageExt;
use rustmq_proto_amqp::{
    AMQP_PROTOCOL_HEADER, AmqpMethod, ContentHeader, FRAME_BODY, FRAME_HEADER, FRAME_METHOD,
    RawFrame, encode_content_header, read_frame, write_frame,
};
use rustmq_proto_rocket::proto::messaging_service_client::MessagingServiceClient;
use rustmq_proto_rocket::proto::{
    AckMessageEntry, AckMessageRequest, Code, FilterExpression, FilterType, Message as ProtoMessage,
    MessageQueue, QueryRouteRequest, ReceiveMessageRequest, Resource, SendMessageRequest,
    SystemProperties, receive_message_response,
};
use rustmq_proto_rocket::{
    RemotingCommand, SerializeType, TopicRouteData, read_command, request_code, response_code,
    write_command,
};
use rustmq_raft::RaftRole;
use rustmq_server::RustMqServer;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn reserve_local_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn base_ephemeral_config(data_dir: &std::path::Path, node_id: u64) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = node_id;
    cfg.node.data_dir = data_dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.storage.disk_usage_watermark = 0.99;
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.prometheus_enabled = false;
    cfg.rabbitmq.enabled = true;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.stream_enabled = true;
    cfg.rabbitmq.stream_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.mqtt_enabled = true;
    cfg.rabbitmq.mqtt_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.stomp_enabled = true;
    cfg.rabbitmq.stomp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.enabled = true;
    cfg.rocketmq.namesrv_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.broker_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.vip_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.grpc_proxy_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg
}

async fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    basic_auth: Option<(&str, &str)>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some((user, pass)) = basic_auth {
        let tok = BASE64.encode(format!("{user}:{pass}"));
        req.push_str(&format!("Authorization: Basic {tok}\r\n"));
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
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (hdr, resp_body) = raw.split_once("\r\n\r\n").expect("valid HTTP response");
    let status: u16 = hdr
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, resp_body.to_string())
}

async fn amqp_send_method(stream: &mut TcpStream, channel: u16, method: &AmqpMethod) {
    let payload = method.encode();
    write_frame(
        stream,
        &RawFrame {
            frame_type: FRAME_METHOD,
            channel,
            payload,
        },
    )
    .await
    .unwrap();
    stream.flush().await.unwrap();
}

async fn amqp_read_method(stream: &mut TcpStream) -> (u16, AmqpMethod) {
    let frame = read_frame(stream, 131_072).await.unwrap();
    assert_eq!(frame.frame_type, FRAME_METHOD);
    let method = AmqpMethod::decode(&frame.payload).unwrap();
    (frame.channel, method)
}

async fn amqp_handshake_and_open_channel(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
    stream.flush().await.unwrap();

    let (ch, m) = amqp_read_method(&mut stream).await;
    assert_eq!(ch, 0);
    assert!(matches!(m, AmqpMethod::ConnectionStart { .. }));

    let mut plain_resp = Vec::new();
    plain_resp.push(0);
    plain_resp.extend_from_slice(b"guest");
    plain_resp.push(0);
    plain_resp.extend_from_slice(b"guest");
    amqp_send_method(
        &mut stream,
        0,
        &AmqpMethod::ConnectionStartOk {
            client_properties: FieldTable::new(),
            mechanism: "PLAIN".into(),
            response: plain_resp,
            locale: "en_US".into(),
        },
    )
    .await;

    let (_, m) = amqp_read_method(&mut stream).await;
    assert!(matches!(m, AmqpMethod::ConnectionTune { .. }));

    amqp_send_method(
        &mut stream,
        0,
        &AmqpMethod::ConnectionTuneOk {
            channel_max: 2047,
            frame_max: 131_072,
            heartbeat: 0,
        },
    )
    .await;
    amqp_send_method(
        &mut stream,
        0,
        &AmqpMethod::ConnectionOpen {
            virtual_host: "/".into(),
            reserved_1: String::new(),
            reserved_2: false,
        },
    )
    .await;

    let (_, m) = amqp_read_method(&mut stream).await;
    assert!(matches!(m, AmqpMethod::ConnectionOpenOk { .. }));

    amqp_send_method(
        &mut stream,
        1,
        &AmqpMethod::ChannelOpen {
            reserved_1: String::new(),
        },
    )
    .await;
    let (ch, m) = amqp_read_method(&mut stream).await;
    assert_eq!(ch, 1);
    assert!(matches!(m, AmqpMethod::ChannelOpenOk { .. }));

    stream
}

async fn remoting_call(stream: &mut TcpStream, cmd: &RemotingCommand) -> RemotingCommand {
    write_command(stream, cmd).await.unwrap();
    read_command(stream).await.unwrap().expect("expected remoting response")
}

#[tokio::test]
async fn standalone_all_protocols_live_simultaneously_and_recover_across_restart() {
    let dir = tempdir().unwrap();
    let cfg = base_ephemeral_config(dir.path(), 1);
    let server = RustMqServer::start(cfg, false).await.unwrap();
    let addrs = server.bound_addrs().clone();

    // 1. Admin endpoints & Embedded Web Console verify unified node & cluster status.
    let (code, html) = http_request(addrs.admin, "GET", "/", None, None).await;
    assert_eq!(code, 200);
    assert!(html.contains("RustMQ Unified Broker Console"));

    let (code, body) = http_request(addrs.admin, "GET", "/healthz", None, None).await;
    assert_eq!(code, 200);
    assert!(body.contains("\"ok\""));

    let (code, body) = http_request(addrs.admin, "GET", "/api/v1/cluster/status", None, None).await;
    assert_eq!(code, 200);
    assert!(body.contains("\"standalone\""));

    // Verify all RabbitMQ extended protocol listeners are live (AMQP 1.0 on same 5672 port,
    // Stream 5552, MQTT 1883, STOMP 61613).
    {
        let mut s10 = TcpStream::connect(addrs.amqp.unwrap()).await.unwrap();
        s10.write_all(&rustmq_proto_amqp10::AMQP10_SASL_HEADER)
            .await
            .unwrap();
        let mut hdr = [0u8; 8];
        s10.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr, rustmq_proto_amqp10::AMQP10_SASL_HEADER);
    }
    assert!(TcpStream::connect(addrs.rabbitmq_stream.unwrap()).await.is_ok());
    assert!(TcpStream::connect(addrs.mqtt.unwrap()).await.is_ok());
    assert!(TcpStream::connect(addrs.stomp.unwrap()).await.is_ok());

    // 2. RabbitMQ AMQP 0-9-1: declare durable queue and publish 2 persistent messages (consume 1, keep 1 for restart test).
    let mut amqp = amqp_handshake_and_open_channel(addrs.amqp.unwrap()).await;
    amqp_send_method(
        &mut amqp,
        1,
        &AmqpMethod::QueueDeclare {
            reserved_1: 0,
            queue: "orders.durable".into(),
            passive: false,
            durable: true,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    let (_, m) = amqp_read_method(&mut amqp).await;
    assert!(matches!(m, AmqpMethod::QueueDeclareOk { .. }));

    for msg_text in ["rmq-msg-1", "rmq-msg-2-persisted"] {
        let body_bytes = Bytes::from(msg_text.as_bytes().to_vec());
        amqp_send_method(
            &mut amqp,
            1,
            &AmqpMethod::BasicPublish {
                reserved_1: 0,
                exchange: String::new(),
                routing_key: "orders.durable".into(),
                mandatory: true,
                immediate: false,
            },
        )
        .await;
        let props = BasicProperties {
            delivery_mode: Some(2), // persistent
            ..Default::default()
        };
        let hdr_payload = encode_content_header(&ContentHeader {
            class_id: 60,
            weight: 0,
            body_size: body_bytes.len() as u64,
            properties: props,
        });
        write_frame(
            &mut amqp,
            &RawFrame {
                frame_type: FRAME_HEADER,
                channel: 1,
                payload: hdr_payload,
            },
        )
        .await
        .unwrap();
        write_frame(
            &mut amqp,
            &RawFrame {
                frame_type: FRAME_BODY,
                channel: 1,
                payload: body_bytes,
            },
        )
        .await
        .unwrap();
        amqp.flush().await.unwrap();
    }

    // Consume first message via Basic.Get + Ack.
    amqp_send_method(
        &mut amqp,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "orders.durable".into(),
            no_ack: false,
        },
    )
    .await;
    let (_, m) = amqp_read_method(&mut amqp).await;
    let delivery_tag = match m {
        AmqpMethod::BasicGetOk { delivery_tag, .. } => delivery_tag,
        other => panic!("expected BasicGetOk, got {other:?}"),
    };
    let hdr_frame = read_frame(&mut amqp, 131_072).await.unwrap();
    assert_eq!(hdr_frame.frame_type, FRAME_HEADER);
    let body_frame = read_frame(&mut amqp, 131_072).await.unwrap();
    assert_eq!(body_frame.frame_type, FRAME_BODY);
    assert_eq!(body_frame.payload.as_ref(), b"rmq-msg-1");
    amqp_send_method(
        &mut amqp,
        1,
        &AmqpMethod::BasicAck {
            delivery_tag,
            multiple: false,
        },
    )
    .await;
    drop(amqp);

    // 3. RabbitMQ Management HTTP API (15672): Basic Auth, aliveness test, queues inspection.
    let mgmt_addr = addrs.rabbitmq_management.unwrap();
    let (unauth_code, _) = http_request(mgmt_addr, "GET", "/api/overview", None, None).await;
    assert_eq!(unauth_code, 401);

    let (code, body) = http_request(
        mgmt_addr,
        "GET",
        "/api/aliveness-test/%2F",
        Some(("guest", "guest")),
        None,
    )
    .await;
    assert_eq!(code, 200);
    assert!(body.contains("\"ok\""));

    let (code, body) = http_request(
        mgmt_addr,
        "GET",
        "/api/queues/%2F/orders.durable",
        Some(("guest", "guest")),
        None,
    )
    .await;
    assert_eq!(code, 200);
    assert!(body.contains("\"orders.durable\""));

    // 4. RocketMQ Embedded NameServer (9876): route query returns real bound Broker address.
    let mut ns_stream = TcpStream::connect(addrs.rocketmq_namesrv.unwrap()).await.unwrap();
    let mut route_req =
        RemotingCommand::new_request(request_code::GET_ROUTEINFO_BY_TOPIC, 1, SerializeType::RocketMq);
    route_req.ext_fields.insert("topic".into(), "TBW102".into());
    let route_resp = remoting_call(&mut ns_stream, &route_req).await;
    assert_eq!(route_resp.code, response_code::SUCCESS);
    let route: TopicRouteData = serde_json::from_slice(&route_resp.body).unwrap();
    let expected_broker_addr = format!("127.0.0.1:{}", addrs.rocketmq_broker.unwrap().port());
    assert_eq!(
        route.broker_datas[0].broker_addrs.get(&0).map(String::as_str),
        Some(expected_broker_addr.as_str())
    );

    // 5. RocketMQ 4.x Broker Remoting (compact binary header) on main port AND VIP port.
    let mut broker_stream = TcpStream::connect(addrs.rocketmq_broker.unwrap()).await.unwrap();
    let mut send_v2 =
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 2, SerializeType::RocketMq);
    send_v2.ext_fields.insert("a".into(), "pg-order".into());
    send_v2.ext_fields.insert("b".into(), "TopicUnified".into());
    send_v2.ext_fields.insert("c".into(), "TBW102".into());
    send_v2.ext_fields.insert("d".into(), "4".into());
    send_v2.ext_fields.insert("e".into(), "0".into());
    send_v2.ext_fields.insert("f".into(), "0".into());
    send_v2.ext_fields.insert("g".into(), "1700000000000".into());
    send_v2.ext_fields.insert("h".into(), "0".into());
    send_v2.ext_fields.insert("i".into(), "TAGS\x01TagA\x02".into());
    send_v2.body = Bytes::from_static(b"rocketmq-4x-payload");
    let send_resp = remoting_call(&mut broker_stream, &send_v2).await;
    assert_eq!(send_resp.code, response_code::SUCCESS);
    assert_eq!(send_resp.serialize_type, SerializeType::RocketMq);

    // Pull via VIP FastChannel (10909 eq.) to prove VIP listener serves identical broker engine.
    let mut vip_stream = TcpStream::connect(addrs.rocketmq_vip.unwrap()).await.unwrap();
    let mut pull_req =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 3, SerializeType::RocketMq);
    pull_req.ext_fields.insert("consumerGroup".into(), "cg-order".into());
    pull_req.ext_fields.insert("topic".into(), "TopicUnified".into());
    pull_req.ext_fields.insert("queueId".into(), "0".into());
    pull_req.ext_fields.insert("queueOffset".into(), "0".into());
    pull_req.ext_fields.insert("maxMsgNums".into(), "8".into());
    pull_req.ext_fields.insert("sysFlag".into(), "0".into());
    pull_req.ext_fields.insert("suspendTimeoutMillis".into(), "100".into());
    pull_req.ext_fields.insert("subscription".into(), "TagA".into());
    pull_req.ext_fields.insert("expressionType".into(), "TAG".into());
    let pull_resp = remoting_call(&mut vip_stream, &pull_req).await;
    assert_eq!(pull_resp.code, response_code::SUCCESS);
    let (decoded, _) = MessageExt::decode(&pull_resp.body).unwrap();
    assert_eq!(decoded.topic, "TopicUnified");
    assert_eq!(decoded.body.as_ref(), b"rocketmq-4x-payload");

    // 6. RocketMQ 5.x gRPC Proxy (8081 eq.) via live tonic MessagingServiceClient.
    let grpc_url = format!("http://{}", addrs.rocketmq_grpc.unwrap());
    let mut grpc_client = MessagingServiceClient::connect(grpc_url).await.unwrap();
    let route_5x = grpc_client
        .query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "Topic5x".into(),
            }),
            endpoints: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        route_5x.status.as_ref().map(|s| s.code),
        Some(Code::Ok as i32)
    );
    assert!(!route_5x.message_queues.is_empty());

    let send_5x = grpc_client
        .send_message(SendMessageRequest {
            messages: vec![ProtoMessage {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "Topic5x".into(),
                }),
                user_properties: HashMap::new(),
                system_properties: Some(SystemProperties {
                    tag: Some("Tag5x".into()),
                    message_id: "msg-5x-001".into(),
                    ..Default::default()
                }),
                body: b"rocketmq-5x-grpc-payload".to_vec(),
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        send_5x.status.as_ref().map(|s| s.code),
        Some(Code::Ok as i32)
    );
    assert_eq!(send_5x.entries.len(), 1);
    assert_eq!(
        send_5x.entries[0].status.as_ref().map(|s| s.code),
        Some(Code::Ok as i32)
    );

    let mut recv_stream = grpc_client
        .receive_message(ReceiveMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "cg-5x".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "Topic5x".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            filter_expression: Some(FilterExpression {
                r#type: FilterType::Tag as i32,
                expression: "*".into(),
            }),
            batch_size: 4,
            invisible_duration: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            auto_renew: false,
            long_polling_timeout: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            attempt_id: None,
        })
        .await
        .unwrap()
        .into_inner();

    let mut received_5x = Vec::new();
    while let Some(item) = recv_stream.message().await.unwrap() {
        if let Some(receive_message_response::Content::Message(m)) = item.content {
            received_5x.push(m);
        }
    }
    assert_eq!(received_5x.len(), 1);
    assert_eq!(received_5x[0].body, b"rocketmq-5x-grpc-payload");

    let receipt_handle = received_5x[0]
        .system_properties
        .as_ref()
        .unwrap()
        .receipt_handle
        .clone()
        .unwrap();
    let ack_resp = grpc_client
        .ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "cg-5x".into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "Topic5x".into(),
            }),
            entries: vec![AckMessageEntry {
                message_id: received_5x[0]
                    .system_properties
                    .as_ref()
                    .unwrap()
                    .message_id
                    .clone(),
                receipt_handle,
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        ack_resp.status.as_ref().map(|s| s.code),
        Some(Code::Ok as i32)
    );
    assert_eq!(ack_resp.entries.len(), 1);
    assert_eq!(
        ack_resp.entries[0].status.as_ref().map(|s| s.code),
        Some(Code::Ok as i32)
    );

    // 7. Shut down cleanly and restart from the SAME data dir: verify BOTH RabbitMQ and RocketMQ persisted state!
    server.shutdown().await.unwrap();

    let cfg2 = base_ephemeral_config(dir.path(), 1);
    let server2 = RustMqServer::start(cfg2, false).await.unwrap();
    let addrs2 = server2.bound_addrs().clone();

    // RabbitMQ unconsumed 2nd durable message must survive restart!
    let mut amqp2 = amqp_handshake_and_open_channel(addrs2.amqp.unwrap()).await;
    amqp_send_method(
        &mut amqp2,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "orders.durable".into(),
            no_ack: true,
        },
    )
    .await;
    let (_, m) = amqp_read_method(&mut amqp2).await;
    assert!(matches!(m, AmqpMethod::BasicGetOk { .. }));
    let _ = read_frame(&mut amqp2, 131_072).await.unwrap();
    let body2 = read_frame(&mut amqp2, 131_072).await.unwrap();
    assert_eq!(body2.payload.as_ref(), b"rmq-msg-2-persisted");
    drop(amqp2);

    // RocketMQ message in TopicUnified must also survive restart!
    let mut broker2 = TcpStream::connect(addrs2.rocketmq_broker.unwrap()).await.unwrap();
    let mut pull2 =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 10, SerializeType::RocketMq);
    pull2.ext_fields.insert("consumerGroup".into(), "cg-after-restart".into());
    pull2.ext_fields.insert("topic".into(), "TopicUnified".into());
    pull2.ext_fields.insert("queueId".into(), "0".into());
    pull2.ext_fields.insert("queueOffset".into(), "0".into());
    pull2.ext_fields.insert("maxMsgNums".into(), "8".into());
    pull2.ext_fields.insert("sysFlag".into(), "0".into());
    pull2.ext_fields.insert("suspendTimeoutMillis".into(), "100".into());
    pull2.ext_fields.insert("subscription".into(), "*".into());
    pull2.ext_fields.insert("expressionType".into(), "TAG".into());
    let pull2_resp = remoting_call(&mut broker2, &pull2).await;
    assert_eq!(pull2_resp.code, response_code::SUCCESS);
    let (decoded2, _) = MessageExt::decode(&pull2_resp.body).unwrap();
    assert_eq!(decoded2.body.as_ref(), b"rocketmq-4x-payload");

    server2.shutdown().await.unwrap();
}

#[tokio::test]
async fn three_node_cluster_discovery_replication_forwarding_and_leader_failover() {
    let dir1 = tempdir().unwrap();
    let dir2 = tempdir().unwrap();
    let dir3 = tempdir().unwrap();

    let raft_p1 = reserve_local_port();
    let raft_p2 = reserve_local_port();
    let raft_p3 = reserve_local_port();

    let peers = vec![
        PeerConfig {
            id: 1,
            addr: format!("127.0.0.1:{raft_p1}").parse().unwrap(),
        },
        PeerConfig {
            id: 2,
            addr: format!("127.0.0.1:{raft_p2}").parse().unwrap(),
        },
        PeerConfig {
            id: 3,
            addr: format!("127.0.0.1:{raft_p3}").parse().unwrap(),
        },
    ];

    let mut servers = Vec::new();
    for (idx, (dir, raft_port)) in [
        (dir1.path(), raft_p1),
        (dir2.path(), raft_p2),
        (dir3.path(), raft_p3),
    ]
    .into_iter()
    .enumerate()
    {
        let node_id = (idx + 1) as u64;
        let mut cfg = base_ephemeral_config(dir, node_id);
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = format!("127.0.0.1:{raft_port}").parse().unwrap();
        cfg.cluster.advertise_addr = "127.0.0.1".into();
        cfg.cluster.default_replication_factor = 3;
        cfg.cluster.data_shard_count = 4;
        cfg.cluster.peers = peers.clone();
        servers.push(RustMqServer::start(cfg, false).await.unwrap());
    }

    // 1. Wait for Metadata Leader election across all 3 nodes.
    let leader_id = servers[0]
        .cluster()
        .wait_for_metadata_leader(Duration::from_secs(5))
        .await
        .expect("3-node cluster must elect a metadata leader");
    assert!((1..=3).contains(&leader_id));

    // Verify all 3 nodes agree on the elected leader via Admin HTTP /api/v1/cluster/status.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let leaders: Vec<_> = servers
            .iter()
            .map(|s| s.cluster().metadata_leader_id())
            .collect();
        if leaders.iter().all(|l| *l == Some(leader_id)) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "cluster did not converge on leader: {leaders:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 2. Verify RocketMQ Embedded NameServer on EVERY node discovers ALL 3 cluster brokers via Metadata Raft!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let counts: Vec<usize> = servers
            .iter()
            .map(|s| s.rocketmq().unwrap().cluster_brokers().len())
            .collect();
        if counts.iter().all(|&c| c == 3) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "RocketMQ cluster broker announcements did not converge across 3 nodes: {counts:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Query Node 3's NameServer over TCP and verify all 3 brokers are returned in TopicRouteData.
    let mut ns3 = TcpStream::connect(servers[2].bound_addrs().rocketmq_namesrv.unwrap())
        .await
        .unwrap();
    let mut route_req =
        RemotingCommand::new_request(request_code::GET_ROUTEINFO_BY_TOPIC, 1, SerializeType::Json);
    route_req.ext_fields.insert("topic".into(), "TBW102".into());
    let route_resp = remoting_call(&mut ns3, &route_req).await;
    assert_eq!(route_resp.code, response_code::SUCCESS);
    let route_data: TopicRouteData = serde_json::from_slice(&route_resp.body).unwrap();
    assert_eq!(route_data.broker_datas.len(), 3);

    // 3. Verify RabbitMQ cross-node Multi-Raft replication: declare queue on Node 1 -> visible on Node 2 & Node 3!
    let node1_mgmt = servers[0].bound_addrs().rabbitmq_management.unwrap();
    let (status, _) = http_request(
        node1_mgmt,
        "PUT",
        "/api/queues/%2F/replicated.orders",
        Some(("guest", "guest")),
        Some(r#"{"durable":true,"auto_delete":false}"#),
    )
    .await;
    assert!(status == 201 || status == 204);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let mut all_have_queue = true;
        for srv in &servers {
            let (s, b) = http_request(
                srv.bound_addrs().rabbitmq_management.unwrap(),
                "GET",
                "/api/queues/%2F/replicated.orders",
                Some(("guest", "guest")),
                None,
            )
            .await;
            if s != 200 || !b.contains("replicated.orders") {
                all_have_queue = false;
                break;
            }
        }
        if all_have_queue {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "RabbitMQ queue declaration did not replicate across all 3 cluster nodes"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // 3b. Verify RocketMQ Synchronous Multi-Raft Data Replication across all 3 cluster nodes!
    // Sending a message to Node 1 replicates synchronously via Data Multi-Raft so Node 2 & Node 3
    // store the exact message in their local CommitLog & ConsumeQueue!
    let mut b1 = TcpStream::connect(servers[0].bound_addrs().rocketmq_broker.unwrap())
        .await
        .unwrap();
    let mut rsend =
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 77, SerializeType::RocketMq);
    rsend.ext_fields.insert("a".into(), "pg-cluster".into());
    rsend.ext_fields.insert("b".into(), "ClusterReplicatedTopic".into());
    rsend.ext_fields.insert("c".into(), "TBW102".into());
    rsend.ext_fields.insert("d".into(), "4".into());
    rsend.ext_fields.insert("e".into(), "0".into());
    rsend.ext_fields.insert("f".into(), "0".into());
    rsend.ext_fields.insert("g".into(), "1700000000000".into());
    rsend.ext_fields.insert("h".into(), "0".into());
    rsend.ext_fields.insert("i".into(), "TAGS\x01SyncTag\x02".into());
    rsend.body = Bytes::from_static(b"replicated-rocketmq-payload");
    let rsend_resp = remoting_call(&mut b1, &rsend).await;
    assert_eq!(rsend_resp.code, response_code::SUCCESS);
    drop(b1);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let mut all_replicated = true;
        for srv in &servers {
            let mut bs = TcpStream::connect(srv.bound_addrs().rocketmq_broker.unwrap())
                .await
                .unwrap();
            let mut pull = RemotingCommand::new_request(
                request_code::PULL_MESSAGE,
                78,
                SerializeType::RocketMq,
            );
            pull.ext_fields.insert("consumerGroup".into(), "cg-repl-check".into());
            pull.ext_fields.insert("topic".into(), "ClusterReplicatedTopic".into());
            pull.ext_fields.insert("queueId".into(), "0".into());
            pull.ext_fields.insert("queueOffset".into(), "0".into());
            pull.ext_fields.insert("maxMsgNums".into(), "4".into());
            pull.ext_fields.insert("sysFlag".into(), "0".into());
            pull.ext_fields.insert("suspendTimeoutMillis".into(), "50".into());
            pull.ext_fields.insert("subscription".into(), "SyncTag".into());
            pull.ext_fields.insert("expressionType".into(), "TAG".into());
            let pr = remoting_call(&mut bs, &pull).await;
            if pr.code != response_code::SUCCESS
                || MessageExt::decode(&pr.body)
                    .map(|(m, _)| m.body != Bytes::from_static(b"replicated-rocketmq-payload"))
                    .unwrap_or(true)
            {
                all_replicated = false;
                break;
            }
        }
        if all_replicated {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "RocketMQ message did not replicate across all 3 cluster nodes"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // 4. Cross-node transparent forwarding RPC from Node 2 -> Node 1 over internal Raft TCP port.
    let ping_reply = servers[1]
        .cluster()
        .forward_to_node(1, "node.ping", Bytes::from_static(b"hello-cluster"))
        .await
        .unwrap();
    let ping_json: serde_json::Value = serde_json::from_slice(&ping_reply).unwrap();
    assert_eq!(ping_json["node_id"], 1);
    assert_eq!(ping_json["echo_bytes"], 13);

    // 5. Real Leader Failover: shut down current Metadata Leader node -> remaining 2 nodes elect a new Leader!
    let old_term = servers[(leader_id - 1) as usize]
        .cluster()
        .status()
        .metadata_group
        .term;
    let leader_idx = (leader_id - 1) as usize;
    let dropped_leader = servers.remove(leader_idx);
    dropped_leader.shutdown().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let new_leader_id = loop {
        let mut elected = None;
        for srv in &servers {
            let st = srv.cluster().status();
            if st.metadata_group.role == RaftRole::Leader && st.metadata_group.term > old_term {
                elected = Some(srv.cluster().node_id());
                break;
            }
        }
        if let Some(id) = elected {
            break id;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "surviving 2 nodes failed to elect a new leader after leader shutdown"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    };
    assert_ne!(new_leader_id, leader_id);

    // Surviving 2-node majority continues committing metadata proposals cleanly!
    let idx = servers[0]
        .cluster()
        .propose_metadata_or_forward(
            serde_json::to_vec(&rustmq_server::cluster_bridge::ClusterEnvelope::RmqMeta {
                origin_node_id: servers[0].cluster().node_id(),
                cmd: rustmq_core_rmq::RmqCommand::DeleteQueue {
                    vhost: "/".into(),
                    name: "nonexistent-after-failover".into(),
                },
            })
            .unwrap(),
        )
        .await
        .expect("surviving majority must still commit proposals after failover");
    assert!(idx > 0);

    for srv in servers {
        srv.shutdown().await.unwrap();
    }
}
