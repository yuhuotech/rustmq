use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use prost_types::Duration as ProtoDuration;
use rcgen::generate_simple_self_signed;
use rustmq_common::ByteSize;
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rocket::{ClusterBrokerEndpoint, RocketMqBroker};
use rustmq_proto_rocket::proto::messaging_service_client::MessagingServiceClient;
use rustmq_proto_rocket::proto::{
    AckMessageEntry, AckMessageRequest, ChangeInvisibleDurationRequest, ClientType, Code,
    EndTransactionRequest, FilterExpression, FilterType, ForwardMessageToDeadLetterQueueRequest,
    HeartbeatRequest, Message, MessageType, NotifyClientTerminationRequest, Publishing,
    QueryAssignmentRequest, QueryRouteRequest, ReceiveMessageRequest, Resource,
    SendMessageRequest, Settings, SystemProperties, TelemetryCommand, TransactionResolution,
    TransactionSource, receive_message_response, settings, telemetry_command,
};
use rustmq_proto_rocket::{start_grpc_proxy, start_grpc_proxy_tls};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

fn make_cfg(dir: &std::path::Path) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.storage.flush_policy = FlushPolicy::Sync;
    cfg.rabbitmq.enabled = false;
    cfg.rocketmq.enabled = true;
    cfg.rocketmq.grpc_proxy_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();
    cfg
}

fn with_client_id<T>(msg: T, client_id: &str) -> Request<T> {
    let mut req = Request::new(msg);
    req.metadata_mut()
        .insert("x-mq-client-id", client_id.parse().unwrap());
    req
}

#[tokio::test]
async fn live_grpc_5x_proxy_full_lifecycle() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker.set_transaction_timing(Duration::from_millis(80), Duration::from_millis(30));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: grpc_addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let endpoint = format!("http://{grpc_addr}");
    let mut client = MessagingServiceClient::connect(endpoint).await.unwrap();

    let topic = Resource {
        resource_namespace: String::new(),
        name: "grpc-orders".to_string(),
    };
    let group = Resource {
        resource_namespace: String::new(),
        name: "cg-grpc-orders".to_string(),
    };

    // 1. QueryRoute
    let route_resp = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(topic.clone()),
                endpoints: None,
            },
            "grpc-prod-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route_resp.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!route_resp.message_queues.is_empty());
    let mq0 = route_resp.message_queues[0].clone();
    assert_eq!(
        mq0.broker
            .as_ref()
            .unwrap()
            .endpoints
            .as_ref()
            .unwrap()
            .addresses[0]
            .port,
        i32::from(grpc_addr.port())
    );

    // 2. Heartbeat & QueryAssignment
    let hb_resp = client
        .heartbeat(with_client_id(
            HeartbeatRequest {
                group: Some(group.clone()),
                client_type: ClientType::SimpleConsumer as i32,
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hb_resp.status.as_ref().unwrap().code, Code::Ok as i32);

    let assign_resp = client
        .query_assignment(with_client_id(
            QueryAssignmentRequest {
                topic: Some(topic.clone()),
                group: Some(group.clone()),
                endpoints: None,
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(assign_resp.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!assign_resp.assignments.is_empty());

    // 3. SendMessage (2 messages: one matching SQL92, one not)
    let mut user_props_1 = HashMap::new();
    user_props_1.insert("tier".to_string(), "gold".to_string());
    let mut user_props_2 = HashMap::new();
    user_props_2.insert("tier".to_string(), "bronze".to_string());

    let send_resp = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![
                    Message {
                        topic: Some(topic.clone()),
                        user_properties: user_props_1,
                        system_properties: Some(SystemProperties {
                            tag: Some("TagGold".to_string()),
                            keys: vec!["k-gold".to_string()],
                            message_type: MessageType::Normal as i32,
                            queue_id: 0,
                            ..Default::default()
                        }),
                        body: b"grpc-gold-msg".to_vec(),
                    },
                    Message {
                        topic: Some(topic.clone()),
                        user_properties: user_props_2,
                        system_properties: Some(SystemProperties {
                            tag: Some("TagBronze".to_string()),
                            keys: vec!["k-bronze".to_string()],
                            message_type: MessageType::Normal as i32,
                            queue_id: 0,
                            ..Default::default()
                        }),
                        body: b"grpc-bronze-msg".to_vec(),
                    },
                ],
            },
            "grpc-prod-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send_resp.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(send_resp.entries.len(), 2);

    // 4. ReceiveMessage server stream (Pop + SQL92 filter)
    let mut recv_stream = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group.clone()),
                message_queue: Some(mq0.clone()),
                filter_expression: Some(FilterExpression {
                    r#type: FilterType::Sql as i32,
                    expression: "tier = 'gold'".to_string(),
                }),
                batch_size: 8,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: Some(ProtoDuration {
                    seconds: 1,
                    nanos: 0,
                }),
                attempt_id: None,
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();

    let mut received_msgs = Vec::new();
    while let Some(item) = recv_stream.next().await {
        let frame = item.unwrap();
        if let Some(receive_message_response::Content::Message(m)) = frame.content {
            received_msgs.push(m);
        }
    }
    assert_eq!(received_msgs.len(), 1);
    assert_eq!(received_msgs[0].body, b"grpc-gold-msg");
    let first_handle = received_msgs[0]
        .system_properties
        .as_ref()
        .unwrap()
        .receipt_handle
        .clone()
        .unwrap();
    let msg_id = received_msgs[0]
        .system_properties
        .as_ref()
        .unwrap()
        .message_id
        .clone();

    // 5. ChangeInvisibleDuration (shorten to 90ms) -> DO NOT ACK -> Revive -> Receive again -> Ack!
    let chg_resp = client
        .change_invisible_duration(with_client_id(
            ChangeInvisibleDurationRequest {
                group: Some(group.clone()),
                topic: Some(topic.clone()),
                receipt_handle: first_handle,
                invisible_duration: Some(ProtoDuration {
                    seconds: 0,
                    nanos: 90_000_000,
                }),
                message_id: msg_id.clone(),
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(chg_resp.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!chg_resp.receipt_handle.is_empty());

    // Long-poll ReceiveMessage receives revived gold message with delivery_attempt == 2
    let mut revive_stream = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group.clone()),
                message_queue: Some(mq0.clone()),
                filter_expression: Some(FilterExpression {
                    r#type: FilterType::Tag as i32,
                    expression: "TagGold".to_string(),
                }),
                batch_size: 4,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: Some(ProtoDuration {
                    seconds: 2,
                    nanos: 0,
                }),
                attempt_id: None,
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();

    let mut revived = Vec::new();
    while let Some(item) = revive_stream.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            revived.push(m);
        }
    }
    assert_eq!(revived.len(), 1);
    assert_eq!(revived[0].body, b"grpc-gold-msg");
    let revived_sys = revived[0].system_properties.as_ref().unwrap();
    assert_eq!(revived_sys.delivery_attempt, 2);

    // AckMessage
    let ack_resp = client
        .ack_message(with_client_id(
            AckMessageRequest {
                group: Some(group.clone()),
                topic: Some(topic.clone()),
                entries: vec![AckMessageEntry {
                    message_id: revived_sys.message_id.clone(),
                    receipt_handle: revived_sys.receipt_handle.clone().unwrap(),
                }],
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack_resp.status.as_ref().unwrap().code, Code::Ok as i32);

    // 6. Telemetry bidirectional stream (Settings sync + orphaned Transaction check -> EndTransaction)
    let tx_topic = Resource {
        resource_namespace: String::new(),
        name: "grpc-tx-topic".to_string(),
    };
    let (tele_tx, tele_rx) = mpsc::channel::<TelemetryCommand>(8);
    let mut tele_resp_stream = client
        .telemetry(with_client_id(
            ReceiverStream::new(tele_rx),
            "grpc-tx-prod-1",
        ))
        .await
        .unwrap()
        .into_inner();

    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: Some(telemetry_command::Command::Settings(Settings {
                client_type: Some(ClientType::Producer as i32),
                pub_sub: Some(settings::PubSub::Publishing(Publishing {
                    topics: vec![tx_topic.clone()],
                    max_body_size: 0,
                    validate_message_type: false,
                })),
                ..Default::default()
            })),
        })
        .await
        .unwrap();

    // Receive merged Settings back from server
    let synced = tokio::time::timeout(Duration::from_secs(2), tele_resp_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(synced.status.as_ref().unwrap().code, Code::Ok as i32);
    match synced.command {
        Some(telemetry_command::Command::Settings(s)) => {
            assert!(s.backoff_policy.is_some());
            match s.pub_sub {
                Some(settings::PubSub::Publishing(p)) => assert!(p.max_body_size > 0),
                other => panic!("expected Publishing settings, got {other:?}"),
            }
        }
        other => panic!("expected Settings reply, got {other:?}"),
    }

    // Send a 5.x Transaction Half message; broker checks via Telemetry stream
    let tx_send = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(tx_topic.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_type: MessageType::Transaction as i32,
                        queue_id: 0,
                        ..Default::default()
                    }),
                    body: b"grpc-tx-committed".to_vec(),
                }],
            },
            "grpc-tx-prod-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(tx_send.status.as_ref().unwrap().code, Code::Ok as i32);
    let tx_entry = &tx_send.entries[0];
    assert!(!tx_entry.transaction_id.is_empty());
    assert_eq!(broker.get_max_offset("grpc-tx-topic", 0), 0);

    // Expect RecoverOrphanedTransactionCommand pushed on Telemetry stream
    let check_cmd = tokio::time::timeout(Duration::from_secs(2), tele_resp_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (checked_msg_id, checked_tx_id) = match check_cmd.command {
        Some(telemetry_command::Command::RecoverOrphanedTransactionCommand(c)) => (
            c.message.unwrap().system_properties.unwrap().message_id,
            c.transaction_id,
        ),
        other => panic!("expected RecoverOrphanedTransactionCommand, got {other:?}"),
    };
    assert_eq!(checked_tx_id, tx_entry.transaction_id);

    // Resolve via EndTransaction (COMMIT)
    let end_tx_resp = client
        .end_transaction(with_client_id(
            EndTransactionRequest {
                topic: Some(tx_topic.clone()),
                message_id: checked_msg_id,
                transaction_id: checked_tx_id,
                resolution: TransactionResolution::Commit as i32,
                source: TransactionSource::SourceServerCheck as i32,
                trace_context: String::new(),
            },
            "grpc-tx-prod-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(end_tx_resp.status.as_ref().unwrap().code, Code::Ok as i32);
    let tx_total: i64 = (0..8)
        .map(|qid| broker.get_max_offset("grpc-tx-topic", qid))
        .sum();
    assert_eq!(tx_total, 1);

    // 7. ForwardMessageToDeadLetterQueue & NotifyClientTermination & clean shutdown
    let dlq_seed = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        tag: Some("ToDlq".to_string()),
                        message_type: MessageType::Normal as i32,
                        queue_id: 0,
                        ..Default::default()
                    }),
                    body: b"poison-pill".to_vec(),
                }],
            },
            "grpc-prod-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(dlq_seed.status.as_ref().unwrap().code, Code::Ok as i32);

    let mut dlq_recv = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group.clone()),
                message_queue: Some(mq0.clone()),
                filter_expression: Some(FilterExpression {
                    r#type: FilterType::Tag as i32,
                    expression: "ToDlq".to_string(),
                }),
                batch_size: 2,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut poison_msg = None;
    while let Some(item) = dlq_recv.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            poison_msg = Some(m);
        }
    }
    let poison_sys = poison_msg.unwrap().system_properties.unwrap();
    let fwd_resp = client
        .forward_message_to_dead_letter_queue(with_client_id(
            ForwardMessageToDeadLetterQueueRequest {
                group: Some(group.clone()),
                topic: Some(topic.clone()),
                receipt_handle: poison_sys.receipt_handle.unwrap(),
                message_id: poison_sys.message_id,
                delivery_attempt: 16,
                max_delivery_attempts: 16,
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fwd_resp.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(
        broker.get_max_offset(
            &rustmq_core_rocket::constants::dlq_topic("cg-grpc-orders"),
            0
        ),
        1
    );

    let term_resp = client
        .notify_client_termination(with_client_id(
            NotifyClientTerminationRequest {
                group: Some(group),
            },
            "grpc-cons-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(term_resp.status.as_ref().unwrap().code, Code::Ok as i32);

    drop(tele_tx);
    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_grpc_5x_namespace_isolation_and_strict_fifo_pop() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: grpc_addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let mut client = MessagingServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    // 1. Multi-tenant Namespace isolation: nsA vs nsB using identical topic & group names!
    let topic_a = Resource {
        resource_namespace: "nsA".into(),
        name: "shared-orders".into(),
    };
    let topic_b = Resource {
        resource_namespace: "nsB".into(),
        name: "shared-orders".into(),
    };
    let group_a = Resource {
        resource_namespace: "nsA".into(),
        name: "cg-shared".into(),
    };
    let group_b = Resource {
        resource_namespace: "nsB".into(),
        name: "cg-shared".into(),
    };

    let route_a = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(topic_a.clone()),
                endpoints: None,
            },
            "prod-a",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route_a.status.as_ref().unwrap().code, Code::Ok as i32);
    let mq_a0 = route_a.message_queues[0].clone();

    let route_b = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(topic_b.clone()),
                endpoints: None,
            },
            "prod-b",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route_b.status.as_ref().unwrap().code, Code::Ok as i32);
    let mq_b0 = route_b.message_queues[0].clone();

    // Send 1 message to nsA and 1 message to nsB on same topic name.
    assert_eq!(
        client
            .send_message(with_client_id(
                SendMessageRequest {
                    messages: vec![Message {
                        topic: Some(topic_a.clone()),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_type: MessageType::Normal as i32,
                            queue_id: 0,
                            ..Default::default()
                        }),
                        body: b"tenant-A-secret".to_vec(),
                    }],
                },
                "prod-a",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Ok as i32
    );
    assert_eq!(
        client
            .send_message(with_client_id(
                SendMessageRequest {
                    messages: vec![Message {
                        topic: Some(topic_b.clone()),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_type: MessageType::Normal as i32,
                            queue_id: 0,
                            ..Default::default()
                        }),
                        body: b"tenant-B-secret".to_vec(),
                    }],
                },
                "prod-b",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Ok as i32
    );

    // Receive from nsA -> sees ONLY tenant-A-secret with resource_namespace == "nsA".
    let mut stream_a = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group_a.clone()),
                message_queue: Some(mq_a0.clone()),
                filter_expression: None,
                batch_size: 8,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "cons-a",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut msgs_a = Vec::new();
    while let Some(frame) = stream_a.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            msgs_a.push(m);
        }
    }
    assert_eq!(msgs_a.len(), 1);
    assert_eq!(msgs_a[0].body, b"tenant-A-secret");
    assert_eq!(
        msgs_a[0].topic.as_ref().unwrap().resource_namespace,
        "nsA"
    );
    assert_eq!(msgs_a[0].topic.as_ref().unwrap().name, "shared-orders");

    // Receive from nsB -> sees ONLY tenant-B-secret with resource_namespace == "nsB".
    let mut stream_b = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group_b.clone()),
                message_queue: Some(mq_b0.clone()),
                filter_expression: None,
                batch_size: 8,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "cons-b",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut msgs_b = Vec::new();
    while let Some(frame) = stream_b.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            msgs_b.push(m);
        }
    }
    assert_eq!(msgs_b.len(), 1);
    assert_eq!(msgs_b[0].body, b"tenant-B-secret");
    assert_eq!(
        msgs_b[0].topic.as_ref().unwrap().resource_namespace,
        "nsB"
    );

    // Cross-namespace ack MUST fail!
    let bad_ack = client
        .ack_message(with_client_id(
            AckMessageRequest {
                group: Some(group_a.clone()),
                topic: Some(topic_a.clone()),
                entries: vec![AckMessageEntry {
                    message_id: msgs_b[0]
                        .system_properties
                        .as_ref()
                        .unwrap()
                        .message_id
                        .clone(),
                    receipt_handle: msgs_b[0]
                        .system_properties
                        .as_ref()
                        .unwrap()
                        .receipt_handle
                        .clone()
                        .unwrap(),
                }],
            },
            "cons-a",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(bad_ack.status.unwrap().code, Code::Ok as i32);

    // 2. 5.x Strict FIFO Pop over gRPC ReceiveMessage (same MessageGroup serialized until Ack!).
    let fifo_topic = Resource {
        resource_namespace: "nsA".into(),
        name: "fifo-orders".into(),
    };
    let fifo_group = Resource {
        resource_namespace: "nsA".into(),
        name: "cg-fifo-grpc".into(),
    };
    let fifo_route = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(fifo_topic.clone()),
                endpoints: None,
            },
            "prod-fifo",
        ))
        .await
        .unwrap()
        .into_inner();
    let fifo_send = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![
                    Message {
                        topic: Some(fifo_topic.clone()),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_type: MessageType::Fifo as i32,
                            message_group: Some("mg-alpha".into()),
                            ..Default::default()
                        }),
                        body: b"grpc-fifo-1".to_vec(),
                    },
                    Message {
                        topic: Some(fifo_topic.clone()),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_type: MessageType::Fifo as i32,
                            message_group: Some("mg-alpha".into()),
                            ..Default::default()
                        }),
                        body: b"grpc-fifo-2".to_vec(),
                    },
                ],
            },
            "prod-fifo",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fifo_send.status.unwrap().code, Code::Ok as i32);

    // Pick wildcard queue (-1) so ReceiveMessage finds the hashed FIFO queue automatically.
    let mut any_mq = fifo_route.message_queues[0].clone();
    any_mq.id = -1;

    // 1st ReceiveMessage MUST deliver ONLY grpc-fifo-1.
    let mut r1 = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(fifo_group.clone()),
                message_queue: Some(any_mq.clone()),
                filter_expression: None,
                batch_size: 8,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "cons-fifo",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut batch1 = Vec::new();
    while let Some(frame) = r1.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            batch1.push(m);
        }
    }
    assert_eq!(batch1.len(), 1);
    assert_eq!(batch1[0].body, b"grpc-fifo-1");

    // 2nd ReceiveMessage BEFORE Ack MUST deliver 0 messages (grpc-fifo-2 blocked!).
    let mut r_blocked = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(fifo_group.clone()),
                message_queue: Some(any_mq.clone()),
                filter_expression: None,
                batch_size: 8,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "cons-fifo",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut blocked_msgs = Vec::new();
    while let Some(frame) = r_blocked.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            blocked_msgs.push(m);
        }
    }
    assert!(blocked_msgs.is_empty());

    // Ack grpc-fifo-1 -> next ReceiveMessage delivers grpc-fifo-2!
    let sys1 = batch1[0].system_properties.as_ref().unwrap();
    let ack1 = client
        .ack_message(with_client_id(
            AckMessageRequest {
                group: Some(fifo_group.clone()),
                topic: Some(fifo_topic.clone()),
                entries: vec![AckMessageEntry {
                    message_id: sys1.message_id.clone(),
                    receipt_handle: sys1.receipt_handle.clone().unwrap(),
                }],
            },
            "cons-fifo",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack1.status.unwrap().code, Code::Ok as i32);

    let mut r2 = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(fifo_group.clone()),
                message_queue: Some(any_mq),
                filter_expression: None,
                batch_size: 8,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "cons-fifo",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut batch2 = Vec::new();
    while let Some(frame) = r2.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            batch2.push(m);
        }
    }
    assert_eq!(batch2.len(), 1);
    assert_eq!(batch2[0].body, b"grpc-fifo-2");

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_tls_grpc_5x_proxy_roundtrip() {
    rustmq_common::tls::ensure_crypto_provider();
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = certified.cert.pem().into_bytes();
    let key_pem = certified.signing_key.serialize_pem().into_bytes();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: grpc_addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy_tls(
        listener,
        cert_pem.clone(),
        key_pem,
        None,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let channel = Channel::from_shared(format!("https://127.0.0.1:{}", grpc_addr.port()))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&cert_pem))
                .domain_name("localhost"),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = MessagingServiceClient::new(channel);

    let topic = Resource {
        resource_namespace: "tls-ns".into(),
        name: "tls-grpc-orders".into(),
    };
    let group = Resource {
        resource_namespace: "tls-ns".into(),
        name: "cg-tls-grpc".into(),
    };

    let route = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(topic.clone()),
                endpoints: None,
            },
            "tls-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route.status.unwrap().code, Code::Ok as i32);
    let mq0 = route.message_queues[0].clone();

    let send = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_type: MessageType::Normal as i32,
                        queue_id: 0,
                        ..Default::default()
                    }),
                    body: b"encrypted-grpc-payload".to_vec(),
                }],
            },
            "tls-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send.status.unwrap().code, Code::Ok as i32);

    let mut recv = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group.clone()),
                message_queue: Some(mq0),
                filter_expression: None,
                batch_size: 4,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "tls-client",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut received = Vec::new();
    while let Some(frame) = recv.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            received.push(m);
        }
    }
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body, b"encrypted-grpc-payload");

    let sys = received[0].system_properties.as_ref().unwrap();
    let ack = client
        .ack_message(with_client_id(
            AckMessageRequest {
                group: Some(group),
                topic: Some(topic),
                entries: vec![AckMessageEntry {
                    message_id: sys.message_id.clone(),
                    receipt_handle: sys.receipt_handle.clone().unwrap(),
                }],
            },
            "tls-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack.status.unwrap().code, Code::Ok as i32);

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_enforces_acl_and_strips_reserved_user_properties() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![rustmq_config::RocketMqAclAccountConfig {
        access_key: "grpc-ak".into(),
        secret_key: "grpc-sk".into(),
        admin: false,
        default_topic_perm: "DENY".into(),
        default_group_perm: "DENY".into(),
        topic_perms: std::collections::BTreeMap::from([("grpc-pub-ok".into(), "PUB".into())]),
        group_perms: std::collections::BTreeMap::new(),
    }];
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: grpc_addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let channel = Channel::from_shared(format!("http://{}", grpc_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = MessagingServiceClient::new(channel);

    // Unauthenticated SendMessage must be rejected with UNAUTHORIZED.
    let unauth = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: "grpc-pub-ok".into(),
                    }),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties::default()),
                    body: b"unauth".to_vec(),
                }],
            },
            "unauth-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        unauth.status.unwrap().code,
        Code::Unauthorized as i32,
        "unauthenticated gRPC SendMessage must be rejected when ACL is enabled"
    );

    // Properly signed MQv2-HMAC-SHA1 request succeeds on grpc-pub-ok, strips reserved user properties,
    // and is Forbidden on denied topic.
    let date_time_owned = rustmq_core_rocket::format_grpc_v2_utc_now();
    let date_time = date_time_owned.as_str();
    let auth_hdr = rustmq_core_rocket::compute_grpc_v2_authorization("grpc-ak", "grpc-sk", date_time);
    let mut signed_req = with_client_id(
        SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-pub-ok".into(),
                }),
                user_properties: HashMap::from([
                    ("TRAN_MSG".into(), "true".into()),
                    ("REAL_TOPIC".into(), "hijacked".into()),
                    ("safe_key".into(), "safe_val".into()),
                ]),
                system_properties: Some(SystemProperties::default()),
                body: b"auth-ok".to_vec(),
            }],
        },
        "auth-client",
    );
    signed_req
        .metadata_mut()
        .insert("authorization", auth_hdr.parse().unwrap());
    signed_req
        .metadata_mut()
        .insert("x-mq-date-time", date_time.parse().unwrap());
    let ok_resp = client.send_message(signed_req).await.unwrap().into_inner();
    assert_eq!(ok_resp.status.unwrap().code, Code::Ok as i32);
    // Verify reserved properties were stripped (stored as normal message, NOT half tx!).
    assert_eq!(broker.get_max_offset("grpc-pub-ok", 0), 1);

    let mut denied_req = with_client_id(
        SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-denied-topic".into(),
                }),
                user_properties: HashMap::new(),
                system_properties: Some(SystemProperties::default()),
                body: b"nope".to_vec(),
            }],
        },
        "auth-client",
    );
    denied_req
        .metadata_mut()
        .insert("authorization", auth_hdr.parse().unwrap());
    denied_req
        .metadata_mut()
        .insert("x-mq-date-time", date_time.parse().unwrap());
    let denied_resp = client.send_message(denied_req).await.unwrap().into_inner();
    assert_eq!(denied_resp.status.unwrap().code, Code::Forbidden as i32);

    // Unauthenticated Telemetry stream must fail at gRPC status layer.
    let (_, rx) = tokio::sync::mpsc::channel::<TelemetryCommand>(1);
    let tele_res = client
        .telemetry(with_client_id(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            "unauth-tele",
        ))
        .await;
    assert!(
        tele_res.is_err(),
        "unauthenticated gRPC Telemetry must be rejected when ACL is enabled"
    );

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_committed_tx_reports_transaction_type_and_remoting_rejects_code_overflow() {
    use rustmq_proto_rocket::{RemotingCommand, SerializeType};

    // 1) RemotingCommand with SerializeType::RocketMq must reject code > i16::MAX instead of truncating.
    let bad_cmd = RemotingCommand::new_request(70_000, 1, SerializeType::RocketMq);
    assert!(
        bad_cmd.encode_frame().is_err(),
        "SerializeType::RocketMq must reject code outside i16 range instead of truncating"
    );

    // 2) Committed gRPC transaction message must report MessageType::Transaction on ReceiveMessage.
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: grpc_addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let channel = Channel::from_shared(format!("http://{}", grpc_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = MessagingServiceClient::new(channel);

    let topic = Resource {
        resource_namespace: String::new(),
        name: "tx-type-topic".into(),
    };
    let group = Resource {
        resource_namespace: String::new(),
        name: "tx-type-cg".into(),
    };
    let route = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(topic.clone()),
                endpoints: None,
            },
            "tx-type-client",
        ))
        .await
        .unwrap()
        .into_inner();
    let mq0 = route.message_queues[0].clone();

    let send = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_type: MessageType::Transaction as i32,
                        ..Default::default()
                    }),
                    body: b"tx-payload".to_vec(),
                }],
            },
            "tx-type-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send.status.unwrap().code, Code::Ok as i32);
    let entry = &send.entries[0];

    let end = client
        .end_transaction(with_client_id(
            EndTransactionRequest {
                topic: Some(topic.clone()),
                message_id: entry.message_id.clone(),
                transaction_id: entry.transaction_id.clone(),
                resolution: TransactionResolution::Commit as i32,
                source: TransactionSource::SourceClient as i32,
                trace_context: String::new(),
            },
            "tx-type-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(end.status.unwrap().code, Code::Ok as i32);

    let mut recv = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group),
                message_queue: Some(mq0),
                filter_expression: None,
                batch_size: 4,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: Some(ProtoDuration {
                    seconds: 1,
                    nanos: 0,
                }),
                attempt_id: None,
            },
            "tx-type-client",
        ))
        .await
        .unwrap()
        .into_inner();

    let mut received_msg = None;
    while let Some(item) = recv.message().await.unwrap() {
        if let Some(receive_message_response::Content::Message(m)) = item.content {
            received_msg = Some(m);
            break;
        }
    }
    let m = received_msg.expect("committed tx message must be delivered");
    assert_eq!(
        m.system_properties.unwrap().message_type,
        MessageType::Transaction as i32,
        "committed transaction message must report MessageType::Transaction"
    );

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_tx_cross_replica_recovery_topic_spoof_rejection_and_go_credential_acl() {
    use std::collections::BTreeMap;

    use rustmq_core_rocket::AclCredential;
    use rustmq_core_rocket::acl::compute_grpc_v2_authorization;
    use tonic::metadata::MetadataValue;

    fn signed_go_req<T>(body: T, ak: &str, sk: &str, client_id: &str) -> tonic::Request<T> {
        let dt_owned = rustmq_core_rocket::format_grpc_v2_utc_now();
        let dt = dt_owned.as_str();
        // Construct Go SDK style `Credential=<ak>//Rocketmq` header!
        let java_hdr = compute_grpc_v2_authorization(ak, sk, dt);
        let go_hdr = java_hdr.replacen(
            &format!("Credential={ak},"),
            &format!("Credential={ak}//Rocketmq,"),
            1,
        );
        let mut req = tonic::Request::new(body);
        req.metadata_mut()
            .insert("x-mq-client-id", MetadataValue::try_from(client_id).unwrap());
        req.metadata_mut()
            .insert("x-mq-date-time", MetadataValue::try_from(dt).unwrap());
        req.metadata_mut()
            .insert("authorization", MetadataValue::try_from(go_hdr.as_str()).unwrap());
        req
    }

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Alice can PUB on secret-topic; Mallory can ONLY PUB on public-topic.
    broker
        .upsert_acl_account(AclCredential {
            access_key: "alice-ak".into(),
            secret_key: "alice-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("secret-topic".into(), "PUB|SUB".into())]),
            group_perms: BTreeMap::from([("alice-cg".into(), "SUB".into())]),
        })
        .unwrap();
    broker
        .upsert_acl_account(AclCredential {
            access_key: "mallory-ak".into(),
            secret_key: "mallory-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("public-topic".into(), "PUB".into())]),
            group_perms: BTreeMap::new(),
        })
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let server_task = tokio::spawn(async move {
        start_grpc_proxy(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // 1) Alice sends half-tx on secret-topic using Go SDK Credential=<ak>//Rocketmq & client_id "alice-pod-1".
    let secret_topic = Resource {
        resource_namespace: String::new(),
        name: "secret-topic".into(),
    };
    let send = client
        .send_message(signed_go_req(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(secret_topic.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_type: MessageType::Transaction as i32,
                        ..Default::default()
                    }),
                    body: b"alice-half-tx".to_vec(),
                }],
            },
            "alice-ak",
            "alice-sk",
            "alice-pod-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send.status.unwrap().code, Code::Ok as i32);
    let entry = &send.entries[0];

    // 2) Mallory tries topic-spoofing EndTransaction (passes topic="public-topic" to satisfy ACL
    //    while passing Alice's transaction_id) -> MUST be rejected with Code::Forbidden!
    let spoof = client
        .end_transaction(signed_go_req(
            EndTransactionRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "public-topic".into(),
                }),
                message_id: entry.message_id.clone(),
                transaction_id: entry.transaction_id.clone(),
                resolution: TransactionResolution::Commit as i32,
                source: TransactionSource::SourceClient as i32,
                trace_context: String::new(),
            },
            "mallory-ak",
            "mallory-sk",
            "mallory-pod",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        spoof.status.unwrap().code,
        Code::Forbidden as i32,
        "topic-spoofing gRPC EndTransaction must be rejected with Forbidden"
    );

    // 3) Alice's restarted replica ("alice-pod-2" — different ephemeral client_id!) commits the orphaned tx -> MUST succeed!
    let recover = client
        .end_transaction(signed_go_req(
            EndTransactionRequest {
                topic: Some(secret_topic.clone()),
                message_id: entry.message_id.clone(),
                transaction_id: entry.transaction_id.clone(),
                resolution: TransactionResolution::Commit as i32,
                source: TransactionSource::SourceServerCheck as i32,
                trace_context: String::new(),
            },
            "alice-ak",
            "alice-sk",
            "alice-pod-2",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        recover.status.unwrap().code,
        Code::Ok as i32,
        "restarted 5.x producer replica with different client_id must be allowed to commit its topic's tx"
    );
    assert_eq!(broker.get_max_offset("secret-topic", 0), 1);

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_telemetry_enforces_acl_when_dynamically_enabled() {
    use std::collections::BTreeMap;

    use rustmq_core_rocket::constants::{
        PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS, SYS_FLAG_TRANSACTION_PREPARED_TYPE,
    };
    use rustmq_core_rocket::{AclCredential, PutMessageRequest};

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = false;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker.set_transaction_timing(Duration::from_millis(80), Duration::from_millis(30));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let server_task = tokio::spawn(async move {
        start_grpc_proxy(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // Open unauthenticated Telemetry stream while aclEnable=false.
    let (tele_tx, tele_rx) = tokio::sync::mpsc::channel::<TelemetryCommand>(8);
    let mut tele_stream = client
        .telemetry(with_client_id(
            tokio_stream::wrappers::ReceiverStream::new(tele_rx),
            "unauth-pre-acl",
        ))
        .await
        .unwrap()
        .into_inner();

    // Register a topic before ACL is enabled and wait for Settings echo.
    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: Some(telemetry_command::Command::Settings(Settings {
                client_type: Some(ClientType::Producer as i32),
                pub_sub: Some(settings::PubSub::Publishing(Publishing {
                    topics: vec![Resource {
                        resource_namespace: String::new(),
                        name: "pre-acl-topic".into(),
                    }],
                    max_body_size: 4 * 1024 * 1024,
                    validate_message_type: false,
                })),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let first_reply = tokio::time::timeout(Duration::from_secs(2), tele_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        first_reply.command,
        Some(telemetry_command::Command::Settings(_))
    ));

    // Dynamically enable ACL at runtime!
    broker
        .upsert_acl_account(AclCredential {
            access_key: "admin-ak".into(),
            secret_key: "admin-sk".into(),
            admin: true,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        })
        .unwrap();
    broker.update_broker_config(BTreeMap::from([("aclEnable".into(), "true".into())]));
    assert!(broker.acl_enabled());

    // Pre-existing unauthenticated stream tries to register another topic via Settings after aclEnable=true.
    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: Some(telemetry_command::Command::Settings(Settings {
                client_type: Some(ClientType::Producer as i32),
                pub_sub: Some(settings::PubSub::Publishing(Publishing {
                    topics: vec![Resource {
                        resource_namespace: String::new(),
                        name: "post-acl-topic".into(),
                    }],
                    max_body_size: 4 * 1024 * 1024,
                    validate_message_type: false,
                })),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let second_reply = tokio::time::timeout(Duration::from_secs(2), tele_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        second_reply.command,
        Some(telemetry_command::Command::Settings(_))
    ));

    // Create orphaned half transactions on BOTH topics; neither may be leaked to the unauthenticated stream!
    for topic in ["pre-acl-topic", "post-acl-topic"] {
        let mut props = BTreeMap::new();
        props.insert(PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS.into(), "0".into());
        broker
            .put_message(PutMessageRequest {
                producer_group: "unauth-pre-acl".into(),
                topic: topic.into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
                flag: 0,
                born_timestamp: rustmq_common::now_millis() as i64,
                born_host: "127.0.0.1:10000".parse().unwrap(),
                reconsume_times: 0,
                body: bytes::Bytes::from_static(b"secret-orphan-tx"),
                properties: props,
            })
            .await
            .unwrap();
    }

    let leaked = tokio::time::timeout(Duration::from_millis(350), tele_stream.next()).await;
    assert!(
        leaked.is_err(),
        "unauthenticated pre-existing Telemetry stream must NOT receive orphaned tx checks once aclEnable=true, got {leaked:?}"
    );

    drop(tele_tx);
    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_fixes_cancelled_receive_delay_message_type_and_zlib_gzip_transcoding() {
    use std::collections::BTreeMap;

    use rustmq_core_rocket::constants::SYS_FLAG_COMPRESSED;
    use rustmq_core_rocket::message::{compress_zlib, decompress_zlib};
    use rustmq_core_rocket::{PutMessageRequest, SubscriptionFilter, TopicConfig};
    use rustmq_proto_rocket::proto::{Encoding, MessageQueue};

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: addr.to_string(),
    }]);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let endpoint = format!("http://{addr}");
    let mut client = MessagingServiceClient::connect(endpoint).await.unwrap();

    broker
        .upsert_topic(TopicConfig::new("grpc.delay.t", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("grpc.cancel.t", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("grpc.comp.t", 1, 1))
        .unwrap();

    // 1) Delivered delayed message must report MessageType::Delay; past-timestamp normal message reports Normal.
    let future_ms = rustmq_common::now_millis() as i64 + 150;
    let past_ms = rustmq_common::now_millis() as i64 - 5_000;
    let send_resp = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![
                    Message {
                        topic: Some(Resource {
                            resource_namespace: String::new(),
                            name: "grpc.delay.t".into(),
                        }),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_id: "delay-msg-1".into(),
                            message_type: MessageType::Delay as i32,
                            delivery_timestamp: Some(prost_types::Timestamp {
                                seconds: future_ms / 1000,
                                nanos: ((future_ms % 1000) * 1_000_000) as i32,
                            }),
                            ..Default::default()
                        }),
                        body: b"delayed-payload".to_vec(),
                    },
                    Message {
                        topic: Some(Resource {
                            resource_namespace: String::new(),
                            name: "grpc.delay.t".into(),
                        }),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_id: "past-msg-1".into(),
                            message_type: MessageType::Normal as i32,
                            delivery_timestamp: Some(prost_types::Timestamp {
                                seconds: past_ms / 1000,
                                nanos: ((past_ms % 1000) * 1_000_000) as i32,
                            }),
                            ..Default::default()
                        }),
                        body: b"past-payload".to_vec(),
                    },
                ],
            },
            "grpc-delay-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send_resp.status.unwrap().code, Code::Ok as i32);

    tokio::time::sleep(Duration::from_millis(280)).await;
    let mut recv_stream = client
        .receive_message(ReceiveMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "cg-delay".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc.delay.t".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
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

    let mut received = Vec::new();
    while let Some(item) = recv_stream.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            received.push(m);
        }
    }
    assert_eq!(received.len(), 2);
    let delayed_msg = received
        .iter()
        .find(|m| m.body == b"delayed-payload")
        .expect("delayed message delivered");
    assert_eq!(
        delayed_msg.system_properties.as_ref().unwrap().message_type,
        MessageType::Delay as i32,
        "delivered delayed message must report MessageType::Delay"
    );
    let past_msg = received
        .iter()
        .find(|m| m.body == b"past-payload")
        .expect("past-timestamp message delivered");
    assert_eq!(
        past_msg.system_properties.as_ref().unwrap().message_type,
        MessageType::Normal as i32,
        "past-timestamp message delivered immediately must report MessageType::Normal"
    );

    // 2) 4.x ZLIB <-> 5.x GZIP transcoding:
    //    a) Broker ZLIB message delivered via gRPC must arrive as valid GZIP (1f 8b magic) with matching CRC!
    let raw_4x = b"hello from rocketmq 4.x zlib producer!!";
    let zlib_4x = compress_zlib(raw_4x).unwrap();
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-4x".into(),
            topic: "grpc.comp.t".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_COMPRESSED,
            flag: 0,
            born_timestamp: rustmq_common::now_millis() as i64,
            born_host: "127.0.0.1:9999".parse().unwrap(),
            reconsume_times: 0,
            body: bytes::Bytes::from(zlib_4x),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();

    let mut comp_stream = client
        .receive_message(ReceiveMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "cg-comp".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc.comp.t".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
            batch_size: 2,
            invisible_duration: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            auto_renew: false,
            long_polling_timeout: None,
            attempt_id: None,
        })
        .await
        .unwrap()
        .into_inner();
    let mut got_comp = None;
    while let Some(item) = comp_stream.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            got_comp = Some(m);
        }
    }
    let got_comp = got_comp.expect("received compressed message over gRPC");
    assert_eq!(
        got_comp.system_properties.as_ref().unwrap().body_encoding,
        Encoding::Gzip as i32
    );
    assert!(
        got_comp.body.starts_with(&[0x1f, 0x8b]),
        "gRPC Encoding::Gzip body must start with GZIP magic 1f 8b, got {:?}",
        &got_comp.body[..got_comp.body.len().min(4)]
    );

    //    b) gRPC GZIP send_message must be transcoded to ZLIB in CommitLog so 4.x consumers decode it!
    let gzip_5x = got_comp.body.clone(); // valid GZIP of raw_4x
    let send_gzip = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: "grpc.comp.t".into(),
                    }),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_id: "gzip-5x-1".into(),
                        body_encoding: Encoding::Gzip as i32,
                        ..Default::default()
                    }),
                    body: gzip_5x,
                }],
            },
            "grpc-comp-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send_gzip.status.unwrap().code, Code::Ok as i32);
    let pull_4x = broker
        .pull_message(rustmq_core_rocket::PullMessageRequest {
            consumer_group: "cg-4x-pull".into(),
            topic: "grpc.comp.t".into(),
            queue_id: 0,
            queue_offset: 1,
            max_msg_nums: 1,
            sys_flag: 0,
            commit_offset: -1,
            filter: SubscriptionFilter::Tag("*".into()),
            suspend_timeout_ms: 0,
        })
        .await
        .unwrap();
    assert_eq!(pull_4x.messages.len(), 1);
    assert_eq!(
        decompress_zlib(&pull_4x.messages[0].body).expect("broker must store valid ZLIB"),
        raw_4x
    );

    // 3) Cancelled long-poll ReceiveMessage must NOT pop and strand a message published afterwards.
    {
        let dead_stream = client
            .receive_message(ReceiveMessageRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-cancel".into(),
                }),
                message_queue: Some(MessageQueue {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: "grpc.cancel.t".into(),
                    }),
                    id: 0,
                    ..Default::default()
                }),
                filter_expression: None,
                batch_size: 1,
                invisible_duration: Some(prost_types::Duration {
                    seconds: 30,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: Some(prost_types::Duration {
                    seconds: 5,
                    nanos: 0,
                }),
                attempt_id: None,
            })
            .await
            .unwrap()
            .into_inner();
        tokio::time::sleep(Duration::from_millis(60)).await;
        drop(dead_stream);
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-cancel".into(),
            topic: "grpc.cancel.t".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: rustmq_common::now_millis() as i64,
            born_host: "127.0.0.1:9999".parse().unwrap(),
            reconsume_times: 0,
            body: bytes::Bytes::from_static(b"must-not-be-stolen"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut live_stream = client
        .receive_message(ReceiveMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "cg-cancel".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc.cancel.t".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
            batch_size: 1,
            invisible_duration: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            auto_renew: false,
            long_polling_timeout: None,
            attempt_id: None,
        })
        .await
        .unwrap()
        .into_inner();
    let mut stolen_check = Vec::new();
    while let Some(item) = live_stream.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            stolen_check.push(m);
        }
    }
    assert_eq!(
        stolen_check.len(),
        1,
        "cancelled long-poll ReceiveMessage must not pop and strand messages published later"
    );
    assert_eq!(stolen_check[0].body, b"must-not-be-stolen");

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_query_assignment_enforces_auto_create_group_and_asymmetric_queue_perms() {
    use rustmq_core_rocket::TopicConfig;
    use rustmq_proto_rocket::proto::Permission;

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.auto_create_subscription_group = false;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Create an asymmetric topic: 2 read queues, 4 write queues.
    broker
        .upsert_topic(TopicConfig::new("asym.topic", 2, 4))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: addr.to_string(),
    }]);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // 1) QueryAssignment with unknown group must fail when auto_create_subscription_group = false.
    let qa = client
        .query_assignment(with_client_id(
            QueryAssignmentRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "asym.topic".into(),
                }),
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-missing".into(),
                }),
                endpoints: None,
            },
            "qa-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(
        qa.status.unwrap().code,
        Code::Ok as i32,
        "QueryAssignment must fail for non-existent group when auto_create_subscription_group=false"
    );

    // 2) QueryRoute for asymmetric topic must advertise q0..1 as ReadWrite and q2..3 as Write.
    let route = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "asym.topic".into(),
                }),
                endpoints: None,
            },
            "route-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route.status.unwrap().code, Code::Ok as i32);
    assert_eq!(route.message_queues.len(), 4);
    assert_eq!(route.message_queues[0].permission, Permission::ReadWrite as i32);
    assert_eq!(route.message_queues[1].permission, Permission::ReadWrite as i32);
    assert_eq!(route.message_queues[2].permission, Permission::Write as i32);
    assert_eq!(route.message_queues[3].permission, Permission::Write as i32);

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_notify_client_termination_blocks_non_admin_wildcard_and_pub_only_consumer_eviction() {
    use std::collections::BTreeMap;

    use rustmq_core_rocket::acl::compute_grpc_v2_authorization;
    use rustmq_core_rocket::{AclCredential, ClientHeartbeat, ConsumerGroupHeartbeat};
    use tonic::metadata::MetadataValue;

    fn signed_req<T>(body: T, ak: &str, sk: &str, client_id: &str) -> tonic::Request<T> {
        let dt = rustmq_core_rocket::format_grpc_v2_utc_now();
        let auth = compute_grpc_v2_authorization(ak, sk, &dt);
        let mut req = tonic::Request::new(body);
        req.metadata_mut()
            .insert("x-mq-client-id", MetadataValue::try_from(client_id).unwrap());
        req.metadata_mut()
            .insert("x-mq-date-time", MetadataValue::try_from(dt.as_str()).unwrap());
        req.metadata_mut()
            .insert("authorization", MetadataValue::try_from(auth.as_str()).unwrap());
        req
    }

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Attacker 1: DENY-all non-admin. Attacker 2: PUB-only on "victim-cg" (no SUB).
    broker
        .upsert_acl_account(AclCredential {
            access_key: "deny-ak".into(),
            secret_key: "deny-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        })
        .unwrap();
    broker
        .upsert_acl_account(AclCredential {
            access_key: "pub-cg-ak".into(),
            secret_key: "pub-cg-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::from([("victim-cg".into(), "PUB".into())]),
        })
        .unwrap();

    // Register victim consumer in "victim-cg".
    broker.record_heartbeat(&ClientHeartbeat {
        client_id: "victim-c1".into(),
        client_addr: "127.0.0.1:42001".into(),
        language: "RUST".into(),
        version: 1,
        producer_groups: Vec::new(),
        consumer_groups: vec![ConsumerGroupHeartbeat {
            group_name: "victim-cg".into(),
            consume_type: "CONSUME_PASSIVELY".into(),
            message_model: "CLUSTERING".into(),
            consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
            subscriptions: Vec::new(),
        }],
    });
    assert_eq!(broker.consumer_ids_by_group("victim-cg"), vec!["victim-c1"]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // 1) Non-admin wildcard termination (group: None) with victim client_id MUST be Forbidden and preserve victim.
    let resp1 = client
        .notify_client_termination(signed_req(
            NotifyClientTerminationRequest { group: None },
            "deny-ak",
            "deny-sk",
            "victim-c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        resp1.status.unwrap().code,
        Code::Forbidden as i32,
        "non-admin wildcard NotifyClientTermination(group=None) must be Forbidden"
    );
    assert_eq!(
        broker.consumer_ids_by_group("victim-cg"),
        vec!["victim-c1"],
        "victim consumer must survive denied wildcard termination"
    );

    // 2) PUB-only caller on victim-cg MUST NOT evict consumer membership from victim-cg.
    let resp2 = client
        .notify_client_termination(signed_req(
            NotifyClientTerminationRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "victim-cg".into(),
                }),
            },
            "pub-cg-ak",
            "pub-cg-sk",
            "victim-c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp2.status.unwrap().code, Code::Ok as i32);
    assert_eq!(
        broker.consumer_ids_by_group("victim-cg"),
        vec!["victim-c1"],
        "PUB-only NotifyClientTermination must NOT evict consumer group clients"
    );

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_revoked_telemetry_listener_does_not_blackhole_healthy_replica_tx_recovery() {
    use std::collections::BTreeMap;

    use rustmq_config::RocketMqAclAccountConfig;
    use rustmq_core_rocket::TopicConfig;
    use rustmq_core_rocket::acl::compute_grpc_v2_authorization;
    use tonic::metadata::MetadataValue;

    fn signed_req<T>(body: T, ak: &str, sk: &str, client_id: &str) -> tonic::Request<T> {
        let dt = rustmq_core_rocket::format_grpc_v2_utc_now();
        let auth = compute_grpc_v2_authorization(ak, sk, &dt);
        let mut req = tonic::Request::new(body);
        req.metadata_mut()
            .insert("x-mq-client-id", MetadataValue::try_from(client_id).unwrap());
        req.metadata_mut()
            .insert("x-mq-date-time", MetadataValue::try_from(dt.as_str()).unwrap());
        req.metadata_mut()
            .insert("authorization", MetadataValue::try_from(auth.as_str()).unwrap());
        req
    }

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![
        RocketMqAclAccountConfig {
            access_key: "revoked-ak".into(),
            secret_key: "revoked-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("tx-failover-topic".into(), "PUB".into())]),
            group_perms: BTreeMap::new(),
        },
        RocketMqAclAccountConfig {
            access_key: "healthy-ak".into(),
            secret_key: "healthy-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("tx-failover-topic".into(), "PUB".into())]),
            group_perms: BTreeMap::new(),
        },
    ];
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("tx-failover-topic", 1, 1))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let make_settings = || TelemetryCommand {
        status: None,
        command: Some(telemetry_command::Command::Settings(Settings {
            client_type: Some(ClientType::Producer as i32),
            pub_sub: Some(settings::PubSub::Publishing(Publishing {
                topics: vec![Resource {
                    resource_namespace: String::new(),
                    name: "tx-failover-topic".into(),
                }],
                validate_message_type: false,
                max_body_size: 4 * 1024 * 1024,
            })),
            ..Default::default()
        })),
    };

    // Replica A (registered FIRST in listeners[0]) opens Telemetry.
    let mut c_a = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let (tx_a, rx_a) = tokio::sync::mpsc::channel(4);
    tx_a.send(make_settings()).await.unwrap();
    let mut stream_a = c_a
        .telemetry(signed_req(
            tokio_stream::wrappers::ReceiverStream::new(rx_a),
            "revoked-ak",
            "revoked-sk",
            "replica-a",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(stream_a.next().await.is_some());

    // Replica B (healthy, registered SECOND) opens Telemetry.
    let mut c_b = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let (tx_b, rx_b) = tokio::sync::mpsc::channel(4);
    tx_b.send(make_settings()).await.unwrap();
    let mut stream_b = c_b
        .telemetry(signed_req(
            tokio_stream::wrappers::ReceiverStream::new(rx_b),
            "healthy-ak",
            "healthy-sk",
            "replica-b",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(stream_b.next().await.is_some());

    // Revoke Replica A's credentials while its Telemetry stream stays open!
    broker.delete_acl_account("revoked-ak").unwrap();

    // Send a 2PC half transaction with immunity = 0 from an ephemeral crashed replica ("crashed-replica-c")
    // so recovery must fall back to the topic-level Telemetry listener list!
    let half = Message {
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "tx-failover-topic".into(),
        }),
        user_properties: HashMap::new(),
        system_properties: Some(SystemProperties {
            message_id: "tx-failover-msg-1".into(),
            message_type: MessageType::Transaction as i32,
            orphaned_transaction_recovery_duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: 0,
            }),
            ..Default::default()
        }),
        body: b"half-tx-body".to_vec(),
    };
    let send_resp = c_b
        .send_message(signed_req(
            SendMessageRequest {
                messages: vec![half],
            },
            "healthy-ak",
            "healthy-sk",
            "crashed-replica-c",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send_resp.status.unwrap().code, Code::Ok as i32);

    // Healthy Replica B MUST receive RecoverOrphanedTransactionCommand (not blackholed by revoked Replica A!).
    let cmd = tokio::time::timeout(Duration::from_secs(3), stream_b.next())
        .await
        .expect("healthy replica B must receive tx recovery check despite revoked replica A in listeners[0]")
        .expect("stream B must stay open")
        .unwrap();
    assert!(matches!(
        cmd.command,
        Some(telemetry_command::Command::RecoverOrphanedTransactionCommand(_))
    ));

    drop(tx_a);
    drop(tx_b);
    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_producer_heartbeat_enforces_group_pub_acl() {
    use std::collections::BTreeMap;

    use rustmq_config::RocketMqAclAccountConfig;
    use rustmq_core_rocket::acl::compute_grpc_v2_authorization;
    use tonic::metadata::MetadataValue;

    fn signed_req<T>(body: T, ak: &str, sk: &str, client_id: &str) -> tonic::Request<T> {
        let dt = rustmq_core_rocket::format_grpc_v2_utc_now();
        let auth = compute_grpc_v2_authorization(ak, sk, &dt);
        let mut req = tonic::Request::new(body);
        req.metadata_mut()
            .insert("x-mq-client-id", MetadataValue::try_from(client_id).unwrap());
        req.metadata_mut()
            .insert("x-mq-date-time", MetadataValue::try_from(dt.as_str()).unwrap());
        req.metadata_mut()
            .insert("authorization", MetadataValue::try_from(auth.as_str()).unwrap());
        req
    }

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![RocketMqAclAccountConfig {
        access_key: "scoped-ak".into(),
        secret_key: "scoped-sk".into(),
        admin: false,
        default_topic_perm: "DENY".into(),
        default_group_perm: "DENY".into(),
        topic_perms: BTreeMap::new(),
        group_perms: BTreeMap::from([("allowed-pg".into(), "PUB".into())]),
    }];
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));
    let endpoint = format!("http://{addr}");
    let mut client = MessagingServiceClient::connect(endpoint).await.unwrap();

    let denied = client
        .heartbeat(signed_req(
            HeartbeatRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "denied-pg".into(),
                }),
                client_type: ClientType::Producer as i32,
            },
            "scoped-ak",
            "scoped-sk",
            "hb-client-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        denied.status.unwrap().code,
        Code::Forbidden as i32,
        "Producer Heartbeat must enforce PUB ACL on group"
    );
    assert!(
        broker.producer_connections("denied-pg").is_empty(),
        "denied Producer Heartbeat must not register producer into denied-pg"
    );

    let allowed = client
        .heartbeat(signed_req(
            HeartbeatRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "allowed-pg".into(),
                }),
                client_type: ClientType::Producer as i32,
            },
            "scoped-ak",
            "scoped-sk",
            "hb-client-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(allowed.status.unwrap().code, Code::Ok as i32);

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_round_robin_queue0_gzip_body_cap_dlq_trace_fields_and_illegal_invisible_time() {
    use rustmq_core_rocket::TopicConfig;
    use rustmq_proto_rocket::grpc::proto::{
        Encoding, ForwardMessageToDeadLetterQueueRequest, Message as ProtoMessage,
        MessageQueue as ProtoQueue,
    };

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("rr-grpc-t", 4, 4))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));
    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let topic_res = Resource {
        resource_namespace: String::new(),
        name: "rr-grpc-t".into(),
    };
    let group_res = Resource {
        resource_namespace: String::new(),
        name: "cg-grpc-rr".into(),
    };

    // 1. Default proto3 sys.queue_id == 0 must round-robin across queues, NOT pin all traffic to queue 0!
    for i in 0..8 {
        let resp = client
            .send_message(with_client_id(
                SendMessageRequest {
                    messages: vec![ProtoMessage {
                        topic: Some(topic_res.clone()),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            message_type: MessageType::Normal as i32,
                            queue_id: 0,
                            trace_context: Some(format!("trace-ctx-{i}")),
                            ..Default::default()
                        }),
                        body: format!("msg-{i}").into_bytes(),
                    }],
                },
                "rr-prod",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status.unwrap().code, Code::Ok as i32);
    }
    let non_empty_queues = (0..4)
        .filter(|&qid| broker.get_max_offset("rr-grpc-t", qid) > 0)
        .count();
    assert!(
        non_empty_queues > 1,
        "default proto3 queue_id=0 must round-robin across queues (got {non_empty_queues} non-empty queues)"
    );

    // 2. GZIP body whose decompressed size exceeds max_body_size (4 MiB) must be rejected with MessageBodyTooLarge.
    let bomb_plain = vec![0u8; 5 * 1024 * 1024];
    let bomb_gzip = rustmq_core_rocket::message::compress_gzip(&bomb_plain).unwrap();
    assert!(bomb_gzip.len() < 32 * 1024);
    let bomb_resp = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![ProtoMessage {
                    topic: Some(topic_res.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_type: MessageType::Normal as i32,
                        body_encoding: Encoding::Gzip as i32,
                        ..Default::default()
                    }),
                    body: bomb_gzip,
                }],
            },
            "rr-prod",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        bomb_resp.status.unwrap().code,
        Code::MessageBodyTooLarge as i32,
        "GZIP payload expanding past max_body_size must be rejected"
    );

    // 3. Batch count > 256 must be rejected with BadRequest.
    let too_many: Vec<ProtoMessage> = (0..260)
        .map(|_| ProtoMessage {
            topic: Some(topic_res.clone()),
            user_properties: HashMap::new(),
            system_properties: None,
            body: b"x".to_vec(),
        })
        .collect();
    let batch_err = client
        .send_message(with_client_id(
            SendMessageRequest { messages: too_many },
            "rr-prod",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(batch_err.status.unwrap().code, Code::BadRequest as i32);

    // 4. Receive message: trace_context preserved; ChangeInvisibleDuration with <= 0 rejected with IllegalInvisibleTime.
    let mut recv_stream = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(group_res.clone()),
                message_queue: Some(ProtoQueue {
                    topic: Some(topic_res.clone()),
                    id: -1,
                    permission: 0,
                    broker: None,
                    accept_message_types: vec![],
                }),
                filter_expression: None,
                batch_size: 1,
                invisible_duration: Some(ProtoDuration {
                    seconds: 30,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "rr-cons",
        ))
        .await
        .unwrap()
        .into_inner();

    let mut received_msg = None;
    while let Some(item) = recv_stream.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            received_msg = Some(m);
        }
    }
    let msg = received_msg.expect("should receive a message");
    let sys = msg.system_properties.as_ref().unwrap();
    assert!(
        sys.trace_context
            .as_deref()
            .is_some_and(|s| s.starts_with("trace-ctx-")),
        "trace_context must round-trip through gRPC send/receive: {:?}",
        sys.trace_context
    );
    let handle = sys.receipt_handle.clone().unwrap();

    for bad_secs in [0i64, -5i64] {
        let bad_chg = client
            .change_invisible_duration(with_client_id(
                ChangeInvisibleDurationRequest {
                    group: Some(group_res.clone()),
                    topic: Some(topic_res.clone()),
                    receipt_handle: handle.clone(),
                    invisible_duration: Some(ProtoDuration {
                        seconds: bad_secs,
                        nanos: 0,
                    }),
                    message_id: sys.message_id.clone(),
                },
                "rr-cons",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            bad_chg.status.unwrap().code,
            Code::IllegalInvisibleTime as i32,
            "invisible_duration={bad_secs}s must fail with Code::IllegalInvisibleTime"
        );
    }

    // 5. Forward to DLQ and receive from %DLQ% -> dead_letter_queue metadata must be populated!
    let dlq_fwd = client
        .forward_message_to_dead_letter_queue(with_client_id(
            ForwardMessageToDeadLetterQueueRequest {
                group: Some(group_res.clone()),
                topic: Some(topic_res.clone()),
                receipt_handle: handle,
                message_id: sys.message_id.clone(),
                delivery_attempt: 1,
                max_delivery_attempts: 1,
            },
            "rr-cons",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(dlq_fwd.status.unwrap().code, Code::Ok as i32);

    let dlq_topic_res = Resource {
        resource_namespace: String::new(),
        name: "%DLQ%cg-grpc-rr".into(),
    };
    let mut dlq_stream = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-dlq-reader".into(),
                }),
                message_queue: Some(ProtoQueue {
                    topic: Some(dlq_topic_res),
                    id: 0,
                    permission: 0,
                    broker: None,
                    accept_message_types: vec![],
                }),
                filter_expression: None,
                batch_size: 1,
                invisible_duration: Some(ProtoDuration {
                    seconds: 30,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "dlq-cons",
        ))
        .await
        .unwrap()
        .into_inner();

    let mut dlq_msg = None;
    while let Some(item) = dlq_stream.next().await {
        if let Some(receive_message_response::Content::Message(m)) = item.unwrap().content {
            dlq_msg = Some(m);
        }
    }
    let dlq_sys = dlq_msg
        .expect("DLQ message should be readable")
        .system_properties
        .unwrap();
    let dlq_meta = dlq_sys
        .dead_letter_queue
        .expect("DLQ message must populate system_properties.dead_letter_queue");
    assert_eq!(dlq_meta.topic, "rr-grpc-t");
    assert_eq!(dlq_meta.message_id, sys.message_id);

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_notify_client_termination_cancels_long_poll_and_auto_detects_tls_and_h2c() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::rustls::client::danger::{
        HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
    };
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};

    #[derive(Debug)]
    struct AcceptEphemeralSelfSigned;
    impl ServerCertVerifier for AcceptEphemeralSelfSigned {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> std::result::Result<ServerCertVerified, tokio_rustls::rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }
        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, tokio_rustls::rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }
        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, tokio_rustls::rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }
        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![
                SignatureScheme::ECDSA_NISTP256_SHA256,
                SignatureScheme::ECDSA_NISTP384_SHA384,
                SignatureScheme::ED25519,
                SignatureScheme::RSA_PSS_SHA256,
                SignatureScheme::RSA_PKCS1_SHA256,
            ]
        }
    }

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".to_string(),
        grpc_addr: grpc_addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    // 1) Plaintext h2c client: verify NotifyClientTermination aborts a 20s long-poll immediately!
    let channel = Channel::from_shared(format!("http://{}", grpc_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = MessagingServiceClient::new(channel.clone());
    let mut client2 = MessagingServiceClient::new(channel);

    let topic = Resource {
        resource_namespace: String::new(),
        name: "term-cancel-topic".into(),
    };
    let group = Resource {
        resource_namespace: String::new(),
        name: "cg-term-cancel".into(),
    };
    let route = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(topic.clone()),
                endpoints: None,
            },
            "push-term-client",
        ))
        .await
        .unwrap()
        .into_inner();
    let mq0 = route.message_queues[0].clone();
    let mq0_late = mq0.clone();

    let started = std::time::Instant::now();
    let recv_task = tokio::spawn(async move {
        let mut stream = client
            .receive_message(with_client_id(
                ReceiveMessageRequest {
                    group: Some(group),
                    message_queue: Some(mq0),
                    filter_expression: None,
                    batch_size: 4,
                    invisible_duration: Some(ProtoDuration {
                        seconds: 10,
                        nanos: 0,
                    }),
                    auto_renew: false,
                    long_polling_timeout: Some(ProtoDuration {
                        seconds: 20,
                        nanos: 0,
                    }),
                    attempt_id: None,
                },
                "push-term-client",
            ))
            .await
            .unwrap()
            .into_inner();
        let mut got_code = None;
        while let Some(item) = stream.next().await {
            if let Some(receive_message_response::Content::Status(st)) = item.unwrap().content {
                got_code = Some(st.code);
            }
        }
        got_code
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    let term_resp = client2
        .notify_client_termination(with_client_id(
            NotifyClientTerminationRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-term-cancel".into(),
                }),
            },
            "push-term-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(term_resp.status.unwrap().code, Code::Ok as i32);

    let recv_code = tokio::time::timeout(Duration::from_secs(2), recv_task)
        .await
        .expect("ReceiveMessage long-poll must abort promptly on NotifyClientTermination")
        .unwrap();
    assert_eq!(recv_code, Some(Code::MessageNotFound as i32));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "PushConsumer termination took {:?}, expected < 2s",
        started.elapsed()
    );

    // Late-racing ReceiveMessage arriving right after NotifyClientTermination must also abort immediately.
    let late_start = std::time::Instant::now();
    let mut late_stream = client2
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-term-cancel".into(),
                }),
                message_queue: Some(mq0_late),
                filter_expression: None,
                batch_size: 4,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: Some(ProtoDuration {
                    seconds: 20,
                    nanos: 0,
                }),
                attempt_id: None,
            },
            "push-term-client",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut late_code = None;
    while let Some(frame) = late_stream.next().await {
        if let Some(receive_message_response::Content::Status(st)) = frame.unwrap().content {
            late_code = Some(st.code);
        }
    }
    assert_eq!(late_code, Some(Code::MessageNotFound as i32));
    assert!(late_start.elapsed() < Duration::from_secs(1));

    // 2) Same listener also auto-detects TLS ClientHello (0x16) and negotiates ALPN h2!
    #[allow(deprecated)]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let mut tls_cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptEphemeralSelfSigned))
        .with_no_client_auth();
    tls_cfg.alpn_protocols = vec![b"h2".to_vec()];
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_cfg));
    let tcp = tokio::net::TcpStream::connect(grpc_addr).await.unwrap();
    let mut tls_stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    assert_eq!(
        tls_stream.get_ref().1.alpn_protocol(),
        Some(b"h2".as_slice()),
        "auto-detected TLS on gRPC proxy must negotiate ALPN h2"
    );
    // Send HTTP/2 connection preface + empty SETTINGS frame and read server SETTINGS frame.
    tls_stream
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
        .await
        .unwrap();
    tls_stream.flush().await.unwrap();
    let mut hdr = [0u8; 9];
    tls_stream.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr[3], 0x04, "expected HTTP/2 SETTINGS frame over auto-TLS");
    tls_stream.shutdown().await.unwrap();

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
