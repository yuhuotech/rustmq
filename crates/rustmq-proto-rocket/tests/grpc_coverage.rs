use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use prost_types::{Duration as ProtoDuration, Timestamp as ProtoTimestamp};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustmq_common::{ByteSize, now_millis};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rocket::acl::{compute_grpc_v2_authorization, format_grpc_v2_utc_now};
use rustmq_core_rocket::constants::{
    PERM_READ, PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS, SYS_FLAG_COMPRESSED,
    SYS_FLAG_TRANSACTION_PREPARED_TYPE,
};
use rustmq_core_rocket::{
    AclCredential, ClusterBrokerEndpoint, PutMessageRequest, RocketMqBroker,
    SubscriptionGroupConfig, TopicConfig,
};
use rustmq_proto_rocket::proto::messaging_service_client::MessagingServiceClient;
use rustmq_proto_rocket::proto::{
    AckMessageEntry, AckMessageRequest, AddressScheme, ChangeInvisibleDurationRequest, ClientType,
    Code, Encoding, EndTransactionRequest, ExponentialBackoff, FilterExpression, FilterType,
    ForwardMessageToDeadLetterQueueRequest, HeartbeatRequest, Message, MessageQueue, MessageType,
    NotifyClientTerminationRequest, Permission, Publishing, QueryAssignmentRequest,
    QueryRouteRequest, ReceiveMessageRequest, Resource, RetryPolicy, SendMessageRequest, Settings,
    Subscription, SystemProperties, TelemetryCommand, ThreadStackTrace, TransactionResolution,
    TransactionSource, VerifyMessageResult, receive_message_response, retry_policy, settings,
    telemetry_command,
};
use rustmq_proto_rocket::{start_grpc_proxy, start_grpc_proxy_tls};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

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

fn signed_req<T>(msg: T, ak: &str, sk: &str, client_id: &str) -> Request<T> {
    let dt = format_grpc_v2_utc_now();
    let auth = compute_grpc_v2_authorization(ak, sk, &dt);
    let mut req = with_client_id(msg, client_id);
    req.metadata_mut()
        .insert("x-mq-date-time", MetadataValue::try_from(dt.as_str()).unwrap());
    req.metadata_mut()
        .insert("authorization", MetadataValue::try_from(auth.as_str()).unwrap());
    req
}

#[tokio::test]
async fn grpc_endpoints_permissions_errors_and_non_isolated_receive() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.auto_create_topic = false;
    cfg.rocketmq.namespace_isolation = false;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Seed topics with varied queue permissions: normal RW, read-only (Permission::Read), and perm=0 (Permission::None).
    broker
        .upsert_topic(TopicConfig::new("grpc-cov-topic", 2, 2))
        .unwrap();
    let mut ro_topic = TopicConfig::new("grpc-ro-topic", 2, 1);
    ro_topic.perm = PERM_READ;
    broker.upsert_topic(ro_topic).unwrap();
    let mut none_topic = TopicConfig::new("grpc-none-topic", 1, 1);
    none_topic.perm = 0;
    broker.upsert_topic(none_topic).unwrap();

    // Orderly subscription group exercises `get_subscription_group().consume_message_orderly`.
    let mut orderly_sg = SubscriptionGroupConfig::default_for_group("cg-orderly");
    orderly_sg.consume_message_orderly = true;
    broker.upsert_subscription_group(orderly_sg).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Configure cluster brokers covering all `parse_endpoints` address formats:
    // IPv4 with port 0, IPv6, DomainName with valid port, DomainName with port 0, and raw fallback.
    broker.update_cluster_brokers(vec![
        ClusterBrokerEndpoint {
            broker_name: "b-v4-zero".into(),
            broker_id: 0,
            broker_addr: "127.0.0.1:10911".into(),
            grpc_addr: "127.0.0.1:0".into(),
        },
        ClusterBrokerEndpoint {
            broker_name: "b-v6".into(),
            broker_id: 0,
            broker_addr: "[::1]:10911".into(),
            grpc_addr: "[::1]:8081".into(),
        },
        ClusterBrokerEndpoint {
            broker_name: "b-domain".into(),
            broker_id: 0,
            broker_addr: "broker.local:10911".into(),
            grpc_addr: "broker.local:8081".into(),
        },
        ClusterBrokerEndpoint {
            broker_name: "b-domain-zero".into(),
            broker_id: 0,
            broker_addr: "broker.local:10911".into(),
            grpc_addr: "broker.local:0".into(),
        },
        ClusterBrokerEndpoint {
            broker_name: "b-fallback".into(),
            broker_id: 0,
            broker_addr: "127.0.0.1:10911".into(),
            grpc_addr: "no-colon-addr".into(),
        },
    ]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));

    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // 1. QueryRoute: empty topic -> IllegalTopic, missing topic (auto_create=false) -> TopicNotFound,
    //    parse_endpoints variants & Permission::Read / Permission::None.
    let qr_empty = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: None,
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_empty.status.unwrap().code, Code::IllegalTopic as i32);

    let qr_miss = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "missing-topic".into(),
                }),
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_miss.status.unwrap().code, Code::TopicNotFound as i32);

    let qr_ro = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-ro-topic".into(),
                }),
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_ro.status.unwrap().code, Code::Ok as i32);
    assert!(
        qr_ro
            .message_queues
            .iter()
            .all(|q| q.permission == Permission::Read as i32)
    );
    let schemes: Vec<i32> = qr_ro
        .message_queues
        .iter()
        .map(|q| {
            q.broker
                .as_ref()
                .unwrap()
                .endpoints
                .as_ref()
                .unwrap()
                .scheme
        })
        .collect();
    assert!(schemes.contains(&(AddressScheme::IPv4 as i32)));
    assert!(schemes.contains(&(AddressScheme::IPv6 as i32)));
    assert!(schemes.contains(&(AddressScheme::DomainName as i32)));

    let qr_none = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-none-topic".into(),
                }),
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_none.status.unwrap().code, Code::Ok as i32);
    assert!(
        qr_none
            .message_queues
            .iter()
            .all(|q| q.permission == Permission::None as i32)
    );

    // 2. Heartbeat: Producer (empty group & named group) and Consumer (empty group).
    for (ct, grp) in [
        (ClientType::Producer, None),
        (
            ClientType::Producer,
            Some(Resource {
                resource_namespace: String::new(),
                name: "pg-hb".into(),
            }),
        ),
        (ClientType::SimpleConsumer, None),
    ] {
        let hb = client
            .heartbeat(with_client_id(
                HeartbeatRequest {
                    group: grp,
                    client_type: ct as i32,
                },
                "hb-client",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(hb.status.unwrap().code, Code::Ok as i32);
    }

    // 3. SendMessage validation & error paths:
    //    empty list -> BadRequest; missing topic + valid message -> MultipleResults;
    //    bad GZIP -> BadRequest; missing topic (auto_create=false) -> TopicNotFound;
    //    system busy -> TooManyRequests; oversized -> MessageBodyTooLarge.
    let send_empty = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: Vec::new(),
            },
            "p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send_empty.status.unwrap().code, Code::BadRequest as i32);

    let topic_res = Resource {
        resource_namespace: String::new(),
        name: "grpc-cov-topic".into(),
    };
    let send_mixed = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![
                    Message {
                        topic: None,
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties::default()),
                        body: b"no-topic".to_vec(),
                    },
                    Message {
                        topic: Some(topic_res.clone()),
                        user_properties: HashMap::new(),
                        system_properties: Some(SystemProperties {
                            queue_id: 0,
                            born_timestamp: Some(ProtoTimestamp {
                                seconds: (now_millis() / 1000) as i64,
                                nanos: 0,
                            }),
                            orphaned_transaction_recovery_duration: Some(ProtoDuration {
                                seconds: 10,
                                nanos: 0,
                            }),
                            ..Default::default()
                        }),
                        body: Vec::new(), // Empty body exercises body_crc = 0 path on receive!
                    },
                ],
            },
            "p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        send_mixed.status.unwrap().code,
        Code::MultipleResults as i32
    );
    assert_eq!(
        send_mixed.entries[0].status.as_ref().unwrap().code,
        Code::IllegalTopic as i32
    );
    assert_eq!(
        send_mixed.entries[1].status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let send_bad_gzip = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic_res.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        body_encoding: Encoding::Gzip as i32,
                        ..Default::default()
                    }),
                    body: b"not-valid-gzip".to_vec(),
                }],
            },
            "p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(send_bad_gzip.status.unwrap().code, Code::BadRequest as i32);

    let send_not_found = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: "no-such-topic".into(),
                    }),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties::default()),
                    body: b"x".to_vec(),
                }],
            },
            "p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        send_not_found.status.unwrap().code,
        Code::TopicNotFound as i32
    );

    broker.set_system_busy(true);
    let send_busy = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic_res.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties::default()),
                    body: b"busy".to_vec(),
                }],
            },
            "p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        send_busy.status.unwrap().code,
        Code::TooManyRequests as i32
    );
    broker.set_system_busy(false);

    let send_huge = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic_res.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties::default()),
                    body: vec![b'A'; 1_100_000],
                }],
            },
            "p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        send_huge.status.unwrap().code,
        Code::MessageBodyTooLarge as i32
    );

    // 4. QueryAssignment errors: empty topic -> IllegalTopic, missing topic -> TopicNotFound.
    let qa_empty = client
        .query_assignment(with_client_id(
            QueryAssignmentRequest {
                topic: None,
                group: None,
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qa_empty.status.unwrap().code, Code::IllegalTopic as i32);

    let qa_miss = client
        .query_assignment(with_client_id(
            QueryAssignmentRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "no-such-topic".into(),
                }),
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-orderly".into(),
                }),
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qa_miss.status.unwrap().code, Code::TopicNotFound as i32);

    // 5. ReceiveMessage edge cases:
    //    a) Missing group / message_queue -> BadRequest status frame.
    let mut bad_recv = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: None,
                message_queue: None,
                filter_expression: None,
                batch_size: 1,
                invisible_duration: None,
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    let bad_frame = bad_recv.next().await.unwrap().unwrap();
    match bad_frame.content {
        Some(receive_message_response::Content::Status(st)) => {
            assert_eq!(st.code, Code::BadRequest as i32);
        }
        other => panic!("expected BadRequest status, got {other:?}"),
    }

    //    b) Pop error with queue_id >= 0 (invalid SQL92) AND queue_id = -1 (invalid SQL92).
    for qid in [0, -1] {
        let mut err_recv = client
            .receive_message(with_client_id(
                ReceiveMessageRequest {
                    group: Some(Resource {
                        resource_namespace: String::new(),
                        name: "cg-orderly".into(),
                    }),
                    message_queue: Some(MessageQueue {
                        topic: Some(topic_res.clone()),
                        id: qid,
                        ..Default::default()
                    }),
                    filter_expression: Some(FilterExpression {
                        r#type: FilterType::Sql as i32,
                        expression: "BROKEN === SQL".into(),
                    }),
                    batch_size: 4,
                    invisible_duration: None,
                    auto_renew: false,
                    long_polling_timeout: None,
                    attempt_id: None,
                },
                "c1",
            ))
            .await
            .unwrap()
            .into_inner();
        let frame = err_recv.next().await.unwrap().unwrap();
        match frame.content {
            Some(receive_message_response::Content::Status(st)) => {
                assert_eq!(st.code, Code::BadRequest as i32);
            }
            other => panic!("expected BadRequest status on bad SQL92, got {other:?}"),
        }
    }

    //    c) Put a message with SYS_FLAG_COMPRESSED and invalid non-ZLIB bytes to cover
    //       `zlib_to_gzip` fallback to `Encoding::Identity`, then receive both messages
    //       using empty Tag filter expression (`""` -> `"*"`) and `namespace_isolation = false`.
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-raw".into(),
            topic: "grpc-cov-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_COMPRESSED,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: "127.0.0.1:9999".parse().unwrap(),
            reconsume_times: 0,
            body: bytes::Bytes::from_static(b"not-valid-zlib-bytes"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();

    let mut recv_ok = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "cg-orderly".into(),
                }),
                message_queue: Some(MessageQueue {
                    topic: Some(topic_res.clone()),
                    id: 0,
                    ..Default::default()
                }),
                filter_expression: Some(FilterExpression {
                    r#type: FilterType::Tag as i32,
                    expression: String::new(),
                }),
                batch_size: 4,
                invisible_duration: Some(ProtoDuration {
                    seconds: 10,
                    nanos: 0,
                }),
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut got_msgs = Vec::new();
    while let Some(frame) = recv_ok.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            got_msgs.push(m);
        }
    }
    // Orderly consumer (`consume_message_orderly = true`) delivers 1 message at a time until Ack!
    assert_eq!(got_msgs.len(), 1);
    assert_eq!(
        got_msgs[0]
            .system_properties
            .as_ref()
            .unwrap()
            .body_digest
            .as_ref()
            .unwrap()
            .checksum,
        "00000000"
    );

    //    d) AckMessage: multi-entry partial failure (1 valid + 1 invalid -> MultipleResults)
    //       and single invalid entry -> InvalidReceiptHandle.
    let valid_handle = got_msgs[0]
        .system_properties
        .as_ref()
        .unwrap()
        .receipt_handle
        .clone()
        .unwrap();
    let valid_id = got_msgs[0]
        .system_properties
        .as_ref()
        .unwrap()
        .message_id
        .clone();
    let grp_res = Resource {
        resource_namespace: String::new(),
        name: "cg-orderly".into(),
    };
    let ack_multi = client
        .ack_message(with_client_id(
            AckMessageRequest {
                group: Some(grp_res.clone()),
                topic: Some(topic_res.clone()),
                entries: vec![
                    AckMessageEntry {
                        message_id: valid_id,
                        receipt_handle: valid_handle,
                    },
                    AckMessageEntry {
                        message_id: "bad-id".into(),
                        receipt_handle: "invalid-handle".into(),
                    },
                ],
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack_multi.status.unwrap().code, Code::MultipleResults as i32);

    // After acking msg 0, 2nd ReceiveMessage delivers msg 1 (corrupt ZLIB -> Encoding::Identity fallback).
    let mut recv_ok2 = client
        .receive_message(with_client_id(
            ReceiveMessageRequest {
                group: Some(grp_res.clone()),
                message_queue: Some(MessageQueue {
                    topic: Some(topic_res.clone()),
                    id: 0,
                    ..Default::default()
                }),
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
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut got_msgs2 = Vec::new();
    while let Some(frame) = recv_ok2.next().await {
        if let Some(receive_message_response::Content::Message(m)) = frame.unwrap().content {
            got_msgs2.push(m);
        }
    }
    assert_eq!(got_msgs2.len(), 1);
    assert_eq!(
        got_msgs2[0].system_properties.as_ref().unwrap().body_encoding,
        Encoding::Identity as i32
    );
    assert_eq!(got_msgs2[0].body, b"not-valid-zlib-bytes");

    let ack_single_bad = client
        .ack_message(with_client_id(
            AckMessageRequest {
                group: Some(grp_res.clone()),
                topic: Some(topic_res.clone()),
                entries: vec![AckMessageEntry {
                    message_id: "bad-id".into(),
                    receipt_handle: "invalid-handle".into(),
                }],
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        ack_single_bad.status.unwrap().code,
        Code::InvalidReceiptHandle as i32
    );

    // 6. ForwardMessageToDeadLetterQueue, ChangeInvisibleDuration, and EndTransaction error/rollback/unknown paths.
    let fwd_err = client
        .forward_message_to_dead_letter_queue(with_client_id(
            ForwardMessageToDeadLetterQueueRequest {
                group: Some(grp_res.clone()),
                topic: Some(topic_res.clone()),
                receipt_handle: "bad-handle".into(),
                message_id: "m1".into(),
                delivery_attempt: 1,
                max_delivery_attempts: 1,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        fwd_err.status.unwrap().code,
        Code::InvalidReceiptHandle as i32
    );

    let chg_err = client
        .change_invisible_duration(with_client_id(
            ChangeInvisibleDurationRequest {
                group: Some(grp_res.clone()),
                topic: Some(topic_res.clone()),
                receipt_handle: "bad-handle".into(),
                invisible_duration: Some(ProtoDuration {
                    seconds: 5,
                    nanos: 0,
                }),
                message_id: "m1".into(),
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        chg_err.status.unwrap().code,
        Code::InvalidReceiptHandle as i32
    );

    // Send half tx -> Unknown resolution -> Rollback resolution -> missing tx error.
    let half_resp = client
        .send_message(with_client_id(
            SendMessageRequest {
                messages: vec![Message {
                    topic: Some(topic_res.clone()),
                    user_properties: HashMap::new(),
                    system_properties: Some(SystemProperties {
                        message_type: MessageType::Transaction as i32,
                        queue_id: 1,
                        ..Default::default()
                    }),
                    body: b"tx-rb-grpc".to_vec(),
                }],
            },
            "tx-p1",
        ))
        .await
        .unwrap()
        .into_inner();
    let tx_entry = &half_resp.entries[0];

    let end_unk = client
        .end_transaction(with_client_id(
            EndTransactionRequest {
                topic: Some(topic_res.clone()),
                message_id: tx_entry.message_id.clone(),
                transaction_id: tx_entry.transaction_id.clone(),
                resolution: TransactionResolution::Unspecified as i32,
                source: TransactionSource::SourceClient as i32,
                trace_context: String::new(),
            },
            "tx-p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(end_unk.status.unwrap().code, Code::Ok as i32);

    let end_rb = client
        .end_transaction(with_client_id(
            EndTransactionRequest {
                topic: Some(topic_res.clone()),
                message_id: tx_entry.message_id.clone(),
                transaction_id: tx_entry.transaction_id.clone(),
                resolution: TransactionResolution::Rollback as i32,
                source: TransactionSource::SourceClient as i32,
                trace_context: String::new(),
            },
            "tx-p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(end_rb.status.unwrap().code, Code::Ok as i32);

    let end_miss = client
        .end_transaction(with_client_id(
            EndTransactionRequest {
                topic: Some(topic_res),
                message_id: "no-msg".into(),
                transaction_id: "no-tx".into(),
                resolution: TransactionResolution::Commit as i32,
                source: TransactionSource::SourceClient as i32,
                trace_context: String::new(),
            },
            "tx-p1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(end_miss.status.unwrap().code, Code::MessageNotFound as i32);

    let _ = shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_acl_all_rpcs_and_telemetry_subscription_tx_check() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![
        rustmq_config::RocketMqAclAccountConfig {
            access_key: "admin-ak".into(),
            secret_key: "admin-sk".into(),
            admin: true,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        },
        rustmq_config::RocketMqAclAccountConfig {
            access_key: "user-ak".into(),
            secret_key: "user-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("t-allowed".into(), "PUB|SUB".into())]),
            group_perms: BTreeMap::from([("cg-allowed".into(), "SUB".into())]),
        },
    ];
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker.set_transaction_timing(Duration::from_millis(60), Duration::from_millis(25));
    broker
        .upsert_topic(TopicConfig::new("t-allowed", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("t-denied", 1, 1))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: "127.0.0.1:10911".into(),
        grpc_addr: addr.to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy(listener, Arc::clone(&broker), shutdown_rx));
    let mut client = MessagingServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let t_allowed = Resource {
        resource_namespace: String::new(),
        name: "t-allowed".into(),
    };
    let t_denied = Resource {
        resource_namespace: String::new(),
        name: "t-denied".into(),
    };
    let cg_allowed = Resource {
        resource_namespace: String::new(),
        name: "cg-allowed".into(),
    };
    let cg_denied = Resource {
        resource_namespace: String::new(),
        name: "cg-denied".into(),
    };

    // 1. QueryRoute ACL: missing header, malformed auth header, missing x-mq-date-time, denied, allowed.
    let qr_no_auth = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(t_allowed.clone()),
                endpoints: None,
            },
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_no_auth.status.unwrap().code, Code::Unauthorized as i32);

    let mut qr_bad_hdr = with_client_id(
        QueryRouteRequest {
            topic: Some(t_allowed.clone()),
            endpoints: None,
        },
        "c1",
    );
    qr_bad_hdr
        .metadata_mut()
        .insert("authorization", "MalformedHeader".parse().unwrap());
    assert_eq!(
        client
            .query_route(qr_bad_hdr)
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Unauthorized as i32
    );

    let dt = format_grpc_v2_utc_now();
    let auth = compute_grpc_v2_authorization("user-ak", "user-sk", &dt);
    let mut qr_no_dt = with_client_id(
        QueryRouteRequest {
            topic: Some(t_allowed.clone()),
            endpoints: None,
        },
        "c1",
    );
    qr_no_dt
        .metadata_mut()
        .insert("authorization", auth.parse().unwrap());
    assert_eq!(
        client
            .query_route(qr_no_dt)
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Unauthorized as i32
    );

    let qr_denied = client
        .query_route(signed_req(
            QueryRouteRequest {
                topic: Some(t_denied.clone()),
                endpoints: None,
            },
            "user-ak",
            "user-sk",
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_denied.status.unwrap().code, Code::Forbidden as i32);

    let qr_ok = client
        .query_route(signed_req(
            QueryRouteRequest {
                topic: Some(t_allowed.clone()),
                endpoints: None,
            },
            "user-ak",
            "user-sk",
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(qr_ok.status.unwrap().code, Code::Ok as i32);

    // 2. ACL rejections on Heartbeat, empty SendMessage, QueryAssignment, ReceiveMessage,
    //    AckMessage, ForwardMessageToDeadLetterQueue, EndTransaction, ChangeInvisibleDuration, NotifyClientTermination.
    assert_eq!(
        client
            .heartbeat(signed_req(
                HeartbeatRequest {
                    group: Some(cg_denied.clone()),
                    client_type: ClientType::SimpleConsumer as i32,
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );

    assert_eq!(
        client
            .send_message(with_client_id(
                SendMessageRequest {
                    messages: Vec::new(),
                },
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Unauthorized as i32
    );

    assert_eq!(
        client
            .query_assignment(signed_req(
                QueryAssignmentRequest {
                    topic: Some(t_denied.clone()),
                    group: Some(cg_allowed.clone()),
                    endpoints: None,
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );

    let mut recv_denied = client
        .receive_message(signed_req(
            ReceiveMessageRequest {
                group: Some(cg_denied.clone()),
                message_queue: Some(MessageQueue {
                    topic: Some(t_allowed.clone()),
                    id: 0,
                    ..Default::default()
                }),
                filter_expression: None,
                batch_size: 1,
                invisible_duration: None,
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "user-ak",
            "user-sk",
            "c1",
        ))
        .await
        .unwrap()
        .into_inner();
    match recv_denied.next().await.unwrap().unwrap().content {
        Some(receive_message_response::Content::Status(st)) => {
            assert_eq!(st.code, Code::Forbidden as i32);
        }
        other => panic!("expected Forbidden status, got {other:?}"),
    }

    assert_eq!(
        client
            .ack_message(signed_req(
                AckMessageRequest {
                    group: Some(cg_denied.clone()),
                    topic: Some(t_allowed.clone()),
                    entries: Vec::new(),
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );

    assert_eq!(
        client
            .forward_message_to_dead_letter_queue(signed_req(
                ForwardMessageToDeadLetterQueueRequest {
                    group: Some(cg_denied.clone()),
                    topic: Some(t_allowed.clone()),
                    receipt_handle: "h".into(),
                    message_id: "m".into(),
                    delivery_attempt: 1,
                    max_delivery_attempts: 1,
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );

    assert_eq!(
        client
            .end_transaction(signed_req(
                EndTransactionRequest {
                    topic: Some(t_denied.clone()),
                    message_id: "m".into(),
                    transaction_id: "tx".into(),
                    resolution: TransactionResolution::Commit as i32,
                    source: TransactionSource::SourceClient as i32,
                    trace_context: String::new(),
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );

    assert_eq!(
        client
            .change_invisible_duration(signed_req(
                ChangeInvisibleDurationRequest {
                    group: Some(cg_denied.clone()),
                    topic: Some(t_allowed.clone()),
                    receipt_handle: "h".into(),
                    invisible_duration: None,
                    message_id: "m".into(),
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );

    // NotifyClientTermination ACL variants: missing auth, bad sig, neither PUB nor SUB, admin wildcard.
    assert_eq!(
        client
            .notify_client_termination(with_client_id(
                NotifyClientTerminationRequest {
                    group: Some(cg_allowed.clone()),
                },
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Unauthorized as i32
    );
    assert_eq!(
        client
            .notify_client_termination(signed_req(
                NotifyClientTerminationRequest {
                    group: Some(cg_allowed.clone()),
                },
                "user-ak",
                "wrong-secret",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Unauthorized as i32
    );
    assert_eq!(
        client
            .notify_client_termination(signed_req(
                NotifyClientTerminationRequest {
                    group: Some(cg_denied.clone()),
                },
                "user-ak",
                "user-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Forbidden as i32
    );
    assert_eq!(
        client
            .notify_client_termination(signed_req(
                NotifyClientTerminationRequest { group: None },
                "admin-ak",
                "admin-sk",
                "c1",
            ))
            .await
            .unwrap()
            .into_inner()
            .status
            .unwrap()
            .code,
        Code::Ok as i32
    );

    // 3. Telemetry with ACL: wrong secret fails; valid user exercises Publishing (allowed + denied + duplicate),
    //    Subscription (fifo allowed + denied + default batch/long_polling), VerifyMessageResult, ThreadStackTrace,
    //    None command, authenticated orphaned tx check delivery, mid-session ACL revocation, and fifo_groups cleanup.
    let (_bad_tx, bad_rx) = mpsc::channel::<TelemetryCommand>(1);
    assert!(
        client
            .telemetry(signed_req(
                ReceiverStream::new(bad_rx),
                "user-ak",
                "wrong-secret",
                "tele-bad",
            ))
            .await
            .is_err()
    );

    let (tele_tx, tele_rx) = mpsc::channel::<TelemetryCommand>(16);
    let mut tele_stream = client
        .telemetry(signed_req(
            ReceiverStream::new(tele_rx),
            "user-ak",
            "user-sk",
            "tele-user",
        ))
        .await
        .unwrap()
        .into_inner();

    // Send Publishing Settings with duplicate allowed topic, denied topic, and pre-set backoff/timeout.
    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: Some(telemetry_command::Command::Settings(Settings {
                client_type: Some(ClientType::Producer as i32),
                backoff_policy: Some(RetryPolicy {
                    max_attempts: 3,
                    strategy: Some(retry_policy::Strategy::ExponentialBackoff(
                        ExponentialBackoff {
                            initial: Some(ProtoDuration {
                                seconds: 1,
                                nanos: 0,
                            }),
                            max: Some(ProtoDuration {
                                seconds: 5,
                                nanos: 0,
                            }),
                            multiplier: 1.5,
                        },
                    )),
                }),
                request_timeout: Some(ProtoDuration {
                    seconds: 2,
                    nanos: 0,
                }),
                pub_sub: Some(settings::PubSub::Publishing(Publishing {
                    topics: vec![t_allowed.clone(), t_allowed.clone(), t_denied.clone()],
                    max_body_size: 1024,
                    validate_message_type: false,
                })),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let pub_reply = tokio::time::timeout(Duration::from_secs(2), tele_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(pub_reply.status.unwrap().code, Code::Ok as i32);

    // Send Subscription Settings with fifo=Some(true) for allowed group and denied group (default batch/timeout).
    for grp in [cg_allowed.clone(), cg_denied.clone()] {
        tele_tx
            .send(TelemetryCommand {
                status: None,
                command: Some(telemetry_command::Command::Settings(Settings {
                    client_type: Some(ClientType::PushConsumer as i32),
                    pub_sub: Some(settings::PubSub::Subscription(Subscription {
                        group: Some(grp),
                        subscriptions: Vec::new(),
                        fifo: Some(true),
                        receive_batch_size: None,
                        long_polling_timeout: None,
                    })),
                    ..Default::default()
                })),
            })
            .await
            .unwrap();
        let sub_reply = tokio::time::timeout(Duration::from_secs(2), tele_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match sub_reply.command {
            Some(telemetry_command::Command::Settings(s)) => match s.pub_sub {
                Some(settings::PubSub::Subscription(sc)) => {
                    assert_eq!(sc.receive_batch_size, Some(32));
                    assert!(sc.long_polling_timeout.is_some());
                }
                other => panic!("expected Subscription settings, got {other:?}"),
            },
            other => panic!("expected Settings reply, got {other:?}"),
        }
    }

    // Exercise VerifyMessageResult, ThreadStackTrace, and None command arms.
    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: Some(telemetry_command::Command::VerifyMessageResult(
                VerifyMessageResult {
                    nonce: "n1".into(),
                },
            )),
        })
        .await
        .unwrap();
    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: Some(telemetry_command::Command::ThreadStackTrace(
                ThreadStackTrace {
                    nonce: "n2".into(),
                    thread_stack_trace: Some("stack".into()),
                    status: None,
                },
            )),
        })
        .await
        .unwrap();
    tele_tx
        .send(TelemetryCommand {
            status: None,
            command: None,
        })
        .await
        .unwrap();

    // ReceiveMessage on cg-allowed hits `self.fifo_groups.get(qualified_group)`!
    let mut fifo_recv = client
        .receive_message(signed_req(
            ReceiveMessageRequest {
                group: Some(cg_allowed.clone()),
                message_queue: Some(MessageQueue {
                    topic: Some(t_allowed.clone()),
                    id: 0,
                    ..Default::default()
                }),
                filter_expression: None,
                batch_size: 2,
                invisible_duration: None,
                auto_renew: false,
                long_polling_timeout: None,
                attempt_id: None,
            },
            "user-ak",
            "user-sk",
            "tele-user",
        ))
        .await
        .unwrap()
        .into_inner();
    let _ = fifo_recv.next().await;

    // Seed half-tx on t-allowed -> authenticated Telemetry stream receives RecoverOrphanedTransactionCommand!
    broker
        .put_message(PutMessageRequest {
            producer_group: "t-allowed".into(),
            topic: "t-allowed".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: "127.0.0.1:9999".parse().unwrap(),
            reconsume_times: 0,
            body: bytes::Bytes::from_static(b"acl-orphan-tx"),
            properties: BTreeMap::from([(
                PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS.into(),
                "0".into(),
            )]),
        })
        .await
        .unwrap();

    let tx_check = tokio::time::timeout(Duration::from_secs(2), tele_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        tx_check.command,
        Some(telemetry_command::Command::RecoverOrphanedTransactionCommand(_))
    ));

    // Revoke user-ak PUB permission mid-stream -> subsequent check on t-allowed is skipped!
    broker
        .upsert_acl_account(AclCredential {
            access_key: "user-ak".into(),
            secret_key: "user-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("t-allowed".into(), "DENY".into())]),
            group_perms: BTreeMap::from([("cg-allowed".into(), "SUB".into())]),
        })
        .unwrap();
    // Drain any already-buffered check and verify revoked stream stops receiving checks.
    tokio::time::sleep(Duration::from_millis(80)).await;
    while tokio::time::timeout(Duration::from_millis(10), tele_stream.next())
        .await
        .is_ok()
    {}
    assert!(
        tokio::time::timeout(Duration::from_millis(150), tele_stream.next())
            .await
            .is_err()
    );

    // Close telemetry stream so `registered_fifo_groups` cleanup runs.
    drop(tele_tx);
    while tele_stream.next().await.is_some() {}

    let _ = shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_mtls_proxy_roundtrip() {
    rustmq_common::tls::ensure_crypto_provider();
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "RustMQ gRPC Test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::from_params(&ca_params, &ca_key);

    let mut leaf_params = CertificateParams::new(vec!["localhost".into()]).unwrap();
    leaf_params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let leaf_key = KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_issuer).unwrap();

    let ca_pem = ca_cert.pem().into_bytes();
    let cert_pem = leaf_cert.pem().into_bytes();
    let key_pem = leaf_key.serialize_pem().into_bytes();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(start_grpc_proxy_tls(
        listener,
        cert_pem.clone(),
        key_pem.clone(),
        Some(ca_pem.clone()),
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let channel = Channel::from_shared(format!("https://127.0.0.1:{}", addr.port()))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&ca_pem))
                .identity(Identity::from_pem(&cert_pem, &key_pem))
                .domain_name("localhost"),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = MessagingServiceClient::new(channel);

    let route = client
        .query_route(with_client_id(
            QueryRouteRequest {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "mtls-topic".into(),
                }),
                endpoints: None,
            },
            "mtls-client",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route.status.unwrap().code, Code::Ok as i32);

    let _ = shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
