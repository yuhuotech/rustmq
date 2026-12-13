use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rustmq_common::{ByteSize, RustMqError, now_millis};
use rustmq_config::{FlushPolicy, RocketMqAclAccountConfig, RustMqConfig};
use rustmq_core_rocket::constants::{
    AUTO_CREATE_TOPIC_KEY_TOPIC, MESSAGE_TYPE_REPLY, MESSAGE_TYPE_REQUEST,
    PROPERTY_CORRELATION_ID, PROPERTY_DELAY_TIME_LEVEL, PROPERTY_INNER_MULTI_DISPATCH,
    PROPERTY_KEYS, PROPERTY_MESSAGE_REPLY_TO_CLIENT, PROPERTY_MESSAGE_TYPE, PROPERTY_SHARDING_KEY,
    PROPERTY_TAGS, PROPERTY_TIMER_DELAY_MS, PROPERTY_TIMER_DELAY_SEC, PULL_SYS_FLAG_SUSPEND,
    SCHEDULE_TOPIC, SYS_FLAG_TRANSACTION_PREPARED_TYPE, dlq_topic, retry_topic,
};
use rustmq_core_rocket::{
    ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, BatchMessageItem, BrokerError, ClientHeartbeat,
    ClusterBrokerEndpoint, ConsumerGroupHeartbeat, EndTransactionRequest, PopMessageRequest,
    PullMessageRequest, PullStatus, PutBatchRequest, PutMessageRequest, RocketMqBroker,
    RocketReplicatedCommand, SendMsgBackRequest, SubscriptionData, SubscriptionFilter,
    SubscriptionGroupConfig, TopicConfig, TransactionCommitState, compute_grpc_v2_authorization,
    compute_signature, format_grpc_v2_utc_now, parse_grpc_v2_authorization,
};
use rustmq_storage::{KvNamespace, KvStore, StorageHub};
use tempfile::tempdir;
use tokio::sync::mpsc;

fn make_cfg(data_dir: &std::path::Path) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = data_dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.storage.flush_policy = FlushPolicy::Sync;
    cfg.rabbitmq.enabled = false;
    cfg.rocketmq.enabled = true;
    cfg.rocketmq.delay_levels =
        "40ms 80ms 120ms 160ms 200ms 250ms 300ms 350ms 400ms 450ms 500ms 1s 2s 3s 4s 5s 6s 7s"
            .to_string();
    cfg.validate().unwrap();
    cfg
}

fn born_addr() -> SocketAddr {
    "127.0.0.1:46000".parse().unwrap()
}

fn put_req(topic: &str, queue_id: Option<i32>, body: &[u8]) -> PutMessageRequest {
    PutMessageRequest {
        producer_group: "pg-test".into(),
        topic: topic.into(),
        default_topic: None,
        default_topic_queue_nums: None,
        queue_id,
        sys_flag: 0,
        flag: 0,
        born_timestamp: now_millis() as i64,
        born_host: born_addr(),
        reconsume_times: 0,
        body: Bytes::copy_from_slice(body),
        properties: BTreeMap::new(),
    }
}

#[tokio::test]
async fn open_disabled_cluster_brokers_namespace_kv_and_system_topic_guards() {
    // 1. Opening RocketMqBroker when rocketmq.enabled == false must return Config error.
    {
        let dir = tempdir().unwrap();
        let mut cfg = make_cfg(dir.path());
        cfg.rocketmq.enabled = false;
        cfg.rabbitmq.enabled = true;
        cfg.validate().unwrap();
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let err = RocketMqBroker::open(&cfg, Arc::clone(&storage))
            .err()
            .expect("expected error when rocketmq.enabled is false");
        assert!(matches!(err, RustMqError::Config(_)));
        storage.shutdown().await.unwrap();
    }

    // 2. Static ACL seeding, cluster broker registration, namespace qualification, KV config, LMQ route.
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.enable_lmq = true;
    cfg.rocketmq.namespace_isolation = false;
    cfg.rocketmq.acl_accounts.push(RocketMqAclAccountConfig {
        access_key: "static-ak".into(),
        secret_key: "static-sk".into(),
        admin: true,
        default_topic_perm: "PUB|SUB".into(),
        default_group_perm: "PUB|SUB".into(),
        topic_perms: BTreeMap::new(),
        group_perms: BTreeMap::new(),
    });
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    assert!(
        broker
            .all_acl_accounts()
            .iter()
            .any(|a| a.access_key == "static-ak")
    );

    // qualify_resource respects namespace_isolation toggle.
    assert_eq!(broker.qualify_resource("ns1", "orders"), "orders");
    broker.update_broker_config(BTreeMap::from([(
        "namespaceIsolation".into(),
        "true".into(),
    )]));
    assert!(broker.namespace_isolation());
    assert_eq!(broker.qualify_resource("ns1", "orders"), "ns1%orders");

    // Cluster broker registry: empty update is ignored; external broker add/update/remove guards.
    let initial_brokers = broker.cluster_brokers();
    assert_eq!(initial_brokers.len(), 1);
    broker.update_cluster_brokers(Vec::new());
    assert_eq!(broker.cluster_brokers().len(), 1);
    // Cannot unregister the sole remaining broker.
    broker.unregister_external_broker(&initial_brokers[0].broker_name, initial_brokers[0].broker_id);
    assert_eq!(broker.cluster_brokers().len(), 1);

    // Register external broker with empty grpc_addr -> defaults to broker_addr.
    broker.register_external_broker(ClusterBrokerEndpoint {
        broker_name: "broker-ext".into(),
        broker_id: 0,
        broker_addr: "10.0.0.2:10911".into(),
        grpc_addr: String::new(),
    });
    assert_eq!(broker.cluster_brokers().len(), 2);
    assert_eq!(
        broker
            .cluster_brokers()
            .into_iter()
            .find(|b| b.broker_name == "broker-ext")
            .unwrap()
            .grpc_addr,
        "10.0.0.2:10911"
    );

    // Update existing external broker with non-empty grpc_addr, then re-register with empty grpc_addr
    // (must keep previously known grpc_addr).
    broker.register_external_broker(ClusterBrokerEndpoint {
        broker_name: "broker-ext".into(),
        broker_id: 0,
        broker_addr: "10.0.0.2:10911".into(),
        grpc_addr: "10.0.0.2:8081".into(),
    });
    broker.register_external_broker(ClusterBrokerEndpoint {
        broker_name: "broker-ext".into(),
        broker_id: 0,
        broker_addr: "10.0.0.2:10912".into(),
        grpc_addr: String::new(),
    });
    let updated_ext = broker
        .cluster_brokers()
        .into_iter()
        .find(|b| b.broker_name == "broker-ext")
        .unwrap();
    assert_eq!(updated_ext.broker_addr, "10.0.0.2:10912");
    assert_eq!(updated_ext.grpc_addr, "10.0.0.2:8081");

    broker.unregister_external_broker("broker-ext", 0);
    assert_eq!(broker.cluster_brokers().len(), 1);

    // LMQ route resolution returns virtual 1x1 topic config without polluting user topics.
    let lmq_cfg = broker.ensure_topic_for_route("%LMQ%device-42").unwrap();
    assert_eq!(lmq_cfg.read_queue_nums, 1);
    assert_eq!(lmq_cfg.write_queue_nums, 1);

    // Deleting system topics is forbidden.
    assert!(matches!(
        broker.delete_topic(AUTO_CREATE_TOPIC_KEY_TOPIC),
        Err(BrokerError::NoPermission(_))
    ));

    // Subscription groups listing is sorted.
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("cg-b"))
        .unwrap();
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("cg-a"))
        .unwrap();
    let names: Vec<String> = broker
        .all_subscription_groups()
        .into_iter()
        .map(|g| g.group_name)
        .collect();
    assert_eq!(names, vec!["cg-a", "cg-b"]);

    // KV config validation, put/get/delete, and persistence check.
    assert!(matches!(
        broker.put_kv_config("", "k", "v"),
        Err(BrokerError::InvalidArgument(_))
    ));
    assert!(matches!(
        broker.put_kv_config("ns/bad", "k", "v"),
        Err(BrokerError::InvalidArgument(_))
    ));
    broker.put_kv_config("ns1", "k1", "v1").unwrap();
    broker.put_kv_config("ns1", "k2", "v2").unwrap();
    assert_eq!(broker.get_kv_config("ns1", "k1").as_deref(), Some("v1"));
    assert!(broker.delete_kv_config("ns1", "k2").unwrap());
    assert!(!broker.delete_kv_config("ns1", "k2").unwrap());
    assert!(broker.get_kv_config("ns1", "k2").is_none());

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn acl_remoting_and_grpc_authorization_and_dynamic_broker_config() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = false;
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // When ACL is disabled, all Remoting & gRPC authorization helpers pass open.
    let empty_ext = BTreeMap::new();
    broker
        .authorize_acl(&empty_ext, b"", Some("t1"), Some("g1"), true, true)
        .unwrap();
    broker.authorize_acl_route(&empty_ext, b"", "t1").unwrap();
    broker.authorize_acl_admin(&empty_ext, b"").unwrap();
    broker
        .authorize_grpc_acl("", "", "", Some("t1"), Some("g1"), true, true)
        .unwrap();
    broker
        .authorize_grpc_session_acl("", "", "", Some("t1"), Some("g1"), true, true)
        .unwrap();
    broker
        .authorize_grpc_route_acl("", "", "", "t1")
        .unwrap();

    // Exercise every dynamic broker config key (both invalid ignored values and valid updates).
    broker.update_broker_config(BTreeMap::from([
        ("autoCreateTopicEnable".into(), "not-bool".into()),
        ("autoCreateSubscriptionGroup".into(), "not-bool".into()),
        ("aclEnable".into(), "not-bool".into()),
        ("enableLmq".into(), "not-bool".into()),
        ("namespaceIsolation".into(), "not-bool".into()),
        ("fileReservedTime".into(), "0".into()),
        ("messageDelayLevel".into(), "   ".into()),
    ]));
    broker.update_broker_config(BTreeMap::from([(
        "messageDelayLevel".into(),
        "invalid-unit".into(),
    )]));
    assert!(!broker.acl_enabled());

    broker.update_broker_config(BTreeMap::from([
        ("autoCreateTopicEnable".into(), "true".into()),
        ("autoCreateSubscriptionGroup".into(), "true".into()),
        ("aclEnable".into(), "true".into()),
        ("enableLmq".into(), "false".into()),
        ("namespaceIsolation".into(), "true".into()),
        ("fileReservedTime".into(), "24".into()),
        ("messageDelayLevel".into(), "20ms 40ms 60ms".into()),
        ("customProp".into(), "customVal".into()),
    ]));
    assert!(broker.acl_enabled());
    assert!(!broker.enable_lmq());
    assert!(broker.namespace_isolation());
    assert_eq!(broker.get_topic(SCHEDULE_TOPIC).unwrap().read_queue_nums, 3);
    let props = broker.get_broker_config_properties();
    assert_eq!(props.get("fileReservedTime").map(String::as_str), Some("24"));
    assert_eq!(
        props.get("messageDelayLevel").map(String::as_str),
        Some("20ms 40ms 60ms")
    );
    assert_eq!(props.get("customProp").map(String::as_str), Some("customVal"));

    // ACL account validation errors.
    assert!(matches!(
        broker.upsert_acl_account(AclCredential {
            access_key: " ".into(),
            secret_key: "sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        }),
        Err(BrokerError::InvalidArgument(_))
    ));
    assert!(matches!(
        broker.delete_acl_account(" "),
        Err(BrokerError::InvalidArgument(_))
    ));

    // Seed admin and non-admin credentials.
    broker
        .upsert_acl_account(AclCredential {
            access_key: "admin-ak".into(),
            secret_key: "admin-sk".into(),
            admin: true,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        })
        .unwrap();
    broker
        .upsert_acl_account(AclCredential {
            access_key: "user-ak".into(),
            secret_key: "user-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([
                ("pub-t".into(), "PUB".into()),
                ("sub-t".into(), "SUB".into()),
            ]),
            group_perms: BTreeMap::from([("g-ok".into(), "SUB".into())]),
        })
        .unwrap();

    // Helper to sign Remoting ext_fields.
    let sign_ext = |ak: &str, sk: &str| {
        let mut ext = BTreeMap::new();
        ext.insert(ACL_ACCESS_KEY.into(), ak.into());
        ext.insert("topic".into(), "pub-t".into());
        let sig = compute_signature(sk, &ext, b"");
        ext.insert(ACL_SIGNATURE.into(), sig);
        ext
    };

    let admin_ext = sign_ext("admin-ak", "admin-sk");
    let user_ext = sign_ext("user-ak", "user-sk");

    assert_eq!(
        broker.authenticate_acl_cred(&user_ext, b"").unwrap().access_key,
        "user-ak"
    );
    // Remoting route ACL: admin allowed anywhere; TBW102 allowed when auto_create_topic is true;
    // PUB-only and SUB-only topics allowed; DENY topic rejected.
    broker.authorize_acl_route(&admin_ext, b"", "denied-t").unwrap();
    broker
        .authorize_acl_route(&user_ext, b"", AUTO_CREATE_TOPIC_KEY_TOPIC)
        .unwrap();
    broker.authorize_acl_route(&user_ext, b"", "pub-t").unwrap();
    broker.authorize_acl_route(&user_ext, b"", "sub-t").unwrap();
    assert!(matches!(
        broker.authorize_acl_route(&user_ext, b"", "denied-t"),
        Err(BrokerError::NoPermission(_))
    ));
    broker.authorize_acl_admin(&admin_ext, b"").unwrap();
    assert!(matches!(
        broker.authorize_acl_admin(&user_ext, b""),
        Err(BrokerError::NoPermission(_))
    ));

    // gRPC ACL: authenticate, route, and session verification (including old timestamp & key rotation).
    let now_dt = format_grpc_v2_utc_now();
    let user_hdr = compute_grpc_v2_authorization("user-ak", "user-sk", &now_dt);
    let (_, user_sig) = parse_grpc_v2_authorization(&user_hdr).unwrap();

    assert!(matches!(
        broker.authenticate_grpc_acl_cred("", &now_dt, &user_sig),
        Err(BrokerError::AuthFailed(_))
    ));
    assert!(matches!(
        broker.authenticate_grpc_acl_cred("ghost-ak", &now_dt, &user_sig),
        Err(BrokerError::AuthFailed(_))
    ));
    assert_eq!(
        broker
            .authenticate_grpc_acl_cred("user-ak", &now_dt, &user_sig)
            .unwrap()
            .access_key,
        "user-ak"
    );
    broker
        .authorize_grpc_acl("user-ak", &now_dt, &user_sig, Some("pub-t"), None, true, false)
        .unwrap();
    broker
        .authorize_grpc_route_acl("user-ak", &now_dt, &user_sig, "pub-t")
        .unwrap();
    broker
        .authorize_grpc_route_acl("user-ak", &now_dt, &user_sig, "sub-t")
        .unwrap();
    assert!(matches!(
        broker.authorize_grpc_route_acl("user-ak", &now_dt, &user_sig, "denied-t"),
        Err(BrokerError::NoPermission(_))
    ));

    // Long-lived Telemetry session check allows older handshake timestamps while still validating live secret/perms.
    let old_dt = "20200101T000000Z";
    let old_hdr = compute_grpc_v2_authorization("user-ak", "user-sk", old_dt);
    let (_, old_sig) = parse_grpc_v2_authorization(&old_hdr).unwrap();
    assert!(matches!(
        broker.authorize_grpc_session_acl("", old_dt, &old_sig, Some("sub-t"), None, false, true),
        Err(BrokerError::AuthFailed(_))
    ));
    assert!(matches!(
        broker.authorize_grpc_session_acl(
            "ghost-ak",
            old_dt,
            &old_sig,
            Some("sub-t"),
            None,
            false,
            true
        ),
        Err(BrokerError::AuthFailed(_))
    ));
    broker
        .authorize_grpc_session_acl("user-ak", old_dt, &old_sig, Some("sub-t"), Some("g-ok"), false, true)
        .unwrap();
    assert!(matches!(
        broker.authorize_grpc_session_acl("user-ak", old_dt, &old_sig, Some("denied-t"), None, false, true),
        Err(BrokerError::NoPermission(_))
    ));

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn batch_lmq_reply_push_sync_hook_wipe_perm_and_delay_sec_paths() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.enable_lmq = true;
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Metadata replication hook returning Err logs warning without failing broker operation.
    broker.set_meta_replication_hook(Some(Arc::new(|_cmd| {
        Err(RustMqError::Protocol("simulated meta hook err".into()))
    })));
    broker.upsert_topic(TopicConfig::new("batch-t", 2, 2)).unwrap();
    broker.set_meta_replication_hook(None);

    // apply_replicated_command error conversions (broker_err_to_common).
    assert!(matches!(
        broker
            .apply_replicated_command(RocketReplicatedCommand::UpsertTopic(TopicConfig::new(
                "", 1, 1
            )))
            .await,
        Err(RustMqError::Protocol(_))
    ));
    assert!(matches!(
        broker
            .apply_replicated_command(RocketReplicatedCommand::DeleteTopic {
                topic: AUTO_CREATE_TOPIC_KEY_TOPIC.into(),
            })
            .await,
        Err(RustMqError::Protocol(_))
    ));
    assert!(matches!(
        broker
            .apply_replicated_command(RocketReplicatedCommand::ReplicateBatch {
                topic: "corrupt.batch".into(),
                queue_id: 0,
                wire_messages: vec![vec![0xDE, 0xAD]],
            })
            .await,
        Err(RustMqError::Io(_))
    ));
    assert!(matches!(
        broker
            .apply_replicated_command(RocketReplicatedCommand::ReplicateMessage {
                topic: "corrupt.msg".into(),
                queue_id: 0,
                wire_bytes: vec![0xDE, 0xAD],
            })
            .await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // put_batch_messages validation errors: system_busy & empty items.
    broker.set_system_busy(true);
    assert!(matches!(
        broker
            .put_batch_messages(PutBatchRequest {
                producer_group: "pg".into(),
                topic: "batch-t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                born_timestamp: 0,
                born_host: born_addr(),
                items: vec![BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"x"),
                    properties: BTreeMap::new(),
                }],
            })
            .await,
        Err(BrokerError::SystemBusy(_))
    ));
    broker.set_system_busy(false);

    assert!(matches!(
        broker
            .put_batch_messages(PutBatchRequest {
                producer_group: "pg".into(),
                topic: "batch-t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                born_timestamp: 0,
                born_host: born_addr(),
                items: Vec::new(),
            })
            .await,
        Err(BrokerError::InvalidArgument(_))
    ));

    // Register a closed push channel + a live push channel for Request-Reply delivery.
    let (dead_tx, dead_rx) = mpsc::unbounded_channel();
    drop(dead_rx);
    let _dead_id = broker.register_client_push_channel("client-rr".into(), dead_tx);
    let (live_tx, mut live_rx) = mpsc::unbounded_channel();
    let live_id = broker.register_client_push_channel("client-rr".into(), live_tx);

    // Sync replication hook records atomic batch commit count and total replicated messages.
    let replicated_calls = Arc::new(AtomicUsize::new(0));
    let replicated_msgs = Arc::new(AtomicUsize::new(0));
    let calls_clone = Arc::clone(&replicated_calls);
    let msgs_clone = Arc::clone(&replicated_msgs);
    broker.set_sync_data_commit_hook(Some(Arc::new(move |cmd| {
        let c = Arc::clone(&calls_clone);
        let m = Arc::clone(&msgs_clone);
        let n = match &cmd {
            RocketReplicatedCommand::ReplicateBatch { wire_messages, .. } => wire_messages.len(),
            _ => 1,
        };
        Box::pin(async move {
            c.fetch_add(1, Ordering::SeqCst);
            m.fetch_add(n, Ordering::SeqCst);
            Ok(())
        })
    })));

    // Item 0: empty body, LMQ fanout with valid + duplicate + invalid + non-LMQ targets, missing CORRELATION_ID (no push).
    let mut p0 = BTreeMap::new();
    p0.insert(PROPERTY_KEYS.into(), "bk-1 bk-1".into());
    p0.insert(
        PROPERTY_INNER_MULTI_DISPATCH.into(),
        "%LMQ%b1,%LMQ%b1,not-lmq,%LMQ%../bad,batch-t".into(),
    );
    p0.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "client-rr".into());

    // Item 1: outbound Request message (MSG_TYPE=Req) must NOT push back to sender.
    let mut p1 = BTreeMap::new();
    p1.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "client-rr".into());
    p1.insert(PROPERTY_CORRELATION_ID.into(), "corr-req".into());
    p1.insert(PROPERTY_MESSAGE_TYPE.into(), MESSAGE_TYPE_REQUEST.into());

    // Item 2: genuine Reply message -> pushed immediately to live_rx.
    let mut p2 = BTreeMap::new();
    p2.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "client-rr".into());
    p2.insert(PROPERTY_CORRELATION_ID.into(), "corr-reply".into());
    p2.insert(PROPERTY_MESSAGE_TYPE.into(), MESSAGE_TYPE_REPLY.into());

    let batch_res = broker
        .put_batch_messages(PutBatchRequest {
            producer_group: "pg-batch".into(),
            topic: "batch-t".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: None, // round-robin queue pick
            sys_flag: 0,
            born_timestamp: 0, // falls back to store_timestamp
            born_host: born_addr(),
            items: vec![
                BatchMessageItem {
                    flag: 0,
                    body: Bytes::new(),
                    properties: p0,
                },
                BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"req-msg"),
                    properties: p1,
                },
                BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"reply-msg"),
                    properties: p2,
                },
            ],
        })
        .await
        .unwrap();
    assert_eq!(batch_res.len(), 3);
    assert_eq!(replicated_calls.load(Ordering::SeqCst), 1);
    assert_eq!(replicated_msgs.load(Ordering::SeqCst), 3);
    assert_eq!(broker.get_max_offset("%LMQ%b1", 0), 1);

    let pushed = live_rx.try_recv().expect("reply message should be pushed");
    assert_eq!(pushed.body, Bytes::from_static(b"reply-msg"));
    assert!(live_rx.try_recv().is_err());

    // Unregistering last live push channel removes map entry cleanly.
    broker.unregister_client_push_channel("client-rr", live_id);

    // Sync hook error aborts batch write before CommitLog append.
    broker.set_sync_data_commit_hook(Some(Arc::new(|_cmd| {
        Box::pin(async { Err(RustMqError::Protocol("quorum lost".into())) })
    })));
    assert!(
        broker
            .put_batch_messages(PutBatchRequest {
                producer_group: "pg-batch".into(),
                topic: "batch-t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                born_timestamp: 0,
                born_host: born_addr(),
                items: vec![BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"aborted"),
                    properties: BTreeMap::new(),
                }],
            })
            .await
            .is_err()
    );
    broker.set_sync_data_commit_hook(None);

    // Delay properties: TIMER_DELAY_MS & TIMER_DELAY_SEC + round-robin queue_id: None.
    let mut dms_req = put_req("batch-t", None, b"delay-ms-msg");
    dms_req
        .properties
        .insert(PROPERTY_TIMER_DELAY_MS.into(), "50".into());
    broker.put_message(dms_req).await.unwrap();

    let mut dsec_req = put_req("batch-t", Some(0), b"delay-sec-msg");
    dsec_req
        .properties
        .insert(PROPERTY_TIMER_DELAY_SEC.into(), "60".into());
    broker.put_message(dsec_req).await.unwrap();

    // Disable auto_create_topic -> publishing to unknown topic returns TopicNotExist.
    broker.update_broker_config(BTreeMap::from([(
        "autoCreateTopicEnable".into(),
        "false".into(),
    )]));
    assert!(matches!(
        broker
            .put_message(put_req("no-such-topic", Some(0), b"x"))
            .await,
        Err(BrokerError::TopicNotExist(_))
    ));

    // wipe_write_perm strips PERM_WRITE from user topics; writes fail with NoPermission.
    let wiped = broker.wipe_write_perm().unwrap();
    assert!(wiped >= 1);
    assert!(matches!(
        broker.put_message(put_req("batch-t", Some(0), b"x")).await,
        Err(BrokerError::NoPermission(_))
    ));
    assert!(matches!(
        broker
            .put_batch_messages(PutBatchRequest {
                producer_group: "pg".into(),
                topic: "batch-t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                born_timestamp: 1,
                born_host: born_addr(),
                items: vec![BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"x"),
                    properties: BTreeMap::new(),
                }],
            })
            .await,
        Err(BrokerError::NoPermission(_))
    ));

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn pull_errors_offsets_multitag_timeout_and_shutdown_wakeup() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker.upsert_topic(TopicConfig::new("pull-t", 2, 2)).unwrap();

    // Invalid queue_id bounds (-1, 1024, >= max_q).
    for qid in [-1, 1024, 2] {
        assert!(matches!(
            broker
                .pull_message(PullMessageRequest {
                    consumer_group: "cg-pull".into(),
                    topic: "pull-t".into(),
                    queue_id: qid,
                    queue_offset: 0,
                    max_msg_nums: 4,
                    sys_flag: 0,
                    commit_offset: -1,
                    suspend_timeout_ms: 0,
                    filter: SubscriptionFilter::Tag("*".into()),
                })
                .await,
            Err(BrokerError::InvalidArgument(_))
        ));
    }

    // Long-poll on nonexistent topic returns immediately without leaking a notifier.
    let ghost = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "ghost-topic".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 4,
            sys_flag: PULL_SYS_FLAG_SUSPEND,
            commit_offset: -1,
            suspend_timeout_ms: 500,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(ghost.status, PullStatus::NoNewMsg);

    // Long-poll on existing empty topic times out cleanly after suspend_timeout_ms.
    let timed_out = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "pull-t".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 4,
            sys_flag: PULL_SYS_FLAG_SUSPEND,
            commit_offset: -1,
            suspend_timeout_ms: 35,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(timed_out.status, PullStatus::NoNewMsg);

    // Publish TagA, TagB, TagC into queue 0.
    for tag in ["TagA", "TagB", "TagC"] {
        let mut r = put_req("pull-t", Some(0), tag.as_bytes());
        r.properties.insert(PROPERTY_TAGS.into(), tag.into());
        broker.put_message(r).await.unwrap();
    }

    // Offset < min_offset (-1) and > max_offset (99) return OffsetIllegal.
    let low = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "pull-t".into(),
            queue_id: 0,
            queue_offset: -1,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(low.status, PullStatus::OffsetIllegal);
    assert_eq!(low.next_begin_offset, 0);

    let high = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "pull-t".into(),
            queue_id: 0,
            queue_offset: 99,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(high.status, PullStatus::OffsetIllegal);
    assert_eq!(high.next_begin_offset, 3);

    // Single non-matching tag hits fast_tag_hash_might_match skip & returns NoMatchedMsg.
    let no_match = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "pull-t".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("NoSuchTag".into()),
        })
        .await
        .unwrap();
    assert_eq!(no_match.status, PullStatus::NoMatchedMsg);
    assert_eq!(no_match.next_begin_offset, 3);

    // Multi-tag filter matches TagA and TagC only.
    let multi = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "pull-t".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 10,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("TagA || TagC".into()),
        })
        .await
        .unwrap();
    assert_eq!(multi.status, PullStatus::Found);
    assert_eq!(multi.messages.len(), 2);

    // Long-poll interrupted by broker.shutdown() exits cleanly, and subsequent suspended pull sees shutdown.
    let broker_clone = Arc::clone(&broker);
    let waiter = tokio::spawn(async move {
        broker_clone
            .pull_message(PullMessageRequest {
                consumer_group: "cg-pull".into(),
                topic: "pull-t".into(),
                queue_id: 0,
                queue_offset: 3,
                max_msg_nums: 4,
                sys_flag: PULL_SYS_FLAG_SUSPEND,
                commit_offset: -1,
                suspend_timeout_ms: 5_000,
                filter: SubscriptionFilter::Tag("*".into()),
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    broker.shutdown().await.unwrap();
    let res = waiter.await.unwrap();
    assert_eq!(res.status, PullStatus::NoNewMsg);

    // Calling suspended pull after shutdown returns immediately via shutdown borrow check.
    let after_sd = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-pull".into(),
            topic: "pull-t".into(),
            queue_id: 0,
            queue_offset: 3,
            max_msg_nums: 4,
            sys_flag: PULL_SYS_FLAG_SUSPEND,
            commit_offset: -1,
            suspend_timeout_ms: 1_000,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(after_sd.status, PullStatus::NoNewMsg);

    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn pop_edge_cases_fifo_rotation_revive_to_dlq_and_send_msg_back() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.enable_lmq = true;
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker.upsert_topic(TopicConfig::new("pop-t", 2, 2)).unwrap();

    // Disabled consume_enable group must fail pop_message with NoPermission.
    let mut disabled_sg = SubscriptionGroupConfig::default_for_group("cg-disabled");
    disabled_sg.consume_enable = false;
    broker.upsert_subscription_group(disabled_sg).unwrap();
    assert!(matches!(
        broker
            .pop_message(PopMessageRequest {
                consumer_group: "cg-disabled".into(),
                topic: "pop-t".into(),
                queue_id: 0,
                max_msg_nums: 4,
                invisible_time_ms: 5_000,
                poll_time_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
                order: false,
            })
            .await,
        Err(BrokerError::NoPermission(_))
    ));

    // Invalid queue_id bounds (-2, 1024, >= max_q).
    for qid in [-2, 1024, 2] {
        assert!(matches!(
            broker
                .pop_message(PopMessageRequest {
                    consumer_group: "cg-pop".into(),
                    topic: "pop-t".into(),
                    queue_id: qid,
                    max_msg_nums: 4,
                    invisible_time_ms: 5_000,
                    poll_time_ms: 0,
                    filter: SubscriptionFilter::Tag("*".into()),
                    order: false,
                })
                .await,
            Err(BrokerError::InvalidArgument(_))
        ));
    }

    // Pop on nonexistent topic with poll_time_ms = 0 and poll_time_ms = 40 (hits None notifier timeout).
    let empty0 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-pop".into(),
            topic: "no-such-pop-topic".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert!(empty0.items.is_empty());

    let empty_poll = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-pop".into(),
            topic: "no-such-pop-topic".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 40,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert!(empty_poll.items.is_empty());

    // Multi-queue pop (queue_id = -1) where 1st queue fills max_msg_nums=1 and 2nd queue adds rest_num.
    broker.put_message(put_req("pop-t", Some(0), b"q0-m0")).await.unwrap();
    broker.put_message(put_req("pop-t", Some(1), b"q1-m0")).await.unwrap();
    let multi_q_pop = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-multiq".into(),
            topic: "pop-t".into(),
            queue_id: -1,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(multi_q_pop.items.len(), 1);
    assert_eq!(multi_q_pop.rest_num, 1);

    // Pop inherits pre-existing committed consumer offset when no pop_offset exists yet.
    broker.put_message(put_req("pop-t", Some(0), b"q0-m1")).await.unwrap();
    broker
        .update_consumer_offset("cg-preoff", "pop-t", 0, 1)
        .unwrap();
    let resumed = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-preoff".into(),
            topic: "pop-t".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(resumed.items.len(), 1);
    assert_eq!(resumed.items[0].message.body, Bytes::from_static(b"q0-m1"));

    // FIFO pop + change_invisible_duration rotates FIFO lock handle + progress-round yield when
    // a non-matching message precedes a FIFO-blocked message.
    broker.upsert_topic(TopicConfig::new("fifo-rot", 1, 1)).unwrap();
    let mut f1 = put_req("fifo-rot", Some(0), b"f1");
    f1.properties.insert(PROPERTY_TAGS.into(), "Want".into());
    f1.properties.insert(PROPERTY_SHARDING_KEY.into(), "mg1".into());
    broker.put_message(f1).await.unwrap();

    let mut skip_msg = put_req("fifo-rot", Some(0), b"skip");
    skip_msg.properties.insert(PROPERTY_TAGS.into(), "Skip".into());
    broker.put_message(skip_msg).await.unwrap();

    let mut f2 = put_req("fifo-rot", Some(0), b"f2");
    f2.properties.insert(PROPERTY_TAGS.into(), "Want".into());
    f2.properties.insert(PROPERTY_SHARDING_KEY.into(), "mg1".into());
    broker.put_message(f2).await.unwrap();

    let p1 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-rot".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 10_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("Want".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(p1.items.len(), 1);
    assert_eq!(p1.items[0].message.body, Bytes::from_static(b"f1"));

    // Next pop skips `skip_msg` (made_progress = true) and hits FIFO block on `f2` (rest_num > 0).
    let blocked = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-rot".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("Want".into()),
            order: true,
        })
        .await
        .unwrap();
    assert!(blocked.items.is_empty());
    assert_eq!(blocked.rest_num, 1);

    // Rotate invisible duration on FIFO message -> updates pop_fifo_locks; acking rotated handle unlocks f2.
    let rotated = broker
        .change_invisible_duration("cg-fifo", "fifo-rot", &p1.items[0].receipt_handle, 5_000)
        .unwrap();
    broker.ack_message("cg-fifo", "fifo-rot", &rotated).unwrap();
    let p2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-rot".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("Want".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(p2.items.len(), 1);
    assert_eq!(p2.items[0].message.body, Bytes::from_static(b"f2"));

    // Revive directly into %DLQ% when retry_max_times == 0, AND revive recreating deleted %RETRY% topic.
    let mut zero_retry_sg = SubscriptionGroupConfig::default_for_group("cg-dlq-revive");
    zero_retry_sg.retry_max_times = 0;
    broker.upsert_subscription_group(zero_retry_sg).unwrap();
    broker.put_message(put_req("dlq-rev-t", Some(0), b"to-dlq")).await.unwrap();
    let p_dlq = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dlq-revive".into(),
            topic: "dlq-rev-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 100,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(p_dlq.items.len(), 1);

    // Also test revive recreating a deleted %RETRY% topic.
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("cg-del-retry"))
        .unwrap();
    broker.delete_topic(&retry_topic("cg-del-retry")).unwrap();
    broker.put_message(put_req("del-ret-t", Some(0), b"revive-me")).await.unwrap();
    let p_ret = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-del-retry".into(),
            topic: "del-ret-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 100,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(p_ret.items.len(), 1);

    // Wait deterministically for revive worker (50ms tick + 100ms invisible time) to complete
    // both checkpoints (`cg-dlq-revive` -> DLQ and `cg-del-retry` -> recreated %RETRY%).
    let revive_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if broker.get_max_offset(&dlq_topic("cg-dlq-revive"), 0) == 1
            && broker.get_max_offset(&retry_topic("cg-del-retry"), 0) == 1
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < revive_deadline,
            "timed out waiting for pop revive worker (dlq={}, retry={})",
            broker.get_max_offset(&dlq_topic("cg-dlq-revive"), 0),
            broker.get_max_offset(&retry_topic("cg-del-retry"), 0)
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(broker.get_max_offset(&dlq_topic("cg-dlq-revive"), 0), 1);
    assert_eq!(broker.get_max_offset(&retry_topic("cg-del-retry"), 0), 1);

    // send_msg_back with delay_level=0 (uses 3 + reconsumeTimes), deleted %RETRY% auto-recreate,
    // delay_level=-1 (immediate DLQ), and peek_message_topic_at.
    let put_sb = broker
        .put_message(put_req("sb-topic", Some(0), b"sb-body"))
        .await
        .unwrap();
    assert_eq!(
        broker.peek_message_topic_at(put_sb.commit_log_offset).unwrap(),
        "sb-topic"
    );
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("cg-sb"))
        .unwrap();
    broker.delete_topic(&retry_topic("cg-sb")).unwrap();
    broker
        .send_msg_back(SendMsgBackRequest {
            commit_log_offset: put_sb.commit_log_offset,
            group: "cg-sb".into(),
            delay_level: 0,
            origin_msg_id: None,
            origin_topic: Some("sb-topic".into()),
            max_reconsume_times: Some(5),
        })
        .await
        .unwrap();
    assert!(broker.get_topic(&retry_topic("cg-sb")).is_some());

    // delay_level < 0 sends directly to %DLQ%.
    broker
        .send_msg_back(SendMsgBackRequest {
            commit_log_offset: put_sb.commit_log_offset,
            group: "cg-sb".into(),
            delay_level: -1,
            origin_msg_id: None,
            origin_topic: None,
            max_reconsume_times: Some(5),
        })
        .await
        .unwrap();
    assert_eq!(broker.get_max_offset(&dlq_topic("cg-sb"), 0), 1);

    // Pop long-poll on %LMQ% topic interrupted cleanly by shutdown.
    let broker_clone = Arc::clone(&broker);
    let lmq_waiter = tokio::spawn(async move {
        broker_clone
            .pop_message(PopMessageRequest {
                consumer_group: "cg-lmq".into(),
                topic: "%LMQ%wait1".into(),
                queue_id: 0,
                max_msg_nums: 4,
                invisible_time_ms: 5_000,
                poll_time_ms: 5_000,
                filter: SubscriptionFilter::Tag("*".into()),
                order: false,
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    broker.shutdown().await.unwrap();
    assert!(lmq_waiter.await.unwrap().items.is_empty());

    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn tx_lookup_variants_topic_fallback_listener_and_max_check_discard() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker.set_transaction_timing(Duration::from_millis(20), Duration::from_millis(20));

    let make_half = |topic: &str, pg: &str| {
        let mut r = put_req(topic, Some(0), b"half-payload");
        r.producer_group = pg.into();
        r.sys_flag = SYS_FLAG_TRANSACTION_PREPARED_TYPE;
        r
    };

    // 1. Unknown state leaves half-tx untouched; lookup by offset_msg_id, UNIQ_KEY, and tran_state_table_offset.
    let h1 = broker
        .put_message(make_half("tx-t1", "pg-tx1"))
        .await
        .unwrap();
    broker
        .end_transaction(EndTransactionRequest {
            producer_group: "pg-tx1".into(),
            tran_state_table_offset: h1.queue_offset,
            commit_log_offset: h1.commit_log_offset,
            commit_or_rollback: TransactionCommitState::Unknown,
            from_transaction_check: false,
            msg_id: Some(h1.msg_id.clone()),
            transaction_id: h1.transaction_id.clone(),
            expected_topic: None,
            enforce_producer_group: true,
        })
        .await
        .unwrap();

    // Lookup by offset_msg_id only (commit_log_offset = -1, transaction_id = None).
    assert_eq!(
        broker.resolve_half_tx_topic(-1, -1, None, Some(&h1.offset_msg_id)),
        Some("tx-t1".into())
    );
    // Lookup by UNIQ_KEY only (commit_log_offset = -1, transaction_id = None).
    assert_eq!(
        broker.resolve_half_tx_topic(-1, -1, None, Some(&h1.msg_id)),
        Some("tx-t1".into())
    );
    // Lookup by tran_state_table_offset only.
    assert_eq!(
        broker.resolve_half_tx_topic(-1, h1.queue_offset, None, None),
        Some("tx-t1".into())
    );
    // Lookup by transaction_id only (commit_log_offset = -1).
    assert_eq!(
        broker.resolve_half_tx_topic(-1, -1, h1.transaction_id.as_deref(), None),
        Some("tx-t1".into())
    );
    // Negative offsets + no IDs returns None.
    assert!(broker.resolve_half_tx_topic(-1, -1, None, None).is_none());

    // Commit via UNIQ_KEY lookup only.
    broker
        .end_transaction(EndTransactionRequest {
            producer_group: "pg-tx1".into(),
            tran_state_table_offset: -1,
            commit_log_offset: -1,
            commit_or_rollback: TransactionCommitState::Commit,
            from_transaction_check: false,
            msg_id: Some(h1.msg_id),
            transaction_id: None,
            expected_topic: Some("tx-t1".into()),
            enforce_producer_group: true,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_max_offset("tx-t1", 0), 1);

    // 2. Register & drop dead producer_group listener + live topic-key fallback listener (5.x gRPC Telemetry).
    let (dead_id, dead_rx) = broker.register_tx_check_listener("pg-fallback");
    drop(dead_rx);
    let (tmp_id, _tmp_rx) = broker.register_tx_check_listener("pg-unreg");
    broker.unregister_tx_check_listener("pg-unreg", tmp_id);

    let (topic_lid, mut topic_rx) = broker.register_tx_check_listener("tx-fallback");
    let h2 = broker
        .put_message(make_half("tx-fallback", "pg-fallback"))
        .await
        .unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(2), topic_rx.recv())
        .await
        .expect("timed out waiting for topic-fallback tx check")
        .expect("channel closed");
    assert_eq!(ev.transaction_id, h2.transaction_id.clone().unwrap());
    broker.unregister_tx_check_listener("tx-fallback", topic_lid);
    broker.unregister_tx_check_listener("pg-fallback", dead_id);

    // 3. Let half-tx exhaust DEFAULT_TRANSACTION_CHECK_MAX (15) -> worker discards it cleanly.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if broker
            .resolve_half_tx_topic(h2.commit_log_offset, -1, None, None)
            .is_none()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        broker
            .resolve_half_tx_topic(h2.commit_log_offset, -1, None, None)
            .is_none(),
        "half-tx exceeding max checks must be discarded"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn admin_stats_time_span_clone_reset_restart_recovery_and_delayed_cleanup() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.enable_lmq = true;
    cfg.validate().unwrap();

    let (delayed_delete_topic_key, orphan_delay_key, corrupt_delay_key, half_offset) = {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        // Earliest storetime on nonexistent topic/queue is -1; query_messages_by_key on empty args returns empty.
        assert_eq!(broker.get_earliest_msg_storetime("missing", 0), -1);
        assert!(
            broker
                .query_messages_by_key("", "k", 10, 0, 0)
                .unwrap()
                .is_empty()
        );
        assert!(
            broker
                .query_messages_by_key("t", "", 10, 0, 0)
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            broker.topic_stats("missing"),
            Err(BrokerError::TopicNotExist(_))
        ));
        assert!(matches!(
            broker.reset_consumer_offset("g1", "missing", 0),
            Err(BrokerError::TopicNotExist(_))
        ));
        assert!(broker.query_consume_time_span("missing", "g1").is_empty());
        assert!(matches!(
            broker.clone_group_offset("", "g2", "t1", false),
            Err(BrokerError::InvalidArgument(_))
        ));
        assert!(matches!(
            broker.clone_group_offset("g1", "g2", "missing", false),
            Err(BrokerError::TopicNotExist(_))
        ));

        // Create 2-queue topic, write 3 messages to queue 0 only (queue 1 remains unwritten).
        broker.upsert_topic(TopicConfig::new("stats-t", 2, 2)).unwrap();
        for i in 0..3 {
            let mut r = put_req("stats-t", Some(0), format!("m-{i}").as_bytes());
            r.properties.insert(
                PROPERTY_INNER_MULTI_DISPATCH.into(),
                "%LMQ%rec1,%LMQ%rec1,invalid-lmq,%LMQ%../bad".into(),
            );
            broker.put_message(r).await.unwrap();
        }
        assert!(broker.get_earliest_msg_storetime("stats-t", 0) > 0);
        assert_eq!(broker.get_earliest_msg_storetime("stats-t", 1), -1);

        let tstats = broker.topic_stats("stats-t").unwrap();
        assert_eq!(tstats.len(), 2);

        // Heartbeat producer + consumer -> producer_connections & query_topic_consume_by_who.
        broker.record_heartbeat(&ClientHeartbeat {
            client_id: "client-1".into(),
            client_addr: "127.0.0.1:41000".into(),
            language: "RUST".into(),
            version: 400,
            producer_groups: vec!["pg-stats".into()],
            consumer_groups: vec![ConsumerGroupHeartbeat {
                group_name: "cg-online".into(),
                consume_type: "CONSUME_PASSIVELY".into(),
                message_model: "CLUSTERING".into(),
                consume_from_where: "CONSUME_FROM_FIRST_OFFSET".into(),
                subscriptions: vec![SubscriptionData {
                    topic: "stats-t".into(),
                    sub_string: "*".into(),
                    expression_type: "TAG".into(),
                    tags_set: HashSet::new(),
                    code_set: HashSet::new(),
                    sub_version: 1,
                }],
            }],
        });
        assert_eq!(broker.producer_connections("pg-stats").len(), 1);

        // Offline group with offsets on two topics exercises consume_stats topic_filter & time_span branches.
        broker.upsert_topic(TopicConfig::new("other-t", 1, 1)).unwrap();
        broker
            .update_consumer_offset("cg-offline", "stats-t", 0, 1)
            .unwrap();
        broker
            .update_consumer_offset("cg-offline", "other-t", 0, 0)
            .unwrap();
        let filtered_stats = broker.consume_stats("cg-offline", Some("stats-t"));
        assert_eq!(filtered_stats.offset_table.len(), 1);

        let who = broker.query_topic_consume_by_who("stats-t");
        assert_eq!(who, vec!["cg-offline", "cg-online"]);

        // query_consume_time_span across middle offset (1), tail offset (>= max), and unset offset.
        let spans_mid = broker.query_consume_time_span("stats-t", "cg-offline");
        assert_eq!(spans_mid.len(), 2);
        assert!(spans_mid[0].consume_timestamp > 0);
        let spans_unset = broker.query_consume_time_span("stats-t", "cg-unset");
        assert_eq!(spans_unset[0].consume_timestamp, spans_unset[0].min_timestamp);

        // reset_consumer_offset with timestamp_ms < 0 jumps to max_offset.
        let reset = broker
            .reset_consumer_offset("cg-offline", "stats-t", -1)
            .unwrap();
        assert_eq!(reset.values().copied().max().unwrap(), 3);
        let spans_tail = broker.query_consume_time_span("stats-t", "cg-offline");
        assert_eq!(spans_tail[0].consume_timestamp, spans_tail[0].max_timestamp);

        // Delete subscription group with existing %RETRY%, %DLQ%, and FIFO lock cleans everything.
        let mut fifo_msg = put_req("stats-t", Some(0), b"fifo-del-grp");
        fifo_msg
            .properties
            .insert(PROPERTY_SHARDING_KEY.into(), "mg-del".into());
        broker.put_message(fifo_msg).await.unwrap();
        let _pop_del = broker
            .pop_message(PopMessageRequest {
                consumer_group: "cg-del-full".into(),
                topic: "stats-t".into(),
                queue_id: 0,
                max_msg_nums: 4,
                invisible_time_ms: 60_000,
                poll_time_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
                order: true,
            })
            .await
            .unwrap();
        broker
            .upsert_topic(TopicConfig::new(dlq_topic("cg-del-full"), 1, 1))
            .unwrap();
        assert!(broker.delete_subscription_group("cg-del-full").unwrap());
        assert!(broker.get_topic(&retry_topic("cg-del-full")).is_none());
        assert!(broker.get_topic(&dlq_topic("cg-del-full")).is_none());

        // Persist state to verify full `load_persisted_state` & recovery on restart:
        // - kv_config, dynamic_broker_config, ACL, in-flight FIFO pop checkpoint, pending half-tx,
        // - delayed message whose target topic is deleted before delivery,
        // - corrupted delay KV entry & delay entry pointing to missing CommitLog offset.
        broker.put_kv_config("ns-rec", "key-rec", "val-rec").unwrap();
        broker.update_broker_config(BTreeMap::from([(
            "customRestartKey".into(),
            "persisted".into(),
        )]));
        broker
            .upsert_acl_account(AclCredential {
                access_key: "rec-ak".into(),
                secret_key: "rec-sk".into(),
                admin: false,
                default_topic_perm: "PUB".into(),
                default_group_perm: "SUB".into(),
                topic_perms: BTreeMap::new(),
                group_perms: BTreeMap::new(),
            })
            .unwrap();

        // In-flight FIFO pop checkpoint left unacked across restart.
        let _inflight_fifo = broker
            .pop_message(PopMessageRequest {
                consumer_group: "cg-restart-fifo".into(),
                topic: "stats-t".into(),
                queue_id: 0,
                max_msg_nums: 4,
                invisible_time_ms: 60_000,
                poll_time_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
                order: true,
            })
            .await
            .unwrap();

        // Pending half-tx left unresolved across restart.
        let mut hreq = put_req("stats-t", Some(0), b"pending-half-restart");
        hreq.sys_flag = SYS_FLAG_TRANSACTION_PREPARED_TYPE;
        let hres = broker.put_message(hreq).await.unwrap();

        // Delayed message targeting a topic that we delete right before restart.
        broker.upsert_topic(TopicConfig::new("ephemeral-t", 1, 1)).unwrap();
        let mut dreq = put_req("ephemeral-t", Some(0), b"drop-me");
        dreq.properties
            .insert(PROPERTY_DELAY_TIME_LEVEL.into(), "2".into()); // 80ms
        broker.put_message(dreq).await.unwrap();
        broker.delete_topic("ephemeral-t").unwrap();

        let delayed_key_after = "delay/00000000000000000001/00000000000000000901".to_string();
        let corrupt_key = "delay/00000000000000000001/00000000000000000902".to_string();
        let orphan_key = "delay/00000000000000000001/00000000000000000903".to_string();

        broker.shutdown().await.unwrap();

        // Inject synthetic edge-case KV entries and stray filesystem entries before restart:
        // 1) corrupt delay JSON; 2) delay pointing to nonexistent CommitLog offset;
        // 3) stray files/dirs inside consumequeue/ to exercise recovery directory skips.
        storage
            .meta_kv()
            .put(
                KvNamespace::RocketMqMeta,
                corrupt_key.as_bytes(),
                b"{not-json",
            )
            .unwrap();
        storage
            .meta_kv()
            .put(
                KvNamespace::RocketMqMeta,
                orphan_key.as_bytes(),
                br#"{"deliver_ms":1,"seq":903,"commit_log_offset":999999999,"real_topic":"stats-t","real_queue_id":0}"#,
            )
            .unwrap();
        storage
            .meta_kv()
            .put(
                KvNamespace::RocketMqMeta,
                delayed_key_after.as_bytes(),
                br#"{"deliver_ms":1,"seq":901,"commit_log_offset":0,"real_topic":"deleted-topic-x","real_queue_id":0}"#,
            )
            .unwrap();

        let cq_root = cfg.rocketmq_data_dir().join("consumequeue");
        fs::write(cq_root.join("stray-file.txt"), b"x").unwrap();
        fs::create_dir_all(cq_root.join("orphan-deleted-topic").join("0")).unwrap();
        fs::write(cq_root.join("stats-t").join("stray-in-topic.txt"), b"x").unwrap();
        fs::create_dir_all(cq_root.join("stats-t").join("not-a-queue-id")).unwrap();

        // Wipe index/ so CommitLog replay runs while CQ already has entries (tests dedup + LMQ recovery).
        fs::remove_dir_all(cfg.rocketmq_data_dir().join("index")).unwrap();

        storage.shutdown().await.unwrap();
        (delayed_key_after, orphan_key, corrupt_key, hres.commit_log_offset)
    };

    // Restart and verify persisted state + recovery + delayed task cleanup!
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    assert_eq!(
        broker.get_kv_config("ns-rec", "key-rec").as_deref(),
        Some("val-rec")
    );
    assert_eq!(
        broker
            .get_broker_config_properties()
            .get("customRestartKey")
            .map(String::as_str),
        Some("persisted")
    );
    assert!(
        broker
            .all_acl_accounts()
            .iter()
            .any(|a| a.access_key == "rec-ak")
    );
    assert_eq!(
        broker.resolve_half_tx_topic(half_offset, -1, None, None),
        Some("stats-t".into())
    );
    assert_eq!(broker.get_max_offset("%LMQ%rec1", 0), 3);

    // Invalid/corrupt delay entry is safely ignored by load_persisted_state without failing open.
    assert!(
        storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, corrupt_delay_key.as_bytes())
            .unwrap()
            .is_some()
    );

    // Wait for delay worker to process & purge the deleted-topic & missing-offset delayed tasks.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        let k1 = storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, delayed_delete_topic_key.as_bytes())
            .unwrap();
        let k2 = storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, orphan_delay_key.as_bytes())
            .unwrap();
        if k1.is_none() && k2.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, delayed_delete_topic_key.as_bytes())
            .unwrap()
            .is_none()
    );
    assert!(
        storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, orphan_delay_key.as_bytes())
            .unwrap()
            .is_none()
    );

    // In-flight delay task whose KV entry is corrupted or deleted before firing is handled cleanly.
    let mut live_corrupt = put_req("stats-t", Some(0), b"will-corrupt");
    live_corrupt
        .properties
        .insert(PROPERTY_TIMER_DELAY_MS.into(), "120".into());
    broker.put_message(live_corrupt).await.unwrap();
    let mut live_missing = put_req("stats-t", Some(0), b"will-delete");
    live_missing
        .properties
        .insert(PROPERTY_TIMER_DELAY_MS.into(), "120".into());
    broker.put_message(live_missing).await.unwrap();

    let live_delay_keys: Vec<Vec<u8>> = storage
        .meta_kv()
        .scan_prefix(KvNamespace::RocketMqMeta, b"delay/")
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .filter(|k| k.as_slice() != corrupt_delay_key.as_bytes())
        .collect();
    assert!(live_delay_keys.len() >= 2);
    storage
        .meta_kv()
        .put(KvNamespace::RocketMqMeta, &live_delay_keys[0], b"{corrupt")
        .unwrap();
    storage
        .meta_kv()
        .delete(KvNamespace::RocketMqMeta, &live_delay_keys[1])
        .unwrap();

    let d2 = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < d2 {
        if storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, &live_delay_keys[0])
            .unwrap()
            .is_none()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        storage
            .meta_kv()
            .get(KvNamespace::RocketMqMeta, &live_delay_keys[0])
            .unwrap()
            .is_none()
    );

    // view_message_by_offset error paths: negative offset & out-of-range offset.
    assert!(matches!(
        broker.view_message_by_offset(-1),
        Err(BrokerError::QueryNotFound(_))
    ));
    assert!(matches!(
        broker.view_message_by_offset(999_999_999),
        Err(BrokerError::QueryNotFound(_))
    ));

    // delete_topic wakes waiting long-poll pullers and cleans FIFO locks on that topic.
    broker.upsert_topic(TopicConfig::new("del-wake-t", 1, 1)).unwrap();
    let mut dw_msg = put_req("del-wake-t", Some(0), b"dw1");
    dw_msg
        .properties
        .insert(PROPERTY_SHARDING_KEY.into(), "mg-dw".into());
    broker.put_message(dw_msg).await.unwrap();
    let _dw_pop = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dw".into(),
            topic: "del-wake-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    let broker_clone = Arc::clone(&broker);
    let waiter = tokio::spawn(async move {
        broker_clone
            .pull_message(PullMessageRequest {
                consumer_group: "cg-dw".into(),
                topic: "del-wake-t".into(),
                queue_id: 0,
                queue_offset: 1,
                max_msg_nums: 4,
                sys_flag: PULL_SYS_FLAG_SUSPEND,
                commit_offset: -1,
                suspend_timeout_ms: 2_000,
                filter: SubscriptionFilter::Tag("*".into()),
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    let t_del = std::time::Instant::now();
    assert!(broker.delete_topic("del-wake-t").unwrap());
    let woke = waiter.await.unwrap();
    assert_eq!(woke.status, PullStatus::NoNewMsg);
    assert!(
        t_del.elapsed() < Duration::from_millis(500),
        "delete_topic must wake long-polling puller immediately instead of waiting full suspend timeout (elapsed={:?})",
        t_del.elapsed()
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn background_retention_worker_tick_and_corrupt_commitlog_recovery() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.storage.retention_check_interval_secs = 1;
    cfg.validate().unwrap();

    // 1. Write a valid message, append a corrupt CommitLog frame, and trigger the 1s retention worker tick.
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let mut req = put_req("rec-corrupt-t", Some(0), b"valid-before-corrupt");
        req.properties.insert(PROPERTY_KEYS.into(), "k-valid".into());
        broker.put_message(req).await.unwrap();

        // Let the 1s background retention worker execute at least one tick.
        tokio::time::sleep(Duration::from_millis(1_150)).await;

        broker.shutdown().await.unwrap();

        // Append a corrupt non-MessageExt frame directly to CommitLog and wipe CQ to force full replay.
        storage
            .rocketmq_commit_log()
            .unwrap()
            .append(Bytes::from_static(b"not-a-valid-message-ext"))
            .await
            .unwrap();
        fs::remove_dir_all(cfg.rocketmq_data_dir().join("consumequeue")).unwrap();
        storage.shutdown().await.unwrap();
    }

    // 2. Restarting skips the corrupt CommitLog record cleanly while rebuilding valid entries.
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    assert_eq!(broker.get_max_offset("rec-corrupt-t", 0), 1);

    let pulled = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-rc".into(),
            topic: "rec-corrupt-t".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(pulled.status, PullStatus::Found);
    assert_eq!(
        pulled.messages[0].body,
        Bytes::from_static(b"valid-before-corrupt")
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn uncapped_long_poll_timeouts_never_panic_on_instant_overflow() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("overflow-poll-t", 1, 1))
        .unwrap();

    // 1. PULL_MESSAGE with suspend_timeout_ms = u64::MAX must clamp cleanly (not panic on Instant::now() + Duration).
    let b1 = Arc::clone(&broker);
    let pull_task = tokio::spawn(async move {
        b1.pull_message(PullMessageRequest {
            consumer_group: "cg-ovf".into(),
            topic: "overflow-poll-t".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 4,
            sys_flag: PULL_SYS_FLAG_SUSPEND,
            commit_offset: -1,
            suspend_timeout_ms: u64::MAX,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
    });

    // 2. POP_MESSAGE with poll_time_ms = u64::MAX must clamp cleanly (not panic on Instant::now() + Duration).
    let b2 = Arc::clone(&broker);
    let pop_task = tokio::spawn(async move {
        b2.pop_message(PopMessageRequest {
            consumer_group: "cg-ovf-pop".into(),
            topic: "overflow-poll-t".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: u64::MAX,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
    });

    tokio::time::sleep(Duration::from_millis(40)).await;
    broker
        .put_message(put_req("overflow-poll-t", Some(0), b"wake-ovf"))
        .await
        .unwrap();

    let pull_res = tokio::time::timeout(Duration::from_secs(2), pull_task)
        .await
        .expect("pull must wake")
        .expect("pull task must not panic on u64::MAX timeout")
        .unwrap();
    assert_eq!(pull_res.status, PullStatus::Found);

    let pop_res = tokio::time::timeout(Duration::from_secs(2), pop_task)
        .await
        .expect("pop must wake")
        .expect("pop task must not panic on u64::MAX poll_time_ms")
        .unwrap();
    assert_eq!(pop_res.items.len(), 1);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn upsert_topic_rejects_out_of_range_queue_counts_and_clamps_negative_reconsume() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Zero or >1024 queue counts must be rejected fail-fast (preventing OOM and negative i32 wrap).
    let mut bad_zero_r = TopicConfig::new("bad-zero-r", 1, 4);
    bad_zero_r.read_queue_nums = 0;
    assert!(matches!(
        broker.upsert_topic(bad_zero_r),
        Err(BrokerError::InvalidArgument(_))
    ));
    let mut bad_zero_w = TopicConfig::new("bad-zero-w", 4, 1);
    bad_zero_w.write_queue_nums = 0;
    assert!(matches!(
        broker.upsert_topic(bad_zero_w),
        Err(BrokerError::InvalidArgument(_))
    ));
    assert!(matches!(
        broker.upsert_topic(TopicConfig::new("bad-huge-r", 2_000_000_000, 4)),
        Err(BrokerError::InvalidArgument(_))
    ));
    assert!(matches!(
        broker.upsert_topic(TopicConfig::new("bad-wrap-w", 4, i32::MAX as u32 + 1)),
        Err(BrokerError::InvalidArgument(_))
    ));

    // Negative reconsume_times supplied by a producer must be normalized to >= 0.
    let mut req = put_req("norm-reconsume-t", Some(0), b"payload");
    req.reconsume_times = -99;
    let put_res = broker.put_message(req).await.unwrap();
    let stored = broker
        .view_message_by_offset(put_res.commit_log_offset)
        .unwrap();
    assert_eq!(stored.reconsume_times, 0);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn send_msg_back_rejects_half_tx_dlq_and_cross_group_retry_and_view_enforces_topic() {
    use rustmq_core_rocket::constants::{PROPERTY_RETRY_TOPIC, PROPERTY_TRANSACTION_PREPARED};

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1. Prepare an uncommitted 2PC half transaction message (stored under RMQ_SYS_TRANS_HALF_TOPIC).
    let mut half_req = put_req("secret-tx-topic", Some(0), b"uncommitted-secret");
    half_req.sys_flag = SYS_FLAG_TRANSACTION_PREPARED_TYPE;
    half_req
        .properties
        .insert(PROPERTY_TRANSACTION_PREPARED.into(), "true".into());
    let half_res = broker.put_message(half_req).await.unwrap();

    // peek_message_topic_at and send_msg_back MUST reject uncommitted 2PC staging records!
    assert!(
        broker.peek_message_topic_at(half_res.commit_log_offset).is_err(),
        "peek_message_topic_at must reject internal staging/half-tx records"
    );
    assert!(
        broker
            .send_msg_back(SendMsgBackRequest {
                commit_log_offset: half_res.commit_log_offset,
                group: "cg-attacker".into(),
                delay_level: -1,
                origin_msg_id: None,
                origin_topic: None,
                max_reconsume_times: None,
            })
            .await
            .is_err(),
        "send_msg_back must reject uncommitted 2PC half-tx CommitLog offsets"
    );

    // 2. Normal message sent back by group-a creates a %RETRY%group-a record and a %DLQ%group-a record.
    let norm = broker
        .put_message(put_req("biz-topic", Some(0), b"biz-data"))
        .await
        .unwrap();
    let dlq_res = broker
        .send_msg_back(SendMsgBackRequest {
            commit_log_offset: norm.commit_log_offset,
            group: "cg-owner".into(),
            delay_level: -1,
            origin_msg_id: None,
            origin_topic: None,
            max_reconsume_times: None,
        })
        .await
        .unwrap();
    // DLQ records must not be send_msg_back'd again.
    assert!(
        broker.peek_message_topic_at(dlq_res.commit_log_offset).is_err(),
        "peek_message_topic_at must reject %DLQ% records"
    );
    assert!(
        broker
            .send_msg_back(SendMsgBackRequest {
                commit_log_offset: dlq_res.commit_log_offset,
                group: "cg-other".into(),
                delay_level: -1,
                origin_msg_id: None,
                origin_topic: None,
                max_reconsume_times: None,
            })
            .await
            .is_err(),
        "send_msg_back must reject %DLQ% records"
    );

    // Cross-group %RETRY% hijack: group-b must not send_msg_back group-a's %RETRY% record.
    let retry_t = retry_topic("cg-owner");
    broker
        .upsert_topic(TopicConfig::new(&retry_t, 1, 1))
        .unwrap();
    let mut retry_req = put_req(&retry_t, Some(0), b"owner-retry-data");
    retry_req
        .properties
        .insert(PROPERTY_RETRY_TOPIC.into(), "biz-topic".into());
    let retry_res = broker.put_message(retry_req).await.unwrap();
    assert!(
        broker
            .send_msg_back(SendMsgBackRequest {
                commit_log_offset: retry_res.commit_log_offset,
                group: "cg-other".into(),
                delay_level: -1,
                origin_msg_id: None,
                origin_topic: None,
                max_reconsume_times: None,
            })
            .await
            .is_err(),
        "send_msg_back must reject cross-group %RETRY% hijack"
    );

    // 3. view_message_by_id must honor the caller-supplied topic filter even on offset-ID fast path.
    let err = broker.view_message_by_id(Some("other-topic"), &norm.offset_msg_id);
    assert!(
        matches!(err, Err(BrokerError::QueryNotFound(_))),
        "view_message_by_id must reject offset msgId belonging to a different topic, got: {err:?}"
    );
    assert_eq!(
        broker
            .view_message_by_id(Some("biz-topic"), &norm.offset_msg_id)
            .unwrap()
            .topic,
        "biz-topic"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn delete_topic_tombstone_prevents_recovery_resurrection_and_purges_delay_and_half_tx() {
    use rustmq_core_rocket::constants::PROPERTY_TRANSACTION_PREPARED;

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());

    let half_res_offset;
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        broker
            .upsert_topic(TopicConfig::new("resurrect-t", 1, 1))
            .unwrap();

        // 1. Write normal, delayed, and 2PC half messages before topic deletion.
        broker
            .put_message(put_req("resurrect-t", Some(0), b"old-deleted"))
            .await
            .unwrap();

        let mut delay_req = put_req("resurrect-t", Some(0), b"old-delayed");
        delay_req
            .properties
            .insert(PROPERTY_DELAY_TIME_LEVEL.into(), "1".into());
        broker.put_message(delay_req).await.unwrap();

        let mut half_req = put_req("resurrect-t", Some(0), b"old-half");
        half_req.sys_flag = SYS_FLAG_TRANSACTION_PREPARED_TYPE;
        half_req
            .properties
            .insert(PROPERTY_TRANSACTION_PREPARED.into(), "true".into());
        let half_res = broker.put_message(half_req).await.unwrap();
        half_res_offset = half_res.commit_log_offset;

        // 2. Delete the topic -> must tombstone, purge pending delay tasks & half txs.
        assert!(broker.delete_topic("resurrect-t").unwrap());

        // Attempting to commit the deleted topic's old half-tx must fail (purged on delete).
        let end_res = broker
            .end_transaction(EndTransactionRequest {
                producer_group: "pg-test".into(),
                commit_log_offset: half_res_offset,
                tran_state_table_offset: 0,
                transaction_id: None,
                msg_id: None,
                expected_topic: None,
                commit_or_rollback: TransactionCommitState::Commit,
                from_transaction_check: false,
                enforce_producer_group: false,
            })
            .await;
        assert!(
            end_res.is_err(),
            "half-tx for deleted topic must be purged on delete_topic"
        );

        // 3. Recreate topic with the same name and write a fresh message.
        broker
            .upsert_topic(TopicConfig::new("resurrect-t", 1, 1))
            .unwrap();
        broker
            .put_message(put_req("resurrect-t", Some(0), b"new-after-recreate"))
            .await
            .unwrap();

        broker.shutdown().await.unwrap();
        // Force full CommitLog replay by removing ConsumeQueue files.
        fs::remove_dir_all(cfg.rocketmq_data_dir().join("consumequeue")).unwrap();
        storage.shutdown().await.unwrap();
    }

    // 4. Reopen: pre-deletion "old-deleted" must NOT be resurrected, and old delayed message must NOT deliver!
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    assert_eq!(
        broker.get_max_offset("resurrect-t", 0),
        1,
        "deleted topic's pre-deletion records must not resurrect into recreated topic on CQ rebuild"
    );
    let pulled = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-resurrect".into(),
            topic: "resurrect-t".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 8,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(pulled.status, PullStatus::Found);
    assert_eq!(pulled.messages.len(), 1);
    assert_eq!(pulled.messages[0].body, Bytes::from_static(b"new-after-recreate"));

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn long_group_retry_topic_batch_props_validation_and_atomic_batch_raft_commit() {
    use rustmq_core_rocket::encode_batch_messages;

    // 1. encode_batch_messages must reject illegal property separator characters.
    let mut bad_props = BTreeMap::new();
    bad_props.insert("bad\x01key".into(), "val".into());
    assert!(
        encode_batch_messages(&[BatchMessageItem {
            flag: 0,
            body: Bytes::from_static(b"x"),
            properties: bad_props,
        }])
        .is_err(),
        "encode_batch_messages must validate properties against wire separators"
    );

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 2. 125-char consumer group (valid <= 127) must succeed and create its %RETRY% topic.
    let long_group = format!("cg-{}", "a".repeat(122));
    assert_eq!(long_group.len(), 125);
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group(&long_group))
        .unwrap();
    let rt = retry_topic(&long_group);
    assert!(
        broker.get_topic(&rt).is_some(),
        "125-char consumer group must create its %RETRY% topic (len={})",
        rt.len()
    );

    // 3. put_batch_messages must commit via a SINGLE atomic Raft hook call, not N separate calls.
    broker
        .upsert_topic(TopicConfig::new("batch-raft-t", 1, 1))
        .unwrap();
    let captured_cmds = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let captured_ref = Arc::clone(&captured_cmds);
    broker.set_sync_data_commit_hook(Some(Arc::new(move |cmd| {
        captured_ref.lock().push(cmd);
        Box::pin(async { Ok(()) })
    })));
    let res = broker
        .put_batch_messages(PutBatchRequest {
            topic: "batch-raft-t".into(),
            queue_id: Some(0),
            producer_group: "pg-batch".into(),
            sys_flag: 0,
            born_timestamp: 0,
            born_host: "127.0.0.1:12345".parse().unwrap(),
            default_topic: None,
            default_topic_queue_nums: None,
            items: vec![
                BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"b1"),
                    properties: BTreeMap::new(),
                },
                BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"b2"),
                    properties: BTreeMap::new(),
                },
                BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"b3"),
                    properties: BTreeMap::new(),
                },
            ],
        })
        .await
        .unwrap();
    assert_eq!(res.len(), 3);
    let cmds = captured_cmds.lock().clone();
    assert_eq!(
        cmds.len(),
        1,
        "put_batch_messages must replicate atomically in 1 Raft call, not 3 separate calls"
    );
    assert!(matches!(
        &cmds[0],
        RocketReplicatedCommand::ReplicateBatch { wire_messages, .. } if wire_messages.len() == 3
    ));

    // Apply the replicated batch on a fresh follower broker and confirm all 3 messages land contiguously.
    let follower_dir = tempdir().unwrap();
    let follower_cfg = make_cfg(follower_dir.path());
    let follower_storage = Arc::new(StorageHub::open(&follower_cfg).unwrap());
    let follower = RocketMqBroker::open(&follower_cfg, Arc::clone(&follower_storage)).unwrap();
    follower
        .upsert_topic(TopicConfig::new("batch-raft-t", 1, 1))
        .unwrap();
    follower
        .apply_replicated_command(cmds[0].clone())
        .await
        .unwrap();
    assert_eq!(follower.get_max_offset("batch-raft-t", 0), 3);
    follower.shutdown().await.unwrap();
    follower_storage.shutdown().await.unwrap();

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn reset_clears_pop_fifo_locks_clone_and_replicated_offset_sync_pop_and_tx_expected_topic_disambiguates() {
    use rustmq_core_rocket::constants::{
        PROPERTY_TRANSACTION_PREPARED, PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
    };

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1. reset_consumer_offset must clear in-flight Pop checkpoints & FIFO locks so Pop is not deadlocked.
    broker
        .upsert_topic(TopicConfig::new("reset-fifo-t", 1, 1))
        .unwrap();
    let mut r1 = put_req("reset-fifo-t", Some(0), b"fifo-1");
    r1.properties
        .insert(PROPERTY_SHARDING_KEY.into(), "mg-reset".into());
    broker.put_message(r1).await.unwrap();

    let pop1 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-reset-fifo".into(),
            topic: "reset-fifo-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(pop1.items.len(), 1);

    // Reset offset back to 0 while the first Pop checkpoint still holds the FIFO lock.
    broker
        .reset_consumer_offset("cg-reset-fifo", "reset-fifo-t", 0)
        .unwrap();

    // Popping again MUST immediately return offset 0 (not blocked by stale FIFO lock!).
    let pop2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-reset-fifo".into(),
            topic: "reset-fifo-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(
        pop2.items.len(),
        1,
        "reset_consumer_offset must clear in-flight FIFO locks so Pop can consume from reset offset"
    );
    assert_eq!(pop2.items[0].message.body, Bytes::from_static(b"fifo-1"));

    // 2. clone_group_offset and replicated UpdateOffset must keep pop_offsets synchronized.
    broker
        .upsert_topic(TopicConfig::new("clone-pop-t", 1, 1))
        .unwrap();
    for b in [b"m0", b"m1", b"m2"] {
        broker
            .put_message(put_req("clone-pop-t", Some(0), b))
            .await
            .unwrap();
    }
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("cg-src"))
        .unwrap();
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("cg-dst"))
        .unwrap();
    // Pre-populate cg-dst's pop_offset at 0 by popping m0 first, then clone cg-src offset=2 over cg-dst.
    let pre = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dst".into(),
            topic: "clone-pop-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    broker
        .ack_message("cg-dst", "clone-pop-t", &pre.items[0].receipt_handle)
        .unwrap();
    broker
        .update_consumer_offset("cg-src", "clone-pop-t", 0, 2)
        .unwrap();
    broker
        .clone_group_offset("cg-src", "cg-dst", "clone-pop-t", false)
        .unwrap();
    let cloned_pop = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dst".into(),
            topic: "clone-pop-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(cloned_pop.items.len(), 1);
    assert_eq!(
        cloned_pop.items[0].message.body,
        Bytes::from_static(b"m2"),
        "clone_group_offset must advance dest group's pop_offsets to cloned offset 2"
    );

    // Replicated UpdateOffset on follower must also sync pop_offsets.
    broker
        .apply_replicated_command(RocketReplicatedCommand::UpdateOffset {
            group: "cg-dst".into(),
            topic: "clone-pop-t".into(),
            queue_id: 0,
            offset: 1,
        })
        .await
        .unwrap();
    let repl_pop = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dst".into(),
            topic: "clone-pop-t".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(repl_pop.items.len(), 1);
    assert_eq!(
        repl_pop.items[0].message.body,
        Bytes::from_static(b"m1"),
        "replicated UpdateOffset must sync pop_offsets to 1"
    );

    // 3. Shared UNIQ_KEY/transaction_id across two topics must disambiguate via expected_topic.
    broker
        .upsert_topic(TopicConfig::new("tx-iso-a", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("tx-iso-b", 1, 1))
        .unwrap();
    let shared_uid = "SHARED-UNIQ-TX-KEY-001";
    for t in ["tx-iso-a", "tx-iso-b"] {
        let mut req = put_req(t, Some(0), t.as_bytes());
        req.sys_flag = SYS_FLAG_TRANSACTION_PREPARED_TYPE;
        req.properties
            .insert(PROPERTY_TRANSACTION_PREPARED.into(), "true".into());
        req.properties.insert(
            PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
            shared_uid.into(),
        );
        broker.put_message(req).await.unwrap();
    }
    broker
        .end_transaction(EndTransactionRequest {
            producer_group: "pg-iso".into(),
            commit_log_offset: -1,
            tran_state_table_offset: -1,
            transaction_id: Some(shared_uid.into()),
            msg_id: Some(shared_uid.into()),
            expected_topic: Some("tx-iso-b".into()),
            commit_or_rollback: TransactionCommitState::Commit,
            from_transaction_check: false,
            enforce_producer_group: false,
        })
        .await
        .expect("expected_topic must disambiguate colliding transaction_id across topics");
    assert_eq!(broker.get_max_offset("tx-iso-b", 0), 1);
    assert_eq!(broker.get_max_offset("tx-iso-a", 0), 0);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn pull_empty_cq_stale_offset_returns_illegal_and_lmq_keys_caps_enforced() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1. Existing topic with empty CQ (0 messages): stale offset > 0 must return OffsetIllegal -> 0.
    broker
        .upsert_topic(TopicConfig::new("empty-stale-t", 1, 1))
        .unwrap();
    let stale_pull = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-stale-empty".into(),
            topic: "empty-stale-t".into(),
            queue_id: 0,
            queue_offset: 5,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(
        stale_pull.status,
        PullStatus::OffsetIllegal,
        "stale offset > 0 on empty CQ must return OffsetIllegal, not NoNewMsg"
    );
    assert_eq!(stale_pull.next_begin_offset, 0);

    // 2. LMQ multi-dispatch targets & indexed KEYS must both be capped at 64 per message.
    let lmq_list = (0..80)
        .map(|i| format!("%LMQ%cap-{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let key_list = (0..80)
        .map(|i| format!("key-{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    let mut cap_req = put_req("empty-stale-t", Some(0), b"capped-payload");
    cap_req
        .properties
        .insert(PROPERTY_INNER_MULTI_DISPATCH.into(), lmq_list);
    cap_req.properties.insert(PROPERTY_KEYS.into(), key_list);
    broker.put_message(cap_req).await.unwrap();

    assert_eq!(broker.get_max_offset("%LMQ%cap-0", 0), 1);
    assert_eq!(broker.get_max_offset("%LMQ%cap-63", 0), 1);
    assert_eq!(
        broker.get_max_offset("%LMQ%cap-64", 0),
        0,
        "LMQ fanout must be capped at 64 targets per message"
    );
    assert_eq!(
        broker
            .query_messages_by_key("empty-stale-t", "key-0", 4, 0, i64::MAX)
            .unwrap()
            .len(),
        1
    );
    assert!(
        broker
            .query_messages_by_key("empty-stale-t", "key-79", 4, 0, i64::MAX)
            .unwrap()
            .is_empty(),
        "indexed KEYS must be capped at 64 tokens per message"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
