use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rustmq_common::{ByteSize, RustMqError, now_millis};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rocket::constants::{
    PROPERTY_DELAY_TIME_LEVEL, PROPERTY_INNER_MULTI_DISPATCH, PROPERTY_KEYS, PROPERTY_SHARDING_KEY,
    PROPERTY_TAGS, PROPERTY_TIMER_DELIVER_MS, PULL_SYS_FLAG_SUSPEND,
    SYS_FLAG_TRANSACTION_PREPARED_TYPE, dlq_topic, retry_topic,
};
use rustmq_core_rocket::{
    ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, BrokerError, BrokerStorageOptions,
    EndTransactionRequest, PopMessageRequest, PullMessageRequest, PullStatus, PutMessageRequest,
    RocketMqBroker, RocketReplicatedCommand, SendMsgBackRequest, SubscriptionFilter,
    SubscriptionGroupConfig, TopicConfig, TransactionCommitState, compute_signature,
};
use rustmq_storage::{HashIndexConfig, KvNamespace, KvStore, StorageHub};
use tempfile::tempdir;

fn make_test_config(data_dir: &std::path::Path) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = data_dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.storage.flush_policy = FlushPolicy::Sync;
    cfg.rabbitmq.enabled = false;
    cfg.rocketmq.enabled = true;
    cfg.rocketmq.delay_levels =
        "60ms 120ms 180ms 240ms 300ms 400ms 500ms 600ms 700ms 800ms 900ms 1s 2s 3s 4s 5s 6s 7s"
            .to_string();
    cfg.validate().unwrap();
    cfg
}

fn born_addr() -> SocketAddr {
    "127.0.0.1:45000".parse().unwrap()
}

#[tokio::test]
async fn durability_restart_and_consumequeue_rebuild_and_namespace_isolation() {
    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());

    // 1. Open, write topics, sub groups, offsets, messages, and verify RabbitMQ namespace untouched.
    let (msg_id_0, uniq_key_0) = {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        broker
            .upsert_topic(TopicConfig::new("orders", 4, 4))
            .unwrap();
        let mut sg = SubscriptionGroupConfig::default_for_group("cg-orders");
        sg.retry_max_times = 3;
        broker.upsert_subscription_group(sg).unwrap();

        let mut props = BTreeMap::new();
        props.insert(PROPERTY_TAGS.into(), "Paid".into());
        props.insert(PROPERTY_KEYS.into(), "order-1001".into());
        props.insert("amount".into(), "250".into());

        let res = broker
            .put_message(PutMessageRequest {
                producer_group: "pg-orders".into(),
                topic: "orders".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(1),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"order-payload-1001"),
                properties: props,
            })
            .await
            .unwrap();

        broker
            .update_consumer_offset("cg-orders", "orders", 1, 1)
            .unwrap();

        // Confirm RocketMQ strictly never touches RabbitMQ namespaces.
        assert!(
            storage
                .meta_kv()
                .scan_prefix(KvNamespace::RabbitMqMeta, b"")
                .unwrap()
                .is_empty()
        );
        assert!(
            storage
                .meta_kv()
                .scan_prefix(KvNamespace::RabbitMqQueueState, b"")
                .unwrap()
                .is_empty()
        );

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
        (res.offset_msg_id, res.msg_id)
    };

    // 2. Wipe consumequeue directory to prove full CommitLog -> ConsumeQueue & Key rebuild on restart!
    fs::remove_dir_all(cfg.rocketmq_data_dir().join("consumequeue")).unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    assert_eq!(broker.get_topic("orders").unwrap().read_queue_nums, 4);
    assert_eq!(
        broker
            .get_subscription_group("cg-orders")
            .unwrap()
            .retry_max_times,
        3
    );
    assert_eq!(
        broker.query_consumer_offset("cg-orders", "orders", 1),
        Some(1)
    );
    assert_eq!(broker.get_max_offset("orders", 1), 1);

    // Pull rebuilt message via SQL92 filter
    let pull = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-orders".into(),
            topic: "orders".into(),
            queue_id: 1,
            queue_offset: 0,
            max_msg_nums: 10,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Sql92("amount >= 200 AND TAGS = 'Paid'".into()),
        })
        .await
        .unwrap();
    assert_eq!(pull.status, PullStatus::Found);
    assert_eq!(pull.messages.len(), 1);
    assert_eq!(pull.messages[0].body, Bytes::from_static(b"order-payload-1001"));

    // Verify VIEW_MESSAGE_BY_ID and QUERY_MESSAGE survived rebuild
    let by_offset_id = broker.view_message_by_id(Some("orders"), &msg_id_0).unwrap();
    assert_eq!(by_offset_id.body, Bytes::from_static(b"order-payload-1001"));
    let by_uniq = broker.view_message_by_id(Some("orders"), &uniq_key_0).unwrap();
    assert_eq!(by_uniq.body, Bytes::from_static(b"order-payload-1001"));
    let by_key = broker
        .query_messages_by_key("orders", "order-1001", 10, 0, 0)
        .unwrap();
    assert_eq!(by_key.len(), 1);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn delay_levels_and_5x_timer_wheel_and_retry_dlq_flow() {
    let dir = tempdir().unwrap();
    let mut cfg = make_test_config(dir.path());
    cfg.rocketmq.delay_levels =
        "250ms 350ms 450ms 550ms 650ms 750ms 850ms 950ms 1s 2s 3s 4s 5s 6s 7s 8s 9s 10s"
            .to_string();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 4.x level 1 delay (250ms in test config)
    let mut props_4x = BTreeMap::new();
    props_4x.insert(PROPERTY_DELAY_TIME_LEVEL.into(), "1".into());
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-delay".into(),
            topic: "delay-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"delayed-4x"),
            properties: props_4x,
        })
        .await
        .unwrap();

    // 5.x arbitrary millisecond timer (320ms)
    let mut props_5x = BTreeMap::new();
    props_5x.insert(
        PROPERTY_TIMER_DELIVER_MS.into(),
        (now_millis() + 320).to_string(),
    );
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-delay".into(),
            topic: "delay-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"delayed-5x"),
            properties: props_5x,
        })
        .await
        .unwrap();

    // Immediately invisible on real target topic
    assert_eq!(broker.get_max_offset("delay-topic", 0), 0);

    // Long-poll waits for 4.x delayed message delivery
    let pull1 = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-delay".into(),
            topic: "delay-topic".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 10,
            sys_flag: PULL_SYS_FLAG_SUSPEND,
            commit_offset: -1,
            suspend_timeout_ms: 2_000,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(pull1.status, PullStatus::Found);
    assert_eq!(pull1.messages[0].body, Bytes::from_static(b"delayed-4x"));

    // Wait for 5.x timer message
    let mut received = pull1.messages;
    if received.len() < 2 {
        let pull2 = broker
            .pull_message(PullMessageRequest {
                consumer_group: "cg-delay".into(),
                topic: "delay-topic".into(),
                queue_id: 0,
                queue_offset: pull1.next_begin_offset,
                max_msg_nums: 10,
                sys_flag: PULL_SYS_FLAG_SUSPEND,
                commit_offset: -1,
                suspend_timeout_ms: 2_000,
                filter: SubscriptionFilter::Tag("*".into()),
            })
            .await
            .unwrap();
        assert_eq!(pull2.status, PullStatus::Found);
        received.extend(pull2.messages);
    }
    assert_eq!(received.len(), 2);
    assert_eq!(received[1].body, Bytes::from_static(b"delayed-5x"));

    // SendMsgBack -> %RETRY% -> %DLQ%
    let mut sg = SubscriptionGroupConfig::default_for_group("cg-retry");
    sg.retry_max_times = 1;
    broker.upsert_subscription_group(sg).unwrap();

    broker
        .send_msg_back(SendMsgBackRequest {
            commit_log_offset: received[0].physical_offset,
            group: "cg-retry".into(),
            delay_level: 1, // 60ms
            origin_msg_id: Some(received[0].msg_id()),
            origin_topic: Some("delay-topic".into()),
            max_reconsume_times: Some(1),
        })
        .await
        .unwrap();

    let retry_t = retry_topic("cg-retry");
    let retry_pull = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-retry".into(),
            topic: retry_t,
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 10,
            sys_flag: PULL_SYS_FLAG_SUSPEND,
            commit_offset: -1,
            suspend_timeout_ms: 2_000,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(retry_pull.status, PullStatus::Found);
    assert_eq!(retry_pull.messages[0].reconsume_times, 1);

    // Next send_msg_back hits reconsumeTimes (1) >= maxReconsumeTimes (1) -> straight to %DLQ%
    broker
        .send_msg_back(SendMsgBackRequest {
            commit_log_offset: retry_pull.messages[0].physical_offset,
            group: "cg-retry".into(),
            delay_level: 0,
            origin_msg_id: None,
            origin_topic: None,
            max_reconsume_times: Some(1),
        })
        .await
        .unwrap();

    let dlq_t = dlq_topic("cg-retry");
    let dlq_pull = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-retry".into(),
            topic: dlq_t,
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 10,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(dlq_pull.status, PullStatus::Found);
    assert_eq!(dlq_pull.messages[0].body, Bytes::from_static(b"delayed-4x"));

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn acl_and_backpressure_and_pop_revive_and_tx_rollback() {
    let dir = tempdir().unwrap();
    let mut cfg = make_test_config(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker
        .upsert_acl_credential(AclCredential {
            access_key: "ak-prod".into(),
            secret_key: "sk-secret".into(),
            admin: true,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: Default::default(),
            group_perms: Default::default(),
        })
        .unwrap();

    // ACL failure without signature & success with valid HMAC-SHA1
    let mut ext = BTreeMap::new();
    ext.insert("topic".into(), "t1".into());
    assert!(matches!(
        broker.verify_acl(&ext, b"hi"),
        Err(BrokerError::AuthFailed(_))
    ));
    ext.insert(ACL_ACCESS_KEY.into(), "ak-prod".into());
    let sig = compute_signature("sk-secret", &ext, b"hi");
    ext.insert(ACL_SIGNATURE.into(), sig);
    broker.verify_acl(&ext, b"hi").unwrap();

    // Backpressure hook returns SystemBusy on writes
    broker.set_system_busy(true);
    let busy_err = broker
        .put_message(PutMessageRequest {
            producer_group: "pg".into(),
            topic: "pop-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"blocked"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap_err();
    assert!(matches!(busy_err, BrokerError::SystemBusy(_)));
    broker.set_system_busy(false);

    // 2PC Transaction half + rollback leaves target topic empty
    let half = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-tx".into(),
            topic: "tx-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"rollback-me"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    assert_eq!(broker.get_max_offset("tx-topic", 0), 0);

    broker
        .end_transaction(EndTransactionRequest {
            producer_group: "pg-tx".into(),
            tran_state_table_offset: half.queue_offset,
            commit_log_offset: half.commit_log_offset,
            commit_or_rollback: TransactionCommitState::Rollback,
            from_transaction_check: false,
            msg_id: Some(half.msg_id),
            transaction_id: half.transaction_id,
            expected_topic: None,
            enforce_producer_group: true,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_max_offset("tx-topic", 0), 0);

    // 5.x Pop -> ChangeInvisibleDuration -> Expire -> Revive -> Pop again -> Ack
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-pop".into(),
            topic: "pop-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"pop-revive-msg"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();

    let pop1 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-pop".into(),
            topic: "pop-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 10_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(pop1.items.len(), 1);
    let handle1 = pop1.items[0].receipt_handle.clone();

    // Shorten invisible time to 80ms so Revive worker fires promptly
    let handle2 = broker
        .change_invisible_duration("cg-pop", "pop-topic", &handle1, 80)
        .unwrap();
    assert_ne!(handle1, handle2);
    // Old handle is invalidated
    assert!(broker.ack_message("cg-pop", "pop-topic", &handle1).is_err());

    // Long-poll pop waits for Revive worker to re-enqueue into %RETRY%cg-pop
    let pop2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-pop".into(),
            topic: "pop-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 5_000,
            poll_time_ms: 2_000,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(pop2.items.len(), 1);
    assert_eq!(pop2.items[0].message.body, Bytes::from_static(b"pop-revive-msg"));
    assert_eq!(pop2.items[0].message.reconsume_times, 1);

    broker
        .ack_message("cg-pop", "pop-topic", &pop2.items[0].receipt_handle)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn hash_index_multi_segment_query_time_range_and_recovery() {
    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage_opts = BrokerStorageOptions {
        hash_index_config: HashIndexConfig {
            hash_slot_num: 16,
            max_index_num: 6,
            max_files: 64,
        },
        cq_entries_per_segment: 64,
    };

    let (t_before_late, uniq_early, offset_id_late) = {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker =
            RocketMqBroker::open_with_storage_options(&cfg, Arc::clone(&storage), storage_opts)
                .unwrap();

        let mut early_uniq = String::new();
        for i in 0..4 {
            let mut props = BTreeMap::new();
            props.insert(PROPERTY_KEYS.into(), format!("shared-key batch-early k-{i}"));
            let res = broker
                .put_message(PutMessageRequest {
                    producer_group: "pg-idx".into(),
                    topic: "idx-topic".into(),
                    default_topic: None,
                    default_topic_queue_nums: None,
                    queue_id: Some(0),
                    sys_flag: 0,
                    flag: 0,
                    born_timestamp: now_millis() as i64,
                    born_host: born_addr(),
                    reconsume_times: 0,
                    body: Bytes::from(format!("early-{i}")),
                    properties: props,
                })
                .await
                .unwrap();
            if i == 0 {
                early_uniq = res.msg_id;
            }
        }

        tokio::time::sleep(Duration::from_millis(30)).await;
        let split_ts = now_millis() as i64;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut last_offset_id = String::new();
        for i in 0..3 {
            let mut props = BTreeMap::new();
            props.insert(PROPERTY_KEYS.into(), format!("shared-key batch-late l-{i}"));
            let res = broker
                .put_message(PutMessageRequest {
                    producer_group: "pg-idx".into(),
                    topic: "idx-topic".into(),
                    default_topic: None,
                    default_topic_queue_nums: None,
                    queue_id: Some(0),
                    sys_flag: 0,
                    flag: 0,
                    born_timestamp: now_millis() as i64,
                    born_host: born_addr(),
                    reconsume_times: 0,
                    body: Bytes::from(format!("late-{i}")),
                    properties: props,
                })
                .await
                .unwrap();
            last_offset_id = res.offset_msg_id;
        }

        // Multiple .hidx segments must have rolled.
        assert!(
            broker.hash_index_file_count() >= 3,
            "expected >= 3 rolled .hidx segments, got {}",
            broker.hash_index_file_count()
        );

        // Zero unbounded key index growth in redb!
        assert!(
            storage
                .meta_kv()
                .scan_prefix(KvNamespace::RocketMqMeta, b"uniq_idx/")
                .unwrap()
                .is_empty()
        );
        assert!(
            storage
                .meta_kv()
                .scan_prefix(KvNamespace::RocketMqMeta, b"key_idx/")
                .unwrap()
                .is_empty()
        );

        // Query across all rolled segments.
        let all_shared = broker
            .query_messages_by_key("idx-topic", "shared-key", 16, 0, 0)
            .unwrap();
        assert_eq!(all_shared.len(), 7);

        // Respect maxNum limit.
        let limited = broker
            .query_messages_by_key("idx-topic", "shared-key", 3, 0, 0)
            .unwrap();
        assert_eq!(limited.len(), 3);

        // Exact millisecond time-range filtering across rolled segments.
        let only_late = broker
            .query_messages_by_key("idx-topic", "shared-key", 16, split_ts, i64::MAX)
            .unwrap();
        assert_eq!(only_late.len(), 3);
        assert!(only_late.iter().all(|m| m.body.starts_with(b"late-")));

        let only_early = broker
            .query_messages_by_key("idx-topic", "shared-key", 16, 1, split_ts)
            .unwrap();
        assert_eq!(only_early.len(), 4);
        assert!(only_early.iter().all(|m| m.body.starts_with(b"early-")));

        // VIEW_MESSAGE_BY_ID via UNIQ_KEY (with and without topic) and offsetMsgId.
        let by_uniq_scoped = broker
            .view_message_by_id(Some("idx-topic"), &early_uniq)
            .unwrap();
        assert_eq!(by_uniq_scoped.body, Bytes::from_static(b"early-0"));
        let by_uniq_global = broker.view_message_by_id(None, &early_uniq).unwrap();
        assert_eq!(by_uniq_global.body, Bytes::from_static(b"early-0"));
        let by_offset_id = broker.view_message_by_id(None, &last_offset_id).unwrap();
        assert_eq!(by_offset_id.body, Bytes::from_static(b"late-2"));

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
        (split_ts, early_uniq, last_offset_id)
    };

    // Wipe index/ directory completely and verify CommitLog -> HashIndexLog rebuild on restart!
    fs::remove_dir_all(cfg.rocketmq_data_dir().join("index")).unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker =
        RocketMqBroker::open_with_storage_options(&cfg, Arc::clone(&storage), storage_opts)
            .unwrap();

    let rebuilt_all = broker
        .query_messages_by_key("idx-topic", "shared-key", 16, 0, 0)
        .unwrap();
    assert_eq!(rebuilt_all.len(), 7);
    let rebuilt_late = broker
        .query_messages_by_key("idx-topic", "shared-key", 16, t_before_late, i64::MAX)
        .unwrap();
    assert_eq!(rebuilt_late.len(), 3);
    assert_eq!(
        broker.view_message_by_id(None, &uniq_early).unwrap().body,
        Bytes::from_static(b"early-0")
    );
    assert_eq!(
        broker
            .view_message_by_id(None, &offset_id_late)
            .unwrap()
            .body,
        Bytes::from_static(b"late-2")
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn retention_gc_reclaims_commitlog_hash_index_and_consumequeue() {
    let dir = tempdir().unwrap();
    let mut cfg = make_test_config(dir.path());
    cfg.storage.segment_size = ByteSize(64 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(64 * 1024);
    cfg.validate().unwrap();

    let storage_opts = BrokerStorageOptions {
        hash_index_config: HashIndexConfig {
            hash_slot_num: 8,
            max_index_num: 4,
            max_files: 64,
        },
        cq_entries_per_segment: 4,
    };

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker =
        RocketMqBroker::open_with_storage_options(&cfg, Arc::clone(&storage), storage_opts)
            .unwrap();

    // Write 10 messages of 20 KiB each (~200 KiB > 3 CommitLog segments, >= 3 CQ segments, >= 5 .hidx segments).
    let payload = Bytes::from(vec![b'X'; 20 * 1024]);
    for i in 0..10 {
        let mut props = BTreeMap::new();
        props.insert(PROPERTY_KEYS.into(), format!("gc-k-{i}"));
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-gc".into(),
                topic: "gc-topic".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: payload.clone(),
                properties: props,
            })
            .await
            .unwrap();
    }

    let idx_files_before = broker.hash_index_file_count();
    assert!(idx_files_before >= 4);
    assert_eq!(broker.runtime_stats().commit_log_min_offset, 0);
    assert_eq!(broker.get_min_offset("gc-topic", 0), 0);

    // Let sealed segments age past retention threshold, then append 1 fresh message to active segment.
    tokio::time::sleep(Duration::from_millis(40)).await;
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-gc".into(),
            topic: "gc-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"fresh-surviving-msg"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();

    let deleted = broker
        .run_retention_gc(Duration::from_millis(20))
        .await
        .unwrap();
    assert!(deleted >= 3, "expected CommitLog+HashIndex+CQ deletions, got {deleted}");
    assert!(
        broker.runtime_stats().commit_log_min_offset > 0,
        "CommitLog min_offset must advance after retention GC"
    );
    assert!(
        broker.hash_index_file_count() < idx_files_before,
        "expired HashIndexLog segments must be deleted"
    );
    assert!(
        broker.get_min_offset("gc-topic", 0) >= 4,
        "ConsumeQueue min_index must advance past expired CommitLog entries, got {}",
        broker.get_min_offset("gc-topic", 0)
    );

    // Fresh message at tail remains readable.
    let tail_offset = broker.get_max_offset("gc-topic", 0) - 1;
    let pull = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-gc".into(),
            topic: "gc-topic".into(),
            queue_id: 0,
            queue_offset: tail_offset,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
        })
        .await
        .unwrap();
    assert_eq!(pull.status, PullStatus::Found);
    assert_eq!(pull.messages[0].body, Bytes::from_static(b"fresh-surviving-msg"));

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn strict_fifo_pop_serializes_same_message_group_until_ack_or_revive() {
    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    for body in ["fifo-msg-1", "fifo-msg-2", "fifo-msg-3"] {
        let mut props = BTreeMap::new();
        props.insert(PROPERTY_SHARDING_KEY.into(), "order-group-42".into());
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-fifo".into(),
                topic: "fifo-topic".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from(body),
                properties: props,
            })
            .await
            .unwrap();
    }

    // 1st Pop asks for up to 8 messages, MUST receive ONLY msg1 because msg2 shares MessageGroup!
    let pop1 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 10_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(pop1.items.len(), 1);
    assert_eq!(pop1.items[0].message.body, Bytes::from_static(b"fifo-msg-1"));
    assert_eq!(pop1.rest_num, 2);

    // 2nd Pop BEFORE Acking msg1 MUST return empty (msg2 strictly blocked!).
    let blocked = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 10_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert!(blocked.items.is_empty());

    // Ack msg1 -> immediately unlocks MessageGroup -> 2nd Pop delivers ONLY msg2 (msg3 still blocked!).
    broker
        .ack_message("cg-fifo", "fifo-topic", &pop1.items[0].receipt_handle)
        .unwrap();
    let pop2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 100, // Short invisible timeout to test Revive lock release
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(pop2.items.len(), 1);
    assert_eq!(pop2.items[0].message.body, Bytes::from_static(b"fifo-msg-2"));

    // Do NOT ack msg2; wait for invisible timeout + Revive worker.
    // Revive MUST re-deliver msg2 FIRST (never letting msg3 overtake msg2!).
    let pop2_revived = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 5_000,
            poll_time_ms: 2_000,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(pop2_revived.items.len(), 1);
    assert_eq!(
        pop2_revived.items[0].message.body,
        Bytes::from_static(b"fifo-msg-2")
    );
    assert_eq!(pop2_revived.items[0].message.reconsume_times, 1);

    // Ack revived msg2 -> msg3 is finally delivered!
    broker
        .ack_message(
            "cg-fifo",
            "fifo-topic",
            &pop2_revived.items[0].receipt_handle,
        )
        .unwrap();
    let pop3 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-fifo".into(),
            topic: "fifo-topic".into(),
            queue_id: 0,
            max_msg_nums: 8,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(pop3.items.len(), 1);
    assert_eq!(pop3.items[0].message.body, Bytes::from_static(b"fifo-msg-3"));
    broker
        .ack_message("cg-fifo", "fifo-topic", &pop3.items[0].receipt_handle)
        .unwrap();

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn lmq_multi_dispatch_writes_once_and_recovers_on_restart() {
    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());

    let expected_phy_offset = {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let mut props = BTreeMap::new();
        props.insert(
            PROPERTY_INNER_MULTI_DISPATCH.into(),
            "%LMQ%room-101,%LMQ%room-202".into(),
        );
        let put_res = broker
            .put_message(PutMessageRequest {
                producer_group: "pg-lmq".into(),
                topic: "mqtt-root".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"lmq-broadcast-event"),
                properties: props,
            })
            .await
            .unwrap();

        // LMQ queues must NOT bloat user topic table.
        let user_topics: Vec<String> = broker
            .all_topics()
            .into_iter()
            .map(|t| t.topic_name)
            .collect();
        assert!(user_topics.contains(&"mqtt-root".to_string()));
        assert!(!user_topics.iter().any(|t| t.starts_with("%LMQ%")));

        // Pull from primary topic and BOTH %LMQ% queues -> exact same CommitLog physical_offset (written ONCE!).
        for target in ["mqtt-root", "%LMQ%room-101", "%LMQ%room-202"] {
            let pull = broker
                .pull_message(PullMessageRequest {
                    consumer_group: "cg-lmq".into(),
                    topic: target.into(),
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
            assert_eq!(pull.status, PullStatus::Found);
            assert_eq!(pull.messages.len(), 1);
            assert_eq!(
                pull.messages[0].body,
                Bytes::from_static(b"lmq-broadcast-event")
            );
            assert_eq!(pull.messages[0].physical_offset, put_res.commit_log_offset);
        }

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
        put_res.commit_log_offset
    };

    // Wipe consumequeue/ and verify CommitLog replay restores BOTH primary topic and all %LMQ% queues.
    fs::remove_dir_all(cfg.rocketmq_data_dir().join("consumequeue")).unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    for target in ["mqtt-root", "%LMQ%room-101", "%LMQ%room-202"] {
        let pull = broker
            .pull_message(PullMessageRequest {
                consumer_group: "cg-lmq".into(),
                topic: target.into(),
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
        assert_eq!(pull.status, PullStatus::Found);
        assert_eq!(pull.messages[0].physical_offset, expected_phy_offset);
    }

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn sync_replication_hook_and_apply_replicated_command_converges_follower() {
    let dir_leader = tempdir().unwrap();
    let dir_follower = tempdir().unwrap();
    let cfg_leader = make_test_config(dir_leader.path());
    let cfg_follower = make_test_config(dir_follower.path());

    let storage_leader = Arc::new(StorageHub::open(&cfg_leader).unwrap());
    let storage_follower = Arc::new(StorageHub::open(&cfg_follower).unwrap());
    let leader = RocketMqBroker::open(&cfg_leader, Arc::clone(&storage_leader)).unwrap();
    let follower = RocketMqBroker::open(&cfg_follower, Arc::clone(&storage_follower)).unwrap();

    // Capture metadata commands emitted by leader and ensure follower never re-emits hooks.
    let meta_cmds: Arc<Mutex<Vec<RocketReplicatedCommand>>> = Arc::new(Mutex::new(Vec::new()));
    let meta_cmds_ref = Arc::clone(&meta_cmds);
    leader.set_meta_replication_hook(Some(Arc::new(move |cmd| {
        meta_cmds_ref.lock().push(cmd);
        Ok(())
    })));

    let follower_hook_fired = Arc::new(AtomicBool::new(false));
    let follower_flag = Arc::clone(&follower_hook_fired);
    follower.set_meta_replication_hook(Some(Arc::new(move |_| {
        follower_flag.store(true, Ordering::SeqCst);
        Ok(())
    })));

    let fail_sync = Arc::new(AtomicBool::new(false));
    let fail_sync_ref = Arc::clone(&fail_sync);
    let follower_sync = Arc::clone(&follower);
    leader.set_sync_data_commit_hook(Some(Arc::new(move |cmd| {
        let should_fail = fail_sync_ref.load(Ordering::Acquire);
        let follower_target = Arc::clone(&follower_sync);
        Box::pin(async move {
            if should_fail {
                return Err(RustMqError::Io(std::io::Error::other(
                    "simulated raft quorum failure",
                )));
            }
            // Verify serde round-trip (as sent over Multi-Raft log).
            let encoded = serde_json::to_vec(&cmd)
                .map_err(|e| RustMqError::Protocol(e.to_string()))?;
            let decoded: RocketReplicatedCommand = serde_json::from_slice(&encoded)
                .map_err(|e| RustMqError::Protocol(e.to_string()))?;
            follower_target.apply_replicated_command(decoded).await
        })
    })));

    // 1. Metadata ops + synchronous replicated message put.
    leader
        .upsert_topic(TopicConfig::new("replicated-orders", 4, 4))
        .unwrap();
    let mut sg = SubscriptionGroupConfig::default_for_group("cg-repl");
    sg.retry_max_times = 7;
    leader.upsert_subscription_group(sg).unwrap();

    // Fail-fast check: when sync commit hook fails, put_message fails and writes nothing locally or remotely.
    fail_sync.store(true, Ordering::Release);
    assert!(
        leader
            .put_message(PutMessageRequest {
                producer_group: "pg-repl".into(),
                topic: "replicated-orders".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(2),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"must-not-commit"),
                properties: BTreeMap::new(),
            })
            .await
            .is_err()
    );
    assert_eq!(leader.get_max_offset("replicated-orders", 2), 0);
    assert_eq!(follower.get_max_offset("replicated-orders", 2), 0);

    // Re-enable sync quorum commit -> leader returns SEND_OK only after follower commits!
    fail_sync.store(false, Ordering::Release);
    let mut props = BTreeMap::new();
    props.insert(PROPERTY_KEYS.into(), "repl-key-1".into());
    props.insert(PROPERTY_TAGS.into(), "ReplTag".into());
    leader
        .put_message(PutMessageRequest {
            producer_group: "pg-repl".into(),
            topic: "replicated-orders".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(2),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"replicated-body-1"),
            properties: props,
        })
        .await
        .unwrap();

    leader
        .update_consumer_offset("cg-repl", "replicated-orders", 2, 1)
        .unwrap();

    // Replay captured metadata commands onto follower.
    let pending_meta: Vec<RocketReplicatedCommand> = meta_cmds.lock().drain(..).collect();
    assert!(!pending_meta.is_empty());
    for cmd in pending_meta {
        follower.apply_replicated_command(cmd).await.unwrap();
    }

    // Follower converged identically without firing its own replication hook!
    assert!(!follower_hook_fired.load(Ordering::SeqCst));
    assert_eq!(
        follower.get_topic("replicated-orders").unwrap().read_queue_nums,
        4
    );
    assert_eq!(
        follower
            .get_subscription_group("cg-repl")
            .unwrap()
            .retry_max_times,
        7
    );
    assert_eq!(
        follower.query_consumer_offset("cg-repl", "replicated-orders", 2),
        Some(1)
    );
    let follower_msgs = follower
        .query_messages_by_key("replicated-orders", "repl-key-1", 4, 0, 0)
        .unwrap();
    assert_eq!(follower_msgs.len(), 1);
    assert_eq!(
        follower_msgs[0].body,
        Bytes::from_static(b"replicated-body-1")
    );

    // Replicate topic & group deletion.
    leader.delete_topic("replicated-orders").unwrap();
    leader.delete_subscription_group("cg-repl").unwrap();
    let delete_cmds: Vec<RocketReplicatedCommand> = meta_cmds.lock().drain(..).collect();
    for cmd in delete_cmds {
        follower.apply_replicated_command(cmd).await.unwrap();
    }
    assert!(follower.get_topic("replicated-orders").is_none());
    assert!(follower.get_subscription_group("cg-repl").is_none());
    assert!(!follower_hook_fired.load(Ordering::SeqCst));

    leader.shutdown().await.unwrap();
    follower.shutdown().await.unwrap();
    storage_leader.shutdown().await.unwrap();
    storage_follower.shutdown().await.unwrap();
}

#[tokio::test]
async fn topic_dot_group_slash_property_delimiters_and_pop_tx_ownership_enforced() {
    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1) Topic "." and group containing "/" must be rejected.
    assert!(
        broker.upsert_topic(TopicConfig::new(".", 1, 1)).is_err(),
        "topic '.' must be rejected"
    );
    assert!(
        broker.ensure_subscription_group("bad/group").is_err(),
        "group containing '/' must be rejected"
    );

    // 2) Message properties containing wire delimiters (\x01 or \x02) must be rejected.
    let mut bad_props = BTreeMap::new();
    bad_props.insert("k".into(), "v\x02TRAN_MSG\x01true".into());
    assert!(
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg".into(),
                topic: "prop-topic".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"bad"),
                properties: bad_props,
            })
            .await
            .is_err(),
        "properties with wire separator bytes must be rejected"
    );

    // 3) Pop ack / change_invisible_duration / forward_to_dlq must reject empty or mismatched group/topic.
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg".into(),
            topic: "own-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"msg"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    let pop = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-owner".into(),
            topic: "own-topic".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 10_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    let rh = pop.items[0].receipt_handle.clone();
    assert!(
        broker.ack_message("", "", &rh).is_err(),
        "ack_message with empty group/topic must fail"
    );
    assert!(
        broker.change_invisible_duration("", "", &rh, 5_000).is_err(),
        "change_invisible_duration with empty group/topic must fail"
    );
    assert!(
        broker.forward_to_dlq("cg-attacker", "own-topic", &rh).await.is_err(),
        "forward_to_dlq with mismatched group must fail"
    );
    assert!(
        broker.forward_to_dlq("", "", &rh).await.is_err(),
        "forward_to_dlq with empty group/topic must fail"
    );
    // Legitimate owner can still ack!
    broker.ack_message("cg-owner", "own-topic", &rh).unwrap();

    // 4) end_transaction with wrong producer_group must fail and preserve the half tx.
    let half = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-real".into(),
            topic: "tx-own-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"secret-tx"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    assert!(
        broker
            .end_transaction(EndTransactionRequest {
                producer_group: "pg-attacker".into(),
                tran_state_table_offset: half.queue_offset,
                commit_log_offset: half.commit_log_offset,
                commit_or_rollback: TransactionCommitState::Rollback,
                from_transaction_check: false,
                msg_id: Some(half.msg_id.clone()),
                transaction_id: half.transaction_id.clone(),
                expected_topic: None,
                enforce_producer_group: true,
            })
            .await
            .is_err(),
        "end_transaction with mismatched producer_group must fail"
    );
    // Empty producer_group with enforce_producer_group=true must also fail!
    assert!(
        broker
            .end_transaction(EndTransactionRequest {
                producer_group: String::new(),
                tran_state_table_offset: half.queue_offset,
                commit_log_offset: half.commit_log_offset,
                commit_or_rollback: TransactionCommitState::Rollback,
                from_transaction_check: false,
                msg_id: Some(half.msg_id.clone()),
                transaction_id: half.transaction_id.clone(),
                expected_topic: None,
                enforce_producer_group: true,
            })
            .await
            .is_err(),
        "end_transaction with empty producer_group must fail when enforce_producer_group=true"
    );
    // Mismatched expected_topic must fail even when enforce_producer_group=false (gRPC topic spoofing)!
    assert!(
        broker
            .end_transaction(EndTransactionRequest {
                producer_group: "different-grpc-client-id".into(),
                tran_state_table_offset: half.queue_offset,
                commit_log_offset: half.commit_log_offset,
                commit_or_rollback: TransactionCommitState::Commit,
                from_transaction_check: true,
                msg_id: Some(half.msg_id.clone()),
                transaction_id: half.transaction_id.clone(),
                expected_topic: Some("public-spoof-topic".into()),
                enforce_producer_group: false,
            })
            .await
            .is_err(),
        "end_transaction with mismatched expected_topic must fail"
    );
    // Legitimate owner can still commit!
    broker
        .end_transaction(EndTransactionRequest {
            producer_group: "pg-real".into(),
            tran_state_table_offset: half.queue_offset,
            commit_log_offset: half.commit_log_offset,
            commit_or_rollback: TransactionCommitState::Commit,
            from_transaction_check: false,
            msg_id: Some(half.msg_id),
            transaction_id: half.transaction_id,
            expected_topic: Some("tx-own-topic".into()),
            enforce_producer_group: true,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_max_offset("tx-own-topic", 0), 1);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn rocket_core_tx_id_lookup_multi_topic_pop_retry_client_registry_reset_and_delete() {
    use rustmq_core_rocket::constants::PROPERTY_TRANSACTION_PREPARED;
    use rustmq_core_rocket::types::{
        ClientHeartbeat, ConsumerGroupHeartbeat, MessageQueue, SubscriptionData,
    };

    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1) Half tx #1 sits at commit_log_offset 0; end_transaction targeting tx #2 by transaction_id
    //    (with commit_log_offset=0) MUST commit tx #2, NOT tx #1!
    let mut tx_props = BTreeMap::new();
    tx_props.insert(PROPERTY_TRANSACTION_PREPARED.into(), "true".into());
    let half1 = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-tx".into(),
            topic: "tx-topic-1".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"tx1-body"),
            properties: tx_props.clone(),
        })
        .await
        .unwrap();
    assert_eq!(half1.commit_log_offset, 0);

    let half2 = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-tx".into(),
            topic: "tx-topic-2".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"tx2-body"),
            properties: tx_props,
        })
        .await
        .unwrap();
    assert!(half2.commit_log_offset > 0);

    broker
        .end_transaction(EndTransactionRequest {
            producer_group: "pg-tx".into(),
            tran_state_table_offset: -1,
            commit_log_offset: 0,
            commit_or_rollback: TransactionCommitState::Commit,
            from_transaction_check: false,
            msg_id: Some(half2.msg_id.clone()),
            transaction_id: half2.transaction_id.clone(),
            expected_topic: Some("tx-topic-2".into()),
            enforce_producer_group: true,
        })
        .await
        .unwrap();
    assert_eq!(
        broker.get_max_offset("tx-topic-2", 0),
        1,
        "tx #2 must be committed when targeted by transaction_id/msg_id"
    );
    assert_eq!(
        broker.get_max_offset("tx-topic-1", 0),
        0,
        "tx #1 at commit_log_offset=0 must NOT be mistakenly committed"
    );

    // 2) Multi-topic Pop retry: popping topic-a from %RETRY%{group} must NOT skip topic-b's retries!
    for (topic, body) in [("multi-a", &b"body-a"[..]), ("multi-b", &b"body-b"[..])] {
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-m".into(),
                topic: topic.into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::copy_from_slice(body),
                properties: BTreeMap::new(),
            })
            .await
            .unwrap();
    }
    // Pop multi-b FIRST so its retry checkpoint expires FIRST and lands at offset 0 of %RETRY%cg-multi!
    let pb = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-multi".into(),
            topic: "multi-b".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 100,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(pb.items.len(), 1);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let pa = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-multi".into(),
            topic: "multi-a".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 100,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(pa.items.len(), 1);

    // Wait for both checkpoints to revive into %RETRY%cg-multi (multi-b at offset 0, multi-a at offset 1).
    tokio::time::sleep(Duration::from_millis(350)).await;

    // Pop multi-a first, then pop multi-b: BOTH must receive their retried messages!
    let ra = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-multi".into(),
            topic: "multi-a".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(ra.items.len(), 1, "multi-a must receive its revived retry");
    assert_eq!(ra.items[0].message.body, Bytes::from_static(b"body-a"));

    let rb = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-multi".into(),
            topic: "multi-b".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(
        rb.items.len(),
        1,
        "multi-b retry must NOT be skipped when multi-a scanned %RETRY%cg-multi"
    );
    assert_eq!(rb.items[0].message.body, Bytes::from_static(b"body-b"));

    // 3) reset_consumer_offset must also reset pop_offsets so Pop consumers re-read from 0.
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-r".into(),
            topic: "reset-pop".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"reset-me"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    let p1 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-reset".into(),
            topic: "reset-pop".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(p1.items.len(), 1);
    broker
        .ack_message("cg-reset", "reset-pop", &p1.items[0].receipt_handle)
        .unwrap();
    broker
        .reset_consumer_offset("cg-reset", "reset-pop", 0)
        .unwrap();
    let p2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-reset".into(),
            topic: "reset-pop".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(
        p2.items.len(),
        1,
        "reset_consumer_offset must reset pop_offsets as well as pull offsets"
    );

    // 4) unregister_client with producer_group=Some, consumer_group=None must NOT drop consumer group or MQ locks.
    let mq = MessageQueue {
        topic: "reset-pop".into(),
        broker_name: broker.broker_name().into(),
        queue_id: 0,
    };
    broker.record_heartbeat(&ClientHeartbeat {
        client_id: "shared-cid".into(),
        client_addr: "127.0.0.1:40001".into(),
        language: "RUST".into(),
        version: 1,
        producer_groups: vec!["pg-only".into()],
        consumer_groups: vec![ConsumerGroupHeartbeat {
            group_name: "cg-keep".into(),
            consume_type: "CONSUME_PASSIVELY".into(),
            message_model: "CLUSTERING".into(),
            consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
            subscriptions: vec![SubscriptionData {
                topic: "reset-pop".into(),
                sub_string: "*".into(),
                expression_type: "TAG".into(),
                tags_set: std::collections::HashSet::new(),
                code_set: std::collections::HashSet::new(),
                sub_version: 1,
            }],
        }],
    });
    let locked = broker.lock_batch_mq("cg-keep", "shared-cid", std::slice::from_ref(&mq));
    assert!(locked.contains(&mq));
    broker.unregister_client("shared-cid", Some("pg-only"), None);
    assert!(
        broker
            .consumer_ids_by_group("cg-keep")
            .contains(&"shared-cid".to_string()),
        "unregistering only producer group must keep consumer group registration intact"
    );
    let steal = broker.lock_batch_mq("cg-keep", "other-cid", std::slice::from_ref(&mq));
    assert!(
        steal.is_empty(),
        "unregistering only producer group must NOT release consumer MQ locks"
    );

    // 5) delete_topic removes consumequeue directory AND clears stale offsets/pop_offsets/checkpoints
    //    so recreating the topic delivers offset 0 cleanly instead of skipping the first N messages.
    let cq_dir = cfg.rocketmq_data_dir().join("consumequeue").join("reset-pop");
    assert!(cq_dir.exists());
    broker.delete_topic("reset-pop").unwrap();
    assert!(
        !cq_dir.exists(),
        "delete_topic must remove on-disk ConsumeQueue directory"
    );
    assert_eq!(
        broker.query_consumer_offset("cg-reset", "reset-pop", 0),
        None,
        "delete_topic must clear topic consumer offsets"
    );
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-reset".into(),
            topic: "reset-pop".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"recreated-msg-0"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    let p_recreated = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-reset".into(),
            topic: "reset-pop".into(),
            queue_id: 0,
            max_msg_nums: 4,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(
        p_recreated.items.len(),
        1,
        "recreated topic must deliver message at offset 0 rather than skipping via stale pop_offset"
    );
    assert_eq!(p_recreated.items[0].message.body.as_ref(), b"recreated-msg-0");

    broker.update_broker_config(BTreeMap::from([(
        "autoCreateSubscriptionGroup".into(),
        "false".into(),
    )]));
    assert!(
        broker
            .pop_message(PopMessageRequest {
                consumer_group: "never-created-cg".into(),
                topic: "multi-a".into(),
                queue_id: 0,
                max_msg_nums: 1,
                invisible_time_ms: 1_000,
                poll_time_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
                order: false,
            })
            .await
            .is_err(),
        "pop_message must fail when autoCreateSubscriptionGroup=false and group does not exist"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn delete_retry_topic_releases_fifo_locks_and_clears_retry_pop_offsets() {
    use rustmq_core_rocket::constants::{PROPERTY_RETRY_TOPIC, PROPERTY_SHARDING_KEY, retry_topic};

    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let group = "cg-fifo-retry-del";
    let topic = "orders-fifo-del";
    let retry_t = retry_topic(group);

    let mut main_props = BTreeMap::new();
    main_props.insert(PROPERTY_SHARDING_KEY.into(), "mg-1".into());
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-fifo".into(),
            topic: topic.into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"main-after-retry"),
            properties: main_props,
        })
        .await
        .unwrap();

    // Put a revived FIFO retry message directly into %RETRY%{group} (queue 0, offset 0).
    let mut retry_props = BTreeMap::new();
    retry_props.insert(PROPERTY_SHARDING_KEY.into(), "mg-1".into());
    retry_props.insert(PROPERTY_RETRY_TOPIC.into(), topic.into());
    broker
        .put_message(PutMessageRequest {
            producer_group: group.into(),
            topic: retry_t.clone(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 1,
            body: Bytes::from_static(b"retry-1"),
            properties: retry_props.clone(),
        })
        .await
        .unwrap();

    // Pop in FIFO mode: prioritizes %RETRY%{group}, acquires pop_fifo_locks[(group, topic, "mg-1")]
    // and advances pop_offsets[(group, "%RETRY%...#orders-fifo-del", 0)] to 1.
    let popped_retry = broker
        .pop_message(PopMessageRequest {
            consumer_group: group.into(),
            topic: topic.into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 60_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(popped_retry.items.len(), 1);
    assert_eq!(popped_retry.items[0].message.body.as_ref(), b"retry-1");

    // Delete %RETRY%{group} while the FIFO retry checkpoint & lock are active!
    broker.delete_topic(&retry_t).unwrap();

    // Put retry-2 into the recreated %RETRY%{group} at fresh CQ offset 0.
    broker
        .put_message(PutMessageRequest {
            producer_group: group.into(),
            topic: retry_t.clone(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 1,
            body: Bytes::from_static(b"retry-2"),
            properties: retry_props,
        })
        .await
        .unwrap();

    // Must NOT deadlock on stale pop_fifo_locks AND must NOT skip offset 0 via stale pop_offsets!
    let popped_after = broker
        .pop_message(PopMessageRequest {
            consumer_group: group.into(),
            topic: topic.into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(
        popped_after.items.len(),
        1,
        "deleting %RETRY% topic must release FIFO locks and clear retry pop_offsets"
    );
    assert_eq!(popped_after.items[0].message.body.as_ref(), b"retry-2");
    broker
        .ack_message(group, topic, &popped_after.items[0].receipt_handle)
        .unwrap();

    // After acking retry-2, the primary queue FIFO message for "mg-1" must also proceed cleanly.
    let popped_main = broker
        .pop_message(PopMessageRequest {
            consumer_group: group.into(),
            topic: topic.into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: true,
        })
        .await
        .unwrap();
    assert_eq!(popped_main.items.len(), 1);
    assert_eq!(popped_main.items[0].message.body.as_ref(), b"main-after-retry");

    // Deleting normal topic "orders" must NOT wipe pop_offsets of unrelated topic "orders#v2"!
    for t in ["orders", "orders#v2"] {
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-hash".into(),
                topic: t.into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from(format!("msg-{t}")),
                properties: BTreeMap::new(),
            })
            .await
            .unwrap();
    }
    let popped_v2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-hash".into(),
            topic: "orders#v2".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(popped_v2.items.len(), 1);
    // Keep popped_v2 in-flight (invisible for 5s, not yet acked so offsets has not advanced).
    // Deleting unrelated topic "orders" must NOT wipe pop_offsets of "orders#v2" and cause duplicate pop!
    broker.delete_topic("orders").unwrap();
    let re_pop_v2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-hash".into(),
            topic: "orders#v2".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(
        re_pop_v2.items.len(),
        0,
        "deleting topic 'orders' must NOT reset pop_offsets of unrelated topic 'orders#v2'"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn rocket_core_fixes_staging_lmq_reply_uniq_pop_filter_stall_ack_watermark_and_dlq_origin() {
    use rustmq_core_rocket::constants::{
        PROPERTY_DLQ_ORIGIN_TOPIC, PROPERTY_INNER_MULTI_DISPATCH, PROPERTY_MESSAGE_REPLY_TO_CLIENT,
        PROPERTY_TIMER_DELAY_MS, PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
        SYS_FLAG_TRANSACTION_PREPARED_TYPE, dlq_topic, retry_topic,
    };

    let dir = tempdir().unwrap();
    let mut cfg = make_test_config(dir.path());
    cfg.rocketmq.enable_lmq = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker
        .upsert_topic(TopicConfig::new("stage.topic", 1, 1))
        .unwrap();

    // 1) Half-tx and delayed writes must NOT dispatch to LMQ, fire reply push, or index #UNIQ# before commit/due!
    let (reply_tx, mut reply_rx) = tokio::sync::mpsc::unbounded_channel();
    broker.register_client_push_channel("waiter-client".into(), reply_tx);

    let mut half_props = BTreeMap::new();
    half_props.insert(
        PROPERTY_INNER_MULTI_DISPATCH.into(),
        "%LMQ%staging-leak".into(),
    );
    half_props.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "waiter-client".into());
    half_props.insert(
        PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
        "UNIQ-HALF-1".into(),
    );
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-stage".into(),
            topic: "stage.topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"uncommitted-half"),
            properties: half_props,
        })
        .await
        .unwrap();

    let mut delay_props = BTreeMap::new();
    delay_props.insert(
        PROPERTY_INNER_MULTI_DISPATCH.into(),
        "%LMQ%staging-leak".into(),
    );
    delay_props.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "waiter-client".into());
    delay_props.insert(
        PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
        "UNIQ-DELAY-1".into(),
    );
    delay_props.insert(PROPERTY_TIMER_DELAY_MS.into(), "60000".into());
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-stage".into(),
            topic: "stage.topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"future-delay"),
            properties: delay_props,
        })
        .await
        .unwrap();

    assert!(
        reply_rx.try_recv().is_err(),
        "half-tx/delayed staging writes must NOT fire request-reply pushback prematurely"
    );
    let lmq_pull = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-lmq".into(),
            topic: "%LMQ%staging-leak".into(),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 10,
            sys_flag: 0,
            commit_offset: -1,
            filter: SubscriptionFilter::Tag("*".into()),
            suspend_timeout_ms: 0,
        })
        .await
        .unwrap();
    assert!(
        lmq_pull.messages.is_empty(),
        "half-tx/delayed staging writes must NOT dispatch to LMQ prematurely"
    );
    assert!(
        broker.view_message_by_id(None, "UNIQ-HALF-1").is_err(),
        "uncommitted half-tx must NOT be indexed under #UNIQ#"
    );

    // 2) pop_message with limit=1 & poll_time_ms=2000 must scan past >8 filtered-out messages immediately.
    broker
        .upsert_topic(TopicConfig::new("filter.stall.topic", 1, 1))
        .unwrap();
    for i in 0..15 {
        let mut props = BTreeMap::new();
        props.insert(PROPERTY_TAGS.into(), "SKIP".into());
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-f".into(),
                topic: "filter.stall.topic".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from(format!("skip-{i}")),
                properties: props,
            })
            .await
            .unwrap();
    }
    let mut match_props = BTreeMap::new();
    match_props.insert(PROPERTY_TAGS.into(), "MATCH".into());
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-f".into(),
            topic: "filter.stall.topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"found-me"),
            properties: match_props,
        })
        .await
        .unwrap();

    let start = std::time::Instant::now();
    let popped = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-filter".into(),
            topic: "filter.stall.topic".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 2_000,
            filter: SubscriptionFilter::Tag("MATCH".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(popped.items.len(), 1);
    assert_eq!(popped.items[0].message.body, Bytes::from_static(b"found-me"));
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "pop_message must not stall in long-poll when matching message lies beyond limit*8 filtered entries"
    );

    // 3) Out-of-order ack_message (ack offset 1, then ack offset 0) must converge consumer offset to 2!
    broker
        .upsert_topic(TopicConfig::new("ooo.ack.topic", 1, 1))
        .unwrap();
    for b in [b"m0", b"m1"] {
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-ooo".into(),
                topic: "ooo.ack.topic".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b),
                properties: BTreeMap::new(),
            })
            .await
            .unwrap();
    }
    let pop2 = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-ooo".into(),
            topic: "ooo.ack.topic".into(),
            queue_id: 0,
            max_msg_nums: 2,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(pop2.items.len(), 2);
    // Ack offset 1 FIRST, then offset 0 SECOND.
    broker
        .ack_message("cg-ooo", "ooo.ack.topic", &pop2.items[1].receipt_handle)
        .unwrap();
    broker
        .ack_message("cg-ooo", "ooo.ack.topic", &pop2.items[0].receipt_handle)
        .unwrap();
    assert_eq!(
        broker.query_consumer_offset("cg-ooo", "ooo.ack.topic", 0),
        Some(2),
        "out-of-order acks must converge committed consumer offset to 2"
    );

    // 4) forward_to_dlq on a revived message invoked with %RETRY% as topic must record real logical topic
    //    in DLQ_ORIGIN_TOPIC.
    broker
        .upsert_topic(TopicConfig::new("dlq.origin.topic", 1, 1))
        .unwrap();
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-dlq".into(),
            topic: "dlq.origin.topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"revive-then-dlq"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();
    let p_init = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dlq-orig".into(),
            topic: "dlq.origin.topic".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 120,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(p_init.items.len(), 1);
    // Wait for revive worker to move it into %RETRY%cg-dlq-orig.
    tokio::time::sleep(Duration::from_millis(260)).await;
    let p_revived = broker
        .pop_message(PopMessageRequest {
            consumer_group: "cg-dlq-orig".into(),
            topic: "dlq.origin.topic".into(),
            queue_id: 0,
            max_msg_nums: 1,
            invisible_time_ms: 5_000,
            poll_time_ms: 0,
            filter: SubscriptionFilter::Tag("*".into()),
            order: false,
        })
        .await
        .unwrap();
    assert_eq!(p_revived.items.len(), 1);
    let rt = retry_topic("cg-dlq-orig");
    broker
        .forward_to_dlq("cg-dlq-orig", &rt, &p_revived.items[0].receipt_handle)
        .await
        .unwrap();
    let dlq_msgs = broker
        .pull_message(PullMessageRequest {
            consumer_group: "admin-dlq".into(),
            topic: dlq_topic("cg-dlq-orig"),
            queue_id: 0,
            queue_offset: 0,
            max_msg_nums: 4,
            sys_flag: 0,
            commit_offset: -1,
            filter: SubscriptionFilter::Tag("*".into()),
            suspend_timeout_ms: 0,
        })
        .await
        .unwrap();
    assert_eq!(dlq_msgs.messages.len(), 1);
    assert_eq!(
        dlq_msgs.messages[0]
            .properties
            .get(PROPERTY_DLQ_ORIGIN_TOPIC)
            .map(String::as_str),
        Some("dlq.origin.topic"),
        "forward_to_dlq must record logical ck.topic, not %RETRY% source_topic"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn rocket_core_recovery_2pc_batch_perms_config_cleanup_and_client_registry() {
    use rustmq_core_rocket::constants::{
        PERM_WRITE, PROPERTY_RETRY_TOPIC, PROPERTY_TRANSACTION_PREPARED,
        PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, RMQ_SYS_TRANS_HALF_TOPIC,
    };
    use rustmq_core_rocket::types::{
        BatchMessageItem, ClientHeartbeat, ConsumerGroupHeartbeat, PutBatchRequest,
        SubscriptionData,
    };

    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());

    // 1) Deleted topic must NOT resurrect on CommitLog replay, and clean restart must preserve last_update_ms > 0.
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        broker
            .upsert_topic(TopicConfig::new("live.t", 1, 1))
            .unwrap();
        broker
            .upsert_topic(TopicConfig::new("ephemeral.t", 1, 1))
            .unwrap();
        for t in ["live.t", "ephemeral.t"] {
            broker
                .put_message(PutMessageRequest {
                    producer_group: "pg-r".into(),
                    topic: t.into(),
                    default_topic: None,
                    default_topic_queue_nums: None,
                    queue_id: Some(0),
                    sys_flag: 0,
                    flag: 0,
                    born_timestamp: now_millis() as i64,
                    born_host: born_addr(),
                    reconsume_times: 0,
                    body: Bytes::from_static(b"payload"),
                    properties: BTreeMap::new(),
                })
                .await
                .unwrap();
        }
        broker.delete_topic("ephemeral.t").unwrap();
        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Force CommitLog replay by removing consumequeue/ and reopening.
    fs::remove_dir_all(cfg.rocketmq_data_dir().join("consumequeue")).unwrap();
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        assert!(
            !cfg.rocketmq_data_dir()
                .join("consumequeue")
                .join("ephemeral.t")
                .exists(),
            "deleted topic CQ dir must NOT be resurrected during CommitLog recovery"
        );
        assert_eq!(broker.get_max_offset("live.t", 0), 1);

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Clean restart must restore non-zero last_update_timestamp on existing queues.
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let stats = broker.topic_stats("live.t").unwrap();
        let ts = stats.values().next().unwrap().last_update_timestamp;
        assert!(
            ts > 0,
            "clean restart must populate last_update_timestamp from existing ConsumeQueue tail, got {ts}"
        );

        // 2) find_half_tx_offset: strict AND matching + commit_log_offset disambiguation on duplicate UNIQ_KEY.
        broker
            .upsert_topic(TopicConfig::new("tx.dup.a", 1, 1))
            .unwrap();
        broker
            .upsert_topic(TopicConfig::new("tx.dup.b", 1, 1))
            .unwrap();
        let mut dup_props = BTreeMap::new();
        dup_props.insert(
            PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
            "DUP-UNIQ-1".into(),
        );
        let half_a = broker
            .put_message(PutMessageRequest {
                producer_group: "pg-dup".into(),
                topic: "tx.dup.a".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"half-a"),
                properties: dup_props.clone(),
            })
            .await
            .unwrap();
        let half_b = broker
            .put_message(PutMessageRequest {
                producer_group: "pg-dup".into(),
                topic: "tx.dup.b".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"half-b"),
                properties: dup_props,
            })
            .await
            .unwrap();

        // Bogus transaction_id paired with valid msg_id MUST be rejected!
        assert!(
            broker
                .end_transaction(EndTransactionRequest {
                    producer_group: "pg-dup".into(),
                    tran_state_table_offset: half_b.queue_offset,
                    commit_log_offset: 0,
                    commit_or_rollback: TransactionCommitState::Commit,
                    from_transaction_check: false,
                    msg_id: Some(half_b.msg_id.clone()),
                    transaction_id: Some("BOGUS-TX-ID".into()),
                    expected_topic: None,
                    enforce_producer_group: true,
                })
                .await
                .is_err(),
            "end_transaction with mismatched transaction_id + valid msg_id must fail"
        );
        // Exact commit_log_offset for half_b must commit half_b (tx.dup.b), NOT half_a!
        broker
            .end_transaction(EndTransactionRequest {
                producer_group: "pg-dup".into(),
                tran_state_table_offset: half_b.queue_offset,
                commit_log_offset: half_b.commit_log_offset,
                commit_or_rollback: TransactionCommitState::Commit,
                from_transaction_check: false,
                msg_id: Some(half_b.msg_id.clone()),
                transaction_id: half_b.transaction_id.clone(),
                expected_topic: None,
                enforce_producer_group: true,
            })
            .await
            .unwrap();
        assert_eq!(broker.get_max_offset("tx.dup.b", 0), 1);
        assert_eq!(broker.get_max_offset("tx.dup.a", 0), 0);

        // Deleting tx.dup.a before committing half_a must fail and NOT recreate consumequeue/tx.dup.a.
        broker.delete_topic("tx.dup.a").unwrap();
        assert!(
            broker
                .end_transaction(EndTransactionRequest {
                    producer_group: "pg-dup".into(),
                    tran_state_table_offset: half_a.queue_offset,
                    commit_log_offset: half_a.commit_log_offset,
                    commit_or_rollback: TransactionCommitState::Commit,
                    from_transaction_check: false,
                    msg_id: Some(half_a.msg_id.clone()),
                    transaction_id: half_a.transaction_id.clone(),
                    expected_topic: None,
                    enforce_producer_group: true,
                })
                .await
                .is_err(),
            "committing half-tx to a deleted topic must fail"
        );
        assert!(
            !cfg.rocketmq_data_dir()
                .join("consumequeue")
                .join("tx.dup.a")
                .exists(),
            "failed commit to deleted topic must not recreate CQ dir"
        );

        // 3) PERM_READ, consume_enable=false, autoCreateSubscriptionGroup=false, update_broker_config validation, put_kv_config '/' guard.
        let mut wo_topic = TopicConfig::new("writeonly.t", 1, 1);
        wo_topic.perm = PERM_WRITE;
        broker.upsert_topic(wo_topic).unwrap();
        assert!(matches!(
            broker
                .pull_message(PullMessageRequest {
                    consumer_group: "cg-wo".into(),
                    topic: "writeonly.t".into(),
                    queue_id: 0,
                    queue_offset: 0,
                    max_msg_nums: 1,
                    sys_flag: 0,
                    commit_offset: -1,
                    suspend_timeout_ms: 0,
                    filter: SubscriptionFilter::Tag("*".into()),
                })
                .await,
            Err(BrokerError::NoPermission(_))
        ));
        assert!(matches!(
            broker
                .pop_message(PopMessageRequest {
                    consumer_group: "cg-wo".into(),
                    topic: "writeonly.t".into(),
                    queue_id: 0,
                    max_msg_nums: 1,
                    invisible_time_ms: 5_000,
                    poll_time_ms: 0,
                    filter: SubscriptionFilter::Tag("*".into()),
                    order: false,
                })
                .await,
            Err(BrokerError::NoPermission(_))
        ));

        let mut disabled_sg = SubscriptionGroupConfig::default_for_group("cg-disabled");
        disabled_sg.consume_enable = false;
        broker.upsert_subscription_group(disabled_sg).unwrap();
        assert!(matches!(
            broker
                .pull_message(PullMessageRequest {
                    consumer_group: "cg-disabled".into(),
                    topic: "live.t".into(),
                    queue_id: 0,
                    queue_offset: 0,
                    max_msg_nums: 1,
                    sys_flag: 0,
                    commit_offset: -1,
                    suspend_timeout_ms: 0,
                    filter: SubscriptionFilter::Tag("*".into()),
                })
                .await,
            Err(BrokerError::NoPermission(_))
        ));

        broker.update_broker_config(BTreeMap::from([
            ("autoCreateSubscriptionGroup".into(), "false".into()),
            ("autoCreateTopicEnable".into(), "not-a-bool".into()),
            ("fileReservedTime".into(), "0".into()),
        ]));
        let props = broker.get_broker_config_properties();
        assert_eq!(props.get("autoCreateTopicEnable").map(String::as_str), Some("true"));
        assert_ne!(props.get("fileReservedTime").map(String::as_str), Some("0"));
        assert!(matches!(
            broker
                .pull_message(PullMessageRequest {
                    consumer_group: "cg-never-created".into(),
                    topic: "live.t".into(),
                    queue_id: 0,
                    queue_offset: 0,
                    max_msg_nums: 1,
                    sys_flag: 0,
                    commit_offset: -1,
                    suspend_timeout_ms: 0,
                    filter: SubscriptionFilter::Tag("*".into()),
                })
                .await,
            Err(BrokerError::QueryNotFound(_))
        ));
        assert!(matches!(
            broker.update_consumer_offset("cg-never-created", "live.t", 0, 1),
            Err(BrokerError::QueryNotFound(_))
        ));
        broker.update_broker_config(BTreeMap::from([(
            "autoCreateSubscriptionGroup".into(),
            "true".into(),
        )]));

        assert!(
            broker.put_kv_config("bad/ns", "k", "v").is_err(),
            "put_kv_config must reject '/' in namespace"
        );

        // 4) put_batch_messages rejects TX/Delay flags & writes contiguously; send_msg_back strips TRAN_MSG & ignores spoofed origin_topic.
        broker
            .upsert_topic(TopicConfig::new("batch.t", 1, 1))
            .unwrap();
        assert!(
            broker
                .put_batch_messages(PutBatchRequest {
                    producer_group: "pg-b".into(),
                    topic: "batch.t".into(),
                    default_topic: None,
                    default_topic_queue_nums: None,
                    queue_id: Some(0),
                    sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
                    born_timestamp: now_millis() as i64,
                    born_host: born_addr(),
                    items: vec![BatchMessageItem {
                        flag: 0,
                        body: Bytes::from_static(b"bad-tx-batch"),
                        properties: BTreeMap::new(),
                    }],
                })
                .await
                .is_err(),
            "put_batch_messages must reject transaction flag"
        );
        let mut delay_item_props = BTreeMap::new();
        delay_item_props.insert(PROPERTY_DELAY_TIME_LEVEL.into(), "1".into());
        assert!(
            broker
                .put_batch_messages(PutBatchRequest {
                    producer_group: "pg-b".into(),
                    topic: "batch.t".into(),
                    default_topic: None,
                    default_topic_queue_nums: None,
                    queue_id: Some(0),
                    sys_flag: 0,
                    born_timestamp: now_millis() as i64,
                    born_host: born_addr(),
                    items: vec![BatchMessageItem {
                        flag: 0,
                        body: Bytes::from_static(b"bad-delay-batch"),
                        properties: delay_item_props,
                    }],
                })
                .await
                .is_err(),
            "put_batch_messages must reject delay properties"
        );
        assert_eq!(broker.get_max_offset("batch.t", 0), 0);

        let batch_res = broker
            .put_batch_messages(PutBatchRequest {
                producer_group: "pg-b".into(),
                topic: "batch.t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                items: (0..4)
                    .map(|i| BatchMessageItem {
                        flag: 0,
                        body: Bytes::from(format!("b-{i}")),
                        properties: BTreeMap::new(),
                    })
                    .collect(),
            })
            .await
            .unwrap();
        let batch_offsets: Vec<i64> = batch_res.iter().map(|r| r.queue_offset).collect();
        assert_eq!(batch_offsets, vec![0, 1, 2, 3]);

        // send_msg_back must prefer orig.topic over spoofed origin_topic and strip TRAN_MSG.
        let half_before = broker.get_max_offset(RMQ_SYS_TRANS_HALF_TOPIC, 0);
        let mut spoof_source_props = BTreeMap::new();
        spoof_source_props.insert(PROPERTY_TRANSACTION_PREPARED.into(), "false".into());
        let sent = broker
            .put_message(PutMessageRequest {
                producer_group: "pg-sb".into(),
                topic: "batch.t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"for-send-back"),
                properties: spoof_source_props,
            })
            .await
            .unwrap();
        broker
            .send_msg_back(SendMsgBackRequest {
                group: "cg-sb".into(),
                commit_log_offset: sent.commit_log_offset,
                delay_level: 1,
                origin_msg_id: None,
                origin_topic: Some("spoofed.topic".into()),
                max_reconsume_times: Some(3),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        let sb_pull = broker
            .pull_message(PullMessageRequest {
                consumer_group: "cg-sb".into(),
                topic: retry_topic("cg-sb"),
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
        assert_eq!(sb_pull.messages.len(), 1);
        assert_eq!(
            sb_pull.messages[0]
                .properties
                .get(PROPERTY_RETRY_TOPIC)
                .map(String::as_str),
            Some("batch.t"),
            "send_msg_back must preserve real orig.topic instead of untrusted req.origin_topic"
        );
        assert_eq!(
            broker.get_max_offset(RMQ_SYS_TRANS_HALF_TOPIC, 0),
            half_before
        );

        // 5) delete_subscription_group cleans offsets, checkpoints, FIFO locks, and %RETRY% topic.
        let mut fifo_props = BTreeMap::new();
        fifo_props.insert(PROPERTY_SHARDING_KEY.into(), "mg-cleanup".into());
        broker
            .put_message(PutMessageRequest {
                producer_group: "pg-del".into(),
                topic: "live.t".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                flag: 0,
                born_timestamp: now_millis() as i64,
                born_host: born_addr(),
                reconsume_times: 0,
                body: Bytes::from_static(b"fifo-msg"),
                properties: fifo_props,
            })
            .await
            .unwrap();
        let popped = broker
            .pop_message(PopMessageRequest {
                consumer_group: "cg-del-clean".into(),
                topic: "live.t".into(),
                queue_id: 0,
                max_msg_nums: 2,
                invisible_time_ms: 30_000,
                poll_time_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
                order: true,
            })
            .await
            .unwrap();
        assert!(!popped.items.is_empty());
        broker
            .update_consumer_offset("cg-del-clean", "live.t", 0, 1)
            .unwrap();
        broker.delete_subscription_group("cg-del-clean").unwrap();
        assert_eq!(
            broker.query_consumer_offset("cg-del-clean", "live.t", 0),
            None,
            "delete_subscription_group must clear consumer offsets"
        );
        assert!(
            broker.get_topic(&retry_topic("cg-del-clean")).is_none(),
            "delete_subscription_group must delete %RETRY% topic"
        );
        // Recreating same group must pop cleanly from offset 0 without FIFO lock deadlock!
        let repopped = broker
            .pop_message(PopMessageRequest {
                consumer_group: "cg-del-clean".into(),
                topic: "live.t".into(),
                queue_id: 0,
                max_msg_nums: 2,
                invisible_time_ms: 5_000,
                poll_time_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
                order: true,
            })
            .await
            .unwrap();
        assert!(
            !repopped.items.is_empty(),
            "recreated subscription group must not deadlock on leaked FIFO locks or stale pop_offsets"
        );

        // 6) ClientRegistry removes stale subscriptions on updated heartbeat and clears offline groups immediately.
        broker.record_heartbeat(&ClientHeartbeat {
            client_id: "c-sub-1".into(),
            client_addr: "127.0.0.1:41001".into(),
            language: "RUST".into(),
            version: 1,
            producer_groups: Vec::new(),
            consumer_groups: vec![ConsumerGroupHeartbeat {
                group_name: "cg-reg".into(),
                consume_type: "CONSUME_PASSIVELY".into(),
                message_model: "CLUSTERING".into(),
                consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                subscriptions: vec![
                    SubscriptionData {
                        topic: "sub.a".into(),
                        sub_string: "*".into(),
                        expression_type: "TAG".into(),
                        tags_set: Default::default(),
                        code_set: Default::default(),
                        sub_version: 1,
                    },
                    SubscriptionData {
                        topic: "sub.b".into(),
                        sub_string: "*".into(),
                        expression_type: "TAG".into(),
                        tags_set: Default::default(),
                        code_set: Default::default(),
                        sub_version: 1,
                    },
                ],
            }],
        });
        assert!(
            broker
                .query_topic_consume_by_who("sub.a")
                .contains(&"cg-reg".to_string())
        );
        broker.record_heartbeat(&ClientHeartbeat {
            client_id: "c-sub-1".into(),
            client_addr: "127.0.0.1:41001".into(),
            language: "RUST".into(),
            version: 1,
            producer_groups: Vec::new(),
            consumer_groups: vec![ConsumerGroupHeartbeat {
                group_name: "cg-reg".into(),
                consume_type: "CONSUME_PASSIVELY".into(),
                message_model: "CLUSTERING".into(),
                consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                subscriptions: vec![SubscriptionData {
                    topic: "sub.b".into(),
                    sub_string: "*".into(),
                    expression_type: "TAG".into(),
                    tags_set: Default::default(),
                    code_set: Default::default(),
                    sub_version: 2,
                }],
            }],
        });
        assert!(
            !broker
                .query_topic_consume_by_who("sub.a")
                .contains(&"cg-reg".to_string()),
            "ClientRegistry must drop unsubscribed topics on refreshed heartbeat"
        );
        broker.unregister_client("c-sub-1", None, Some("cg-reg"));
        assert!(
            broker.consumer_connection("cg-reg").is_none(),
            "consumer_connection must not return offline/empty groups after unregister_client"
        );

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn unchanged_consumer_offset_skips_redundant_replication_hook() {
    use std::sync::atomic::AtomicUsize;

    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("offset.dedup", 2, 2))
        .unwrap();
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_counter = Arc::clone(&hook_calls);
    broker.set_meta_replication_hook(Some(Arc::new(move |cmd| {
        if matches!(cmd, RocketReplicatedCommand::UpdateOffset { .. }) {
            hook_counter.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    })));

    broker
        .update_consumer_offset("cg-dedup", "offset.dedup", 0, 10)
        .unwrap();
    assert_eq!(hook_calls.load(Ordering::SeqCst), 1);

    // Repeating the exact same offset must skip redundant KV write + replication emission.
    broker
        .update_consumer_offset("cg-dedup", "offset.dedup", 0, 10)
        .unwrap();
    assert_eq!(
        hook_calls.load(Ordering::SeqCst),
        1,
        "unchanged offset must skip redundant persistence and replication"
    );

    // Advancing to a new offset must persist and emit normally.
    broker
        .update_consumer_offset("cg-dedup", "offset.dedup", 0, 11)
        .unwrap();
    assert_eq!(hook_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        broker.query_consumer_offset("cg-dedup", "offset.dedup", 0),
        Some(11)
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn r3_self_review_rocket_group_validation_batch_reencode_and_lmq_recovery() {
    use rustmq_core_rocket::MessageExt;
    use rustmq_core_rocket::constants::PROPERTY_INNER_MULTI_DISPATCH;
    use rustmq_storage::{CONSUME_QUEUE_ENTRY_SIZE, ConsumeQueueEntry, FixedIndexLog};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::AtomicUsize;

    let dir = tempdir().unwrap();
    let mut cfg = make_test_config(dir.path());
    cfg.rocketmq.enable_lmq = true;
    cfg.rocketmq.broker_listen_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19911);
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1) upsert_subscription_group must reject out-of-range retry_queue_nums BEFORE persisting
    //    to meta_kv, inserting into sub_groups, or emitting a replication command.
    let repl_count = Arc::new(AtomicUsize::new(0));
    let repl_counter = Arc::clone(&repl_count);
    broker.set_meta_replication_hook(Some(Arc::new(move |_| {
        repl_counter.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })));
    let mut bad_group = SubscriptionGroupConfig::default_for_group("cg-invalid-retry");
    bad_group.retry_queue_nums = 2000;
    assert!(
        matches!(
            broker.upsert_subscription_group(bad_group),
            Err(BrokerError::InvalidArgument(_))
        ),
        "retry_queue_nums > 1024 must be rejected up front"
    );
    assert!(
        broker.get_subscription_group("cg-invalid-retry").is_none(),
        "invalid subscription group must not be inserted into sub_groups"
    );
    assert_eq!(
        repl_count.load(Ordering::SeqCst),
        0,
        "invalid subscription group must not emit replication commands"
    );
    broker.set_meta_replication_hook(None);

    // 2) apply_replicated_command(ReplicateBatch) must re-encode mutated follower store_host &
    //    local queue_offset into the follower CommitLog rather than writing unmodified leader bytes.
    broker
        .upsert_topic(TopicConfig::new("batch.repl.t", 1, 1))
        .unwrap();
    let leader_host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 99)), 10911);
    let make_leader_wire = |body: &[u8], qoff: i64| -> Vec<u8> {
        let msg = MessageExt {
            topic: "batch.repl.t".into(),
            queue_id: 0,
            flag: 0,
            queue_offset: qoff,
            physical_offset: 9999,
            sys_flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            store_timestamp: now_millis() as i64,
            store_host: leader_host,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: Bytes::copy_from_slice(body),
            body_crc: 0,
            properties: BTreeMap::new(),
        };
        msg.encode().unwrap().to_vec()
    };
    broker
        .apply_replicated_command(RocketReplicatedCommand::ReplicateBatch {
            topic: "batch.repl.t".into(),
            queue_id: 0,
            wire_messages: vec![
                make_leader_wire(b"repl-0", 77),
                make_leader_wire(b"repl-1", 88),
            ],
        })
        .await
        .unwrap();
    let pulled = broker
        .pull_message(PullMessageRequest {
            consumer_group: "cg-repl".into(),
            topic: "batch.repl.t".into(),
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
    assert_eq!(pulled.messages.len(), 2);
    assert_eq!(pulled.messages[0].queue_offset, 0);
    assert_eq!(pulled.messages[1].queue_offset, 1);
    assert_eq!(
        pulled.messages[0].store_host, cfg.rocketmq.broker_listen_addr,
        "replicated batch must persist follower store_host on disk"
    );
    assert_eq!(
        pulled.messages[1].store_host, cfg.rocketmq.broker_listen_addr,
        "replicated batch must persist follower store_host on disk"
    );

    // 3) Out-of-order `%LMQ%` ConsumeQueue entries must survive both retention GC and crash recovery.
    broker
        .upsert_topic(TopicConfig::new("lmq.src", 1, 1))
        .unwrap();
    let mut lmq_props = BTreeMap::new();
    lmq_props.insert(PROPERTY_INNER_MULTI_DISPATCH.into(), "%LMQ%fanin".into());
    let r1 = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-lmq".into(),
            topic: "lmq.src".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"lmq-m1"),
            properties: lmq_props.clone(),
        })
        .await
        .unwrap();
    let r2 = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-lmq".into(),
            topic: "lmq.src".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: born_addr(),
            reconsume_times: 0,
            body: Bytes::from_static(b"lmq-m2"),
            properties: lmq_props,
        })
        .await
        .unwrap();
    assert!(r1.commit_log_offset < r2.commit_log_offset);

    // Shut down, simulate a crash where `%LMQ%fanin` CQ only has the LATER physical offset (r2)
    // written while the EARLIER physical offset (r1) was lost before CQ flush, and clear the clean
    // shutdown marker so recovery scans CommitLog.
    broker.shutdown().await.unwrap();
    let lmq_cq_dir = dir
        .path()
        .join("rocketmq")
        .join("consumequeue")
        .join("%LMQ%fanin")
        .join("0");
    std::fs::remove_dir_all(&lmq_cq_dir).unwrap();
    {
        let cq = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(&lmq_cq_dir, 64).unwrap();
        let entry_r2 = ConsumeQueueEntry {
            commit_log_offset: r2.commit_log_offset,
            size: 128,
            tags_code: 0,
        };
        cq.append(&entry_r2.to_bytes()).unwrap();
    }
    storage
        .meta_kv()
        .delete(
            rustmq_storage::KvNamespace::RocketMqMeta,
            b"meta/clean_commit_offset",
        )
        .unwrap();
    storage.shutdown().await.unwrap();
    drop(broker);
    drop(storage);

    // Reopen broker: recovery MUST restore r1 into `%LMQ%fanin` even though r2 (higher offset)
    // was already at the tail of `%LMQ%fanin`, and must NOT duplicate r2.
    let storage2 = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker2 = RocketMqBroker::open(&cfg, Arc::clone(&storage2)).unwrap();
    let _ = broker2
        .run_retention_gc(Duration::from_secs(3600))
        .await
        .unwrap();

    let lmq_pull = broker2
        .pull_message(PullMessageRequest {
            consumer_group: "cg-lmq".into(),
            topic: "%LMQ%fanin".into(),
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
    let bodies: Vec<&[u8]> = lmq_pull.messages.iter().map(|m| m.body.as_ref()).collect();
    assert_eq!(
        bodies.len(),
        2,
        "non-monotonic %LMQ% recovery must restore r1 without duplicating r2; got {bodies:?}"
    );
    assert!(bodies.contains(&b"lmq-m1".as_slice()));
    assert!(bodies.contains(&b"lmq-m2".as_slice()));

    broker2.shutdown().await.unwrap();
    storage2.shutdown().await.unwrap();
}

#[tokio::test]
async fn put_batch_messages_raw_and_pull_message_raw_cover_fast_filter_truncate_and_fallback() {
    use rustmq_core_rocket::{
        BatchMessageItem, MessageExt, PullMessageRequest, PullStatus, PutBatchRawRequest,
        SubscriptionFilter, encode_batch_messages,
    };

    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1. Clean raw batch fast path with tags, KEYS, and generated UNIQ_KEY.
    let mut p1 = BTreeMap::new();
    p1.insert("TAGS".into(), "TagA".into());
    p1.insert("KEYS".into(), "k1 k2".into());
    p1.insert("score".into(), "10".into());
    let mut p2 = BTreeMap::new();
    p2.insert("TAGS".into(), "TagB".into());
    p2.insert("UNIQ_KEY".into(), "U_BATCH_2".into());
    p2.insert("score".into(), "20".into());
    let raw_body = encode_batch_messages(&[
        BatchMessageItem {
            flag: 0,
            body: Bytes::from_static(b"batch-raw-1"),
            properties: p1,
        },
        BatchMessageItem {
            flag: 0,
            body: Bytes::from_static(b"batch-raw-2"),
            properties: p2,
        },
    ])
    .unwrap();

    let res = broker
        .put_batch_messages_raw(PutBatchRawRequest {
            producer_group: "pg-raw".into(),
            topic: "raw-batch-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            born_timestamp: 1_700_000_000_000,
            born_host: "127.0.0.1:42000".parse().unwrap(),
            raw_body,
        })
        .await
        .unwrap();
    assert_eq!(res.message_count, 2);
    assert_eq!(res.queue_id, 0);
    assert_eq!(res.first_queue_offset, 0);
    assert_eq!(res.offset_msg_ids.split(',').count(), 2);

    // Read-Your-Writes query on KEYS and UNIQ_KEY from AsyncKeyIndexer.
    let by_key = broker
        .query_messages_by_key("raw-batch-topic", "k1", 8, 0, i64::MAX)
        .unwrap();
    assert_eq!(by_key.len(), 1);
    assert_eq!(by_key[0].body, Bytes::from_static(b"batch-raw-1"));
    let by_uniq = broker
        .view_message_by_id(None, "U_BATCH_2")
        .unwrap();
    assert_eq!(by_uniq.body, Bytes::from_static(b"batch-raw-2"));

    // 2. Fallback path triggered by forged internal property (stripped safely).
    let mut forged = BTreeMap::new();
    forged.insert("TAGS".into(), "TagC".into());
    forged.insert("REAL_TOPIC".into(), "forged-target".into());
    let forged_body = encode_batch_messages(&[BatchMessageItem {
        flag: 0,
        body: Bytes::from_static(b"batch-forged"),
        properties: forged,
    }])
    .unwrap();
    let res2 = broker
        .put_batch_messages_raw(PutBatchRawRequest {
            producer_group: "pg-raw".into(),
            topic: "raw-batch-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            born_timestamp: 1_700_000_000_001,
            born_host: "127.0.0.1:42000".parse().unwrap(),
            raw_body: forged_body,
        })
        .await
        .unwrap();
    assert_eq!(res2.first_queue_offset, 2);

    // 3. Reject delay property in raw batch.
    let mut delayed = BTreeMap::new();
    delayed.insert("DELAY".into(), "1".into());
    let delayed_body = encode_batch_messages(&[BatchMessageItem {
        flag: 0,
        body: Bytes::from_static(b"bad"),
        properties: delayed,
    }])
    .unwrap();
    assert!(
        broker
            .put_batch_messages_raw(PutBatchRawRequest {
                producer_group: "pg-raw".into(),
                topic: "raw-batch-topic".into(),
                default_topic: None,
                default_topic_queue_nums: None,
                queue_id: Some(0),
                sys_flag: 0,
                born_timestamp: 0,
                born_host: "127.0.0.1:42000".parse().unwrap(),
                raw_body: delayed_body,
            })
            .await
            .is_err()
    );

    // 4. pull_message_raw: wildcard (*), max_body_bytes truncation, Tag filter, SQL92 filter,
    //    NoMatchedMsg, NoNewMsg, OffsetIllegal.
    let all_raw = broker
        .pull_message_raw(
            PullMessageRequest {
                consumer_group: "cg-raw".into(),
                topic: "raw-batch-topic".into(),
                queue_id: 0,
                queue_offset: 0,
                max_msg_nums: 16,
                sys_flag: 0,
                commit_offset: -1,
                suspend_timeout_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
            },
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(all_raw.status, PullStatus::Found);
    assert_eq!(all_raw.message_count, 3);
    assert_eq!(all_raw.next_begin_offset, 3);
    let decoded_all = MessageExt::decode_many(&all_raw.body).unwrap();
    assert_eq!(decoded_all.len(), 3);
    assert!(!decoded_all[2].properties.contains_key("REAL_TOPIC"));
    assert_eq!(decoded_all[0].queue_offset, 0);
    assert_eq!(decoded_all[1].queue_offset, 1);

    // Tight max_body_bytes stops after 1st message and sets next_begin_offset = 1.
    let trunc = broker
        .pull_message_raw(
            PullMessageRequest {
                consumer_group: "cg-raw".into(),
                topic: "raw-batch-topic".into(),
                queue_id: 0,
                queue_offset: 0,
                max_msg_nums: 16,
                sys_flag: 0,
                commit_offset: -1,
                suspend_timeout_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
            },
            1,
        )
        .await
        .unwrap();
    assert_eq!(trunc.message_count, 1);
    assert_eq!(trunc.next_begin_offset, 1);

    // SQL92 filter on raw pull.
    let sql = broker
        .pull_message_raw(
            PullMessageRequest {
                consumer_group: "cg-raw".into(),
                topic: "raw-batch-topic".into(),
                queue_id: 0,
                queue_offset: 0,
                max_msg_nums: 16,
                sys_flag: 0,
                commit_offset: -1,
                suspend_timeout_ms: 0,
                filter: SubscriptionFilter::Sql92("score > 15".into()),
            },
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(sql.status, PullStatus::Found);
    assert_eq!(sql.message_count, 1);
    let decoded_sql = MessageExt::decode_many(&sql.body).unwrap();
    assert_eq!(decoded_sql[0].body, Bytes::from_static(b"batch-raw-2"));

    // NoMatchedMsg + NoNewMsg + OffsetIllegal.
    let nomatch = broker
        .pull_message_raw(
            PullMessageRequest {
                consumer_group: "cg-raw".into(),
                topic: "raw-batch-topic".into(),
                queue_id: 0,
                queue_offset: 0,
                max_msg_nums: 16,
                sys_flag: 0,
                commit_offset: -1,
                suspend_timeout_ms: 0,
                filter: SubscriptionFilter::Tag("NoSuchTag".into()),
            },
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(nomatch.status, PullStatus::NoMatchedMsg);
    assert_eq!(nomatch.next_begin_offset, 3);

    let nonew = broker
        .pull_message_raw(
            PullMessageRequest {
                consumer_group: "cg-raw".into(),
                topic: "raw-batch-topic".into(),
                queue_id: 0,
                queue_offset: 3,
                max_msg_nums: 16,
                sys_flag: 0,
                commit_offset: -1,
                suspend_timeout_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
            },
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(nonew.status, PullStatus::NoNewMsg);

    let illegal = broker
        .pull_message_raw(
            PullMessageRequest {
                consumer_group: "cg-raw".into(),
                topic: "raw-batch-topic".into(),
                queue_id: 0,
                queue_offset: 99,
                max_msg_nums: 16,
                sys_flag: 0,
                commit_offset: -1,
                suspend_timeout_ms: 0,
                filter: SubscriptionFilter::Tag("*".into()),
            },
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(illegal.status, PullStatus::OffsetIllegal);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_single_queue_puts_never_falsely_cancel() {
    let dir = tempdir().unwrap();
    let cfg = make_test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let mut handles = Vec::new();
    for t in 0..32u32 {
        let b = Arc::clone(&broker);
        handles.push(tokio::spawn(async move {
            for i in 0..25u32 {
                b.put_message(PutMessageRequest {
                    producer_group: "pg-race".into(),
                    topic: "race-topic".into(),
                    default_topic: None,
                    default_topic_queue_nums: None,
                    queue_id: Some(0),
                    sys_flag: 0,
                    flag: 0,
                    born_timestamp: 0,
                    born_host: "127.0.0.1:42000".parse().unwrap(),
                    reconsume_times: 0,
                    body: Bytes::from(format!("t{t}-m{i}")),
                    properties: BTreeMap::new(),
                })
                .await
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(broker.get_max_offset("race-topic", 0), 800);
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
