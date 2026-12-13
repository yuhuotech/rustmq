use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rustmq_common::{ByteSize, RustMqError, now_millis};
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions, ExchangeDeclareOptions,
    FieldTable, FieldValue, PolicyMeta, PublishRequest, QueueDeclareOptions, RabbitMqBroker,
    RmqCommand, RmqQuorumCommitHook, RuntimeParameter, StreamOffsetSpec, VHostMeta, reply_code,
    sign_hs256_jwt,
};
use rustmq_storage::StorageHub;
use serde_json::json;
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};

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

fn open_broker(cfg: &RustMqConfig) -> (Arc<StorageHub>, Arc<RabbitMqBroker>) {
    let storage = Arc::new(StorageHub::open(cfg).unwrap());
    let broker = RabbitMqBroker::open(cfg, Arc::clone(&storage)).unwrap();
    (storage, broker)
}

fn register_channel(
    broker: &RabbitMqBroker,
    vhost: &str,
    user: &str,
) -> (u64, u16, mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>) {
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: vhost.into(),
        user: user.into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 55000,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (tx, rx) = mpsc::unbounded_channel();
    broker.open_channel(conn_id, 1, tx).unwrap();
    (conn_id, 1, rx)
}

async fn recv_deliver(
    rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
) -> rustmq_core_rmq::DeliveredMessage {
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for delivery")
        .expect("channel closed");
    match ev {
        (_, _, ChannelEvent::Deliver(d)) => d,
        other => panic!("expected Deliver event, got {other:?}"),
    }
}

// =========================================================================
// 1. True Non-Destructive Stream Queue Engine (AMQP 0-9-1 + Stream API + Restart)
// =========================================================================

#[tokio::test]
async fn stream_queue_non_destructive_independent_consumers_and_restart_persistence() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());

    {
        let (storage, broker) = open_broker(&cfg);

        let mut args = FieldTable::new();
        args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
        broker
            .declare_queue(
                None,
                Some("guest"),
                "/",
                "events.stream",
                QueueDeclareOptions {
                    durable: true,
                    arguments: args,
                    ..Default::default()
                },
            )
            .unwrap();

        let notify = broker.stream_subscribe_notify("/", "events.stream").unwrap();
        let notified = Arc::new(AtomicBool::new(false));
        let notified_clone = Arc::clone(&notified);
        let waiter = tokio::spawn(async move {
            notify.notified().await;
            notified_clone.store(true, Ordering::SeqCst);
        });
        tokio::task::yield_now().await;

        // Publish 2 via AMQP 0-9-1 and 2 via direct stream_append (for port 5552 compatibility).
        let (pub_conn, pub_ch, _pub_rx) = register_channel(&broker, "/", "guest");
        for i in 0..2u64 {
            broker
                .basic_publish(
                    pub_conn,
                    pub_ch,
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "events.stream".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties {
                            message_id: Some(format!("msg-{i}")),
                            ..Default::default()
                        },
                        body: Bytes::from(format!("payload-{i}")),
                    },
                )
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("stream_subscribe_notify must wake on publish")
            .unwrap();
        assert!(notified.load(Ordering::SeqCst));

        let off2 = broker
            .stream_append(
                "/",
                "events.stream",
                BasicProperties {
                    message_id: Some("msg-2".into()),
                    ..Default::default()
                },
                Bytes::from_static(b"payload-2"),
            )
            .await
            .unwrap();
        assert_eq!(off2, 2);

        let off3 = broker
            .stream_append(
                "/",
                "events.stream",
                BasicProperties {
                    message_id: Some("msg-3".into()),
                    ..Default::default()
                },
                Bytes::from_static(b"payload-3"),
            )
            .await
            .unwrap();
        assert_eq!(off3, 3);

        // Verify stream_info & resolve_offset.
        let info = broker.stream_info("/", "events.stream").unwrap();
        assert_eq!(info.first_offset, 0);
        assert_eq!(info.next_offset, 4);
        assert!(info.total_bytes > 0);
        assert_eq!(
            broker
                .stream_resolve_offset("/", "events.stream", StreamOffsetSpec::First)
                .unwrap(),
            0
        );
        assert_eq!(
            broker
                .stream_resolve_offset("/", "events.stream", StreamOffsetSpec::Last)
                .unwrap(),
            3
        );
        assert_eq!(
            broker
                .stream_resolve_offset("/", "events.stream", StreamOffsetSpec::Next)
                .unwrap(),
            4
        );
        assert_eq!(
            broker
                .stream_resolve_offset("/", "events.stream", StreamOffsetSpec::Offset(2))
                .unwrap(),
            2
        );

        // Two independent AMQP 0-9-1 consumers: C1 from "first" (0..4), C2 from offset 2 (2..4).
        let (c1_conn, c1_ch, mut c1_rx) = register_channel(&broker, "/", "guest");
        let mut c1_args = FieldTable::new();
        c1_args.insert("x-stream-offset".into(), FieldValue::LongString("first".into()));
        broker
            .basic_consume(
                c1_conn,
                c1_ch,
                ConsumeOptions {
                    queue: "events.stream".into(),
                    consumer_tag: "c1".into(),
                    no_ack: false,
                    arguments: c1_args,
                    ..Default::default()
                },
            )
            .unwrap();

        let (c2_conn, c2_ch, mut c2_rx) = register_channel(&broker, "/", "guest");
        let mut c2_args = FieldTable::new();
        c2_args.insert("x-stream-offset".into(), FieldValue::LongLongInt(2));
        broker
            .basic_consume(
                c2_conn,
                c2_ch,
                ConsumeOptions {
                    queue: "events.stream".into(),
                    consumer_tag: "c2".into(),
                    no_ack: false,
                    arguments: c2_args,
                    ..Default::default()
                },
            )
            .unwrap();

        let mut c1_bodies = Vec::new();
        for expected_off in 0..4i64 {
            let d = recv_deliver(&mut c1_rx).await;
            assert_eq!(
                d.properties
                    .headers
                    .as_ref()
                    .and_then(|h| h.get("x-stream-offset"))
                    .and_then(FieldValue::as_i64),
                Some(expected_off)
            );
            c1_bodies.push(d.body);
            broker.basic_ack(c1_conn, c1_ch, d.delivery_tag, false).unwrap();
        }
        assert_eq!(
            c1_bodies,
            vec![
                Bytes::from_static(b"payload-0"),
                Bytes::from_static(b"payload-1"),
                Bytes::from_static(b"payload-2"),
                Bytes::from_static(b"payload-3"),
            ]
        );

        // Consumer 2 sees offsets 2 and 3 independently, even after Consumer 1 acked them!
        let d2 = recv_deliver(&mut c2_rx).await;
        assert_eq!(d2.body, Bytes::from_static(b"payload-2"));
        let d3 = recv_deliver(&mut c2_rx).await;
        assert_eq!(d3.body, Bytes::from_static(b"payload-3"));

        // Publish one more live message -> BOTH consumers receive offset 4!
        let off4 = broker
            .stream_append(
                "/",
                "events.stream",
                BasicProperties::default(),
                Bytes::from_static(b"payload-4"),
            )
            .await
            .unwrap();
        assert_eq!(off4, 4);
        assert_eq!(recv_deliver(&mut c1_rx).await.body, Bytes::from_static(b"payload-4"));
        assert_eq!(recv_deliver(&mut c2_rx).await.body, Bytes::from_static(b"payload-4"));

        // Persist named consumer offset checkpoint.
        assert_eq!(
            broker
                .stream_query_offset("/", "events.stream", "analytics-app")
                .unwrap(),
            None
        );
        broker
            .stream_store_offset("/", "events.stream", "analytics-app", 3)
            .unwrap();
        assert_eq!(
            broker
                .stream_query_offset("/", "events.stream", "analytics-app")
                .unwrap(),
            Some(3)
        );

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Restart from disk: verify stream entries and stored offset checkpoint survive!
    {
        let (storage, broker) = open_broker(&cfg);
        let info = broker.stream_info("/", "events.stream").unwrap();
        assert_eq!(info.first_offset, 0);
        assert_eq!(info.next_offset, 5);

        let batch = broker.stream_read_batch("/", "events.stream", 1, 3).unwrap();
        assert_eq!(batch.len(), 3);
        assert_eq!(batch[0].offset, 1);
        assert_eq!(batch[0].body, Bytes::from_static(b"payload-1"));
        assert_eq!(batch[2].offset, 3);
        assert_eq!(batch[2].body, Bytes::from_static(b"payload-3"));

        // Timestamp resolution against recovered index.
        let ts_of_2 = batch[1].timestamp_ms as i64;
        let resolved = broker
            .stream_resolve_offset("/", "events.stream", StreamOffsetSpec::Timestamp(ts_of_2))
            .unwrap();
        assert!(resolved <= 2);

        assert_eq!(
            broker
                .stream_query_offset("/", "events.stream", "analytics-app")
                .unwrap(),
            Some(3)
        );

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}

// =========================================================================
// 2. Quorum Queue Synchronous Majority Commit Hook + x-delivery-limit
// =========================================================================

#[tokio::test]
async fn quorum_queue_majority_commit_hook_and_delivery_limit_dlx() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (storage, broker) = open_broker(&cfg);

    // Setup DLX for poison message handling.
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "dlx.quorum",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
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
            "dlq.quorum",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "dlq.quorum",
            "dlx.quorum",
            "poison",
            FieldTable::new(),
        )
        .unwrap();

    // Declare Quorum Queue with x-delivery-limit = 3 and DLX.
    let mut q_args = FieldTable::new();
    q_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    q_args.insert("x-delivery-limit".into(), FieldValue::LongInt(3));
    q_args.insert(
        "x-dead-letter-exchange".into(),
        FieldValue::LongString("dlx.quorum".into()),
    );
    q_args.insert(
        "x-dead-letter-routing-key".into(),
        FieldValue::LongString("poison".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "orders.quorum",
            QueueDeclareOptions {
                durable: true,
                arguments: q_args,
                ..Default::default()
            },
        )
        .unwrap();

    // Install synchronous majority commit hook controlled by an async barrier + allow flag.
    let allow_commit = Arc::new(AtomicBool::new(true));
    let commit_gate = Arc::new(Notify::new());
    let hook_calls = Arc::new(AtomicUsize::new(0));

    let allow_c = Arc::clone(&allow_commit);
    let gate_c = Arc::clone(&commit_gate);
    let calls_c = Arc::clone(&hook_calls);
    let hook: RmqQuorumCommitHook = Arc::new(move |cmd: RmqCommand| {
        let allow = Arc::clone(&allow_c);
        let gate = Arc::clone(&gate_c);
        let calls = Arc::clone(&calls_c);
        Box::pin(async move {
            assert!(matches!(cmd, RmqCommand::Enqueue { ref queue, .. } if queue == "orders.quorum"));
            calls.fetch_add(1, Ordering::SeqCst);
            gate.notified().await;
            if allow.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(RustMqError::Protocol("raft majority quorum unavailable".into()))
            }
        })
    });
    broker.set_quorum_commit_hook(Some(hook));

    let (pub_conn, pub_ch, mut pub_rx) = register_channel(&broker, "/", "guest");
    broker.confirm_select(pub_conn, pub_ch).unwrap();

    // Spawn publish: Confirm.Ack MUST NOT arrive before majority commit gate opens!
    let b1 = Arc::clone(&broker);
    let pub_task = tokio::spawn(async move {
        b1.basic_publish(
            pub_conn,
            pub_ch,
            PublishRequest {
                exchange: String::new(),
                routing_key: "orders.quorum".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"quorum-ok"),
            },
        )
        .await
        .unwrap();
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(hook_calls.load(Ordering::SeqCst), 1);
    assert!(
        pub_rx.try_recv().is_err(),
        "ConfirmAck must wait for synchronous Raft majority commit"
    );

    // Release majority commit -> ConfirmAck arrives and message is enqueued!
    commit_gate.notify_one();
    pub_task.await.unwrap();
    assert!(matches!(
        pub_rx.recv().await,
        Some((1, _, ChannelEvent::ConfirmAck { delivery_tag: 1, .. }))
    ));
    assert_eq!(broker.get_queue_stats("/", "orders.quorum").unwrap().messages_ready, 1);

    // Now fail majority commit -> ConfirmNack arrives and message is NOT enqueued!
    allow_commit.store(false, Ordering::SeqCst);
    let b2 = Arc::clone(&broker);
    let fail_task = tokio::spawn(async move {
        b2.basic_publish(
            pub_conn,
            pub_ch,
            PublishRequest {
                exchange: String::new(),
                routing_key: "orders.quorum".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"quorum-fail"),
            },
        )
        .await
        .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    commit_gate.notify_one();
    fail_task.await.unwrap();
    assert!(matches!(
        pub_rx.recv().await,
        Some((1, _, ChannelEvent::ConfirmNack { delivery_tag: 2, .. }))
    ));
    assert_eq!(broker.get_queue_stats("/", "orders.quorum").unwrap().messages_ready, 1);

    // Non-confirm publish (management_publish) returns error when quorum commit fails!
    let b3 = Arc::clone(&broker);
    let mgmt_task = tokio::spawn(async move {
        b3.management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "orders.quorum".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"mgmt-fail"),
            },
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    commit_gate.notify_one();
    assert!(mgmt_task.await.unwrap().is_err());

    // Clear quorum hook and test x-delivery-limit = 3 dead-lettering after 3 failed deliveries.
    broker.set_quorum_commit_hook(None);

    let (con_conn, con_ch, mut con_rx) = register_channel(&broker, "/", "guest");
    broker
        .basic_consume(
            con_conn,
            con_ch,
            ConsumeOptions {
                queue: "orders.quorum".into(),
                consumer_tag: "q-consumer".into(),
                no_ack: false,
                ..Default::default()
            },
        )
        .unwrap();

    // Delivery 1: initial delivery (redelivered=false, no x-delivery-count).
    let d1 = recv_deliver(&mut con_rx).await;
    assert_eq!(d1.body, Bytes::from_static(b"quorum-ok"));
    assert!(!d1.redelivered);
    assert!(
        d1.properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-delivery-count"))
            .is_none()
    );
    broker
        .basic_nack(con_conn, con_ch, d1.delivery_tag, false, true)
        .await
        .unwrap();

    // Delivery 2: redelivered=true, x-delivery-count=1.
    let d2 = recv_deliver(&mut con_rx).await;
    assert!(d2.redelivered);
    assert_eq!(
        d2.properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-delivery-count"))
            .and_then(FieldValue::as_i64),
        Some(1)
    );
    broker
        .basic_nack(con_conn, con_ch, d2.delivery_tag, false, true)
        .await
        .unwrap();

    // Delivery 3: redelivered=true, x-delivery-count=2.
    let d3 = recv_deliver(&mut con_rx).await;
    assert!(d3.redelivered);
    assert_eq!(
        d3.properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-delivery-count"))
            .and_then(FieldValue::as_i64),
        Some(2)
    );
    broker
        .basic_nack(con_conn, con_ch, d3.delivery_tag, false, true)
        .await
        .unwrap();

    // Exceeded delivery_limit (3) -> NOT redelivered again; routed to DLQ with reason "delivery_limit"!
    assert!(con_rx.try_recv().is_err());
    assert_eq!(broker.get_queue_stats("/", "orders.quorum").unwrap().messages, 0);

    let (dlq_conn, dlq_ch, _dlq_rx) = register_channel(&broker, "/", "guest");
    let dlq_msg = broker
        .basic_get(dlq_conn, dlq_ch, "dlq.quorum", true)
        .await
        .unwrap()
        .expect("poison message must arrive in DLQ");
    assert_eq!(dlq_msg.body, Bytes::from_static(b"quorum-ok"));
    assert_eq!(
        dlq_msg
            .properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-last-death-reason"))
            .and_then(FieldValue::as_str),
        Some("delivery_limit")
    );

    // Also test policy-driven `delivery-limit` without DLX (drops message after limit).
    let mut pol_def = BTreeMap::new();
    pol_def.insert("delivery-limit".into(), json!(1));
    broker
        .put_policy(PolicyMeta {
            vhost: "/".into(),
            name: "drop-after-1".into(),
            pattern: "^pol-dl-.*".into(),
            apply_to: "queues".into(),
            priority: 10,
            definition: pol_def,
        })
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "pol-dl-q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "pol-dl-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"drop-me"),
            },
        )
        .await
        .unwrap();
    let got = broker
        .basic_get(dlq_conn, dlq_ch, "pol-dl-q", false)
        .await
        .unwrap()
        .unwrap();
    broker
        .basic_reject(dlq_conn, dlq_ch, got.delivery_tag, true)
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("/", "pol-dl-q").unwrap().messages, 0);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// 3. SAC Failover, x-priority Dispatch, Exclusive Consumer, no_local
// =========================================================================

#[tokio::test]
async fn single_active_consumer_priority_exclusive_and_no_local() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (storage, broker) = open_broker(&cfg);

    // --- A. x-single-active-consumer failover ---
    let mut sac_args = FieldTable::new();
    sac_args.insert("x-single-active-consumer".into(), FieldValue::Bool(true));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "sac.q",
            QueueDeclareOptions {
                arguments: sac_args,
                ..Default::default()
            },
        )
        .unwrap();

    let (c1, ch1, mut rx1) = register_channel(&broker, "/", "guest");
    let (c2, ch2, mut rx2) = register_channel(&broker, "/", "guest");
    broker.set_qos(c1, ch1, 0, 1, false).unwrap();
    broker
        .basic_consume(
            c1,
            ch1,
            ConsumeOptions {
                queue: "sac.q".into(),
                consumer_tag: "sac-1".into(),
                no_ack: false,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .basic_consume(
            c2,
            ch2,
            ConsumeOptions {
                queue: "sac.q".into(),
                consumer_tag: "sac-2".into(),
                no_ack: false,
                ..Default::default()
            },
        )
        .unwrap();

    for i in 1..=3 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "sac.q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("sac-{i}")),
                },
            )
            .await
            .unwrap();
    }

    // Only sac-1 receives message 1; even though sac-1 is prefetch-saturated (1), sac-2 gets NONE!
    let m1 = recv_deliver(&mut rx1).await;
    assert_eq!(m1.body, Bytes::from_static(b"sac-1"));
    assert!(rx1.try_recv().is_err());
    assert!(rx2.try_recv().is_err());

    // Cancel active consumer sac-1 (ack m1 first) -> sac-2 is seamlessly promoted and gets sac-2 & sac-3!
    broker.basic_ack(c1, ch1, m1.delivery_tag, false).unwrap();
    let m2 = recv_deliver(&mut rx1).await;
    assert_eq!(m2.body, Bytes::from_static(b"sac-2"));
    // Disconnect c1 completely without acking m2 -> m2 requeued + sac-2 promoted -> gets m2 & m3!
    broker.close_connection(c1);
    let f1 = recv_deliver(&mut rx2).await;
    let f2 = recv_deliver(&mut rx2).await;
    assert_eq!(f1.body, Bytes::from_static(b"sac-2"));
    assert!(f1.redelivered);
    assert_eq!(f2.body, Bytes::from_static(b"sac-3"));

    // --- B. x-priority consumer dispatch order ---
    broker
        .declare_queue(None, Some("guest"), "/", "prio.q", QueueDeclareOptions::default())
        .unwrap();

    let (pl, chl, mut rxl) = register_channel(&broker, "/", "guest");
    let (ph1, chh1, mut rxh1) = register_channel(&broker, "/", "guest");
    let (ph2, chh2, mut rxh2) = register_channel(&broker, "/", "guest");
    broker.set_qos(ph1, chh1, 0, 2, false).unwrap();
    broker.set_qos(ph2, chh2, 0, 2, false).unwrap();

    let mut args_low = FieldTable::new();
    args_low.insert("x-priority".into(), FieldValue::LongInt(1));
    let mut args_high = FieldTable::new();
    args_high.insert("x-priority".into(), FieldValue::LongInt(10));

    broker
        .basic_consume(
            pl,
            chl,
            ConsumeOptions {
                queue: "prio.q".into(),
                consumer_tag: "low".into(),
                no_ack: false,
                arguments: args_low,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .basic_consume(
            ph1,
            chh1,
            ConsumeOptions {
                queue: "prio.q".into(),
                consumer_tag: "high-1".into(),
                no_ack: false,
                arguments: args_high.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .basic_consume(
            ph2,
            chh2,
            ConsumeOptions {
                queue: "prio.q".into(),
                consumer_tag: "high-2".into(),
                no_ack: false,
                arguments: args_high,
                ..Default::default()
            },
        )
        .unwrap();

    for i in 1..=5 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "prio.q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("p-{i}")),
                },
            )
            .await
            .unwrap();
    }

    // First 4 go round-robin to high-1 and high-2 (2 each); 5th spills over to low!
    let h1_a = recv_deliver(&mut rxh1).await;
    let h1_b = recv_deliver(&mut rxh1).await;
    let h2_a = recv_deliver(&mut rxh2).await;
    let h2_b = recv_deliver(&mut rxh2).await;
    let low_1 = recv_deliver(&mut rxl).await;
    assert_eq!(low_1.body, Bytes::from_static(b"p-5"));
    assert_eq!(
        vec![h1_a.body.clone(), h2_a.body.clone(), h1_b.body.clone(), h2_b.body.clone()],
        vec![
            Bytes::from_static(b"p-1"),
            Bytes::from_static(b"p-2"),
            Bytes::from_static(b"p-3"),
            Bytes::from_static(b"p-4"),
        ]
    );

    // --- C. Exclusive consumer enforcement ---
    broker
        .declare_queue(None, Some("guest"), "/", "excl.q", QueueDeclareOptions::default())
        .unwrap();
    let (ex1, exch1, _exrx1) = register_channel(&broker, "/", "guest");
    let (ex2, exch2, _exrx2) = register_channel(&broker, "/", "guest");

    broker
        .basic_consume(
            ex1,
            exch1,
            ConsumeOptions {
                queue: "excl.q".into(),
                consumer_tag: "owner".into(),
                exclusive: true,
                ..Default::default()
            },
        )
        .unwrap();
    let err = broker
        .basic_consume(
            ex2,
            exch2,
            ConsumeOptions {
                queue: "excl.q".into(),
                consumer_tag: "intruder".into(),
                exclusive: false,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(err.code, reply_code::ACCESS_REFUSED);

    broker.basic_cancel(ex1, exch1, "owner").unwrap();
    broker
        .basic_consume(
            ex2,
            exch2,
            ConsumeOptions {
                queue: "excl.q".into(),
                consumer_tag: "normal".into(),
                exclusive: false,
                ..Default::default()
            },
        )
        .unwrap();
    let err2 = broker
        .basic_consume(
            ex1,
            exch1,
            ConsumeOptions {
                queue: "excl.q".into(),
                consumer_tag: "late-exclusive".into(),
                exclusive: true,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(err2.code, reply_code::ACCESS_REFUSED);

    // --- D. no_local consumer filtering ---
    broker
        .declare_queue(None, Some("guest"), "/", "nolocal.q", QueueDeclareOptions::default())
        .unwrap();
    let (nl1, nlch1, mut nlrx1) = register_channel(&broker, "/", "guest");
    let (nl2, nlch2, _nlrx2) = register_channel(&broker, "/", "guest");
    broker
        .basic_consume(
            nl1,
            nlch1,
            ConsumeOptions {
                queue: "nolocal.q".into(),
                consumer_tag: "nl-c1".into(),
                no_local: true,
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap();

    // Published on nl1 -> must NOT be delivered to nl1!
    broker
        .basic_publish(
            nl1,
            nlch1,
            PublishRequest {
                exchange: String::new(),
                routing_key: "nolocal.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"from-conn-1"),
            },
        )
        .await
        .unwrap();
    assert!(nlrx1.try_recv().is_err());

    // Published on nl2 -> MUST be delivered to nl1 even while from-conn-1 sits in queue!
    broker
        .basic_publish(
            nl2,
            nlch2,
            PublishRequest {
                exchange: String::new(),
                routing_key: "nolocal.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"from-conn-2"),
            },
        )
        .await
        .unwrap();
    let got = recv_deliver(&mut nlrx1).await;
    assert_eq!(got.body, Bytes::from_static(b"from-conn-2"));

    // Meanwhile from-conn-1 is still in queue and receivable by conn 2!
    let got_on_2 = broker
        .basic_get(nl2, nlch2, "nolocal.q", true)
        .await
        .unwrap()
        .expect("from-conn-1 must remain available for peer connection");
    assert_eq!(got_on_2.body, Bytes::from_static(b"from-conn-1"));

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// 4. x-consistent-hash, x-random, HS256 JWT Auth, Automatic Segment GC, Params
// =========================================================================

#[tokio::test]
async fn consistent_hash_and_random_exchanges() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (storage, broker) = open_broker(&cfg);

    // Consistent Hash Exchange (weighted 1 vs 5)
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ch.ex",
            ExchangeDeclareOptions {
                exchange_type: "x-consistent-hash".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    for (q, weight) in [("ch.light", "1"), ("ch.heavy", "5")] {
        broker
            .declare_queue(None, Some("guest"), "/", q, QueueDeclareOptions::default())
            .unwrap();
        broker
            .bind_queue(None, Some("guest"), "/", q, "ch.ex", weight, FieldTable::new())
            .unwrap();
    }

    // Same routing key always lands on the exact same queue (determinism).
    for _ in 0..10 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: "ch.ex".into(),
                    routing_key: "stable-tenant-42".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from_static(b"x"),
                },
            )
            .await
            .unwrap();
    }
    let light_det = broker.get_queue_stats("/", "ch.light").unwrap().messages_ready;
    let heavy_det = broker.get_queue_stats("/", "ch.heavy").unwrap().messages_ready;
    assert_eq!(light_det + heavy_det, 10);
    assert!(light_det == 0 || heavy_det == 0, "same key must hash to one queue");

    broker.purge_queue(None, Some("guest"), "/", "ch.light").unwrap();
    broker.purge_queue(None, Some("guest"), "/", "ch.heavy").unwrap();

    // 120 distinct keys -> heavy (weight 5) receives strictly more than light (weight 1).
    for i in 0..120 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: "ch.ex".into(),
                    routing_key: format!("order-key-{i}"),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from_static(b"y"),
                },
            )
            .await
            .unwrap();
    }
    let light_n = broker.get_queue_stats("/", "ch.light").unwrap().messages_ready;
    let heavy_n = broker.get_queue_stats("/", "ch.heavy").unwrap().messages_ready;
    assert_eq!(light_n + heavy_n, 120);
    assert!(
        heavy_n > light_n * 2,
        "expected weight-5 queue ({heavy_n}) >> weight-1 queue ({light_n})"
    );

    // hash-header argument routes by message header instead of routing key.
    let mut hh_args = FieldTable::new();
    hh_args.insert(
        "hash-header".into(),
        FieldValue::LongString("x-shard-key".into()),
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ch.hdr.ex",
            ExchangeDeclareOptions {
                exchange_type: "x-consistent-hash".into(),
                arguments: hh_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "hh.1", QueueDeclareOptions::default())
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "hh.2", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "hh.1", "ch.hdr.ex", "5", FieldTable::new())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "hh.2", "ch.hdr.ex", "5", FieldTable::new())
        .unwrap();

    for i in 0..8 {
        let mut hdrs = FieldTable::new();
        hdrs.insert("x-shard-key".into(), FieldValue::LongString("fixed-header".into()));
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: "ch.hdr.ex".into(),
                    routing_key: format!("different-rk-{i}"),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        headers: Some(hdrs),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"hdr"),
                },
            )
            .await
            .unwrap();
    }
    let hh1 = broker.get_queue_stats("/", "hh.1").unwrap().messages_ready;
    let hh2 = broker.get_queue_stats("/", "hh.2").unwrap().messages_ready;
    assert_eq!(hh1 + hh2, 8);
    assert!(hh1 == 0 || hh2 == 0, "fixed hash-header must pin to one queue");

    // Random exchange routes each message to exactly one bound queue across all 3 queues.
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "rand.ex",
            ExchangeDeclareOptions {
                exchange_type: "x-random".into(),
                ..Default::default()
            },
        )
        .unwrap();
    for q in ["r1", "r2", "r3"] {
        broker
            .declare_queue(None, Some("guest"), "/", q, QueueDeclareOptions::default())
            .unwrap();
        broker
            .bind_queue(None, Some("guest"), "/", q, "rand.ex", "", FieldTable::new())
            .unwrap();
    }
    for _ in 0..90 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: "rand.ex".into(),
                    routing_key: String::new(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from_static(b"rnd"),
                },
            )
            .await
            .unwrap();
    }
    let counts: HashMap<&str, usize> = ["r1", "r2", "r3"]
        .into_iter()
        .map(|q| (q, broker.get_queue_stats("/", q).unwrap().messages_ready))
        .collect();
    assert_eq!(counts.values().sum::<usize>(), 90);
    assert!(counts["r1"] > 0 && counts["r2"] > 0 && counts["r3"] > 0);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn hs256_jwt_auth_and_scope_authorization() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "super-secret-hs256-key".into();
    cfg.rabbitmq.jwt_auth.expected_issuer = Some("https://auth.rustmq.local".into());
    cfg.rabbitmq.jwt_auth.resource_server_id = "rabbitmq".into();
    cfg.validate().unwrap();

    let (storage, broker) = open_broker(&cfg);

    broker
        .put_vhost(VHostMeta {
            name: "restricted".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();

    let now_secs = now_millis() / 1000;

    // 1. Valid scoped token: configure/write/read only on "/" matching "^app\\..*"
    let valid_token = sign_hs256_jwt(
        "super-secret-hs256-key",
        &json!({
            "sub": "svc-worker",
            "iss": "https://auth.rustmq.local",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.configure:%2F/^app\\..* rabbitmq.write:%2F/^app\\..* rabbitmq.read:%2F/^app\\..* rabbitmq.tag:management"
        }),
    );

    let user = broker
        .authenticate("ignored", &valid_token)
        .expect("valid HS256 JWT must authenticate");
    assert_eq!(user.name, "svc-worker");
    assert_eq!(user.tags, vec!["management"]);

    assert!(broker.user_has_vhost_access("svc-worker", "/").is_ok());
    assert!(broker.user_has_vhost_access("svc-worker", "restricted").is_err());

    // Allowed queue under "^app\\..*"
    broker
        .declare_queue(
            None,
            Some("svc-worker"),
            "/",
            "app.jobs",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    // Denied queue outside regex
    let denied = broker
        .declare_queue(
            None,
            Some("svc-worker"),
            "/",
            "billing.jobs",
            QueueDeclareOptions::default(),
        )
        .unwrap_err();
    assert_eq!(denied.code, reply_code::ACCESS_REFUSED);

    // 2. Expired token -> rejected!
    let expired_token = sign_hs256_jwt(
        "super-secret-hs256-key",
        &json!({
            "sub": "expired-user",
            "iss": "https://auth.rustmq.local",
            "exp": now_secs.saturating_sub(10),
            "scope": "rabbitmq.*:*"
        }),
    );
    assert!(broker.authenticate("expired-user", &expired_token).is_none());

    // 3. Bad signature -> rejected!
    let bad_sig = sign_hs256_jwt(
        "wrong-secret",
        &json!({
            "sub": "forged",
            "iss": "https://auth.rustmq.local",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.*:*"
        }),
    );
    assert!(broker.authenticate("forged", &bad_sig).is_none());

    // 4. Wrong issuer -> rejected!
    let wrong_iss = sign_hs256_jwt(
        "super-secret-hs256-key",
        &json!({
            "sub": "evil-iss",
            "iss": "https://evil.example",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.*:*"
        }),
    );
    assert!(broker.authenticate("evil-iss", &wrong_iss).is_none());

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn automatic_background_segment_gc_reclaims_acked_sealed_segments() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    // Minimum segment size (64 KiB) so ~20 x 8 KiB messages roll multiple sealed segments.
    cfg.storage.segment_size = ByteSize(64 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(32 * 1024);
    cfg.validate().unwrap();

    let (storage, broker) = open_broker(&cfg);
    let log = storage.rabbitmq_log().unwrap();

    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "gc.q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();

    let payload = Bytes::from(vec![b'A'; 8192]);
    let persistent = BasicProperties {
        delivery_mode: Some(2),
        ..Default::default()
    };

    for _ in 0..24 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "gc.q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: persistent.clone(),
                    body: payload.clone(),
                },
            )
            .await
            .unwrap();
    }

    assert!(
        log.sealed_segments().len() >= 2,
        "expected >= 2 sealed segments before ack, got {}",
        log.sealed_segments().len()
    );
    assert_eq!(log.min_offset(), 0);

    // Consume and ack all 24 messages via a consumer.
    let (cid, ch, mut rx) = register_channel(&broker, "/", "guest");
    broker
        .basic_consume(
            cid,
            ch,
            ConsumeOptions {
                queue: "gc.q".into(),
                consumer_tag: "gc-c".into(),
                no_ack: false,
                ..Default::default()
            },
        )
        .unwrap();
    for _ in 0..24 {
        let d = recv_deliver(&mut rx).await;
        broker.basic_ack(cid, ch, d.delivery_tag, false).unwrap();
    }

    // Wait for automatic background maintenance worker to reclaim sealed segments!
    let mut reclaimed = false;
    for _ in 0..40 {
        if log.min_offset() > 0 && log.sealed_segments().is_empty() {
            reclaimed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        reclaimed,
        "background GC should reclaim acked sealed segments (min_offset={}, sealed={:?})",
        log.min_offset(),
        log.sealed_segments()
    );

    // Also verify runtime parameters persistence in the same clean broker check.
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "s1".into(),
            value: json!({"src-uri": "local", "src-queue": "gc.q"}),
        })
        .unwrap();
    assert_eq!(broker.list_parameters(Some("shovel"), Some("/")).len(), 1);
    assert!(broker.delete_parameter("shovel", "/", "s1").unwrap());
    assert!(broker.list_parameters(Some("shovel"), Some("/")).is_empty());

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn jwt_isolation_anchored_scopes_nbf_and_nul_name_rejection() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "isolation-secret".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rabbitmq".into();
    cfg.validate().unwrap();

    let (storage, broker) = open_broker(&cfg);
    for vh in ["/admin", "tenant/secret"] {
        broker
            .put_vhost(VHostMeta {
                name: vh.into(),
                description: String::new(),
                tags: Vec::new(),
                default_queue_type: "classic".into(),
                tracing: false,
            })
            .unwrap();
    }

    let now_secs = now_millis() / 1000;

    // 1) Anchored vhost and resource matching: "/" must NOT match "/admin" or "tenant/secret",
    //    and "orders" must NOT match "admin.orders.secret".
    let slash_only_token = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "slash-svc",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.configure:%2F/orders rabbitmq.read:%2F/orders"
        }),
    );
    let slash_user = broker.authenticate("ignored", &slash_only_token).unwrap();
    assert!(broker.user_has_vhost_access(&slash_user.name, "/").is_ok());
    assert!(
        broker.user_has_vhost_access(&slash_user.name, "/admin").is_err(),
        "vhost '/' must not match '/admin'"
    );
    assert!(
        broker.user_has_vhost_access(&slash_user.name, "tenant/secret").is_err(),
        "vhost '/' must not match 'tenant/secret'"
    );
    assert!(
        broker
            .declare_queue(
                None,
                Some(&slash_user.name),
                "/",
                "admin.orders.secret",
                QueueDeclareOptions::default(),
            )
            .is_err(),
        "resource 'orders' must not substring-match 'admin.orders.secret'"
    );

    // 2) Bare "*" scope must NOT bypass configured resource_server_id.
    let foreign_wildcard = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "other-service",
            "exp": now_secs + 3600,
            "scope": "*"
        }),
    );
    let foreign_user = broker.authenticate("ignored", &foreign_wildcard).unwrap();
    assert!(
        broker.user_has_vhost_access(&foreign_user.name, "/").is_err(),
        "bare '*' must not grant access when resource_server_id is configured"
    );

    // 3) Floating-point and malformed nbf must NOT fail open.
    let future_float_nbf = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "future-float",
            "exp": now_secs + 7200,
            "nbf": (now_secs + 3600) as f64 + 0.5,
            "scope": "rabbitmq.*:*"
        }),
    );
    assert!(
        broker.authenticate("ignored", &future_float_nbf).is_none(),
        "future floating-point nbf must be rejected"
    );
    let bad_nbf = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "bad-nbf",
            "exp": now_secs + 7200,
            "nbf": "not-a-number",
            "scope": "rabbitmq.*:*"
        }),
    );
    assert!(
        broker.authenticate("ignored", &bad_nbf).is_none(),
        "malformed string nbf must be rejected"
    );

    // 4) Per-session JWT isolation:
    //    a) A JWT with sub == local admin ("guest") must NOT escalate to local admin permissions
    //       and must NOT degrade an active local "guest" session.
    //    b) Two concurrent JWT sessions sharing the same sub must keep independent scopes.
    let local_guest = broker.authenticate("guest", "guest").unwrap();
    assert!(local_guest.jwt.is_none());
    let conn_local_guest = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: "/".into(),
            user: local_guest.name.clone(),
            peer_host: "127.0.0.1".into(),
            peer_port: 10001,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 60,
        },
        local_guest.jwt.clone(),
    );

    let jwt_as_guest_token = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "guest",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.read:%2F/readonly.q"
        }),
    );
    let jwt_as_guest = broker.authenticate("guest", &jwt_as_guest_token).unwrap();
    assert!(jwt_as_guest.jwt.is_some());
    assert!(broker.user_meta_has_vhost_access(&jwt_as_guest, "/").is_ok());
    assert!(broker.user_meta_has_vhost_access(&jwt_as_guest, "/admin").is_err());
    let conn_jwt_guest = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: "/".into(),
            user: jwt_as_guest.name.clone(),
            peer_host: "127.0.0.1".into(),
            peer_port: 10002,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 60,
        },
        jwt_as_guest.jwt.clone(),
    );
    assert!(
        broker
            .declare_queue(
                Some(conn_jwt_guest),
                Some("guest"),
                "/",
                "escalated.q",
                QueueDeclareOptions::default(),
            )
            .is_err(),
        "JWT session with sub='guest' must NOT inherit local guest admin permissions"
    );
    assert!(
        broker
            .declare_queue(
                Some(conn_local_guest),
                Some("guest"),
                "/",
                "local.admin.q",
                QueueDeclareOptions::default(),
            )
            .is_ok(),
        "local 'guest' connection must NOT be degraded by a JWT with sub='guest'"
    );

    let svc_ro_token = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "shared-svc",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.read:%2F/readonly.q"
        }),
    );
    let svc_admin_token = sign_hs256_jwt(
        "isolation-secret",
        &json!({
            "sub": "shared-svc",
            "exp": now_secs + 3600,
            "scope": "rabbitmq.configure:%2F/.*"
        }),
    );
    let svc_ro = broker.authenticate("ignored", &svc_ro_token).unwrap();
    let conn_svc_ro = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: "/".into(),
            user: svc_ro.name.clone(),
            peer_host: "127.0.0.1".into(),
            peer_port: 10003,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 60,
        },
        svc_ro.jwt.clone(),
    );
    let svc_admin = broker.authenticate("ignored", &svc_admin_token).unwrap();
    let conn_svc_admin = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: "/".into(),
            user: svc_admin.name.clone(),
            peer_host: "127.0.0.1".into(),
            peer_port: 10004,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 60,
        },
        svc_admin.jwt.clone(),
    );
    assert!(
        broker
            .declare_queue(
                Some(conn_svc_ro),
                Some("shared-svc"),
                "/",
                "svc.escalated.q",
                QueueDeclareOptions::default(),
            )
            .is_err(),
        "read-only JWT connection must stay read-only even after an admin JWT with the same sub logs in"
    );
    assert!(
        broker
            .declare_queue(
                Some(conn_svc_admin),
                Some("shared-svc"),
                "/",
                "svc.allowed.q",
                QueueDeclareOptions::default(),
            )
            .is_ok(),
        "admin JWT connection must retain its configure scope"
    );

    // 5) NUL bytes in vhost/queue/exchange/user names must be rejected to prevent KV key collision.
    assert!(
        broker
            .declare_queue(None, None, "/", "bad\0name", QueueDeclareOptions::default())
            .is_err()
    );
    assert!(
        broker
            .declare_exchange(None, "/", "bad\0ex", ExchangeDeclareOptions::default())
            .is_err()
    );
    assert!(
        broker
            .put_vhost(VHostMeta {
                name: "bad\0vh".into(),
                description: String::new(),
                tags: Vec::new(),
                default_queue_type: "classic".into(),
                tracing: false,
            })
            .is_err()
    );
    assert!(
        broker
            .put_user("bad\0user", Some("pw"), None, Vec::new())
            .is_err()
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn rmq_core_exclusive_cleanup_stream_guards_policy_types_quorum_overflow_nack_and_gc() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (storage, broker) = open_broker(&cfg);

    // 1) Exclusive queue deleted then recreated by another connection must NOT be deleted when conn1 closes.
    let (c1, ch1, _rx1) = register_channel(&broker, "/", "guest");
    let (c2, ch2, _rx2) = register_channel(&broker, "/", "guest");
    broker
        .declare_queue(
            Some(c1),
            Some("guest"),
            "/",
            "reuse.excl",
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .delete_queue(Some(c1), Some("guest"), "/", "reuse.excl", false, false, false)
        .unwrap();
    broker
        .declare_queue(
            Some(c2),
            Some("guest"),
            "/",
            "reuse.excl",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    broker.close_connection(c1);
    assert!(
        broker.get_queue_stats("/", "reuse.excl").is_some(),
        "closing conn1 must not delete conn2's recreated queue with the same name"
    );

    // 2) Stream delete_queue(if_empty=true) must fail when non-empty, and basic_get must return PRECONDITION_FAILED.
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s.guard",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_append("/", "s.guard", BasicProperties::default(), Bytes::from_static(b"m1"))
        .await
        .unwrap();
    let del_err = broker
        .delete_queue(None, Some("guest"), "/", "s.guard", false, true, false)
        .unwrap_err();
    assert_eq!(del_err.code, reply_code::PRECONDITION_FAILED);
    let get_err = broker.basic_get(c2, ch2, "s.guard", true).await.unwrap_err();
    assert_eq!(get_err.code, reply_code::PRECONDITION_FAILED);

    // 3) matching_policy must respect classic_queues vs quorum_queues vs streams.
    let mut pol_def = BTreeMap::new();
    pol_def.insert("max-length".into(), json!(1));
    broker
        .put_policy(PolicyMeta {
            vhost: "/".into(),
            name: "quorum-only-limit".into(),
            pattern: "^pol\\.".into(),
            apply_to: "quorum_queues".into(),
            definition: pol_def,
            priority: 10,
        })
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "pol.classic", QueueDeclareOptions::default())
        .unwrap();
    let mut qargs = FieldTable::new();
    qargs.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "pol.quorum",
            QueueDeclareOptions {
                durable: true,
                arguments: qargs,
                ..Default::default()
            },
        )
        .unwrap();
    for i in 0..2 {
        for q in ["pol.classic", "pol.quorum"] {
            broker
                .management_publish(
                    "guest",
                    "/",
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: q.into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties::default(),
                        body: Bytes::from(format!("m-{i}")),
                    },
                )
                .await
                .unwrap();
        }
    }
    assert_eq!(
        broker.get_queue_stats("/", "pol.classic").unwrap().messages_ready,
        2,
        "quorum_queues policy must not cap classic queues"
    );
    assert_eq!(
        broker.get_queue_stats("/", "pol.quorum").unwrap().messages_ready,
        1,
        "quorum_queues policy must cap quorum queues"
    );

    // 4) Quorum queue reject-publish must reject BEFORE invoking quorum_commit_hook.
    let mut qfull_args = FieldTable::new();
    qfull_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    qfull_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    qfull_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "qq.full",
            QueueDeclareOptions {
                durable: true,
                arguments: qfull_args,
                ..Default::default()
            },
        )
        .unwrap();
    let commit_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&commit_calls);
    broker.set_quorum_commit_hook(Some(Arc::new(move |_cmd| {
        calls_ref.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    })));
    let o1 = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "qq.full".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"ok1"),
            },
        )
        .await
        .unwrap();
    assert!(!o1.rejected_by_overflow);
    assert_eq!(commit_calls.load(Ordering::SeqCst), 1);

    let o2 = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "qq.full".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"overflow2"),
            },
        )
        .await
        .unwrap();
    assert!(o2.rejected_by_overflow);
    assert_eq!(
        commit_calls.load(Ordering::SeqCst),
        1,
        "quorum_commit_hook must NOT replicate a message that will be rejected by x-overflow"
    );
    broker.set_quorum_commit_hook(None);

    // 5) RmqCommand::Nack { requeue: false } must remove the item from in-memory q.store as well as KV.
    let dir_nack = tempdir().unwrap();
    let cfg_nack = test_config(dir_nack.path());
    let (st_nack, br_nack) = open_broker(&cfg_nack);
    br_nack
        .declare_queue(None, Some("guest"), "/", "rep.nack", QueueDeclareOptions::default())
        .unwrap();
    br_nack
        .apply_replicated_command(RmqCommand::Enqueue {
            vhost: "/".into(),
            queue: "rep.nack".into(),
            exchange: String::new(),
            routing_key: "rep.nack".into(),
            properties: Box::new(BasicProperties::default()),
            body: b"drop-me".to_vec(),
            message_id: None,
            expire_at_ms: None,
        })
        .await
        .unwrap();
    assert_eq!(br_nack.get_queue_stats("/", "rep.nack").unwrap().messages_ready, 1);
    br_nack
        .apply_replicated_command(RmqCommand::Nack {
            vhost: "/".into(),
            queue: "rep.nack".into(),
            message_id: 1,
            requeue: false,
        })
        .await
        .unwrap();
    assert_eq!(
        br_nack.get_queue_stats("/", "rep.nack").unwrap().messages_ready,
        0,
        "replicated Nack(requeue=false) must remove message from in-memory queue store"
    );
    br_nack.shutdown().await.unwrap();
    st_nack.shutdown().await.unwrap();

    // 6) run_segment_gc must NOT truncate sealed segments referenced by pending_dead_letters.
    let dir_gc = tempdir().unwrap();
    let mut cfg_gc = test_config(dir_gc.path());
    cfg_gc.storage.segment_size = ByteSize(4096);
    cfg_gc.storage.group_commit_max_batch_bytes = ByteSize(4096);
    let (st_gc, br_gc) = open_broker(&cfg_gc);
    br_gc
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "dlx.sink",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    let mut dlx_args = FieldTable::new();
    dlx_args.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    dlx_args.insert(
        "x-dead-letter-routing-key".into(),
        FieldValue::LongString("dlx.sink".into()),
    );
    dlx_args.insert("x-delivery-limit".into(), FieldValue::LongInt(1));
    dlx_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    br_gc
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "dlx.src",
            QueueDeclareOptions {
                durable: true,
                arguments: dlx_args,
                ..Default::default()
            },
        )
        .unwrap();
    let p_props = BasicProperties {
        delivery_mode: Some(2),
        ..Default::default()
    };
    br_gc
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "dlx.src".into(),
                mandatory: false,
                immediate: false,
                properties: p_props.clone(),
                body: Bytes::from(vec![b'D'; 200]),
            },
        )
        .await
        .unwrap();
    br_gc
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "pad.q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    for _ in 0..6 {
        br_gc
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "pad.q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: p_props.clone(),
                    body: Bytes::from(vec![b'P'; 1800]),
                },
            )
            .await
            .unwrap();
    }
    let _ = br_gc
        .management_get_messages("guest", "/", "pad.q", 10, false, false)
        .await
        .unwrap();
    assert!(
        !st_gc.rabbitmq_log().unwrap().sealed_segments().is_empty(),
        "test setup must have rolled at least one sealed segment containing dlx.src message"
    );

    // Deliver on conn_dl, then close conn_dl so delivery_limit=1 queues it into pending_dead_letters.
    let (cdl, chdl, mut rxdl) = register_channel(&br_gc, "/", "guest");
    br_gc
        .basic_consume(
            cdl,
            chdl,
            ConsumeOptions {
                queue: "dlx.src".into(),
                consumer_tag: "dl-c".into(),
                no_ack: false,
                ..Default::default()
            },
        )
        .unwrap();
    let _ = recv_deliver(&mut rxdl).await;
    br_gc.close_connection(cdl);

    // Run segment GC BEFORE maintenance drains pending_dead_letters!
    let _ = br_gc.run_segment_gc().await.unwrap();
    br_gc.run_maintenance_tick().await;

    let dlx_msgs = br_gc
        .management_get_messages("guest", "/", "dlx.sink", 5, false, false)
        .await
        .unwrap();
    assert_eq!(
        dlx_msgs.len(),
        1,
        "run_segment_gc must not delete sealed segment still referenced by pending_dead_letters"
    );
    assert_eq!(dlx_msgs[0].body, Bytes::from(vec![b'D'; 200]));

    br_gc.shutdown().await.unwrap();
    st_gc.shutdown().await.unwrap();

    let _ = ch1;

    // 7) delete_vhost must clear stream publisher-seq KV keys and wake idle stream waiters.
    broker
        .put_vhost(VHostMeta {
            name: "vh-stream-del".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    let mut s_args = FieldTable::new();
    s_args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            None,
            "vh-stream-del",
            "events.s",
            QueueDeclareOptions {
                durable: true,
                arguments: s_args.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_store_publisher_seq("vh-stream-del", "events.s", "pub-ref-1", 42)
        .unwrap();
    assert_eq!(
        broker
            .stream_query_publisher_seq("vh-stream-del", "events.s", "pub-ref-1")
            .unwrap(),
        Some(42)
    );
    let waiter_notify = broker
        .stream_subscribe_notify("vh-stream-del", "events.s")
        .unwrap();
    let waiter = tokio::spawn(async move {
        waiter_notify.notified().await;
    });
    tokio::task::yield_now().await;
    broker.delete_vhost("vh-stream-del").unwrap();
    tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("delete_vhost must wake idle stream subscribers")
        .unwrap();

    // Recreate vhost + stream: stale publisher sequence 42 must be gone!
    broker
        .put_vhost(VHostMeta {
            name: "vh-stream-del".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .declare_queue(
            None,
            None,
            "vh-stream-del",
            "events.s",
            QueueDeclareOptions {
                durable: true,
                arguments: s_args,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        broker
            .stream_query_publisher_seq("vh-stream-del", "events.s", "pub-ref-1")
            .unwrap(),
        None,
        "delete_vhost must clean up stream publisher sequence KV keys"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
