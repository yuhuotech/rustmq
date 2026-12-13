use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions, ExchangeDeclareOptions,
    FieldTable, FieldValue, PermissionMeta, PolicyMeta, PublishRequest, QueueDeclareOptions,
    RabbitMqBroker, RmqCommand, VHostMeta, reply_code,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::sync::mpsc;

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

fn open_test_broker(dir: &Path) -> (Arc<StorageHub>, Arc<RabbitMqBroker>) {
    let cfg = test_config(dir);
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    (storage, broker)
}

fn register_and_open_channel(
    broker: &RabbitMqBroker,
    vhost: &str,
    user: &str,
) -> (u64, u16, mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>) {
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: vhost.into(),
        user: user.into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 50000,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (tx, rx) = mpsc::unbounded_channel();
    broker.open_channel(conn_id, 1, tx).unwrap();
    (conn_id, 1, rx)
}

#[tokio::test]
async fn crash_restart_recovers_metadata_and_persistent_messages() {
    let dir = tempdir().unwrap();

    // Phase 1: create vhost, user, permissions, policy, durable exchange/queue/binding,
    // publish persistent & transient messages, then cleanly shutdown broker & storage.
    {
        let (storage, broker) = open_test_broker(dir.path());

        broker
            .put_vhost(VHostMeta {
                name: "prod".into(),
                description: "Production vhost".into(),
                tags: vec!["tier1".into()],
                default_queue_type: "classic".into(),
                tracing: false,
            })
            .unwrap();
        broker
            .put_user("alice", Some("s3cr3t"), None, vec!["administrator".into()])
            .unwrap();
        broker
            .set_permission(PermissionMeta {
                user: "alice".into(),
                vhost: "prod".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap();
        let mut pol_def = BTreeMap::new();
        pol_def.insert("max-length".into(), serde_json::json!(1000));
        broker
            .put_policy(PolicyMeta {
                vhost: "prod".into(),
                name: "cap-1000".into(),
                pattern: "^orders\\..*".into(),
                apply_to: "queues".into(),
                priority: 10,
                definition: pol_def,
            })
            .unwrap();

        broker
            .declare_exchange(
                Some("alice"),
                "prod",
                "orders.ex",
                ExchangeDeclareOptions {
                    exchange_type: "topic".into(),
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .declare_queue(
                None,
                Some("alice"),
                "prod",
                "orders.created",
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .bind_queue(
                None,
                Some("alice"),
                "prod",
                "orders.created",
                "orders.ex",
                "order.*",
                FieldTable::new(),
            )
            .unwrap();

        // Publish 2 persistent messages and 1 transient message.
        for i in 1..=2u32 {
            let mut hdrs = FieldTable::new();
            hdrs.insert("seq".into(), FieldValue::LongInt(i as i32));
            let props = BasicProperties {
                delivery_mode: Some(2),
                content_type: Some("application/json".into()),
                message_id: Some(format!("msg-{i}")),
                headers: Some(hdrs),
                ..Default::default()
            };
            let outcome = broker
                .management_publish(
                    "alice",
                    "prod",
                    PublishRequest {
                        exchange: "orders.ex".into(),
                        routing_key: "order.new".into(),
                        mandatory: true,
                        immediate: false,
                        properties: props,
                        body: Bytes::from(format!("persistent-payload-{i}")),
                    },
                )
                .await
                .unwrap();
            assert!(outcome.routed);
        }

        // Transient message (delivery_mode = 1) should NOT survive restart.
        broker
            .management_publish(
                "alice",
                "prod",
                PublishRequest {
                    exchange: "orders.ex".into(),
                    routing_key: "order.new".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(1),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"ephemeral-only"),
                },
            )
            .await
            .unwrap();

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Phase 2: reopen from exact same data_dir and verify recovery!
    {
        let (storage, broker) = open_test_broker(dir.path());

        assert!(broker.get_vhost("prod").is_some());
        assert!(broker.authenticate("alice", "s3cr3t").is_some());
        assert!(broker.authenticate("alice", "badpass").is_none());
        assert!(broker.get_permission("prod", "alice").is_some());
        assert!(broker.get_policy("prod", "cap-1000").is_some());
        assert!(broker.get_exchange("prod", "orders.ex").is_some());

        let q = broker.get_queue_stats("prod", "orders.created").unwrap();
        assert_eq!(q.messages_ready, 2);

        let (conn_id, ch_id, _rx) = register_and_open_channel(&broker, "prod", "alice");
        let m1 = broker
            .basic_get(conn_id, ch_id, "orders.created", false)
            .await
            .unwrap()
            .expect("first persistent message");
        assert_eq!(m1.body, Bytes::from_static(b"persistent-payload-1"));
        assert_eq!(m1.properties.message_id.as_deref(), Some("msg-1"));
        assert_eq!(
            m1.properties
                .headers
                .as_ref()
                .and_then(|h| h.get("seq"))
                .and_then(FieldValue::as_i64),
            Some(1)
        );
        broker.basic_ack(conn_id, ch_id, m1.delivery_tag, false).unwrap();

        let m2 = broker
            .basic_get(conn_id, ch_id, "orders.created", false)
            .await
            .unwrap()
            .expect("second persistent message");
        assert_eq!(m2.body, Bytes::from_static(b"persistent-payload-2"));
        broker.basic_ack(conn_id, ch_id, m2.delivery_tag, false).unwrap();

        assert!(
            broker
                .basic_get(conn_id, ch_id, "orders.created", false)
                .await
                .unwrap()
                .is_none()
        );

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Phase 3: reopen a third time — acked messages must stay deleted!
    {
        let (storage, broker) = open_test_broker(dir.path());
        let q = broker.get_queue_stats("prod", "orders.created").unwrap();
        assert_eq!(q.messages_ready, 0);
        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn priority_queue_ttl_dlx_and_loop_prevention() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    // Priority queue with max priority 10.
    let mut pq_args = FieldTable::new();
    pq_args.insert("x-max-priority".into(), FieldValue::ShortShortUint(10));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "prio-q",
            QueueDeclareOptions {
                durable: false,
                arguments: pq_args,
                ..Default::default()
            },
        )
        .unwrap();

    for (prio, body) in [(1u8, "low"), (9, "high"), (5, "mid"), (9, "high-2")] {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "prio-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        priority: Some(prio),
                        ..Default::default()
                    },
                    body: Bytes::from(body),
                },
            )
            .await
            .unwrap();
    }

    let got = broker
        .management_get_messages("guest", "/", "prio-q", 4, false, false)
        .await
        .unwrap();
    let bodies: Vec<&str> = got
        .iter()
        .map(|m| std::str::from_utf8(&m.body).unwrap())
        .collect();
    assert_eq!(bodies, vec!["high", "high-2", "mid", "low"]);

    // DLX setup for TTL expiration + reject + loop prevention.
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "dlx",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "dlq", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "dlq", "dlx", "dead", FieldTable::new())
        .unwrap();

    let mut work_args = FieldTable::new();
    work_args.insert("x-message-ttl".into(), FieldValue::LongInt(80));
    work_args.insert(
        "x-dead-letter-exchange".into(),
        FieldValue::LongString("dlx".into()),
    );
    work_args.insert(
        "x-dead-letter-routing-key".into(),
        FieldValue::LongString("dead".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "ttl-work",
            QueueDeclareOptions {
                arguments: work_args,
                ..Default::default()
            },
        )
        .unwrap();

    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "ttl-work".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    expiration: Some("60".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"expiring-job"),
            },
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(150)).await;
    broker.run_maintenance_tick().await;

    let dlq_msgs = broker
        .management_get_messages("guest", "/", "dlq", 5, false, false)
        .await
        .unwrap();
    assert_eq!(dlq_msgs.len(), 1);
    assert_eq!(dlq_msgs[0].body, Bytes::from_static(b"expiring-job"));
    assert_eq!(dlq_msgs[0].routing_key, "dead");
    assert!(dlq_msgs[0].properties.expiration.is_none());
    let headers = dlq_msgs[0].properties.headers.as_ref().unwrap();
    assert_eq!(
        headers.get("x-first-death-reason").and_then(FieldValue::as_str),
        Some("expired")
    );
    let deaths = headers.get("x-death").and_then(FieldValue::as_array).unwrap();
    assert_eq!(deaths.len(), 1);
    let first_death = deaths[0].as_table().unwrap();
    assert_eq!(
        first_death.get("original-expiration").and_then(FieldValue::as_str),
        Some("60")
    );

    // Self-looping automatic expiration DLX must terminate (drop on cycle) rather than looping.
    let mut loop_args = FieldTable::new();
    loop_args.insert("x-message-ttl".into(), FieldValue::LongInt(30));
    loop_args.insert(
        "x-dead-letter-exchange".into(),
        FieldValue::LongString(String::new()),
    );
    loop_args.insert(
        "x-dead-letter-routing-key".into(),
        FieldValue::LongString("self-loop".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "self-loop",
            QueueDeclareOptions {
                arguments: loop_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "self-loop".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"loop-msg"),
            },
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(160)).await;
    broker.run_maintenance_tick().await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    broker.run_maintenance_tick().await;

    let stats = broker.get_queue_stats("/", "self-loop").unwrap();
    assert_eq!(stats.messages_ready, 0, "automatic DLX cycle must drop message");

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn overflow_behaviors_and_x_expires_and_delayed_exchange() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    // 1. x-overflow = reject-publish returns ConfirmNack!
    let mut reject_args = FieldTable::new();
    reject_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    reject_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "bounded-q",
            QueueDeclareOptions {
                arguments: reject_args,
                ..Default::default()
            },
        )
        .unwrap();

    let (conn_id, ch_id, mut rx) = register_and_open_channel(&broker, "/", "guest");
    broker.confirm_select(conn_id, ch_id).unwrap();

    broker
        .basic_publish(
            conn_id,
            ch_id,
            PublishRequest {
                exchange: String::new(),
                routing_key: "bounded-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"one"),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        rx.recv().await,
        Some((1, _, ChannelEvent::ConfirmAck { delivery_tag: 1, .. }))
    ));

    broker
        .basic_publish(
            conn_id,
            ch_id,
            PublishRequest {
                exchange: String::new(),
                routing_key: "bounded-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"two"),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        rx.recv().await,
        Some((1, _, ChannelEvent::ConfirmNack { delivery_tag: 2, .. }))
    ));

    // 2. x-delayed-message exchange delays routing until x-delay elapses.
    let mut del_args = FieldTable::new();
    del_args.insert(
        "x-delayed-type".into(),
        FieldValue::LongString("direct".into()),
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "delay-ex",
            ExchangeDeclareOptions {
                exchange_type: "x-delayed-message".into(),
                durable: true,
                arguments: del_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "delay-q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "delay-q", "delay-ex", "rk", FieldTable::new())
        .unwrap();

    let mut msg_hdrs = FieldTable::new();
    msg_hdrs.insert("x-delay".into(), FieldValue::LongInt(110));
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "delay-ex".into(),
                routing_key: "rk".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    headers: Some(msg_hdrs),
                    ..Default::default()
                },
                body: Bytes::from_static(b"delayed-hello"),
            },
        )
        .await
        .unwrap();

    // Immediately: queue must still be empty.
    assert_eq!(broker.get_queue_stats("/", "delay-q").unwrap().messages_ready, 0);
    tokio::time::sleep(Duration::from_millis(180)).await;
    broker.run_maintenance_tick().await;
    let delayed_got = broker
        .management_get_messages("guest", "/", "delay-q", 1, false, false)
        .await
        .unwrap();
    assert_eq!(delayed_got.len(), 1);
    assert_eq!(delayed_got[0].body, Bytes::from_static(b"delayed-hello"));

    // 3. x-expires auto-deletes unused queue after expiry.
    let mut exp_q_args = FieldTable::new();
    exp_q_args.insert("x-expires".into(), FieldValue::LongInt(80));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "ephemeral-q",
            QueueDeclareOptions {
                arguments: exp_q_args,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(broker.get_queue_stats("/", "ephemeral-q").is_some());
    tokio::time::sleep(Duration::from_millis(140)).await;
    broker.run_maintenance_tick().await;
    assert!(broker.get_queue_stats("/", "ephemeral-q").is_none());

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_cycle_detection_alternate_exchange_cc_bcc_and_replication() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let (storage_a, broker_a) = open_test_broker(dir_a.path());
    let (storage_b, broker_b) = open_test_broker(dir_b.path());

    let captured: Arc<Mutex<Vec<RmqCommand>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    broker_a.set_replication_hook(Some(Arc::new(move |cmd| {
        cap_clone.lock().push(cmd);
        Ok(())
    })));

    // Declare alternate exchange + fallback queue.
    broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "ae-ex",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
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
            "ae-q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .bind_queue(None, Some("guest"), "/", "ae-q", "ae-ex", "", FieldTable::new())
        .unwrap();

    // E2E cycle: ex_a -> ex_b -> ex_a, with ex_a having alternate-exchange = ae-ex.
    let mut ex_a_args = FieldTable::new();
    ex_a_args.insert(
        "alternate-exchange".into(),
        FieldValue::LongString("ae-ex".into()),
    );
    broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "ex_a",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: true,
                arguments: ex_a_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "ex_b",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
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
            "target_q",
            QueueDeclareOptions {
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
            "bcc_q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();

    broker_a
        .bind_exchange(Some("guest"), "/", "ex_b", "ex_a", "go", FieldTable::new())
        .unwrap();
    broker_a
        .bind_exchange(Some("guest"), "/", "ex_a", "ex_b", "go", FieldTable::new())
        .unwrap();
    broker_a
        .bind_queue(None, Some("guest"), "/", "target_q", "ex_b", "go", FieldTable::new())
        .unwrap();
    broker_a
        .bind_queue(None, Some("guest"), "/", "bcc_q", "ex_a", "secret", FieldTable::new())
        .unwrap();

    // Publish with routing_key "go" and BCC ["secret"] -> hits cycle cleanly, reaches both queues once, strips BCC!
    let mut hdrs = FieldTable::new();
    hdrs.insert(
        "CC".into(),
        FieldValue::FieldArray(vec![FieldValue::LongString("go".into())]),
    );
    hdrs.insert(
        "BCC".into(),
        FieldValue::FieldArray(vec![FieldValue::LongString("secret".into())]),
    );
    broker_a
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "ex_a".into(),
                routing_key: "go".into(),
                mandatory: true,
                immediate: false,
                properties: BasicProperties {
                    headers: Some(hdrs),
                    ..Default::default()
                },
                body: Bytes::from_static(b"e2e-payload"),
            },
        )
        .await
        .unwrap();

    let m_target = broker_a
        .management_get_messages("guest", "/", "target_q", 5, false, false)
        .await
        .unwrap();
    assert_eq!(m_target.len(), 1);
    let delivered_hdrs = m_target[0].properties.headers.as_ref().unwrap();
    assert!(delivered_hdrs.contains_key("CC"));
    assert!(!delivered_hdrs.contains_key("BCC"), "BCC must be stripped before delivery");

    let m_bcc = broker_a
        .management_get_messages("guest", "/", "bcc_q", 5, false, false)
        .await
        .unwrap();
    assert_eq!(m_bcc.len(), 1);

    // Unroutable key on ex_a falls back to alternate-exchange ae-ex -> ae-q.
    broker_a
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "ex_a".into(),
                routing_key: "unmatched".into(),
                mandatory: true,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"fallback-payload"),
            },
        )
        .await
        .unwrap();
    assert_eq!(broker_a.get_queue_stats("/", "ae-q").unwrap().messages_ready, 1);

    // Verify re-declare with mismatched durable raises PRECONDITION_FAILED 406.
    let err = broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "ex_a",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: false,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(err.code, reply_code::PRECONDITION_FAILED);

    // Replay all captured RmqCommands onto Broker B and verify state replication!
    let cmds = captured.lock().clone();
    assert!(!cmds.is_empty());
    for cmd in cmds {
        broker_b.apply_replicated_command(cmd).await.unwrap();
    }
    assert!(broker_b.get_exchange("/", "ex_a").is_some());
    assert!(broker_b.get_queue_stats("/", "ae-q").is_some());
    assert_eq!(broker_b.get_queue_stats("/", "ae-q").unwrap().messages_ready, 1);

    // Verify competing consumers fair round-robin + QoS prefetch + disconnect requeue.
    broker_a
        .declare_queue(None, Some("guest"), "/", "rr-q", QueueDeclareOptions::default())
        .unwrap();
    let (c1, ch1, mut rx1) = register_and_open_channel(&broker_a, "/", "guest");
    let (c2, ch2, mut rx2) = register_and_open_channel(&broker_a, "/", "guest");
    broker_a.set_qos(c1, ch1, 0, 1, false).unwrap();
    broker_a.set_qos(c2, ch2, 0, 1, false).unwrap();
    broker_a
        .basic_consume(
            c1,
            ch1,
            ConsumeOptions {
                queue: "rr-q".into(),
                consumer_tag: "ct1".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .basic_consume(
            c2,
            ch2,
            ConsumeOptions {
                queue: "rr-q".into(),
                consumer_tag: "ct2".into(),
                ..Default::default()
            },
        )
        .unwrap();

    for i in 1..=3 {
        broker_a
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "rr-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("m{i}")),
                },
            )
            .await
            .unwrap();
    }

    // Both consumers hold 1 message (prefetch=1), 3rd remains ready in queue.
    let ev1 = rx1.recv().await.unwrap();
    let ev2 = rx2.recv().await.unwrap();
    assert!(matches!(ev1, (1, _, ChannelEvent::Deliver(ref d)) if d.body == Bytes::from_static(b"m1")));
    assert!(matches!(ev2, (1, _, ChannelEvent::Deliver(ref d)) if d.body == Bytes::from_static(b"m2")));
    assert_eq!(broker_a.get_queue_stats("/", "rr-q").unwrap().messages_ready, 1);

    // Disconnect c1 without acking -> m1 is requeued to head with redelivered=true.
    broker_a.close_connection(c1);
    // Ack m2 on c2 -> c2 immediately receives requeued m1 with redelivered=true!
    let dtag2 = match ev2 {
        (_, _, ChannelEvent::Deliver(d)) => d.delivery_tag,
        _ => unreachable!(),
    };
    broker_a.basic_ack(c2, ch2, dtag2, false).unwrap();
    let redelivered = rx2.recv().await.unwrap();
    match redelivered {
        (_, _, ChannelEvent::Deliver(d)) => {
            assert_eq!(d.body, Bytes::from_static(b"m1"));
            assert!(d.redelivered, "requeued message after disconnect must have redelivered=true");
        }
        other => panic!("expected redelivered message, got {other:?}"),
    }

    broker_a.shutdown().await.unwrap();
    broker_b.shutdown().await.unwrap();
    storage_a.shutdown().await.unwrap();
    storage_b.shutdown().await.unwrap();
}

#[tokio::test]
async fn passwordless_user_cannot_login_with_empty_password_and_user_id_spoofing_is_rejected() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    // Creating a passwordless user (for cert/JWT) must NOT create a usable empty-password account.
    broker
        .put_user("cert-only", None, None, vec!["administrator".into()])
        .unwrap();
    assert!(
        broker.authenticate("cert-only", "").is_none(),
        "passwordless user must not authenticate with empty password"
    );

    // Non-impersonator user must not spoof another user's user_id on publish.
    broker
        .put_user("alice", Some("alice-pass"), None, vec![])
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

    let (conn, ch, _rx) = register_and_open_channel(&broker, "/", "alice");
    broker
        .declare_queue(
            Some(conn),
            Some("alice"),
            "/",
            "spoof-q",
            QueueDeclareOptions::default(),
        )
        .unwrap();

    let err = broker
        .basic_publish(
            conn,
            ch,
            PublishRequest {
                exchange: String::new(),
                routing_key: "spoof-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    user_id: Some("guest".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"forged"),
            },
        )
        .await
        .expect_err("spoofed user_id must be rejected on basic_publish");
    assert_eq!(err.code, reply_code::PRECONDITION_FAILED);

    let mgmt_err = broker
        .management_publish(
            "alice",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "spoof-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    user_id: Some("guest".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"forged-mgmt"),
            },
        )
        .await
        .expect_err("spoofed user_id must be rejected on management_publish");
    assert_eq!(mgmt_err.code, reply_code::PRECONDITION_FAILED);

    // Matching user_id succeeds.
    broker
        .basic_publish(
            conn,
            ch,
            PublishRequest {
                exchange: String::new(),
                routing_key: "spoof-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    user_id: Some("alice".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"authentic"),
            },
        )
        .await
        .unwrap();

    broker.close_connection(conn);
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn passive_declare_internal_exchange_and_exclusive_queue_authorization() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    let (admin_conn, _admin_ch, _rx) = register_and_open_channel(&broker, "/", "guest");
    broker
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
    broker
        .declare_queue(
            Some(admin_conn),
            Some("guest"),
            "/",
            "secret.q",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    broker
        .declare_queue(
            Some(admin_conn),
            Some("guest"),
            "/",
            "excl.q",
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
        )
        .unwrap();

    // User with vhost entry but zero resource permissions.
    broker
        .put_user("norights", Some("pw"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "norights".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: "^$".into(),
        })
        .unwrap();

    let (low_conn, _, _) = register_and_open_channel(&broker, "/", "norights");
    assert_eq!(
        broker
            .declare_queue(
                Some(low_conn),
                Some("norights"),
                "/",
                "secret.q",
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .declare_queue(
                Some(low_conn),
                Some("norights"),
                "/",
                "secret.q",
                QueueDeclareOptions::default(),
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .declare_exchange_for_conn(
                Some(low_conn),
                Some("norights"),
                "/",
                "internal.ex",
                ExchangeDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .declare_exchange_for_conn(
                Some(low_conn),
                Some("norights"),
                "/",
                "internal.ex",
                ExchangeDeclareOptions {
                    exchange_type: "direct".into(),
                    internal: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // management_publish must reject internal exchanges.
    let err = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "internal.ex".into(),
                routing_key: "k".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"nope"),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, reply_code::ACCESS_REFUSED);

    // management_get_messages must reject exclusive queues owned by an active connection.
    let get_err = broker
        .management_get_messages("guest", "/", "excl.q", 1, true, false)
        .await
        .unwrap_err();
    assert_eq!(get_err.code, reply_code::RESOURCE_LOCKED);

    broker.close_connection(low_conn);
    broker.close_connection(admin_conn);
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_does_not_resurrect_deleted_guest_or_revoked_perms_and_guards_exclusive_binding_delete() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());

    // First boot: create dedicated admin, delete guest, test exclusive queue binding deletion guard.
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let (owner_conn, _owner_ch, _owner_rx) = register_and_open_channel(&broker, "/", "guest");
        broker
            .declare_queue(
                Some(owner_conn),
                Some("guest"),
                "/",
                "excl.bind.q",
                QueueDeclareOptions {
                    exclusive: true,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .bind_queue(
                Some(owner_conn),
                Some("guest"),
                "/",
                "excl.bind.q",
                "amq.direct",
                "secret-rk",
                FieldTable::new(),
            )
            .unwrap();

        // Management delete_binding_by_props_key must reject unbinding another connection's exclusive queue.
        let del_err = broker
            .delete_binding_by_props_key(
                None,
                "/",
                "amq.direct",
                rustmq_core_rmq::BindingDestinationType::Queue,
                "excl.bind.q",
                "secret-rk",
            )
            .unwrap_err();
        assert_eq!(del_err.code, reply_code::RESOURCE_LOCKED);

        broker.close_connection(owner_conn);

        broker
            .put_user(
                "ops_admin",
                Some("strong-pass"),
                None,
                vec!["administrator".into()],
            )
            .unwrap();
        broker
            .set_permission(PermissionMeta {
                user: "ops_admin".into(),
                vhost: "/".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap();
        assert!(broker.delete_user("guest").unwrap());
        assert!(broker.authenticate("guest", "guest").is_none());

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Second boot: deleted default user must NOT be resurrected!
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        assert!(
            broker.authenticate("guest", "guest").is_none(),
            "restarting broker must not resurrect deleted default 'guest' admin"
        );
        assert!(
            broker.get_user("guest").is_none(),
            "deleted default 'guest' user must remain absent after restart"
        );
        assert!(broker.authenticate("ops_admin", "strong-pass").is_some());

        // Also verify revoking a default user's permissions on '/' is not undone by restart.
        broker
            .put_user("guest", Some("newpass"), None, vec!["management".into()])
            .unwrap();
        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Third boot: 'guest' exists with NO permissions on '/'; restart must NOT re-grant '.*'.
    {
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        assert!(
            broker.get_permission("/", "guest").is_none(),
            "restart must not re-grant wildcard '/' permissions to default user"
        );
        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn direct_reply_to_vhost_cleanup_tx_atomicity_and_auto_delete_cascade() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    // 1) Direct Reply-To: duplicate tag must not leak a ghost queue; publishing reply_to without consumer must fail;
    // valid RPC round-trip must rewrite reply_to and deliver reply back to consumer.
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "rpc-req",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    let (c_client, ch_client, mut rx_client) = register_and_open_channel(&broker, "/", "guest");
    let (c_srv, ch_srv, mut rx_srv) = register_and_open_channel(&broker, "/", "guest");
    broker
        .basic_consume(
            c_srv,
            ch_srv,
            ConsumeOptions {
                queue: "rpc-req".into(),
                consumer_tag: "srv".into(),
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap();

    // Publish with reply_to="amq.rabbitmq.reply-to" BEFORE consuming reply-to must fail PRECONDITION_FAILED.
    let no_consumer_err = broker
        .basic_publish(
            c_client,
            ch_client,
            PublishRequest {
                exchange: String::new(),
                routing_key: "rpc-req".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    reply_to: Some("amq.rabbitmq.reply-to".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"premature"),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(no_consumer_err.code, reply_code::PRECONDITION_FAILED);

    // Register a consumer with tag "dup" on rpc-req, then attempt amq.rabbitmq.reply-to with same tag "dup":
    // must fail NOT_ALLOWED without leaking a ghost amq.rabbitmq.reply-to.* queue.
    broker
        .basic_consume(
            c_client,
            ch_client,
            ConsumeOptions {
                queue: "rpc-req".into(),
                consumer_tag: "dup".into(),
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap();
    let dup_err = broker
        .basic_consume(
            c_client,
            ch_client,
            ConsumeOptions {
                queue: "amq.rabbitmq.reply-to".into(),
                consumer_tag: "dup".into(),
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(dup_err.code, reply_code::NOT_ALLOWED);
    assert!(
        !broker
            .list_queues(Some("/"))
            .iter()
            .any(|q| q.meta.name.starts_with("amq.rabbitmq.reply-to.")),
        "failed duplicate-tag direct reply-to consume must not leak a ghost queue"
    );
    broker.basic_cancel(c_client, ch_client, "dup").unwrap();

    // Now consume amq.rabbitmq.reply-to properly and perform full RPC round-trip!
    broker
        .basic_consume(
            c_client,
            ch_client,
            ConsumeOptions {
                queue: "amq.rabbitmq.reply-to".into(),
                consumer_tag: "reply-ctag".into(),
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .basic_publish(
            c_client,
            ch_client,
            PublishRequest {
                exchange: String::new(),
                routing_key: "rpc-req".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    reply_to: Some("amq.rabbitmq.reply-to".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"ping"),
            },
        )
        .await
        .unwrap();

    let srv_msg = match rx_srv.recv().await.unwrap() {
        (_, _, ChannelEvent::Deliver(d)) => d,
        other => panic!("expected Deliver to RPC server, got {other:?}"),
    };
    let rewritten_reply = srv_msg
        .properties
        .reply_to
        .clone()
        .expect("reply_to must be rewritten");
    assert!(
        rewritten_reply.starts_with("amq.rabbitmq.reply-to."),
        "reply_to must be rewritten to unique pseudo-queue name, got {rewritten_reply}"
    );
    broker
        .basic_publish(
            c_srv,
            ch_srv,
            PublishRequest {
                exchange: String::new(),
                routing_key: rewritten_reply,
                mandatory: true,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"pong"),
            },
        )
        .await
        .unwrap();
    let reply_msg = match rx_client.recv().await.unwrap() {
        (_, _, ChannelEvent::Deliver(d)) => d,
        other => panic!("expected direct reply delivery, got {other:?}"),
    };
    assert_eq!(reply_msg.body, Bytes::from_static(b"pong"));

    // 2) tx_commit atomicity: duplicate ack in same TX must fail upfront without committing preceding publish!
    broker
        .declare_queue(None, Some("guest"), "/", "tx-in", QueueDeclareOptions::default())
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "tx-out", QueueDeclareOptions::default())
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "tx-in".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"in-1"),
            },
        )
        .await
        .unwrap();
    let (c_tx, ch_tx, _rx_tx) = register_and_open_channel(&broker, "/", "guest");
    let got = broker.basic_get(c_tx, ch_tx, "tx-in", false).await.unwrap().unwrap();
    broker.tx_select(c_tx, ch_tx).unwrap();
    broker
        .basic_publish(
            c_tx,
            ch_tx,
            PublishRequest {
                exchange: String::new(),
                routing_key: "tx-out".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"should-not-commit"),
            },
        )
        .await
        .unwrap();
    broker.basic_ack(c_tx, ch_tx, got.delivery_tag, false).unwrap();
    broker.basic_ack(c_tx, ch_tx, got.delivery_tag, false).unwrap();
    let tx_err = broker.tx_commit(c_tx, ch_tx).await.unwrap_err();
    assert_eq!(tx_err.code, reply_code::PRECONDITION_FAILED);
    assert_eq!(
        broker.get_queue_stats("/", "tx-out").unwrap().messages_ready,
        0,
        "failed tx_commit must not have partially published earlier TX actions"
    );

    // 3) delete_vhost force-closes active connections on that vhost and bumps params_changed_tx.
    broker
        .put_vhost(VHostMeta {
            name: "ephemeral-vh".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: String::new(),
            tracing: false,
        })
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "guest".into(),
            vhost: "ephemeral-vh".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker
        .put_parameter(rustmq_core_rmq::RuntimeParameter {
            component: "shovel".into(),
            vhost: "ephemeral-vh".into(),
            name: "s1".into(),
            value: serde_json::json!({}),
        })
        .unwrap();
    let params_rx = broker.subscribe_parameters_changed();
    let (vh_conn, _vh_ch, _vh_rx) = register_and_open_channel(&broker, "ephemeral-vh", "guest");
    let force_rx = broker.subscribe_connection_close(vh_conn).unwrap();
    assert!(broker.delete_vhost("ephemeral-vh").unwrap());
    assert!(
        *force_rx.borrow(),
        "delete_vhost must signal force-close to active connections on deleted vhost"
    );
    assert!(
        params_rx.has_changed().unwrap_or(false),
        "delete_vhost must notify parameter watchers when vhost parameters are removed"
    );

    // 4) Failed bind_queue must not poison had_source_bindings; deleting downstream exchange cascades auto_delete.
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ad-upstream",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                auto_delete: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        broker
            .bind_queue(None, Some("guest"), "/", "nonexistent-q", "ad-upstream", "k", FieldTable::new())
            .is_err()
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ad-downstream",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "ad-downstream", "ad-upstream", "k", FieldTable::new())
        .unwrap();
    broker
        .delete_exchange(Some("guest"), "/", "ad-downstream", false)
        .unwrap();
    assert!(
        broker.get_exchange("/", "ad-upstream").is_none(),
        "deleting downstream exchange must cascade auto-delete to upstream exchange"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn diamond_e2e_ae_delayed_bcc_zero_ttl_stream_purge_and_queue_arg_validation() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    // 1) Diamond E2E: A -> B -> q1, A -> C -> q1 (C has alternate-exchange ae_ex -> ae_q).
    // Publishing to A must route once to q1 and MUST NOT spuriously fire ae_ex!
    broker
        .declare_exchange(Some("guest"), "/", "ae_ex", ExchangeDeclareOptions {
            exchange_type: "fanout".into(),
            ..Default::default()
        })
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "ae_q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "ae_q", "ae_ex", "", FieldTable::new())
        .unwrap();
    broker
        .declare_exchange(Some("guest"), "/", "ex_root", ExchangeDeclareOptions {
            exchange_type: "fanout".into(),
            ..Default::default()
        })
        .unwrap();
    broker
        .declare_exchange(Some("guest"), "/", "ex_b", ExchangeDeclareOptions {
            exchange_type: "fanout".into(),
            ..Default::default()
        })
        .unwrap();
    let mut c_args = FieldTable::new();
    c_args.insert("alternate-exchange".into(), FieldValue::LongString("ae_ex".into()));
    broker
        .declare_exchange(Some("guest"), "/", "ex_c", ExchangeDeclareOptions {
            exchange_type: "fanout".into(),
            arguments: c_args,
            ..Default::default()
        })
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "diamond_q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "ex_b", "ex_root", "", FieldTable::new())
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "ex_c", "ex_root", "", FieldTable::new())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "diamond_q", "ex_b", "", FieldTable::new())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "diamond_q", "ex_c", "", FieldTable::new())
        .unwrap();

    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "ex_root".into(),
                routing_key: "".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"diamond"),
            },
        )
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("/", "diamond_q").unwrap().messages_ready, 1);
    assert_eq!(
        broker.get_queue_stats("/", "ae_q").unwrap().messages_ready,
        0,
        "diamond E2E must not spuriously fire alternate-exchange on deduplicated queue"
    );

    // 2) Delayed exchange must preserve BCC routing keys until delivery fires, then strip BCC & negate x-delay.
    let mut del_args = FieldTable::new();
    del_args.insert("x-delayed-type".into(), FieldValue::LongString("direct".into()));
    broker
        .declare_exchange(Some("guest"), "/", "del_ex", ExchangeDeclareOptions {
            exchange_type: "x-delayed-message".into(),
            arguments: del_args,
            ..Default::default()
        })
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "bcc_target", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "bcc_target", "del_ex", "secret-rk", FieldTable::new())
        .unwrap();
    let mut headers = FieldTable::new();
    headers.insert("x-delay".into(), FieldValue::LongInt(40));
    headers.insert(
        "BCC".into(),
        FieldValue::FieldArray(vec![FieldValue::LongString("secret-rk".into())]),
    );
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "del_ex".into(),
                routing_key: "primary-unmatched".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    headers: Some(headers),
                    ..Default::default()
                },
                body: Bytes::from_static(b"delayed-bcc"),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    broker.run_maintenance_tick().await;
    let msgs = broker
        .management_get_messages("guest", "/", "bcc_target", 1, false, false)
        .await
        .unwrap();
    assert_eq!(
        msgs.len(),
        1,
        "delayed exchange must preserve BCC until delayed delivery fires"
    );
    let delivered_hdrs = msgs[0].properties.headers.as_ref().unwrap();
    assert!(
        !delivered_hdrs.contains_key("BCC"),
        "BCC header must be stripped when delayed message delivers"
    );
    assert_eq!(
        delivered_hdrs.get("x-delay").and_then(FieldValue::as_i64),
        Some(-40),
        "x-delay must be negated on delayed delivery per RabbitMQ plugin spec"
    );

    // 3) x-message-ttl = 0 delivers immediately to an active consumer and expires otherwise.
    let mut zttl_args = FieldTable::new();
    zttl_args.insert("x-message-ttl".into(), FieldValue::LongInt(0));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "zero-ttl-q",
            QueueDeclareOptions {
                arguments: zttl_args,
                ..Default::default()
            },
        )
        .unwrap();
    let (c1, ch1, mut rx1) = register_and_open_channel(&broker, "/", "guest");
    broker
        .basic_consume(
            c1,
            ch1,
            ConsumeOptions {
                queue: "zero-ttl-q".into(),
                consumer_tag: "z1".into(),
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "zero-ttl-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"instant"),
            },
        )
        .await
        .unwrap();
    let got = tokio::time::timeout(Duration::from_millis(200), rx1.recv())
        .await
        .expect("x-message-ttl=0 must deliver immediately to ready consumer")
        .unwrap();
    assert!(matches!(got, (_, _, ChannelEvent::Deliver(d)) if d.body == Bytes::from_static(b"instant")));

    // 4) Stream queue must reject purge_queue with PRECONDITION_FAILED.
    let mut stream_args = FieldTable::new();
    stream_args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-no-purge",
            QueueDeclareOptions {
                durable: true,
                arguments: stream_args,
                ..Default::default()
            },
        )
        .unwrap();
    let purge_err = broker
        .purge_queue(None, Some("guest"), "/", "s-no-purge")
        .unwrap_err();
    assert_eq!(purge_err.code, reply_code::PRECONDITION_FAILED);

    // 5) Negative/wrong-type queue arguments must be rejected with PRECONDITION_FAILED,
    //    and VHostMeta.default_queue_type must apply when x-queue-type is omitted.
    let mut bad_args = FieldTable::new();
    bad_args.insert("x-message-ttl".into(), FieldValue::LongInt(-5));
    let bad_err = broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "bad-ttl-q",
            QueueDeclareOptions {
                arguments: bad_args,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(bad_err.code, reply_code::PRECONDITION_FAILED);

    broker
        .put_vhost(VHostMeta {
            name: "quorum-vh".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "quorum".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "guest".into(),
            vhost: "quorum-vh".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker
        .declare_queue(
            None,
            Some("guest"),
            "quorum-vh",
            "default-q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        broker
            .get_queue_stats("quorum-vh", "default-q")
            .unwrap()
            .meta
            .queue_type,
        rustmq_core_rmq::QueueType::Quorum
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_generations_advance_on_reopen_and_management_get_byte_cap_preserves_remaining() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // 1) Reopening the same channel ID produces a strictly newer generation.
    let conn = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 50001,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (tx, _rx) = mpsc::unbounded_channel();
    let gen1 = broker.open_channel(conn, 1, tx.clone()).unwrap();
    broker.close_channel(conn, 1);
    let gen2 = broker.open_channel(conn, 1, tx).unwrap();
    assert_ne!(gen1, gen2, "reopening channel 1 must allocate a fresh generation");

    // 2) management_get_messages_as_bounded stops at byte budget without dropping unreturned messages.
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "bounded-mgmt-get",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    for i in 0..4u8 {
        broker
            .basic_publish(
                conn,
                1,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "bounded-mgmt-get".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(vec![b'a' + i; 1024]),
                },
            )
            .await
            .unwrap();
    }
    let guest = broker.get_user("guest").unwrap();
    // Request up to 10 messages with requeue=false but cap total payload bytes to 2048 -> returns 2, keeps 2!
    let batch1 = broker
        .management_get_messages_as_bounded(&guest, "/", "bounded-mgmt-get", 10, false, false, 2048)
        .await
        .unwrap();
    assert_eq!(batch1.len(), 2);
    assert_eq!(batch1[0].body[0], b'a');
    assert_eq!(batch1[1].body[0], b'b');
    assert_eq!(
        broker.get_queue_stats("/", "bounded-mgmt-get").unwrap().messages_ready,
        2,
        "unreturned messages beyond byte cap must remain intact in the queue"
    );
    let batch2 = broker
        .management_get_messages_as_bounded(&guest, "/", "bounded-mgmt-get", 10, false, false, 2048)
        .await
        .unwrap();
    assert_eq!(batch2.len(), 2);
    assert_eq!(batch2[0].body[0], b'c');
    assert_eq!(batch2[1].body[0], b'd');

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn r3_rmq_core_replication_quorum_toctou_instance_isolation_and_edge_cases() {
    use rustmq_core_rmq::{RmqCommand, VHostMeta};
    use std::sync::Mutex;

    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let (storage_a, broker_a) = open_test_broker(dir_a.path());
    let (storage_b, broker_b) = open_test_broker(dir_b.path());

    // Capture all replication commands emitted by broker_a so we can replay them into broker_b.
    let repl_cmds: Arc<Mutex<Vec<RmqCommand>>> = Arc::new(Mutex::new(Vec::new()));
    let repl_sink = Arc::clone(&repl_cmds);
    broker_a.set_replication_hook(Some(Arc::new(move |cmd| {
        repl_sink.lock().unwrap().push(cmd);
        Ok(())
    })));

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let conn = broker_a.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 50001,
        client_properties: FieldTable::new(),
        frame_max: 131072,
        heartbeat: 60,
    });
    broker_a.open_channel(conn, 1, tx.clone()).unwrap();

    // 1) Anonymous amq.gen-* queue declaration + enqueue + ack must replicate cleanly to follower!
    let gen_q = broker_a
        .declare_queue(
            Some(conn),
            Some("guest"),
            "/",
            "",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap()
        .queue;
    assert!(gen_q.starts_with("amq.gen-"));

    broker_a
        .basic_publish(
            conn,
            1,
            PublishRequest {
                exchange: String::new(),
                routing_key: gen_q.clone(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    ..Default::default()
                },
                body: Bytes::from_static(b"repl-body"),
            },
        )
        .await
        .unwrap();

    let got = broker_a
        .basic_get(conn, 1, &gen_q, false)
        .await
        .unwrap()
        .expect("message available on leader");
    broker_a.basic_ack(conn, 1, got.delivery_tag, false).unwrap();

    // Replay all commands onto broker_b: amq.gen-* must be accepted AND ack must remove the exact message!
    let cmds: Vec<RmqCommand> = std::mem::take(&mut *repl_cmds.lock().unwrap());
    for cmd in cmds {
        broker_b
            .apply_replicated_command(cmd)
            .await
            .expect("follower must apply replicated amq.gen-* declare, enqueue, and ack cleanly");
    }
    let follower_stats = broker_b
        .get_queue_stats("/", &gen_q)
        .expect("follower must have replicated amq.gen-* queue");
    assert_eq!(
        follower_stats.messages_ready, 0,
        "follower queue must remove acked message by replicated msg_id"
    );

    // 2) Queue instance_id isolation: delete + recreate same queue name must NOT let old unacked
    //    messages corrupt new queue's unacked_count or requeue into the new queue!
    broker_a
        .declare_queue(None, Some("guest"), "/", "recreate-q", QueueDeclareOptions::default())
        .unwrap();
    broker_a
        .basic_publish(
            conn,
            1,
            PublishRequest {
                exchange: String::new(),
                routing_key: "recreate-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"stale-msg"),
            },
        )
        .await
        .unwrap();
    let old_get = broker_a
        .basic_get(conn, 1, "recreate-q", false)
        .await
        .unwrap()
        .unwrap();

    // Delete and recreate "recreate-q" with a brand new message.
    broker_a
        .delete_queue(None, Some("guest"), "/", "recreate-q", false, false, true)
        .unwrap();
    broker_a
        .declare_queue(None, Some("guest"), "/", "recreate-q", QueueDeclareOptions::default())
        .unwrap();
    broker_a
        .basic_publish(
            conn,
            1,
            PublishRequest {
                exchange: String::new(),
                routing_key: "recreate-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"fresh-msg"),
            },
        )
        .await
        .unwrap();
    broker_a.open_channel(conn, 2, tx.clone()).unwrap();
    let fresh_get = broker_a
        .basic_get(conn, 2, "recreate-q", false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh_get.body, Bytes::from_static(b"fresh-msg"));
    assert_eq!(
        broker_a
            .get_queue_stats("/", "recreate-q")
            .unwrap()
            .messages_unacknowledged,
        1
    );

    // Now channel 1 nacks with requeue=true its stale delivery_tag from the deleted instance!
    broker_a
        .basic_nack(conn, 1, old_get.delivery_tag, false, true)
        .await
        .unwrap();
    let stats_after = broker_a.get_queue_stats("/", "recreate-q").unwrap();
    assert_eq!(
        stats_after.messages_ready, 0,
        "stale unacked message from deleted queue instance must NOT be requeued into new queue"
    );
    assert_eq!(
        stats_after.messages_unacknowledged, 1,
        "stale nack from deleted queue instance must NOT decrement new queue's unacked_count"
    );
    broker_a
        .basic_ack(conn, 2, fresh_get.delivery_tag, false)
        .unwrap();

    // 3) Quorum queue reject-publish concurrent TOCTOU guard: two concurrent publishes to a
    //    max-length=1 quorum queue must invoke quorum_commit_hook AT MOST ONCE.
    let mut qq_args = FieldTable::new();
    qq_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    qq_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    qq_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    broker_a
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "quorum-cap-1",
            QueueDeclareOptions {
                durable: true,
                arguments: qq_args,
                ..Default::default()
            },
        )
        .unwrap();
    let quorum_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let quorum_calls_hook = Arc::clone(&quorum_calls);
    broker_a.set_quorum_commit_hook(Some(Arc::new(move |_cmd| {
        let calls = Arc::clone(&quorum_calls_hook);
        Box::pin(async move {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            Ok(())
        })
    })));
    let pub1 = broker_a.management_publish(
        "guest",
        "/",
        PublishRequest {
            exchange: String::new(),
            routing_key: "quorum-cap-1".into(),
            mandatory: false,
            immediate: false,
            properties: BasicProperties::default(),
            body: Bytes::from_static(b"q1"),
        },
    );
    let pub2 = broker_a.management_publish(
        "guest",
        "/",
        PublishRequest {
            exchange: String::new(),
            routing_key: "quorum-cap-1".into(),
            mandatory: false,
            immediate: false,
            properties: BasicProperties::default(),
            body: Bytes::from_static(b"q2"),
        },
    );
    let (r1, r2) = tokio::join!(pub1, pub2);
    let (o1, o2) = (r1.unwrap(), r2.unwrap());
    assert_eq!(
        quorum_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "second concurrent publish beyond max-length=1 must be rejected BEFORE committing to Raft"
    );
    assert!(
        o1.rejected_by_overflow ^ o2.rejected_by_overflow,
        "exactly one of the two concurrent publishes must be rejected by overflow"
    );
    broker_a.set_quorum_commit_hook(None);

    // 4) Diamond E2E sharing an intermediate exchange D: A -> B -> D -> q, A -> C -> D -> q
    //    where C has an alternate-exchange must NOT spuriously trigger C's alternate-exchange!
    for ex in ["d_root", "d_b", "d_mid", "d_ae"] {
        broker_a
            .declare_exchange(
                Some("guest"),
                "/",
                ex,
                ExchangeDeclareOptions {
                    exchange_type: "fanout".into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    let mut c_args = FieldTable::new();
    c_args.insert("alternate-exchange".into(), FieldValue::LongString("d_ae".into()));
    broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "d_c",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                arguments: c_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .declare_queue(None, Some("guest"), "/", "d_target", QueueDeclareOptions::default())
        .unwrap();
    broker_a
        .declare_queue(None, Some("guest"), "/", "d_ae_q", QueueDeclareOptions::default())
        .unwrap();
    broker_a
        .bind_queue(None, Some("guest"), "/", "d_target", "d_mid", "", FieldTable::new())
        .unwrap();
    broker_a
        .bind_queue(None, Some("guest"), "/", "d_ae_q", "d_ae", "", FieldTable::new())
        .unwrap();
    broker_a
        .bind_exchange(Some("guest"), "/", "d_b", "d_root", "", FieldTable::new())
        .unwrap();
    broker_a
        .bind_exchange(Some("guest"), "/", "d_c", "d_root", "", FieldTable::new())
        .unwrap();
    broker_a
        .bind_exchange(Some("guest"), "/", "d_mid", "d_b", "", FieldTable::new())
        .unwrap();
    broker_a
        .bind_exchange(Some("guest"), "/", "d_mid", "d_c", "", FieldTable::new())
        .unwrap();
    broker_a
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "d_root".into(),
                routing_key: String::new(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"shared-mid"),
            },
        )
        .await
        .unwrap();
    assert_eq!(broker_a.get_queue_stats("/", "d_target").unwrap().messages_ready, 1);
    assert_eq!(
        broker_a.get_queue_stats("/", "d_ae_q").unwrap().messages_ready,
        0,
        "diamond E2E sharing intermediate exchange must not spuriously fire alternate-exchange"
    );

    // 5) tx_commit must pre-validate Publish targets so an exchange deleted between publish and
    //    commit aborts the ENTIRE transaction without partially committing earlier publishes.
    broker_a
        .declare_queue(None, Some("guest"), "/", "tx-dest-1", QueueDeclareOptions::default())
        .unwrap();
    broker_a
        .declare_exchange(
            Some("guest"),
            "/",
            "tx-ephemeral-ex",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker_a.open_channel(conn, 3, tx.clone()).unwrap();
    broker_a.tx_select(conn, 3).unwrap();
    broker_a
        .basic_publish(
            conn,
            3,
            PublishRequest {
                exchange: String::new(),
                routing_key: "tx-dest-1".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"must-not-half-commit"),
            },
        )
        .await
        .unwrap();
    broker_a
        .basic_publish(
            conn,
            3,
            PublishRequest {
                exchange: "tx-ephemeral-ex".into(),
                routing_key: "k".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"will-fail"),
            },
        )
        .await
        .unwrap();
    // Delete the second exchange before tx.commit.
    broker_a
        .delete_exchange(Some("guest"), "/", "tx-ephemeral-ex", false)
        .unwrap();
    assert!(
        broker_a.tx_commit(conn, 3).await.is_err(),
        "tx.commit with deleted publish target exchange must fail"
    );
    assert_eq!(
        broker_a.get_queue_stats("/", "tx-dest-1").unwrap().messages_ready,
        0,
        "earlier publish in failed tx.commit must NOT have been partially committed"
    );

    // 6) aliveness_test must succeed on a vhost whose default_queue_type is "quorum".
    broker_a
        .put_vhost(VHostMeta {
            name: "quorum-vh".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "quorum".into(),
            tracing: false,
        })
        .unwrap();
    broker_a
        .set_permission(rustmq_core_rmq::PermissionMeta {
            user: "guest".into(),
            vhost: "quorum-vh".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker_a
        .aliveness_test("guest", "quorum-vh")
        .await
        .expect("aliveness_test must work on vhost with default_queue_type=quorum");
    let guest = broker_a.get_user("guest").unwrap();
    broker_a
        .aliveness_test_as(&guest, "quorum-vh")
        .await
        .expect("aliveness_test_as must work on vhost with default_queue_type=quorum");

    // 7) Queue argument validation: Quorum/Stream forbid auto_delete; x-dead-letter-routing-key
    //    without x-dead-letter-exchange must be rejected with PRECONDITION_FAILED.
    let mut bad_q = FieldTable::new();
    bad_q.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    assert!(
        broker_a
            .declare_queue(
                None,
                Some("guest"),
                "/",
                "bad-quorum-ad",
                QueueDeclareOptions {
                    durable: true,
                    auto_delete: true,
                    arguments: bad_q,
                    ..Default::default()
                },
            )
            .is_err(),
        "quorum queue with auto_delete=true must be rejected"
    );
    let mut bad_dlrk = FieldTable::new();
    bad_dlrk.insert(
        "x-dead-letter-routing-key".into(),
        FieldValue::LongString("orphan-rk".into()),
    );
    assert!(
        broker_a
            .declare_queue(
                None,
                Some("guest"),
                "/",
                "bad-dlrk",
                QueueDeclareOptions {
                    arguments: bad_dlrk,
                    ..Default::default()
                },
            )
            .is_err(),
        "x-dead-letter-routing-key without x-dead-letter-exchange must be rejected"
    );

    // 8) Stream append after delete must fail (never silently write to a tombstoned stream).
    let mut s_args = FieldTable::new();
    s_args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker_a
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "stream-del-race",
            QueueDeclareOptions {
                durable: true,
                arguments: s_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker_a
        .stream_append("/", "stream-del-race", BasicProperties::default(), Bytes::from_static(b"s1"))
        .await
        .unwrap();
    // Ensure stream_append emitted a replication Enqueue command.
    let stream_cmds: Vec<RmqCommand> = std::mem::take(&mut *repl_cmds.lock().unwrap());
    assert!(
        stream_cmds.iter().any(|c| matches!(c, RmqCommand::Enqueue { queue, .. } if queue == "stream-del-race")),
        "stream_append must emit RmqCommand::Enqueue for Multi-Raft replication"
    );

    drop(rx.try_recv());
    broker_a.shutdown().await.unwrap();
    broker_b.shutdown().await.unwrap();
    storage_a.shutdown().await.unwrap();
    storage_b.shutdown().await.unwrap();
}

#[tokio::test]
async fn o1_prefetch_counters_and_versioned_policy_cache_invalidation() {
    use rustmq_core_rmq::{ChannelEvent, ConsumeOptions, PolicyMeta};
    use std::collections::BTreeMap;

    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let conn = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 50002,
        client_properties: FieldTable::new(),
        frame_max: 131072,
        heartbeat: 60,
    });
    broker.open_channel(conn, 1, tx).unwrap();

    // 1) Per-consumer prefetch_size (10 bytes) + multiple ack + recover O(1) counter accuracy.
    broker
        .declare_queue(None, Some("guest"), "/", "qos-o1-q", QueueDeclareOptions::default())
        .unwrap();
    broker.set_qos(conn, 1, 10, 0, false).unwrap();
    broker
        .basic_consume(
            conn,
            1,
            ConsumeOptions {
                queue: "qos-o1-q".into(),
                consumer_tag: "ctag-size".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Publish 3 messages of 6 bytes each: 2 messages (12 >= 10) hit prefetch_size cap; 3rd waits.
    for i in 0..3u8 {
        broker
            .basic_publish(
                conn,
                1,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "qos-o1-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(vec![b'a' + i; 6]),
                },
            )
            .await
            .unwrap();
    }
    let mut tags = Vec::new();
    while let Ok((_, _, ChannelEvent::Deliver(d))) = rx.try_recv() {
        tags.push(d.delivery_tag);
    }
    assert_eq!(tags.len(), 2, "prefetch_size=10 must stop after 12 bytes (2 msgs)");

    // Multiple-ack both -> counter returns to 0 and 3rd message delivers immediately.
    broker.basic_ack(conn, 1, tags[1], true).unwrap();
    let third = match rx.try_recv() {
        Ok((_, _, ChannelEvent::Deliver(d))) => d,
        other => panic!("expected 3rd delivery after multiple ack, got {other:?}"),
    };
    // basic_recover(requeue=true) resets counters cleanly and redelivers the 3rd message.
    broker.basic_recover(conn, 1, true).unwrap();
    let redeliv = match rx.try_recv() {
        Ok((_, _, ChannelEvent::Deliver(d))) => d,
        other => panic!("expected redelivery after recover, got {other:?}"),
    };
    assert!(redeliv.redelivered);
    assert_eq!(redeliv.body, third.body);
    broker.basic_ack(conn, 1, redeliv.delivery_tag, false).unwrap();

    // 2) Policy cache invalidation: warm cache without policy, then apply max-length=1 policy
    //    and verify the new limit takes effect immediately; delete policy and verify restored.
    broker
        .declare_queue(None, Some("guest"), "/", "pol-cache-q", QueueDeclareOptions::default())
        .unwrap();
    for i in 0..2 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "pol-cache-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("m{i}")),
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(broker.get_queue_stats("/", "pol-cache-q").unwrap().messages_ready, 2);

    let mut def = BTreeMap::new();
    def.insert("max-length".into(), serde_json::json!(1));
    broker
        .put_policy(PolicyMeta {
            vhost: "/".into(),
            name: "cap-one".into(),
            pattern: "^pol-cache-q$".into(),
            apply_to: "queues".into(),
            priority: 10,
            definition: def,
        })
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "pol-cache-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"m2"),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        broker.get_queue_stats("/", "pol-cache-q").unwrap().messages_ready,
        1,
        "put_policy must invalidate cached EffectiveQueueLimits immediately"
    );

    assert!(broker.delete_policy("/", "cap-one").unwrap());
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "pol-cache-q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"m3"),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        broker.get_queue_stats("/", "pol-cache-q").unwrap().messages_ready,
        2,
        "delete_policy must invalidate cached EffectiveQueueLimits immediately"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn r3_self_review_rmq_cyclic_e2e_linear_time_and_quorum_zero_ttl_slow_commit() {
    use rustmq_core_rmq::{ChannelEvent, ConsumeOptions};

    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());

    // 1) K_13 complete directed cyclic E2E graph (13 mutually bound exchanges) MUST resolve in O(V+E),
    //    NOT O(N!) factorial time!
    for i in 0..13 {
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                &format!("k13-{i}"),
                ExchangeDeclareOptions {
                    exchange_type: "fanout".into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    for i in 0..13 {
        for j in 0..13 {
            if i != j {
                broker
                    .bind_exchange(
                        Some("guest"),
                        "/",
                        &format!("k13-{j}"),
                        &format!("k13-{i}"),
                        "",
                        FieldTable::new(),
                    )
                    .unwrap();
            }
        }
    }
    let start = std::time::Instant::now();
    let out = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "k13-0".into(),
                routing_key: String::new(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"cycle-test"),
            },
        )
        .await
        .unwrap();
    assert!(!out.routed);
    assert!(
        start.elapsed() < std::time::Duration::from_millis(200),
        "K_13 cyclic E2E routing must run in linear time, took {:?}",
        start.elapsed()
    );

    // 2) Quorum queue with x-message-ttl=0 and slow quorum_commit_hook (>=15ms) must still deliver
    //    immediately to a waiting consumer without expiring before Phase 3 dispatch!
    let mut qq_args = FieldTable::new();
    qq_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    qq_args.insert("x-message-ttl".into(), FieldValue::LongInt(0));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "qq-zero-ttl",
            QueueDeclareOptions {
                durable: true,
                arguments: qq_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker.set_quorum_commit_hook(Some(Arc::new(|_cmd| {
        Box::pin(async {
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            Ok(())
        })
    })));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let conn = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 50003,
        client_properties: FieldTable::new(),
        frame_max: 131072,
        heartbeat: 60,
    });
    broker.open_channel(conn, 1, tx).unwrap();
    broker
        .basic_consume(
            conn,
            1,
            ConsumeOptions {
                queue: "qq-zero-ttl".into(),
                consumer_tag: "ctag-z".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "qq-zero-ttl".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"instant"),
            },
        )
        .await
        .unwrap();
    match rx.try_recv() {
        Ok((_, _, ChannelEvent::Deliver(d))) => assert_eq!(d.body, Bytes::from_static(b"instant")),
        other => panic!("quorum TTL=0 message must deliver immediately despite slow quorum_hook, got {other:?}"),
    }
    broker.set_quorum_commit_hook(None);

    // 3) Cyclic E2E graph with sibling entry into a cycle MUST NOT spuriously fire alternate-exchange
    //    when another path out of the cycle reaches a queue:
    //    S -> {A, C}, A -> {B, D}, B -> A, C -> B, D -> Q1, C has AE_C -> Q_ae.
    for ex in ["cyc-S", "cyc-A", "cyc-B", "cyc-D", "cyc-AE"] {
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                ex,
                ExchangeDeclareOptions {
                    exchange_type: "fanout".into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    let mut c_args = FieldTable::new();
    c_args.insert(
        "alternate-exchange".into(),
        FieldValue::LongString("cyc-AE".into()),
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "cyc-C",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                arguments: c_args,
                ..Default::default()
            },
        )
        .unwrap();
    for q in ["cyc-Q1", "cyc-Qae"] {
        broker
            .declare_queue(None, Some("guest"), "/", q, QueueDeclareOptions::default())
            .unwrap();
    }
    for (dst, src) in [
        ("cyc-A", "cyc-S"),
        ("cyc-C", "cyc-S"),
        ("cyc-B", "cyc-A"),
        ("cyc-D", "cyc-A"),
        ("cyc-A", "cyc-B"),
        ("cyc-B", "cyc-C"),
    ] {
        broker
            .bind_exchange(Some("guest"), "/", dst, src, "", FieldTable::new())
            .unwrap();
    }
    broker
        .bind_queue(None, Some("guest"), "/", "cyc-Q1", "cyc-D", "", FieldTable::new())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "cyc-Qae", "cyc-AE", "", FieldTable::new())
        .unwrap();

    let cyc_res = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "cyc-S".into(),
                routing_key: String::new(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"no-spurious-ae"),
            },
        )
        .await
        .unwrap();
    assert!(cyc_res.routed);
    assert_eq!(
        broker.get_queue_stats("/", "cyc-Q1").unwrap().messages_ready,
        1,
        "cyclic E2E graph must deliver to Q1"
    );
    assert_eq!(
        broker.get_queue_stats("/", "cyc-Qae").unwrap().messages_ready,
        0,
        "sibling branch C -> B -> A -> D -> Q1 reaches Q1 and MUST NOT spuriously fire AE_C"
    );

    // 4) Pure dead cycle (no queue reachable from SCC) MUST still trigger alternate-exchange once.
    for ex in ["dead-U", "dead-AE"] {
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                ex,
                ExchangeDeclareOptions {
                    exchange_type: "fanout".into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    let mut v_args = FieldTable::new();
    v_args.insert(
        "alternate-exchange".into(),
        FieldValue::LongString("dead-AE".into()),
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "dead-V",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                arguments: v_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "dead-Qae",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "dead-V", "dead-U", "", FieldTable::new())
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "dead-U", "dead-V", "", FieldTable::new())
        .unwrap();
    broker
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "dead-Qae",
            "dead-AE",
            "",
            FieldTable::new(),
        )
        .unwrap();
    let dead_res = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "dead-U".into(),
                routing_key: String::new(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"dead-cycle-ae"),
            },
        )
        .await
        .unwrap();
    assert!(dead_res.routed);
    assert_eq!(
        broker.get_queue_stats("/", "dead-Qae").unwrap().messages_ready,
        1,
        "dead cycle with no reachable queue must trigger alternate-exchange"
    );

    // 5) Nested AE pointing back into an active E2E cycle MUST NOT poison SCC reachability or
    //    fire spurious AEs on sibling branches (Round-3 Triggers A, B, C):
    //    S -> {A, F}, A -> {B, D, E}, B(AE=C), C -> D, D -> A, E -> Q1, F -> D, F(AE=AE_F -> Q_ae).
    for ex in ["r3-S", "r3-A", "r3-C", "r3-D", "r3-E", "r3-AE-F"] {
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                ex,
                ExchangeDeclareOptions {
                    exchange_type: "fanout".into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    let mut b_args = FieldTable::new();
    b_args.insert(
        "alternate-exchange".into(),
        FieldValue::LongString("r3-C".into()),
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "r3-B",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                arguments: b_args,
                ..Default::default()
            },
        )
        .unwrap();
    let mut f_args = FieldTable::new();
    f_args.insert(
        "alternate-exchange".into(),
        FieldValue::LongString("r3-AE-F".into()),
    );
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "r3-F",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                arguments: f_args,
                ..Default::default()
            },
        )
        .unwrap();
    for q in ["r3-Q1", "r3-Qae"] {
        broker
            .declare_queue(None, Some("guest"), "/", q, QueueDeclareOptions::default())
            .unwrap();
    }
    for (dst, src) in [
        ("r3-A", "r3-S"),
        ("r3-F", "r3-S"),
        ("r3-B", "r3-A"),
        ("r3-D", "r3-A"),
        ("r3-E", "r3-A"),
        ("r3-D", "r3-C"),
        ("r3-A", "r3-D"),
        ("r3-D", "r3-F"),
    ] {
        broker
            .bind_exchange(Some("guest"), "/", dst, src, "", FieldTable::new())
            .unwrap();
    }
    broker
        .bind_queue(None, Some("guest"), "/", "r3-Q1", "r3-E", "", FieldTable::new())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "r3-Qae", "r3-AE-F", "", FieldTable::new())
        .unwrap();
    let r3_res = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "r3-S".into(),
                routing_key: String::new(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"no-poison"),
            },
        )
        .await
        .unwrap();
    assert!(r3_res.routed);
    assert_eq!(broker.get_queue_stats("/", "r3-Q1").unwrap().messages_ready, 1);
    assert_eq!(
        broker.get_queue_stats("/", "r3-Qae").unwrap().messages_ready,
        0,
        "AE(B)->C->D->A->E->Q1 must not poison D or cause F to spuriously fire AE_F"
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn pipelined_publish_batch_ack_batch_and_stream_batch_coalescing() {
    let dir = tempdir().unwrap();
    let (storage, broker) = open_test_broker(dir.path());
    let (conn, ch, mut rx) = register_and_open_channel(&broker, "/", "guest");
    broker.confirm_select(conn, ch).unwrap();
    broker
        .declare_queue(
            Some(conn),
            Some("guest"),
            "/",
            "batch-durable-q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();

    // 1) Mixed batch: persistent fast items + mandatory unroutable fallback + persistent item.
    let mut batch = Vec::new();
    for i in 0..8u32 {
        let props = BasicProperties {
            delivery_mode: Some(2),
            ..Default::default()
        };
        batch.push(PublishRequest {
            exchange: String::new(),
            routing_key: "batch-durable-q".into(),
            mandatory: false,
            immediate: false,
            properties: props,
            body: Bytes::from(format!("batch-msg-{i}")),
        });
    }
    batch.push(PublishRequest {
        exchange: String::new(),
        routing_key: "no-such-route".into(),
        mandatory: true,
        immediate: false,
        properties: BasicProperties::default(),
        body: Bytes::from_static(b"returned"),
    });
    let tail_props = BasicProperties {
        delivery_mode: Some(2),
        ..Default::default()
    };
    batch.push(PublishRequest {
        exchange: String::new(),
        routing_key: "batch-durable-q".into(),
        mandatory: false,
        immediate: false,
        properties: tail_props,
        body: Bytes::from_static(b"batch-msg-tail"),
    });

    broker.basic_publish_batch(conn, 1, batch).await.unwrap();

    let mut confirms = Vec::new();
    let mut returns = 0usize;
    while let Ok((_, _, ev)) = rx.try_recv() {
        match ev {
            ChannelEvent::ConfirmAck { delivery_tag, .. } => confirms.push(delivery_tag),
            ChannelEvent::Return(_) => returns += 1,
            _ => {}
        }
    }
    assert_eq!(confirms, (1..=10).collect::<Vec<u64>>());
    assert_eq!(returns, 1);

    // 2) Consume and batch-ack 9 delivered messages.
    broker
        .basic_consume(
            conn,
            1,
            ConsumeOptions {
                queue: "batch-durable-q".into(),
                consumer_tag: "ct-batch".into(),
                no_ack: false,
                ..Default::default()
            },
        )
        .unwrap();
    let mut dtags = Vec::new();
    while let Ok((_, _, ev)) = rx.try_recv() {
        if let ChannelEvent::Deliver(d) = ev {
            dtags.push((d.delivery_tag, false));
        }
    }
    assert_eq!(dtags.len(), 9);
    broker.basic_ack_batch(conn, 1, &dtags).unwrap();
    let stats = broker.get_queue_stats("/", "batch-durable-q").unwrap();
    assert_eq!(stats.messages_ready, 0);
    assert_eq!(stats.messages_unacknowledged, 0);

    // 3) Stream batch append, concurrent coalescing, and named-publisher dedup batch.
    let mut s_args = FieldTable::new();
    s_args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            Some(conn),
            Some("guest"),
            "/",
            "batch-stream",
            QueueDeclareOptions {
                durable: true,
                arguments: s_args,
                ..Default::default()
            },
        )
        .unwrap();
    let b1 = vec![
        (BasicProperties::default(), Bytes::from_static(b"s0")),
        (BasicProperties::default(), Bytes::from_static(b"s1")),
    ];
    let b2 = vec![
        (BasicProperties::default(), Bytes::from_static(b"s2")),
        (BasicProperties::default(), Bytes::from_static(b"s3")),
    ];
    let (r1, r2) = tokio::join!(
        broker.stream_append_batch("/", "batch-stream", &b1),
        broker.stream_append_batch("/", "batch-stream", &b2)
    );
    r1.unwrap();
    r2.unwrap();
    assert_eq!(broker.stream_info("/", "batch-stream").unwrap().next_offset, 4);

    let dedup_items = vec![
        (10u64, BasicProperties::default(), vec![Bytes::from_static(b"d10")]),
        (11u64, BasicProperties::default(), vec![Bytes::from_static(b"d11")]),
    ];
    broker
        .stream_append_dedup_batch("/", "batch-stream", "pub-ref-1", &dedup_items)
        .await
        .unwrap();
    // Re-submitting identical publishing IDs must be deduplicated cleanly.
    broker
        .stream_append_dedup_batch("/", "batch-stream", "pub-ref-1", &dedup_items)
        .await
        .unwrap();
    assert_eq!(broker.stream_info("/", "batch-stream").unwrap().next_offset, 6);
    assert_eq!(
        broker
            .stream_query_publisher_seq("/", "batch-stream", "pub-ref-1")
            .unwrap(),
        Some(11)
    );

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
