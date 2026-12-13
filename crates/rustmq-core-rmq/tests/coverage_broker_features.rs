use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rustmq_common::{ByteSize, RustMqError, now_millis};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rmq::persistence::{
    PersistedDelayedEntry, PersistedQueueEntry, encode_log_payload, key_delayed, key_qmsg,
};
use rustmq_core_rmq::{
    BasicProperties, BindingDestinationType, BindingMeta, ChannelEvent, ConnectionRegistration,
    ConsumeOptions, ExchangeDeclareOptions, ExchangeMeta, ExchangeType, FieldTable, FieldValue,
    PermissionKind, PermissionMeta, PolicyMeta, PublishRequest, QueueDeclareOptions, QueueMeta,
    QueueType, RabbitMqBroker, RmqCommand, RmqQuorumCommitHook, RuntimeParameter, StreamOffsetSpec,
    UserMeta, VHostMeta, reply_code, sign_hs256_jwt,
};
use rustmq_storage::{KvNamespace, KvStore, StorageHub};
use serde_json::json;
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

fn open_broker(cfg: &RustMqConfig) -> (Arc<StorageHub>, Arc<RabbitMqBroker>) {
    let storage = Arc::new(StorageHub::open(cfg).unwrap());
    let broker = RabbitMqBroker::open(cfg, Arc::clone(&storage)).unwrap();
    (storage, broker)
}

fn open_channel(
    broker: &RabbitMqBroker,
    vhost: &str,
    user: &str,
) -> (u64, u16, mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>) {
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: vhost.into(),
        user: user.into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 54000,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (tx, rx) = mpsc::unbounded_channel();
    broker.open_channel(conn_id, 1, tx).unwrap();
    (conn_id, 1, rx)
}

async fn recv_event(
    rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
) -> ChannelEvent {
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for channel event")
        .expect("channel closed")
        .2
}

// =========================================================================
// Group A: Multi-Raft Replication (apply_replicated_command & hooks)
// =========================================================================

#[tokio::test]
async fn apply_replicated_command_covers_all_variants_and_hooks() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (_storage, broker) = open_broker(&cfg);

    let captured = Arc::new(Mutex::new(Vec::<RmqCommand>::new()));
    let cap_clone = Arc::clone(&captured);
    broker.set_replication_hook(Some(Arc::new(move |cmd| {
        cap_clone.lock().push(cmd);
        Ok(())
    })));

    // Exercise local mutations that emit replication commands
    broker
        .put_vhost(VHostMeta {
            name: "local-vh".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .put_user("u1", Some("pw1"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "u1".into(),
            vhost: "local-vh".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker
        .put_policy(PolicyMeta {
            vhost: "local-vh".into(),
            name: "p1".into(),
            pattern: ".*".into(),
            apply_to: "all".into(),
            priority: 1,
            definition: BTreeMap::new(),
        })
        .unwrap();
    broker
        .declare_exchange(
            Some("u1"),
            "local-vh",
            "ex1",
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
            Some("u1"),
            "local-vh",
            "q1",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_queue(None, Some("u1"), "local-vh", "q1", "ex1", "rk", FieldTable::new())
        .unwrap();
    broker
        .purge_queue(None, Some("u1"), "local-vh", "q1")
        .unwrap();
    broker
        .unbind_queue(None, Some("u1"), "local-vh", "q1", "ex1", "rk", &FieldTable::new())
        .unwrap();
    broker
        .delete_queue(None, Some("u1"), "local-vh", "q1", false, false, true)
        .unwrap();
    broker
        .delete_exchange(Some("u1"), "local-vh", "ex1", false)
        .unwrap();
    assert!(broker.delete_policy("local-vh", "p1").unwrap());
    assert!(broker.delete_permission("local-vh", "u1").unwrap());
    assert!(broker.delete_user("u1").unwrap());
    assert!(broker.delete_vhost("local-vh").unwrap());
    assert!(captured.lock().len() >= 15);

    // Clear hook and replay ALL 18 RmqCommand variants via apply_replicated_command
    broker.set_replication_hook(None);

    broker
        .apply_replicated_command(RmqCommand::CreateVHost(VHostMeta {
            name: "rep".into(),
            description: "replicated".into(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        }))
        .await
        .unwrap();

    broker
        .apply_replicated_command(RmqCommand::PutUser(UserMeta {
            name: "rep_user".into(),
            password_hash: rustmq_core_rmq::auth::hash_password("pw"),
            hashing_algorithm: rustmq_core_rmq::auth::RABBIT_HASH_ALGO.into(),
            tags: vec!["administrator".into()],
            jwt: None,
        }))
        .await
        .unwrap();

    broker
        .apply_replicated_command(RmqCommand::SetPermission(PermissionMeta {
            user: "rep_user".into(),
            vhost: "rep".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        }))
        .await
        .unwrap();

    broker
        .apply_replicated_command(RmqCommand::PutPolicy(PolicyMeta {
            vhost: "rep".into(),
            name: "rep_pol".into(),
            pattern: "^q\\.".into(),
            apply_to: "queues".into(),
            priority: 5,
            definition: BTreeMap::new(),
        }))
        .await
        .unwrap();

    for name in ["ex.src", "ex.dst"] {
        broker
            .apply_replicated_command(RmqCommand::DeclareExchange(ExchangeMeta {
                vhost: "rep".into(),
                name: name.into(),
                exchange_type: ExchangeType::Direct,
                durable: true,
                auto_delete: false,
                internal: false,
                arguments: FieldTable::new(),
            }))
            .await
            .unwrap();
    }

    // Durable classic queue + Stream queue
    broker
        .apply_replicated_command(RmqCommand::DeclareQueue(QueueMeta {
            vhost: "rep".into(),
            name: "q.durable".into(),
            durable: true,
            exclusive: false,
            auto_delete: false,
            arguments: FieldTable::new(),
            owner_connection_id: None,
            queue_type: QueueType::Classic,
        }))
        .await
        .unwrap();

    let mut stream_args = FieldTable::new();
    stream_args.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .apply_replicated_command(RmqCommand::DeclareQueue(QueueMeta {
            vhost: "rep".into(),
            name: "q.stream".into(),
            durable: true,
            exclusive: false,
            auto_delete: false,
            arguments: stream_args,
            owner_connection_id: None,
            queue_type: QueueType::Stream,
        }))
        .await
        .unwrap();

    // Queue binding + E2E binding
    broker
        .apply_replicated_command(RmqCommand::Bind(BindingMeta {
            vhost: "rep".into(),
            source: "ex.dst".into(),
            destination: "q.durable".into(),
            destination_type: BindingDestinationType::Queue,
            routing_key: "rk".into(),
            arguments: FieldTable::new(),
            properties_key: "rk".into(),
        }))
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::Bind(BindingMeta {
            vhost: "rep".into(),
            source: "ex.src".into(),
            destination: "ex.dst".into(),
            destination_type: BindingDestinationType::Exchange,
            routing_key: "rk".into(),
            arguments: FieldTable::new(),
            properties_key: "rk".into(),
        }))
        .await
        .unwrap();

    // Enqueue: persistent + transient to classic, stream, and missing queue
    let persistent_props = BasicProperties {
        delivery_mode: Some(2),
        ..Default::default()
    };
    broker
        .apply_replicated_command(RmqCommand::Enqueue {
            vhost: "rep".into(),
            queue: "q.durable".into(),
            exchange: "ex.src".into(),
            routing_key: "rk".into(),
            properties: Box::new(persistent_props),
            body: b"p1".to_vec(),
            message_id: None,
            expire_at_ms: None,
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::Enqueue {
            vhost: "rep".into(),
            queue: "q.durable".into(),
            exchange: "ex.src".into(),
            routing_key: "rk".into(),
            properties: Box::new(BasicProperties::default()),
            body: b"t2".to_vec(),
            message_id: None,
            expire_at_ms: None,
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::Enqueue {
            vhost: "rep".into(),
            queue: "q.stream".into(),
            exchange: String::new(),
            routing_key: "q.stream".into(),
            properties: Box::new(BasicProperties::default()),
            body: b"s1".to_vec(),
            message_id: None,
            expire_at_ms: None,
        })
        .await
        .unwrap();
    // Non-existent queue is silently ignored on replicated enqueue
    broker
        .apply_replicated_command(RmqCommand::Enqueue {
            vhost: "rep".into(),
            queue: "q.missing".into(),
            exchange: String::new(),
            routing_key: "q.missing".into(),
            properties: Box::new(BasicProperties::default()),
            body: b"ignored".to_vec(),
            message_id: None,
            expire_at_ms: None,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("rep", "q.durable").unwrap().messages_ready, 2);
    assert_eq!(broker.stream_read_batch("rep", "q.stream", 0, 10).unwrap().len(), 1);

    // Ack removes msg_id 1 (persisted) while preserving msg_id 2, then Nack(requeue=true/false)
    broker
        .apply_replicated_command(RmqCommand::Ack {
            vhost: "rep".into(),
            queue: "q.durable".into(),
            message_id: 1,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("rep", "q.durable").unwrap().messages_ready, 1);

    broker
        .apply_replicated_command(RmqCommand::Nack {
            vhost: "rep".into(),
            queue: "q.durable".into(),
            message_id: 2,
            requeue: true,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("rep", "q.durable").unwrap().messages_ready, 1);

    broker
        .apply_replicated_command(RmqCommand::Nack {
            vhost: "rep".into(),
            queue: "q.durable".into(),
            message_id: 2,
            requeue: false,
        })
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("rep", "q.durable").unwrap().messages_ready, 0);

    // Replicated PurgeQueue, Unbind (Queue + Exchange), DeleteQueue, DeleteExchange, DeletePolicy, DeletePermission, DeleteUser, DeleteVHost
    broker
        .apply_replicated_command(RmqCommand::PurgeQueue {
            vhost: "rep".into(),
            name: "q.durable".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::Unbind {
            vhost: "rep".into(),
            source: "ex.dst".into(),
            destination: "q.durable".into(),
            destination_type: BindingDestinationType::Queue,
            routing_key: "rk".into(),
            arguments: FieldTable::new(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::Unbind {
            vhost: "rep".into(),
            source: "ex.src".into(),
            destination: "ex.dst".into(),
            destination_type: BindingDestinationType::Exchange,
            routing_key: "rk".into(),
            arguments: FieldTable::new(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeleteQueue {
            vhost: "rep".into(),
            name: "q.durable".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeleteQueue {
            vhost: "rep".into(),
            name: "q.stream".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeleteExchange {
            vhost: "rep".into(),
            name: "ex.src".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeletePolicy {
            vhost: "rep".into(),
            name: "rep_pol".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeletePermission {
            vhost: "rep".into(),
            user: "rep_user".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeleteUser {
            name: "rep_user".into(),
        })
        .await
        .unwrap();
    broker
        .apply_replicated_command(RmqCommand::DeleteVHost {
            name: "rep".into(),
        })
        .await
        .unwrap();
    assert!(broker.get_vhost("rep").is_none());

    broker.shutdown().await.unwrap();
}

// =========================================================================
// Group B: VHost Teardown, MQTT Session Meta, and Startup Recovery Edges
// =========================================================================

#[tokio::test]
async fn delete_vhost_cleans_connections_streams_delayed_mqtt_and_recovery_handles_stale_entries() {
    let dir = tempdir().unwrap();

    // 1) Opening broker when rabbitmq storage log is disabled fails cleanly
    {
        let disabled_dir = tempdir().unwrap();
        let mut cfg = test_config(disabled_dir.path());
        cfg.rabbitmq.enabled = false;
        cfg.rocketmq.enabled = true;
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let err = RabbitMqBroker::open(&cfg, storage).err().expect("must fail");
        assert!(err.to_string().contains("rabbitmq storage log is disabled"));
    }

    // 2) Rich vhost teardown test
    let cfg = test_config(dir.path());
    {
        let (_storage, broker) = open_broker(&cfg);
        assert!(broker.config().enable_delayed_exchange);
        assert!(broker.node_name().starts_with("rabbit@node-"));
        broker.set_cluster_name("test-cluster");
        assert_eq!(broker.cluster_name(), "test-cluster");

        broker
            .put_vhost(VHostMeta {
                name: "doom".into(),
                description: "teardown".into(),
                tags: Vec::new(),
                default_queue_type: "classic".into(),
                tracing: false,
            })
            .unwrap();
        broker
            .set_permission(PermissionMeta {
                user: "guest".into(),
                vhost: "doom".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap();
        broker
            .put_policy(PolicyMeta {
                vhost: "doom".into(),
                name: "p-doom".into(),
                pattern: ".*".into(),
                apply_to: "all".into(),
                priority: 1,
                definition: BTreeMap::new(),
            })
            .unwrap();

        let mut param_rx = broker.subscribe_parameters_changed();
        broker
            .put_parameter(RuntimeParameter {
                component: "shovel".into(),
                vhost: "doom".into(),
                name: "s1".into(),
                value: json!({"src-queue": "q1"}),
            })
            .unwrap();
        assert!(param_rx.has_changed().unwrap());
        let _ = *param_rx.borrow_and_update();

        // MQTT session metadata CRUD
        broker.put_mqtt_session_meta("doom", "cid-1", b"session-bytes").unwrap();
        assert_eq!(
            broker.get_mqtt_session_meta("doom", "cid-1").as_deref(),
            Some(b"session-bytes".as_slice())
        );
        broker.put_mqtt_session_meta("doom", "cid-2", b"s2").unwrap();
        broker.delete_mqtt_session_meta("doom", "cid-2").unwrap();
        assert!(broker.get_mqtt_session_meta("doom", "cid-2").is_none());

        // Delayed exchange + persistent delayed message
        let mut dex_args = FieldTable::new();
        dex_args.insert("x-delayed-type".into(), FieldValue::LongString("direct".into()));
        broker
            .declare_exchange(
                Some("guest"),
                "doom",
                "dex",
                ExchangeDeclareOptions {
                    exchange_type: "x-delayed-message".into(),
                    durable: true,
                    arguments: dex_args,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .declare_queue(
                None,
                Some("guest"),
                "doom",
                "q-durable",
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .bind_queue(None, Some("guest"), "doom", "q-durable", "dex", "rk", FieldTable::new())
            .unwrap();

        let mut delay_hdrs = FieldTable::new();
        delay_hdrs.insert("x-delay".into(), FieldValue::LongInt(60_000));
        broker
            .management_publish(
                "guest",
                "doom",
                PublishRequest {
                    exchange: "dex".into(),
                    routing_key: "rk".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        headers: Some(delay_hdrs),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"delayed-in-doom"),
                },
            )
            .await
            .unwrap();

        // Persistent classic message
        broker
            .management_publish(
                "guest",
                "doom",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q-durable".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"classic-persisted"),
                },
            )
            .await
            .unwrap();

        // Durable stream queue with offset + publisher seq
        let mut sargs = FieldTable::new();
        sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
        broker
            .declare_queue(
                None,
                Some("guest"),
                "doom",
                "s-doom",
                QueueDeclareOptions {
                    durable: true,
                    arguments: sargs,
                    ..Default::default()
                },
            )
            .unwrap();
        broker.stream_store_offset("doom", "s-doom", "sub1", 0).unwrap();
        broker.stream_store_publisher_seq("doom", "s-doom", "pub1", 1).unwrap();

        // Live connection with consumer and direct-reply-to on vhost "doom"
        let (conn_id, ch_id, _rx) = open_channel(&broker, "doom", "guest");
        let close_rx = broker.subscribe_connection_close(conn_id).unwrap();
        broker
            .basic_consume(
                conn_id,
                ch_id,
                ConsumeOptions {
                    queue: "amq.rabbitmq.reply-to".into(),
                    no_ack: true,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .basic_consume(
                conn_id,
                ch_id,
                ConsumeOptions {
                    queue: "q-durable".into(),
                    ..Default::default()
                },
            )
            .unwrap();

        assert!(broker.delete_vhost("doom").unwrap());
        assert!(*close_rx.borrow());
        assert!(param_rx.has_changed().unwrap());
        assert!(broker.get_mqtt_session_meta("doom", "cid-1").is_none());
        assert!(!broker.delete_vhost("doom").unwrap());

        // Set up persisted runtime parameter + persistent delayed msg in "/" for restart recovery
        broker
            .put_parameter(RuntimeParameter {
                component: "federation-upstream".into(),
                vhost: "/".into(),
                name: "up1".into(),
                value: json!({"uri": "amqp://127.0.0.1"}),
            })
            .unwrap();
        let mut dex_args2 = FieldTable::new();
        dex_args2.insert("x-delayed-type".into(), FieldValue::LongString("direct".into()));
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                "dex-persist",
                ExchangeDeclareOptions {
                    exchange_type: "x-delayed-message".into(),
                    durable: true,
                    arguments: dex_args2,
                    ..Default::default()
                },
            )
            .unwrap();
        broker
            .declare_queue(
                None,
                Some("guest"),
                "/",
                "q-delay-dst",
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
                "q-delay-dst",
                "dex-persist",
                "rk",
                FieldTable::new(),
            )
            .unwrap();
        let mut delay_hdrs2 = FieldTable::new();
        delay_hdrs2.insert("x-delay".into(), FieldValue::LongInt(50));
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: "dex-persist".into(),
                    routing_key: "rk".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        headers: Some(delay_hdrs2),
                        ..Default::default()
                    },
                    body: Bytes::from_static(b"survives-restart"),
                },
            )
            .await
            .unwrap();

        broker.shutdown().await.unwrap();
    }

    // Inject stale KV records & leftover `.deleting-*` tombstone dir before reopening
    {
        let tombstone_dir = cfg.rabbitmq_data_dir().join("streams").join(".deleting-orphan");
        std::fs::create_dir_all(&tombstone_dir).unwrap();

        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let kv = storage.meta_kv();
        // Stale out-of-range queue entry + entry for nonexistent queue + stale delayed entry
        let stale_q = PersistedQueueEntry {
            msg_id: 999,
            log_offset: u64::MAX - 10,
            log_bytes: 32,
            exchange: String::new(),
            routing_key: "q-delay-dst".into(),
            priority: 0,
            redelivered: false,
            delivery_count: 0,
            enqueue_ts_ms: 1,
            expire_at_ms: None,
            body_len: 5,
        };
        kv.put(
            KvNamespace::RabbitMqQueueState,
            &key_qmsg("/", "q-delay-dst", 999),
            &serde_json::to_vec(&stale_q).unwrap(),
        )
        .unwrap();
        let orphan_q = PersistedQueueEntry {
            msg_id: 1000,
            log_offset: 0,
            log_bytes: 32,
            exchange: String::new(),
            routing_key: "no-such-q".into(),
            priority: 0,
            redelivered: false,
            delivery_count: 0,
            enqueue_ts_ms: 1,
            expire_at_ms: None,
            body_len: 5,
        };
        kv.put(
            KvNamespace::RabbitMqQueueState,
            &key_qmsg("/", "no-such-q", 1000),
            &serde_json::to_vec(&orphan_q).unwrap(),
        )
        .unwrap();
        let stale_delayed = PersistedDelayedEntry {
            id: 777,
            deliver_at_ms: now_millis() + 10_000,
            vhost: "/".into(),
            exchange: "dex-persist".into(),
            routing_key: "rk".into(),
            mandatory: false,
            immediate: false,
            log_offset: u64::MAX - 10,
            log_bytes: 32,
            body_len: 5,
        };
        kv.put(
            KvNamespace::RabbitMqMeta,
            &key_delayed(stale_delayed.deliver_at_ms, stale_delayed.id),
            &serde_json::to_vec(&stale_delayed).unwrap(),
        )
        .unwrap();

        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        assert!(!tombstone_dir.exists());
        assert!(broker.get_parameter("federation-upstream", "/", "up1").is_some());

        // Wait briefly for the recovered 50ms delayed message to fire on maintenance tick
        tokio::time::sleep(Duration::from_millis(80)).await;
        broker.run_maintenance_tick().await;
        let msgs = broker
            .management_get_messages("guest", "/", "q-delay-dst", 5, false, false)
            .await
            .unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].body, Bytes::from_static(b"survives-restart"));

        broker.shutdown().await.unwrap();
    }
}

// =========================================================================
// Group C: Exchanges, E2E Bindings/Unbindings, Auto-Delete Cascade & Plugins
// =========================================================================

#[tokio::test]
async fn exchanges_e2e_unbind_auto_delete_and_plugin_disable_errors() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.rabbitmq.enable_consistent_hash_exchange = false;
    cfg.rabbitmq.enable_random_exchange = false;
    cfg.rabbitmq.enable_delayed_exchange = false;
    {
        let (_s, b_disabled) = open_broker(&cfg);
        assert_eq!(
            b_disabled
                .declare_exchange(
                    Some("guest"),
                    "/",
                    "ch",
                    ExchangeDeclareOptions {
                        exchange_type: "x-consistent-hash".into(),
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .code,
            reply_code::PRECONDITION_FAILED
        );
        assert_eq!(
            b_disabled
                .declare_exchange(
                    Some("guest"),
                    "/",
                    "rnd",
                    ExchangeDeclareOptions {
                        exchange_type: "x-random".into(),
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .code,
            reply_code::PRECONDITION_FAILED
        );
        assert_eq!(
            b_disabled
                .declare_exchange(
                    Some("guest"),
                    "/",
                    "del",
                    ExchangeDeclareOptions {
                        exchange_type: "x-delayed-message".into(),
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .code,
            reply_code::PRECONDITION_FAILED
        );
        b_disabled.shutdown().await.unwrap();
    }

    // Delayed enabled, consistent-hash & random disabled -> test nested x-delayed-type checks
    let dir2 = tempdir().unwrap();
    let mut cfg2 = test_config(dir2.path());
    cfg2.rabbitmq.enable_delayed_exchange = true;
    cfg2.rabbitmq.enable_consistent_hash_exchange = false;
    cfg2.rabbitmq.enable_random_exchange = false;
    {
        let (_s, b) = open_broker(&cfg2);
        for dt in ["x-consistent-hash", "x-random", "invalid-type"] {
            let mut args = FieldTable::new();
            args.insert("x-delayed-type".into(), FieldValue::LongString(dt.into()));
            assert_eq!(
                b.declare_exchange(
                    Some("guest"),
                    "/",
                    "d-bad",
                    ExchangeDeclareOptions {
                        exchange_type: "x-delayed-message".into(),
                        arguments: args,
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .code,
                reply_code::PRECONDITION_FAILED
            );
        }
        b.shutdown().await.unwrap();
    }

    // Full plugins enabled: test passive, errors, E2E consistent-hash & random, unbind_exchange, auto-delete cascade
    let dir3 = tempdir().unwrap();
    let cfg3 = test_config(dir3.path());
    let (_s, broker) = open_broker(&cfg3);

    // Declare errors: nonexistent vhost, passive missing, unknown type, reserved amq. prefix
    assert_eq!(
        broker
            .declare_exchange(
                Some("guest"),
                "no-vh",
                "ex",
                ExchangeDeclareOptions {
                    exchange_type: "direct".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                "missing-ex",
                ExchangeDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    // Passive check with None user & with write-only user (hits check_conn_any_permission)
    broker
        .declare_exchange(
            None,
            "/",
            "amq.direct",
            ExchangeDeclareOptions {
                passive: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .put_user("writer", Some("pw"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "writer".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: ".*".into(),
            read: "^$".into(),
        })
        .unwrap();
    broker
        .declare_exchange(
            Some("writer"),
            "/",
            "amq.direct",
            ExchangeDeclareOptions {
                passive: true,
                ..Default::default()
            },
        )
        .unwrap();

    assert_eq!(
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                "bad-type",
                ExchangeDeclareOptions {
                    exchange_type: "bogus".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::COMMAND_INVALID
    );
    assert_eq!(
        broker
            .declare_exchange(
                Some("guest"),
                "/",
                "amq.custom",
                ExchangeDeclareOptions {
                    exchange_type: "direct".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // Delete built-in / missing exchange errors
    assert_eq!(
        broker
            .delete_exchange(Some("guest"), "/", "amq.direct", false)
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert!(!broker.delete_exchange_for_conn(None, Some("guest"), "/", "does-not-exist", false).unwrap());

    // E2E chain with auto-delete durable exchanges + delayed exchange + consistent-hash + random
    let mut delayed_args = FieldTable::new();
    delayed_args.insert("x-delayed-type".into(), FieldValue::LongString("direct".into()));
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ad-root",
            ExchangeDeclareOptions {
                exchange_type: "x-delayed-message".into(),
                durable: true,
                auto_delete: true,
                arguments: delayed_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ad-mid",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: true,
                auto_delete: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "leaf",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();

    // E2E bind errors: default exchange "", missing source, missing dest
    assert_eq!(
        broker
            .bind_exchange(Some("guest"), "/", "", "ad-root", "rk", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .bind_exchange(Some("guest"), "/", "leaf", "no-src", "rk", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .bind_exchange(Some("guest"), "/", "no-dst", "ad-root", "rk", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .unbind_exchange(Some("guest"), "/", "", "ad-root", "rk", &FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    broker
        .bind_exchange(Some("guest"), "/", "ad-mid", "ad-root", "rk", FieldTable::new())
        .unwrap();
    broker
        .bind_exchange_for_conn(None, Some("guest"), "/", "leaf", "ad-mid", "rk", FieldTable::new())
        .unwrap();

    // Schedule a persistent delayed message on ad-root (will be purged on auto-delete cascade!)
    let mut dh = FieldTable::new();
    dh.insert("x-delay".into(), FieldValue::LongInt(60_000));
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "ad-root".into(),
                routing_key: "rk".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    headers: Some(dh),
                    ..Default::default()
                },
                body: Bytes::from_static(b"cascade-del"),
            },
        )
        .await
        .unwrap();

    // if_unused fails when exchange has bindings
    assert_eq!(
        broker.delete_exchange(Some("guest"), "/", "leaf", true).unwrap_err().code,
        reply_code::PRECONDITION_FAILED
    );

    // Unbind leaf <- ad-mid triggers auto-delete cascade: ad-mid deleted -> inbound binding ad-root->ad-mid removed -> ad-root auto-deleted!
    broker
        .unbind_exchange_for_conn(
            None,
            Some("guest"),
            "/",
            "leaf",
            "ad-mid",
            "rk",
            &FieldTable::new(),
        )
        .unwrap();
    assert!(broker.get_exchange("/", "ad-mid").is_none());
    assert!(broker.get_exchange("/", "ad-root").is_none());
    // Unbinding nonexistent E2E binding is a no-op Ok(())
    broker
        .unbind_exchange(Some("guest"), "/", "leaf", "ad-mid", "rk", &FieldTable::new())
        .unwrap();

    // Delete exchange with pending persistent delayed message directly
    let mut delayed_args2 = FieldTable::new();
    delayed_args2.insert("x-delayed-type".into(), FieldValue::LongString("direct".into()));
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "dex-del",
            ExchangeDeclareOptions {
                exchange_type: "x-delayed-message".into(),
                durable: true,
                arguments: delayed_args2,
                ..Default::default()
            },
        )
        .unwrap();
    let mut dh2 = FieldTable::new();
    dh2.insert("x-delay".into(), FieldValue::LongInt(60_000));
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "dex-del".into(),
                routing_key: "rk".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    headers: Some(dh2),
                    ..Default::default()
                },
                body: Bytes::from_static(b"del-with-ex"),
            },
        )
        .await
        .unwrap();
    assert!(broker.delete_exchange(Some("guest"), "/", "dex-del", false).unwrap());

    // Consistent-hash & Random exchanges routing via Exchange-to-Exchange bindings
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ch-e2e",
            ExchangeDeclareOptions {
                exchange_type: "x-consistent-hash".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "rnd-e2e",
            ExchangeDeclareOptions {
                exchange_type: "x-random".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "q-leaf", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "q-leaf", "leaf", "", FieldTable::new())
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "leaf", "ch-e2e", "1", FieldTable::new())
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "leaf", "rnd-e2e", "", FieldTable::new())
        .unwrap();

    let o1 = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "ch-e2e".into(),
                routing_key: "order-1".into(),
                mandatory: true,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"via-ch-e2e"),
            },
        )
        .await
        .unwrap();
    assert!(o1.routed);
    let o2 = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "rnd-e2e".into(),
                routing_key: "order-2".into(),
                mandatory: true,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"via-rnd-e2e"),
            },
        )
        .await
        .unwrap();
    assert!(o2.routed);
    assert_eq!(broker.get_queue_stats("/", "q-leaf").unwrap().messages_ready, 2);

    // delete_binding_by_props_key & list_*_bindings edges
    assert_eq!(
        broker
            .delete_binding_by_props_key(
                Some("guest"),
                "/",
                "",
                BindingDestinationType::Queue,
                "q-leaf",
                "q-leaf"
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert!(
        !broker
            .delete_binding_by_props_key(
                Some("guest"),
                "/",
                "leaf",
                BindingDestinationType::Queue,
                "q-leaf",
                "nonexistent"
            )
            .unwrap()
    );
    assert!(
        broker
            .delete_binding_by_props_key(
                Some("guest"),
                "/",
                "leaf",
                BindingDestinationType::Queue,
                "q-leaf",
                "~"
            )
            .unwrap()
    );
    assert!(!broker.list_bindings(Some("/")).is_empty());
    assert!(!broker.list_explicit_bindings(Some("/")).is_empty());
    assert!(!broker.list_queue_bindings("/", "q-leaf").is_empty());
    assert!(!broker.list_exchange_source_bindings("/", "ch-e2e").is_empty());

    broker.shutdown().await.unwrap();
}

// =========================================================================
// Group D: Queue Declare/Validate/Delete/Purge/Arguments & Policy Matching
// =========================================================================

#[tokio::test]
async fn queue_validation_arguments_policies_and_delete_purge_edges() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (_s, broker) = open_broker(&cfg);

    // Invalid queue arguments in validate_queue_declare & declare_queue
    let bad_cases: Vec<QueueDeclareOptions> = vec![
        // non-string x-queue-type
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-queue-type".into(), FieldValue::LongInt(1))]),
            ..Default::default()
        },
        // unknown x-queue-type
        QueueDeclareOptions {
            arguments: FieldTable::from([(
                "x-queue-type".into(),
                FieldValue::LongString("magic".into()),
            )]),
            ..Default::default()
        },
        // non-durable quorum
        QueueDeclareOptions {
            durable: false,
            arguments: FieldTable::from([(
                "x-queue-type".into(),
                FieldValue::LongString("quorum".into()),
            )]),
            ..Default::default()
        },
        // exclusive stream
        QueueDeclareOptions {
            durable: true,
            exclusive: true,
            arguments: FieldTable::from([(
                "x-queue-type".into(),
                FieldValue::LongString("stream".into()),
            )]),
            ..Default::default()
        },
        // non-int x-expires
        QueueDeclareOptions {
            arguments: FieldTable::from([(
                "x-expires".into(),
                FieldValue::LongString("bad".into()),
            )]),
            ..Default::default()
        },
        // zero x-expires
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-expires".into(), FieldValue::LongInt(0))]),
            ..Default::default()
        },
        // non-int & negative x-message-ttl
        QueueDeclareOptions {
            arguments: FieldTable::from([(
                "x-message-ttl".into(),
                FieldValue::Bool(true),
            )]),
            ..Default::default()
        },
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-message-ttl".into(), FieldValue::LongInt(-1))]),
            ..Default::default()
        },
        // non-int & negative x-max-length
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-max-length".into(), FieldValue::Void)]),
            ..Default::default()
        },
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-max-length".into(), FieldValue::LongInt(-5))]),
            ..Default::default()
        },
        // non-int & negative x-max-length-bytes
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-max-length-bytes".into(), FieldValue::Void)]),
            ..Default::default()
        },
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-max-length-bytes".into(), FieldValue::LongInt(-1))]),
            ..Default::default()
        },
        // non-string & invalid x-overflow
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-overflow".into(), FieldValue::LongInt(1))]),
            ..Default::default()
        },
        QueueDeclareOptions {
            arguments: FieldTable::from([(
                "x-overflow".into(),
                FieldValue::LongString("explode".into()),
            )]),
            ..Default::default()
        },
        // non-int & out-of-range x-max-priority
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-max-priority".into(), FieldValue::Void)]),
            ..Default::default()
        },
        QueueDeclareOptions {
            arguments: FieldTable::from([("x-max-priority".into(), FieldValue::LongInt(300))]),
            ..Default::default()
        },
    ];
    for opts in bad_cases {
        assert_eq!(
            broker
                .validate_queue_declare(None, Some("guest"), "/", "q-bad", &opts)
                .unwrap_err()
                .code,
            reply_code::PRECONDITION_FAILED
        );
    }

    // Nonexistent vhost, passive missing, reserved amq. prefix
    assert_eq!(
        broker
            .validate_queue_declare(None, Some("guest"), "no-vh", "q", &QueueDeclareOptions::default())
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .declare_queue(None, Some("guest"), "no-vh", "q", QueueDeclareOptions::default())
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .validate_queue_declare(
                None,
                Some("guest"),
                "/",
                "missing",
                &QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .declare_queue(None, Some("guest"), "/", "amq.reserved", QueueDeclareOptions::default())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .validate_queue_declare(
                None,
                Some("guest"),
                "/",
                "amq.reserved",
                &QueueDeclareOptions::default(),
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // Exclusive queue locks across two connections (validate, declare, passive, bind, unbind, purge, delete, consume, basic_get, mgmt_get)
    let (c1, ch1, _rx1) = open_channel(&broker, "/", "guest");
    let (c2, ch2, _rx2) = open_channel(&broker, "/", "guest");
    let excl_opts = QueueDeclareOptions {
        exclusive: true,
        ..Default::default()
    };
    broker
        .declare_queue(Some(c1), Some("guest"), "/", "q-excl", excl_opts.clone())
        .unwrap();

    assert_eq!(
        broker
            .validate_queue_declare(
                Some(c2),
                Some("guest"),
                "/",
                "q-excl",
                &QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .validate_queue_declare(Some(c2), Some("guest"), "/", "q-excl", &excl_opts)
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .validate_queue_declare(
                Some(c1),
                Some("guest"),
                "/",
                "q-excl",
                &QueueDeclareOptions {
                    durable: true,
                    exclusive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::PRECONDITION_FAILED
    );
    broker
        .validate_queue_declare(Some(c1), Some("guest"), "/", "q-excl", &excl_opts)
        .unwrap();
    assert_eq!(
        broker
            .declare_queue(
                Some(c2),
                Some("guest"),
                "/",
                "q-excl",
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .declare_queue(Some(c2), Some("guest"), "/", "q-excl", excl_opts.clone())
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .bind_queue(Some(c2), Some("guest"), "/", "q-excl", "amq.direct", "k", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .unbind_queue(Some(c2), Some("guest"), "/", "q-excl", "amq.direct", "k", &FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .purge_queue(Some(c2), Some("guest"), "/", "q-excl")
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .delete_queue(Some(c2), Some("guest"), "/", "q-excl", false, false, true)
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .basic_consume(
                c2,
                ch2,
                ConsumeOptions {
                    queue: "q-excl".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker.basic_get(c2, ch2, "q-excl", false).await.unwrap_err().code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .management_get_messages("guest", "/", "q-excl", 1, false, false)
            .await
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );
    assert_eq!(
        broker
            .delete_binding_by_props_key(
                Some("guest"),
                "/",
                "amq.direct",
                BindingDestinationType::Queue,
                "q-excl",
                "k"
            )
            .unwrap_err()
            .code,
        reply_code::RESOURCE_LOCKED
    );

    // Bind/unbind default exchange "" errors & missing queue purge/delete errors
    assert_eq!(
        broker
            .bind_queue(Some(c1), Some("guest"), "/", "q-excl", "", "k", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .unbind_queue(Some(c1), Some("guest"), "/", "q-excl", "", "k", &FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker.purge_queue(None, Some("guest"), "/", "no-q").unwrap_err().code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .delete_queue(None, Some("guest"), "/", "no-q", false, false, true)
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );

    // Delete with if_unused=true while consumer attached fails with PRECONDITION_FAILED
    broker
        .basic_consume(
            c1,
            ch1,
            ConsumeOptions {
                queue: "q-excl".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        broker
            .delete_queue(Some(c1), Some("guest"), "/", "q-excl", true, false, true)
            .unwrap_err()
            .code,
        reply_code::PRECONDITION_FAILED
    );

    // Stream queue passive declare, purge error, stream API errors on classic/missing queues, and policy apply_to="streams"/"unknown"
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-check",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_append("/", "s-check", BasicProperties::default(), Bytes::from_static(b"s1"))
        .await
        .unwrap();
    let passive_res = broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-check",
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(passive_res.message_count, 1);
    assert_eq!(
        broker.purge_queue(None, Some("guest"), "/", "s-check").unwrap_err().code,
        reply_code::PRECONDITION_FAILED
    );
    // Stream API on non-stream queue & missing queue
    broker
        .declare_queue(None, Some("guest"), "/", "classic-q", QueueDeclareOptions::default())
        .unwrap();
    assert_eq!(
        broker.stream_info("/", "classic-q").unwrap_err().code,
        reply_code::PRECONDITION_FAILED
    );
    assert_eq!(
        broker.stream_info("/", "no-stream").unwrap_err().code,
        reply_code::NOT_FOUND
    );
    // Stream read_batch with max_count=0, resolve Last & Timestamp on empty stream
    let mut sargs2 = FieldTable::new();
    sargs2.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-empty",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs2,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(broker.stream_read_batch("/", "s-empty", 0, 0).unwrap().is_empty());
    assert_eq!(
        broker.stream_resolve_offset("/", "s-empty", StreamOffsetSpec::Last).unwrap(),
        0
    );
    assert_eq!(
        broker
            .stream_resolve_offset("/", "s-empty", StreamOffsetSpec::Timestamp(1000))
            .unwrap(),
        0
    );
    assert_eq!(broker.stream_query_offset("/", "s-empty", "missing").unwrap(), None);
    assert_eq!(broker.stream_query_publisher_seq("/", "s-empty", "missing").unwrap(), None);

    // Policy apply_to variants ("streams", "unknown", different vhost)
    broker
        .put_vhost(VHostMeta {
            name: "other".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: String::new(),
            tracing: false,
        })
        .unwrap();
    broker
        .declare_queue(None, None, "other", "q-default-empty-type", QueueDeclareOptions::default())
        .unwrap();
    broker
        .put_policy(PolicyMeta {
            vhost: "other".into(),
            name: "p-other".into(),
            pattern: ".*".into(),
            apply_to: "all".into(),
            priority: 1,
            definition: BTreeMap::new(),
        })
        .unwrap();
    broker
        .put_policy(PolicyMeta {
            vhost: "/".into(),
            name: "p-streams".into(),
            pattern: "^s-".into(),
            apply_to: "streams".into(),
            priority: 1,
            definition: BTreeMap::new(),
        })
        .unwrap();
    broker
        .put_policy(PolicyMeta {
            vhost: "/".into(),
            name: "p-unknown".into(),
            pattern: ".*".into(),
            apply_to: "unknown_kind".into(),
            priority: 99,
            definition: BTreeMap::new(),
        })
        .unwrap();
    // Trigger effective_queue_limits via management_get_messages on classic-q
    assert!(
        broker
            .management_get_messages("guest", "/", "classic-q", 1, false, false)
            .await
            .unwrap()
            .is_empty()
    );

    // Nonexistent user/vhost/policy/parameter CRUD error branches
    assert!(!broker.delete_user("no-user").unwrap());
    assert!(!broker.delete_permission("/", "no-user").unwrap());
    assert!(!broker.delete_policy("/", "no-pol").unwrap());
    assert!(!broker.delete_parameter("shovel", "/", "no-param").unwrap());
    assert_eq!(
        broker
            .set_permission(PermissionMeta {
                user: "guest".into(),
                vhost: "no-vh".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .set_permission(PermissionMeta {
                user: "no-user".into(),
                vhost: "/".into(),
                configure: ".*".into(),
                write: ".*".into(),
                read: ".*".into(),
            })
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .put_policy(PolicyMeta {
                vhost: "no-vh".into(),
                name: "p".into(),
                pattern: ".*".into(),
                apply_to: "all".into(),
                priority: 1,
                definition: BTreeMap::new(),
            })
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .put_parameter(RuntimeParameter {
                component: "shovel".into(),
                vhost: "no-vh".into(),
                name: "p".into(),
                value: json!({}),
            })
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );

    broker.shutdown().await.unwrap();
}

// =========================================================================
// Group E: Transactions (Tx), QoS Prefetch Size, Ack/Nack/Reject Edges
// =========================================================================

#[tokio::test]
async fn transactions_qos_size_and_ack_nack_reject_edges() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (_s, broker) = open_broker(&cfg);

    broker
        .declare_queue(None, Some("guest"), "/", "tx-q", QueueDeclareOptions::default())
        .unwrap();

    // Closed channel error paths across channel operations
    assert_eq!(broker.set_qos(999, 1, 0, 1, false).unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(broker.confirm_select(999, 1).unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(broker.tx_select(999, 1).unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(broker.tx_commit(999, 1).await.unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(broker.tx_rollback(999, 1).unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(broker.basic_ack(999, 1, 1, false).unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(
        broker.basic_nack(999, 1, 1, false, true).await.unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );
    assert_eq!(
        broker.basic_reject(999, 1, 1, true).await.unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );
    assert_eq!(broker.basic_cancel(999, 1, "t").unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(
        broker.basic_consume(999, 1, ConsumeOptions::default()).unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );
    assert_eq!(
        broker.set_channel_flow(999, 1, false).unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );
    assert_eq!(
        broker.open_channel(999, 1, mpsc::unbounded_channel().0).unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );

    let (conn, ch, mut rx) = open_channel(&broker, "/", "guest");
    // Duplicate channel open fails
    assert_eq!(
        broker.open_channel(conn, ch, mpsc::unbounded_channel().0).unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );
    // Commit/rollback before tx_select fails
    assert_eq!(broker.tx_commit(conn, ch).await.unwrap_err().code, reply_code::PRECONDITION_FAILED);
    assert_eq!(broker.tx_rollback(conn, ch).unwrap_err().code, reply_code::PRECONDITION_FAILED);

    // Switching from confirm -> tx fails on separate channel
    let (tx2, _rx2) = mpsc::unbounded_channel();
    broker.open_channel(conn, 2, tx2).unwrap();
    broker.confirm_select(conn, 2).unwrap();
    assert_eq!(broker.tx_select(conn, 2).unwrap_err().code, reply_code::PRECONDITION_FAILED);

    // Seed 5 messages for transactional Ack, Nack, Reject, and multiple=true validation
    for i in 1..=5 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "tx-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("m-{i}")),
                },
            )
            .await
            .unwrap();
    }

    // Consume via basic_get so we have 5 unacked tags (1..=5) on (conn, ch)
    for expected_tag in 1..=5 {
        let got = broker.basic_get(conn, ch, "tx-q", false).await.unwrap().unwrap();
        assert_eq!(got.delivery_tag, expected_tag);
    }

    // Enable tx mode; switching to confirm must fail
    broker.tx_select(conn, ch).unwrap();
    assert_eq!(broker.confirm_select(conn, ch).unwrap_err().code, reply_code::PRECONDITION_FAILED);

    // Buffer a mandatory unroutable publish + multiple Ack(tag=2, true) + Nack(tag=3, false, requeue=true) + Reject(tag=4, requeue=false) + Ack(tag=0, multiple=true)
    broker
        .basic_publish(
            conn,
            ch,
            PublishRequest {
                exchange: String::new(),
                routing_key: "no-such-q".into(),
                mandatory: true,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"unroutable-in-tx"),
            },
        )
        .await
        .unwrap();
    broker.basic_ack(conn, ch, 2, true).unwrap();
    broker.basic_nack(conn, ch, 3, false, true).await.unwrap();
    broker.basic_reject(conn, ch, 4, false).await.unwrap();
    broker.basic_ack(conn, ch, 0, true).unwrap();
    broker.tx_commit(conn, ch).await.unwrap();

    // Unroutable mandatory publish returned upon tx_commit
    match recv_event(&mut rx).await {
        ChannelEvent::Return(ret) => {
            assert_eq!(ret.reply_code, reply_code::NO_ROUTE);
            assert_eq!(ret.body, Bytes::from_static(b"unroutable-in-tx"));
        }
        other => panic!("expected Return, got {other:?}"),
    }
    // Tag 3 was nacked with requeue=true -> back in tx-q
    let requeued = broker.basic_get(conn, ch, "tx-q", false).await.unwrap().unwrap();
    assert_eq!(requeued.body, Bytes::from_static(b"m-3"));
    assert!(requeued.redelivered);

    // Unknown tag fails on basic_ack; duplicate tag inside tx fails pre-validation in tx_commit
    assert_eq!(broker.basic_ack(conn, ch, 999, false).unwrap_err().code, reply_code::PRECONDITION_FAILED);
    broker.basic_ack(conn, ch, requeued.delivery_tag, false).unwrap();
    broker.basic_reject(conn, ch, requeued.delivery_tag, false).await.unwrap();
    assert_eq!(broker.tx_commit(conn, ch).await.unwrap_err().code, reply_code::PRECONDITION_FAILED);
    broker.tx_rollback(conn, ch).unwrap();
    // Now commit clean ack of requeued tag
    broker.basic_ack(conn, ch, requeued.delivery_tag, false).unwrap();
    broker.tx_commit(conn, ch).await.unwrap();

    // QoS prefetch_size (per-consumer and global) + flow off/on
    let (c3, ch3, mut rx3) = open_channel(&broker, "/", "guest");
    broker.set_qos(c3, ch3, 10, 0, false).unwrap(); // per-consumer prefetch_size = 10 bytes
    broker.set_qos(c3, ch3, 10, 0, true).unwrap(); // global prefetch_size = 10 bytes
    broker
        .declare_queue(None, Some("guest"), "/", "qos-q", QueueDeclareOptions::default())
        .unwrap();
    let tag3 = broker
        .basic_consume(
            c3,
            ch3,
            ConsumeOptions {
                queue: "qos-q".into(),
                ..Default::default()
            },
        )
        .unwrap();
    for _ in 0..2 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "qos-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from_static(b"0123456789AB"), // 12 bytes > 10 byte limit
                },
            )
            .await
            .unwrap();
    }
    // Only first message delivered while 12 bytes are unacked
    let first = match recv_event(&mut rx3).await {
        ChannelEvent::Deliver(d) => d,
        other => panic!("expected Deliver, got {other:?}"),
    };
    assert!(rx3.try_recv().is_err());

    // Pause channel flow -> list_channels shows "flow" state
    broker.set_channel_flow(c3, ch3, false).unwrap();
    assert!(broker.list_channels().iter().any(|c| c.state == "flow"));
    broker.basic_ack(c3, ch3, first.delivery_tag, false).unwrap();
    assert!(rx3.try_recv().is_err());
    // Resume flow -> second message delivers
    broker.set_channel_flow(c3, ch3, true).unwrap();
    let second = match recv_event(&mut rx3).await {
        ChannelEvent::Deliver(d) => d,
        other => panic!("expected Deliver, got {other:?}"),
    };
    broker.basic_ack(c3, ch3, second.delivery_tag, false).unwrap();
    // Cancelling unknown tag returns Ok(tag)
    assert_eq!(broker.basic_cancel(c3, ch3, "unknown-tag").unwrap(), "unknown-tag");
    assert_eq!(broker.basic_cancel(c3, ch3, &tag3).unwrap(), tag3);

    // Stream queue nack (requeue=true and requeue=false) skips classic requeue cleanly
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-nack",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_append("/", "s-nack", BasicProperties::default(), Bytes::from_static(b"a"))
        .await
        .unwrap();
    broker
        .stream_append("/", "s-nack", BasicProperties::default(), Bytes::from_static(b"b"))
        .await
        .unwrap();
    let mut cargs = FieldTable::new();
    cargs.insert("x-stream-offset".into(), FieldValue::LongString("first".into()));
    broker
        .basic_consume(
            c3,
            ch3,
            ConsumeOptions {
                queue: "s-nack".into(),
                arguments: cargs,
                ..Default::default()
            },
        )
        .unwrap();
    let sd1 = match recv_event(&mut rx3).await {
        ChannelEvent::Deliver(d) => d,
        other => panic!("expected Deliver, got {other:?}"),
    };
    let sd2 = match recv_event(&mut rx3).await {
        ChannelEvent::Deliver(d) => d,
        other => panic!("expected Deliver, got {other:?}"),
    };
    broker.basic_nack(c3, ch3, sd1.delivery_tag, false, true).await.unwrap();
    broker.basic_nack(c3, ch3, sd2.delivery_tag, false, false).await.unwrap();

    // force_close_connection_by_name nonexistent and without subscriber
    assert!(!broker.force_close_connection_by_name("no-such-conn"));
    let conn_name = broker.list_connections().first().unwrap().name.clone();
    assert!(broker.force_close_connection_by_name(&conn_name));

    broker.shutdown().await.unwrap();
}

// =========================================================================
// Group F: basic_recover, Channel Close Redelivery & Quorum Delivery Limit
// =========================================================================

#[tokio::test]
async fn basic_recover_and_channel_close_redelivery_with_delivery_limit_and_dlx() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (_s, broker) = open_broker(&cfg);

    // DLX target queue
    broker
        .declare_queue(None, Some("guest"), "/", "dlq", QueueDeclareOptions::default())
        .unwrap();

    // Quorum queue with x-delivery-limit = 2 and DLX = "" -> routing key "dlq"
    let mut qargs = FieldTable::new();
    qargs.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    qargs.insert("x-delivery-limit".into(), FieldValue::LongInt(2));
    qargs.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    qargs.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "qq-recover",
            QueueDeclareOptions {
                durable: true,
                arguments: qargs,
                ..Default::default()
            },
        )
        .unwrap();

    // Stream queue for recover skip coverage
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-recover",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_append("/", "s-recover", BasicProperties::default(), Bytes::from_static(b"s"))
        .await
        .unwrap();

    let (conn, ch, mut rx) = open_channel(&broker, "/", "guest");

    // basic_recover(requeue=false) => 540 NOT_IMPLEMENTED; closed channel => 504 CHANNEL_ERROR
    assert_eq!(
        broker.basic_recover(conn, ch, false).unwrap_err().code,
        reply_code::NOT_IMPLEMENTED
    );
    assert_eq!(
        broker.basic_recover(999, 1, true).unwrap_err().code,
        reply_code::CHANNEL_ERROR
    );

    // Publish 2 messages to quorum queue (persisted on disk)
    for body in [b"qmsg-1".as_slice(), b"qmsg-2".as_slice()] {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "qq-recover".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        ..Default::default()
                    },
                    body: Bytes::copy_from_slice(body),
                },
            )
            .await
            .unwrap();
    }

    // Consume stream msg (unacked) + basic_get first quorum msg
    let mut cargs = FieldTable::new();
    cargs.insert("x-stream-offset".into(), FieldValue::LongString("first".into()));
    broker
        .basic_consume(
            conn,
            ch,
            ConsumeOptions {
                queue: "s-recover".into(),
                arguments: cargs,
                ..Default::default()
            },
        )
        .unwrap();
    let _ = recv_event(&mut rx).await;

    let g1 = broker.basic_get(conn, ch, "qq-recover", false).await.unwrap().unwrap();
    assert!(!g1.redelivered);

    // First basic_recover(requeue=true): delivery_count becomes 1 (< 2), persisted KV updated, stream skipped
    broker.basic_recover(conn, ch, true).unwrap();
    let g1_again = broker.basic_get(conn, ch, "qq-recover", false).await.unwrap().unwrap();
    assert!(g1_again.redelivered);
    assert_eq!(
        g1_again
            .properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-delivery-count"))
            .and_then(FieldValue::as_i64),
        Some(1)
    );

    // Second basic_recover(requeue=true): delivery_count becomes 2 (>= limit 2) -> pushed to pending_dead_letters!
    broker.basic_recover(conn, ch, true).unwrap();
    broker.run_maintenance_tick().await;
    let dl1 = broker
        .management_get_messages("guest", "/", "dlq", 5, false, false)
        .await
        .unwrap();
    assert_eq!(dl1.len(), 1);
    assert_eq!(dl1[0].body, Bytes::from_static(b"qmsg-1"));

    // Now test close_channel redelivery updating persisted KV (delivery_count=1) and hitting limit on second close + shutdown flushing pending DLX!
    let (c2, ch2, _rx2) = open_channel(&broker, "/", "guest");
    let g2 = broker.basic_get(c2, ch2, "qq-recover", false).await.unwrap().unwrap();
    assert_eq!(g2.body, Bytes::from_static(b"qmsg-2"));
    broker.close_channel(c2, ch2);
    // Closing already-closed channel is a no-op
    broker.close_channel(c2, ch2);

    let (c3, ch3, _rx3) = open_channel(&broker, "/", "guest");
    let g2_again = broker.basic_get(c3, ch3, "qq-recover", false).await.unwrap().unwrap();
    assert!(g2_again.redelivered);
    // Leave unacked on c3; shutdown() closes c3 -> triggers delivery_limit=2 -> pending_dead_letters flushed in shutdown!
    broker.shutdown().await.unwrap();
}

// =========================================================================
// Group G: management_get_messages*, basic_get Lazy Expiry, aliveness_test*
// =========================================================================

#[tokio::test]
async fn management_get_stream_quorum_dlx_bounded_basic_get_expiry_and_aliveness() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "super-secret".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rabbitmq".into();
    let (_s, broker) = open_broker(&cfg);

    // 1) aliveness_test & aliveness_test_as (local + JWT + unauthorized)
    broker.aliveness_test("guest", "/").await.unwrap();
    let guest_meta = broker.get_user("guest").unwrap();
    broker.aliveness_test_as(&guest_meta, "/").await.unwrap();

    let jwt_ok = sign_hs256_jwt(
        "super-secret",
        &json!({
            "sub": "probe",
            "exp": now_millis() / 1000 + 3600,
            "scope": "rabbitmq.configure:*/* rabbitmq.write:*/* rabbitmq.read:*/*"
        }),
    );
    let jwt_user = broker.authenticate("", &jwt_ok).unwrap();
    broker.aliveness_test_as(&jwt_user, "/").await.unwrap();

    broker
        .put_user("no-access", Some("pw"), None, Vec::new())
        .unwrap();
    let no_access = broker.get_user("no-access").unwrap();
    assert_eq!(
        broker.aliveness_test_as(&no_access, "/").await.unwrap_err().code,
        reply_code::ACCESS_REFUSED
    );

    // 2) management_get_messages on Stream queue with max_bytes bound
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-mgmt",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    for i in 0..4 {
        broker
            .stream_append(
                "/",
                "s-mgmt",
                BasicProperties::default(),
                Bytes::from(format!("stream-item-{i:04}")), // 16 bytes each
            )
            .await
            .unwrap();
    }
    let s_bounded = broker
        .management_get_messages_as_bounded(&guest_meta, "/", "s-mgmt", 10, true, false, 35)
        .await
        .unwrap();
    assert_eq!(s_bounded.len(), 2); // 2 * 16 = 32 <= 35; 3rd would be 48 > 35

    // Missing queue => 404
    assert_eq!(
        broker
            .management_get_messages("guest", "/", "no-such-q", 1, false, false)
            .await
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );

    // 3) management_get_messages on Quorum queue: max_bytes truncation, requeue delivery_limit -> DLX, and reject -> DLX
    broker
        .declare_queue(None, Some("guest"), "/", "dlq-mgmt", QueueDeclareOptions::default())
        .unwrap();
    let mut qargs = FieldTable::new();
    qargs.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    qargs.insert("x-delivery-limit".into(), FieldValue::LongInt(2));
    qargs.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    qargs.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq-mgmt".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "qq-mgmt",
            QueueDeclareOptions {
                durable: true,
                arguments: qargs,
                ..Default::default()
            },
        )
        .unwrap();
    for b in [b"1234567890".as_slice(), b"abcdefghij".as_slice()] {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "qq-mgmt".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        ..Default::default()
                    },
                    body: Bytes::copy_from_slice(b),
                },
            )
            .await
            .unwrap();
    }
    // Bound to 12 bytes -> gets 1 msg (10 bytes), leaves 2nd untouched
    let b1 = broker
        .management_get_messages_as_bounded(&guest_meta, "/", "qq-mgmt", 5, true, false, 12)
        .await
        .unwrap();
    assert_eq!(b1.len(), 1);
    assert_eq!(b1[0].body, Bytes::from_static(b"1234567890"));
    // Second requeue hits delivery_limit=2 -> dead-lettered to dlq-mgmt!
    let b2 = broker
        .management_get_messages_as_bounded(&guest_meta, "/", "qq-mgmt", 1, true, false, 1024)
        .await
        .unwrap();
    assert_eq!(b2.len(), 1);
    assert_eq!(
        b2[0]
            .properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-delivery-count"))
            .and_then(FieldValue::as_i64),
        Some(1)
    );
    // Reject remaining 2nd msg via requeue=false, reject=true -> dead-lettered with reason="rejected"
    let b3 = broker
        .management_get_messages("guest", "/", "qq-mgmt", 5, false, true)
        .await
        .unwrap();
    assert_eq!(b3.len(), 1);
    assert_eq!(b3[0].body, Bytes::from_static(b"abcdefghij"));

    let dlq_items = broker
        .management_get_messages("guest", "/", "dlq-mgmt", 10, false, false)
        .await
        .unwrap();
    assert_eq!(dlq_items.len(), 2);

    // 4) Lazy expiration on both basic_get AND management_get_messages (persistent + DLX)
    let mut exp_args = FieldTable::new();
    exp_args.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    exp_args.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq-mgmt".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-lazy-exp",
            QueueDeclareOptions {
                durable: true,
                arguments: exp_args,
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
                routing_key: "q-lazy-exp".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    expiration: Some("10".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"exp-basic-get"),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    let (conn, ch, _rx) = open_channel(&broker, "/", "guest");
    assert_eq!(broker.basic_get(999, 1, "q-lazy-exp", false).await.unwrap_err().code, reply_code::CHANNEL_ERROR);
    assert_eq!(broker.basic_get(conn, ch, "no-such-q", false).await.unwrap_err().code, reply_code::NOT_FOUND);
    assert_eq!(broker.basic_get(conn, ch, "s-mgmt", false).await.unwrap_err().code, reply_code::PRECONDITION_FAILED);
    assert!(broker.basic_get(conn, ch, "q-lazy-exp", true).await.unwrap().is_none());

    // Now expire via management_get_messages
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q-lazy-exp".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    expiration: Some("10".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"exp-mgmt-get"),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        broker
            .management_get_messages("guest", "/", "q-lazy-exp", 1, false, false)
            .await
            .unwrap()
            .is_empty()
    );
    // Both expired messages landed in dlq-mgmt
    let dlq_exp = broker
        .management_get_messages("guest", "/", "dlq-mgmt", 10, false, false)
        .await
        .unwrap();
    assert_eq!(dlq_exp.len(), 2);

    broker.shutdown().await.unwrap();
}

// =========================================================================
// Group H: Overflow DLX, Zero-TTL, Dispatch Expiry/no_local/SAC, JWT/Auth,
//          Publish/User-ID Validation, Stream Offset Args & Segment GC
// =========================================================================

#[tokio::test]
async fn overflow_dlx_zero_ttl_dispatch_expiry_jwt_user_id_and_segment_gc() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.storage.segment_size = ByteSize(64 * 1024); // small segment to trigger sealing for GC
    cfg.storage.flush_policy = FlushPolicy::Sync; // exercises FlushPolicy::Sync on stream append too!
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "jwt-key".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rabbitmq".into();
    let (_s, broker) = open_broker(&cfg);

    // 1) Overflow reject-publish-dlx & drop-head (persistent) -> DLX + zero-TTL immediate expiry -> DLX
    broker
        .declare_queue(None, Some("guest"), "/", "dlq-h", QueueDeclareOptions::default())
        .unwrap();

    let mut rpd_args = FieldTable::new();
    rpd_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    rpd_args.insert("x-overflow".into(), FieldValue::LongString("reject-publish-dlx".into()));
    rpd_args.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    rpd_args.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq-h".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-rpd",
            QueueDeclareOptions {
                durable: true,
                arguments: rpd_args,
                ..Default::default()
            },
        )
        .unwrap();
    let o1 = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q-rpd".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"ok"),
            },
        )
        .await
        .unwrap();
    assert!(!o1.rejected_by_overflow);
    let o2 = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q-rpd".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"overflowed"),
            },
        )
        .await
        .unwrap();
    assert!(o2.rejected_by_overflow);

    // drop-head on durable queue with persistent message -> KV delete + DLX
    let mut dh_args = FieldTable::new();
    dh_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    dh_args.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    dh_args.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq-h".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-dh",
            QueueDeclareOptions {
                durable: true,
                arguments: dh_args,
                ..Default::default()
            },
        )
        .unwrap();
    for b in [b"drop-me".as_slice(), b"keep-me".as_slice()] {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q-dh".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        ..Default::default()
                    },
                    body: Bytes::copy_from_slice(b),
                },
            )
            .await
            .unwrap();
    }

    // Zero-TTL queue with no consumer -> immediately expires persistent message to DLX
    let mut z_args = FieldTable::new();
    z_args.insert("x-message-ttl".into(), FieldValue::LongInt(0));
    z_args.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    z_args.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq-h".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-zero-ttl",
            QueueDeclareOptions {
                durable: true,
                arguments: z_args,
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
                routing_key: "q-zero-ttl".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    ..Default::default()
                },
                body: Bytes::from_static(b"zero-ttl-expired"),
            },
        )
        .await
        .unwrap();
    assert_eq!(broker.get_queue_stats("/", "q-zero-ttl").unwrap().messages_ready, 0);
    assert_eq!(broker.get_queue_stats("/", "dlq-h").unwrap().messages_ready, 3);

    // 2) Dispatch lazy expiry BOTH without no_local AND with no_local consumer (persistent + DLX)
    let mut dexp_args = FieldTable::new();
    dexp_args.insert("x-dead-letter-exchange".into(), FieldValue::LongString(String::new()));
    dexp_args.insert("x-dead-letter-routing-key".into(), FieldValue::LongString("dlq-h".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-disp-exp",
            QueueDeclareOptions {
                durable: true,
                arguments: dexp_args,
                ..Default::default()
            },
        )
        .unwrap();
    for (no_local, body) in [(false, b"disp-exp-1".as_slice()), (true, b"disp-exp-2".as_slice())] {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q-disp-exp".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        expiration: Some("10".into()),
                        ..Default::default()
                    },
                    body: Bytes::copy_from_slice(body),
                },
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        let (c, ch, _rx) = open_channel(&broker, "/", "guest");
        let tag = broker
            .basic_consume(
                c,
                ch,
                ConsumeOptions {
                    queue: "q-disp-exp".into(),
                    no_local,
                    ..Default::default()
                },
            )
            .unwrap();
        broker.basic_cancel(c, ch, &tag).unwrap();
        broker.close_connection(c);
    }
    broker.run_maintenance_tick().await;
    assert_eq!(broker.get_queue_stats("/", "dlq-h").unwrap().messages_ready, 5);

    // 3) SAC active consumer cancel hands over and dispatches immediately
    let mut sac_args = FieldTable::new();
    sac_args.insert("x-single-active-consumer".into(), FieldValue::Bool(true));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-sac-handover",
            QueueDeclareOptions {
                arguments: sac_args,
                ..Default::default()
            },
        )
        .unwrap();
    let (sc1, sch1, mut srx1) = open_channel(&broker, "/", "guest");
    let (sc2, sch2, mut srx2) = open_channel(&broker, "/", "guest");
    broker.set_qos(sc1, sch1, 0, 1, false).unwrap();
    let stag1 = broker
        .basic_consume(
            sc1,
            sch1,
            ConsumeOptions {
                queue: "q-sac-handover".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let _stag2 = broker
        .basic_consume(
            sc2,
            sch2,
            ConsumeOptions {
                queue: "q-sac-handover".into(),
                ..Default::default()
            },
        )
        .unwrap();
    for b in [b"m1".as_slice(), b"m2".as_slice()] {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q-sac-handover".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::copy_from_slice(b),
                },
            )
            .await
            .unwrap();
    }
    let _ = recv_event(&mut srx1).await;
    // Cancel active consumer 1 -> consumer 2 becomes active and immediately receives m2
    broker.basic_cancel(sc1, sch1, &stag1).unwrap();
    let handed = match recv_event(&mut srx2).await {
        ChannelEvent::Deliver(d) => d,
        other => panic!("expected Deliver, got {other:?}"),
    };
    assert_eq!(handed.body, Bytes::from_static(b"m2"));

    // 4) Direct reply-to errors + missing queue consume error
    let (rc, rch, _rrx) = open_channel(&broker, "/", "guest");
    assert_eq!(
        broker
            .basic_consume(
                rc,
                rch,
                ConsumeOptions {
                    queue: "amq.rabbitmq.reply-to".into(),
                    no_ack: false,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::PRECONDITION_FAILED
    );
    broker
        .basic_consume(
            rc,
            rch,
            ConsumeOptions {
                queue: "amq.rabbitmq.reply-to".into(),
                no_ack: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        broker
            .basic_consume(
                rc,
                rch,
                ConsumeOptions {
                    queue: "amq.rabbitmq.reply-to".into(),
                    no_ack: true,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::PRECONDITION_FAILED
    );
    assert_eq!(
        broker
            .basic_consume(
                rc,
                rch,
                ConsumeOptions {
                    queue: "missing-q".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );

    // 5) Stream offset arg parsing variants (default/first/last/next/numeric string/invalid string/Timestamp/u64/unsupported)
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-offsets",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_append("/", "s-offsets", BasicProperties::default(), Bytes::from_static(b"x"))
        .await
        .unwrap();
    for valid_val in [
        None,
        Some(FieldValue::LongString("first".into())),
        Some(FieldValue::LongString("last".into())),
        Some(FieldValue::LongString("next".into())),
        Some(FieldValue::LongString("0".into())),
        Some(FieldValue::Timestamp(1_700_000_000)),
        Some(FieldValue::LongUint(0)),
    ] {
        let mut args = FieldTable::new();
        if let Some(v) = valid_val {
            args.insert("x-stream-offset".into(), v);
        }
        let tag = broker
            .basic_consume(
                rc,
                rch,
                ConsumeOptions {
                    queue: "s-offsets".into(),
                    arguments: args,
                    ..Default::default()
                },
            )
            .unwrap();
        broker.basic_cancel(rc, rch, &tag).unwrap();
    }
    for bad_val in [
        FieldValue::LongString("not-a-number".into()),
        FieldValue::Bool(true),
    ] {
        let mut args = FieldTable::new();
        args.insert("x-stream-offset".into(), bad_val);
        assert_eq!(
            broker
                .basic_consume(
                    rc,
                    rch,
                    ConsumeOptions {
                        queue: "s-offsets".into(),
                        arguments: args,
                        ..Default::default()
                    },
                )
                .unwrap_err()
                .code,
            reply_code::PRECONDITION_FAILED
        );
    }

    // 6) Publish validation, internal exchange, impersonator user_id, quorum commit err without confirm
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ex-int",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                internal: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        broker
            .validate_channel_publish(999, 1, "ex-int", "", &BasicProperties::default())
            .unwrap_err()
            .code,
        reply_code::CHANNEL_ERROR
    );
    assert_eq!(
        broker
            .validate_channel_publish(rc, rch, "no-ex", "", &BasicProperties::default())
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .basic_publish(
                999,
                1,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::CHANNEL_ERROR
    );
    assert_eq!(
        broker
            .basic_publish(
                rc,
                rch,
                PublishRequest {
                    exchange: "ex-int".into(),
                    routing_key: "k".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    for bad_vhost in ["no-vh"] {
        assert_eq!(
            broker
                .management_publish(
                    "guest",
                    bad_vhost,
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "q".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties::default(),
                        body: Bytes::new(),
                    },
                )
                .await
                .unwrap_err()
                .code,
            reply_code::NOT_FOUND
        );
        assert_eq!(
            broker
                .internal_link_publish(
                    bad_vhost,
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "q".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties::default(),
                        body: Bytes::new(),
                    },
                )
                .await
                .unwrap_err()
                .code,
            reply_code::NOT_FOUND
        );
    }
    assert_eq!(
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: "no-ex".into(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .internal_link_publish(
                "/",
                PublishRequest {
                    exchange: "no-ex".into(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .internal_link_publish(
                "/",
                PublishRequest {
                    exchange: "ex-int".into(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    let guest_meta = broker.get_user("guest").unwrap();
    assert_eq!(
        broker
            .management_publish_as(
                &guest_meta,
                "no-vh",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .management_publish_as(
                &guest_meta,
                "/",
                PublishRequest {
                    exchange: "no-ex".into(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::NOT_FOUND
    );
    assert_eq!(
        broker
            .management_publish_as(
                &guest_meta,
                "/",
                PublishRequest {
                    exchange: "ex-int".into(),
                    routing_key: "q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // Impersonator checks: non-impersonator rejected, UserMeta impersonator & JWT impersonator allowed
    assert_eq!(
        broker
            .management_publish_as(
                &guest_meta,
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q-dh".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        user_id: Some("someone-else".into()),
                        ..Default::default()
                    },
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::PRECONDITION_FAILED
    );
    let imp_tok = sign_hs256_jwt(
        "jwt-key",
        &json!({
            "exp": now_millis() / 1000 + 3600,
            "scope": "rabbitmq.write:*/* rabbitmq.read:*/* rabbitmq.tag:impersonator"
        }),
    );
    // Empty sub with non-empty username vs empty username -> "jwt-user"
    let imp_named = broker.authenticate("imp-explicit", &imp_tok).unwrap();
    assert_eq!(imp_named.name, "imp-explicit");
    let imp_default = broker.authenticate("", &imp_tok).unwrap();
    assert_eq!(imp_default.name, "jwt-user");

    let imp_conn = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: "/".into(),
            user: imp_named.name.clone(),
            peer_host: "127.0.0.1".into(),
            peer_port: 54001,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 60,
        },
        imp_named.jwt.clone(),
    );
    let (itx, _irx) = mpsc::unbounded_channel();
    broker.open_channel(imp_conn, 1, itx).unwrap();
    broker
        .basic_publish(
            imp_conn,
            1,
            PublishRequest {
                exchange: String::new(),
                routing_key: "q-dh".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    user_id: Some("forged-allowed".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"imp"),
            },
        )
        .await
        .unwrap();
    broker
        .management_publish_as(
            &imp_named,
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q-dh".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    user_id: Some("forged-mgmt".into()),
                    ..Default::default()
                },
                body: Bytes::from_static(b"imp-m"),
            },
        )
        .await
        .unwrap();

    // Auth / permission helpers: check_connection_permission, check_user_any_permission, user_has_vhost_access, expired JWT
    broker
        .check_connection_permission(
            Some(imp_conn),
            Some(&imp_named.name),
            "/",
            "q-dh",
            PermissionKind::Write,
            (60, 40),
        )
        .unwrap();
    assert_eq!(
        broker
            .check_connection_permission(
                Some(imp_conn),
                Some(&imp_named.name),
                "/",
                "q-dh",
                PermissionKind::Configure,
                (50, 10),
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    // check_user_any_permission succeeds via Write-only grant
    let write_only_tok = sign_hs256_jwt(
        "jwt-key",
        &json!({
            "sub": "w-only",
            "exp": now_millis() / 1000 + 3600,
            "scope": "rabbitmq.write://.*"
        }),
    );
    let w_user = broker.authenticate("", &write_only_tok).unwrap();
    broker.check_user_any_permission(&w_user, "/", "q-dh", 50, 10).unwrap();
    broker.user_has_vhost_access("w-only", "/").unwrap();
    assert_eq!(
        broker.user_has_vhost_access("w-only", "no-vh").unwrap_err().code,
        reply_code::INVALID_PATH
    );
    broker
        .put_vhost(VHostMeta {
            name: "restricted".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    assert_eq!(
        broker.user_has_vhost_access("w-only", "restricted").unwrap_err().code,
        reply_code::NOT_ALLOWED
    );
    assert_eq!(
        broker.user_has_vhost_access("guest", "restricted").unwrap_err().code,
        reply_code::NOT_ALLOWED
    );
    // Expired VerifiedJwt fails check_user_permission cleanly
    let mut expired_user = w_user.clone();
    expired_user.jwt.as_mut().unwrap().exp = 1;
    assert_eq!(
        broker
            .check_user_permission(&expired_user, "/", "q-dh", PermissionKind::Write, 60, 40)
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .check_user_permission(&w_user, "/", "q-dh", PermissionKind::Read, 60, 20)
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // Quorum commit error without confirm mode returns Err directly
    let mut qq_args = FieldTable::new();
    qq_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "qq-err",
            QueueDeclareOptions {
                durable: true,
                arguments: qq_args,
                ..Default::default()
            },
        )
        .unwrap();
    let fail_hook: RmqQuorumCommitHook = Arc::new(|_| {
        Box::pin(async { Err(RustMqError::Protocol("quorum lost".into())) })
    });
    broker.set_quorum_commit_hook(Some(fail_hook));
    assert!(
        broker
            .basic_publish(
                rc,
                rch,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "qq-err".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from_static(b"fail"),
                },
            )
            .await
            .is_err()
    );
    broker.set_quorum_commit_hook(None);

    // 7) Blocked state inspection, overview with stream queues, decode_persisted_record
    let blk_rx = broker.subscribe_blocked();
    broker.set_blocked(true, "memory alarm");
    assert_eq!(broker.is_blocked(), (true, "memory alarm".into()));
    assert!(blk_rx.has_changed().unwrap());
    assert!(broker.list_connections().iter().all(|c| c.state == "blocked"));
    broker.set_blocked(false, "");
    let ov = broker.overview();
    assert!(ov.queue_count > 0);
    assert!(ov.messages_ready > 0);
    let raw = encode_log_payload(&BasicProperties::default(), b"rec").unwrap();
    assert_eq!(RabbitMqBroker::decode_persisted_record(raw).unwrap().1, Bytes::from_static(b"rec"));

    // 8) Segment GC with pinned unacked + delayed disk messages, then reclaiming sealed segments
    let mut dex_args = FieldTable::new();
    dex_args.insert("x-delayed-type".into(), FieldValue::LongString("direct".into()));
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "dex-gc",
            ExchangeDeclareOptions {
                exchange_type: "x-delayed-message".into(),
                durable: true,
                arguments: dex_args,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-gc",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    let big_body = Bytes::from(vec![b'Z'; 16 * 1024]);
    // Publish 6 persistent 16KB messages (96KB > 64KB segment_size) so at least 1 segment seals
    for _ in 0..6 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "q-gc".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties {
                        delivery_mode: Some(2),
                        ..Default::default()
                    },
                    body: big_body.clone(),
                },
            )
            .await
            .unwrap();
    }
    // Pin an unacked disk message AND a delayed disk message during run_segment_gc
    let got_gc = broker.basic_get(rc, rch, "q-gc", false).await.unwrap().unwrap();
    let mut gc_dh = FieldTable::new();
    gc_dh.insert("x-delay".into(), FieldValue::LongInt(60_000));
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "dex-gc".into(),
                routing_key: "rk".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    headers: Some(gc_dh),
                    ..Default::default()
                },
                body: Bytes::from_static(b"gc-delay"),
            },
        )
        .await
        .unwrap();
    let _ = broker.run_segment_gc().await.unwrap();

    // Release all disk pins so GC can actually delete sealed segment(s)
    broker.basic_ack(rc, rch, got_gc.delivery_tag, false).unwrap();
    broker.delete_exchange(Some("guest"), "/", "dex-gc", false).unwrap();
    for q in ["q-gc", "q-rpd", "q-dh", "q-zero-ttl", "q-disp-exp", "dlq-h", "qq-err"] {
        let _ = broker.purge_queue(None, Some("guest"), "/", q);
    }
    let deleted = broker.run_segment_gc().await.unwrap();
    assert!(deleted >= 1, "expected at least 1 sealed segment reclaimed, got {deleted}");

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn permission_denials_downstream_delete_cascade_and_quorum_bytes_overflow() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path());
    let (_s, broker) = open_broker(&cfg);

    // 1) Downstream exchange delete triggers upstream auto-delete exchange cascade
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "up-ad",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: true,
                auto_delete: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "down-ex",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_exchange(Some("guest"), "/", "down-ex", "up-ad", "rk", FieldTable::new())
        .unwrap();
    assert!(broker.delete_exchange(Some("guest"), "/", "down-ex", false).unwrap());
    assert!(broker.get_exchange("/", "up-ad").is_none());

    // 2) Delete durable queue with persisted message, binding to auto-delete exchange, and active consumer -> ConsumerCancelled
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "src-ad",
            ExchangeDeclareOptions {
                exchange_type: "fanout".into(),
                durable: true,
                auto_delete: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "q-del-live",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_queue(None, Some("guest"), "/", "q-del-live", "src-ad", "", FieldTable::new())
        .unwrap();
    let (c, ch, mut rx) = open_channel(&broker, "/", "guest");
    broker.set_channel_flow(c, ch, false).unwrap(); // hold message in queue while consumer attached
    let tag = broker
        .basic_consume(
            c,
            ch,
            ConsumeOptions {
                queue: "q-del-live".into(),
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
                routing_key: "q-del-live".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties {
                    delivery_mode: Some(2),
                    ..Default::default()
                },
                body: Bytes::from_static(b"persisted-until-delete"),
            },
        )
        .await
        .unwrap();
    assert!(!broker.list_consumers().is_empty());
    let purged = broker
        .delete_queue(None, Some("guest"), "/", "q-del-live", false, false, true)
        .unwrap();
    assert_eq!(purged, 1);
    assert!(broker.get_exchange("/", "src-ad").is_none());
    match recv_event(&mut rx).await {
        ChannelEvent::ConsumerCancelled { consumer_tag } => assert_eq!(consumer_tag, tag),
        other => panic!("expected ConsumerCancelled, got {other:?}"),
    }

    // 3) Delete stream queue with stored offsets, publisher seqs, and no_ack consumer
    let mut sargs = FieldTable::new();
    sargs.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "s-del-me",
            QueueDeclareOptions {
                durable: true,
                arguments: sargs,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .stream_append("/", "s-del-me", BasicProperties::default(), Bytes::from_static(b"s-item"))
        .await
        .unwrap();
    broker.stream_store_offset("/", "s-del-me", "ref1", 0).unwrap();
    broker.stream_store_publisher_seq("/", "s-del-me", "pub1", 42).unwrap();
    assert_eq!(broker.stream_query_offset("/", "s-del-me", "ref1").unwrap(), Some(0));
    assert_eq!(broker.stream_query_publisher_seq("/", "s-del-me", "pub1").unwrap(), Some(42));
    broker.set_channel_flow(c, ch, true).unwrap();
    let mut scargs = FieldTable::new();
    scargs.insert("x-stream-offset".into(), FieldValue::LongString("first".into()));
    broker
        .basic_consume(
            c,
            ch,
            ConsumeOptions {
                queue: "s-del-me".into(),
                no_ack: true,
                arguments: scargs,
                ..Default::default()
            },
        )
        .unwrap();
    let _ = recv_event(&mut rx).await;
    assert_eq!(
        broker
            .delete_queue(None, Some("guest"), "/", "s-del-me", false, true, true)
            .unwrap_err()
            .code,
        reply_code::PRECONDITION_FAILED
    );
    let s_count = broker
        .delete_queue(None, Some("guest"), "/", "s-del-me", false, false, true)
        .unwrap();
    assert_eq!(s_count, 1);

    // 4) RuntimeParameter put/list/delete on existing parameter
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "sh1".into(),
            value: json!({"dest-queue": "q"}),
        })
        .unwrap();
    assert_eq!(broker.list_parameters(Some("shovel"), Some("/")).len(), 1);
    assert!(broker.delete_parameter("shovel", "/", "sh1").unwrap());
    assert!(broker.list_parameters(Some("shovel"), Some("/")).is_empty());

    // 5) Quorum queue x-max-length-bytes overflow pre-rejection before quorum_commit_hook
    let mut qq_args = FieldTable::new();
    qq_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
    qq_args.insert("x-max-length-bytes".into(), FieldValue::LongInt(5));
    qq_args.insert("x-overflow".into(), FieldValue::LongString("reject-publish".into()));
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "qq-bytes",
            QueueDeclareOptions {
                durable: true,
                arguments: qq_args,
                ..Default::default()
            },
        )
        .unwrap();
    let out = broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "qq-bytes".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"1234567890"), // 10 > 5 bytes
            },
        )
        .await
        .unwrap();
    assert!(out.rejected_by_overflow);

    // 6) Restricted user permission denial checks across broker operations + internal link connection scoping
    broker
        .put_user("locked", Some("pw"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "locked".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: "^$".into(),
        })
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "target-q", QueueDeclareOptions::default())
        .unwrap();
    assert_eq!(
        broker
            .declare_exchange(
                Some("locked"),
                "/",
                "x",
                ExchangeDeclareOptions {
                    exchange_type: "direct".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .delete_exchange(Some("locked"), "/", "x", false)
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .declare_queue(None, Some("locked"), "/", "q", QueueDeclareOptions::default())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .purge_queue(None, Some("locked"), "/", "target-q")
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .bind_queue(None, Some("locked"), "/", "target-q", "amq.direct", "k", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .unbind_queue(None, Some("locked"), "/", "target-q", "amq.direct", "k", &FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .bind_exchange(Some("locked"), "/", "amq.direct", "amq.fanout", "k", FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .unbind_exchange(Some("locked"), "/", "amq.direct", "amq.fanout", "k", &FieldTable::new())
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    let (lc, lch, _lrx) = open_channel(&broker, "/", "locked");
    assert_eq!(
        broker
            .basic_consume(
                lc,
                lch,
                ConsumeOptions {
                    queue: "target-q".into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker.basic_get(lc, lch, "target-q", false).await.unwrap_err().code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .basic_publish(
                lc,
                lch,
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "target-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .management_publish(
                "locked",
                "/",
                PublishRequest {
                    exchange: "amq.direct".into(),
                    routing_key: "k".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );
    assert_eq!(
        broker
            .management_publish(
                "locked",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "target-q".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // Internal link connection is scoped strictly to its vhost
    let link_conn = broker.register_internal_link_connection("/", "shovel-1");
    broker
        .check_connection_permission(
            Some(link_conn),
            Some("rustmq.internal.shovel-1"),
            "/",
            "target-q",
            PermissionKind::Write,
            (60, 40),
        )
        .unwrap();
    assert_eq!(
        broker
            .check_connection_permission(
                Some(link_conn),
                Some("rustmq.internal.shovel-1"),
                "other-vh",
                "target-q",
                PermissionKind::Write,
                (60, 40),
            )
            .unwrap_err()
            .code,
        reply_code::ACCESS_REFUSED
    );

    // Inspection listings
    assert!(!broker.list_vhosts().is_empty());
    assert!(!broker.list_users().is_empty());
    assert!(!broker.list_permissions().is_empty());
    assert!(broker.list_policies(Some("/")).is_empty());
    assert!(!broker.list_exchanges(Some("/")).is_empty());
    assert!(!broker.list_queues(Some("/")).is_empty());

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn jwt_maintenance_force_closes_expired_connection_and_bounds_subjectless_cache() {
    let dir = tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "jwt-test-secret-0123456789".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rabbitmq".into();
    let (_storage, broker) = open_broker(&cfg);

    let now_secs = now_millis() / 1000;
    // 1. Register a connection with a short-lived JWT already at expiry boundary and verify
    //    maintenance tick proactively signals force_close.
    let short_tok = sign_hs256_jwt(
        &cfg.rabbitmq.jwt_auth.hs256_secret,
        &json!({
            "sub": "ephemeral-jwt",
            "exp": now_secs + 1,
            "scope": "rabbitmq.read:*/*"
        }),
    );
    let user = broker
        .authenticate("ephemeral-jwt", &short_tok)
        .expect("fresh jwt authenticates");
    let conn_id = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: "/".into(),
            user: user.name.clone(),
            peer_host: "127.0.0.1".into(),
            peer_port: 55001,
            client_properties: FieldTable::new(),
            frame_max: 131_072,
            heartbeat: 60,
        },
        user.jwt.clone(),
    );
    let mut force_close_rx = broker
        .subscribe_connection_close(conn_id)
        .expect("force close channel exists");
    assert!(!*force_close_rx.borrow());

    // Wait past expiry and run maintenance tick.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    broker.run_maintenance_tick().await;
    assert!(
        *force_close_rx.borrow_and_update(),
        "expired JWT connection must be proactively force-closed by maintenance tick"
    );
    broker.close_connection(conn_id);

    // 2. Subject-less JWTs with arbitrary attacker-chosen usernames must NOT poison/grow jwt_grants.
    let subjectless_tok = sign_hs256_jwt(
        &cfg.rabbitmq.jwt_auth.hs256_secret,
        &json!({
            "exp": now_secs + 3600,
            "scope": "rabbitmq.read:*/*"
        }),
    );
    for i in 0..128 {
        let uname = format!("anon-flood-{i}");
        assert!(broker.authenticate(&uname, &subjectless_tok).is_some());
    }
    assert!(
        broker.user_has_vhost_access("anon-flood-0", "/").is_err(),
        "subject-less JWT authentication must not insert arbitrary caller usernames into global jwt_grants cache"
    );

    broker.shutdown().await.unwrap();
}
