use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rustmq_common::ByteSize;
use rustmq_config::{FederationUpstreamConfig, RustMqConfig, ShovelConfig};
use rustmq_core_rmq::{
    BasicProperties, ExchangeDeclareOptions, FieldTable, FieldValue, PublishRequest,
    QueueDeclareOptions, RabbitMqBroker, RuntimeParameter, VHostMeta,
};
use rustmq_proto_amqp::codec::{BASIC_CLASS_ID, ContentHeader, encode_content_header};
use rustmq_proto_amqp::frame::{
    AMQP_PROTOCOL_HEADER, FRAME_BODY, FRAME_HEARTBEAT, FRAME_METHOD, RawFrame, read_frame,
    write_frame,
};
use rustmq_proto_amqp::method::AmqpMethod;
use rustmq_proto_amqp::shovel_federation::{
    AmqpEndpoint, FederationManager, LinkSupervisor, ShovelManager, parse_amqp_uri,
    redact_amqp_uri, stamp_and_check_federation_headers,
};
use rustmq_proto_amqp::start_amqp_server;
use rustmq_storage::StorageHub;
use serde_json::json;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

fn open_broker(dir: &Path, node_id: u64) -> Arc<RabbitMqBroker> {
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
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    RabbitMqBroker::open(&cfg, storage).unwrap()
}

fn declare_simple_queue(broker: &RabbitMqBroker, vhost: &str, name: &str) {
    broker
        .declare_queue(
            None,
            None,
            vhost,
            name,
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                arguments: FieldTable::new(),
            },
        )
        .unwrap();
}

fn declare_simple_exchange(broker: &RabbitMqBroker, vhost: &str, name: &str, ex_type: &str) {
    broker
        .declare_exchange(
            None,
            vhost,
            name,
            ExchangeDeclareOptions {
                exchange_type: ex_type.into(),
                passive: false,
                durable: false,
                auto_delete: false,
                internal: false,
                arguments: FieldTable::new(),
            },
        )
        .unwrap();
}

async fn wait_for_queue_depth(
    broker: &RabbitMqBroker,
    vhost: &str,
    queue: &str,
    min_messages: usize,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if let Some(st) = broker.get_queue_stats(vhost, queue)
            && st.messages >= min_messages
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

// =========================================================================
// 1. AMQP URI parser, redactor, and federation cycle-detection unit tests
// =========================================================================

#[test]
fn parse_amqp_uri_and_redact_all_edge_cases() {
    // Local variants
    assert_eq!(parse_amqp_uri("").unwrap(), AmqpEndpoint::Local { vhost: None });
    assert_eq!(parse_amqp_uri("local").unwrap(), AmqpEndpoint::Local { vhost: None });
    assert_eq!(parse_amqp_uri("amqp://local").unwrap(), AmqpEndpoint::Local { vhost: None });
    assert_eq!(
        parse_amqp_uri("amqp://local/").unwrap(),
        AmqpEndpoint::Local {
            vhost: Some("/".into())
        }
    );
    assert_eq!(
        parse_amqp_uri("amqp://local/%2fprod").unwrap(),
        AmqpEndpoint::Local {
            vhost: Some("/prod".into())
        }
    );

    // Remote without userinfo or port (defaults guest:guest, 5672, "/")
    assert_eq!(
        parse_amqp_uri("amqp://broker.internal").unwrap(),
        AmqpEndpoint::Remote {
            host: "broker.internal".into(),
            port: 5672,
            user: "guest".into(),
            pass: "guest".into(),
            vhost: "/".into(),
        }
    );

    // User without password + percent-decoded lowercase hex & invalid %zz passthrough
    assert_eq!(
        parse_amqp_uri("amqp://alice%2f1@127.0.0.1:5673/vh%2fa%zz").unwrap(),
        AmqpEndpoint::Remote {
            host: "127.0.0.1".into(),
            port: 5673,
            user: "alice/1".into(),
            pass: String::new(),
            vhost: "vh/a%zz".into(),
        }
    );

    // IPv6 with explicit port & default port
    assert_eq!(
        parse_amqp_uri("amqp://u:p@[::1]:5679/v6").unwrap(),
        AmqpEndpoint::Remote {
            host: "::1".into(),
            port: 5679,
            user: "u".into(),
            pass: "p".into(),
            vhost: "v6".into(),
        }
    );
    assert_eq!(
        parse_amqp_uri("amqp://[::1]/v6def").unwrap(),
        AmqpEndpoint::Remote {
            host: "::1".into(),
            port: 5672,
            user: "guest".into(),
            pass: "guest".into(),
            vhost: "v6def".into(),
        }
    );

    // Error cases: invalid scheme, unclosed IPv6, invalid IPv6 port, invalid IPv4 port, empty host
    assert!(parse_amqp_uri("http://localhost:5672").is_err());
    assert!(parse_amqp_uri("amqp://[::1").is_err());
    assert!(parse_amqp_uri("amqp://[::1]:notaport/vh").is_err());
    assert!(parse_amqp_uri("amqp://127.0.0.1:notaport/vh").is_err());
    assert!(parse_amqp_uri("amqp://:5672/vh").is_err());
    assert!(parse_amqp_uri("amqp:///vh").is_err());

    // Redaction preserves non-URI strings and strips user:pass@
    assert_eq!(redact_amqp_uri("local"), "local");
    assert_eq!(
        redact_amqp_uri("amqp://secret:pass@host:5672/vh?heartbeat=10"),
        "amqp://host:5672/vh?heartbeat=10"
    );
    assert_eq!(redact_amqp_uri("amqp://host:5672/vh"), "amqp://host:5672/vh");
}

#[test]
fn stamp_and_check_federation_headers_detects_cluster_cycle_within_max_hops() {
    let mut props = BasicProperties::default();

    // Hop 1: cluster-a -> cluster-b (max_hops=5)
    assert!(stamp_and_check_federation_headers(
        &mut props,
        "amqp://u:s@host-a:5672/",
        "ex.fed",
        "cluster-a",
        "cluster-b",
        false,
        5,
    ));

    // Hop 2: cluster-b -> cluster-c (allowed; cluster-c not in history)
    assert!(stamp_and_check_federation_headers(
        &mut props,
        "amqp://u:s@host-b:5672/",
        "ex.fed",
        "cluster-b",
        "cluster-c",
        false,
        5,
    ));

    // Hop 3: cluster-c -> cluster-a (CYCLE! cluster-a + ex.fed already in history even though len=2 < max_hops=5)
    assert!(!stamp_and_check_federation_headers(
        &mut props,
        "amqp://u:s@host-c:5672/",
        "ex.fed",
        "cluster-c",
        "cluster-a",
        false,
        5,
    ));

    // Different exchange name on cluster-a is allowed!
    assert!(stamp_and_check_federation_headers(
        &mut props,
        "amqp://u:s@host-c:5672/",
        "ex.other",
        "cluster-c",
        "cluster-a",
        true,
        5,
    ));
}

// =========================================================================
// 2. Remote -> Remote Shovel & Remote Exchange Federation dynamic sync_tick
// =========================================================================

#[tokio::test]
async fn remote_to_remote_shovel_and_remote_federation_dynamic_binding_sync() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let dir_c = tempdir().unwrap();

    let broker_a = open_broker(dir_a.path(), 1);
    let broker_b = open_broker(dir_b.path(), 2);
    let broker_c = open_broker(dir_c.path(), 3); // runs remote->remote shovel between A and B

    broker_a.set_cluster_name("cluster-alpha");
    broker_b.set_cluster_name("cluster-beta");

    declare_simple_queue(&broker_a, "/", "q.r2r.src");
    declare_simple_exchange(&broker_b, "/", "ex.r2r.dst", "direct");
    declare_simple_queue(&broker_b, "/", "q.r2r.dst");
    broker_b
        .bind_queue(None, None, "/", "q.r2r.dst", "ex.r2r.dst", "rk.keep", FieldTable::new())
        .unwrap();

    // For remote federation dynamic binding sync:
    declare_simple_exchange(&broker_a, "/", "ex.fed.dyn", "direct");
    declare_simple_exchange(&broker_b, "/", "ex.fed.dyn", "direct");
    declare_simple_queue(&broker_b, "/", "q.fed.early");
    declare_simple_queue(&broker_b, "/", "q.fed.late");
    broker_b
        .bind_queue(None, None, "/", "q.fed.early", "ex.fed.dyn", "rk.early", FieldTable::new())
        .unwrap();

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();

    let (stop_tx, stop_rx) = watch::channel(false);
    let srv_a = tokio::spawn(start_amqp_server(
        listener_a,
        Arc::clone(&broker_a),
        stop_rx.clone(),
    ));
    let srv_b = tokio::spawn(start_amqp_server(
        listener_b,
        Arc::clone(&broker_b),
        stop_rx.clone(),
    ));

    // Start Remote -> Remote shovel on broker_c (dest_exchange set, dest_routing_key empty -> preserves rk)
    let shovel_mgr = ShovelManager::start(
        vec![ShovelConfig {
            name: "r2r-shovel".into(),
            vhost: "/".into(),
            src_uri: format!("amqp://guest:guest@{addr_a}/"),
            src_queue: "q.r2r.src".into(),
            dest_uri: format!("amqp://guest:guest@{addr_b}/"),
            dest_exchange: "ex.r2r.dst".into(),
            dest_routing_key: String::new(),
            dest_queue: String::new(),
        }],
        Arc::clone(&broker_c),
        stop_rx.clone(),
    );

    // Start Remote Federation on broker_b pulling from broker_a
    let fed_mgr = FederationManager::start(
        vec![FederationUpstreamConfig {
            name: "fed-dyn-sync".into(),
            vhost: "/".into(),
            uri: format!("amqp://guest:guest@{addr_a}/"),
            exchange: "ex.fed.dyn".into(),
            queue: String::new(),
            max_hops: 2,
        }],
        Arc::clone(&broker_b),
        stop_rx.clone(),
    );

    // Wait briefly for links to connect, then test Remote -> Remote shovel!
    tokio::time::sleep(Duration::from_millis(120)).await;
    broker_a
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.r2r.src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"via-remote-to-remote"),
            },
        )
        .await
        .unwrap();
    // Publish with rk.keep via direct exchange? Default exchange uses routing_key="q.r2r.src";
    // let's bind q.r2r.src to amq.direct with "rk.keep" so msg.routing_key == "rk.keep"!
    broker_a
        .bind_queue(None, None, "/", "q.r2r.src", "amq.direct", "rk.keep", FieldTable::new())
        .unwrap();
    broker_a
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: "amq.direct".into(),
                routing_key: "rk.keep".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"r2r-payload"),
            },
        )
        .await
        .unwrap();

    assert!(
        wait_for_queue_depth(&broker_b, "/", "q.r2r.dst", 1, Duration::from_secs(3)).await,
        "remote->remote shovel failed to deliver message"
    );

    // Verify early federation binding works
    broker_a
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: "ex.fed.dyn".into(),
                routing_key: "rk.early".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"early-msg"),
            },
        )
        .await
        .unwrap();
    assert!(
        wait_for_queue_depth(&broker_b, "/", "q.fed.early", 1, Duration::from_secs(3)).await,
        "remote federation early binding failed"
    );

    // Dynamically add a NEW binding on downstream broker_b AFTER link started;
    // the 100ms sync_tick binds it upstream with nowait=true!
    broker_b
        .bind_queue(None, None, "/", "q.fed.late", "ex.fed.dyn", "rk.late", FieldTable::new())
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;

    broker_a
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: "ex.fed.dyn".into(),
                routing_key: "rk.late".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"late-msg"),
            },
        )
        .await
        .unwrap();
    assert!(
        wait_for_queue_depth(&broker_b, "/", "q.fed.late", 1, Duration::from_secs(3)).await,
        "remote federation dynamic sync_tick failed to propagate late binding"
    );

    stop_tx.send_replace(true);
    shovel_mgr.join().await;
    fed_mgr.join().await;
    srv_a.await.unwrap().unwrap();
    srv_b.await.unwrap().unwrap();
}

// =========================================================================
// 3. Local Exchange & Queue Federation (dynamic parameters + sync_tick + errors)
// =========================================================================

#[tokio::test]
async fn local_exchange_and_queue_federation_dynamic_params_and_sync_tick() {
    let dir = tempdir().unwrap();
    let broker = open_broker(dir.path(), 10);

    for vh in ["vh_up", "vh_down"] {
        broker
            .put_vhost(VHostMeta {
                name: vh.into(),
                description: String::new(),
                tags: vec![],
                default_queue_type: "classic".into(),
                tracing: false,
            })
            .unwrap();
    }

    // Exchange federation topology between vh_up -> vh_down
    declare_simple_exchange(&broker, "vh_up", "ex.lfed", "direct");
    declare_simple_exchange(&broker, "vh_down", "ex.lfed", "direct");
    declare_simple_queue(&broker, "vh_down", "q.lfed.1");
    declare_simple_queue(&broker, "vh_down", "q.lfed.2");
    broker
        .bind_queue(None, None, "vh_down", "q.lfed.1", "ex.lfed", "k1", FieldTable::new())
        .unwrap();

    // Queue federation topology between vh_up -> vh_down
    declare_simple_queue(&broker, "vh_up", "q.lfed.q");
    declare_simple_queue(&broker, "vh_down", "q.lfed.q");

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut cfg = RustMqConfig::default();
    cfg.rocketmq.enabled = false;
    let supervisor = LinkSupervisor::start(&cfg, Arc::clone(&broker), stop_rx);

    // 3a. Invalid dynamic federation-upstream parameters (empty exchange+queue ignored; bad URI retries)
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-empty-ignored".into(),
            value: json!({"uri": "amqp://local/vh_up"}),
        })
        .unwrap();
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-bad-uri".into(),
            value: json!({"uri": "http://invalid-scheme", "queue": "q.x"}),
        })
        .unwrap();
    // Missing upstream exchange exercises subscribe_local_exchange_federation error cleanup!
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-missing-ex".into(),
            value: json!({"uri": "amqp://local/vh_up", "exchange": "ex.does.not.exist"}),
        })
        .unwrap();
    // Missing upstream vhost exercises declare_queue error cleanup!
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-missing-vh".into(),
            value: json!({"uri": "amqp://local/vh_nonexistent", "exchange": "ex.lfed"}),
        })
        .unwrap();

    // 3b. Valid dynamic local exchange federation (using array URI & max-hops)
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-local-ex".into(),
            value: json!({
                "uri": ["amqp://local/vh_up"],
                "exchange": "ex.lfed",
                "max-hops": 2
            }),
        })
        .unwrap();

    // 3c. Valid dynamic local queue federation
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-local-q".into(),
            value: json!({
                "uri": "amqp://local/vh_up",
                "queue": "q.lfed.q",
                "max_hops": 2
            }),
        })
        .unwrap();

    tokio::time::sleep(Duration::from_millis(120)).await;

    // Publish to upstream exchange with k1 -> delivered to vh_down/q.lfed.1
    broker
        .internal_link_publish(
            "vh_up",
            PublishRequest {
                exchange: "ex.lfed".into(),
                routing_key: "k1".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"local-fed-k1"),
            },
        )
        .await
        .unwrap();
    assert!(
        wait_for_queue_depth(&broker, "vh_down", "q.lfed.1", 1, Duration::from_secs(3)).await,
        "local exchange federation failed for initial binding k1"
    );

    // Dynamically bind k2 -> q.lfed.2 on vh_down and wait for 250ms local sync_tick!
    broker
        .bind_queue(None, None, "vh_down", "q.lfed.2", "ex.lfed", "k2", FieldTable::new())
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    broker
        .internal_link_publish(
            "vh_up",
            PublishRequest {
                exchange: "ex.lfed".into(),
                routing_key: "k2".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"local-fed-k2"),
            },
        )
        .await
        .unwrap();
    assert!(
        wait_for_queue_depth(&broker, "vh_down", "q.lfed.2", 1, Duration::from_secs(3)).await,
        "local exchange federation sync_tick failed for dynamic binding k2"
    );

    // Publish to upstream queue -> delivered to vh_down/q.lfed.q
    broker
        .internal_link_publish(
            "vh_up",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.lfed.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"local-fed-q-msg"),
            },
        )
        .await
        .unwrap();
    assert!(
        wait_for_queue_depth(&broker, "vh_down", "q.lfed.q", 1, Duration::from_secs(3)).await,
        "local queue federation failed"
    );

    // Delete upstream federated queue while local queue federation is active -> ConsumerCancelled!
    broker
        .delete_queue(None, None, "vh_up", "q.lfed.q", false, false, true)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Update parameter to trigger reconcile stop + restart, then delete all parameters.
    broker
        .put_parameter(RuntimeParameter {
            component: "federation-upstream".into(),
            vhost: "vh_down".into(),
            name: "fed-local-ex".into(),
            value: json!({
                "uri": "amqp://local/vh_up",
                "exchange": "ex.lfed",
                "max-hops": 3
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    for name in [
        "fed-local-ex",
        "fed-local-q",
        "fed-bad-uri",
        "fed-missing-ex",
        "fed-missing-vh",
        "fed-empty-ignored",
    ] {
        broker
            .delete_parameter("federation-upstream", "vh_down", name)
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    stop_tx.send_replace(true);
    supervisor.join().await;
}

// =========================================================================
// 4. Dynamic Shovel lifecycle: updates, deletes, invalid URIs, overflow,
//    and ConsumerCancelled on source queue deletion
// =========================================================================

#[tokio::test]
async fn dynamic_shovel_updates_overflow_and_consumer_cancelled() {
    let dir = tempdir().unwrap();
    let broker = open_broker(dir.path(), 20);

    declare_simple_queue(&broker, "/", "q.shv.src");
    declare_simple_queue(&broker, "/", "q.shv.dst1");
    declare_simple_queue(&broker, "/", "q.shv.dst2");
    declare_simple_queue(&broker, "/", "q.shv.src_cancel_remote");

    // Overflow-rejecting queue (max-length = 1, reject-publish)
    let mut ov_args = FieldTable::new();
    ov_args.insert("x-max-length".into(), FieldValue::LongInt(1));
    ov_args.insert(
        "x-overflow".into(),
        FieldValue::LongString("reject-publish".into()),
    );
    broker
        .declare_queue(
            None,
            None,
            "/",
            "q.shv.full",
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                arguments: ov_args,
            },
        )
        .unwrap();
    // Pre-fill q.shv.full so next publish is rejected by overflow
    broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.shv.full".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"blocker"),
            },
        )
        .await
        .unwrap();
    declare_simple_queue(&broker, "/", "q.shv.ov_src");

    // Start TCP AMQP listener for remote->local overflow and local->remote cancel tests
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let srv = tokio::spawn(start_amqp_server(
        listener,
        Arc::clone(&broker),
        stop_rx.clone(),
    ));
    let shovel_mgr = ShovelManager::start(vec![], Arc::clone(&broker), stop_rx.clone());

    // 4a. Ignored shovel (empty src-queue) + invalid URI shovel (hits worker Err & stop during backoff)
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-empty".into(),
            value: json!({"src-uri": "local", "src-queue": ""}),
        })
        .unwrap();
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-bad-uri".into(),
            value: json!({"src-uri": "ftp://invalid", "src-queue": "q.shv.src", "dest-uri": "local"}),
        })
        .unwrap();

    // 4b. Dynamic shovel using JSON array src-uri -> dst1, then updated to dst2!
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-dyn".into(),
            value: json!({
                "src-uri": ["local"],
                "src-queue": "q.shv.src",
                "dest-uri": ["local"],
                "dest-queue": "q.shv.dst1"
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.shv.src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"to-dst1"),
            },
        )
        .await
        .unwrap();
    assert!(wait_for_queue_depth(&broker, "/", "q.shv.dst1", 1, Duration::from_secs(2)).await);

    // Update shv-dyn destination to q.shv.dst2 (triggers stop+restart in reconcile_shovels)
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-dyn".into(),
            value: json!({
                "src-uri": "local",
                "src-queue": "q.shv.src",
                "dest-uri": "local",
                "dest-queue": "q.shv.dst2"
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.shv.src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"to-dst2"),
            },
        )
        .await
        .unwrap();
    assert!(wait_for_queue_depth(&broker, "/", "q.shv.dst2", 1, Duration::from_secs(2)).await);

    // 4c. Delete source queue while local->local shovel is active -> ConsumerCancelled!
    broker
        .delete_queue(None, None, "/", "q.shv.src", false, false, true)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 4d. Local->remote shovel with source queue deleted -> ConsumerCancelled!
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-l2r-cancel".into(),
            value: json!({
                "src-uri": "local",
                "src-queue": "q.shv.src_cancel_remote",
                "dest-uri": format!("amqp://guest:guest@{addr}/"),
                "dest-queue": "q.shv.dst1"
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    broker
        .delete_queue(None, None, "/", "q.shv.src_cancel_remote", false, false, true)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 4e. Local->local AND Remote->local overflow rejection & Remote->local unroutable dest_queue
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-ov-local".into(),
            value: json!({
                "src-uri": "local",
                "src-queue": "q.shv.ov_src",
                "dest-uri": "local",
                "dest-queue": "q.shv.full"
            }),
        })
        .unwrap();
    broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.shv.ov_src".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"overflow-local"),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    // Message must still be un-acked / requeued in q.shv.ov_src!
    assert!(broker.get_queue_stats("/", "q.shv.ov_src").unwrap().messages >= 1);

    // Switch to Remote->Local targeting q.shv.full (hits remote->local overflow branch!)
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-ov-local".into(),
            value: json!({
                "src-uri": format!("amqp://guest:guest@{addr}/"),
                "src-queue": "q.shv.ov_src",
                "dest-uri": "local",
                "dest-queue": "q.shv.full"
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Switch to Remote->Local targeting nonexistent dest_queue (hits remote->local unroutable branch!)
    broker
        .put_parameter(RuntimeParameter {
            component: "shovel".into(),
            vhost: "/".into(),
            name: "shv-ov-local".into(),
            value: json!({
                "src-uri": format!("amqp://guest:guest@{addr}/"),
                "src-queue": "q.shv.ov_src",
                "dest-uri": "local",
                "dest-queue": "q.does.not.exist"
            }),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Clean up parameters to trigger reconcile removal paths
    for name in ["shv-empty", "shv-bad-uri", "shv-dyn", "shv-l2r-cancel", "shv-ov-local"] {
        broker.delete_parameter("shovel", "/", name).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    stop_tx.send_replace(true);
    shovel_mgr.join().await;
    srv.await.unwrap().unwrap();
}

// =========================================================================
// 5. Scripted Mock AMQP Peer driving AmqpClient error/control/framing paths
//    + Shovel effective_dest routing variants (zero src/ denominator impact)
// =========================================================================

async fn mock_peer_handshake(s: &mut TcpStream, zero_tune: bool, emit_extras: bool) {
    let mut hdr = [0u8; 8];
    s.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr, AMQP_PROTOCOL_HEADER);

    if emit_extras {
        write_frame(s, &RawFrame::heartbeat()).await.unwrap();
        write_frame(s, &RawFrame::header(0, Bytes::from_static(b"skip")))
            .await
            .unwrap();
        write_frame(s, &RawFrame::method(9, AmqpMethod::TxSelectOk.encode()))
            .await
            .unwrap();
        s.flush().await.unwrap();
        let echoed = read_frame(s, 131_072).await.unwrap();
        assert_eq!(echoed.frame_type, FRAME_HEARTBEAT);
    }

    write_frame(
        s,
        &RawFrame::method(
            0,
            AmqpMethod::ConnectionStart {
                version_major: 0,
                version_minor: 9,
                server_properties: FieldTable::new(),
                mechanisms: "PLAIN".into(),
                locales: "en_US".into(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    s.flush().await.unwrap();
    let _ = read_frame(s, 131_072).await.unwrap(); // StartOk

    let tune = if zero_tune {
        AmqpMethod::ConnectionTune {
            channel_max: 0,
            frame_max: 0,
            heartbeat: 0,
        }
    } else {
        AmqpMethod::ConnectionTune {
            channel_max: 2047,
            frame_max: 131_072,
            heartbeat: 30,
        }
    };
    write_frame(s, &RawFrame::method(0, tune.encode()))
        .await
        .unwrap();
    s.flush().await.unwrap();
    let _ = read_frame(s, 131_072).await.unwrap(); // TuneOk
    let _ = read_frame(s, 131_072).await.unwrap(); // Open

    write_frame(
        s,
        &RawFrame::method(
            0,
            AmqpMethod::ConnectionOpenOk {
                reserved_1: String::new(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    s.flush().await.unwrap();
    let _ = read_frame(s, 131_072).await.unwrap(); // ChannelOpen

    write_frame(
        s,
        &RawFrame::method(
            1,
            AmqpMethod::ChannelOpenOk {
                reserved_1: Vec::new(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    s.flush().await.unwrap();
}

async fn mock_peer_accept_qos_and_consume(s: &mut TcpStream) {
    let _ = read_frame(s, 131_072).await.unwrap(); // BasicQos
    write_frame(s, &RawFrame::method(1, AmqpMethod::BasicQosOk.encode()))
        .await
        .unwrap();
    s.flush().await.unwrap();
    let _ = read_frame(s, 131_072).await.unwrap(); // BasicConsume
    write_frame(
        s,
        &RawFrame::method(
            1,
            AmqpMethod::BasicConsumeOk {
                consumer_tag: "mock-ctag".into(),
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    s.flush().await.unwrap();
}

#[tokio::test]
async fn scripted_mock_amqp_peers_cover_client_errors_and_effective_dest_variants() {
    let dir = tempdir().unwrap();
    let broker = open_broker(dir.path(), 30);

    // Local queues & exchange for effective_dest variants and remote->local deliveries
    declare_simple_exchange(&broker, "/", "ex.ed", "direct");
    declare_simple_queue(&broker, "/", "q.ed.src1");
    declare_simple_queue(&broker, "/", "q.ed.dst_ex_rk");
    broker
        .bind_queue(None, None, "/", "q.ed.dst_ex_rk", "ex.ed", "rk.override", FieldTable::new())
        .unwrap();
    declare_simple_queue(&broker, "/", "q.ed.src2");
    declare_simple_queue(&broker, "/", "q.ed.rk_default");
    declare_simple_queue(&broker, "/", "q.ed.src3");
    declare_simple_queue(&broker, "/", "q.ed.rk_only");
    declare_simple_queue(&broker, "/", "q.mock.dst");
    declare_simple_queue(&broker, "/", "q.l2r.ret");
    declare_simple_queue(&broker, "/", "q.l2r.nack");
    declare_simple_exchange(&broker, "/", "ex.mock.fed", "topic");
    declare_simple_queue(&broker, "/", "q.mock.fed.dst");
    broker
        .bind_queue(None, None, "/", "q.mock.fed.dst", "ex.mock.fed", "#", FieldTable::new())
        .unwrap();

    // Pre-publish messages for local->remote BasicReturn / BasicNack tests & effective_dest tests
    for (q, rk, body) in [
        ("q.ed.src1", "orig", b"ed1".as_slice()),
        ("q.ed.src3", "orig", b"ed3".as_slice()),
        ("q.l2r.ret", "rk", b"ret-msg".as_slice()),
        ("q.l2r.nack", "rk", b"nack-msg".as_slice()),
    ] {
        broker
            .internal_link_publish(
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: q.into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::copy_from_slice(body),
                },
            )
            .await
            .unwrap();
        let _ = rk;
    }
    // Bind q.ed.src2 to amq.direct with routing_key = "q.ed.rk_default" so preserving orig_rk routes to q.ed.rk_default!
    broker
        .bind_queue(None, None, "/", "q.ed.src2", "amq.direct", "q.ed.rk_default", FieldTable::new())
        .unwrap();
    broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: "amq.direct".into(),
                routing_key: "q.ed.rk_default".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"ed2"),
            },
        )
        .await
        .unwrap();

    let mut shovels = vec![
        // effective_dest: dest_exchange + dest_routing_key override
        ShovelConfig {
            name: "ed-ex-rk".into(),
            vhost: "/".into(),
            src_uri: "local".into(),
            src_queue: "q.ed.src1".into(),
            dest_uri: "local".into(),
            dest_exchange: "ex.ed".into(),
            dest_routing_key: "rk.override".into(),
            dest_queue: String::new(),
        },
        // effective_dest: empty dest_exchange, empty dest_queue, empty dest_routing_key -> preserves orig_rk
        ShovelConfig {
            name: "ed-default-orig".into(),
            vhost: "/".into(),
            src_uri: "local".into(),
            src_queue: "q.ed.src2".into(),
            dest_uri: "local".into(),
            dest_exchange: String::new(),
            dest_routing_key: String::new(),
            dest_queue: String::new(),
        },
        // effective_dest: empty dest_exchange, empty dest_queue, explicit dest_routing_key
        ShovelConfig {
            name: "ed-default-rk".into(),
            vhost: "/".into(),
            src_uri: "local".into(),
            src_queue: "q.ed.src3".into(),
            dest_uri: "local".into(),
            dest_exchange: String::new(),
            dest_routing_key: "q.ed.rk_only".into(),
            dest_queue: String::new(),
        },
    ];
    let mut feds = Vec::new();
    let mut mock_tasks = tokio::task::JoinSet::new();

    // Helper: spawn 1-shot mock TCP server for a Remote->Local shovel scenario
    let r2l_scenarios = [
        "eof_start",
        "corrupt_start",
        "conn_close_handshake",
        "chan_close_handshake",
        "bad_start",
        "bad_tune",
        "bad_open_ok",
        "bad_ch_open_ok",
        "bad_qos",
        "bad_consume",
        "deliver_hb_zero_multi_eof",
        "event_basic_cancel",
        "event_chan_close",
        "event_conn_close",
        "event_non_header",
        "event_non_body",
        "event_oversized_body",
        "event_corrupt_frame",
    ];
    for scenario in r2l_scenarios {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        shovels.push(ShovelConfig {
            name: format!("mock-{scenario}"),
            vhost: "/".into(),
            src_uri: format!("amqp://guest:guest@{addr}/"),
            src_queue: "q.remote".into(),
            dest_uri: "local".into(),
            dest_exchange: String::new(),
            dest_routing_key: String::new(),
            dest_queue: "q.mock.dst".into(),
        });
        mock_tasks.spawn(async move {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            match scenario {
                "eof_start" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                }
                "corrupt_start" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = s.write_all(&[FRAME_METHOD, 0, 0, 0, 0, 0, 4, 0, 10, 0, 10, 0xFF]).await;
                }
                "conn_close_handshake" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionClose {
                                reply_code: 320,
                                reply_text: "bye".into(),
                                class_id: 0,
                                method_id: 0,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                }
                "chan_close_handshake" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            1,
                            AmqpMethod::ChannelClose {
                                reply_code: 404,
                                reply_text: "nope".into(),
                                class_id: 50,
                                method_id: 10,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                }
                "bad_start" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = write_frame(&mut s, &RawFrame::method(0, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = s.flush().await;
                }
                "bad_tune" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionStart {
                                version_major: 0,
                                version_minor: 9,
                                server_properties: FieldTable::new(),
                                mechanisms: "PLAIN".into(),
                                locales: "en_US".into(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(&mut s, &RawFrame::method(0, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = s.flush().await;
                }
                "bad_open_ok" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionStart {
                                version_major: 0,
                                version_minor: 9,
                                server_properties: FieldTable::new(),
                                mechanisms: "PLAIN".into(),
                                locales: "en_US".into(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionTune {
                                channel_max: 0,
                                frame_max: 0,
                                heartbeat: 0,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(&mut s, &RawFrame::method(0, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = s.flush().await;
                }
                "bad_ch_open_ok" => {
                    let mut h = [0u8; 8];
                    let _ = s.read_exact(&mut h).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionStart {
                                version_major: 0,
                                version_minor: 9,
                                server_properties: FieldTable::new(),
                                mechanisms: "PLAIN".into(),
                                locales: "en_US".into(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionTune {
                                channel_max: 16,
                                frame_max: 65_536,
                                heartbeat: 10,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionOpenOk {
                                reserved_1: String::new(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = s.flush().await;
                }
                "bad_qos" => {
                    mock_peer_handshake(&mut s, true, true).await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = s.flush().await;
                }
                "bad_consume" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::BasicQosOk.encode())).await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = s.flush().await;
                }
                "deliver_hb_zero_multi_eof" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    mock_peer_accept_qos_and_consume(&mut s).await;
                    // Ignored header + ignored unknown method + heartbeat + zero-body + 2-chunk body + EOF
                    let _ = write_frame(&mut s, &RawFrame::header(1, Bytes::from_static(b"ign"))).await;
                    let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                    let _ = write_frame(&mut s, &RawFrame::heartbeat()).await;
                    // Zero-body delivery
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            1,
                            AmqpMethod::BasicDeliver {
                                consumer_tag: "mock-ctag".into(),
                                delivery_tag: 1,
                                redelivered: false,
                                exchange: String::new(),
                                routing_key: "rk".into(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let h0 = encode_content_header(&ContentHeader {
                        class_id: BASIC_CLASS_ID,
                        weight: 0,
                        body_size: 0,
                        properties: BasicProperties::default(),
                    });
                    let _ = write_frame(&mut s, &RawFrame::header(1, h0)).await;
                    // Multi-frame body delivery (2 chunks)
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            1,
                            AmqpMethod::BasicDeliver {
                                consumer_tag: "mock-ctag".into(),
                                delivery_tag: 2,
                                redelivered: true,
                                exchange: String::new(),
                                routing_key: "rk".into(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let h6 = encode_content_header(&ContentHeader {
                        class_id: BASIC_CLASS_ID,
                        weight: 0,
                        body_size: 6,
                        properties: BasicProperties::default(),
                    });
                    let _ = write_frame(&mut s, &RawFrame::header(1, h6)).await;
                    let _ = write_frame(&mut s, &RawFrame::body(1, Bytes::from_static(b"abc"))).await;
                    let _ = write_frame(&mut s, &RawFrame::body(1, Bytes::from_static(b"def"))).await;
                    let _ = s.flush().await;
                    // Read heartbeat echo + 2 acks before closing cleanly (triggers EOF)
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = read_frame(&mut s, 131_072).await;
                    let _ = read_frame(&mut s, 131_072).await;
                }
                "event_basic_cancel" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    mock_peer_accept_qos_and_consume(&mut s).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            1,
                            AmqpMethod::BasicCancel {
                                consumer_tag: "mock-ctag".into(),
                                nowait: true,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await; // ChannelCloseOk
                }
                "event_chan_close" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    mock_peer_accept_qos_and_consume(&mut s).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            1,
                            AmqpMethod::ChannelClose {
                                reply_code: 404,
                                reply_text: "deleted".into(),
                                class_id: 0,
                                method_id: 0,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                }
                "event_conn_close" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    mock_peer_accept_qos_and_consume(&mut s).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            0,
                            AmqpMethod::ConnectionClose {
                                reply_code: 320,
                                reply_text: "closing".into(),
                                class_id: 0,
                                method_id: 0,
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    let _ = s.flush().await;
                    let _ = read_frame(&mut s, 131_072).await;
                }
                "event_non_header" | "event_non_body" | "event_oversized_body" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    mock_peer_accept_qos_and_consume(&mut s).await;
                    let _ = write_frame(
                        &mut s,
                        &RawFrame::method(
                            1,
                            AmqpMethod::BasicDeliver {
                                consumer_tag: "mock-ctag".into(),
                                delivery_tag: 1,
                                redelivered: false,
                                exchange: String::new(),
                                routing_key: "rk".into(),
                            }
                            .encode(),
                        ),
                    )
                    .await;
                    if scenario == "event_non_header" {
                        let _ = write_frame(&mut s, &RawFrame::body(1, Bytes::from_static(b"x"))).await;
                    } else {
                        let h2 = encode_content_header(&ContentHeader {
                            class_id: BASIC_CLASS_ID,
                            weight: 0,
                            body_size: 2,
                            properties: BasicProperties::default(),
                        });
                        let _ = write_frame(&mut s, &RawFrame::header(1, h2)).await;
                        if scenario == "event_non_body" {
                            let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                        } else {
                            let _ = write_frame(&mut s, &RawFrame::body(1, Bytes::from_static(b"12345"))).await;
                        }
                    }
                    let _ = s.flush().await;
                }
                "event_corrupt_frame" => {
                    mock_peer_handshake(&mut s, false, false).await;
                    mock_peer_accept_qos_and_consume(&mut s).await;
                    let _ = s.write_all(&[FRAME_BODY, 0, 1, 0, 0, 0, 1, b'x', 0xFF]).await;
                }
                _ => unreachable!(),
            }
        });
    }

    // Local->Remote mock peers: bad confirm_select, BasicReturn+BasicAck, BasicNack
    for (name, src_q, mode) in [
        ("mock-l2r-bad-confirm", "q.l2r.ret", "bad_confirm"),
        ("mock-l2r-return", "q.l2r.ret", "return"),
        ("mock-l2r-nack", "q.l2r.nack", "nack"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        shovels.push(ShovelConfig {
            name: name.into(),
            vhost: "/".into(),
            src_uri: "local".into(),
            src_queue: src_q.into(),
            dest_uri: format!("amqp://guest:guest@{addr}/"),
            dest_exchange: String::new(),
            dest_routing_key: String::new(),
            dest_queue: "q.remote.dst".into(),
        });
        mock_tasks.spawn(async move {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            mock_peer_handshake(&mut s, false, false).await;
            let _ = read_frame(&mut s, 131_072).await; // ConfirmSelect
            if mode == "bad_confirm" {
                let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                let _ = s.flush().await;
                return;
            }
            let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::ConfirmSelectOk.encode())).await;
            let _ = s.flush().await;
            // Read BasicPublish + Header + Body
            for _ in 0..3 {
                let _ = read_frame(&mut s, 131_072).await;
            }
            if mode == "return" {
                let _ = write_frame(
                    &mut s,
                    &RawFrame::method(1, AmqpMethod::ChannelFlowOk { active: true }.encode()),
                )
                .await;
                let _ = write_frame(
                    &mut s,
                    &RawFrame::method(
                        1,
                        AmqpMethod::BasicReturn {
                            reply_code: 312,
                            reply_text: "NO_ROUTE".into(),
                            exchange: String::new(),
                            routing_key: "q.remote.dst".into(),
                        }
                        .encode(),
                    ),
                )
                .await;
                let _ = write_frame(
                    &mut s,
                    &RawFrame::method(
                        1,
                        AmqpMethod::BasicAck {
                            delivery_tag: 1,
                            multiple: false,
                        }
                        .encode(),
                    ),
                )
                .await;
            } else {
                let _ = write_frame(
                    &mut s,
                    &RawFrame::method(
                        1,
                        AmqpMethod::BasicNack {
                            delivery_tag: 1,
                            multiple: false,
                            requeue: false,
                        }
                        .encode(),
                    ),
                )
                .await;
            }
            let _ = s.flush().await;
        });
    }

    // Remote Federation mock peers: bad declare_queue, bad bind_queue, heartbeat + empty src_exchange + EOF
    for (name, mode) in [
        ("mock-fed-bad-decl", "bad_decl"),
        ("mock-fed-bad-bind", "bad_bind"),
        ("mock-fed-hb-empty-ex", "hb_empty_ex"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        feds.push(FederationUpstreamConfig {
            name: name.into(),
            vhost: "/".into(),
            uri: format!("amqp://guest:guest@{addr}/"),
            exchange: "ex.mock.fed".into(),
            queue: String::new(),
            max_hops: 2,
        });
        mock_tasks.spawn(async move {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            mock_peer_handshake(&mut s, false, false).await;
            let _ = read_frame(&mut s, 131_072).await; // BasicQos
            let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::BasicQosOk.encode())).await;
            let _ = s.flush().await;
            let _ = read_frame(&mut s, 131_072).await; // QueueDeclare
            if mode == "bad_decl" {
                let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                let _ = s.flush().await;
                return;
            }
            let _ = write_frame(
                &mut s,
                &RawFrame::method(
                    1,
                    AmqpMethod::QueueDeclareOk {
                        queue: "fed.tmp".into(),
                        message_count: 0,
                        consumer_count: 0,
                    }
                    .encode(),
                ),
            )
            .await;
            let _ = s.flush().await;
            let _ = read_frame(&mut s, 131_072).await; // QueueBind("#")
            if mode == "bad_bind" {
                let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::TxSelectOk.encode())).await;
                let _ = s.flush().await;
                return;
            }
            let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::QueueBindOk.encode())).await;
            let _ = s.flush().await;
            let _ = read_frame(&mut s, 131_072).await; // BasicConsume
            let _ = write_frame(
                &mut s,
                &RawFrame::method(
                    1,
                    AmqpMethod::BasicConsumeOk {
                        consumer_tag: "fed-c".into(),
                    }
                    .encode(),
                ),
            )
            .await;
            // Send heartbeat, then delivery with empty src_exchange, then close for EOF
            let _ = write_frame(&mut s, &RawFrame::heartbeat()).await;
            let _ = write_frame(
                &mut s,
                &RawFrame::method(
                    1,
                    AmqpMethod::BasicDeliver {
                        consumer_tag: "fed-c".into(),
                        delivery_tag: 1,
                        redelivered: false,
                        exchange: String::new(),
                        routing_key: "rk.mock".into(),
                    }
                    .encode(),
                ),
            )
            .await;
            let h = encode_content_header(&ContentHeader {
                class_id: BASIC_CLASS_ID,
                weight: 0,
                body_size: 2,
                properties: BasicProperties::default(),
            });
            let _ = write_frame(&mut s, &RawFrame::header(1, h)).await;
            let _ = write_frame(&mut s, &RawFrame::body(1, Bytes::from_static(b"ok"))).await;
            let _ = s.flush().await;
            // Wait for heartbeat echo + ack, then close socket (EOF -> line 1681)
            let _ = read_frame(&mut s, 131_072).await;
            let _ = read_frame(&mut s, 131_072).await;
        });
    }

    // Remote->Remote mock shovel exercising Heartbeat (Continue) + EOF exit
    {
        let src_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let src_addr = src_l.local_addr().unwrap();
        let dst_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dst_addr = dst_l.local_addr().unwrap();
        shovels.push(ShovelConfig {
            name: "mock-r2r-hb-eof".into(),
            vhost: "/".into(),
            src_uri: format!("amqp://guest:guest@{src_addr}/"),
            src_queue: "q.src".into(),
            dest_uri: format!("amqp://guest:guest@{dst_addr}/"),
            dest_exchange: String::new(),
            dest_routing_key: String::new(),
            dest_queue: "q.dst".into(),
        });
        mock_tasks.spawn(async move {
            let Ok((mut s, _)) = src_l.accept().await else {
                return;
            };
            mock_peer_handshake(&mut s, false, false).await;
            mock_peer_accept_qos_and_consume(&mut s).await;
            let _ = write_frame(&mut s, &RawFrame::heartbeat()).await;
            let _ = s.flush().await;
            let _ = read_frame(&mut s, 131_072).await; // Heartbeat echo, then EOF!
        });
        mock_tasks.spawn(async move {
            let Ok((mut s, _)) = dst_l.accept().await else {
                return;
            };
            mock_peer_handshake(&mut s, false, false).await;
            let _ = read_frame(&mut s, 131_072).await; // ConfirmSelect
            let _ = write_frame(&mut s, &RawFrame::method(1, AmqpMethod::ConfirmSelectOk.encode())).await;
            let _ = s.flush().await;
            // Wait until client disconnects when src hits EOF
            let _ = read_frame(&mut s, 131_072).await;
        });
    }

    let (stop_tx, stop_rx) = watch::channel(false);
    let shovel_mgr = ShovelManager::start(shovels, Arc::clone(&broker), stop_rx.clone());
    let fed_mgr = FederationManager::start(feds, Arc::clone(&broker), stop_rx);

    // Wait for all 24 one-shot mock peers to complete their scripts
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(res) = mock_tasks.join_next().await {
            res.unwrap();
        }
    })
    .await
    .expect("timed out waiting for mock AMQP peers");

    // Verify effective_dest deliveries & mock deliveries arrived cleanly
    assert!(wait_for_queue_depth(&broker, "/", "q.ed.dst_ex_rk", 1, Duration::from_secs(2)).await);
    assert!(wait_for_queue_depth(&broker, "/", "q.ed.rk_default", 1, Duration::from_secs(2)).await);
    assert!(wait_for_queue_depth(&broker, "/", "q.ed.rk_only", 1, Duration::from_secs(2)).await);
    assert!(wait_for_queue_depth(&broker, "/", "q.mock.dst", 2, Duration::from_secs(2)).await);
    assert!(wait_for_queue_depth(&broker, "/", "q.mock.fed.dst", 1, Duration::from_secs(2)).await);

    stop_tx.send_replace(true);
    shovel_mgr.join().await;
    fed_mgr.join().await;
}

#[tokio::test]
async fn federation_safety_ipv6_uri_unroutable_queue_headers_args_unbind_and_basic_cancel() {
    use rustmq_proto_amqp::shovel_federation::parse_amqp_uri;

    // 1. IPv6 URI with trailing garbage after ']' must be rejected.
    assert!(
        parse_amqp_uri("amqp://[::1]garbage/").is_err(),
        "IPv6 URI with trailing garbage must fail to parse"
    );

    let dir_up = tempdir().unwrap();
    let dir_dn = tempdir().unwrap();
    let up_broker = open_broker(dir_up.path(), 1);
    let dn_broker = open_broker(dir_dn.path(), 2);

    // Start AMQP server on upstream broker.
    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let (up_shut_tx, up_shut_rx) = watch::channel(false);
    let up_srv = tokio::spawn(rustmq_proto_amqp::start_amqp_server(
        up_listener,
        Arc::clone(&up_broker),
        up_shut_rx,
    ));

    // 2. Queue Federation MUST NOT silently ACK/drop messages when downstream queue does not exist yet.
    up_broker
        .declare_queue(None, None, "/", "q.fed.safe", QueueDeclareOptions::default())
        .unwrap();
    up_broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "q.fed.safe".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"must-not-lose"),
            },
        )
        .await
        .unwrap();

    // 3. Exchange Federation on a `headers` exchange must forward binding arguments AND sync unbinds.
    up_broker
        .declare_exchange(
            None,
            "/",
            "ex.fed.hdr",
            ExchangeDeclareOptions {
                exchange_type: "headers".into(),
                ..Default::default()
            },
        )
        .unwrap();
    dn_broker
        .declare_exchange(
            None,
            "/",
            "ex.fed.hdr",
            ExchangeDeclareOptions {
                exchange_type: "headers".into(),
                ..Default::default()
            },
        )
        .unwrap();
    dn_broker
        .declare_queue(None, None, "/", "q.dn.hdr", QueueDeclareOptions::default())
        .unwrap();
    let mut bind_args = FieldTable::new();
    bind_args.insert("x-match".into(), FieldValue::LongString("all".into()));
    bind_args.insert("region".into(), FieldValue::LongString("cn".into()));
    dn_broker
        .bind_queue(
            None,
            None,
            "/",
            "q.dn.hdr",
            "ex.fed.hdr",
            "",
            bind_args.clone(),
        )
        .unwrap();

    // 4. Mock peer sending Basic.Cancel must NOT receive bogus Channel.CloseOk back.
    let mock_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_l.local_addr().unwrap();
    let mock_cancel_task = tokio::spawn(async move {
        let (mut s, _) = mock_l.accept().await.unwrap();
        mock_peer_handshake(&mut s, false, false).await;
        mock_peer_accept_qos_and_consume(&mut s).await;
        write_frame(
            &mut s,
            &RawFrame::method(
                1,
                AmqpMethod::BasicCancel {
                    consumer_tag: "ct-mock".into(),
                    nowait: true,
                }
                .encode(),
            ),
        )
        .await
        .unwrap();
        s.flush().await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut s, 131_072))
            .await
            .expect("client should close after Basic.Cancel");
        assert!(
            matches!(next, Err(rustmq_proto_amqp::frame::FrameReadError::Eof)),
            "client must NOT send Channel.CloseOk in response to Basic.Cancel(nowait=true), got {next:?}"
        );
    });

    let (stop_tx, stop_rx) = watch::channel(false);
    let fed_mgr = FederationManager::start(
        vec![
            FederationUpstreamConfig {
                name: "fed-q-safe".into(),
                vhost: "/".into(),
                uri: format!("amqp://guest:guest@{up_addr}/"),
                exchange: String::new(),
                queue: "q.fed.safe".into(),
                max_hops: 1,
            },
            FederationUpstreamConfig {
                name: "fed-ex-hdr".into(),
                vhost: "/".into(),
                uri: format!("amqp://guest:guest@{up_addr}/"),
                exchange: "ex.fed.hdr".into(),
                queue: String::new(),
                max_hops: 1,
            },
        ],
        Arc::clone(&dn_broker),
        stop_rx.clone(),
    );
    let shovel_mgr = ShovelManager::start(
        vec![ShovelConfig {
            name: "shovel-cancel-check".into(),
            vhost: "/".into(),
            src_uri: format!("amqp://guest:guest@{mock_addr}/"),
            src_queue: "q.src".into(),
            dest_uri: "local".into(),
            dest_exchange: String::new(),
            dest_routing_key: String::new(),
            dest_queue: "q.dn.hdr".into(),
        }],
        Arc::clone(&dn_broker),
        stop_rx,
    );

    mock_cancel_task.await.unwrap();

    // Let queue federation attempt delivery while local q.fed.safe is still missing.
    tokio::time::sleep(Duration::from_millis(250)).await;
    // Now declare local q.fed.safe: the message MUST still exist upstream and now arrive downstream!
    dn_broker
        .declare_queue(None, None, "/", "q.fed.safe", QueueDeclareOptions::default())
        .unwrap();
    assert!(
        wait_for_queue_depth(&dn_broker, "/", "q.fed.safe", 1, Duration::from_secs(3)).await,
        "queue federation must not lose unroutable message when local queue is initially missing"
    );

    // Wait for headers exchange federation link to establish and forward binding args.
    let mut matching_hdrs = FieldTable::new();
    matching_hdrs.insert("region".into(), FieldValue::LongString("cn".into()));
    let matching_props = BasicProperties {
        headers: Some(matching_hdrs),
        ..Default::default()
    };

    // Give sync tick a moment then publish on upstream headers exchange.
    tokio::time::sleep(Duration::from_millis(200)).await;
    up_broker
        .internal_link_publish(
            "/",
            PublishRequest {
                exchange: "ex.fed.hdr".into(),
                routing_key: String::new(),
                mandatory: false,
                immediate: false,
                properties: matching_props.clone(),
                body: Bytes::from_static(b"hdr-match"),
            },
        )
        .await
        .unwrap();
    assert!(
        wait_for_queue_depth(&dn_broker, "/", "q.dn.hdr", 1, Duration::from_secs(3)).await,
        "headers exchange federation must forward binding arguments to upstream"
    );

    // Now unbind local queue and verify upstream federation queue unbinds the headers binding!
    dn_broker
        .unbind_queue(None, None, "/", "q.dn.hdr", "ex.fed.hdr", "", &bind_args)
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let up_bindings = up_broker.list_exchange_source_bindings("/", "ex.fed.hdr");
        let has_hdr_binding = up_bindings
            .iter()
            .any(|b| b.arguments.get("region") == Some(&FieldValue::LongString("cn".into())));
        if !has_hdr_binding {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "upstream headers binding was never unbound after local unbind: {up_bindings:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    stop_tx.send_replace(true);
    shovel_mgr.join().await;
    fed_mgr.join().await;
    up_shut_tx.send_replace(true);
    let _ = up_srv.await;
}
