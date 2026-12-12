use std::net::SocketAddr;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{ConnectionRegistration, ConsumeOptions, FieldTable, RabbitMqBroker};
use rustmq_proto_amqp::start_management_server;
use rustmq_storage::StorageHub;
use serde_json::{Value as JsonValue, json};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

async fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<(&str, &str)>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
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

#[tokio::test]
async fn management_http_api_end_to_end() {
    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let srv_handle = tokio::spawn(async move {
        start_management_server(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    let auth = Some(("guest", "guest"));

    // 1. Basic Auth enforcement: missing & wrong credentials => 401.
    let (st, _) = http_request(addr, "GET", "/api/overview", None, None).await;
    assert_eq!(st, 401);
    let (st, _) = http_request(addr, "GET", "/api/overview", Some(("guest", "wrong")), None).await;
    assert_eq!(st, 401);

    // 2. Overview, whoami, cluster-name, nodes, extensions.
    let (st, body) = http_request(addr, "GET", "/api/overview", auth, None).await;
    assert_eq!(st, 200);
    let ov: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(ov["product_name"], "RabbitMQ");
    assert!(ov["object_totals"]["exchanges"].as_u64().unwrap() >= 6);

    let (st, body) = http_request(addr, "GET", "/api/whoami", auth, None).await;
    assert_eq!(st, 200);
    let who: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(who["name"], "guest");

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/cluster-name",
        auth,
        Some(r#"{"name":"rustmq-prod"}"#),
    )
    .await;
    assert_eq!(st, 204);
    let (st, body) = http_request(addr, "GET", "/api/cluster-name", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["name"], "rustmq-prod");

    let (st, body) = http_request(addr, "GET", "/api/nodes", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, body) = http_request(addr, "GET", "/api/extensions", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(body.trim(), "[]");

    // 3. VHosts CRUD including %2F URL-decoding for default "/" vhost!
    let (st, body) = http_request(addr, "GET", "/api/vhosts/%2F", auth, None).await;
    assert_eq!(st, 200, "body: {body}");
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["name"], "/");

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/vhosts/staging",
        auth,
        Some(r#"{"description":"staging env"}"#),
    )
    .await;
    assert_eq!(st, 201);
    let (st, body) = http_request(addr, "GET", "/api/vhosts", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 2);

    // 4. Users, Permissions, Policies CRUD.
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/users/devops",
        auth,
        Some(r#"{"password":"pw123","tags":"administrator,monitoring"}"#),
    )
    .await;
    assert_eq!(st, 201);
    let (st, body) = http_request(addr, "GET", "/api/users/devops", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["name"], "devops");

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/permissions/%2F/devops",
        auth,
        Some(r#"{"configure":".*","write":".*","read":".*"}"#),
    )
    .await;
    assert_eq!(st, 201);

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/policies/%2F/ttl-pol",
        auth,
        Some(r#"{"pattern":"^jobs\\.","apply-to":"queues","priority":5,"definition":{"max-length":500}}"#),
    )
    .await;
    assert_eq!(st, 201);
    let (st, body) = http_request(addr, "GET", "/api/policies/%2F/ttl-pol", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["priority"], 5);

    // 5. Exchanges, Queues, Bindings (Q + E2E), Publish, Get, Purge.
    let devops_auth = Some(("devops", "pw123"));
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/exchanges/%2F/orders",
        devops_auth,
        Some(r#"{"type":"direct","durable":true}"#),
    )
    .await;
    assert_eq!(st, 201);

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/exchanges/%2F/orders.dest",
        devops_auth,
        Some(r#"{"type":"fanout","durable":true}"#),
    )
    .await;
    assert_eq!(st, 201);

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/queues/%2F/orders.q",
        devops_auth,
        Some(r#"{"durable":true}"#),
    )
    .await;
    assert_eq!(st, 201);

    // E2E binding: orders -> orders.dest, and Q binding: orders.dest -> orders.q.
    let (st, _) = http_request(
        addr,
        "POST",
        "/api/bindings/%2F/e/orders/e/orders.dest",
        devops_auth,
        Some(r#"{"routing_key":"created"}"#),
    )
    .await;
    assert_eq!(st, 201);
    let (st, _) = http_request(
        addr,
        "POST",
        "/api/bindings/%2F/e/orders.dest/q/orders.q",
        devops_auth,
        Some(r#"{"routing_key":""}"#),
    )
    .await;
    assert_eq!(st, 201);

    // Publish via HTTP Management API!
    let pub_body = json!({
        "properties": {"delivery_mode": 2, "content_type": "text/plain"},
        "routing_key": "created",
        "payload": "hello-http-rmq",
        "payload_encoding": "string"
    })
    .to_string();
    let (st, body) = http_request(
        addr,
        "POST",
        "/api/exchanges/%2F/orders/publish",
        devops_auth,
        Some(&pub_body),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["routed"], true);

    // Peek via POST /api/queues/%2F/orders.q/get with ack_requeue_true, then consume with ack_requeue_false.
    let (st, body) = http_request(
        addr,
        "POST",
        "/api/queues/%2F/orders.q/get",
        devops_auth,
        Some(r#"{"count":5,"ackmode":"ack_requeue_true","encoding":"auto"}"#),
    )
    .await;
    assert_eq!(st, 200);
    let msgs: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(msgs.as_array().unwrap().len(), 1);
    assert_eq!(msgs[0]["payload"], "hello-http-rmq");

    // Purge queue contents.
    let (st, _) = http_request(
        addr,
        "DELETE",
        "/api/queues/%2F/orders.q/contents",
        devops_auth,
        None,
    )
    .await;
    assert_eq!(st, 204);
    let (st, body) = http_request(addr, "GET", "/api/queues/%2F/orders.q", devops_auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["messages_ready"], 0);

    // Verify bindings list endpoints.
    let (st, body) = http_request(
        addr,
        "GET",
        "/api/exchanges/%2F/orders/bindings/source",
        auth,
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, body) = http_request(
        addr,
        "GET",
        "/api/queues/%2F/orders.q/bindings",
        auth,
        None,
    )
    .await;
    assert_eq!(st, 200);
    // Implicit default "" binding + orders.dest binding = 2.
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 2);

    // 6. Live connections / channels / consumers reporting.
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 44444,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (tx, _rx) = mpsc::unbounded_channel();
    broker.open_channel(conn_id, 1, tx).unwrap();
    broker
        .basic_consume(
            conn_id,
            1,
            ConsumeOptions {
                queue: "orders.q".into(),
                consumer_tag: "mgmt-ct".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let (st, body) = http_request(addr, "GET", "/api/connections", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, body) = http_request(addr, "GET", "/api/channels", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, body) = http_request(addr, "GET", "/api/consumers", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()[0]["consumer_tag"], "mgmt-ct");

    // 7. Aliveness test + Health alarms checks (200 ok, 503 when blocked).
    let (st, body) = http_request(addr, "GET", "/api/aliveness-test/%2F", auth, None).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap()["status"], "ok");

    let (st, _) = http_request(addr, "GET", "/api/health/checks/alarms", auth, None).await;
    assert_eq!(st, 200);

    broker.set_blocked(true, "disk_free_alarm");
    let (st, _) = http_request(addr, "GET", "/api/health/checks/local-alarms", auth, None).await;
    assert_eq!(st, 503);
    broker.set_blocked(false, "");

    // Clean deletes.
    let (st, _) = http_request(addr, "DELETE", "/api/policies/%2F/ttl-pol", auth, None).await;
    assert_eq!(st, 204);
    let (st, _) = http_request(addr, "DELETE", "/api/permissions/%2F/devops", auth, None).await;
    assert_eq!(st, 204);
    let (st, _) = http_request(addr, "DELETE", "/api/users/devops", auth, None).await;
    assert_eq!(st, 204);
    let (st, _) = http_request(addr, "DELETE", "/api/vhosts/staging", auth, None).await;
    assert_eq!(st, 204);

    let _ = shutdown_tx.send(true);
    let _ = srv_handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
