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

#[tokio::test]
async fn management_api_enforces_tags_vhost_isolation_and_delete_query_flags() {
    use rustmq_core_rmq::{PermissionMeta, PublishRequest, QueueDeclareOptions, VHostMeta};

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

    // Setup two vhosts and two restricted users:
    // - "plain": no management tags at all
    // - "tenant_mgr": management tag, only permitted on "tenant_a"
    broker
        .put_vhost(VHostMeta {
            name: "tenant_a".into(),
            description: String::new(),
            tags: Vec::new(),
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();
    broker
        .put_user("plain", Some("pw"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "plain".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();
    broker
        .put_user("tenant_mgr", Some("pw"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "tenant_mgr".into(),
            vhost: "tenant_a".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    // Seed a queue in "/" (with 1 message) and a queue in "tenant_a".
    broker
        .declare_queue(None, None, "/", "root-secret", QueueDeclareOptions::default())
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "root-secret".into(),
                mandatory: false,
                immediate: false,
                properties: Default::default(),
                body: bytes::Bytes::from_static(b"msg"),
            },
        )
        .await
        .unwrap();
    broker
        .declare_queue(
            None,
            None,
            "tenant_a",
            "tenant-q",
            QueueDeclareOptions::default(),
        )
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let srv_handle = tokio::spawn(async move {
        start_management_server(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    // 1) User without any management tag is denied across Management API.
    let plain_auth = Some(("plain", "pw"));
    let (st, _) = http_request(addr, "GET", "/api/overview", plain_auth, None).await;
    assert_eq!(st, 403, "non-management user must be forbidden on /api/overview");
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/users/pwned",
        plain_auth,
        Some(r#"{"password":"x","tags":"administrator"}"#),
    )
    .await;
    assert_eq!(st, 403, "non-management user must not create admin users");

    // 2) Management-only user cannot escalate privileges or read global admin endpoints.
    let mgr_auth = Some(("tenant_mgr", "pw"));
    let (st, _) = http_request(addr, "GET", "/api/whoami", mgr_auth, None).await;
    assert_eq!(st, 200);
    for (method, path, body) in [
        ("GET", "/api/users", None),
        (
            "PUT",
            "/api/users/evil",
            Some(r#"{"password":"x","tags":"administrator"}"#),
        ),
        (
            "PUT",
            "/api/permissions/%2F/tenant_mgr",
            Some(r#"{"configure":".*","write":".*","read":".*"}"#),
        ),
        ("PUT", "/api/vhosts/evil-vh", Some("{}")),
        ("GET", "/api/definitions", None),
        ("POST", "/api/definitions", Some("{}")),
        ("GET", "/api/parameters", None),
        (
            "PUT",
            "/api/parameters/shovel/tenant_a/s1",
            Some(r#"{"value":{"src-uri":"amqp://local","src-queue":"q","dest-uri":"amqp://local","dest-queue":"q"}}"#),
        ),
        (
            "PUT",
            "/api/policies/tenant_a/p1",
            Some(r#"{"pattern":".*","definition":{}}"#),
        ),
        ("PUT", "/api/cluster-name", Some(r#"{"name":"hijacked"}"#)),
    ] {
        let (st, resp) = http_request(addr, method, path, mgr_auth, body).await;
        assert_eq!(
            st, 403,
            "management-only user must be forbidden on {method} {path}, got {st}: {resp}"
        );
    }

    // 3) VHost isolation: tenant_mgr cannot read "/" queues, and GET /api/queues only returns tenant_a.
    let (st, _) = http_request(addr, "GET", "/api/queues/%2F", mgr_auth, None).await;
    assert_eq!(st, 403);
    let (st, _) = http_request(addr, "GET", "/api/queues/%2F/root-secret", mgr_auth, None).await;
    assert_eq!(st, 403);
    let (st, body) = http_request(addr, "GET", "/api/queues", mgr_auth, None).await;
    assert_eq!(st, 200);
    let qs: JsonValue = serde_json::from_str(&body).unwrap();
    let arr = qs.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "tenant-q");

    // 4) DELETE /api/queues/{vhost}/{name}?if-empty=true refuses non-empty queue.
    let admin_auth = Some(("guest", "guest"));
    let (st, _) = http_request(
        addr,
        "DELETE",
        "/api/queues/%2F/root-secret?if-empty=true",
        admin_auth,
        None,
    )
    .await;
    assert_eq!(st, 400, "if-empty=true must refuse deleting non-empty queue");
    assert!(broker.get_queue_stats("/", "root-secret").is_some());

    let _ = shutdown_tx.send(true);
    let _ = srv_handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn management_https_slow_handshake_does_not_block_concurrent_clients() {
    use std::fs;
    use std::time::Duration;
    use rcgen::generate_simple_self_signed;
    use rustmq_common::tls::{
        TlsClientOptions, TlsServerOptions, build_tls_acceptor, build_tls_connector,
        server_name_from_host,
    };
    use rustmq_proto_amqp::start_management_tls_server;

    let dir = tempdir().unwrap();
    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path,
        client_ca_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();
    let connector = build_tls_connector(&TlsClientOptions {
        ca_cert_path: Some(cert_path),
        client_cert_path: None,
        client_key_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();

    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().join("data");
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let srv_handle = tokio::spawn(async move {
        start_management_tls_server(listener, acceptor, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    // Open a slowloris TCP socket that NEVER sends TLS ClientHello.
    let _stalled = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // A legitimate HTTPS client must succeed immediately (< 2s) despite the stalled socket.
    let resp = tokio::time::timeout(Duration::from_secs(2), async {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = connector
            .connect(server_name_from_host("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let token = BASE64.encode("guest:guest");
        let req = format!(
            "GET /api/whoami HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nConnection: close\r\n\r\n"
        );
        tls.write_all(req.as_bytes()).await.unwrap();
        tls.flush().await.unwrap();
        let mut out = String::new();
        tls.read_to_string(&mut out).await.unwrap();
        out
    })
    .await
    .expect("legitimate HTTPS client was head-of-line blocked by stalled TLS handshake");
    assert!(resp.starts_with("HTTP/1.1 200"));

    let _ = shutdown_tx.send(true);
    let _ = srv_handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn monitoring_plus_policymaker_cannot_access_other_vhost_policies_or_parameters() {
    use rustmq_core_rmq::{PermissionMeta, VHostMeta};

    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().join("data");
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    for vh in ["team-a", "team-b"] {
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
    broker
        .put_user(
            "mp_user",
            Some("mp_pw"),
            None,
            vec!["monitoring".into(), "policymaker".into()],
        )
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "mp_user".into(),
            vhost: "team-a".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let srv_handle = tokio::spawn(async move {
        start_management_server(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    // Admin seeds a secret shovel parameter in team-b.
    let shovel_body = json!({
        "value": {
            "src-uri": "amqp://secret:pass@127.0.0.1:5672/team-b",
            "src-queue": "q1",
            "dest-uri": "amqp://local/team-b",
            "dest-queue": "q2"
        }
    })
    .to_string();
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/parameters/shovel/team-b/secret-shovel",
        Some(("guest", "guest")),
        Some(&shovel_body),
    )
    .await;
    assert_eq!(st, 201);

    let mp = Some(("mp_user", "mp_pw"));

    // monitoring+policymaker MUST NOT read team-b parameters via list or get.
    let (st, all_params) = http_request(addr, "GET", "/api/parameters", mp, None).await;
    assert_eq!(st, 200);
    let all_json: serde_json::Value = serde_json::from_str(&all_params).unwrap();
    assert_eq!(all_json.as_array().unwrap().len(), 0);

    let (st, comp_params) = http_request(addr, "GET", "/api/parameters/shovel", mp, None).await;
    assert_eq!(st, 200);
    let comp_json: serde_json::Value = serde_json::from_str(&comp_params).unwrap();
    assert_eq!(comp_json.as_array().unwrap().len(), 0);

    let (st, _) = http_request(
        addr,
        "GET",
        "/api/parameters/shovel/team-b/secret-shovel",
        mp,
        None,
    )
    .await;
    assert_eq!(st, 403);

    // monitoring+policymaker MUST NOT write or delete policies or parameters in team-b.
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/policies/team-b/evil-pol",
        mp,
        Some(r#"{"pattern":".*","definition":{"max-length":1}}"#),
    )
    .await;
    assert_eq!(st, 403);

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/parameters/shovel/team-b/steal",
        mp,
        Some(r#"{"value":{"src-uri":"local","dest-uri":"local"}}"#),
    )
    .await;
    assert_eq!(st, 403);

    // Legitimate policy mutation in authorized vhost team-a still succeeds.
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/policies/team-a/ok-pol",
        mp,
        Some(r#"{"pattern":".*","definition":{"max-length":10}}"#),
    )
    .await;
    assert_eq!(st, 201);

    // Non-admin policymaker in team-a MUST NOT target another vhost via local Shovel/Federation URIs.
    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/parameters/shovel/team-a/cross-vhost-steal",
        mp,
        Some(r#"{"value":{"src-uri":"amqp://local/%2F","src-queue":"secret","dest-uri":"local","dest-queue":"loot"}}"#),
    )
    .await;
    assert_eq!(
        st, 403,
        "non-admin policymaker must be blocked from pointing local shovel at another vhost"
    );

    let (st, _) = http_request(
        addr,
        "PUT",
        "/api/parameters/federation-upstream/team-a/cross-vhost-fed",
        mp,
        Some(r#"{"value":{"uri":"amqp://local/team-b","exchange":"secret-ex"}}"#),
    )
    .await;
    assert_eq!(
        st, 403,
        "non-admin policymaker must be blocked from pointing local federation at another vhost"
    );

    let _ = shutdown_tx.send(true);
    let _ = srv_handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn export_definitions_omits_exclusive_queues_and_bindings_for_clean_reimport() {
    use rustmq_core_rmq::QueueDeclareOptions;

    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().join("data");
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Register an active connection and declare an exclusive queue + binding alongside a durable queue.
    let conn_id = broker.register_connection(rustmq_core_rmq::ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 44444,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let excl = broker
        .declare_queue(
            Some(conn_id),
            Some("guest"),
            "/",
            "",
            QueueDeclareOptions {
                durable: false,
                exclusive: true,
                auto_delete: true,
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_queue(
            Some(conn_id),
            Some("guest"),
            "/",
            &excl.queue,
            "amq.direct",
            "excl-rk",
            FieldTable::new(),
        )
        .unwrap();

    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "durable.keep",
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
            "durable.keep",
            "amq.direct",
            "keep-rk",
            FieldTable::new(),
        )
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let b_ref = Arc::clone(&broker);
    let srv_handle = tokio::spawn(async move {
        start_management_server(listener, b_ref, shutdown_rx)
            .await
            .unwrap();
    });

    let admin = Some(("guest", "guest"));
    let (st, exported_body) = http_request(addr, "GET", "/api/definitions", admin, None).await;
    assert_eq!(st, 200);
    let exported: serde_json::Value = serde_json::from_str(&exported_body).unwrap();
    let exported_queues = exported["queues"].as_array().unwrap();
    assert!(
        !exported_queues
            .iter()
            .any(|q| q["name"].as_str() == Some(excl.queue.as_str())),
        "export_definitions must omit exclusive queues"
    );
    assert!(
        exported_queues
            .iter()
            .any(|q| q["name"].as_str() == Some("durable.keep"))
    );
    let exported_bindings = exported["bindings"].as_array().unwrap();
    assert!(
        !exported_bindings
            .iter()
            .any(|b| b["destination"].as_str() == Some(excl.queue.as_str())),
        "export_definitions must omit bindings targeting exclusive queues"
    );

    // Re-importing exported definitions while the exclusive queue is still live must succeed (204).
    let (st_reimport, err_body) = http_request(
        addr,
        "POST",
        "/api/definitions",
        admin,
        Some(&exported_body),
    )
    .await;
    assert_eq!(
        st_reimport, 204,
        "re-importing exported definitions must succeed while exclusive queues exist, body={err_body}"
    );

    let _ = shutdown_tx.send(true);
    let _ = srv_handle.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
