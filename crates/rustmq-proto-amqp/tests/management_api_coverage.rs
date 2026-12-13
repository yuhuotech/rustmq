use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rcgen::generate_simple_self_signed;
use rustmq_common::ByteSize;
use rustmq_common::tls::{TlsServerOptions, build_tls_acceptor};
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    ConnectionRegistration, FieldTable, PermissionMeta, QueueDeclareOptions, RabbitMqBroker,
    VHostMeta,
};
use rustmq_proto_amqp::{start_management_server, start_management_tls_server};
use rustmq_storage::StorageHub;
use serde_json::{Value as JsonValue, json};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

fn open_broker(dir: &Path, enable_plugins: bool) -> Arc<RabbitMqBroker> {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.enable_delayed_exchange = enable_plugins;
    cfg.rabbitmq.enable_consistent_hash_exchange = enable_plugins;
    cfg.rabbitmq.enable_random_exchange = enable_plugins;
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    RabbitMqBroker::open(&cfg, storage).unwrap()
}

async fn http_raw(
    addr: SocketAddr,
    method: &str,
    path: &str,
    raw_auth_header: Option<&[u8]>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = Vec::new();
    req.extend_from_slice(
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n").as_bytes(),
    );
    if let Some(auth_val) = raw_auth_header {
        req.extend_from_slice(b"Authorization: ");
        req.extend_from_slice(auth_val);
        req.extend_from_slice(b"\r\n");
    }
    if let Some(b) = body {
        req.extend_from_slice(
            format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
                b.len()
            )
            .as_bytes(),
        );
    } else {
        req.extend_from_slice(b"\r\n");
    }
    stream.write_all(&req).await.unwrap();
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

async fn http_basic(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<(&str, &str)>,
    body: Option<&str>,
) -> (u16, String) {
    let header_val = auth.map(|(u, p)| format!("Basic {}", BASE64.encode(format!("{u}:{p}"))));
    http_raw(addr, method, path, header_val.as_deref().map(str::as_bytes), body).await
}

// =========================================================================
// 1. Auth header parsing, overview flags, health alarms, vhosts, exchanges,
//    queues, publish/get encodings & ackmodes, bindings, connections, RBAC
// =========================================================================

#[tokio::test]
async fn management_api_endpoints_auth_errors_and_rbac_matrix() {
    let dir = tempdir().unwrap();
    // Disable optional exchange plugins to cover false branches in get_overview.
    let broker = open_broker(dir.path(), false);

    // Create additional vhost & role users to test every RBAC & permission branch.
    broker
        .put_vhost(VHostMeta {
            name: "vh2".into(),
            description: "second".into(),
            tags: vec![],
            default_queue_type: "classic".into(),
            tracing: false,
        })
        .unwrap();

    // Plain management user with access ONLY to "/" (full perms on "/")
    broker
        .put_user("mgmt_only", Some("pw"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "mgmt_only".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    // Management user with read-only permissions on "/" (no configure, no write)
    broker
        .put_user("ro_user", Some("pw"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "ro_user".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: ".*".into(),
        })
        .unwrap();

    // Management user with write-only permissions on "/" (no configure, no read)
    broker
        .put_user("wo_user", Some("pw"), None, vec!["management".into()])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "wo_user".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: ".*".into(),
            read: "^$".into(),
        })
        .unwrap();

    // Policymaker with access ONLY to "/"
    broker
        .put_user("pm_user", Some("pw"), None, vec!["policymaker".into()])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "pm_user".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn(start_management_server(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let admin = Some(("guest", "guest"));
    let mgmt = Some(("mgmt_only", "pw"));
    let ro = Some(("ro_user", "pw"));
    let wo = Some(("wo_user", "pw"));
    let pm = Some(("pm_user", "pw"));

    // --- A. Malformed Authorization header error branches (401) ---
    for raw_auth in [
        &b"Basic \xFF\xFE"[..],            // non-ASCII -> to_str() Err
        &b"BasicNoSpace"[..],              // missing space
        &b"Bearer some-token"[..],         // non-Basic scheme
        &b"Basic !!!not-base64!!!"[..],    // invalid base64
        &b"Basic //8="[..],                // valid base64, invalid UTF-8
        &b"Basic dXNlcm9ubHk="[..],        // "useronly", missing colon
    ] {
        let (st, _) = http_raw(addr, "GET", "/api/overview", Some(raw_auth), None).await;
        assert_eq!(st, 401, "expected 401 for auth header {raw_auth:?}");
    }

    // --- B. Overview with optional plugins disabled & monitoring-only endpoints ---
    let (st, body) = http_basic(addr, "GET", "/api/overview", admin, None).await;
    assert_eq!(st, 200);
    let ov: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(ov["exchange_types"].as_array().unwrap().len(), 4);

    // Non-monitoring user rejected on /api/nodes and /api/health/checks/alarms
    let (st, _) = http_basic(addr, "GET", "/api/nodes", mgmt, None).await;
    assert_eq!(st, 403);
    let (st, _) = http_basic(addr, "GET", "/api/health/checks/alarms", mgmt, None).await;
    assert_eq!(st, 403);

    // Health check alarms returns 503 when broker is blocked
    broker.set_blocked(true, "mem alarm");
    let (st, body) = http_basic(addr, "GET", "/api/health/checks/alarms", admin, None).await;
    assert_eq!(st, 503);
    assert!(body.contains("mem alarm"));
    broker.set_blocked(false, "");

    // Aliveness test on vhost without permission -> 403 (hits Err branch in aliveness_test)
    let (st, _) = http_basic(addr, "GET", "/api/aliveness-test/no_such_vh", admin, None).await;
    assert_eq!(st, 403);

    // --- C. VHosts error & RBAC paths ---
    assert_eq!(http_basic(addr, "GET", "/api/vhosts/vh2", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/vhosts/no_such_vh", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "PUT", "/api/vhosts/bad%00vh", admin, Some("{}")).await.0, 400);
    assert_eq!(http_basic(addr, "DELETE", "/api/vhosts/vh2", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/vhosts/no_such_vh", admin, None).await.0, 404);

    // --- D. Exchanges list / get / put / delete / publish / bindings ---
    let (st, body) = http_basic(addr, "GET", "/api/exchanges", admin, None).await;
    assert_eq!(st, 200);
    assert!(!serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().is_empty());

    assert_eq!(http_basic(addr, "GET", "/api/exchanges/%2f", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/exchanges/vh2", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/exchanges/no_such_vh", admin, None).await.0, 404);

    assert_eq!(http_basic(addr, "GET", "/api/exchanges/%2f/amq.direct", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/exchanges/%2f/amq.default", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/exchanges/vh2/amq.direct", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/exchanges/%2f/missing.ex", admin, None).await.0, 404);

    // PUT exchange with `{}` body (triggers default_direct)
    assert_eq!(
        http_basic(addr, "PUT", "/api/exchanges/%2f/ex.def", admin, Some("{}")).await.0,
        201
    );
    assert_eq!(
        http_basic(addr, "PUT", "/api/exchanges/%2f/ex.ro", ro, Some("{}")).await.0,
        403
    );
    // Redeclaring with different exchange type triggers declare_exchange Err (400)
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/exchanges/%2f/ex.def",
            admin,
            Some(r#"{"type":"fanout"}"#),
        )
        .await
        .0,
        400
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/exchanges/%2f/ex.def", ro, None).await.0,
        403
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/exchanges/%2f/ex.def", admin, None).await.0,
        204
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/exchanges/%2f/ex.def", admin, None).await.0,
        404
    );
    // Deleting builtin exchange triggers error response
    let (st, _) = http_basic(addr, "DELETE", "/api/exchanges/%2f/amq.direct", admin, None).await;
    assert!(st == 400 || st == 403);

    // Exchange source bindings unauthorized vhost
    assert_eq!(
        http_basic(addr, "GET", "/api/exchanges/vh2/amq.direct/bindings/source", mgmt, None)
            .await
            .0,
        403
    );

    // --- E. Queues list / get / put / delete / purge / get messages / exclusive 409 ---
    assert_eq!(http_basic(addr, "GET", "/api/queues/%2f", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/queues/vh2", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/queues/no_such_vh", admin, None).await.0, 404);

    assert_eq!(http_basic(addr, "PUT", "/api/queues/%2f/q.cov", admin, Some("{}")).await.0, 201);
    assert_eq!(http_basic(addr, "PUT", "/api/queues/%2f/q.ro", ro, Some("{}")).await.0, 403);
    // Redeclaring queue with mismatched durable flag triggers declare_queue Err (400)
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/queues/%2f/q.cov",
            admin,
            Some(r#"{"durable":true}"#),
        )
        .await
        .0,
        400
    );

    assert_eq!(http_basic(addr, "DELETE", "/api/queues/%2f/q.cov", ro, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/queues/%2f/q.cov/contents", wo, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/queues/%2f/q.missing/contents", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "GET", "/api/queues/vh2/q.cov/bindings", mgmt, None).await.0, 403);

    // Publish with default encoding, valid base64, invalid base64, unsupported encoding, missing exchange
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/exchanges/%2f/amq.default/publish",
            admin,
            Some(r#"{"routing_key":"q.cov","payload":"hello-default"}"#),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/exchanges/%2f/amq.default/publish",
            admin,
            Some(r#"{"routing_key":"q.cov","payload":"/+8=","payload_encoding":"base64"}"#),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/exchanges/%2f/amq.default/publish",
            admin,
            Some(r#"{"routing_key":"q.cov","payload":"!!!bad!!!","payload_encoding":"base64"}"#),
        )
        .await
        .0,
        400
    );
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/exchanges/%2f/amq.default/publish",
            admin,
            Some(r#"{"routing_key":"q.cov","payload":"abc","payload_encoding":"hex"}"#),
        )
        .await
        .0,
        400
    );
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/exchanges/%2f/no.such.ex/publish",
            admin,
            Some(r#"{"routing_key":"q.cov","payload":"abc"}"#),
        )
        .await
        .0,
        404
    );

    // POST /api/queues/.../get: defaults ({}), base64 encoding, non-UTF-8 auto fallback,
    // ackmode variants (ack_requeue_false, reject_requeue_true, reject_requeue_false, invalid), missing queue.
    let (st, body) = http_basic(addr, "POST", "/api/queues/%2f/q.cov/get", admin, Some("{}")).await;
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_str::<JsonValue>(&body).unwrap().as_array().unwrap().len(), 1);

    let (st, _) = http_basic(
        addr,
        "POST",
        "/api/queues/%2f/q.cov/get",
        admin,
        Some(r#"{"count":1,"ackmode":"reject_requeue_true","encoding":"base64"}"#),
    )
    .await;
    assert_eq!(st, 200);

    let (st, body) = http_basic(
        addr,
        "POST",
        "/api/queues/%2f/q.cov/get",
        admin,
        Some(r#"{"count":1,"ackmode":"ack_requeue_false","encoding":"base64"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(
        serde_json::from_str::<JsonValue>(&body).unwrap()[0]["payload_encoding"],
        "base64"
    );

    // Second message is raw non-UTF-8 bytes [0xFF, 0xEF]; encoding="auto" encodes as base64.
    let (st, body) = http_basic(
        addr,
        "POST",
        "/api/queues/%2f/q.cov/get",
        admin,
        Some(r#"{"count":1,"ackmode":"reject_requeue_false","encoding":"auto"}"#),
    )
    .await;
    assert_eq!(st, 200);
    let arr: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(arr[0]["payload_encoding"], "base64");
    assert_eq!(arr[0]["payload"], "/+8=");

    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/queues/%2f/q.cov/get",
            admin,
            Some(r#"{"ackmode":"bogus_mode"}"#),
        )
        .await
        .0,
        400
    );
    assert_eq!(
        http_basic(addr, "POST", "/api/queues/%2f/q.missing/get", admin, Some("{}")).await.0,
        404
    );

    // Exclusive queue owned by an AMQP connection triggers RESOURCE_LOCKED -> HTTP 409!
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 44444,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 0,
    });
    broker
        .declare_queue(
            Some(conn_id),
            None,
            "/",
            "q.excl.locked",
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: true,
                auto_delete: false,
                arguments: FieldTable::new(),
            },
        )
        .unwrap();
    assert_eq!(
        http_basic(addr, "DELETE", "/api/queues/%2f/q.excl.locked/contents", admin, None)
            .await
            .0,
        409
    );

    // --- F. Bindings list / create / delete permission & error paths ---
    assert_eq!(http_basic(addr, "GET", "/api/bindings", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/bindings/%2f", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/bindings/vh2", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/bindings/no_such_vh", admin, None).await.0, 404);

    // Pair-specific binding GET routes (queue & exchange bindings, list + single props lookup)
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/bindings/%2f/e/amq.direct/q/q.cov",
            admin,
            Some(r#"{"routing_key":"pair.rk"}"#),
        )
        .await
        .0,
        201
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/%2f/e/amq.direct/q/q.cov", admin, None)
            .await
            .0,
        200
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/vh2/e/amq.direct/q/q.cov", mgmt, None)
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/no_such_vh/e/amq.direct/q/q.cov", admin, None)
            .await
            .0,
        404
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/%2f/e/amq.direct/q/q.cov/pair.rk", admin, None)
            .await
            .0,
        200
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/vh2/e/amq.direct/q/q.cov/pair.rk", mgmt, None)
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/%2f/e/amq.direct/q/q.cov/missing", admin, None)
            .await
            .0,
        404
    );
    assert_eq!(
        http_basic(
            addr,
            "POST",
            "/api/bindings/%2f/e/amq.direct/e/amq.topic",
            admin,
            Some(r#"{"routing_key":"e2e.rk"}"#),
        )
        .await
        .0,
        201
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/%2f/e/amq.direct/e/amq.topic", admin, None)
            .await
            .0,
        200
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/vh2/e/amq.direct/e/amq.topic", mgmt, None)
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/no_such_vh/e/amq.direct/e/amq.topic", admin, None)
            .await
            .0,
        404
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/%2f/e/amq.direct/e/amq.topic/e2e.rk", admin, None)
            .await
            .0,
        200
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/vh2/e/amq.direct/e/amq.topic/e2e.rk", mgmt, None)
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "GET", "/api/bindings/%2f/e/amq.direct/e/amq.topic/missing", admin, None)
            .await
            .0,
        404
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/e/amq.topic/e2e.rk", admin, None)
            .await
            .0,
        204
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/q/q.cov/pair.rk", admin, None)
            .await
            .0,
        204
    );

    // Queue binding permission checks & errors
    assert_eq!(
        http_basic(addr, "POST", "/api/bindings/%2f/e/amq.direct/q/q.cov", ro, Some("{}")).await.0,
        403
    );
    assert_eq!(
        http_basic(addr, "POST", "/api/bindings/%2f/e/amq.direct/q/q.cov", wo, Some("{}")).await.0,
        403
    );
    assert_eq!(
        http_basic(addr, "POST", "/api/bindings/%2f/e/amq.direct/q/q.missing", admin, Some("{}"))
            .await
            .0,
        404
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/q/q.cov/rk", ro, None).await.0,
        403
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/q/q.cov/rk", wo, None).await.0,
        403
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/q/q.cov/nonexistent", admin, None)
            .await
            .0,
        404
    );

    // Exchange binding permission checks & errors
    assert_eq!(
        http_basic(addr, "POST", "/api/bindings/%2f/e/amq.direct/e/amq.topic", ro, Some("{}"))
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "POST", "/api/bindings/%2f/e/amq.direct/e/amq.topic", wo, Some("{}"))
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "POST", "/api/bindings/%2f/e/amq.direct/e/no.dst", admin, Some("{}"))
            .await
            .0,
        404
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/e/amq.topic/rk", ro, None)
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/e/amq.topic/rk", wo, None)
            .await
            .0,
        403
    );
    assert_eq!(
        http_basic(addr, "DELETE", "/api/bindings/%2f/e/amq.direct/e/amq.topic/nope", admin, None)
            .await
            .0,
        404
    );

    // Delete q.cov cleanly
    assert_eq!(http_basic(addr, "DELETE", "/api/queues/%2f/q.cov", admin, None).await.0, 204);

    // --- G. Connections GET / DELETE RBAC & 404 ---
    let conn_name = broker.list_connections()[0].name.clone();
    let encoded_conn: String = conn_name
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect();
    let conn_path = format!("/api/connections/{encoded_conn}");
    assert_eq!(http_basic(addr, "GET", &conn_path, admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", &conn_path, mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/connections/no-such-conn", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "DELETE", &conn_path, mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/connections/no-such-conn", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "DELETE", &conn_path, admin, None).await.0, 204);
    broker.close_connection(conn_id);

    // --- H. Users / Permissions / Policies / Parameters RBAC & 404 ---
    assert_eq!(http_basic(addr, "GET", "/api/users", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/users", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/users/guest", mgmt, None).await.0, 403);
    // Per official RabbitMQ rabbit_mgmt_wm_user.erl, GET /api/users/{name} requires administrator.
    assert_eq!(http_basic(addr, "GET", "/api/users/mgmt_only", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/users/mgmt_only", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/users/no_such_user", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "PUT", "/api/users/bad%00u", admin, Some("{}")).await.0, 400);
    assert_eq!(http_basic(addr, "DELETE", "/api/users/guest", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/users/no_such_user", admin, None).await.0, 404);

    assert_eq!(http_basic(addr, "GET", "/api/permissions", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/permissions", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/permissions/%2f/guest", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/permissions/%2f/mgmt_only", mgmt, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/permissions/%2f/nobody", admin, None).await.0, 404);
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/permissions/no_such_vh/guest",
            admin,
            Some(r#"{"configure":".*","write":".*","read":".*"}"#),
        )
        .await
        .0,
        404
    );
    assert_eq!(http_basic(addr, "DELETE", "/api/permissions/%2f/guest", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/permissions/%2f/nobody", admin, None).await.0, 404);

    assert_eq!(http_basic(addr, "GET", "/api/policies", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/policies", pm, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/policies/%2f", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/policies/vh2", pm, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/policies/no_such_vh", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "GET", "/api/policies/%2f", pm, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/policies/%2f/p1", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/policies/vh2/p1", pm, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/policies/%2f/missing", admin, None).await.0, 404);
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/policies/no_such_vh/p1",
            admin,
            Some(r#"{"pattern":".*"}"#),
        )
        .await
        .0,
        404
    );
    assert_eq!(http_basic(addr, "DELETE", "/api/policies/%2f/p1", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/policies/vh2/p1", pm, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/policies/%2f/missing", admin, None).await.0, 404);

    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel/%2f", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel/vh2", pm, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel/no_such_vh", admin, None).await.0, 404);
    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel/%2f", admin, None).await.0, 200);
    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel/%2f/missing", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "GET", "/api/parameters/shovel/%2f/missing", admin, None).await.0, 404);

    // Parameter value edge cases: non-object value, array URIs, admin cross-vhost, missing vhost
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/parameters/shovel/%2f/p_scalar",
            admin,
            Some(r#"{"value":"scalar-string"}"#),
        )
        .await
        .0,
        201
    );
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/parameters/shovel/%2f/p_arr",
            admin,
            Some(r#"{"value":{"src-uri":["amqp://local/vh2"],"src-queue":"q1"}}"#),
        )
        .await
        .0,
        201
    );
    assert_eq!(
        http_basic(
            addr,
            "PUT",
            "/api/parameters/shovel/no_such_vh/p_err",
            admin,
            Some(r#"{"value":{}}"#),
        )
        .await
        .0,
        404
    );
    assert_eq!(http_basic(addr, "DELETE", "/api/parameters/shovel/%2f/p_arr", mgmt, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/parameters/shovel/vh2/p_arr", pm, None).await.0, 403);
    assert_eq!(http_basic(addr, "DELETE", "/api/parameters/shovel/%2f/missing", admin, None).await.0, 404);

    // --- I. POST /api/definitions skip rules & all error branches ---
    // Builtin exchange & default-exchange binding skipped cleanly -> 204
    let skip_defs = json!({
        "exchanges": [{"name": "amq.direct", "vhost": "/", "type": "direct"}],
        "bindings": [{"source": "", "vhost": "/", "destination": "any", "destination_type": "queue"}]
    });
    assert_eq!(
        http_basic(addr, "POST", "/api/definitions", admin, Some(&skip_defs.to_string()))
            .await
            .0,
        204
    );

    // Trigger each of the 8 error return branches in import_definitions
    let bad_defs: Vec<(JsonValue, u16)> = vec![
        (json!({"vhosts": [{"name": "bad\u{0000}vh"}]}), 400),
        (json!({"users": [{"name": "bad\u{0000}u"}]}), 400),
        (
            json!({"permissions": [{"user": "guest", "vhost": "no_such", "configure": ".*", "write": ".*", "read": ".*"}]}),
            404,
        ),
        (
            json!({"parameters": [{"component": "shovel", "vhost": "no_such", "name": "s1", "value": {}}]}),
            404,
        ),
        (
            json!({"policies": [{"vhost": "no_such", "name": "pol1", "pattern": ".*"}]}),
            404,
        ),
        (
            json!({"exchanges": [{"name": "ex1", "vhost": "no_such", "type": "direct"}]}),
            404,
        ),
        (
            json!({"queues": [{"name": "q1", "vhost": "no_such"}]}),
            404,
        ),
        (
            json!({"bindings": [{"source": "amq.direct", "vhost": "/", "destination": "no_such_q", "destination_type": "queue"}]}),
            404,
        ),
    ];
    for (payload, expected_status) in bad_defs {
        let (st, _) =
            http_basic(addr, "POST", "/api/definitions", admin, Some(&payload.to_string())).await;
        assert_eq!(st, expected_status, "failed for definitions payload {payload}");
    }

    // Drop shutdown_tx (instead of sending true) to exercise shutdown.changed().is_err() branch (line 51)!
    drop(shutdown_tx);
    tokio::time::timeout(Duration::from_secs(3), srv)
        .await
        .expect("management server shutdown timed out")
        .unwrap()
        .unwrap();
}

// =========================================================================
// 2. Management HTTPS (TLS) handshake failure & shutdown branches
// =========================================================================

#[tokio::test]
async fn management_tls_server_handshake_failure_and_immediate_shutdown() {
    let dir = tempdir().unwrap();
    let broker = open_broker(dir.path(), true);

    let cert = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("mgmt.pem");
    let key_path = dir.path().join("mgmt.key");
    fs::write(&cert_path, cert.cert.pem()).unwrap();
    fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path: key_path.clone(),
        client_ca_path: None,
        alpn_protocols: vec![],
    })
    .unwrap();

    // 2a. Start with plain-TCP garbage client (triggers TLS handshake failed branch) then drop shutdown_tx.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let srv = tokio::spawn(start_management_tls_server(
            listener,
            acceptor.clone(),
            Arc::clone(&broker),
            shutdown_rx,
        ));

        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain.write_all(b"GET /api/overview HTTP/1.1\r\n\r\n").await.unwrap();
        plain.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Dropping shutdown_tx exercises shutdown.changed().is_err() in both TlsTcpListener and axum graceful shutdown.
        drop(shutdown_tx);
        tokio::time::timeout(Duration::from_secs(3), srv)
            .await
            .expect("management tls shutdown timed out")
            .unwrap()
            .unwrap();
    }

    // 2b. Start with shutdown already true (covers line 81 early break).
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(true);
        tokio::time::timeout(
            Duration::from_secs(3),
            start_management_tls_server(listener, acceptor, Arc::clone(&broker), shutdown_rx),
        )
        .await
        .expect("immediate shutdown timed out")
        .unwrap();
    }
}

#[tokio::test]
async fn jwt_principal_is_isolated_from_same_named_local_user_and_user_endpoint_requires_admin() {
    use rustmq_common::now_millis;
    use rustmq_core_rmq::sign_hs256_jwt;

    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.jwt_auth.enabled = true;
    cfg.rabbitmq.jwt_auth.hs256_secret = "mgmt-jwt-isolation-secret".into();
    cfg.rabbitmq.jwt_auth.resource_server_id = "rabbitmq".into();
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, storage).unwrap();

    // Register a local "guest" connection + channel.
    let local_conn_id = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 54321,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 60,
    });
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    broker.open_channel(local_conn_id, 1, tx).unwrap();
    let local_conn_name = broker
        .list_connections()
        .into_iter()
        .find(|c| c.id == local_conn_id)
        .unwrap()
        .name;
    let encoded_conn: String = local_conn_name
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn(start_management_server(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // Mint a non-admin JWT with sub="guest" and tag:management only.
    let exp = (now_millis() / 1000) + 3600;
    let spoof_jwt = sign_hs256_jwt(
        &cfg.rabbitmq.jwt_auth.hs256_secret,
        &json!({
            "sub": "guest",
            "exp": exp,
            "scope": "rabbitmq.tag:management rabbitmq.read:*/*"
        }),
    );
    let jwt_auth = Some(("guest", spoof_jwt.as_str()));

    // 1. GET /api/users/guest must be 403 (requires administrator; never leak local password_hash).
    let (st_user, body_user) = http_basic(addr, "GET", "/api/users/guest", jwt_auth, None).await;
    assert_eq!(
        st_user, 403,
        "non-admin JWT sub=guest must NOT read local /api/users/guest (body={body_user})"
    );

    // 2. GET /api/permissions/%2f/guest must be 403 for JWT principal (isolated from local user).
    let (st_perm, _) =
        http_basic(addr, "GET", "/api/permissions/%2f/guest", jwt_auth, None).await;
    assert_eq!(
        st_perm, 403,
        "non-admin JWT sub=guest must NOT read local user permissions"
    );

    // 3. Connections & channels of local "guest" must not be visible or killable by JWT "guest".
    let (st_conns, body_conns) = http_basic(addr, "GET", "/api/connections", jwt_auth, None).await;
    assert_eq!(st_conns, 200);
    assert!(
        !body_conns.contains(&local_conn_name),
        "JWT sub=guest must NOT see local guest connection: {body_conns}"
    );
    let (st_get_conn, _) = http_basic(
        addr,
        "GET",
        &format!("/api/connections/{encoded_conn}"),
        jwt_auth,
        None,
    )
    .await;
    assert_eq!(st_get_conn, 403);
    let (st_del_conn, _) = http_basic(
        addr,
        "DELETE",
        &format!("/api/connections/{encoded_conn}"),
        jwt_auth,
        None,
    )
    .await;
    assert_eq!(st_del_conn, 403, "JWT sub=guest must NOT kill local guest connection");

    let (st_chs, body_chs) = http_basic(addr, "GET", "/api/channels", jwt_auth, None).await;
    assert_eq!(st_chs, 200);
    assert!(
        !body_chs.contains(&local_conn_name),
        "JWT sub=guest must NOT see local guest channel: {body_chs}"
    );

    let _ = shutdown_tx.send(true);
    let _ = srv.await;
    broker.close_connection(local_conn_id);
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn create_binding_returns_location_header_and_nodes_reports_disk_vs_mem_alarms() {
    let dir = tempdir().unwrap();
    let broker = open_broker(dir.path(), false);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn(start_management_server(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));
    let admin = Some(("guest", "guest"));

    // Create a queue and bind via POST /api/bindings/%2F/e/amq.direct/q/loc-q
    let (st_q, _) = http_basic(addr, "PUT", "/api/queues/%2F/loc-q", admin, Some("{}")).await;
    assert_eq!(st_q, 201);

    // Send raw HTTP request so we can inspect the Location response header.
    let body_str = r#"{"routing_key":"rk~1","arguments":{"env":"prod"}}"#;
    let auth_hdr = format!("Basic {}", BASE64.encode(b"guest:guest"));
    let req = format!(
        "POST /api/bindings/%2F/e/amq.direct/q/loc-q HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    );
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let resp_text = String::from_utf8_lossy(&resp);
    let (head, _) = resp_text.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 201"), "expected 201 Created: {head}");
    let location = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.eq_ignore_ascii_case("location") {
                Some(v.trim().to_owned())
            } else {
                None
            }
        })
        .expect("POST /api/bindings must return Location header");
    assert!(
        !location.is_empty(),
        "Location header must contain the binding properties_key"
    );

    // Location must directly resolve the created binding via GET.
    let (st_get, _) = http_basic(
        addr,
        "GET",
        &format!("/api/bindings/%2F/e/amq.direct/q/loc-q/{location}"),
        admin,
        None,
    )
    .await;
    assert_eq!(st_get, 200, "GET using Location '{location}' must return 200");

    // /api/nodes must distinguish disk_free_alarm from mem_alarm.
    broker.set_blocked(true, "disk_free_alarm");
    let (st_n1, body_n1) = http_basic(addr, "GET", "/api/nodes", admin, None).await;
    assert_eq!(st_n1, 200);
    let nodes1: JsonValue = serde_json::from_str(&body_n1).unwrap();
    assert_eq!(
        nodes1[0]["disk_free_alarm"],
        JsonValue::Bool(true),
        "disk alarm must set disk_free_alarm=true: {body_n1}"
    );
    assert_eq!(
        nodes1[0]["mem_alarm"],
        JsonValue::Bool(false),
        "disk-only alarm must keep mem_alarm=false: {body_n1}"
    );

    broker.set_blocked(false, "");
    let _ = shutdown_tx.send(true);
    let _ = srv.await;
    broker.shutdown().await.unwrap();
}
