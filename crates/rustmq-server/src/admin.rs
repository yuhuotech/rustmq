use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use metrics_exporter_prometheus::PrometheusHandle;
use parking_lot::RwLock;
use rustmq_config::{ClusterMode, PeerConfig, RustMqConfig};
use rustmq_core_rmq::{BrokerOverview, QueueStatsSnapshot, RabbitMqBroker};
use rustmq_core_rocket::{
    BrokerRuntimeStats, RocketMqBroker, SubscriptionGroupConfig, TopicConfig,
};
use rustmq_raft::{ClusterNode, ClusterStatus, RaftRole};
use rustmq_storage::{StorageHub, StorageHubStats};
use serde::{Deserialize, Serialize};

use crate::backpressure::ResourcePressureSnapshot;
use crate::runtime::BoundAddresses;
use crate::web_ui::DASHBOARD_HTML;

#[derive(Clone)]
pub struct AdminState {
    pub config: Arc<RustMqConfig>,
    pub storage: Arc<StorageHub>,
    pub cluster: Arc<ClusterNode>,
    pub rabbitmq: Option<Arc<RabbitMqBroker>>,
    pub rocketmq: Option<Arc<RocketMqBroker>>,
    pub bound_addrs: BoundAddresses,
    pub resources: Arc<RwLock<ResourcePressureSnapshot>>,
    pub prometheus: Option<PrometheusHandle>,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
}

#[derive(Serialize)]
struct ReadyResponse {
    status: &'static str,
    node_id: u64,
    mode: ClusterMode,
    metadata_leader_id: Option<u64>,
}

#[derive(Serialize)]
struct NodeInfoResponse {
    version: &'static str,
    node_id: u64,
    mode: ClusterMode,
    rabbitmq_enabled: bool,
    rocketmq_enabled: bool,
    listeners: BoundAddresses,
    resources: ResourcePressureSnapshot,
    cluster: ClusterStatus,
    storage: StorageHubStats,
    rabbitmq: Option<BrokerOverview>,
    rocketmq: Option<BrokerRuntimeStats>,
}

#[derive(Deserialize)]
struct CreateTopicBody {
    topic_name: String,
    #[serde(default = "default_queues")]
    read_queue_nums: u32,
    #[serde(default = "default_queues")]
    write_queue_nums: u32,
}

const MAX_ADMIN_TOPIC_QUEUES: u32 = 1024;

fn default_queues() -> u32 {
    4
}

pub fn build_router(state: AdminState) -> Router {
    let mut router = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/api/v1/node/info", get(node_info))
        .route("/api/v1/cluster/status", get(cluster_status))
        .route("/api/v1/cluster/nodes", post(add_cluster_node))
        .route("/api/v1/cluster/nodes/{id}", delete(remove_cluster_node))
        .route("/api/v1/rabbitmq/overview", get(rmq_overview))
        .route("/api/v1/rabbitmq/queues", get(rmq_queues))
        .route(
            "/api/v1/rocketmq/topics",
            get(rocket_topics).post(create_rocket_topic),
        )
        .route("/api/v1/rocketmq/groups", get(rocket_groups))
        .route("/metrics", get(metrics_handler));

    if state.config.observability.embed_web_ui {
        router = router.route("/", get(dashboard_index));
    }

    router.with_state(state)
}

async fn dashboard_index() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

async fn readyz(State(state): State<AdminState>) -> impl IntoResponse {
    let leader_id = state.cluster.metadata_leader_id();
    let is_ready = match state.config.cluster.mode {
        ClusterMode::Standalone => true,
        ClusterMode::Cluster => leader_id.is_some(),
    };
    let (code, status) = if is_ready {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not_ready")
    };
    (
        code,
        Json(ReadyResponse {
            status,
            node_id: state.config.node.node_id,
            mode: state.config.cluster.mode,
            metadata_leader_id: leader_id,
        }),
    )
}

async fn node_info(State(state): State<AdminState>) -> Json<NodeInfoResponse> {
    Json(NodeInfoResponse {
        version: env!("CARGO_PKG_VERSION"),
        node_id: state.config.node.node_id,
        mode: state.config.cluster.mode,
        rabbitmq_enabled: state.config.rabbitmq.enabled,
        rocketmq_enabled: state.config.rocketmq.enabled,
        listeners: state.bound_addrs.clone(),
        resources: state.resources.read().clone(),
        cluster: state.cluster.status(),
        storage: state.storage.stats(),
        rabbitmq: state.rabbitmq.as_ref().map(|b| b.overview()),
        rocketmq: state.rocketmq.as_ref().map(|b| b.runtime_stats()),
    })
}

async fn cluster_status(State(state): State<AdminState>) -> Json<ClusterStatus> {
    Json(state.cluster.status())
}

async fn add_cluster_node(
    State(state): State<AdminState>,
    Json(peer): Json<PeerConfig>,
) -> impl IntoResponse {
    match state.cluster.add_node(peer).await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({"status": "added", "peers": state.cluster.peers()})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn remove_cluster_node(
    State(state): State<AdminState>,
    Path(id): Path<u64>,
) -> impl IntoResponse {
    match state.cluster.remove_node(id).await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({"status": "removed", "peers": state.cluster.peers()})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn rmq_overview(State(state): State<AdminState>) -> impl IntoResponse {
    match &state.rabbitmq {
        Some(b) => (StatusCode::OK, Json(b.overview())).into_response(),
        None => (StatusCode::NOT_FOUND, "rabbitmq disabled").into_response(),
    }
}

async fn rmq_queues(State(state): State<AdminState>) -> impl IntoResponse {
    match &state.rabbitmq {
        Some(b) => {
            let queues: Vec<QueueStatsSnapshot> = b.list_queues(None);
            (StatusCode::OK, Json(queues)).into_response()
        }
        None => (StatusCode::NOT_FOUND, "rabbitmq disabled").into_response(),
    }
}

async fn rocket_topics(State(state): State<AdminState>) -> impl IntoResponse {
    match &state.rocketmq {
        Some(b) => {
            let topics: Vec<TopicConfig> = b.all_topics();
            (StatusCode::OK, Json(topics)).into_response()
        }
        None => (StatusCode::NOT_FOUND, "rocketmq disabled").into_response(),
    }
}

async fn create_rocket_topic(
    State(state): State<AdminState>,
    Json(body): Json<CreateTopicBody>,
) -> impl IntoResponse {
    let Some(b) = &state.rocketmq else {
        return (StatusCode::NOT_FOUND, "rocketmq disabled").into_response();
    };
    if body.topic_name.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "topic_name cannot be empty"})),
        )
            .into_response();
    }
    if !(1..=MAX_ADMIN_TOPIC_QUEUES).contains(&body.read_queue_nums)
        || !(1..=MAX_ADMIN_TOPIC_QUEUES).contains(&body.write_queue_nums)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!(
                    "read_queue_nums and write_queue_nums must be in 1..={MAX_ADMIN_TOPIC_QUEUES}"
                )
            })),
        )
            .into_response();
    }
    let cfg = TopicConfig::new(body.topic_name, body.read_queue_nums, body.write_queue_nums);
    match b.upsert_topic(cfg) {
        Ok(()) => (StatusCode::CREATED, Json(serde_json::json!({"status": "created"}))).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn rocket_groups(State(state): State<AdminState>) -> impl IntoResponse {
    match &state.rocketmq {
        Some(b) => {
            let groups: Vec<SubscriptionGroupConfig> = b.all_subscription_groups();
            (StatusCode::OK, Json(groups)).into_response()
        }
        None => (StatusCode::NOT_FOUND, "rocketmq disabled").into_response(),
    }
}

async fn metrics_handler(State(state): State<AdminState>) -> impl IntoResponse {
    let Some(handle) = &state.prometheus else {
        return (
            StatusCode::NOT_FOUND,
            "prometheus metrics disabled in configuration".to_string(),
        );
    };

    let stats = state.storage.stats();
    if let Some(rmq) = &stats.rabbitmq_log {
        metrics::gauge!("rustmq_storage_committed_offset", "domain" => "rabbitmq")
            .set(rmq.committed_offset as f64);
        metrics::gauge!("rustmq_storage_segments", "domain" => "rabbitmq")
            .set(rmq.segment_count as f64);
        metrics::gauge!("rustmq_storage_fsyncs_total", "domain" => "rabbitmq")
            .set(rmq.total_fsyncs as f64);
    }
    if let Some(rocket) = &stats.rocketmq_commit_log {
        metrics::gauge!("rustmq_storage_committed_offset", "domain" => "rocketmq")
            .set(rocket.committed_offset as f64);
        metrics::gauge!("rustmq_storage_segments", "domain" => "rocketmq")
            .set(rocket.segment_count as f64);
        metrics::gauge!("rustmq_storage_fsyncs_total", "domain" => "rocketmq")
            .set(rocket.total_fsyncs as f64);
    }

    let res = state.resources.read().clone();
    if let Some(ratio) = res.disk_usage_ratio {
        metrics::gauge!("rustmq_disk_usage_ratio").set(ratio);
    }
    if let Some(rss) = res.process_rss_bytes {
        metrics::gauge!("rustmq_process_rss_bytes").set(rss as f64);
    }
    metrics::gauge!("rustmq_backpressure_active")
        .set(if res.backpressure_active { 1.0 } else { 0.0 });

    let cstatus = state.cluster.status();
    metrics::gauge!("rustmq_raft_metadata_term").set(cstatus.metadata_group.term as f64);
    metrics::gauge!("rustmq_raft_metadata_commit_index")
        .set(cstatus.metadata_group.commit_index as f64);
    metrics::gauge!("rustmq_raft_metadata_is_leader").set(
        if cstatus.metadata_group.role == RaftRole::Leader {
            1.0
        } else {
            0.0
        },
    );

    if let Some(rmq_broker) = &state.rabbitmq {
        let ov = rmq_broker.overview();
        metrics::gauge!("rustmq_rabbitmq_queues").set(ov.queue_count as f64);
        metrics::gauge!("rustmq_rabbitmq_exchanges").set(ov.exchange_count as f64);
        metrics::gauge!("rustmq_rabbitmq_connections").set(ov.connection_count as f64);
        metrics::gauge!("rustmq_rabbitmq_channels").set(ov.channel_count as f64);
        metrics::gauge!("rustmq_rabbitmq_messages_ready").set(ov.messages_ready as f64);
        metrics::gauge!("rustmq_rabbitmq_messages_unacked").set(ov.messages_unacknowledged as f64);
    }

    if let Some(rocket_broker) = &state.rocketmq {
        let rs = rocket_broker.runtime_stats();
        metrics::gauge!("rustmq_rocketmq_topics").set(rs.topic_count as f64);
        metrics::gauge!("rustmq_rocketmq_subscription_groups").set(rs.group_count as f64);
        metrics::gauge!("rustmq_rocketmq_msg_put_total").set(rs.msg_put_total as f64);
        metrics::gauge!("rustmq_rocketmq_msg_get_total").set(rs.msg_get_total as f64);
    }

    (StatusCode::OK, handle.render())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use rustmq_config::{PeerConfig, RustMqConfig};
    use rustmq_storage::StorageHub;
    use tempfile::tempdir;

    #[tokio::test]
    async fn readyz_returns_503_without_cluster_leader_and_create_topic_validates_queue_bounds() {
        let dir = tempdir().unwrap();
        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = "127.0.0.1:0".parse().unwrap();
        cfg.cluster.default_replication_factor = 2;
        cfg.cluster.data_shard_count = 1;
        // 3-node cluster with unreachable peers 2 & 3 -> cannot elect leader!
        cfg.cluster.peers = vec![
            PeerConfig {
                id: 1,
                addr: "127.0.0.1:19911".parse().unwrap(),
            },
            PeerConfig {
                id: 2,
                addr: "127.0.0.1:19912".parse().unwrap(),
            },
            PeerConfig {
                id: 3,
                addr: "127.0.0.1:19913".parse().unwrap(),
            },
        ];

        let cfg = Arc::new(cfg);
        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
        let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let state = AdminState {
            config: Arc::clone(&cfg),
            storage: Arc::clone(&storage),
            cluster: Arc::clone(&cluster),
            rabbitmq: None,
            rocketmq: Some(Arc::clone(&rocket)),
            bound_addrs: BoundAddresses {
                admin: "127.0.0.1:0".parse().unwrap(),
                raft: cluster.local_raft_addr(),
                amqp: None,
                amqps: None,
                rabbitmq_management: None,
                rabbitmq_stream: None,
                mqtt: None,
                stomp: None,
                rocketmq_namesrv: None,
                rocketmq_broker: None,
                rocketmq_vip: None,
                rocketmq_grpc: None,
            },
            resources: Arc::new(RwLock::new(ResourcePressureSnapshot {
                disk_usage_ratio: None,
                disk_watermark: 0.85,
                process_rss_bytes: None,
                max_memory_bytes: cfg.node.max_memory_bytes.as_u64(),
                backpressure_active: false,
                reason: String::new(),
            })),
            prometheus: None,
        };

        // 1) Cluster with no metadata leader must return 503 Service Unavailable on /readyz.
        assert!(state.cluster.metadata_leader_id().is_none());
        let ready_resp = readyz(State(state.clone())).await.into_response();
        assert_eq!(
            ready_resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "/readyz must return 503 when cluster has no metadata leader"
        );

        // 2) create_rocket_topic must reject 0 or >1024 queue counts with 400 Bad Request.
        let bad_zero = create_rocket_topic(
            State(state.clone()),
            Json(CreateTopicBody {
                topic_name: "bad-zero".into(),
                read_queue_nums: 0,
                write_queue_nums: 4,
            }),
        )
        .await
        .into_response();
        assert_eq!(bad_zero.status(), StatusCode::BAD_REQUEST);

        let bad_huge = create_rocket_topic(
            State(state.clone()),
            Json(CreateTopicBody {
                topic_name: "bad-huge".into(),
                read_queue_nums: 4,
                write_queue_nums: 4096,
            }),
        )
        .await
        .into_response();
        assert_eq!(bad_huge.status(), StatusCode::BAD_REQUEST);

        cluster.transfer_leadership_and_shutdown().await.unwrap();
        rocket.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    async fn send_http(
        addr: std::net::SocketAddr,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut req =
            format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
        if let Some(b) = body {
            req.push_str("Content-Type: application/json\r\n");
            req.push_str(&format!("Content-Length: {}\r\n\r\n", b.len()));
            req.push_str(b);
        } else {
            req.push_str("\r\n");
        }
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).await.unwrap();
        let (hdr, resp_body) = raw.split_once("\r\n\r\n").expect("valid HTTP response");
        let status: u16 = hdr
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (status, resp_body.to_string())
    }

    fn make_bound_addrs(admin: std::net::SocketAddr, raft: Option<std::net::SocketAddr>) -> BoundAddresses {
        BoundAddresses {
            admin,
            raft,
            amqp: None,
            amqps: None,
            rabbitmq_management: None,
            rabbitmq_stream: None,
            mqtt: None,
            stomp: None,
            rocketmq_namesrv: None,
            rocketmq_broker: None,
            rocketmq_vip: None,
            rocketmq_grpc: None,
        }
    }

    #[tokio::test]
    async fn admin_http_endpoints_cover_standalone_enabled_disabled_metrics_and_errors() {
        use metrics_exporter_prometheus::PrometheusBuilder;
        use rustmq_core_rmq::QueueDeclareOptions;
        use tokio::net::TcpListener;

        let dir = tempdir().unwrap();
        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Standalone;
        cfg.observability.embed_web_ui = true;
        let cfg = Arc::new(cfg);

        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
        let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        rmq.declare_queue(
            None,
            None,
            "/",
            "admin-test-q",
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
        )
        .unwrap();

        let recorder = PrometheusBuilder::new().build_recorder();
        let resources = Arc::new(RwLock::new(ResourcePressureSnapshot {
            disk_usage_ratio: Some(0.42),
            disk_watermark: 0.85,
            process_rss_bytes: Some(32_000_000),
            max_memory_bytes: cfg.node.max_memory_bytes.as_u64(),
            backpressure_active: true,
            reason: "test pressure".into(),
        }));

        // Router 1: everything enabled (web UI, RabbitMQ, RocketMQ, Prometheus).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = AdminState {
            config: Arc::clone(&cfg),
            storage: Arc::clone(&storage),
            cluster: Arc::clone(&cluster),
            rabbitmq: Some(Arc::clone(&rmq)),
            rocketmq: Some(Arc::clone(&rocket)),
            bound_addrs: make_bound_addrs(addr, cluster.local_raft_addr()),
            resources: Arc::clone(&resources),
            prometheus: Some(recorder.handle()),
        };
        let app = build_router(state);
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let (code, body) = send_http(addr, "GET", "/", None).await;
        assert_eq!(code, 200);
        assert!(body.contains("RustMQ"));

        let (code, body) = send_http(addr, "GET", "/healthz", None).await;
        assert_eq!(code, 200);
        assert!(body.contains("\"ok\""));

        let (code, body) = send_http(addr, "GET", "/readyz", None).await;
        assert_eq!(code, 200);
        let ready: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(ready["status"], "ready");
        assert_eq!(ready["node_id"], 1);

        let (code, body) = send_http(addr, "GET", "/api/v1/node/info", None).await;
        assert_eq!(code, 200);
        let info: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(info["node_id"], 1);
        assert!(info["rabbitmq"].is_object());
        assert!(info["rocketmq"].is_object());

        let (code, body) = send_http(addr, "GET", "/api/v1/cluster/status", None).await;
        assert_eq!(code, 200);
        assert!(body.contains("\"standalone\""));

        // Standalone cluster membership mutations must fail with 400.
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/cluster/nodes",
            Some(r#"{"id":2,"addr":"127.0.0.1:19992"}"#),
        )
        .await;
        assert_eq!(code, 400);
        assert!(body.contains("error"));

        let (code, body) = send_http(addr, "DELETE", "/api/v1/cluster/nodes/2", None).await;
        assert_eq!(code, 400);
        assert!(body.contains("error"));

        // RabbitMQ overview & queues.
        let (code, body) = send_http(addr, "GET", "/api/v1/rabbitmq/overview", None).await;
        assert_eq!(code, 200);
        assert!(body.contains("queue_count"));

        let (code, body) = send_http(addr, "GET", "/api/v1/rabbitmq/queues", None).await;
        assert_eq!(code, 200);
        assert!(body.contains("admin-test-q"));

        // RocketMQ topics: create using default read/write queue counts (exercises default_queues()).
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/rocketmq/topics",
            Some(r#"{"topic_name":"admin-default-topic"}"#),
        )
        .await;
        assert_eq!(code, 201, "create topic failed: {body}");
        assert!(body.contains("\"created\""));

        let (code, body) = send_http(addr, "GET", "/api/v1/rocketmq/topics", None).await;
        assert_eq!(code, 200);
        assert!(body.contains("admin-default-topic"));

        // Empty topic name -> 400.
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/rocketmq/topics",
            Some(r#"{"topic_name":"   "}"#),
        )
        .await;
        assert_eq!(code, 400);
        assert!(body.contains("topic_name cannot be empty"));

        // Illegal path characters in topic name -> broker upsert_topic returns Err -> 400.
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/rocketmq/topics",
            Some(r#"{"topic_name":"bad/topic","read_queue_nums":4,"write_queue_nums":4}"#),
        )
        .await;
        assert_eq!(code, 400);
        assert!(body.contains("error"));

        // Invalid JSON -> 400.
        let (code, _) = send_http(addr, "POST", "/api/v1/rocketmq/topics", Some("{broken")).await;
        assert_eq!(code, 400);

        let (code, body) = send_http(addr, "GET", "/api/v1/rocketmq/groups", None).await;
        assert_eq!(code, 200);
        assert!(body.starts_with('['));

        // Metrics with backpressure_active = true, then false.
        let (code, _) = send_http(addr, "GET", "/metrics", None).await;
        assert_eq!(code, 200);
        resources.write().backpressure_active = false;
        let (code, _) = send_http(addr, "GET", "/metrics", None).await;
        assert_eq!(code, 200);

        server_task.abort();

        // Router 2: web UI disabled, RabbitMQ disabled, RocketMQ disabled, Prometheus disabled.
        let mut disabled_cfg = (*cfg).clone();
        disabled_cfg.observability.embed_web_ui = false;
        disabled_cfg.rabbitmq.enabled = false;
        disabled_cfg.rocketmq.enabled = false;
        let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let state2 = AdminState {
            config: Arc::new(disabled_cfg),
            storage: Arc::clone(&storage),
            cluster: Arc::clone(&cluster),
            rabbitmq: None,
            rocketmq: None,
            bound_addrs: make_bound_addrs(addr2, None),
            resources: Arc::clone(&resources),
            prometheus: None,
        };
        let app2 = build_router(state2);
        let server_task2 = tokio::spawn(async move {
            let _ = axum::serve(listener2, app2).await;
        });

        let (code, _) = send_http(addr2, "GET", "/", None).await;
        assert_eq!(code, 404);
        let (code, body) = send_http(addr2, "GET", "/api/v1/rabbitmq/overview", None).await;
        assert_eq!(code, 404);
        assert!(body.contains("rabbitmq disabled"));
        let (code, body) = send_http(addr2, "GET", "/api/v1/rabbitmq/queues", None).await;
        assert_eq!(code, 404);
        assert!(body.contains("rabbitmq disabled"));
        let (code, body) = send_http(addr2, "GET", "/api/v1/rocketmq/topics", None).await;
        assert_eq!(code, 404);
        assert!(body.contains("rocketmq disabled"));
        let (code, body) = send_http(
            addr2,
            "POST",
            "/api/v1/rocketmq/topics",
            Some(r#"{"topic_name":"t1"}"#),
        )
        .await;
        assert_eq!(code, 404);
        assert!(body.contains("rocketmq disabled"));
        let (code, body) = send_http(addr2, "GET", "/api/v1/rocketmq/groups", None).await;
        assert_eq!(code, 404);
        assert!(body.contains("rocketmq disabled"));
        let (code, body) = send_http(addr2, "GET", "/metrics", None).await;
        assert_eq!(code, 404);
        assert!(body.contains("prometheus metrics disabled"));

        server_task2.abort();
        cluster.transfer_leadership_and_shutdown().await.unwrap();
        rmq.shutdown().await.unwrap();
        rocket.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn admin_cluster_membership_add_remove_and_leader_metrics() {
        use std::net::TcpListener as StdTcpListener;
        use std::time::Duration;

        use metrics_exporter_prometheus::PrometheusBuilder;
        use tokio::net::TcpListener;

        let p1 = StdTcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let p2 = StdTcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let p3 = StdTcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let peers = vec![
            PeerConfig { id: 1, addr: p1 },
            PeerConfig { id: 2, addr: p2 },
            PeerConfig { id: 3, addr: p3 },
        ];

        let mut dirs = Vec::new();
        let mut cfgs = Vec::new();
        let mut storages = Vec::new();
        let mut clusters = Vec::new();
        for &(id, addr) in &[(1u64, p1), (2, p2), (3, p3)] {
            let dir = tempdir().unwrap();
            let mut cfg = RustMqConfig::default();
            cfg.node.node_id = id;
            cfg.node.data_dir = dir.path().to_path_buf();
            cfg.cluster.mode = ClusterMode::Cluster;
            cfg.cluster.raft_listen_addr = addr;
            cfg.cluster.default_replication_factor = 1;
            cfg.cluster.data_shard_count = 1;
            cfg.cluster.peers = peers.clone();
            let cfg = Arc::new(cfg);
            let st = Arc::new(StorageHub::open(&cfg).unwrap());
            let cl = ClusterNode::start(&cfg, st.meta_kv()).await.unwrap();
            dirs.push(dir);
            cfgs.push(cfg);
            storages.push(st);
            clusters.push(cl);
        }

        // Wait until all 3 nodes converge on a single metadata leader.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        let leader_id = loop {
            let leaders: Vec<Option<u64>> =
                clusters.iter().map(|c| c.metadata_leader_id()).collect();
            if let Some(lid) = leaders[0]
                && leaders.iter().all(|l| *l == Some(lid))
                && clusters[(lid - 1) as usize].status().metadata_group.role == RaftRole::Leader
            {
                break lid;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "3-node cluster failed to converge on metadata leader: {leaders:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        let leader_idx = (leader_id - 1) as usize;
        let leader_cfg = Arc::clone(&cfgs[leader_idx]);
        let leader_st = Arc::clone(&storages[leader_idx]);
        let leader_cluster = Arc::clone(&clusters[leader_idx]);

        let recorder = PrometheusBuilder::new().build_recorder();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = AdminState {
            config: Arc::clone(&leader_cfg),
            storage: Arc::clone(&leader_st),
            cluster: Arc::clone(&leader_cluster),
            rabbitmq: None,
            rocketmq: None,
            bound_addrs: make_bound_addrs(addr, leader_cluster.local_raft_addr()),
            resources: Arc::new(RwLock::new(ResourcePressureSnapshot {
                disk_usage_ratio: None,
                disk_watermark: 0.85,
                process_rss_bytes: None,
                max_memory_bytes: leader_cfg.node.max_memory_bytes.as_u64(),
                backpressure_active: false,
                reason: String::new(),
            })),
            prometheus: Some(recorder.handle()),
        };
        let app = build_router(state);
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let (code, body) = send_http(addr, "GET", "/readyz", None).await;
        assert_eq!(code, 200, "readyz body: {body}");
        let ready: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(ready["status"], "ready");
        assert_eq!(ready["metadata_leader_id"], leader_id);

        let (code, _) = send_http(addr, "GET", "/metrics", None).await;
        assert_eq!(code, 200);

        // Invalid peer id 0 -> 400.
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/cluster/nodes",
            Some(r#"{"id":0,"addr":"127.0.0.1:19995"}"#),
        )
        .await;
        assert_eq!(code, 400);

        // Remove non-member -> 400.
        let (code, _) = send_http(addr, "DELETE", "/api/v1/cluster/nodes/999", None).await;
        assert_eq!(code, 400);

        // Remove a follower -> succeeds under 3-node quorum, leaving 2 live nodes with stable leader.
        let follower_id = if leader_id == 1 { 3 } else { 1 };
        let (code, body) = send_http(
            addr,
            "DELETE",
            &format!("/api/v1/cluster/nodes/{follower_id}"),
            None,
        )
        .await;
        assert_eq!(code, 200, "remove follower failed: {body}");
        assert!(body.contains("\"removed\""));

        // Add node 4 -> commits cleanly across the 2 remaining live nodes.
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/cluster/nodes",
            Some(r#"{"id":4,"addr":"127.0.0.1:19994"}"#),
        )
        .await;
        assert_eq!(code, 200, "add node 4 failed: {body}");
        assert!(body.contains("\"added\""));

        server_task.abort();
        for cl in clusters {
            cl.transfer_leadership_and_shutdown().await.unwrap();
        }
        for st in storages {
            st.shutdown().await.unwrap();
        }
        drop(dirs);
    }
}
