use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::header::{AUTHORIZATION, LOCATION, WWW_AUTHENTICATE};
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use rustmq_common::tls::TransportStream;
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::{
    AmqpError, BasicProperties, BindingDestinationType, BindingMeta, ExchangeDeclareOptions,
    ExchangeMeta, PermissionKind, PermissionMeta, PolicyMeta, PublishRequest, QueueDeclareOptions,
    QueueStatsSnapshot, RabbitMqBroker, RuntimeParameter, UserMeta, VHostMeta,
    compute_properties_key, field_table_to_json, json_value_to_field_table, reply_code,
};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

type AppState = Arc<RabbitMqBroker>;

/// Start the RabbitMQ Management HTTP API server (port 15672 by default).
pub async fn start_management_server(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "RabbitMQ Management HTTP API listener started");
    let app = build_management_router(broker);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(RustMqError::Io)
}

const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 256;
const MAX_MANAGEMENT_GET_COUNT: usize = 10_000;

struct TlsTcpListener {
    local_addr: SocketAddr,
    rx: mpsc::Receiver<(TransportStream, SocketAddr)>,
    accept_task: JoinHandle<()>,
}

impl TlsTcpListener {
    fn new(
        tcp: TcpListener,
        acceptor: TlsAcceptor,
        mut shutdown: watch::Receiver<bool>,
    ) -> io::Result<Self> {
        let local_addr = tcp.local_addr()?;
        let (tx, rx) = mpsc::channel(MAX_CONCURRENT_TLS_HANDSHAKES);
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_TLS_HANDSHAKES));

        let accept_task = tokio::spawn(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let accepted = tokio::select! {
                    biased;
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    res = tcp.accept() => res,
                };
                match accepted {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                            debug!(
                                peer = %peer_addr,
                                "dropping management HTTPS connection: concurrent TLS handshake limit reached"
                            );
                            continue;
                        };
                        let acc = acceptor.clone();
                        let tx_clone = tx.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            match tokio::time::timeout(Duration::from_secs(10), acc.accept(stream))
                                .await
                            {
                                Ok(Ok(tls_stream)) => {
                                    let _ = tx_clone
                                        .send((TransportStream::server_tls(tls_stream), peer_addr))
                                        .await;
                                }
                                Ok(Err(e)) => {
                                    debug!(
                                        peer = %peer_addr,
                                        error = %e,
                                        "management HTTPS TLS handshake failed"
                                    );
                                }
                                Err(_) => {
                                    debug!(
                                        peer = %peer_addr,
                                        "management HTTPS TLS handshake timed out"
                                    );
                                }
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "management HTTPS accept error");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            rx,
            accept_task,
        })
    }
}

impl Drop for TlsTcpListener {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl axum::serve::Listener for TlsTcpListener {
    type Io = TransportStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(conn) => conn,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

/// Start the RabbitMQ Management HTTPS (TLS) API server.
pub async fn start_management_tls_server(
    listener: TcpListener,
    tls_acceptor: TlsAcceptor,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "RabbitMQ Management HTTPS (TLS) API listener started");
    let app = build_management_router(broker);
    let tls_listener = TlsTcpListener::new(listener, tls_acceptor, shutdown.clone())?;
    axum::serve(tls_listener, app)
        .with_graceful_shutdown(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(RustMqError::Io)
}

/// Build the Axum router exposing RabbitMQ Management HTTP API endpoints.
pub fn build_management_router(broker: Arc<RabbitMqBroker>) -> Router {
    Router::new()
        // Cluster / Overview / Health
        .route("/api/overview", get(get_overview))
        .route("/api/whoami", get(get_whoami))
        .route("/api/cluster-name", get(get_cluster_name).put(put_cluster_name))
        .route("/api/nodes", get(get_nodes))
        .route("/api/extensions", get(get_extensions))
        .route("/api/definitions", get(export_definitions).post(import_definitions))
        .route("/api/aliveness-test/{vhost}", get(aliveness_test))
        .route("/api/health/checks/alarms", get(health_check_alarms))
        .route("/api/health/checks/local-alarms", get(health_check_alarms))
        // VHosts
        .route("/api/vhosts", get(list_vhosts))
        .route(
            "/api/vhosts/{vhost}",
            get(get_vhost).put(put_vhost).delete(delete_vhost),
        )
        // Exchanges
        .route("/api/exchanges", get(list_all_exchanges))
        .route("/api/exchanges/{vhost}", get(list_vhost_exchanges))
        .route(
            "/api/exchanges/{vhost}/{name}",
            get(get_exchange).put(put_exchange).delete(delete_exchange),
        )
        .route(
            "/api/exchanges/{vhost}/{name}/publish",
            post(publish_to_exchange),
        )
        .route(
            "/api/exchanges/{vhost}/{name}/bindings/source",
            get(list_exchange_source_bindings),
        )
        // Queues
        .route("/api/queues", get(list_all_queues))
        .route("/api/queues/{vhost}", get(list_vhost_queues))
        .route(
            "/api/queues/{vhost}/{name}",
            get(get_queue).put(put_queue).delete(delete_queue),
        )
        .route("/api/queues/{vhost}/{name}/contents", delete(purge_queue))
        .route("/api/queues/{vhost}/{name}/get", post(get_queue_messages))
        .route(
            "/api/queues/{vhost}/{name}/bindings",
            get(list_queue_bindings),
        )
        // Bindings
        .route("/api/bindings", get(list_all_bindings))
        .route("/api/bindings/{vhost}", get(list_vhost_bindings))
        .route(
            "/api/bindings/{vhost}/e/{source}/q/{destination}",
            get(list_queue_pair_bindings).post(create_queue_binding),
        )
        .route(
            "/api/bindings/{vhost}/e/{source}/q/{destination}/{props}",
            get(get_queue_binding).delete(delete_queue_binding),
        )
        .route(
            "/api/bindings/{vhost}/e/{source}/e/{destination}",
            get(list_exchange_pair_bindings).post(create_exchange_binding),
        )
        .route(
            "/api/bindings/{vhost}/e/{source}/e/{destination}/{props}",
            get(get_exchange_binding).delete(delete_exchange_binding),
        )
        // Live runtime objects
        .route("/api/connections", get(list_connections))
        .route(
            "/api/connections/{name}",
            get(get_connection).delete(delete_connection),
        )
        .route("/api/channels", get(list_channels))
        .route("/api/consumers", get(list_consumers))
        // Runtime Parameters (Shovel / Federation / dynamic config)
        .route("/api/parameters", get(list_all_parameters))
        .route("/api/parameters/{component}", get(list_component_parameters))
        .route(
            "/api/parameters/{component}/{vhost}",
            get(list_component_vhost_parameters),
        )
        .route(
            "/api/parameters/{component}/{vhost}/{name}",
            get(get_parameter)
                .put(put_parameter)
                .delete(delete_parameter),
        )
        // Users
        .route("/api/users", get(list_users))
        .route(
            "/api/users/{name}",
            get(get_user).put(put_user).delete(delete_user),
        )
        // Permissions
        .route("/api/permissions", get(list_permissions))
        .route(
            "/api/permissions/{vhost}/{user}",
            get(get_permission)
                .put(put_permission)
                .delete(delete_permission),
        )
        // Policies
        .route("/api/policies", get(list_all_policies))
        .route("/api/policies/{vhost}", get(list_vhost_policies))
        .route(
            "/api/policies/{vhost}/{name}",
            get(get_policy).put(put_policy).delete(delete_policy),
        )
        .with_state(broker)
}

// =========================================================================
// HTTP Basic Auth Extractor & Error Mapping
// =========================================================================

struct AuthUser(UserMeta);

impl AuthUser {
    fn has_tag(&self, tag: &str) -> bool {
        self.0.tags.iter().any(|t| t == tag)
    }

    fn is_admin(&self) -> bool {
        self.has_tag("administrator")
    }

    fn is_policymaker(&self) -> bool {
        self.is_admin() || self.has_tag("policymaker")
    }

    fn is_monitoring(&self) -> bool {
        self.is_admin() || self.has_tag("monitoring")
    }

    fn has_management_access(&self) -> bool {
        self.is_admin()
            || self.has_tag("monitoring")
            || self.has_tag("policymaker")
            || self.has_tag("management")
    }

    fn can_access_vhost(&self, broker: &RabbitMqBroker, vhost: &str) -> bool {
        self.is_monitoring() || broker.user_meta_has_vhost_access(&self.0, vhost).is_ok()
    }

    /// Strict vhost authorization without the `monitoring` read-all bypass, required for
    /// policy mutations and runtime parameter (shovel/federation secret) access.
    fn can_manage_vhost(&self, broker: &RabbitMqBroker, vhost: &str) -> bool {
        self.is_admin() || broker.user_meta_has_vhost_access(&self.0, vhost).is_ok()
    }
}

fn forbidden_response(reason: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error": "not_authorised",
            "reason": reason
        })),
    )
        .into_response()
}

fn bad_request_response(reason: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "bad_request",
            "reason": reason.into()
        })),
    )
        .into_response()
}

fn require_admin(auth: &AuthUser) -> std::result::Result<(), Response> {
    if auth.is_admin() {
        Ok(())
    } else {
        Err(forbidden_response("Not administrator user"))
    }
}

fn require_policymaker(auth: &AuthUser) -> std::result::Result<(), Response> {
    if auth.is_policymaker() {
        Ok(())
    } else {
        Err(forbidden_response("Not policymaker user"))
    }
}

fn require_monitoring(auth: &AuthUser) -> std::result::Result<(), Response> {
    if auth.is_monitoring() {
        Ok(())
    } else {
        Err(forbidden_response("Not monitoring user"))
    }
}

fn require_vhost_access(
    broker: &RabbitMqBroker,
    auth: &AuthUser,
    vhost: &str,
) -> std::result::Result<(), Response> {
    if auth.can_access_vhost(broker, vhost) {
        Ok(())
    } else {
        Err(forbidden_response(&format!(
            "User '{}' does not have access to vhost '{vhost}'",
            auth.0.name
        )))
    }
}

fn require_strict_vhost_access(
    broker: &RabbitMqBroker,
    auth: &AuthUser,
    vhost: &str,
) -> std::result::Result<(), Response> {
    if auth.can_manage_vhost(broker, vhost) {
        Ok(())
    } else {
        Err(forbidden_response(&format!(
            "User '{}' does not have management access to vhost '{vhost}'",
            auth.0.name
        )))
    }
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> std::result::Result<Self, Self::Rejection> {
        let unauthorized = || {
            let mut resp = (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "not_authorised",
                    "reason": "Not authorised"
                })),
            )
                .into_response();
            resp.headers_mut().insert(
                WWW_AUTHENTICATE,
                HeaderValue::from_static("Basic realm=\"RabbitMQ Management\""),
            );
            resp
        };

        let Some(auth_hdr) = parts.headers.get(AUTHORIZATION) else {
            return Err(unauthorized());
        };
        let Ok(auth_str) = auth_hdr.to_str() else {
            return Err(unauthorized());
        };
        let Some((scheme, encoded)) = auth_str.split_once(' ') else {
            return Err(unauthorized());
        };
        if !scheme.eq_ignore_ascii_case("basic") {
            return Err(unauthorized());
        }
        let Ok(decoded_bytes) = BASE64.decode(encoded.trim()) else {
            return Err(unauthorized());
        };
        let Ok(decoded) = String::from_utf8(decoded_bytes) else {
            return Err(unauthorized());
        };
        let Some((user, pass)) = decoded.split_once(':') else {
            return Err(unauthorized());
        };

        match state.authenticate(user, pass) {
            Some(meta) => {
                let auth_user = AuthUser(meta);
                if !auth_user.has_management_access() {
                    return Err(forbidden_response("Not management user"));
                }
                Ok(auth_user)
            }
            None => Err(unauthorized()),
        }
    }
}

fn amqp_err_response(err: AmqpError) -> Response {
    let (status, error_code) = match err.code {
        reply_code::ACCESS_REFUSED | reply_code::NOT_ALLOWED => {
            (StatusCode::FORBIDDEN, "not_authorised")
        }
        reply_code::NOT_FOUND | reply_code::INVALID_PATH => {
            (StatusCode::NOT_FOUND, "not_found")
        }
        reply_code::PRECONDITION_FAILED
        | reply_code::SYNTAX_ERROR
        | reply_code::COMMAND_INVALID => (StatusCode::BAD_REQUEST, "bad_request"),
        reply_code::RESOURCE_LOCKED => (StatusCode::CONFLICT, "conflict"),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal_server_error"),
    };
    (
        status,
        Json(json!({
            "error": error_code,
            "reason": err.text
        })),
    )
        .into_response()
}

fn not_found_response(msg: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "error": "Object Not Found",
            "reason": msg
        })),
    )
        .into_response()
}

fn normalize_exchange_name(name: &str) -> &str {
    if name == "amq.default" { "" } else { name }
}

// =========================================================================
// Overview / Cluster / Health Handlers
// =========================================================================

async fn get_overview(_auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let ov = broker.overview();
    let mut exchange_types = vec![
        json!({"name": "direct", "description": "AMQP direct exchange, as per the AMQP specification", "enabled": true}),
        json!({"name": "fanout", "description": "AMQP fanout exchange, as per the AMQP specification", "enabled": true}),
        json!({"name": "topic", "description": "AMQP topic exchange, as per the AMQP specification", "enabled": true}),
        json!({"name": "headers", "description": "AMQP headers exchange, as per the AMQP specification", "enabled": true}),
    ];
    if ov.delayed_exchange_enabled {
        exchange_types.push(json!({
            "name": "x-delayed-message",
            "description": "Delayed message exchange (built-in)",
            "enabled": true
        }));
    }
    if broker.config().enable_consistent_hash_exchange {
        exchange_types.push(json!({
            "name": "x-consistent-hash",
            "description": "Consistent hashing exchange (built-in)",
            "enabled": true
        }));
    }
    if broker.config().enable_random_exchange {
        exchange_types.push(json!({
            "name": "x-random",
            "description": "Random routing exchange (built-in)",
            "enabled": true
        }));
    }

    Json(json!({
        "management_version": "3.13.0-rustmq",
        "rabbitmq_version": "3.13.0-rustmq",
        "product_name": "RabbitMQ",
        "product_version": "3.13.0-rustmq",
        "cluster_name": ov.cluster_name,
        "node": ov.node_name,
        "exchange_types": exchange_types,
        "object_totals": {
            "consumers": ov.consumer_count,
            "queues": ov.queue_count,
            "exchanges": ov.exchange_count,
            "connections": ov.connection_count,
            "channels": ov.channel_count
        },
        "queue_totals": {
            "messages": ov.messages_total,
            "messages_ready": ov.messages_ready,
            "messages_unacknowledged": ov.messages_unacknowledged
        },
        "message_stats": {
            "publish": ov.total_published,
            "deliver_get": ov.total_delivered,
            "ack": ov.total_acked
        },
        "listeners": [
            {
                "node": ov.node_name,
                "protocol": "amqp",
                "ip_address": "::",
                "port": ov.amqp_port
            },
            {
                "node": ov.node_name,
                "protocol": "http",
                "ip_address": "::",
                "port": ov.management_port
            }
        ]
    }))
}

async fn get_whoami(AuthUser(user): AuthUser) -> Json<JsonValue> {
    Json(json!({
        "name": user.name,
        "tags": user.tags
    }))
}

async fn get_cluster_name(_auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    Json(json!({ "name": broker.cluster_name() }))
}

#[derive(Deserialize)]
struct ClusterNameBody {
    name: String,
}

async fn put_cluster_name(
    auth: AuthUser,
    State(broker): State<AppState>,
    Json(body): Json<ClusterNameBody>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    broker.set_cluster_name(body.name);
    StatusCode::NO_CONTENT.into_response()
}

async fn get_nodes(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if let Err(resp) = require_monitoring(&auth) {
        return resp;
    }
    let (mem_alarm, disk_free_alarm) = broker.resource_alarms();
    (
        StatusCode::OK,
        Json(json!([
            {
                "name": broker.node_name(),
                "type": "disc",
                "running": true,
                "mem_alarm": mem_alarm,
                "disk_free_alarm": disk_free_alarm,
                "partitions": []
            }
        ])),
    )
        .into_response()
}

async fn get_extensions(_auth: AuthUser) -> Json<JsonValue> {
    Json(json!([]))
}

async fn aliveness_test(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    match broker.aliveness_test_as(&user, &vhost).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "ok" }))).into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn health_check_alarms(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if let Err(resp) = require_monitoring(&auth) {
        return resp;
    }
    let (blocked, reason) = broker.is_blocked();
    if blocked {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "failed",
                "reason": reason
            })),
        )
            .into_response()
    } else {
        (StatusCode::OK, Json(json!({ "status": "ok" }))).into_response()
    }
}

// =========================================================================
// VHosts
// =========================================================================

async fn list_vhosts(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let vhosts: Vec<JsonValue> = broker
        .list_vhosts()
        .into_iter()
        .filter(|vh| auth.can_access_vhost(&broker, &vh.name))
        .map(vhost_to_json)
        .collect();
    Json(JsonValue::Array(vhosts))
}

async fn get_vhost(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    match broker.get_vhost(&vhost) {
        Some(vh) => (StatusCode::OK, Json(vhost_to_json(vh))).into_response(),
        None => not_found_response("Virtual host not found"),
    }
}

#[derive(Deserialize, Default)]
struct PutVHostBody {
    #[serde(default)]
    description: String,
    #[serde(default)]
    tags: Option<TagsInput>,
    #[serde(default)]
    default_queue_type: Option<String>,
    #[serde(default)]
    tracing: bool,
}

async fn put_vhost(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
    body: Option<Json<PutVHostBody>>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    let payload = body.map(|b| b.0).unwrap_or_default();
    let meta = VHostMeta {
        name: vhost,
        description: payload.description,
        tags: payload.tags.map(TagsInput::into_vec).unwrap_or_default(),
        default_queue_type: payload
            .default_queue_type
            .unwrap_or_else(|| "classic".into()),
        tracing: payload.tracing,
    };
    match broker.put_vhost(meta) {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn delete_vhost(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    match broker.delete_vhost(&vhost) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Virtual host not found"),
        Err(err) => amqp_err_response(err),
    }
}

fn vhost_to_json(vh: VHostMeta) -> JsonValue {
    json!({
        "name": vh.name,
        "description": vh.description,
        "tags": vh.tags,
        "default_queue_type": vh.default_queue_type,
        "tracing": vh.tracing
    })
}

// =========================================================================
// Exchanges
// =========================================================================

async fn list_all_exchanges(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let list: Vec<JsonValue> = broker
        .list_exchanges(None)
        .into_iter()
        .filter(|e| auth.can_access_vhost(&broker, &e.vhost))
        .map(exchange_to_json)
        .collect();
    Json(JsonValue::Array(list))
}

async fn list_vhost_exchanges(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let list: Vec<JsonValue> = broker
        .list_exchanges(Some(&vhost))
        .into_iter()
        .map(exchange_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_exchange(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    let ex_name = normalize_exchange_name(&name);
    match broker.get_exchange(&vhost, ex_name) {
        Some(ex) => (StatusCode::OK, Json(exchange_to_json(ex))).into_response(),
        None => not_found_response("Exchange not found"),
    }
}

#[derive(Deserialize, Default)]
struct PutExchangeBody {
    #[serde(rename = "type", default = "default_direct")]
    exchange_type: String,
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    auto_delete: bool,
    #[serde(default)]
    internal: bool,
    #[serde(default)]
    arguments: JsonValue,
}

fn default_direct() -> String {
    "direct".into()
}

async fn put_exchange(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    body: Option<Json<PutExchangeBody>>,
) -> Response {
    let ex_name = normalize_exchange_name(&name);
    let payload = body.map(|b| b.0).unwrap_or_default();
    let opts = ExchangeDeclareOptions {
        exchange_type: payload.exchange_type,
        passive: false,
        durable: payload.durable,
        auto_delete: payload.auto_delete,
        internal: payload.internal,
        arguments: json_value_to_field_table(&payload.arguments),
    };
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, ex_name, PermissionKind::Configure, 40, 10)
    {
        return amqp_err_response(err);
    }
    match broker.declare_exchange(None, &vhost, ex_name, opts) {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

#[derive(Deserialize, Default)]
struct DeleteExchangeQuery {
    #[serde(rename = "if-unused", default)]
    if_unused: bool,
}

async fn delete_exchange(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    Query(query): Query<DeleteExchangeQuery>,
) -> Response {
    let ex_name = normalize_exchange_name(&name);
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, ex_name, PermissionKind::Configure, 40, 20)
    {
        return amqp_err_response(err);
    }
    match broker.delete_exchange(None, &vhost, ex_name, query.if_unused) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Exchange not found"),
        Err(err) => amqp_err_response(err),
    }
}

#[derive(Deserialize)]
struct PublishBody {
    #[serde(default)]
    properties: JsonValue,
    #[serde(default)]
    routing_key: String,
    #[serde(default)]
    payload: String,
    #[serde(default = "default_string_encoding")]
    payload_encoding: String,
}

fn default_string_encoding() -> String {
    "string".into()
}

async fn publish_to_exchange(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    Json(body): Json<PublishBody>,
) -> Response {
    let ex_name = normalize_exchange_name(&name);
    let raw_bytes = match body.payload_encoding.as_str() {
        "string" => Bytes::from(body.payload.into_bytes()),
        "base64" => match BASE64.decode(body.payload.trim()) {
            Ok(b) => Bytes::from(b),
            Err(e) => {
                return bad_request_response(format!("invalid base64 payload: {e}"));
            }
        },
        other => {
            return bad_request_response(format!(
                "invalid payload_encoding '{other}'; expected 'string' or 'base64'"
            ));
        }
    };

    let props = BasicProperties::from_json(&body.properties);
    let req = PublishRequest {
        exchange: ex_name.to_owned(),
        routing_key: body.routing_key,
        mandatory: false,
        immediate: false,
        properties: props,
        body: raw_bytes,
    };

    match broker.management_publish_as(&user, &vhost, req).await {
        Ok(outcome) => (StatusCode::OK, Json(json!({ "routed": outcome.routed }))).into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn list_exchange_source_bindings(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    let ex_name = normalize_exchange_name(&name);
    let list: Vec<JsonValue> = broker
        .list_exchange_source_bindings(&vhost, ex_name)
        .into_iter()
        .map(binding_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

fn exchange_to_json(ex: ExchangeMeta) -> JsonValue {
    json!({
        "name": ex.name,
        "vhost": ex.vhost,
        "type": ex.exchange_type.as_str(),
        "durable": ex.durable,
        "auto_delete": ex.auto_delete,
        "internal": ex.internal,
        "arguments": field_table_to_json(&ex.arguments)
    })
}

// =========================================================================
// Queues
// =========================================================================

async fn list_all_queues(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let list: Vec<JsonValue> = broker
        .list_queues(None)
        .into_iter()
        .filter(|q| auth.can_access_vhost(&broker, &q.meta.vhost))
        .map(|q| queue_to_json(&broker, q))
        .collect();
    Json(JsonValue::Array(list))
}

async fn list_vhost_queues(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let list: Vec<JsonValue> = broker
        .list_queues(Some(&vhost))
        .into_iter()
        .map(|q| queue_to_json(&broker, q))
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_queue(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    match broker.get_queue_stats(&vhost, &name) {
        Some(q) => (StatusCode::OK, Json(queue_to_json(&broker, q))).into_response(),
        None => not_found_response("Queue not found"),
    }
}

#[derive(Deserialize, Default)]
struct PutQueueBody {
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    auto_delete: bool,
    #[serde(default)]
    arguments: JsonValue,
}

async fn put_queue(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    body: Option<Json<PutQueueBody>>,
) -> Response {
    let payload = body.map(|b| b.0).unwrap_or_default();
    let opts = QueueDeclareOptions {
        passive: false,
        durable: payload.durable,
        exclusive: false,
        auto_delete: payload.auto_delete,
        arguments: json_value_to_field_table(&payload.arguments),
    };
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, &name, PermissionKind::Configure, 50, 10)
    {
        return amqp_err_response(err);
    }
    match broker.declare_queue(None, None, &vhost, &name, opts) {
        Ok(_) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

#[derive(Deserialize, Default)]
struct DeleteQueueQuery {
    #[serde(rename = "if-unused", default)]
    if_unused: bool,
    #[serde(rename = "if-empty", default)]
    if_empty: bool,
}

async fn delete_queue(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    Query(query): Query<DeleteQueueQuery>,
) -> Response {
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, &name, PermissionKind::Configure, 50, 40)
    {
        return amqp_err_response(err);
    }
    match broker.delete_queue(
        None,
        None,
        &vhost,
        &name,
        query.if_unused,
        query.if_empty,
        true,
    ) {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn purge_queue(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, &name, PermissionKind::Read, 50, 30)
    {
        return amqp_err_response(err);
    }
    match broker.purge_queue(None, None, &vhost, &name) {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

#[derive(Deserialize)]
struct QueueGetBody {
    #[serde(default = "default_get_count")]
    count: usize,
    #[serde(default)]
    ackmode: Option<String>,
    #[serde(default)]
    requeue: Option<bool>,
    #[serde(default = "default_auto_encoding")]
    encoding: String,
}

fn default_get_count() -> usize {
    1
}

fn default_auto_encoding() -> String {
    "auto".into()
}

async fn get_queue_messages(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    Json(body): Json<QueueGetBody>,
) -> Response {
    let (requeue, reject) = match body.ackmode.as_deref() {
        Some("ack_requeue_true") => (true, false),
        Some("ack_requeue_false") => (false, false),
        Some("reject_requeue_true") => (true, true),
        Some("reject_requeue_false") => (false, true),
        None => (body.requeue.unwrap_or(true), false),
        Some(other) => {
            return bad_request_response(format!("unsupported ackmode '{other}'"));
        }
    };
    let count = body.count.min(MAX_MANAGEMENT_GET_COUNT);

    match broker
        .management_get_messages_as(&user, &vhost, &name, count, requeue, reject)
        .await
    {
        Ok(msgs) => {
            let items: Vec<JsonValue> = msgs
                .into_iter()
                .map(|m| {
                    let payload_bytes = m.body.len();
                    let (payload_str, payload_encoding) = if body.encoding == "base64" {
                        (BASE64.encode(&m.body), "base64")
                    } else {
                        match std::str::from_utf8(&m.body) {
                            Ok(s) => (s.to_owned(), "string"),
                            Err(_) => (BASE64.encode(&m.body), "base64"),
                        }
                    };
                    json!({
                        "payload_bytes": payload_bytes,
                        "redelivered": m.redelivered,
                        "exchange": m.exchange,
                        "routing_key": m.routing_key,
                        "message_count": m.message_count,
                        "properties": m.properties.to_json(),
                        "payload": payload_str,
                        "payload_encoding": payload_encoding
                    })
                })
                .collect();
            (StatusCode::OK, Json(JsonValue::Array(items))).into_response()
        }
        Err(err) => amqp_err_response(err),
    }
}

async fn list_queue_bindings(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    let list: Vec<JsonValue> = broker
        .list_queue_bindings(&vhost, &name)
        .into_iter()
        .map(binding_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

fn queue_to_json(broker: &RabbitMqBroker, q: QueueStatsSnapshot) -> JsonValue {
    json!({
        "name": q.meta.name,
        "vhost": q.meta.vhost,
        "node": broker.node_name(),
        "type": q.meta.queue_type.as_str(),
        "durable": q.meta.durable,
        "exclusive": q.meta.exclusive,
        "auto_delete": q.meta.auto_delete,
        "arguments": field_table_to_json(&q.meta.arguments),
        "messages": q.messages,
        "messages_ready": q.messages_ready,
        "messages_unacknowledged": q.messages_unacknowledged,
        "message_bytes_ready": q.message_bytes_ready,
        "consumers": q.consumers,
        "state": q.state,
        "message_stats": {
            "publish": q.messages_published,
            "deliver_get": q.messages_delivered + q.messages_get,
            "ack": q.messages_acked,
            "redeliver": q.messages_redelivered
        }
    })
}

// =========================================================================
// Bindings
// =========================================================================

async fn list_all_bindings(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let list: Vec<JsonValue> = broker
        .list_bindings(None)
        .into_iter()
        .filter(|b| auth.can_access_vhost(&broker, &b.vhost))
        .map(binding_to_json)
        .collect();
    Json(JsonValue::Array(list))
}

async fn list_vhost_bindings(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let list: Vec<JsonValue> = broker
        .list_bindings(Some(&vhost))
        .into_iter()
        .map(binding_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn list_queue_pair_bindings(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination)): Path<(String, String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let src = normalize_exchange_name(&source);
    let list: Vec<JsonValue> = broker
        .list_bindings(Some(&vhost))
        .into_iter()
        .filter(|b| {
            b.source == src
                && b.destination == destination
                && b.destination_type == BindingDestinationType::Queue
        })
        .map(binding_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_queue_binding(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination, props)): Path<(String, String, String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    let src = normalize_exchange_name(&source);
    match broker.list_bindings(Some(&vhost)).into_iter().find(|b| {
        b.source == src
            && b.destination == destination
            && b.destination_type == BindingDestinationType::Queue
            && b.properties_key == props
    }) {
        Some(b) => (StatusCode::OK, Json(binding_to_json(b))).into_response(),
        None => not_found_response("Binding not found"),
    }
}

async fn list_exchange_pair_bindings(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination)): Path<(String, String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let src = normalize_exchange_name(&source);
    let dst = normalize_exchange_name(&destination);
    let list: Vec<JsonValue> = broker
        .list_bindings(Some(&vhost))
        .into_iter()
        .filter(|b| {
            b.source == src
                && b.destination == dst
                && b.destination_type == BindingDestinationType::Exchange
        })
        .map(binding_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_exchange_binding(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination, props)): Path<(String, String, String, String)>,
) -> Response {
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    let src = normalize_exchange_name(&source);
    let dst = normalize_exchange_name(&destination);
    match broker.list_bindings(Some(&vhost)).into_iter().find(|b| {
        b.source == src
            && b.destination == dst
            && b.destination_type == BindingDestinationType::Exchange
            && b.properties_key == props
    }) {
        Some(b) => (StatusCode::OK, Json(binding_to_json(b))).into_response(),
        None => not_found_response("Binding not found"),
    }
}

#[derive(Deserialize, Default)]
struct CreateBindingBody {
    #[serde(default)]
    routing_key: String,
    #[serde(default)]
    arguments: JsonValue,
}

fn percent_encode_path_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn binding_created_response(routing_key: &str, args: &rustmq_core_rmq::FieldTable) -> Response {
    let props_key = compute_properties_key(routing_key, args);
    let encoded = percent_encode_path_segment(&props_key);
    match HeaderValue::from_str(&encoded) {
        Ok(loc) => (StatusCode::CREATED, [(LOCATION, loc)]).into_response(),
        Err(_) => StatusCode::CREATED.into_response(),
    }
}

async fn create_queue_binding(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination)): Path<(String, String, String)>,
    body: Option<Json<CreateBindingBody>>,
) -> Response {
    let payload = body.map(|b| b.0).unwrap_or_default();
    let src = normalize_exchange_name(&source);
    let args = json_value_to_field_table(&payload.arguments);
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, &destination, PermissionKind::Write, 50, 20)
    {
        return amqp_err_response(err);
    }
    if let Err(err) = broker.check_user_permission(&user, &vhost, src, PermissionKind::Read, 50, 20)
    {
        return amqp_err_response(err);
    }
    let resp = binding_created_response(&payload.routing_key, &args);
    match broker.bind_queue(
        None,
        None,
        &vhost,
        &destination,
        src,
        &payload.routing_key,
        args,
    ) {
        Ok(()) => resp,
        Err(err) => amqp_err_response(err),
    }
}

async fn create_exchange_binding(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination)): Path<(String, String, String)>,
    body: Option<Json<CreateBindingBody>>,
) -> Response {
    let payload = body.map(|b| b.0).unwrap_or_default();
    let src = normalize_exchange_name(&source);
    let dst = normalize_exchange_name(&destination);
    let args = json_value_to_field_table(&payload.arguments);
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, dst, PermissionKind::Write, 40, 30)
    {
        return amqp_err_response(err);
    }
    if let Err(err) = broker.check_user_permission(&user, &vhost, src, PermissionKind::Read, 40, 30)
    {
        return amqp_err_response(err);
    }
    let resp = binding_created_response(&payload.routing_key, &args);
    match broker.bind_exchange(None, &vhost, dst, src, &payload.routing_key, args) {
        Ok(()) => resp,
        Err(err) => amqp_err_response(err),
    }
}

async fn delete_queue_binding(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination, props)): Path<(String, String, String, String)>,
) -> Response {
    let src = normalize_exchange_name(&source);
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, &destination, PermissionKind::Write, 50, 50)
    {
        return amqp_err_response(err);
    }
    if let Err(err) = broker.check_user_permission(&user, &vhost, src, PermissionKind::Read, 50, 50)
    {
        return amqp_err_response(err);
    }
    match broker.delete_binding_by_props_key(
        None,
        &vhost,
        src,
        BindingDestinationType::Queue,
        &destination,
        &props,
    ) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Binding not found"),
        Err(err) => amqp_err_response(err),
    }
}

async fn delete_exchange_binding(
    AuthUser(user): AuthUser,
    State(broker): State<AppState>,
    Path((vhost, source, destination, props)): Path<(String, String, String, String)>,
) -> Response {
    let src = normalize_exchange_name(&source);
    let dst = normalize_exchange_name(&destination);
    if let Err(err) =
        broker.check_user_permission(&user, &vhost, dst, PermissionKind::Write, 40, 40)
    {
        return amqp_err_response(err);
    }
    if let Err(err) = broker.check_user_permission(&user, &vhost, src, PermissionKind::Read, 40, 40)
    {
        return amqp_err_response(err);
    }
    match broker.delete_binding_by_props_key(
        None,
        &vhost,
        src,
        BindingDestinationType::Exchange,
        dst,
        &props,
    ) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Binding not found"),
        Err(err) => amqp_err_response(err),
    }
}

fn binding_to_json(b: BindingMeta) -> JsonValue {
    json!({
        "source": b.source,
        "vhost": b.vhost,
        "destination": b.destination,
        "destination_type": b.destination_type.as_str(),
        "routing_key": b.routing_key,
        "arguments": field_table_to_json(&b.arguments),
        "properties_key": b.properties_key
    })
}

// =========================================================================
// Live Connections / Channels / Consumers
// =========================================================================

fn is_same_principal(auth: &AuthUser, user: &str, target_is_jwt: bool) -> bool {
    auth.0.name == user && auth.0.jwt.is_some() == target_is_jwt
}

async fn list_connections(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let list: Vec<JsonValue> = broker
        .list_connections()
        .into_iter()
        .filter(|c| auth.is_monitoring() || is_same_principal(&auth, &c.user, c.is_jwt))
        .map(|c| connection_to_json(&broker, c))
        .collect();
    Json(JsonValue::Array(list))
}

async fn get_connection(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    match broker.list_connections().into_iter().find(|c| c.name == name) {
        Some(c) if auth.is_monitoring() || is_same_principal(&auth, &c.user, c.is_jwt) => {
            (StatusCode::OK, Json(connection_to_json(&broker, c))).into_response()
        }
        Some(_) => forbidden_response("Not authorised to view this connection"),
        None => not_found_response("Connection not found"),
    }
}

async fn delete_connection(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let target = broker.list_connections().into_iter().find(|c| c.name == name);
    match target {
        None => not_found_response("Connection not found"),
        Some(c) if auth.is_admin() || is_same_principal(&auth, &c.user, c.is_jwt) => {
            if broker.force_close_connection_by_name(&name) {
                StatusCode::NO_CONTENT.into_response()
            } else {
                not_found_response("Connection not found")
            }
        }
        Some(_) => forbidden_response("Not authorised to close this connection"),
    }
}

fn connection_to_json(
    broker: &RabbitMqBroker,
    c: rustmq_core_rmq::ConnectionSnapshot,
) -> JsonValue {
    json!({
        "name": c.name,
        "node": broker.node_name(),
        "vhost": c.vhost,
        "user": c.user,
        "peer_host": c.peer_host,
        "peer_port": c.peer_port,
        "protocol": c.protocol,
        "channels": c.channels,
        "state": c.state,
        "connected_at": c.connected_at,
        "frame_max": c.frame_max,
        "timeout": c.heartbeat,
        "client_properties": field_table_to_json(&c.client_properties)
    })
}

async fn list_channels(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let list: Vec<JsonValue> = broker
        .list_channels()
        .into_iter()
        .filter(|ch| auth.is_monitoring() || is_same_principal(&auth, &ch.user, ch.is_jwt))
        .map(|ch| {
            json!({
                "name": ch.name,
                "node": broker.node_name(),
                "number": ch.number,
                "vhost": ch.vhost,
                "user": ch.user,
                "confirm": ch.confirm,
                "transactional": ch.transactional,
                "prefetch_count": ch.prefetch_count,
                "global_prefetch_count": ch.global_prefetch_count,
                "consumer_count": ch.consumer_count,
                "messages_unacknowledged": ch.messages_unacknowledged,
                "state": ch.state,
                "connection_details": {
                    "name": ch.connection_name
                }
            })
        })
        .collect();
    Json(JsonValue::Array(list))
}

async fn list_consumers(auth: AuthUser, State(broker): State<AppState>) -> Json<JsonValue> {
    let list: Vec<JsonValue> = broker
        .list_consumers()
        .into_iter()
        .filter(|c| auth.can_access_vhost(&broker, &c.vhost))
        .map(|c| {
            json!({
                "consumer_tag": c.consumer_tag,
                "ack_required": c.ack_required,
                "exclusive": c.exclusive,
                "prefetch_count": c.prefetch_count,
                "arguments": field_table_to_json(&c.arguments),
                "queue": {
                    "name": c.queue_name,
                    "vhost": c.vhost
                },
                "channel_details": {
                    "connection_name": c.connection_name,
                    "number": c.channel_number
                }
            })
        })
        .collect();
    Json(JsonValue::Array(list))
}

// =========================================================================
// Users, Permissions, Policies
// =========================================================================

#[derive(Deserialize)]
#[serde(untagged)]
enum TagsInput {
    Csv(String),
    List(Vec<String>),
}

impl TagsInput {
    fn into_vec(self) -> Vec<String> {
        match self {
            Self::Csv(s) => s
                .split(',')
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(ToOwned::to_owned)
                .collect(),
            Self::List(v) => v,
        }
    }
}

async fn list_users(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    let list: Vec<JsonValue> = broker.list_users().into_iter().map(user_to_json).collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_user(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    match broker.get_user(&name) {
        Some(u) => (StatusCode::OK, Json(user_to_json(u))).into_response(),
        None => not_found_response("User not found"),
    }
}

#[derive(Deserialize, Default)]
struct PutUserBody {
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    password_hash: Option<String>,
    #[serde(default)]
    tags: Option<TagsInput>,
}

async fn put_user(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<PutUserBody>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    let tags = body.tags.map(TagsInput::into_vec).unwrap_or_default();
    match broker.put_user(
        &name,
        body.password.as_deref(),
        body.password_hash.as_deref(),
        tags,
    ) {
        Ok(_) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn delete_user(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    match broker.delete_user(&name) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("User not found"),
        Err(err) => amqp_err_response(err),
    }
}

fn user_to_json(u: UserMeta) -> JsonValue {
    json!({
        "name": u.name,
        "password_hash": u.password_hash,
        "hashing_algorithm": u.hashing_algorithm,
        "tags": u.tags
    })
}

async fn list_permissions(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    let list: Vec<JsonValue> = broker
        .list_permissions()
        .into_iter()
        .map(perm_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_permission(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, user)): Path<(String, String)>,
) -> Response {
    if !auth.is_admin() && (auth.0.jwt.is_some() || auth.0.name != user) {
        return forbidden_response("Not administrator user");
    }
    match broker.get_permission(&vhost, &user) {
        Some(p) => (StatusCode::OK, Json(perm_to_json(p))).into_response(),
        None => not_found_response("Permission not found"),
    }
}

#[derive(Deserialize)]
struct PutPermissionBody {
    configure: String,
    write: String,
    read: String,
}

async fn put_permission(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, user)): Path<(String, String)>,
    Json(body): Json<PutPermissionBody>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    let perm = PermissionMeta {
        user,
        vhost,
        configure: body.configure,
        write: body.write,
        read: body.read,
    };
    match broker.set_permission(perm) {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn delete_permission(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, user)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    match broker.delete_permission(&vhost, &user) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Permission not found"),
        Err(err) => amqp_err_response(err),
    }
}

fn perm_to_json(p: PermissionMeta) -> JsonValue {
    json!({
        "user": p.user,
        "vhost": p.vhost,
        "configure": p.configure,
        "write": p.write,
        "read": p.read
    })
}

async fn list_all_policies(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if !auth.is_policymaker() && !auth.is_monitoring() {
        return forbidden_response("Not policymaker or monitoring user");
    }
    let list: Vec<JsonValue> = broker
        .list_policies(None)
        .into_iter()
        .filter(|p| auth.can_access_vhost(&broker, &p.vhost))
        .map(policy_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn list_vhost_policies(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(vhost): Path<String>,
) -> Response {
    if !auth.is_policymaker() && !auth.is_monitoring() {
        return forbidden_response("Not policymaker or monitoring user");
    }
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let list: Vec<JsonValue> = broker
        .list_policies(Some(&vhost))
        .into_iter()
        .map(policy_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_policy(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if !auth.is_policymaker() && !auth.is_monitoring() {
        return forbidden_response("Not policymaker or monitoring user");
    }
    if let Err(resp) = require_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    match broker.get_policy(&vhost, &name) {
        Some(p) => (StatusCode::OK, Json(policy_to_json(p))).into_response(),
        None => not_found_response("Policy not found"),
    }
}

#[derive(Deserialize)]
struct PutPolicyBody {
    pattern: String,
    #[serde(rename = "apply-to", default = "default_apply_all")]
    apply_to: String,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    definition: BTreeMap<String, JsonValue>,
}

fn default_apply_all() -> String {
    "all".into()
}

async fn put_policy(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
    Json(body): Json<PutPolicyBody>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    if let Err(resp) = require_strict_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    let policy = PolicyMeta {
        vhost,
        name,
        pattern: body.pattern,
        apply_to: body.apply_to,
        priority: body.priority,
        definition: body.definition,
    };
    match broker.put_policy(policy) {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

async fn delete_policy(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    if let Err(resp) = require_strict_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    match broker.delete_policy(&vhost, &name) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Policy not found"),
        Err(err) => amqp_err_response(err),
    }
}

fn policy_to_json(p: PolicyMeta) -> JsonValue {
    json!({
        "vhost": p.vhost,
        "name": p.name,
        "pattern": p.pattern,
        "apply-to": p.apply_to,
        "priority": p.priority,
        "definition": p.definition
    })
}

// =========================================================================
// Runtime Parameters (/api/parameters)
// =========================================================================

async fn list_all_parameters(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    let list: Vec<JsonValue> = broker
        .list_parameters(None, None)
        .into_iter()
        .filter(|p| auth.can_manage_vhost(&broker, &p.vhost))
        .map(param_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn list_component_parameters(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path(component): Path<String>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    let list: Vec<JsonValue> = broker
        .list_parameters(Some(&component), None)
        .into_iter()
        .filter(|p| auth.can_manage_vhost(&broker, &p.vhost))
        .map(param_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn list_component_vhost_parameters(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((component, vhost)): Path<(String, String)>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    if let Err(resp) = require_strict_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if broker.get_vhost(&vhost).is_none() {
        return not_found_response("Virtual host not found");
    }
    let list: Vec<JsonValue> = broker
        .list_parameters(Some(&component), Some(&vhost))
        .into_iter()
        .map(param_to_json)
        .collect();
    (StatusCode::OK, Json(JsonValue::Array(list))).into_response()
}

async fn get_parameter(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((component, vhost, name)): Path<(String, String, String)>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    if let Err(resp) = require_strict_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    match broker.get_parameter(&component, &vhost, &name) {
        Some(p) => (StatusCode::OK, Json(param_to_json(p))).into_response(),
        None => not_found_response("Parameter not found"),
    }
}

#[derive(Deserialize)]
struct PutParameterBody {
    value: JsonValue,
}

async fn put_parameter(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((component, vhost, name)): Path<(String, String, String)>,
    Json(body): Json<PutParameterBody>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    if let Err(resp) = require_strict_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    if matches!(component.as_str(), "shovel" | "federation-upstream")
        && let Err(resp) = validate_link_parameter_vhost_scope(&broker, &auth, &vhost, &body.value)
    {
        return resp;
    }
    let param = RuntimeParameter {
        component,
        vhost,
        name,
        value: body.value,
    };
    match broker.put_parameter(param) {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(err) => amqp_err_response(err),
    }
}

fn validate_link_parameter_vhost_scope(
    broker: &RabbitMqBroker,
    auth: &AuthUser,
    param_vhost: &str,
    value: &JsonValue,
) -> std::result::Result<(), Response> {
    let Some(obj) = value.as_object() else {
        return Ok(());
    };
    let mut uris = Vec::new();
    for key in ["src-uri", "src_uri", "dest-uri", "dest_uri", "uri"] {
        match obj.get(key) {
            Some(JsonValue::String(s)) => uris.push(s.as_str()),
            Some(JsonValue::Array(arr)) => {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        uris.push(s);
                    }
                }
            }
            _ => {}
        }
    }
    for raw_uri in uris {
        if let Ok(crate::shovel_federation::AmqpEndpoint::Local {
            vhost: Some(target_vh),
        }) = crate::shovel_federation::parse_amqp_uri(raw_uri)
            && target_vh != param_vhost
        {
            if !auth.has_tag("administrator") {
                return Err(forbidden_response(
                    "Cross-vhost local shovel/federation URIs require administrator tag",
                ));
            }
            require_strict_vhost_access(broker, auth, &target_vh)?;
        }
    }
    Ok(())
}

async fn delete_parameter(
    auth: AuthUser,
    State(broker): State<AppState>,
    Path((component, vhost, name)): Path<(String, String, String)>,
) -> Response {
    if let Err(resp) = require_policymaker(&auth) {
        return resp;
    }
    if let Err(resp) = require_strict_vhost_access(&broker, &auth, &vhost) {
        return resp;
    }
    match broker.delete_parameter(&component, &vhost, &name) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_response("Parameter not found"),
        Err(err) => amqp_err_response(err),
    }
}

fn param_to_json(p: RuntimeParameter) -> JsonValue {
    json!({
        "component": p.component,
        "vhost": p.vhost,
        "name": p.name,
        "value": p.value
    })
}

// =========================================================================
// Full Broker Definitions Export & Idempotent Import (/api/definitions)
// =========================================================================

fn is_builtin_exchange_name(name: &str) -> bool {
    matches!(
        name,
        "" | "amq.direct" | "amq.fanout" | "amq.topic" | "amq.headers" | "amq.match"
    )
}

async fn export_definitions(auth: AuthUser, State(broker): State<AppState>) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    let users: Vec<JsonValue> = broker.list_users().into_iter().map(user_to_json).collect();
    let vhosts: Vec<JsonValue> = broker.list_vhosts().into_iter().map(vhost_to_json).collect();
    let permissions: Vec<JsonValue> = broker
        .list_permissions()
        .into_iter()
        .map(perm_to_json)
        .collect();
    let parameters: Vec<JsonValue> = broker
        .list_parameters(None, None)
        .into_iter()
        .map(param_to_json)
        .collect();
    let policies: Vec<JsonValue> = broker
        .list_policies(None)
        .into_iter()
        .map(policy_to_json)
        .collect();
    let exchanges: Vec<JsonValue> = broker
        .list_exchanges(None)
        .into_iter()
        .filter(|e| !is_builtin_exchange_name(&e.name))
        .map(exchange_to_json)
        .collect();
    let all_queues = broker.list_queues(None);
    let exclusive_queues: std::collections::HashSet<(String, String)> = all_queues
        .iter()
        .filter(|q| q.meta.exclusive)
        .map(|q| (q.meta.vhost.clone(), q.meta.name.clone()))
        .collect();
    let queues: Vec<JsonValue> = all_queues
        .into_iter()
        .filter(|q| !q.meta.exclusive)
        .map(|q| {
            json!({
                "name": q.meta.name,
                "vhost": q.meta.vhost,
                "durable": q.meta.durable,
                "auto_delete": q.meta.auto_delete,
                "arguments": field_table_to_json(&q.meta.arguments)
            })
        })
        .collect();
    let bindings: Vec<JsonValue> = broker
        .list_explicit_bindings(None)
        .into_iter()
        .filter(|b| {
            !(b.destination_type == rustmq_core_rmq::BindingDestinationType::Queue
                && exclusive_queues.contains(&(b.vhost.clone(), b.destination.clone())))
        })
        .map(binding_to_json)
        .collect();

    (
        StatusCode::OK,
        Json(json!({
            "rabbit_version": "3.13.0-rustmq",
            "rabbitmq_version": "3.13.0-rustmq",
            "product_name": "RabbitMQ",
            "product_version": "3.13.0-rustmq",
            "users": users,
            "vhosts": vhosts,
            "permissions": permissions,
            "parameters": parameters,
            "policies": policies,
            "exchanges": exchanges,
            "queues": queues,
            "bindings": bindings
        })),
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct ImportDefinitionsBody {
    #[serde(default)]
    vhosts: Vec<ImportVHost>,
    #[serde(default)]
    users: Vec<ImportUser>,
    #[serde(default)]
    permissions: Vec<ImportPermission>,
    #[serde(default)]
    parameters: Vec<ImportParameter>,
    #[serde(default)]
    policies: Vec<ImportPolicy>,
    #[serde(default)]
    exchanges: Vec<ImportExchange>,
    #[serde(default)]
    queues: Vec<ImportQueue>,
    #[serde(default)]
    bindings: Vec<ImportBinding>,
}

#[derive(Deserialize)]
struct ImportVHost {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    tags: Option<TagsInput>,
    #[serde(default)]
    default_queue_type: Option<String>,
    #[serde(default)]
    tracing: bool,
}

#[derive(Deserialize)]
struct ImportUser {
    name: String,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    password_hash: Option<String>,
    #[serde(default)]
    tags: Option<TagsInput>,
}

#[derive(Deserialize)]
struct ImportPermission {
    user: String,
    vhost: String,
    configure: String,
    write: String,
    read: String,
}

#[derive(Deserialize)]
struct ImportParameter {
    component: String,
    vhost: String,
    name: String,
    value: JsonValue,
}

#[derive(Deserialize)]
struct ImportPolicy {
    vhost: String,
    name: String,
    pattern: String,
    #[serde(rename = "apply-to", default = "default_apply_all")]
    apply_to: String,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    definition: BTreeMap<String, JsonValue>,
}

#[derive(Deserialize)]
struct ImportExchange {
    name: String,
    vhost: String,
    #[serde(rename = "type", default = "default_direct")]
    exchange_type: String,
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    auto_delete: bool,
    #[serde(default)]
    internal: bool,
    #[serde(default)]
    arguments: JsonValue,
}

#[derive(Deserialize)]
struct ImportQueue {
    name: String,
    vhost: String,
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    auto_delete: bool,
    #[serde(default)]
    arguments: JsonValue,
}

#[derive(Deserialize)]
struct ImportBinding {
    source: String,
    vhost: String,
    destination: String,
    destination_type: String,
    #[serde(default)]
    routing_key: String,
    #[serde(default)]
    arguments: JsonValue,
}

async fn import_definitions(
    auth: AuthUser,
    State(broker): State<AppState>,
    Json(def): Json<ImportDefinitionsBody>,
) -> Response {
    if let Err(resp) = require_admin(&auth) {
        return resp;
    }
    for vh in def.vhosts {
        let meta = VHostMeta {
            name: vh.name,
            description: vh.description,
            tags: vh.tags.map(TagsInput::into_vec).unwrap_or_default(),
            default_queue_type: vh.default_queue_type.unwrap_or_else(|| "classic".into()),
            tracing: vh.tracing,
        };
        if let Err(err) = broker.put_vhost(meta) {
            return amqp_err_response(err);
        }
    }

    for u in def.users {
        let tags = u.tags.map(TagsInput::into_vec).unwrap_or_default();
        if let Err(err) = broker.put_user(
            &u.name,
            u.password.as_deref(),
            u.password_hash.as_deref(),
            tags,
        ) {
            return amqp_err_response(err);
        }
    }

    for p in def.permissions {
        let perm = PermissionMeta {
            user: p.user,
            vhost: p.vhost,
            configure: p.configure,
            write: p.write,
            read: p.read,
        };
        if let Err(err) = broker.set_permission(perm) {
            return amqp_err_response(err);
        }
    }

    for param in def.parameters {
        let rp = RuntimeParameter {
            component: param.component,
            vhost: param.vhost,
            name: param.name,
            value: param.value,
        };
        if let Err(err) = broker.put_parameter(rp) {
            return amqp_err_response(err);
        }
    }

    for pol in def.policies {
        let meta = PolicyMeta {
            vhost: pol.vhost,
            name: pol.name,
            pattern: pol.pattern,
            apply_to: pol.apply_to,
            priority: pol.priority,
            definition: pol.definition,
        };
        if let Err(err) = broker.put_policy(meta) {
            return amqp_err_response(err);
        }
    }

    for ex in def.exchanges {
        if is_builtin_exchange_name(&ex.name) {
            continue;
        }
        let opts = ExchangeDeclareOptions {
            exchange_type: ex.exchange_type,
            passive: false,
            durable: ex.durable,
            auto_delete: ex.auto_delete,
            internal: ex.internal,
            arguments: json_value_to_field_table(&ex.arguments),
        };
        if let Err(err) = broker.declare_exchange(None, &ex.vhost, &ex.name, opts) {
            return amqp_err_response(err);
        }
    }

    for q in def.queues {
        let opts = QueueDeclareOptions {
            passive: false,
            durable: q.durable,
            exclusive: false,
            auto_delete: q.auto_delete,
            arguments: json_value_to_field_table(&q.arguments),
        };
        if let Err(err) = broker.declare_queue(None, None, &q.vhost, &q.name, opts) {
            return amqp_err_response(err);
        }
    }

    for b in def.bindings {
        if b.source.is_empty() {
            continue;
        }
        let args = json_value_to_field_table(&b.arguments);
        let res = match b.destination_type.as_str() {
            "exchange" => {
                broker.bind_exchange(None, &b.vhost, &b.destination, &b.source, &b.routing_key, args)
            }
            _ => broker.bind_queue(
                None,
                None,
                &b.vhost,
                &b.destination,
                &b.source,
                &b.routing_key,
                args,
            ),
        };
        if let Err(err) = res {
            return amqp_err_response(err);
        }
    }

    StatusCode::NO_CONTENT.into_response()
}
