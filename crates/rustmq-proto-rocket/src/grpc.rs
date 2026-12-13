//! RocketMQ 5.x gRPC Proxy Server (`apache.rocketmq.v2.MessagingService`, default port `8081`).

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use futures::{Stream, StreamExt};
use prost_types::{Duration as ProtoDuration, Timestamp as ProtoTimestamp};
use rustmq_common::{Result, RustMqError, crc32, now_millis};
use rustmq_core_rocket::constants::{
    PERM_READ, PERM_WRITE, PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS, PROPERTY_CORRELATION_ID,
    PROPERTY_DELAY_TIME_LEVEL, PROPERTY_DLQ_ORIGIN_MESSAGE_ID, PROPERTY_DLQ_ORIGIN_TOPIC,
    PROPERTY_FIRST_POP_TIME, PROPERTY_INNER_MULTI_DISPATCH, PROPERTY_KEYS,
    PROPERTY_MAX_RECONSUME_TIMES, PROPERTY_MESSAGE_REPLY_TO_CLIENT, PROPERTY_MESSAGE_TYPE,
    PROPERTY_ORIGIN_MESSAGE_ID, PROPERTY_POP_CK, PROPERTY_PRODUCER_GROUP, PROPERTY_REAL_QUEUE_ID,
    PROPERTY_REAL_TOPIC, PROPERTY_RECONSUME_TIME, PROPERTY_RETRY_TOPIC, PROPERTY_SHARDING_KEY,
    PROPERTY_TAGS, PROPERTY_TIMER_DELAY_MS, PROPERTY_TIMER_DELAY_SEC, PROPERTY_TIMER_DELIVER_MS,
    PROPERTY_TIMER_DEQUEUE_MS, PROPERTY_TIMER_ENQUEUE_MS, PROPERTY_TRANSACTION_ID,
    PROPERTY_TRANSACTION_PREPARED, PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET,
    PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, SYS_FLAG_COMPRESSED,
    SYS_FLAG_TRANSACTION_COMMIT_TYPE, SYS_FLAG_TRANSACTION_PREPARED_TYPE,
    SYS_FLAG_TRANSACTION_TYPE_MASK, split_namespace,
};
use rustmq_core_rocket::{
    BrokerError, ClientHeartbeat, ConsumerGroupHeartbeat, EndTransactionRequest as CoreEndTxReq,
    MessageExt, PopMessageRequest, PutMessageRequest, RocketMqBroker, SubscriptionFilter,
    TopicConfig, TransactionCommitState, java_string_hash_code, parse_grpc_v2_authorization,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_rustls::TlsAcceptor;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataMap;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status as TonicStatus, Streaming};
use tracing::{debug, info};
use uuid::Uuid;

#[allow(clippy::all)]
pub mod proto {
    tonic::include_proto!("apache.rocketmq.v2");
}

use proto::messaging_service_server::{MessagingService, MessagingServiceServer};
use proto::{
    AckMessageRequest, AckMessageResponse, AckMessageResultEntry, Address, AddressScheme,
    Assignment, Broker as ProtoBroker, ChangeInvisibleDurationRequest,
    ChangeInvisibleDurationResponse, ClientType, Code, Digest, DigestType, Encoding,
    EndTransactionRequest, EndTransactionResponse, Endpoints, ExponentialBackoff, FilterType,
    ForwardMessageToDeadLetterQueueRequest, ForwardMessageToDeadLetterQueueResponse,
    HeartbeatRequest, HeartbeatResponse, Message as ProtoMessage, MessageQueue as ProtoQueue,
    MessageType, NotifyClientTerminationRequest, NotifyClientTerminationResponse, Permission,
    QueryAssignmentRequest, QueryAssignmentResponse, QueryRouteRequest, QueryRouteResponse,
    ReceiveMessageRequest, ReceiveMessageResponse, RecoverOrphanedTransactionCommand, Resource,
    RetryPolicy, SendMessageRequest, SendMessageResponse, SendResultEntry, Settings,
    Status as ProtoStatus, SystemProperties, TelemetryCommand, TransactionResolution,
    receive_message_response, retry_policy, settings, telemetry_command,
};

struct TcpListenerIncoming {
    listener: TcpListener,
}

impl Stream for TcpListenerIncoming {
    type Item = std::io::Result<TcpStream>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.listener.poll_accept(cx) {
            Poll::Ready(Ok((stream, _peer))) => {
                let _ = stream.set_nodelay(true);
                Poll::Ready(Some(Ok(stream)))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
            Poll::Pending => Poll::Pending,
        }
    }
}

enum MaybeTlsStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl Connected for MaybeTlsStream {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        match self {
            Self::Plain(s) => s.connect_info(),
            Self::Tls(s) => s.get_ref().0.connect_info(),
        }
    }
}

impl AsyncRead for MaybeTlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MaybeTlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

fn build_ephemeral_h2_tls_acceptor(local_addr: SocketAddr) -> Result<TlsAcceptor> {
    rustmq_common::tls::ensure_crypto_provider();
    let mut sans = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];
    let ip_str = local_addr.ip().to_string();
    if !sans.contains(&ip_str) {
        sans.push(ip_str);
    }
    let certified = rcgen::generate_simple_self_signed(sans).map_err(|e| {
        RustMqError::Config(format!("failed to generate ephemeral gRPC TLS cert: {e}"))
    })?;
    let cert_der = tokio_rustls::rustls::pki_types::CertificateDer::from(
        certified.cert.der().to_vec(),
    );
    let key_der = tokio_rustls::rustls::pki_types::PrivateKeyDer::try_from(
        certified.signing_key.serialize_der(),
    )
    .map_err(|e| RustMqError::Config(format!("failed to serialize ephemeral gRPC TLS key: {e}")))?;

    #[allow(deprecated)]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let mut cfg = tokio_rustls::rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| RustMqError::Config(format!("invalid ephemeral gRPC TLS protocol version: {e}")))?
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .map_err(|e| RustMqError::Config(format!("invalid ephemeral gRPC TLS config: {e}")))?;
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

/// Runs the RocketMQ 5.x gRPC Proxy (`apache.rocketmq.v2.MessagingService`) on `listener`
/// until `shutdown` signals `true`.
///
/// Matches Apache RocketMQ 5.x Proxy `OptionalSslHandler` by peeking the first byte of each
/// accepted socket: TLS ClientHello (`0x16`) is upgraded with an ephemeral ALPN `h2` certificate
/// (supporting Go v5 SDK's default `EnableSsl = true`), while plaintext connections speak h2c.
pub async fn start_grpc_proxy(
    listener: TcpListener,
    broker: Arc<RocketMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    let tls_acceptor = build_ephemeral_h2_tls_acceptor(local_addr)?;
    info!(
        addr = %local_addr,
        tls = "auto(h2c+h2)",
        "RocketMQ 5.x gRPC Proxy listening"
    );

    let service = RocketMqGrpcService {
        broker,
        listen_addr: local_addr,
        fifo_groups: Arc::new(DashMap::new()),
        client_cancel: Arc::new(DashMap::new()),
        stream_seq: Arc::new(AtomicU64::new(1)),
        shutdown: shutdown.clone(),
    };

    let (conn_tx, conn_rx) = mpsc::channel::<std::io::Result<MaybeTlsStream>>(256);
    let handshake_sem = Arc::new(Semaphore::new(256));
    let mut accept_shutdown = shutdown.clone();
    let accept_task = tokio::spawn(async move {
        loop {
            let (stream, _peer) = tokio::select! {
                res = listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(e) => {
                        let _ = conn_tx.send(Err(e)).await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                },
                res = accept_shutdown.changed() => {
                    if res.is_err() || *accept_shutdown.borrow() {
                        break;
                    }
                    continue;
                }
            };
            let _ = stream.set_nodelay(true);
            let Ok(permit) = Arc::clone(&handshake_sem).try_acquire_owned() else {
                continue;
            };
            let acceptor = tls_acceptor.clone();
            let tx = conn_tx.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let mut first_byte = [0u8; 1];
                let peek_res =
                    tokio::time::timeout(Duration::from_secs(5), stream.peek(&mut first_byte))
                        .await;
                let Ok(Ok(n)) = peek_res else {
                    return;
                };
                if n == 0 {
                    return;
                }
                if first_byte[0] == 0x16 {
                    if let Ok(Ok(tls_stream)) =
                        tokio::time::timeout(Duration::from_secs(5), acceptor.accept(stream)).await
                    {
                        let _ = tx.send(Ok(MaybeTlsStream::Tls(Box::new(tls_stream)))).await;
                    }
                } else {
                    let _ = tx.send(Ok(MaybeTlsStream::Plain(stream))).await;
                }
            });
        }
    });

    let serve_res = Server::builder()
        .http2_adaptive_window(Some(true))
        .initial_connection_window_size(Some(4 * 1024 * 1024))
        .initial_stream_window_size(Some(2 * 1024 * 1024))
        .add_service(
            MessagingServiceServer::new(service)
                .max_decoding_message_size(64 * 1024 * 1024),
        )
        .serve_with_incoming_shutdown(ReceiverStream::new(conn_rx), async move {
            let _ = shutdown.wait_for(|v| *v).await;
        })
        .await;

    accept_task.abort();
    let _ = accept_task.await;

    serve_res.map_err(|e| RustMqError::Io(std::io::Error::other(format!("gRPC proxy error: {e}"))))?;

    info!(addr = %local_addr, "RocketMQ 5.x gRPC Proxy stopped");
    Ok(())
}

/// Runs the RocketMQ 5.x gRPC Proxy over TLS/mTLS (`tonic::transport::ServerTlsConfig`) on `listener`
/// until `shutdown` signals `true`.
pub async fn start_grpc_proxy_tls(
    listener: TcpListener,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    client_ca_pem: Option<Vec<u8>>,
    broker: Arc<RocketMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    rustmq_common::tls::ensure_crypto_provider();
    let local_addr = listener.local_addr()?;
    let mtls = client_ca_pem.is_some();
    info!(addr = %local_addr, tls = true, mtls, "RocketMQ 5.x gRPC Proxy listening");

    let identity = Identity::from_pem(cert_pem, key_pem);
    let mut tls_config = ServerTlsConfig::new().identity(identity);
    if let Some(ca_pem) = client_ca_pem {
        tls_config = tls_config.client_ca_root(Certificate::from_pem(ca_pem));
    }

    let service = RocketMqGrpcService {
        broker,
        listen_addr: local_addr,
        fifo_groups: Arc::new(DashMap::new()),
        client_cancel: Arc::new(DashMap::new()),
        stream_seq: Arc::new(AtomicU64::new(1)),
        shutdown: shutdown.clone(),
    };

    Server::builder()
        .http2_adaptive_window(Some(true))
        .initial_connection_window_size(Some(4 * 1024 * 1024))
        .initial_stream_window_size(Some(2 * 1024 * 1024))
        .tls_config(tls_config)
        .map_err(|e| RustMqError::Config(format!("invalid gRPC TLS config: {e}")))?
        .add_service(
            MessagingServiceServer::new(service)
                .max_decoding_message_size(64 * 1024 * 1024),
        )
        .serve_with_incoming_shutdown(TcpListenerIncoming { listener }, async move {
            let _ = shutdown.wait_for(|v| *v).await;
        })
        .await
        .map_err(|e| RustMqError::Io(std::io::Error::other(format!("gRPC TLS proxy error: {e}"))))?;

    info!(addr = %local_addr, "RocketMQ 5.x gRPC Proxy (TLS) stopped");
    Ok(())
}

const MAX_GRPC_SEND_BATCH_SIZE: usize = 256;
const MAX_GRPC_BODY_SIZE: usize = 4 * 1024 * 1024;
const MAX_GRPC_FIFO_GROUPS_PER_STREAM: usize = 256;
const MAX_CLIENT_CANCEL_ENTRIES: usize = 16_384;
const CLIENT_TERMINATED_TOMBSTONE_TTL: Duration = Duration::from_secs(30);
const PROPERTY_TRACE_CONTEXT: &str = "TRACE_CONTEXT";

struct RocketMqGrpcService {
    broker: Arc<RocketMqBroker>,
    listen_addr: SocketAddr,
    /// Per-group active Telemetry stream FIFO preferences (`stream_id -> fifo`).
    /// Removing a stream on disconnect guarantees stale `fifo=false` never permanently shadows
    /// broker-configured orderly groups or topics.
    fifo_groups: Arc<DashMap<String, HashMap<u64, bool>>>,
    /// Per-`client_id` cancellation channels + last-update timestamp signalled by
    /// `NotifyClientTermination` so both in-flight and late-racing `ReceiveMessage` long-poll
    /// tasks abort immediately during PushConsumer shutdown.
    client_cancel: Arc<DashMap<String, (watch::Sender<bool>, Instant)>>,
    stream_seq: Arc<AtomicU64>,
    shutdown: watch::Receiver<bool>,
}

impl RocketMqGrpcService {
    fn extract_grpc_acl_creds(metadata: &MetadataMap) -> std::result::Result<(String, String, String), BrokerError> {
        let auth_hdr = metadata
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| BrokerError::AuthFailed("missing authorization metadata header".into()))?;
        let (access_key, sig_hex) = parse_grpc_v2_authorization(auth_hdr)
            .ok_or_else(|| BrokerError::AuthFailed("malformed MQv2-HMAC-SHA1 authorization header".into()))?;
        let date_time = metadata
            .get("x-mq-date-time")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| BrokerError::AuthFailed("missing x-mq-date-time metadata header".into()))?;
        Ok((access_key, date_time.to_string(), sig_hex))
    }

    fn authorize_grpc(
        &self,
        metadata: &MetadataMap,
        topic: Option<&str>,
        group: Option<&str>,
        need_pub: bool,
        need_sub: bool,
    ) -> std::result::Result<(), ProtoStatus> {
        if !self.broker.acl_enabled() {
            return Ok(());
        }
        let (ak, dt, sig) = Self::extract_grpc_acl_creds(metadata).map_err(broker_err_to_status)?;
        self.broker
            .authorize_grpc_acl(&ak, &dt, &sig, topic, group, need_pub, need_sub)
            .map_err(broker_err_to_status)
    }

    fn authorize_grpc_route(
        &self,
        metadata: &MetadataMap,
        topic: &str,
    ) -> std::result::Result<(), ProtoStatus> {
        if !self.broker.acl_enabled() {
            return Ok(());
        }
        let (ak, dt, sig) = Self::extract_grpc_acl_creds(metadata).map_err(broker_err_to_status)?;
        self.broker
            .authorize_grpc_route_acl(&ak, &dt, &sig, topic)
            .map_err(broker_err_to_status)
    }

    fn qualify_resource(&self, res: Option<&Resource>) -> String {
        match res {
            Some(r) if !r.name.is_empty() => {
                self.broker.qualify_resource(&r.resource_namespace, &r.name)
            }
            _ => String::new(),
        }
    }

    fn is_fifo_consumption(&self, qualified_group: &str, qualified_topic: &str) -> bool {
        if let Some(streams) = self.fifo_groups.get(qualified_group)
            && streams.values().any(|&fifo| fifo)
        {
            return true;
        }
        if self
            .broker
            .get_subscription_group(qualified_group)
            .is_some_and(|g| g.consume_message_orderly)
        {
            return true;
        }
        self.broker
            .get_topic(qualified_topic)
            .is_some_and(|t| t.order)
    }

    fn build_message_queues(
        &self,
        resource: &Resource,
        topic_cfg: &TopicConfig,
    ) -> Vec<ProtoQueue> {
        let topic_can_read = (topic_cfg.perm & PERM_READ) != 0;
        let topic_can_write = (topic_cfg.perm & PERM_WRITE) != 0;
        let accept_types = vec![
            MessageType::Normal as i32,
            MessageType::Fifo as i32,
            MessageType::Delay as i32,
            MessageType::Transaction as i32,
        ];

        let mut queues = Vec::new();
        for ep in self.broker.cluster_brokers() {
            let endpoints = parse_endpoints(&ep.grpc_addr, self.listen_addr);
            let proto_broker = ProtoBroker {
                name: ep.broker_name,
                id: ep.broker_id as i32,
                endpoints: Some(endpoints),
            };
            let q_count = topic_cfg.read_queue_nums.max(topic_cfg.write_queue_nums).max(1);
            for qid in 0..q_count as i32 {
                let can_read = topic_can_read && (qid as u32) < topic_cfg.read_queue_nums;
                let can_write = topic_can_write && (qid as u32) < topic_cfg.write_queue_nums;
                let perm = match (can_read, can_write) {
                    (true, true) => Permission::ReadWrite,
                    (true, false) => Permission::Read,
                    (false, true) => Permission::Write,
                    (false, false) => Permission::None,
                };
                queues.push(ProtoQueue {
                    topic: Some(resource.clone()),
                    id: qid,
                    permission: perm as i32,
                    broker: Some(proto_broker.clone()),
                    accept_message_types: accept_types.clone(),
                });
            }
        }
        queues
    }
}

#[tonic::async_trait]
impl MessagingService for RocketMqGrpcService {
    type ReceiveMessageStream = ReceiverStream<std::result::Result<ReceiveMessageResponse, TonicStatus>>;
    type TelemetryStream = ReceiverStream<std::result::Result<TelemetryCommand, TonicStatus>>;

    async fn query_route(
        &self,
        request: Request<QueryRouteRequest>,
    ) -> std::result::Result<Response<QueryRouteResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let Some(topic_res) = req.topic.filter(|t| !t.name.is_empty()) else {
            return Ok(Response::new(QueryRouteResponse {
                status: Some(status(Code::IllegalTopic, "topic name cannot be empty")),
                message_queues: Vec::new(),
            }));
        };

        let qualified_topic = self.qualify_resource(Some(&topic_res));
        if let Err(st) = self.authorize_grpc_route(&metadata, &qualified_topic) {
            return Ok(Response::new(QueryRouteResponse {
                status: Some(st),
                message_queues: Vec::new(),
            }));
        }
        match self.broker.ensure_topic_for_route(&qualified_topic) {
            Ok(cfg) => {
                let message_queues = self.build_message_queues(&topic_res, &cfg);
                Ok(Response::new(QueryRouteResponse {
                    status: Some(ok_status()),
                    message_queues,
                }))
            }
            Err(e) => Ok(Response::new(QueryRouteResponse {
                status: Some(broker_err_to_status(e)),
                message_queues: Vec::new(),
            })),
        }
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> std::result::Result<Response<HeartbeatResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let client_id = extract_client_id(&request);
        if !client_id.is_empty() {
            self.client_cancel
                .remove_if(&client_id, |_, (tx, _)| *tx.borrow());
        }
        let peer_addr = request
            .remote_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|| "127.0.0.1:0".to_string());
        let req = request.into_inner();
        let group_name = self.qualify_resource(req.group.as_ref());
        let is_producer = matches!(ClientType::try_from(req.client_type), Ok(ClientType::Producer));
        let has_group = !group_name.is_empty();
        if let Err(st) = self.authorize_grpc(
            &metadata,
            None,
            has_group.then_some(group_name.as_str()),
            is_producer && has_group,
            !is_producer && has_group,
        ) {
            return Ok(Response::new(HeartbeatResponse { status: Some(st) }));
        }

        let (producer_groups, consumer_groups) = match ClientType::try_from(req.client_type) {
            Ok(ClientType::Producer) => {
                let pg = if group_name.is_empty() {
                    vec![client_id.clone()]
                } else {
                    vec![group_name]
                };
                (pg, Vec::new())
            }
            _ => {
                let cg = if group_name.is_empty() {
                    Vec::new()
                } else {
                    vec![ConsumerGroupHeartbeat {
                        group_name,
                        consume_type: "CONSUME_PASSIVELY".to_string(),
                        message_model: "CLUSTERING".to_string(),
                        consume_from_where: "CONSUME_FROM_LAST_OFFSET".to_string(),
                        subscriptions: Vec::new(),
                    }]
                };
                (Vec::new(), cg)
            }
        };

        self.broker.record_heartbeat(&ClientHeartbeat {
            client_id,
            client_addr: peer_addr,
            language: "GRPC".to_string(),
            version: 500,
            producer_groups,
            consumer_groups,
        });

        Ok(Response::new(HeartbeatResponse {
            status: Some(ok_status()),
        }))
    }

    async fn send_message(
        &self,
        request: Request<SendMessageRequest>,
    ) -> std::result::Result<Response<SendMessageResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let client_id = extract_client_id(&request);
        let peer_addr = request
            .remote_addr()
            .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
        let req = request.into_inner();

        if req.messages.is_empty() {
            if let Err(st) = self.authorize_grpc(&metadata, None, None, false, false) {
                return Ok(Response::new(SendMessageResponse {
                    status: Some(st),
                    entries: Vec::new(),
                }));
            }
            return Ok(Response::new(SendMessageResponse {
                status: Some(status(Code::BadRequest, "messages list cannot be empty")),
                entries: Vec::new(),
            }));
        }
        if req.messages.len() > MAX_GRPC_SEND_BATCH_SIZE {
            return Ok(Response::new(SendMessageResponse {
                status: Some(status(
                    Code::BadRequest,
                    format!(
                        "messages batch size {} exceeds maximum {MAX_GRPC_SEND_BATCH_SIZE}",
                        req.messages.len()
                    ),
                )),
                entries: Vec::new(),
            }));
        }

        let mut entries = Vec::with_capacity(req.messages.len());
        let mut first_err: Option<ProtoStatus> = None;

        for msg in req.messages {
            let topic = self.qualify_resource(msg.topic.as_ref());
            if topic.is_empty() {
                let st = status(Code::IllegalTopic, "missing topic");
                first_err.get_or_insert_with(|| st.clone());
                entries.push(SendResultEntry {
                    status: Some(st),
                    message_id: String::new(),
                    transaction_id: String::new(),
                    offset: 0,
                });
                continue;
            }
            if let Err(st) = self.authorize_grpc(&metadata, Some(&topic), None, true, false) {
                first_err.get_or_insert_with(|| st.clone());
                entries.push(SendResultEntry {
                    status: Some(st),
                    message_id: String::new(),
                    transaction_id: String::new(),
                    offset: 0,
                });
                continue;
            }

            let sys = msg.system_properties.unwrap_or_default();
            // Filter out reserved broker-internal system property keys from untrusted user_properties.
            let mut props: BTreeMap<String, String> = msg
                .user_properties
                .into_iter()
                .filter(|(k, _)| !is_reserved_system_property(k))
                .collect();

            if let Some(tag) = sys.tag.filter(|t| !t.is_empty()) {
                props.insert(PROPERTY_TAGS.to_string(), tag);
            }
            if !sys.keys.is_empty() {
                props.insert(PROPERTY_KEYS.to_string(), sys.keys.join(" "));
            }
            if !sys.message_id.is_empty() {
                props.insert(
                    PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(),
                    sys.message_id.clone(),
                );
            }

            if let Some(tc) = sys.trace_context.filter(|s| !s.is_empty()) {
                props.insert(PROPERTY_TRACE_CONTEXT.to_string(), tc);
            }

            let mut sys_flag = 0i32;
            let body_bytes = if sys.body_encoding == Encoding::Gzip as i32 {
                if msg.body.len() > MAX_GRPC_BODY_SIZE {
                    let st = status(
                        Code::MessageBodyTooLarge,
                        format!(
                            "message body size {} exceeds maximum {MAX_GRPC_BODY_SIZE}",
                            msg.body.len()
                        ),
                    );
                    first_err.get_or_insert_with(|| st.clone());
                    entries.push(SendResultEntry {
                        status: Some(st),
                        message_id: String::new(),
                        transaction_id: String::new(),
                        offset: 0,
                    });
                    continue;
                }
                match rustmq_core_rocket::message::gzip_to_zlib_bounded(
                    &msg.body,
                    MAX_GRPC_BODY_SIZE,
                ) {
                    Ok(zlib_bytes) => {
                        sys_flag |= SYS_FLAG_COMPRESSED;
                        Bytes::from(zlib_bytes)
                    }
                    Err(RustMqError::RecordTooLarge { size, max_size }) => {
                        let st = status(
                            Code::MessageBodyTooLarge,
                            format!(
                                "decompressed GZIP body size {size} exceeds maximum {max_size}"
                            ),
                        );
                        first_err.get_or_insert_with(|| st.clone());
                        entries.push(SendResultEntry {
                            status: Some(st),
                            message_id: String::new(),
                            transaction_id: String::new(),
                            offset: 0,
                        });
                        continue;
                    }
                    Err(e) => {
                        let st = status(
                            Code::BadRequest,
                            format!("invalid GZIP message body: {e}"),
                        );
                        first_err.get_or_insert_with(|| st.clone());
                        entries.push(SendResultEntry {
                            status: Some(st),
                            message_id: String::new(),
                            transaction_id: String::new(),
                            offset: 0,
                        });
                        continue;
                    }
                }
            } else {
                if msg.body.len() > MAX_GRPC_BODY_SIZE {
                    let st = status(
                        Code::MessageBodyTooLarge,
                        format!(
                            "message body size {} exceeds maximum {MAX_GRPC_BODY_SIZE}",
                            msg.body.len()
                        ),
                    );
                    first_err.get_or_insert_with(|| st.clone());
                    entries.push(SendResultEntry {
                        status: Some(st),
                        message_id: String::new(),
                        transaction_id: String::new(),
                        offset: 0,
                    });
                    continue;
                }
                Bytes::from(msg.body)
            };
            if sys.message_type == MessageType::Transaction as i32 {
                sys_flag |= SYS_FLAG_TRANSACTION_PREPARED_TYPE;
                props.insert(PROPERTY_TRANSACTION_PREPARED.to_string(), "true".to_string());
            }
            if let Some(dur) = sys.orphaned_transaction_recovery_duration {
                props.insert(
                    PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS.to_string(),
                    dur.seconds.max(0).to_string(),
                );
            }
            if let Some(deliver_ts) = sys.delivery_timestamp {
                let ms = proto_timestamp_to_millis(&deliver_ts);
                if ms > now_millis() as i64 {
                    props.insert(PROPERTY_TIMER_DELIVER_MS.to_string(), ms.to_string());
                }
            }

            // In Protobuf v3, `SystemProperties.queue_id` defaults to 0 when unset by SDKs.
            // Treat `queue_id <= 0` as unspecified so normal messages round-robin across queues.
            let mut queue_id = if sys.queue_id > 0 {
                Some(sys.queue_id)
            } else {
                None
            };
            if let Some(sharding_key) = sys.message_group.filter(|g| !g.is_empty()) {
                props.insert(PROPERTY_SHARDING_KEY.to_string(), sharding_key.clone());
                if let Ok(tcfg) = self.broker.ensure_topic_for_route(&topic) {
                    let qcount = tcfg.write_queue_nums.max(1) as i32;
                    queue_id = Some(java_string_hash_code(&sharding_key).rem_euclid(qcount));
                }
            }

            let born_ts = sys
                .born_timestamp
                .as_ref()
                .map(proto_timestamp_to_millis)
                .filter(|&ms| ms > 0)
                .unwrap_or_else(|| now_millis() as i64);

            let producer_group = if self.broker.acl_enabled() {
                Self::extract_grpc_acl_creds(&metadata)
                    .map(|(ak, _, _)| format!("__grpc__{ak}__{client_id}"))
                    .unwrap_or_else(|_| client_id.clone())
            } else {
                client_id.clone()
            };

            let put_req = PutMessageRequest {
                producer_group,
                topic,
                default_topic: Some(rustmq_core_rocket::constants::AUTO_CREATE_TOPIC_KEY_TOPIC.to_string()),
                default_topic_queue_nums: None,
                queue_id,
                sys_flag,
                flag: 0,
                born_timestamp: born_ts,
                born_host: peer_addr,
                reconsume_times: 0,
                body: body_bytes,
                properties: props,
            };

            match self.broker.put_message(put_req).await {
                Ok(res) => entries.push(SendResultEntry {
                    status: Some(ok_status()),
                    message_id: res.msg_id,
                    transaction_id: res.transaction_id.unwrap_or_default(),
                    offset: res.queue_offset,
                }),
                Err(e) => {
                    let st = broker_err_to_status(e);
                    first_err.get_or_insert_with(|| st.clone());
                    entries.push(SendResultEntry {
                        status: Some(st),
                        message_id: String::new(),
                        transaction_id: String::new(),
                        offset: 0,
                    });
                }
            }
        }

        let top_status = match first_err {
            None => ok_status(),
            Some(st) if entries.len() == 1 => st,
            Some(_) => status(Code::MultipleResults, "one or more messages failed"),
        };

        Ok(Response::new(SendMessageResponse {
            status: Some(top_status),
            entries,
        }))
    }

    async fn query_assignment(
        &self,
        request: Request<QueryAssignmentRequest>,
    ) -> std::result::Result<Response<QueryAssignmentResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let Some(topic_res) = req.topic.filter(|t| !t.name.is_empty()) else {
            return Ok(Response::new(QueryAssignmentResponse {
                status: Some(status(Code::IllegalTopic, "topic name cannot be empty")),
                assignments: Vec::new(),
            }));
        };
        let qualified_group = self.qualify_resource(req.group.as_ref());
        let qualified_topic = self.qualify_resource(Some(&topic_res));
        if let Err(st) = self.authorize_grpc(
            &metadata,
            Some(&qualified_topic),
            Some(&qualified_group),
            false,
            true,
        ) {
            return Ok(Response::new(QueryAssignmentResponse {
                status: Some(st),
                assignments: Vec::new(),
            }));
        }
        if !qualified_group.is_empty()
            && let Err(e) = self.broker.ensure_subscription_group(&qualified_group)
        {
            return Ok(Response::new(QueryAssignmentResponse {
                status: Some(broker_err_to_status(e)),
                assignments: Vec::new(),
            }));
        }

        match self.broker.ensure_topic_for_route(&qualified_topic) {
            Ok(cfg) => {
                let assignments = self
                    .build_message_queues(&topic_res, &cfg)
                    .into_iter()
                    .map(|mq| Assignment {
                        message_queue: Some(mq),
                    })
                    .collect();
                Ok(Response::new(QueryAssignmentResponse {
                    status: Some(ok_status()),
                    assignments,
                }))
            }
            Err(e) => Ok(Response::new(QueryAssignmentResponse {
                status: Some(broker_err_to_status(e)),
                assignments: Vec::new(),
            })),
        }
    }

    async fn receive_message(
        &self,
        request: Request<ReceiveMessageRequest>,
    ) -> std::result::Result<Response<Self::ReceiveMessageStream>, TonicStatus> {
        let metadata = request.metadata().clone();
        let client_id = extract_client_id(&request);
        let req = request.into_inner();
        let group = self.qualify_resource(req.group.as_ref());
        let (topic, queue_id) = match req.message_queue {
            Some(mq) => (self.qualify_resource(mq.topic.as_ref()), mq.id),
            None => (String::new(), -1),
        };
        if let Err(st) = self.authorize_grpc(&metadata, Some(&topic), Some(&group), false, true) {
            let (tx, rx) = mpsc::channel(1);
            let _ = tx
                .send(Ok(ReceiveMessageResponse {
                    content: Some(receive_message_response::Content::Status(st)),
                }))
                .await;
            return Ok(Response::new(ReceiverStream::new(rx)));
        }
        let order = self.is_fifo_consumption(&group, &topic);
        let batch_size = req.batch_size.clamp(1, 256) as u32;
        let invisible_ms = match req.invisible_duration.as_ref() {
            None => 60_000,
            Some(d) => match validate_positive_duration_ms(d) {
                Some(ms) => ms,
                None => {
                    let (tx, rx) = mpsc::channel(1);
                    let _ = tx
                        .send(Ok(ReceiveMessageResponse {
                            content: Some(receive_message_response::Content::Status(status(
                                Code::IllegalInvisibleTime,
                                "invisible_duration must be strictly positive",
                            ))),
                        }))
                        .await;
                    return Ok(Response::new(ReceiverStream::new(rx)));
                }
            },
        };
        let poll_time_ms = req
            .long_polling_timeout
            .as_ref()
            .map(proto_duration_to_millis)
            .unwrap_or(0)
            .min(300_000);
        let filter = match req.filter_expression {
            Some(fe) if fe.r#type == FilterType::Sql as i32 => {
                SubscriptionFilter::Sql92(fe.expression)
            }
            Some(fe) => SubscriptionFilter::Tag(if fe.expression.is_empty() {
                "*".to_string()
            } else {
                fe.expression
            }),
            None => SubscriptionFilter::Tag("*".to_string()),
        };

        let (tx, rx) = mpsc::channel(batch_size as usize + 4);
        let broker = Arc::clone(&self.broker);
        let ns_isolated = broker.namespace_isolation();
        let mut shutdown = self.shutdown.clone();
        let mut client_cancel_rx = if !client_id.is_empty() {
            let now = Instant::now();
            if self.client_cancel.len() >= MAX_CLIENT_CANCEL_ENTRIES {
                self.client_cancel.retain(|_, (sender, ts)| {
                    sender.receiver_count() > 0
                        || (*sender.borrow()
                            && now.saturating_duration_since(*ts) < CLIENT_TERMINATED_TOMBSTONE_TTL)
                });
            }
            let mut entry = self
                .client_cancel
                .entry(client_id)
                .or_insert_with(|| (watch::channel(false).0, now));
            if *entry.0.borrow()
                && now.saturating_duration_since(entry.1) >= CLIENT_TERMINATED_TOMBSTONE_TTL
            {
                entry.0 = watch::channel(false).0;
                entry.1 = now;
            }
            Some(entry.0.subscribe())
        } else {
            None
        };

        tokio::spawn(async move {
            if group.is_empty() || topic.is_empty() {
                let _ = tx
                    .send(Ok(ReceiveMessageResponse {
                        content: Some(receive_message_response::Content::Status(status(
                            Code::BadRequest,
                            "group and message_queue.topic are required",
                        ))),
                    }))
                    .await;
                return;
            }
            if tx.is_closed() || *shutdown.borrow() {
                return;
            }

            let pop_fut = async {
                if queue_id >= 0 {
                    let first = broker
                        .pop_message(PopMessageRequest {
                            consumer_group: group.clone(),
                            topic: topic.clone(),
                            queue_id,
                            max_msg_nums: batch_size,
                            invisible_time_ms: invisible_ms,
                            poll_time_ms: 0,
                            filter: filter.clone(),
                            order,
                        })
                        .await;
                    match first {
                        Ok(res) if !res.items.is_empty() => Ok(res),
                        Ok(_) => {
                            // RocketMQ 5.x Proxy falls back to broker-wide Pop (`queue_id = -1`)
                            // when SimpleConsumer's round-robin queue choice has no ready messages.
                            broker
                                .pop_message(PopMessageRequest {
                                    consumer_group: group.clone(),
                                    topic: topic.clone(),
                                    queue_id: -1,
                                    max_msg_nums: batch_size,
                                    invisible_time_ms: invisible_ms,
                                    poll_time_ms,
                                    filter,
                                    order,
                                })
                                .await
                        }
                        Err(e) => Err(e),
                    }
                } else {
                    broker
                        .pop_message(PopMessageRequest {
                            consumer_group: group.clone(),
                            topic: topic.clone(),
                            queue_id,
                            max_msg_nums: batch_size,
                            invisible_time_ms: invisible_ms,
                            poll_time_ms,
                            filter,
                            order,
                        })
                        .await
                }
            };

            // Abort long-polling immediately if the gRPC stream is cancelled, the client invokes
            // `NotifyClientTermination` (e.g. PushConsumer.close()), or the server shuts down.
            let client_terminated = async {
                if let Some(cancel_rx) = client_cancel_rx.as_mut() {
                    if *cancel_rx.borrow() {
                        return;
                    }
                    let _ = cancel_rx.changed().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let pop_res = tokio::select! {
                biased;
                () = tx.closed() => return,
                () = client_terminated => {
                    let _ = tx
                        .send(Ok(ReceiveMessageResponse {
                            content: Some(receive_message_response::Content::Status(status(
                                Code::MessageNotFound,
                                "client terminated",
                            ))),
                        }))
                        .await;
                    return;
                }
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        return;
                    }
                    return;
                }
                res = pop_fut => res,
            };

            match pop_res {
                Ok(res) if res.items.is_empty() => {
                    let _ = tx
                        .send(Ok(ReceiveMessageResponse {
                            content: Some(receive_message_response::Content::Status(status(
                                Code::MessageNotFound,
                                "no new message",
                            ))),
                        }))
                        .await;
                }
                Ok(res) => {
                    if tx
                        .send(Ok(ReceiveMessageResponse {
                            content: Some(receive_message_response::Content::Status(ok_status())),
                        }))
                        .await
                        .is_err()
                    {
                        for item in &res.items {
                            let _ = broker.change_invisible_duration(
                                &group,
                                &topic,
                                &item.receipt_handle,
                                50,
                            );
                        }
                        return;
                    }
                    for (idx, item) in res.items.iter().enumerate() {
                        let proto_msg = message_ext_to_proto(
                            &item.message,
                            Some(item.receipt_handle.clone()),
                            Some(item.invisible_time_ms),
                            ns_isolated,
                        );
                        if tx
                            .send(Ok(ReceiveMessageResponse {
                                content: Some(receive_message_response::Content::Message(
                                    proto_msg,
                                )),
                            }))
                            .await
                            .is_err()
                        {
                            for undelivered in &res.items[idx..] {
                                let _ = broker.change_invisible_duration(
                                    &group,
                                    &topic,
                                    &undelivered.receipt_handle,
                                    50,
                                );
                            }
                            return;
                        }
                    }
                    let _ = tx
                        .send(Ok(ReceiveMessageResponse {
                            content: Some(receive_message_response::Content::DeliveryTimestamp(
                                millis_to_proto_timestamp(now_millis() as i64),
                            )),
                        }))
                        .await;
                }
                Err(e) => {
                    let _ = tx
                        .send(Ok(ReceiveMessageResponse {
                            content: Some(receive_message_response::Content::Status(
                                broker_err_to_status(e),
                            )),
                        }))
                        .await;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn ack_message(
        &self,
        request: Request<AckMessageRequest>,
    ) -> std::result::Result<Response<AckMessageResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let group = self.qualify_resource(req.group.as_ref());
        let topic = self.qualify_resource(req.topic.as_ref());
        if let Err(st) = self.authorize_grpc(&metadata, Some(&topic), Some(&group), false, true) {
            return Ok(Response::new(AckMessageResponse {
                status: Some(st),
                entries: Vec::new(),
            }));
        }

        let handles: Vec<String> = req
            .entries
            .iter()
            .map(|e| e.receipt_handle.clone())
            .collect();
        let ack_outcomes = self
            .broker
            .ack_messages_batch_async(&group, &topic, &handles)
            .await;

        let mut results = Vec::with_capacity(req.entries.len());
        let mut any_err = false;
        for (entry, outcome) in req.entries.into_iter().zip(ack_outcomes) {
            let st = match outcome {
                Ok(()) => ok_status(),
                Err(e) => {
                    any_err = true;
                    broker_err_to_status(e)
                }
            };
            results.push(AckMessageResultEntry {
                message_id: entry.message_id,
                receipt_handle: entry.receipt_handle,
                status: Some(st),
            });
        }

        let top = if !any_err {
            ok_status()
        } else if results.len() == 1 {
            results[0].status.clone().unwrap_or_else(ok_status)
        } else {
            status(Code::MultipleResults, "one or more acks failed")
        };

        Ok(Response::new(AckMessageResponse {
            status: Some(top),
            entries: results,
        }))
    }

    async fn forward_message_to_dead_letter_queue(
        &self,
        request: Request<ForwardMessageToDeadLetterQueueRequest>,
    ) -> std::result::Result<Response<ForwardMessageToDeadLetterQueueResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let group = self.qualify_resource(req.group.as_ref());
        let topic = self.qualify_resource(req.topic.as_ref());
        if let Err(st) = self.authorize_grpc(&metadata, Some(&topic), Some(&group), false, true) {
            return Ok(Response::new(ForwardMessageToDeadLetterQueueResponse {
                status: Some(st),
            }));
        }

        let st = match self
            .broker
            .forward_to_dlq(&group, &topic, &req.receipt_handle)
            .await
        {
            Ok(_) => ok_status(),
            Err(e) => broker_err_to_status(e),
        };
        Ok(Response::new(ForwardMessageToDeadLetterQueueResponse {
            status: Some(st),
        }))
    }

    async fn end_transaction(
        &self,
        request: Request<EndTransactionRequest>,
    ) -> std::result::Result<Response<EndTransactionResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let client_id = extract_client_id(&request);
        let req = request.into_inner();
        let topic = self.qualify_resource(req.topic.as_ref());
        if let Err(st) = self.authorize_grpc(&metadata, Some(&topic), None, true, false) {
            return Ok(Response::new(EndTransactionResponse { status: Some(st) }));
        }
        let commit_or_rollback = match TransactionResolution::try_from(req.resolution) {
            Ok(TransactionResolution::Commit) => TransactionCommitState::Commit,
            Ok(TransactionResolution::Rollback) => TransactionCommitState::Rollback,
            _ => TransactionCommitState::Unknown,
        };

        let core_req = CoreEndTxReq {
            producer_group: client_id,
            tran_state_table_offset: -1,
            commit_log_offset: -1,
            commit_or_rollback,
            from_transaction_check: req.source == proto::TransactionSource::SourceServerCheck as i32,
            msg_id: (!req.message_id.is_empty()).then_some(req.message_id),
            transaction_id: (!req.transaction_id.is_empty()).then_some(req.transaction_id),
            expected_topic: Some(topic),
            enforce_producer_group: false,
        };

        let st = match self.broker.end_transaction(core_req).await {
            Ok(()) => ok_status(),
            Err(e) => broker_err_to_status(e),
        };
        Ok(Response::new(EndTransactionResponse { status: Some(st) }))
    }

    async fn change_invisible_duration(
        &self,
        request: Request<ChangeInvisibleDurationRequest>,
    ) -> std::result::Result<Response<ChangeInvisibleDurationResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let group = self.qualify_resource(req.group.as_ref());
        let topic = self.qualify_resource(req.topic.as_ref());
        if let Err(st) = self.authorize_grpc(&metadata, Some(&topic), Some(&group), false, true) {
            return Ok(Response::new(ChangeInvisibleDurationResponse {
                status: Some(st),
                receipt_handle: String::new(),
            }));
        }
        let Some(new_ms) = req
            .invisible_duration
            .as_ref()
            .and_then(validate_positive_duration_ms)
        else {
            return Ok(Response::new(ChangeInvisibleDurationResponse {
                status: Some(status(
                    Code::IllegalInvisibleTime,
                    "invisible_duration must be strictly positive",
                )),
                receipt_handle: String::new(),
            }));
        };

        match self
            .broker
            .change_invisible_duration(&group, &topic, &req.receipt_handle, new_ms)
        {
            Ok(new_handle) => Ok(Response::new(ChangeInvisibleDurationResponse {
                status: Some(ok_status()),
                receipt_handle: new_handle,
            })),
            Err(e) => Ok(Response::new(ChangeInvisibleDurationResponse {
                status: Some(broker_err_to_status(e)),
                receipt_handle: String::new(),
            })),
        }
    }

    async fn notify_client_termination(
        &self,
        request: Request<NotifyClientTerminationRequest>,
    ) -> std::result::Result<Response<NotifyClientTerminationResponse>, TonicStatus> {
        let metadata = request.metadata().clone();
        let client_id = extract_client_id(&request);
        let group = request
            .into_inner()
            .group
            .as_ref()
            .filter(|g| !g.name.is_empty())
            .map(|g| self.broker.qualify_resource(&g.resource_namespace, &g.name));

        let (prod_group, cons_group) = if self.broker.acl_enabled() {
            let (ak, dt, sig) = match Self::extract_grpc_acl_creds(&metadata) {
                Ok(c) => c,
                Err(e) => {
                    return Ok(Response::new(NotifyClientTerminationResponse {
                        status: Some(broker_err_to_status(e)),
                    }));
                }
            };
            let cred = match self.broker.authenticate_grpc_acl_cred(&ak, &dt, &sig) {
                Ok(c) => c,
                Err(e) => {
                    return Ok(Response::new(NotifyClientTerminationResponse {
                        status: Some(broker_err_to_status(e)),
                    }));
                }
            };
            match group.as_deref() {
                None => {
                    if !cred.admin {
                        return Ok(Response::new(NotifyClientTerminationResponse {
                            status: Some(status(
                                Code::Forbidden,
                                format!(
                                    "ACL access_key '{}' requires group on NotifyClientTermination",
                                    cred.access_key
                                ),
                            )),
                        }));
                    }
                    (None, None)
                }
                Some(g) => {
                    let has_pub = cred.check_permissions(None, Some(g), true, false).is_ok();
                    let has_sub = cred.check_permissions(None, Some(g), false, true).is_ok();
                    if !has_pub && !has_sub {
                        return Ok(Response::new(NotifyClientTerminationResponse {
                            status: Some(status(
                                Code::Forbidden,
                                format!(
                                    "ACL access_key '{}' has neither PUB nor SUB permission on group '{g}'",
                                    cred.access_key
                                ),
                            )),
                        }));
                    }
                    (has_pub.then_some(g), has_sub.then_some(g))
                }
            }
        } else {
            (group.as_deref(), group.as_deref())
        };

        self.broker
            .unregister_client(&client_id, prod_group, cons_group);
        if !client_id.is_empty() {
            let now = Instant::now();
            let mut entry = self
                .client_cancel
                .entry(client_id)
                .or_insert_with(|| (watch::channel(true).0, now));
            let _ = entry.0.send(true);
            entry.1 = now;
        }
        Ok(Response::new(NotifyClientTerminationResponse {
            status: Some(ok_status()),
        }))
    }

    async fn telemetry(
        &self,
        request: Request<Streaming<TelemetryCommand>>,
    ) -> std::result::Result<Response<Self::TelemetryStream>, TonicStatus> {
        let acl_creds = if self.broker.acl_enabled() {
            let (ak, dt, sig) = Self::extract_grpc_acl_creds(request.metadata())
                .map_err(|e| TonicStatus::unauthenticated(e.to_string()))?;
            if let Err(e) = self
                .broker
                .authorize_grpc_acl(&ak, &dt, &sig, None, None, false, false)
            {
                return Err(TonicStatus::unauthenticated(e.to_string()));
            }
            Some((ak, dt, sig))
        } else {
            None
        };
        let client_id = extract_client_id(&request);
        if !client_id.is_empty() {
            self.client_cancel
                .remove_if(&client_id, |_, (tx, _)| *tx.borrow());
        }
        let tx_client_key = match &acl_creds {
            Some((ak, _, _)) => format!("__grpc__{ak}__{client_id}"),
            None => client_id.clone(),
        };
        let mut inbound = request.into_inner();
        let (outbound_tx, outbound_rx) = mpsc::channel(64);
        let broker = Arc::clone(&self.broker);
        let fifo_groups = Arc::clone(&self.fifo_groups);
        let stream_id = self.stream_seq.fetch_add(1, Ordering::Relaxed);
        let mut shutdown = self.shutdown.clone();

        tokio::spawn(async move {
            let mut registered_tx_listeners: Vec<(String, u64, tokio::task::JoinHandle<()>)> =
                Vec::new();
            let mut registered_fifo_groups: Vec<String> = Vec::new();

            // Register listener scoped to (access_key, client_id) so one tenant cannot hijack
            // another tenant's producer tx checks via arbitrary x-mq-client-id headers.
            register_grpc_tx_forwarder(
                &broker,
                &tx_client_key,
                acl_creds.clone(),
                &outbound_tx,
                &mut registered_tx_listeners,
            );

            loop {
                if *shutdown.borrow() {
                    break;
                }
                let item = tokio::select! {
                    biased;
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    next = inbound.next() => match next {
                        Some(it) => it,
                        None => break,
                    },
                };
                let Ok(cmd) = item else {
                    break;
                };
                match cmd.command {
                    Some(telemetry_command::Command::Settings(mut s)) => {
                        if let Some(settings::PubSub::Publishing(ref mut pub_cfg)) = s.pub_sub {
                            if pub_cfg.max_body_size <= 0 {
                                pub_cfg.max_body_size = 4 * 1024 * 1024;
                            }
                            for topic in &pub_cfg.topics {
                                if !topic.name.is_empty() {
                                    let q_topic = broker
                                        .qualify_resource(&topic.resource_namespace, &topic.name);
                                    let allowed = match &acl_creds {
                                        Some((ak, dt, sig)) => broker
                                            .authorize_grpc_session_acl(
                                                ak,
                                                dt,
                                                sig,
                                                Some(&q_topic),
                                                None,
                                                true,
                                                false,
                                            )
                                            .is_ok(),
                                        None => !broker.acl_enabled(),
                                    };
                                    if allowed {
                                        register_grpc_tx_forwarder(
                                            &broker,
                                            &q_topic,
                                            acl_creds.clone(),
                                            &outbound_tx,
                                            &mut registered_tx_listeners,
                                        );
                                    }
                                }
                            }
                        } else if let Some(settings::PubSub::Subscription(ref mut sub_cfg)) =
                            s.pub_sub
                        {
                            if let Some(ref grp) = sub_cfg.group
                                && !grp.name.is_empty()
                                && let Some(fifo) = sub_cfg.fifo
                            {
                                let q_group =
                                    broker.qualify_resource(&grp.resource_namespace, &grp.name);
                                let allowed = match &acl_creds {
                                    Some((ak, dt, sig)) => broker
                                        .authorize_grpc_session_acl(
                                            ak,
                                            dt,
                                            sig,
                                            None,
                                            Some(&q_group),
                                            false,
                                            true,
                                        )
                                        .is_ok(),
                                    None => !broker.acl_enabled(),
                                };
                                if allowed {
                                    if !registered_fifo_groups.contains(&q_group)
                                        && registered_fifo_groups.len()
                                            < MAX_GRPC_FIFO_GROUPS_PER_STREAM
                                    {
                                        if fifo_groups.len() >= 4096
                                            && !fifo_groups.contains_key(&q_group)
                                        {
                                            fifo_groups.retain(|_, m| !m.is_empty());
                                        }
                                        if fifo_groups.len() < 4096
                                            || fifo_groups.contains_key(&q_group)
                                        {
                                            fifo_groups
                                                .entry(q_group.clone())
                                                .or_default()
                                                .insert(stream_id, fifo);
                                            registered_fifo_groups.push(q_group);
                                        }
                                    } else if registered_fifo_groups.contains(&q_group) {
                                        fifo_groups
                                            .entry(q_group)
                                            .or_default()
                                            .insert(stream_id, fifo);
                                    }
                                }
                            }
                            if sub_cfg.receive_batch_size.is_none() {
                                sub_cfg.receive_batch_size = Some(32);
                            }
                            if sub_cfg.long_polling_timeout.is_none() {
                                sub_cfg.long_polling_timeout = Some(ProtoDuration {
                                    seconds: 20,
                                    nanos: 0,
                                });
                            }
                        }
                        if s.backoff_policy.is_none() {
                            s.backoff_policy = Some(RetryPolicy {
                                max_attempts: 16,
                                strategy: Some(retry_policy::Strategy::ExponentialBackoff(
                                    ExponentialBackoff {
                                        initial: Some(ProtoDuration {
                                            seconds: 1,
                                            nanos: 0,
                                        }),
                                        max: Some(ProtoDuration {
                                            seconds: 60,
                                            nanos: 0,
                                        }),
                                        multiplier: 2.0,
                                    },
                                )),
                            });
                        }
                        if s.request_timeout.is_none() {
                            s.request_timeout = Some(ProtoDuration {
                                seconds: 3,
                                nanos: 0,
                            });
                        }

                        let reply = TelemetryCommand {
                            status: Some(ok_status()),
                            command: Some(telemetry_command::Command::Settings(s)),
                        };
                        if outbound_tx.send(Ok(reply)).await.is_err() {
                            break;
                        }
                    }
                    Some(telemetry_command::Command::VerifyMessageResult(res)) => {
                        debug!(client_id = %client_id, nonce = %res.nonce, "received Telemetry VerifyMessageResult");
                    }
                    Some(telemetry_command::Command::ThreadStackTrace(trace)) => {
                        debug!(client_id = %client_id, nonce = %trace.nonce, "received Telemetry ThreadStackTrace");
                    }
                    _ => {}
                }
            }

            for (key, id, handle) in registered_tx_listeners {
                broker.unregister_tx_check_listener(&key, id);
                handle.abort();
            }
            for q_group in registered_fifo_groups {
                let mut empty = false;
                if let Some(mut streams) = fifo_groups.get_mut(&q_group) {
                    streams.remove(&stream_id);
                    empty = streams.is_empty();
                }
                if empty {
                    fifo_groups.remove_if(&q_group, |_, m| m.is_empty());
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(outbound_rx)))
    }
}

const MAX_GRPC_TX_LISTENERS_PER_STREAM: usize = 1024;

fn register_grpc_tx_forwarder(
    broker: &Arc<RocketMqBroker>,
    key: &str,
    acl_creds: Option<(String, String, String)>,
    outbound_tx: &mpsc::Sender<std::result::Result<TelemetryCommand, TonicStatus>>,
    registered: &mut Vec<(String, u64, tokio::task::JoinHandle<()>)>,
) {
    if key.is_empty()
        || registered.len() >= MAX_GRPC_TX_LISTENERS_PER_STREAM
        || registered.iter().any(|(k, _, _)| k == key)
    {
        return;
    }
    let access_key = acl_creds.as_ref().map(|(ak, _, _)| ak.clone());
    let (id, mut rx) = broker.register_tx_check_listener_with_key(key, access_key);
    let tx = outbound_tx.clone();
    let broker_ref = Arc::clone(broker);
    let key_owned = key.to_string();
    let handle = tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            match &acl_creds {
                Some((ak, dt, sig)) => {
                    if broker_ref
                        .authorize_grpc_session_acl(
                            ak,
                            dt,
                            sig,
                            Some(&ev.message.topic),
                            None,
                            true,
                            false,
                        )
                        .is_err()
                    {
                        broker_ref.unregister_tx_check_listener(&key_owned, id);
                        break;
                    }
                }
                None => {
                    if broker_ref.acl_enabled() {
                        broker_ref.unregister_tx_check_listener(&key_owned, id);
                        break;
                    }
                }
            }
            let ns_isolated = broker_ref.namespace_isolation();
            let proto_msg = message_ext_to_proto(&ev.message, None, None, ns_isolated);
            let cmd = TelemetryCommand {
                status: Some(ok_status()),
                command: Some(
                    telemetry_command::Command::RecoverOrphanedTransactionCommand(
                        RecoverOrphanedTransactionCommand {
                            message: Some(proto_msg),
                            transaction_id: ev.transaction_id,
                        },
                    ),
                ),
            };
            if tx.send(Ok(cmd)).await.is_err() {
                break;
            }
        }
    });
    registered.push((key.to_string(), id, handle));
}

fn message_ext_to_proto(
    msg: &MessageExt,
    receipt_handle: Option<String>,
    invisible_ms: Option<u64>,
    namespace_isolation: bool,
) -> ProtoMessage {
    let mut user_properties: HashMap<String, String> = HashMap::new();
    for (k, v) in &msg.properties {
        if !is_reserved_system_property(k) {
            user_properties.insert(k.clone(), v.clone());
        }
    }

    let keys = msg
        .properties
        .get(PROPERTY_KEYS)
        .map(|s| s.split_whitespace().map(ToOwned::to_owned).collect())
        .unwrap_or_default();
    let message_group = msg.properties.get(PROPERTY_SHARDING_KEY).cloned();

    let (body_encoding, wire_body) = if (msg.sys_flag & SYS_FLAG_COMPRESSED) != 0 {
        match rustmq_core_rocket::message::zlib_to_gzip(&msg.body) {
            Ok(gzip_bytes) => (Encoding::Gzip, gzip_bytes),
            Err(e) => {
                tracing::warn!(
                    topic = %msg.topic,
                    error = %e,
                    "failed to transcode ZLIB body to GZIP for gRPC delivery; sending raw body as Identity"
                );
                (Encoding::Identity, msg.body.to_vec())
            }
        }
    } else {
        (Encoding::Identity, msg.body.to_vec())
    };

    let body_crc = if wire_body.is_empty() {
        0
    } else if body_encoding == Encoding::Gzip {
        crc32(&wire_body)
    } else if msg.body_crc != 0 {
        msg.body_crc as u32
    } else {
        crc32(&wire_body)
    };
    let checksum = format!("{body_crc:08X}");

    let tx_type = msg.sys_flag & SYS_FLAG_TRANSACTION_TYPE_MASK;
    let msg_type = if msg.properties.contains_key(PROPERTY_SHARDING_KEY) {
        MessageType::Fifo
    } else if msg.properties.contains_key(PROPERTY_TIMER_DELIVER_MS)
        || msg.properties.contains_key(PROPERTY_TIMER_DEQUEUE_MS)
        || msg.properties.contains_key(PROPERTY_DELAY_TIME_LEVEL)
    {
        MessageType::Delay
    } else if tx_type == SYS_FLAG_TRANSACTION_COMMIT_TYPE
        || tx_type == SYS_FLAG_TRANSACTION_PREPARED_TYPE
    {
        MessageType::Transaction
    } else {
        MessageType::Normal
    };

    let (resource_namespace, topic_name) = if namespace_isolation {
        let (ns, bare) = split_namespace(&msg.topic);
        (ns.to_string(), bare.to_string())
    } else {
        (String::new(), msg.topic.clone())
    };

    let delivery_timestamp = msg
        .properties
        .get(PROPERTY_TIMER_DELIVER_MS)
        .or_else(|| msg.properties.get(PROPERTY_TIMER_DEQUEUE_MS))
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|&ms| ms > 0)
        .map(millis_to_proto_timestamp);
    let trace_context = msg.properties.get(PROPERTY_TRACE_CONTEXT).cloned();
    let dead_letter_queue = match (
        msg.properties.get(PROPERTY_DLQ_ORIGIN_TOPIC),
        msg.properties.get(PROPERTY_DLQ_ORIGIN_MESSAGE_ID),
    ) {
        (Some(orig_topic), Some(orig_msg_id))
            if !orig_topic.is_empty() || !orig_msg_id.is_empty() =>
        {
            Some(proto::DeadLetterQueue {
                topic: orig_topic.clone(),
                message_id: orig_msg_id.clone(),
            })
        }
        _ => None,
    };

    ProtoMessage {
        topic: Some(Resource {
            resource_namespace,
            name: topic_name,
        }),
        user_properties,
        system_properties: Some(SystemProperties {
            tag: msg.tags().map(ToOwned::to_owned),
            keys,
            message_id: msg.msg_id(),
            body_digest: Some(Digest {
                r#type: DigestType::Crc32 as i32,
                checksum,
            }),
            body_encoding: body_encoding as i32,
            message_type: msg_type as i32,
            born_timestamp: Some(millis_to_proto_timestamp(msg.born_timestamp)),
            born_host: msg.born_host.ip().to_string(),
            store_timestamp: Some(millis_to_proto_timestamp(msg.store_timestamp)),
            store_host: msg.store_host.ip().to_string(),
            delivery_timestamp,
            receipt_handle,
            queue_id: msg.queue_id,
            queue_offset: Some(msg.queue_offset),
            invisible_duration: invisible_ms.map(millis_to_proto_duration),
            delivery_attempt: msg.reconsume_times.max(0).saturating_add(1),
            message_group,
            trace_context,
            orphaned_transaction_recovery_duration: None,
            dead_letter_queue,
        }),
        body: wire_body,
    }
}

fn parse_endpoints(raw_addr: &str, fallback: SocketAddr) -> Endpoints {
    let (host, port) = if let Ok(sa) = raw_addr.parse::<SocketAddr>() {
        let p = if sa.port() == 0 {
            fallback.port()
        } else {
            sa.port()
        };
        (sa.ip().to_string(), i32::from(p))
    } else if let Some((h, p_str)) = raw_addr.rsplit_once(':') {
        let p = p_str
            .parse::<u16>()
            .ok()
            .filter(|&v| v > 0)
            .unwrap_or(fallback.port());
        (h.trim_matches(['[', ']']).to_string(), i32::from(p))
    } else {
        (fallback.ip().to_string(), i32::from(fallback.port()))
    };

    let scheme = match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(_)) => AddressScheme::IPv4,
        Ok(IpAddr::V6(_)) => AddressScheme::IPv6,
        Err(_) => AddressScheme::DomainName,
    };

    Endpoints {
        scheme: scheme as i32,
        addresses: vec![Address { host, port }],
    }
}

fn extract_client_id<T>(req: &Request<T>) -> String {
    req.metadata()
        .get("x-mq-client-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("grpc-client-{}", Uuid::new_v4().simple()))
}

fn ok_status() -> ProtoStatus {
    status(Code::Ok, "OK")
}

fn status(code: Code, message: impl Into<String>) -> ProtoStatus {
    ProtoStatus {
        code: code as i32,
        message: message.into(),
    }
}

fn broker_err_to_status(err: BrokerError) -> ProtoStatus {
    let code = match &err {
        BrokerError::SystemBusy(_) => Code::TooManyRequests,
        BrokerError::TopicNotExist(_) => Code::TopicNotFound,
        BrokerError::NoPermission(_) => Code::Forbidden,
        BrokerError::AuthFailed(_) => Code::Unauthorized,
        BrokerError::QueryNotFound(_) => Code::MessageNotFound,
        BrokerError::InvalidArgument(_) => Code::BadRequest,
        BrokerError::MessageTooLarge(_) => Code::MessageBodyTooLarge,
        BrokerError::InvalidReceiptHandle(_) => Code::InvalidReceiptHandle,
        BrokerError::Internal(_) => Code::InternalServerError,
    };
    status(code, err.to_string())
}

fn proto_duration_to_millis(d: &ProtoDuration) -> u64 {
    let secs_ms = (d.seconds.max(0) as u64).saturating_mul(1000);
    let nanos_ms = (d.nanos.max(0) as u64) / 1_000_000;
    secs_ms.saturating_add(nanos_ms)
}

fn validate_positive_duration_ms(d: &ProtoDuration) -> Option<u64> {
    if d.seconds < 0 || d.nanos < 0 || (d.seconds == 0 && d.nanos == 0) {
        return None;
    }
    let ms = proto_duration_to_millis(d);
    // Treat sub-millisecond strictly-positive durations (e.g. nanos > 0) as 1ms.
    Some(ms.max(1))
}

fn millis_to_proto_duration(ms: u64) -> ProtoDuration {
    ProtoDuration {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

fn proto_timestamp_to_millis(ts: &ProtoTimestamp) -> i64 {
    ts.seconds
        .saturating_mul(1000)
        .saturating_add(i64::from(ts.nanos / 1_000_000))
}

fn millis_to_proto_timestamp(ms: i64) -> ProtoTimestamp {
    ProtoTimestamp {
        seconds: ms.div_euclid(1000),
        nanos: (ms.rem_euclid(1000) * 1_000_000) as i32,
    }
}

/// Returns `true` for broker-internal RocketMQ system property keys that clients must not forge
/// via gRPC `user_properties` and that must not leak back into outbound `user_properties`.
fn is_reserved_system_property(key: &str) -> bool {
    matches!(
        key,
        PROPERTY_REAL_TOPIC
            | PROPERTY_REAL_QUEUE_ID
            | PROPERTY_TRANSACTION_PREPARED
            | PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET
            | PROPERTY_TRANSACTION_ID
            | PROPERTY_DELAY_TIME_LEVEL
            | PROPERTY_TIMER_DELIVER_MS
            | PROPERTY_TIMER_DELAY_SEC
            | PROPERTY_TIMER_DELAY_MS
            | PROPERTY_TIMER_ENQUEUE_MS
            | PROPERTY_TRACE_CONTEXT
            | PROPERTY_TIMER_DEQUEUE_MS
            | PROPERTY_RETRY_TOPIC
            | PROPERTY_ORIGIN_MESSAGE_ID
            | PROPERTY_DLQ_ORIGIN_TOPIC
            | PROPERTY_DLQ_ORIGIN_MESSAGE_ID
            | PROPERTY_INNER_MULTI_DISPATCH
            | PROPERTY_POP_CK
            | PROPERTY_FIRST_POP_TIME
            | PROPERTY_RECONSUME_TIME
            | PROPERTY_MAX_RECONSUME_TIMES
            | PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS
            | PROPERTY_MESSAGE_REPLY_TO_CLIENT
            | PROPERTY_CORRELATION_ID
            | PROPERTY_MESSAGE_TYPE
            | PROPERTY_PRODUCER_GROUP
            | PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX
            | PROPERTY_TAGS
            | PROPERTY_KEYS
            | PROPERTY_SHARDING_KEY
            | "CLUSTER"
    )
}

/// Re-exports `Settings` for external gRPC client/test convenience.
pub type GrpcSettings = Settings;

#[cfg(test)]
mod tests {
    use super::{ProtoDuration, millis_to_proto_timestamp, proto_duration_to_millis};

    #[test]
    fn proto_duration_and_timestamp_handle_overflow_and_negative_values() {
        let huge = ProtoDuration {
            seconds: i64::MAX,
            nanos: 999_999_999,
        };
        assert_eq!(proto_duration_to_millis(&huge), u64::MAX);

        let neg = millis_to_proto_timestamp(-1);
        assert_eq!(neg.seconds, -1);
        assert_eq!(neg.nanos, 999_000_000);
    }

    #[test]
    fn message_ext_to_proto_saturates_extreme_reconsume_times() {
        let mut msg = rustmq_core_rocket::MessageExt {
            topic: "t-reconsume".into(),
            queue_id: 0,
            flag: 0,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            born_timestamp: 0,
            born_host: "127.0.0.1:1000".parse().unwrap(),
            store_timestamp: 0,
            store_host: "127.0.0.1:10911".parse().unwrap(),
            reconsume_times: i32::MAX,
            prepared_transaction_offset: 0,
            body: bytes::Bytes::from_static(b"hi"),
            body_crc: 0,
            properties: std::collections::BTreeMap::new(),
        };
        let proto_max = super::message_ext_to_proto(&msg, None, None, false);
        assert_eq!(
            proto_max.system_properties.as_ref().unwrap().delivery_attempt,
            i32::MAX
        );

        msg.reconsume_times = -10;
        let proto_neg = super::message_ext_to_proto(&msg, None, None, false);
        assert_eq!(
            proto_neg.system_properties.as_ref().unwrap().delivery_attempt,
            1
        );
    }
}
