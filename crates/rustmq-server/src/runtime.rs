use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use parking_lot::RwLock;
use rustmq_common::tls::{TlsServerOptions, TransportStream, build_tls_acceptor};
use rustmq_common::{Result, RustMqError};
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::RabbitMqBroker;
use rustmq_core_rocket::{ClusterBrokerEndpoint, RocketMqBroker};
use rustmq_proto_amqp::{
    AMQP_PROTOCOL_HEADER, LinkSupervisor, handle_amqp091_stream, start_management_server,
    start_management_tls_server,
};
use rustmq_proto_amqp10::{handle_amqp10_stream, is_amqp10_header};
use rustmq_proto_mqtt::start_mqtt_server;
use rustmq_proto_rocket::{
    start_broker_remoting, start_broker_remoting_tls, start_grpc_proxy, start_grpc_proxy_tls,
    start_namesrv, start_namesrv_tls,
};
use rustmq_proto_stomp::start_stomp_server;
use rustmq_proto_stream::{StreamServerConfig, start_stream_server};
use rustmq_raft::ClusterNode;
use rustmq_storage::StorageHub;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info, warn};

use crate::admin::{AdminState, build_router};
use crate::backpressure::{ResourcePressureSnapshot, spawn_resource_watchdog};
use crate::cluster_bridge::ClusterBridge;

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const AMQP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Actual local socket addresses bound by a running `RustMqServer` instance.
#[derive(Debug, Clone, Serialize)]
pub struct BoundAddresses {
    pub admin: SocketAddr,
    pub raft: Option<SocketAddr>,
    pub amqp: Option<SocketAddr>,
    pub amqps: Option<SocketAddr>,
    pub rabbitmq_management: Option<SocketAddr>,
    pub rabbitmq_stream: Option<SocketAddr>,
    pub mqtt: Option<SocketAddr>,
    pub stomp: Option<SocketAddr>,
    pub rocketmq_namesrv: Option<SocketAddr>,
    pub rocketmq_broker: Option<SocketAddr>,
    pub rocketmq_vip: Option<SocketAddr>,
    pub rocketmq_grpc: Option<SocketAddr>,
}

/// Complete single-binary RustMQ node orchestrating:
/// - `StorageHub` (SegmentLog + FixedIndexLog + HashIndexLog + RedbKvStore)
/// - `ClusterNode` (Standalone zero-overhead or Multi-Raft + TLS + dynamic membership)
/// - RabbitMQ full protocol suite (AMQP 0-9-1 + AMQP 1.0 on 5672, AMQPS 5671, Management 15672,
///   Stream 5552, MQTT 1883, STOMP 61613, Shovel & Federation links)
/// - RocketMQ 4.x & 5.x suite (Embedded NameServer 9876, Broker 10911, VIP 10909, 5.x gRPC 8081,
///   optional full TLS)
/// - Resource backpressure watchdog (Disk + Process RSS) & Admin/WebUI/Prometheus (9090).
pub struct RustMqServer {
    config: Arc<RustMqConfig>,
    storage: Arc<StorageHub>,
    cluster: Arc<ClusterNode>,
    rabbitmq: Option<Arc<RabbitMqBroker>>,
    rocketmq: Option<Arc<RocketMqBroker>>,
    bound_addrs: BoundAddresses,
    shutdown_tx: watch::Sender<bool>,
    bridge: Option<ClusterBridge>,
    links: Option<LinkSupervisor>,
    server_tasks: Vec<JoinHandle<()>>,
}

impl RustMqServer {
    pub async fn start(cfg: RustMqConfig, install_prometheus: bool) -> Result<Self> {
        cfg.validate()?;
        let cfg = Arc::new(cfg);

        info!(
            version = env!("CARGO_PKG_VERSION"),
            node_id = cfg.node.node_id,
            mode = ?cfg.cluster.mode,
            data_dir = %cfg.node.data_dir.display(),
            "starting RustMQ node"
        );

        let prometheus: Option<PrometheusHandle> =
            if install_prometheus && cfg.observability.prometheus_enabled {
                let handle = PrometheusBuilder::new().install_recorder().map_err(|e| {
                    RustMqError::Config(format!("failed to install prometheus recorder: {e}"))
                })?;
                Some(handle)
            } else {
                None
            };

        let (tls_acceptor, grpc_tls_pem) = if cfg.tls.enabled {
            let cert_path = cfg.tls.cert_path.clone().ok_or_else(|| {
                RustMqError::Config("tls.cert_path required when tls.enabled = true".into())
            })?;
            let key_path = cfg.tls.key_path.clone().ok_or_else(|| {
                RustMqError::Config("tls.key_path required when tls.enabled = true".into())
            })?;
            let acceptor = build_tls_acceptor(&TlsServerOptions {
                cert_path: cert_path.clone(),
                key_path: key_path.clone(),
                client_ca_path: cfg.tls.client_ca_path.clone(),
                alpn_protocols: Vec::new(),
            })?;
            let grpc_pem = if cfg.rocketmq.enabled && cfg.tls.rocketmq_tls_enabled {
                let cert = fs::read(&cert_path)?;
                let key = fs::read(&key_path)?;
                let client_ca = match cfg.tls.client_ca_path.as_ref() {
                    Some(p) => Some(fs::read(p)?),
                    None => None,
                };
                Some((cert, key, client_ca))
            } else {
                None
            };
            (Some(acceptor), grpc_pem)
        } else {
            (None, None)
        };

        let storage = Arc::new(StorageHub::open(&cfg)?);
        let cluster = match ClusterNode::start(&cfg, storage.meta_kv()).await {
            Ok(c) => c,
            Err(e) => {
                let _ = storage.shutdown().await;
                return Err(e);
            }
        };

        let mut rabbitmq: Option<Arc<RabbitMqBroker>> = None;
        let mut rocketmq: Option<Arc<RocketMqBroker>> = None;

        let init_result: Result<_> = async {
            if cfg.rabbitmq.enabled {
                rabbitmq = Some(RabbitMqBroker::open(&cfg, Arc::clone(&storage))?);
            }
            if cfg.rocketmq.enabled {
                rocketmq = Some(RocketMqBroker::open(&cfg, Arc::clone(&storage))?);
            }

            // Bind all sockets upfront (Fail-Fast before spawning tasks).
            let admin_listener = TcpListener::bind(cfg.observability.admin_listen_addr).await?;
            let admin_addr = admin_listener.local_addr()?;

            let (
                amqp_listener,
                amqps_listener,
                mgmt_listener,
                stream_listener,
                mqtt_listener,
                stomp_listener,
            ) = if rabbitmq.is_some() {
                let amqp = TcpListener::bind(cfg.rabbitmq.amqp_listen_addr).await?;
                let amqps = if tls_acceptor.is_some()
                    && let Some(addr) = cfg.rabbitmq.amqps_listen_addr
                {
                    Some(TcpListener::bind(addr).await?)
                } else {
                    None
                };
                let mgmt = TcpListener::bind(cfg.rabbitmq.management_listen_addr).await?;
                let stream = if cfg.rabbitmq.stream_enabled {
                    Some(TcpListener::bind(cfg.rabbitmq.stream_listen_addr).await?)
                } else {
                    None
                };
                let mqtt = if cfg.rabbitmq.mqtt_enabled {
                    Some(TcpListener::bind(cfg.rabbitmq.mqtt_listen_addr).await?)
                } else {
                    None
                };
                let stomp = if cfg.rabbitmq.stomp_enabled {
                    Some(TcpListener::bind(cfg.rabbitmq.stomp_listen_addr).await?)
                } else {
                    None
                };
                (Some(amqp), amqps, Some(mgmt), stream, mqtt, stomp)
            } else {
                (None, None, None, None, None, None)
            };

            let (namesrv_listener, broker_listener, vip_listener, grpc_listener) =
                if rocketmq.is_some() {
                    let namesrv = TcpListener::bind(cfg.rocketmq.namesrv_listen_addr).await?;
                    let broker = TcpListener::bind(cfg.rocketmq.broker_listen_addr).await?;
                    let vip = TcpListener::bind(cfg.rocketmq.vip_listen_addr).await?;
                    let grpc = TcpListener::bind(cfg.rocketmq.grpc_proxy_listen_addr).await?;
                    (Some(namesrv), Some(broker), Some(vip), Some(grpc))
                } else {
                    (None, None, None, None)
                };

            Ok((
                admin_listener,
                admin_addr,
                amqp_listener,
                amqps_listener,
                mgmt_listener,
                stream_listener,
                mqtt_listener,
                stomp_listener,
                namesrv_listener,
                broker_listener,
                vip_listener,
                grpc_listener,
            ))
        }
        .await;

        let (
            admin_listener,
            admin_addr,
            amqp_listener,
            amqps_listener,
            mgmt_listener,
            stream_listener,
            mqtt_listener,
            stomp_listener,
            namesrv_listener,
            broker_listener,
            vip_listener,
            grpc_listener,
        ) = match init_result {
            Ok(listeners) => listeners,
            Err(e) => {
                // Roll back ClusterNode, opened brokers, and storage locks on partial startup failure.
                let _ = cluster.transfer_leadership_and_shutdown().await;
                if let Some(rmq) = rabbitmq.take() {
                    let _ = rmq.shutdown().await;
                }
                if let Some(rocket) = rocketmq.take() {
                    let _ = rocket.shutdown().await;
                }
                let _ = storage.shutdown().await;
                return Err(e);
            }
        };

        let bound_addrs = BoundAddresses {
            admin: admin_addr,
            raft: cluster.local_raft_addr(),
            amqp: amqp_listener.as_ref().and_then(|l| l.local_addr().ok()),
            amqps: amqps_listener.as_ref().and_then(|l| l.local_addr().ok()),
            rabbitmq_management: mgmt_listener.as_ref().and_then(|l| l.local_addr().ok()),
            rabbitmq_stream: stream_listener.as_ref().and_then(|l| l.local_addr().ok()),
            mqtt: mqtt_listener.as_ref().and_then(|l| l.local_addr().ok()),
            stomp: stomp_listener.as_ref().and_then(|l| l.local_addr().ok()),
            rocketmq_namesrv: namesrv_listener.as_ref().and_then(|l| l.local_addr().ok()),
            rocketmq_broker: broker_listener.as_ref().and_then(|l| l.local_addr().ok()),
            rocketmq_vip: vip_listener.as_ref().and_then(|l| l.local_addr().ok()),
            rocketmq_grpc: grpc_listener.as_ref().and_then(|l| l.local_addr().ok()),
        };

        // Update RocketMQ broker advertise endpoint with actual bound ports.
        let local_rocket_endpoint = if let Some(rocket_broker) = &rocketmq {
            let broker_port = bound_addrs
                .rocketmq_broker
                .map(|a| a.port())
                .unwrap_or_else(|| cfg.rocketmq.broker_listen_addr.port());
            let grpc_port = bound_addrs
                .rocketmq_grpc
                .map(|a| a.port())
                .unwrap_or_else(|| cfg.rocketmq.grpc_proxy_listen_addr.port());
            let ep = ClusterBrokerEndpoint {
                broker_name: rocket_broker.broker_name().to_owned(),
                broker_id: 0,
                broker_addr: format!("{}:{broker_port}", cfg.cluster.advertise_addr),
                grpc_addr: format!("{}:{grpc_port}", cfg.cluster.advertise_addr),
            };
            rocket_broker.update_cluster_brokers(vec![ep.clone()]);
            Some(ep)
        } else {
            None
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let bridge = ClusterBridge::attach(
            Arc::clone(&cluster),
            storage.meta_kv(),
            rabbitmq.clone(),
            rocketmq.clone(),
            local_rocket_endpoint,
            shutdown_rx.clone(),
        );

        let links = rabbitmq
            .as_ref()
            .map(|b| LinkSupervisor::start(&cfg, Arc::clone(b), shutdown_rx.clone()));

        let resources = Arc::new(RwLock::new(ResourcePressureSnapshot {
            disk_usage_ratio: None,
            disk_watermark: cfg.storage.disk_usage_watermark,
            process_rss_bytes: None,
            max_memory_bytes: cfg.node.max_memory_bytes.as_u64(),
            backpressure_active: false,
            reason: String::new(),
        }));

        let mut server_tasks = Vec::new();

        // Unified Disk + Process RSS memory backpressure watchdog.
        server_tasks.push(spawn_resource_watchdog(
            cfg.node.data_dir.clone(),
            cfg.storage.disk_usage_watermark,
            cfg.node.max_memory_bytes.as_u64(),
            rabbitmq.clone(),
            rocketmq.clone(),
            Arc::clone(&resources),
            shutdown_rx.clone(),
        ));

        // RabbitMQ full protocol suite.
        if let Some(rmq_broker) = &rabbitmq {
            let amqp10_enabled = cfg.rabbitmq.amqp10_enabled;

            if let Some(listener) = amqp_listener {
                let b = Arc::clone(rmq_broker);
                let rx = shutdown_rx.clone();
                server_tasks.push(tokio::spawn(async move {
                    if let Err(e) =
                        start_multiplexed_amqp_listener(listener, None, amqp10_enabled, b, rx).await
                    {
                        error!(error = %e, "AMQP 0-9-1/1.0 listener exited with error");
                    }
                }));
            }

            if let (Some(listener), Some(acceptor)) = (amqps_listener, tls_acceptor.clone()) {
                let b = Arc::clone(rmq_broker);
                let rx = shutdown_rx.clone();
                server_tasks.push(tokio::spawn(async move {
                    if let Err(e) = start_multiplexed_amqp_listener(
                        listener,
                        Some(acceptor),
                        amqp10_enabled,
                        b,
                        rx,
                    )
                    .await
                    {
                        error!(error = %e, "AMQPS TLS listener exited with error");
                    }
                }));
            }

            if let Some(listener) = mgmt_listener {
                let b = Arc::clone(rmq_broker);
                let rx = shutdown_rx.clone();
                let tls_opt = tls_acceptor.clone();
                server_tasks.push(tokio::spawn(async move {
                    let res = match tls_opt {
                        Some(acc) => start_management_tls_server(listener, acc, b, rx).await,
                        None => start_management_server(listener, b, rx).await,
                    };
                    if let Err(e) = res {
                        error!(error = %e, "RabbitMQ Management HTTP/HTTPS server exited with error");
                    }
                }));
            }

            if let Some(listener) = stream_listener {
                let b = Arc::clone(rmq_broker);
                let rx = shutdown_rx.clone();
                let stream_port = bound_addrs
                    .rabbitmq_stream
                    .map(|a| u32::from(a.port()))
                    .unwrap_or(5552);
                let stream_cfg = StreamServerConfig {
                    advertise_host: cfg.cluster.advertise_addr.clone(),
                    advertise_port: stream_port,
                    frame_max: 1_048_576,
                    heartbeat_secs: u32::from(cfg.rabbitmq.heartbeat_secs),
                };
                server_tasks.push(tokio::spawn(async move {
                    if let Err(e) = start_stream_server(listener, b, stream_cfg, rx).await {
                        error!(error = %e, "RabbitMQ Stream server exited with error");
                    }
                }));
            }

            if let Some(listener) = mqtt_listener {
                let b = Arc::clone(rmq_broker);
                let rx = shutdown_rx.clone();
                server_tasks.push(tokio::spawn(async move {
                    if let Err(e) = start_mqtt_server(listener, b, rx).await {
                        error!(error = %e, "MQTT server exited with error");
                    }
                }));
            }

            if let Some(listener) = stomp_listener {
                let b = Arc::clone(rmq_broker);
                let rx = shutdown_rx.clone();
                server_tasks.push(tokio::spawn(async move {
                    if let Err(e) = start_stomp_server(listener, b, rx).await {
                        error!(error = %e, "STOMP server exited with error");
                    }
                }));
            }
        }

        // RocketMQ 4.x & 5.x suite (plain or pure-Rust TLS).
        if let Some(rocket_broker) = &rocketmq {
            let rocket_tls = cfg.tls.enabled && cfg.tls.rocketmq_tls_enabled;

            if let Some(listener) = namesrv_listener {
                let b = Arc::clone(rocket_broker);
                let rx = shutdown_rx.clone();
                let tls_opt = if rocket_tls {
                    tls_acceptor.clone()
                } else {
                    None
                };
                server_tasks.push(tokio::spawn(async move {
                    let res = match tls_opt {
                        Some(acc) => start_namesrv_tls(listener, acc, b, rx).await,
                        None => start_namesrv(listener, b, rx).await,
                    };
                    if let Err(e) = res {
                        error!(error = %e, "RocketMQ Embedded NameServer exited with error");
                    }
                }));
            }

            if let Some(listener) = broker_listener {
                let b = Arc::clone(rocket_broker);
                let rx = shutdown_rx.clone();
                let tls_opt = if rocket_tls {
                    tls_acceptor.clone()
                } else {
                    None
                };
                server_tasks.push(tokio::spawn(async move {
                    let res = match tls_opt {
                        Some(acc) => start_broker_remoting_tls(listener, acc, b, rx).await,
                        None => start_broker_remoting(listener, b, rx).await,
                    };
                    if let Err(e) = res {
                        error!(error = %e, "RocketMQ Broker Remoting server exited with error");
                    }
                }));
            }

            if let Some(listener) = vip_listener {
                let b = Arc::clone(rocket_broker);
                let rx = shutdown_rx.clone();
                let tls_opt = if rocket_tls {
                    tls_acceptor.clone()
                } else {
                    None
                };
                server_tasks.push(tokio::spawn(async move {
                    let res = match tls_opt {
                        Some(acc) => start_broker_remoting_tls(listener, acc, b, rx).await,
                        None => start_broker_remoting(listener, b, rx).await,
                    };
                    if let Err(e) = res {
                        error!(error = %e, "RocketMQ VIP Remoting server exited with error");
                    }
                }));
            }

            if let Some(listener) = grpc_listener {
                let b = Arc::clone(rocket_broker);
                let rx = shutdown_rx.clone();
                server_tasks.push(tokio::spawn(async move {
                    let res = match grpc_tls_pem {
                        Some((cert, key, client_ca)) => {
                            start_grpc_proxy_tls(listener, cert, key, client_ca, b, rx).await
                        }
                        None => start_grpc_proxy(listener, b, rx).await,
                    };
                    if let Err(e) = res {
                        error!(error = %e, "RocketMQ 5.x gRPC Proxy exited with error");
                    }
                }));
            }
        }

        // Unified Admin / Embedded Web Console / Cluster API / Prometheus HTTP server.
        let admin_state = AdminState {
            config: Arc::clone(&cfg),
            storage: Arc::clone(&storage),
            cluster: Arc::clone(&cluster),
            rabbitmq: rabbitmq.clone(),
            rocketmq: rocketmq.clone(),
            bound_addrs: bound_addrs.clone(),
            resources,
            prometheus,
        };
        let admin_app = build_router(admin_state);
        let mut admin_shutdown = shutdown_rx.clone();
        server_tasks.push(tokio::spawn(async move {
            let res = axum::serve(admin_listener, admin_app)
                .with_graceful_shutdown(async move {
                    let _ = admin_shutdown.wait_for(|v| *v).await;
                })
                .await;
            if let Err(e) = res {
                error!(error = %e, "Admin HTTP server exited with error");
            }
        }));

        info!(
            node_id = cfg.node.node_id,
            admin = %bound_addrs.admin,
            raft = ?bound_addrs.raft,
            amqp = ?bound_addrs.amqp,
            amqps = ?bound_addrs.amqps,
            rmq_mgmt = ?bound_addrs.rabbitmq_management,
            rmq_stream = ?bound_addrs.rabbitmq_stream,
            mqtt = ?bound_addrs.mqtt,
            stomp = ?bound_addrs.stomp,
            rocket_namesrv = ?bound_addrs.rocketmq_namesrv,
            rocket_broker = ?bound_addrs.rocketmq_broker,
            rocket_vip = ?bound_addrs.rocketmq_vip,
            rocket_grpc = ?bound_addrs.rocketmq_grpc,
            "RustMQ node is online with full protocol suite"
        );

        Ok(Self {
            config: cfg,
            storage,
            cluster,
            rabbitmq,
            rocketmq,
            bound_addrs,
            shutdown_tx,
            bridge: Some(bridge),
            links,
            server_tasks,
        })
    }

    pub fn config(&self) -> &RustMqConfig {
        &self.config
    }

    pub fn bound_addrs(&self) -> &BoundAddresses {
        &self.bound_addrs
    }

    pub fn cluster(&self) -> Arc<ClusterNode> {
        Arc::clone(&self.cluster)
    }

    pub fn rabbitmq(&self) -> Option<Arc<RabbitMqBroker>> {
        self.rabbitmq.clone()
    }

    pub fn rocketmq(&self) -> Option<Arc<RocketMqBroker>> {
        self.rocketmq.clone()
    }

    pub fn storage(&self) -> Arc<StorageHub> {
        Arc::clone(&self.storage)
    }

    /// Graceful ordered shutdown releasing every socket, background task, Raft leadership,
    /// protocol engine, and storage lock deterministically.
    pub async fn shutdown(mut self) -> Result<()> {
        info!(node_id = self.config.node.node_id, "shutting down RustMQ node");
        let _ = self.shutdown_tx.send(true);

        for mut task in self.server_tasks.drain(..) {
            tokio::select! {
                _ = &mut task => {}
                _ = tokio::time::sleep(Duration::from_millis(800)) => {
                    task.abort();
                    let _ = task.await;
                }
            }
        }

        if let Some(links) = self.links.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), links.join()).await;
        }

        if let Some(bridge) = self.bridge.take() {
            bridge.shutdown().await;
        }

        if let Err(e) = self.cluster.transfer_leadership_and_shutdown().await {
            error!(error = %e, "error during Multi-Raft leadership transfer/shutdown");
        }

        if let Some(rmq) = &self.rabbitmq {
            rmq.shutdown().await?;
        }
        if let Some(rocket) = &self.rocketmq {
            rocket.shutdown().await?;
        }

        self.storage.shutdown().await?;
        info!(node_id = self.config.node.node_id, "RustMQ node stopped cleanly");
        Ok(())
    }
}

/// Accepts AMQP connections (plain TCP or TLS) and sniffs the 8-byte AMQP protocol header
/// to dispatch AMQP 0-9-1 (`AMQP\0\0\9\1`) and ISO AMQP 1.0 (`AMQP\0\1\0\0` / `AMQP\3\1\0\0`)
/// natively on the same port (matching RabbitMQ 4.0).
async fn start_multiplexed_amqp_listener(
    listener: TcpListener,
    tls_acceptor: Option<TlsAcceptor>,
    amqp10_enabled: bool,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(
        addr = %local_addr,
        tls = tls_acceptor.is_some(),
        amqp10_enabled,
        "AMQP 0-9-1 / AMQP 1.0 multiplexed listener started"
    );
    let mut conns = JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((tcp, peer_addr)) => {
                        let _ = tcp.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let mut conn_shutdown = shutdown.clone();
                        let tls_ref = tls_acceptor.clone();
                        conns.spawn(async move {
                            let res = match tls_ref {
                                Some(acc) => {
                                    let hs = tokio::select! {
                                        res = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acc.accept(tcp)) => Some(res),
                                        _ = conn_shutdown.changed() => None,
                                    };
                                    match hs {
                                        Some(Ok(Ok(tls))) => {
                                            let stream = TransportStream::server_tls(tls);
                                            let peer_cert_id = stream.peer_cert_fingerprint();
                                            dispatch_amqp_stream(
                                                stream,
                                                peer_addr,
                                                peer_cert_id,
                                                amqp10_enabled,
                                                broker_ref,
                                                conn_shutdown,
                                            )
                                            .await
                                        }
                                        Some(Ok(Err(e))) => {
                                            debug!(peer = %peer_addr, error = %e, "AMQPS TLS handshake failed");
                                            Ok(())
                                        }
                                        Some(Err(_)) => {
                                            debug!(peer = %peer_addr, "AMQPS TLS handshake timed out");
                                            Ok(())
                                        }
                                        None => Ok(()),
                                    }
                                }
                                None => {
                                    dispatch_amqp_stream(
                                        tcp,
                                        peer_addr,
                                        None,
                                        amqp10_enabled,
                                        broker_ref,
                                        conn_shutdown,
                                    )
                                    .await
                                }
                            };
                            if let Err(e) = res {
                                debug!(peer = %peer_addr, error = %e, "AMQP connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "AMQP accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    let drain = async { while conns.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_millis(500), drain)
        .await
        .is_err()
    {
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }

    Ok(())
}

async fn dispatch_amqp_stream<S>(
    mut stream: S,
    peer_addr: SocketAddr,
    peer_cert_id: Option<String>,
    amqp10_enabled: bool,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut header = [0u8; 8];
    tokio::select! {
        res = tokio::time::timeout(AMQP_HEADER_READ_TIMEOUT, stream.read_exact(&mut header)) => {
            match res {
                Ok(Ok(_)) => {}
                Ok(Err(_)) => return Ok(()),
                Err(_) => {
                    debug!(peer = %peer_addr, "AMQP protocol header read timed out");
                    return Ok(());
                }
            }
        }
        _ = shutdown.changed() => {
            return Ok(());
        }
    }

    if header == AMQP_PROTOCOL_HEADER {
        handle_amqp091_stream(stream, Some(header), peer_addr, peer_cert_id, broker, shutdown).await
    } else if amqp10_enabled && is_amqp10_header(&header) {
        handle_amqp10_stream(stream, header, peer_addr, peer_cert_id, broker, shutdown).await
    } else {
        let _ = stream.write_all(&AMQP_PROTOCOL_HEADER).await;
        let _ = stream.flush().await;
        Err(RustMqError::Protocol(format!(
            "unsupported AMQP protocol header from {peer_addr}: {header:?}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustmq_config::{ClusterMode, PeerConfig};
    use tempfile::tempdir;

    #[tokio::test]
    async fn server_start_failure_rolls_back_cluster_and_storage_locks_cleanly() {
        let dir = tempdir().unwrap();
        // Occupy a TCP port to force RustMqServer::start to fail AFTER ClusterNode::start.
        let blocker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let occupied = blocker.local_addr().unwrap();

        let raft_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raft_addr = raft_probe.local_addr().unwrap();
        drop(raft_probe);

        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.storage.disk_usage_watermark = 0.99;
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = raft_addr;
        cfg.cluster.default_replication_factor = 1;
        cfg.cluster.data_shard_count = 1;
        cfg.cluster.peers = vec![PeerConfig {
            id: 1,
            addr: raft_addr,
        }];
        cfg.observability.admin_listen_addr = occupied;
        cfg.observability.prometheus_enabled = false;
        cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
        cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
        cfg.rabbitmq.stream_enabled = false;
        cfg.rabbitmq.mqtt_enabled = false;
        cfg.rabbitmq.stomp_enabled = false;
        cfg.rocketmq.enabled = false;

        let err = RustMqServer::start(cfg.clone(), false).await;
        assert!(err.is_err(), "start must fail on occupied admin port");

        // Raft listener port and redb storage lock must be released immediately on rollback!
        drop(blocker);
        cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
        let srv = RustMqServer::start(cfg, false)
            .await
            .expect("retry on same data_dir and raft_listen_addr must succeed after startup rollback");
        srv.shutdown().await.unwrap();
    }
}
