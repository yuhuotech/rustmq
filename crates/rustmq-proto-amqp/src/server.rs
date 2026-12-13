use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rustmq_common::tls::TransportStream;
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::{
    AmqpError, BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions,
    ExchangeDeclareOptions, FieldTable, FieldValue, PublishRequest, QueueDeclareOptions,
    RabbitMqBroker, RmqResult, UserMeta, reply_code,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

use crate::codec::{
    BASIC_CLASS_ID, decode_content_header, decode_field_table_entries,
    encode_content_header_parts,
};
use crate::frame::{
    AMQP_PROTOCOL_HEADER, FRAME_BODY, FRAME_HEADER, FRAME_HEARTBEAT, FRAME_METHOD, FrameReadError,
    MIN_FRAME_MAX, RawFrame, read_frame_buffered, split_body_frames, write_frame,
};
use crate::method::AmqpMethod;

const DEFAULT_CHANNEL_MAX: u16 = 2047;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 256;
const MAX_MESSAGE_BODY_SIZE: u64 = 64 * 1024 * 1024;
const MAX_PIPELINED_PUBLISH_BATCH: usize = 64;
const MAX_PIPELINED_PUBLISH_BYTES: usize = 4 * 1024 * 1024;
const MAX_PIPELINED_ACK_BATCH: usize = 64;

#[derive(Debug, Default)]
struct ClientCapabilities {
    connection_blocked: bool,
    consumer_cancel_notify: bool,
    authentication_failure_close: bool,
}

struct PendingPublish {
    exchange: String,
    routing_key: String,
    mandatory: bool,
    immediate: bool,
    header: Option<BasicProperties>,
    expected_body_size: u64,
    body: BytesMut,
}

struct ChannelIoState {
    generation: u64,
    last_declared_queue: Option<String>,
    pending_publish: Option<PendingPublish>,
}

impl ChannelIoState {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            last_declared_queue: None,
            pending_publish: None,
        }
    }
}

async fn await_handshake<F, T>(
    deadline: tokio::time::Instant,
    shutdown: &mut watch::Receiver<bool>,
    fut: F,
) -> Option<T>
where
    F: std::future::Future<Output = T>,
{
    if *shutdown.borrow() {
        return None;
    }
    tokio::select! {
        res = tokio::time::timeout_at(deadline, fut) => res.ok(),
        _ = shutdown.changed() => None,
    }
}

/// Start the AMQP 0-9-1 TCP server accepting connections until `shutdown` signals `true`.
pub async fn start_amqp_server(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "AMQP 0-9-1 TCP listener started");
    let mut conns = tokio::task::JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let conn_shutdown = shutdown.clone();
                        conns.spawn(async move {
                            if let Err(e) = handle_amqp091_stream(
                                stream,
                                None,
                                peer_addr,
                                None,
                                broker_ref,
                                conn_shutdown,
                            ).await {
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
                    info!(addr = %local_addr, "AMQP 0-9-1 listener shutting down");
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

/// Start the AMQPS (AMQP 0-9-1 over TLS/mTLS, port 5671) server until `shutdown` signals `true`.
pub async fn start_amqps_server(
    listener: TcpListener,
    tls_acceptor: TlsAcceptor,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "AMQPS (TLS) listener started");
    let mut conns = tokio::task::JoinSet::new();
    let hs_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_TLS_HANDSHAKES));

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((tcp_stream, peer_addr)) => {
                        let _ = tcp_stream.set_nodelay(true);
                        let acceptor = tls_acceptor.clone();
                        let broker_ref = Arc::clone(&broker);
                        let mut conn_shutdown = shutdown.clone();
                        let sem = Arc::clone(&hs_sem);
                        conns.spawn(async move {
                            let hs_deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
                            let permit = tokio::select! {
                                res = tokio::time::timeout_at(hs_deadline, sem.acquire_owned()) => match res {
                                    Ok(Ok(p)) => p,
                                    _ => return,
                                },
                                _ = conn_shutdown.changed() => return,
                            };
                            let hs = tokio::select! {
                                res = tokio::time::timeout_at(hs_deadline, acceptor.accept(tcp_stream)) => Some(res),
                                _ = conn_shutdown.changed() => None,
                            };
                            drop(permit);
                            let tls_stream = match hs {
                                Some(Ok(Ok(s))) => s,
                                Some(Ok(Err(e))) => {
                                    debug!(peer = %peer_addr, error = %e, "AMQPS TLS handshake failed");
                                    return;
                                }
                                Some(Err(_)) => {
                                    debug!(peer = %peer_addr, "AMQPS TLS handshake timed out");
                                    return;
                                }
                                None => return,
                            };
                            let transport = TransportStream::server_tls(tls_stream);
                            let peer_cert_id = transport.peer_cert_fingerprint();
                            if let Err(e) = handle_amqp091_stream(
                                transport,
                                None,
                                peer_addr,
                                peer_cert_id,
                                broker_ref,
                                conn_shutdown,
                            ).await {
                                debug!(peer = %peer_addr, error = %e, "AMQPS connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "AMQPS accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    info!(addr = %local_addr, "AMQPS (TLS) listener shutting down");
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

/// Handle a single AMQP 0-9-1 stream (plain TCP, TLS `TransportStream`, or pre-sniffed multiplexed stream).
///
/// When `first_8_bytes` is `Some(hdr)`, the caller (e.g. a port-5672 AMQP 0-9-1 / 1.0 multiplexer)
/// has already read the 8-byte protocol header from `stream`.
pub async fn handle_amqp091_stream<S>(
    mut stream: S,
    first_8_bytes: Option<[u8; 8]>,
    peer_addr: SocketAddr,
    peer_cert_id: Option<String>,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if *shutdown.borrow() {
        return Ok(());
    }
    let handshake_deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;

    // 1. Validate exact AMQP 0-9-1 protocol header.
    let proto_hdr = match first_8_bytes {
        Some(hdr) => hdr,
        None => {
            let mut hdr = [0u8; 8];
            match await_handshake(handshake_deadline, &mut shutdown, stream.read_exact(&mut hdr))
                .await
            {
                Some(Ok(_)) => hdr,
                _ => return Ok(()),
            }
        }
    };
    if proto_hdr != AMQP_PROTOCOL_HEADER {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            async {
                let _ = stream.write_all(&AMQP_PROTOCOL_HEADER).await;
                let _ = stream.flush().await;
            },
        )
        .await;
        return Err(RustMqError::Protocol(format!(
            "invalid AMQP protocol header from {peer_addr}: {proto_hdr:?}"
        )));
    }

    // 2. Send Connection.Start advertising full RabbitMQ capabilities.
    let mechanisms = if peer_cert_id.is_some() {
        "PLAIN AMQPLAIN EXTERNAL"
    } else {
        "PLAIN AMQPLAIN"
    };
    let start_method = AmqpMethod::ConnectionStart {
        version_major: 0,
        version_minor: 9,
        server_properties: build_server_properties(&broker),
        mechanisms: mechanisms.into(),
        locales: "en_US".into(),
    };
    match await_handshake(
        handshake_deadline,
        &mut shutdown,
        send_method_and_flush(&mut stream, 0, &start_method),
    )
    .await
    {
        Some(Ok(())) => {}
        Some(Err(e)) => return Err(e.into()),
        None => return Ok(()),
    }

    let server_frame_max = broker.config().frame_max.max(MIN_FRAME_MAX);
    let server_heartbeat = broker.config().heartbeat_secs;
    let mut read_buf = BytesMut::with_capacity(64 * 1024);

    // 3. Receive Connection.StartOk and authenticate.
    let start_ok_frame = match await_handshake(
        handshake_deadline,
        &mut shutdown,
        read_frame_buffered(&mut stream, &mut read_buf, server_frame_max),
    )
    .await
    {
        Some(Ok(f)) => f,
        Some(Err(FrameReadError::Protocol(err))) => {
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                send_connection_close(&mut stream, &err),
            )
            .await;
            return Ok(());
        }
        _ => return Ok(()),
    };
    if start_ok_frame.channel != 0 || start_ok_frame.frame_type != FRAME_METHOD {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(
                &mut stream,
                &AmqpError::unexpected_frame("expected Connection.StartOk on channel 0"),
            ),
        )
        .await;
        return Ok(());
    }
    let (client_properties, mechanism, response) = match AmqpMethod::decode(&start_ok_frame.payload)
    {
        Ok(AmqpMethod::ConnectionStartOk {
            client_properties,
            mechanism,
            response,
            ..
        }) => (client_properties, mechanism, response),
        Ok(_) => {
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                send_connection_close(
                    &mut stream,
                    &AmqpError::unexpected_frame("expected Connection.StartOk"),
                ),
            )
            .await;
            return Ok(());
        }
        Err(err) => {
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                send_connection_close(&mut stream, &err),
            )
            .await;
            return Ok(());
        }
    };

    let client_caps = extract_client_capabilities(&client_properties);
    let user_meta = match authenticate_sasl(
        &broker,
        &mechanism,
        &response,
        peer_cert_id.as_deref(),
    ) {
        Some(u) => u,
        None => {
            if client_caps.authentication_failure_close {
                let err = AmqpError::hard(
                    reply_code::ACCESS_REFUSED,
                    10,
                    10,
                    format!(
                        "ACCESS_REFUSED - Login was refused using authentication mechanism {mechanism}"
                    ),
                );
                let _ = await_handshake(
                    handshake_deadline,
                    &mut shutdown,
                    send_connection_close(&mut stream, &err),
                )
                .await;
            }
            return Ok(());
        }
    };
    let username = user_meta.name.clone();

    // 4. Send Connection.Tune and read Connection.TuneOk.
    let tune = AmqpMethod::ConnectionTune {
        channel_max: DEFAULT_CHANNEL_MAX,
        frame_max: server_frame_max,
        heartbeat: server_heartbeat,
    };
    match await_handshake(
        handshake_deadline,
        &mut shutdown,
        send_method_and_flush(&mut stream, 0, &tune),
    )
    .await
    {
        Some(Ok(())) => {}
        Some(Err(e)) => return Err(e.into()),
        None => return Ok(()),
    }

    let tune_ok_frame = match await_handshake(
        handshake_deadline,
        &mut shutdown,
        read_frame_buffered(&mut stream, &mut read_buf, server_frame_max),
    )
    .await
    {
        Some(Ok(f)) => f,
        Some(Err(FrameReadError::Protocol(err))) => {
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                send_connection_close(&mut stream, &err),
            )
            .await;
            return Ok(());
        }
        _ => return Ok(()),
    };
    if tune_ok_frame.channel != 0 || tune_ok_frame.frame_type != FRAME_METHOD {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(
                &mut stream,
                &AmqpError::unexpected_frame("expected Connection.TuneOk on channel 0"),
            ),
        )
        .await;
        return Ok(());
    }
    let (client_channel_max, client_frame_max, client_heartbeat) =
        match AmqpMethod::decode(&tune_ok_frame.payload) {
            Ok(AmqpMethod::ConnectionTuneOk {
                channel_max,
                frame_max,
                heartbeat,
            }) => (channel_max, frame_max, heartbeat),
            _ => {
                let _ = await_handshake(
                    handshake_deadline,
                    &mut shutdown,
                    send_connection_close(
                        &mut stream,
                        &AmqpError::unexpected_frame("expected Connection.TuneOk on channel 0"),
                    ),
                )
                .await;
                return Ok(());
            }
        };

    if client_frame_max != 0 && client_frame_max < MIN_FRAME_MAX {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(
                &mut stream,
                &AmqpError::syntax_error(
                    10,
                    31,
                    format!("SYNTAX_ERROR - frame_max {client_frame_max} below minimum {MIN_FRAME_MAX}"),
                ),
            ),
        )
        .await;
        return Ok(());
    }
    if server_frame_max != 0 && client_frame_max > server_frame_max {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(
                &mut stream,
                &AmqpError::hard(
                    reply_code::NOT_ALLOWED,
                    10,
                    31,
                    format!(
                        "NOT_ALLOWED - frame_max {client_frame_max} exceeds server frame_max {server_frame_max}"
                    ),
                ),
            ),
        )
        .await;
        return Ok(());
    }
    if DEFAULT_CHANNEL_MAX != 0 && client_channel_max > DEFAULT_CHANNEL_MAX {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(
                &mut stream,
                &AmqpError::hard(
                    reply_code::NOT_ALLOWED,
                    10,
                    31,
                    format!(
                        "NOT_ALLOWED - channel_max {client_channel_max} exceeds server channel_max {DEFAULT_CHANNEL_MAX}"
                    ),
                ),
            ),
        )
        .await;
        return Ok(());
    }

    let channel_max = negotiate_u16(DEFAULT_CHANNEL_MAX, client_channel_max);
    let frame_max = negotiate_u32(server_frame_max, client_frame_max);
    let heartbeat = negotiate_heartbeat(server_heartbeat, client_heartbeat);

    // 5. Read Connection.Open and validate virtual host access.
    let open_frame = match await_handshake(
        handshake_deadline,
        &mut shutdown,
        read_frame_buffered(&mut stream, &mut read_buf, frame_max),
    )
    .await
    {
        Some(Ok(f)) => f,
        Some(Err(FrameReadError::Protocol(err))) => {
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                send_connection_close(&mut stream, &err),
            )
            .await;
            return Ok(());
        }
        _ => return Ok(()),
    };
    if open_frame.channel != 0 || open_frame.frame_type != FRAME_METHOD {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(
                &mut stream,
                &AmqpError::unexpected_frame("expected Connection.Open on channel 0"),
            ),
        )
        .await;
        return Ok(());
    }
    let vhost = match AmqpMethod::decode(&open_frame.payload) {
        Ok(AmqpMethod::ConnectionOpen { virtual_host, .. }) => virtual_host,
        _ => {
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                send_connection_close(
                    &mut stream,
                    &AmqpError::unexpected_frame("expected Connection.Open on channel 0"),
                ),
            )
            .await;
            return Ok(());
        }
    };

    if let Err(err) = broker.user_meta_has_vhost_access(&user_meta, &vhost) {
        let _ = await_handshake(
            handshake_deadline,
            &mut shutdown,
            send_connection_close(&mut stream, &err),
        )
        .await;
        return Ok(());
    }

    let conn_id = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: vhost.clone(),
            user: username.clone(),
            peer_host: peer_addr.ip().to_string(),
            peer_port: peer_addr.port(),
            client_properties,
            frame_max,
            heartbeat,
        },
        user_meta.jwt,
    );
    struct ConnCleanupGuard {
        broker: Arc<RabbitMqBroker>,
        conn_id: u64,
    }
    impl Drop for ConnCleanupGuard {
        fn drop(&mut self) {
            self.broker.close_connection(self.conn_id);
        }
    }
    let _conn_guard = ConnCleanupGuard {
        broker: Arc::clone(&broker),
        conn_id,
    };
    let mut force_close_rx = broker.subscribe_connection_close(conn_id);

    match await_handshake(
        handshake_deadline,
        &mut shutdown,
        send_method_and_flush(
            &mut stream,
            0,
            &AmqpMethod::ConnectionOpenOk {
                reserved_1: String::new(),
            },
        ),
    )
    .await
    {
        Some(Ok(())) => {}
        Some(Err(e)) => return Err(e.into()),
        None => return Ok(()),
    }

    // 6. Split stream for cancellation-safe full-duplex session loop.
    let (mut read_half, write_half) = tokio::io::split(stream);
    let mut writer = BufWriter::with_capacity(128 * 1024, write_half);

    if force_close_rx.as_ref().is_none_or(|rx| *rx.borrow()) {
        let err = AmqpError::hard(
            reply_code::CONNECTION_FORCED,
            0,
            0,
            "CONNECTION_FORCED - closed via management plugin",
        );
        send_connection_close(&mut writer, &err).await;
        return Ok(());
    }

    let (inbound_tx, mut inbound_rx) =
        mpsc::channel::<std::result::Result<RawFrame, FrameReadError>>(1024);
    let reader_task = tokio::spawn(async move {
        loop {
            let res = read_frame_buffered(&mut read_half, &mut read_buf, frame_max).await;
            let is_err = res.is_err();
            if inbound_tx.send(res).await.is_err() || is_err {
                break;
            }
        }
    });
    struct TaskAbortGuard(tokio::task::JoinHandle<()>);
    impl Drop for TaskAbortGuard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _reader_guard = TaskAbortGuard(reader_task);

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<(u16, u64, ChannelEvent)>();
    let mut blocked_rx = broker.subscribe_blocked();
    let mut is_currently_blocked = false;

    // Immediately inform newly opened connection if broker is already blocked.
    {
        let (blocked, reason) = blocked_rx.borrow().clone();
        if blocked && client_caps.connection_blocked {
            is_currently_blocked = true;
            let _ = send_method_and_flush(
                &mut writer,
                0,
                &AmqpMethod::ConnectionBlocked { reason },
            )
            .await;
        }
    }

    let mut open_channels: HashMap<u16, ChannelIoState> = HashMap::new();
    let mut closing_channels: HashSet<u16> = HashSet::new();
    let mut last_inbound_at = Instant::now();

    let hb_period = if heartbeat > 0 {
        Duration::from_millis((u64::from(heartbeat) * 1000 / 2).max(250))
    } else {
        Duration::from_secs(3600)
    };
    let mut hb_ticker = tokio::time::interval(hb_period);
    hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip immediate first tick.
    hb_ticker.tick().await;

    let mut session_ctx = SessionContext {
        conn_id,
        vhost,
        user: username,
        channel_max,
        frame_max,
        broker: Arc::clone(&broker),
        event_tx,
        open_channels: &mut open_channels,
        closing_channels: &mut closing_channels,
        client_caps: &client_caps,
    };

    let mut deferred_inbound: Option<std::result::Result<RawFrame, FrameReadError>> = None;

    'conn: loop {
        if let Some(in_item) = deferred_inbound.take() {
            match in_item {
                Ok(frame) => {
                    last_inbound_at = Instant::now();
                    match handle_inbound_frame(
                        &mut session_ctx,
                        &mut writer,
                        &mut event_rx,
                        &mut inbound_rx,
                        &mut deferred_inbound,
                        frame,
                    )
                    .await
                    {
                        Ok(true) => continue,
                        Ok(false) => break,
                        Err(e) => {
                            debug!(conn_id, error = %e, "AMQP writer error");
                            break;
                        }
                    }
                }
                Err(FrameReadError::Protocol(err)) => {
                    send_connection_close(&mut writer, &err).await;
                    break;
                }
                Err(FrameReadError::Eof | FrameReadError::Io(_)) => break,
            }
        }
        tokio::select! {
            maybe_in = inbound_rx.recv() => {
                match maybe_in {
                    Some(Ok(frame)) => {
                        last_inbound_at = Instant::now();
                        match handle_inbound_frame(
                            &mut session_ctx,
                            &mut writer,
                            &mut event_rx,
                            &mut inbound_rx,
                            &mut deferred_inbound,
                            frame,
                        )
                        .await
                        {
                            Ok(true) => {}
                            Ok(false) => break, // Clean Connection.Close
                            Err(e) => {
                                debug!(conn_id, error = %e, "AMQP writer error");
                                break;
                            }
                        }
                    }
                    Some(Err(FrameReadError::Protocol(err))) => {
                        send_connection_close(&mut writer, &err).await;
                        break;
                    }
                    Some(Err(FrameReadError::Eof | FrameReadError::Io(_))) | None => {
                        break;
                    }
                }
            }
            maybe_ev = event_rx.recv() => {
                let Some(first_ev) = maybe_ev else { break };
                if send_channel_event(&session_ctx, &mut writer, first_ev).await.is_err() {
                    break;
                }
                // Drain queued events in a batch before flushing for throughput.
                for _ in 0..256 {
                    match event_rx.try_recv() {
                        Ok(ev) => {
                            if send_channel_event(&session_ctx, &mut writer, ev).await.is_err() {
                                break 'conn;
                            }
                        }
                        Err(_) => break,
                    }
                }
                if flush_timed(&mut writer).await.is_err() {
                    break;
                }
            }
            _ = hb_ticker.tick(), if heartbeat > 0 => {
                let timeout = Duration::from_secs(u64::from(heartbeat).saturating_mul(2).max(2));
                if last_inbound_at.elapsed() > timeout {
                    warn!(conn_id, peer = %peer_addr, heartbeat, "missed AMQP heartbeat timeout; closing connection");
                    break;
                }
                if write_frame_timed(&mut writer, &RawFrame::heartbeat()).await.is_err()
                    || flush_timed(&mut writer).await.is_err()
                {
                    break;
                }
            }
            changed = blocked_rx.changed() => {
                if changed.is_ok() && client_caps.connection_blocked {
                    let (blocked, reason) = blocked_rx.borrow().clone();
                    if blocked && !is_currently_blocked {
                        is_currently_blocked = true;
                        let _ = send_method_and_flush(
                            &mut writer,
                            0,
                            &AmqpMethod::ConnectionBlocked { reason },
                        ).await;
                    } else if !blocked && is_currently_blocked {
                        is_currently_blocked = false;
                        let _ = send_method_and_flush(
                            &mut writer,
                            0,
                            &AmqpMethod::ConnectionUnblocked,
                        ).await;
                    }
                }
            }
            res = async {
                match force_close_rx.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                if res.is_err() || force_close_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                    let err = AmqpError::hard(
                        reply_code::CONNECTION_FORCED,
                        0,
                        0,
                        "CONNECTION_FORCED - closed via management plugin",
                    );
                    send_connection_close(&mut writer, &err).await;
                    break;
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    let err = AmqpError::hard(
                        reply_code::CONNECTION_FORCED,
                        0,
                        0,
                        "CONNECTION_FORCED - broker shutting down",
                    );
                    send_connection_close(&mut writer, &err).await;
                    break;
                }
            }
        }
    }

    Ok(())
}

struct SessionContext<'a> {
    conn_id: u64,
    vhost: String,
    user: String,
    channel_max: u16,
    frame_max: u32,
    broker: Arc<RabbitMqBroker>,
    event_tx: mpsc::UnboundedSender<(u16, u64, ChannelEvent)>,
    open_channels: &'a mut HashMap<u16, ChannelIoState>,
    closing_channels: &'a mut HashSet<u16>,
    client_caps: &'a ClientCapabilities,
}

fn resolve_channel_queue(
    ctx: &SessionContext<'_>,
    channel: u16,
    queue: String,
    class_id: u16,
    method_id: u16,
) -> RmqResult<String> {
    if !queue.is_empty() {
        return Ok(queue);
    }
    ctx.open_channels
        .get(&channel)
        .and_then(|s| s.last_declared_queue.clone())
        .ok_or_else(|| {
            AmqpError::not_found(
                class_id,
                method_id,
                "NOT_FOUND - no previously declared queue on channel",
            )
        })
}

/// Process a single inbound frame. Returns `Ok(true)` to continue, `Ok(false)` to close connection.
async fn handle_inbound_frame<W: AsyncWrite + Unpin>(
    ctx: &mut SessionContext<'_>,
    writer: &mut W,
    event_rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
    inbound_rx: &mut mpsc::Receiver<std::result::Result<RawFrame, FrameReadError>>,
    deferred_inbound: &mut Option<std::result::Result<RawFrame, FrameReadError>>,
    frame: RawFrame,
) -> std::io::Result<bool> {
    if frame.frame_type == FRAME_HEARTBEAT {
        return Ok(true);
    }

    let channel = frame.channel;

    // Channel 0 only accepts Connection methods.
    if channel == 0 {
        if frame.frame_type != FRAME_METHOD {
            send_connection_close(
                writer,
                &AmqpError::unexpected_frame("non-method frame received on channel 0"),
            )
            .await;
            return Ok(false);
        }
        let method = match AmqpMethod::decode(&frame.payload) {
            Ok(m) => m,
            Err(err) => {
                send_connection_close(writer, &err).await;
                return Ok(false);
            }
        };
        match method {
            AmqpMethod::ConnectionClose { .. } => {
                send_method_and_flush(writer, 0, &AmqpMethod::ConnectionCloseOk).await?;
                return Ok(false);
            }
            AmqpMethod::ConnectionCloseOk => {
                return Ok(false);
            }
            _ => {
                send_connection_close(
                    writer,
                    &AmqpError::command_invalid(
                        method.class_method_ids().0,
                        method.class_method_ids().1,
                        "COMMAND_INVALID - unexpected method on channel 0",
                    ),
                )
                .await;
                return Ok(false);
            }
        }
    }

    // Channel range check.
    if channel > ctx.channel_max {
        send_connection_close(
            writer,
            &AmqpError::channel_error(
                0,
                0,
                format!("CHANNEL_ERROR - channel {channel} exceeds channel_max {}", ctx.channel_max),
            ),
        )
        .await;
        return Ok(false);
    }

    // If this channel was closed by us due to a soft error, ignore stale frames until Channel.CloseOk,
    // while replying Channel.CloseOk to simultaneous peer Channel.Close per AMQP 0-9-1 §2.2.4.
    if ctx.closing_channels.contains(&channel) {
        if frame.frame_type == FRAME_METHOD {
            match AmqpMethod::decode(&frame.payload) {
                Ok(AmqpMethod::ChannelCloseOk) => {
                    ctx.closing_channels.remove(&channel);
                }
                Ok(AmqpMethod::ChannelClose { .. }) => {
                    send_method_and_flush(writer, channel, &AmqpMethod::ChannelCloseOk).await?;
                }
                _ => {}
            }
        }
        return Ok(true);
    }

    match frame.frame_type {
        FRAME_METHOD => {
            let method = match AmqpMethod::decode(&frame.payload) {
                Ok(m) => m,
                Err(err) => {
                    send_connection_close(writer, &err).await;
                    return Ok(false);
                }
            };

            // Handle Channel.Open on a not-yet-open channel.
            if let AmqpMethod::ChannelOpen { .. } = method {
                if ctx.open_channels.contains_key(&channel) {
                    send_connection_close(
                        writer,
                        &AmqpError::channel_error(
                            20,
                            10,
                            format!("CHANNEL_ERROR - second 'channel.open' seen on channel {channel}"),
                        ),
                    )
                    .await;
                    return Ok(false);
                }
                let generation = match ctx
                    .broker
                    .open_channel(ctx.conn_id, channel, ctx.event_tx.clone())
                {
                    Ok(generation) => generation,
                    Err(err) => {
                        send_connection_close(writer, &err).await;
                        return Ok(false);
                    }
                };
                ctx.open_channels
                    .insert(channel, ChannelIoState::new(generation));
                send_method_and_flush(
                    writer,
                    channel,
                    &AmqpMethod::ChannelOpenOk {
                        reserved_1: Vec::new(),
                    },
                )
                .await?;
                return Ok(true);
            }

            let Some(ch_state) = ctx.open_channels.get(&channel) else {
                send_connection_close(
                    writer,
                    &AmqpError::channel_error(
                        method.class_method_ids().0,
                        method.class_method_ids().1,
                        format!("CHANNEL_ERROR - expected 'channel.open' on channel {channel}"),
                    ),
                )
                .await;
                return Ok(false);
            };

            if ch_state.pending_publish.is_some() {
                send_connection_close(
                    writer,
                    &AmqpError::unexpected_frame(
                        "UNEXPECTED_FRAME - expected content header/body frame before next method",
                    ),
                )
                .await;
                return Ok(false);
            }

            let res = handle_channel_method(
                ctx,
                writer,
                event_rx,
                inbound_rx,
                deferred_inbound,
                channel,
                method,
            )
            .await;
            match res {
                Ok(keep_open) => Ok(keep_open),
                Err(err) => apply_amqp_error(ctx, writer, channel, err).await,
            }
        }
        FRAME_HEADER => {
            let Some(ch_state) = ctx.open_channels.get_mut(&channel) else {
                send_connection_close(
                    writer,
                    &AmqpError::channel_error(0, 0, "content header on closed channel"),
                )
                .await;
                return Ok(false);
            };
            let Some(pending) = ch_state.pending_publish.as_mut() else {
                send_connection_close(
                    writer,
                    &AmqpError::unexpected_frame("unexpected content header frame"),
                )
                .await;
                return Ok(false);
            };
            if pending.header.is_some() {
                send_connection_close(
                    writer,
                    &AmqpError::unexpected_frame("duplicate content header frame"),
                )
                .await;
                return Ok(false);
            }

            let header = match decode_content_header(&frame.payload) {
                Ok(h) => h,
                Err(err) => {
                    send_connection_close(writer, &err).await;
                    return Ok(false);
                }
            };
            if header.class_id != BASIC_CLASS_ID {
                send_connection_close(
                    writer,
                    &AmqpError::frame_error("FRAME_ERROR - content header class_id must be 60"),
                )
                .await;
                return Ok(false);
            }
            if header.body_size > MAX_MESSAGE_BODY_SIZE {
                send_connection_close(
                    writer,
                    &AmqpError::hard(
                        reply_code::CONTENT_TOO_LARGE,
                        BASIC_CLASS_ID,
                        40,
                        format!(
                            "CONTENT_TOO_LARGE - message body size {} exceeds maximum {}",
                            header.body_size, MAX_MESSAGE_BODY_SIZE
                        ),
                    ),
                )
                .await;
                return Ok(false);
            }

            pending.expected_body_size = header.body_size;
            pending.header = Some(header.properties);

            if header.body_size == 0 {
                let finished = ch_state.pending_publish.take().expect("pending exists");
                let batch = collect_pipelined_publishes(
                    ch_state,
                    channel,
                    finished,
                    inbound_rx,
                    deferred_inbound,
                );
                if let Err(err) = finish_publish_batch(ctx, channel, batch).await {
                    return apply_amqp_error(ctx, writer, channel, err).await;
                }
            }
            Ok(true)
        }
        FRAME_BODY => {
            let Some(ch_state) = ctx.open_channels.get_mut(&channel) else {
                send_connection_close(
                    writer,
                    &AmqpError::channel_error(0, 0, "content body on closed channel"),
                )
                .await;
                return Ok(false);
            };
            let Some(pending) = ch_state.pending_publish.as_mut() else {
                send_connection_close(
                    writer,
                    &AmqpError::unexpected_frame("unexpected content body frame"),
                )
                .await;
                return Ok(false);
            };
            if pending.header.is_none() {
                send_connection_close(
                    writer,
                    &AmqpError::unexpected_frame("content body received before content header"),
                )
                .await;
                return Ok(false);
            }

            let received = (pending.body.len() as u64).saturating_add(frame.payload.len() as u64);
            if received > pending.expected_body_size || received > MAX_MESSAGE_BODY_SIZE {
                send_connection_close(
                    writer,
                    &AmqpError::frame_error("FRAME_ERROR - content body exceeds header body_size"),
                )
                .await;
                return Ok(false);
            }
            pending.body.extend_from_slice(&frame.payload);
            if received == pending.expected_body_size {
                let finished = ch_state.pending_publish.take().expect("pending exists");
                let batch = collect_pipelined_publishes(
                    ch_state,
                    channel,
                    finished,
                    inbound_rx,
                    deferred_inbound,
                );
                if let Err(err) = finish_publish_batch(ctx, channel, batch).await {
                    return apply_amqp_error(ctx, writer, channel, err).await;
                }
            }
            Ok(true)
        }
        _ => {
            send_connection_close(writer, &AmqpError::frame_error("unsupported frame type")).await;
            Ok(false)
        }
    }
}

fn pending_to_request(pending: PendingPublish) -> PublishRequest {
    PublishRequest {
        exchange: pending.exchange,
        routing_key: pending.routing_key,
        mandatory: pending.mandatory,
        immediate: pending.immediate,
        properties: pending.header.unwrap_or_default(),
        body: pending.body.freeze(),
    }
}

/// Greedily drains already-buffered consecutive `Basic.Publish` frame triples on the same channel
/// so pipelined publishers coalesce into a single broker/storage batch. Any non-matching or
/// malformed frame is stashed in `deferred_inbound` for normal error-handling on the next iteration.
fn collect_pipelined_publishes(
    ch_state: &mut ChannelIoState,
    channel: u16,
    first: PendingPublish,
    inbound_rx: &mut mpsc::Receiver<std::result::Result<RawFrame, FrameReadError>>,
    deferred_inbound: &mut Option<std::result::Result<RawFrame, FrameReadError>>,
) -> Vec<PublishRequest> {
    let first_req = pending_to_request(first);
    let mut total_bytes = first_req.body.len();
    let mut batch = Vec::with_capacity(16);
    batch.push(first_req);

    while batch.len() < MAX_PIPELINED_PUBLISH_BATCH && total_bytes < MAX_PIPELINED_PUBLISH_BYTES {
        let next = match inbound_rx.try_recv() {
            Ok(item) => item,
            Err(_) => break,
        };
        let frame = match next {
            Ok(f) => f,
            Err(e) => {
                *deferred_inbound = Some(Err(e));
                break;
            }
        };
        if frame.channel != channel {
            *deferred_inbound = Some(Ok(frame));
            break;
        }
        if ch_state.pending_publish.is_none() {
            if frame.frame_type == FRAME_METHOD
                && frame.payload.len() >= 4
                && frame.payload[0..4] == [0, 60, 0, 40]
                && let Ok(AmqpMethod::BasicPublish {
                    exchange,
                    routing_key,
                    mandatory,
                    immediate,
                    ..
                }) = AmqpMethod::decode(&frame.payload)
                && !immediate
            {
                ch_state.pending_publish = Some(PendingPublish {
                    exchange,
                    routing_key,
                    mandatory,
                    immediate,
                    header: None,
                    expected_body_size: 0,
                    body: BytesMut::new(),
                });
                continue;
            }
            *deferred_inbound = Some(Ok(frame));
            break;
        } else {
            let pending = ch_state.pending_publish.as_mut().expect("pending exists");
            match frame.frame_type {
                FRAME_HEADER if pending.header.is_none() => {
                    if let Ok(header) = decode_content_header(&frame.payload)
                        && header.class_id == BASIC_CLASS_ID
                        && header.body_size <= MAX_MESSAGE_BODY_SIZE
                    {
                        pending.expected_body_size = header.body_size;
                        pending.header = Some(header.properties);
                        if header.body_size == 0 {
                            let done = ch_state.pending_publish.take().expect("pending exists");
                            batch.push(pending_to_request(done));
                        }
                        continue;
                    }
                    *deferred_inbound = Some(Ok(frame));
                    break;
                }
                FRAME_BODY if pending.header.is_some() => {
                    let received =
                        (pending.body.len() as u64).saturating_add(frame.payload.len() as u64);
                    if received <= pending.expected_body_size && received <= MAX_MESSAGE_BODY_SIZE {
                        pending.body.extend_from_slice(&frame.payload);
                        if received == pending.expected_body_size {
                            let done = ch_state.pending_publish.take().expect("pending exists");
                            let req = pending_to_request(done);
                            total_bytes += req.body.len();
                            batch.push(req);
                        }
                        continue;
                    }
                    *deferred_inbound = Some(Ok(frame));
                    break;
                }
                _ => {
                    *deferred_inbound = Some(Ok(frame));
                    break;
                }
            }
        }
    }

    batch
}

async fn finish_publish_batch(
    ctx: &mut SessionContext<'_>,
    channel: u16,
    batch: Vec<PublishRequest>,
) -> RmqResult<()> {
    ctx.broker
        .basic_publish_batch(ctx.conn_id, channel, batch)
        .await
}

async fn drain_pending_events<W: AsyncWrite + Unpin>(
    ctx: &SessionContext<'_>,
    writer: &mut W,
    event_rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
    flush_if_non_empty: bool,
) -> RmqResult<()> {
    let mut wrote = false;
    while let Ok(ev) = event_rx.try_recv() {
        send_channel_event(ctx, writer, ev)
            .await
            .map_err(|e| AmqpError::internal(e.to_string()))?;
        wrote = true;
    }
    if flush_if_non_empty && wrote {
        flush_timed(writer)
            .await
            .map_err(|e| AmqpError::internal(e.to_string()))?;
    }
    Ok(())
}

async fn handle_channel_method<W: AsyncWrite + Unpin>(
    ctx: &mut SessionContext<'_>,
    writer: &mut W,
    event_rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
    inbound_rx: &mut mpsc::Receiver<std::result::Result<RawFrame, FrameReadError>>,
    deferred_inbound: &mut Option<std::result::Result<RawFrame, FrameReadError>>,
    channel: u16,
    method: AmqpMethod,
) -> RmqResult<bool> {
    match method {
        // Channel
        AmqpMethod::ChannelFlow { active } => {
            let actual = ctx.broker.set_channel_flow(ctx.conn_id, channel, active)?;
            send_method_and_flush(writer, channel, &AmqpMethod::ChannelFlowOk { active: actual })
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }
        AmqpMethod::ChannelFlowOk { .. } => {}
        AmqpMethod::ChannelClose { .. } => {
            ctx.open_channels.remove(&channel);
            ctx.broker.close_channel(ctx.conn_id, channel);
            send_method_and_flush(writer, channel, &AmqpMethod::ChannelCloseOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }
        AmqpMethod::ChannelCloseOk => {
            ctx.open_channels.remove(&channel);
            ctx.closing_channels.remove(&channel);
            ctx.broker.close_channel(ctx.conn_id, channel);
        }

        // Exchange
        AmqpMethod::ExchangeDeclare {
            exchange,
            exchange_type,
            passive,
            durable,
            auto_delete,
            internal,
            nowait,
            arguments,
            ..
        } => {
            ctx.broker.declare_exchange_for_conn(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &exchange,
                ExchangeDeclareOptions {
                    exchange_type,
                    passive,
                    durable,
                    auto_delete,
                    internal,
                    arguments,
                },
            )?;
            if !nowait {
                send_method_and_flush(writer, channel, &AmqpMethod::ExchangeDeclareOk)
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::ExchangeDelete {
            exchange,
            if_unused,
            nowait,
            ..
        } => {
            ctx.broker.delete_exchange_for_conn(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &exchange,
                if_unused,
            )?;
            if !nowait {
                send_method_and_flush(writer, channel, &AmqpMethod::ExchangeDeleteOk)
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::ExchangeBind {
            destination,
            source,
            routing_key,
            nowait,
            arguments,
            ..
        } => {
            ctx.broker.bind_exchange_for_conn(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &destination,
                &source,
                &routing_key,
                arguments,
            )?;
            if !nowait {
                send_method_and_flush(writer, channel, &AmqpMethod::ExchangeBindOk)
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::ExchangeUnbind {
            destination,
            source,
            routing_key,
            nowait,
            arguments,
            ..
        } => {
            ctx.broker.unbind_exchange_for_conn(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &destination,
                &source,
                &routing_key,
                &arguments,
            )?;
            if !nowait {
                send_method_and_flush(writer, channel, &AmqpMethod::ExchangeUnbindOk)
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }

        // Queue
        AmqpMethod::QueueDeclare {
            queue,
            passive,
            durable,
            exclusive,
            auto_delete,
            nowait,
            arguments,
            ..
        } => {
            let target_queue = if passive && queue.is_empty() {
                resolve_channel_queue(ctx, channel, queue, 50, 10)?
            } else {
                queue
            };
            let res = ctx.broker.declare_queue(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &target_queue,
                QueueDeclareOptions {
                    passive,
                    durable,
                    exclusive,
                    auto_delete,
                    arguments,
                },
            )?;
            if let Some(ch_state) = ctx.open_channels.get_mut(&channel) {
                ch_state.last_declared_queue = Some(res.queue.clone());
            }
            if !nowait {
                send_method_and_flush(
                    writer,
                    channel,
                    &AmqpMethod::QueueDeclareOk {
                        queue: res.queue,
                        message_count: res.message_count,
                        consumer_count: res.consumer_count,
                    },
                )
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::QueueBind {
            queue,
            exchange,
            routing_key,
            nowait,
            arguments,
            ..
        } => {
            let queue = resolve_channel_queue(ctx, channel, queue, 50, 20)?;
            ctx.broker.bind_queue(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &queue,
                &exchange,
                &routing_key,
                arguments,
            )?;
            if !nowait {
                send_method_and_flush(writer, channel, &AmqpMethod::QueueBindOk)
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::QueueUnbind {
            queue,
            exchange,
            routing_key,
            arguments,
            ..
        } => {
            let queue = resolve_channel_queue(ctx, channel, queue, 50, 50)?;
            ctx.broker.unbind_queue(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &queue,
                &exchange,
                &routing_key,
                &arguments,
            )?;
            send_method_and_flush(writer, channel, &AmqpMethod::QueueUnbindOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }
        AmqpMethod::QueuePurge { queue, nowait, .. } => {
            let queue = resolve_channel_queue(ctx, channel, queue, 50, 30)?;
            let count = ctx
                .broker
                .purge_queue(Some(ctx.conn_id), Some(&ctx.user), &ctx.vhost, &queue)?;
            if !nowait {
                send_method_and_flush(
                    writer,
                    channel,
                    &AmqpMethod::QueuePurgeOk {
                        message_count: count,
                    },
                )
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::QueueDelete {
            queue,
            if_unused,
            if_empty,
            nowait,
            ..
        } => {
            let queue = resolve_channel_queue(ctx, channel, queue, 50, 40)?;
            let count = ctx.broker.delete_queue(
                Some(ctx.conn_id),
                Some(&ctx.user),
                &ctx.vhost,
                &queue,
                if_unused,
                if_empty,
                false,
            )?;
            if !nowait {
                send_method_and_flush(
                    writer,
                    channel,
                    &AmqpMethod::QueueDeleteOk {
                        message_count: count,
                    },
                )
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }

        // Basic
        AmqpMethod::BasicQos {
            prefetch_size,
            prefetch_count,
            global,
        } => {
            ctx.broker
                .set_qos(ctx.conn_id, channel, prefetch_size, prefetch_count, global)?;
            send_method_and_flush(writer, channel, &AmqpMethod::BasicQosOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }
        AmqpMethod::BasicConsume {
            queue,
            consumer_tag,
            no_local,
            no_ack,
            exclusive,
            nowait,
            arguments,
            ..
        } => {
            let queue = resolve_channel_queue(ctx, channel, queue, 60, 20)?;
            // Flush prior channel events before starting the new consumer so its initial
            // deliveries always follow Basic.ConsumeOk without interleaving earlier events.
            drain_pending_events(ctx, writer, event_rx, nowait).await?;
            let tag = ctx.broker.basic_consume(
                ctx.conn_id,
                channel,
                ConsumeOptions {
                    queue,
                    consumer_tag,
                    no_local,
                    no_ack,
                    exclusive,
                    arguments,
                },
            )?;
            if !nowait {
                send_method_and_flush(
                    writer,
                    channel,
                    &AmqpMethod::BasicConsumeOk { consumer_tag: tag },
                )
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::BasicCancel {
            consumer_tag,
            nowait,
        } => {
            let tag = ctx
                .broker
                .basic_cancel(ctx.conn_id, channel, &consumer_tag)?;
            // Flush any deliveries already dispatched before cancel so none arrive after CancelOk.
            drain_pending_events(ctx, writer, event_rx, nowait).await?;
            if !nowait {
                send_method_and_flush(
                    writer,
                    channel,
                    &AmqpMethod::BasicCancelOk { consumer_tag: tag },
                )
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }
        AmqpMethod::BasicPublish {
            exchange,
            routing_key,
            mandatory,
            immediate,
            ..
        } => {
            if let Some(ch_state) = ctx.open_channels.get_mut(&channel) {
                ch_state.pending_publish = Some(PendingPublish {
                    exchange,
                    routing_key,
                    mandatory,
                    immediate,
                    header: None,
                    expected_body_size: 0,
                    body: BytesMut::new(),
                });
            }
        }
        AmqpMethod::BasicGet { queue, no_ack, .. } => {
            let queue = resolve_channel_queue(ctx, channel, queue, 60, 70)?;
            let got = ctx
                .broker
                .basic_get(ctx.conn_id, channel, &queue, no_ack)
                .await?;
            // Flush any pending events with lower delivery tags before Basic.GetOk / Basic.GetEmpty.
            drain_pending_events(ctx, writer, event_rx, false).await?;
            match got {
                Some(msg) => {
                    let ok_method = AmqpMethod::BasicGetOk {
                        delivery_tag: msg.delivery_tag,
                        redelivered: msg.redelivered,
                        exchange: msg.exchange,
                        routing_key: msg.routing_key,
                        message_count: msg.message_count,
                    };
                    send_content_frames(
                        writer,
                        channel,
                        &ok_method,
                        &msg.properties,
                        &msg.body,
                        ctx.frame_max,
                    )
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
                    flush_timed(writer)
                        .await
                        .map_err(|e| AmqpError::internal(e.to_string()))?;
                }
                None => {
                    send_method_and_flush(
                        writer,
                        channel,
                        &AmqpMethod::BasicGetEmpty {
                            reserved_1: String::new(),
                        },
                    )
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
                }
            }
        }
        AmqpMethod::BasicAck {
            delivery_tag,
            multiple,
        } => {
            let mut acks = Vec::with_capacity(8);
            acks.push((delivery_tag, multiple));
            while acks.len() < MAX_PIPELINED_ACK_BATCH {
                match inbound_rx.try_recv() {
                    Ok(Ok(next_frame))
                        if next_frame.channel == channel
                            && next_frame.frame_type == FRAME_METHOD
                            && next_frame.payload.len() >= 4
                            && next_frame.payload[0..4] == [0, 60, 0, 80] =>
                    {
                        if let Ok(AmqpMethod::BasicAck {
                            delivery_tag: dt,
                            multiple: m,
                        }) = AmqpMethod::decode(&next_frame.payload)
                        {
                            acks.push((dt, m));
                        } else {
                            *deferred_inbound = Some(Ok(next_frame));
                            break;
                        }
                    }
                    Ok(other) => {
                        *deferred_inbound = Some(other);
                        break;
                    }
                    Err(_) => break,
                }
            }
            ctx.broker.basic_ack_batch(ctx.conn_id, channel, &acks)?;
        }
        AmqpMethod::BasicNack {
            delivery_tag,
            multiple,
            requeue,
        } => {
            ctx.broker
                .basic_nack(ctx.conn_id, channel, delivery_tag, multiple, requeue)
                .await?;
        }
        AmqpMethod::BasicReject {
            delivery_tag,
            requeue,
        } => {
            ctx.broker
                .basic_reject(ctx.conn_id, channel, delivery_tag, requeue)
                .await?;
        }
        AmqpMethod::BasicRecoverAsync { requeue } => {
            ctx.broker.basic_recover(ctx.conn_id, channel, requeue)?;
        }
        AmqpMethod::BasicRecover { requeue } => {
            // Flush pre-recover events BEFORE basic_recover so redeliveries follow Basic.RecoverOk.
            drain_pending_events(ctx, writer, event_rx, false).await?;
            ctx.broker.basic_recover(ctx.conn_id, channel, requeue)?;
            send_method_and_flush(writer, channel, &AmqpMethod::BasicRecoverOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }

        // Confirm
        AmqpMethod::ConfirmSelect { nowait } => {
            ctx.broker.confirm_select(ctx.conn_id, channel)?;
            if !nowait {
                send_method_and_flush(writer, channel, &AmqpMethod::ConfirmSelectOk)
                    .await
                    .map_err(|e| AmqpError::internal(e.to_string()))?;
            }
        }

        // Tx
        AmqpMethod::TxSelect => {
            ctx.broker.tx_select(ctx.conn_id, channel)?;
            send_method_and_flush(writer, channel, &AmqpMethod::TxSelectOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }
        AmqpMethod::TxCommit => {
            ctx.broker.tx_commit(ctx.conn_id, channel).await?;
            // Flush Basic.Return / deliveries emitted during tx_commit BEFORE Tx.CommitOk.
            drain_pending_events(ctx, writer, event_rx, false).await?;
            send_method_and_flush(writer, channel, &AmqpMethod::TxCommitOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }
        AmqpMethod::TxRollback => {
            ctx.broker.tx_rollback(ctx.conn_id, channel)?;
            send_method_and_flush(writer, channel, &AmqpMethod::TxRollbackOk)
                .await
                .map_err(|e| AmqpError::internal(e.to_string()))?;
        }

        other => {
            let (cid, mid) = other.class_method_ids();
            return Err(AmqpError::command_invalid(
                cid,
                mid,
                format!("COMMAND_INVALID - method ({cid}.{mid}) not valid from client"),
            ));
        }
    }

    Ok(true)
}

async fn apply_amqp_error<W: AsyncWrite + Unpin>(
    ctx: &mut SessionContext<'_>,
    writer: &mut W,
    channel: u16,
    err: AmqpError,
) -> std::io::Result<bool> {
    if err.is_soft {
        ctx.open_channels.remove(&channel);
        ctx.closing_channels.insert(channel);
        ctx.broker.close_channel(ctx.conn_id, channel);
        send_method_and_flush(
            writer,
            channel,
            &AmqpMethod::ChannelClose {
                reply_code: err.code,
                reply_text: err.text,
                class_id: err.class_id,
                method_id: err.method_id,
            },
        )
        .await?;
        Ok(true)
    } else {
        send_connection_close(writer, &err).await;
        Ok(false)
    }
}

async fn send_channel_event<W: AsyncWrite + Unpin>(
    ctx: &SessionContext<'_>,
    writer: &mut W,
    (channel, generation, event): (u16, u64, ChannelEvent),
) -> std::io::Result<()> {
    if ctx
        .open_channels
        .get(&channel)
        .is_none_or(|st| st.generation != generation)
    {
        return Ok(());
    }
    match event {
        ChannelEvent::Deliver(msg) => {
            let method = AmqpMethod::BasicDeliver {
                consumer_tag: msg.consumer_tag,
                delivery_tag: msg.delivery_tag,
                redelivered: msg.redelivered,
                exchange: msg.exchange,
                routing_key: msg.routing_key,
            };
            send_content_frames(
                writer,
                channel,
                &method,
                &msg.properties,
                &msg.body,
                ctx.frame_max,
            )
            .await
        }
        ChannelEvent::Return(ret) => {
            let method = AmqpMethod::BasicReturn {
                reply_code: ret.reply_code,
                reply_text: ret.reply_text,
                exchange: ret.exchange,
                routing_key: ret.routing_key,
            };
            send_content_frames(
                writer,
                channel,
                &method,
                &ret.properties,
                &ret.body,
                ctx.frame_max,
            )
            .await
        }
        ChannelEvent::ConfirmAck {
            delivery_tag,
            multiple,
        } => {
            write_frame_timed(
                writer,
                &RawFrame::method(
                    channel,
                    AmqpMethod::BasicAck {
                        delivery_tag,
                        multiple,
                    }
                    .encode(),
                ),
            )
            .await
        }
        ChannelEvent::ConfirmNack {
            delivery_tag,
            multiple,
        } => {
            write_frame_timed(
                writer,
                &RawFrame::method(
                    channel,
                    AmqpMethod::BasicNack {
                        delivery_tag,
                        multiple,
                        requeue: false,
                    }
                    .encode(),
                ),
            )
            .await
        }
        ChannelEvent::ConsumerCancelled { consumer_tag } => {
            if ctx.client_caps.consumer_cancel_notify {
                write_frame_timed(
                    writer,
                    &RawFrame::method(
                        channel,
                        AmqpMethod::BasicCancel {
                            consumer_tag,
                            nowait: true,
                        }
                        .encode(),
                    ),
                )
                .await
            } else {
                Ok(())
            }
        }
    }
}

async fn write_frame_timed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &RawFrame,
) -> std::io::Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, write_frame(writer, frame))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "AMQP frame write timed out")
        })?
}

async fn flush_timed<W: AsyncWrite + Unpin>(writer: &mut W) -> std::io::Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.flush())
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "AMQP writer flush timed out")
        })?
}

async fn send_content_frames<W: AsyncWrite + Unpin>(
    writer: &mut W,
    channel: u16,
    method: &AmqpMethod,
    properties: &BasicProperties,
    body: &Bytes,
    frame_max: u32,
) -> std::io::Result<()> {
    write_frame_timed(writer, &RawFrame::method(channel, method.encode())).await?;
    let header_payload = encode_content_header_parts(
        BASIC_CLASS_ID,
        0,
        body.len() as u64,
        properties,
    );
    write_frame_timed(writer, &RawFrame::header(channel, header_payload)).await?;
    for body_frame in split_body_frames(channel, body, frame_max) {
        write_frame_timed(writer, &body_frame).await?;
    }
    Ok(())
}

async fn send_method_and_flush<W: AsyncWrite + Unpin>(
    writer: &mut W,
    channel: u16,
    method: &AmqpMethod,
) -> std::io::Result<()> {
    write_frame_timed(writer, &RawFrame::method(channel, method.encode())).await?;
    flush_timed(writer).await
}

async fn send_connection_close<W: AsyncWrite + Unpin>(writer: &mut W, err: &AmqpError) {
    let _ = send_method_and_flush(
        writer,
        0,
        &AmqpMethod::ConnectionClose {
            reply_code: err.code,
            reply_text: err.text.clone(),
            class_id: err.class_id,
            method_id: err.method_id,
        },
    )
    .await;
}

fn build_server_properties(broker: &RabbitMqBroker) -> FieldTable {
    let mut caps = FieldTable::new();
    caps.insert("publisher_confirms".into(), FieldValue::Bool(true));
    caps.insert("exchange_exchange_bindings".into(), FieldValue::Bool(true));
    caps.insert("basic.nack".into(), FieldValue::Bool(true));
    caps.insert("consumer_cancel_notify".into(), FieldValue::Bool(true));
    caps.insert("connection.blocked".into(), FieldValue::Bool(true));
    caps.insert(
        "authentication_failure_close".into(),
        FieldValue::Bool(true),
    );
    caps.insert("per_consumer_qos".into(), FieldValue::Bool(true));
    caps.insert("direct_reply_to".into(), FieldValue::Bool(true));

    let mut props = FieldTable::new();
    props.insert("capabilities".into(), FieldValue::FieldTable(caps));
    props.insert(
        "cluster_name".into(),
        FieldValue::LongString(broker.cluster_name()),
    );
    props.insert(
        "product".into(),
        FieldValue::LongString("RabbitMQ".into()),
    );
    props.insert(
        "version".into(),
        FieldValue::LongString("3.13.0-rustmq".into()),
    );
    props.insert(
        "platform".into(),
        FieldValue::LongString("Rust/Tokio".into()),
    );
    props.insert(
        "information".into(),
        FieldValue::LongString("RustMQ AMQP 0-9-1 Engine".into()),
    );
    props
}

fn extract_client_capabilities(props: &FieldTable) -> ClientCapabilities {
    let Some(caps) = props.get("capabilities").and_then(FieldValue::as_table) else {
        return ClientCapabilities::default();
    };
    ClientCapabilities {
        connection_blocked: caps
            .get("connection.blocked")
            .and_then(FieldValue::as_bool)
            .unwrap_or(false),
        consumer_cancel_notify: caps
            .get("consumer_cancel_notify")
            .and_then(FieldValue::as_bool)
            .unwrap_or(false),
        authentication_failure_close: caps
            .get("authentication_failure_close")
            .and_then(FieldValue::as_bool)
            .unwrap_or(false),
    }
}

fn authenticate_sasl(
    broker: &RabbitMqBroker,
    mechanism: &str,
    response: &[u8],
    peer_cert_id: Option<&str>,
) -> Option<UserMeta> {
    match mechanism {
        "PLAIN" => {
            // SASL PLAIN format (RFC 4616): [authzid]\0authcid\0passwd
            let parts: Vec<&[u8]> = response.split(|&b| b == 0).collect();
            let (authzid_bytes, user_bytes, pass_bytes) = match parts.as_slice() {
                [z, u, p] => (*z, *u, *p),
                [u, p] => (&[][..], *u, *p),
                _ => return None,
            };
            let authzid = std::str::from_utf8(authzid_bytes).ok()?;
            let user = std::str::from_utf8(user_bytes).ok()?;
            let pass = std::str::from_utf8(pass_bytes).ok()?;
            if !authzid.is_empty() && authzid != user {
                return None;
            }
            broker.authenticate(user, pass)
        }
        "AMQPLAIN" => {
            let table = decode_field_table_entries(response).ok().or_else(|| {
                if response.len() >= 4 {
                    decode_field_table_entries(&response[4..]).ok()
                } else {
                    None
                }
            })?;
            let user = table.get("LOGIN")?.as_str()?;
            let pass = table.get("PASSWORD")?.as_str()?;
            broker.authenticate(user, pass)
        }
        "EXTERNAL" => {
            // Only permit SASL EXTERNAL when mTLS presented a verified peer certificate mapped to a broker user.
            // Per RFC 4422 Appendix A, a non-empty authzid must match the authenticated certificate identity.
            let cert_id = peer_cert_id?;
            if !response.is_empty() {
                let authzid = std::str::from_utf8(response).ok()?;
                if authzid != cert_id {
                    return None;
                }
            }
            broker.get_user(cert_id)
        }
        _ => None,
    }
}

fn negotiate_u16(server: u16, client: u16) -> u16 {
    if client == 0 {
        server
    } else if server == 0 {
        client
    } else {
        server.min(client)
    }
}

fn negotiate_u32(server: u32, client: u32) -> u32 {
    if client == 0 {
        server
    } else if server == 0 {
        client
    } else {
        server.min(client)
    }
}

/// Per AMQP 0-9-1 and RabbitMQ (`rabbit_reader.erl`), `Connection.TuneOk.heartbeat`
/// is the final value chosen by the client after observing the server's `Connection.Tune`
/// suggestion; honoring `client` directly guarantees client and server timers never diverge.
fn negotiate_heartbeat(_server: u16, client: u16) -> u16 {
    client
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiate_heartbeat_honors_client_tune_ok_value() {
        assert_eq!(negotiate_heartbeat(0, 30), 30);
        assert_eq!(negotiate_heartbeat(60, 0), 0);
        assert_eq!(negotiate_heartbeat(60, 15), 15);
        assert_eq!(negotiate_heartbeat(15, 60), 60);
    }

    #[test]
    fn negotiate_u16_and_u32_honor_zero_unlimited_rules() {
        assert_eq!(negotiate_u16(2047, 0), 2047);
        assert_eq!(negotiate_u16(0, 128), 128);
        assert_eq!(negotiate_u16(2047, 128), 128);
        assert_eq!(negotiate_u16(64, 128), 64);

        assert_eq!(negotiate_u32(131_072, 0), 131_072);
        assert_eq!(negotiate_u32(0, 65_536), 65_536);
        assert_eq!(negotiate_u32(131_072, 65_536), 65_536);
        assert_eq!(negotiate_u32(8192, 65_536), 8192);
    }

    #[tokio::test]
    async fn send_channel_event_ignores_stale_generation_after_channel_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = rustmq_config::RustMqConfig::default();
        cfg.node.data_dir = dir.path().join("data");
        cfg.rocketmq.enabled = false;
        cfg.validate().unwrap();
        let storage = Arc::new(rustmq_storage::StorageHub::open(&cfg).unwrap());
        let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let (event_tx, _event_rx) = mpsc::unbounded_channel();
        let mut open_channels = HashMap::new();
        open_channels.insert(1u16, ChannelIoState::new(2));
        let mut closing_channels = HashSet::new();
        let client_caps = ClientCapabilities::default();
        let ctx = SessionContext {
            conn_id: 1,
            vhost: "/".into(),
            user: "guest".into(),
            channel_max: 2047,
            frame_max: 131_072,
            broker: Arc::clone(&broker),
            event_tx,
            open_channels: &mut open_channels,
            closing_channels: &mut closing_channels,
            client_caps: &client_caps,
        };

        let mut sink = Vec::new();
        // Stale event from generation 1 must be dropped when channel 1 is now at generation 2.
        send_channel_event(
            &ctx,
            &mut sink,
            (
                1,
                1,
                ChannelEvent::ConfirmAck {
                    delivery_tag: 99,
                    multiple: false,
                },
            ),
        )
        .await
        .unwrap();
        assert!(sink.is_empty(), "stale generation event must not be written");

        // Current generation 2 event must be written.
        send_channel_event(
            &ctx,
            &mut sink,
            (
                1,
                2,
                ChannelEvent::ConfirmAck {
                    delivery_tag: 1,
                    multiple: false,
                },
            ),
        )
        .await
        .unwrap();
        assert!(!sink.is_empty(), "current generation event must be written");

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}
