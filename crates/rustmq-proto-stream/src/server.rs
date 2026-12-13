use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::{
    AmqpError, BasicProperties, BindingDestinationType, ConnectionRegistration,
    ExchangeDeclareOptions, FieldTable, FieldValue, PermissionKind, QueueDeclareOptions, QueueType,
    RabbitMqBroker, StreamEntry, UserMeta, reply_code,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::chunk::{OSIRIS_HEADER_LEN, pack_stream_entries_into_chunk, select_chunk_entry_count};
use crate::codec::{FrameReadError, decode_command, encode_framed_command, read_frame_buffered};
use crate::protocol::{
    BrokerInfo, CommandVersion, DEFAULT_FRAME_MAX, DEFAULT_HEARTBEAT_SECS, DEFAULT_STREAM_PORT,
    PublishErrorEntry, PublishMessage, ResponseCode, StreamCommand, StreamMetadata, command_key,
    server_supported_version_range,
};

/// Maximum number of stream entries read per broker batch into a single Osiris chunk.
const MAX_DELIVER_BATCH_ENTRIES: usize = 1024;

/// `Deliver` command header overhead before the inline Osiris chunk (`key:2 + ver:2 + sub_id:1`).
const DELIVER_HEADER_OVERHEAD: usize = 5;

/// Fallback chunk byte budget when negotiated `frame_max == 0` (unlimited).
const UNBOUNDED_CHUNK_BUDGET: usize = 1_048_576;

/// Outbound per-connection frame queue capacity.
const OUTBOUND_QUEUE_CAP: usize = 512;

/// Maximum consecutive failed SASL authentications permitted per connection.
const MAX_FAILED_AUTH_ATTEMPTS: u8 = 5;

/// Minimum non-zero `frame_max` permitted during `Tune` negotiation (must hold Deliver + Osiris header).
const MIN_NEGOTIATED_FRAME_MAX: u32 = 128;

/// Maximum time allowed for a single socket write/flush or bounded outbound enqueue.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum time to wait for `writer_task` to flush pending frames on connection teardown before aborting.
const WRITER_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// Configuration for the RabbitMQ Stream Binary Protocol TCP server (default port `5552`).
#[derive(Debug, Clone)]
pub struct StreamServerConfig {
    pub advertise_host: String,
    pub advertise_port: u32,
    pub frame_max: u32,
    pub heartbeat_secs: u32,
}

impl Default for StreamServerConfig {
    fn default() -> Self {
        Self {
            advertise_host: "127.0.0.1".into(),
            advertise_port: u32::from(DEFAULT_STREAM_PORT),
            frame_max: DEFAULT_FRAME_MAX,
            heartbeat_secs: DEFAULT_HEARTBEAT_SECS,
        }
    }
}

/// Start the RabbitMQ Stream Binary Protocol TCP server until `shutdown` signals `true`.
pub async fn start_stream_server(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    config: StreamServerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(
        addr = %local_addr,
        advertise_host = %config.advertise_host,
        advertise_port = config.advertise_port,
        "RabbitMQ Stream Binary Protocol listener started"
    );

    let mut conns = tokio::task::JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let cfg = config.clone();
                        let conn_shutdown = shutdown.clone();
                        conns.spawn(async move {
                            if let Err(e) = handle_stream_connection(
                                stream,
                                peer_addr,
                                broker_ref,
                                cfg,
                                conn_shutdown,
                            ).await {
                                debug!(peer = %peer_addr, error = %e, "RabbitMQ Stream connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "RabbitMQ Stream accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    info!(addr = %local_addr, "RabbitMQ Stream listener shutting down");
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

struct PublisherEntry {
    reference: String,
    stream: String,
}

struct SubscriptionControl {
    credit: AtomicU64,
    credit_notify: Notify,
    cancelled: AtomicBool,
}

impl SubscriptionControl {
    fn new(initial_credit: u16) -> Self {
        Self {
            credit: AtomicU64::new(u64::from(initial_credit)),
            credit_notify: Notify::new(),
            cancelled: AtomicBool::new(false),
        }
    }

    fn add_credit(&self, amount: u16) {
        if amount > 0 {
            self.credit.fetch_add(u64::from(amount), Ordering::AcqRel);
            self.credit_notify.notify_waiters();
        }
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.credit_notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    async fn wait_cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            let notified = self.credit_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

struct ActiveSubscription {
    ctrl: Arc<SubscriptionControl>,
    task: JoinHandle<()>,
}

impl Drop for ActiveSubscription {
    fn drop(&mut self) {
        self.ctrl.cancel();
        self.task.abort();
    }
}

struct TaskAbortGuard<T>(Option<JoinHandle<T>>);

impl<T> TaskAbortGuard<T> {
    fn take(&mut self) -> Option<JoinHandle<T>> {
        self.0.take()
    }
}

impl<T> Drop for TaskAbortGuard<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

#[derive(Debug, Clone)]
struct SubscriptionFilter {
    values: HashSet<String>,
    match_unfiltered: bool,
}

impl SubscriptionFilter {
    fn from_properties(props: &[(String, String)]) -> Option<Self> {
        let mut values = HashSet::new();
        let mut match_unfiltered = false;
        for (k, v) in props {
            if k == "match-unfiltered" || k == "filter.match-unfiltered" {
                match_unfiltered = v.eq_ignore_ascii_case("true");
            } else if k.starts_with("filter.") {
                values.insert(v.clone());
            }
        }
        if values.is_empty() {
            None
        } else {
            Some(Self {
                values,
                match_unfiltered,
            })
        }
    }

    fn chunk_matches(&self, entries: &[StreamEntry]) -> bool {
        for entry in entries {
            let filter_val = entry
                .properties
                .headers
                .as_ref()
                .and_then(|h| h.get("x-stream-filter-value"))
                .and_then(FieldValue::as_str);
            match filter_val {
                Some(v) if self.values.contains(v) => return true,
                None if self.match_unfiltered => return true,
                _ => {}
            }
        }
        false
    }
}

struct ConnectionState {
    peer_addr: SocketAddr,
    broker: Arc<RabbitMqBroker>,
    config: StreamServerConfig,
    outbound_tx: mpsc::Sender<Bytes>,
    authenticated_user: Option<UserMeta>,
    failed_auth_attempts: u8,
    vhost: Option<String>,
    conn_id: Option<u64>,
    force_close_rx: Option<watch::Receiver<bool>>,
    negotiated_frame_max: u32,
    negotiated_heartbeat_secs: u32,
    publishers: HashMap<u8, PublisherEntry>,
    subscriptions: HashMap<u8, ActiveSubscription>,
}

impl Drop for ConnectionState {
    fn drop(&mut self) {
        if let Some(cid) = self.conn_id.take() {
            self.broker.close_connection(cid);
        }
    }
}

impl ConnectionState {
    fn check_perm(
        &self,
        vhost: &str,
        resource: &str,
        kind: PermissionKind,
    ) -> std::result::Result<(), ResponseCode> {
        let Some(user) = self.authenticated_user.as_ref() else {
            return Err(ResponseCode::AccessRefused);
        };
        self.broker
            .check_user_permission(user, vhost, resource, kind, 60, 0)
            .map_err(|e| map_amqp_error(&e))
    }

    fn check_any_perm(&self, vhost: &str, resource: &str) -> std::result::Result<(), ResponseCode> {
        let Some(user) = self.authenticated_user.as_ref() else {
            return Err(ResponseCode::AccessRefused);
        };
        self.broker
            .check_user_any_permission(user, vhost, resource, 60, 0)
            .map_err(|e| map_amqp_error(&e))
    }

    fn check_read_or_write(
        &self,
        vhost: &str,
        resource: &str,
    ) -> std::result::Result<(), ResponseCode> {
        let Some(user) = self.authenticated_user.as_ref() else {
            return Err(ResponseCode::AccessRefused);
        };
        if self
            .broker
            .check_user_permission(user, vhost, resource, PermissionKind::Read, 60, 0)
            .is_ok()
            || self
                .broker
                .check_user_permission(user, vhost, resource, PermissionKind::Write, 60, 0)
                .is_ok()
        {
            return Ok(());
        }
        Err(ResponseCode::AccessRefused)
    }
    async fn send(&self, cmd: &StreamCommand) -> Result<()> {
        let framed = encode_framed_command(cmd)?;
        tokio::time::timeout(WRITE_TIMEOUT, self.outbound_tx.send(framed))
            .await
            .map_err(|_| {
                RustMqError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "stream outbound queue send timed out",
                ))
            })?
            .map_err(|_| RustMqError::Shutdown("stream connection writer closed".into()))
    }

    fn try_send_control(&self, cmd: &StreamCommand) -> bool {
        match encode_framed_command(cmd) {
            Ok(framed) => self.outbound_tx.try_send(framed).is_ok(),
            Err(_) => false,
        }
    }

    async fn stop_all_subscriptions(&mut self) {
        let subs: Vec<ActiveSubscription> = self.subscriptions.drain().map(|(_, s)| s).collect();
        for sub in &subs {
            sub.ctrl.cancel();
        }
        for sub in subs {
            let mut sub = sub;
            let _ = (&mut sub.task).await;
        }
    }

    fn prune_finished_subscriptions(&mut self) {
        self.subscriptions.retain(|_, sub| !sub.task.is_finished());
    }

    fn max_chunk_bytes(&self) -> Option<usize> {
        if self.negotiated_frame_max == 0 {
            Some(UNBOUNDED_CHUNK_BUDGET)
        } else {
            let avail = (self.negotiated_frame_max as usize).saturating_sub(DELIVER_HEADER_OVERHEAD);
            Some(avail.max(OSIRIS_HEADER_LEN + 4))
        }
    }

    fn negotiate_tune(&mut self, client_frame_max: u32, client_heartbeat: u32) {
        self.negotiated_frame_max = negotiate_nonzero_min(self.config.frame_max, client_frame_max);
        self.negotiated_heartbeat_secs =
            negotiate_nonzero_min(self.config.heartbeat_secs, client_heartbeat);
    }
}

/// Handle a single accepted RabbitMQ Stream client connection over any `AsyncRead + AsyncWrite`.
pub async fn handle_stream_connection<S>(
    stream: S,
    peer_addr: SocketAddr,
    broker: Arc<RabbitMqBroker>,
    config: StreamServerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, writer) = tokio::io::split(stream);
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Bytes>(OUTBOUND_QUEUE_CAP);

    let mut writer_guard = TaskAbortGuard(Some(tokio::spawn(async move {
        let mut buf_writer = BufWriter::with_capacity(256 * 1024, writer);
        while let Some(frame) = outbound_rx.recv().await {
            tokio::time::timeout(WRITE_TIMEOUT, buf_writer.write_all(&frame))
                .await
                .map_err(|_| {
                    RustMqError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "stream socket write timed out",
                    ))
                })??;
            // Coalesce immediately queued frames into a single flush without adding latency.
            while let Ok(next_frame) = outbound_rx.try_recv() {
                tokio::time::timeout(WRITE_TIMEOUT, buf_writer.write_all(&next_frame))
                    .await
                    .map_err(|_| {
                        RustMqError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "stream socket write timed out",
                        ))
                    })??;
            }
            tokio::time::timeout(WRITE_TIMEOUT, buf_writer.flush())
                .await
                .map_err(|_| {
                    RustMqError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "stream socket flush timed out",
                    ))
                })??;
        }
        tokio::time::timeout(WRITE_TIMEOUT, buf_writer.flush())
            .await
            .map_err(|_| {
                RustMqError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "stream socket final flush timed out",
                ))
            })??;
        Ok::<(), RustMqError>(())
    })));

    let initial_frame_max = config.frame_max;
    let initial_heartbeat = config.heartbeat_secs;
    let mut conn = ConnectionState {
        peer_addr,
        broker,
        config,
        outbound_tx,
        authenticated_user: None,
        failed_auth_attempts: 0,
        vhost: None,
        conn_id: None,
        force_close_rx: None,
        negotiated_frame_max: initial_frame_max,
        negotiated_heartbeat_secs: initial_heartbeat,
        publishers: HashMap::new(),
        subscriptions: HashMap::new(),
    };

    const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

    let mut read_buf = BytesMut::with_capacity(256 * 1024);
    let mut last_rx = Instant::now();
    let mut heartbeat_interval: Option<tokio::time::Interval> = None;
    let handshake_sleep = tokio::time::sleep(HANDSHAKE_TIMEOUT);
    tokio::pin!(handshake_sleep);
    let mut conn_err: Option<RustMqError> = None;

    loop {
        let hb_enabled = heartbeat_interval.is_some();
        let awaiting_open = conn.vhost.is_none();
        tokio::select! {
            frame_res = read_frame_buffered(&mut reader, &mut read_buf, conn.negotiated_frame_max) => {
                match frame_res {
                    Ok(None) => {
                        debug!(peer = %conn.peer_addr, "stream client disconnected cleanly");
                        break;
                    }
                    Ok(Some(payload)) => {
                        last_rx = Instant::now();
                        let cmd = match decode_command(payload) {
                            Ok(c) => c,
                            Err(e) => {
                                warn!(peer = %conn.peer_addr, error = %e, "malformed stream command frame");
                                let _ = conn.try_send_control(&StreamCommand::Close {
                                    correlation_id: 0,
                                    closing_code: ResponseCode::UnknownFrame.as_u16(),
                                    closing_reason: e.to_string(),
                                });
                                conn_err = Some(e);
                                break;
                            }
                        };

                        let prev_hb = conn.negotiated_heartbeat_secs;
                        let was_tuned_cmd = matches!(
                            cmd,
                            StreamCommand::Tune { .. } | StreamCommand::TuneResponse { .. }
                        );

                        match dispatch_command(&mut conn, cmd).await {
                            Ok(ContinueAction::Continue) => {
                                if was_tuned_cmd
                                    || (conn.vhost.is_some() && heartbeat_interval.is_none())
                                    || (heartbeat_interval.is_some()
                                        && conn.negotiated_heartbeat_secs != prev_hb)
                                {
                                    heartbeat_interval =
                                        build_heartbeat_interval(conn.negotiated_heartbeat_secs)
                                            .await;
                                }
                            }
                            Ok(ContinueAction::Close) => break,
                            Err(e) => {
                                conn_err = Some(e);
                                break;
                            }
                        }
                    }
                    Err(FrameReadError::TooLarge { size, max }) => {
                        warn!(peer = %conn.peer_addr, size, max, "stream frame exceeded frame_max");
                        let _ = conn.try_send_control(&StreamCommand::Close {
                            correlation_id: 0,
                            closing_code: ResponseCode::FrameTooLarge.as_u16(),
                            closing_reason: format!("frame size {size} exceeds frame_max {max}"),
                        });
                        conn_err = Some(RustMqError::Protocol(format!(
                            "stream frame size {size} exceeds frame_max {max}"
                        )));
                        break;
                    }
                    Err(FrameReadError::UnexpectedEof) => {
                        debug!(peer = %conn.peer_addr, "stream client closed mid-frame");
                        break;
                    }
                    Err(FrameReadError::Io(io_err)) => {
                        conn_err = Some(RustMqError::Io(io_err));
                        break;
                    }
                }
            }
            () = &mut handshake_sleep, if awaiting_open => {
                warn!(peer = %conn.peer_addr, "stream connection handshake timed out before Open");
                let _ = conn.try_send_control(&StreamCommand::Close {
                    correlation_id: 0,
                    closing_code: ResponseCode::Ok.as_u16(),
                    closing_reason: "Handshake timeout".into(),
                });
                break;
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    conn.stop_all_subscriptions().await;
                    let _ = conn.try_send_control(&StreamCommand::Close {
                        correlation_id: 0,
                        closing_code: ResponseCode::Ok.as_u16(),
                        closing_reason: "Server shutting down".into(),
                    });
                    break;
                }
            }
            forced = wait_stream_force_close(&mut conn.force_close_rx) => {
                conn.stop_all_subscriptions().await;
                if forced {
                    let _ = conn.try_send_control(&StreamCommand::Close {
                        correlation_id: 0,
                        closing_code: ResponseCode::Ok.as_u16(),
                        closing_reason: "Connection force-closed by broker".into(),
                    });
                }
                break;
            }
            _ = async {
                if let Some(iv) = heartbeat_interval.as_mut() {
                    iv.tick().await;
                }
            }, if hb_enabled => {
                let hb = conn.negotiated_heartbeat_secs;
                if hb > 0 {
                    let timeout = Duration::from_secs(u64::from(hb).saturating_mul(3));
                    if last_rx.elapsed() > timeout {
                        warn!(peer = %conn.peer_addr, "stream connection heartbeat timeout");
                        let _ = conn.try_send_control(&StreamCommand::Close {
                            correlation_id: 0,
                            closing_code: ResponseCode::Ok.as_u16(),
                            closing_reason: "Heartbeat timeout".into(),
                        });
                        break;
                    }
                    // Best-effort non-blocking enqueue so a stalled subscriber queue cannot deadlock heartbeat checks.
                    let _ = conn.try_send_control(&StreamCommand::Heartbeat);
                }
            }
        }
    }

    conn.stop_all_subscriptions().await;
    if let Some(cid) = conn.conn_id.take() {
        conn.broker.close_connection(cid);
    }
    drop(conn);

    if let Some(mut writer_task) = writer_guard.take() {
        match tokio::time::timeout(WRITER_TEARDOWN_TIMEOUT, &mut writer_task).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) if conn_err.is_none() => conn_err = Some(e),
            Ok(Err(join_err)) if conn_err.is_none() => {
                conn_err = Some(RustMqError::Protocol(format!(
                    "stream writer task panicked: {join_err}"
                )));
            }
            Err(_) => {
                writer_task.abort();
                let _ = writer_task.await;
            }
            _ => {}
        }
    }

    if let Some(err) = conn_err {
        Err(err)
    } else {
        Ok(())
    }
}

async fn wait_stream_force_close(rx: &mut Option<watch::Receiver<bool>>) -> bool {
    match rx {
        Some(r) => {
            if *r.borrow() {
                return true;
            }
            match r.changed().await {
                Ok(()) => *r.borrow(),
                Err(_) => false,
            }
        }
        None => std::future::pending::<bool>().await,
    }
}

enum ContinueAction {
    Continue,
    Close,
}

async fn dispatch_command(conn: &mut ConnectionState, cmd: StreamCommand) -> Result<ContinueAction> {
    match cmd {
        StreamCommand::PeerProperties { correlation_id, .. } => {
            conn.send(&StreamCommand::PeerPropertiesResponse {
                correlation_id,
                code: ResponseCode::Ok,
                properties: server_peer_properties(),
            })
            .await?;
        }
        StreamCommand::SaslHandshake { correlation_id } => {
            conn.send(&StreamCommand::SaslHandshakeResponse {
                correlation_id,
                code: ResponseCode::Ok,
                mechanisms: vec!["PLAIN".into()],
            })
            .await?;
        }
        StreamCommand::SaslAuthenticate {
            correlation_id,
            mechanism,
            sasl_opaque_data,
        } => {
            if conn.authenticated_user.is_some() {
                conn.send(&StreamCommand::SaslAuthenticateResponse {
                    correlation_id,
                    code: ResponseCode::PreconditionFailed,
                    sasl_opaque_data: None,
                })
                .await?;
                return Ok(ContinueAction::Continue);
            }
            if mechanism != "PLAIN" {
                conn.failed_auth_attempts = conn.failed_auth_attempts.saturating_add(1);
                conn.send(&StreamCommand::SaslAuthenticateResponse {
                    correlation_id,
                    code: ResponseCode::SaslMechanismNotSupported,
                    sasl_opaque_data: None,
                })
                .await?;
                if conn.failed_auth_attempts >= MAX_FAILED_AUTH_ATTEMPTS {
                    return Ok(ContinueAction::Close);
                }
                return Ok(ContinueAction::Continue);
            }

            let (username, password) = match parse_sasl_plain(&sasl_opaque_data) {
                Ok(creds) => creds,
                Err(code) => {
                    conn.failed_auth_attempts = conn.failed_auth_attempts.saturating_add(1);
                    conn.send(&StreamCommand::SaslAuthenticateResponse {
                        correlation_id,
                        code,
                        sasl_opaque_data: None,
                    })
                    .await?;
                    if conn.failed_auth_attempts >= MAX_FAILED_AUTH_ATTEMPTS {
                        return Ok(ContinueAction::Close);
                    }
                    return Ok(ContinueAction::Continue);
                }
            };

            if let Some(user_meta) = conn.broker.authenticate(username, password) {
                conn.failed_auth_attempts = 0;
                conn.authenticated_user = Some(user_meta);
                conn.send(&StreamCommand::SaslAuthenticateResponse {
                    correlation_id,
                    code: ResponseCode::Ok,
                    sasl_opaque_data: None,
                })
                .await?;
                // Per RabbitMQ Stream spec, server sends Tune immediately after SaslAuthenticate OK.
                conn.send(&StreamCommand::Tune {
                    frame_max: conn.config.frame_max,
                    heartbeat: conn.config.heartbeat_secs,
                })
                .await?;
            } else {
                conn.failed_auth_attempts = conn.failed_auth_attempts.saturating_add(1);
                conn.send(&StreamCommand::SaslAuthenticateResponse {
                    correlation_id,
                    code: ResponseCode::AuthenticationFailure,
                    sasl_opaque_data: None,
                })
                .await?;
                if conn.failed_auth_attempts >= MAX_FAILED_AUTH_ATTEMPTS {
                    return Ok(ContinueAction::Close);
                }
            }
        }
        StreamCommand::TuneResponse {
            frame_max,
            heartbeat,
        }
        | StreamCommand::Tune {
            frame_max,
            heartbeat,
        } => {
            if conn.authenticated_user.is_none() {
                let _ = conn.try_send_control(&StreamCommand::Close {
                    correlation_id: 0,
                    closing_code: ResponseCode::AuthenticationFailure.as_u16(),
                    closing_reason: "Tune received before authentication".into(),
                });
                return Ok(ContinueAction::Close);
            }
            if frame_max != 0 && frame_max < MIN_NEGOTIATED_FRAME_MAX {
                let _ = conn.try_send_control(&StreamCommand::Close {
                    correlation_id: 0,
                    closing_code: ResponseCode::FrameTooLarge.as_u16(),
                    closing_reason: format!(
                        "frame_max {frame_max} is below minimum {MIN_NEGOTIATED_FRAME_MAX}"
                    ),
                });
                return Ok(ContinueAction::Close);
            }
            conn.negotiate_tune(frame_max, heartbeat);
        }
        StreamCommand::Open {
            correlation_id,
            virtual_host,
        } => {
            if conn.vhost.is_some() {
                conn.send(&StreamCommand::OpenResponse {
                    correlation_id,
                    code: ResponseCode::PreconditionFailed,
                    connection_properties: Vec::new(),
                })
                .await?;
                return Ok(ContinueAction::Continue);
            }
            let Some(user) = conn.authenticated_user.as_ref() else {
                conn.send(&StreamCommand::OpenResponse {
                    correlation_id,
                    code: ResponseCode::AuthenticationFailure,
                    connection_properties: Vec::new(),
                })
                .await?;
                return Ok(ContinueAction::Close);
            };

            match conn.broker.user_meta_has_vhost_access(user, &virtual_host) {
                Ok(()) => {
                    let mut client_props = FieldTable::new();
                    client_props.insert(
                        "protocol".into(),
                        FieldValue::LongString("RabbitMQ Stream".into()),
                    );
                    let cid = conn.broker.register_connection_with_jwt(
                        ConnectionRegistration {
                            vhost: virtual_host.clone(),
                            user: user.name.clone(),
                            peer_host: conn.peer_addr.ip().to_string(),
                            peer_port: conn.peer_addr.port(),
                            client_properties: client_props,
                            frame_max: conn.negotiated_frame_max,
                            heartbeat: conn.negotiated_heartbeat_secs.min(u32::from(u16::MAX)) as u16,
                        },
                        user.jwt.clone(),
                    );
                    conn.conn_id = Some(cid);
                    conn.force_close_rx = conn.broker.subscribe_connection_close(cid);
                    conn.vhost = Some(virtual_host);
                    conn.send(&StreamCommand::OpenResponse {
                        correlation_id,
                        code: ResponseCode::Ok,
                        connection_properties: vec![
                            ("advertised_host".into(), conn.config.advertise_host.clone()),
                            (
                                "advertised_port".into(),
                                conn.config.advertise_port.to_string(),
                            ),
                        ],
                    })
                    .await?;
                }
                Err(_) => {
                    conn.send(&StreamCommand::OpenResponse {
                        correlation_id,
                        code: ResponseCode::VirtualHostAccessFailure,
                        connection_properties: Vec::new(),
                    })
                    .await?;
                    return Ok(ContinueAction::Close);
                }
            }
        }
        StreamCommand::ExchangeCommandVersions {
            correlation_id,
            commands,
        } => {
            let mut negotiated = Vec::with_capacity(commands.len() + 4);
            let mut seen_keys = HashSet::with_capacity(commands.len() + 4);
            for cv in commands {
                // Record every key offered by the client even when ranges are disjoint so the
                // fallback loop below never overrides a disjoint client range with server defaults.
                if !seen_keys.insert(cv.key) {
                    continue;
                }
                if let Some((srv_min, srv_max)) = server_supported_version_range(cv.key) {
                    let min_v = cv.min_version.max(srv_min);
                    let max_v = cv.max_version.min(srv_max);
                    if min_v <= max_v {
                        negotiated.push(CommandVersion {
                            key: cv.key,
                            min_version: min_v,
                            max_version: max_v,
                        });
                    }
                }
            }
            // Per RabbitMQ Stream protocol, clients (e.g. official Java stream-client) only send
            // server-initiated commands in ExchangeCommandVersionsRequest and expect the broker to
            // advertise its supported client-initiated multi-version / extension commands.
            for &key in &[
                command_key::PUBLISH,
                command_key::STREAM_STATS,
                command_key::CREATE_SUPER_STREAM,
                command_key::DELETE_SUPER_STREAM,
            ] {
                if seen_keys.insert(key)
                    && let Some((srv_min, srv_max)) = server_supported_version_range(key)
                {
                    negotiated.push(CommandVersion {
                        key,
                        min_version: srv_min,
                        max_version: srv_max,
                    });
                }
            }
            conn.send(&StreamCommand::ExchangeCommandVersionsResponse {
                correlation_id,
                code: ResponseCode::Ok,
                commands: negotiated,
            })
            .await?;
        }
        StreamCommand::Heartbeat => {
            // Receiving a client heartbeat refreshes `last_rx`; no mandatory reply required.
        }
        StreamCommand::Close { correlation_id, .. } => {
            conn.stop_all_subscriptions().await;
            conn.send(&StreamCommand::CloseResponse {
                correlation_id,
                code: ResponseCode::Ok,
            })
            .await?;
            return Ok(ContinueAction::Close);
        }
        StreamCommand::CloseResponse { .. } => {
            return Ok(ContinueAction::Close);
        }

        // Commands below require an opened virtual host.
        StreamCommand::Create {
            correlation_id,
            stream,
            arguments,
        } => {
            let code = handle_create_stream(conn, &stream, &arguments);
            conn.send(&StreamCommand::CreateResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::Delete {
            correlation_id,
            stream,
        } => {
            let code = handle_delete_stream(conn, &stream);
            conn.send(&StreamCommand::DeleteResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::Metadata {
            correlation_id,
            streams,
        } => {
            let (brokers, stream_meta) = handle_metadata(conn, &streams);
            conn.send(&StreamCommand::MetadataResponse {
                correlation_id,
                brokers,
                streams: stream_meta,
            })
            .await?;
        }
        StreamCommand::DeclarePublisher {
            correlation_id,
            publisher_id,
            publisher_reference,
            stream,
        } => {
            let code = handle_declare_publisher(conn, publisher_id, publisher_reference, stream);
            conn.send(&StreamCommand::DeclarePublisherResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::Publish {
            publisher_id,
            messages,
            ..
        } => {
            handle_publish(conn, publisher_id, messages).await?;
        }
        StreamCommand::QueryPublisherSequence {
            correlation_id,
            publisher_reference,
            stream,
        } => {
            let (code, sequence) =
                handle_query_publisher_sequence(conn, &publisher_reference, &stream);
            conn.send(&StreamCommand::QueryPublisherSequenceResponse {
                correlation_id,
                code,
                sequence,
            })
            .await?;
        }
        StreamCommand::DeletePublisher {
            correlation_id,
            publisher_id,
        } => {
            let code = if conn.vhost.is_none() {
                ResponseCode::AccessRefused
            } else if conn.publishers.remove(&publisher_id).is_some() {
                ResponseCode::Ok
            } else {
                ResponseCode::PublisherDoesNotExist
            };
            conn.send(&StreamCommand::DeletePublisherResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::Subscribe {
            correlation_id,
            subscription_id,
            stream,
            offset,
            credit,
            properties,
        } => {
            handle_subscribe(
                conn,
                correlation_id,
                subscription_id,
                stream,
                offset,
                credit,
                properties,
            )
            .await?;
        }
        StreamCommand::Credit {
            subscription_id,
            credit,
        } => {
            conn.prune_finished_subscriptions();
            if let Some(sub) = conn.subscriptions.get(&subscription_id) {
                sub.ctrl.add_credit(credit);
            } else {
                conn.send(&StreamCommand::CreditResponse {
                    code: ResponseCode::SubscriptionIdDoesNotExist,
                    subscription_id,
                })
                .await?;
            }
        }
        StreamCommand::Unsubscribe {
            correlation_id,
            subscription_id,
        } => {
            conn.prune_finished_subscriptions();
            let code = if conn.vhost.is_none() {
                ResponseCode::AccessRefused
            } else if let Some(mut sub) = conn.subscriptions.remove(&subscription_id) {
                sub.ctrl.cancel();
                let _ = (&mut sub.task).await;
                ResponseCode::Ok
            } else {
                ResponseCode::SubscriptionIdDoesNotExist
            };
            conn.send(&StreamCommand::UnsubscribeResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::StoreOffset {
            reference,
            stream,
            offset,
        } => {
            if let Some(vhost) = conn.vhost.as_deref() {
                if conn.check_read_or_write(vhost, &stream).is_err() {
                    debug!(
                        peer = %conn.peer_addr,
                        stream = %stream,
                        reference = %reference,
                        "StoreOffset refused due to missing stream permission"
                    );
                } else if let Err(e) = conn
                    .broker
                    .stream_store_offset(vhost, &stream, &reference, offset)
                {
                    debug!(
                        peer = %conn.peer_addr,
                        stream = %stream,
                        reference = %reference,
                        error = %e,
                        "StoreOffset ignored error"
                    );
                }
            }
        }
        StreamCommand::QueryOffset {
            correlation_id,
            reference,
            stream,
        } => {
            let (code, offset) = handle_query_offset(conn, &reference, &stream);
            conn.send(&StreamCommand::QueryOffsetResponse {
                correlation_id,
                code,
                offset,
            })
            .await?;
        }
        StreamCommand::Route {
            correlation_id,
            routing_key,
            super_stream,
        } => {
            let (code, streams) = handle_route(conn, &routing_key, &super_stream);
            conn.send(&StreamCommand::RouteResponse {
                correlation_id,
                code,
                streams,
            })
            .await?;
        }
        StreamCommand::Partitions {
            correlation_id,
            super_stream,
        } => {
            let (code, streams) = handle_partitions(conn, &super_stream);
            conn.send(&StreamCommand::PartitionsResponse {
                correlation_id,
                code,
                streams,
            })
            .await?;
        }
        StreamCommand::StreamStats {
            correlation_id,
            stream,
        } => {
            let (code, stats) = handle_stream_stats(conn, &stream);
            conn.send(&StreamCommand::StreamStatsResponse {
                correlation_id,
                code,
                stats,
            })
            .await?;
        }
        StreamCommand::CreateSuperStream {
            correlation_id,
            name,
            partitions,
            binding_keys,
            arguments,
        } => {
            let code =
                handle_create_super_stream(conn, &name, &partitions, &binding_keys, &arguments);
            conn.send(&StreamCommand::CreateSuperStreamResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::DeleteSuperStream {
            correlation_id,
            name,
        } => {
            let code = handle_delete_super_stream(conn, &name);
            conn.send(&StreamCommand::DeleteSuperStreamResponse {
                correlation_id,
                code,
            })
            .await?;
        }
        StreamCommand::Unknown { key, version } => {
            warn!(
                peer = %conn.peer_addr,
                key = format_args!("0x{key:04x}"),
                version,
                "received unknown RabbitMQ Stream command"
            );
            conn.send(&StreamCommand::Close {
                correlation_id: 0,
                closing_code: ResponseCode::UnknownFrame.as_u16(),
                closing_reason: format!("unknown command key 0x{key:04x} version {version}"),
            })
            .await?;
            return Ok(ContinueAction::Close);
        }
        other => {
            warn!(peer = %conn.peer_addr, cmd = ?other, "unexpected server-only frame from client");
            conn.send(&StreamCommand::Close {
                correlation_id: 0,
                closing_code: ResponseCode::UnknownFrame.as_u16(),
                closing_reason: "unexpected command direction".into(),
            })
            .await?;
            return Ok(ContinueAction::Close);
        }
    }

    Ok(ContinueAction::Continue)
}

fn handle_create_stream(
    conn: &ConnectionState,
    stream: &str,
    arguments: &[(String, String)],
) -> ResponseCode {
    let Some(vhost) = conn.vhost.as_deref() else {
        return ResponseCode::AccessRefused;
    };
    if stream.is_empty() {
        return ResponseCode::PreconditionFailed;
    }
    if let Err(code) = conn.check_perm(vhost, stream, PermissionKind::Configure) {
        return code;
    }

    let field_args = match build_stream_queue_arguments(arguments) {
        Ok(args) => args,
        Err(code) => return code,
    };

    if let Some(existing) = conn.broker.get_queue_stats(vhost, stream) {
        let m = &existing.meta;
        if m.queue_type == QueueType::Stream
            && m.durable
            && !m.exclusive
            && !m.auto_delete
            && m.arguments == field_args
        {
            return ResponseCode::StreamAlreadyExists;
        }
        return ResponseCode::PreconditionFailed;
    }

    let opts = QueueDeclareOptions {
        passive: false,
        durable: true,
        exclusive: false,
        auto_delete: false,
        arguments: field_args,
    };

    match conn.broker.declare_queue(None, None, vhost, stream, opts) {
        Ok(_) => ResponseCode::Ok,
        Err(e) => map_amqp_error(&e),
    }
}

fn handle_delete_stream(conn: &ConnectionState, stream: &str) -> ResponseCode {
    let Some(vhost) = conn.vhost.as_deref() else {
        return ResponseCode::AccessRefused;
    };
    if let Err(code) = conn.check_perm(vhost, stream, PermissionKind::Configure) {
        return code;
    }

    if let Err(e) = conn.broker.stream_info(vhost, stream) {
        return map_amqp_error(&e);
    }

    match conn
        .broker
        .delete_queue(None, None, vhost, stream, false, false, true)
    {
        Ok(_) => ResponseCode::Ok,
        Err(e) => map_amqp_error(&e),
    }
}

fn handle_metadata(
    conn: &ConnectionState,
    requested_streams: &[String],
) -> (Vec<BrokerInfo>, Vec<StreamMetadata>) {
    let Some(vhost) = conn.vhost.as_deref() else {
        let streams = requested_streams
            .iter()
            .map(|s| StreamMetadata {
                stream: s.clone(),
                code: ResponseCode::AccessRefused,
                leader_ref: u16::MAX,
                replica_refs: Vec::new(),
            })
            .collect();
        return (Vec::new(), streams);
    };

    let brokers = vec![BrokerInfo {
        reference: 0,
        host: conn.config.advertise_host.clone(),
        port: conn.config.advertise_port,
    }];

    let mut out = Vec::with_capacity(requested_streams.len());
    for stream in requested_streams {
        if let Err(code) = conn.check_any_perm(vhost, stream) {
            out.push(StreamMetadata {
                stream: stream.clone(),
                code,
                leader_ref: u16::MAX,
                replica_refs: Vec::new(),
            });
            continue;
        }
        match conn.broker.stream_info(vhost, stream) {
            Ok(_) => out.push(StreamMetadata {
                stream: stream.clone(),
                code: ResponseCode::Ok,
                leader_ref: 0,
                replica_refs: Vec::new(),
            }),
            Err(e) if e.code == reply_code::NOT_FOUND => out.push(StreamMetadata {
                stream: stream.clone(),
                code: ResponseCode::StreamDoesNotExist,
                leader_ref: u16::MAX,
                replica_refs: Vec::new(),
            }),
            Err(_) => out.push(StreamMetadata {
                stream: stream.clone(),
                code: ResponseCode::StreamNotAvailable,
                leader_ref: u16::MAX,
                replica_refs: Vec::new(),
            }),
        }
    }

    (brokers, out)
}

fn handle_declare_publisher(
    conn: &mut ConnectionState,
    publisher_id: u8,
    publisher_reference: String,
    stream: String,
) -> ResponseCode {
    let Some(vhost) = conn.vhost.as_deref() else {
        return ResponseCode::AccessRefused;
    };
    if let Err(code) = conn.check_perm(vhost, &stream, PermissionKind::Write) {
        return code;
    }
    if conn.publishers.contains_key(&publisher_id) {
        return ResponseCode::PreconditionFailed;
    }
    if let Err(e) = conn.broker.stream_info(vhost, &stream) {
        return map_amqp_error(&e);
    }

    conn.publishers.insert(
        publisher_id,
        PublisherEntry {
            reference: publisher_reference,
            stream,
        },
    );
    ResponseCode::Ok
}

async fn handle_publish(
    conn: &ConnectionState,
    publisher_id: u8,
    messages: Vec<PublishMessage>,
) -> Result<()> {
    if messages.is_empty() {
        return Ok(());
    }

    let Some(vhost) = conn.vhost.as_deref() else {
        let errors = messages
            .into_iter()
            .map(|m| PublishErrorEntry {
                publishing_id: m.publishing_id,
                code: ResponseCode::AccessRefused,
            })
            .collect();
        return conn
            .send(&StreamCommand::PublishError {
                publisher_id,
                errors,
            })
            .await;
    };

    let Some(publisher) = conn.publishers.get(&publisher_id) else {
        let errors = messages
            .into_iter()
            .map(|m| PublishErrorEntry {
                publishing_id: m.publishing_id,
                code: ResponseCode::PublisherDoesNotExist,
            })
            .collect();
        return conn
            .send(&StreamCommand::PublishError {
                publisher_id,
                errors,
            })
            .await;
    };

    if let Err(code) = conn.check_perm(vhost, &publisher.stream, PermissionKind::Write) {
        let errors = messages
            .into_iter()
            .map(|m| PublishErrorEntry {
                publishing_id: m.publishing_id,
                code,
            })
            .collect();
        return conn
            .send(&StreamCommand::PublishError {
                publisher_id,
                errors,
            })
            .await;
    }

    let has_ref = !publisher.reference.is_empty();
    let mut confirmed: Vec<u64> = Vec::with_capacity(messages.len());
    let mut errors: Vec<PublishErrorEntry> = Vec::new();

    if has_ref {
        let mut batch_items: Vec<(u64, BasicProperties, Vec<Bytes>)> =
            Vec::with_capacity(messages.len());
        for msg in &messages {
            let mut props = BasicProperties::default();
            if let Some(fv) = msg.filter_value.clone() {
                let mut headers = FieldTable::new();
                headers.insert("x-stream-filter-value".into(), FieldValue::LongString(fv));
                props.headers = Some(headers);
            }
            batch_items.push((msg.publishing_id, props, msg.payload_slice().to_vec()));
        }
        match conn
            .broker
            .stream_append_dedup_batch(vhost, &publisher.stream, &publisher.reference, &batch_items)
            .await
        {
            Ok(()) => {
                for msg in &messages {
                    confirmed.push(msg.publishing_id);
                }
            }
            Err(e) => {
                let code = map_amqp_error(&e);
                for msg in &messages {
                    errors.push(PublishErrorEntry {
                        publishing_id: msg.publishing_id,
                        code,
                    });
                }
            }
        }
    } else {
        let total_entries: usize = messages.iter().map(|m| m.payload_slice().len()).sum();
        let mut batch_entries: Vec<(BasicProperties, Bytes)> = Vec::with_capacity(total_entries);
        for msg in &messages {
            let mut props = BasicProperties::default();
            if let Some(fv) = msg.filter_value.clone() {
                let mut headers = FieldTable::new();
                headers.insert("x-stream-filter-value".into(), FieldValue::LongString(fv));
                props.headers = Some(headers);
            }
            for body in msg.payload_slice() {
                batch_entries.push((props.clone(), body.clone()));
            }
        }
        match conn
            .broker
            .stream_append_batch(vhost, &publisher.stream, &batch_entries)
            .await
        {
            Ok(_) => {
                for msg in &messages {
                    confirmed.push(msg.publishing_id);
                }
            }
            Err(e) => {
                let code = map_amqp_error(&e);
                for msg in &messages {
                    errors.push(PublishErrorEntry {
                        publishing_id: msg.publishing_id,
                        code,
                    });
                }
            }
        }
    }

    if !confirmed.is_empty() {
        conn.send(&StreamCommand::PublishConfirm {
            publisher_id,
            publishing_ids: confirmed,
        })
        .await?;
    }
    if !errors.is_empty() {
        conn.send(&StreamCommand::PublishError {
            publisher_id,
            errors,
        })
        .await?;
    }

    Ok(())
}

fn handle_query_publisher_sequence(
    conn: &ConnectionState,
    publisher_reference: &str,
    stream: &str,
) -> (ResponseCode, u64) {
    let Some(vhost) = conn.vhost.as_deref() else {
        return (ResponseCode::AccessRefused, 0);
    };
    if let Err(code) = conn.check_perm(vhost, stream, PermissionKind::Write) {
        return (code, 0);
    }
    if publisher_reference.is_empty() {
        return match conn.broker.stream_info(vhost, stream) {
            Ok(_) => (ResponseCode::Ok, 0),
            Err(e) => (map_amqp_error(&e), 0),
        };
    }

    match conn
        .broker
        .stream_query_publisher_seq(vhost, stream, publisher_reference)
    {
        Ok(Some(seq)) => (ResponseCode::Ok, seq),
        Ok(None) => (ResponseCode::Ok, 0),
        Err(e) => (map_amqp_error(&e), 0),
    }
}

async fn handle_subscribe(
    conn: &mut ConnectionState,
    correlation_id: u32,
    subscription_id: u8,
    stream: String,
    offset: rustmq_core_rmq::StreamOffsetSpec,
    credit: u16,
    properties: Vec<(String, String)>,
) -> Result<()> {
    let Some(vhost) = conn.vhost.clone() else {
        return conn
            .send(&StreamCommand::SubscribeResponse {
                correlation_id,
                code: ResponseCode::AccessRefused,
            })
            .await;
    };

    if let Err(code) = conn.check_perm(&vhost, &stream, PermissionKind::Read) {
        return conn
            .send(&StreamCommand::SubscribeResponse {
                correlation_id,
                code,
            })
            .await;
    }

    if properties.iter().any(|(k, v)| {
        k == "single-active-consumer" && v.eq_ignore_ascii_case("true")
    }) {
        return conn
            .send(&StreamCommand::SubscribeResponse {
                correlation_id,
                code: ResponseCode::PreconditionFailed,
            })
            .await;
    }

    conn.prune_finished_subscriptions();
    if conn.subscriptions.contains_key(&subscription_id) {
        return conn
            .send(&StreamCommand::SubscribeResponse {
                correlation_id,
                code: ResponseCode::SubscriptionIdAlreadyExists,
            })
            .await;
    }

    let (start_offset, stream_notify, stream_instance_id) = match conn
        .broker
        .stream_subscribe_snapshot(&vhost, &stream, offset)
    {
        Ok(snap) => snap,
        Err(e) => {
            return conn
                .send(&StreamCommand::SubscribeResponse {
                    correlation_id,
                    code: map_amqp_error(&e),
                })
                .await;
        }
    };

    // Enqueue SubscribeResponse(OK) BEFORE spawning the delivery task so FIFO ordering guarantees
    // the client always receives SubscribeResponse ahead of the first Deliver chunk.
    conn.send(&StreamCommand::SubscribeResponse {
        correlation_id,
        code: ResponseCode::Ok,
    })
    .await?;

    let ctrl = Arc::new(SubscriptionControl::new(credit));
    let filter = SubscriptionFilter::from_properties(&properties);
    let task_ctrl = Arc::clone(&ctrl);
    let broker = Arc::clone(&conn.broker);
    let outbound_tx = conn.outbound_tx.clone();
    let max_chunk_bytes = conn.max_chunk_bytes();

    let task = tokio::spawn(run_subscription_task(
        subscription_id,
        vhost,
        stream,
        stream_instance_id,
        start_offset,
        max_chunk_bytes,
        filter,
        broker,
        stream_notify,
        task_ctrl,
        outbound_tx,
    ));

    conn.subscriptions
        .insert(subscription_id, ActiveSubscription { ctrl, task });

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_subscription_task(
    subscription_id: u8,
    vhost: String,
    stream: String,
    expected_instance_id: u64,
    mut next_offset: u64,
    max_chunk_bytes: Option<usize>,
    filter: Option<SubscriptionFilter>,
    broker: Arc<RabbitMqBroker>,
    stream_notify: Arc<Notify>,
    ctrl: Arc<SubscriptionControl>,
    outbound_tx: mpsc::Sender<Bytes>,
) {
    let mut consecutive_filter_skips: u32 = 0;

    loop {
        if ctrl.is_cancelled() {
            break;
        }

        // Wait until at least 1 chunk credit is available, while still reacting promptly to
        // cancellation or stream deletion/recreation.
        if ctrl.credit.load(Ordering::Acquire) == 0 {
            let credit_notified = ctrl.credit_notify.notified();
            tokio::pin!(credit_notified);
            credit_notified.as_mut().enable();
            let stream_event = stream_notify.notified();
            tokio::pin!(stream_event);
            stream_event.as_mut().enable();

            if ctrl.is_cancelled() {
                break;
            }
            if broker.stream_instance_id(&vhost, &stream) != Some(expected_instance_id) {
                if let Ok(frame) = encode_framed_command(&StreamCommand::MetadataUpdate {
                    code: ResponseCode::StreamNotAvailable,
                    stream: stream.clone(),
                }) {
                    let _ = outbound_tx.try_send(frame);
                }
                break;
            }
            if ctrl.credit.load(Ordering::Acquire) == 0 {
                let cancel_fut = ctrl.wait_cancelled();
                tokio::select! {
                    biased;
                    _ = cancel_fut => break,
                    _ = &mut credit_notified => continue,
                    _ = &mut stream_event => {
                        if broker.stream_instance_id(&vhost, &stream) != Some(expected_instance_id) {
                            if let Ok(frame) = encode_framed_command(&StreamCommand::MetadataUpdate {
                                code: ResponseCode::StreamNotAvailable,
                                stream: stream.clone(),
                            }) {
                                let _ = outbound_tx.try_send(frame);
                            }
                            break;
                        }
                        continue;
                    }
                }
            }
        }

        // Register notification BEFORE checking instance ID and reading to avoid missed wakeups.
        let data_notified = stream_notify.notified();
        tokio::pin!(data_notified);
        data_notified.as_mut().enable();

        if broker.stream_instance_id(&vhost, &stream) != Some(expected_instance_id) {
            if let Ok(frame) = encode_framed_command(&StreamCommand::MetadataUpdate {
                code: ResponseCode::StreamNotAvailable,
                stream: stream.clone(),
            }) {
                let _ = outbound_tx.try_send(frame);
            }
            break;
        }

        let entries = match broker.stream_read_batch(
            &vhost,
            &stream,
            next_offset,
            MAX_DELIVER_BATCH_ENTRIES,
        ) {
            Ok(e) => e,
            Err(e) => {
                if e.code == reply_code::NOT_FOUND
                    && let Ok(frame) = encode_framed_command(&StreamCommand::MetadataUpdate {
                        code: ResponseCode::StreamNotAvailable,
                        stream: stream.clone(),
                    })
                {
                    let _ = outbound_tx.try_send(frame);
                }
                break;
            }
        };

        if entries.is_empty() {
            let cancel_fut = ctrl.wait_cancelled();
            tokio::select! {
                biased;
                _ = cancel_fut => break,
                _ = &mut data_notified => continue,
            }
        }

        let packed_count = select_chunk_entry_count(&entries, max_chunk_bytes);
        if packed_count == 0 {
            continue;
        }
        next_offset = entries[0].offset.saturating_add(packed_count as u64);

        // Apply server-side filter BEFORE allocating/encoding/CRC32-hashing the Osiris chunk.
        if let Some(ref f) = filter
            && !f.chunk_matches(&entries[..packed_count])
        {
            consecutive_filter_skips = consecutive_filter_skips.wrapping_add(1);
            if consecutive_filter_skips.is_multiple_of(16) {
                tokio::task::yield_now().await;
            }
            continue;
        }
        consecutive_filter_skips = 0;

        let packed = match pack_stream_entries_into_chunk(&entries[..packed_count], max_chunk_bytes)
        {
            Ok(Some(p)) => p,
            Ok(None) => continue,
            Err(e) => {
                warn!(stream = %stream, subscription_id, error = %e, "failed to encode Osiris chunk");
                break;
            }
        };
        let (chunk, _, _) = packed;

        let frame = match encode_framed_command(&StreamCommand::Deliver {
            subscription_id,
            chunk,
        }) {
            Ok(f) => f,
            Err(e) => {
                warn!(stream = %stream, subscription_id, error = %e, "failed to frame Deliver command");
                break;
            }
        };

        // Deduct 1 chunk credit before pushing to the writer queue.
        ctrl.credit.fetch_sub(1, Ordering::AcqRel);

        let cancel_fut = ctrl.wait_cancelled();
        tokio::select! {
            biased;
            _ = cancel_fut => break,
            res = outbound_tx.send(frame) => {
                if res.is_err() {
                    break;
                }
            }
        }
    }
}

fn handle_query_offset(
    conn: &ConnectionState,
    reference: &str,
    stream: &str,
) -> (ResponseCode, u64) {
    let Some(vhost) = conn.vhost.as_deref() else {
        return (ResponseCode::AccessRefused, 0);
    };
    if let Err(code) = conn.check_perm(vhost, stream, PermissionKind::Read) {
        return (code, 0);
    }
    match conn.broker.stream_query_offset(vhost, stream, reference) {
        Ok(Some(offset)) => (ResponseCode::Ok, offset),
        Ok(None) => (ResponseCode::NoOffset, 0),
        Err(e) => (map_amqp_error(&e), 0),
    }
}

fn handle_route(
    conn: &ConnectionState,
    routing_key: &str,
    super_stream: &str,
) -> (ResponseCode, Vec<String>) {
    let Some(vhost) = conn.vhost.as_deref() else {
        return (ResponseCode::AccessRefused, Vec::new());
    };
    if let Err(code) = conn.check_any_perm(vhost, super_stream) {
        return (code, Vec::new());
    }
    if conn.broker.get_exchange(vhost, super_stream).is_none() {
        return (ResponseCode::StreamDoesNotExist, Vec::new());
    }
    let mut matched: Vec<(i64, String)> = conn
        .broker
        .list_explicit_bindings(Some(vhost))
        .into_iter()
        .filter(|b| {
            b.source == super_stream
                && b.destination_type == BindingDestinationType::Queue
                && b.routing_key == routing_key
        })
        .map(|b| {
            let order = b
                .arguments
                .get("x-stream-partition-order")
                .and_then(FieldValue::as_i64)
                .unwrap_or(i64::MAX);
            (order, b.destination)
        })
        .collect();
    matched.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut streams: Vec<String> = Vec::with_capacity(matched.len());
    for (_, name) in matched {
        if !streams.contains(&name) {
            streams.push(name);
        }
    }
    (ResponseCode::Ok, streams)
}

fn handle_partitions(conn: &ConnectionState, super_stream: &str) -> (ResponseCode, Vec<String>) {
    let Some(vhost) = conn.vhost.as_deref() else {
        return (ResponseCode::AccessRefused, Vec::new());
    };
    if let Err(code) = conn.check_any_perm(vhost, super_stream) {
        return (code, Vec::new());
    }
    if conn.broker.get_exchange(vhost, super_stream).is_none() {
        return (ResponseCode::StreamDoesNotExist, Vec::new());
    }
    let mut parts: Vec<(i64, String)> = conn
        .broker
        .list_explicit_bindings(Some(vhost))
        .into_iter()
        .filter(|b| {
            b.source == super_stream && b.destination_type == BindingDestinationType::Queue
        })
        .map(|b| {
            let order = b
                .arguments
                .get("x-stream-partition-order")
                .and_then(FieldValue::as_i64)
                .unwrap_or(i64::MAX);
            (order, b.destination)
        })
        .collect();
    parts.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut streams: Vec<String> = Vec::with_capacity(parts.len());
    for (_, name) in parts {
        if !streams.contains(&name) {
            streams.push(name);
        }
    }
    (ResponseCode::Ok, streams)
}

fn handle_stream_stats(conn: &ConnectionState, stream: &str) -> (ResponseCode, Vec<(String, i64)>) {
    let Some(vhost) = conn.vhost.as_deref() else {
        return (ResponseCode::AccessRefused, Vec::new());
    };
    if let Err(code) = conn.check_perm(vhost, stream, PermissionKind::Read) {
        return (code, Vec::new());
    }
    match conn.broker.stream_info(vhost, stream) {
        Ok(info) => {
            let has_entries = info.next_offset > info.first_offset;
            let first = if has_entries {
                i64::try_from(info.first_offset).unwrap_or(i64::MAX)
            } else {
                -1
            };
            let committed = if has_entries {
                i64::try_from(info.next_offset - 1).unwrap_or(i64::MAX)
            } else {
                -1
            };
            (
                ResponseCode::Ok,
                vec![
                    ("first_chunk_id".into(), first),
                    ("committed_chunk_id".into(), committed),
                ],
            )
        }
        Err(e) => (map_amqp_error(&e), Vec::new()),
    }
}

fn handle_create_super_stream(
    conn: &ConnectionState,
    name: &str,
    partitions: &[String],
    binding_keys: &[String],
    arguments: &[(String, String)],
) -> ResponseCode {
    let Some(vhost) = conn.vhost.as_deref() else {
        return ResponseCode::AccessRefused;
    };
    if name.is_empty()
        || name.starts_with("amq.")
        || partitions.is_empty()
        || partitions.len() != binding_keys.len()
        || partitions
            .iter()
            .any(|p| p.is_empty() || p.starts_with("amq."))
    {
        return ResponseCode::PreconditionFailed;
    }

    // Verify all required permissions up front before mutating any broker metadata.
    if let Err(code) = conn.check_perm(vhost, name, PermissionKind::Configure) {
        return code;
    }
    if let Err(code) = conn.check_perm(vhost, name, PermissionKind::Read) {
        return code;
    }
    for part in partitions {
        if let Err(code) = conn.check_perm(vhost, part, PermissionKind::Configure) {
            return code;
        }
        if let Err(code) = conn.check_perm(vhost, part, PermissionKind::Write) {
            return code;
        }
    }

    let field_args = match build_stream_queue_arguments(arguments) {
        Ok(a) => a,
        Err(code) => return code,
    };

    // Never mutate an already-existing super stream exchange.
    if conn.broker.get_exchange(vhost, name).is_some() {
        return ResponseCode::StreamAlreadyExists;
    }

    if let Err(e) = conn.broker.declare_exchange(
        None,
        vhost,
        name,
        ExchangeDeclareOptions {
            exchange_type: "direct".into(),
            passive: false,
            durable: true,
            auto_delete: false,
            internal: false,
            arguments: FieldTable::new(),
        },
    ) {
        return map_amqp_error(&e);
    }

    let mut created_partitions: Vec<String> = Vec::with_capacity(partitions.len());
    for (idx, (part, key)) in partitions.iter().zip(binding_keys.iter()).enumerate() {
        let existed_before = conn.broker.get_queue_stats(vhost, part).is_some();
        let q_opts = QueueDeclareOptions {
            passive: false,
            durable: true,
            exclusive: false,
            auto_delete: false,
            arguments: field_args.clone(),
        };
        if let Err(e) = conn.broker.declare_queue(None, None, vhost, part, q_opts) {
            for created in created_partitions.into_iter().rev() {
                let _ = conn
                    .broker
                    .delete_queue(None, None, vhost, &created, false, false, false);
            }
            let _ = conn.broker.delete_exchange(None, vhost, name, false);
            return map_amqp_error(&e);
        }
        if !existed_before {
            created_partitions.push(part.clone());
        }
        let mut bind_args = FieldTable::new();
        bind_args.insert(
            "x-stream-partition-order".into(),
            FieldValue::LongLongInt(idx as i64),
        );
        if let Err(e) = conn
            .broker
            .bind_queue(None, None, vhost, part, name, key, bind_args)
        {
            for created in created_partitions.into_iter().rev() {
                let _ = conn
                    .broker
                    .delete_queue(None, None, vhost, &created, false, false, false);
            }
            let _ = conn.broker.delete_exchange(None, vhost, name, false);
            return map_amqp_error(&e);
        }
    }

    ResponseCode::Ok
}

fn handle_delete_super_stream(conn: &ConnectionState, name: &str) -> ResponseCode {
    let Some(vhost) = conn.vhost.as_deref() else {
        return ResponseCode::AccessRefused;
    };
    if name.is_empty() || name.starts_with("amq.") {
        return ResponseCode::AccessRefused;
    }
    if let Err(code) = conn.check_perm(vhost, name, PermissionKind::Configure) {
        return code;
    }
    if conn.broker.get_exchange(vhost, name).is_none() {
        return ResponseCode::StreamDoesNotExist;
    }

    let bound_queues: Vec<String> = conn
        .broker
        .list_explicit_bindings(Some(vhost))
        .into_iter()
        .filter(|b| b.source == name && b.destination_type == BindingDestinationType::Queue)
        .map(|b| b.destination)
        .collect();

    // Only delete stream-type partition queues, and authorize every partition before deleting any.
    let mut stream_parts = Vec::with_capacity(bound_queues.len());
    for qname in bound_queues {
        let Some(stats) = conn.broker.get_queue_stats(vhost, &qname) else {
            continue;
        };
        if stats.meta.queue_type != QueueType::Stream {
            return ResponseCode::PreconditionFailed;
        }
        if let Err(code) = conn.check_perm(vhost, &qname, PermissionKind::Configure) {
            return code;
        }
        stream_parts.push(qname);
    }

    for part in stream_parts {
        if let Err(e) = conn
            .broker
            .delete_queue(None, None, vhost, &part, false, false, false)
        {
            return map_amqp_error(&e);
        }
    }

    match conn.broker.delete_exchange(None, vhost, name, false) {
        Ok(true) => ResponseCode::Ok,
        Ok(false) => ResponseCode::StreamDoesNotExist,
        Err(e) => map_amqp_error(&e),
    }
}

fn server_peer_properties() -> Vec<(String, String)> {
    vec![
        ("product".into(), "RabbitMQ".into()),
        ("version".into(), "3.13.0-rustmq".into()),
        ("platform".into(), "Rust".into()),
        ("copyright".into(), "Copyright (c) RustMQ Contributors".into()),
        (
            "information".into(),
            "Licensed under the Apache-2.0 License".into(),
        ),
    ]
}

fn parse_sasl_plain(opaque: &[u8]) -> std::result::Result<(&str, &str), ResponseCode> {
    let mut parts = opaque.split(|&b| b == 0);
    let authzid_bytes = parts.next().ok_or(ResponseCode::SaslError)?;
    let user_bytes = parts.next().ok_or(ResponseCode::SaslError)?;
    let pass_bytes = parts.next().ok_or(ResponseCode::SaslError)?;
    if parts.next().is_some() {
        return Err(ResponseCode::SaslError);
    }
    let authzid = std::str::from_utf8(authzid_bytes).map_err(|_| ResponseCode::SaslError)?;
    let user = std::str::from_utf8(user_bytes).map_err(|_| ResponseCode::SaslError)?;
    let pass = std::str::from_utf8(pass_bytes).map_err(|_| ResponseCode::SaslError)?;
    if !authzid.is_empty() && authzid != user {
        return Err(ResponseCode::AuthenticationFailure);
    }
    Ok((user, pass))
}

fn negotiate_nonzero_min(server: u32, client: u32) -> u32 {
    if server == 0 {
        client
    } else if client == 0 {
        server
    } else {
        server.min(client)
    }
}

async fn build_heartbeat_interval(heartbeat_secs: u32) -> Option<tokio::time::Interval> {
    if heartbeat_secs == 0 {
        return None;
    }
    let mut iv = tokio::time::interval(Duration::from_secs(u64::from(heartbeat_secs)));
    iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so heartbeats fire after one full period.
    iv.tick().await;
    Some(iv)
}

fn build_stream_queue_arguments(
    raw_args: &[(String, String)],
) -> std::result::Result<FieldTable, ResponseCode> {
    let mut table: FieldTable = BTreeMap::new();
    table.insert("x-queue-type".into(), FieldValue::LongString("stream".into()));

    for (k, v) in raw_args {
        if k == "x-queue-type" {
            if v != "stream" {
                return Err(ResponseCode::PreconditionFailed);
            }
            continue;
        }
        let normalized_key = match k.as_str() {
            "max-length-bytes" => "x-max-length-bytes".to_owned(),
            "max-age" => "x-max-age".to_owned(),
            "stream-max-segment-size-bytes" => "x-stream-max-segment-size-bytes".to_owned(),
            "initial-cluster-size" => "x-initial-cluster-size".to_owned(),
            "queue-leader-locator" => "x-queue-leader-locator".to_owned(),
            other => other.to_owned(),
        };
        let value = match normalized_key.as_str() {
            "x-max-length-bytes"
            | "x-stream-max-segment-size-bytes"
            | "x-initial-cluster-size" => match v.parse::<i64>() {
                Ok(n) if n > 0 => FieldValue::LongLongInt(n),
                _ => return Err(ResponseCode::PreconditionFailed),
            },
            _ => FieldValue::LongString(v.clone()),
        };
        table.insert(normalized_key, value);
    }

    Ok(table)
}

fn map_amqp_error(err: &AmqpError) -> ResponseCode {
    match err.code {
        reply_code::NOT_FOUND => ResponseCode::StreamDoesNotExist,
        reply_code::ACCESS_REFUSED | reply_code::NOT_ALLOWED => ResponseCode::AccessRefused,
        reply_code::PRECONDITION_FAILED => ResponseCode::PreconditionFailed,
        reply_code::INVALID_PATH => ResponseCode::VirtualHostAccessFailure,
        _ => ResponseCode::InternalError,
    }
}
