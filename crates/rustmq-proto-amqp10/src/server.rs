use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::{
    ChannelEvent, ConnectionRegistration, ConsumeOptions, DeliveredMessage, FieldTable, FieldValue,
    PermissionKind, PublishRequest, QueueDeclareOptions, RabbitMqBroker, UserMeta,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

use crate::codec::{
    AMQP10_HEADER, AMQP10_SASL_HEADER, Amqp10Frame, FRAME_TYPE_AMQP, FRAME_TYPE_SASL,
    MIN_FRAME_HEADER_LEN, MIN_MAX_FRAME_SIZE, is_amqp10_header, read_frame, try_decode_frame,
    write_frame,
};
use crate::types::{
    Amqp10Address, Amqp10Error, Amqp10Message, Attach, Begin, Close, DeliveryState, Detach,
    Disposition, End, Flow, Open, Performative, SaslCode, SaslPerformative, Transfer,
    error_condition, parse_amqp10_address, parse_vhost_hostname, value_to_field_value,
};

const DEFAULT_CHANNEL_MAX: u16 = 2047;
const DEFAULT_HANDLE_MAX: u32 = 4095;
const DEFAULT_SESSION_WINDOW: u32 = 65_535;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PRE_OPEN_EMPTY_FRAMES: usize = 16;
const DEFAULT_INCOMING_LINK_CREDIT: u32 = 1000;
const INCOMING_CREDIT_REPLENISH_THRESHOLD: u32 = 500;
const INITIAL_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PENDING_TRANSFER_BYTES: usize = 64 * 1024 * 1024;
const MAX_EVENTS_PER_TICK: usize = 64;

/// Thin `AsyncWrite` wrapper that counts written bytes so the event loop only resets
/// `last_outbound` and flushes when a performative or event actually emitted wire bytes.
struct TrackedWriter<W> {
    inner: W,
    bytes_written: u64,
}

impl<W> TrackedWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            bytes_written: 0,
        }
    }

    fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for TrackedWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let res = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &res {
            self.bytes_written = self.bytes_written.saturating_add(*n as u64);
        }
        res
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

async fn write_all_timed<W: AsyncWrite + Unpin>(writer: &mut W, bytes: &[u8]) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.write_all(bytes))
        .await
        .map_err(|_| {
            RustMqError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "AMQP 1.0 socket write timed out",
            ))
        })??;
    Ok(())
}

async fn flush_timed<W: AsyncWrite + Unpin>(writer: &mut W) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.flush())
        .await
        .map_err(|_| {
            RustMqError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "AMQP 1.0 socket flush timed out",
            ))
        })??;
    Ok(())
}

struct ConnCleanupGuard {
    broker: Arc<RabbitMqBroker>,
    conn_id: u64,
}

impl Drop for ConnCleanupGuard {
    fn drop(&mut self) {
        self.broker.close_connection(self.conn_id);
    }
}

#[derive(Debug, Clone)]
enum TargetDest {
    Queue(String),
    Exchange {
        exchange: String,
        routing_key: Option<String>,
    },
    Anonymous,
}

struct IncomingLink {
    local_handle: u32,
    dest: TargetDest,
    dynamic_queue: Option<String>,
    delivery_count: u32,
    credit: u32,
}

struct PendingOutgoingDelivery {
    delivery_id: u32,
    broker_ch_id: u16,
    broker_delivery_tag: u64,
    pre_settled: bool,
    remaining_frames: VecDeque<Bytes>,
}

struct OutgoingLink {
    remote_handle: u32,
    broker_ch_id: u16,
    consumer_tag: String,
    dynamic_queue: Option<String>,
    delivery_count: u32,
    credit: u32,
    drain: bool,
    pre_settled: bool,
    unacked_count: usize,
    pending_delivery: Option<PendingOutgoingDelivery>,
    buffered: VecDeque<DeliveredMessage>,
}

enum LinkState {
    Incoming(IncomingLink),
    Outgoing(OutgoingLink),
}

struct PendingTransfer {
    remote_handle: u32,
    delivery_id: u32,
    settled: bool,
    payload: BytesMut,
}

struct OutgoingDelivery {
    link_handle: u32,
    broker_ch_id: u16,
    broker_delivery_tag: u64,
}

struct SessionState {
    local_channel: u16,
    publish_broker_channel: u16,
    next_incoming_id: u32,
    incoming_window: u32,
    incoming_window_consumed: u32,
    next_outgoing_id: u32,
    next_delivery_id: u32,
    outgoing_window: u32,
    remote_incoming_window: u32,
    remote_outgoing_window: u32,
    next_local_handle: u32,
    links_by_remote_handle: HashMap<u32, u32>,
    links: HashMap<u32, LinkState>,
    in_progress_transfers: HashMap<u32, PendingTransfer>,
    pending_transfer_bytes: usize,
    outgoing_deliveries: BTreeMap<u32, OutgoingDelivery>,
}

impl SessionState {
    fn new(
        local_channel: u16,
        publish_broker_channel: u16,
        begin: &Begin,
    ) -> Self {
        Self {
            local_channel,
            publish_broker_channel,
            next_incoming_id: begin.next_outgoing_id,
            incoming_window: DEFAULT_SESSION_WINDOW,
            incoming_window_consumed: 0,
            next_outgoing_id: 0,
            next_delivery_id: 0,
            outgoing_window: DEFAULT_SESSION_WINDOW,
            remote_incoming_window: begin.incoming_window,
            remote_outgoing_window: begin.outgoing_window,
            next_local_handle: 0,
            links_by_remote_handle: HashMap::new(),
            links: HashMap::new(),
            in_progress_transfers: HashMap::new(),
            pending_transfer_bytes: 0,
            outgoing_deliveries: BTreeMap::new(),
        }
    }

    fn maybe_build_session_window_flow(&mut self) -> Option<(u16, Flow)> {
        if self.incoming_window_consumed >= (self.incoming_window / 2).max(1) {
            self.incoming_window_consumed = 0;
            Some((
                self.local_channel,
                Flow {
                    next_incoming_id: Some(self.next_incoming_id),
                    incoming_window: self.incoming_window,
                    next_outgoing_id: self.next_outgoing_id,
                    outgoing_window: self.outgoing_window,
                    handle: None,
                    delivery_count: None,
                    link_credit: None,
                    available: None,
                    drain: false,
                    echo: false,
                },
            ))
        } else {
            None
        }
    }

    fn alloc_local_handle(&mut self, preferred: u32) -> u32 {
        if !self.links.contains_key(&preferred) {
            return preferred;
        }
        loop {
            let candidate = self.next_local_handle;
            self.next_local_handle = self.next_local_handle.wrapping_add(1);
            if !self.links.contains_key(&candidate) {
                return candidate;
            }
        }
    }
}

struct ConnectionState {
    broker: Arc<RabbitMqBroker>,
    conn_id: u64,
    user: String,
    vhost: String,
    peer_max_frame_size: u32,
    channel_max: u16,
    event_tx: mpsc::UnboundedSender<(u16, u64, ChannelEvent)>,
    next_broker_channel_id: u16,
    used_broker_channels: HashSet<u16>,
    /// Keyed by peer's outgoing channel (`remote_channel`).
    sessions: HashMap<u16, SessionState>,
    used_local_channels: HashSet<u16>,
    /// Maps internal `broker_ch_id` -> `(generation, session_remote_channel, link_local_handle)`.
    broker_channel_to_link: HashMap<u16, (u64, u16, u32)>,
}

fn sync_broker_flow_params(
    broker: &RabbitMqBroker,
    conn_id: u64,
    broker_ch_id: u16,
    credit: u32,
    unacked_count: usize,
) {
    if credit == 0 {
        let _ = broker.set_channel_flow(conn_id, broker_ch_id, false);
        return;
    }
    let target = unacked_count.saturating_add(credit as usize);
    let prefetch = target.clamp(1, usize::from(u16::MAX)) as u16;
    let _ = broker.set_qos(conn_id, broker_ch_id, 0, prefetch, true);
    let _ = broker.set_channel_flow(conn_id, broker_ch_id, true);
}

impl ConnectionState {
    fn alloc_broker_channel(&mut self) -> Result<u16> {
        for _ in 0..=u16::MAX {
            let id = self.next_broker_channel_id;
            self.next_broker_channel_id = self.next_broker_channel_id.wrapping_add(1);
            if self.next_broker_channel_id == 0 {
                self.next_broker_channel_id = 1;
            }
            if id != 0 && self.used_broker_channels.insert(id) {
                return Ok(id);
            }
        }
        Err(RustMqError::Capacity(
            "AMQP 1.0 exhausted internal broker channel IDs".into(),
        ))
    }

    fn release_broker_channel(&mut self, broker_ch_id: u16) {
        self.broker.close_channel(self.conn_id, broker_ch_id);
        self.used_broker_channels.remove(&broker_ch_id);
        self.broker_channel_to_link.remove(&broker_ch_id);
    }

    fn alloc_local_channel(&mut self, preferred: u16) -> Result<u16> {
        if preferred <= self.channel_max && self.used_local_channels.insert(preferred) {
            return Ok(preferred);
        }
        for ch in 0..=self.channel_max {
            if self.used_local_channels.insert(ch) {
                return Ok(ch);
            }
        }
        Err(RustMqError::Capacity(
            "AMQP 1.0 exhausted session channel limit".into(),
        ))
    }

    fn ensure_queue(&self, queue_name: &str, durable: bool) -> std::result::Result<(), Amqp10Error> {
        if self
            .broker
            .get_queue_stats(&self.vhost, queue_name)
            .is_some()
        {
            return Ok(());
        }
        self.broker
            .declare_queue(
                Some(self.conn_id),
                Some(&self.user),
                &self.vhost,
                queue_name,
                QueueDeclareOptions {
                    durable,
                    ..Default::default()
                },
            )
            .map(|_| ())
            .map_err(|e| Amqp10Error::from_rmq_error(&e))
    }

    fn declare_dynamic_queue(&self) -> std::result::Result<String, Amqp10Error> {
        self.broker
            .declare_queue(
                Some(self.conn_id),
                Some(&self.user),
                &self.vhost,
                "",
                QueueDeclareOptions {
                    durable: false,
                    exclusive: true,
                    auto_delete: true,
                    ..Default::default()
                },
            )
            .map(|res| res.queue)
            .map_err(|e| Amqp10Error::from_rmq_error(&e))
    }

    fn cleanup_dynamic_queue(&self, queue: &Option<String>) {
        if let Some(q) = queue.as_deref() {
            let _ = self.broker.delete_queue(
                Some(self.conn_id),
                Some(&self.user),
                &self.vhost,
                q,
                false,
                false,
                false,
            );
        }
    }

    fn sync_outgoing_link_flow(&self, link: &OutgoingLink) {
        sync_broker_flow_params(
            &self.broker,
            self.conn_id,
            link.broker_ch_id,
            link.credit,
            link.unacked_count,
        );
    }

    fn close_session_resources(&mut self, remote_ch: u16) -> Option<u16> {
        let session = self.sessions.remove(&remote_ch)?;
        self.used_local_channels.remove(&session.local_channel);
        for (_, link) in session.links {
            match link {
                LinkState::Outgoing(out) => {
                    let _ = self.broker.basic_cancel(
                        self.conn_id,
                        out.broker_ch_id,
                        &out.consumer_tag,
                    );
                    self.release_broker_channel(out.broker_ch_id);
                    self.cleanup_dynamic_queue(&out.dynamic_queue);
                }
                LinkState::Incoming(incoming) => {
                    self.cleanup_dynamic_queue(&incoming.dynamic_queue);
                }
            }
        }
        self.release_broker_channel(session.publish_broker_channel);
        Some(session.local_channel)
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

fn select_amqp10_vhost(
    open_hostname: Option<&str>,
    sasl_hostname: Option<&str>,
    default_vhost: &str,
) -> String {
    if let Some(h) = open_hostname
        && h.starts_with("vhost:")
    {
        return parse_vhost_hostname(Some(h), default_vhost);
    }
    if let Some(h) = sasl_hostname
        && h.starts_with("vhost:")
    {
        return parse_vhost_hostname(Some(h), default_vhost);
    }
    default_vhost.to_owned()
}

/// Start a standalone AMQP 1.0 TCP server accepting connections until `shutdown` signals `true`.
pub async fn start_amqp10_server(
    listener: TcpListener,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "AMQP 1.0 TCP listener started");
    let mut conns = tokio::task::JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((mut stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let conn_shutdown = shutdown.clone();
                        conns.spawn(async move {
                            let mut hdr = [0u8; 8];
                            match tokio::time::timeout(INITIAL_HEADER_TIMEOUT, stream.read_exact(&mut hdr)).await {
                                Ok(Ok(_)) => {}
                                Ok(Err(e)) => {
                                    debug!(peer = %peer_addr, error = %e, "AMQP 1.0 failed to read protocol header");
                                    return;
                                }
                                Err(_) => {
                                    debug!(peer = %peer_addr, "AMQP 1.0 protocol header read timed out");
                                    return;
                                }
                            }
                            if !is_amqp10_header(&hdr) {
                                let _ = stream.write_all(&AMQP10_HEADER).await;
                                let _ = stream.flush().await;
                                debug!(peer = %peer_addr, header = ?hdr, "rejected non-AMQP 1.0 header");
                                return;
                            }
                            if let Err(e) = handle_amqp10_stream(
                                stream,
                                hdr,
                                peer_addr,
                                None,
                                broker_ref,
                                conn_shutdown,
                            ).await {
                                debug!(peer = %peer_addr, error = %e, "AMQP 1.0 connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "AMQP 1.0 accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    info!(addr = %local_addr, "AMQP 1.0 listener shutting down");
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

/// Handle a single AMQP 1.0 connection stream whose first 8 protocol header bytes have already been read.
pub async fn handle_amqp10_stream<S>(
    stream: S,
    first_8_bytes: [u8; 8],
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

    let (mut reader, raw_writer) = tokio::io::split(stream);
    let mut writer = TrackedWriter::new(BufWriter::new(raw_writer));

    let local_max_frame_size = broker.config().frame_max.max(MIN_MAX_FRAME_SIZE);
    let sasl_max_frame_size = local_max_frame_size.max(65_536);

    // -------------------------------------------------------------------------
    // Phase 1: Protocol header & mandatory SASL layer
    // -------------------------------------------------------------------------
    let (user_meta, sasl_hostname) = if first_8_bytes == AMQP10_SASL_HEADER {
        match await_handshake(
            handshake_deadline,
            &mut shutdown,
            writer.write_all(&AMQP10_SASL_HEADER),
        )
        .await
        {
            Some(Ok(())) => {}
            Some(Err(e)) => return Err(e.into()),
            None => return Ok(()),
        }
        let mut advertised_mechs = vec!["PLAIN".into()];
        if peer_cert_id.is_some() {
            advertised_mechs.push("EXTERNAL".into());
        }
        let mechs = SaslPerformative::Mechanisms {
            mechanisms: advertised_mechs,
        };
        let mechs_frame = Amqp10Frame {
            frame_type: FRAME_TYPE_SASL,
            channel: 0,
            body: mechs.encode()?,
        };
        match await_handshake(
            handshake_deadline,
            &mut shutdown,
            write_frame(&mut writer, &mechs_frame),
        )
        .await
        {
            Some(Ok(())) => {}
            Some(Err(e)) => return Err(e),
            None => return Ok(()),
        }

        let Some(sasl_frame) = (match await_handshake(
            handshake_deadline,
            &mut shutdown,
            read_frame(&mut reader, sasl_max_frame_size),
        )
        .await
        {
            Some(Ok(f)) => f,
            Some(Err(e)) => return Err(e),
            None => return Ok(()),
        }) else {
            return Ok(());
        };
        if sasl_frame.frame_type != FRAME_TYPE_SASL {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 expected SASL frame during SASL handshake".into(),
            ));
        }

        let init = SaslPerformative::decode(&sasl_frame.body)?;
        let (mechanism, initial_response, hostname) = match init {
            SaslPerformative::Init {
                mechanism,
                initial_response,
                hostname,
            } => (mechanism, initial_response, hostname),
            other => {
                return Err(RustMqError::Protocol(format!(
                    "AMQP 1.0 expected SaslInit, got {other:?}"
                )));
            }
        };

        let auth_res = authenticate_sasl(
            &broker,
            &mechanism,
            initial_response.as_deref(),
            peer_cert_id.as_deref(),
        );
        let Some(user) = auth_res else {
            let outcome = SaslPerformative::Outcome {
                code: SaslCode::Auth,
                additional_data: None,
            };
            let outcome_frame = Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: outcome.encode()?,
            };
            let _ = await_handshake(
                handshake_deadline,
                &mut shutdown,
                write_frame(&mut writer, &outcome_frame),
            )
            .await;
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 SASL {mechanism} authentication failed"
            )));
        };

        let outcome = SaslPerformative::Outcome {
            code: SaslCode::Ok,
            additional_data: None,
        };
        let outcome_frame = Amqp10Frame {
            frame_type: FRAME_TYPE_SASL,
            channel: 0,
            body: outcome.encode()?,
        };
        match await_handshake(
            handshake_deadline,
            &mut shutdown,
            write_frame(&mut writer, &outcome_frame),
        )
        .await
        {
            Some(Ok(())) => {}
            Some(Err(e)) => return Err(e),
            None => return Ok(()),
        }

        // Transition to AMQP 1.0 transport header
        let mut transport_hdr = [0u8; 8];
        match await_handshake(
            handshake_deadline,
            &mut shutdown,
            reader.read_exact(&mut transport_hdr),
        )
        .await
        {
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(e.into()),
            None => return Ok(()),
        }
        if transport_hdr != AMQP10_HEADER {
            let _ = await_handshake(handshake_deadline, &mut shutdown, async {
                let _ = writer.write_all(&AMQP10_HEADER).await;
                let _ = writer.flush().await;
            })
            .await;
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 expected transport header after SASL, got {transport_hdr:?}"
            )));
        }
        match await_handshake(handshake_deadline, &mut shutdown, async {
            writer.write_all(&AMQP10_HEADER).await?;
            writer.flush().await
        })
        .await
        {
            Some(Ok(())) => {}
            Some(Err(e)) => return Err(e.into()),
            None => return Ok(()),
        }
        (user, hostname)
    } else if first_8_bytes == AMQP10_HEADER {
        // ISO/IEC 19464 §5.3.1: when SASL is required, reply with the SASL protocol header and close.
        let _ = await_handshake(handshake_deadline, &mut shutdown, async {
            let _ = writer.write_all(&AMQP10_SASL_HEADER).await;
            let _ = writer.flush().await;
        })
        .await;
        return Err(RustMqError::Protocol(
            "AMQP 1.0 connection rejected: SASL authentication required".into(),
        ));
    } else {
        let _ = await_handshake(handshake_deadline, &mut shutdown, async {
            let _ = writer.write_all(&AMQP10_HEADER).await;
            let _ = writer.flush().await;
        })
        .await;
        return Err(RustMqError::Protocol(format!(
            "unsupported AMQP 1.0 protocol header: {first_8_bytes:?}"
        )));
    };

    // -------------------------------------------------------------------------
    // Phase 2: Expect AMQP 1.0 Open performative on channel 0
    // -------------------------------------------------------------------------
    let mut pre_open_empty_frames = 0usize;
    let open = loop {
        let Some(frame) = (match await_handshake(
            handshake_deadline,
            &mut shutdown,
            read_frame(&mut reader, local_max_frame_size),
        )
        .await
        {
            Some(Ok(f)) => f,
            Some(Err(e)) => return Err(e),
            None => return Ok(()),
        }) else {
            return Ok(());
        };
        if frame.is_empty_heartbeat() {
            pre_open_empty_frames += 1;
            if pre_open_empty_frames > MAX_PRE_OPEN_EMPTY_FRAMES {
                return Err(RustMqError::Protocol(
                    "AMQP 1.0 excessive empty frames received before Open".into(),
                ));
            }
            continue;
        }
        if frame.frame_type != FRAME_TYPE_AMQP || frame.channel != 0 {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 expected Open frame on channel 0".into(),
            ));
        }
        let (perf, _) = Performative::decode_with_payload(&frame.body)?;
        match perf {
            Performative::Open(open) => break open,
            Performative::Close(_) => {
                let _ = await_handshake(handshake_deadline, &mut shutdown, async {
                    let _ = send_performative(&mut writer, 0, &Performative::Close(Close::default())).await;
                    let _ = writer.flush().await;
                })
                .await;
                return Ok(());
            }
            other => {
                return Err(RustMqError::Protocol(format!(
                    "AMQP 1.0 expected Open performative, got {other:?}"
                )));
            }
        }
    };

    let server_open = build_server_open(&broker, local_max_frame_size);

    if let Some(sz) = open.max_frame_size
        && sz < MIN_MAX_FRAME_SIZE
    {
        let _ = await_handshake(handshake_deadline, &mut shutdown, async {
            let _ = send_performative(&mut writer, 0, &Performative::Open(server_open)).await;
            let _ = send_performative(
                &mut writer,
                0,
                &Performative::Close(Close {
                    error: Some(Amqp10Error::new(
                        error_condition::FRAME_SIZE_TOO_SMALL,
                        format!("max-frame-size {sz} is below minimum {MIN_MAX_FRAME_SIZE}"),
                    )),
                }),
            )
            .await;
            let _ = writer.flush().await;
        })
        .await;
        return Err(RustMqError::Protocol(
            "AMQP 1.0 client max-frame-size too small".into(),
        ));
    }

    let vhost = select_amqp10_vhost(
        open.hostname.as_deref(),
        sasl_hostname.as_deref(),
        &broker.config().default_vhost,
    );
    if let Err(err) = broker.user_meta_has_vhost_access(&user_meta, &vhost) {
        let _ = await_handshake(handshake_deadline, &mut shutdown, async {
            let _ = send_performative(&mut writer, 0, &Performative::Open(server_open)).await;
            let _ = send_performative(
                &mut writer,
                0,
                &Performative::Close(Close {
                    error: Some(Amqp10Error::from_rmq_error(&err)),
                }),
            )
            .await;
            let _ = writer.flush().await;
        })
        .await;
        return Err(err.into_rustmq_error());
    }

    let peer_max_frame_size = open
        .max_frame_size
        .unwrap_or(u32::MAX)
        .clamp(MIN_MAX_FRAME_SIZE, local_max_frame_size);
    let channel_max = open
        .channel_max
        .unwrap_or(DEFAULT_CHANNEL_MAX)
        .min(DEFAULT_CHANNEL_MAX);
    let peer_idle_timeout_ms = open.idle_time_out.unwrap_or(0);
    let server_idle_timeout_ms = server_open.idle_time_out.unwrap_or(0);

    let mut client_properties = FieldTable::new();
    client_properties.insert("protocol".into(), FieldValue::LongString("AMQP 1.0".into()));
    client_properties.insert(
        "container-id".into(),
        FieldValue::LongString(open.container_id.clone()),
    );
    if let Some(props) = &open.properties {
        for (k, v) in props {
            if let Some(key) = k.as_str() {
                client_properties.insert(key.to_owned(), value_to_field_value(v));
            }
        }
    }

    let user = user_meta.name;
    let conn_id = broker.register_connection_with_jwt(
        ConnectionRegistration {
            vhost: vhost.clone(),
            user: user.clone(),
            peer_host: peer_addr.ip().to_string(),
            peer_port: peer_addr.port(),
            client_properties,
            frame_max: local_max_frame_size,
            heartbeat: broker.config().heartbeat_secs,
        },
        user_meta.jwt,
    );
    let _cleanup_guard = ConnCleanupGuard {
        broker: Arc::clone(&broker),
        conn_id,
    };
    let mut force_close_rx = broker.subscribe_connection_close(conn_id);

    send_performative(&mut writer, 0, &Performative::Open(server_open)).await?;
    flush_timed(&mut writer).await?;

    debug!(
        conn_id,
        peer = %peer_addr,
        user = %user,
        vhost = %vhost,
        container_id = %open.container_id,
        peer_max_frame_size,
        "AMQP 1.0 connection opened"
    );

    // -------------------------------------------------------------------------
    // Phase 3: Main cancel-safe event loop
    // -------------------------------------------------------------------------
    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<(u16, u64, ChannelEvent)>();
    let mut conn = ConnectionState {
        broker: Arc::clone(&broker),
        conn_id,
        user,
        vhost,
        peer_max_frame_size,
        channel_max,
        event_tx,
        next_broker_channel_id: 1,
        used_broker_channels: HashSet::new(),
        sessions: HashMap::new(),
        used_local_channels: HashSet::new(),
        broker_channel_to_link: HashMap::new(),
    };

    let mut read_buf = BytesMut::with_capacity(8192);
    let mut last_inbound = Instant::now();
    let mut last_outbound = Instant::now();

    let heartbeat_send_interval = if peer_idle_timeout_ms > 0 {
        Some(Duration::from_millis((peer_idle_timeout_ms / 2).max(100) as u64))
    } else {
        None
    };
    let inbound_idle_limit = if server_idle_timeout_ms > 0 {
        // Per ISO/IEC 19464 §2.4.5, allow 2x advertised timeout before dropping idle peer.
        Some(Duration::from_millis(
            u64::from(server_idle_timeout_ms).saturating_mul(2),
        ))
    } else {
        None
    };
    let tick_period = match (heartbeat_send_interval, inbound_idle_limit) {
        (Some(a), Some(b)) => (a / 2).min(b / 2).max(Duration::from_millis(50)),
        (Some(a), None) => (a / 2).max(Duration::from_millis(50)),
        (None, Some(b)) => (b / 2).max(Duration::from_millis(250)),
        (None, None) => Duration::from_secs(30),
    };
    let mut tick_interval = tokio::time::interval(tick_period);
    tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick_interval.tick().await; // consume immediate first tick

    loop {
        // Process all already-buffered complete frames before waiting.
        let mut closed_cleanly = false;
        let bytes_before_inbound = writer.bytes_written();
        while let Some(frame) = try_decode_frame(&mut read_buf, local_max_frame_size)? {
            last_inbound = Instant::now();
            if frame.is_empty_heartbeat() {
                continue;
            }
            if frame.frame_type != FRAME_TYPE_AMQP {
                send_close_error(
                    &mut writer,
                    Amqp10Error::new(
                        error_condition::DECODE_ERROR,
                        "unexpected non-AMQP frame after Open",
                    ),
                )
                .await?;
                return Err(RustMqError::Protocol(
                    "AMQP 1.0 unexpected non-AMQP frame after Open".into(),
                ));
            }
            let (perf, payload) = match Performative::decode_with_payload(&frame.body) {
                Ok(parsed) => parsed,
                Err(e) => {
                    send_close_error(
                        &mut writer,
                        Amqp10Error::new(error_condition::DECODE_ERROR, e.to_string()),
                    )
                    .await?;
                    return Err(e);
                }
            };

            let should_close = handle_performative(
                &mut conn,
                frame.channel,
                perf,
                payload,
                &mut writer,
                &mut event_rx,
            )
            .await?;
            if should_close {
                closed_cleanly = true;
                break;
            }
        }
        if writer.bytes_written() > bytes_before_inbound {
            flush_timed(&mut writer).await?;
            last_outbound = Instant::now();
        }
        if closed_cleanly {
            break;
        }

        tokio::select! {
            read_res = reader.read_buf(&mut read_buf) => {
                let n = read_res?;
                if n == 0 {
                    break;
                }
                last_inbound = Instant::now();
            }
            maybe_ev = event_rx.recv() => {
                if let Some((broker_ch_id, broker_ch_gen, ev)) = maybe_ev {
                    let bytes_before_ev = writer.bytes_written();
                    handle_broker_event(&mut conn, broker_ch_id, broker_ch_gen, ev, &mut writer).await?;
                    for _ in 0..MAX_EVENTS_PER_TICK {
                        match event_rx.try_recv() {
                            Ok((bch, bgen, extra_ev)) => {
                                handle_broker_event(&mut conn, bch, bgen, extra_ev, &mut writer).await?;
                            }
                            Err(_) => break,
                        }
                    }
                    if writer.bytes_written() > bytes_before_ev {
                        flush_timed(&mut writer).await?;
                        last_outbound = Instant::now();
                    }
                }
            }
            _ = tick_interval.tick() => {
                if let Some(limit) = inbound_idle_limit
                    && last_inbound.elapsed() >= limit
                {
                    send_close_error(
                        &mut writer,
                        Amqp10Error::new(
                            error_condition::CONNECTION_FORCED,
                            "idle timeout expired",
                        ),
                    )
                    .await?;
                    break;
                }
                if let Some(interval) = heartbeat_send_interval
                    && last_outbound.elapsed() >= interval
                {
                    let hb = Amqp10Frame::heartbeat().to_bytes()?;
                    write_all_timed(&mut writer, &hb).await?;
                    flush_timed(&mut writer).await?;
                    last_outbound = Instant::now();
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    send_close_error(
                        &mut writer,
                        Amqp10Error::new(
                            error_condition::CONNECTION_FORCED,
                            "broker shutting down",
                        ),
                    )
                    .await?;
                    break;
                }
            }
            forced = wait_force_close(&mut force_close_rx) => {
                if forced {
                    send_close_error(
                        &mut writer,
                        Amqp10Error::new(
                            error_condition::CONNECTION_FORCED,
                            "connection closed via management API",
                        ),
                    )
                    .await?;
                }
                break;
            }
        }
    }

    Ok(())
}

async fn wait_force_close(rx: &mut Option<watch::Receiver<bool>>) -> bool {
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

fn authenticate_sasl(
    broker: &RabbitMqBroker,
    mechanism: &str,
    initial_response: Option<&[u8]>,
    peer_cert_id: Option<&str>,
) -> Option<UserMeta> {
    match mechanism {
        "PLAIN" => {
            let raw = initial_response?;
            let parts: Vec<&[u8]> = raw.split(|&b| b == 0).collect();
            let [authzid_bytes, user_bytes, pass_bytes] = parts.as_slice() else {
                return None;
            };
            let authzid = std::str::from_utf8(authzid_bytes).ok()?;
            let user = std::str::from_utf8(user_bytes).ok()?;
            let pass = std::str::from_utf8(pass_bytes).ok()?;
            if !authzid.is_empty() && authzid != user {
                return None;
            }
            broker.authenticate(user, pass)
        }
        "EXTERNAL" => {
            let cert_id = peer_cert_id?;
            if let Some(raw) = initial_response
                && !raw.is_empty()
            {
                let authzid = std::str::from_utf8(raw).ok()?;
                if authzid != cert_id {
                    return None;
                }
            }
            broker.get_user(cert_id)
        }
        _ => None,
    }
}

fn build_server_open(broker: &RabbitMqBroker, local_max_frame_size: u32) -> Open {
    let idle_time_out = if broker.config().heartbeat_secs > 0 {
        Some(u32::from(broker.config().heartbeat_secs).saturating_mul(1000))
    } else {
        None
    };
    Open {
        container_id: format!("rustmq-{}", broker.node_name()),
        hostname: None,
        max_frame_size: Some(local_max_frame_size),
        channel_max: Some(DEFAULT_CHANNEL_MAX),
        idle_time_out,
        offered_capabilities: vec!["ANONYMOUS-RELAY".into()],
        desired_capabilities: Vec::new(),
        properties: Some(vec![
            (
                crate::codec::Value::Symbol("product".into()),
                crate::codec::Value::String("RabbitMQ".into()),
            ),
            (
                crate::codec::Value::Symbol("version".into()),
                crate::codec::Value::String("4.0.0".into()),
            ),
            (
                crate::codec::Value::Symbol("platform".into()),
                crate::codec::Value::String("RustMQ".into()),
            ),
        ]),
    }
}

async fn send_performative<W: AsyncWrite + Unpin>(
    writer: &mut W,
    channel: u16,
    perf: &Performative,
) -> Result<()> {
    let frame = Amqp10Frame {
        frame_type: FRAME_TYPE_AMQP,
        channel,
        body: perf.encode()?,
    };
    let raw = frame.to_bytes()?;
    write_all_timed(writer, &raw).await
}

async fn send_close_error<W: AsyncWrite + Unpin>(
    writer: &mut W,
    error: Amqp10Error,
) -> Result<()> {
    send_performative(
        writer,
        0,
        &Performative::Close(Close { error: Some(error) }),
    )
    .await?;
    flush_timed(writer).await?;
    Ok(())
}

/// Handle one decoded AMQP 1.0 performative. Returns `Ok(true)` if the connection should close.
async fn handle_performative<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    perf: Performative,
    payload: Bytes,
    writer: &mut W,
    event_rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
) -> Result<bool> {
    match perf {
        Performative::Open(_) => {
            send_close_error(
                writer,
                Amqp10Error::new(error_condition::ILLEGAL_STATE, "duplicate Open received"),
            )
            .await?;
            return Ok(true);
        }
        Performative::Begin(begin) => {
            if remote_channel > DEFAULT_CHANNEL_MAX {
                send_close_error(
                    writer,
                    Amqp10Error::new(
                        error_condition::FRAMING_ERROR,
                        format!(
                            "channel {remote_channel} exceeds server channel-max {DEFAULT_CHANNEL_MAX}"
                        ),
                    ),
                )
                .await?;
                return Ok(true);
            }
            if conn.sessions.contains_key(&remote_channel) {
                send_close_error(
                    writer,
                    Amqp10Error::new(
                        error_condition::ILLEGAL_STATE,
                        format!("session already open on channel {remote_channel}"),
                    ),
                )
                .await?;
                return Ok(true);
            }
            let local_ch = conn.alloc_local_channel(remote_channel)?;
            let pub_broker_ch = conn.alloc_broker_channel()?;
            if let Err(err) =
                conn.broker
                    .open_channel(conn.conn_id, pub_broker_ch, conn.event_tx.clone())
            {
                conn.used_local_channels.remove(&local_ch);
                conn.used_broker_channels.remove(&pub_broker_ch);
                send_performative(
                    writer,
                    local_ch,
                    &Performative::End(End {
                        error: Some(Amqp10Error::from_rmq_error(&err)),
                    }),
                )
                .await?;
                return Ok(false);
            }

            let session = SessionState::new(local_ch, pub_broker_ch, &begin);
            let reply = Begin {
                remote_channel: Some(remote_channel),
                next_outgoing_id: session.next_outgoing_id,
                incoming_window: session.incoming_window,
                outgoing_window: session.outgoing_window,
                handle_max: Some(DEFAULT_HANDLE_MAX),
            };
            conn.sessions.insert(remote_channel, session);
            send_performative(writer, local_ch, &Performative::Begin(reply)).await?;
        }
        Performative::Attach(attach) => {
            handle_attach(conn, remote_channel, attach, writer).await?;
        }
        Performative::Flow(flow) => {
            handle_flow(conn, remote_channel, flow, writer, event_rx).await?;
        }
        Performative::Transfer(transfer) => {
            handle_transfer(conn, remote_channel, transfer, payload, writer).await?;
        }
        Performative::Disposition(disp) => {
            handle_disposition(conn, remote_channel, disp, writer).await?;
        }
        Performative::Detach(detach) => {
            handle_detach(conn, remote_channel, detach, writer).await?;
        }
        Performative::End(_) => {
            if let Some(local_ch) = conn.close_session_resources(remote_channel) {
                send_performative(writer, local_ch, &Performative::End(End::default())).await?;
            }
        }
        Performative::Close(_) => {
            let remote_channels: Vec<u16> = conn.sessions.keys().copied().collect();
            for rch in remote_channels {
                conn.close_session_resources(rch);
            }
            conn.broker.close_connection(conn.conn_id);
            send_performative(writer, 0, &Performative::Close(Close::default())).await?;
            return Ok(true);
        }
    }
    Ok(false)
}

async fn handle_attach<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    attach: Attach,
    writer: &mut W,
) -> Result<()> {
    let (local_channel, local_handle) = {
        let Some(session) = conn.sessions.get_mut(&remote_channel) else {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 Attach on unknown session channel {remote_channel}"
            )));
        };
        if attach.handle > DEFAULT_HANDLE_MAX {
            let lch = session.local_channel;
            conn.close_session_resources(remote_channel);
            send_performative(
                writer,
                lch,
                &Performative::End(End {
                    error: Some(Amqp10Error::new(
                        error_condition::ERRANT_LINK,
                        format!(
                            "remote link handle {} exceeds handle-max {DEFAULT_HANDLE_MAX}",
                            attach.handle
                        ),
                    )),
                }),
            )
            .await?;
            return Ok(());
        }
        if session.links_by_remote_handle.contains_key(&attach.handle) {
            let lch = session.local_channel;
            conn.close_session_resources(remote_channel);
            send_performative(
                writer,
                lch,
                &Performative::End(End {
                    error: Some(Amqp10Error::new(
                        error_condition::HANDLE_IN_USE,
                        format!("remote link handle {} is already attached", attach.handle),
                    )),
                }),
            )
            .await?;
            return Ok(());
        }
        let lh = session.alloc_local_handle(attach.handle);
        (session.local_channel, lh)
    };

    if !attach.role {
        // Client is Sender -> publishing into RabbitMqBroker. Server role is Receiver (true).
        let mut reply_target = attach.target.clone().unwrap_or_default();
        let mut created_dynamic_queue: Option<String> = None;
        let resolved: std::result::Result<TargetDest, Amqp10Error> = if attach.target_is_coordinator
        {
            Err(Amqp10Error::new(
                error_condition::NOT_IMPLEMENTED,
                "AMQP 1.0 transactional Coordinator links are not supported",
            ))
        } else if reply_target.dynamic {
            conn.declare_dynamic_queue().map(|q| {
                created_dynamic_queue = Some(q.clone());
                reply_target.address = Some(format!("/queues/{q}"));
                TargetDest::Queue(q)
            })
        } else if let Some(addr) = reply_target.address.as_deref() {
            match parse_amqp10_address(addr) {
                Ok(Amqp10Address::Queue(q)) => conn
                    .ensure_queue(&q, reply_target.durable > 0)
                    .and_then(|()| {
                        conn.broker
                            .check_connection_permission(
                                Some(conn.conn_id),
                                Some(&conn.user),
                                &conn.vhost,
                                &q,
                                PermissionKind::Write,
                                (60, 40),
                            )
                            .map_err(|e| Amqp10Error::from_rmq_error(&e))
                    })
                    .map(|()| TargetDest::Queue(q)),
                Ok(Amqp10Address::Exchange {
                    exchange,
                    routing_key,
                }) => match conn.broker.get_exchange(&conn.vhost, &exchange) {
                    None => Err(Amqp10Error::new(
                        error_condition::NOT_FOUND,
                        format!("exchange '{exchange}' not found in vhost '{}'", conn.vhost),
                    )),
                    Some(ex_meta) if ex_meta.internal => Err(Amqp10Error::new(
                        error_condition::NOT_ALLOWED,
                        format!("cannot publish to internal exchange '{exchange}'"),
                    )),
                    Some(_) => conn
                        .broker
                        .check_connection_permission(
                            Some(conn.conn_id),
                            Some(&conn.user),
                            &conn.vhost,
                            &exchange,
                            PermissionKind::Write,
                            (60, 40),
                        )
                        .map(|()| TargetDest::Exchange {
                            exchange,
                            routing_key,
                        })
                        .map_err(|e| Amqp10Error::from_rmq_error(&e)),
                },
                Err(e) => Err(Amqp10Error::new(
                    error_condition::INVALID_FIELD,
                    e.to_string(),
                )),
            }
        } else {
            Ok(TargetDest::Anonymous)
        };

        match resolved {
            Ok(dest) => {
                let init_dc = attach.initial_delivery_count.unwrap_or(0);
                let reply_attach = Attach {
                    name: attach.name,
                    handle: local_handle,
                    role: true,
                    snd_settle_mode: attach.snd_settle_mode.or(Some(2)),
                    rcv_settle_mode: Some(0),
                    source: attach.source,
                    target: Some(reply_target),
                    target_is_coordinator: false,
                    incomplete_unsettled: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                };
                if let Err(e) =
                    send_performative(writer, local_channel, &Performative::Attach(reply_attach))
                        .await
                {
                    conn.cleanup_dynamic_queue(&created_dynamic_queue);
                    return Err(e);
                }

                let session = conn
                    .sessions
                    .get_mut(&remote_channel)
                    .expect("session verified");
                session
                    .links_by_remote_handle
                    .insert(attach.handle, local_handle);
                session.links.insert(
                    local_handle,
                    LinkState::Incoming(IncomingLink {
                        local_handle,
                        dest,
                        dynamic_queue: created_dynamic_queue,
                        delivery_count: init_dc,
                        credit: DEFAULT_INCOMING_LINK_CREDIT,
                    }),
                );

                session.incoming_window_consumed = 0;
                let flow = Flow {
                    next_incoming_id: Some(session.next_incoming_id),
                    incoming_window: session.incoming_window,
                    next_outgoing_id: session.next_outgoing_id,
                    outgoing_window: session.outgoing_window,
                    handle: Some(local_handle),
                    delivery_count: Some(init_dc),
                    link_credit: Some(DEFAULT_INCOMING_LINK_CREDIT),
                    available: None,
                    drain: false,
                    echo: false,
                };
                send_performative(writer, local_channel, &Performative::Flow(flow)).await?;
            }
            Err(err) => {
                conn.cleanup_dynamic_queue(&created_dynamic_queue);
                // Per ISO/IEC 19464 §2.6.3: refuse attach by replying Attach(target=None) + Detach(error).
                let refuse_attach = Attach {
                    name: attach.name,
                    handle: local_handle,
                    role: true,
                    snd_settle_mode: attach.snd_settle_mode,
                    rcv_settle_mode: Some(0),
                    source: attach.source,
                    target: None,
                    target_is_coordinator: false,
                    incomplete_unsettled: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                };
                send_performative(writer, local_channel, &Performative::Attach(refuse_attach))
                    .await?;
                send_performative(
                    writer,
                    local_channel,
                    &Performative::Detach(Detach {
                        handle: local_handle,
                        closed: true,
                        error: Some(err),
                    }),
                )
                .await?;
            }
        }
    } else {
        // Client is Receiver -> consuming from RabbitMqBroker. Server role is Sender (false).
        let mut reply_source = attach.source.clone().unwrap_or_default();
        let mut created_dynamic_queue: Option<String> = None;
        let resolved_queue: std::result::Result<String, Amqp10Error> = if reply_source
            .distribution_mode
            .as_deref()
            == Some("copy")
        {
            Err(Amqp10Error::new(
                error_condition::NOT_IMPLEMENTED,
                "AMQP 1.0 distribution-mode 'copy' (non-destructive browsing) is not supported",
            ))
        } else if reply_source.dynamic {
            conn.declare_dynamic_queue().map(|q| {
                created_dynamic_queue = Some(q.clone());
                reply_source.address = Some(format!("/queues/{q}"));
                q
            })
        } else if let Some(addr) = reply_source.address.as_deref() {
            match parse_amqp10_address(addr) {
                Ok(Amqp10Address::Queue(q)) => conn
                    .ensure_queue(&q, reply_source.durable > 0)
                    .map(|()| q),
                Ok(Amqp10Address::Exchange {
                    exchange,
                    routing_key,
                }) => {
                    if conn.broker.get_exchange(&conn.vhost, &exchange).is_none() {
                        Err(Amqp10Error::new(
                            error_condition::NOT_FOUND,
                            format!("exchange '{exchange}' not found in vhost '{}'", conn.vhost),
                        ))
                    } else if exchange.is_empty() {
                        Err(Amqp10Error::new(
                            error_condition::NOT_ALLOWED,
                            "cannot subscribe directly to default exchange; use /queues/{name}",
                        ))
                    } else {
                        conn.declare_dynamic_queue().and_then(|q| {
                            created_dynamic_queue = Some(q.clone());
                            conn.broker
                                .bind_queue(
                                    Some(conn.conn_id),
                                    Some(&conn.user),
                                    &conn.vhost,
                                    &q,
                                    &exchange,
                                    routing_key.as_deref().unwrap_or(""),
                                    FieldTable::new(),
                                )
                                .map(|()| q)
                                .map_err(|e| Amqp10Error::from_rmq_error(&e))
                        })
                    }
                }
                Err(e) => Err(Amqp10Error::new(
                    error_condition::INVALID_FIELD,
                    e.to_string(),
                )),
            }
        } else {
            Err(Amqp10Error::new(
                error_condition::INVALID_FIELD,
                "receiver Attach requires source.address or dynamic=true",
            ))
        };

        let setup_result: std::result::Result<(u16, u64, String), Amqp10Error> = match resolved_queue {
            Ok(queue_name) => match conn.alloc_broker_channel() {
                Err(e) => Err(Amqp10Error::new(
                    error_condition::RESOURCE_LIMIT_EXCEEDED,
                    e.to_string(),
                )),
                Ok(broker_ch_id) => {
                    match conn
                        .broker
                        .open_channel(conn.conn_id, broker_ch_id, conn.event_tx.clone())
                    {
                        Err(err) => {
                            conn.used_broker_channels.remove(&broker_ch_id);
                            Err(Amqp10Error::from_rmq_error(&err))
                        }
                        Ok(broker_ch_gen) => {
                            // Pause broker dispatch until client grants AMQP 1.0 link credit via Flow.
                            let _ = conn.broker.set_channel_flow(conn.conn_id, broker_ch_id, false);
                            match conn.broker.basic_consume(
                                conn.conn_id,
                                broker_ch_id,
                                ConsumeOptions {
                                    queue: queue_name,
                                    consumer_tag: String::new(),
                                    no_local: false,
                                    no_ack: false,
                                    exclusive: false,
                                    arguments: FieldTable::new(),
                                },
                            ) {
                                Ok(ctag) => Ok((broker_ch_id, broker_ch_gen, ctag)),
                                Err(err) => {
                                    conn.release_broker_channel(broker_ch_id);
                                    Err(Amqp10Error::from_rmq_error(&err))
                                }
                            }
                        }
                    }
                }
            },
            Err(err) => Err(err),
        };

        match setup_result {
            Ok((broker_ch_id, broker_ch_gen, consumer_tag)) => {
                let pre_settled = attach.snd_settle_mode == Some(1);
                let reply_attach = Attach {
                    name: attach.name,
                    handle: local_handle,
                    role: false,
                    snd_settle_mode: attach.snd_settle_mode.or(Some(2)),
                    rcv_settle_mode: attach.rcv_settle_mode.or(Some(0)),
                    source: Some(reply_source),
                    target: attach.target,
                    target_is_coordinator: false,
                    incomplete_unsettled: false,
                    initial_delivery_count: Some(0),
                    max_message_size: None,
                };
                if let Err(e) =
                    send_performative(writer, local_channel, &Performative::Attach(reply_attach))
                        .await
                {
                    let _ = conn
                        .broker
                        .basic_cancel(conn.conn_id, broker_ch_id, &consumer_tag);
                    conn.release_broker_channel(broker_ch_id);
                    conn.cleanup_dynamic_queue(&created_dynamic_queue);
                    return Err(e);
                }

                conn.broker_channel_to_link
                    .insert(broker_ch_id, (broker_ch_gen, remote_channel, local_handle));
                let session = conn
                    .sessions
                    .get_mut(&remote_channel)
                    .expect("session verified");
                session
                    .links_by_remote_handle
                    .insert(attach.handle, local_handle);
                session.links.insert(
                    local_handle,
                    LinkState::Outgoing(OutgoingLink {
                        remote_handle: attach.handle,
                        broker_ch_id,
                        consumer_tag,
                        dynamic_queue: created_dynamic_queue,
                        delivery_count: 0,
                        credit: 0,
                        drain: false,
                        pre_settled,
                        unacked_count: 0,
                        pending_delivery: None,
                        buffered: VecDeque::new(),
                    }),
                );
            }
            Err(err) => {
                conn.cleanup_dynamic_queue(&created_dynamic_queue);
                let refuse_attach = Attach {
                    name: attach.name,
                    handle: local_handle,
                    role: false,
                    snd_settle_mode: attach.snd_settle_mode,
                    rcv_settle_mode: attach.rcv_settle_mode,
                    source: None,
                    target: attach.target,
                    target_is_coordinator: false,
                    incomplete_unsettled: false,
                    initial_delivery_count: Some(0),
                    max_message_size: None,
                };
                send_performative(writer, local_channel, &Performative::Attach(refuse_attach))
                    .await?;
                send_performative(
                    writer,
                    local_channel,
                    &Performative::Detach(Detach {
                        handle: local_handle,
                        closed: true,
                        error: Some(err),
                    }),
                )
                .await?;
            }
        }
    }

    Ok(())
}

/// Flush any remaining frames of an in-progress multi-frame outgoing delivery up to
/// `session.remote_incoming_window`. Returns `Ok(true)` when no pending frames remain,
/// or `Ok(false)` when still paused waiting for peer window replenishment.
async fn flush_pending_outgoing_frames<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    local_handle: u32,
    writer: &mut W,
) -> Result<bool> {
    let to_write = {
        let Some(session) = conn.sessions.get_mut(&remote_channel) else {
            return Ok(false);
        };
        let Some(LinkState::Outgoing(out_link)) = session.links.get_mut(&local_handle) else {
            return Ok(false);
        };
        let Some(pending) = out_link.pending_delivery.as_mut() else {
            return Ok(true);
        };
        if session.remote_incoming_window == 0 {
            let bch = out_link.broker_ch_id;
            let _ = conn.broker.set_channel_flow(conn.conn_id, bch, false);
            return Ok(false);
        }
        let max_send = (session.remote_incoming_window as usize).min(pending.remaining_frames.len());
        let mut chunk = Vec::with_capacity(max_send);
        for _ in 0..max_send {
            if let Some(f) = pending.remaining_frames.pop_front() {
                chunk.push(f);
            }
        }
        let finished = pending.remaining_frames.is_empty();
        let completed = if finished {
            out_link.pending_delivery.take()
        } else {
            None
        };
        let bch = out_link.broker_ch_id;
        let pause_flow = !finished || out_link.credit == 0;
        (chunk, completed, bch, pause_flow)
    };

    let (chunk, completed, broker_ch_id, pause_flow) = to_write;
    let frames_sent = chunk.len() as u32;
    for raw_frame in chunk {
        tokio::time::timeout(WRITE_TIMEOUT, writer.write_all(&raw_frame))
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "AMQP 1.0 delivery frame write timed out",
                )
            })??;
    }

    if let Some(session) = conn.sessions.get_mut(&remote_channel) {
        session.next_outgoing_id = session.next_outgoing_id.wrapping_add(frames_sent);
        session.remote_incoming_window = session.remote_incoming_window.saturating_sub(frames_sent);
        if let Some(ref done) = completed
            && !done.pre_settled
        {
            session.outgoing_deliveries.insert(
                done.delivery_id,
                OutgoingDelivery {
                    link_handle: local_handle,
                    broker_ch_id: done.broker_ch_id,
                    broker_delivery_tag: done.broker_delivery_tag,
                },
            );
        }
    }

    if let Some(done) = completed {
        if done.pre_settled {
            if let Some(session) = conn.sessions.get(&remote_channel)
                && let Some(LinkState::Outgoing(out_link)) = session.links.get(&local_handle)
            {
                if out_link.buffered.is_empty() && session.remote_incoming_window > 0 {
                    conn.sync_outgoing_link_flow(out_link);
                } else {
                    let _ = conn
                        .broker
                        .set_channel_flow(conn.conn_id, out_link.broker_ch_id, false);
                }
            }
            let _ = conn
                .broker
                .basic_ack(conn.conn_id, done.broker_ch_id, done.broker_delivery_tag, false);
        } else if pause_flow {
            let _ = conn
                .broker
                .set_channel_flow(conn.conn_id, broker_ch_id, false);
        }
        Ok(true)
    } else {
        let _ = conn
            .broker
            .set_channel_flow(conn.conn_id, broker_ch_id, false);
        Ok(false)
    }
}

async fn flush_outgoing_link_buffer<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    local_handle: u32,
    writer: &mut W,
) -> Result<()> {
    if !flush_pending_outgoing_frames(conn, remote_channel, local_handle, writer).await? {
        return Ok(());
    }
    loop {
        let next_msg = {
            let Some(session) = conn.sessions.get_mut(&remote_channel) else {
                return Ok(());
            };
            if session.remote_incoming_window == 0 {
                return Ok(());
            }
            let Some(LinkState::Outgoing(out_link)) = session.links.get_mut(&local_handle) else {
                return Ok(());
            };
            if out_link.pending_delivery.is_some() || out_link.credit == 0 {
                return Ok(());
            }
            let Some(msg) = out_link.buffered.pop_front() else {
                return Ok(());
            };
            // Buffered messages were already counted in `unacked_count`.
            out_link.unacked_count = out_link.unacked_count.saturating_sub(1);
            msg
        };
        let delivered =
            deliver_to_outgoing_link(conn, remote_channel, local_handle, next_msg, true, writer)
                .await?;
        if !delivered {
            break;
        }
    }
    Ok(())
}

async fn handle_flow<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    flow: Flow,
    writer: &mut W,
    event_rx: &mut mpsc::UnboundedReceiver<(u16, u64, ChannelEvent)>,
) -> Result<()> {
    let local_handle_opt = {
        let Some(session) = conn.sessions.get_mut(&remote_channel) else {
            return Ok(());
        };
        session.remote_outgoing_window = flow.outgoing_window;
        // Per AMQP 1.0 §2.7.4, when Flow arrives before our Begin (next_incoming_id = None),
        // the peer has processed 0 of our outgoing transfers (effective next_incoming_id = 0).
        let next_in = flow.next_incoming_id.unwrap_or(0);
        let delta = i64::from(next_in.wrapping_sub(session.next_outgoing_id) as i32);
        session.remote_incoming_window =
            (delta + i64::from(flow.incoming_window)).clamp(0, i64::from(u32::MAX)) as u32;
        flow.handle
            .and_then(|rh| session.links_by_remote_handle.get(&rh).copied())
    };

    let mut is_target_outgoing = false;
    if let Some(local_handle) = local_handle_opt {
        if let Some(session) = conn.sessions.get_mut(&remote_channel)
            && let Some(LinkState::Outgoing(out_link)) = session.links.get_mut(&local_handle)
        {
            is_target_outgoing = true;
            out_link.drain = flow.drain;
            if let Some(lc) = flow.link_credit {
                let dc = flow.delivery_count.unwrap_or(0);
                let delta = i64::from(dc.wrapping_sub(out_link.delivery_count) as i32);
                out_link.credit = (delta + i64::from(lc)).clamp(0, i64::from(u32::MAX)) as u32;
            }
        }
        if is_target_outgoing {
            flush_outgoing_link_buffer(conn, remote_channel, local_handle, writer).await?;
        }
    }

    // Wake any other outgoing links in this session whose delivery was paused on remote_incoming_window.
    let other_outgoing_handles: Vec<u32> = conn
        .sessions
        .get(&remote_channel)
        .map(|s| {
            if s.remote_incoming_window == 0 {
                Vec::new()
            } else {
                s.links
                    .iter()
                    .filter_map(|(&lh, link)| match link {
                        LinkState::Outgoing(o)
                            if Some(lh) != local_handle_opt
                                && (o.pending_delivery.is_some() || o.credit > 0) =>
                        {
                            Some(lh)
                        }
                        _ => None,
                    })
                    .collect()
            }
        })
        .unwrap_or_default();

    for lh in &other_outgoing_handles {
        flush_outgoing_link_buffer(conn, remote_channel, *lh, writer).await?;
    }

    // Sync broker flow for woken outgoing links and the targeted outgoing link.
    // Never pull more messages from the broker while session incoming window is 0 or a link has backlog.
    let mut sync_targets: Vec<(u16, u32, usize, bool)> = Vec::new();
    if let Some(session) = conn.sessions.get(&remote_channel) {
        if is_target_outgoing
            && let Some(lh) = local_handle_opt
            && let Some(LinkState::Outgoing(o)) = session.links.get(&lh)
        {
            let allow_flow = o.pending_delivery.is_none()
                && o.buffered.is_empty()
                && session.remote_incoming_window > 0;
            sync_targets.push((o.broker_ch_id, o.credit, o.unacked_count, allow_flow));
        }
        for lh in &other_outgoing_handles {
            if let Some(LinkState::Outgoing(o)) = session.links.get(lh) {
                let allow_flow = o.pending_delivery.is_none()
                    && o.buffered.is_empty()
                    && session.remote_incoming_window > 0;
                sync_targets.push((o.broker_ch_id, o.credit, o.unacked_count, allow_flow));
            }
        }
    }
    for (broker_ch_id, credit, unacked_count, allow_flow) in sync_targets {
        if allow_flow {
            sync_broker_flow_params(&conn.broker, conn.conn_id, broker_ch_id, credit, unacked_count);
        } else {
            let _ = conn.broker.set_channel_flow(conn.conn_id, broker_ch_id, false);
        }
    }

    if is_target_outgoing || !other_outgoing_handles.is_empty() {
        let any_draining = flow.drain
            || conn.sessions.get(&remote_channel).is_some_and(|s| {
                other_outgoing_handles.iter().any(|lh| {
                    matches!(s.links.get(lh), Some(LinkState::Outgoing(o)) if o.drain)
                })
            });
        // Flush any messages the broker just pushed into `event_rx` without starving inbound control.
        let max_drain = if any_draining {
            usize::from(u16::MAX)
        } else {
            MAX_EVENTS_PER_TICK
        };
        for _ in 0..max_drain {
            match event_rx.try_recv() {
                Ok((bch, bgen, ev)) => {
                    handle_broker_event(conn, bch, bgen, ev, writer).await?;
                }
                Err(_) => break,
            }
        }
    }

    // Complete persisted drain=true on any other woken outgoing links once session window is open.
    for lh in &other_outgoing_handles {
        let drain_reply = conn.sessions.get_mut(&remote_channel).and_then(|session| {
            if session.remote_incoming_window == 0 {
                return None;
            }
            let local_ch = session.local_channel;
            let (next_in, in_win, next_out, out_win) = (
                session.next_incoming_id,
                session.incoming_window,
                session.next_outgoing_id,
                session.outgoing_window,
            );
            let LinkState::Outgoing(out_link) = session.links.get_mut(lh)? else {
                return None;
            };
            let available_count =
                (out_link.buffered.len() + usize::from(out_link.pending_delivery.is_some())) as u32;
            if out_link.drain && out_link.credit > 0 && available_count == 0 {
                out_link.delivery_count = out_link.delivery_count.wrapping_add(out_link.credit);
                out_link.credit = 0;
                let broker_ch = out_link.broker_ch_id;
                let dc = out_link.delivery_count;
                session.incoming_window_consumed = 0;
                Some((
                    local_ch,
                    broker_ch,
                    Flow {
                        next_incoming_id: Some(next_in),
                        incoming_window: in_win,
                        next_outgoing_id: next_out,
                        outgoing_window: out_win,
                        handle: Some(*lh),
                        delivery_count: Some(dc),
                        link_credit: Some(0),
                        available: Some(0),
                        drain: true,
                        echo: false,
                    },
                ))
            } else {
                None
            }
        });
        if let Some((local_ch, broker_ch, reply)) = drain_reply {
            let _ = conn.broker.set_channel_flow(conn.conn_id, broker_ch, false);
            send_performative(writer, local_ch, &Performative::Flow(reply)).await?;
        }
    }

    if let Some(local_handle) = local_handle_opt {
        if is_target_outgoing {
            // Handle AMQP 1.0 drain / echo on outgoing link.
            let drain_or_echo_reply = {
                let session = conn
                    .sessions
                    .get_mut(&remote_channel)
                    .expect("session exists");
                let local_ch = session.local_channel;
                let remote_in_win = session.remote_incoming_window;
                let (next_in, in_win, next_out, out_win) = (
                    session.next_incoming_id,
                    session.incoming_window,
                    session.next_outgoing_id,
                    session.outgoing_window,
                );
                if let Some(LinkState::Outgoing(out_link)) = session.links.get_mut(&local_handle) {
                    let available_count =
                        (out_link.buffered.len() + usize::from(out_link.pending_delivery.is_some()))
                            as u32;
                    if out_link.drain
                        && remote_in_win > 0
                        && out_link.credit > 0
                        && available_count == 0
                    {
                        out_link.delivery_count =
                            out_link.delivery_count.wrapping_add(out_link.credit);
                        out_link.credit = 0;
                        let broker_ch = out_link.broker_ch_id;
                        let dc = out_link.delivery_count;
                        session.incoming_window_consumed = 0;
                        let reply = Flow {
                            next_incoming_id: Some(next_in),
                            incoming_window: in_win,
                            next_outgoing_id: next_out,
                            outgoing_window: out_win,
                            handle: Some(local_handle),
                            delivery_count: Some(dc),
                            link_credit: Some(0),
                            available: Some(0),
                            drain: true,
                            echo: false,
                        };
                        Some((local_ch, Some(broker_ch), reply))
                    } else if flow.echo || flow.drain {
                        let dc = out_link.delivery_count;
                        let credit = out_link.credit;
                        let drain_flag = out_link.drain;
                        session.incoming_window_consumed = 0;
                        let reply = Flow {
                            next_incoming_id: Some(next_in),
                            incoming_window: in_win,
                            next_outgoing_id: next_out,
                            outgoing_window: out_win,
                            handle: Some(local_handle),
                            delivery_count: Some(dc),
                            link_credit: Some(credit),
                            available: Some(available_count),
                            drain: drain_flag,
                            echo: false,
                        };
                        Some((local_ch, None, reply))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };

            if let Some((local_ch, pause_broker_ch, reply)) = drain_or_echo_reply {
                if let Some(bch) = pause_broker_ch {
                    let _ = conn.broker.set_channel_flow(conn.conn_id, bch, false);
                }
                send_performative(writer, local_ch, &Performative::Flow(reply)).await?;
            }
        } else if flow.echo {
            let reply = conn.sessions.get(&remote_channel).and_then(|s| {
                let LinkState::Incoming(in_link) = s.links.get(&local_handle)? else {
                    return None;
                };
                Some((
                    s.local_channel,
                    Flow {
                        next_incoming_id: Some(s.next_incoming_id),
                        incoming_window: s.incoming_window,
                        next_outgoing_id: s.next_outgoing_id,
                        outgoing_window: s.outgoing_window,
                        handle: Some(local_handle),
                        delivery_count: Some(in_link.delivery_count),
                        link_credit: Some(in_link.credit),
                        available: None,
                        drain: false,
                        echo: false,
                    },
                ))
            });
            if let Some((local_ch, f)) = reply {
                send_performative(writer, local_ch, &Performative::Flow(f)).await?;
            }
        }
    } else if flow.echo
        && let Some(s) = conn.sessions.get(&remote_channel)
    {
        let reply = Flow {
            next_incoming_id: Some(s.next_incoming_id),
            incoming_window: s.incoming_window,
            next_outgoing_id: s.next_outgoing_id,
            outgoing_window: s.outgoing_window,
            handle: None,
            delivery_count: None,
            link_credit: None,
            available: None,
            drain: false,
            echo: false,
        };
        send_performative(writer, s.local_channel, &Performative::Flow(reply)).await?;
    }

    Ok(())
}

async fn handle_transfer<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    transfer: Transfer,
    payload: Bytes,
    writer: &mut W,
) -> Result<()> {
    let completed = {
        let Some(session) = conn.sessions.get_mut(&remote_channel) else {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 Transfer on unknown session channel {remote_channel}"
            )));
        };
        // Validate handle maps to an attached incoming link BEFORE buffering any payload bytes.
        let Some(&local_handle) = session.links_by_remote_handle.get(&transfer.handle) else {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 Transfer on unknown link handle {}",
                transfer.handle
            )));
        };
        if !matches!(session.links.get(&local_handle), Some(LinkState::Incoming(_))) {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 Transfer on non-incoming link handle {}",
                transfer.handle
            )));
        }

        session.next_incoming_id = session.next_incoming_id.wrapping_add(1);
        session.incoming_window_consumed = session.incoming_window_consumed.saturating_add(1);

        if transfer.aborted {
            if let Some(removed) = session.in_progress_transfers.remove(&transfer.handle) {
                session.pending_transfer_bytes = session
                    .pending_transfer_bytes
                    .saturating_sub(removed.payload.len());
            }
            // Per AMQP 1.0 §2.7.5, an aborted delivery terminates the delivery and consumes 1 link credit.
            let local_ch = session.local_channel;
            let replenish = if let Some(LinkState::Incoming(in_link)) =
                session.links.get_mut(&local_handle)
            {
                in_link.delivery_count = in_link.delivery_count.wrapping_add(1);
                in_link.credit = in_link.credit.saturating_sub(1);
                if in_link.credit <= INCOMING_CREDIT_REPLENISH_THRESHOLD {
                    in_link.credit = DEFAULT_INCOMING_LINK_CREDIT;
                    let lh = in_link.local_handle;
                    let dc = in_link.delivery_count;
                    let credit = in_link.credit;
                    session.incoming_window_consumed = 0;
                    Some(Flow {
                        next_incoming_id: Some(session.next_incoming_id),
                        incoming_window: session.incoming_window,
                        next_outgoing_id: session.next_outgoing_id,
                        outgoing_window: session.outgoing_window,
                        handle: Some(lh),
                        delivery_count: Some(dc),
                        link_credit: Some(credit),
                        available: None,
                        drain: false,
                        echo: false,
                    })
                } else {
                    session.maybe_build_session_window_flow().map(|(_, f)| f)
                }
            } else {
                session.maybe_build_session_window_flow().map(|(_, f)| f)
            };
            if let Some(flow) = replenish {
                send_performative(writer, local_ch, &Performative::Flow(flow)).await?;
            }
            return Ok(());
        }

        if let Some(mut pending) = session.in_progress_transfers.remove(&transfer.handle) {
            let old_len = pending.payload.len();
            session.pending_transfer_bytes = session.pending_transfer_bytes.saturating_sub(old_len);
            if let Some(id) = transfer.delivery_id
                && id != pending.delivery_id
            {
                return Err(RustMqError::Protocol(format!(
                    "AMQP 1.0 Transfer on handle {} changed delivery_id mid-message",
                    transfer.handle
                )));
            }
            let new_total = session
                .pending_transfer_bytes
                .saturating_add(old_len)
                .saturating_add(payload.len());
            if new_total > MAX_PENDING_TRANSFER_BYTES {
                return Err(RustMqError::Protocol(
                    "AMQP 1.0 multi-frame transfer exceeds maximum session pending bytes".into(),
                ));
            }
            pending.payload.extend_from_slice(&payload);
            pending.settled |= transfer.settled.unwrap_or(false);
            if transfer.more {
                session.pending_transfer_bytes = new_total;
                session.in_progress_transfers.insert(transfer.handle, pending);
                let win_flow = session.maybe_build_session_window_flow();
                if let Some((local_ch, flow)) = win_flow {
                    send_performative(writer, local_ch, &Performative::Flow(flow)).await?;
                }
                return Ok(());
            }
            (
                pending.remote_handle,
                pending.delivery_id,
                pending.settled,
                pending.payload.freeze(),
            )
        } else {
            if session
                .pending_transfer_bytes
                .saturating_add(payload.len())
                > MAX_PENDING_TRANSFER_BYTES
            {
                return Err(RustMqError::Protocol(
                    "AMQP 1.0 transfer exceeds maximum session pending bytes".into(),
                ));
            }
            let delivery_id = transfer
                .delivery_id
                .unwrap_or_else(|| session.next_incoming_id.wrapping_sub(1));
            let settled = transfer.settled.unwrap_or(false);
            if transfer.more {
                session.pending_transfer_bytes =
                    session.pending_transfer_bytes.saturating_add(payload.len());
                session.in_progress_transfers.insert(
                    transfer.handle,
                    PendingTransfer {
                        remote_handle: transfer.handle,
                        delivery_id,
                        settled,
                        payload: BytesMut::from(payload.as_ref()),
                    },
                );
                let win_flow = session.maybe_build_session_window_flow();
                if let Some((local_ch, flow)) = win_flow {
                    send_performative(writer, local_ch, &Performative::Flow(flow)).await?;
                }
                return Ok(());
            }
            (transfer.handle, delivery_id, settled, payload)
        }
    };

    let (remote_handle, delivery_id, settled, complete_payload) = completed;

    let (local_channel, publish_broker_ch, dest, replenish_flow) = {
        let session = conn
            .sessions
            .get_mut(&remote_channel)
            .expect("session exists");
        let local_ch = session.local_channel;
        let pub_ch = session.publish_broker_channel;
        let Some(&local_handle) = session.links_by_remote_handle.get(&remote_handle) else {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 Transfer on unknown link handle {remote_handle}"
            )));
        };
        let Some(LinkState::Incoming(in_link)) = session.links.get_mut(&local_handle) else {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 Transfer on non-incoming link handle {remote_handle}"
            )));
        };
        in_link.delivery_count = in_link.delivery_count.wrapping_add(1);
        in_link.credit = in_link.credit.saturating_sub(1);
        let dest = in_link.dest.clone();
        let replenish = if in_link.credit <= INCOMING_CREDIT_REPLENISH_THRESHOLD {
            in_link.credit = DEFAULT_INCOMING_LINK_CREDIT;
            let lh = in_link.local_handle;
            let dc = in_link.delivery_count;
            let credit = in_link.credit;
            session.incoming_window_consumed = 0;
            Some(Flow {
                next_incoming_id: Some(session.next_incoming_id),
                incoming_window: session.incoming_window,
                next_outgoing_id: session.next_outgoing_id,
                outgoing_window: session.outgoing_window,
                handle: Some(lh),
                delivery_count: Some(dc),
                link_credit: Some(credit),
                available: None,
                drain: false,
                echo: false,
            })
        } else {
            session.maybe_build_session_window_flow().map(|(_, f)| f)
        };
        (local_ch, pub_ch, dest, replenish)
    };

    let outcome = publish_amqp10_message(conn, publish_broker_ch, &dest, &complete_payload).await;

    if !settled {
        let state = match outcome {
            Ok(true) => DeliveryState::Accepted,
            Ok(false) => DeliveryState::Released,
            Err(err) => DeliveryState::Rejected { error: Some(err) },
        };
        let disp = Disposition {
            role: true,
            first: delivery_id,
            last: None,
            settled: true,
            state: Some(state),
            batchable: false,
        };
        send_performative(writer, local_channel, &Performative::Disposition(disp)).await?;
    }

    if let Some(flow) = replenish_flow {
        send_performative(writer, local_channel, &Performative::Flow(flow)).await?;
    }

    Ok(())
}

/// Publishes an AMQP 1.0 message into `RabbitMqBroker`.
/// Returns `Ok(true)` when routed (Accepted), `Ok(false)` when an exchange had no matching
/// bindings (Released), or `Err(Amqp10Error)` (Rejected).
async fn publish_amqp10_message(
    conn: &ConnectionState,
    publish_broker_ch: u16,
    dest: &TargetDest,
    raw_payload: &[u8],
) -> std::result::Result<bool, Amqp10Error> {
    let msg = Amqp10Message::decode(raw_payload)
        .map_err(|e| Amqp10Error::new(error_condition::DECODE_ERROR, e.to_string()))?;

    let (exchange, routing_key, queue_target) = match dest {
        TargetDest::Queue(q) => (String::new(), q.clone(), Some(q.clone())),
        TargetDest::Exchange {
            exchange,
            routing_key,
        } => {
            let rk = routing_key
                .clone()
                .or_else(|| msg.properties.as_ref().and_then(|p| p.subject.clone()))
                .unwrap_or_default();
            (exchange.clone(), rk, None)
        }
        TargetDest::Anonymous => {
            let to = msg
                .properties
                .as_ref()
                .and_then(|p| p.to.as_deref())
                .ok_or_else(|| {
                    Amqp10Error::new(
                        error_condition::NOT_FOUND,
                        "anonymous sender message missing properties.to address",
                    )
                })?;
            match parse_amqp10_address(to)
                .map_err(|e| Amqp10Error::new(error_condition::INVALID_FIELD, e.to_string()))?
            {
                Amqp10Address::Queue(q) => {
                    conn.ensure_queue(&q, false)?;
                    (String::new(), q.clone(), Some(q))
                }
                Amqp10Address::Exchange {
                    exchange,
                    routing_key,
                } => {
                    let rk = routing_key
                        .or_else(|| msg.properties.as_ref().and_then(|p| p.subject.clone()))
                        .unwrap_or_default();
                    (exchange, rk, None)
                }
            }
        }
    };

    let (properties, body) = msg
        .to_broker_parts()
        .map_err(|e| Amqp10Error::new(error_condition::DECODE_ERROR, e.to_string()))?;

    let req = PublishRequest {
        exchange,
        routing_key,
        mandatory: false,
        immediate: false,
        properties,
        body,
    };

    let outcome = conn
        .broker
        .basic_publish_detailed(conn.conn_id, publish_broker_ch, req)
        .await
        .map_err(|e| Amqp10Error::from_rmq_error(&e))?;
    if outcome.rejected_by_overflow {
        return Err(Amqp10Error::new(
            error_condition::RESOURCE_LIMIT_EXCEEDED,
            "message rejected by queue overflow policy",
        ));
    }
    if let Some(qname) = queue_target
        && !outcome.routed
    {
        return Err(Amqp10Error::new(
            error_condition::NOT_FOUND,
            format!("queue '{qname}' not found in vhost '{}'", conn.vhost),
        ));
    }
    Ok(outcome.routed)
}

async fn handle_broker_event<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    broker_ch_id: u16,
    broker_ch_gen: u64,
    ev: ChannelEvent,
    writer: &mut W,
) -> Result<()> {
    let Some(&(expected_gen, remote_channel, local_handle)) =
        conn.broker_channel_to_link.get(&broker_ch_id)
    else {
        return Ok(());
    };
    if expected_gen != broker_ch_gen {
        return Ok(());
    }

    match ev {
        ChannelEvent::Deliver(msg) => {
            let _ = deliver_to_outgoing_link(conn, remote_channel, local_handle, msg, false, writer)
                .await?;
        }
        ChannelEvent::ConsumerCancelled { .. } => {
            let local_ch = conn.sessions.get_mut(&remote_channel).and_then(|s| {
                let removed = s.links.remove(&local_handle)?;
                if let LinkState::Outgoing(out) = removed {
                    s.links_by_remote_handle.remove(&out.remote_handle);
                    s.outgoing_deliveries
                        .retain(|_, d| d.link_handle != local_handle);
                }
                Some(s.local_channel)
            });
            conn.release_broker_channel(broker_ch_id);
            if let Some(lch) = local_ch {
                send_performative(
                    writer,
                    lch,
                    &Performative::Detach(Detach {
                        handle: local_handle,
                        closed: true,
                        error: Some(Amqp10Error::new(
                            error_condition::RESOURCE_DELETED,
                            "queue deleted or consumer cancelled",
                        )),
                    }),
                )
                .await?;
            }
        }
        ChannelEvent::Return(_)
        | ChannelEvent::ConfirmAck { .. }
        | ChannelEvent::ConfirmNack { .. } => {}
    }
    Ok(())
}

/// Deliver a broker message onto an AMQP 1.0 outgoing link.
/// Returns `Ok(true)` if all frames of the message were transmitted, or `Ok(false)` if paused
/// waiting on link credit or session incoming window replenishment.
async fn deliver_to_outgoing_link<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    local_handle: u32,
    msg: DeliveredMessage,
    from_buffer: bool,
    writer: &mut W,
) -> Result<bool> {
    let preview = {
        let Some(session) = conn.sessions.get(&remote_channel) else {
            return Ok(false);
        };
        let Some(LinkState::Outgoing(out_link)) = session.links.get(&local_handle) else {
            return Ok(false);
        };
        (
            session.local_channel,
            session.next_delivery_id,
            out_link.pre_settled,
            out_link.credit,
            out_link.pending_delivery.is_some(),
            !out_link.buffered.is_empty(),
            session.remote_incoming_window,
        )
    };
    let (
        local_channel,
        delivery_id,
        pre_settled,
        credit,
        has_pending_frames,
        has_buffered,
        remote_in_window,
    ) = preview;

    let frames_opt =
        if !has_pending_frames && credit > 0 && remote_in_window > 0 && (from_buffer || !has_buffered)
        {
            let amqp_msg = Amqp10Message::from_delivered(&msg);
            let encoded_msg = amqp_msg.encode()?;
            let delivery_tag = Bytes::copy_from_slice(&msg.delivery_tag.to_be_bytes());
            let max_frame = conn.peer_max_frame_size as usize;
            Some(build_transfer_frames(
                local_channel,
                local_handle,
                delivery_id,
                delivery_tag,
                pre_settled,
                &encoded_msg,
                max_frame,
            )?)
        } else {
            None
        };

    {
        let Some(session) = conn.sessions.get_mut(&remote_channel) else {
            return Ok(false);
        };
        let Some(LinkState::Outgoing(out_link)) = session.links.get_mut(&local_handle) else {
            return Ok(false);
        };

        let Some(frames) = frames_opt else {
            out_link.unacked_count += 1;
            if from_buffer {
                out_link.buffered.push_front(msg);
            } else {
                out_link.buffered.push_back(msg);
            }
            let bch = out_link.broker_ch_id;
            let _ = conn.broker.set_channel_flow(conn.conn_id, bch, false);
            return Ok(false);
        };

        out_link.credit -= 1;
        out_link.delivery_count = out_link.delivery_count.wrapping_add(1);
        session.next_delivery_id = session.next_delivery_id.wrapping_add(1);
        if !pre_settled {
            out_link.unacked_count += 1;
        }
        out_link.pending_delivery = Some(PendingOutgoingDelivery {
            delivery_id,
            broker_ch_id: out_link.broker_ch_id,
            broker_delivery_tag: msg.delivery_tag,
            pre_settled,
            remaining_frames: VecDeque::from(frames),
        });
    }

    flush_pending_outgoing_frames(conn, remote_channel, local_handle, writer).await
}

#[allow(clippy::too_many_arguments)]
fn build_transfer_frames(
    channel: u16,
    local_handle: u32,
    delivery_id: u32,
    delivery_tag: Bytes,
    settled: bool,
    payload: &Bytes,
    max_frame_size: usize,
) -> Result<Vec<Bytes>> {
    let single_perf = Performative::Transfer(Transfer {
        handle: local_handle,
        delivery_id: Some(delivery_id),
        delivery_tag: Some(delivery_tag.clone()),
        message_format: Some(0),
        settled: Some(settled),
        more: false,
        ..Default::default()
    })
    .encode()?;

    if MIN_FRAME_HEADER_LEN + single_perf.len() + payload.len() <= max_frame_size {
        let mut body = BytesMut::with_capacity(single_perf.len() + payload.len());
        body.extend_from_slice(&single_perf);
        body.extend_from_slice(payload);
        let frame = Amqp10Frame {
            frame_type: FRAME_TYPE_AMQP,
            channel,
            body: body.freeze(),
        };
        return Ok(vec![frame.to_bytes()?]);
    }

    // Fragment payload across multiple Transfer frames respecting negotiated max_frame_size.
    let mut offset = 0usize;
    let mut frames = Vec::new();

    while offset < payload.len() {
        let is_first = offset == 0;
        let probe_perf = if is_first {
            Performative::Transfer(Transfer {
                handle: local_handle,
                delivery_id: Some(delivery_id),
                delivery_tag: Some(delivery_tag.clone()),
                message_format: Some(0),
                settled: Some(settled),
                more: true,
                ..Default::default()
            })
            .encode()?
        } else {
            Performative::Transfer(Transfer {
                handle: local_handle,
                more: true,
                ..Default::default()
            })
            .encode()?
        };

        let overhead = MIN_FRAME_HEADER_LEN + probe_perf.len();
        let max_chunk = max_frame_size.saturating_sub(overhead).max(1);
        let end = (offset + max_chunk).min(payload.len());
        let has_more = end < payload.len();

        let perf_bytes = if has_more {
            probe_perf
        } else if is_first {
            single_perf.clone()
        } else {
            Performative::Transfer(Transfer {
                handle: local_handle,
                more: false,
                ..Default::default()
            })
            .encode()?
        };

        let chunk = &payload[offset..end];
        let mut body = BytesMut::with_capacity(perf_bytes.len() + chunk.len());
        body.extend_from_slice(&perf_bytes);
        body.extend_from_slice(chunk);
        let frame = Amqp10Frame {
            frame_type: FRAME_TYPE_AMQP,
            channel,
            body: body.freeze(),
        };
        frames.push(frame.to_bytes()?);

        offset = end;
    }

    Ok(frames)
}

async fn handle_disposition<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    disp: Disposition,
    writer: &mut W,
) -> Result<()> {
    // Only receiver-role dispositions settle our server->client deliveries.
    if !disp.role {
        return Ok(());
    }

    // Non-terminal Received state or state-less non-settling disposition does not settle yet.
    if matches!(disp.state, Some(DeliveryState::Received { .. }))
        || (disp.state.is_none() && !disp.settled)
    {
        return Ok(());
    }

    let first = disp.first;
    let last = disp.last.unwrap_or(first);
    // Support RFC 1982 wrap-around while rejecting reversed ranges.
    if (last.wrapping_sub(first) as i32) < 0 {
        return Ok(());
    }

    let (local_channel, matching_ids) = {
        let Some(session) = conn.sessions.get(&remote_channel) else {
            return Ok(());
        };
        let ids: Vec<u32> = if first <= last {
            session
                .outgoing_deliveries
                .range(first..=last)
                .map(|(&id, _)| id)
                .collect()
        } else {
            session
                .outgoing_deliveries
                .range(first..=u32::MAX)
                .chain(session.outgoing_deliveries.range(0..=last))
                .map(|(&id, _)| id)
                .collect()
        };
        (session.local_channel, ids)
    };

    for delivery_id in matching_ids {
        let (delivery, flow_sync) = {
            let Some(session) = conn.sessions.get_mut(&remote_channel) else {
                break;
            };
            let Some(del) = session.outgoing_deliveries.remove(&delivery_id) else {
                continue;
            };
            let remote_incoming_window = session.remote_incoming_window;
            let sync =
                if let Some(LinkState::Outgoing(out_link)) = session.links.get_mut(&del.link_handle)
                {
                    out_link.unacked_count = out_link.unacked_count.saturating_sub(1);
                    let allow_flow = out_link.pending_delivery.is_none()
                        && out_link.buffered.is_empty()
                        && remote_incoming_window > 0;
                    Some((
                        out_link.broker_ch_id,
                        out_link.credit,
                        out_link.unacked_count,
                        allow_flow,
                    ))
                } else {
                    None
                };
            (del, sync)
        };
        if let Some((bch, credit, unacked_count, allow_flow)) = flow_sync {
            // CRITICAL: update broker flow/prefetch BEFORE ack/nack/reject so broker
            // respects remaining AMQP 1.0 link credit and never creeps prefetch while
            // session incoming_window == 0 or an outgoing backlog is queued.
            if allow_flow {
                sync_broker_flow_params(&conn.broker, conn.conn_id, bch, credit, unacked_count);
            } else {
                let _ = conn.broker.set_channel_flow(conn.conn_id, bch, false);
            }
        }

        let broker_res = match &disp.state {
            Some(DeliveryState::Accepted) => conn.broker.basic_ack(
                conn.conn_id,
                delivery.broker_ch_id,
                delivery.broker_delivery_tag,
                false,
            ),
            Some(DeliveryState::Rejected { .. }) => {
                conn.broker
                    .basic_reject(
                        conn.conn_id,
                        delivery.broker_ch_id,
                        delivery.broker_delivery_tag,
                        false,
                    )
                    .await
            }
            Some(DeliveryState::Released) => {
                conn.broker
                    .basic_nack(
                        conn.conn_id,
                        delivery.broker_ch_id,
                        delivery.broker_delivery_tag,
                        false,
                        true,
                    )
                    .await
            }
            Some(DeliveryState::Modified {
                undeliverable_here, ..
            }) => {
                let requeue = !undeliverable_here.unwrap_or(false);
                conn.broker
                    .basic_nack(
                        conn.conn_id,
                        delivery.broker_ch_id,
                        delivery.broker_delivery_tag,
                        false,
                        requeue,
                    )
                    .await
            }
            Some(DeliveryState::Received { .. }) => Ok(()),
            None => {
                if disp.settled {
                    conn.broker
                        .basic_nack(
                            conn.conn_id,
                            delivery.broker_ch_id,
                            delivery.broker_delivery_tag,
                            false,
                            true,
                        )
                        .await
                } else {
                    Ok(())
                }
            }
        };

        if let Err(e) = broker_res {
            debug!(
                conn_id = conn.conn_id,
                delivery_id,
                error = %e,
                "AMQP 1.0 disposition settlement failed in broker"
            );
        }

        // Complete two-phase settlement if receiver sent terminal state with settled=false.
        if !disp.settled && disp.state.is_some() {
            let reply = Disposition {
                role: false,
                first: delivery_id,
                last: None,
                settled: true,
                state: disp.state.clone(),
                batchable: false,
            };
            send_performative(writer, local_channel, &Performative::Disposition(reply)).await?;
        }
    }

    Ok(())
}

async fn handle_detach<W: AsyncWrite + Unpin>(
    conn: &mut ConnectionState,
    remote_channel: u16,
    detach: Detach,
    writer: &mut W,
) -> Result<()> {
    let detached = {
        let Some(session) = conn.sessions.get_mut(&remote_channel) else {
            return Ok(());
        };
        let Some(local_handle) = session.links_by_remote_handle.remove(&detach.handle) else {
            return Ok(());
        };
        let link = session.links.remove(&local_handle);
        if let Some(removed) = session.in_progress_transfers.remove(&detach.handle) {
            session.pending_transfer_bytes = session
                .pending_transfer_bytes
                .saturating_sub(removed.payload.len());
        }
        session
            .outgoing_deliveries
            .retain(|_, d| d.link_handle != local_handle);
        Some((session.local_channel, local_handle, link))
    };

    if let Some((local_channel, local_handle, link)) = detached {
        match link {
            Some(LinkState::Outgoing(out_link)) => {
                let _ = conn.broker.basic_cancel(
                    conn.conn_id,
                    out_link.broker_ch_id,
                    &out_link.consumer_tag,
                );
                conn.release_broker_channel(out_link.broker_ch_id);
                // Link state is discarded on detach (resume is unsupported), so always clean up
                // the link's dynamic queue to prevent leaked broker queues on closed=false.
                conn.cleanup_dynamic_queue(&out_link.dynamic_queue);
            }
            Some(LinkState::Incoming(in_link)) => {
                conn.cleanup_dynamic_queue(&in_link.dynamic_queue);
            }
            None => {}
        }
        send_performative(
            writer,
            local_channel,
            &Performative::Detach(Detach {
                handle: local_handle,
                closed: detach.closed,
                error: None,
            }),
        )
        .await?;
    }

    Ok(())
}
