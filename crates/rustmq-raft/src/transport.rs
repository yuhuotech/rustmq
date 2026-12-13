use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use parking_lot::Mutex;
use rustmq_common::{Result, RustMqError};
use rustmq_config::PeerConfig;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant as TokioInstant;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{debug, trace, warn};

use crate::types::{MAX_WIRE_FRAME_SIZE, WireRequest, WireResponse};

const FRAME_HEADER_LEN: usize = 4;
const REQ_ID_LEN: usize = 8;
const OUTBOUND_QUEUE_CAP: usize = 1024;
const SERVER_REPLY_QUEUE_CAP: usize = 1024;
const MAX_INBOUND_CONNECTIONS: usize = 1024;
const MAX_INFLIGHT_RPCS_PER_CONN: usize = 256;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Optional pure-Rust TLS / mTLS configuration for internal Multi-Raft TCP transport.
#[derive(Clone)]
pub struct RaftTlsConfig {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
    pub server_name: ServerName<'static>,
}

pub type DispatchFuture = Pin<Box<dyn Future<Output = WireResponse> + Send>>;

/// Dispatches decoded inbound RPCs to Raft groups or cross-node forward handlers.
pub trait RpcDispatcher: Send + Sync + 'static {
    fn dispatch(self: Arc<Self>, req: WireRequest) -> DispatchFuture;
}

/// Persistent, request-ID multiplexed TCP connection to a single peer.
struct MultiplexedConn {
    peer_id: u64,
    next_req_id: AtomicU64,
    closed: Arc<AtomicBool>,
    write_tx: mpsc::Sender<Bytes>,
    pending: Arc<DashMap<u64, oneshot::Sender<Result<Bytes>>>>,
    shutdown_tx: watch::Sender<bool>,
}

impl MultiplexedConn {
    async fn connect(
        peer_id: u64,
        addr: SocketAddr,
        connect_timeout: Duration,
        tls: Option<&RaftTlsConfig>,
    ) -> Result<Arc<Self>> {
        let stream = tokio::time::timeout(connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| {
                RustMqError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("connect timeout to peer {peer_id} ({addr})"),
                ))
            })?
            .map_err(RustMqError::Io)?;

        let _ = stream.set_nodelay(true);

        match tls {
            None => {
                // Zero-overhead plain TCP path.
                let (reader, writer) = stream.into_split();
                Ok(Self::spawn_io_tasks(peer_id, reader, writer))
            }
            Some(tls_cfg) => {
                let tls_stream = tokio::time::timeout(
                    connect_timeout.max(Duration::from_millis(500)),
                    tls_cfg
                        .connector
                        .connect(tls_cfg.server_name.clone(), stream),
                )
                .await
                .map_err(|_| {
                    RustMqError::Io(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("TLS handshake timeout to peer {peer_id} ({addr})"),
                    ))
                })?
                .map_err(RustMqError::Io)?;

                let (reader, writer) = tokio::io::split(tls_stream);
                Ok(Self::spawn_io_tasks(peer_id, reader, writer))
            }
        }
    }

    fn spawn_io_tasks<R, W>(peer_id: u64, mut reader: R, mut writer: W) -> Arc<Self>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (write_tx, mut write_rx) = mpsc::channel::<Bytes>(OUTBOUND_QUEUE_CAP);
        let (shutdown_tx, mut shutdown_rx_w) = watch::channel(false);
        let mut shutdown_rx_r = shutdown_tx.subscribe();

        let pending: Arc<DashMap<u64, oneshot::Sender<Result<Bytes>>>> = Arc::new(DashMap::new());
        let closed = Arc::new(AtomicBool::new(false));

        // Writer task
        let closed_w = Arc::clone(&closed);
        let pending_w = Arc::clone(&pending);
        let shutdown_tx_w = shutdown_tx.clone();
        tokio::spawn(async move {
            let mut close_reason = format!("peer {peer_id} connection closed");
            'write_loop: loop {
                if *shutdown_rx_w.borrow() {
                    break;
                }
                let first = tokio::select! {
                    biased;
                    _ = shutdown_rx_w.changed() => break,
                    msg = write_rx.recv() => match msg {
                        Some(m) => m,
                        None => break,
                    }
                };
                if let Err(e) = writer.write_all(&first).await {
                    debug!(peer_id, error = %e, "outbound TCP write failed");
                    close_reason = format!("peer {peer_id} write error: {e}");
                    break;
                }
                // Coalesce immediately available frames before flushing.
                while let Ok(next) = write_rx.try_recv() {
                    if let Err(e) = writer.write_all(&next).await {
                        debug!(peer_id, error = %e, "outbound TCP batched write failed");
                        close_reason = format!("peer {peer_id} write error: {e}");
                        break 'write_loop;
                    }
                }
                if let Err(e) = writer.flush().await {
                    debug!(peer_id, error = %e, "outbound TCP flush failed");
                    close_reason = format!("peer {peer_id} flush error: {e}");
                    break;
                }
            }
            closed_w.store(true, Ordering::Release);
            let _ = shutdown_tx_w.send(true);
            fail_all_pending(&pending_w, &close_reason);
        });

        // Reader task
        let closed_r = Arc::clone(&closed);
        let pending_r = Arc::clone(&pending);
        let shutdown_tx_r = shutdown_tx.clone();
        tokio::spawn(async move {
            loop {
                if *shutdown_rx_r.borrow() {
                    break;
                }
                let frame_res = tokio::select! {
                    biased;
                    _ = shutdown_rx_r.changed() => break,
                    res = read_frame(&mut reader) => res,
                };
                match frame_res {
                    Ok((req_id, payload)) => {
                        if let Some((_, tx)) = pending_r.remove(&req_id) {
                            let _ = tx.send(Ok(payload));
                        }
                    }
                    Err(e) => {
                        trace!(peer_id, error = %e, "outbound TCP reader stopped");
                        break;
                    }
                }
            }
            closed_r.store(true, Ordering::Release);
            let _ = shutdown_tx_r.send(true);
            fail_all_pending(&pending_r, &format!("peer {peer_id} disconnected"));
        });

        Arc::new(Self {
            peer_id,
            next_req_id: AtomicU64::new(1),
            closed,
            write_tx,
            pending,
            shutdown_tx,
        })
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        fail_all_pending(
            &self.pending,
            &format!("peer {} connection shut down", self.peer_id),
        );
    }

    async fn call(&self, payload: Bytes, timeout: Duration) -> Result<Bytes> {
        if self.is_closed() {
            return Err(RustMqError::Io(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("connection to peer {} is closed", self.peer_id),
            )));
        }

        let deadline = TokioInstant::now() + timeout;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let frame = encode_frame(req_id, &payload)?;
        let (tx, rx) = oneshot::channel();
        self.pending.insert(req_id, tx);

        struct PendingGuard<'a> {
            pending: &'a DashMap<u64, oneshot::Sender<Result<Bytes>>>,
            req_id: u64,
            active: bool,
        }
        impl Drop for PendingGuard<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.pending.remove(&self.req_id);
                }
            }
        }
        let mut guard = PendingGuard {
            pending: &self.pending,
            req_id,
            active: true,
        };

        match tokio::time::timeout_at(deadline, self.write_tx.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                return Err(RustMqError::Io(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    format!("outbound writer closed for peer {}", self.peer_id),
                )));
            }
            Err(_) => {
                return Err(RustMqError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("outbound send timeout to peer {}", self.peer_id),
                )));
            }
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(res)) => {
                guard.active = false;
                res
            }
            Ok(Err(_)) => Err(RustMqError::Io(io::Error::new(
                io::ErrorKind::ConnectionReset,
                format!("peer {} dropped RPC response", self.peer_id),
            ))),
            Err(_) => Err(RustMqError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("RPC timeout to peer {}", self.peer_id),
            ))),
        }
    }
}

struct PeerClient {
    peer_id: u64,
    addr: SocketAddr,
    tls: Option<Arc<RaftTlsConfig>>,
    /// Tracks the *currently active* connection's `closed` flag so an exiting superseded
    /// connection can never flip `is_connected()` for its replacement.
    active_closed: Mutex<Option<Arc<AtomicBool>>>,
    conn: AsyncMutex<Option<Arc<MultiplexedConn>>>,
}

impl PeerClient {
    fn new(peer_id: u64, addr: SocketAddr, tls: Option<Arc<RaftTlsConfig>>) -> Self {
        Self {
            peer_id,
            addr,
            tls,
            active_closed: Mutex::new(None),
            conn: AsyncMutex::new(None),
        }
    }

    fn is_connected(&self) -> bool {
        self.active_closed
            .lock()
            .as_ref()
            .is_some_and(|closed| !closed.load(Ordering::Acquire))
    }

    async fn get_or_connect(&self, connect_timeout: Duration) -> Result<(Arc<MultiplexedConn>, bool)> {
        let mut guard = self.conn.lock().await;
        if let Some(existing) = guard.as_ref()
            && !existing.is_closed()
        {
            return Ok((Arc::clone(existing), true));
        }

        let new_conn =
            MultiplexedConn::connect(self.peer_id, self.addr, connect_timeout, self.tls.as_deref())
                .await?;
        *self.active_closed.lock() = Some(Arc::clone(&new_conn.closed));
        *guard = Some(Arc::clone(&new_conn));
        Ok((new_conn, false))
    }

    async fn invalidate(&self, failed: &Arc<MultiplexedConn>) {
        let mut guard = self.conn.lock().await;
        if let Some(curr) = guard.as_ref()
            && Arc::ptr_eq(curr, failed)
        {
            curr.close();
            *self.active_closed.lock() = None;
            *guard = None;
        }
    }

    async fn close(&self) {
        let mut guard = self.conn.lock().await;
        if let Some(curr) = guard.take() {
            curr.close();
        }
        *self.active_closed.lock() = None;
    }

    async fn send_rpc(&self, req: &WireRequest, timeout: Duration) -> Result<WireResponse> {
        let encoded = req.encode();
        let connect_timeout = timeout.min(Duration::from_millis(500));

        let (conn, reused) = self.get_or_connect(connect_timeout).await?;
        match conn.call(encoded.clone(), timeout).await {
            Ok(resp_bytes) => WireResponse::decode(resp_bytes),
            Err(first_err) => {
                let is_timeout = matches!(
                    &first_err,
                    RustMqError::Io(io_err) if io_err.kind() == io::ErrorKind::TimedOut
                );
                let is_transport_broken = conn.is_closed()
                    || matches!(
                        &first_err,
                        RustMqError::Io(io_err)
                            if matches!(
                                io_err.kind(),
                                io::ErrorKind::BrokenPipe
                                    | io::ErrorKind::ConnectionReset
                                    | io::ErrorKind::UnexpectedEof
                            )
                    );
                if is_timeout || !is_transport_broken {
                    return Err(first_err);
                }
                // Connection is actually closed/broken: invalidate pooled slot.
                self.invalidate(&conn).await;
                if !reused {
                    return Err(first_err);
                }
                // Stale pooled connection broke: reconnect once.
                let (fresh_conn, _) = self.get_or_connect(connect_timeout).await?;
                let resp_bytes = fresh_conn.call(encoded, timeout).await?;
                WireResponse::decode(resp_bytes)
            }
        }
    }
}

/// Multiplexed internal TCP/TLS transport shared by all Multi-Raft groups and the InternalForwarder.
pub struct RaftTransport {
    local_node_id: u64,
    local_addr: SocketAddr,
    peers: DashMap<u64, Arc<PeerClient>>,
    tls: Option<Arc<RaftTlsConfig>>,
    shutdown_tx: watch::Sender<bool>,
    accept_handle: Mutex<Option<JoinHandle<()>>>,
    closed: AtomicBool,
}

impl RaftTransport {
    /// Binds the TCP listener and prepares pooled peer clients without accepting connections yet.
    /// Call `start_server` once all Raft groups are registered with the dispatcher.
    pub async fn bind(
        local_node_id: u64,
        listen_addr: SocketAddr,
        peer_configs: &[PeerConfig],
    ) -> Result<(Arc<Self>, TcpListener)> {
        Self::bind_with_tls(local_node_id, listen_addr, peer_configs, None).await
    }

    /// Binds the TCP listener with optional pure-Rust TLS / mTLS transport encryption.
    pub async fn bind_with_tls(
        local_node_id: u64,
        listen_addr: SocketAddr,
        peer_configs: &[PeerConfig],
        tls: Option<RaftTlsConfig>,
    ) -> Result<(Arc<Self>, TcpListener)> {
        let listener = TcpListener::bind(listen_addr).await?;
        let local_addr = listener.local_addr()?;
        let tls_arc = tls.map(Arc::new);

        let peers = DashMap::new();
        for p in peer_configs {
            if p.id != local_node_id {
                peers.insert(
                    p.id,
                    Arc::new(PeerClient::new(p.id, p.addr, tls_arc.clone())),
                );
            }
        }

        let (shutdown_tx, _) = watch::channel(false);
        let transport = Arc::new(Self {
            local_node_id,
            local_addr,
            peers,
            tls: tls_arc,
            shutdown_tx,
            accept_handle: Mutex::new(None),
            closed: AtomicBool::new(false),
        });

        Ok((transport, listener))
    }

    pub fn start_server(
        self: &Arc<Self>,
        listener: TcpListener,
        dispatcher: Arc<dyn RpcDispatcher>,
    ) {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let node_id = self.local_node_id;
        let shutdown_tx_for_conns = self.shutdown_tx.clone();
        let tls_acceptor = self.tls.as_ref().map(|t| t.acceptor.clone());

        let handle = tokio::spawn(async move {
            let conn_limiter = Arc::new(Semaphore::new(MAX_INBOUND_CONNECTIONS));
            let mut conn_handles: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                while conn_handles.try_join_next().is_some() {}
                let accepted = tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    res = listener.accept() => res,
                };
                match accepted {
                    Ok((stream, remote_addr)) => {
                        let Ok(conn_permit) = Arc::clone(&conn_limiter).try_acquire_owned() else {
                            warn!(
                                node_id,
                                %remote_addr,
                                max_connections = MAX_INBOUND_CONNECTIONS,
                                "rejecting inbound Raft connection: connection cap reached"
                            );
                            drop(stream);
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let disp = Arc::clone(&dispatcher);
                        let mut conn_shutdown = shutdown_tx_for_conns.subscribe();
                        let acceptor_opt = tls_acceptor.clone();
                        conn_handles.spawn(async move {
                            let _permit = conn_permit;
                            match acceptor_opt {
                                None => {
                                    let (reader, writer) = stream.into_split();
                                    serve_connection(
                                        reader,
                                        writer,
                                        remote_addr,
                                        disp,
                                        conn_shutdown,
                                    )
                                    .await;
                                }
                                Some(acceptor) => {
                                    if *conn_shutdown.borrow() {
                                        return;
                                    }
                                    let handshake = tokio::select! {
                                        biased;
                                        _ = conn_shutdown.changed() => return,
                                        res = tokio::time::timeout(
                                            TLS_HANDSHAKE_TIMEOUT,
                                            acceptor.accept(stream),
                                        ) => res,
                                    };
                                    match handshake {
                                        Ok(Ok(tls_stream)) => {
                                            let (reader, writer) = tokio::io::split(tls_stream);
                                            serve_connection(
                                                reader,
                                                writer,
                                                remote_addr,
                                                disp,
                                                conn_shutdown,
                                            )
                                            .await;
                                        }
                                        Ok(Err(e)) => {
                                            warn!(
                                                node_id,
                                                %remote_addr,
                                                error = %e,
                                                "inbound Raft TLS handshake failed"
                                            );
                                        }
                                        Err(_) => {
                                            warn!(
                                                node_id,
                                                %remote_addr,
                                                "inbound Raft TLS handshake timed out"
                                            );
                                        }
                                    }
                                }
                            }
                        });
                    }
                    Err(e) => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        warn!(node_id, error = %e, "internal TCP accept error");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
            // Drop listener before draining active connection tasks with a bounded aggregate
            // deadline, aborting any stalled handlers so shutdown never leaks tasks or blocks.
            drop(listener);
            let drain = async { while conn_handles.join_next().await.is_some() {} };
            if tokio::time::timeout(Duration::from_millis(500), drain)
                .await
                .is_err()
            {
                conn_handles.abort_all();
                while conn_handles.join_next().await.is_some() {}
            }
        });

        *self.accept_handle.lock() = Some(handle);
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn tls_enabled(&self) -> bool {
        self.tls.is_some()
    }

    /// Dynamically registers a newly joined peer (or updates its address, closing any stale pool).
    pub async fn add_or_update_peer(&self, peer_id: u64, addr: SocketAddr) {
        if peer_id == self.local_node_id || self.closed.load(Ordering::Acquire) {
            return;
        }
        if let Some(existing) = self.peers.get(&peer_id)
            && existing.addr == addr
        {
            return;
        }
        let client = Arc::new(PeerClient::new(peer_id, addr, self.tls.clone()));
        let replaced = self.peers.insert(peer_id, client);
        if let Some(old) = replaced {
            old.close().await;
        }
    }

    /// Dynamically removes a peer from the transport pool and closes its outbound connection cleanly.
    pub async fn remove_peer(&self, peer_id: u64) {
        if let Some((_, old)) = self.peers.remove(&peer_id) {
            old.close().await;
        }
    }

    pub fn is_peer_connected(&self, peer_id: u64) -> bool {
        if peer_id == self.local_node_id {
            return true;
        }
        self.peers
            .get(&peer_id)
            .map(|c| c.is_connected())
            .unwrap_or(false)
    }

    pub fn has_peer(&self, peer_id: u64) -> bool {
        self.peers.contains_key(&peer_id)
    }

    pub async fn send_rpc(
        &self,
        peer_id: u64,
        req: WireRequest,
        timeout: Duration,
    ) -> Result<WireResponse> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("Raft transport is shut down".into()));
        }
        let client = self
            .peers
            .get(&peer_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| RustMqError::Config(format!("unknown cluster peer id: {peer_id}")))?;
        client.send_rpc(&req, timeout).await
    }

    pub async fn shutdown(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let _ = self.shutdown_tx.send(true);

        let handle = self.accept_handle.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }

        let clients: Vec<Arc<PeerClient>> = self
            .peers
            .iter()
            .map(|entry| Arc::clone(entry.value()))
            .collect();
        self.peers.clear();
        for client in clients {
            client.close().await;
        }
    }
}

async fn serve_connection<R, W>(
    mut reader: R,
    mut writer: W,
    remote_addr: SocketAddr,
    dispatcher: Arc<dyn RpcDispatcher>,
    mut shutdown_rx: watch::Receiver<bool>,
) where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (reply_tx, mut reply_rx) = mpsc::channel::<Bytes>(SERVER_REPLY_QUEUE_CAP);
    let mut writer_shutdown = shutdown_rx.clone();

    let writer_handle = tokio::spawn(async move {
        loop {
            if *writer_shutdown.borrow() {
                break;
            }
            let frame = tokio::select! {
                biased;
                _ = writer_shutdown.changed() => break,
                msg = reply_rx.recv() => match msg {
                    Some(f) => f,
                    None => break,
                }
            };
            if writer.write_all(&frame).await.is_err() {
                break;
            }
            while let Ok(next) = reply_rx.try_recv() {
                if writer.write_all(&next).await.is_err() {
                    return;
                }
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
    });

    let inflight_limiter = Arc::new(Semaphore::new(MAX_INFLIGHT_RPCS_PER_CONN));

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let frame_res = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = read_frame(&mut reader) => res,
        };
        let (req_id, body) = match frame_res {
            Ok(f) => f,
            Err(e) => {
                trace!(%remote_addr, error = %e, "inbound peer TCP connection ended");
                break;
            }
        };

        let permit = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            p = Arc::clone(&inflight_limiter).acquire_owned() => match p {
                Ok(p) => p,
                Err(_) => break,
            }
        };

        let disp = Arc::clone(&dispatcher);
        let reply_tx = reply_tx.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let resp = match WireRequest::decode(body) {
                Ok(req) => disp.dispatch(req).await,
                Err(e) => WireResponse::Error(e.to_string()),
            };
            let encoded = resp.encode();
            let frame = match encode_frame(req_id, &encoded) {
                Ok(frame) => Ok(frame),
                Err(e) => {
                    let err_encoded =
                        WireResponse::Error(format!("response frame too large: {e}")).encode();
                    encode_frame(req_id, &err_encoded)
                }
            };
            if let Ok(frame) = frame {
                let _ = reply_tx.send(frame).await;
            }
        });
    }

    drop(reply_tx);
    let _ = tokio::time::timeout(Duration::from_millis(200), writer_handle).await;
}

fn encode_frame(req_id: u64, payload: &[u8]) -> Result<Bytes> {
    if payload.len() > MAX_WIRE_FRAME_SIZE {
        return Err(RustMqError::RecordTooLarge {
            size: payload.len(),
            max_size: MAX_WIRE_FRAME_SIZE,
        });
    }
    let body_len = (REQ_ID_LEN + payload.len()) as u32;
    let mut buf = BytesMut::with_capacity(FRAME_HEADER_LEN + REQ_ID_LEN + payload.len());
    buf.put_u32(body_len);
    buf.put_u64(req_id);
    buf.put_slice(payload);
    Ok(buf.freeze())
}

async fn read_frame<R: tokio::io::AsyncRead + Unpin>(reader: &mut R) -> Result<(u64, Bytes)> {
    let mut len_buf = [0u8; FRAME_HEADER_LEN];
    reader.read_exact(&mut len_buf).await?;
    let body_len = u32::from_be_bytes(len_buf) as usize;
    if !(REQ_ID_LEN..=MAX_WIRE_FRAME_SIZE + REQ_ID_LEN).contains(&body_len) {
        return Err(RustMqError::Protocol(format!(
            "invalid TCP wire frame length: {body_len}"
        )));
    }

    let mut id_buf = [0u8; REQ_ID_LEN];
    reader.read_exact(&mut id_buf).await?;
    let req_id = u64::from_be_bytes(id_buf);

    let payload_len = body_len - REQ_ID_LEN;
    let mut payload = Vec::with_capacity(payload_len.min(64 * 1024));
    if payload_len > 0 {
        let mut limited = reader.take(payload_len as u64);
        let n = limited.read_to_end(&mut payload).await?;
        if n < payload_len {
            return Err(RustMqError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("truncated TCP wire frame payload: expected {payload_len}, got {n}"),
            )));
        }
    }
    Ok((req_id, Bytes::from(payload)))
}

fn fail_all_pending(
    pending: &DashMap<u64, oneshot::Sender<Result<Bytes>>>,
    reason: &str,
) {
    let keys: Vec<u64> = pending.iter().map(|entry| *entry.key()).collect();
    for k in keys {
        if let Some((_, tx)) = pending.remove(&k) {
            let _ = tx.send(Err(RustMqError::Io(io::Error::new(
                io::ErrorKind::ConnectionReset,
                reason.to_string(),
            ))));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::types::{TimeoutNowReq, TimeoutNowResp};

    struct DelayDispatcher {
        slow_calls: AtomicUsize,
        ok_calls: AtomicUsize,
    }

    impl RpcDispatcher for DelayDispatcher {
        fn dispatch(self: Arc<Self>, req: WireRequest) -> DispatchFuture {
            Box::pin(async move {
                match req {
                    WireRequest::TimeoutNow(t) => {
                        match t.group_id {
                            1 => {
                                self.slow_calls.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                            2 => {
                                self.ok_calls.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(Duration::from_millis(120)).await;
                            }
                            _ => {}
                        }
                        WireResponse::TimeoutNow(TimeoutNowResp {
                            term: t.term,
                            accepted: true,
                        })
                    }
                    _ => WireResponse::Error("unexpected".into()),
                }
            })
        }
    }

    #[tokio::test]
    async fn rpc_timeout_preserves_multiplexed_connection_and_concurrent_rpcs() {
        let disp = Arc::new(DelayDispatcher {
            slow_calls: AtomicUsize::new(0),
            ok_calls: AtomicUsize::new(0),
        });
        let (server, server_listener) =
            RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
                .await
                .unwrap();
        server.start_server(server_listener, Arc::clone(&disp) as Arc<dyn RpcDispatcher>);
        let server_addr = server.local_addr();

        let (client, client_listener) = RaftTransport::bind(
            1,
            "127.0.0.1:0".parse().unwrap(),
            &[PeerConfig {
                id: 2,
                addr: server_addr,
            }],
        )
        .await
        .unwrap();
        client.start_server(client_listener, Arc::clone(&disp) as Arc<dyn RpcDispatcher>);

        // Warm up the pooled connection so subsequent calls have `reused == true`.
        let warmup = client
            .send_rpc(
                2,
                WireRequest::TimeoutNow(TimeoutNowReq {
                    group_id: 3,
                    term: 1,
                    leader_id: 1,
                }),
                Duration::from_secs(1),
            )
            .await;
        assert!(warmup.is_ok());

        let slow_fut = client.send_rpc(
            2,
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 1,
                term: 1,
                leader_id: 1,
            }),
            Duration::from_millis(50),
        );
        let concurrent_ok_fut = client.send_rpc(
            2,
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 2,
                term: 1,
                leader_id: 1,
            }),
            Duration::from_secs(1),
        );

        let (slow_res, ok_res) = tokio::join!(slow_fut, concurrent_ok_fut);
        assert!(
            matches!(
                slow_res,
                Err(RustMqError::Io(ref e)) if e.kind() == io::ErrorKind::TimedOut
            ),
            "slow RPC should time out: {slow_res:?}"
        );
        assert!(
            ok_res.is_ok(),
            "concurrent RPC on same multiplexed connection must survive timeout of sibling RPC: {ok_res:?}"
        );
        assert_eq!(
            disp.slow_calls.load(Ordering::Relaxed),
            1,
            "timed-out RPC must not be silently re-sent"
        );
        assert_eq!(
            disp.ok_calls.load(Ordering::Relaxed),
            1,
            "sibling concurrent RPC must complete on the original connection without retry"
        );

        client.shutdown().await;
        server.shutdown().await;
    }

    struct OversizedRespDispatcher;
    impl RpcDispatcher for OversizedRespDispatcher {
        fn dispatch(self: Arc<Self>, _req: WireRequest) -> DispatchFuture {
            Box::pin(async {
                WireResponse::Error("x".repeat(MAX_WIRE_FRAME_SIZE + 64))
            })
        }
    }

    #[tokio::test]
    async fn transport_cleans_canceled_pending_isolates_connected_flag_and_returns_oversized_error() {
        // 1) Oversized server response must return an immediate Error frame instead of silent drop + timeout.
        let (server, server_listener) =
            RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
                .await
                .unwrap();
        server.start_server(server_listener, Arc::new(OversizedRespDispatcher));
        let server_addr = server.local_addr();

        let (client, client_listener) = RaftTransport::bind(
            1,
            "127.0.0.1:0".parse().unwrap(),
            &[PeerConfig {
                id: 2,
                addr: server_addr,
            }],
        )
        .await
        .unwrap();
        client.start_server(client_listener, Arc::new(OversizedRespDispatcher));

        let resp = client
            .send_rpc(
                2,
                WireRequest::TimeoutNow(TimeoutNowReq {
                    group_id: 1,
                    term: 1,
                    leader_id: 1,
                }),
                Duration::from_millis(400),
            )
            .await
            .expect("oversized response must yield WireResponse::Error, not timeout");
        assert!(matches!(resp, WireResponse::Error(msg) if msg.contains("too large")));

        // 2) Dropping a pending call future must immediately remove its entry from `conn.pending`.
        let peer_client = Arc::clone(client.peers.get(&2).unwrap().value());
        let (conn1, _) = peer_client
            .get_or_connect(Duration::from_secs(1))
            .await
            .unwrap();

        // Use a slow server to guarantee the future is still waiting when canceled.
        let disp = Arc::new(DelayDispatcher {
            slow_calls: AtomicUsize::new(0),
            ok_calls: AtomicUsize::new(0),
        });
        let (slow_srv, slow_listener) =
            RaftTransport::bind(3, "127.0.0.1:0".parse().unwrap(), &[])
                .await
                .unwrap();
        slow_srv.start_server(slow_listener, disp);
        client.add_or_update_peer(3, slow_srv.local_addr()).await;
        let slow_peer = Arc::clone(client.peers.get(&3).unwrap().value());
        let (slow_conn, _) = slow_peer
            .get_or_connect(Duration::from_secs(1))
            .await
            .unwrap();
        let req_bytes = WireRequest::TimeoutNow(TimeoutNowReq {
            group_id: 1,
            term: 1,
            leader_id: 1,
        })
        .encode();
        let _ = tokio::time::timeout(
            Duration::from_millis(20),
            slow_conn.call(req_bytes, Duration::from_secs(5)),
        )
        .await;
        assert_eq!(
            slow_conn.pending.len(),
            0,
            "dropping canceled RPC future must clean up pending map entry"
        );

        // 3) Old connection closing after a new connection is established must NOT flip is_connected() to false.
        {
            let mut guard = peer_client.conn.lock().await;
            *guard = None;
        }
        let (conn2, _) = peer_client
            .get_or_connect(Duration::from_secs(1))
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&conn1, &conn2));
        assert!(peer_client.is_connected());
        conn1.close();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            peer_client.is_connected(),
            "closing superseded old connection must not clear active connection's connected status"
        );

        client.shutdown().await;
        slow_srv.shutdown().await;
        server.shutdown().await;
    }

    struct FailingWriter {
        fail_write: bool,
        fail_flush: bool,
    }

    impl AsyncWrite for FailingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            if self.fail_write {
                std::task::Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "injected write error",
                )))
            } else {
                std::task::Poll::Ready(Ok(buf.len()))
            }
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            if self.fail_flush {
                std::task::Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "injected flush error",
                )))
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn multiplexed_conn_closed_write_flush_and_frame_codec_errors() {
        // 1) encode_frame oversized payload rejected
        let huge = vec![0u8; MAX_WIRE_FRAME_SIZE + 1];
        assert!(matches!(
            encode_frame(1, &huge),
            Err(RustMqError::RecordTooLarge { .. })
        ));

        // 2) read_frame rejects invalid lengths (< 8 and > MAX + 8), truncated payload, and accepts empty payload
        let mut short_len = io::Cursor::new(4u32.to_be_bytes().to_vec());
        assert!(read_frame(&mut short_len).await.is_err());

        let mut huge_len = io::Cursor::new(((MAX_WIRE_FRAME_SIZE + 9) as u32).to_be_bytes().to_vec());
        assert!(read_frame(&mut huge_len).await.is_err());

        let mut trunc = Vec::new();
        trunc.extend_from_slice(&16u32.to_be_bytes());
        trunc.extend_from_slice(&7u64.to_be_bytes());
        trunc.extend_from_slice(b"abc"); // claims 8 payload bytes, only 3 present
        let mut trunc_cur = io::Cursor::new(trunc);
        assert!(matches!(
            read_frame(&mut trunc_cur).await,
            Err(RustMqError::Io(ref e)) if e.kind() == io::ErrorKind::UnexpectedEof
        ));

        let mut empty_payload = Vec::new();
        empty_payload.extend_from_slice(&8u32.to_be_bytes());
        empty_payload.extend_from_slice(&99u64.to_be_bytes());
        let (id, data) = read_frame(&mut io::Cursor::new(empty_payload)).await.unwrap();
        assert_eq!(id, 99);
        assert!(data.is_empty());

        // 3) MultiplexedConn write error fails pending RPC and marks connection closed
        let (duplex_r, _duplex_w) = tokio::io::duplex(64);
        let conn_w = MultiplexedConn::spawn_io_tasks(
            10,
            duplex_r,
            FailingWriter {
                fail_write: true,
                fail_flush: false,
            },
        );
        let err = conn_w
            .call(Bytes::from_static(b"hello"), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(err, RustMqError::Io(_)));
        assert!(conn_w.is_closed());
        // Calling on an already-closed MultiplexedConn immediately returns BrokenPipe
        let closed_err = conn_w
            .call(Bytes::from_static(b"again"), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(
            closed_err,
            RustMqError::Io(ref e) if e.kind() == io::ErrorKind::BrokenPipe
        ));

        // 4) MultiplexedConn flush error fails pending RPC and marks connection closed
        let (duplex_r2, _duplex_w2) = tokio::io::duplex(64);
        let conn_f = MultiplexedConn::spawn_io_tasks(
            11,
            duplex_r2,
            FailingWriter {
                fail_write: false,
                fail_flush: true,
            },
        );
        let err_f = conn_f
            .call(Bytes::from_static(b"flush-fail"), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(err_f, RustMqError::Io(_)));
        assert!(conn_f.is_closed());
    }
}
