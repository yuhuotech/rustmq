use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rustmq_common::tls::{
    TlsClientOptions, TlsServerOptions, build_tls_acceptor, build_tls_connector,
    server_name_from_host,
};
use rustmq_common::{Result, RustMqError};
use rustmq_config::{ClusterMode, PeerConfig, RustMqConfig};
use rustmq_storage::RedbKvStore;
use tracing::{info, warn};

use crate::group::{
    ApplierRegistry, MembershipApplier, MembershipFuture, ProposeError, RaftGroupHandle,
    StateMachineApplier,
};
use crate::storage::{
    RaftGroupStorage, load_persisted_membership, load_persisted_membership_index, normalize_peers,
    persist_membership,
};
use crate::transport::{DispatchFuture, RaftTlsConfig, RaftTransport, RpcDispatcher};
use crate::types::{
    ClusterStatus, ConfigChangeEntry, ForwardProposeResp, ForwardRpcReq, ForwardRpcResp,
    METADATA_GROUP_ID, MembershipChange, PeerStatus, RaftGroupStatus, RaftRole, WireRequest,
    WireResponse,
};

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const FORWARD_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const FORWARD_PROPOSE_TIMEOUT: Duration = Duration::from_secs(5);
const LEADERSHIP_TRANSFER_TIMEOUT: Duration = Duration::from_millis(450);

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Cross-node request handler registered under a logical `kind` (e.g. `"rmq.publish"`, `"rocket.send"`).
pub trait ForwardHandler: Send + Sync {
    fn handle(&self, kind: &str, payload: Bytes) -> BoxFuture<'_, Result<Bytes>>;
}

/// Transparent cross-node RPC forwarder: executes locally when `target_node_id == local_node_id`,
/// or dispatches over the persistent multiplexed internal TCP transport to remote peers.
pub struct InternalForwarder {
    local_node_id: u64,
    mode: ClusterMode,
    handlers: DashMap<String, Arc<dyn ForwardHandler>>,
    transport: Option<Arc<RaftTransport>>,
}

impl InternalForwarder {
    fn new(
        local_node_id: u64,
        mode: ClusterMode,
        transport: Option<Arc<RaftTransport>>,
    ) -> Self {
        Self {
            local_node_id,
            mode,
            handlers: DashMap::new(),
            transport,
        }
    }

    pub fn register_handler(&self, kind: impl Into<String>, handler: Arc<dyn ForwardHandler>) {
        self.handlers.insert(kind.into(), handler);
    }

    pub async fn handle_local(&self, kind: &str, payload: Bytes) -> Result<Bytes> {
        let handler = self
            .handlers
            .get(kind)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| {
                RustMqError::Protocol(format!("no forward handler registered for kind '{kind}'"))
            })?;
        handler.handle(kind, payload).await
    }

    pub async fn forward_to_node(
        &self,
        target_node_id: u64,
        kind: &str,
        payload: Bytes,
    ) -> Result<Bytes> {
        if target_node_id == self.local_node_id {
            return self.handle_local(kind, payload).await;
        }

        if self.mode == ClusterMode::Standalone {
            return Err(RustMqError::Config(format!(
                "cannot forward RPC '{kind}' to remote node {target_node_id} in standalone mode"
            )));
        }

        let transport = self.transport.as_ref().ok_or_else(|| {
            RustMqError::Shutdown("internal cluster transport is not initialized".into())
        })?;

        let req = WireRequest::ForwardRpc(ForwardRpcReq {
            kind: kind.to_string(),
            payload,
        });

        let resp = transport
            .send_rpc(target_node_id, req, FORWARD_RPC_TIMEOUT)
            .await?;
        match resp {
            WireResponse::ForwardRpc(r) => {
                if r.ok {
                    Ok(r.payload)
                } else {
                    Err(RustMqError::Protocol(r.error))
                }
            }
            WireResponse::Error(msg) => Err(RustMqError::Protocol(msg)),
            other => Err(RustMqError::Protocol(format!(
                "unexpected response to ForwardRpc '{kind}': {other:?}"
            ))),
        }
    }
}

struct StandaloneGroupState {
    last_index: u64,
    commit_index: u64,
    applied_index: u64,
}

struct StandaloneGroup {
    group_id: u32,
    state: Mutex<StandaloneGroupState>,
}

impl StandaloneGroup {
    fn new(group_id: u32) -> Self {
        Self {
            group_id,
            state: Mutex::new(StandaloneGroupState {
                last_index: 0,
                commit_index: 0,
                applied_index: 0,
            }),
        }
    }

    fn status(&self, node_id: u64) -> RaftGroupStatus {
        let st = self.state.lock();
        RaftGroupStatus {
            group_id: self.group_id,
            role: RaftRole::Leader,
            term: 1,
            leader_id: Some(node_id),
            commit_index: st.commit_index,
            applied_index: st.applied_index,
            last_log_index: st.last_index,
            last_log_term: if st.last_index > 0 { 1 } else { 0 },
            snapshot_index: 0,
        }
    }
}

struct TransportRouter {
    local_node_id: u64,
    groups: DashMap<u32, Arc<RaftGroupHandle>>,
    forwarder: Arc<InternalForwarder>,
}

impl RpcDispatcher for TransportRouter {
    fn dispatch(self: Arc<Self>, req: WireRequest) -> DispatchFuture {
        Box::pin(async move {
            match req {
                WireRequest::RequestVote(r) => match self.groups.get(&r.group_id) {
                    Some(g) => {
                        let handle = Arc::clone(g.value());
                        WireResponse::RequestVote(handle.handle_request_vote(r).await)
                    }
                    None => WireResponse::Error(format!("unknown raft group {}", r.group_id)),
                },
                WireRequest::AppendEntries(r) => match self.groups.get(&r.group_id) {
                    Some(g) => {
                        let handle = Arc::clone(g.value());
                        WireResponse::AppendEntries(handle.handle_append_entries(r).await)
                    }
                    None => WireResponse::Error(format!("unknown raft group {}", r.group_id)),
                },
                WireRequest::InstallSnapshot(r) => match self.groups.get(&r.group_id) {
                    Some(g) => {
                        let handle = Arc::clone(g.value());
                        WireResponse::InstallSnapshot(handle.handle_install_snapshot(r).await)
                    }
                    None => WireResponse::Error(format!("unknown raft group {}", r.group_id)),
                },
                WireRequest::TimeoutNow(r) => match self.groups.get(&r.group_id) {
                    Some(g) => {
                        let handle = Arc::clone(g.value());
                        WireResponse::TimeoutNow(handle.handle_timeout_now(r).await)
                    }
                    None => WireResponse::Error(format!("unknown raft group {}", r.group_id)),
                },
                WireRequest::ForwardRpc(r) => {
                    match self.forwarder.handle_local(&r.kind, r.payload).await {
                        Ok(payload) => WireResponse::ForwardRpc(ForwardRpcResp {
                            ok: true,
                            payload,
                            error: String::new(),
                        }),
                        Err(e) => WireResponse::ForwardRpc(ForwardRpcResp {
                            ok: false,
                            payload: Bytes::new(),
                            error: e.to_string(),
                        }),
                    }
                }
                WireRequest::ForwardPropose(r) => match self.groups.get(&r.group_id) {
                    Some(g) => {
                        let handle = Arc::clone(g.value());
                        match handle.propose_detailed(r.payload).await {
                            Ok(index) => WireResponse::ForwardPropose(ForwardProposeResp {
                                ok: true,
                                index,
                                leader_id: Some(self.local_node_id),
                                error: String::new(),
                            }),
                            Err(ProposeError::NotLeader { leader_id, .. }) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id,
                                    error: format!("not leader for group {}", r.group_id),
                                })
                            }
                            Err(ProposeError::ConfigChangeInProgress) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id: Some(self.local_node_id),
                                    error: "config change in progress".into(),
                                })
                            }
                            Err(ProposeError::Other(e)) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id: handle.leader_id(),
                                    error: e.to_string(),
                                })
                            }
                        }
                    }
                    None => WireResponse::ForwardPropose(ForwardProposeResp {
                        ok: false,
                        index: 0,
                        leader_id: None,
                        error: format!("unknown raft group {}", r.group_id),
                    }),
                },
                WireRequest::ForwardConfigChange(change) => match self.groups.get(&METADATA_GROUP_ID) {
                    Some(g) => {
                        let handle = Arc::clone(g.value());
                        match handle.propose_config_change_detailed(change).await {
                            Ok(index) => WireResponse::ForwardPropose(ForwardProposeResp {
                                ok: true,
                                index,
                                leader_id: Some(self.local_node_id),
                                error: String::new(),
                            }),
                            Err(ProposeError::NotLeader { leader_id, .. }) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id,
                                    error: format!("not leader for group {METADATA_GROUP_ID}"),
                                })
                            }
                            Err(ProposeError::ConfigChangeInProgress) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id: Some(self.local_node_id),
                                    error: "config change in progress".into(),
                                })
                            }
                            Err(ProposeError::Other(RustMqError::Config(msg))) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id: handle.leader_id(),
                                    error: format!("config: {msg}"),
                                })
                            }
                            Err(ProposeError::Other(e)) => {
                                WireResponse::ForwardPropose(ForwardProposeResp {
                                    ok: false,
                                    index: 0,
                                    leader_id: handle.leader_id(),
                                    error: e.to_string(),
                                })
                            }
                        }
                    }
                    None => WireResponse::ForwardPropose(ForwardProposeResp {
                        ok: false,
                        index: 0,
                        leader_id: None,
                        error: format!("unknown raft group {METADATA_GROUP_ID}"),
                    }),
                },
            }
        })
    }
}

/// Applies committed `LogEntryKind::ConfigChange` mutations atomically across:
/// 1. Durable `RedbKvStore` (`KvNamespace::MetaCluster`, key `b"raft/membership"`)
/// 2. Live `ClusterNode` peer view
/// 3. Dynamic `RaftTransport` peer connection pools
/// 4. Every running Shard `RaftGroupHandle` (`1..=data_shard_count`).
struct ClusterMembershipManager {
    local_node_id: u64,
    peers: Arc<RwLock<Vec<PeerConfig>>>,
    meta_kv: Arc<RedbKvStore>,
    transport: Arc<RaftTransport>,
    shard_groups: HashMap<u32, Arc<RaftGroupHandle>>,
}

impl ClusterMembershipManager {
    async fn apply_peers_inner(&self, index: u64, peers: &[PeerConfig], reason: &str) -> Result<()> {
        let old_peers = self.peers.read().clone();
        let mut new_peers = peers.to_vec();
        normalize_peers(&mut new_peers);

        persist_membership(Arc::clone(&self.meta_kv), new_peers.clone(), Some(index)).await?;
        *self.peers.write() = new_peers.clone();

        let new_ids: HashSet<u64> = new_peers.iter().map(|p| p.id).collect();
        for peer in &new_peers {
            if peer.id != self.local_node_id {
                self.transport.add_or_update_peer(peer.id, peer.addr).await;
            }
        }
        for old in &old_peers {
            if old.id != self.local_node_id && !new_ids.contains(&old.id) {
                self.transport.remove_peer(old.id).await;
            }
        }

        let new_peer_ids: Vec<u64> = new_peers.iter().map(|p| p.id).collect();
        for handle in self.shard_groups.values() {
            handle.update_peers(new_peer_ids.clone()).await;
        }

        info!(
            node_id = self.local_node_id,
            index,
            reason,
            peer_count = new_peers.len(),
            "applied cluster membership update"
        );
        Ok(())
    }
}

impl MembershipApplier for ClusterMembershipManager {
    fn current_peers(&self) -> Vec<PeerConfig> {
        self.peers.read().clone()
    }

    fn apply_config_change<'a>(
        &'a self,
        index: u64,
        entry: &'a ConfigChangeEntry,
    ) -> MembershipFuture<'a> {
        Box::pin(async move {
            let reason = format!("{:?}", entry.change);
            self.apply_peers_inner(index, &entry.peers, &reason).await
        })
    }

    fn apply_snapshot_membership<'a>(
        &'a self,
        index: u64,
        peers: &'a [PeerConfig],
    ) -> MembershipFuture<'a> {
        Box::pin(async move {
            self.apply_peers_inner(index, peers, "InstallSnapshot")
                .await
        })
    }
}

enum RuntimeBackend {
    Standalone {
        groups: HashMap<u32, StandaloneGroup>,
    },
    Cluster {
        transport: Arc<RaftTransport>,
        router: Arc<TransportRouter>,
        groups: HashMap<u32, Arc<RaftGroupHandle>>,
    },
}

/// Unified Dual-Mode Multi-Raft consensus node and cross-node transparent forwarder.
pub struct ClusterNode {
    node_id: u64,
    mode: ClusterMode,
    peers: Arc<RwLock<Vec<PeerConfig>>>,
    data_shard_count: u16,
    appliers: Arc<ApplierRegistry>,
    forwarder: Arc<InternalForwarder>,
    backend: RuntimeBackend,
    shutting_down: AtomicBool,
}

impl ClusterNode {
    /// Starts a `ClusterNode` in either `Standalone` (zero network/heartbeat overhead)
    /// or `Cluster` (full Multi-Raft multiplexed over one internal TCP/TLS listener) mode.
    pub async fn start(cfg: &RustMqConfig, meta_kv: Arc<RedbKvStore>) -> Result<Arc<Self>> {
        validate_cluster_runtime_config(cfg)?;

        let node_id = cfg.node.node_id;
        let mode = cfg.cluster.mode;
        let data_shard_count = cfg.cluster.data_shard_count;
        let appliers = Arc::new(ApplierRegistry::new());

        match mode {
            ClusterMode::Standalone => {
                let mut groups = HashMap::with_capacity(usize::from(data_shard_count) + 1);
                for group_id in 0..=u32::from(data_shard_count) {
                    groups.insert(group_id, StandaloneGroup::new(group_id));
                }

                let peers = Arc::new(RwLock::new(vec![PeerConfig {
                    id: node_id,
                    addr: cfg.cluster.raft_listen_addr,
                }]));
                let forwarder = Arc::new(InternalForwarder::new(node_id, mode, None));

                info!(
                    node_id,
                    data_shard_count,
                    "ClusterNode started in standalone mode (zero Raft network overhead)"
                );

                Ok(Arc::new(Self {
                    node_id,
                    mode,
                    peers,
                    data_shard_count,
                    appliers,
                    forwarder,
                    backend: RuntimeBackend::Standalone { groups },
                    shutting_down: AtomicBool::new(false),
                }))
            }
            ClusterMode::Cluster => {
                let tls_cfg = build_raft_tls_config(cfg)?;

                let (initial_peers, persisted_membership_index) =
                    match load_persisted_membership(&meta_kv)? {
                        Some(persisted) => {
                            let idx = load_persisted_membership_index(&meta_kv)?;
                            (persisted, idx)
                        }
                        None => {
                            let mut initial = cfg.cluster.peers.clone();
                            normalize_peers(&mut initial);
                            persist_membership(Arc::clone(&meta_kv), initial.clone(), None).await?;
                            (initial, 0)
                        }
                    };

                let peer_ids: Vec<u64> = initial_peers.iter().map(|p| p.id).collect();
                let peers = Arc::new(RwLock::new(initial_peers.clone()));

                let (transport, listener) = RaftTransport::bind_with_tls(
                    node_id,
                    cfg.cluster.raft_listen_addr,
                    &initial_peers,
                    tls_cfg,
                )
                .await?;
                let local_addr = transport.local_addr();
                let tls_enabled = transport.tls_enabled();

                let forwarder = Arc::new(InternalForwarder::new(
                    node_id,
                    mode,
                    Some(Arc::clone(&transport)),
                ));

                let router = Arc::new(TransportRouter {
                    local_node_id: node_id,
                    groups: DashMap::new(),
                    forwarder: Arc::clone(&forwarder),
                });

                let raft_root = cfg.raft_dir();
                let mut groups: HashMap<u32, Arc<RaftGroupHandle>> =
                    HashMap::with_capacity(usize::from(data_shard_count) + 1);
                let mut shard_groups: HashMap<u32, Arc<RaftGroupHandle>> =
                    HashMap::with_capacity(usize::from(data_shard_count));

                // Spawn data shard groups first so Metadata Group's MembershipApplier can update
                // every shard group directly without any Arc cycles. On any open failure, roll
                // back already-started shard actors and transport cleanly before returning Err.
                for shard_id in 1..=u32::from(data_shard_count) {
                    let wal_dir = raft_root.join(format!("group-{shard_id}"));
                    let storage = match RaftGroupStorage::open(
                        shard_id,
                        &wal_dir,
                        &cfg.storage,
                        Arc::clone(&meta_kv),
                    ) {
                        Ok(s) => s,
                        Err(e) => {
                            for (_, g) in groups.drain() {
                                let _ = g.shutdown().await;
                            }
                            transport.shutdown().await;
                            return Err(e);
                        }
                    };
                    let handle = RaftGroupHandle::spawn(
                        shard_id,
                        node_id,
                        peer_ids.clone(),
                        storage,
                        Arc::clone(&transport),
                        Arc::clone(&appliers),
                    );
                    router.groups.insert(shard_id, Arc::clone(&handle));
                    shard_groups.insert(shard_id, Arc::clone(&handle));
                    groups.insert(shard_id, handle);
                }

                let membership_mgr = Arc::new(ClusterMembershipManager {
                    local_node_id: node_id,
                    peers: Arc::clone(&peers),
                    meta_kv: Arc::clone(&meta_kv),
                    transport: Arc::clone(&transport),
                    shard_groups,
                });

                let meta_wal_dir = raft_root.join(format!("group-{METADATA_GROUP_ID}"));
                let meta_storage = match RaftGroupStorage::open(
                    METADATA_GROUP_ID,
                    &meta_wal_dir,
                    &cfg.storage,
                    Arc::clone(&meta_kv),
                ) {
                    Ok(s) => s,
                    Err(e) => {
                        for (_, g) in groups.drain() {
                            let _ = g.shutdown().await;
                        }
                        transport.shutdown().await;
                        return Err(e);
                    }
                };
                let meta_handle = RaftGroupHandle::spawn_with_membership(
                    METADATA_GROUP_ID,
                    node_id,
                    peer_ids,
                    meta_storage,
                    Arc::clone(&transport),
                    Arc::clone(&appliers),
                    Some(membership_mgr),
                    persisted_membership_index,
                );
                router
                    .groups
                    .insert(METADATA_GROUP_ID, Arc::clone(&meta_handle));
                groups.insert(METADATA_GROUP_ID, meta_handle);

                // Start accepting inbound peer RPCs only after every Raft group is registered.
                transport.start_server(listener, Arc::clone(&router) as Arc<dyn RpcDispatcher>);

                info!(
                    node_id,
                    %local_addr,
                    peer_count = initial_peers.len(),
                    data_shard_count,
                    tls_enabled,
                    "ClusterNode started in Multi-Raft cluster mode"
                );

                Ok(Arc::new(Self {
                    node_id,
                    mode,
                    peers,
                    data_shard_count,
                    appliers,
                    forwarder,
                    backend: RuntimeBackend::Cluster {
                        transport,
                        router,
                        groups,
                    },
                    shutting_down: AtomicBool::new(false),
                }))
            }
        }
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn mode(&self) -> ClusterMode {
        self.mode
    }

    pub fn peers(&self) -> Vec<PeerConfig> {
        self.peers.read().clone()
    }

    pub fn is_tls_enabled(&self) -> bool {
        match &self.backend {
            RuntimeBackend::Standalone { .. } => false,
            RuntimeBackend::Cluster { transport, .. } => transport.tls_enabled(),
        }
    }

    pub fn data_shard_count(&self) -> u16 {
        self.data_shard_count
    }

    /// Returns the bound internal Raft TCP address in Cluster mode, or `None` in Standalone mode.
    pub fn local_raft_addr(&self) -> Option<SocketAddr> {
        match &self.backend {
            RuntimeBackend::Standalone { .. } => None,
            RuntimeBackend::Cluster { transport, .. } => Some(transport.local_addr()),
        }
    }

    /// Deterministic FNV-1a 64-bit hash mapping an arbitrary key (queue/topic/partition)
    /// into a Data Shard Group ID in `1..=data_shard_count`.
    pub fn shard_for_key(&self, key: &str) -> u32 {
        fnv1a_shard(key.as_bytes(), self.data_shard_count)
    }

    pub fn is_metadata_leader(&self) -> bool {
        self.is_group_leader(METADATA_GROUP_ID)
    }

    pub fn metadata_leader_id(&self) -> Option<u64> {
        self.group_leader_id(METADATA_GROUP_ID)
    }

    pub fn is_shard_leader(&self, shard_id: u32) -> bool {
        if shard_id == 0 || shard_id > u32::from(self.data_shard_count) {
            return false;
        }
        self.is_group_leader(shard_id)
    }

    pub fn shard_leader_id(&self, shard_id: u32) -> Option<u64> {
        if shard_id == 0 || shard_id > u32::from(self.data_shard_count) {
            return None;
        }
        self.group_leader_id(shard_id)
    }

    pub async fn wait_for_metadata_leader(&self, timeout: Duration) -> Result<u64> {
        self.wait_for_group_leader(METADATA_GROUP_ID, timeout).await
    }

    pub async fn wait_for_shard_leader(&self, shard_id: u32, timeout: Duration) -> Result<u64> {
        self.validate_shard_id(shard_id)?;
        self.wait_for_group_leader(shard_id, timeout).await
    }

    pub async fn wait_for_group_leader(&self, group_id: u32, timeout: Duration) -> Result<u64> {
        match &self.backend {
            RuntimeBackend::Standalone { groups } => {
                if !groups.contains_key(&group_id) {
                    return Err(RustMqError::Config(format!(
                        "invalid raft group id: {group_id}"
                    )));
                }
                Ok(self.node_id)
            }
            RuntimeBackend::Cluster { groups, .. } => {
                let group = groups.get(&group_id).ok_or_else(|| {
                    RustMqError::Config(format!("invalid raft group id: {group_id}"))
                })?;
                group.wait_for_leader(timeout).await
            }
        }
    }

    /// Proposes a metadata command directly on this node.
    /// In Cluster mode, returns an explicit error containing `leader_id` if this node is not Leader.
    pub async fn propose_metadata(&self, payload: Vec<u8>) -> Result<u64> {
        self.propose_group(METADATA_GROUP_ID, payload).await
    }

    /// Proposes a metadata command locally if Leader, or transparently forwards it to the current
    /// Metadata Leader over the internal TCP transport when invoked on a Follower.
    pub async fn propose_metadata_or_forward(&self, payload: Vec<u8>) -> Result<u64> {
        self.propose_group_or_forward(METADATA_GROUP_ID, payload)
            .await
    }

    /// Proposes a data shard command directly on this node.
    /// In Cluster mode, returns an explicit error containing `leader_id` if this node is not Shard Leader.
    pub async fn propose_shard(&self, shard_id: u32, payload: Vec<u8>) -> Result<u64> {
        self.validate_shard_id(shard_id)?;
        self.propose_group(shard_id, payload).await
    }

    /// Proposes a data shard command locally if Shard Leader, or transparently forwards it to the
    /// current Shard Leader over the internal TCP transport when invoked on a Follower.
    pub async fn propose_shard_or_forward(&self, shard_id: u32, payload: Vec<u8>) -> Result<u64> {
        self.validate_shard_id(shard_id)?;
        self.propose_group_or_forward(shard_id, payload).await
    }

    /// Dynamically adds a node to the live Multi-Raft cluster via Metadata Raft consensus.
    /// Proposes through the Metadata Leader (transparently forwarding if invoked on a Follower)
    /// and waits until the change is committed and locally applied.
    pub async fn add_node(&self, peer: PeerConfig) -> Result<()> {
        if self.mode == ClusterMode::Standalone {
            return Err(RustMqError::Config(
                "cannot add cluster node in standalone mode".into(),
            ));
        }
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("ClusterNode is shutting down".into()));
        }
        if peer.id == 0 {
            return Err(RustMqError::Config("peer.id must be >= 1".into()));
        }
        {
            let live_peers = self.peers.read();
            if let Some(conflict) = live_peers
                .iter()
                .find(|p| p.id != peer.id && p.addr == peer.addr)
            {
                return Err(RustMqError::Config(format!(
                    "peer addr {} is already assigned to node {}",
                    peer.addr, conflict.id
                )));
            }
        }
        self.propose_config_change_or_forward(MembershipChange::AddNode(peer))
            .await
    }

    /// Dynamically removes a node from the live Multi-Raft cluster via Metadata Raft consensus.
    /// Rejects removing the last remaining node or invalid IDs, proposes via Metadata Leader
    /// (forwarding if invoked on a Follower), and waits until committed and locally applied.
    pub async fn remove_node(&self, node_id: u64) -> Result<()> {
        if self.mode == ClusterMode::Standalone {
            return Err(RustMqError::Config(
                "cannot remove cluster node in standalone mode".into(),
            ));
        }
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("ClusterNode is shutting down".into()));
        }
        if node_id == 0 {
            return Err(RustMqError::Config("node_id must be >= 1".into()));
        }
        {
            let live_peers = self.peers.read();
            if !live_peers.iter().any(|p| p.id == node_id) {
                return Err(RustMqError::Config(format!(
                    "cluster node {node_id} is not an active member"
                )));
            }
            if live_peers.len() <= 1 {
                return Err(RustMqError::Config(
                    "cannot remove the last remaining node from cluster".into(),
                ));
            }
        }
        self.propose_config_change_or_forward(MembershipChange::RemoveNode(node_id))
            .await
    }

    /// Creates a durable compacted snapshot for `group_id` at `last_included_index`.
    pub async fn create_snapshot(
        &self,
        group_id: u32,
        last_included_index: u64,
        data: Vec<u8>,
    ) -> Result<()> {
        match &self.backend {
            RuntimeBackend::Standalone { groups } => {
                if !groups.contains_key(&group_id) {
                    return Err(RustMqError::Config(format!(
                        "invalid raft group id: {group_id}"
                    )));
                }
                Ok(())
            }
            RuntimeBackend::Cluster { groups, .. } => {
                let group = groups.get(&group_id).ok_or_else(|| {
                    RustMqError::Config(format!("invalid raft group id: {group_id}"))
                })?;
                group.create_snapshot(last_included_index, data).await
            }
        }
    }

    pub fn register_applier(&self, group_id: u32, applier: Arc<dyn StateMachineApplier>) {
        self.appliers.register_group(group_id, applier);
        if let RuntimeBackend::Cluster { groups, .. } = &self.backend
            && let Some(handle) = groups.get(&group_id)
        {
            handle.notify_applier_registered();
        }
    }

    pub fn register_default_applier(&self, applier: Arc<dyn StateMachineApplier>) {
        self.appliers.register_default(applier);
        if let RuntimeBackend::Cluster { groups, .. } = &self.backend {
            for handle in groups.values() {
                handle.notify_applier_registered();
            }
        }
    }

    pub fn register_forward_handler(
        &self,
        kind: impl Into<String>,
        handler: Arc<dyn ForwardHandler>,
    ) {
        self.forwarder.register_handler(kind, handler);
    }

    pub fn forwarder(&self) -> Arc<InternalForwarder> {
        Arc::clone(&self.forwarder)
    }

    pub async fn forward_to_node(
        &self,
        target_node_id: u64,
        kind: &str,
        payload: Bytes,
    ) -> Result<Bytes> {
        self.forwarder
            .forward_to_node(target_node_id, kind, payload)
            .await
    }

    pub fn status(&self) -> ClusterStatus {
        match &self.backend {
            RuntimeBackend::Standalone { groups } => {
                let metadata_group = groups
                    .get(&METADATA_GROUP_ID)
                    .expect("metadata group always exists")
                    .status(self.node_id);
                let mut shard_groups = Vec::with_capacity(usize::from(self.data_shard_count));
                for shard_id in 1..=u32::from(self.data_shard_count) {
                    if let Some(g) = groups.get(&shard_id) {
                        shard_groups.push(g.status(self.node_id));
                    }
                }
                let peers = self
                    .peers
                    .read()
                    .iter()
                    .map(|p| PeerStatus {
                        id: p.id,
                        addr: p.addr,
                        is_self: p.id == self.node_id,
                        connected: true,
                    })
                    .collect();

                ClusterStatus {
                    node_id: self.node_id,
                    mode: self.mode,
                    metadata_group,
                    shard_groups,
                    peers,
                }
            }
            RuntimeBackend::Cluster {
                transport, groups, ..
            } => {
                let metadata_group = groups
                    .get(&METADATA_GROUP_ID)
                    .expect("metadata group always exists")
                    .status();
                let mut shard_groups = Vec::with_capacity(usize::from(self.data_shard_count));
                for shard_id in 1..=u32::from(self.data_shard_count) {
                    if let Some(g) = groups.get(&shard_id) {
                        shard_groups.push(g.status());
                    }
                }
                let peers = self
                    .peers
                    .read()
                    .iter()
                    .map(|p| PeerStatus {
                        id: p.id,
                        addr: p.addr,
                        is_self: p.id == self.node_id,
                        connected: transport.is_peer_connected(p.id),
                    })
                    .collect();

                ClusterStatus {
                    node_id: self.node_id,
                    mode: self.mode,
                    metadata_group,
                    shard_groups,
                    peers,
                }
            }
        }
    }

    /// Gracefully transfers leadership for any groups where this node is Leader (via `TimeoutNow`),
    /// flushes all Raft WALs, stops all group actors, and closes the internal TCP listener & pools.
    pub async fn transfer_leadership_and_shutdown(&self) -> Result<()> {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        match &self.backend {
            RuntimeBackend::Standalone { .. } => {
                info!(node_id = self.node_id, "Standalone ClusterNode shut down");
                Ok(())
            }
            RuntimeBackend::Cluster {
                transport,
                router,
                groups,
            } => {
                // Step 1: Initiate leadership transfer concurrently for all leader groups while
                // transport is still live so peers can receive TimeoutNow and complete election.
                let mut transfer_tasks = Vec::new();
                for handle in groups.values() {
                    if handle.is_leader() {
                        let h = Arc::clone(handle);
                        transfer_tasks.push(tokio::spawn(async move {
                            let _ = h.transfer_leadership(LEADERSHIP_TRANSFER_TIMEOUT).await;
                        }));
                    }
                }
                for task in transfer_tasks {
                    let _ = task.await;
                }

                // Step 2: Flush WALs and stop all Raft group actor tasks cleanly.
                // Stop Metadata Group (0) first so its MembershipApplier releases references
                // to shard handles before shard actors shut down.
                let mut first_err: Option<RustMqError> = None;
                if let Some(meta_group) = groups.get(&METADATA_GROUP_ID)
                    && let Err(e) = meta_group.shutdown().await
                {
                    warn!(node_id = self.node_id, error = %e, "error shutting down metadata Raft group");
                    first_err = Some(e);
                }
                for (&group_id, handle) in groups {
                    if group_id == METADATA_GROUP_ID {
                        continue;
                    }
                    if let Err(e) = handle.shutdown().await {
                        warn!(node_id = self.node_id, group_id, error = %e, "error shutting down Raft group");
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }

                // Step 3: Stop TCP listener and close all pooled peer connections.
                transport.shutdown().await;
                router.groups.clear();

                info!(
                    node_id = self.node_id,
                    "Multi-Raft ClusterNode shut down cleanly"
                );
                match first_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    fn validate_shard_id(&self, shard_id: u32) -> Result<()> {
        if shard_id == 0 || shard_id > u32::from(self.data_shard_count) {
            return Err(RustMqError::Config(format!(
                "invalid shard_id {shard_id}: must be in 1..={}",
                self.data_shard_count
            )));
        }
        Ok(())
    }

    fn is_group_leader(&self, group_id: u32) -> bool {
        match &self.backend {
            RuntimeBackend::Standalone { groups } => groups.contains_key(&group_id),
            RuntimeBackend::Cluster { groups, .. } => {
                groups.get(&group_id).is_some_and(|g| g.is_leader())
            }
        }
    }

    fn group_leader_id(&self, group_id: u32) -> Option<u64> {
        match &self.backend {
            RuntimeBackend::Standalone { groups } => {
                groups.contains_key(&group_id).then_some(self.node_id)
            }
            RuntimeBackend::Cluster { groups, .. } => {
                groups.get(&group_id).and_then(|g| g.leader_id())
            }
        }
    }

    async fn propose_group(&self, group_id: u32, payload: Vec<u8>) -> Result<u64> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("ClusterNode is shutting down".into()));
        }

        match &self.backend {
            RuntimeBackend::Standalone { groups } => {
                self.propose_standalone(groups, group_id, &payload)
            }
            RuntimeBackend::Cluster { groups, .. } => {
                let group = groups.get(&group_id).ok_or_else(|| {
                    RustMqError::Config(format!("invalid raft group id: {group_id}"))
                })?;
                group
                    .propose_detailed(payload)
                    .await
                    .map_err(ProposeError::into_rustmq_error)
            }
        }
    }

    async fn propose_group_or_forward(&self, group_id: u32, payload: Vec<u8>) -> Result<u64> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RustMqError::Shutdown("ClusterNode is shutting down".into()));
        }

        match &self.backend {
            RuntimeBackend::Standalone { groups } => {
                self.propose_standalone(groups, group_id, &payload)
            }
            RuntimeBackend::Cluster {
                transport, groups, ..
            } => {
                let group = groups.get(&group_id).ok_or_else(|| {
                    RustMqError::Config(format!("invalid raft group id: {group_id}"))
                })?;

                let deadline = Instant::now() + FORWARD_PROPOSE_TIMEOUT;
                let mut leader_hint = group.leader_id();

                while Instant::now() < deadline {
                    if self.shutting_down.load(Ordering::Acquire) {
                        return Err(RustMqError::Shutdown("ClusterNode is shutting down".into()));
                    }

                    if group.is_leader() || leader_hint == Some(self.node_id) {
                        match group.propose_detailed(payload.clone()).await {
                            Ok(index) => return Ok(index),
                            Err(ProposeError::NotLeader { leader_id, .. }) => {
                                leader_hint = leader_id;
                                continue;
                            }
                            Err(ProposeError::ConfigChangeInProgress) => {
                                tokio::time::sleep(Duration::from_millis(25)).await;
                                continue;
                            }
                            Err(ProposeError::Other(e)) => return Err(e),
                        }
                    }

                    let target_leader = match leader_hint {
                        Some(id) if id != self.node_id => id,
                        _ => {
                            let rem = deadline.saturating_duration_since(Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            match group
                                .wait_for_leader(rem.min(Duration::from_millis(500)))
                                .await
                            {
                                Ok(id) => {
                                    leader_hint = Some(id);
                                    if id == self.node_id {
                                        continue;
                                    }
                                    id
                                }
                                Err(_) => {
                                    if Instant::now() >= deadline {
                                        break;
                                    }
                                    continue;
                                }
                            }
                        }
                    };

                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    let req = WireRequest::ForwardPropose(crate::types::ForwardProposeReq {
                        group_id,
                        payload: payload.clone(),
                    });

                    match transport
                        .send_rpc(target_leader, req, rem.min(Duration::from_secs(3)))
                        .await
                    {
                        Ok(WireResponse::ForwardPropose(resp)) => {
                            if resp.ok {
                                return Ok(resp.index);
                            }
                            if let Some(new_leader) = resp.leader_id
                                && new_leader != target_leader
                            {
                                leader_hint = Some(new_leader);
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                continue;
                            }
                            if resp.error.contains("not leader") {
                                leader_hint = group.leader_id();
                                tokio::time::sleep(Duration::from_millis(40)).await;
                                continue;
                            }
                            return Err(RustMqError::Protocol(resp.error));
                        }
                        Ok(WireResponse::Error(msg)) => {
                            return Err(RustMqError::Protocol(msg));
                        }
                        Ok(other) => {
                            return Err(RustMqError::Protocol(format!(
                                "unexpected response to ForwardPropose: {other:?}"
                            )));
                        }
                        Err(_) => {
                            leader_hint = None;
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }

                Err(RustMqError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "timed out proposing to raft group {group_id}: no leader or quorum available"
                    ),
                )))
            }
        }
    }

    async fn propose_config_change_or_forward(&self, change: MembershipChange) -> Result<()> {
        let RuntimeBackend::Cluster {
            transport, groups, ..
        } = &self.backend
        else {
            return Err(RustMqError::Config(
                "membership changes require cluster mode".into(),
            ));
        };

        let meta_group = groups.get(&METADATA_GROUP_ID).ok_or_else(|| {
            RustMqError::Config(format!("invalid raft group id: {METADATA_GROUP_ID}"))
        })?;

        let deadline = Instant::now() + FORWARD_PROPOSE_TIMEOUT;
        let mut leader_hint = meta_group.leader_id();
        let mut committed_index: Option<u64> = None;

        while Instant::now() < deadline {
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(RustMqError::Shutdown("ClusterNode is shutting down".into()));
            }

            if meta_group.is_leader() || leader_hint == Some(self.node_id) {
                match meta_group
                    .propose_config_change_detailed(change.clone())
                    .await
                {
                    Ok(index) => {
                        committed_index = Some(index);
                        break;
                    }
                    Err(ProposeError::NotLeader { leader_id, .. }) => {
                        leader_hint = leader_id;
                        continue;
                    }
                    Err(ProposeError::ConfigChangeInProgress) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                    Err(ProposeError::Other(e)) => return Err(e),
                }
            }

            let target_leader = match leader_hint {
                Some(id) if id != self.node_id => id,
                _ => {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    match meta_group
                        .wait_for_leader(rem.min(Duration::from_millis(500)))
                        .await
                    {
                        Ok(id) => {
                            leader_hint = Some(id);
                            if id == self.node_id {
                                continue;
                            }
                            id
                        }
                        Err(_) => {
                            if Instant::now() >= deadline {
                                break;
                            }
                            continue;
                        }
                    }
                }
            };

            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            let req = WireRequest::ForwardConfigChange(change.clone());

            match transport
                .send_rpc(target_leader, req, rem.min(Duration::from_secs(3)))
                .await
            {
                Ok(WireResponse::ForwardPropose(resp)) => {
                    if resp.ok {
                        committed_index = Some(resp.index);
                        break;
                    }
                    if resp.error.contains("in progress") {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                    if let Some(new_leader) = resp.leader_id
                        && new_leader != target_leader
                    {
                        leader_hint = Some(new_leader);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                    if resp.error.contains("not leader") {
                        leader_hint = meta_group.leader_id();
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        continue;
                    }
                    if let Some(cfg_msg) = resp.error.strip_prefix("config: ") {
                        return Err(RustMqError::Config(cfg_msg.to_string()));
                    }
                    return Err(RustMqError::Protocol(resp.error));
                }
                Ok(WireResponse::Error(msg)) => {
                    return Err(RustMqError::Protocol(msg));
                }
                Ok(other) => {
                    return Err(RustMqError::Protocol(format!(
                        "unexpected response to ForwardConfigChange: {other:?}"
                    )));
                }
                Err(_) => {
                    // Handle race where RemoveNode(leader) committed & closed our outbound pool
                    // to that removed leader right before its ForwardPropose response arrived.
                    if let MembershipChange::RemoveNode(removed_id) = change
                        && !self.peers.read().iter().any(|p| p.id == removed_id)
                    {
                        return Ok(());
                    }
                    leader_hint = None;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }

        let Some(target_idx) = committed_index else {
            return Err(RustMqError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out proposing cluster membership change: no metadata leader or quorum available",
            )));
        };

        let rem = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(500));

        // If removing ourselves, the leader may close outbound heartbeats right after commit.
        if matches!(change, MembershipChange::RemoveNode(id) if id == self.node_id) {
            let _ = meta_group
                .wait_for_applied(target_idx, rem.min(Duration::from_millis(300)))
                .await;
            return Ok(());
        }

        meta_group.wait_for_applied(target_idx, rem).await
    }

    fn propose_standalone(
        &self,
        groups: &HashMap<u32, StandaloneGroup>,
        group_id: u32,
        payload: &[u8],
    ) -> Result<u64> {
        let group = groups
            .get(&group_id)
            .ok_or_else(|| RustMqError::Config(format!("invalid raft group id: {group_id}")))?;
        let mut st = group.state.lock();
        let next_index = st.last_index + 1;
        if let Some(applier) = self.appliers.get(group_id) {
            applier.apply(group_id, next_index, payload)?;
        }
        st.last_index = next_index;
        st.commit_index = next_index;
        st.applied_index = next_index;
        Ok(next_index)
    }
}

/// Deterministic 64-bit FNV-1a hash mapping `key` to `1..=data_shard_count`.
pub fn fnv1a_shard(key: &[u8], data_shard_count: u16) -> u32 {
    let mut hash = FNV_OFFSET_BASIS;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    ((hash % u64::from(data_shard_count.max(1))) as u32) + 1
}

fn validate_cluster_runtime_config(cfg: &RustMqConfig) -> Result<()> {
    if cfg.node.node_id == 0 {
        return Err(RustMqError::Config("node.node_id must be >= 1".into()));
    }
    if cfg.cluster.data_shard_count == 0 {
        return Err(RustMqError::Config(
            "cluster.data_shard_count must be >= 1".into(),
        ));
    }
    if cfg.cluster.mode == ClusterMode::Cluster {
        if cfg.cluster.peers.is_empty() {
            return Err(RustMqError::Config(
                "cluster.peers cannot be empty in cluster mode".into(),
            ));
        }
        let mut seen = HashSet::new();
        for p in &cfg.cluster.peers {
            if p.id == 0 {
                return Err(RustMqError::Config("cluster.peers[].id must be >= 1".into()));
            }
            if !seen.insert(p.id) {
                return Err(RustMqError::Config(format!(
                    "duplicate peer id {} in cluster.peers",
                    p.id
                )));
            }
        }
        if !seen.contains(&cfg.node.node_id) {
            return Err(RustMqError::Config(format!(
                "node.node_id ({}) must be present in cluster.peers",
                cfg.node.node_id
            )));
        }
        if cfg.tls.enabled
            && cfg.tls.raft_tls_enabled
            && (cfg.tls.cert_path.is_none() || cfg.tls.key_path.is_none())
        {
            return Err(RustMqError::Config(
                "tls.cert_path and tls.key_path must be set when tls.enabled && tls.raft_tls_enabled"
                    .into(),
            ));
        }
    }
    Ok(())
}

fn build_raft_tls_config(cfg: &RustMqConfig) -> Result<Option<RaftTlsConfig>> {
    if !(cfg.tls.enabled && cfg.tls.raft_tls_enabled) {
        return Ok(None);
    }

    let cert_path = cfg.tls.cert_path.as_ref().ok_or_else(|| {
        RustMqError::Config("tls.cert_path must be set when raft_tls_enabled = true".into())
    })?;
    let key_path = cfg.tls.key_path.as_ref().ok_or_else(|| {
        RustMqError::Config("tls.key_path must be set when raft_tls_enabled = true".into())
    })?;

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path: key_path.clone(),
        client_ca_path: cfg.tls.client_ca_path.clone(),
        alpn_protocols: Vec::new(),
    })?;

    let ca_cert_path = cfg
        .tls
        .client_ca_path
        .clone()
        .or_else(|| Some(cert_path.clone()));
    let connector = build_tls_connector(&TlsClientOptions {
        ca_cert_path,
        client_cert_path: Some(cert_path.clone()),
        client_key_path: Some(key_path.clone()),
        alpn_protocols: Vec::new(),
    })?;

    let server_name_str = cfg.tls.raft_server_name.as_deref().unwrap_or("localhost");
    let server_name = server_name_from_host(server_name_str)?;

    Ok(Some(RaftTlsConfig {
        acceptor,
        connector,
        server_name,
    }))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tempfile::TempDir;

    use super::*;

    #[tokio::test]
    async fn internal_node_helpers_error_paths() {
        // 1) InternalForwarder in Cluster mode with uninitialized transport -> Shutdown
        let fwd = InternalForwarder::new(1, ClusterMode::Cluster, None);
        let err = fwd
            .forward_to_node(2, "ping", Bytes::new())
            .await
            .unwrap_err();
        assert!(matches!(err, RustMqError::Shutdown(_)));

        // 2) TransportRouter with missing METADATA_GROUP_ID returns ForwardPropose ok=false
        let router = Arc::new(TransportRouter {
            local_node_id: 1,
            groups: DashMap::new(),
            forwarder: Arc::new(fwd),
        });
        let resp = router
            .dispatch(WireRequest::ForwardConfigChange(
                MembershipChange::RemoveNode(2),
            ))
            .await;
        assert!(matches!(
            resp,
            WireResponse::ForwardPropose(ForwardProposeResp { ok: false, .. })
        ));

        // 3) build_raft_tls_config missing cert_path / missing key_path
        let mut cfg = RustMqConfig::default();
        cfg.tls.enabled = true;
        cfg.tls.raft_tls_enabled = true;
        assert!(build_raft_tls_config(&cfg).is_err());
        cfg.tls.cert_path = Some(PathBuf::from("cert.pem"));
        assert!(build_raft_tls_config(&cfg).is_err());

        // 4) Standalone propose_config_change_or_forward & invalid group_id in Cluster mode
        let dir = TempDir::new().unwrap();
        let mut scfg = RustMqConfig::default();
        scfg.node.node_id = 1;
        scfg.node.data_dir = dir.path().to_path_buf();
        scfg.cluster.mode = ClusterMode::Standalone;
        scfg.cluster.data_shard_count = 1;
        let kv = Arc::new(RedbKvStore::open(scfg.meta_dir().join("meta.redb")).unwrap());
        let standalone = ClusterNode::start(&scfg, kv).await.unwrap();
        assert!(standalone
            .propose_config_change_or_forward(MembershipChange::RemoveNode(1))
            .await
            .is_err());
        standalone.transfer_leadership_and_shutdown().await.unwrap();

        let dir_c = TempDir::new().unwrap();
        let lis = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = lis.local_addr().unwrap();
        drop(lis);
        let mut ccfg = RustMqConfig::default();
        ccfg.node.node_id = 1;
        ccfg.node.data_dir = dir_c.path().to_path_buf();
        ccfg.cluster.mode = ClusterMode::Cluster;
        ccfg.cluster.raft_listen_addr = addr;
        ccfg.cluster.peers = vec![PeerConfig { id: 1, addr }];
        ccfg.cluster.data_shard_count = 1;
        let kvc = Arc::new(RedbKvStore::open(ccfg.meta_dir().join("meta.redb")).unwrap());
        let cluster = ClusterNode::start(&ccfg, kvc).await.unwrap();
        assert!(cluster.propose_group(99, b"x".to_vec()).await.is_err());
        assert!(cluster
            .propose_group_or_forward(99, b"x".to_vec())
            .await
            .is_err());
        cluster.transfer_leadership_and_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cluster_node_start_rolls_back_started_shards_on_meta_group_open_failure() {
        let dir = TempDir::new().unwrap();
        let lis = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = lis.local_addr().unwrap();
        drop(lis);

        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = addr;
        cfg.cluster.peers = vec![PeerConfig { id: 1, addr }];
        cfg.cluster.data_shard_count = 2;

        // Place a regular file at raft/group-0 so shard 1 & 2 spawn cleanly but group-0 open fails!
        std::fs::create_dir_all(cfg.raft_dir()).unwrap();
        let blocker = cfg.raft_dir().join("group-0");
        std::fs::write(&blocker, b"not-a-directory").unwrap();

        let kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("meta.redb")).unwrap());
        let start_res = ClusterNode::start(&cfg, Arc::clone(&kv)).await;
        assert!(
            start_res.is_err(),
            "start must fail when metadata group-0 path is a regular file"
        );

        // Remove the blocker and start again on the exact same directory & raft port.
        // If shards 1..2 leaked running actor tasks, they would race on shard WAL or port!
        std::fs::remove_file(&blocker).unwrap();
        let cluster = ClusterNode::start(&cfg, kv)
            .await
            .expect("retry after rolled-back partial start must succeed cleanly");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !cluster.is_metadata_leader() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        cluster.transfer_leadership_and_shutdown().await.unwrap();
    }
}
