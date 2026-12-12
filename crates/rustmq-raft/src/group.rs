use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rand::Rng;
use rustmq_common::{Result, RustMqError};
use rustmq_config::PeerConfig;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant as TokioInstant;
use tracing::{debug, error, info, trace, warn};

use crate::storage::{RaftGroupStorage, normalize_peers};
use crate::transport::RaftTransport;
use crate::types::{
    AppendEntriesReq, AppendEntriesResp, ConfigChangeEntry, InstallSnapshotReq,
    InstallSnapshotResp, LogEntry, LogEntryKind, MembershipChange, RaftGroupStatus, RaftRole,
    RequestVoteReq, RequestVoteResp, TimeoutNowReq, TimeoutNowResp, WireRequest, WireResponse,
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(80);
const ELECTION_TIMEOUT_MIN_MS: u64 = 250;
const ELECTION_TIMEOUT_MAX_MS: u64 = 500;
const RAFT_RPC_TIMEOUT: Duration = Duration::from_millis(250);
const INSTALL_SNAPSHOT_RPC_TIMEOUT: Duration = Duration::from_secs(2);
const PROPOSE_COMMIT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ENTRIES_PER_APPEND: usize = 256;
const GROUP_CMD_CHANNEL_CAP: usize = 2048;

/// Callback interface implemented by state machines (e.g. metadata store, RabbitMQ/RocketMQ shards)
/// to apply committed Raft entries in strict log index order.
pub trait StateMachineApplier: Send + Sync {
    fn apply(&self, group_id: u32, index: u64, payload: &[u8]) -> Result<()>;

    /// Optional hook invoked when a follower installs a compacted snapshot from the leader.
    fn apply_snapshot(&self, _group_id: u32, _index: u64, _data: &[u8]) -> Result<()> {
        Ok(())
    }
}

pub type MembershipFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// Async hook invoked by the Metadata Raft Group (`group_id == 0`) whenever a
/// `LogEntryKind::ConfigChange` commits in Raft log order.
pub trait MembershipApplier: Send + Sync {
    fn current_peers(&self) -> Vec<PeerConfig>;

    fn apply_config_change<'a>(
        &'a self,
        index: u64,
        entry: &'a ConfigChangeEntry,
    ) -> MembershipFuture<'a>;
}

/// Shared registry mapping Raft group IDs to their state machine appliers.
#[derive(Default)]
pub struct ApplierRegistry {
    by_group: DashMap<u32, Arc<dyn StateMachineApplier>>,
    default_applier: RwLock<Option<Arc<dyn StateMachineApplier>>>,
}

impl ApplierRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_group(&self, group_id: u32, applier: Arc<dyn StateMachineApplier>) {
        self.by_group.insert(group_id, applier);
    }

    pub fn register_default(&self, applier: Arc<dyn StateMachineApplier>) {
        *self.default_applier.write() = Some(applier);
    }

    pub fn get(&self, group_id: u32) -> Option<Arc<dyn StateMachineApplier>> {
        if let Some(entry) = self.by_group.get(&group_id) {
            return Some(Arc::clone(entry.value()));
        }
        self.default_applier.read().as_ref().map(Arc::clone)
    }
}

/// Structured internal error for proposal submission so callers can redirect on `NotLeader`.
#[derive(Debug)]
pub enum ProposeError {
    NotLeader {
        group_id: u32,
        leader_id: Option<u64>,
    },
    ConfigChangeInProgress,
    Other(RustMqError),
}

impl ProposeError {
    pub fn into_rustmq_error(self) -> RustMqError {
        match self {
            Self::NotLeader {
                group_id,
                leader_id,
            } => RustMqError::Protocol(format!(
                "not leader for raft group {group_id}; leader_id={leader_id:?}"
            )),
            Self::ConfigChangeInProgress => RustMqError::Protocol(
                "another cluster membership change is already in progress".into(),
            ),
            Self::Other(err) => err,
        }
    }
}

enum GroupCommand {
    RequestVote {
        req: RequestVoteReq,
        reply: oneshot::Sender<RequestVoteResp>,
    },
    AppendEntries {
        req: AppendEntriesReq,
        reply: oneshot::Sender<AppendEntriesResp>,
    },
    InstallSnapshot {
        req: InstallSnapshotReq,
        reply: oneshot::Sender<InstallSnapshotResp>,
    },
    TimeoutNow {
        req: TimeoutNowReq,
        reply: oneshot::Sender<TimeoutNowResp>,
    },
    Propose {
        payload: Vec<u8>,
        reply: oneshot::Sender<std::result::Result<u64, ProposeError>>,
    },
    ProposeConfigChange {
        change: MembershipChange,
        reply: oneshot::Sender<std::result::Result<u64, ProposeError>>,
    },
    UpdatePeers {
        peer_ids: Vec<u64>,
        reply: oneshot::Sender<()>,
    },
    CreateSnapshot {
        last_included_index: u64,
        data: Vec<u8>,
        reply: oneshot::Sender<Result<()>>,
    },
    ApplierRegistered,
    TransferLeadership {
        reply: oneshot::Sender<Result<()>>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<()>>,
    },
}

enum RpcReplyEvent {
    Vote {
        from_peer: u64,
        req_term: u64,
        resp: Result<RequestVoteResp>,
    },
    Append {
        from_peer: u64,
        rpc_id: u64,
        req_term: u64,
        resp: Result<AppendEntriesResp>,
    },
    Snapshot {
        from_peer: u64,
        rpc_id: u64,
        req_term: u64,
        last_included_index: u64,
        resp: Result<InstallSnapshotResp>,
    },
}

struct PendingProposal {
    term: u64,
    deadline: Instant,
    reply: oneshot::Sender<std::result::Result<u64, ProposeError>>,
}

/// Handle to a running single-group Raft actor.
pub struct RaftGroupHandle {
    group_id: u32,
    node_id: u64,
    cmd_tx: mpsc::Sender<GroupCommand>,
    status: Arc<RwLock<RaftGroupStatus>>,
    leader_watch_rx: watch::Receiver<Option<u64>>,
    applied_watch_rx: watch::Receiver<u64>,
    join_handle: Mutex<Option<JoinHandle<()>>>,
}

impl RaftGroupHandle {
    pub fn spawn(
        group_id: u32,
        node_id: u64,
        peer_ids: Vec<u64>,
        storage: RaftGroupStorage,
        transport: Arc<RaftTransport>,
        appliers: Arc<ApplierRegistry>,
    ) -> Arc<Self> {
        Self::spawn_with_membership(group_id, node_id, peer_ids, storage, transport, appliers, None, 0)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn spawn_with_membership(
        group_id: u32,
        node_id: u64,
        mut peer_ids: Vec<u64>,
        storage: RaftGroupStorage,
        transport: Arc<RaftTransport>,
        appliers: Arc<ApplierRegistry>,
        membership_applier: Option<Arc<dyn MembershipApplier>>,
        initial_applied_config_index: u64,
    ) -> Arc<Self> {
        peer_ids.sort_unstable();
        peer_ids.dedup();
        let is_member = peer_ids.contains(&node_id);
        let remote_peers: Vec<u64> = peer_ids
            .iter()
            .copied()
            .filter(|&id| id != node_id)
            .collect();
        let quorum = (peer_ids.len() / 2) + 1;

        let initial_snapshot_index = storage.snapshot_index();
        let initial_status = RaftGroupStatus {
            group_id,
            role: RaftRole::Follower,
            term: storage.current_term(),
            leader_id: None,
            commit_index: initial_snapshot_index,
            applied_index: initial_snapshot_index,
            last_log_index: storage.last_log_index(),
            last_log_term: storage.last_log_term(),
            snapshot_index: initial_snapshot_index,
        };

        let status = Arc::new(RwLock::new(initial_status));
        let (leader_watch_tx, leader_watch_rx) = watch::channel(None);
        let (applied_watch_tx, applied_watch_rx) = watch::channel(initial_snapshot_index);
        let (cmd_tx, cmd_rx) = mpsc::channel(GROUP_CMD_CHANNEL_CAP);
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        let initial_delay = initial_election_delay(group_id, node_id, &peer_ids);
        let now = TokioInstant::now();

        let driver = GroupDriver {
            group_id,
            node_id,
            peer_ids,
            is_member,
            removed_peers: HashSet::new(),
            remote_peers,
            quorum,
            storage,
            transport,
            appliers,
            membership_applier,
            applied_config_index: initial_applied_config_index,
            uncommitted_config_index: 0,
            status: Arc::clone(&status),
            leader_watch_tx,
            applied_watch_tx,
            role: RaftRole::Follower,
            leader_id: None,
            commit_index: 0,
            last_applied: 0,
            delivered_index: 0,
            delivered_snapshot_index: 0,
            votes_received: HashSet::new(),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            in_flight: HashMap::new(),
            next_rpc_id: 1,
            needs_replicate: HashSet::new(),
            pending_proposals: BTreeMap::new(),
            transfer_waiters: Vec::new(),
            election_deadline: now + initial_delay,
            heartbeat_deadline: now + HEARTBEAT_INTERVAL,
            cmd_rx,
            event_tx,
            event_rx,
        };

        let handle = tokio::spawn(async move {
            driver.run().await;
        });

        Arc::new(Self {
            group_id,
            node_id,
            cmd_tx,
            status,
            leader_watch_rx,
            applied_watch_rx,
            join_handle: Mutex::new(Some(handle)),
        })
    }

    pub fn is_leader(&self) -> bool {
        let st = self.status.read();
        st.role == RaftRole::Leader && st.leader_id == Some(self.node_id)
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.status.read().leader_id
    }

    pub fn status(&self) -> RaftGroupStatus {
        self.status.read().clone()
    }

    pub async fn wait_for_leader(&self, timeout: Duration) -> Result<u64> {
        if let Some(id) = self.leader_id() {
            return Ok(id);
        }
        let mut rx = self.leader_watch_rx.clone();
        let fut = async move {
            loop {
                if let Some(id) = *rx.borrow() {
                    return Ok(id);
                }
                if rx.changed().await.is_err() {
                    return Err(RustMqError::Shutdown(format!(
                        "raft group {} stopped while waiting for leader",
                        self.group_id
                    )));
                }
            }
        };

        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| {
                RustMqError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "timed out after {:?} waiting for leader in raft group {}",
                        timeout, self.group_id
                    ),
                ))
            })?
    }

    pub async fn propose_detailed(
        &self,
        payload: Vec<u8>,
    ) -> std::result::Result<u64, ProposeError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(GroupCommand::Propose {
                payload,
                reply: reply_tx,
            })
            .await
            .map_err(|_| {
                ProposeError::Other(RustMqError::Shutdown(format!(
                    "raft group {} is stopped",
                    self.group_id
                )))
            })?;

        reply_rx.await.map_err(|_| {
            ProposeError::Other(RustMqError::Shutdown(format!(
                "raft group {} dropped proposal reply",
                self.group_id
            )))
        })?
    }

    pub async fn propose_config_change_detailed(
        &self,
        change: MembershipChange,
    ) -> std::result::Result<u64, ProposeError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(GroupCommand::ProposeConfigChange {
                change,
                reply: reply_tx,
            })
            .await
            .map_err(|_| {
                ProposeError::Other(RustMqError::Shutdown(format!(
                    "raft group {} is stopped",
                    self.group_id
                )))
            })?;

        reply_rx.await.map_err(|_| {
            ProposeError::Other(RustMqError::Shutdown(format!(
                "raft group {} dropped config change reply",
                self.group_id
            )))
        })?
    }

    /// Dynamically updates this Raft group's live peer ID set and quorum.
    pub async fn update_peers(&self, peer_ids: Vec<u64>) {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::UpdatePeers {
                peer_ids,
                reply: reply_tx,
            })
            .await
            .is_ok()
        {
            let _ = reply_rx.await;
        }
    }

    /// Waits until this Raft group has locally applied at least `target_index`.
    pub async fn wait_for_applied(&self, target_index: u64, timeout: Duration) -> Result<()> {
        if *self.applied_watch_rx.borrow() >= target_index {
            return Ok(());
        }
        let mut rx = self.applied_watch_rx.clone();
        let fut = async move {
            loop {
                if *rx.borrow() >= target_index {
                    return Ok(());
                }
                if rx.changed().await.is_err() {
                    return Err(RustMqError::Shutdown(format!(
                        "raft group {} stopped while waiting for index {target_index} to apply",
                        self.group_id
                    )));
                }
            }
        };

        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| {
                RustMqError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "timed out after {:?} waiting for index {target_index} to apply in raft group {}",
                        timeout, self.group_id
                    ),
                ))
            })?
    }

    pub async fn create_snapshot(&self, last_included_index: u64, data: Vec<u8>) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(GroupCommand::CreateSnapshot {
                last_included_index,
                data,
                reply: reply_tx,
            })
            .await
            .map_err(|_| {
                RustMqError::Shutdown(format!("raft group {} is stopped", self.group_id))
            })?;
        reply_rx.await.map_err(|_| {
            RustMqError::Shutdown(format!("raft group {} dropped snapshot reply", self.group_id))
        })?
    }

    pub async fn handle_request_vote(&self, req: RequestVoteReq) -> RequestVoteResp {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::RequestVote {
                req,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return RequestVoteResp {
                term: self.status.read().term,
                vote_granted: false,
            };
        }
        reply_rx.await.unwrap_or_else(|_| RequestVoteResp {
            term: self.status.read().term,
            vote_granted: false,
        })
    }

    pub async fn handle_append_entries(&self, req: AppendEntriesReq) -> AppendEntriesResp {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::AppendEntries {
                req,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return AppendEntriesResp {
                term: self.status.read().term,
                success: false,
                match_index: 0,
                conflict_index: 0,
                conflict_term: 0,
            };
        }
        reply_rx.await.unwrap_or_else(|_| AppendEntriesResp {
            term: self.status.read().term,
            success: false,
            match_index: 0,
            conflict_index: 0,
            conflict_term: 0,
        })
    }

    pub async fn handle_install_snapshot(&self, req: InstallSnapshotReq) -> InstallSnapshotResp {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::InstallSnapshot {
                req,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return InstallSnapshotResp {
                term: self.status.read().term,
            };
        }
        reply_rx.await.unwrap_or_else(|_| InstallSnapshotResp {
            term: self.status.read().term,
        })
    }

    pub async fn handle_timeout_now(&self, req: TimeoutNowReq) -> TimeoutNowResp {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::TimeoutNow {
                req,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return TimeoutNowResp {
                term: self.status.read().term,
                accepted: false,
            };
        }
        reply_rx.await.unwrap_or_else(|_| TimeoutNowResp {
            term: self.status.read().term,
            accepted: false,
        })
    }

    pub fn notify_applier_registered(&self) {
        let _ = self.cmd_tx.try_send(GroupCommand::ApplierRegistered);
    }

    /// Requests leadership transfer via `TimeoutNow` if this node is Leader and waits up to `timeout`.
    pub async fn transfer_leadership(&self, timeout: Duration) -> Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::TransferLeadership { reply: reply_tx })
            .await
            .is_err()
        {
            return Ok(());
        }
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) | Err(_) => Ok(()),
        }
    }

    /// Flushes WAL, stops the Raft group actor, and joins its task cleanly.
    pub async fn shutdown(&self) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::Shutdown { reply: reply_tx })
            .await
            .is_ok()
        {
            let _ = reply_rx.await;
        }
        let handle = self.join_handle.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        Ok(())
    }
}

struct GroupDriver {
    group_id: u32,
    node_id: u64,
    peer_ids: Vec<u64>,
    is_member: bool,
    removed_peers: HashSet<u64>,
    remote_peers: Vec<u64>,
    quorum: usize,
    storage: RaftGroupStorage,
    transport: Arc<RaftTransport>,
    appliers: Arc<ApplierRegistry>,
    membership_applier: Option<Arc<dyn MembershipApplier>>,
    applied_config_index: u64,
    uncommitted_config_index: u64,
    status: Arc<RwLock<RaftGroupStatus>>,
    leader_watch_tx: watch::Sender<Option<u64>>,
    applied_watch_tx: watch::Sender<u64>,
    role: RaftRole,
    leader_id: Option<u64>,
    commit_index: u64,
    last_applied: u64,
    delivered_index: u64,
    delivered_snapshot_index: u64,
    votes_received: HashSet<u64>,
    next_index: HashMap<u64, u64>,
    match_index: HashMap<u64, u64>,
    in_flight: HashMap<u64, (u64, Instant)>,
    next_rpc_id: u64,
    needs_replicate: HashSet<u64>,
    pending_proposals: BTreeMap<u64, PendingProposal>,
    transfer_waiters: Vec<oneshot::Sender<Result<()>>>,
    election_deadline: TokioInstant,
    heartbeat_deadline: TokioInstant,
    cmd_rx: mpsc::Receiver<GroupCommand>,
    event_tx: mpsc::UnboundedSender<RpcReplyEvent>,
    event_rx: mpsc::UnboundedReceiver<RpcReplyEvent>,
}

impl GroupDriver {
    async fn run(mut self) {
        self.commit_index = self.storage.snapshot_index();
        self.last_applied = self.storage.snapshot_index();
        let _ = self.applied_watch_tx.send(self.last_applied);
        self.publish_status();

        loop {
            let next_timer = match self.role {
                RaftRole::Leader => self.heartbeat_deadline,
                RaftRole::Follower | RaftRole::Candidate => self.election_deadline,
            };

            tokio::select! {
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(GroupCommand::Shutdown { reply }) => {
                            self.fail_all_pending(RustMqError::Shutdown(format!(
                                "raft group {} shutting down",
                                self.group_id
                            )));
                            self.resolve_transfer_waiters();
                            let close_res = self.storage.close().await;
                            let _ = reply.send(close_res);
                            break;
                        }
                        Some(other) => {
                            self.handle_command(other).await;
                        }
                        None => {
                            self.fail_all_pending(RustMqError::Shutdown(format!(
                                "raft group {} channel closed",
                                self.group_id
                            )));
                            let _ = self.storage.close().await;
                            break;
                        }
                    }
                }
                event = self.event_rx.recv() => {
                    if let Some(ev) = event {
                        self.handle_internal_event(ev).await;
                    }
                }
                _ = tokio::time::sleep_until(next_timer) => {
                    match self.role {
                        RaftRole::Leader => {
                            self.expire_stale_proposals();
                            self.expire_stale_in_flight();
                            self.broadcast_append_entries(true);
                            self.heartbeat_deadline = TokioInstant::now() + HEARTBEAT_INTERVAL;
                        }
                        RaftRole::Follower | RaftRole::Candidate => {
                            if self.is_member {
                                self.start_election().await;
                            } else {
                                self.reset_election_deadline();
                            }
                        }
                    }
                }
            }
        }
    }

    async fn handle_command(&mut self, cmd: GroupCommand) {
        match cmd {
            GroupCommand::RequestVote { req, reply } => {
                let resp = self.on_request_vote(req).await;
                let _ = reply.send(resp);
            }
            GroupCommand::AppendEntries { req, reply } => {
                let resp = self.on_append_entries(req).await;
                let _ = reply.send(resp);
            }
            GroupCommand::InstallSnapshot { req, reply } => {
                let resp = self.on_install_snapshot(req).await;
                let _ = reply.send(resp);
            }
            GroupCommand::TimeoutNow { req, reply } => {
                let resp = self.on_timeout_now(req).await;
                let _ = reply.send(resp);
            }
            GroupCommand::Propose { payload, reply } => {
                self.on_propose(payload, reply).await;
            }
            GroupCommand::ProposeConfigChange { change, reply } => {
                self.on_propose_config_change(change, reply).await;
            }
            GroupCommand::UpdatePeers { peer_ids, reply } => {
                if self.apply_peer_set_update(peer_ids).await {
                    self.become_leader().await;
                } else if self.role == RaftRole::Leader && self.advance_leader_commit().await {
                    self.broadcast_append_entries(true);
                }
                self.publish_status();
                let _ = reply.send(());
            }
            GroupCommand::CreateSnapshot {
                last_included_index,
                data,
                reply,
            } => {
                let res = self.on_create_snapshot(last_included_index, data).await;
                let _ = reply.send(res);
            }
            GroupCommand::ApplierRegistered => {
                self.on_applier_registered().await;
            }
            GroupCommand::TransferLeadership { reply } => {
                self.on_transfer_leadership(reply);
            }
            GroupCommand::Shutdown { .. } => unreachable!("handled in run loop"),
        }
    }

    async fn handle_internal_event(&mut self, event: RpcReplyEvent) {
        match event {
            RpcReplyEvent::Vote {
                from_peer,
                req_term,
                resp,
            } => match resp {
                Ok(r) => self.on_vote_reply(from_peer, req_term, r).await,
                Err(e) => {
                    trace!(
                        group_id = self.group_id,
                        node_id = self.node_id,
                        from_peer,
                        error = %e,
                        "RequestVote RPC failed"
                    );
                }
            },
            RpcReplyEvent::Append {
                from_peer,
                rpc_id,
                req_term,
                resp,
            } => {
                if self
                    .in_flight
                    .get(&from_peer)
                    .is_some_and(|(id, _)| *id == rpc_id)
                {
                    self.in_flight.remove(&from_peer);
                }
                match resp {
                    Ok(r) => self.on_append_reply(from_peer, req_term, r).await,
                    Err(e) => {
                        trace!(
                            group_id = self.group_id,
                            node_id = self.node_id,
                            from_peer,
                            error = %e,
                            "AppendEntries RPC failed"
                        );
                    }
                }
            }
            RpcReplyEvent::Snapshot {
                from_peer,
                rpc_id,
                req_term,
                last_included_index,
                resp,
            } => {
                if self
                    .in_flight
                    .get(&from_peer)
                    .is_some_and(|(id, _)| *id == rpc_id)
                {
                    self.in_flight.remove(&from_peer);
                }
                match resp {
                    Ok(r) => {
                        self.on_snapshot_reply(from_peer, req_term, last_included_index, r)
                            .await
                    }
                    Err(e) => {
                        trace!(
                            group_id = self.group_id,
                            node_id = self.node_id,
                            from_peer,
                            error = %e,
                            "InstallSnapshot RPC failed"
                        );
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Elections & Role Transitions
    // -----------------------------------------------------------------------

    async fn start_election(&mut self) {
        let new_term = self.storage.current_term() + 1;
        if let Err(e) = self
            .storage
            .persist_term_and_vote(new_term, Some(self.node_id))
            .await
        {
            error!(
                group_id = self.group_id,
                node_id = self.node_id,
                error = %e,
                "failed to persist term/vote when starting election"
            );
            self.reset_election_deadline();
            return;
        }

        self.role = RaftRole::Candidate;
        self.set_leader(None);
        self.votes_received.clear();
        self.votes_received.insert(self.node_id);
        self.reset_election_deadline();
        self.publish_status();

        debug!(
            group_id = self.group_id,
            node_id = self.node_id,
            term = new_term,
            last_log_index = self.storage.last_log_index(),
            last_log_term = self.storage.last_log_term(),
            "starting Raft election"
        );

        // Single-node cluster achieves quorum immediately.
        if self.votes_received.len() >= self.quorum {
            self.become_leader().await;
            return;
        }

        let req = RequestVoteReq {
            group_id: self.group_id,
            term: new_term,
            candidate_id: self.node_id,
            last_log_index: self.storage.last_log_index(),
            last_log_term: self.storage.last_log_term(),
        };

        for &peer_id in &self.remote_peers {
            let transport = Arc::clone(&self.transport);
            let event_tx = self.event_tx.clone();
            let req_clone = req.clone();
            tokio::spawn(async move {
                let res = transport
                    .send_rpc(peer_id, WireRequest::RequestVote(req_clone), RAFT_RPC_TIMEOUT)
                    .await
                    .and_then(|resp| match resp {
                        WireResponse::RequestVote(r) => Ok(r),
                        WireResponse::Error(msg) => Err(RustMqError::Protocol(msg)),
                        other => Err(RustMqError::Protocol(format!(
                            "unexpected response to RequestVote: {other:?}"
                        ))),
                    });
                let _ = event_tx.send(RpcReplyEvent::Vote {
                    from_peer: peer_id,
                    req_term: new_term,
                    resp: res,
                });
            });
        }
    }

    async fn on_request_vote(&mut self, req: RequestVoteReq) -> RequestVoteResp {
        let mut current_term = self.storage.current_term();
        if !self.is_member || !self.peer_ids.contains(&req.candidate_id) {
            return RequestVoteResp {
                term: current_term,
                vote_granted: false,
            };
        }
        if req.term < current_term {
            return RequestVoteResp {
                term: current_term,
                vote_granted: false,
            };
        }

        if req.term > current_term {
            if let Err(e) = self.become_follower(req.term, None).await {
                error!(
                    group_id = self.group_id,
                    error = %e,
                    "failed to persist higher term in RequestVote"
                );
                return RequestVoteResp {
                    term: self.storage.current_term(),
                    vote_granted: false,
                };
            }
            current_term = self.storage.current_term();
        }

        // Exact Raft Section 5.4.1 log up-to-date comparison.
        let my_last_term = self.storage.last_log_term();
        let my_last_index = self.storage.last_log_index();
        let log_up_to_date = req.last_log_term > my_last_term
            || (req.last_log_term == my_last_term && req.last_log_index >= my_last_index);

        let can_vote = self.storage.voted_for().is_none()
            || self.storage.voted_for() == Some(req.candidate_id);

        if can_vote && log_up_to_date {
            if let Err(e) = self
                .storage
                .persist_term_and_vote(current_term, Some(req.candidate_id))
                .await
            {
                error!(
                    group_id = self.group_id,
                    error = %e,
                    "failed to persist vote grant"
                );
                return RequestVoteResp {
                    term: current_term,
                    vote_granted: false,
                };
            }
            self.reset_election_deadline();
            self.publish_status();
            debug!(
                group_id = self.group_id,
                node_id = self.node_id,
                term = current_term,
                candidate = req.candidate_id,
                "granted RequestVote"
            );
            RequestVoteResp {
                term: current_term,
                vote_granted: true,
            }
        } else {
            RequestVoteResp {
                term: current_term,
                vote_granted: false,
            }
        }
    }

    async fn on_vote_reply(&mut self, from_peer: u64, req_term: u64, resp: RequestVoteResp) {
        if self.removed_peers.contains(&from_peer) || !self.remote_peers.contains(&from_peer) {
            return;
        }
        if resp.term > self.storage.current_term() {
            let _ = self.become_follower(resp.term, None).await;
            return;
        }
        if self.role != RaftRole::Candidate || req_term != self.storage.current_term() {
            return;
        }
        if resp.vote_granted {
            self.votes_received.insert(from_peer);
            if self.votes_received.len() >= self.quorum {
                self.become_leader().await;
            }
        }
    }

    async fn become_leader(&mut self) {
        let term = self.storage.current_term();
        self.role = RaftRole::Leader;
        self.set_leader(Some(self.node_id));
        self.in_flight.clear();
        self.needs_replicate.clear();

        // Append a Raft Section 5.4.2 / Section 8 NoOp entry in the new term so entries from
        // previous terms can be committed promptly without waiting for a new client proposal.
        let noop_index = self.storage.last_log_index() + 1;
        let noop_entry = LogEntry {
            index: noop_index,
            term,
            kind: LogEntryKind::NoOp,
            payload: Vec::new(),
        };
        if let Err(e) = self.storage.append_entry(noop_entry).await {
            error!(
                group_id = self.group_id,
                node_id = self.node_id,
                error = %e,
                "failed to append leader NoOp entry; stepping down"
            );
            let _ = self.become_follower(term, None).await;
            return;
        }

        let next_idx = self.storage.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &peer in &self.remote_peers {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }

        info!(
            group_id = self.group_id,
            node_id = self.node_id,
            term,
            noop_index,
            "elected Raft leader"
        );

        self.advance_leader_commit().await;
        self.publish_status();
        self.broadcast_append_entries(true);
        self.heartbeat_deadline = TokioInstant::now() + HEARTBEAT_INTERVAL;
    }

    async fn become_follower(&mut self, new_term: u64, leader_id: Option<u64>) -> Result<()> {
        let current_term = self.storage.current_term();
        let next_vote = if new_term > current_term {
            None
        } else {
            self.storage.voted_for()
        };
        let target_term = new_term.max(current_term);
        self.storage.persist_term_and_vote(target_term, next_vote).await?;

        let was_leader = self.role == RaftRole::Leader;
        self.role = RaftRole::Follower;
        self.votes_received.clear();
        self.in_flight.clear();
        self.needs_replicate.clear();
        self.set_leader(leader_id);
        self.reset_election_deadline();

        if was_leader {
            self.fail_pending_not_leader(leader_id);
            self.resolve_transfer_waiters();
        }
        self.publish_status();
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Proposals & Log Replication
    // -----------------------------------------------------------------------

    async fn on_propose(
        &mut self,
        payload: Vec<u8>,
        reply: oneshot::Sender<std::result::Result<u64, ProposeError>>,
    ) {
        if self.role != RaftRole::Leader {
            let _ = reply.send(Err(ProposeError::NotLeader {
                group_id: self.group_id,
                leader_id: self.leader_id,
            }));
            return;
        }

        let term = self.storage.current_term();
        let index = self.storage.last_log_index() + 1;
        let entry = LogEntry {
            index,
            term,
            kind: LogEntryKind::Normal,
            payload,
        };

        if let Err(e) = self.storage.append_entry(entry).await {
            let _ = reply.send(Err(ProposeError::Other(e)));
            return;
        }

        self.pending_proposals.insert(
            index,
            PendingProposal {
                term,
                deadline: Instant::now() + PROPOSE_COMMIT_TIMEOUT,
                reply,
            },
        );

        self.advance_leader_commit().await;
        self.publish_status();
        self.broadcast_append_entries(false);
    }

    async fn on_propose_config_change(
        &mut self,
        change: MembershipChange,
        reply: oneshot::Sender<std::result::Result<u64, ProposeError>>,
    ) {
        if self.role != RaftRole::Leader {
            let _ = reply.send(Err(ProposeError::NotLeader {
                group_id: self.group_id,
                leader_id: self.leader_id,
            }));
            return;
        }

        let Some(mem_applier) = self.membership_applier.as_ref() else {
            let _ = reply.send(Err(ProposeError::Other(RustMqError::Config(format!(
                "raft group {} does not support membership changes",
                self.group_id
            )))));
            return;
        };

        // Raft Section 4.1 single-server safety: allow at most one uncommitted config change in flight.
        if self.uncommitted_config_index > self.commit_index
            && self
                .storage
                .entry_at(self.uncommitted_config_index)
                .is_some_and(|e| e.kind == LogEntryKind::ConfigChange)
        {
            let _ = reply.send(Err(ProposeError::ConfigChangeInProgress));
            return;
        }

        let mut next_peers = mem_applier.current_peers();
        normalize_peers(&mut next_peers);

        match &change {
            MembershipChange::AddNode(peer) => {
                if peer.id == 0 {
                    let _ = reply.send(Err(ProposeError::Other(RustMqError::Config(
                        "peer.id must be >= 1".into(),
                    ))));
                    return;
                }
                if let Some(conflict) = next_peers
                    .iter()
                    .find(|p| p.id != peer.id && p.addr == peer.addr)
                {
                    let _ = reply.send(Err(ProposeError::Other(RustMqError::Config(format!(
                        "peer addr {} is already assigned to node {}",
                        peer.addr, conflict.id
                    )))));
                    return;
                }
                if let Some(existing) = next_peers.iter_mut().find(|p| p.id == peer.id) {
                    if existing.addr == peer.addr {
                        // Already present with identical address; idempotent success.
                        let _ = reply.send(Ok(self.last_applied));
                        return;
                    }
                    existing.addr = peer.addr;
                } else {
                    next_peers.push(peer.clone());
                }
                normalize_peers(&mut next_peers);
            }
            MembershipChange::RemoveNode(target_id) => {
                if *target_id == 0 {
                    let _ = reply.send(Err(ProposeError::Other(RustMqError::Config(
                        "node_id must be >= 1".into(),
                    ))));
                    return;
                }
                if !next_peers.iter().any(|p| p.id == *target_id) {
                    let _ = reply.send(Err(ProposeError::Other(RustMqError::Config(format!(
                        "cluster node {target_id} is not an active member"
                    )))));
                    return;
                }
                if next_peers.len() <= 1 {
                    let _ = reply.send(Err(ProposeError::Other(RustMqError::Config(
                        "cannot remove the last remaining node from cluster".into(),
                    ))));
                    return;
                }
                next_peers.retain(|p| p.id != *target_id);
            }
        }

        let cfg_entry = ConfigChangeEntry {
            change,
            peers: next_peers,
        };
        let payload = match serde_json::to_vec(&cfg_entry) {
            Ok(bytes) => bytes,
            Err(e) => {
                let _ = reply.send(Err(ProposeError::Other(RustMqError::Protocol(format!(
                    "failed to encode ConfigChange entry: {e}"
                )))));
                return;
            }
        };

        let term = self.storage.current_term();
        let index = self.storage.last_log_index() + 1;
        let entry = LogEntry {
            index,
            term,
            kind: LogEntryKind::ConfigChange,
            payload,
        };

        if let Err(e) = self.storage.append_entry(entry).await {
            let _ = reply.send(Err(ProposeError::Other(e)));
            return;
        }

        self.uncommitted_config_index = index;
        self.pending_proposals.insert(
            index,
            PendingProposal {
                term,
                deadline: Instant::now() + PROPOSE_COMMIT_TIMEOUT,
                reply,
            },
        );

        self.advance_leader_commit().await;
        self.publish_status();
        self.broadcast_append_entries(false);
    }

    /// Updates live peer set & quorum. Returns `true` if this node is a Candidate that now meets
    /// quorum and should transition to Leader (handled by caller to avoid async recursion).
    async fn apply_peer_set_update(&mut self, mut new_peer_ids: Vec<u64>) -> bool {
        new_peer_ids.sort_unstable();
        new_peer_ids.dedup();

        let old_set: HashSet<u64> = self.peer_ids.iter().copied().collect();
        let new_set: HashSet<u64> = new_peer_ids.iter().copied().collect();

        for &old_id in &old_set {
            if !new_set.contains(&old_id) {
                self.removed_peers.insert(old_id);
            }
        }
        for &new_id in &new_set {
            self.removed_peers.remove(&new_id);
        }

        let added_peers: Vec<u64> = new_peer_ids
            .iter()
            .copied()
            .filter(|id| *id != self.node_id && !old_set.contains(id))
            .collect();
        let removed_peers: Vec<u64> = old_set
            .iter()
            .copied()
            .filter(|id| *id != self.node_id && !new_set.contains(id))
            .collect();

        let is_still_member = new_set.contains(&self.node_id);
        self.is_member = is_still_member;
        self.peer_ids = new_peer_ids;
        self.remote_peers = self
            .peer_ids
            .iter()
            .copied()
            .filter(|&id| id != self.node_id)
            .collect();
        self.quorum = (self.peer_ids.len() / 2) + 1;

        for peer_id in removed_peers {
            self.next_index.remove(&peer_id);
            self.match_index.remove(&peer_id);
            self.in_flight.remove(&peer_id);
            self.needs_replicate.remove(&peer_id);
            self.votes_received.remove(&peer_id);
        }

        if !is_still_member {
            let term = self.storage.current_term();
            if self.role != RaftRole::Follower {
                let _ = self.become_follower(term, None).await;
            } else if self.leader_id == Some(self.node_id) {
                self.set_leader(None);
                self.publish_status();
            }
            return false;
        }

        if let Some(lid) = self.leader_id
            && !new_set.contains(&lid)
        {
            self.set_leader(None);
            self.reset_election_deadline();
        }

        match self.role {
            RaftRole::Leader => {
                for peer_id in added_peers {
                    // Start newly joined peers at index 1 so they catch up full log or InstallSnapshot.
                    self.next_index.insert(peer_id, 1);
                    self.match_index.insert(peer_id, 0);
                    self.replicate_to_peer(peer_id, true);
                }
                false
            }
            RaftRole::Candidate => {
                self.votes_received.retain(|id| new_set.contains(id));
                self.votes_received.len() >= self.quorum
            }
            RaftRole::Follower => false,
        }
    }

    fn broadcast_append_entries(&mut self, force_heartbeat: bool) {
        if self.role != RaftRole::Leader {
            return;
        }
        let peers = self.remote_peers.clone();
        for peer_id in peers {
            self.replicate_to_peer(peer_id, force_heartbeat);
        }
    }

    fn replicate_to_peer(&mut self, peer_id: u64, force_heartbeat: bool) {
        if self.role != RaftRole::Leader {
            return;
        }
        let next_idx = *self
            .next_index
            .get(&peer_id)
            .unwrap_or(&(self.storage.last_log_index() + 1));
        let has_entries = next_idx <= self.storage.last_log_index();

        if self.in_flight.contains_key(&peer_id) {
            if has_entries {
                self.needs_replicate.insert(peer_id);
            }
            return;
        }

        if !force_heartbeat && !has_entries && !self.needs_replicate.remove(&peer_id) {
            return;
        }
        self.needs_replicate.remove(&peer_id);

        let term = self.storage.current_term();
        let snapshot_index = self.storage.snapshot_index();

        let rpc_id = self.next_rpc_id;
        self.next_rpc_id = self.next_rpc_id.wrapping_add(1);

        // Lagging follower needs InstallSnapshot because its next_index was compacted away.
        if next_idx <= snapshot_index {
            let snap_term = self.storage.snapshot_term();
            let group_id = self.group_id;
            let leader_id = self.node_id;
            let transport = Arc::clone(&self.transport);
            let event_tx = self.event_tx.clone();
            let load_fut = self.storage.load_snapshot_data_owned();

            let deadline = Instant::now() + INSTALL_SNAPSHOT_RPC_TIMEOUT + RAFT_RPC_TIMEOUT;
            self.in_flight.insert(peer_id, (rpc_id, deadline));
            tokio::spawn(async move {
                let res = match load_fut.await {
                    Ok(data) => {
                        let req = InstallSnapshotReq {
                            group_id,
                            term,
                            leader_id,
                            last_included_index: snapshot_index,
                            last_included_term: snap_term,
                            data,
                        };
                        transport
                            .send_rpc(
                                peer_id,
                                WireRequest::InstallSnapshot(req),
                                INSTALL_SNAPSHOT_RPC_TIMEOUT,
                            )
                            .await
                            .and_then(|resp| match resp {
                                WireResponse::InstallSnapshot(r) => Ok(r),
                                WireResponse::Error(msg) => Err(RustMqError::Protocol(msg)),
                                other => Err(RustMqError::Protocol(format!(
                                    "unexpected response to InstallSnapshot: {other:?}"
                                ))),
                            })
                    }
                    Err(e) => Err(e),
                };
                let _ = event_tx.send(RpcReplyEvent::Snapshot {
                    from_peer: peer_id,
                    rpc_id,
                    req_term: term,
                    last_included_index: snapshot_index,
                    resp: res,
                });
            });
            return;
        }

        let prev_log_index = next_idx - 1;
        let prev_log_term = self.storage.term_at(prev_log_index).unwrap_or(0);
        let entries = self.storage.entries_from(next_idx, MAX_ENTRIES_PER_APPEND);

        let req = AppendEntriesReq {
            group_id: self.group_id,
            term,
            leader_id: self.node_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        };

        self.in_flight
            .insert(peer_id, (rpc_id, Instant::now() + RAFT_RPC_TIMEOUT * 2));
        let transport = Arc::clone(&self.transport);
        let event_tx = self.event_tx.clone();

        tokio::spawn(async move {
            let res = transport
                .send_rpc(peer_id, WireRequest::AppendEntries(req), RAFT_RPC_TIMEOUT)
                .await
                .and_then(|resp| match resp {
                    WireResponse::AppendEntries(r) => Ok(r),
                    WireResponse::Error(msg) => Err(RustMqError::Protocol(msg)),
                    other => Err(RustMqError::Protocol(format!(
                        "unexpected response to AppendEntries: {other:?}"
                    ))),
                });
            let _ = event_tx.send(RpcReplyEvent::Append {
                from_peer: peer_id,
                rpc_id,
                req_term: term,
                resp: res,
            });
        });
    }

    async fn on_append_entries(&mut self, req: AppendEntriesReq) -> AppendEntriesResp {
        let current_term = self.storage.current_term();
        if req.term < current_term {
            return AppendEntriesResp {
                term: current_term,
                success: false,
                match_index: 0,
                conflict_index: 0,
                conflict_term: 0,
            };
        }

        if self.removed_peers.contains(&req.leader_id)
            || (!self.peer_ids.contains(&req.leader_id)
                && req.term <= current_term
                && self.peer_ids.len() > 1
                && self.storage.last_log_index() > 0)
        {
            return AppendEntriesResp {
                term: current_term,
                success: false,
                match_index: 0,
                conflict_index: 0,
                conflict_term: 0,
            };
        }

        self.reset_election_deadline();
        if req.term > current_term || self.role != RaftRole::Follower {
            if let Err(e) = self.become_follower(req.term, Some(req.leader_id)).await {
                error!(
                    group_id = self.group_id,
                    error = %e,
                    "failed to transition to follower on AppendEntries"
                );
                return AppendEntriesResp {
                    term: self.storage.current_term(),
                    success: false,
                    match_index: 0,
                    conflict_index: 0,
                    conflict_term: 0,
                };
            }
        } else {
            self.set_leader(Some(req.leader_id));
        }

        let current_term = self.storage.current_term();
        let snap_index = self.storage.snapshot_index();
        let snap_term = self.storage.snapshot_term();

        // Normalize entries if prev_log_index precedes our compacted snapshot.
        let (eff_prev_index, eff_prev_term, eff_entries): (u64, u64, &[LogEntry]) =
            if req.prev_log_index < snap_index {
                let last_req_index = req.prev_log_index + req.entries.len() as u64;
                if last_req_index <= snap_index {
                    self.publish_status();
                    return AppendEntriesResp {
                        term: current_term,
                        success: true,
                        match_index: snap_index,
                        conflict_index: 0,
                        conflict_term: 0,
                    };
                }
                let snap_pos = (snap_index - req.prev_log_index - 1) as usize;
                if req.entries[snap_pos].term != snap_term {
                    return AppendEntriesResp {
                        term: current_term,
                        success: false,
                        match_index: snap_index,
                        conflict_index: snap_index + 1,
                        conflict_term: 0,
                    };
                }
                (snap_index, snap_term, &req.entries[(snap_pos + 1)..])
            } else {
                (req.prev_log_index, req.prev_log_term, &req.entries)
            };

        // Log consistency check at eff_prev_index.
        let last_index = self.storage.last_log_index();
        if eff_prev_index > last_index {
            self.publish_status();
            return AppendEntriesResp {
                term: current_term,
                success: false,
                match_index: last_index,
                conflict_index: last_index + 1,
                conflict_term: 0,
            };
        }

        match self.storage.term_at(eff_prev_index) {
            Some(existing_term) if existing_term == eff_prev_term => {}
            Some(conflict_term) => {
                let conflict_index = self.storage.first_index_of_term(conflict_term);
                self.publish_status();
                return AppendEntriesResp {
                    term: current_term,
                    success: false,
                    match_index: 0,
                    conflict_index,
                    conflict_term,
                };
            }
            None => {
                self.publish_status();
                return AppendEntriesResp {
                    term: current_term,
                    success: false,
                    match_index: snap_index,
                    conflict_index: snap_index + 1,
                    conflict_term: 0,
                };
            }
        }

        // Find first conflicting or missing entry; never truncate matching suffix entries.
        let mut truncate_from: Option<u64> = None;
        let mut to_append: Vec<LogEntry> = Vec::new();
        for (i, entry) in eff_entries.iter().enumerate() {
            match self.storage.term_at(entry.index) {
                Some(existing_term) if existing_term == entry.term => continue,
                Some(_) => {
                    truncate_from = Some(entry.index);
                    to_append = eff_entries[i..].to_vec();
                    break;
                }
                None => {
                    to_append = eff_entries[i..].to_vec();
                    break;
                }
            }
        }

        if (truncate_from.is_some() || !to_append.is_empty())
            && let Err(e) = self.storage.truncate_and_append(truncate_from, to_append).await
        {
            error!(
                group_id = self.group_id,
                error = %e,
                "failed to persist AppendEntries to Raft WAL"
            );
            return AppendEntriesResp {
                term: current_term,
                success: false,
                match_index: self.storage.last_log_index(),
                conflict_index: self.storage.last_log_index() + 1,
                conflict_term: 0,
            };
        }

        let verified_end = eff_prev_index + eff_entries.len() as u64;
        if req.leader_commit > self.commit_index {
            let new_commit = req
                .leader_commit
                .min(verified_end)
                .min(self.storage.last_log_index());
            if new_commit > self.commit_index {
                self.commit_index = new_commit;
                self.apply_committed_entries().await;
            }
        }

        self.publish_status();
        AppendEntriesResp {
            term: current_term,
            success: true,
            match_index: verified_end,
            conflict_index: 0,
            conflict_term: 0,
        }
    }

    async fn on_append_reply(&mut self, from_peer: u64, req_term: u64, resp: AppendEntriesResp) {
        if self.removed_peers.contains(&from_peer) || !self.remote_peers.contains(&from_peer) {
            return;
        }
        if resp.term > self.storage.current_term() {
            let _ = self.become_follower(resp.term, None).await;
            return;
        }
        if self.role != RaftRole::Leader || req_term != self.storage.current_term() {
            return;
        }

        if resp.success {
            let entry = self.match_index.entry(from_peer).or_insert(0);
            if resp.match_index > *entry {
                *entry = resp.match_index;
            }
            let updated_match = *entry;
            let next = self.next_index.entry(from_peer).or_insert(1);
            if updated_match + 1 > *next {
                *next = updated_match + 1;
            }

            let commit_advanced = self.advance_leader_commit().await;
            self.publish_status();

            if commit_advanced {
                // Immediately notify all peers of updated commit_index so followers apply promptly.
                self.broadcast_append_entries(true);
            } else if *self.next_index.get(&from_peer).unwrap_or(&1) <= self.storage.last_log_index()
                || self.needs_replicate.contains(&from_peer)
            {
                self.replicate_to_peer(from_peer, false);
            }
        } else {
            // Fast backtracking per Raft Section 5.3.
            let new_next = if resp.conflict_term != 0 {
                if let Some(last_of_term) = self.storage.last_index_of_term(resp.conflict_term) {
                    last_of_term + 1
                } else {
                    resp.conflict_index.max(1)
                }
            } else if resp.conflict_index > 0 {
                resp.conflict_index
            } else {
                self.next_index
                    .get(&from_peer)
                    .copied()
                    .unwrap_or(1)
                    .saturating_sub(1)
                    .max(1)
            };
            self.next_index.insert(from_peer, new_next);
            self.replicate_to_peer(from_peer, true);
        }
    }

    /// Strict Raft Section 5.4.2 quorum commit rule:
    /// Only advances `commit_index` to an index replicated on a strict majority whose term == `current_term`.
    async fn advance_leader_commit(&mut self) -> bool {
        let mut any_advanced = false;
        loop {
            if self.role != RaftRole::Leader || !self.is_member {
                break;
            }
            let mut matched: Vec<u64> = Vec::with_capacity(self.remote_peers.len() + 1);
            matched.push(self.storage.last_log_index());
            for &peer in &self.remote_peers {
                matched.push(*self.match_index.get(&peer).unwrap_or(&0));
            }
            matched.sort_unstable_by(|a, b| b.cmp(a));
            let quorum_match = matched[self.quorum - 1];

            if quorum_match > self.commit_index
                && self.storage.term_at(quorum_match) == Some(self.storage.current_term())
            {
                self.commit_index = quorum_match;
                any_advanced = true;
                self.apply_committed_entries().await;
            } else {
                break;
            }
        }
        any_advanced
    }

    async fn deliver_pending_snapshot(&mut self, applier: &Arc<dyn StateMachineApplier>) -> bool {
        let snap_idx = self.storage.snapshot_index();
        if snap_idx <= self.delivered_snapshot_index || self.delivered_index >= snap_idx {
            return true;
        }
        match self.storage.load_snapshot_data().await {
            Ok(data) => {
                if let Err(e) = applier.apply_snapshot(self.group_id, snap_idx, &data) {
                    error!(
                        group_id = self.group_id,
                        node_id = self.node_id,
                        index = snap_idx,
                        error = %e,
                        "state machine apply_snapshot failed during applier catch-up"
                    );
                }
                self.delivered_snapshot_index = snap_idx;
                self.delivered_index = self.delivered_index.max(snap_idx);
                true
            }
            Err(e) => {
                error!(
                    group_id = self.group_id,
                    error = %e,
                    "failed to load snapshot data during applier catch-up"
                );
                false
            }
        }
    }

    async fn on_applier_registered(&mut self) {
        if self.appliers.get(self.group_id).is_none() {
            return;
        }
        self.apply_committed_entries().await;
        self.publish_status();
    }

    async fn apply_committed_entries(&mut self) {
        let applier = self.appliers.get(self.group_id);
        if let Some(ref sm) = applier
            && !self.deliver_pending_snapshot(sm).await
        {
            return;
        }
        let start_from = if applier.is_some() {
            self.delivered_index
        } else {
            self.last_applied
        };

        let mut cursor = start_from;
        while cursor < self.commit_index {
            let next_idx = cursor + 1;
            let Some(entry) = self.storage.entry_at(next_idx).cloned() else {
                cursor = next_idx;
                self.last_applied = self.last_applied.max(next_idx);
                let _ = self.applied_watch_tx.send(self.last_applied);
                if applier.is_some() {
                    self.delivered_index = self.delivered_index.max(next_idx);
                }
                continue;
            };

            let mut pending_peer_update: Option<Vec<u64>> = None;
            let apply_res = match entry.kind {
                LogEntryKind::Normal => {
                    if let Some(sm) = &applier {
                        sm.apply(self.group_id, entry.index, &entry.payload)
                    } else {
                        Ok(())
                    }
                }
                LogEntryKind::NoOp => Ok(()),
                LogEntryKind::ConfigChange => {
                    if entry.index <= self.applied_config_index {
                        Ok(())
                    } else {
                        match serde_json::from_slice::<ConfigChangeEntry>(&entry.payload) {
                            Ok(cfg_entry) => {
                                let new_peer_ids: Vec<u64> =
                                    cfg_entry.peers.iter().map(|p| p.id).collect();
                                let removing_self = !new_peer_ids.contains(&self.node_id);

                                // If Leader is removing itself, broadcast leader_commit to surviving
                                // peers before stepping down so they commit the removal promptly.
                                if self.role == RaftRole::Leader && removing_self {
                                    self.broadcast_append_entries(true);
                                }

                                let res = if let Some(mem_applier) = &self.membership_applier {
                                    mem_applier
                                        .apply_config_change(entry.index, &cfg_entry)
                                        .await
                                } else {
                                    Ok(())
                                };

                                if res.is_ok() {
                                    self.applied_config_index = entry.index;
                                    pending_peer_update = Some(new_peer_ids);
                                }
                                res
                            }
                            Err(e) => Err(RustMqError::StorageCorrupt(format!(
                                "corrupt Raft ConfigChange entry at index {}: {e}",
                                entry.index
                            ))),
                        }
                    }
                }
            };

            if let Err(ref e) = apply_res {
                error!(
                    group_id = self.group_id,
                    node_id = self.node_id,
                    index = entry.index,
                    error = %e,
                    "state machine applier returned error"
                );
            }

            // Take the completed proposal BEFORE apply_peer_set_update so self-removal step-down
            // does not fail the very RemoveNode proposal that just committed!
            let completed_proposal = self.pending_proposals.remove(&next_idx);

            if let Some(new_peer_ids) = pending_peer_update {
                let _ = self.apply_peer_set_update(new_peer_ids).await;
            }

            cursor = next_idx;
            self.last_applied = self.last_applied.max(next_idx);
            if applier.is_some() {
                self.delivered_index = self.delivered_index.max(next_idx);
            }
            self.publish_status();
            let _ = self.applied_watch_tx.send(self.last_applied);

            if let Some(pending) = completed_proposal {
                let response = if pending.term != entry.term {
                    Err(ProposeError::NotLeader {
                        group_id: self.group_id,
                        leader_id: self.leader_id,
                    })
                } else {
                    match apply_res {
                        Ok(()) => Ok(next_idx),
                        Err(e) => Err(ProposeError::Other(e)),
                    }
                };
                let _ = pending.reply.send(response);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Snapshots (InstallSnapshot & Compaction)
    // -----------------------------------------------------------------------

    async fn on_create_snapshot(&mut self, last_included_index: u64, data: Vec<u8>) -> Result<()> {
        if last_included_index == 0 || last_included_index > self.commit_index {
            return Err(RustMqError::Config(format!(
                "cannot snapshot uncommitted index {last_included_index} (commit_index={})",
                self.commit_index
            )));
        }
        if last_included_index <= self.storage.snapshot_index() {
            return Ok(());
        }
        let term = self.storage.term_at(last_included_index).ok_or_else(|| {
            RustMqError::StorageCorrupt(format!(
                "missing term for snapshot index {last_included_index} in group {}",
                self.group_id
            ))
        })?;
        self.storage
            .install_snapshot(last_included_index, term, data)
            .await?;
        self.publish_status();
        Ok(())
    }

    async fn on_install_snapshot(&mut self, req: InstallSnapshotReq) -> InstallSnapshotResp {
        let current_term = self.storage.current_term();
        if req.term < current_term {
            return InstallSnapshotResp { term: current_term };
        }
        if self.removed_peers.contains(&req.leader_id)
            || (!self.peer_ids.contains(&req.leader_id)
                && req.term <= current_term
                && self.peer_ids.len() > 1
                && self.storage.last_log_index() > 0)
        {
            return InstallSnapshotResp { term: current_term };
        }

        self.reset_election_deadline();
        if req.term > current_term || self.role != RaftRole::Follower {
            if let Err(e) = self.become_follower(req.term, Some(req.leader_id)).await {
                error!(
                    group_id = self.group_id,
                    error = %e,
                    "failed to step down on InstallSnapshot"
                );
                return InstallSnapshotResp {
                    term: self.storage.current_term(),
                };
            }
        } else {
            self.set_leader(Some(req.leader_id));
        }

        let current_term = self.storage.current_term();
        if req.last_included_index <= self.commit_index
            || req.last_included_index <= self.storage.snapshot_index()
        {
            self.publish_status();
            return InstallSnapshotResp { term: current_term };
        }

        let snap_data = req.data;
        if let Err(e) = self
            .storage
            .install_snapshot(req.last_included_index, req.last_included_term, snap_data.clone())
            .await
        {
            error!(
                group_id = self.group_id,
                error = %e,
                "failed to persist InstallSnapshot"
            );
            return InstallSnapshotResp { term: current_term };
        }

        if let Some(applier) = self.appliers.get(self.group_id) {
            if let Err(e) =
                applier.apply_snapshot(self.group_id, req.last_included_index, &snap_data)
            {
                error!(
                    group_id = self.group_id,
                    index = req.last_included_index,
                    error = %e,
                    "state machine apply_snapshot failed"
                );
            }
            self.delivered_snapshot_index = self
                .delivered_snapshot_index
                .max(req.last_included_index);
            self.delivered_index = self.delivered_index.max(req.last_included_index);
        }

        self.commit_index = self.commit_index.max(req.last_included_index);
        self.last_applied = self.last_applied.max(req.last_included_index);
        let _ = self.applied_watch_tx.send(self.last_applied);
        self.publish_status();
        InstallSnapshotResp { term: current_term }
    }

    async fn on_snapshot_reply(
        &mut self,
        from_peer: u64,
        req_term: u64,
        last_included_index: u64,
        resp: InstallSnapshotResp,
    ) {
        if self.removed_peers.contains(&from_peer) || !self.remote_peers.contains(&from_peer) {
            return;
        }
        if resp.term > self.storage.current_term() {
            let _ = self.become_follower(resp.term, None).await;
            return;
        }
        if self.role != RaftRole::Leader || req_term != self.storage.current_term() {
            return;
        }

        let entry = self.match_index.entry(from_peer).or_insert(0);
        if last_included_index > *entry {
            *entry = last_included_index;
        }
        let next = self.next_index.entry(from_peer).or_insert(1);
        if last_included_index + 1 > *next {
            *next = last_included_index + 1;
        }

        if self.advance_leader_commit().await {
            self.broadcast_append_entries(true);
        }
        self.publish_status();
        if *self.next_index.get(&from_peer).unwrap_or(&1) <= self.storage.last_log_index() {
            self.replicate_to_peer(from_peer, false);
        }
    }

    // -----------------------------------------------------------------------
    // Graceful Leadership Transfer (TimeoutNow)
    // -----------------------------------------------------------------------

    fn on_transfer_leadership(&mut self, reply: oneshot::Sender<Result<()>>) {
        if self.role != RaftRole::Leader || self.remote_peers.is_empty() {
            let _ = reply.send(Ok(()));
            return;
        }

        // Select the most up-to-date connected follower as transfer target.
        let target = self
            .remote_peers
            .iter()
            .copied()
            .max_by_key(|&peer| {
                let m = *self.match_index.get(&peer).unwrap_or(&0);
                let conn = u8::from(self.transport.is_peer_connected(peer));
                (m, conn)
            });

        let Some(target_peer) = target else {
            let _ = reply.send(Ok(()));
            return;
        };

        self.transfer_waiters.push(reply);

        let req = TimeoutNowReq {
            group_id: self.group_id,
            term: self.storage.current_term(),
            leader_id: self.node_id,
        };
        let transport = Arc::clone(&self.transport);
        let group_id = self.group_id;
        let node_id = self.node_id;

        info!(
            group_id,
            from_leader = node_id,
            target_peer,
            term = req.term,
            "initiating graceful leadership transfer via TimeoutNow"
        );

        tokio::spawn(async move {
            let res = transport
                .send_rpc(target_peer, WireRequest::TimeoutNow(req), RAFT_RPC_TIMEOUT)
                .await;
            if let Err(e) = res {
                warn!(
                    group_id,
                    target_peer,
                    error = %e,
                    "TimeoutNow RPC failed during leadership transfer"
                );
            }
        });
    }

    async fn on_timeout_now(&mut self, req: TimeoutNowReq) -> TimeoutNowResp {
        let current_term = self.storage.current_term();
        if !self.is_member || !self.peer_ids.contains(&req.leader_id) || req.term < current_term {
            return TimeoutNowResp {
                term: current_term,
                accepted: false,
            };
        }

        if req.term > current_term
            && let Err(e) = self.become_follower(req.term, Some(req.leader_id)).await
        {
            error!(
                group_id = self.group_id,
                error = %e,
                "failed to update term on TimeoutNow"
            );
            return TimeoutNowResp {
                term: self.storage.current_term(),
                accepted: false,
            };
        }

        info!(
            group_id = self.group_id,
            node_id = self.node_id,
            from_leader = req.leader_id,
            term = self.storage.current_term(),
            "received TimeoutNow; starting immediate election"
        );
        self.start_election().await;
        TimeoutNowResp {
            term: self.storage.current_term(),
            accepted: true,
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    fn set_leader(&mut self, leader_id: Option<u64>) {
        if self.leader_id != leader_id {
            self.leader_id = leader_id;
            let _ = self.leader_watch_tx.send(leader_id);
        }
    }

    fn reset_election_deadline(&mut self) {
        let ms = rand::rng().random_range(ELECTION_TIMEOUT_MIN_MS..=ELECTION_TIMEOUT_MAX_MS);
        self.election_deadline = TokioInstant::now() + Duration::from_millis(ms);
    }

    fn publish_status(&self) {
        let mut st = self.status.write();
        st.role = self.role;
        st.term = self.storage.current_term();
        st.leader_id = self.leader_id;
        st.commit_index = self.commit_index;
        st.applied_index = self.last_applied;
        st.last_log_index = self.storage.last_log_index();
        st.last_log_term = self.storage.last_log_term();
        st.snapshot_index = self.storage.snapshot_index();
    }

    fn fail_pending_not_leader(&mut self, leader_id: Option<u64>) {
        let pending = std::mem::take(&mut self.pending_proposals);
        for (_, p) in pending {
            let _ = p.reply.send(Err(ProposeError::NotLeader {
                group_id: self.group_id,
                leader_id,
            }));
        }
    }

    fn fail_all_pending(&mut self, err: RustMqError) {
        let msg = err.to_string();
        let pending = std::mem::take(&mut self.pending_proposals);
        for (_, p) in pending {
            let _ = p
                .reply
                .send(Err(ProposeError::Other(RustMqError::Shutdown(msg.clone()))));
        }
    }

    fn expire_stale_proposals(&mut self) {
        let now = Instant::now();
        let expired: Vec<u64> = self
            .pending_proposals
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(&idx, _)| idx)
            .collect();
        for idx in expired {
            if let Some(p) = self.pending_proposals.remove(&idx) {
                let _ = p.reply.send(Err(ProposeError::Other(RustMqError::Io(
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!(
                            "proposal at index {idx} in raft group {} timed out waiting for quorum",
                            self.group_id
                        ),
                    ),
                ))));
            }
        }
    }

    fn expire_stale_in_flight(&mut self) {
        let now = Instant::now();
        self.in_flight.retain(|_, (_, deadline)| now < *deadline);
    }

    fn resolve_transfer_waiters(&mut self) {
        for tx in self.transfer_waiters.drain(..) {
            let _ = tx.send(Ok(()));
        }
    }
}

/// Computes a slightly staggered initial election timeout based on `(group_id + node_id)`
/// so Shard Leaders spread naturally across nodes in a multi-node cluster without split votes.
fn initial_election_delay(group_id: u32, node_id: u64, sorted_peers: &[u64]) -> Duration {
    let n = sorted_peers.len();
    if n <= 1 {
        return Duration::from_millis(5);
    }
    let rank = sorted_peers
        .iter()
        .position(|&id| id == node_id)
        .unwrap_or(0);
    let slot = (group_id as usize + rank) % n;
    let mut rng = rand::rng();
    if slot == 0 {
        Duration::from_millis(rng.random_range(110..=160))
    } else {
        let base = 310 + (slot as u64) * 85;
        Duration::from_millis(base + rng.random_range(0..=55))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use parking_lot::Mutex;
    use rustmq_config::StorageConfig;
    use rustmq_storage::RedbKvStore;
    use tempfile::tempdir;

    use super::*;
    use crate::transport::{DispatchFuture, RpcDispatcher};

    struct NoopDispatcher;
    impl RpcDispatcher for NoopDispatcher {
        fn dispatch(self: Arc<Self>, _req: WireRequest) -> DispatchFuture {
            Box::pin(async { WireResponse::Error("noop".into()) })
        }
    }

    #[derive(Default)]
    struct RecordingApplier {
        events: Mutex<Vec<String>>,
    }

    impl StateMachineApplier for RecordingApplier {
        fn apply(&self, _group_id: u32, index: u64, payload: &[u8]) -> Result<()> {
            self.events.lock().push(format!(
                "apply:{index}:{}",
                String::from_utf8_lossy(payload)
            ));
            Ok(())
        }

        fn apply_snapshot(&self, _group_id: u32, index: u64, data: &[u8]) -> Result<()> {
            self.events.lock().push(format!(
                "snap:{index}:{}",
                String::from_utf8_lossy(data)
            ));
            Ok(())
        }
    }

    #[tokio::test]
    async fn applier_receives_snapshot_when_append_entries_runs_before_registration_notice() {
        let dir = tempdir().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-1");
        let storage_cfg = StorageConfig::default();

        // Pre-populate storage with a snapshot at index 5 (term 1) and no entries.
        {
            let mut st =
                RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            st.install_snapshot(5, 1, b"snap-5".to_vec()).await.unwrap();
            st.close().await.unwrap();
        }

        let st = RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let (transport, listener) =
            RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
                .await
                .unwrap();
        transport.start_server(listener, Arc::new(NoopDispatcher));
        let appliers = Arc::new(ApplierRegistry::new());
        let handle = RaftGroupHandle::spawn(
            1,
            2,
            vec![1, 2, 3],
            st,
            Arc::clone(&transport),
            Arc::clone(&appliers),
        );

        // Register the applier in the shared registry WITHOUT calling notify_applier_registered()
        // yet — simulating the race where an AppendEntries RPC beats GroupCommand::ApplierRegistered.
        let rec = Arc::new(RecordingApplier::default());
        appliers.register_group(1, Arc::clone(&rec) as Arc<dyn StateMachineApplier>);

        let resp = handle
            .handle_append_entries(AppendEntriesReq {
                group_id: 1,
                term: 2,
                leader_id: 1,
                prev_log_index: 5,
                prev_log_term: 1,
                entries: vec![LogEntry {
                    index: 6,
                    term: 2,
                    kind: LogEntryKind::Normal,
                    payload: b"entry-6".to_vec(),
                }],
                leader_commit: 6,
            })
            .await;
        assert!(resp.success);
        handle
            .wait_for_applied(6, Duration::from_secs(2))
            .await
            .unwrap();

        let events = rec.events.lock().clone();
        assert_eq!(
            events,
            vec!["snap:5:snap-5".to_string(), "apply:6:entry-6".to_string()]
        );

        handle.shutdown().await.unwrap();
        transport.shutdown().await;
    }
}
