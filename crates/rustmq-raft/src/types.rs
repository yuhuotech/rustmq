use std::net::SocketAddr;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_config::{ClusterMode, PeerConfig};
use serde::{Deserialize, Serialize};

/// Reserved Raft group ID for the cluster-wide metadata consensus group.
pub const METADATA_GROUP_ID: u32 = 0;

/// Maximum wire frame body size (64 MiB) to protect against malformed frames or OOM.
pub const MAX_WIRE_FRAME_SIZE: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LogEntryKind {
    Normal = 0,
    NoOp = 1,
    ConfigChange = 2,
}

impl LogEntryKind {
    pub fn from_u8(val: u8) -> Result<Self> {
        match val {
            0 => Ok(Self::Normal),
            1 => Ok(Self::NoOp),
            2 => Ok(Self::ConfigChange),
            other => Err(RustMqError::StorageCorrupt(format!(
                "invalid Raft log entry kind: {other}"
            ))),
        }
    }
}

/// Dynamic online cluster membership mutation replicated through Metadata Raft Group (group 0).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MembershipChange {
    AddNode(PeerConfig),
    RemoveNode(u64),
}

/// Replicated payload stored inside a `LogEntryKind::ConfigChange` entry.
/// Carries both the requested mutation and the resulting authoritative peer set so newly joined
/// nodes converge onto the complete cluster topology immediately on commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigChangeEntry {
    pub change: MembershipChange,
    pub peers: Vec<PeerConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub kind: LogEntryKind,
    pub payload: Vec<u8>,
}

/// Persistent Raft hard-state stored atomically in `RedbKvStore` (`KvNamespace::MetaCluster`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftMeta {
    pub current_term: u64,
    pub voted_for: Option<u64>,
    pub snapshot_index: u64,
    pub snapshot_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftGroupStatus {
    pub group_id: u32,
    pub role: RaftRole,
    pub term: u64,
    pub leader_id: Option<u64>,
    pub commit_index: u64,
    pub applied_index: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
    pub snapshot_index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerStatus {
    pub id: u64,
    pub addr: SocketAddr,
    pub is_self: bool,
    pub connected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub node_id: u64,
    pub mode: ClusterMode,
    pub metadata_group: RaftGroupStatus,
    pub shard_groups: Vec<RaftGroupStatus>,
    pub peers: Vec<PeerStatus>,
}

// ---------------------------------------------------------------------------
// Raft & Internal Forwarding RPC Types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteReq {
    pub group_id: u32,
    pub term: u64,
    pub candidate_id: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteResp {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesReq {
    pub group_id: u32,
    pub term: u64,
    pub leader_id: u64,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesResp {
    pub term: u64,
    pub success: bool,
    pub match_index: u64,
    pub conflict_index: u64,
    pub conflict_term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallSnapshotReq {
    pub group_id: u32,
    pub term: u64,
    pub leader_id: u64,
    pub last_included_index: u64,
    pub last_included_term: u64,
    /// Authoritative cluster peer list captured with Metadata Group 0 snapshots (empty for data shards).
    pub peers: Vec<PeerConfig>,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallSnapshotResp {
    pub term: u64,
    pub success: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutNowReq {
    pub group_id: u32,
    pub term: u64,
    pub leader_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutNowResp {
    pub term: u64,
    pub accepted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardRpcReq {
    pub kind: String,
    pub payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardRpcResp {
    pub ok: bool,
    pub payload: Bytes,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardProposeReq {
    pub group_id: u32,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardProposeResp {
    pub ok: bool,
    pub index: u64,
    pub leader_id: Option<u64>,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireRequest {
    RequestVote(RequestVoteReq),
    AppendEntries(AppendEntriesReq),
    InstallSnapshot(InstallSnapshotReq),
    TimeoutNow(TimeoutNowReq),
    ForwardRpc(ForwardRpcReq),
    ForwardPropose(ForwardProposeReq),
    ForwardConfigChange(MembershipChange),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireResponse {
    RequestVote(RequestVoteResp),
    AppendEntries(AppendEntriesResp),
    InstallSnapshot(InstallSnapshotResp),
    TimeoutNow(TimeoutNowResp),
    ForwardRpc(ForwardRpcResp),
    ForwardPropose(ForwardProposeResp),
    Error(String),
}

const TAG_REQUEST_VOTE: u8 = 1;
const TAG_APPEND_ENTRIES: u8 = 2;
const TAG_INSTALL_SNAPSHOT: u8 = 3;
const TAG_TIMEOUT_NOW: u8 = 4;
const TAG_FORWARD_RPC: u8 = 5;
const TAG_FORWARD_PROPOSE: u8 = 6;
const TAG_FORWARD_CONFIG_CHANGE: u8 = 7;
const TAG_ERROR: u8 = 255;

const MEMBERSHIP_OP_ADD: u8 = 0;
const MEMBERSHIP_OP_REMOVE: u8 = 1;

impl WireRequest {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(64);
        match self {
            Self::RequestVote(r) => {
                buf.put_u8(TAG_REQUEST_VOTE);
                buf.put_u32(r.group_id);
                buf.put_u64(r.term);
                buf.put_u64(r.candidate_id);
                buf.put_u64(r.last_log_index);
                buf.put_u64(r.last_log_term);
            }
            Self::AppendEntries(r) => {
                buf.put_u8(TAG_APPEND_ENTRIES);
                buf.put_u32(r.group_id);
                buf.put_u64(r.term);
                buf.put_u64(r.leader_id);
                buf.put_u64(r.prev_log_index);
                buf.put_u64(r.prev_log_term);
                buf.put_u64(r.leader_commit);
                buf.put_u32(r.entries.len() as u32);
                for entry in &r.entries {
                    buf.put_u64(entry.index);
                    buf.put_u64(entry.term);
                    buf.put_u8(entry.kind as u8);
                    buf.put_u32(entry.payload.len() as u32);
                    buf.put_slice(&entry.payload);
                }
            }
            Self::InstallSnapshot(r) => {
                buf.put_u8(TAG_INSTALL_SNAPSHOT);
                buf.put_u32(r.group_id);
                buf.put_u64(r.term);
                buf.put_u64(r.leader_id);
                buf.put_u64(r.last_included_index);
                buf.put_u64(r.last_included_term);
                buf.put_u32(r.peers.len() as u32);
                for peer in &r.peers {
                    buf.put_u64(peer.id);
                    put_string(&mut buf, &peer.addr.to_string());
                }
                buf.put_u32(r.data.len() as u32);
                buf.put_slice(&r.data);
            }
            Self::TimeoutNow(r) => {
                buf.put_u8(TAG_TIMEOUT_NOW);
                buf.put_u32(r.group_id);
                buf.put_u64(r.term);
                buf.put_u64(r.leader_id);
            }
            Self::ForwardRpc(r) => {
                buf.put_u8(TAG_FORWARD_RPC);
                put_string(&mut buf, &r.kind);
                buf.put_u32(r.payload.len() as u32);
                buf.put_slice(&r.payload);
            }
            Self::ForwardPropose(r) => {
                buf.put_u8(TAG_FORWARD_PROPOSE);
                buf.put_u32(r.group_id);
                buf.put_u32(r.payload.len() as u32);
                buf.put_slice(&r.payload);
            }
            Self::ForwardConfigChange(change) => {
                buf.put_u8(TAG_FORWARD_CONFIG_CHANGE);
                match change {
                    MembershipChange::AddNode(peer) => {
                        buf.put_u8(MEMBERSHIP_OP_ADD);
                        buf.put_u64(peer.id);
                        put_string(&mut buf, &peer.addr.to_string());
                    }
                    MembershipChange::RemoveNode(node_id) => {
                        buf.put_u8(MEMBERSHIP_OP_REMOVE);
                        buf.put_u64(*node_id);
                    }
                }
            }
        }
        buf.freeze()
    }

    pub fn decode(mut data: Bytes) -> Result<Self> {
        let tag = read_u8(&mut data)?;
        match tag {
            TAG_REQUEST_VOTE => Ok(Self::RequestVote(RequestVoteReq {
                group_id: read_u32(&mut data)?,
                term: read_u64(&mut data)?,
                candidate_id: read_u64(&mut data)?,
                last_log_index: read_u64(&mut data)?,
                last_log_term: read_u64(&mut data)?,
            })),
            TAG_APPEND_ENTRIES => {
                let group_id = read_u32(&mut data)?;
                let term = read_u64(&mut data)?;
                let leader_id = read_u64(&mut data)?;
                let prev_log_index = read_u64(&mut data)?;
                let prev_log_term = read_u64(&mut data)?;
                let leader_commit = read_u64(&mut data)?;
                let count = read_u32(&mut data)? as usize;
                let mut entries = Vec::with_capacity(count.min(4096));
                for _ in 0..count {
                    let index = read_u64(&mut data)?;
                    let entry_term = read_u64(&mut data)?;
                    let kind = LogEntryKind::from_u8(read_u8(&mut data)?)?;
                    let payload = read_vec(&mut data)?;
                    entries.push(LogEntry {
                        index,
                        term: entry_term,
                        kind,
                        payload,
                    });
                }
                Ok(Self::AppendEntries(AppendEntriesReq {
                    group_id,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                }))
            }
            TAG_INSTALL_SNAPSHOT => {
                let group_id = read_u32(&mut data)?;
                let term = read_u64(&mut data)?;
                let leader_id = read_u64(&mut data)?;
                let last_included_index = read_u64(&mut data)?;
                let last_included_term = read_u64(&mut data)?;
                let peer_count = read_u32(&mut data)? as usize;
                let mut peers = Vec::with_capacity(peer_count.min(256));
                for _ in 0..peer_count {
                    let id = read_u64(&mut data)?;
                    let addr_str = read_string(&mut data)?;
                    let addr: SocketAddr = addr_str.parse().map_err(|e| {
                        RustMqError::Protocol(format!(
                            "invalid peer SocketAddr '{addr_str}' in InstallSnapshot: {e}"
                        ))
                    })?;
                    peers.push(PeerConfig { id, addr });
                }
                let snap_data = read_vec(&mut data)?;
                Ok(Self::InstallSnapshot(InstallSnapshotReq {
                    group_id,
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    peers,
                    data: snap_data,
                }))
            }
            TAG_TIMEOUT_NOW => Ok(Self::TimeoutNow(TimeoutNowReq {
                group_id: read_u32(&mut data)?,
                term: read_u64(&mut data)?,
                leader_id: read_u64(&mut data)?,
            })),
            TAG_FORWARD_RPC => {
                let kind = read_string(&mut data)?;
                let payload = read_bytes(&mut data)?;
                Ok(Self::ForwardRpc(ForwardRpcReq { kind, payload }))
            }
            TAG_FORWARD_PROPOSE => {
                let group_id = read_u32(&mut data)?;
                let payload = read_vec(&mut data)?;
                Ok(Self::ForwardPropose(ForwardProposeReq {
                    group_id,
                    payload,
                }))
            }
            TAG_FORWARD_CONFIG_CHANGE => {
                let op = read_u8(&mut data)?;
                match op {
                    MEMBERSHIP_OP_ADD => {
                        let id = read_u64(&mut data)?;
                        let addr_str = read_string(&mut data)?;
                        let addr: SocketAddr = addr_str.parse().map_err(|e| {
                            RustMqError::Protocol(format!(
                                "invalid peer SocketAddr '{addr_str}' in ForwardConfigChange: {e}"
                            ))
                        })?;
                        Ok(Self::ForwardConfigChange(MembershipChange::AddNode(
                            PeerConfig { id, addr },
                        )))
                    }
                    MEMBERSHIP_OP_REMOVE => {
                        let id = read_u64(&mut data)?;
                        Ok(Self::ForwardConfigChange(MembershipChange::RemoveNode(id)))
                    }
                    other => Err(RustMqError::Protocol(format!(
                        "unknown membership change op tag: {other}"
                    ))),
                }
            }
            other => Err(RustMqError::Protocol(format!(
                "unknown Raft wire request tag: {other}"
            ))),
        }
    }
}

impl WireResponse {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(64);
        match self {
            Self::RequestVote(r) => {
                buf.put_u8(TAG_REQUEST_VOTE);
                buf.put_u64(r.term);
                buf.put_u8(u8::from(r.vote_granted));
            }
            Self::AppendEntries(r) => {
                buf.put_u8(TAG_APPEND_ENTRIES);
                buf.put_u64(r.term);
                buf.put_u8(u8::from(r.success));
                buf.put_u64(r.match_index);
                buf.put_u64(r.conflict_index);
                buf.put_u64(r.conflict_term);
            }
            Self::InstallSnapshot(r) => {
                buf.put_u8(TAG_INSTALL_SNAPSHOT);
                buf.put_u64(r.term);
                buf.put_u8(u8::from(r.success));
            }
            Self::TimeoutNow(r) => {
                buf.put_u8(TAG_TIMEOUT_NOW);
                buf.put_u64(r.term);
                buf.put_u8(u8::from(r.accepted));
            }
            Self::ForwardRpc(r) => {
                buf.put_u8(TAG_FORWARD_RPC);
                buf.put_u8(u8::from(r.ok));
                buf.put_u32(r.payload.len() as u32);
                buf.put_slice(&r.payload);
                put_string(&mut buf, &r.error);
            }
            Self::ForwardPropose(r) => {
                buf.put_u8(TAG_FORWARD_PROPOSE);
                buf.put_u8(u8::from(r.ok));
                buf.put_u64(r.index);
                match r.leader_id {
                    Some(id) => {
                        buf.put_u8(1);
                        buf.put_u64(id);
                    }
                    None => buf.put_u8(0),
                }
                put_string(&mut buf, &r.error);
            }
            Self::Error(msg) => {
                buf.put_u8(TAG_ERROR);
                put_string(&mut buf, msg);
            }
        }
        buf.freeze()
    }

    pub fn decode(mut data: Bytes) -> Result<Self> {
        let tag = read_u8(&mut data)?;
        match tag {
            TAG_REQUEST_VOTE => Ok(Self::RequestVote(RequestVoteResp {
                term: read_u64(&mut data)?,
                vote_granted: read_bool(&mut data)?,
            })),
            TAG_APPEND_ENTRIES => Ok(Self::AppendEntries(AppendEntriesResp {
                term: read_u64(&mut data)?,
                success: read_bool(&mut data)?,
                match_index: read_u64(&mut data)?,
                conflict_index: read_u64(&mut data)?,
                conflict_term: read_u64(&mut data)?,
            })),
            TAG_INSTALL_SNAPSHOT => Ok(Self::InstallSnapshot(InstallSnapshotResp {
                term: read_u64(&mut data)?,
                success: read_bool(&mut data)?,
            })),
            TAG_TIMEOUT_NOW => Ok(Self::TimeoutNow(TimeoutNowResp {
                term: read_u64(&mut data)?,
                accepted: read_bool(&mut data)?,
            })),
            TAG_FORWARD_RPC => {
                let ok = read_bool(&mut data)?;
                let payload = read_bytes(&mut data)?;
                let error = read_string(&mut data)?;
                Ok(Self::ForwardRpc(ForwardRpcResp { ok, payload, error }))
            }
            TAG_FORWARD_PROPOSE => {
                let ok = read_bool(&mut data)?;
                let index = read_u64(&mut data)?;
                let has_leader = read_bool(&mut data)?;
                let leader_id = if has_leader {
                    Some(read_u64(&mut data)?)
                } else {
                    None
                };
                let error = read_string(&mut data)?;
                Ok(Self::ForwardPropose(ForwardProposeResp {
                    ok,
                    index,
                    leader_id,
                    error,
                }))
            }
            TAG_ERROR => Ok(Self::Error(read_string(&mut data)?)),
            other => Err(RustMqError::Protocol(format!(
                "unknown Raft wire response tag: {other}"
            ))),
        }
    }
}

fn put_string(buf: &mut BytesMut, s: &str) {
    let bytes = s.as_bytes();
    buf.put_u32(bytes.len() as u32);
    buf.put_slice(bytes);
}

fn read_u8(buf: &mut Bytes) -> Result<u8> {
    if buf.remaining() < 1 {
        return Err(RustMqError::Protocol("truncated wire frame (u8)".into()));
    }
    Ok(buf.get_u8())
}

fn read_bool(buf: &mut Bytes) -> Result<bool> {
    match read_u8(buf)? {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(RustMqError::Protocol(format!(
            "invalid boolean byte in wire frame: {other}"
        ))),
    }
}

fn read_u32(buf: &mut Bytes) -> Result<u32> {
    if buf.remaining() < 4 {
        return Err(RustMqError::Protocol("truncated wire frame (u32)".into()));
    }
    Ok(buf.get_u32())
}

fn read_u64(buf: &mut Bytes) -> Result<u64> {
    if buf.remaining() < 8 {
        return Err(RustMqError::Protocol("truncated wire frame (u64)".into()));
    }
    Ok(buf.get_u64())
}

fn read_bytes(buf: &mut Bytes) -> Result<Bytes> {
    let len = read_u32(buf)? as usize;
    if len > MAX_WIRE_FRAME_SIZE || buf.remaining() < len {
        return Err(RustMqError::Protocol(format!(
            "truncated or oversized byte slice in wire frame (len={len}, rem={})",
            buf.remaining()
        )));
    }
    Ok(buf.split_to(len))
}

fn read_vec(buf: &mut Bytes) -> Result<Vec<u8>> {
    Ok(read_bytes(buf)?.to_vec())
}

fn read_string(buf: &mut Bytes) -> Result<String> {
    let raw = read_vec(buf)?;
    String::from_utf8(raw)
        .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 string in wire frame: {e}")))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn wire_request_and_response_roundtrip() {
        let requests = vec![
            WireRequest::RequestVote(RequestVoteReq {
                group_id: 0,
                term: 7,
                candidate_id: 2,
                last_log_index: 42,
                last_log_term: 6,
            }),
            WireRequest::AppendEntries(AppendEntriesReq {
                group_id: 3,
                term: 9,
                leader_id: 1,
                prev_log_index: 10,
                prev_log_term: 8,
                entries: vec![
                    LogEntry {
                        index: 11,
                        term: 9,
                        kind: LogEntryKind::NoOp,
                        payload: Vec::new(),
                    },
                    LogEntry {
                        index: 12,
                        term: 9,
                        kind: LogEntryKind::Normal,
                        payload: b"hello-raft".to_vec(),
                    },
                    LogEntry {
                        index: 13,
                        term: 9,
                        kind: LogEntryKind::ConfigChange,
                        payload: br#"{"change":{"RemoveNode":4},"peers":[]}"#.to_vec(),
                    },
                ],
                leader_commit: 10,
            }),
            WireRequest::InstallSnapshot(InstallSnapshotReq {
                group_id: 1,
                term: 5,
                leader_id: 2,
                last_included_index: 100,
                last_included_term: 4,
                peers: vec![PeerConfig {
                    id: 1,
                    addr: "127.0.0.1:19001".parse().unwrap(),
                }],
                data: vec![1, 2, 3, 4],
            }),
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 2,
                term: 11,
                leader_id: 3,
            }),
            WireRequest::ForwardRpc(ForwardRpcReq {
                kind: "rmq.publish".into(),
                payload: Bytes::from_static(b"msg-bytes"),
            }),
            WireRequest::ForwardPropose(ForwardProposeReq {
                group_id: 0,
                payload: b"create-queue".to_vec(),
            }),
            WireRequest::ForwardConfigChange(MembershipChange::AddNode(PeerConfig {
                id: 4,
                addr: "127.0.0.1:19004".parse().unwrap(),
            })),
            WireRequest::ForwardConfigChange(MembershipChange::RemoveNode(4)),
        ];

        for req in requests {
            let encoded = req.encode();
            let decoded = WireRequest::decode(encoded).unwrap();
            assert_eq!(req, decoded);
        }

        let responses = vec![
            WireResponse::RequestVote(RequestVoteResp {
                term: 7,
                vote_granted: true,
            }),
            WireResponse::AppendEntries(AppendEntriesResp {
                term: 9,
                success: false,
                match_index: 5,
                conflict_index: 4,
                conflict_term: 3,
            }),
            WireResponse::InstallSnapshot(InstallSnapshotResp {
                term: 5,
                success: true,
            }),
            WireResponse::TimeoutNow(TimeoutNowResp {
                term: 11,
                accepted: true,
            }),
            WireResponse::ForwardRpc(ForwardRpcResp {
                ok: true,
                payload: Bytes::from_static(b"ack"),
                error: String::new(),
            }),
            WireResponse::ForwardPropose(ForwardProposeResp {
                ok: false,
                index: 0,
                leader_id: Some(2),
                error: "not leader".into(),
            }),
            WireResponse::Error("boom".into()),
        ];

        for resp in responses {
            let encoded = resp.encode();
            let decoded = WireResponse::decode(encoded).unwrap();
            assert_eq!(resp, decoded);
        }
    }
}
