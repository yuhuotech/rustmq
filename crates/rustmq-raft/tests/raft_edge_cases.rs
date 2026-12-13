use std::collections::VecDeque;
use std::fs;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use rcgen::generate_simple_self_signed;
use rustmq_common::{ByteSize, Result, RustMqError};
use rustmq_config::{ClusterMode, FlushPolicy, PeerConfig, RustMqConfig, StorageConfig, TlsConfig};
use rustmq_raft::group::{
    ApplierRegistry, MembershipApplier, MembershipFuture, ProposeError, RaftGroupHandle,
};
use rustmq_raft::storage::{
    RaftGroupStorage, load_persisted_membership, load_persisted_membership_index, meta_kv_key,
    persist_membership, snapshot_kv_key_at,
};
use rustmq_raft::transport::{DispatchFuture, RaftTransport, RpcDispatcher};
use rustmq_raft::types::{
    AppendEntriesReq, AppendEntriesResp, ConfigChangeEntry, ForwardProposeReq, ForwardProposeResp,
    ForwardRpcReq, ForwardRpcResp, InstallSnapshotReq, InstallSnapshotResp, LogEntry, LogEntryKind,
    MAX_WIRE_FRAME_SIZE, METADATA_GROUP_ID, MembershipChange, RaftMeta, RaftRole, RequestVoteReq,
    RequestVoteResp, TimeoutNowReq, TimeoutNowResp, WireRequest, WireResponse,
};
use rustmq_raft::{
    BoxFuture, ClusterNode, ForwardHandler, MEMBERSHIP_KV_KEY, StateMachineApplier, fnv1a_shard,
};
use rustmq_storage::{KvNamespace, KvStore, RedbKvStore, SegmentLog, SegmentLogConfig};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener as TokioTcpListener, TcpStream};

// ---------------------------------------------------------------------------
// Shared Helpers
// ---------------------------------------------------------------------------

fn reserve_free_ports(count: usize) -> Vec<SocketAddr> {
    let listeners: Vec<TcpListener> = (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().expect("read local_addr"))
        .collect()
}

fn make_cluster_config(
    node_id: u64,
    data_dir: PathBuf,
    peers: Vec<PeerConfig>,
    data_shard_count: u16,
) -> RustMqConfig {
    let listen_addr = peers
        .iter()
        .find(|p| p.id == node_id)
        .expect("node_id in peers")
        .addr;
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = node_id;
    cfg.node.data_dir = data_dir;
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.raft_listen_addr = listen_addr;
    cfg.cluster.peers = peers;
    cfg.cluster.data_shard_count = data_shard_count;
    cfg.cluster.default_replication_factor = cfg.cluster.peers.len() as u16;
    cfg
}

async fn wait_until<F>(timeout: Duration, mut cond: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    cond()
}

struct ScriptedDispatcher {
    responses: Mutex<VecDeque<WireResponse>>,
    timeout_now_responses: Mutex<VecDeque<WireResponse>>,
    default_resp: Mutex<WireResponse>,
    received: Mutex<Vec<WireRequest>>,
    delay: Duration,
}

impl ScriptedDispatcher {
    fn new(responses: Vec<WireResponse>, default_resp: WireResponse) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            timeout_now_responses: Mutex::new(VecDeque::new()),
            default_resp: Mutex::new(default_resp),
            received: Mutex::new(Vec::new()),
            delay: Duration::ZERO,
        }
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn push_response(&self, resp: WireResponse) {
        self.responses.lock().push_back(resp);
    }

    fn push_timeout_now_response(&self, resp: WireResponse) {
        self.timeout_now_responses.lock().push_back(resp);
    }

    fn set_default(&self, resp: WireResponse) {
        *self.default_resp.lock() = resp;
    }

    fn received_requests(&self) -> Vec<WireRequest> {
        self.received.lock().clone()
    }
}

impl RpcDispatcher for ScriptedDispatcher {
    fn dispatch(self: Arc<Self>, req: WireRequest) -> DispatchFuture {
        Box::pin(async move {
            let is_timeout_now = matches!(req, WireRequest::TimeoutNow(_));
            self.received.lock().push(req);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if is_timeout_now
                && let Some(resp) = self.timeout_now_responses.lock().pop_front()
            {
                return resp;
            }
            self.responses
                .lock()
                .pop_front()
                .unwrap_or_else(|| self.default_resp.lock().clone())
        })
    }
}

/// Minimal StateMachineApplier using default `apply_snapshot` implementation.
struct MinimalApplyOnly {
    applied: Mutex<Vec<(u32, u64, Vec<u8>)>>,
    fail: AtomicBool,
}

impl MinimalApplyOnly {
    fn new(fail: bool) -> Self {
        Self {
            applied: Mutex::new(Vec::new()),
            fail: AtomicBool::new(fail),
        }
    }
}

impl StateMachineApplier for MinimalApplyOnly {
    fn apply(&self, group_id: u32, index: u64, payload: &[u8]) -> Result<()> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(RustMqError::Protocol("injected state machine failure".into()));
        }
        self.applied.lock().push((group_id, index, payload.to_vec()));
        Ok(())
    }
}

struct StaticMembershipApplier {
    peers: RwLock<Vec<PeerConfig>>,
    fail_snapshot: AtomicBool,
    fail_config: AtomicBool,
}

impl StaticMembershipApplier {
    fn new(peers: Vec<PeerConfig>) -> Self {
        Self {
            peers: RwLock::new(peers),
            fail_snapshot: AtomicBool::new(false),
            fail_config: AtomicBool::new(false),
        }
    }
}

impl MembershipApplier for StaticMembershipApplier {
    fn current_peers(&self) -> Vec<PeerConfig> {
        self.peers.read().clone()
    }

    fn apply_config_change<'a>(
        &'a self,
        _index: u64,
        entry: &'a ConfigChangeEntry,
    ) -> MembershipFuture<'a> {
        Box::pin(async move {
            if self.fail_config.load(Ordering::SeqCst) {
                return Err(RustMqError::Kv("injected config change failure".into()));
            }
            *self.peers.write() = entry.peers.clone();
            Ok(())
        })
    }

    fn apply_snapshot_membership<'a>(
        &'a self,
        _index: u64,
        peers: &'a [PeerConfig],
    ) -> MembershipFuture<'a> {
        Box::pin(async move {
            if self.fail_snapshot.load(Ordering::SeqCst) {
                return Err(RustMqError::Kv("injected snapshot membership failure".into()));
            }
            *self.peers.write() = peers.to_vec();
            Ok(())
        })
    }
}

struct FailingForwardHandler;

impl ForwardHandler for FailingForwardHandler {
    fn handle(&self, kind: &str, _payload: Bytes) -> BoxFuture<'_, Result<Bytes>> {
        let kind = kind.to_string();
        Box::pin(async move {
            Err(RustMqError::Protocol(format!("handler '{kind}' failed")))
        })
    }
}

fn encode_raw_tcp_frame(req_id: u64, payload: &[u8]) -> Vec<u8> {
    let body_len = (8 + payload.len()) as u32;
    let mut buf = Vec::with_capacity(4 + 8 + payload.len());
    buf.extend_from_slice(&body_len.to_be_bytes());
    buf.extend_from_slice(&req_id.to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

// ---------------------------------------------------------------------------
// 1. types.rs: Wire Codec Error Paths & Boundary Cases
// ---------------------------------------------------------------------------

#[test]
fn wire_codec_rejects_malformed_truncated_and_invalid_frames() {
    // LogEntryKind invalid tag
    assert!(LogEntryKind::from_u8(0).is_ok());
    assert!(LogEntryKind::from_u8(1).is_ok());
    assert!(LogEntryKind::from_u8(2).is_ok());
    assert!(matches!(
        LogEntryKind::from_u8(99),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // ForwardProposeResp with leader_id == None roundtrip
    let resp_none = WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: None,
        error: "unknown group".into(),
    });
    assert_eq!(
        WireResponse::decode(resp_none.encode()).unwrap(),
        resp_none
    );

    // Empty buffers -> truncated u8
    assert!(WireRequest::decode(Bytes::new()).is_err());
    assert!(WireResponse::decode(Bytes::new()).is_err());

    // Unknown wire request & response tags
    assert!(WireRequest::decode(Bytes::from_static(&[200])).is_err());
    assert!(WireResponse::decode(Bytes::from_static(&[200])).is_err());

    // Truncated u32 (RequestVote tag + only 2 bytes)
    assert!(WireRequest::decode(Bytes::from_static(&[1, 0, 0])).is_err());

    // Truncated u64 (RequestVote tag + group_id(4) + only 4 bytes of term)
    assert!(WireRequest::decode(Bytes::from_static(&[1, 0, 0, 0, 1, 0, 0, 0, 0])).is_err());

    // Invalid boolean byte in WireResponse::RequestVote (term=1, bool=2)
    let mut bad_bool = BytesMut::new();
    bad_bool.put_u8(1); // TAG_REQUEST_VOTE
    bad_bool.put_u64(1);
    bad_bool.put_u8(2); // invalid bool
    assert!(WireResponse::decode(bad_bool.freeze()).is_err());

    // Truncated byte slice in ForwardRpcReq (length claims 100 bytes, only 2 present)
    let mut trunc_bytes = BytesMut::new();
    trunc_bytes.put_u8(5); // TAG_FORWARD_RPC
    trunc_bytes.put_u32(100);
    trunc_bytes.put_slice(b"hi");
    assert!(WireRequest::decode(trunc_bytes.freeze()).is_err());

    // Oversized byte slice length > MAX_WIRE_FRAME_SIZE
    let mut huge_bytes = BytesMut::new();
    huge_bytes.put_u8(5); // TAG_FORWARD_RPC
    huge_bytes.put_u32((MAX_WIRE_FRAME_SIZE + 1) as u32);
    assert!(WireRequest::decode(huge_bytes.freeze()).is_err());

    // Invalid UTF-8 string in WireResponse::Error
    let mut bad_utf8 = BytesMut::new();
    bad_utf8.put_u8(255); // TAG_ERROR
    bad_utf8.put_u32(2);
    bad_utf8.put_slice(&[0xff, 0xfe]);
    assert!(WireResponse::decode(bad_utf8.freeze()).is_err());

    // InstallSnapshot with invalid peer SocketAddr string
    let mut bad_snap_addr = BytesMut::new();
    bad_snap_addr.put_u8(3); // TAG_INSTALL_SNAPSHOT
    bad_snap_addr.put_u32(0); // group_id
    bad_snap_addr.put_u64(1); // term
    bad_snap_addr.put_u64(1); // leader_id
    bad_snap_addr.put_u64(10); // last_included_index
    bad_snap_addr.put_u64(1); // last_included_term
    bad_snap_addr.put_u32(1); // peer_count
    bad_snap_addr.put_u64(1); // peer.id
    bad_snap_addr.put_u32(9);
    bad_snap_addr.put_slice(b"not-an-ip");
    bad_snap_addr.put_u32(0); // data len
    let err = WireRequest::decode(bad_snap_addr.freeze()).unwrap_err();
    assert!(err.to_string().contains("invalid peer SocketAddr"));

    // ForwardConfigChange AddNode with invalid SocketAddr
    let mut bad_cfg_addr = BytesMut::new();
    bad_cfg_addr.put_u8(7); // TAG_FORWARD_CONFIG_CHANGE
    bad_cfg_addr.put_u8(0); // MEMBERSHIP_OP_ADD
    bad_cfg_addr.put_u64(4);
    bad_cfg_addr.put_u32(7);
    bad_cfg_addr.put_slice(b"badaddr");
    let err = WireRequest::decode(bad_cfg_addr.freeze()).unwrap_err();
    assert!(err.to_string().contains("invalid peer SocketAddr"));

    // ForwardConfigChange with unknown op tag
    let mut bad_cfg_op = BytesMut::new();
    bad_cfg_op.put_u8(7); // TAG_FORWARD_CONFIG_CHANGE
    bad_cfg_op.put_u8(99); // unknown op
    let err = WireRequest::decode(bad_cfg_op.freeze()).unwrap_err();
    assert!(err.to_string().contains("unknown membership change op tag"));

    // fnv1a_shard handles data_shard_count == 0 safely (clamped to 1)
    assert_eq!(fnv1a_shard(b"any-key", 0), 1);
}

// ---------------------------------------------------------------------------
// 2. storage.rs: WAL Corruption, Recovery, Queries, Snapshot Fallback Paths
// ---------------------------------------------------------------------------

#[tokio::test]
async fn storage_wal_corruption_and_recovery_edge_cases() {
    let storage_cfg = StorageConfig {
        flush_policy: FlushPolicy::Sync,
        ..Default::default()
    };

    // Helper: write a single raw WAL payload into a fresh SegmentLog and verify RaftGroupStorage::open rejects it.
    let malformed_wal_records: Vec<(&str, Vec<u8>)> = vec![
        ("empty record", vec![]),
        ("truncated append header", vec![1, 0, 0, 0, 1]),
        ("truncated append payload", {
            let mut b = BytesMut::new();
            b.put_u8(1); // WAL_TAG_APPEND
            b.put_u64(1); // index
            b.put_u64(1); // term
            b.put_u8(0); // Normal
            b.put_u32(10); // claims 10 bytes
            b.put_slice(b"abc"); // only 3
            b.to_vec()
        }),
        ("truncated truncate_from", vec![2, 0, 0, 1]),
        ("truncated compact_to", vec![3, 0, 0, 0, 0, 0, 0, 0, 1]),
        ("unknown tag", vec![77, 1, 2, 3]),
    ];

    for (label, raw) in malformed_wal_records {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("wal");
        let wal = SegmentLog::open(&wal_dir, SegmentLogConfig::from_storage_config(&storage_cfg).unwrap()).unwrap();
        wal.append(Bytes::from(raw)).await.unwrap();
        wal.close().await.unwrap();

        let err = RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv))
            .err()
            .unwrap_or_else(|| panic!("expected StorageCorrupt for {label}"));
        assert!(
            matches!(err, RustMqError::StorageCorrupt(_)),
            "expected StorageCorrupt for {label}, got {err:?}"
        );
    }

    // Non-contiguous WAL entry on replay (starts at index 2 instead of 1)
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("wal-gap");
        let wal = SegmentLog::open(&wal_dir, SegmentLogConfig::from_storage_config(&storage_cfg).unwrap()).unwrap();
        let mut b = BytesMut::new();
        b.put_u8(1); // WAL_TAG_APPEND
        b.put_u64(2); // gap: expected 1, got 2
        b.put_u64(1); // term
        b.put_u8(0); // Normal
        b.put_u32(2);
        b.put_slice(b"ok");
        wal.append(b.freeze()).await.unwrap();
        wal.close().await.unwrap();

        let err = RaftGroupStorage::open(2, &wal_dir, &storage_cfg, meta_kv)
            .err()
            .expect("non-contiguous WAL entry must fail open");
        assert!(matches!(err, RustMqError::StorageCorrupt(_)));
    }

    // Corrupt RaftMeta JSON in RedbKvStore
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        meta_kv
            .put(KvNamespace::MetaCluster, &meta_kv_key(3), b"{not-json")
            .unwrap();
        let err = RaftGroupStorage::open(3, dir.path().join("wal"), &storage_cfg, meta_kv)
            .err()
            .expect("corrupt RaftMeta JSON must fail open");
        assert!(matches!(err, RustMqError::StorageCorrupt(_)));
    }

    // WAL CompactTo marker committed before RaftMeta flushed -> open recovers and persists RaftMeta!
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("wal-compact-recover");
        let wal = SegmentLog::open(&wal_dir, SegmentLogConfig::from_storage_config(&storage_cfg).unwrap()).unwrap();

        // Append entry 1, then CompactTo(5, 2), then Append entry 6.
        let mut rec1 = BytesMut::new();
        rec1.put_u8(1);
        rec1.put_u64(1);
        rec1.put_u64(1);
        rec1.put_u8(0);
        rec1.put_u32(2);
        rec1.put_slice(b"e1");

        let mut compact = BytesMut::new();
        compact.put_u8(3); // WAL_TAG_COMPACT_TO
        compact.put_u64(5);
        compact.put_u64(2);

        let mut rec6 = BytesMut::new();
        rec6.put_u8(1);
        rec6.put_u64(6);
        rec6.put_u64(2);
        rec6.put_u8(0);
        rec6.put_u32(2);
        rec6.put_slice(b"e6");

        wal.append_batch(vec![rec1.freeze(), compact.freeze(), rec6.freeze()])
            .await
            .unwrap();
        wal.close().await.unwrap();

        let st = RaftGroupStorage::open(4, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        assert_eq!(st.group_id(), 4);
        assert_eq!(st.snapshot_index(), 5);
        assert_eq!(st.snapshot_term(), 2);
        assert_eq!(st.last_log_index(), 6);
        assert_eq!(st.entry_at(6).unwrap().payload, b"e6");

        // Verify RaftMeta was persisted back into RedbKvStore.
        let persisted_raw = meta_kv
            .get(KvNamespace::MetaCluster, &meta_kv_key(4))
            .unwrap()
            .expect("recovered RaftMeta must be persisted");
        let persisted: RaftMeta = serde_json::from_slice(&persisted_raw).unwrap();
        assert_eq!(persisted.snapshot_index, 5);
        assert_eq!(persisted.snapshot_term, 2);
        st.sync().await.unwrap();
        st.close().await.unwrap();
    }
}

#[tokio::test]
async fn storage_queries_snapshot_envelopes_and_membership_corruption() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let wal_dir = dir.path().join("group-5");
    let storage_cfg = StorageConfig {
        segment_size: ByteSize(64 * 1024),
        flush_policy: FlushPolicy::Sync,
        ..Default::default()
    };

    let mut st = RaftGroupStorage::open(5, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
    assert_eq!(st.group_id(), 5);

    // Empty load_snapshot when snapshot_index == 0
    let empty_snap = st.load_snapshot().await.unwrap();
    assert_eq!(empty_snap.index, 0);
    assert!(empty_snap.data.is_empty());

    // No-op truncate_and_append(None, [])
    st.truncate_and_append(None, Vec::new()).await.unwrap();

    // Append entries across multiple terms
    for (idx, term) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 4)] {
        st.append_entry(LogEntry {
            index: idx,
            term,
            kind: LogEntryKind::Normal,
            payload: format!("p-{idx}").into_bytes(),
        })
        .await
        .unwrap();
    }

    // Query methods: first_index_of_term, last_index_of_term, entries_from, term_at
    assert_eq!(st.first_index_of_term(0), 1);
    assert_eq!(st.first_index_of_term(1), 1);
    assert_eq!(st.first_index_of_term(2), 3);
    assert_eq!(st.first_index_of_term(4), 5);
    assert_eq!(st.first_index_of_term(99), 1); // snapshot_index + 1

    assert_eq!(st.last_index_of_term(1), Some(2));
    assert_eq!(st.last_index_of_term(2), Some(4));
    assert_eq!(st.last_index_of_term(4), Some(5));
    assert_eq!(st.last_index_of_term(99), None);

    assert!(st.entries_from(0, 10).is_empty());
    assert!(st.entries_from(1, 0).is_empty());
    assert!(st.entries_from(100, 5).is_empty());
    assert_eq!(st.entries_from(3, 2).len(), 2);

    // Install snapshot at index 2 (term 1), retaining entries 3..=5
    let peer1 = PeerConfig {
        id: 1,
        addr: "127.0.0.1:19501".parse().unwrap(),
    };
    st.install_snapshot_with_peers(2, 1, vec![peer1.clone()], b"snap-2".to_vec())
        .await
        .unwrap();
    // Idempotent stale snapshot install (<= snapshot_index)
    st.install_snapshot_with_peers(2, 1, vec![], b"ignored".to_vec())
        .await
        .unwrap();
    assert_eq!(st.load_snapshot_data().await.unwrap(), b"snap-2");

    // term_at strictly below snapshot_index returns None; last_index_of_term falls back to snapshot_term
    assert_eq!(st.term_at(1), None);
    assert_eq!(st.term_at(2), Some(1));
    assert_eq!(st.last_index_of_term(1), Some(2));
    assert_eq!(st.first_index_of_term(99), 3);
    assert!(st.entries_from(2, 5).is_empty());

    // truncate_and_append with from_idx <= snapshot_index clears all post-snapshot entries
    st.truncate_and_append(
        Some(1),
        vec![LogEntry {
            index: 3,
            term: 5,
            kind: LogEntryKind::Normal,
            payload: b"replaced-3".to_vec(),
        }],
    )
    .await
    .unwrap();
    assert_eq!(st.last_log_index(), 3);
    assert_eq!(st.entry_at(3).unwrap().payload, b"replaced-3");

    // Snapshot envelope corruption cases via load_snapshot()
    let snap2_key = snapshot_kv_key_at(5, 2);
    let good_envelope = meta_kv
        .get(KvNamespace::MetaCluster, &snap2_key)
        .unwrap()
        .unwrap();

    // 1) Too short / bad magic
    meta_kv
        .put(KvNamespace::MetaCluster, &snap2_key, b"BAD!")
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 2) Unsupported version
    let mut bad_ver = good_envelope.clone();
    bad_ver[4] = 99;
    meta_kv
        .put(KvNamespace::MetaCluster, &snap2_key, &bad_ver)
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 3) Truncated peers length
    let mut trunc_peers = good_envelope.clone();
    trunc_peers[21..25].copy_from_slice(&9999u32.to_be_bytes());
    meta_kv
        .put(KvNamespace::MetaCluster, &snap2_key, &trunc_peers)
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 4) Corrupt peers JSON
    let mut bad_json_env = Vec::new();
    bad_json_env.extend_from_slice(b"RSNP");
    bad_json_env.push(1);
    bad_json_env.extend_from_slice(&2u64.to_be_bytes());
    bad_json_env.extend_from_slice(&1u64.to_be_bytes());
    bad_json_env.extend_from_slice(&3u32.to_be_bytes());
    bad_json_env.extend_from_slice(b"{{{");
    bad_json_env.extend_from_slice(&0u32.to_be_bytes());
    meta_kv
        .put(KvNamespace::MetaCluster, &snap2_key, &bad_json_env)
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 5) Truncated data length
    let mut trunc_data = good_envelope.clone();
    trunc_data.pop();
    meta_kv
        .put(KvNamespace::MetaCluster, &snap2_key, &trunc_data)
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // Test load_snapshot_owned fallback when hint_key was pruned by concurrent compaction:
    // Create a valid snapshot at index 10 in a second storage instance, or construct envelope at snap/10.
    let mut snap10_env = Vec::new();
    let peers_json = serde_json::to_vec(&vec![peer1.clone()]).unwrap();
    snap10_env.extend_from_slice(b"RSNP");
    snap10_env.push(1);
    snap10_env.extend_from_slice(&10u64.to_be_bytes());
    snap10_env.extend_from_slice(&6u64.to_be_bytes());
    snap10_env.extend_from_slice(&(peers_json.len() as u32).to_be_bytes());
    snap10_env.extend_from_slice(&peers_json);
    snap10_env.extend_from_slice(&7u32.to_be_bytes());
    snap10_env.extend_from_slice(b"snap-10");

    // Delete hint key (snap/2), update meta to point to snap/10 -> fallback loads snap/10!
    meta_kv.delete(KvNamespace::MetaCluster, &snap2_key).unwrap();
    meta_kv
        .put(
            KvNamespace::MetaCluster,
            &snapshot_kv_key_at(5, 10),
            &snap10_env,
        )
        .unwrap();
    let new_meta = RaftMeta {
        current_term: 6,
        voted_for: Some(1),
        snapshot_index: 10,
        snapshot_term: 6,
    };
    meta_kv
        .put(
            KvNamespace::MetaCluster,
            &meta_kv_key(5),
            &serde_json::to_vec(&new_meta).unwrap(),
        )
        .unwrap();
    let reloaded = st.load_snapshot().await.unwrap();
    assert_eq!(reloaded.index, 10);
    assert_eq!(reloaded.term, 6);
    assert_eq!(reloaded.data, b"snap-10");

    // Fallback: envelope (index, term) mismatch against meta_kv -> StorageCorrupt
    let wrong_meta = RaftMeta {
        current_term: 6,
        voted_for: Some(1),
        snapshot_index: 10,
        snapshot_term: 99, // mismatches envelope term 6
    };
    meta_kv
        .put(
            KvNamespace::MetaCluster,
            &meta_kv_key(5),
            &serde_json::to_vec(&wrong_meta).unwrap(),
        )
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // Fallback: missing latest_key -> StorageCorrupt
    meta_kv
        .delete(KvNamespace::MetaCluster, &snapshot_kv_key_at(5, 10))
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // Fallback: corrupt RaftMeta JSON -> StorageCorrupt
    meta_kv
        .put(KvNamespace::MetaCluster, &meta_kv_key(5), b"corrupt")
        .unwrap();
    assert!(matches!(
        st.load_snapshot().await,
        Err(RustMqError::StorageCorrupt(_))
    ));

    // Fallback: missing RaftMeta (defaults to snapshot_index == 0) -> empty StoredSnapshot
    meta_kv
        .delete(KvNamespace::MetaCluster, &meta_kv_key(5))
        .unwrap();
    let fallback_empty = st.load_snapshot().await.unwrap();
    assert_eq!(fallback_empty.index, 0);

    // Overflow guard in truncate_and_append: snapshot at u64::MAX - 1, append at u64::MAX triggers checked_add overflow!
    st.install_snapshot(u64::MAX - 1, 9, b"edge".to_vec())
        .await
        .unwrap();
    let overflow_err = st
        .truncate_and_append(
            None,
            vec![LogEntry {
                index: u64::MAX,
                term: 9,
                kind: LogEntryKind::Normal,
                payload: vec![],
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(overflow_err, RustMqError::StorageCorrupt(_)));

    // Persisted membership corruption & empty list edge cases
    persist_membership(Arc::clone(&meta_kv), Vec::new(), None)
        .await
        .unwrap();
    assert!(load_persisted_membership(&meta_kv).unwrap().is_none());

    meta_kv
        .put(KvNamespace::MetaCluster, MEMBERSHIP_KV_KEY, b"not-json")
        .unwrap();
    assert!(matches!(
        load_persisted_membership(&meta_kv),
        Err(RustMqError::StorageCorrupt(_))
    ));

    meta_kv
        .put(KvNamespace::MetaCluster, b"raft/membership_index", &[1, 2, 3])
        .unwrap();
    assert!(matches!(
        load_persisted_membership_index(&meta_kv),
        Err(RustMqError::StorageCorrupt(_))
    ));

    st.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// 3. transport.rs: Framing Errors, Pool Management, Reconnect, TLS Timeout
// ---------------------------------------------------------------------------

#[tokio::test]
async fn transport_framing_errors_peer_updates_and_shutdown_invariants() {
    let disp = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::TimeoutNow(TimeoutNowResp {
            term: 3,
            accepted: true,
        }),
    ));
    let (server, listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    server.start_server(listener, Arc::clone(&disp) as Arc<dyn RpcDispatcher>);
    let server_addr = server.local_addr();

    // 1) Raw TCP client sends malformed wire frames to server:
    {
        let mut sock = TcpStream::connect(server_addr).await.unwrap();

        // Valid frame length, invalid WireRequest tag (200) -> server returns WireResponse::Error
        sock.write_all(&encode_raw_tcp_frame(42, &[200]))
            .await
            .unwrap();
        let mut hdr = [0u8; 4];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr) as usize;
        let mut body = vec![0u8; len];
        sock.read_exact(&mut body).await.unwrap();
        let req_id = u64::from_be_bytes(body[..8].try_into().unwrap());
        assert_eq!(req_id, 42);
        let resp = WireResponse::decode(Bytes::copy_from_slice(&body[8..])).unwrap();
        assert!(matches!(resp, WireResponse::Error(_)));

        // Valid frame with empty payload (body_len == 8) -> WireRequest::decode fails -> Error
        sock.write_all(&encode_raw_tcp_frame(43, &[]))
            .await
            .unwrap();
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr) as usize;
        let mut body = vec![0u8; len];
        sock.read_exact(&mut body).await.unwrap();
        let resp = WireResponse::decode(Bytes::copy_from_slice(&body[8..])).unwrap();
        assert!(matches!(resp, WireResponse::Error(_)));

        // Invalid frame length (< 8) causes server to close connection cleanly
        sock.write_all(&4u32.to_be_bytes()).await.unwrap();
        let mut eof_buf = [0u8; 8];
        let n = tokio::time::timeout(Duration::from_millis(500), sock.read(&mut eof_buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 0);
    }

    // 2) Truncated payload EOF on inbound connection
    {
        let mut sock = TcpStream::connect(server_addr).await.unwrap();
        // Claim body_len = 8 + 50, send only req_id + 5 bytes, then close.
        let mut buf = Vec::new();
        buf.extend_from_slice(&58u32.to_be_bytes());
        buf.extend_from_slice(&1u64.to_be_bytes());
        buf.extend_from_slice(b"short");
        sock.write_all(&buf).await.unwrap();
        drop(sock);
    }

    // 3) Peer pool add/update/remove/has_peer/shutdown paths
    let (client, client_listener) = RaftTransport::bind(1, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    drop(client_listener); // Intentionally don't call start_server to test shutdown without accept_handle

    assert!(!client.has_peer(2));
    assert!(client.is_peer_connected(1)); // self is always connected
    assert!(!client.is_peer_connected(2));

    // add_or_update_peer ignores self
    client.add_or_update_peer(1, server_addr).await;
    assert!(!client.has_peer(1));

    // Add peer 2 with an unused addr, then update to server_addr (replaces old client!)
    let dummy_addr = reserve_free_ports(1)[0];
    client.add_or_update_peer(2, dummy_addr).await;
    assert!(client.has_peer(2));
    // Re-adding same addr is a no-op
    client.add_or_update_peer(2, dummy_addr).await;
    // Updating addr closes old PeerClient and swaps in new one
    client.add_or_update_peer(2, server_addr).await;

    let ok_resp = client
        .send_rpc(
            2,
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 0,
                term: 1,
                leader_id: 1,
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        ok_resp,
        WireResponse::TimeoutNow(TimeoutNowResp { accepted: true, .. })
    ));
    assert!(client.is_peer_connected(2));

    // remove_peer closes and removes peer 2
    client.remove_peer(2).await;
    assert!(!client.has_peer(2));
    assert!(client
        .send_rpc(
            2,
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 0,
                term: 1,
                leader_id: 1,
            }),
            Duration::from_secs(1),
        )
        .await
        .is_err());

    // Test in-flight RPC aborted by transport.shutdown() -> triggers fail_all_pending
    let slow_disp = Arc::new(
        ScriptedDispatcher::new(
            vec![],
            WireResponse::TimeoutNow(TimeoutNowResp {
                term: 1,
                accepted: true,
            }),
        )
        .with_delay(Duration::from_secs(2)),
    );
    let (slow_srv, slow_listener) = RaftTransport::bind(3, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    slow_srv.start_server(slow_listener, slow_disp);
    client.add_or_update_peer(3, slow_srv.local_addr()).await;

    let client_for_call = Arc::clone(&client);
    let inflight = tokio::spawn(async move {
        client_for_call
            .send_rpc(
                3,
                WireRequest::TimeoutNow(TimeoutNowReq {
                    group_id: 0,
                    term: 1,
                    leader_id: 1,
                }),
                Duration::from_secs(5),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    client.shutdown().await;
    // Double shutdown is idempotent
    client.shutdown().await;

    let aborted = inflight.await.unwrap();
    assert!(aborted.is_err(), "in-flight RPC must fail on shutdown");

    // add_or_update_peer & send_rpc after shutdown
    client.add_or_update_peer(9, server_addr).await;
    assert!(!client.has_peer(9));
    let shutdown_err = client
        .send_rpc(
            3,
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 0,
                term: 1,
                leader_id: 1,
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(shutdown_err, RustMqError::Shutdown(_)));

    slow_srv.shutdown().await;
    server.shutdown().await;
}

#[tokio::test]
async fn transport_reconnects_stale_pooled_conn_and_does_not_retry_fresh_conn_failure() {
    // Custom TCP server:
    // Conn 1: answers first RPC, then closes immediately when second RPC starts (simulates stale pooled conn).
    // Conn 2: answers retry RPC cleanly!
    let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conn_counter = Arc::new(AtomicUsize::new(0));
    let conn_counter_srv = Arc::clone(&conn_counter);

    let srv_task = tokio::spawn(async move {
        // Conn 1: serve 1 request, then immediately drop socket after reading second request header
        let (mut s1, _) = listener.accept().await.unwrap();
        conn_counter_srv.fetch_add(1, Ordering::SeqCst);
        let mut hdr = [0u8; 4];
        s1.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr) as usize;
        let mut body = vec![0u8; len];
        s1.read_exact(&mut body).await.unwrap();
        let req_id = u64::from_be_bytes(body[..8].try_into().unwrap());
        let resp_bytes = WireResponse::TimeoutNow(TimeoutNowResp {
            term: 1,
            accepted: true,
        })
        .encode();
        s1.write_all(&encode_raw_tcp_frame(req_id, &resp_bytes))
            .await
            .unwrap();
        s1.flush().await.unwrap();

        // Wait for 2nd request on same pooled connection, then drop without replying!
        let _ = s1.read_exact(&mut hdr).await;
        drop(s1);

        // Conn 2: client must transparently reconnect and retry!
        let (mut s2, _) = listener.accept().await.unwrap();
        conn_counter_srv.fetch_add(1, Ordering::SeqCst);
        s2.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr) as usize;
        let mut body = vec![0u8; len];
        s2.read_exact(&mut body).await.unwrap();
        let req_id = u64::from_be_bytes(body[..8].try_into().unwrap());
        let resp_bytes = WireResponse::TimeoutNow(TimeoutNowResp {
            term: 2,
            accepted: true,
        })
        .encode();
        s2.write_all(&encode_raw_tcp_frame(req_id, &resp_bytes))
            .await
            .unwrap();
        s2.flush().await.unwrap();
    });

    let (client, client_listener) = RaftTransport::bind(
        1,
        "127.0.0.1:0".parse().unwrap(),
        &[PeerConfig { id: 2, addr }],
    )
    .await
    .unwrap();
    drop(client_listener);

    let req = WireRequest::TimeoutNow(TimeoutNowReq {
        group_id: 0,
        term: 1,
        leader_id: 1,
    });
    // First call warms pool (reused == false)
    let r1 = client
        .send_rpc(2, req.clone(), Duration::from_secs(2))
        .await
        .unwrap();
    assert!(matches!(r1, WireResponse::TimeoutNow(TimeoutNowResp { term: 1, .. })));

    // Second call uses stale pooled connection (reused == true), breaks, reconnects once, and succeeds!
    let r2 = client
        .send_rpc(2, req.clone(), Duration::from_secs(2))
        .await
        .unwrap();
    assert!(matches!(r2, WireResponse::TimeoutNow(TimeoutNowResp { term: 2, .. })));
    assert_eq!(conn_counter.load(Ordering::SeqCst), 2);
    srv_task.await.unwrap();

    // Fresh connection (`reused == false`) broken immediately must NOT retry.
    let drop_listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let drop_addr = drop_listener.local_addr().unwrap();
    let drop_accepts = Arc::new(AtomicUsize::new(0));
    let drop_accepts_srv = Arc::clone(&drop_accepts);
    let drop_task = tokio::spawn(async move {
        if let Ok((mut s, _)) = drop_listener.accept().await {
            drop_accepts_srv.fetch_add(1, Ordering::SeqCst);
            let mut b = [0u8; 4];
            let _ = s.read_exact(&mut b).await;
            drop(s);
        }
    });
    client.add_or_update_peer(3, drop_addr).await;
    let err = client
        .send_rpc(3, req, Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(matches!(err, RustMqError::Io(_)));
    drop_task.await.unwrap();
    assert_eq!(drop_accepts.load(Ordering::SeqCst), 1);

    client.shutdown().await;
}

#[tokio::test]
async fn transport_tls_handshake_timeout_fails_cleanly() {
    let cert_dir = TempDir::new().unwrap();
    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = cert_dir.path().join("cert.pem");
    let key_path = cert_dir.path().join("key.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    // Silent TCP listener that accepts and never responds to TLS ClientHello.
    let silent_listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_addr = silent_listener.local_addr().unwrap();
    let hold_task = tokio::spawn(async move {
        if let Ok((_sock, _)) = silent_listener.accept().await {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    let acceptor = rustmq_common::tls::build_tls_acceptor(&rustmq_common::tls::TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path: key_path.clone(),
        client_ca_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();
    let connector =
        rustmq_common::tls::build_tls_connector(&rustmq_common::tls::TlsClientOptions {
            ca_cert_path: Some(cert_path),
            client_cert_path: None,
            client_key_path: None,
            alpn_protocols: Vec::new(),
        })
        .unwrap();
    let tls_cfg = rustmq_raft::RaftTlsConfig {
        acceptor,
        connector,
        server_name: rustmq_common::tls::server_name_from_host("localhost").unwrap(),
    };

    let (client, listener) = RaftTransport::bind_with_tls(
        1,
        "127.0.0.1:0".parse().unwrap(),
        &[PeerConfig {
            id: 2,
            addr: silent_addr,
        }],
        Some(tls_cfg),
    )
    .await
    .unwrap();
    drop(listener);

    let err = client
        .send_rpc(
            2,
            WireRequest::TimeoutNow(TimeoutNowReq {
                group_id: 0,
                term: 1,
                leader_id: 1,
            }),
            Duration::from_millis(600),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, RustMqError::Io(ref e) if e.kind() == io::ErrorKind::TimedOut),
        "expected TLS handshake timeout, got {err:?}"
    );

    client.shutdown().await;
    hold_task.abort();
}

// ---------------------------------------------------------------------------
// 4. group.rs: Raft Protocol, Election, Replication, Snapshot, Membership Edge Cases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn group_handle_post_shutdown_errors_and_propose_error_conversions() {
    // ProposeError::into_rustmq_error all variants
    let e1 = ProposeError::NotLeader {
        group_id: 1,
        leader_id: Some(2),
    }
    .into_rustmq_error();
    assert!(e1.to_string().contains("not leader"));
    let e2 = ProposeError::ConfigChangeInProgress.into_rustmq_error();
    assert!(e2.to_string().contains("already in progress"));
    let e3 = ProposeError::Other(RustMqError::Config("bad".into())).into_rustmq_error();
    assert!(matches!(e3, RustMqError::Config(_)));

    // Minimal StateMachineApplier default apply_snapshot
    let minimal = MinimalApplyOnly::new(false);
    assert!(minimal.apply_snapshot(0, 1, b"x").is_ok());

    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let storage = RaftGroupStorage::open(
        1,
        dir.path().join("group-1"),
        &StorageConfig::default(),
        Arc::clone(&meta_kv),
    )
    .unwrap();
    let (transport, listener) = RaftTransport::bind(1, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    drop(listener);
    let appliers = Arc::new(ApplierRegistry::new());
    let handle = RaftGroupHandle::spawn(
        1,
        1,
        vec![1, 2, 3],
        storage,
        Arc::clone(&transport),
        Arc::clone(&appliers),
    );

    // Trigger notify_applier_registered when no applier is registered (early return path)
    handle.notify_applier_registered();

    // transfer_leadership when NOT leader returns Ok(()) immediately
    handle
        .transfer_leadership(Duration::from_millis(100))
        .await
        .unwrap();

    // Start waiters BEFORE shutdown so they observe watch channel close -> RustMqError::Shutdown!
    let h_leader = Arc::clone(&handle);
    let leader_waiter =
        tokio::spawn(async move { h_leader.wait_for_leader(Duration::from_secs(2)).await });
    let h_applied = Arc::clone(&handle);
    let applied_waiter =
        tokio::spawn(async move { h_applied.wait_for_applied(5, Duration::from_secs(2)).await });
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Shut down group (twice to cover idempotency)
    handle.shutdown().await.unwrap();
    handle.shutdown().await.unwrap();

    assert!(matches!(
        leader_waiter.await.unwrap(),
        Err(RustMqError::Shutdown(_))
    ));
    assert!(matches!(
        applied_waiter.await.unwrap(),
        Err(RustMqError::Shutdown(_))
    ));

    // All handle RPCs after shutdown must fail cleanly without panicking
    assert!(matches!(
        handle.propose_detailed(b"x".to_vec()).await,
        Err(ProposeError::Other(RustMqError::Shutdown(_)))
    ));
    assert!(matches!(
        handle
            .propose_config_change_detailed(MembershipChange::RemoveNode(2))
            .await,
        Err(ProposeError::Other(RustMqError::Shutdown(_)))
    ));
    assert!(matches!(
        handle.create_snapshot(1, vec![]).await,
        Err(RustMqError::Shutdown(_))
    ));
    assert!(
        !handle
            .handle_request_vote(RequestVoteReq {
                group_id: 1,
                term: 2,
                candidate_id: 2,
                last_log_index: 0,
                last_log_term: 0,
            })
            .await
            .vote_granted
    );
    assert!(
        !handle
            .handle_append_entries(AppendEntriesReq {
                group_id: 1,
                term: 2,
                leader_id: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            })
            .await
            .success
    );
    assert!(
        !handle
            .handle_install_snapshot(InstallSnapshotReq {
                group_id: 1,
                term: 2,
                leader_id: 2,
                last_included_index: 1,
                last_included_term: 2,
                peers: vec![],
                data: vec![],
            })
            .await
            .success
    );
    assert!(
        !handle
            .handle_timeout_now(TimeoutNowReq {
                group_id: 1,
                term: 2,
                leader_id: 2,
            })
            .await
            .accepted
    );
    handle
        .transfer_leadership(Duration::from_millis(50))
        .await
        .unwrap();
    handle.update_peers(vec![1]).await;

    // Also test dropping RaftGroupHandle without calling shutdown() -> hits `cmd_rx.recv() => None`
    let storage2 = RaftGroupStorage::open(
        2,
        dir.path().join("group-2"),
        &StorageConfig::default(),
        Arc::clone(&meta_kv),
    )
    .unwrap();
    let handle2 = RaftGroupHandle::spawn(
        2,
        1,
        vec![1, 2, 3],
        storage2,
        Arc::clone(&transport),
        appliers,
    );
    drop(handle2);
    tokio::time::sleep(Duration::from_millis(30)).await;

    transport.shutdown().await;
}

#[tokio::test]
async fn group_vote_append_snapshot_and_timeout_now_edge_cases() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let wal_dir = dir.path().join("group-1");
    let storage_cfg = StorageConfig::default();

    // Pre-populate snapshot at index 5 (term 2) and entries 6 (term 2), 7 (term 2)
    {
        let mut st =
            RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        st.persist_term_and_vote(3, None).await.unwrap();
        st.install_snapshot(5, 2, b"snap-5".to_vec()).await.unwrap();
        st.append_entry(LogEntry {
            index: 6,
            term: 2,
            kind: LogEntryKind::Normal,
            payload: b"old-6".to_vec(),
        })
        .await
        .unwrap();
        st.append_entry(LogEntry {
            index: 7,
            term: 2,
            kind: LogEntryKind::Normal,
            payload: b"old-7".to_vec(),
        })
        .await
        .unwrap();
        st.close().await.unwrap();
    }

    let st = RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
    let (transport, listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    drop(listener);
    let appliers = Arc::new(ApplierRegistry::new());
    let minimal_applier = Arc::new(MinimalApplyOnly::new(false));
    appliers.register_group(1, Arc::clone(&minimal_applier) as Arc<dyn StateMachineApplier>);

    let handle = RaftGroupHandle::spawn(
        1,
        2,
        vec![1, 2, 3],
        st,
        Arc::clone(&transport),
        Arc::clone(&appliers),
    );
    // Ensure startup snapshot delivery completed via default StateMachineApplier::apply_snapshot
    handle
        .wait_for_applied(5, Duration::from_secs(1))
        .await
        .unwrap();

    // 1) RequestVote edge cases
    // Unknown candidate rejected
    let rv_unknown = handle
        .handle_request_vote(RequestVoteReq {
            group_id: 1,
            term: 10,
            candidate_id: 99,
            last_log_index: 10,
            last_log_term: 10,
        })
        .await;
    assert!(!rv_unknown.vote_granted);

    // Lower term rejected
    let rv_low = handle
        .handle_request_vote(RequestVoteReq {
            group_id: 1,
            term: 1,
            candidate_id: 1,
            last_log_index: 10,
            last_log_term: 10,
        })
        .await;
    assert!(!rv_low.vote_granted);
    assert_eq!(rv_low.term, 3);

    // Stale log (lower last_log_term, or equal term with lower index) rejected
    let rv_stale = handle
        .handle_request_vote(RequestVoteReq {
            group_id: 1,
            term: 3,
            candidate_id: 1,
            last_log_index: 6,
            last_log_term: 2,
        })
        .await;
    assert!(!rv_stale.vote_granted);

    // Valid vote granted to candidate 1 in term 4, repeated vote for 1 succeeds, candidate 3 rejected
    let rv_ok = handle
        .handle_request_vote(RequestVoteReq {
            group_id: 1,
            term: 4,
            candidate_id: 1,
            last_log_index: 7,
            last_log_term: 2,
        })
        .await;
    assert!(rv_ok.vote_granted);
    let rv_repeat = handle
        .handle_request_vote(RequestVoteReq {
            group_id: 1,
            term: 4,
            candidate_id: 1,
            last_log_index: 7,
            last_log_term: 2,
        })
        .await;
    assert!(rv_repeat.vote_granted);
    let rv_other = handle
        .handle_request_vote(RequestVoteReq {
            group_id: 1,
            term: 4,
            candidate_id: 3,
            last_log_index: 7,
            last_log_term: 2,
        })
        .await;
    assert!(!rv_other.vote_granted);

    // 2) AppendEntries edge cases
    // Lower term rejected
    let ae_low = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 2,
            leader_id: 1,
            prev_log_index: 7,
            prev_log_term: 2,
            entries: vec![],
            leader_commit: 5,
        })
        .await;
    assert!(!ae_low.success);

    // Unknown non-member leader at term <= current_term rejected
    let ae_non_member = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 4,
            leader_id: 99,
            prev_log_index: 7,
            prev_log_term: 2,
            entries: vec![],
            leader_commit: 5,
        })
        .await;
    assert!(!ae_non_member.success);

    // prev_log_index < snap_index and last_req_index <= snap_index -> immediate success at snap_index
    let ae_before_snap = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 4,
            leader_id: 1,
            prev_log_index: 3,
            prev_log_term: 2,
            entries: vec![LogEntry {
                index: 4,
                term: 2,
                kind: LogEntryKind::Normal,
                payload: b"old".to_vec(),
            }],
            leader_commit: 4,
        })
        .await;
    assert!(ae_before_snap.success);
    assert_eq!(ae_before_snap.match_index, 5);

    // prev_log_index < snap_index with mismatched snap_term -> rejected with conflict_index = snap_index + 1
    let ae_snap_mismatch = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 4,
            leader_id: 1,
            prev_log_index: 4,
            prev_log_term: 1,
            entries: vec![
                LogEntry {
                    index: 5,
                    term: 99, // mismatches snap_term=2
                    kind: LogEntryKind::Normal,
                    payload: vec![],
                },
                LogEntry {
                    index: 6,
                    term: 99,
                    kind: LogEntryKind::Normal,
                    payload: vec![],
                },
            ],
            leader_commit: 5,
        })
        .await;
    assert!(!ae_snap_mismatch.success);
    assert_eq!(ae_snap_mismatch.conflict_index, 6);

    // prev_log_index < snap_index with matching snap_term + conflicting suffix at index 7 -> slices & truncates!
    let ae_snap_slice = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 4,
            leader_id: 1,
            prev_log_index: 4,
            prev_log_term: 2,
            entries: vec![
                LogEntry {
                    index: 5,
                    term: 2, // matches snap_term=2
                    kind: LogEntryKind::Normal,
                    payload: vec![],
                },
                LogEntry {
                    index: 6,
                    term: 2, // matches existing entry 6
                    kind: LogEntryKind::Normal,
                    payload: b"old-6".to_vec(),
                },
                LogEntry {
                    index: 7,
                    term: 4, // conflicts with existing entry 7 (term 2) -> truncates & replaces!
                    kind: LogEntryKind::Normal,
                    payload: b"new-7".to_vec(),
                },
            ],
            leader_commit: 7,
        })
        .await;
    assert!(ae_snap_slice.success);
    assert_eq!(ae_snap_slice.match_index, 7);
    handle
        .wait_for_applied(7, Duration::from_secs(1))
        .await
        .unwrap();

    // eff_prev_index > last_index -> conflict_index = last_index + 1
    let ae_gap = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 4,
            leader_id: 1,
            prev_log_index: 20,
            prev_log_term: 4,
            entries: vec![],
            leader_commit: 7,
        })
        .await;
    assert!(!ae_gap.success);
    assert_eq!(ae_gap.conflict_index, 8);
    assert_eq!(ae_gap.conflict_term, 0);

    // Conflicting eff_prev_term -> returns conflict_term & first_index_of_term
    let ae_term_conflict = handle
        .handle_append_entries(AppendEntriesReq {
            group_id: 1,
            term: 4,
            leader_id: 1,
            prev_log_index: 7,
            prev_log_term: 3, // actual term at 7 is 4
            entries: vec![],
            leader_commit: 7,
        })
        .await;
    assert!(!ae_term_conflict.success);
    assert_eq!(ae_term_conflict.conflict_term, 4);
    assert_eq!(ae_term_conflict.conflict_index, 7);

    // 3) InstallSnapshot rejected for lower term and unknown non-member leader
    let is_low = handle
        .handle_install_snapshot(InstallSnapshotReq {
            group_id: 1,
            term: 2,
            leader_id: 1,
            last_included_index: 10,
            last_included_term: 2,
            peers: vec![],
            data: b"old".to_vec(),
        })
        .await;
    assert!(!is_low.success);

    let is_unknown = handle
        .handle_install_snapshot(InstallSnapshotReq {
            group_id: 1,
            term: 4,
            leader_id: 99,
            last_included_index: 10,
            last_included_term: 4,
            peers: vec![],
            data: b"unknown".to_vec(),
        })
        .await;
    assert!(!is_unknown.success);

    // 4) TimeoutNow edge cases: unknown leader / lower term rejected; higher term accepted & starts election
    let tn_low = handle
        .handle_timeout_now(TimeoutNowReq {
            group_id: 1,
            term: 2,
            leader_id: 1,
        })
        .await;
    assert!(!tn_low.accepted);

    let tn_unknown = handle
        .handle_timeout_now(TimeoutNowReq {
            group_id: 1,
            term: 5,
            leader_id: 99,
        })
        .await;
    assert!(!tn_unknown.accepted);

    let tn_higher = handle
        .handle_timeout_now(TimeoutNowReq {
            group_id: 1,
            term: 6,
            leader_id: 1,
        })
        .await;
    assert!(tn_higher.accepted);
    assert!(tn_higher.term >= 7);

    // 5) Non-member does not start elections or grant votes
    handle.update_peers(vec![1, 3]).await;
    let term_after_removal = handle.status().term;
    assert!(
        !handle
            .handle_request_vote(RequestVoteReq {
                group_id: 1,
                term: term_after_removal + 1,
                candidate_id: 1,
                last_log_index: 100,
                last_log_term: 100,
            })
            .await
            .vote_granted
    );
    // Wait past an election timeout to exercise the `!self.is_member` timer branch (no term bump)
    tokio::time::sleep(Duration::from_millis(550)).await;
    assert_eq!(handle.status().term, term_after_removal);

    handle.shutdown().await.unwrap();
    transport.shutdown().await;
}

#[tokio::test]
async fn group_leader_config_change_validation_snapshot_guards_and_applier_errors() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let storage_cfg = StorageConfig::default();
    let p1 = PeerConfig {
        id: 1,
        addr: "127.0.0.1:19601".parse().unwrap(),
    };
    let p2 = PeerConfig {
        id: 2,
        addr: "127.0.0.1:19602".parse().unwrap(),
    };
    let p2_new_addr = PeerConfig {
        id: 2,
        addr: "127.0.0.1:19622".parse().unwrap(),
    };

    let (transport, listener) = RaftTransport::bind(1, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    drop(listener);
    let appliers = Arc::new(ApplierRegistry::new());
    let sm = Arc::new(MinimalApplyOnly::new(false));
    appliers.register_group(0, Arc::clone(&sm) as Arc<dyn StateMachineApplier>);

    // Part A: Group WITHOUT membership_applier rejects propose_config_change_detailed
    {
        let st_nomem = RaftGroupStorage::open(
            1,
            dir.path().join("group-1-nomem"),
            &storage_cfg,
            Arc::clone(&meta_kv),
        )
        .unwrap();
        let h = RaftGroupHandle::spawn(1, 1, vec![1], st_nomem, Arc::clone(&transport), Arc::clone(&appliers));
        assert_eq!(h.wait_for_leader(Duration::from_secs(1)).await.unwrap(), 1);

        let err = h
            .propose_config_change_detailed(MembershipChange::AddNode(p2.clone()))
            .await
            .unwrap_err();
        assert!(matches!(err, ProposeError::Other(RustMqError::Config(_))));

        // Also test applying a ConfigChange log entry on a group with membership_applier == None
        // and a corrupt ConfigChange JSON entry!
        h.shutdown().await.unwrap();
    }

    // Part B: Single-node Metadata leader with MembershipApplier -> test EVERY config change & snapshot validation branch
    let mem = Arc::new(StaticMembershipApplier::new(vec![p1.clone()]));
    let st = RaftGroupStorage::open(
        0,
        dir.path().join("group-0"),
        &storage_cfg,
        Arc::clone(&meta_kv),
    )
    .unwrap();
    let handle = RaftGroupHandle::spawn_with_membership(
        0,
        1,
        vec![1],
        st,
        Arc::clone(&transport),
        Arc::clone(&appliers),
        Some(Arc::clone(&mem) as Arc<dyn MembershipApplier>),
        0,
    );
    assert_eq!(handle.wait_for_leader(Duration::from_secs(1)).await.unwrap(), 1);

    // AddNode id == 0
    assert!(matches!(
        handle
            .propose_config_change_detailed(MembershipChange::AddNode(PeerConfig {
                id: 0,
                addr: p2.addr,
            }))
            .await,
        Err(ProposeError::Other(RustMqError::Config(_)))
    ));

    // AddNode conflicting addr with node 1
    assert!(matches!(
        handle
            .propose_config_change_detailed(MembershipChange::AddNode(PeerConfig {
                id: 2,
                addr: p1.addr,
            }))
            .await,
        Err(ProposeError::Other(RustMqError::Config(_)))
    ));

    // AddNode idempotent (same id 1, same addr) -> returns Ok(last_applied) immediately
    let idem_idx = handle
        .propose_config_change_detailed(MembershipChange::AddNode(p1.clone()))
        .await
        .unwrap();
    assert!(idem_idx >= 1);

    // AddNode updating node 1's addr in-place
    let p1_updated = PeerConfig {
        id: 1,
        addr: "127.0.0.1:19611".parse().unwrap(),
    };
    let upd_idx = handle
        .propose_config_change_detailed(MembershipChange::AddNode(p1_updated.clone()))
        .await
        .unwrap();
    assert!(upd_idx > idem_idx);
    assert_eq!(mem.current_peers(), vec![p1_updated.clone()]);

    // RemoveNode(0), RemoveNode(unknown), RemoveNode(last node 1)
    assert!(matches!(
        handle
            .propose_config_change_detailed(MembershipChange::RemoveNode(0))
            .await,
        Err(ProposeError::Other(RustMqError::Config(_)))
    ));
    assert!(matches!(
        handle
            .propose_config_change_detailed(MembershipChange::RemoveNode(99))
            .await,
        Err(ProposeError::Other(RustMqError::Config(_)))
    ));
    assert!(matches!(
        handle
            .propose_config_change_detailed(MembershipChange::RemoveNode(1))
            .await,
        Err(ProposeError::Other(RustMqError::Config(_)))
    ));

    // Snapshot creation validation guards:
    // 1) index == 0 or > commit_index
    assert!(matches!(
        handle.create_snapshot(0, vec![]).await,
        Err(RustMqError::Config(_))
    ));
    assert!(matches!(
        handle.create_snapshot(999, vec![]).await,
        Err(RustMqError::Config(_))
    ));
    // 2) index < applied_config_index
    assert!(matches!(
        handle.create_snapshot(upd_idx - 1, vec![]).await,
        Err(RustMqError::Config(_))
    ));
    // 3) Valid snapshot at upd_idx, then idempotent snapshot at same index
    handle
        .create_snapshot(upd_idx, b"snap-ok".to_vec())
        .await
        .unwrap();
    handle
        .create_snapshot(upd_idx, b"snap-idem".to_vec())
        .await
        .unwrap();

    // 4) State machine applier failure on leader proposal -> pending proposal receives ProposeError::Other,
    //    and commit_index advances ahead of last_applied -> create_snapshot(commit_index) rejects unapplied index!
    sm.fail.store(true, Ordering::SeqCst);
    let fail_res = handle.propose_detailed(b"boom".to_vec()).await;
    assert!(matches!(fail_res, Err(ProposeError::Other(_))));
    let st_now = handle.status();
    assert!(st_now.commit_index > st_now.applied_index);
    let unapplied_snap = handle
        .create_snapshot(st_now.commit_index, b"too-early".to_vec())
        .await;
    assert!(matches!(unapplied_snap, Err(RustMqError::Config(_))));
    sm.fail.store(false, Ordering::SeqCst);

    // Propose config change for adding peer 2 while peer 2 is offline:
    // Wait: in a 1-node leader, adding peer 2 commits with quorum=1 immediately!
    // Once peer 2 is added (quorum=2, peer 2 unreachable), a subsequent config change stays uncommitted,
    // so a concurrent second config change triggers ProposeError::ConfigChangeInProgress!
    let add2_idx = handle
        .propose_config_change_detailed(MembershipChange::AddNode(p2.clone()))
        .await
        .unwrap();
    assert!(add2_idx > upd_idx);

    let h_cfg = Arc::clone(&handle);
    let p2_upd = p2_new_addr.clone();
    let inflight_cfg = tokio::spawn(async move {
        h_cfg
            .propose_config_change_detailed(MembershipChange::AddNode(p2_upd))
            .await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Second config change while first is uncommitted -> ConfigChangeInProgress!
    let in_prog = handle
        .propose_config_change_detailed(MembershipChange::RemoveNode(2))
        .await;
    assert!(matches!(in_prog, Err(ProposeError::ConfigChangeInProgress)));

    // Shutdown fails the in-flight pending proposal via `fail_all_pending`
    handle.shutdown().await.unwrap();
    assert!(matches!(
        inflight_cfg.await.unwrap(),
        Err(ProposeError::Other(RustMqError::Shutdown(_)))
    ));

    transport.shutdown().await;
}

#[tokio::test]
async fn group_leader_backtracking_snapshot_replies_transfer_and_stepdown() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let storage_cfg = StorageConfig::default();

    // Create a mock peer 2 server whose scripted responses exercise:
    // - RequestVote: WireResponse::Error, unexpected WireResponse, then vote_granted=true
    // - AppendEntries backtracking: conflict_term (known), conflict_term (unknown), conflict_index=0,
    //   WireResponse::Error, unexpected WireResponse, then success
    // - InstallSnapshot replies: WireResponse::Error, success=false, success=true (with tail log catchup),
    //   then higher-term step-down!
    let peer2_disp = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::RequestVote(RequestVoteResp {
            term: 1,
            vote_granted: true,
        }),
    ));
    let (peer2_srv, peer2_listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    peer2_srv.start_server(peer2_listener, Arc::clone(&peer2_disp) as Arc<dyn RpcDispatcher>);

    let (transport, listener) = RaftTransport::bind(
        1,
        "127.0.0.1:0".parse().unwrap(),
        &[PeerConfig {
            id: 2,
            addr: peer2_srv.local_addr(),
        }],
    )
    .await
    .unwrap();
    drop(listener);

    // Pre-seed storage on node 1 with entries at terms 1 and 2 so conflict_term backtracking has real terms
    let wal_dir = dir.path().join("group-1");
    {
        let mut st =
            RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        st.persist_term_and_vote(2, None).await.unwrap();
        for (idx, term) in [(1, 1), (2, 1), (3, 2)] {
            st.append_entry(LogEntry {
                index: idx,
                term,
                kind: LogEntryKind::Normal,
                payload: format!("e-{idx}").into_bytes(),
            })
            .await
            .unwrap();
        }
        st.close().await.unwrap();
    }

    // Script responses for node 1's election & initial AppendEntries:
    // 1) RequestVote -> WireResponse::Error (forces retry on next election timeout? Wait: we want fast test,
    //    so test RequestVote Error/unexpected/higher-term on a 3-node group separately below; here elect cleanly!)
    peer2_disp.push_response(WireResponse::RequestVote(RequestVoteResp {
        term: 3,
        vote_granted: true,
    }));
    // Backtracking sequence after node 1 becomes leader in term 3 (noop at index 4):
    // 1. Known conflict_term=1 -> leader backtracks to last_index_of_term(1) + 1 = 3
    peer2_disp.push_response(WireResponse::AppendEntries(AppendEntriesResp {
        term: 3,
        success: false,
        match_index: 0,
        conflict_index: 1,
        conflict_term: 1,
    }));
    // 2. Unknown conflict_term=99 -> leader backtracks to conflict_index.max(1) = 2
    peer2_disp.push_response(WireResponse::AppendEntries(AppendEntriesResp {
        term: 3,
        success: false,
        match_index: 0,
        conflict_index: 2,
        conflict_term: 99,
    }));
    // 3. conflict_term=0 & conflict_index=0 -> leader decrements next_index by 1 to 1
    peer2_disp.push_response(WireResponse::AppendEntries(AppendEntriesResp {
        term: 3,
        success: false,
        match_index: 0,
        conflict_index: 0,
        conflict_term: 0,
    }));
    // 4. WireResponse::Error on AppendEntries
    peer2_disp.push_response(WireResponse::Error("transient error".into()));
    // 5. Unexpected WireResponse variant on AppendEntries
    peer2_disp.push_response(WireResponse::TimeoutNow(TimeoutNowResp {
        term: 3,
        accepted: false,
    }));
    // Default thereafter: AppendEntries success matching index 4
    peer2_disp.set_default(WireResponse::AppendEntries(AppendEntriesResp {
        term: 3,
        success: true,
        match_index: 4,
        conflict_index: 0,
        conflict_term: 0,
    }));

    let st = RaftGroupStorage::open(1, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
    let appliers = Arc::new(ApplierRegistry::new());
    let handle = RaftGroupHandle::spawn(
        1,
        1,
        vec![1, 2],
        st,
        Arc::clone(&transport),
        Arc::clone(&appliers),
    );
    assert_eq!(handle.wait_for_leader(Duration::from_secs(2)).await.unwrap(), 1);
    handle
        .wait_for_applied(4, Duration::from_secs(2))
        .await
        .unwrap();

    // Verify backtracking actually sent AppendEntries with prev_log_index 2, 1, 0!
    let prev_indices: Vec<u64> = peer2_disp
        .received_requests()
        .into_iter()
        .filter_map(|r| match r {
            WireRequest::AppendEntries(ae) => Some(ae.prev_log_index),
            _ => None,
        })
        .collect();
    assert!(
        prev_indices.contains(&2) && prev_indices.contains(&1) && prev_indices.contains(&0),
        "expected backtracking prev_log_indices 2, 1, 0; got {prev_indices:?}"
    );

    // Now test TimeoutNow error / rejection / higher-term step-down during transfer_leadership!
    // 1) Target rejects TimeoutNow (accepted=false) -> transfer resolves immediately
    peer2_disp.push_timeout_now_response(WireResponse::TimeoutNow(TimeoutNowResp {
        term: 3,
        accepted: false,
    }));
    handle
        .transfer_leadership(Duration::from_millis(400))
        .await
        .unwrap();
    assert!(handle.is_leader());

    // 2) Target returns WireResponse::Error to TimeoutNow -> transfer resolves
    peer2_disp.push_timeout_now_response(WireResponse::Error("cannot transfer".into()));
    handle
        .transfer_leadership(Duration::from_millis(400))
        .await
        .unwrap();

    // 3) Target returns unexpected WireResponse to TimeoutNow -> transfer resolves
    peer2_disp.push_timeout_now_response(WireResponse::RequestVote(RequestVoteResp {
        term: 3,
        vote_granted: false,
    }));
    handle
        .transfer_leadership(Duration::from_millis(400))
        .await
        .unwrap();

    // 4) Snapshot at index 4 + add peer 3 so leader sends InstallSnapshot to peer 3!
    handle
        .create_snapshot(4, b"snap-4".to_vec())
        .await
        .unwrap();

    // Append entry 5 (committed by peer 2) so after InstallSnapshot(4), leader replicates tail entry 5!
    peer2_disp.set_default(WireResponse::AppendEntries(AppendEntriesResp {
        term: 3,
        success: true,
        match_index: 5,
        conflict_index: 0,
        conflict_term: 0,
    }));
    assert_eq!(handle.propose_detailed(b"tail-5".to_vec()).await.unwrap(), 5);

    let peer3_disp = Arc::new(ScriptedDispatcher::new(
        vec![
            WireResponse::Error("snap rpc err".into()),
            WireResponse::TimeoutNow(TimeoutNowResp {
                term: 3,
                accepted: false,
            }),
            WireResponse::InstallSnapshot(InstallSnapshotResp {
                term: 3,
                success: false,
            }),
            WireResponse::InstallSnapshot(InstallSnapshotResp {
                term: 3,
                success: true,
            }),
        ],
        WireResponse::AppendEntries(AppendEntriesResp {
            term: 3,
            success: true,
            match_index: 5,
            conflict_index: 0,
            conflict_term: 0,
        }),
    ));
    let (peer3_srv, peer3_listener) = RaftTransport::bind(3, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    peer3_srv.start_server(peer3_listener, Arc::clone(&peer3_disp) as Arc<dyn RpcDispatcher>);
    transport.add_or_update_peer(3, peer3_srv.local_addr()).await;

    handle.update_peers(vec![1, 2, 3]).await;
    assert!(
        wait_until(Duration::from_secs(2), || {
            peer3_disp
                .received_requests()
                .iter()
                .any(|r| matches!(r, WireRequest::AppendEntries(ae) if ae.prev_log_index == 4))
        })
        .await,
        "peer 3 should receive InstallSnapshot retries followed by tail AppendEntries after index 4"
    );

    // 5) Test leader stepping down with a pending proposal (`fail_pending_not_leader`) via higher-term AppendEntriesResp!
    // First remove peer 3 and set peer 2 to return higher term 9 on next AppendEntries.
    handle.update_peers(vec![1, 2]).await;
    peer2_disp.set_default(WireResponse::AppendEntries(AppendEntriesResp {
        term: 9,
        success: false,
        match_index: 0,
        conflict_index: 0,
        conflict_term: 0,
    }));
    let pending_err = handle.propose_detailed(b"will-step-down".to_vec()).await;
    assert!(
        matches!(pending_err, Err(ProposeError::NotLeader { .. })),
        "expected NotLeader after higher-term step-down, got {pending_err:?}"
    );
    assert!(!handle.is_leader());

    handle.shutdown().await.unwrap();
    transport.shutdown().await;
    peer2_srv.shutdown().await;
    peer3_srv.shutdown().await;
}

#[tokio::test]
async fn group_candidate_vote_errors_higher_term_stepdown_and_quorum_shrink_promotion() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let storage_cfg = StorageConfig::default();

    // Peer 2 returns WireResponse::Error first, then higher-term RequestVoteResp -> steps down candidate!
    let peer2_disp = Arc::new(ScriptedDispatcher::new(
        vec![
            WireResponse::Error("vote err".into()),
            WireResponse::TimeoutNow(TimeoutNowResp {
                term: 1,
                accepted: false,
            }),
            WireResponse::RequestVote(RequestVoteResp {
                term: 20,
                vote_granted: false,
            }),
        ],
        WireResponse::RequestVote(RequestVoteResp {
            term: 20,
            vote_granted: false,
        }),
    ));
    let (peer2_srv, peer2_listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    peer2_srv.start_server(peer2_listener, Arc::clone(&peer2_disp) as Arc<dyn RpcDispatcher>);

    // Peer 3 is offline (not listening) so node 1 stays Candidate when peer 2 doesn't grant vote.
    let offline_addr = reserve_free_ports(1)[0];
    let (transport, listener) = RaftTransport::bind(
        1,
        "127.0.0.1:0".parse().unwrap(),
        &[
            PeerConfig {
                id: 2,
                addr: peer2_srv.local_addr(),
            },
            PeerConfig {
                id: 3,
                addr: offline_addr,
            },
        ],
    )
    .await
    .unwrap();
    drop(listener);

    let st = RaftGroupStorage::open(
        1,
        dir.path().join("group-1"),
        &storage_cfg,
        Arc::clone(&meta_kv),
    )
    .unwrap();
    let handle = RaftGroupHandle::spawn(
        1,
        1,
        vec![1, 2, 3],
        st,
        Arc::clone(&transport),
        Arc::new(ApplierRegistry::new()),
    );

    // Wait until node 1 observes term >= 20 from peer 2's RequestVoteResp and steps down to Follower
    assert!(
        wait_until(Duration::from_secs(3), || handle.status().term >= 20).await,
        "candidate should step down to term >= 20, got {:?}",
        handle.status()
    );
    assert_eq!(handle.status().role, RaftRole::Follower);

    // Now test Candidate quorum shrink promotion (`UpdatePeers` -> `apply_peer_set_update` returns true -> `become_leader`):
    // Make peer 2 deny votes at same term so node 1 becomes Candidate (votes_received = {1}), then shrink peer set to [1]!
    peer2_disp.set_default(WireResponse::RequestVote(RequestVoteResp {
        term: 21,
        vote_granted: false,
    }));
    assert!(
        wait_until(Duration::from_secs(2), || handle.status().role == RaftRole::Candidate).await,
        "node 1 should become Candidate"
    );
    handle.update_peers(vec![1]).await;
    assert_eq!(
        handle.wait_for_leader(Duration::from_secs(1)).await.unwrap(),
        1,
        "shrinking peer set to [1] while Candidate must immediately promote to Leader"
    );

    // Also test transfer_leadership with no connected remote peers (single-node / disconnected peers)
    handle
        .transfer_leadership(Duration::from_millis(100))
        .await
        .unwrap();

    handle.shutdown().await.unwrap();
    transport.shutdown().await;
    peer2_srv.shutdown().await;
}

#[tokio::test]
async fn group_startup_snapshot_membership_reconciliation_and_corrupt_config_change() {
    let storage_cfg = StorageConfig::default();
    let p1 = PeerConfig {
        id: 1,
        addr: "127.0.0.1:19701".parse().unwrap(),
    };
    let p2 = PeerConfig {
        id: 2,
        addr: "127.0.0.1:19702".parse().unwrap(),
    };
    let p3 = PeerConfig {
        id: 3,
        addr: "127.0.0.1:19703".parse().unwrap(),
    };

    // Case 1: Startup with persisted snapshot carrying peers -> reconciles membership on startup!
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-0");
        {
            let mut st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            st.install_snapshot_with_peers(
                6,
                2,
                vec![p1.clone(), p2.clone(), p3.clone()],
                b"snap-6".to_vec(),
            )
            .await
            .unwrap();
            st.close().await.unwrap();
        }
        let st = RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let (transport, listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        drop(listener);
        let mem = Arc::new(StaticMembershipApplier::new(vec![p1.clone(), p2.clone()]));
        let handle = RaftGroupHandle::spawn_with_membership(
            0,
            2,
            vec![1, 2],
            st,
            Arc::clone(&transport),
            Arc::new(ApplierRegistry::new()),
            Some(Arc::clone(&mem) as Arc<dyn MembershipApplier>),
            0,
        );
        assert!(
            wait_until(Duration::from_secs(1), || mem.current_peers().len() == 3).await,
            "startup must reconcile persisted snapshot membership"
        );

        // Also cover applying an already-applied ConfigChange (index <= applied_config_index) & corrupt ConfigChange JSON!
        let ae_corrupt = handle
            .handle_append_entries(AppendEntriesReq {
                group_id: 0,
                term: 3,
                leader_id: 1,
                prev_log_index: 6,
                prev_log_term: 2,
                entries: vec![LogEntry {
                    index: 7,
                    term: 3,
                    kind: LogEntryKind::ConfigChange,
                    payload: b"{not-valid-config-change-json".to_vec(),
                }],
                leader_commit: 7,
            })
            .await;
        assert!(ae_corrupt.success);
        // Apply must halt without advancing applied_index to 7
        assert!(handle
            .wait_for_applied(7, Duration::from_millis(80))
            .await
            .is_err());

        handle.shutdown().await.unwrap();
        transport.shutdown().await;
    }

    // Case 2: Startup with failing MembershipApplier, then retry InstallSnapshot still failing -> success=false!
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-0");
        {
            let mut st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            st.install_snapshot_with_peers(
                4,
                1,
                vec![p1.clone(), p2.clone()],
                b"snap-4".to_vec(),
            )
            .await
            .unwrap();
            st.close().await.unwrap();
        }
        let st = RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let (transport, listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        drop(listener);
        let mem = Arc::new(StaticMembershipApplier::new(vec![p1.clone()]));
        mem.fail_snapshot.store(true, Ordering::SeqCst);
        let appliers = Arc::new(ApplierRegistry::new());
        let sm = Arc::new(MinimalApplyOnly::new(false));
        appliers.register_group(0, Arc::clone(&sm) as Arc<dyn StateMachineApplier>);

        let handle = RaftGroupHandle::spawn_with_membership(
            0,
            2,
            vec![1, 2],
            st,
            Arc::clone(&transport),
            appliers,
            Some(Arc::clone(&mem) as Arc<dyn MembershipApplier>),
            0,
        );
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Retrying InstallSnapshot at index 4 while membership applier still fails -> success=false!
        let retry_fail = handle
            .handle_install_snapshot(InstallSnapshotReq {
                group_id: 0,
                term: 2,
                leader_id: 1,
                last_included_index: 4,
                last_included_term: 1,
                peers: vec![p1.clone(), p2.clone()],
                data: b"snap-4".to_vec(),
            })
            .await;
        assert!(!retry_fail.success);

        // AppendEntries while snapshot membership is still failing -> apply_committed_entries halts!
        let _ = handle
            .handle_append_entries(AppendEntriesReq {
                group_id: 0,
                term: 2,
                leader_id: 1,
                prev_log_index: 4,
                prev_log_term: 1,
                entries: vec![LogEntry {
                    index: 5,
                    term: 2,
                    kind: LogEntryKind::NoOp,
                    payload: vec![],
                }],
                leader_commit: 5,
            })
            .await;
        assert!(handle
            .wait_for_applied(5, Duration::from_millis(60))
            .await
            .is_err());

        handle.shutdown().await.unwrap();
        transport.shutdown().await;
    }

    // Case 3: Startup with corrupt snapshot envelope on disk -> exercises load_snapshot error paths on startup & deliver!
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-0");
        {
            let mut st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            st.install_snapshot_with_peers(3, 1, vec![p1.clone(), p2.clone()], b"ok".to_vec())
                .await
                .unwrap();
            st.close().await.unwrap();
        }
        // Corrupt the snapshot payload in RedbKvStore
        meta_kv
            .put(KvNamespace::MetaCluster, &snapshot_kv_key_at(0, 3), b"CORRUPT")
            .unwrap();

        let st = RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let (transport, listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        drop(listener);
        let mem = Arc::new(StaticMembershipApplier::new(vec![p1.clone()]));
        let appliers = Arc::new(ApplierRegistry::new());
        let sm = Arc::new(MinimalApplyOnly::new(false));
        appliers.register_group(0, Arc::clone(&sm) as Arc<dyn StateMachineApplier>);

        let handle = RaftGroupHandle::spawn_with_membership(
            0,
            2,
            vec![1, 2],
            st,
            Arc::clone(&transport),
            appliers,
            Some(Arc::clone(&mem) as Arc<dyn MembershipApplier>),
            0,
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Also trigger deliver_pending_snapshot directly with applied_config_index already >= 3 via a second group without membership_applier
        handle.shutdown().await.unwrap();

        let st2 = RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let appliers2 = Arc::new(ApplierRegistry::new());
        appliers2.register_group(0, Arc::new(MinimalApplyOnly::new(false)));
        let handle2 = RaftGroupHandle::spawn(
            0,
            2,
            vec![1, 2],
            st2,
            Arc::clone(&transport),
            appliers2,
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(handle2.status().applied_index, 0);
        handle2.shutdown().await.unwrap();
        transport.shutdown().await;
    }

    // Case 4: Startup with empty-peers snapshot & ConfigChange entry with initial_applied_config_index >= entry.index + no membership_applier
    {
        let dir = TempDir::new().unwrap();
        let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
        let wal_dir = dir.path().join("group-0");
        {
            let mut st =
                RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
            st.install_snapshot_with_peers(2, 1, Vec::new(), b"empty-peers".to_vec())
                .await
                .unwrap();
            st.close().await.unwrap();
        }
        let st = RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let (transport, listener) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        drop(listener);
        let mem = Arc::new(StaticMembershipApplier::new(vec![p1.clone(), p2.clone()]));
        let handle = RaftGroupHandle::spawn_with_membership(
            0,
            2,
            vec![1, 2],
            st,
            Arc::clone(&transport),
            Arc::new(ApplierRegistry::new()),
            Some(Arc::clone(&mem) as Arc<dyn MembershipApplier>),
            0,
        );
        // Append a ConfigChange entry at index 3, commit it, then reopen with applied_config_index=3 to skip it on replay!
        let cfg_payload = serde_json::to_vec(&ConfigChangeEntry {
            change: MembershipChange::AddNode(p3.clone()),
            peers: vec![p1.clone(), p2.clone(), p3.clone()],
        })
        .unwrap();
        let resp = handle
            .handle_append_entries(AppendEntriesReq {
                group_id: 0,
                term: 2,
                leader_id: 1,
                prev_log_index: 2,
                prev_log_term: 1,
                entries: vec![LogEntry {
                    index: 3,
                    term: 2,
                    kind: LogEntryKind::ConfigChange,
                    payload: cfg_payload.clone(),
                }],
                leader_commit: 3,
            })
            .await;
        assert!(resp.success);
        handle
            .wait_for_applied(3, Duration::from_secs(1))
            .await
            .unwrap();
        handle.shutdown().await.unwrap();

        // Reopen with applied_config_index=3 -> commits entry 3 without re-invoking membership_applier
        let st_reopen =
            RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let mem_reopen = Arc::new(StaticMembershipApplier::new(vec![p1.clone(), p2.clone(), p3.clone()]));
        mem_reopen.fail_config.store(true, Ordering::SeqCst);
        let handle_reopen = RaftGroupHandle::spawn_with_membership(
            0,
            2,
            vec![1, 2, 3],
            st_reopen,
            Arc::clone(&transport),
            Arc::new(ApplierRegistry::new()),
            Some(Arc::clone(&mem_reopen) as Arc<dyn MembershipApplier>),
            3,
        );
        let ae2 = handle_reopen
            .handle_append_entries(AppendEntriesReq {
                group_id: 0,
                term: 2,
                leader_id: 1,
                prev_log_index: 3,
                prev_log_term: 2,
                entries: vec![],
                leader_commit: 3,
            })
            .await;
        assert!(ae2.success);
        handle_reopen
            .wait_for_applied(3, Duration::from_secs(1))
            .await
            .unwrap();
        handle_reopen.shutdown().await.unwrap();

        // Also test ConfigChange committed on a group with NO membership_applier
        let st_nomem =
            RaftGroupStorage::open(0, &wal_dir, &storage_cfg, Arc::clone(&meta_kv)).unwrap();
        let handle_nomem = RaftGroupHandle::spawn(
            0,
            2,
            vec![1, 2, 3],
            st_nomem,
            Arc::clone(&transport),
            Arc::new(ApplierRegistry::new()),
        );
        let ae3 = handle_nomem
            .handle_append_entries(AppendEntriesReq {
                group_id: 0,
                term: 2,
                leader_id: 1,
                prev_log_index: 3,
                prev_log_term: 2,
                entries: vec![],
                leader_commit: 3,
            })
            .await;
        assert!(ae3.success);
        handle_nomem
            .wait_for_applied(3, Duration::from_secs(1))
            .await
            .unwrap();
        handle_nomem.shutdown().await.unwrap();
        transport.shutdown().await;
    }
}

#[tokio::test]
async fn group_leader_expires_stale_proposal_when_quorum_lost() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let storage_cfg = StorageConfig::default();

    // Start as 1-node leader, then add unreachable peer 2 so quorum becomes 2 and proposal times out after 5s!
    let (transport, listener) = RaftTransport::bind(1, "127.0.0.1:0".parse().unwrap(), &[])
        .await
        .unwrap();
    drop(listener);

    let st = RaftGroupStorage::open(
        1,
        dir.path().join("group-1"),
        &storage_cfg,
        Arc::clone(&meta_kv),
    )
    .unwrap();
    let handle = RaftGroupHandle::spawn(
        1,
        1,
        vec![1],
        st,
        Arc::clone(&transport),
        Arc::new(ApplierRegistry::new()),
    );
    assert_eq!(handle.wait_for_leader(Duration::from_secs(1)).await.unwrap(), 1);

    // Add unreachable peer 2 (quorum becomes 2)
    let dead_addr = reserve_free_ports(1)[0];
    transport.add_or_update_peer(2, dead_addr).await;
    handle.update_peers(vec![1, 2]).await;

    // Propose -> leader appends locally but cannot reach quorum -> expire_stale_proposals returns TimedOut!
    let err = handle.propose_detailed(b"no-quorum".to_vec()).await.unwrap_err();
    assert!(
        matches!(err, ProposeError::Other(RustMqError::Io(ref e)) if e.kind() == io::ErrorKind::TimedOut),
        "expected proposal timeout when quorum lost, got {err:?}"
    );

    // Also test transfer_leadership when no remote peer is connected -> returns Ok(()) immediately
    handle
        .transfer_leadership(Duration::from_millis(100))
        .await
        .unwrap();

    handle.shutdown().await.unwrap();
    transport.shutdown().await;
}

// ---------------------------------------------------------------------------
// 5. node.rs: Config Validation, TLS Errors, Standalone & Cluster Edge Cases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cluster_node_config_validation_and_tls_error_paths() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());

    // 1) node_id == 0
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.node.node_id = 0;
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 2) data_shard_count == 0
    cfg.node.node_id = 1;
    cfg.cluster.data_shard_count = 0;
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 3) Cluster mode with empty peers
    cfg.cluster.data_shard_count = 2;
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.peers.clear();
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 4) Cluster mode with peer.id == 0
    let addr = reserve_free_ports(1)[0];
    cfg.cluster.raft_listen_addr = addr;
    cfg.cluster.peers = vec![PeerConfig { id: 0, addr }];
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 5) Cluster mode with duplicate peer id
    cfg.cluster.peers = vec![
        PeerConfig { id: 1, addr },
        PeerConfig { id: 1, addr },
    ];
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 6) Cluster mode where node.node_id is not in peers
    cfg.node.node_id = 2;
    cfg.cluster.peers = vec![PeerConfig { id: 1, addr }];
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 7) TLS enabled + raft_tls_enabled without cert_path/key_path
    cfg.node.node_id = 1;
    cfg.tls.enabled = true;
    cfg.tls.raft_tls_enabled = true;
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 8) TLS with nonexistent cert/key -> build_tls_acceptor fails
    cfg.tls.cert_path = Some(dir.path().join("missing-cert.pem"));
    cfg.tls.key_path = Some(dir.path().join("missing-key.pem"));
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 9) TLS with valid cert/key but invalid client_ca_path -> build_tls_acceptor / connector fails
    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("ok-cert.pem");
    let key_path = dir.path().join("ok-key.pem");
    let bad_ca_path = dir.path().join("bad-ca.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();
    fs::write(&bad_ca_path, "not-a-pem").unwrap();
    cfg.tls.cert_path = Some(cert_path.clone());
    cfg.tls.key_path = Some(key_path.clone());
    cfg.tls.client_ca_path = Some(bad_ca_path);
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 10) TLS with valid cert/key and invalid raft_server_name
    cfg.tls.client_ca_path = None;
    cfg.tls.raft_server_name = Some(String::new());
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());

    // 11) Bind error when raft_listen_addr is already occupied
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_addr = occupied.local_addr().unwrap();
    cfg.tls = TlsConfig::default();
    cfg.cluster.raft_listen_addr = occupied_addr;
    cfg.cluster.peers = vec![PeerConfig {
        id: 1,
        addr: occupied_addr,
    }];
    assert!(ClusterNode::start(&cfg, Arc::clone(&meta_kv)).await.is_err());
    drop(occupied);
}

#[tokio::test]
async fn standalone_node_error_and_edge_paths() {
    let dir = TempDir::new().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = 1;
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.cluster.mode = ClusterMode::Standalone;
    cfg.cluster.data_shard_count = 2;

    let meta_kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).unwrap());
    let node = ClusterNode::start(&cfg, meta_kv).await.unwrap();

    assert!(!node.is_tls_enabled());
    assert_eq!(node.shard_leader_id(0), None);
    assert_eq!(node.shard_leader_id(3), None);
    assert!(node.forwarder().handle_local("missing", Bytes::new()).await.is_err());

    // Invalid group / shard IDs
    assert!(node
        .wait_for_group_leader(99, Duration::from_millis(50))
        .await
        .is_err());
    assert!(node
        .wait_for_shard_leader(0, Duration::from_millis(50))
        .await
        .is_err());
    assert!(node.propose_shard(0, b"x".to_vec()).await.is_err());
    assert!(node.propose_shard_or_forward(3, b"x".to_vec()).await.is_err());

    // Standalone create_snapshot valid and invalid group
    node.create_snapshot(METADATA_GROUP_ID, 1, b"s".to_vec())
        .await
        .unwrap();
    assert!(node.create_snapshot(99, 1, b"s".to_vec()).await.is_err());

    // Failing applier propagates error in propose_standalone
    let failing = Arc::new(MinimalApplyOnly::new(true));
    node.register_applier(
        METADATA_GROUP_ID,
        Arc::clone(&failing) as Arc<dyn StateMachineApplier>,
    );
    assert!(node.propose_metadata(b"fail".to_vec()).await.is_err());

    // Shutdown twice (idempotent), then proposals rejected with Shutdown
    node.transfer_leadership_and_shutdown().await.unwrap();
    node.transfer_leadership_and_shutdown().await.unwrap();
    assert!(matches!(
        node.propose_metadata(b"after".to_vec()).await,
        Err(RustMqError::Shutdown(_))
    ));
    assert!(matches!(
        node.propose_metadata_or_forward(b"after".to_vec()).await,
        Err(RustMqError::Shutdown(_))
    ));
}

#[tokio::test]
async fn cluster_node_router_errors_leader_membership_and_forward_retry_paths() {
    // Part A: 1-node ClusterNode to test TransportRouter error arms, register_applier,
    // create_snapshot/wait_for_group_leader invalid group, add_node conflict, leader-direct add/remove,
    // and post-shutdown guards.
    let addrs = reserve_free_ports(3);
    let p1 = PeerConfig { id: 1, addr: addrs[0] };
    let dir1 = TempDir::new().unwrap();
    let cfg1 = make_cluster_config(1, dir1.path().to_path_buf(), vec![p1.clone()], 2);
    let kv1 = Arc::new(RedbKvStore::open(cfg1.meta_dir().join("metadata.redb")).unwrap());
    let node1 = ClusterNode::start(&cfg1, kv1).await.unwrap();
    node1
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .unwrap();
    node1
        .wait_for_shard_leader(1, Duration::from_secs(2))
        .await
        .unwrap();

    // Register specific group appliers in Cluster mode
    let meta_applier = Arc::new(MinimalApplyOnly::new(false));
    let shard1_applier = Arc::new(MinimalApplyOnly::new(true));
    node1.register_applier(
        METADATA_GROUP_ID,
        Arc::clone(&meta_applier) as Arc<dyn StateMachineApplier>,
    );
    node1.register_applier(1, Arc::clone(&shard1_applier) as Arc<dyn StateMachineApplier>);
    node1.register_forward_handler("fail.kind", Arc::new(FailingForwardHandler));

    // Invalid group id in Cluster mode
    assert!(node1
        .wait_for_group_leader(99, Duration::from_millis(50))
        .await
        .is_err());
    assert!(node1.create_snapshot(99, 1, vec![]).await.is_err());

    // Conflicting peer addr rejected by add_node
    let conflict_err = node1
        .add_node(PeerConfig { id: 2, addr: addrs[0] })
        .await
        .unwrap_err();
    assert!(conflict_err.to_string().contains("already assigned"));

    // Leader-direct idempotent add_node(1)
    node1.add_node(p1.clone()).await.unwrap();

    // Send raw wire RPCs to node1's TransportRouter over a client RaftTransport
    let (probe, probe_listener) = RaftTransport::bind(
        99,
        "127.0.0.1:0".parse().unwrap(),
        &[PeerConfig {
            id: 1,
            addr: node1.local_raft_addr().unwrap(),
        }],
    )
    .await
    .unwrap();
    drop(probe_listener);

    // Unknown group IDs across all Raft RPC variants
    for req in [
        WireRequest::RequestVote(RequestVoteReq {
            group_id: 99,
            term: 1,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        }),
        WireRequest::AppendEntries(AppendEntriesReq {
            group_id: 99,
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        }),
        WireRequest::InstallSnapshot(InstallSnapshotReq {
            group_id: 99,
            term: 1,
            leader_id: 1,
            last_included_index: 1,
            last_included_term: 1,
            peers: vec![],
            data: vec![],
        }),
        WireRequest::TimeoutNow(TimeoutNowReq {
            group_id: 99,
            term: 1,
            leader_id: 1,
        }),
    ] {
        let resp = probe
            .send_rpc(1, req, Duration::from_secs(1))
            .await
            .unwrap();
        assert!(matches!(resp, WireResponse::Error(msg) if msg.contains("unknown raft group")));
    }

    // ForwardPropose for unknown group 99
    let fp_unknown = probe
        .send_rpc(
            1,
            WireRequest::ForwardPropose(ForwardProposeReq {
                group_id: 99,
                payload: b"x".to_vec(),
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fp_unknown,
        WireResponse::ForwardPropose(ForwardProposeResp { ok: false, .. })
    ));

    // ForwardRpc for unregistered kind & failing handler
    let fr_missing = probe
        .send_rpc(
            1,
            WireRequest::ForwardRpc(ForwardRpcReq {
                kind: "no.such.kind".into(),
                payload: Bytes::new(),
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fr_missing,
        WireResponse::ForwardRpc(ForwardRpcResp { ok: false, .. })
    ));

    let fr_fail = probe
        .send_rpc(
            1,
            WireRequest::ForwardRpc(ForwardRpcReq {
                kind: "fail.kind".into(),
                payload: Bytes::new(),
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fr_fail,
        WireResponse::ForwardRpc(ForwardRpcResp { ok: false, .. })
    ));

    // ForwardConfigChange with invalid config -> returns "config: ..." error prefix
    let fc_bad = probe
        .send_rpc(
            1,
            WireRequest::ForwardConfigChange(MembershipChange::RemoveNode(99)),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fc_bad,
        WireResponse::ForwardPropose(ForwardProposeResp { ok: false, ref error, .. })
            if error.starts_with("config: ")
    ));

    // Failing applier on leader:
    // - direct propose_metadata_or_forward returns ProposeError::Other on group 0
    // - remote ForwardPropose returns ForwardProposeResp { ok: false } on shard 1
    meta_applier.fail.store(true, Ordering::SeqCst);
    assert!(node1
        .propose_metadata_or_forward(b"fail-direct".to_vec())
        .await
        .is_err());
    meta_applier.fail.store(false, Ordering::SeqCst);

    let fp_err = probe
        .send_rpc(
            1,
            WireRequest::ForwardPropose(ForwardProposeReq {
                group_id: 1,
                payload: b"fail-remote".to_vec(),
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fp_err,
        WireResponse::ForwardPropose(ForwardProposeResp { ok: false, .. })
    ));

    // Add unreachable peer 2 (commits immediately while quorum=1), then cluster quorum becomes 2:
    // - first ForwardConfigChange(AddNode(3)) stays uncommitted in flight
    // - second ForwardConfigChange(RemoveNode(2)) hits TransportRouter ConfigChangeInProgress
    // - shutting down node1 fails the first in-flight ForwardConfigChange via ProposeError::Other(Shutdown)
    node1
        .add_node(PeerConfig { id: 2, addr: addrs[1] })
        .await
        .unwrap();
    let probe_bg = Arc::clone(&probe);
    let peer3 = PeerConfig { id: 3, addr: addrs[2] };
    let inflight_fc = tokio::spawn(async move {
        probe_bg
            .send_rpc(
                1,
                WireRequest::ForwardConfigChange(MembershipChange::AddNode(peer3)),
                Duration::from_secs(3),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    let fc_in_prog = probe
        .send_rpc(
            1,
            WireRequest::ForwardConfigChange(MembershipChange::RemoveNode(2)),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fc_in_prog,
        WireResponse::ForwardPropose(ForwardProposeResp { ok: false, ref error, .. })
            if error.contains("in progress")
    ));

    // Shutdown node1 -> resolves in-flight ForwardConfigChange and guards post-shutdown add/remove
    node1.transfer_leadership_and_shutdown().await.unwrap();
    let _ = inflight_fc.await;
    assert!(matches!(
        node1.add_node(PeerConfig { id: 2, addr: addrs[1] }).await,
        Err(RustMqError::Shutdown(_))
    ));
    assert!(matches!(
        node1.remove_node(1).await,
        Err(RustMqError::Shutdown(_))
    ));
    probe.shutdown().await;
}

#[tokio::test]
async fn cluster_node_forward_propose_and_config_change_retry_and_error_branches() {
    // Boot node 1 in a 3-node config where peers 2 & 3 are scripted mock RaftTransport servers!
    // Peer 2 establishes itself as leader for group 0 and group 1 via AppendEntries heartbeats.
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let disp2 = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::ForwardPropose(ForwardProposeResp {
            ok: true,
            index: 1,
            leader_id: Some(2),
            error: String::new(),
        }),
    ));
    let (srv2, lis2) = RaftTransport::bind(2, addrs[1], &[peers[0].clone()])
        .await
        .unwrap();
    srv2.start_server(lis2, Arc::clone(&disp2) as Arc<dyn RpcDispatcher>);

    let disp3 = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::ForwardPropose(ForwardProposeResp {
            ok: true,
            index: 7,
            leader_id: Some(3),
            error: String::new(),
        }),
    ));
    let (srv3, lis3) = RaftTransport::bind(3, addrs[2], &[peers[0].clone()])
        .await
        .unwrap();
    srv3.start_server(lis3, Arc::clone(&disp3) as Arc<dyn RpcDispatcher>);

    let dir = TempDir::new().unwrap();
    let cfg = make_cluster_config(1, dir.path().to_path_buf(), peers.clone(), 1);
    let kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).unwrap());
    let node1 = ClusterNode::start(&cfg, kv).await.unwrap();

    // Teach node 1 that peer 2 is the leader of group 0 and group 1 (term 10)
    for gid in [0u32, 1u32] {
        let hb = srv2
            .send_rpc(
                1,
                WireRequest::AppendEntries(AppendEntriesReq {
                    group_id: gid,
                    term: 10,
                    leader_id: 2,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![],
                    leader_commit: 0,
                }),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(matches!(hb, WireResponse::AppendEntries(AppendEntriesResp { success: true, .. })));
    }
    assert_eq!(node1.metadata_leader_id(), Some(2));
    assert_eq!(node1.shard_leader_id(1), Some(2));

    // Also test TransportRouter on follower node1 rejecting ForwardPropose and ForwardConfigChange with NotLeader!
    let fp_follower = srv2
        .send_rpc(
            1,
            WireRequest::ForwardPropose(ForwardProposeReq {
                group_id: 0,
                payload: b"not-leader".to_vec(),
            }),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fp_follower,
        WireResponse::ForwardPropose(ForwardProposeResp { ok: false, leader_id: Some(2), .. })
    ));
    let fc_follower = srv2
        .send_rpc(
            1,
            WireRequest::ForwardConfigChange(MembershipChange::RemoveNode(3)),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(
        fc_follower,
        WireResponse::ForwardPropose(ForwardProposeResp { ok: false, leader_id: Some(2), .. })
    ));

    // --- Test InternalForwarder remote error variants ---
    // 1) ForwardRpc ok=false
    disp2.push_response(WireResponse::ForwardRpc(ForwardRpcResp {
        ok: false,
        payload: Bytes::new(),
        error: "remote handler failed".into(),
    }));
    let err = node1
        .forward_to_node(2, "test", Bytes::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("remote handler failed"));

    // 2) WireResponse::Error
    disp2.push_response(WireResponse::Error("wire boom".into()));
    let err = node1
        .forward_to_node(2, "test", Bytes::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("wire boom"));

    // 3) Unexpected WireResponse
    disp2.push_response(WireResponse::TimeoutNow(TimeoutNowResp {
        term: 10,
        accepted: false,
    }));
    let err = node1
        .forward_to_node(2, "test", Bytes::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unexpected response"));

    // --- Test propose_group_or_forward retry & error paths ---
    // 1) "not leader" without redirect -> retries, then redirect to leader 3 -> succeeds on peer 3!
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(2),
        error: "not leader for group 1".into(),
    }));
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(3),
        error: "redirect".into(),
    }));
    let idx = node1
        .propose_shard_or_forward(1, b"redirected".to_vec())
        .await
        .unwrap();
    assert_eq!(idx, 7);

    // 2) Generic ForwardPropose error -> returns Err(Protocol)
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(2),
        error: "applier failed".into(),
    }));
    let err = node1
        .propose_shard_or_forward(1, b"err".to_vec())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("applier failed"));

    // 3) WireResponse::Error on ForwardPropose
    disp2.push_response(WireResponse::Error("proto err".into()));
    let err = node1
        .propose_shard_or_forward(1, b"err".to_vec())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("proto err"));

    // 4) Unexpected WireResponse on ForwardPropose
    disp2.push_response(WireResponse::TimeoutNow(TimeoutNowResp {
        term: 10,
        accepted: false,
    }));
    let err = node1
        .propose_shard_or_forward(1, b"err".to_vec())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unexpected response"));

    // --- Test propose_config_change_or_forward retry & error paths ---
    let new_peer4 = PeerConfig {
        id: 4,
        addr: reserve_free_ports(1)[0],
    };

    // 1) "config: ..." error maps to RustMqError::Config
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(2),
        error: "config: bad member".into(),
    }));
    let err = node1.add_node(new_peer4.clone()).await.unwrap_err();
    assert!(matches!(err, RustMqError::Config(msg) if msg == "bad member"));

    // 2) Generic protocol error on ForwardConfigChange
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(2),
        error: "generic failure".into(),
    }));
    let err = node1.add_node(new_peer4.clone()).await.unwrap_err();
    assert!(err.to_string().contains("generic failure"));

    // 3) WireResponse::Error on ForwardConfigChange
    disp2.push_response(WireResponse::Error("cfg wire err".into()));
    let err = node1.add_node(new_peer4.clone()).await.unwrap_err();
    assert!(err.to_string().contains("cfg wire err"));

    // 4) Unexpected WireResponse on ForwardConfigChange
    disp2.push_response(WireResponse::TimeoutNow(TimeoutNowResp {
        term: 10,
        accepted: false,
    }));
    let err = node1.add_node(new_peer4.clone()).await.unwrap_err();
    assert!(err.to_string().contains("unexpected response"));

    // 5) Retry chain on ForwardConfigChange: "in progress" -> "not leader" -> redirect to peer 3 ->
    //    peer 3 returns ok=true for RemoveNode(self=1), which hits self-removal branch (lines 1295-1299)!
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(2),
        error: "config change in progress".into(),
    }));
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(2),
        error: "not leader for group 0".into(),
    }));
    disp2.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: false,
        index: 0,
        leader_id: Some(3),
        error: "redirect".into(),
    }));
    disp3.push_response(WireResponse::ForwardPropose(ForwardProposeResp {
        ok: true,
        index: 5,
        leader_id: Some(3),
        error: String::new(),
    }));
    // Self-removal returns Ok(()) even when peer 3 does not push AppendEntries for index 5!
    node1.remove_node(1).await.unwrap();

    node1.transfer_leadership_and_shutdown().await.unwrap();
    srv2.shutdown().await;
    srv3.shutdown().await;
}

#[tokio::test]
async fn cluster_node_leader_self_removal_steps_down_and_remaining_nodes_continue() {
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let mut nodes = Vec::new();
    let mut dirs = Vec::new();
    for id in 1..=3u64 {
        let dir = TempDir::new().unwrap();
        let cfg = make_cluster_config(id, dir.path().to_path_buf(), peers.clone(), 1);
        let kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).unwrap());
        let n = ClusterNode::start(&cfg, kv).await.unwrap();
        nodes.push(n);
        dirs.push(dir);
    }

    let leader_id = nodes[0]
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .unwrap();
    let leader_idx = nodes
        .iter()
        .position(|n| n.node_id() == leader_id)
        .unwrap();

    // Call remove_node(leader_id) directly ON THE LEADER!
    // Exercises leader self-removal broadcast, step-down, and `propose_config_change_or_forward` leader path.
    nodes[leader_idx].remove_node(leader_id).await.unwrap();

    let survivors: Vec<usize> = (0..3).filter(|&i| i != leader_idx).collect();
    assert!(
        wait_until(Duration::from_secs(3), || {
            !nodes[leader_idx].is_metadata_leader()
                && survivors
                    .iter()
                    .all(|&i| !nodes[i].peers().iter().any(|p| p.id == leader_id))
        })
        .await,
        "leader must step down and survivors must drop removed leader from membership"
    );

    // Surviving 2-node cluster elects a new leader and commits!
    assert!(
        wait_until(Duration::from_secs(3), || {
            let l0 = nodes[survivors[0]].metadata_leader_id();
            let l1 = nodes[survivors[1]].metadata_leader_id();
            matches!((l0, l1), (Some(a), Some(b)) if a == b && a != leader_id)
        })
        .await,
        "surviving 2 nodes must elect a new leader after old leader removed itself"
    );
    nodes[survivors[0]]
        .propose_metadata_or_forward(b"post-self-remove".to_vec())
        .await
        .unwrap();

    for n in &nodes {
        n.transfer_leadership_and_shutdown().await.unwrap();
    }
}


#[tokio::test]
async fn isolated_cluster_node_add_node_times_out_when_no_leader_elected() {
    let addrs = reserve_free_ports(4);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];
    let dir = TempDir::new().unwrap();
    let cfg = make_cluster_config(1, dir.path().to_path_buf(), peers, 1);
    let kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).unwrap());
    let node1 = ClusterNode::start(&cfg, kv).await.unwrap();

    // No quorum -> propose_config_change_or_forward loops wait_for_leader until FORWARD_PROPOSE_TIMEOUT -> TimedOut
    let err = node1
        .add_node(PeerConfig { id: 4, addr: addrs[3] })
        .await
        .unwrap_err();
    assert!(
        matches!(err, RustMqError::Io(ref e) if e.kind() == io::ErrorKind::TimedOut),
        "expected TimedOut for add_node without leader/quorum, got {err:?}"
    );
    node1.transfer_leadership_and_shutdown().await.unwrap();
}

#[tokio::test]
async fn cluster_node_forward_retries_after_transport_error_and_handles_removed_leader_race() {
    let addrs = reserve_free_ports(4);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let disp2 = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::Error("unused".into()),
    ));
    let (srv2, lis2) = RaftTransport::bind(2, addrs[1], &[peers[0].clone()])
        .await
        .unwrap();
    srv2.start_server(lis2, Arc::clone(&disp2) as Arc<dyn RpcDispatcher>);

    let dir = TempDir::new().unwrap();
    let cfg = make_cluster_config(1, dir.path().to_path_buf(), peers.clone(), 1);
    let kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).unwrap());
    let node1 = ClusterNode::start(&cfg, kv).await.unwrap();

    // Establish peer 2 as leader for groups 0 and 1, then shut down srv2 so transport send_rpc fails!
    for gid in [0u32, 1u32] {
        let _ = srv2
            .send_rpc(
                1,
                WireRequest::AppendEntries(AppendEntriesReq {
                    group_id: gid,
                    term: 10,
                    leader_id: 2,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![],
                    leader_commit: 0,
                }),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
    }
    srv2.shutdown().await;

    // Spin up peer 3 to take over leadership shortly after node1 hits transport Err on peer 2!
    let disp3 = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::ForwardPropose(ForwardProposeResp {
            ok: true,
            index: 11,
            leader_id: Some(3),
            error: String::new(),
        }),
    ));
    let (srv3, lis3) = RaftTransport::bind(3, addrs[2], &[peers[0].clone()])
        .await
        .unwrap();
    srv3.start_server(lis3, Arc::clone(&disp3) as Arc<dyn RpcDispatcher>);

    let srv3_bg = Arc::clone(&srv3);
    let notify_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        for gid in [0u32, 1u32] {
            let _ = srv3_bg
                .send_rpc(
                    1,
                    WireRequest::AppendEntries(AppendEntriesReq {
                        group_id: gid,
                        term: 11,
                        leader_id: 3,
                        prev_log_index: 0,
                        prev_log_term: 0,
                        entries: vec![],
                        leader_commit: 0,
                    }),
                    Duration::from_secs(1),
                )
                .await;
        }
    });

    // Forward shard proposal -> hits transport Err to dead peer 2, clears leader_hint, waits for leader 3, succeeds!
    let shard_idx = node1
        .propose_shard_or_forward(1, b"retry-after-err".to_vec())
        .await
        .unwrap();
    assert_eq!(shard_idx, 11);
    notify_task.await.unwrap();

    // Now test ForwardConfigChange hitting transport Err on peer 3, then retrying after peer 3 comes back
    // and completing RemoveNode(1) (self-removal)!
    srv3.shutdown().await;
    let disp3_b = Arc::new(ScriptedDispatcher::new(
        vec![],
        WireResponse::ForwardPropose(ForwardProposeResp {
            ok: true,
            index: 12,
            leader_id: Some(3),
            error: String::new(),
        }),
    ));
    let srv3_rebind = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let (srv, lis) = RaftTransport::bind(3, addrs[2], &[peers[0].clone()])
            .await
            .unwrap();
        srv.start_server(lis, disp3_b);
        let _ = srv
            .send_rpc(
                1,
                WireRequest::AppendEntries(AppendEntriesReq {
                    group_id: 0,
                    term: 12,
                    leader_id: 3,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![],
                    leader_commit: 0,
                }),
                Duration::from_secs(1),
            )
            .await;
        srv
    });

    node1.remove_node(1).await.unwrap();
    let srv3_new = srv3_rebind.await.unwrap();

    node1.transfer_leadership_and_shutdown().await.unwrap();
    srv3_new.shutdown().await;
}

#[tokio::test]
async fn group_leader_steps_down_on_higher_term_snapshot_and_timeout_now_replies() {
    let dir = TempDir::new().unwrap();
    let meta_kv = Arc::new(RedbKvStore::open(dir.path().join("meta.redb")).unwrap());
    let storage_cfg = StorageConfig::default();

    // Part A: Leader steps down when InstallSnapshotResp reports a higher term!
    {
        let (transport, listener) = RaftTransport::bind(1, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        drop(listener);
        let st = RaftGroupStorage::open(
            1,
            dir.path().join("group-snap-stepdown"),
            &storage_cfg,
            Arc::clone(&meta_kv),
        )
        .unwrap();
        let handle = RaftGroupHandle::spawn(
            1,
            1,
            vec![1],
            st,
            Arc::clone(&transport),
            Arc::new(ApplierRegistry::new()),
        );
        assert_eq!(handle.wait_for_leader(Duration::from_secs(1)).await.unwrap(), 1);
        let idx = handle.propose_detailed(b"e1".to_vec()).await.unwrap();
        handle
            .create_snapshot(idx, b"snap".to_vec())
            .await
            .unwrap();

        // Add peer 2 whose dispatcher replies to InstallSnapshot with higher term 99!
        let disp2 = Arc::new(ScriptedDispatcher::new(
            vec![WireResponse::InstallSnapshot(InstallSnapshotResp {
                term: 99,
                success: false,
            })],
            WireResponse::InstallSnapshot(InstallSnapshotResp {
                term: 99,
                success: false,
            }),
        ));
        let (srv2, lis2) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        srv2.start_server(lis2, disp2);
        transport.add_or_update_peer(2, srv2.local_addr()).await;
        handle.update_peers(vec![1, 2]).await;

        assert!(
            wait_until(Duration::from_secs(2), || !handle.is_leader() && handle.status().term >= 99).await,
            "leader must step down on higher-term InstallSnapshotResp, got {:?}",
            handle.status()
        );
        handle.shutdown().await.unwrap();
        transport.shutdown().await;
        srv2.shutdown().await;
    }

    // Part B: Leader transfer_leadership hits timeout (when peer is slow) and steps down on higher-term TimeoutNowResp!
    {
        let disp2 = Arc::new(
            ScriptedDispatcher::new(
                vec![WireResponse::RequestVote(RequestVoteResp {
                    term: 1,
                    vote_granted: true,
                })],
                WireResponse::AppendEntries(AppendEntriesResp {
                    term: 1,
                    success: true,
                    match_index: 1,
                    conflict_index: 0,
                    conflict_term: 0,
                }),
            )
        );
        let (srv2, lis2) = RaftTransport::bind(2, "127.0.0.1:0".parse().unwrap(), &[])
            .await
            .unwrap();
        srv2.start_server(lis2, Arc::clone(&disp2) as Arc<dyn RpcDispatcher>);

        let (transport, listener) = RaftTransport::bind(
            1,
            "127.0.0.1:0".parse().unwrap(),
            &[PeerConfig {
                id: 2,
                addr: srv2.local_addr(),
            }],
        )
        .await
        .unwrap();
        drop(listener);
        let st = RaftGroupStorage::open(
            2,
            dir.path().join("group-tn-stepdown"),
            &storage_cfg,
            Arc::clone(&meta_kv),
        )
        .unwrap();
        let handle = RaftGroupHandle::spawn(
            2,
            1,
            vec![1, 2],
            st,
            Arc::clone(&transport),
            Arc::new(ApplierRegistry::new()),
        );
        assert_eq!(handle.wait_for_leader(Duration::from_secs(2)).await.unwrap(), 1);
        assert!(
            handle.is_leader(),
            "is_leader() must immediately be true once wait_for_leader() returns self"
        );
        assert!(wait_until(Duration::from_secs(1), || transport.is_peer_connected(2)).await);

        // 1) Peer accepts TimeoutNow without sending higher-term RPC -> transfer_leadership times out cleanly (line 594)
        disp2.push_timeout_now_response(WireResponse::TimeoutNow(TimeoutNowResp {
            term: 1,
            accepted: true,
        }));
        handle
            .transfer_leadership(Duration::from_millis(60))
            .await
            .unwrap();

        // 2) Peer replies to TimeoutNow with higher term 50 -> leader steps down immediately (line 858-859)
        disp2.push_timeout_now_response(WireResponse::TimeoutNow(TimeoutNowResp {
            term: 50,
            accepted: true,
        }));
        handle
            .transfer_leadership(Duration::from_millis(500))
            .await
            .unwrap();
        assert!(
            wait_until(Duration::from_secs(1), || !handle.is_leader() && handle.status().term >= 50).await,
            "leader must step down on higher-term TimeoutNowResp, got {:?}, connected={}, received={:?}",
            handle.status(),
            transport.is_peer_connected(2),
            disp2.received_requests(),
        );

        handle.shutdown().await.unwrap();
        transport.shutdown().await;
        srv2.shutdown().await;
    }
}

#[tokio::test]
async fn inbound_raft_tls_handshake_cancels_promptly_on_shutdown() {
    let dir = TempDir::new().unwrap();
    let cert = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("raft.crt");
    let key_path = dir.path().join("raft.key");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    let acceptor =
        rustmq_common::tls::build_tls_acceptor(&rustmq_common::tls::TlsServerOptions {
            cert_path: cert_path.clone(),
            key_path,
            client_ca_path: None,
            alpn_protocols: Vec::new(),
        })
        .unwrap();
    let connector =
        rustmq_common::tls::build_tls_connector(&rustmq_common::tls::TlsClientOptions {
            ca_cert_path: Some(cert_path),
            client_cert_path: None,
            client_key_path: None,
            alpn_protocols: Vec::new(),
        })
        .unwrap();
    let tls_cfg = rustmq_raft::RaftTlsConfig {
        acceptor,
        connector,
        server_name: rustmq_common::tls::server_name_from_host("localhost").unwrap(),
    };

    let (transport, listener) = RaftTransport::bind_with_tls(
        1,
        "127.0.0.1:0".parse().unwrap(),
        &[],
        Some(tls_cfg),
    )
    .await
    .unwrap();
    let addr = transport.local_addr();
    let disp = Arc::new(ScriptedDispatcher::new(
        Vec::new(),
        WireResponse::TimeoutNow(TimeoutNowResp {
            term: 1,
            accepted: false,
        }),
    ));
    transport.start_server(listener, disp);

    // Connect raw TCP clients that NEVER send a TLS ClientHello (stalling handshake).
    let mut stalled = Vec::new();
    for _ in 0..4 {
        stalled.push(tokio::net::TcpStream::connect(addr).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(40)).await;

    let start = std::time::Instant::now();
    transport.shutdown().await;
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "RaftTransport shutdown with stalled TLS handshakes took {elapsed:?} (must cancel promptly)"
    );
    drop(stalled);
}
