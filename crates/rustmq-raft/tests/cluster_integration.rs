use std::collections::{HashMap, HashSet};
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, generate_simple_self_signed,
};
use rustmq_common::Result;
use rustmq_config::{ClusterMode, PeerConfig, RustMqConfig, TlsConfig};
use rustmq_raft::{
    BoxFuture, ClusterNode, ForwardHandler, MEMBERSHIP_KV_KEY, METADATA_GROUP_ID, RaftRole,
    StateMachineApplier,
};
use rustmq_storage::{KvNamespace, KvStore, RedbKvStore};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ---------------------------------------------------------------------------
// Test Helpers
// ---------------------------------------------------------------------------

type RecordedMap = Mutex<HashMap<u32, Vec<(u64, Vec<u8>)>>>;

#[derive(Default)]
struct RecordingApplier {
    applied: RecordedMap,
    snapshots: RecordedMap,
}

impl RecordingApplier {
    fn entries_for(&self, group_id: u32) -> Vec<(u64, Vec<u8>)> {
        self.applied
            .lock()
            .get(&group_id)
            .cloned()
            .unwrap_or_default()
    }

    fn payloads_for(&self, group_id: u32) -> Vec<Vec<u8>> {
        self.entries_for(group_id)
            .into_iter()
            .map(|(_, p)| p)
            .collect()
    }

    fn snapshots_for(&self, group_id: u32) -> Vec<(u64, Vec<u8>)> {
        self.snapshots
            .lock()
            .get(&group_id)
            .cloned()
            .unwrap_or_default()
    }
}

impl StateMachineApplier for RecordingApplier {
    fn apply(&self, group_id: u32, index: u64, payload: &[u8]) -> Result<()> {
        let mut guard = self.applied.lock();
        let list = guard.entry(group_id).or_default();
        if let Some((last_idx, _)) = list.last() {
            assert!(
                index > *last_idx,
                "state machine apply out of order for group {group_id}: prev={last_idx}, got={index}"
            );
        }
        list.push((index, payload.to_vec()));
        Ok(())
    }

    fn apply_snapshot(&self, group_id: u32, index: u64, data: &[u8]) -> Result<()> {
        self.snapshots
            .lock()
            .entry(group_id)
            .or_default()
            .push((index, data.to_vec()));
        Ok(())
    }
}

struct UppercaseEchoHandler {
    node_id: u64,
}

impl ForwardHandler for UppercaseEchoHandler {
    fn handle(&self, _kind: &str, payload: Bytes) -> BoxFuture<'_, Result<Bytes>> {
        let node_id = self.node_id;
        Box::pin(async move {
            let text = String::from_utf8_lossy(&payload).to_uppercase();
            Ok(Bytes::from(format!("node-{node_id}:{text}")))
        })
    }
}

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
        .expect("node_id must exist in peers")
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

struct TestNode {
    _dir: TempDir,
    data_dir: PathBuf,
    cfg: RustMqConfig,
    meta_kv: Option<Arc<RedbKvStore>>,
    node: Option<Arc<ClusterNode>>,
    applier: Arc<RecordingApplier>,
}

impl TestNode {
    async fn start_new(
        node_id: u64,
        peers: Vec<PeerConfig>,
        data_shard_count: u16,
    ) -> Self {
        Self::start_new_with_tls(node_id, peers, data_shard_count, TlsConfig::default()).await
    }

    async fn start_new_with_tls(
        node_id: u64,
        peers: Vec<PeerConfig>,
        data_shard_count: u16,
        tls: TlsConfig,
    ) -> Self {
        let dir = TempDir::new().expect("create tempdir");
        let data_dir = dir.path().to_path_buf();
        let mut cfg = make_cluster_config(node_id, data_dir.clone(), peers, data_shard_count);
        cfg.tls = tls;
        let meta_kv = Arc::new(
            RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).expect("open redb"),
        );
        let node = ClusterNode::start(&cfg, Arc::clone(&meta_kv))
            .await
            .expect("start ClusterNode");
        let applier = Arc::new(RecordingApplier::default());
        node.register_default_applier(Arc::clone(&applier) as Arc<dyn StateMachineApplier>);
        node.register_forward_handler(
            "echo.upper",
            Arc::new(UppercaseEchoHandler { node_id }),
        );

        Self {
            _dir: dir,
            data_dir,
            cfg,
            meta_kv: Some(meta_kv),
            node: Some(node),
            applier,
        }
    }

    fn persisted_membership(&self) -> Vec<PeerConfig> {
        let kv = self.meta_kv.as_ref().expect("meta_kv open");
        let raw = kv
            .get(KvNamespace::MetaCluster, MEMBERSHIP_KV_KEY)
            .expect("read persisted membership")
            .expect("raft/membership key must be persisted");
        serde_json::from_slice(&raw).expect("valid JSON Vec<PeerConfig>")
    }

    fn node(&self) -> &Arc<ClusterNode> {
        self.node.as_ref().expect("node is running")
    }

    async fn stop(&mut self) {
        if let Some(node) = self.node.take() {
            node.transfer_leadership_and_shutdown()
                .await
                .expect("shutdown node cleanly");
            drop(node);
        }
        // Drop RedbKvStore so the exclusive redb file lock is released before restart.
        self.meta_kv.take();
    }

    async fn restart(&mut self) {
        assert!(self.node.is_none(), "stop node before restarting");
        let meta_kv = Arc::new(
            RedbKvStore::open(self.cfg.meta_dir().join("metadata.redb"))
                .expect("reopen redb after restart"),
        );
        let node = ClusterNode::start(&self.cfg, Arc::clone(&meta_kv))
            .await
            .expect("restart ClusterNode");
        let applier = Arc::new(RecordingApplier::default());
        node.register_default_applier(Arc::clone(&applier) as Arc<dyn StateMachineApplier>);
        node.register_forward_handler(
            "echo.upper",
            Arc::new(UppercaseEchoHandler {
                node_id: self.cfg.node.node_id,
            }),
        );
        self.applier = applier;
        self.meta_kv = Some(meta_kv);
        self.node = Some(node);
    }
}

// Cap concurrent multi-node cluster tests in one test binary so macOS's default
// `ulimit -n 256` soft FD limit is never exceeded when all integration tests run in parallel.
static CLUSTER_TEST_SEMAPHORE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();

async fn acquire_cluster_slot() -> tokio::sync::SemaphorePermit<'static> {
    CLUSTER_TEST_SEMAPHORE
        .get_or_init(|| tokio::sync::Semaphore::new(3))
        .acquire()
        .await
        .expect("cluster test semaphore closed")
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
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

// ---------------------------------------------------------------------------
// 1. Standalone Mode Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn standalone_mode_instant_commit_local_forwarding_and_zero_sockets() {
    let dir = TempDir::new().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = 7;
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.cluster.mode = ClusterMode::Standalone;
    cfg.cluster.data_shard_count = 8;

    let meta_kv = Arc::new(RedbKvStore::open(cfg.meta_dir().join("metadata.redb")).unwrap());
    let node = ClusterNode::start(&cfg, meta_kv).await.unwrap();

    // Zero network sockets bound in standalone mode.
    assert!(node.local_raft_addr().is_none());
    assert_eq!(node.node_id(), 7);
    assert_eq!(node.mode(), ClusterMode::Standalone);
    assert_eq!(node.data_shard_count(), 8);

    // Always leader for metadata and every valid shard.
    assert!(node.is_metadata_leader());
    assert_eq!(node.metadata_leader_id(), Some(7));
    assert_eq!(
        node.wait_for_metadata_leader(Duration::from_millis(50))
            .await
            .unwrap(),
        7
    );
    for shard in 1..=8 {
        assert!(node.is_shard_leader(shard));
        assert_eq!(node.shard_leader_id(shard), Some(7));
    }
    assert!(!node.is_shard_leader(0));
    assert!(!node.is_shard_leader(9));

    // Deterministic FNV-1a sharding within 1..=data_shard_count.
    let s1 = node.shard_for_key("orders.events");
    let s2 = node.shard_for_key("orders.events");
    assert_eq!(s1, s2);
    assert!((1..=8).contains(&s1));

    // Register specific applier for metadata and default applier for shards.
    let meta_applier = Arc::new(RecordingApplier::default());
    let default_applier = Arc::new(RecordingApplier::default());
    node.register_applier(
        METADATA_GROUP_ID,
        Arc::clone(&meta_applier) as Arc<dyn StateMachineApplier>,
    );
    node.register_default_applier(Arc::clone(&default_applier) as Arc<dyn StateMachineApplier>);

    // Instant monotonic commit on metadata and shard groups.
    let idx1 = node.propose_metadata(b"create-vhost".to_vec()).await.unwrap();
    let idx2 = node
        .propose_metadata_or_forward(b"create-queue".to_vec())
        .await
        .unwrap();
    assert_eq!((idx1, idx2), (1, 2));
    assert_eq!(
        meta_applier.entries_for(METADATA_GROUP_ID),
        vec![
            (1, b"create-vhost".to_vec()),
            (2, b"create-queue".to_vec()),
        ]
    );

    let sh_idx1 = node.propose_shard(s1, b"msg-1".to_vec()).await.unwrap();
    let sh_idx2 = node
        .propose_shard_or_forward(s1, b"msg-2".to_vec())
        .await
        .unwrap();
    assert_eq!((sh_idx1, sh_idx2), (1, 2));
    assert_eq!(
        default_applier.entries_for(s1),
        vec![(1, b"msg-1".to_vec()), (2, b"msg-2".to_vec())]
    );

    // Local forwarding works without TCP; remote forwarding fails explicitly.
    node.register_forward_handler("echo.upper", Arc::new(UppercaseEchoHandler { node_id: 7 }));
    let local_resp = node
        .forward_to_node(7, "echo.upper", Bytes::from_static(b"hello"))
        .await
        .unwrap();
    assert_eq!(local_resp, Bytes::from_static(b"node-7:HELLO"));

    let remote_err = node
        .forward_to_node(2, "echo.upper", Bytes::from_static(b"hello"))
        .await
        .unwrap_err();
    assert!(remote_err.to_string().contains("standalone mode"));

    // Membership changes are explicitly rejected in standalone mode.
    let add_err = node
        .add_node(PeerConfig {
            id: 2,
            addr: "127.0.0.1:19999".parse().unwrap(),
        })
        .await
        .unwrap_err();
    assert!(add_err.to_string().contains("standalone mode"));
    let rm_err = node.remove_node(7).await.unwrap_err();
    assert!(rm_err.to_string().contains("standalone mode"));

    // Status is JSON-serializable and accurate.
    let status = node.status();
    assert_eq!(status.metadata_group.role, RaftRole::Leader);
    assert_eq!(status.metadata_group.commit_index, 2);
    assert_eq!(status.shard_groups.len(), 8);
    let json = serde_json::to_string(&status).unwrap();
    assert!(json.contains("\"standalone\""));

    node.transfer_leadership_and_shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// 2. Real 3-Node Multi-Raft TCP Cluster: Election, Replication, Forwarding
// ---------------------------------------------------------------------------

#[tokio::test]
async fn three_node_tcp_cluster_election_replication_and_transparent_forwarding() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];
    let shard_count = 6u16;

    let mut nodes = vec![
        TestNode::start_new(1, peers.clone(), shard_count).await,
        TestNode::start_new(2, peers.clone(), shard_count).await,
        TestNode::start_new(3, peers.clone(), shard_count).await,
    ];

    // All 3 nodes must converge on the EXACT SAME Metadata Leader within < 2 seconds.
    let mut elected_leaders = Vec::new();
    for tn in &nodes {
        let lid = tn
            .node()
            .wait_for_metadata_leader(Duration::from_secs(2))
            .await
            .expect("metadata leader must be elected within 2s");
        elected_leaders.push(lid);
    }
    assert_eq!(elected_leaders[0], elected_leaders[1]);
    assert_eq!(elected_leaders[1], elected_leaders[2]);
    let meta_leader_id = elected_leaders[0];

    let leader_count = nodes.iter().filter(|n| n.node().is_metadata_leader()).count();
    assert_eq!(leader_count, 1, "exactly one metadata leader must exist");

    // Verify all 6 shard groups elect leaders within 2 seconds and leaders spread across nodes.
    let mut distinct_shard_leaders = HashSet::new();
    for shard_id in 1..=u32::from(shard_count) {
        let l0 = nodes[0]
            .node()
            .wait_for_shard_leader(shard_id, Duration::from_secs(2))
            .await
            .expect("shard leader must be elected");
        let l1 = nodes[1]
            .node()
            .wait_for_shard_leader(shard_id, Duration::from_secs(2))
            .await
            .unwrap();
        let l2 = nodes[2]
            .node()
            .wait_for_shard_leader(shard_id, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(l0, l1);
        assert_eq!(l1, l2);
        distinct_shard_leaders.insert(l0);
    }
    assert!(
        distinct_shard_leaders.len() >= 2,
        "shard leaders should spread across cluster nodes, got: {distinct_shard_leaders:?}"
    );

    let meta_leader_idx = nodes
        .iter()
        .position(|n| n.node().node_id() == meta_leader_id)
        .unwrap();
    let meta_follower_idx = (meta_leader_idx + 1) % 3;

    // Direct propose_metadata on a Follower must fail explicitly with leader hint.
    let follower_err = nodes[meta_follower_idx]
        .node()
        .propose_metadata(b"direct-on-follower".to_vec())
        .await
        .unwrap_err();
    assert!(
        follower_err.to_string().contains("not leader"),
        "unexpected error: {follower_err}"
    );

    // Propose on Leader directly + propose_metadata_or_forward from Follower!
    let idx_a = nodes[meta_leader_idx]
        .node()
        .propose_metadata(b"meta-entry-1".to_vec())
        .await
        .unwrap();
    let idx_b = nodes[meta_follower_idx]
        .node()
        .propose_metadata_or_forward(b"meta-entry-2-from-follower".to_vec())
        .await
        .unwrap();
    let idx_c = nodes[(meta_leader_idx + 2) % 3]
        .node()
        .propose_metadata_or_forward(b"meta-entry-3-from-follower2".to_vec())
        .await
        .unwrap();
    assert!(idx_a < idx_b && idx_b < idx_c);

    // All 3 nodes must apply the exact same metadata entries in exact index order.
    let expected_meta = vec![
        (idx_a, b"meta-entry-1".to_vec()),
        (idx_b, b"meta-entry-2-from-follower".to_vec()),
        (idx_c, b"meta-entry-3-from-follower2".to_vec()),
    ];
    assert!(
        wait_until(Duration::from_secs(2), || {
            nodes
                .iter()
                .all(|n| n.applier.entries_for(METADATA_GROUP_ID) == expected_meta)
        })
        .await,
        "all 3 nodes must apply identical metadata entries: {:?}",
        nodes
            .iter()
            .map(|n| n.applier.entries_for(METADATA_GROUP_ID))
            .collect::<Vec<_>>()
    );

    // Shard replication via shard_for_key + propose_shard_or_forward initiated from a Follower.
    let shard_id = nodes[0].node().shard_for_key("topic:payments/q0");
    let shard_leader_id = nodes[0].node().shard_leader_id(shard_id).unwrap();
    let shard_follower_idx = nodes
        .iter()
        .position(|n| n.node().node_id() != shard_leader_id)
        .unwrap();
    let shard_leader_idx = nodes
        .iter()
        .position(|n| n.node().node_id() == shard_leader_id)
        .unwrap();

    let s_idx1 = nodes[shard_leader_idx]
        .node()
        .propose_shard(shard_id, b"shard-msg-1".to_vec())
        .await
        .unwrap();
    let s_idx2 = nodes[shard_follower_idx]
        .node()
        .propose_shard_or_forward(shard_id, b"shard-msg-2-forwarded".to_vec())
        .await
        .unwrap();
    assert!(s_idx1 < s_idx2);

    let expected_shard = vec![
        (s_idx1, b"shard-msg-1".to_vec()),
        (s_idx2, b"shard-msg-2-forwarded".to_vec()),
    ];
    assert!(
        wait_until(Duration::from_secs(2), || {
            nodes
                .iter()
                .all(|n| n.applier.entries_for(shard_id) == expected_shard)
        })
        .await,
        "all 3 nodes must apply identical shard entries"
    );

    // Cross-node transparent forward_to_node RPC from Follower to Leader.
    let rpc_resp = nodes[meta_follower_idx]
        .node()
        .forward_to_node(
            meta_leader_id,
            "echo.upper",
            Bytes::from_static(b"publish-order"),
        )
        .await
        .unwrap();
    assert_eq!(
        rpc_resp,
        Bytes::from(format!("node-{meta_leader_id}:PUBLISH-ORDER"))
    );

    // Local forward_to_node executes in-process.
    let follower_id = nodes[meta_follower_idx].node().node_id();
    let self_resp = nodes[meta_follower_idx]
        .node()
        .forward_to_node(follower_id, "echo.upper", Bytes::from_static(b"local"))
        .await
        .unwrap();
    assert_eq!(
        self_resp,
        Bytes::from(format!("node-{follower_id}:LOCAL"))
    );

    // Observability status check.
    let st = nodes[meta_leader_idx].node().status();
    assert_eq!(st.metadata_group.role, RaftRole::Leader);
    assert_eq!(st.peers.len(), 3);
    assert!(serde_json::to_string(&st).is_ok());

    for n in &mut nodes {
        n.stop().await;
    }
}

// ---------------------------------------------------------------------------
// 3. Real Leader Failover & Graceful Leadership Transfer Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn leader_failover_elects_new_leader_in_higher_term_and_commits() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let mut nodes = [
        TestNode::start_new(1, peers.clone(), 2).await,
        TestNode::start_new(2, peers.clone(), 2).await,
        TestNode::start_new(3, peers.clone(), 2).await,
    ];

    let initial_leader_id = nodes[0]
        .node()
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .unwrap();
    let leader_pos = nodes
        .iter()
        .position(|n| n.node().node_id() == initial_leader_id)
        .unwrap();
    let initial_term = nodes[leader_pos].node().status().metadata_group.term;

    // Commit two entries before leader goes down.
    nodes[leader_pos]
        .node()
        .propose_metadata(b"before-failover-1".to_vec())
        .await
        .unwrap();
    nodes[leader_pos]
        .node()
        .propose_metadata(b"before-failover-2".to_vec())
        .await
        .unwrap();

    // Ensure all 3 nodes received the initial commits before stopping the leader.
    assert!(
        wait_until(Duration::from_secs(2), || {
            nodes
                .iter()
                .all(|n| n.applier.payloads_for(METADATA_GROUP_ID).len() == 2)
        })
        .await
    );

    // Shut down the elected leader (triggers graceful TimeoutNow transfer + full stop).
    nodes[leader_pos].stop().await;

    let survivors: Vec<usize> = (0..3).filter(|&i| i != leader_pos).collect();

    // Surviving 2 nodes must elect a NEW leader (different from initial_leader_id) in a HIGHER term.
    assert!(
        wait_until(Duration::from_secs(3), || {
            let l0 = nodes[survivors[0]].node().metadata_leader_id();
            let l1 = nodes[survivors[1]].node().metadata_leader_id();
            matches!((l0, l1), (Some(a), Some(b)) if a == b && a != initial_leader_id)
        })
        .await,
        "remaining 2 nodes must elect a new leader"
    );

    let new_leader_id = nodes[survivors[0]].node().metadata_leader_id().unwrap();
    assert_ne!(new_leader_id, initial_leader_id);

    let new_leader_pos = survivors
        .iter()
        .copied()
        .find(|&i| nodes[i].node().node_id() == new_leader_id)
        .unwrap();
    let new_term = nodes[new_leader_pos].node().status().metadata_group.term;
    assert!(
        new_term > initial_term,
        "new leader term ({new_term}) must exceed previous term ({initial_term})"
    );

    // Commit new entries through the surviving 2-node quorum (both directly and via follower forward).
    let other_survivor_pos = survivors
        .iter()
        .copied()
        .find(|&i| i != new_leader_pos)
        .unwrap();

    nodes[new_leader_pos]
        .node()
        .propose_metadata(b"after-failover-3".to_vec())
        .await
        .unwrap();
    nodes[other_survivor_pos]
        .node()
        .propose_metadata_or_forward(b"after-failover-4".to_vec())
        .await
        .unwrap();

    let expected = vec![
        b"before-failover-1".to_vec(),
        b"before-failover-2".to_vec(),
        b"after-failover-3".to_vec(),
        b"after-failover-4".to_vec(),
    ];

    assert!(
        wait_until(Duration::from_secs(2), || {
            survivors
                .iter()
                .all(|&i| nodes[i].applier.payloads_for(METADATA_GROUP_ID) == expected)
        })
        .await,
        "surviving quorum must apply all pre- and post-failover entries in order"
    );

    for i in survivors {
        nodes[i].stop().await;
    }
}

// ---------------------------------------------------------------------------
// 4. Split-Brain / Minority Partition Safety Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn isolated_minority_node_cannot_elect_leader_or_commit() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(3);
    // Node 1 is configured in a 3-node cluster, but Peers 2 and 3 are completely unreachable.
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let mut isolated = TestNode::start_new(1, peers, 2).await;

    // Wait across multiple election timeouts: node 1 MUST NOT become leader!
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(!isolated.node().is_metadata_leader());
    assert_eq!(isolated.node().metadata_leader_id(), None);
    assert!(!isolated.node().is_shard_leader(1));
    assert!(!isolated.node().is_shard_leader(2));

    // waiting for leader must fail with explicit timeout error.
    let wait_err = isolated
        .node()
        .wait_for_metadata_leader(Duration::from_millis(300))
        .await
        .unwrap_err();
    assert!(
        wait_err.to_string().to_lowercase().contains("timed out"),
        "expected timeout error, got: {wait_err}"
    );

    // Direct proposal must be rejected.
    let direct_err = isolated
        .node()
        .propose_metadata(b"split-brain-write".to_vec())
        .await
        .unwrap_err();
    assert!(direct_err.to_string().contains("not leader"));

    // Forwarded proposal must fail with explicit timeout / no-quorum error.
    let fwd_err = isolated
        .node()
        .propose_metadata_or_forward(b"split-brain-forwarded".to_vec())
        .await
        .unwrap_err();
    assert!(
        fwd_err.to_string().to_lowercase().contains("timed out")
            || fwd_err.to_string().to_lowercase().contains("quorum"),
        "expected timeout/no-quorum error, got: {fwd_err}"
    );

    // Zero entries applied on the isolated minority node.
    assert!(isolated.applier.entries_for(METADATA_GROUP_ID).is_empty());

    isolated.stop().await;
}

// ---------------------------------------------------------------------------
// 5. Durable Restart Recovery & Log Catch-Up Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn durable_restart_recovers_persisted_state_and_catches_up_missing_entries() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let mut nodes = [
        TestNode::start_new(1, peers.clone(), 2).await,
        TestNode::start_new(2, peers.clone(), 2).await,
        TestNode::start_new(3, peers.clone(), 2).await,
    ];

    let leader_id = nodes[0]
        .node()
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .unwrap();
    let leader_pos = nodes
        .iter()
        .position(|n| n.node().node_id() == leader_id)
        .unwrap();
    let follower_pos = (leader_pos + 1) % 3;

    // Commit initial 3 entries while all 3 nodes are online.
    for i in 1..=3 {
        nodes[leader_pos]
            .node()
            .propose_metadata(format!("entry-{i}").into_bytes())
            .await
            .unwrap();
    }

    assert!(
        wait_until(Duration::from_secs(2), || {
            nodes
                .iter()
                .all(|n| n.applier.payloads_for(METADATA_GROUP_ID).len() == 3)
        })
        .await
    );

    let pre_stop_status = nodes[follower_pos].node().status().metadata_group;
    assert!(pre_stop_status.term >= 1);
    assert!(pre_stop_status.last_log_index >= 3);

    // Stop the follower completely (closes WALs, drops RedbKvStore, releases TCP port).
    nodes[follower_pos].stop().await;

    // Verify persisted WAL directory exists on disk.
    assert!(nodes[follower_pos].data_dir.join("raft/group-0").exists());

    // Commit 3 more entries while the follower is offline (surviving 2-node quorum).
    for i in 4..=6 {
        nodes[leader_pos]
            .node()
            .propose_metadata(format!("entry-{i}").into_bytes())
            .await
            .unwrap();
    }

    // Restart the follower from its persisted RedbKvStore + SegmentLog WAL on the same port.
    nodes[follower_pos].restart().await;

    // Immediately verify recovered hard-state term & log index did not regress.
    let recovered_status = nodes[follower_pos].node().status().metadata_group;
    assert!(recovered_status.term >= pre_stop_status.term);
    assert!(recovered_status.last_log_index >= pre_stop_status.last_log_index);

    // Restarted follower must catch up entries 4..=6 and apply ALL 6 entries in exact order!
    let expected_all: Vec<Vec<u8>> = (1..=6).map(|i| format!("entry-{i}").into_bytes()).collect();
    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes[follower_pos]
                .applier
                .payloads_for(METADATA_GROUP_ID)
                == expected_all
        })
        .await,
        "restarted follower failed to recover and catch up all 6 entries: got {:?}",
        nodes[follower_pos].applier.payloads_for(METADATA_GROUP_ID)
    );

    for n in &mut nodes {
        n.stop().await;
    }
}

// ---------------------------------------------------------------------------
// 6. InstallSnapshot Log Compaction & Lagging Follower Catch-Up Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn install_snapshot_catches_up_lagging_follower_after_compaction() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let mut nodes = vec![
        TestNode::start_new(1, peers.clone(), 1).await,
        TestNode::start_new(2, peers.clone(), 1).await,
        TestNode::start_new(3, peers.clone(), 1).await,
    ];

    let leader_id = nodes[0]
        .node()
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .unwrap();
    let leader_pos = nodes
        .iter()
        .position(|n| n.node().node_id() == leader_id)
        .unwrap();
    let lagging_pos = (leader_pos + 1) % 3;

    // Take lagging follower offline before committing compacted entries.
    nodes[lagging_pos].stop().await;

    let mut last_compacted_idx = 0;
    for i in 1..=5 {
        last_compacted_idx = nodes[leader_pos]
            .node()
            .propose_metadata(format!("snap-entry-{i}").into_bytes())
            .await
            .unwrap();
    }

    // Compact leader's metadata log into a snapshot up through `last_compacted_idx`.
    let snap_bytes = b"metadata-snapshot-state-v5".to_vec();
    nodes[leader_pos]
        .node()
        .create_snapshot(METADATA_GROUP_ID, last_compacted_idx, snap_bytes.clone())
        .await
        .unwrap();
    assert_eq!(
        nodes[leader_pos]
            .node()
            .status()
            .metadata_group
            .snapshot_index,
        last_compacted_idx
    );

    // Append one post-snapshot entry so the follower must apply snapshot AND tail log entries.
    let post_snap_idx = nodes[leader_pos]
        .node()
        .propose_metadata(b"post-snapshot-entry-6".to_vec())
        .await
        .unwrap();
    assert_eq!(post_snap_idx, last_compacted_idx + 1);

    // Restart lagging follower; leader must replicate via InstallSnapshot + AppendEntries!
    nodes[lagging_pos].restart().await;

    assert!(
        wait_until(Duration::from_secs(3), || {
            let snaps = nodes[lagging_pos].applier.snapshots_for(METADATA_GROUP_ID);
            let entries = nodes[lagging_pos].applier.entries_for(METADATA_GROUP_ID);
            snaps.iter().any(|(idx, data)| *idx == last_compacted_idx && *data == snap_bytes)
                && entries
                    .iter()
                    .any(|(idx, data)| *idx == post_snap_idx && data == b"post-snapshot-entry-6")
        })
        .await,
        "lagging follower did not receive InstallSnapshot + post-snapshot entry: snaps={:?}, entries={:?}",
        nodes[lagging_pos].applier.snapshots_for(METADATA_GROUP_ID),
        nodes[lagging_pos].applier.entries_for(METADATA_GROUP_ID),
    );

    for n in &mut nodes {
        n.stop().await;
    }
}

// ---------------------------------------------------------------------------
// 7. Concurrent Multi-Shard Proposals & Multiplexed TCP Stress Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_multi_shard_proposals_converge_identically_across_all_nodes() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];
    let shard_count = 4u16;

    let mut nodes = vec![
        TestNode::start_new(1, peers.clone(), shard_count).await,
        TestNode::start_new(2, peers.clone(), shard_count).await,
        TestNode::start_new(3, peers.clone(), shard_count).await,
    ];

    for shard in 1..=u32::from(shard_count) {
        nodes[0]
            .node()
            .wait_for_shard_leader(shard, Duration::from_secs(2))
            .await
            .unwrap();
    }

    // Fire 48 concurrent proposals from all 3 nodes across all 4 shards via transparent forwarding.
    let mut handles = Vec::new();
    for i in 0..48u32 {
        let sender_node = Arc::clone(nodes[(i % 3) as usize].node());
        let shard_id = (i % u32::from(shard_count)) + 1;
        let payload = format!("concurrent-msg-{i}").into_bytes();
        handles.push(tokio::spawn(async move {
            let idx = sender_node
                .propose_shard_or_forward(shard_id, payload)
                .await
                .expect("concurrent forwarded shard proposal must succeed");
            (shard_id, idx)
        }));
    }

    let mut indices_per_shard: HashMap<u32, HashSet<u64>> = HashMap::new();
    for h in handles {
        let (shard_id, idx) = h.await.unwrap();
        assert!(
            indices_per_shard.entry(shard_id).or_default().insert(idx),
            "duplicate log index {idx} assigned in shard {shard_id}"
        );
    }

    // Every shard must have 12 entries and all 3 nodes must converge to IDENTICAL ordered logs!
    for shard_id in 1..=u32::from(shard_count) {
        assert_eq!(indices_per_shard[&shard_id].len(), 12);
        assert!(
            wait_until(Duration::from_secs(3), || {
                let e0 = nodes[0].applier.entries_for(shard_id);
                let e1 = nodes[1].applier.entries_for(shard_id);
                let e2 = nodes[2].applier.entries_for(shard_id);
                e0.len() == 12 && e0 == e1 && e1 == e2
            })
            .await,
            "all 3 nodes did not converge identically on shard {shard_id}"
        );
    }

    for n in &mut nodes {
        n.stop().await;
    }
}

// ---------------------------------------------------------------------------
// 8. Dynamic Online Cluster Membership (add_node / remove_node) Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dynamic_membership_add_and_remove_node_in_live_cluster() {
    let _slot = acquire_cluster_slot().await;
    let addrs = reserve_free_ports(4);
    let initial_peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];
    let shard_count = 3u16;

    let mut nodes = vec![
        TestNode::start_new(1, initial_peers.clone(), shard_count).await,
        TestNode::start_new(2, initial_peers.clone(), shard_count).await,
        TestNode::start_new(3, initial_peers.clone(), shard_count).await,
    ];

    // Wait for initial 3-node cluster elections across metadata + all shards.
    let meta_leader_id = nodes[0]
        .node()
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .expect("3-node metadata leader must be elected");
    for shard_id in 1..=u32::from(shard_count) {
        nodes[0]
            .node()
            .wait_for_shard_leader(shard_id, Duration::from_secs(2))
            .await
            .expect("shard leader must be elected");
    }

    // Verify initial membership was persisted in RedbKvStore (`raft/membership`).
    for tn in &nodes {
        assert_eq!(tn.persisted_membership(), initial_peers);
        assert_eq!(tn.node().peers(), initial_peers);
    }

    // Validate explicit rejection of invalid membership IDs.
    let zero_add_err = nodes[0]
        .node()
        .add_node(PeerConfig {
            id: 0,
            addr: addrs[3],
        })
        .await
        .unwrap_err();
    assert!(zero_add_err.to_string().contains("peer.id"));

    let zero_rm_err = nodes[0].node().remove_node(0).await.unwrap_err();
    assert!(zero_rm_err.to_string().contains("node_id"));

    let unknown_rm_err = nodes[0].node().remove_node(99).await.unwrap_err();
    assert!(unknown_rm_err.to_string().contains("not an active member"));

    // Commit historical metadata & shard entries BEFORE Node 4 joins.
    let leader_idx = nodes
        .iter()
        .position(|n| n.node().node_id() == meta_leader_id)
        .unwrap();
    let follower_idx = (leader_idx + 1) % 3;

    nodes[leader_idx]
        .node()
        .propose_metadata(b"pre-add-meta-1".to_vec())
        .await
        .unwrap();
    nodes[follower_idx]
        .node()
        .propose_metadata_or_forward(b"pre-add-meta-2".to_vec())
        .await
        .unwrap();

    let target_shard = nodes[0].node().shard_for_key("dynamic-membership-queue");
    nodes[0]
        .node()
        .propose_shard_or_forward(target_shard, b"pre-add-shard-1".to_vec())
        .await
        .unwrap();
    nodes[1]
        .node()
        .propose_shard_or_forward(target_shard, b"pre-add-shard-2".to_vec())
        .await
        .unwrap();

    assert!(
        wait_until(Duration::from_secs(2), || {
            nodes.iter().all(|n| {
                n.applier.payloads_for(METADATA_GROUP_ID).len() == 2
                    && n.applier.payloads_for(target_shard).len() == 2
            })
        })
        .await
    );

    // Dynamically boot Node 4 on addrs[3] and add it to the live cluster via a Follower!
    let node4_peer = PeerConfig { id: 4, addr: addrs[3] };
    let mut four_peers = initial_peers.clone();
    four_peers.push(node4_peer.clone());

    let mut node4 = TestNode::start_new(4, four_peers.clone(), shard_count).await;

    nodes[follower_idx]
        .node()
        .add_node(node4_peer.clone())
        .await
        .expect("dynamic add_node(4) must succeed via follower forwarding");

    // Calling node immediately reflects live 4-node membership in peers() and status().
    assert_eq!(nodes[follower_idx].node().peers(), four_peers);
    assert_eq!(nodes[follower_idx].node().status().peers.len(), 4);

    // All 3 original nodes + Node 4 must converge on persisted 4-node membership and catch up ALL
    // pre-existing committed metadata and shard entries!
    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes.iter().all(|n| {
                n.node().peers() == four_peers && n.persisted_membership() == four_peers
            }) && node4.node().peers() == four_peers
                && node4.persisted_membership() == four_peers
                && node4.applier.payloads_for(METADATA_GROUP_ID)
                    == vec![b"pre-add-meta-1".to_vec(), b"pre-add-meta-2".to_vec()]
                && node4.applier.payloads_for(target_shard)
                    == vec![b"pre-add-shard-1".to_vec(), b"pre-add-shard-2".to_vec()]
        })
        .await,
        "Node 4 failed to catch up committed metadata/shard logs: meta={:?}, shard={:?}",
        node4.applier.payloads_for(METADATA_GROUP_ID),
        node4.applier.payloads_for(target_shard)
    );

    // Commit new entries across the live 4-node cluster and verify cross-node forwarding to Node 4.
    nodes[leader_idx]
        .node()
        .propose_metadata_or_forward(b"post-add-meta-3".to_vec())
        .await
        .unwrap();
    node4
        .node()
        .propose_shard_or_forward(target_shard, b"post-add-shard-3".to_vec())
        .await
        .unwrap();

    let expected_meta_4 = vec![
        b"pre-add-meta-1".to_vec(),
        b"pre-add-meta-2".to_vec(),
        b"post-add-meta-3".to_vec(),
    ];
    let expected_shard_4 = vec![
        b"pre-add-shard-1".to_vec(),
        b"pre-add-shard-2".to_vec(),
        b"post-add-shard-3".to_vec(),
    ];
    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes.iter().all(|n| {
                n.applier.payloads_for(METADATA_GROUP_ID) == expected_meta_4
                    && n.applier.payloads_for(target_shard) == expected_shard_4
            }) && node4.applier.payloads_for(METADATA_GROUP_ID) == expected_meta_4
                && node4.applier.payloads_for(target_shard) == expected_shard_4
        })
        .await,
        "4-node cluster failed to replicate post-add entries to all 4 nodes"
    );

    let fwd_to_4 = nodes[0]
        .node()
        .forward_to_node(4, "echo.upper", Bytes::from_static(b"welcome-node4"))
        .await
        .expect("dynamic transport must connect immediately to newly added Node 4");
    assert_eq!(fwd_to_4, Bytes::from_static(b"node-4:WELCOME-NODE4"));

    // Dynamically remove Node 4 via a Follower and verify surviving 3-node cluster converges!
    nodes[follower_idx]
        .node()
        .remove_node(4)
        .await
        .expect("dynamic remove_node(4) must succeed");

    assert_eq!(nodes[follower_idx].node().peers(), initial_peers);
    assert_eq!(nodes[follower_idx].node().status().peers.len(), 3);

    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes.iter().all(|n| {
                n.node().peers() == initial_peers
                    && n.node().status().peers.len() == 3
                    && n.persisted_membership() == initial_peers
            })
        })
        .await,
        "surviving 3 nodes must converge back to 3-node membership"
    );

    // Forwarding to removed Node 4 must now fail cleanly because transport removed peer 4.
    assert!(
        nodes[0]
            .node()
            .forward_to_node(4, "echo.upper", Bytes::from_static(b"removed"))
            .await
            .is_err()
    );

    // Surviving 3-node cluster continues committing cleanly even while Node 4 is still running.
    nodes[0]
        .node()
        .propose_metadata_or_forward(b"post-remove-meta-4".to_vec())
        .await
        .unwrap();
    nodes[1]
        .node()
        .propose_shard_or_forward(target_shard, b"post-remove-shard-4".to_vec())
        .await
        .unwrap();

    // Stop Node 4 AND stop one of the 3 surviving nodes: remaining 2 nodes MUST still achieve
    // majority quorum (2 > 3/2), proving quorum shrunk back from 3 (of 4) to 2 (of 3)!
    node4.stop().await;
    nodes[2].stop().await;

    nodes[0]
        .node()
        .propose_metadata_or_forward(b"two-of-three-quorum-meta-5".to_vec())
        .await
        .expect("2 remaining nodes of 3-node cluster must still commit after removing Node 4");

    let expected_meta_final = vec![
        b"pre-add-meta-1".to_vec(),
        b"pre-add-meta-2".to_vec(),
        b"post-add-meta-3".to_vec(),
        b"post-remove-meta-4".to_vec(),
        b"two-of-three-quorum-meta-5".to_vec(),
    ];
    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes[0].applier.payloads_for(METADATA_GROUP_ID) == expected_meta_final
                && nodes[1].applier.payloads_for(METADATA_GROUP_ID) == expected_meta_final
        })
        .await
    );

    nodes[0].stop().await;
    nodes[1].stop().await;

    // Verify rejecting removal of the last remaining node in a 1-node cluster.
    let single_addr = reserve_free_ports(1)[0];
    let mut single_node = TestNode::start_new(
        1,
        vec![PeerConfig {
            id: 1,
            addr: single_addr,
        }],
        1,
    )
    .await;
    single_node
        .node()
        .wait_for_metadata_leader(Duration::from_secs(2))
        .await
        .unwrap();
    let last_node_err = single_node.node().remove_node(1).await.unwrap_err();
    assert!(
        last_node_err.to_string().contains("last remaining node"),
        "unexpected error removing last node: {last_node_err}"
    );
    single_node.stop().await;
}

// ---------------------------------------------------------------------------
// 9. TLS & mTLS Encrypted Internal Multi-Raft Transport Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn three_node_cluster_with_tls_encrypted_raft_transport() {
    let _slot = acquire_cluster_slot().await;
    let cert_dir = TempDir::new().unwrap();
    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = cert_dir.path().join("raft-cert.pem");
    let key_path = cert_dir.path().join("raft-key.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    let tls_cfg = TlsConfig {
        enabled: true,
        cert_path: Some(cert_path),
        key_path: Some(key_path),
        client_ca_path: None,
        raft_tls_enabled: true,
        raft_server_name: Some("localhost".into()),
        rocketmq_tls_enabled: false,
    };

    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];
    let shard_count = 4u16;

    let mut nodes = vec![
        TestNode::start_new_with_tls(1, peers.clone(), shard_count, tls_cfg.clone()).await,
        TestNode::start_new_with_tls(2, peers.clone(), shard_count, tls_cfg.clone()).await,
        TestNode::start_new_with_tls(3, peers.clone(), shard_count, tls_cfg).await,
    ];

    for tn in &nodes {
        assert!(tn.node().is_tls_enabled());
    }

    // Verify all 3 nodes elect the exact same Metadata Leader over TLS.
    let mut elected = Vec::new();
    for tn in &nodes {
        let lid = tn
            .node()
            .wait_for_metadata_leader(Duration::from_secs(3))
            .await
            .expect("TLS cluster must elect metadata leader");
        elected.push(lid);
    }
    assert_eq!(elected[0], elected[1]);
    assert_eq!(elected[1], elected[2]);
    let meta_leader_id = elected[0];

    let leader_idx = nodes
        .iter()
        .position(|n| n.node().node_id() == meta_leader_id)
        .unwrap();
    let follower_idx = (leader_idx + 1) % 3;

    // Verify a raw plaintext TCP client cannot speak Raft wire protocol to the TLS listener.
    {
        let mut plain_stream = TcpStream::connect(addrs[leader_idx]).await.unwrap();
        plain_stream
            .write_all(b"\x00\x00\x00\x0cplaintext!!!")
            .await
            .unwrap();
        let _ = plain_stream.flush().await;
        let mut reply_buf = [0u8; 32];
        let read_res =
            tokio::time::timeout(Duration::from_millis(500), plain_stream.read(&mut reply_buf))
                .await;
        match read_res {
            Ok(Ok(0)) | Ok(Err(_)) => {}
            Ok(Ok(n)) => {
                // TLS alert record (0x15) returned before closing the non-TLS socket.
                assert_eq!(
                    reply_buf[0], 0x15,
                    "expected TLS alert or close for plaintext client, got {n} bytes: {:?}",
                    &reply_buf[..n]
                );
            }
            Err(_) => {}
        }
    }

    // Verify majority replication over TLS (direct on Leader + forwarded from Follower).
    let idx1 = nodes[leader_idx]
        .node()
        .propose_metadata(b"tls-meta-1".to_vec())
        .await
        .unwrap();
    let idx2 = nodes[follower_idx]
        .node()
        .propose_metadata_or_forward(b"tls-meta-2-forwarded".to_vec())
        .await
        .unwrap();
    assert!(idx1 < idx2);

    let shard_id = nodes[0].node().shard_for_key("tls-encrypted-shard");
    let _ = nodes[0]
        .node()
        .wait_for_shard_leader(shard_id, Duration::from_secs(3))
        .await
        .unwrap();
    nodes[follower_idx]
        .node()
        .propose_shard_or_forward(shard_id, b"tls-shard-msg-1".to_vec())
        .await
        .unwrap();

    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes.iter().all(|n| {
                n.applier.payloads_for(METADATA_GROUP_ID)
                    == vec![b"tls-meta-1".to_vec(), b"tls-meta-2-forwarded".to_vec()]
                    && n.applier.payloads_for(shard_id) == vec![b"tls-shard-msg-1".to_vec()]
            })
        })
        .await,
        "all 3 TLS nodes must replicate and apply metadata & shard entries identically"
    );

    // Verify cross-node transparent `forward_to_node` RPC over TLS transport!
    let rpc_resp = nodes[follower_idx]
        .node()
        .forward_to_node(
            meta_leader_id,
            "echo.upper",
            Bytes::from_static(b"encrypted-forward"),
        )
        .await
        .expect("cross-node forward_to_node must succeed over TLS");
    assert_eq!(
        rpc_resp,
        Bytes::from(format!("node-{meta_leader_id}:ENCRYPTED-FORWARD"))
    );

    for n in &mut nodes {
        n.stop().await;
    }
}

#[tokio::test]
async fn three_node_cluster_with_mtls_encrypted_raft_transport() {
    let _slot = acquire_cluster_slot().await;
    let cert_dir = TempDir::new().unwrap();

    // Generate a dedicated Cluster CA certificate.
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "RustMQ Test Raft CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::from_params(&ca_params, &ca_key);

    // Generate a peer certificate signed by the Cluster CA supporting both ServerAuth and ClientAuth.
    let mut leaf_params = CertificateParams::new(vec!["localhost".into()]).unwrap();
    leaf_params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let leaf_key = KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_issuer).unwrap();

    let ca_path = cert_dir.path().join("ca.pem");
    let cert_path = cert_dir.path().join("node.pem");
    let key_path = cert_dir.path().join("node-key.pem");
    fs::write(&ca_path, ca_cert.pem()).unwrap();
    fs::write(&cert_path, leaf_cert.pem()).unwrap();
    fs::write(&key_path, leaf_key.serialize_pem()).unwrap();

    let mtls_cfg = TlsConfig {
        enabled: true,
        cert_path: Some(cert_path),
        key_path: Some(key_path),
        client_ca_path: Some(ca_path),
        raft_tls_enabled: true,
        raft_server_name: Some("localhost".into()),
        rocketmq_tls_enabled: false,
    };

    let addrs = reserve_free_ports(3);
    let peers = vec![
        PeerConfig { id: 1, addr: addrs[0] },
        PeerConfig { id: 2, addr: addrs[1] },
        PeerConfig { id: 3, addr: addrs[2] },
    ];

    let mut nodes = vec![
        TestNode::start_new_with_tls(1, peers.clone(), 2, mtls_cfg.clone()).await,
        TestNode::start_new_with_tls(2, peers.clone(), 2, mtls_cfg.clone()).await,
        TestNode::start_new_with_tls(3, peers.clone(), 2, mtls_cfg).await,
    ];

    let meta_leader_id = nodes[0]
        .node()
        .wait_for_metadata_leader(Duration::from_secs(3))
        .await
        .expect("mTLS cluster must elect metadata leader");
    let follower_idx = nodes
        .iter()
        .position(|n| n.node().node_id() != meta_leader_id)
        .unwrap();

    nodes[follower_idx]
        .node()
        .propose_metadata_or_forward(b"mtls-verified-entry".to_vec())
        .await
        .expect("proposal must replicate over mTLS");

    assert!(
        wait_until(Duration::from_secs(3), || {
            nodes.iter().all(|n| {
                n.applier.payloads_for(METADATA_GROUP_ID) == vec![b"mtls-verified-entry".to_vec()]
            })
        })
        .await
    );

    let resp = nodes[follower_idx]
        .node()
        .forward_to_node(meta_leader_id, "echo.upper", Bytes::from_static(b"mtls-ok"))
        .await
        .expect("forward_to_node must succeed over mTLS");
    assert_eq!(resp, Bytes::from(format!("node-{meta_leader_id}:MTLS-OK")));

    for n in &mut nodes {
        n.stop().await;
    }
}
