use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::RwLock;
use rustmq_common::{Result, RustMqError};
use rustmq_config::ClusterMode;
use rustmq_core_rmq::{RabbitMqBroker, RmqCommand};
use rustmq_core_rocket::{
    ClusterBrokerEndpoint, RocketMqBroker, RocketReplicatedCommand, SubscriptionGroupConfig,
    TopicConfig,
};
use rustmq_raft::{BoxFuture, ClusterNode, ForwardHandler, METADATA_GROUP_ID, StateMachineApplier};
use rustmq_storage::{KvNamespace, KvStore, RedbKvStore};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

const BRIDGE_APPLIED_PREFIX: &[u8] = b"cluster_bridge/applied/";
const PEER_PRUNE_INTERVAL: Duration = Duration::from_secs(1);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

fn bridge_applied_key(group_id: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(BRIDGE_APPLIED_PREFIX.len() + 4);
    key.extend_from_slice(BRIDGE_APPLIED_PREFIX);
    key.extend_from_slice(&group_id.to_be_bytes());
    key
}

fn load_applied_indices(meta_kv: &RedbKvStore) -> HashMap<u32, u64> {
    let mut map = HashMap::new();
    match meta_kv.scan_prefix(KvNamespace::MetaCluster, BRIDGE_APPLIED_PREFIX) {
        Ok(entries) => {
            for (k, v) in entries {
                if k.len() == BRIDGE_APPLIED_PREFIX.len() + 4 && v.len() == 8 {
                    let group_id =
                        u32::from_be_bytes(k[BRIDGE_APPLIED_PREFIX.len()..].try_into().unwrap());
                    let idx = u64::from_be_bytes(v.try_into().unwrap());
                    map.insert(group_id, idx);
                }
            }
        }
        Err(e) => {
            warn!(error = %e, "failed to load ClusterBridge applied watermarks from meta_kv");
        }
    }
    map
}

async fn persist_applied_index(meta_kv: Arc<RedbKvStore>, group_id: u32, index: u64) {
    let key = bridge_applied_key(group_id);
    let val = index.to_be_bytes();
    let res = tokio::task::spawn_blocking(move || {
        meta_kv.put(KvNamespace::MetaCluster, &key, &val)
    })
    .await;
    match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            warn!(group_id, index, error = %e, "failed to persist ClusterBridge applied index");
        }
        Err(e) => {
            warn!(group_id, index, error = %e, "ClusterBridge applied index persist task panicked");
        }
    }
}

fn prune_removed_brokers(
    known_brokers: &RwLock<BTreeMap<u64, ClusterBrokerEndpoint>>,
    cluster: &ClusterNode,
    rocket_apply: &Option<Arc<RocketMqBroker>>,
) {
    let active_ids: HashSet<u64> = cluster.peers().into_iter().map(|p| p.id).collect();
    let mut map = known_brokers.write();
    let before = map.len();
    map.retain(|node_id, _| active_ids.contains(node_id));
    if map.len() != before {
        let merged: Vec<ClusterBrokerEndpoint> = map.values().cloned().collect();
        drop(map);
        if let Some(broker) = rocket_apply {
            broker.update_cluster_brokers(merged);
        }
    }
}

/// Serializable replication envelope routed across Metadata Raft Group (0) and Data Shards (1..=N).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterEnvelope {
    RmqMeta {
        origin_node_id: u64,
        cmd: RmqCommand,
    },
    RmqData {
        origin_node_id: u64,
        shard_key: String,
        cmd: RmqCommand,
    },
    RocketBrokerAnnounce {
        origin_node_id: u64,
        endpoint: ClusterBrokerEndpoint,
    },
    RocketMeta {
        origin_node_id: u64,
        cmd: RocketReplicatedCommand,
    },
    RocketData {
        origin_node_id: u64,
        shard_key: String,
        cmd: RocketReplicatedCommand,
    },
    /// Legacy envelopes retained for backward compatibility with existing tests/WALs.
    RocketTopicSync {
        origin_node_id: u64,
        topic: TopicConfig,
    },
    RocketGroupSync {
        origin_node_id: u64,
        group: SubscriptionGroupConfig,
    },
}

struct ClusterStateApplier {
    tx: mpsc::UnboundedSender<(u32, u64, ClusterEnvelope)>,
}

impl StateMachineApplier for ClusterStateApplier {
    fn apply(&self, group_id: u32, index: u64, payload: &[u8]) -> Result<()> {
        let envelope: ClusterEnvelope = serde_json::from_slice(payload).map_err(|e| {
            RustMqError::Protocol(format!(
                "failed to decode cluster raft envelope (group={group_id}, index={index}): {e}"
            ))
        })?;
        let _ = self.tx.send((group_id, index, envelope));
        Ok(())
    }
}

struct NodePingForwardHandler {
    node_id: u64,
}

impl ForwardHandler for NodePingForwardHandler {
    fn handle(&self, _kind: &str, payload: Bytes) -> BoxFuture<'_, Result<Bytes>> {
        let node_id = self.node_id;
        Box::pin(async move {
            let reply = serde_json::json!({
                "node_id": node_id,
                "echo_bytes": payload.len(),
            });
            let bytes =
                serde_json::to_vec(&reply).map_err(|e| RustMqError::Protocol(e.to_string()))?;
            Ok(Bytes::from(bytes))
        })
    }
}

pub struct ClusterBridge {
    tasks: Vec<JoinHandle<()>>,
}

impl ClusterBridge {
    /// Connects `ClusterNode` Multi-Raft replication (both async metadata replication AND
    /// synchronous Quorum/Data majority commit) and transparent cross-node forwarding
    /// to both the RabbitMQ and RocketMQ engines.
    pub fn attach(
        cluster: Arc<ClusterNode>,
        meta_kv: Arc<RedbKvStore>,
        rmq: Option<Arc<RabbitMqBroker>>,
        rocket: Option<Arc<RocketMqBroker>>,
        local_rocket_endpoint: Option<ClusterBrokerEndpoint>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        let mut tasks = Vec::new();
        let local_node_id = cluster.node_id();

        cluster.register_forward_handler(
            "node.ping",
            Arc::new(NodePingForwardHandler {
                node_id: local_node_id,
            }),
        );

        if cluster.mode() == ClusterMode::Standalone {
            return Self { tasks };
        }

        // Load durable per-group applied watermarks BEFORE registering the Raft applier so
        // historical Raft log replay on restart never duplicates already-persisted messages.
        let mut applied_indices = load_applied_indices(&meta_kv);

        // Ordered async Raft apply consumer preserving exact Raft index order without blocking actors.
        let (apply_tx, mut apply_rx) = mpsc::unbounded_channel::<(u32, u64, ClusterEnvelope)>();
        cluster.register_default_applier(Arc::new(ClusterStateApplier { tx: apply_tx }));

        let known_brokers: Arc<RwLock<BTreeMap<u64, ClusterBrokerEndpoint>>> =
            Arc::new(RwLock::new(BTreeMap::new()));
        if let Some(ep) = &local_rocket_endpoint {
            known_brokers.write().insert(local_node_id, ep.clone());
        }

        let cluster_apply = Arc::clone(&cluster);
        let meta_kv_apply = Arc::clone(&meta_kv);
        let rmq_apply = rmq.clone();
        let rocket_apply = rocket.clone();
        let brokers_apply = Arc::clone(&known_brokers);
        let mut apply_shutdown = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            let mut prune_tick = tokio::time::interval(PEER_PRUNE_INTERVAL);
            prune_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    maybe_item = apply_rx.recv() => {
                        let Some((group_id, index, envelope)) = maybe_item else {
                            break;
                        };
                        let prev_applied = applied_indices.get(&group_id).copied().unwrap_or(0);
                        match envelope {
                            ClusterEnvelope::RocketBrokerAnnounce { origin_node_id, endpoint } => {
                                // `known_brokers` is in-memory; always replay announces so restarted
                                // nodes rebuild active cluster routing, filtering out removed peers.
                                let active_ids: HashSet<u64> = cluster_apply
                                    .peers()
                                    .into_iter()
                                    .map(|p| p.id)
                                    .collect();
                                let merged: Vec<ClusterBrokerEndpoint> = {
                                    let mut map = brokers_apply.write();
                                    if active_ids.contains(&origin_node_id) {
                                        map.insert(origin_node_id, endpoint);
                                    }
                                    map.retain(|node_id, _| active_ids.contains(node_id));
                                    map.values().cloned().collect()
                                };
                                if let Some(broker) = &rocket_apply {
                                    broker.update_cluster_brokers(merged);
                                }
                                if index > prev_applied {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RmqMeta { origin_node_id, cmd }
                            | ClusterEnvelope::RmqData { origin_node_id, cmd, .. } => {
                                if index <= prev_applied {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rmq_apply
                                    && let Err(e) = broker.apply_replicated_command(cmd).await
                                {
                                    ok = false;
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RabbitMQ command"
                                    );
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RocketMeta { origin_node_id, cmd }
                            | ClusterEnvelope::RocketData { origin_node_id, cmd, .. } => {
                                if index <= prev_applied {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.apply_replicated_command(cmd).await
                                {
                                    ok = false;
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RocketMQ command"
                                    );
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RocketTopicSync { origin_node_id, topic } => {
                                if index <= prev_applied {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.upsert_topic(topic)
                                {
                                    ok = false;
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RocketMQ topic config"
                                    );
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RocketGroupSync { origin_node_id, group } => {
                                if index <= prev_applied {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.upsert_subscription_group(group)
                                {
                                    ok = false;
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RocketMQ subscription group"
                                    );
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                        }
                    }
                    _ = prune_tick.tick() => {
                        prune_removed_brokers(&brokers_apply, &cluster_apply, &rocket_apply);
                    }
                    res = apply_shutdown.changed() => {
                        if res.is_err() || *apply_shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
        }));

        // Wire RabbitMQ replication (Metadata Group 0 + Data Shards + Synchronous Quorum Commit!).
        if let Some(rmq_broker) = &rmq {
            let (prop_tx, mut prop_rx) = mpsc::unbounded_channel::<ClusterEnvelope>();
            let prop_tx_hook = prop_tx.clone();
            rmq_broker.set_replication_hook(Some(Arc::new(move |cmd: RmqCommand| {
                let envelope = match &cmd {
                    RmqCommand::Enqueue { vhost, queue, .. }
                    | RmqCommand::Ack { vhost, queue, .. }
                    | RmqCommand::Nack { vhost, queue, .. }
                    | RmqCommand::PurgeQueue { vhost, name: queue } => ClusterEnvelope::RmqData {
                        origin_node_id: local_node_id,
                        shard_key: format!("rmq:{vhost}:{queue}"),
                        cmd,
                    },
                    _ => ClusterEnvelope::RmqMeta {
                        origin_node_id: local_node_id,
                        cmd,
                    },
                };
                let _ = prop_tx_hook.send(envelope);
                Ok(())
            })));

            // Synchronous majority commit hook for RabbitMQ Quorum Queues (waits for Raft commit
            // BEFORE returning Publisher Confirm Ack!).
            let cluster_quorum = Arc::clone(&cluster);
            rmq_broker.set_quorum_commit_hook(Some(Arc::new(move |cmd: RmqCommand| {
                let cluster = Arc::clone(&cluster_quorum);
                Box::pin(async move {
                    let shard_key = match &cmd {
                        RmqCommand::Enqueue { vhost, queue, .. }
                        | RmqCommand::Ack { vhost, queue, .. }
                        | RmqCommand::Nack { vhost, queue, .. }
                        | RmqCommand::PurgeQueue { vhost, name: queue } => {
                            format!("rmq:{vhost}:{queue}")
                        }
                        _ => "rmq:meta".to_string(),
                    };
                    let env = ClusterEnvelope::RmqData {
                        origin_node_id: local_node_id,
                        shard_key: shard_key.clone(),
                        cmd,
                    };
                    let bytes = serde_json::to_vec(&env)
                        .map_err(|e| RustMqError::Protocol(e.to_string()))?;
                    let shard = cluster.shard_for_key(&shard_key);
                    cluster.propose_shard_or_forward(shard, bytes).await?;
                    Ok(())
                })
            })));

            let cluster_prop = Arc::clone(&cluster);
            let mut prop_shutdown = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        maybe_env = prop_rx.recv() => {
                            let Some(env) = maybe_env else {
                                break;
                            };
                            let Ok(bytes) = serde_json::to_vec(&env) else {
                                continue;
                            };
                            let res = match &env {
                                ClusterEnvelope::RmqData { shard_key, .. } => {
                                    let shard = cluster_prop.shard_for_key(shard_key);
                                    cluster_prop.propose_shard_or_forward(shard, bytes).await
                                }
                                _ => cluster_prop.propose_metadata_or_forward(bytes).await,
                            };
                            if let Err(e) = res {
                                debug!(error = %e, "cluster RabbitMQ replication proposal deferred/failed");
                            }
                        }
                        res = prop_shutdown.changed() => {
                            if res.is_err() || *prop_shutdown.borrow() {
                                break;
                            }
                        }
                    }
                }
            }));
        }

        // Wire RocketMQ Metadata Raft replication + Synchronous Master->Slave Data Shard commit!
        if let Some(rocket_broker) = &rocket {
            let (rprop_tx, mut rprop_rx) = mpsc::unbounded_channel::<ClusterEnvelope>();
            rocket_broker.set_meta_replication_hook(Some(Arc::new(
                move |cmd: RocketReplicatedCommand| {
                    let _ = rprop_tx.send(ClusterEnvelope::RocketMeta {
                        origin_node_id: local_node_id,
                        cmd,
                    });
                    Ok(())
                },
            )));

            let cluster_rocket_sync = Arc::clone(&cluster);
            rocket_broker.set_sync_data_commit_hook(Some(Arc::new(
                move |cmd: RocketReplicatedCommand| {
                    let cluster = Arc::clone(&cluster_rocket_sync);
                    Box::pin(async move {
                        let shard_key = match &cmd {
                            RocketReplicatedCommand::ReplicateMessage {
                                topic, queue_id, ..
                            } => format!("rocket:{topic}:{queue_id}"),
                            _ => "rocket:meta".to_string(),
                        };
                        let env = ClusterEnvelope::RocketData {
                            origin_node_id: local_node_id,
                            shard_key: shard_key.clone(),
                            cmd,
                        };
                        let bytes = serde_json::to_vec(&env)
                            .map_err(|e| RustMqError::Protocol(e.to_string()))?;
                        let shard = cluster.shard_for_key(&shard_key);
                        cluster.propose_shard_or_forward(shard, bytes).await?;
                        Ok(())
                    })
                },
            )));

            let cluster_rprop = Arc::clone(&cluster);
            let mut rprop_shutdown = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        maybe_env = rprop_rx.recv() => {
                            let Some(env) = maybe_env else {
                                break;
                            };
                            let Ok(bytes) = serde_json::to_vec(&env) else {
                                continue;
                            };
                            if let Err(e) = cluster_rprop.propose_metadata_or_forward(bytes).await {
                                debug!(error = %e, "cluster RocketMQ metadata proposal deferred/failed");
                            }
                        }
                        res = rprop_shutdown.changed() => {
                            if res.is_err() || *rprop_shutdown.borrow() {
                                break;
                            }
                        }
                    }
                }
            }));
        }

        // Announce this node's RocketMQ endpoint through Metadata Raft Group 0 once a Leader is elected.
        if let Some(endpoint) = local_rocket_endpoint {
            let cluster_ann = Arc::clone(&cluster);
            let mut ann_shutdown = shutdown_rx;
            tasks.push(tokio::spawn(async move {
                loop {
                    if *ann_shutdown.borrow() {
                        break;
                    }
                    if cluster_ann
                        .wait_for_group_leader(METADATA_GROUP_ID, std::time::Duration::from_secs(2))
                        .await
                        .is_ok()
                    {
                        let env = ClusterEnvelope::RocketBrokerAnnounce {
                            origin_node_id: local_node_id,
                            endpoint: endpoint.clone(),
                        };
                        if let Ok(bytes) = serde_json::to_vec(&env)
                            && cluster_ann.propose_metadata_or_forward(bytes).await.is_ok()
                        {
                            break;
                        }
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
                        res = ann_shutdown.changed() => {
                            if res.is_err() || *ann_shutdown.borrow() {
                                break;
                            }
                        }
                    }
                }
            }));
        }

        Self { tasks }
    }

    pub async fn shutdown(self) {
        for mut task in self.tasks {
            tokio::select! {
                _ = &mut task => {}
                _ = tokio::time::sleep(SHUTDOWN_DRAIN_TIMEOUT) => {
                    task.abort();
                    let _ = task.await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustmq_config::{PeerConfig, RustMqConfig};
    use rustmq_core_rmq::QueueDeclareOptions;
    use rustmq_storage::StorageHub;
    use tempfile::tempdir;

    #[tokio::test]
    async fn cluster_bridge_removes_unauth_forwarders_and_deduplicates_replayed_entries_across_restart() {
        let dir = tempdir().unwrap();
        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = "127.0.0.1:0".parse().unwrap();
        cfg.cluster.default_replication_factor = 1;
        cfg.cluster.data_shard_count = 2;
        cfg.cluster.peers = vec![PeerConfig {
            id: 1,
            addr: "127.0.0.1:19801".parse().unwrap(),
        }];

        // Phase 1: Start single-node cluster, attach ClusterBridge, commit a replicated RMQ Enqueue
        // from remote origin_node_id=2 on shard 1, verify queue gets 1 message and dead forwarders absent.
        {
            let storage = Arc::new(StorageHub::open(&cfg).unwrap());
            let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
            let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
            rmq.declare_queue(
                None,
                None,
                "/",
                "q-dedup",
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
            let (shut_tx, shut_rx) = watch::channel(false);
            let bridge = ClusterBridge::attach(
                Arc::clone(&cluster),
                storage.meta_kv(),
                Some(Arc::clone(&rmq)),
                None,
                None,
                shut_rx,
            );

            // Dead unauthenticated forwarders must NOT be registered.
            let rmq_fwd_err = cluster
                .forwarder()
                .handle_local("rmq.command", Bytes::from_static(b"{}"))
                .await
                .unwrap_err()
                .to_string();
            assert!(
                rmq_fwd_err.contains("no forward handler registered"),
                "unauthenticated rmq.command forward handler must not exist, got: {rmq_fwd_err}"
            );
            let rocket_fwd_err = cluster
                .forwarder()
                .handle_local("rocket.command", Bytes::from_static(b"{}"))
                .await
                .unwrap_err()
                .to_string();
            assert!(
                rocket_fwd_err.contains("no forward handler registered"),
                "unauthenticated rocket.command forward handler must not exist, got: {rocket_fwd_err}"
            );

            cluster
                .wait_for_group_leader(1, std::time::Duration::from_secs(3))
                .await
                .unwrap();

            let props = rustmq_core_rmq::BasicProperties {
                delivery_mode: Some(2),
                ..Default::default()
            };
            let env = ClusterEnvelope::RmqData {
                origin_node_id: 2,
                shard_key: "rmq:/:q-dedup".into(),
                cmd: RmqCommand::Enqueue {
                    vhost: "/".into(),
                    queue: "q-dedup".into(),
                    exchange: "".into(),
                    routing_key: "q-dedup".into(),
                    properties: Box::new(props),
                    body: b"once-only".to_vec(),
                },
            };
            let bytes = serde_json::to_vec(&env).unwrap();
            cluster.propose_shard_or_forward(1, bytes).await.unwrap();

            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                if rmq.get_queue_stats("/", "q-dedup").unwrap().messages_ready == 1 {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "replicated message never applied"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }

            let _ = shut_tx.send(true);
            bridge.shutdown().await;
            cluster.transfer_leadership_and_shutdown().await.unwrap();
            rmq.shutdown().await.unwrap();
            storage.shutdown().await.unwrap();
        }

        // Phase 2: Restart on same data_dir. Raft replays shard 1 committed entry,
        // but ClusterBridge must skip already-applied index so queue STILL has exactly 1 message!
        {
            let storage = Arc::new(StorageHub::open(&cfg).unwrap());
            let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
            let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
            let (shut_tx, shut_rx) = watch::channel(false);
            let bridge = ClusterBridge::attach(
                Arc::clone(&cluster),
                storage.meta_kv(),
                Some(Arc::clone(&rmq)),
                None,
                None,
                shut_rx,
            );

            cluster
                .wait_for_group_leader(1, std::time::Duration::from_secs(3))
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;

            let ready = rmq.get_queue_stats("/", "q-dedup").unwrap().messages_ready;
            assert_eq!(
                ready, 1,
                "restart replay must NOT duplicate already-applied replicated messages (got {ready})"
            );

            let _ = shut_tx.send(true);
            bridge.shutdown().await;
            cluster.transfer_leadership_and_shutdown().await.unwrap();
            rmq.shutdown().await.unwrap();
            storage.shutdown().await.unwrap();
        }
    }
}
