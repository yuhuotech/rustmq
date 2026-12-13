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
            // Halt any Raft group that encounters an apply failure so higher indices NEVER
            // advance `applied_indices` past a failed entry and permanently corrupt state.
            let mut failed_groups: HashSet<u32> = HashSet::new();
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
                                if index > prev_applied && !failed_groups.contains(&group_id) {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RmqMeta { origin_node_id, cmd }
                            | ClusterEnvelope::RmqData { origin_node_id, cmd, .. } => {
                                if index <= prev_applied || failed_groups.contains(&group_id) {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rmq_apply
                                    && let Err(e) = broker.apply_replicated_command(cmd).await
                                {
                                    if is_fatal_apply_error(&e) {
                                        ok = false;
                                        failed_groups.insert(group_id);
                                        tracing::error!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "halting Raft group apply after fatal RabbitMQ storage/corruption failure"
                                        );
                                    } else {
                                        tracing::warn!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "skipping non-fatal concurrent/cross-group RabbitMQ replicated conflict"
                                        );
                                    }
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RocketMeta { origin_node_id, cmd }
                            | ClusterEnvelope::RocketData { origin_node_id, cmd, .. } => {
                                if index <= prev_applied || failed_groups.contains(&group_id) {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.apply_replicated_command(cmd).await
                                {
                                    if is_fatal_apply_error(&e) {
                                        ok = false;
                                        failed_groups.insert(group_id);
                                        tracing::error!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "halting Raft group apply after fatal RocketMQ storage/corruption failure"
                                        );
                                    } else {
                                        tracing::warn!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "skipping non-fatal concurrent/cross-group RocketMQ replicated conflict"
                                        );
                                    }
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RocketTopicSync { origin_node_id, topic } => {
                                if index <= prev_applied || failed_groups.contains(&group_id) {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.upsert_topic(topic)
                                {
                                    if is_fatal_broker_error(&e) {
                                        ok = false;
                                        failed_groups.insert(group_id);
                                        tracing::error!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "halting Raft group apply after fatal RocketMQ topic storage failure"
                                        );
                                    } else {
                                        tracing::warn!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "skipping non-fatal RocketMQ topic sync conflict"
                                        );
                                    }
                                }
                                if ok {
                                    applied_indices.insert(group_id, index);
                                    persist_applied_index(Arc::clone(&meta_kv_apply), group_id, index).await;
                                }
                            }
                            ClusterEnvelope::RocketGroupSync { origin_node_id, group } => {
                                if index <= prev_applied || failed_groups.contains(&group_id) {
                                    continue;
                                }
                                let mut ok = true;
                                if origin_node_id != local_node_id
                                    && let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.upsert_subscription_group(group)
                                {
                                    if is_fatal_broker_error(&e) {
                                        ok = false;
                                        failed_groups.insert(group_id);
                                        tracing::error!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "halting Raft group apply after fatal RocketMQ subscription group storage failure"
                                        );
                                    } else {
                                        tracing::warn!(
                                            group_id,
                                            index,
                                            error = %e,
                                            "skipping non-fatal RocketMQ subscription group sync conflict"
                                        );
                                    }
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
                            }
                            | RocketReplicatedCommand::ReplicateBatch {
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

/// Distinguishes fatal storage/corruption/resource failures (which MUST halt the Raft group so
/// higher indices never advance past a lost write) from expected concurrent or cross-group
/// idempotency conflicts (e.g. a data-shard `PurgeQueue` racing with metadata-group `DeleteQueue`).
fn is_fatal_apply_error(err: &rustmq_common::RustMqError) -> bool {
    use rustmq_common::RustMqError;
    match err {
        RustMqError::Io(_)
        | RustMqError::StorageCorrupt(_)
        | RustMqError::Kv(_)
        | RustMqError::Capacity(_)
        | RustMqError::Shutdown(_)
        | RustMqError::OffsetOutOfRange { .. }
        | RustMqError::RecordTooLarge { .. } => true,
        RustMqError::Protocol(msg) => {
            msg.starts_with("AMQP 541 ") || msg.starts_with("AMQP 506 ")
        }
        RustMqError::Config(_) => false,
    }
}

fn is_fatal_broker_error(err: &rustmq_core_rocket::BrokerError) -> bool {
    matches!(
        err,
        rustmq_core_rocket::BrokerError::Internal(_)
            | rustmq_core_rocket::BrokerError::SystemBusy(_)
            | rustmq_core_rocket::BrokerError::MessageTooLarge(_)
    )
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
                    message_id: None,
                    expire_at_ms: None,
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

    #[test]
    fn load_applied_indices_skips_malformed_and_applier_rejects_bad_json() {
        let dir = tempdir().unwrap();
        let mut cfg = RustMqConfig::default();
        cfg.node.data_dir = dir.path().to_path_buf();
        let storage = StorageHub::open(&cfg).unwrap();
        let kv = storage.meta_kv();

        // Valid watermark entry for group 7 -> index 42.
        kv.put(
            KvNamespace::MetaCluster,
            &bridge_applied_key(7),
            &42u64.to_be_bytes(),
        )
        .unwrap();
        // Malformed key length under prefix.
        kv.put(KvNamespace::MetaCluster, b"cluster_bridge/applied/bad", &1u64.to_be_bytes())
            .unwrap();
        // Malformed value length under prefix.
        kv.put(KvNamespace::MetaCluster, &bridge_applied_key(8), b"short")
            .unwrap();

        let loaded = load_applied_indices(&kv);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded.get(&7), Some(&42));

        let (tx, _rx) = mpsc::unbounded_channel();
        let applier = ClusterStateApplier { tx };
        let err = applier
            .apply(0, 1, b"{not valid json")
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed to decode cluster raft envelope"));
    }

    #[tokio::test]
    async fn prune_removed_brokers_updates_rocketmq_cluster_endpoints() {
        let dir = tempdir().unwrap();
        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = "127.0.0.1:0".parse().unwrap();
        cfg.cluster.default_replication_factor = 1;
        cfg.cluster.data_shard_count = 1;
        cfg.cluster.peers = vec![PeerConfig {
            id: 1,
            addr: "127.0.0.1:19811".parse().unwrap(),
        }];
        let cfg = Arc::new(cfg);

        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
        let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let known = RwLock::new(BTreeMap::new());
        known.write().insert(
            1,
            ClusterBrokerEndpoint {
                broker_name: "broker-1".into(),
                broker_id: 0,
                broker_addr: "127.0.0.1:10911".into(),
                grpc_addr: "127.0.0.1:8081".into(),
            },
        );
        known.write().insert(
            99,
            ClusterBrokerEndpoint {
                broker_name: "broker-99".into(),
                broker_id: 0,
                broker_addr: "127.0.0.1:20911".into(),
                grpc_addr: "127.0.0.1:18081".into(),
            },
        );

        prune_removed_brokers(&known, &cluster, &Some(Arc::clone(&rocket)));
        assert_eq!(known.read().len(), 1);
        assert!(known.read().contains_key(&1));
        assert_eq!(rocket.cluster_brokers().len(), 1);
        assert_eq!(rocket.cluster_brokers()[0].broker_name, "broker-1");

        cluster.transfer_leadership_and_shutdown().await.unwrap();
        rocket.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cluster_bridge_quorum_data_legacy_sync_errors_and_restart_replay() {
        use rustmq_core_rmq::{BasicProperties, FieldTable, FieldValue, PublishRequest};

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
            addr: "127.0.0.1:19812".parse().unwrap(),
        }];

        let local_ep = ClusterBrokerEndpoint {
            broker_name: "broker-node-1".into(),
            broker_id: 0,
            broker_addr: "127.0.0.1:10911".into(),
            grpc_addr: "127.0.0.1:8081".into(),
        };

        // Phase 1: exercise Quorum hook, RmqData shard proposals, RocketMeta/RocketData,
        // legacy RocketTopicSync/RocketGroupSync, and error paths.
        {
            let storage = Arc::new(StorageHub::open(&cfg).unwrap());
            let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
            let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
            let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
            let (shut_tx, shut_rx) = watch::channel(false);
            let bridge = ClusterBridge::attach(
                Arc::clone(&cluster),
                storage.meta_kv(),
                Some(Arc::clone(&rmq)),
                Some(Arc::clone(&rocket)),
                Some(local_ep.clone()),
                shut_rx,
            );

            cluster
                .wait_for_group_leader(METADATA_GROUP_ID, Duration::from_secs(3))
                .await
                .unwrap();
            cluster
                .wait_for_group_leader(1, Duration::from_secs(3))
                .await
                .unwrap();
            cluster
                .wait_for_group_leader(2, Duration::from_secs(3))
                .await
                .unwrap();

            // Wait for RocketBrokerAnnounce to be committed and applied.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                if rocket
                    .cluster_brokers()
                    .iter()
                    .any(|b| b.broker_name == "broker-node-1")
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "local RocketBrokerAnnounce never applied"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // 1) RabbitMQ Quorum Queue publish -> exercises quorum_commit_hook!
            let mut q_args = FieldTable::new();
            q_args.insert("x-queue-type".into(), FieldValue::LongString("quorum".into()));
            rmq.declare_queue(
                None,
                None,
                "/",
                "q-quorum-bridge",
                QueueDeclareOptions {
                    durable: true,
                    arguments: q_args,
                    ..Default::default()
                },
            )
            .unwrap();
            let out = rmq
                .management_publish(
                    "guest",
                    "/",
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "q-quorum-bridge".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties {
                            delivery_mode: Some(2),
                            ..Default::default()
                        },
                        body: Bytes::from_static(b"quorum-msg"),
                    },
                )
                .await
                .unwrap();
            assert!(out.routed);

            // 2) Classic durable queue publish + purge -> exercises RmqData shard replication hook!
            rmq.declare_queue(
                None,
                None,
                "/",
                "q-classic-bridge",
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
            )
            .unwrap();
            let out2 = rmq
                .management_publish(
                    "guest",
                    "/",
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "q-classic-bridge".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties::default(),
                        body: Bytes::from_static(b"classic-msg"),
                    },
                )
                .await
                .unwrap();
            assert!(out2.routed);
            assert_eq!(rmq.purge_queue(None, None, "/", "q-classic-bridge").unwrap(), 1);

            // 3) Valid Legacy RocketTopicSync, RocketGroupSync & RocketMeta entries applied in order.
            for env in [
                ClusterEnvelope::RocketTopicSync {
                    origin_node_id: 2,
                    topic: TopicConfig::new("LegacySyncTopic", 4, 4),
                },
                ClusterEnvelope::RocketGroupSync {
                    origin_node_id: 2,
                    group: SubscriptionGroupConfig::default_for_group("LegacySyncGroup"),
                },
                ClusterEnvelope::RocketMeta {
                    origin_node_id: 2,
                    cmd: RocketReplicatedCommand::UpsertTopic(TopicConfig::new(
                        "RemoteMetaTopic",
                        2,
                        2,
                    )),
                },
            ] {
                let bytes = serde_json::to_vec(&env).unwrap();
                cluster.propose_metadata_or_forward(bytes).await.unwrap();
            }

            // Wait until all valid entries have been applied in order.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                let has_legacy_topic = rocket.get_topic("LegacySyncTopic").is_some();
                let has_remote_topic = rocket.get_topic("RemoteMetaTopic").is_some();
                let has_legacy_group = rocket
                    .all_subscription_groups()
                    .iter()
                    .any(|g| g.group_name == "LegacySyncGroup");
                if has_legacy_topic && has_remote_topic && has_legacy_group {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "replicated RocketMQ metadata entries were not applied in time"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // 4) Error envelopes after valid entries: each group halts on its first apply failure
            //    without advancing applied_indices past the failed entry.
            let bad_data = ClusterEnvelope::RocketData {
                origin_node_id: 2,
                shard_key: "rocket:RemoteMetaTopic:0".into(),
                cmd: RocketReplicatedCommand::ReplicateMessage {
                    topic: "RemoteMetaTopic".into(),
                    queue_id: 0,
                    wire_bytes: vec![0, 1, 2],
                },
            };
            let bad_meta = ClusterEnvelope::RocketTopicSync {
                origin_node_id: 2,
                topic: TopicConfig::new("bad/legacy-topic", 4, 4),
            };
            cluster
                .propose_shard_or_forward(1, serde_json::to_vec(&bad_data).unwrap())
                .await
                .unwrap();
            cluster
                .propose_metadata_or_forward(serde_json::to_vec(&bad_meta).unwrap())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;

            let _ = shut_tx.send(true);
            bridge.shutdown().await;
            cluster.transfer_leadership_and_shutdown().await.unwrap();
            rmq.shutdown().await.unwrap();
            rocket.shutdown().await.unwrap();
            storage.shutdown().await.unwrap();
        }

        // Phase 2: Restart on same data_dir to exercise duplicate-index replay skipping across
        // RocketBrokerAnnounce, RocketTopicSync, RocketGroupSync, and RocketMeta!
        {
            let storage = Arc::new(StorageHub::open(&cfg).unwrap());
            let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
            let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
            let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
            let (shut_tx, shut_rx) = watch::channel(false);
            let bridge = ClusterBridge::attach(
                Arc::clone(&cluster),
                storage.meta_kv(),
                Some(Arc::clone(&rmq)),
                Some(Arc::clone(&rocket)),
                Some(local_ep),
                shut_rx,
            );

            cluster
                .wait_for_group_leader(METADATA_GROUP_ID, Duration::from_secs(3))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;

            assert!(rocket.get_topic("LegacySyncTopic").is_some());
            assert!(rocket.get_topic("RemoteMetaTopic").is_some());

            let _ = shut_tx.send(true);
            bridge.shutdown().await;
            cluster.transfer_leadership_and_shutdown().await.unwrap();
            rmq.shutdown().await.unwrap();
            rocket.shutdown().await.unwrap();
            storage.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn cluster_bridge_handles_no_leader_proposal_failures_and_pre_signaled_shutdown() {
        let dir = tempdir().unwrap();
        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = "127.0.0.1:0".parse().unwrap();
        cfg.cluster.default_replication_factor = 2;
        cfg.cluster.data_shard_count = 1;
        // 3-node cluster with unreachable peers 2 & 3 -> cannot elect leader.
        cfg.cluster.peers = vec![
            PeerConfig {
                id: 1,
                addr: "127.0.0.1:19821".parse().unwrap(),
            },
            PeerConfig {
                id: 2,
                addr: "127.0.0.1:19822".parse().unwrap(),
            },
            PeerConfig {
                id: 3,
                addr: "127.0.0.1:19823".parse().unwrap(),
            },
        ];

        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
        let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        let ep = ClusterBrokerEndpoint {
            broker_name: "broker-isolated".into(),
            broker_id: 0,
            broker_addr: "127.0.0.1:10911".into(),
            grpc_addr: "127.0.0.1:8081".into(),
        };

        // 1) Attach with pre-signaled shutdown=true -> announce task breaks immediately on line 503.
        let (_pre_tx, pre_rx) = watch::channel(true);
        let pre_bridge = ClusterBridge::attach(
            Arc::clone(&cluster),
            storage.meta_kv(),
            None,
            None,
            Some(ep.clone()),
            pre_rx,
        );
        // Dropping/closing pre_tx triggers changed() on wait tasks so they exit immediately.
        drop(_pre_tx);
        pre_bridge.shutdown().await;

        // 2) Attach with live shutdown=false, emit RMQ + RocketMQ meta mutations with no leader ->
        // exercises proposal error branches (lines 419 & 483) and shutdown during announce retry.
        let (shut_tx, shut_rx) = watch::channel(false);
        let bridge = ClusterBridge::attach(
            Arc::clone(&cluster),
            storage.meta_kv(),
            Some(Arc::clone(&rmq)),
            Some(Arc::clone(&rocket)),
            Some(ep),
            shut_rx,
        );

        rmq.declare_queue(None, None, "/", "q-no-leader", QueueDeclareOptions::default())
            .unwrap();
        rocket
            .upsert_topic(TopicConfig::new("TopicNoLeader", 4, 4))
            .unwrap();

        // Give async proposal loops time to attempt proposal and observe NoLeader error,
        // then trigger clean shutdown.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let _ = shut_tx.send(true);
        bridge.shutdown().await;

        cluster.transfer_leadership_and_shutdown().await.unwrap();
        rmq.shutdown().await.unwrap();
        rocket.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cluster_bridge_halts_group_on_fatal_error_but_survives_benign_cross_group_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let lis = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let raft_addr = lis.local_addr().unwrap();
        drop(lis);

        let mut cfg = RustMqConfig::default();
        cfg.node.node_id = 1;
        cfg.node.data_dir = dir.path().to_path_buf();
        cfg.cluster.mode = ClusterMode::Cluster;
        cfg.cluster.raft_listen_addr = raft_addr;
        cfg.cluster.data_shard_count = 1;
        cfg.cluster.peers = vec![PeerConfig {
            id: 1,
            addr: raft_addr,
        }];

        let storage = Arc::new(StorageHub::open(&cfg).unwrap());
        let cluster = ClusterNode::start(&cfg, storage.meta_kv()).await.unwrap();
        let rmq = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
        let rocket = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

        let (shut_tx, shut_rx) = watch::channel(false);
        let bridge = ClusterBridge::attach(
            Arc::clone(&cluster),
            storage.meta_kv(),
            Some(Arc::clone(&rmq)),
            Some(Arc::clone(&rocket)),
            None,
            shut_rx,
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !cluster.is_metadata_leader() {
            assert!(tokio::time::Instant::now() < deadline, "leader election timed out");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 1. Benign cross-group/concurrent conflict (e.g. PurgeQueue on already-deleted queue):
        //    must log a warning and advance applied_indices WITHOUT halting the Raft group!
        let benign_env = ClusterEnvelope::RmqMeta {
            origin_node_id: 2,
            cmd: RmqCommand::PurgeQueue {
                vhost: "/".into(),
                name: "already-deleted-queue".into(),
            },
        };
        let benign_idx = cluster
            .propose_metadata_or_forward(serde_json::to_vec(&benign_env).unwrap())
            .await
            .unwrap();

        let after_benign_env = ClusterEnvelope::RmqMeta {
            origin_node_id: 2,
            cmd: RmqCommand::DeclareQueue(rustmq_core_rmq::QueueMeta {
                vhost: "/".into(),
                name: "survives-benign-conflict".into(),
                durable: true,
                exclusive: false,
                auto_delete: false,
                arguments: Default::default(),
                owner_connection_id: None,
                queue_type: rustmq_core_rmq::QueueType::Classic,
            }),
        };
        let ok_idx = cluster
            .propose_metadata_or_forward(serde_json::to_vec(&after_benign_env).unwrap())
            .await
            .unwrap();
        assert!(ok_idx > benign_idx);

        let wait_ok = tokio::time::Instant::now() + Duration::from_secs(3);
        while rmq.get_queue_stats("/", "survives-benign-conflict").is_none() {
            assert!(
                tokio::time::Instant::now() < wait_ok,
                "benign cross-group conflict must NOT halt group 0"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 2. Fatal storage/corruption failure (corrupt replicated RocketMQ MessageExt wire bytes):
        //    MUST halt group 0 immediately so subsequent entries never skip past the failed index.
        let fatal_env = ClusterEnvelope::RocketMeta {
            origin_node_id: 2,
            cmd: RocketReplicatedCommand::ReplicateMessage {
                topic: "t-corrupt".into(),
                queue_id: 0,
                wire_bytes: vec![0xDE, 0xAD],
            },
        };
        let bad_idx = cluster
            .propose_metadata_or_forward(serde_json::to_vec(&fatal_env).unwrap())
            .await
            .unwrap();

        let skipped_env = ClusterEnvelope::RmqMeta {
            origin_node_id: 2,
            cmd: RmqCommand::DeclareQueue(rustmq_core_rmq::QueueMeta {
                vhost: "/".into(),
                name: "must-not-skip-failed-index".into(),
                durable: true,
                exclusive: false,
                auto_delete: false,
                arguments: Default::default(),
                owner_connection_id: None,
                queue_type: rustmq_core_rmq::QueueType::Classic,
            }),
        };
        let good_idx = cluster
            .propose_metadata_or_forward(serde_json::to_vec(&skipped_env).unwrap())
            .await
            .unwrap();
        assert!(good_idx > bad_idx);

        tokio::time::sleep(Duration::from_millis(250)).await;

        assert!(
            rmq.get_queue_stats("/", "must-not-skip-failed-index")
                .is_none(),
            "group 0 must halt after fatal corruption error at index {bad_idx} and NEVER apply index {good_idx}"
        );
        let persisted = load_applied_indices(&storage.meta_kv());
        let g0_applied = persisted.get(&0).copied().unwrap_or(0);
        assert!(
            g0_applied >= ok_idx && g0_applied < bad_idx,
            "persisted applied index for group 0 ({g0_applied}) must advance past benign conflict ({ok_idx}) and halt before fatal index ({bad_idx})"
        );

        let _ = shut_tx.send(true);
        bridge.shutdown().await;
        cluster.transfer_leadership_and_shutdown().await.unwrap();
        rmq.shutdown().await.unwrap();
        rocket.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}
