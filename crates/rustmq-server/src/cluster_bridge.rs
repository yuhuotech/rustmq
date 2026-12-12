use std::collections::BTreeMap;
use std::sync::Arc;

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
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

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

struct RmqCommandForwardHandler {
    broker: Arc<RabbitMqBroker>,
}

impl ForwardHandler for RmqCommandForwardHandler {
    fn handle(&self, _kind: &str, payload: Bytes) -> BoxFuture<'_, Result<Bytes>> {
        let broker = Arc::clone(&self.broker);
        Box::pin(async move {
            let cmd: RmqCommand = serde_json::from_slice(&payload).map_err(|e| {
                RustMqError::Protocol(format!("invalid forwarded RmqCommand payload: {e}"))
            })?;
            broker.apply_replicated_command(cmd).await?;
            Ok(Bytes::from_static(b"ok"))
        })
    }
}

struct RocketCommandForwardHandler {
    broker: Arc<RocketMqBroker>,
}

impl ForwardHandler for RocketCommandForwardHandler {
    fn handle(&self, _kind: &str, payload: Bytes) -> BoxFuture<'_, Result<Bytes>> {
        let broker = Arc::clone(&self.broker);
        Box::pin(async move {
            let cmd: RocketReplicatedCommand = serde_json::from_slice(&payload).map_err(|e| {
                RustMqError::Protocol(format!(
                    "invalid forwarded RocketReplicatedCommand payload: {e}"
                ))
            })?;
            broker.apply_replicated_command(cmd).await?;
            Ok(Bytes::from_static(b"ok"))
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

        if let Some(rmq_broker) = &rmq {
            cluster.register_forward_handler(
                "rmq.command",
                Arc::new(RmqCommandForwardHandler {
                    broker: Arc::clone(rmq_broker),
                }),
            );
        }

        if let Some(rocket_broker) = &rocket {
            cluster.register_forward_handler(
                "rocket.command",
                Arc::new(RocketCommandForwardHandler {
                    broker: Arc::clone(rocket_broker),
                }),
            );
        }

        if cluster.mode() == ClusterMode::Standalone {
            return Self { tasks };
        }

        // Ordered async Raft apply consumer preserving exact Raft index order without blocking actors.
        let (apply_tx, mut apply_rx) = mpsc::unbounded_channel::<(u32, u64, ClusterEnvelope)>();
        cluster.register_default_applier(Arc::new(ClusterStateApplier { tx: apply_tx }));

        let known_brokers: Arc<RwLock<BTreeMap<u64, ClusterBrokerEndpoint>>> =
            Arc::new(RwLock::new(BTreeMap::new()));
        if let Some(ep) = &local_rocket_endpoint {
            known_brokers.write().insert(local_node_id, ep.clone());
        }

        let rmq_apply = rmq.clone();
        let rocket_apply = rocket.clone();
        let brokers_apply = Arc::clone(&known_brokers);
        let mut apply_shutdown = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    maybe_item = apply_rx.recv() => {
                        let Some((group_id, index, envelope)) = maybe_item else {
                            break;
                        };
                        match envelope {
                            ClusterEnvelope::RmqMeta { origin_node_id, cmd }
                            | ClusterEnvelope::RmqData { origin_node_id, cmd, .. } => {
                                if origin_node_id == local_node_id {
                                    continue;
                                }
                                if let Some(broker) = &rmq_apply
                                    && let Err(e) = broker.apply_replicated_command(cmd).await
                                {
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RabbitMQ command"
                                    );
                                }
                            }
                            ClusterEnvelope::RocketBrokerAnnounce { origin_node_id, endpoint } => {
                                let merged: Vec<ClusterBrokerEndpoint> = {
                                    let mut map = brokers_apply.write();
                                    map.insert(origin_node_id, endpoint);
                                    map.values().cloned().collect()
                                };
                                if let Some(broker) = &rocket_apply {
                                    broker.update_cluster_brokers(merged);
                                }
                            }
                            ClusterEnvelope::RocketMeta { origin_node_id, cmd }
                            | ClusterEnvelope::RocketData { origin_node_id, cmd, .. } => {
                                if origin_node_id == local_node_id {
                                    continue;
                                }
                                if let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.apply_replicated_command(cmd).await
                                {
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RocketMQ command"
                                    );
                                }
                            }
                            ClusterEnvelope::RocketTopicSync { origin_node_id, topic } => {
                                if origin_node_id == local_node_id {
                                    continue;
                                }
                                if let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.upsert_topic(topic)
                                {
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RocketMQ topic config"
                                    );
                                }
                            }
                            ClusterEnvelope::RocketGroupSync { origin_node_id, group } => {
                                if origin_node_id == local_node_id {
                                    continue;
                                }
                                if let Some(broker) = &rocket_apply
                                    && let Err(e) = broker.upsert_subscription_group(group)
                                {
                                    warn!(
                                        group_id,
                                        index,
                                        error = %e,
                                        "failed to apply replicated RocketMQ subscription group"
                                    );
                                }
                            }
                        }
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
        for task in self.tasks {
            task.abort();
            let _ = task.await;
        }
    }
}
