//! Live producer/consumer client registry, consumer group membership, and ordered MQ lock table.

use std::collections::{HashMap, HashSet};

use dashmap::DashMap;
use rustmq_common::now_millis;

use crate::constants::{DEFAULT_CLIENT_EXPIRE_MS, DEFAULT_MQ_LOCK_TTL_MS};
use crate::types::{
    ClientConnectionInfo, ClientHeartbeat, MessageQueue, SubscriptionData,
};

#[derive(Debug, Clone)]
pub struct ConsumerGroupState {
    pub consume_type: String,
    pub message_model: String,
    pub consume_from_where: String,
    pub clients: HashMap<String, ClientConnectionInfo>,
    pub subscriptions: HashMap<String, SubscriptionData>,
}

#[derive(Debug, Clone)]
struct LockEntry {
    client_id: String,
    expire_at_ms: u64,
}

/// Manages active producer/consumer heartbeats and `LOCK_BATCH_MQ` leases.
pub struct ClientRegistry {
    consumers: DashMap<String, ConsumerGroupState>,
    producers: DashMap<String, HashMap<String, ClientConnectionInfo>>,
    /// Keyed by `(consumer_group, MessageQueue)` -> lease holder.
    mq_locks: DashMap<(String, MessageQueue), LockEntry>,
    client_expire_ms: u64,
    lock_ttl_ms: u64,
}

impl Default for ClientRegistry {
    fn default() -> Self {
        Self::new(DEFAULT_CLIENT_EXPIRE_MS, DEFAULT_MQ_LOCK_TTL_MS)
    }
}

impl ClientRegistry {
    pub fn new(client_expire_ms: u64, lock_ttl_ms: u64) -> Self {
        Self {
            consumers: DashMap::new(),
            producers: DashMap::new(),
            mq_locks: DashMap::new(),
            client_expire_ms,
            lock_ttl_ms,
        }
    }

    /// Processes a client heartbeat, updating producer and consumer group memberships.
    pub fn record_heartbeat(&self, hb: &ClientHeartbeat) {
        let now = now_millis();
        let conn = ClientConnectionInfo {
            client_id: hb.client_id.clone(),
            client_addr: hb.client_addr.clone(),
            language: hb.language.clone(),
            version: hb.version,
            last_heartbeat_ms: now,
        };

        for pgroup in &hb.producer_groups {
            if pgroup.is_empty() {
                continue;
            }
            let mut entry = self.producers.entry(pgroup.clone()).or_default();
            entry.insert(hb.client_id.clone(), conn.clone());
        }

        for cg in &hb.consumer_groups {
            if cg.group_name.is_empty() {
                continue;
            }
            let mut entry = self
                .consumers
                .entry(cg.group_name.clone())
                .or_insert_with(|| ConsumerGroupState {
                    consume_type: cg.consume_type.clone(),
                    message_model: cg.message_model.clone(),
                    consume_from_where: cg.consume_from_where.clone(),
                    clients: HashMap::new(),
                    subscriptions: HashMap::new(),
                });
            if !cg.consume_type.is_empty() {
                entry.consume_type = cg.consume_type.clone();
            }
            if !cg.message_model.is_empty() {
                entry.message_model = cg.message_model.clone();
            }
            if !cg.consume_from_where.is_empty() {
                entry.consume_from_where = cg.consume_from_where.clone();
            }
            entry.clients.insert(hb.client_id.clone(), conn.clone());
            for sub in &cg.subscriptions {
                entry.subscriptions.insert(sub.topic.clone(), sub.clone());
            }
        }
    }

    /// Unregisters a client from a producer group and/or consumer group.
    pub fn unregister_client(
        &self,
        client_id: &str,
        producer_group: Option<&str>,
        consumer_group: Option<&str>,
    ) {
        let unregister_all = producer_group.is_none() && consumer_group.is_none();

        if let Some(pg) = producer_group {
            if let Some(mut map) = self.producers.get_mut(pg) {
                map.remove(client_id);
            }
        } else if unregister_all {
            for mut map in self.producers.iter_mut() {
                map.remove(client_id);
            }
        }

        if let Some(cg) = consumer_group {
            if let Some(mut state) = self.consumers.get_mut(cg) {
                state.clients.remove(client_id);
            }
            // Only release MQ locks belonging to the unregistered consumer group.
            self.mq_locks
                .retain(|(g, _), lock| !(g == cg && lock.client_id == client_id));
        } else if unregister_all {
            for mut state in self.consumers.iter_mut() {
                state.clients.remove(client_id);
            }
            self.mq_locks
                .retain(|_, lock| lock.client_id != client_id);
        }
    }

    /// Returns sorted active consumer client IDs for a consumer group (`GET_CONSUMER_LIST_BY_GROUP`).
    pub fn consumer_ids_by_group(&self, group: &str) -> Vec<String> {
        let now = now_millis();
        let Some(state) = self.consumers.get(group) else {
            return Vec::new();
        };
        let mut ids: Vec<String> = state
            .clients
            .iter()
            .filter(|(_, info)| now.saturating_sub(info.last_heartbeat_ms) <= self.client_expire_ms)
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    /// Returns full consumer group connection snapshot for `GET_CONSUMER_CONNECTION_LIST`.
    pub fn consumer_connection(&self, group: &str) -> Option<ConsumerGroupState> {
        self.consumers.get(group).map(|s| s.clone())
    }

    /// Returns all online consumer groups that currently subscribe to `topic`.
    pub fn groups_subscribing_topic(&self, topic: &str) -> Vec<String> {
        let now = now_millis();
        let mut groups = Vec::new();
        for entry in self.consumers.iter() {
            let state = entry.value();
            let has_live_client = state
                .clients
                .values()
                .any(|info| now.saturating_sub(info.last_heartbeat_ms) <= self.client_expire_ms);
            if has_live_client && state.subscriptions.contains_key(topic) {
                groups.push(entry.key().clone());
            }
        }
        groups.sort();
        groups
    }

    /// Returns active producer connections for `GET_PRODUCER_CONNECTION_LIST`.
    pub fn producer_connections(&self, group: &str) -> Vec<ClientConnectionInfo> {
        let now = now_millis();
        let Some(map) = self.producers.get(group) else {
            return Vec::new();
        };
        map.values()
            .filter(|info| now.saturating_sub(info.last_heartbeat_ms) <= self.client_expire_ms)
            .cloned()
            .collect()
    }

    /// Attempts to lock a batch of message queues for ordered consumption (`LOCK_BATCH_MQ`).
    /// Returns the subset of queues successfully locked (or renewed) by `client_id`.
    pub fn lock_batch_mq(
        &self,
        group: &str,
        client_id: &str,
        mqs: &[MessageQueue],
    ) -> HashSet<MessageQueue> {
        let now = now_millis();
        let expire_at = now + self.lock_ttl_ms;
        let mut locked = HashSet::new();

        for mq in mqs {
            let key = (group.to_string(), mq.clone());
            let mut entry = self.mq_locks.entry(key).or_insert_with(|| LockEntry {
                client_id: client_id.to_string(),
                expire_at_ms: expire_at,
            });
            if entry.client_id == client_id || entry.expire_at_ms <= now {
                entry.client_id = client_id.to_string();
                entry.expire_at_ms = expire_at;
                locked.insert(mq.clone());
            }
        }
        locked
    }

    /// Releases locks held by `client_id` for the specified queues (`UNLOCK_BATCH_MQ`).
    pub fn unlock_batch_mq(&self, group: &str, client_id: &str, mqs: &[MessageQueue]) {
        for mq in mqs {
            let key = (group.to_string(), mq.clone());
            self.mq_locks
                .remove_if(&key, |_, existing| existing.client_id == client_id);
        }
    }

    /// Removes stale clients and expired MQ locks.
    pub fn reap_expired(&self) {
        let now = now_millis();
        let expire_ms = self.client_expire_ms;

        for mut state in self.consumers.iter_mut() {
            state
                .clients
                .retain(|_, info| now.saturating_sub(info.last_heartbeat_ms) <= expire_ms);
        }
        self.consumers.retain(|_, state| !state.clients.is_empty());

        for mut map in self.producers.iter_mut() {
            map.retain(|_, info| now.saturating_sub(info.last_heartbeat_ms) <= expire_ms);
        }
        self.producers.retain(|_, map| !map.is_empty());

        self.mq_locks.retain(|_, lock| lock.expire_at_ms > now);
    }
}
