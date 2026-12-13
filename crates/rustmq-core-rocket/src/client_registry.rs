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
    /// Per `(consumer_group, client_id)` subscription list so group subscriptions stay accurate
    /// when a client drops a topic, unregisters, or expires.
    client_subs: DashMap<(String, String), Vec<SubscriptionData>>,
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
            client_subs: DashMap::new(),
            producers: DashMap::new(),
            mq_locks: DashMap::new(),
            client_expire_ms,
            lock_ttl_ms,
        }
    }

    fn rebuild_group_subscriptions(&self, group: &str, state: &mut ConsumerGroupState, now: u64) {
        let mut merged = HashMap::new();
        for (cid, info) in &state.clients {
            if now.saturating_sub(info.last_heartbeat_ms) > self.client_expire_ms {
                continue;
            }
            if let Some(subs) = self.client_subs.get(&(group.to_string(), cid.clone())) {
                for sub in subs.value() {
                    merged.insert(sub.topic.clone(), sub.clone());
                }
            }
        }
        state.subscriptions = merged;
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
            self.client_subs.insert(
                (cg.group_name.clone(), hb.client_id.clone()),
                cg.subscriptions.clone(),
            );
            self.rebuild_group_subscriptions(&cg.group_name, &mut entry, now);
        }
    }

    /// Unregisters a client from a producer group and/or consumer group.
    pub fn unregister_client(
        &self,
        client_id: &str,
        producer_group: Option<&str>,
        consumer_group: Option<&str>,
    ) {
        let now = now_millis();
        let unregister_all = producer_group.is_none() && consumer_group.is_none();

        if let Some(pg) = producer_group {
            let mut empty = false;
            if let Some(mut map) = self.producers.get_mut(pg) {
                map.remove(client_id);
                empty = map.is_empty();
            }
            if empty {
                self.producers.remove_if(pg, |_, map| map.is_empty());
            }
        } else if unregister_all {
            for mut map in self.producers.iter_mut() {
                map.remove(client_id);
            }
            self.producers.retain(|_, map| !map.is_empty());
        }

        if let Some(cg) = consumer_group {
            self.client_subs
                .remove(&(cg.to_string(), client_id.to_string()));
            let mut empty = false;
            if let Some(mut state) = self.consumers.get_mut(cg) {
                state.clients.remove(client_id);
                self.rebuild_group_subscriptions(cg, &mut state, now);
                empty = state.clients.is_empty();
            }
            if empty {
                self.consumers.remove_if(cg, |_, s| s.clients.is_empty());
            }
            // Only release MQ locks belonging to the unregistered consumer group.
            self.mq_locks
                .retain(|(g, _), lock| !(g == cg && lock.client_id == client_id));
        } else if unregister_all {
            self.client_subs.retain(|(_, cid), _| cid != client_id);
            for mut entry in self.consumers.iter_mut() {
                let group = entry.key().clone();
                entry.clients.remove(client_id);
                self.rebuild_group_subscriptions(&group, &mut entry, now);
            }
            self.consumers.retain(|_, state| !state.clients.is_empty());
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

    /// Returns full live consumer group connection snapshot for `GET_CONSUMER_CONNECTION_LIST`.
    pub fn consumer_connection(&self, group: &str) -> Option<ConsumerGroupState> {
        let now = now_millis();
        let mut snapshot = self.consumers.get(group).map(|s| s.clone())?;
        snapshot
            .clients
            .retain(|_, info| now.saturating_sub(info.last_heartbeat_ms) <= self.client_expire_ms);
        if snapshot.clients.is_empty() {
            return None;
        }
        self.rebuild_group_subscriptions(group, &mut snapshot, now);
        Some(snapshot)
    }

    /// Returns all online consumer groups that currently subscribe to `topic`.
    pub fn groups_subscribing_topic(&self, topic: &str) -> Vec<String> {
        let now = now_millis();
        let mut groups = Vec::new();
        for entry in self.consumers.iter() {
            let group = entry.key();
            let state = entry.value();
            let live_subscribed = state.clients.iter().any(|(cid, info)| {
                now.saturating_sub(info.last_heartbeat_ms) <= self.client_expire_ms
                    && self
                        .client_subs
                        .get(&(group.clone(), cid.clone()))
                        .is_some_and(|subs| subs.iter().any(|s| s.topic == topic))
            });
            if live_subscribed {
                groups.push(group.clone());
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

        let mut expired_subs = Vec::new();
        for mut entry in self.consumers.iter_mut() {
            let group = entry.key().clone();
            entry.clients.retain(|cid, info| {
                let alive = now.saturating_sub(info.last_heartbeat_ms) <= expire_ms;
                if !alive {
                    expired_subs.push((group.clone(), cid.clone()));
                }
                alive
            });
        }
        for key in expired_subs {
            self.client_subs.remove(&key);
        }
        for mut entry in self.consumers.iter_mut() {
            let group = entry.key().clone();
            self.rebuild_group_subscriptions(&group, &mut entry, now);
        }
        self.consumers.retain(|_, state| !state.clients.is_empty());

        for mut map in self.producers.iter_mut() {
            map.retain(|_, info| now.saturating_sub(info.last_heartbeat_ms) <= expire_ms);
        }
        self.producers.retain(|_, map| !map.is_empty());

        self.mq_locks.retain(|_, lock| lock.expire_at_ms > now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ConsumerGroupHeartbeat;

    fn sub(topic: &str, expr: &str) -> SubscriptionData {
        SubscriptionData {
            topic: topic.to_string(),
            sub_string: expr.to_string(),
            expression_type: "TAG".to_string(),
            tags_set: HashSet::new(),
            code_set: HashSet::new(),
            sub_version: 1,
        }
    }

    fn make_hb(
        client_id: &str,
        producer_groups: Vec<&str>,
        consumer_groups: Vec<ConsumerGroupHeartbeat>,
    ) -> ClientHeartbeat {
        ClientHeartbeat {
            client_id: client_id.to_string(),
            client_addr: "127.0.0.1:40000".to_string(),
            language: "RUST".to_string(),
            version: 400,
            producer_groups: producer_groups.into_iter().map(str::to_string).collect(),
            consumer_groups,
        }
    }

    fn mq(topic: &str, queue_id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-1".to_string(),
            queue_id,
        }
    }

    #[test]
    fn default_registry_heartbeat_empty_groups_and_metadata_preservation() {
        let reg = ClientRegistry::default();
        assert_eq!(reg.client_expire_ms, DEFAULT_CLIENT_EXPIRE_MS);
        assert_eq!(reg.lock_ttl_ms, DEFAULT_MQ_LOCK_TTL_MS);
        assert!(reg.consumer_ids_by_group("missing").is_empty());
        assert!(reg.consumer_connection("missing").is_none());
        assert!(reg.producer_connections("missing").is_empty());

        // Empty producer/consumer group names are ignored without panicking.
        let hb1 = make_hb(
            "c1",
            vec!["", "pg-1"],
            vec![
                ConsumerGroupHeartbeat {
                    group_name: String::new(),
                    consume_type: "CONSUME_PASSIVELY".into(),
                    message_model: "CLUSTERING".into(),
                    consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                    subscriptions: vec![sub("t1", "*")],
                },
                ConsumerGroupHeartbeat {
                    group_name: "cg-1".into(),
                    consume_type: "CONSUME_PASSIVELY".into(),
                    message_model: "CLUSTERING".into(),
                    consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                    subscriptions: vec![sub("t1", "TagA")],
                },
            ],
        );
        reg.record_heartbeat(&hb1);
        assert_eq!(reg.producer_connections("pg-1").len(), 1);
        assert!(reg.producer_connections("").is_empty());
        assert_eq!(reg.consumer_ids_by_group("cg-1"), vec!["c1"]);
        assert_eq!(reg.groups_subscribing_topic("t1"), vec!["cg-1"]);

        // Second heartbeat with empty consume_type / message_model / consume_from_where preserves prior values.
        let hb2 = make_hb(
            "c1",
            vec![],
            vec![ConsumerGroupHeartbeat {
                group_name: "cg-1".into(),
                consume_type: String::new(),
                message_model: String::new(),
                consume_from_where: String::new(),
                subscriptions: vec![sub("t1", "TagB")],
            }],
        );
        reg.record_heartbeat(&hb2);
        let conn = reg.consumer_connection("cg-1").unwrap();
        assert_eq!(conn.consume_type, "CONSUME_PASSIVELY");
        assert_eq!(conn.message_model, "CLUSTERING");
        assert_eq!(conn.consume_from_where, "CONSUME_FROM_LAST_OFFSET");
        assert_eq!(conn.subscriptions["t1"].sub_string, "TagB");
    }

    #[test]
    fn unregister_specific_and_unregister_all_cleans_producers_consumers_and_locks() {
        let reg = ClientRegistry::new(60_000, 60_000);
        let q0 = mq("t1", 0);
        let q1 = mq("t1", 1);

        for (cid, topic) in [("c1", "t1"), ("c2", "t2")] {
            reg.record_heartbeat(&make_hb(
                cid,
                vec!["pg-shared", cid],
                vec![
                    ConsumerGroupHeartbeat {
                        group_name: "cg-shared".into(),
                        consume_type: "CONSUME_PASSIVELY".into(),
                        message_model: "CLUSTERING".into(),
                        consume_from_where: "CONSUME_FROM_FIRST_OFFSET".into(),
                        subscriptions: vec![sub(topic, "*")],
                    },
                    ConsumerGroupHeartbeat {
                        group_name: format!("cg-{cid}"),
                        consume_type: "CONSUME_PASSIVELY".into(),
                        message_model: "CLUSTERING".into(),
                        consume_from_where: "CONSUME_FROM_FIRST_OFFSET".into(),
                        subscriptions: vec![sub(topic, "*")],
                    },
                ],
            ));
        }

        // Lock queues: c1 locks q0 in both groups, c2 locks q1 in cg-shared.
        assert_eq!(
            reg.lock_batch_mq("cg-shared", "c1", std::slice::from_ref(&q0)),
            HashSet::from([q0.clone()])
        );
        assert_eq!(
            reg.lock_batch_mq("cg-c1", "c1", std::slice::from_ref(&q0)),
            HashSet::from([q0.clone()])
        );
        assert_eq!(
            reg.lock_batch_mq("cg-shared", "c2", &[q0.clone(), q1.clone()]),
            HashSet::from([q1.clone()])
        );

        // Unregister c1 from its dedicated consumer group only: removes cg-c1 & its lock, keeps cg-shared.
        reg.unregister_client("c1", None, Some("cg-c1"));
        assert!(reg.consumer_connection("cg-c1").is_none());
        assert_eq!(reg.consumer_ids_by_group("cg-shared"), vec!["c1", "c2"]);
        // c2 still cannot acquire q0 in cg-shared because c1 only unregistered from cg-c1.
        assert!(
            reg.lock_batch_mq("cg-shared", "c2", std::slice::from_ref(&q0))
                .is_empty()
        );

        // Unregister c1 from ALL groups (`None, None`): removes from pg-shared, c1, cg-shared, and releases q0.
        reg.unregister_client("c1", None, None);
        assert_eq!(reg.producer_connections("pg-shared").len(), 1);
        assert!(reg.producer_connections("c1").is_empty());
        assert_eq!(reg.consumer_ids_by_group("cg-shared"), vec!["c2"]);
        let shared = reg.consumer_connection("cg-shared").unwrap();
        assert!(!shared.subscriptions.contains_key("t1"));
        assert!(shared.subscriptions.contains_key("t2"));
        // q0 is now released so c2 can lock it; q1 remains held by c2.
        assert_eq!(
            reg.lock_batch_mq("cg-shared", "c2", std::slice::from_ref(&q0)),
            HashSet::from([q0.clone()])
        );

        // Unlocking by non-owner does nothing; unlocking by owner releases the lock.
        reg.unlock_batch_mq("cg-shared", "c1", std::slice::from_ref(&q0));
        assert!(
            reg.lock_batch_mq("cg-shared", "c1", std::slice::from_ref(&q0))
                .is_empty()
        );
        reg.unlock_batch_mq("cg-shared", "c2", std::slice::from_ref(&q0));
        assert_eq!(
            reg.lock_batch_mq("cg-shared", "c1", std::slice::from_ref(&q0)),
            HashSet::from([q0])
        );
    }

    #[test]
    fn expiry_filtering_and_reap_expired_prunes_stale_clients_subs_and_locks() {
        let reg = ClientRegistry::new(1_000, 1_000);
        let q0 = mq("t-live", 0);
        let q1 = mq("t-live", 1);

        reg.record_heartbeat(&make_hb(
            "stale-c",
            vec!["pg-mix", "pg-stale"],
            vec![
                ConsumerGroupHeartbeat {
                    group_name: "cg-mix".into(),
                    consume_type: "CONSUME_PASSIVELY".into(),
                    message_model: "CLUSTERING".into(),
                    consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                    subscriptions: vec![sub("t-stale", "*")],
                },
                ConsumerGroupHeartbeat {
                    group_name: "cg-stale".into(),
                    consume_type: "CONSUME_PASSIVELY".into(),
                    message_model: "CLUSTERING".into(),
                    consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                    subscriptions: vec![sub("t-stale", "*")],
                },
            ],
        ));
        reg.record_heartbeat(&make_hb(
            "live-c",
            vec!["pg-mix"],
            vec![ConsumerGroupHeartbeat {
                group_name: "cg-mix".into(),
                consume_type: "CONSUME_PASSIVELY".into(),
                message_model: "CLUSTERING".into(),
                consume_from_where: "CONSUME_FROM_LAST_OFFSET".into(),
                subscriptions: vec![sub("t-live", "*")],
            }],
        ));

        reg.lock_batch_mq("cg-mix", "stale-c", std::slice::from_ref(&q0));
        reg.lock_batch_mq("cg-mix", "live-c", std::slice::from_ref(&q1));

        // Age out `stale-c` heartbeats and `q0` lock deterministically without wall-clock sleeps.
        if let Some(mut st) = reg.consumers.get_mut("cg-mix") {
            st.clients.get_mut("stale-c").unwrap().last_heartbeat_ms = 1;
        }
        if let Some(mut st) = reg.consumers.get_mut("cg-stale") {
            st.clients.get_mut("stale-c").unwrap().last_heartbeat_ms = 1;
        }
        if let Some(mut map) = reg.producers.get_mut("pg-mix") {
            map.get_mut("stale-c").unwrap().last_heartbeat_ms = 1;
        }
        if let Some(mut map) = reg.producers.get_mut("pg-stale") {
            map.get_mut("stale-c").unwrap().last_heartbeat_ms = 1;
        }
        if let Some(mut lock) = reg.mq_locks.get_mut(&("cg-mix".into(), q0.clone())) {
            lock.expire_at_ms = 1;
        }

        // Before reaping, query APIs already filter expired clients and return None for all-expired groups.
        assert!(reg.consumer_connection("cg-stale").is_none());
        let mix_conn = reg.consumer_connection("cg-mix").unwrap();
        assert_eq!(mix_conn.clients.len(), 1);
        assert!(mix_conn.subscriptions.contains_key("t-live"));
        assert!(!mix_conn.subscriptions.contains_key("t-stale"));
        assert!(
            reg.groups_subscribing_topic("t-stale").is_empty(),
            "expired client subscription must not appear in groups_subscribing_topic before reap"
        );
        assert_eq!(reg.groups_subscribing_topic("t-live"), vec!["cg-mix"]);
        assert_eq!(reg.producer_connections("pg-mix").len(), 1);
        assert!(reg.producer_connections("pg-stale").is_empty());

        // Missing client_subs entry for an existing client is tolerated during subscription rebuild.
        reg.client_subs
            .remove(&("cg-mix".into(), "live-c".into()));
        let mix_no_subs = reg.consumer_connection("cg-mix").unwrap();
        assert!(mix_no_subs.subscriptions.is_empty());
        // Restore live-c's subscription before reaping.
        reg.client_subs
            .insert(("cg-mix".into(), "live-c".into()), vec![sub("t-live", "*")]);

        // Reap removes expired clients, empty groups, expired client_subs, and expired MQ locks.
        reg.reap_expired();
        assert!(!reg.consumers.contains_key("cg-stale"));
        assert!(reg.consumers.contains_key("cg-mix"));
        assert!(!reg.producers.contains_key("pg-stale"));
        assert_eq!(reg.producer_connections("pg-mix").len(), 1);
        assert!(
            !reg.client_subs
                .contains_key(&("cg-mix".into(), "stale-c".into()))
        );
        assert!(!reg.mq_locks.contains_key(&("cg-mix".into(), q0)));
        assert!(reg.mq_locks.contains_key(&("cg-mix".into(), q1)));
        assert_eq!(reg.groups_subscribing_topic("t-live"), vec!["cg-mix"]);
        assert!(reg.groups_subscribing_topic("t-stale").is_empty());
    }
}
