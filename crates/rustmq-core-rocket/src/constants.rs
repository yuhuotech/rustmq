//! Standard Apache RocketMQ 4.x & 5.x constants, flags, and property keys.

/// Auto-create topic template topic name (standard RocketMQ `TBW102`).
pub const AUTO_CREATE_TOPIC_KEY_TOPIC: &str = "TBW102";
/// Delay level schedule topic (18 queues for 18 fixed delay levels).
pub const SCHEDULE_TOPIC: &str = "SCHEDULE_TOPIC_XXXX";
/// 2PC Transaction prepared (Half) topic.
pub const RMQ_SYS_TRANS_HALF_TOPIC: &str = "RMQ_SYS_TRANS_HALF_TOPIC";
/// 2PC Transaction operation log topic (commit/rollback markers).
pub const RMQ_SYS_TRANS_OP_HALF_TOPIC: &str = "RMQ_SYS_TRANS_OP_HALF_TOPIC";
/// 5.x TimerWheel system topic.
pub const RMQ_SYS_TIMER_TOPIC: &str = "rmq_sys_wheel_timer";
/// Prefix for consumer group retry topics (`%RETRY%{group}`).
pub const RETRY_GROUP_TOPIC_PREFIX: &str = "%RETRY%";
/// Prefix for consumer group dead-letter queue topics (`%DLQ%{group}`).
pub const DLQ_GROUP_TOPIC_PREFIX: &str = "%DLQ%";
/// Prefix for Lightweight Message Queues (LMQ).
pub const LMQ_PREFIX: &str = "%LMQ%";
/// Apache RocketMQ 4.x/5.x namespace separator (`{namespace}%{resource}`).
pub const NAMESPACE_SEPARATOR: &str = "%";

/// RocketMQ V1 MessageExt magic code (`0xDAA320A7`).
pub const MESSAGE_MAGIC_CODE: i32 = 0xDAA3_20A7_u32 as i32;
/// RocketMQ V2 MessageExt magic code (`0xDAA320AB`, 2-byte topic length).
pub const MESSAGE_MAGIC_CODE_V2: i32 = 0xDAA3_20AB_u32 as i32;

/// Separators for RocketMQ message properties wire format (`key\x01value\x02`).
pub const NAME_VALUE_SEPARATOR: char = '\x01';
pub const PROPERTY_SEPARATOR: char = '\x02';

/// Topic permission bit flags (standard RocketMQ `PermName`).
pub const PERM_PRIORITY: u32 = 0x1 << 3;
pub const PERM_READ: u32 = 0x1 << 2;
pub const PERM_WRITE: u32 = 0x1 << 1;
pub const PERM_INHERIT: u32 = 0x1;

/// Message `sysFlag` bit masks (standard RocketMQ `MessageSysFlag`).
pub const SYS_FLAG_COMPRESSED: i32 = 0x1;
pub const SYS_FLAG_MULTI_TAGS: i32 = 0x1 << 1;
pub const SYS_FLAG_TRANSACTION_NOT_TYPE: i32 = 0;
pub const SYS_FLAG_TRANSACTION_PREPARED_TYPE: i32 = 0x1 << 2;
pub const SYS_FLAG_TRANSACTION_COMMIT_TYPE: i32 = 0x2 << 2;
pub const SYS_FLAG_TRANSACTION_ROLLBACK_TYPE: i32 = 0x3 << 2;
pub const SYS_FLAG_TRANSACTION_TYPE_MASK: i32 = 0x3 << 2;
pub const SYS_FLAG_BORNHOST_V6: i32 = 0x1 << 4;
pub const SYS_FLAG_STOREHOST_V6: i32 = 0x1 << 5;
pub const SYS_FLAG_NEED_UNWRAP: i32 = 0x1 << 6;
pub const SYS_FLAG_INNER_BATCH: i32 = 0x1 << 7;

/// Pull request `sysFlag` bits (standard RocketMQ `PullSysFlag`).
pub const PULL_SYS_FLAG_COMMIT_OFFSET: i32 = 0x1;
pub const PULL_SYS_FLAG_SUSPEND: i32 = 0x1 << 1;
pub const PULL_SYS_FLAG_SUBSCRIPTION: i32 = 0x1 << 2;
pub const PULL_SYS_FLAG_CLASS_FILTER: i32 = 0x1 << 3;

/// Standard RocketMQ message property keys (`MessageConst`).
pub const PROPERTY_KEYS: &str = "KEYS";
pub const PROPERTY_TAGS: &str = "TAGS";
pub const PROPERTY_WAIT_STORE_MSG_OK: &str = "WAIT";
pub const PROPERTY_DELAY_TIME_LEVEL: &str = "DELAY";
pub const PROPERTY_RETRY_TOPIC: &str = "RETRY_TOPIC";
pub const PROPERTY_REAL_TOPIC: &str = "REAL_TOPIC";
pub const PROPERTY_REAL_QUEUE_ID: &str = "REAL_QID";
pub const PROPERTY_TRANSACTION_PREPARED: &str = "TRAN_MSG";
pub const PROPERTY_PRODUCER_GROUP: &str = "PGROUP";
pub const PROPERTY_MIN_OFFSET: &str = "MIN_OFFSET";
pub const PROPERTY_MAX_OFFSET: &str = "MAX_OFFSET";
pub const PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX: &str = "UNIQ_KEY";
pub const PROPERTY_ORIGIN_MESSAGE_ID: &str = "ORIGIN_MESSAGE_ID";
pub const PROPERTY_RECONSUME_TIME: &str = "RECONSUME_TIME";
pub const PROPERTY_MAX_RECONSUME_TIMES: &str = "MAX_RECONSUME_TIMES";
pub const PROPERTY_CONSUME_START_TIMESTAMP: &str = "CONSUME_START_TIME";
pub const PROPERTY_TIMER_DELIVER_MS: &str = "TIMER_DELIVER_MS";
pub const PROPERTY_TIMER_DELAY_SEC: &str = "TIMER_DELAY_SEC";
pub const PROPERTY_TIMER_DELAY_MS: &str = "TIMER_DELAY_MS";
pub const PROPERTY_TIMER_ENQUEUE_MS: &str = "TIMER_ENQUEUE_MS";
pub const PROPERTY_TIMER_DEQUEUE_MS: &str = "TIMER_DEQUEUE_MS";
pub const PROPERTY_SHARDING_KEY: &str = "__SHARDINGKEY";
pub const PROPERTY_POP_CK: &str = "POP_CK";
pub const PROPERTY_FIRST_POP_TIME: &str = "1ST_POP_TIME";
pub const PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS: &str = "CHECK_IMMUNITY_TIME_IN_SECONDS";
pub const PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET: &str = "TRAN_PREPARED_QUEUE_OFFSET";
pub const PROPERTY_TRANSACTION_ID: &str = "__transactionId__";
pub const PROPERTY_DLQ_ORIGIN_TOPIC: &str = "DLQ_ORIGIN_TOPIC";
pub const PROPERTY_DLQ_ORIGIN_MESSAGE_ID: &str = "DLQ_ORIGIN_MESSAGE_ID";
pub const PROPERTY_MSG_REGION: &str = "MSG_REGION";
pub const PROPERTY_TRACE_SWITCH: &str = "TRACE_ON";
pub const PROPERTY_CLUSTER: &str = "CLUSTER";
pub const PROPERTY_CORRELATION_ID: &str = "CORRELATION_ID";
pub const PROPERTY_MESSAGE_REPLY_TO_CLIENT: &str = "REPLY_TO_CLIENT";
pub const PROPERTY_MESSAGE_TYPE: &str = "MSG_TYPE";
/// Apache RocketMQ `MixAll.REPLY_MESSAGE_FLAG` / `MessageConst` request-reply values.
pub const MESSAGE_TYPE_REQUEST: &str = "request";
pub const MESSAGE_TYPE_REPLY: &str = "reply";
pub const PROPERTY_INNER_MULTI_DISPATCH: &str = "INNER_MULTI_DISPATCH";
pub const PROPERTY_INNER_MULTI_QUEUE_OFFSET: &str = "INNER_MULTI_QUEUE_OFFSET";

/// Default ConsumeQueue entries per segment file (300,000 * 20B = 6MB, matching RocketMQ default).
pub const DEFAULT_CQ_ENTRIES_PER_SEGMENT: u64 = 300_000;
/// Default number of queues when auto-creating topics.
pub const DEFAULT_TOPIC_QUEUE_NUMS: u32 = 4;
/// Default max reconsume times before routing to DLQ.
pub const DEFAULT_MAX_RECONSUME_TIMES: i32 = 16;
/// Default client heartbeat expiration (120 seconds).
pub const DEFAULT_CLIENT_EXPIRE_MS: u64 = 120_000;
/// Default MQ lock lease duration (60 seconds).
pub const DEFAULT_MQ_LOCK_TTL_MS: u64 = 60_000;
/// Default max transaction check attempts.
pub const DEFAULT_TRANSACTION_CHECK_MAX: u32 = 15;
/// Default transaction immunity timeout before first check (6 seconds).
pub const DEFAULT_TRANSACTION_TIMEOUT_MS: u64 = 6_000;
/// Default transaction check loop period (1 second).
pub const DEFAULT_TRANSACTION_CHECK_INTERVAL_MS: u64 = 1_000;

/// Returns `%RETRY%{group}`.
pub fn retry_topic(group: &str) -> String {
    format!("{RETRY_GROUP_TOPIC_PREFIX}{group}")
}

/// Returns `%DLQ%{group}`.
pub fn dlq_topic(group: &str) -> String {
    format!("{DLQ_GROUP_TOPIC_PREFIX}{group}")
}

/// Checks whether a topic name is a system-internal topic.
pub fn is_system_topic(topic: &str) -> bool {
    matches!(
        topic,
        AUTO_CREATE_TOPIC_KEY_TOPIC
            | SCHEDULE_TOPIC
            | RMQ_SYS_TRANS_HALF_TOPIC
            | RMQ_SYS_TRANS_OP_HALF_TOPIC
            | RMQ_SYS_TIMER_TOPIC
    )
}

/// Checks whether a queue name is an LMQ lightweight queue (`%LMQ%...`).
pub fn is_lmq(name: &str) -> bool {
    name.starts_with(LMQ_PREFIX) && name.len() > LMQ_PREFIX.len()
}

/// Scopes `name` under `namespace` using RocketMQ's `{namespace}%{name}` convention.
/// Properly scopes `%RETRY%{group}` / `%DLQ%{group}` into `%RETRY%{ns}%{group}` / `%DLQ%{ns}%{group}`
/// so namespaced requests cannot escape into another namespace's retry/DLQ topics.
pub fn qualify_with_namespace(namespace: &str, name: &str) -> String {
    let ns = namespace.trim();
    if ns.is_empty() || name.is_empty() || is_system_topic(name) || is_lmq(name) {
        return name.to_string();
    }
    let prefix = format!("{ns}{NAMESPACE_SEPARATOR}");
    if let Some(group) = name.strip_prefix(RETRY_GROUP_TOPIC_PREFIX) {
        return if group.starts_with(&prefix) {
            name.to_string()
        } else {
            format!("{RETRY_GROUP_TOPIC_PREFIX}{prefix}{group}")
        };
    }
    if let Some(group) = name.strip_prefix(DLQ_GROUP_TOPIC_PREFIX) {
        return if group.starts_with(&prefix) {
            name.to_string()
        } else {
            format!("{DLQ_GROUP_TOPIC_PREFIX}{prefix}{group}")
        };
    }
    if name.starts_with(&prefix) {
        name.to_string()
    } else {
        format!("{prefix}{name}")
    }
}

/// Splits a namespace-qualified resource name (`{namespace}%{name}`) into `(namespace, name)`.
pub fn split_namespace(qualified: &str) -> (&str, &str) {
    if qualified.starts_with('%') || is_system_topic(qualified) {
        return ("", qualified);
    }
    match qualified.split_once(NAMESPACE_SEPARATOR) {
        Some((ns, name)) if !ns.is_empty() && !name.is_empty() => (ns, name),
        _ => ("", qualified),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qualify_and_split_namespace_covers_retry_dlq_lmq_and_system_topics() {
        // Normal topic qualification and idempotency.
        assert_eq!(qualify_with_namespace("ns1", "orders"), "ns1%orders");
        assert_eq!(qualify_with_namespace("ns1", "ns1%orders"), "ns1%orders");
        assert_eq!(qualify_with_namespace("  ns1  ", "orders"), "ns1%orders");

        // Empty namespace/name, system topics, and LMQ remain untouched.
        assert_eq!(qualify_with_namespace("", "orders"), "orders");
        assert_eq!(qualify_with_namespace("ns1", ""), "");
        assert_eq!(
            qualify_with_namespace("ns1", AUTO_CREATE_TOPIC_KEY_TOPIC),
            AUTO_CREATE_TOPIC_KEY_TOPIC
        );
        assert_eq!(qualify_with_namespace("ns1", SCHEDULE_TOPIC), SCHEDULE_TOPIC);
        assert_eq!(qualify_with_namespace("ns1", "%LMQ%dev1"), "%LMQ%dev1");

        // %RETRY% and %DLQ% topics scope the inner group name and are idempotent.
        assert_eq!(
            qualify_with_namespace("ns1", "%RETRY%cg-orders"),
            "%RETRY%ns1%cg-orders"
        );
        assert_eq!(
            qualify_with_namespace("ns1", "%RETRY%ns1%cg-orders"),
            "%RETRY%ns1%cg-orders"
        );
        assert_eq!(
            qualify_with_namespace("ns1", "%DLQ%cg-orders"),
            "%DLQ%ns1%cg-orders"
        );
        assert_eq!(
            qualify_with_namespace("ns1", "%DLQ%ns1%cg-orders"),
            "%DLQ%ns1%cg-orders"
        );

        // split_namespace behavior across qualified, plain, %-prefixed, and system topics.
        assert_eq!(split_namespace("ns1%orders"), ("ns1", "orders"));
        assert_eq!(split_namespace("orders"), ("", "orders"));
        assert_eq!(split_namespace("ns1%"), ("", "ns1%"));
        assert_eq!(split_namespace("%RETRY%ns1%cg"), ("", "%RETRY%ns1%cg"));
        assert_eq!(split_namespace("%DLQ%ns1%cg"), ("", "%DLQ%ns1%cg"));
        assert_eq!(split_namespace("%LMQ%dev1"), ("", "%LMQ%dev1"));
        assert_eq!(
            split_namespace(AUTO_CREATE_TOPIC_KEY_TOPIC),
            ("", AUTO_CREATE_TOPIC_KEY_TOPIC)
        );
        assert!(!is_lmq("%LMQ%"));
        assert!(is_lmq("%LMQ%a"));
    }
}
