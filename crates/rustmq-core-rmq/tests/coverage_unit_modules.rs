use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use rustmq_common::RustMqError;
use rustmq_config::JwtAuthConfig;
use rustmq_core_rmq::auth::{
    JwtPermAction, JwtPermissionGrant, VerifiedJwt, hash_password, is_jwt_token,
    jwt_has_permission, jwt_has_vhost_access, regex_is_full_match, regex_is_match, sign_hs256_jwt,
    verify_hs256_jwt, verify_password,
};
use rustmq_core_rmq::error::{AmqpError, reply_code};
use rustmq_core_rmq::persistence::{
    PersistedQueueEntry, decode_log_payload, encode_log_payload, key_qmsg, recover_all,
};
use rustmq_core_rmq::queue::{
    EffectiveQueueLimits, InMemoryPayload, MessageStorage, PriorityMessageStore, QueueItem,
    prepare_dead_letter_properties,
};
use rustmq_core_rmq::routing::{
    ConsistentHashRing, extract_cc_bcc_and_strip, extract_consistent_hash_key, match_headers,
    match_topic, select_consistent_hash_binding, select_random_binding,
};
use rustmq_core_rmq::types::{
    BasicProperties, BindingDestinationType, BindingMeta, ExchangeType, FieldTable, FieldValue,
    OverflowBehavior, PolicyMeta, QueueMeta, QueueType, VHostMeta, compute_properties_key,
    field_table_to_json, json_value_to_field_table,
};
use rustmq_storage::{KvNamespace, KvStore, RedbKvStore};
use serde_json::json;
use tempfile::tempdir;

// =========================================================================
// error.rs
// =========================================================================

#[test]
fn amqp_error_constructors_display_and_conversions() {
    let soft = AmqpError::access_refused(40, 10, "denied");
    assert!(soft.is_soft);
    assert_eq!(soft.code, reply_code::ACCESS_REFUSED);
    assert_eq!(soft.to_string(), "AMQP 403 (40.10): denied");

    let nf = AmqpError::not_found(50, 10, "missing");
    assert!(nf.is_soft);
    assert_eq!(nf.code, reply_code::NOT_FOUND);

    let rl = AmqpError::resource_locked(50, 10, "locked");
    assert!(rl.is_soft);
    assert_eq!(rl.code, reply_code::RESOURCE_LOCKED);

    let pf = AmqpError::precondition_failed(60, 80, "bad tag");
    assert!(pf.is_soft);
    assert_eq!(pf.code, reply_code::PRECONDITION_FAILED);

    let ip = AmqpError::invalid_path("no vhost");
    assert!(!ip.is_soft);
    assert_eq!(ip.code, reply_code::INVALID_PATH);
    assert_eq!((ip.class_id, ip.method_id), (10, 40));

    let na = AmqpError::not_allowed(10, 40, "forbidden");
    assert!(!na.is_soft);
    assert_eq!(na.code, reply_code::NOT_ALLOWED);

    let fe = AmqpError::frame_error("bad frame");
    assert!(!fe.is_soft);
    assert_eq!(fe.code, reply_code::FRAME_ERROR);

    let se = AmqpError::syntax_error(60, 40, "bad syntax");
    assert!(!se.is_soft);
    assert_eq!(se.code, reply_code::SYNTAX_ERROR);
    assert_eq!((se.class_id, se.method_id), (60, 40));

    let ci = AmqpError::command_invalid(40, 10, "bad cmd");
    assert!(!ci.is_soft);
    assert_eq!(ci.code, reply_code::COMMAND_INVALID);

    let ce = AmqpError::channel_error(20, 10, "closed");
    assert!(!ce.is_soft);
    assert_eq!(ce.code, reply_code::CHANNEL_ERROR);

    let uf = AmqpError::unexpected_frame("oops");
    assert!(!uf.is_soft);
    assert_eq!(uf.code, reply_code::UNEXPECTED_FRAME);

    let ni = AmqpError::not_implemented(60, 110, "requeue=false");
    assert!(!ni.is_soft);
    assert_eq!(ni.code, reply_code::NOT_IMPLEMENTED);

    let rmq_err: RustMqError = ni.clone().into_rustmq_error();
    assert!(rmq_err.to_string().contains("540"));
    assert!(rmq_err.to_string().contains("requeue=false"));

    let back: AmqpError = RustMqError::Protocol("disk io".into()).into();
    assert!(!back.is_soft);
    assert_eq!(back.code, reply_code::INTERNAL_ERROR);
    assert!(back.text.contains("disk io"));
}

// =========================================================================
// types.rs
// =========================================================================

#[test]
fn field_value_accessors_and_json_roundtrips() {
    // as_bool
    assert_eq!(FieldValue::Bool(true).as_bool(), Some(true));
    assert_eq!(FieldValue::Void.as_bool(), None);

    // as_i64 across all numeric variants and boundaries
    assert_eq!(FieldValue::ShortShortInt(-5).as_i64(), Some(-5));
    assert_eq!(FieldValue::ShortShortUint(200).as_i64(), Some(200));
    assert_eq!(FieldValue::ShortInt(-3000).as_i64(), Some(-3000));
    assert_eq!(FieldValue::ShortUint(60_000).as_i64(), Some(60_000));
    assert_eq!(FieldValue::LongInt(-100_000).as_i64(), Some(-100_000));
    assert_eq!(FieldValue::LongUint(3_000_000_000).as_i64(), Some(3_000_000_000));
    assert_eq!(FieldValue::LongLongInt(i64::MIN).as_i64(), Some(i64::MIN));
    assert_eq!(FieldValue::Timestamp(1_700_000_000).as_i64(), Some(1_700_000_000));
    assert_eq!(FieldValue::Timestamp(u64::MAX).as_i64(), None);
    assert_eq!(FieldValue::LongString("x".into()).as_i64(), None);

    // as_u64 across all numeric variants and negative rejection
    assert_eq!(FieldValue::ShortShortInt(5).as_u64(), Some(5));
    assert_eq!(FieldValue::ShortShortInt(-1).as_u64(), None);
    assert_eq!(FieldValue::ShortShortUint(200).as_u64(), Some(200));
    assert_eq!(FieldValue::ShortInt(300).as_u64(), Some(300));
    assert_eq!(FieldValue::ShortInt(-2).as_u64(), None);
    assert_eq!(FieldValue::ShortUint(60_000).as_u64(), Some(60_000));
    assert_eq!(FieldValue::LongInt(42).as_u64(), Some(42));
    assert_eq!(FieldValue::LongInt(-42).as_u64(), None);
    assert_eq!(FieldValue::LongUint(99).as_u64(), Some(99));
    assert_eq!(FieldValue::LongLongInt(12345).as_u64(), Some(12345));
    assert_eq!(FieldValue::LongLongInt(-1).as_u64(), None);
    assert_eq!(FieldValue::Timestamp(u64::MAX).as_u64(), Some(u64::MAX));
    assert_eq!(FieldValue::Bool(false).as_u64(), None);

    // as_str / as_table / as_array
    assert_eq!(FieldValue::LongString("hi".into()).as_str(), Some("hi"));
    assert_eq!(FieldValue::Void.as_str(), None);

    let mut nested = FieldTable::new();
    nested.insert("k".into(), FieldValue::LongInt(7));
    assert_eq!(FieldValue::FieldTable(nested.clone()).as_table(), Some(&nested));
    assert_eq!(FieldValue::Void.as_table(), None);

    let arr = vec![FieldValue::Bool(true), FieldValue::Void];
    assert_eq!(
        FieldValue::FieldArray(arr.clone()).as_array(),
        Some(arr.as_slice())
    );
    assert_eq!(FieldValue::Void.as_array(), None);

    // to_json across every FieldValue variant
    assert_eq!(FieldValue::Bool(true).to_json(), json!(true));
    assert_eq!(FieldValue::ShortShortInt(-3).to_json(), json!(-3));
    assert_eq!(FieldValue::ShortShortUint(9).to_json(), json!(9));
    assert_eq!(FieldValue::ShortInt(-12).to_json(), json!(-12));
    assert_eq!(FieldValue::ShortUint(512).to_json(), json!(512));
    assert_eq!(FieldValue::LongInt(-1024).to_json(), json!(-1024));
    assert_eq!(FieldValue::LongUint(4096).to_json(), json!(4096));
    assert_eq!(FieldValue::LongLongInt(1_000_000_000_000).to_json(), json!(1_000_000_000_000i64));
    assert_eq!(FieldValue::Float(1.5).to_json(), json!(1.5));
    assert_eq!(FieldValue::Float(f32::NAN).to_json(), json!(null));
    assert_eq!(FieldValue::Double(2.25).to_json(), json!(2.25));
    assert_eq!(FieldValue::Double(f64::INFINITY).to_json(), json!(null));
    assert_eq!(
        FieldValue::Decimal {
            scale: 2,
            value: 1234
        }
        .to_json(),
        json!(12.34)
    );
    assert_eq!(FieldValue::LongString("abc".into()).to_json(), json!("abc"));
    assert_eq!(FieldValue::FieldArray(arr).to_json(), json!([true, null]));
    assert_eq!(FieldValue::Timestamp(999).to_json(), json!(999));
    assert_eq!(FieldValue::FieldTable(nested.clone()).to_json(), json!({"k": 7}));
    assert_eq!(FieldValue::Void.to_json(), json!(null));
    assert_eq!(FieldValue::ByteArray(vec![1, 2, 255]).to_json(), json!([1, 2, 255]));
    assert_eq!(field_table_to_json(&nested), json!({"k": 7}));

    // from_json across all JSON variants & integer width tiers
    assert_eq!(FieldValue::from_json(&json!(null)), FieldValue::Void);
    assert_eq!(FieldValue::from_json(&json!(false)), FieldValue::Bool(false));
    assert_eq!(FieldValue::from_json(&json!(42)), FieldValue::LongInt(42));
    assert_eq!(
        FieldValue::from_json(&json!(5_000_000_000i64)),
        FieldValue::LongLongInt(5_000_000_000)
    );
    assert_eq!(
        FieldValue::from_json(&json!(u64::MAX)),
        FieldValue::Timestamp(u64::MAX)
    );
    assert_eq!(FieldValue::from_json(&json!(3.5)), FieldValue::Double(3.5));
    assert_eq!(
        FieldValue::from_json(&json!("txt")),
        FieldValue::LongString("txt".into())
    );
    assert_eq!(
        FieldValue::from_json(&json!([1, "a"])),
        FieldValue::FieldArray(vec![FieldValue::LongInt(1), FieldValue::LongString("a".into())])
    );
    assert_eq!(
        FieldValue::from_json(&json!({"k": 7})),
        FieldValue::FieldTable(nested)
    );
    assert!(json_value_to_field_table(&json!(123)).is_empty());
}

#[test]
fn basic_properties_and_metadata_enums_and_defaults() {
    let mut headers = FieldTable::new();
    headers.insert("x-trace".into(), FieldValue::LongString("t1".into()));
    let props = BasicProperties {
        content_type: Some("application/json".into()),
        content_encoding: Some("gzip".into()),
        headers: Some(headers),
        delivery_mode: Some(2),
        priority: Some(5),
        correlation_id: Some("corr-1".into()),
        reply_to: Some("reply.q".into()),
        expiration: Some("1500".into()),
        message_id: Some("msg-1".into()),
        timestamp: Some(1_700_000_000),
        kind: Some("order.created".into()),
        user_id: Some("guest".into()),
        app_id: Some("checkout".into()),
        cluster_id: Some("c1".into()),
        ..Default::default()
    };
    assert!(props.is_persistent());
    assert_eq!(props.expiration_ms(), Some(1500));

    let j = props.to_json();
    let parsed = BasicProperties::from_json(&j);
    assert_eq!(parsed, props);

    // Numeric expiration and non-object fallback in BasicProperties::from_json
    let num_exp = BasicProperties::from_json(&json!({"expiration": 2500}));
    assert_eq!(num_exp.expiration.as_deref(), Some("2500"));
    assert_eq!(BasicProperties::from_json(&json!("not-an-object")), BasicProperties::default());

    // Serde defaults for VHostMeta and PolicyMeta
    let vh: VHostMeta = serde_json::from_value(json!({"name": "v1"})).unwrap();
    assert_eq!(vh.default_queue_type, "classic");
    let pol: PolicyMeta =
        serde_json::from_value(json!({"vhost": "/", "name": "p1", "pattern": ".*"})).unwrap();
    assert_eq!(pol.apply_to, "all");

    // ExchangeType parse, as_str, Display
    for (s, expected) in [
        ("direct", ExchangeType::Direct),
        ("fanout", ExchangeType::Fanout),
        ("topic", ExchangeType::Topic),
        ("headers", ExchangeType::Headers),
        ("x-delayed-message", ExchangeType::DelayedMessage),
        ("x-consistent-hash", ExchangeType::ConsistentHash),
        ("x-random", ExchangeType::Random),
    ] {
        assert_eq!(ExchangeType::parse(s), Some(expected));
        assert_eq!(expected.as_str(), s);
        assert_eq!(expected.to_string(), s);
    }
    assert_eq!(ExchangeType::parse("unknown-type"), None);

    // QueueType, OverflowBehavior, BindingDestinationType, properties_key
    assert_eq!(QueueType::parse("classic"), Some(QueueType::Classic));
    assert_eq!(QueueType::parse("quorum"), Some(QueueType::Quorum));
    assert_eq!(QueueType::parse("stream"), Some(QueueType::Stream));
    assert_eq!(QueueType::parse("bogus"), None);
    assert_eq!(QueueType::Classic.as_str(), "classic");
    assert_eq!(QueueType::Quorum.as_str(), "quorum");
    assert_eq!(QueueType::Stream.as_str(), "stream");

    assert_eq!(OverflowBehavior::parse("drop-head"), Some(OverflowBehavior::DropHead));
    assert_eq!(
        OverflowBehavior::parse("reject-publish"),
        Some(OverflowBehavior::RejectPublish)
    );
    assert_eq!(
        OverflowBehavior::parse("reject-publish-dlx"),
        Some(OverflowBehavior::RejectPublishDlx)
    );
    assert_eq!(OverflowBehavior::parse("invalid"), None);

    assert_eq!(BindingDestinationType::Queue.as_str(), "queue");
    assert_eq!(BindingDestinationType::Exchange.as_str(), "exchange");
    assert_eq!(compute_properties_key("", &FieldTable::new()), "~");
    assert_eq!(compute_properties_key("a%b~c", &FieldTable::new()), "a%25b%7Ec");
    let mut args = FieldTable::new();
    args.insert("a".into(), FieldValue::LongInt(1));
    assert!(compute_properties_key("", &args).starts_with('~'));
    assert!(compute_properties_key("k", &args).starts_with("k~"));
}

// =========================================================================
// routing.rs
// =========================================================================

#[test]
fn routing_headers_cc_bcc_consistent_hash_and_random_edges() {
    assert!(match_topic("a.*.c", "a.b.c"));

    // Headers: x-* ignored by default, included with all-with-x / any-with-x, numeric cross-type eq, Void existence
    let mut bind = FieldTable::new();
    bind.insert("x-match".into(), FieldValue::LongString("all".into()));
    bind.insert("x-ignored".into(), FieldValue::LongString("must-skip".into()));
    bind.insert("ver".into(), FieldValue::LongInt(2));
    bind.insert("present".into(), FieldValue::Void);

    let mut hdrs = FieldTable::new();
    hdrs.insert("ver".into(), FieldValue::LongLongInt(2));
    hdrs.insert("present".into(), FieldValue::Bool(false));
    assert!(match_headers(&bind, Some(&hdrs)));

    // Type mismatch (string vs int) fails field_values_equal
    hdrs.insert("ver".into(), FieldValue::LongString("2".into()));
    assert!(!match_headers(&bind, Some(&hdrs)));

    // all-with-x requires x-ignored to match too
    bind.insert("x-match".into(), FieldValue::LongString("all-with-x".into()));
    hdrs.insert("ver".into(), FieldValue::LongLongInt(2));
    assert!(!match_headers(&bind, Some(&hdrs)));
    hdrs.insert("x-ignored".into(), FieldValue::LongString("must-skip".into()));
    assert!(match_headers(&bind, Some(&hdrs)));

    // any-with-x matches on x-* alone
    bind.insert("x-match".into(), FieldValue::LongString("any-with-x".into()));
    let mut only_x = FieldTable::new();
    only_x.insert("x-ignored".into(), FieldValue::LongString("must-skip".into()));
    assert!(match_headers(&bind, Some(&only_x)));

    // extract_cc_bcc_and_strip with None and mixed non-string items
    let mut none_hdrs: Option<FieldTable> = None;
    assert!(extract_cc_bcc_and_strip(&mut none_hdrs).is_empty());

    let mut cc_tbl = FieldTable::new();
    cc_tbl.insert(
        "CC".into(),
        FieldValue::FieldArray(vec![
            FieldValue::LongString("k1".into()),
            FieldValue::LongInt(99),
        ]),
    );
    cc_tbl.insert(
        "BCC".into(),
        FieldValue::FieldArray(vec![
            FieldValue::Bool(true),
            FieldValue::LongString("k2".into()),
        ]),
    );
    let mut some_hdrs = Some(cc_tbl);
    assert_eq!(extract_cc_bcc_and_strip(&mut some_hdrs), vec!["k1", "k2"]);
    assert!(!some_hdrs.unwrap().contains_key("BCC"));

    // extract_consistent_hash_key for all value branches
    let mut ex_args = FieldTable::new();
    ex_args.insert("hash-header".into(), FieldValue::LongString("h".into()));
    assert_eq!(extract_consistent_hash_key(&ex_args, "rk", None), "");

    let mut h = FieldTable::new();
    h.insert("h".into(), FieldValue::Bool(true));
    assert_eq!(extract_consistent_hash_key(&ex_args, "rk", Some(&h)), "true");
    h.insert("h".into(), FieldValue::LongInt(42));
    assert_eq!(extract_consistent_hash_key(&ex_args, "rk", Some(&h)), "42");
    h.insert("h".into(), FieldValue::Double(1.5));
    assert_eq!(extract_consistent_hash_key(&ex_args, "rk", Some(&h)), "1.5");
    h.insert("h".into(), FieldValue::LongString("tenant-a".into()));
    assert_eq!(extract_consistent_hash_key(&ex_args, "rk", Some(&h)), "tenant-a");

    // ConsistentHashRing empty + Exchange destination + select_consistent_hash_binding + select_random_binding
    let empty_ring = ConsistentHashRing::build(&[]);
    assert!(empty_ring.is_empty());
    assert!(empty_ring.select("k").is_none());
    assert!(select_consistent_hash_binding(&[], "k").is_none());
    assert!(select_random_binding(&[]).is_none());

    let b_q = BindingMeta {
        vhost: "/".into(),
        source: "ch".into(),
        destination: "q1".into(),
        destination_type: BindingDestinationType::Queue,
        routing_key: "1".into(),
        arguments: FieldTable::new(),
        properties_key: "1".into(),
    };
    let b_e = BindingMeta {
        vhost: "/".into(),
        source: "ch".into(),
        destination: "downstream".into(),
        destination_type: BindingDestinationType::Exchange,
        routing_key: "1".into(),
        arguments: FieldTable::new(),
        properties_key: "1".into(),
    };
    let list = vec![&b_q, &b_e];
    let ring = ConsistentHashRing::build(&list);
    assert!(!ring.is_empty());
    let mut saw_queue = false;
    let mut saw_exchange = false;
    for i in 0..500 {
        let key = format!("key-{i}");
        let chosen = select_consistent_hash_binding(&list, &key).unwrap();
        let (dt, dest) = ring.select(&key).unwrap();
        assert_eq!(dt, chosen.destination_type);
        assert_eq!(dest, chosen.destination);
        match dt {
            BindingDestinationType::Queue => saw_queue = true,
            BindingDestinationType::Exchange => saw_exchange = true,
        }
    }
    assert!(saw_queue && saw_exchange);
    assert!(select_random_binding(&list).is_some());
}

// =========================================================================
// queue.rs
// =========================================================================

fn make_disk_item(id: u64, priority: u8, offset: u64, exp: Option<u64>) -> QueueItem {
    QueueItem {
        msg_id: id,
        exchange: "ex".into(),
        routing_key: "rk".into(),
        priority,
        redelivered: false,
        delivery_count: 0,
        origin_connection_id: Some(id),
        enqueue_ts_ms: 0,
        expire_at_ms: exp,
        persisted_in_kv: true,
        storage: MessageStorage::Disk {
            log_offset: offset,
            log_bytes: 64,
            body_len: 10,
            cached: None,
        },
    }
}

fn make_mem_item(id: u64, priority: u8, exp: Option<u64>) -> QueueItem {
    QueueItem {
        msg_id: id,
        exchange: "ex".into(),
        routing_key: "rk".into(),
        priority,
        redelivered: false,
        delivery_count: 0,
        origin_connection_id: Some(id),
        enqueue_ts_ms: 0,
        expire_at_ms: exp,
        persisted_in_kv: false,
        storage: MessageStorage::Memory(Arc::new(InMemoryPayload {
            properties: BasicProperties::default(),
            body: Bytes::from_static(b"payload"),
        })),
    }
}

#[test]
fn queue_limits_priority_store_and_dlx_cycle_edges() {
    // MessageStorage::is_disk
    let d_item = make_disk_item(1, 0, 500, None);
    let m_item = make_mem_item(2, 0, None);
    assert!(d_item.storage.is_disk());
    assert!(!m_item.storage.is_disk());
    assert_eq!(d_item.storage.body_len(), 10);
    assert_eq!(m_item.storage.body_len(), 7);

    // EffectiveQueueLimits min_opt when both arg and policy are set
    let mut args = FieldTable::new();
    args.insert("x-max-length".into(), FieldValue::LongInt(50));
    args.insert("x-message-ttl".into(), FieldValue::LongInt(5000));
    let meta = QueueMeta {
        vhost: "/".into(),
        name: "q".into(),
        durable: true,
        exclusive: false,
        auto_delete: false,
        arguments: args,
        owner_connection_id: None,
        queue_type: QueueType::Classic,
    };
    let mut def = BTreeMap::new();
    def.insert("max-length".into(), json!(20));
    def.insert("message-ttl".into(), json!(10_000));
    let policy = PolicyMeta {
        vhost: "/".into(),
        name: "p".into(),
        pattern: ".*".into(),
        apply_to: "queues".into(),
        priority: 1,
        definition: def,
    };
    let limits = EffectiveQueueLimits::compute(&meta, Some(&policy));
    assert_eq!(limits.max_length, Some(20));
    assert_eq!(limits.message_ttl_ms, Some(5000));

    // PriorityMessageStore edge paths
    let mut store = PriorityMessageStore::default();
    assert!(store.pop_oldest().is_none());
    assert!(store.pop_first_matching(|_| true).is_none());

    // push_front with max_priority > 0 & pop_oldest removing bucket
    store.push_front(make_disk_item(10, 4, 200, Some(100)), 5);
    store.push_front(make_disk_item(9, 4, 150, Some(300)), 5);
    store.push_back(make_disk_item(11, 0, 120, Some(250)), 0);
    store.push_back(make_disk_item(12, 0, 80, Some(50)), 0);
    assert_eq!(store.min_disk_offset(), Some(80));

    // drain_expired keeps unexpired expiring items in BOTH fifo and buckets
    let expired = store.drain_expired(120);
    assert_eq!(expired.len(), 2);
    assert_eq!(store.len(), 2);

    // pop_oldest from buckets vs fifo & cleanup empty bucket
    let oldest = store.pop_oldest().unwrap();
    assert_eq!(oldest.msg_id, 9);
    let next_oldest = store.pop_oldest().unwrap();
    assert_eq!(next_oldest.msg_id, 11);
    assert!(store.is_empty());

    // pop_first_matching emptying a bucket and returning None when no match
    store.push_back(make_mem_item(20, 2, None), 5);
    store.push_back(make_mem_item(21, 5, None), 5);
    assert!(store.pop_first_matching(|it| it.msg_id == 999).is_none());
    let matched = store.pop_first_matching(|it| it.msg_id == 21).unwrap();
    assert_eq!(matched.msg_id, 21);
    let matched2 = store.pop_first_matching(|it| it.msg_id == 20).unwrap();
    assert_eq!(matched2.msg_id, 20);
    assert!(store.is_empty());

    // prepare_dead_letter_properties: CC routing keys, count increment, auto-loop detection
    let mut hdrs = FieldTable::new();
    hdrs.insert(
        "CC".into(),
        FieldValue::FieldArray(vec![FieldValue::LongString("cc.rk".into())]),
    );
    let props = BasicProperties {
        expiration: Some("1000".into()),
        headers: Some(hdrs),
        ..Default::default()
    };
    let d1 = prepare_dead_letter_properties(&props, "q1", "ex1", "rk1", "expired", 10_000).unwrap();
    assert!(d1.expiration.is_none());
    // Automatic expired -> expired on same queue returns None (loop detected)
    assert!(prepare_dead_letter_properties(&d1, "q1", "ex1", "rk1", "expired", 20_000).is_none());

    // Manual reject -> reject on same queue increments count instead of dropping
    let r1 = prepare_dead_letter_properties(&props, "q1", "ex1", "rk1", "rejected", 10_000).unwrap();
    let r2 = prepare_dead_letter_properties(&r1, "q1", "ex1", "rk1", "rejected", 20_000).unwrap();
    let deaths = r2.headers.unwrap().get("x-death").unwrap().as_array().unwrap().to_vec();
    let first = deaths[0].as_table().unwrap();
    assert_eq!(first.get("count").and_then(FieldValue::as_i64), Some(2));
    let rks = first.get("routing-keys").unwrap().as_array().unwrap();
    assert_eq!(rks.len(), 2);
}

// =========================================================================
// auth.rs
// =========================================================================

#[test]
fn auth_password_regex_and_jwt_edge_cases() {
    // verify_password edge cases: odd hex, non-hex, uppercase hex, wrong length
    assert!(!verify_password("pw", "abc"));
    assert!(!verify_password("pw", "zzzzzzzz"));
    assert!(!verify_password("pw", "00112233"));
    let hashed = hash_password("secret");
    assert!(verify_password("secret", &hashed.to_uppercase()));

    // regex_is_match & regex_is_full_match edge cases
    assert!(!regex_is_full_match("", "x"));
    assert!(regex_is_full_match(".*", "anything"));
    assert!(regex_is_full_match("^$", ""));
    assert!(!regex_is_full_match("^$", "x"));
    assert!(!regex_is_full_match("(unclosed", "x"));
    assert!(regex_is_full_match("^a$", "a"));
    assert!(!regex_is_full_match("^a$", ""));
    assert!(regex_is_full_match("a*", ""));
    assert!(regex_is_match("a*", ""));
    assert!(regex_is_match(r"^\d+\w+\s+$", "12abc "));
    assert!(!regex_is_match(r"^\d+\w+\s+$", "abc"));
    assert!(regex_is_match(r"^[^\d]+$", "abc"));
    assert!(!regex_is_match(r"^[^\d]+$", "a1c"));
    assert!(regex_is_match(r"^[\w\s]+$", "a_1 "));
    assert!(regex_is_match(r"^[\a-\z]+$", "hello"));
    assert!(regex_is_match(r"^[a-\z]+$", "hello"));
    assert!(regex_is_match(r"^[\-a]+$", "-a"));
    assert!(regex_is_match(r"^(?:foo|bar)+?$", "foobar"));
    assert!(regex_is_match(r"^a??b$", "b"));

    // Invalid regex patterns must fail cleanly (return false)
    assert!(!regex_is_match("abc\\", "abc"));
    assert!(!regex_is_match("(abc", "abc"));
    assert!(!regex_is_match("abc)", "abc"));
    assert!(!regex_is_match("[abc", "a"));
    assert!(!regex_is_match("[a\\", "a"));
    assert!(!regex_is_match("[a-\\", "a"));
    let too_long = "a".repeat(5000);
    assert!(!regex_is_match(&too_long, "a"));

    // JWT edge cases
    assert!(!is_jwt_token("not-a-jwt"));
    assert!(!is_jwt_token("a..c"));
    assert!(is_jwt_token("a.b.c"));

    let disabled_cfg = JwtAuthConfig {
        enabled: false,
        hs256_secret: "secret".into(),
        resource_server_id: "rabbitmq".into(),
        expected_issuer: None,
    };
    let tok = sign_hs256_jwt("secret", &json!({"sub": "u", "exp": 9999999999u64}));
    assert!(verify_hs256_jwt(&tok, &disabled_cfg, 1000).is_none());

    let cfg = JwtAuthConfig {
        enabled: true,
        hs256_secret: "secret".into(),
        resource_server_id: "rabbitmq".into(),
        expected_issuer: Some("auth.local".into()),
    };
    assert!(verify_hs256_jwt("only.two", &cfg, 1000).is_none());

    // Wrong algorithm in JWT header
    use base64::Engine;
    let bad_hdr = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256"}"#);
    let bad_alg_tok = format!("{bad_hdr}.{}.sig", tok.split('.').nth(1).unwrap());
    assert!(verify_hs256_jwt(&bad_alg_tok, &cfg, 1000).is_none());

    // Future nbf (float NumericDate) rejected; valid float exp/nbf accepted; array scp & wildcard scopes
    let future_nbf = sign_hs256_jwt(
        "secret",
        &json!({
            "sub": "u1",
            "iss": "auth.local",
            "exp": 5000.9,
            "nbf": 2000.1,
        }),
    );
    assert!(verify_hs256_jwt(&future_nbf, &cfg, 1500).is_none());

    let invalid_dates = sign_hs256_jwt(
        "secret",
        &json!({
            "sub": "u1",
            "iss": "auth.local",
            "exp": -5.0,
        }),
    );
    assert!(verify_hs256_jwt(&invalid_dates, &cfg, 100).is_none());

    let invalid_nbf = sign_hs256_jwt(
        "secret",
        &json!({
            "sub": "u1",
            "iss": "auth.local",
            "exp": 5000,
            "nbf": -1.0,
        }),
    );
    assert!(verify_hs256_jwt(&invalid_nbf, &cfg, 100).is_none());

    let rich_tok = sign_hs256_jwt(
        "secret",
        &json!({
            "client_id": "svc-1",
            "iss": "auth.local",
            "exp": 5000.9,
            "nbf": 900.1,
            "scp": [
                "rabbitmq.*",
                "rabbitmq.malformed_no_colon",
                "rabbitmq.tag:",
                "rabbitmq.tag:monitoring",
                "rabbitmq.read:*",
                "rabbitmq.write://orders.*",
                "rabbitmq.configure:prod/*/*",
                "rabbitmq.unknown:prod/q"
            ]
        }),
    );
    let verified = verify_hs256_jwt(&rich_tok, &cfg, 1000).expect("valid rich jwt");
    assert_eq!(verified.subject, "svc-1");
    assert_eq!(verified.tags, vec!["monitoring".to_string()]);
    assert!(jwt_has_vhost_access(&verified, "/"));
    assert!(jwt_has_vhost_access(&verified, "prod"));
    assert!(jwt_has_permission(&verified, "/", "orders.1", JwtPermAction::Write));
    assert!(jwt_has_permission(&verified, "prod", "any", JwtPermAction::Configure));

    // Direct wildcard "*" resource_regex check
    let star_jwt = VerifiedJwt {
        subject: "s".into(),
        exp: u64::MAX,
        issuer: None,
        grants: vec![JwtPermissionGrant {
            vhost_pattern: rustmq_core_rmq::VHostMatch::Literal("/".into()),
            resource_regex: "*".into(),
            configure: false,
            write: false,
            read: true,
        }],
        tags: Vec::new(),
    };
    assert!(jwt_has_permission(&star_jwt, "/", "anything", JwtPermAction::Read));
    assert!(!jwt_has_permission(&star_jwt, "/", "anything", JwtPermAction::Write));
}

// =========================================================================
// persistence.rs
// =========================================================================

#[test]
fn persistence_decode_errors_and_malformed_qmsg_keys_skipped_on_recover() {
    // Valid encode/decode
    let props = BasicProperties {
        message_id: Some("m1".into()),
        ..Default::default()
    };
    let encoded = encode_log_payload(&props, b"hello").unwrap();
    let (dec_props, dec_body) = decode_log_payload(encoded).unwrap();
    assert_eq!(dec_props.message_id.as_deref(), Some("m1"));
    assert_eq!(dec_body, Bytes::from_static(b"hello"));

    // Truncated header (< 5 bytes)
    assert!(decode_log_payload(Bytes::from_static(b"\x01\x00")).is_err());
    // Unsupported payload format version
    assert!(decode_log_payload(Bytes::from_static(b"\x02\x00\x00\x00\x02{}")).is_err());
    // Declared properties length exceeds buffer size
    assert!(decode_log_payload(Bytes::from_static(b"\x01\x00\x00\x00\x99{}")).is_err());
    // Corrupt JSON
    assert!(decode_log_payload(Bytes::from_static(b"\x01\x00\x00\x00\x03{{{")).is_err());

    // recover_all skips malformed qmsg/ keys missing NUL delimiters while keeping valid ones
    let dir = tempdir().unwrap();
    let kv = RedbKvStore::open(dir.path().join("meta.redb")).unwrap();
    kv.put(KvNamespace::RabbitMqQueueState, b"qmsg/no-nul-at-all", b"{}")
        .unwrap();
    kv.put(KvNamespace::RabbitMqQueueState, b"qmsg/vh\0only-one-nul", b"{}")
        .unwrap();

    let valid_entry = PersistedQueueEntry {
        msg_id: 7,
        log_offset: 0,
        log_bytes: 16,
        exchange: String::new(),
        routing_key: "q".into(),
        priority: 0,
        redelivered: false,
        delivery_count: 0,
        enqueue_ts_ms: 1,
        expire_at_ms: None,
        body_len: 3,
    };
    kv.put(
        KvNamespace::RabbitMqQueueState,
        &key_qmsg("/", "q", 7),
        &serde_json::to_vec(&valid_entry).unwrap(),
    )
    .unwrap();

    let rec = recover_all(&kv).unwrap();
    assert_eq!(rec.queue_entries.len(), 1);
    assert_eq!(rec.queue_entries[0].0, "/");
    assert_eq!(rec.queue_entries[0].1, "q");
    assert_eq!(rec.queue_entries[0].2.msg_id, 7);
}
