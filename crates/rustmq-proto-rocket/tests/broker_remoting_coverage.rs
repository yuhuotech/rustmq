use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rcgen::generate_simple_self_signed;
use rustmq_common::tls::{TlsServerOptions, build_tls_acceptor};
use rustmq_common::{ByteSize, now_millis};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rocket::constants::{
    AUTO_CREATE_TOPIC_KEY_TOPIC, MESSAGE_TYPE_REPLY, PROPERTY_DELAY_TIME_LEVEL,
    PROPERTY_INNER_MULTI_DISPATCH, PROPERTY_MESSAGE_TYPE, PROPERTY_TAGS,
    SYS_FLAG_TRANSACTION_COMMIT_TYPE, SYS_FLAG_TRANSACTION_PREPARED_TYPE,
    SYS_FLAG_TRANSACTION_ROLLBACK_TYPE,
};
use rustmq_core_rocket::{
    ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, BatchMessageItem, MessageExt, MessageQueue,
    PutMessageRequest, RocketMqBroker, TopicConfig, compute_signature, encode_batch_messages,
    encode_properties,
};
use rustmq_proto_rocket::{
    RemotingCommand, SerializeType, read_command, request_code, response_code,
    start_broker_remoting, start_broker_remoting_tls, write_command,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

fn make_cfg(dir: &std::path::Path) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.storage.flush_policy = FlushPolicy::Sync;
    cfg.rabbitmq.enabled = false;
    cfg.rocketmq.enabled = true;
    cfg.rocketmq.namesrv_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.broker_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.vip_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.grpc_proxy_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();
    cfg
}

async fn rpc<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    tokio::time::timeout(Duration::from_secs(5), write_command(stream, cmd))
        .await
        .unwrap_or_else(|_| panic!("write_command timed out for code={} opaque={}", cmd.code, cmd.opaque))
        .unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(5), read_command(stream))
        .await
        .unwrap_or_else(|_| panic!("read_command timed out for code={} opaque={}", cmd.code, cmd.opaque))
        .unwrap()
        .expect("server closed stream unexpectedly");
    assert_eq!(resp.opaque, cmd.opaque);
    assert_eq!(resp.serialize_type, cmd.serialize_type);
    resp
}

fn sign_as(ak: &str, sk: &str, mut cmd: RemotingCommand) -> RemotingCommand {
    cmd.ext_fields.insert(ACL_ACCESS_KEY.into(), ak.into());
    let sig = compute_signature(sk, &cmd.ext_fields, &cmd.body);
    cmd.ext_fields.insert(ACL_SIGNATURE.into(), sig);
    cmd
}

#[tokio::test]
async fn broker_remoting_all_admin_stats_client_and_error_paths() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.auto_create_topic = false;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker
        .upsert_topic(TopicConfig::new("cov-topic", 2, 2))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let mut conn = TcpStream::connect(addr).await.unwrap();

    // 1. SEND_MESSAGE error paths: missing topic -> TOPIC_NOT_EXIST, empty topic -> MESSAGE_ILLEGAL,
    //    system busy -> SYSTEM_BUSY, oversized message -> MESSAGE_ILLEGAL.
    let send_missing = RemotingCommand::new_request(request_code::SEND_MESSAGE, 1, SerializeType::Json)
        .with_ext("producerGroup", "pg-cov")
        .with_ext("topic", "nonexistent-topic")
        .with_ext("queueId", "0")
        .with_body(Bytes::from_static(b"x"));
    assert_eq!(
        rpc(&mut conn, &send_missing).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    let send_empty_topic =
        RemotingCommand::new_request(request_code::SEND_MESSAGE, 2, SerializeType::Json)
            .with_ext("producerGroup", "pg-cov")
            .with_ext("topic", "")
            .with_body(Bytes::from_static(b"x"));
    assert_eq!(
        rpc(&mut conn, &send_empty_topic).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    broker.set_system_busy(true);
    let send_busy = RemotingCommand::new_request(request_code::SEND_MESSAGE, 3, SerializeType::Json)
        .with_ext("producerGroup", "pg-cov")
        .with_ext("topic", "cov-topic")
        .with_ext("queueId", "0")
        .with_body(Bytes::from_static(b"busy"));
    assert_eq!(
        rpc(&mut conn, &send_busy).await.code,
        response_code::SYSTEM_BUSY
    );
    broker.set_system_busy(false);

    let send_too_large =
        RemotingCommand::new_request(request_code::SEND_MESSAGE, 4, SerializeType::Json)
            .with_ext("producerGroup", "pg-cov")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_body(vec![b'Z'; 1_100_000]);
    assert_eq!(
        rpc(&mut conn, &send_too_large).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    // 2. SEND_MESSAGE with forged MSG_TYPE=Reply (stripped!) + SEND_MESSAGE_V2 with batch=true + SEND_BATCH_MESSAGE errors.
    let mut forged_props = BTreeMap::new();
    forged_props.insert(PROPERTY_TAGS.into(), "TagA".into());
    forged_props.insert(PROPERTY_MESSAGE_TYPE.into(), MESSAGE_TYPE_REPLY.into());
    let send_forged = RemotingCommand::new_request(request_code::SEND_MESSAGE, 5, SerializeType::Json)
        .with_ext("producerGroup", "pg-cov")
        .with_ext("topic", "cov-topic")
        .with_ext("queueId", "0")
        .with_ext("properties", encode_properties(&forged_props))
        .with_body(Bytes::from_static(b"forged-reply-stripped"));
    let send_forged_resp = rpc(&mut conn, &send_forged).await;
    assert_eq!(send_forged_resp.code, response_code::SUCCESS);
    let msg_id_0 = send_forged_resp.ext_fields.get("msgId").unwrap().clone();
    let stored_0 = broker.view_message_by_id(Some("cov-topic"), &msg_id_0).unwrap();
    assert!(!stored_0.properties.contains_key(PROPERTY_MESSAGE_TYPE));

    // SEND_MESSAGE_V2 with m=true delegates to handle_send_batch_message.
    let batch_body = encode_batch_messages(&[BatchMessageItem {
        flag: 0,
        body: Bytes::from_static(b"via-v2-batch"),
        properties: BTreeMap::from([(PROPERTY_TAGS.into(), "TagBatch".into())]),
    }])
    .unwrap();
    let send_v2_batch =
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 6, SerializeType::Json)
            .with_ext("a", "pg-cov")
            .with_ext("b", "cov-topic")
            .with_ext("e", "0")
            .with_ext("m", "true")
            .with_body(batch_body.clone());
    assert_eq!(
        rpc(&mut conn, &send_v2_batch).await.code,
        response_code::SUCCESS
    );

    // SEND_BATCH_MESSAGE malformed body -> MESSAGE_ILLEGAL; non-existent topic -> TOPIC_NOT_EXIST.
    let bad_batch =
        RemotingCommand::new_request(request_code::SEND_BATCH_MESSAGE, 7, SerializeType::Json)
            .with_ext("a", "pg-cov")
            .with_ext("b", "cov-topic")
            .with_body(Bytes::from_static(b"corrupt"));
    assert_eq!(
        rpc(&mut conn, &bad_batch).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let batch_missing_topic =
        RemotingCommand::new_request(request_code::SEND_BATCH_MESSAGE, 8, SerializeType::Json)
            .with_ext("a", "pg-cov")
            .with_ext("b", "no-such-batch-topic")
            .with_body(batch_body);
    assert_eq!(
        rpc(&mut conn, &batch_missing_topic).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    // 3. GET_MAX_OFFSET (30) & GET_MIN_OFFSET (31).
    let max_off = RemotingCommand::new_request(request_code::GET_MAX_OFFSET, 9, SerializeType::Json)
        .with_ext("topic", "cov-topic")
        .with_ext("queueId", "0");
    let max_resp = rpc(&mut conn, &max_off).await;
    assert_eq!(max_resp.code, response_code::SUCCESS);
    assert_eq!(max_resp.ext_fields.get("offset").map(String::as_str), Some("2"));

    let min_off = RemotingCommand::new_request(request_code::GET_MIN_OFFSET, 10, SerializeType::Json)
        .with_ext("topic", "cov-topic")
        .with_ext("queueId", "0");
    let min_resp = rpc(&mut conn, &min_off).await;
    assert_eq!(min_resp.code, response_code::SUCCESS);
    assert_eq!(min_resp.ext_fields.get("offset").map(String::as_str), Some("0"));

    // 4. PULL_MESSAGE: omitted subscription (offline fallback to *), NoNewMsg, NoMatchedMsg, OffsetIllegal, error,
    //    and omitted subscription while consumer group is online (uses registered subscription).
    let pull_offline_default =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 11, SerializeType::Json)
            .with_ext("consumerGroup", "cg-offline")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "0")
            .with_ext("maxMsgNums", "10");
    let p_off = rpc(&mut conn, &pull_offline_default).await;
    assert_eq!(p_off.code, response_code::SUCCESS);
    assert_eq!(MessageExt::decode_many(&p_off.body).unwrap().len(), 2);

    let pull_no_new =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 12, SerializeType::Json)
            .with_ext("consumerGroup", "cg-offline")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "2")
            .with_ext("maxMsgNums", "4")
            .with_ext("subscription", "*");
    assert_eq!(
        rpc(&mut conn, &pull_no_new).await.code,
        response_code::PULL_NOT_FOUND
    );

    let pull_no_match =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 13, SerializeType::Json)
            .with_ext("consumerGroup", "cg-offline")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "0")
            .with_ext("maxMsgNums", "4")
            .with_ext("subscription", "TagDoesNotMatch");
    assert_eq!(
        rpc(&mut conn, &pull_no_match).await.code,
        response_code::PULL_RETRY_IMMEDIATELY
    );

    let pull_illegal_off =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 14, SerializeType::Json)
            .with_ext("consumerGroup", "cg-offline")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "999")
            .with_ext("maxMsgNums", "4")
            .with_ext("subscription", "*");
    assert_eq!(
        rpc(&mut conn, &pull_illegal_off).await.code,
        response_code::PULL_OFFSET_MOVED
    );

    let pull_bad_sql =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 15, SerializeType::Json)
            .with_ext("consumerGroup", "cg-offline")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "0")
            .with_ext("expressionType", "SQL92")
            .with_ext("subscription", "INVALID === SYNTAX");
    assert_eq!(
        rpc(&mut conn, &pull_bad_sql).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    // 5. HEART_BEAT malformed JSON -> MESSAGE_ILLEGAL; valid heartbeat registers producer & consumer.
    let bad_hb = RemotingCommand::new_request(request_code::HEART_BEAT, 16, SerializeType::Json)
        .with_body(Bytes::from_static(b"{not-json"));
    assert_eq!(
        rpc(&mut conn, &bad_hb).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let hb_online = RemotingCommand::new_request(request_code::HEART_BEAT, 17, SerializeType::Json)
        .with_body(
            serde_json::to_vec(&serde_json::json!({
                "clientID": "cov-client-1",
                "producerDataSet": [{"groupName": "pg-cov"}, {"groupName": ""}],
                "consumerDataSet": [{
                    "groupName": "cg-cov",
                    "consumeType": "CONSUME_PASSIVELY",
                    "messageModel": "CLUSTERING",
                    "consumeFromWhere": "CONSUME_FROM_FIRST_OFFSET",
                    "subscriptionDataSet": [{
                        "topic": "cov-topic",
                        "subString": "TagA",
                        "expressionType": "TAG"
                    }]
                }]
            }))
            .unwrap(),
        );
    assert_eq!(rpc(&mut conn, &hb_online).await.code, response_code::SUCCESS);
    // Second heartbeat from the same clientID exercises duplicate client/tx listener short-circuit.
    assert_eq!(rpc(&mut conn, &hb_online).await.code, response_code::SUCCESS);

    // SEND_REPLY_MESSAGE_V2 exercises the compact V2 reply branch.
    let send_reply_v2 =
        RemotingCommand::new_request(request_code::SEND_REPLY_MESSAGE_V2, 170, SerializeType::Json)
            .with_ext("a", "pg-cov")
            .with_ext("b", "cov-topic")
            .with_ext("e", "0")
            .with_body(Bytes::from_static(b"reply-v2-body"));
    assert_eq!(
        rpc(&mut conn, &send_reply_v2).await.code,
        response_code::SUCCESS
    );

    // Pull with omitted subscription uses cg-cov's registered TagA filter -> returns only 1 msg!
    let pull_online_sub =
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 18, SerializeType::Json)
            .with_ext("consumerGroup", "cg-cov")
            .with_ext("topic", "cov-topic")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "0")
            .with_ext("maxMsgNums", "10");
    let p_on = rpc(&mut conn, &pull_online_sub).await;
    assert_eq!(p_on.code, response_code::SUCCESS);
    assert_eq!(MessageExt::decode_many(&p_on.body).unwrap().len(), 1);

    // 6. QUERY_MESSAGE not found & error; QUERY_CONSUMER_OFFSET not found; UPDATE_CONSUMER_OFFSET error;
    //    VIEW_MESSAGE_BY_ID missing extField & not found.
    let q_miss = RemotingCommand::new_request(request_code::QUERY_MESSAGE, 19, SerializeType::Json)
        .with_ext("topic", "cov-topic")
        .with_ext("key", "no-such-key");
    assert_eq!(
        rpc(&mut conn, &q_miss).await.code,
        response_code::QUERY_NOT_FOUND
    );

    let q_err = RemotingCommand::new_request(request_code::QUERY_MESSAGE, 20, SerializeType::Json)
        .with_ext("topic", "")
        .with_ext("key", "k");
    assert_eq!(
        rpc(&mut conn, &q_err).await.code,
        response_code::QUERY_NOT_FOUND
    );

    let q_off_miss = RemotingCommand::new_request(
        request_code::QUERY_CONSUMER_OFFSET,
        21,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-unseen")
    .with_ext("topic", "cov-topic")
    .with_ext("queueId", "0");
    assert_eq!(
        rpc(&mut conn, &q_off_miss).await.code,
        response_code::QUERY_NOT_FOUND
    );

    let upd_off_err = RemotingCommand::new_request(
        request_code::UPDATE_CONSUMER_OFFSET,
        22,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "")
    .with_ext("topic", "cov-topic")
    .with_ext("queueId", "0")
    .with_ext("commitOffset", "1");
    assert_eq!(
        rpc(&mut conn, &upd_off_err).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let view_no_args =
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 23, SerializeType::Json);
    assert_eq!(
        rpc(&mut conn, &view_no_args).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let view_missing =
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 24, SerializeType::Json)
            .with_ext("offset", "999999999");
    assert_eq!(
        rpc(&mut conn, &view_missing).await.code,
        response_code::QUERY_NOT_FOUND
    );

    // 7. CONSUMER_SEND_MSG_BACK error; END_TRANSACTION ROLLBACK, UNKNOWN, & error; LOCK/UNLOCK malformed JSON.
    let send_back_err = RemotingCommand::new_request(
        request_code::CONSUMER_SEND_MSG_BACK,
        25,
        SerializeType::Json,
    )
    .with_ext("offset", "-1")
    .with_ext("group", "cg-cov");
    assert_eq!(
        rpc(&mut conn, &send_back_err).await.code,
        response_code::QUERY_NOT_FOUND
    );

    let half = RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 26, SerializeType::Json)
        .with_ext("a", "pg-cov")
        .with_ext("b", "cov-topic")
        .with_ext("e", "1")
        .with_ext("f", SYS_FLAG_TRANSACTION_PREPARED_TYPE.to_string())
        .with_body(Bytes::from_static(b"tx-rb"));
    let half_resp = rpc(&mut conn, &half).await;
    assert_eq!(half_resp.code, response_code::SUCCESS);
    let tx_id = half_resp.ext_fields.get("transactionId").unwrap().clone();

    let end_unknown =
        RemotingCommand::new_request(request_code::END_TRANSACTION, 27, SerializeType::Json)
            .with_ext("producerGroup", "pg-cov")
            .with_ext("commitOrRollback", "0")
            .with_ext("transactionId", &tx_id);
    assert_eq!(
        rpc(&mut conn, &end_unknown).await.code,
        response_code::SUCCESS
    );

    let end_rollback =
        RemotingCommand::new_request(request_code::END_TRANSACTION, 28, SerializeType::Json)
            .with_ext("producerGroup", "pg-cov")
            .with_ext(
                "commitOrRollback",
                SYS_FLAG_TRANSACTION_ROLLBACK_TYPE.to_string(),
            )
            .with_ext("transactionId", &tx_id);
    assert_eq!(
        rpc(&mut conn, &end_rollback).await.code,
        response_code::SUCCESS
    );

    let end_missing =
        RemotingCommand::new_request(request_code::END_TRANSACTION, 29, SerializeType::Json)
            .with_ext("producerGroup", "pg-cov")
            .with_ext(
                "commitOrRollback",
                SYS_FLAG_TRANSACTION_COMMIT_TYPE.to_string(),
            )
            .with_ext("transactionId", "no-such-tx");
    assert_eq!(
        rpc(&mut conn, &end_missing).await.code,
        response_code::QUERY_NOT_FOUND
    );

    let bad_lock = RemotingCommand::new_request(request_code::LOCK_BATCH_MQ, 30, SerializeType::Json)
        .with_body(Bytes::from_static(b"{bad"));
    assert_eq!(
        rpc(&mut conn, &bad_lock).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let bad_unlock =
        RemotingCommand::new_request(request_code::UNLOCK_BATCH_MQ, 31, SerializeType::Json)
            .with_body(Bytes::from_static(b"{bad"));
    assert_eq!(
        rpc(&mut conn, &bad_unlock).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    // 8. POP_MESSAGE empty (PULL_NOT_FOUND) & error; ACK_MESSAGE & CHANGE_MESSAGE_INVISIBILITY_TIME errors.
    let pop_empty = RemotingCommand::new_request(request_code::POP_MESSAGE, 32, SerializeType::Json)
        .with_ext("consumerGroup", "cg-cov")
        .with_ext("topic", "cov-topic")
        .with_ext("queueId", "1")
        .with_ext("maxMsgNums", "4");
    assert_eq!(
        rpc(&mut conn, &pop_empty).await.code,
        response_code::PULL_NOT_FOUND
    );

    let pop_err = RemotingCommand::new_request(request_code::POP_MESSAGE, 33, SerializeType::Json)
        .with_ext("consumerGroup", "cg-cov")
        .with_ext("topic", "cov-topic")
        .with_ext("queueId", "0")
        .with_ext("expType", "SQL92")
        .with_ext("exp", "BAD === SQL");
    assert_eq!(
        rpc(&mut conn, &pop_err).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let bad_ack = RemotingCommand::new_request(request_code::ACK_MESSAGE, 34, SerializeType::Json)
        .with_ext("consumerGroup", "cg-cov")
        .with_ext("topic", "cov-topic")
        .with_ext("extraInfo", "invalid-receipt-handle");
    assert_eq!(
        rpc(&mut conn, &bad_ack).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let bad_chg = RemotingCommand::new_request(
        request_code::CHANGE_MESSAGE_INVISIBILITY_TIME,
        35,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-cov")
    .with_ext("topic", "cov-topic")
    .with_ext("extraInfo", "invalid-receipt-handle")
    .with_ext("invisibleTime", "5000");
    assert_eq!(
        rpc(&mut conn, &bad_chg).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    // 9. Admin handlers: UPDATE_AND_CREATE_TOPIC error, UPDATE_AND_CREATE_SUBSCRIPTIONGROUP (defaults + bad JSON + empty group),
    //    GET_ALL_SUBSCRIPTIONGROUP_CONFIG (201), GET_TOPIC_STATS_INFO (202), GET_CONSUMER_CONNECTION_LIST (203),
    //    GET_PRODUCER_CONNECTION_LIST (204), GET_CONSUME_STATS (208), DELETE_TOPIC_IN_BROKER error,
    //    RESET_CONSUMER_CLIENT_OFFSET error, GET_CONSUMER_RUNNING_INFO offline, CONSUME_MESSAGE_DIRECTLY missing,
    //    CLONE_GROUP_OFFSET error, CHECK_CLIENT_CONFIG (46), UPDATE_BROKER_CONFIG variants, unsupported code.
    let bad_topic = RemotingCommand::new_request(
        request_code::UPDATE_AND_CREATE_TOPIC,
        36,
        SerializeType::Json,
    )
    .with_ext("topic", "");
    assert_eq!(
        rpc(&mut conn, &bad_topic).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    // Minimal SubscriptionGroupConfig triggers serde default_retry_max() / default_true() / etc.
    let min_sg = RemotingCommand::new_request(
        request_code::UPDATE_AND_CREATE_SUBSCRIPTIONGROUP,
        37,
        SerializeType::Json,
    )
    .with_body(Bytes::from_static(br#"{"groupName":"cg-defaults"}"#));
    assert_eq!(rpc(&mut conn, &min_sg).await.code, response_code::SUCCESS);

    let bad_sg_json = RemotingCommand::new_request(
        request_code::UPDATE_AND_CREATE_SUBSCRIPTIONGROUP,
        38,
        SerializeType::Json,
    )
    .with_body(Bytes::from_static(b"not-json"));
    assert_eq!(
        rpc(&mut conn, &bad_sg_json).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let empty_sg = RemotingCommand::new_request(
        request_code::UPDATE_AND_CREATE_SUBSCRIPTIONGROUP,
        39,
        SerializeType::Json,
    )
    .with_body(Bytes::from_static(br#"{"groupName":""}"#));
    assert_eq!(
        rpc(&mut conn, &empty_sg).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let all_sg = RemotingCommand::new_request(
        request_code::GET_ALL_SUBSCRIPTIONGROUP_CONFIG,
        40,
        SerializeType::Json,
    );
    let all_sg_resp = rpc(&mut conn, &all_sg).await;
    assert_eq!(all_sg_resp.code, response_code::SUCCESS);
    let all_sg_json: serde_json::Value = serde_json::from_slice(&all_sg_resp.body).unwrap();
    assert_eq!(
        all_sg_json["subscriptionGroupTable"]["cg-defaults"]["retryMaxTimes"],
        16
    );

    let topic_stats_ok = RemotingCommand::new_request(
        request_code::GET_TOPIC_STATS_INFO,
        41,
        SerializeType::Json,
    )
    .with_ext("topic", "cov-topic");
    let ts_resp = rpc(&mut conn, &topic_stats_ok).await;
    assert_eq!(ts_resp.code, response_code::SUCCESS);
    let ts_json: serde_json::Value = serde_json::from_slice(&ts_resp.body).unwrap();
    assert!(!ts_json["offsetTable"].as_object().unwrap().is_empty());

    let topic_stats_miss = RemotingCommand::new_request(
        request_code::GET_TOPIC_STATS_INFO,
        42,
        SerializeType::Json,
    )
    .with_ext("topic", "no-such-topic");
    assert_eq!(
        rpc(&mut conn, &topic_stats_miss).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    let cons_conn_ok = RemotingCommand::new_request(
        request_code::GET_CONSUMER_CONNECTION_LIST,
        43,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-cov");
    let cc_resp = rpc(&mut conn, &cons_conn_ok).await;
    assert_eq!(cc_resp.code, response_code::SUCCESS);
    let cc_json: serde_json::Value = serde_json::from_slice(&cc_resp.body).unwrap();
    assert_eq!(cc_json["connectionSet"].as_array().unwrap().len(), 1);

    let cons_conn_offline = RemotingCommand::new_request(
        request_code::GET_CONSUMER_CONNECTION_LIST,
        44,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-never-connected");
    assert_eq!(
        rpc(&mut conn, &cons_conn_offline).await.code,
        response_code::SUBSCRIPTION_GROUP_NOT_EXIST
    );

    let prod_conn_ok = RemotingCommand::new_request(
        request_code::GET_PRODUCER_CONNECTION_LIST,
        45,
        SerializeType::Json,
    )
    .with_ext("producerGroup", "pg-cov");
    let pc_resp = rpc(&mut conn, &prod_conn_ok).await;
    assert_eq!(pc_resp.code, response_code::SUCCESS);
    let pc_json: serde_json::Value = serde_json::from_slice(&pc_resp.body).unwrap();
    assert_eq!(pc_json["connectionSet"].as_array().unwrap().len(), 1);

    // Update consumer offset so GET_CONSUME_STATS populates offsetTable entries.
    broker
        .update_consumer_offset("cg-cov", "cov-topic", 0, 1)
        .unwrap();
    let consume_stats =
        RemotingCommand::new_request(request_code::GET_CONSUME_STATS, 46, SerializeType::Json)
            .with_ext("consumerGroup", "cg-cov")
            .with_ext("topic", "cov-topic");
    let cs_resp = rpc(&mut conn, &consume_stats).await;
    assert_eq!(cs_resp.code, response_code::SUCCESS);
    let cs_json: serde_json::Value = serde_json::from_slice(&cs_resp.body).unwrap();
    assert!(!cs_json["offsetTable"].as_object().unwrap().is_empty());

    let del_sys_topic = RemotingCommand::new_request(
        request_code::DELETE_TOPIC_IN_BROKER,
        47,
        SerializeType::Json,
    )
    .with_ext("topic", AUTO_CREATE_TOPIC_KEY_TOPIC);
    assert_eq!(
        rpc(&mut conn, &del_sys_topic).await.code,
        response_code::NO_PERMISSION
    );

    let reset_missing = RemotingCommand::new_request(
        request_code::RESET_CONSUMER_CLIENT_OFFSET,
        48,
        SerializeType::Json,
    )
    .with_ext("topic", "no-such-topic")
    .with_ext("group", "cg-cov")
    .with_ext("timestamp", "0");
    assert_eq!(
        rpc(&mut conn, &reset_missing).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    // UPDATE_BROKER_CONFIG variants: invalid UTF-8, valid JSON with non-string values, bad JSON,
    // properties with comments (`#`, `!`), blank lines, `:` delimiter, and empty key.
    let cfg_bad_utf8 =
        RemotingCommand::new_request(request_code::UPDATE_BROKER_CONFIG, 49, SerializeType::Json)
            .with_body(Bytes::from_static(&[0xFF, 0xFE]));
    assert_eq!(
        rpc(&mut conn, &cfg_bad_utf8).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let cfg_json_ok =
        RemotingCommand::new_request(request_code::UPDATE_BROKER_CONFIG, 50, SerializeType::Json)
            .with_body(Bytes::from_static(
                br#"{"jsonStr":"hello","jsonNum":42,"jsonBool":true}"#,
            ));
    assert_eq!(rpc(&mut conn, &cfg_json_ok).await.code, response_code::SUCCESS);

    let cfg_json_bad =
        RemotingCommand::new_request(request_code::UPDATE_BROKER_CONFIG, 51, SerializeType::Json)
            .with_body(Bytes::from_static(b"{not-valid-json"));
    assert_eq!(
        rpc(&mut conn, &cfg_json_bad).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let cfg_props =
        RemotingCommand::new_request(request_code::UPDATE_BROKER_CONFIG, 52, SerializeType::Json)
            .with_body(Bytes::from_static(
                b"\n# hash comment\n! bang comment\ncolonKey:colonVal\n=ignoredEmptyKey\n",
            ));
    assert_eq!(rpc(&mut conn, &cfg_props).await.code, response_code::SUCCESS);

    // CHECK_CLIENT_CONFIG (46): empty body, valid TAG, valid SQL92, invalid SQL92, malformed JSON.
    let chk_empty =
        RemotingCommand::new_request(request_code::CHECK_CLIENT_CONFIG, 53, SerializeType::Json);
    assert_eq!(rpc(&mut conn, &chk_empty).await.code, response_code::SUCCESS);

    let chk_sql_ok =
        RemotingCommand::new_request(request_code::CHECK_CLIENT_CONFIG, 54, SerializeType::Json)
            .with_body(Bytes::from_static(
                br#"{"subscriptionData":{"topic":"cov-topic","subString":"a > 1","expressionType":"SQL92"}}"#,
            ));
    assert_eq!(rpc(&mut conn, &chk_sql_ok).await.code, response_code::SUCCESS);

    let chk_sql_bad =
        RemotingCommand::new_request(request_code::CHECK_CLIENT_CONFIG, 55, SerializeType::Json)
            .with_body(Bytes::from_static(
                br#"{"subscriptionData":{"topic":"cov-topic","subString":"a === 1","expressionType":"SQL92"}}"#,
            ));
    assert_eq!(
        rpc(&mut conn, &chk_sql_bad).await.code,
        response_code::SYSTEM_ERROR
    );

    let chk_bad_json =
        RemotingCommand::new_request(request_code::CHECK_CLIENT_CONFIG, 56, SerializeType::Json)
            .with_body(Bytes::from_static(b"{corrupt"));
    assert_eq!(
        rpc(&mut conn, &chk_bad_json).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let run_offline = RemotingCommand::new_request(
        request_code::GET_CONSUMER_RUNNING_INFO,
        57,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-offline-only")
    .with_ext("clientId", "c1");
    assert_eq!(
        rpc(&mut conn, &run_offline).await.code,
        response_code::SUBSCRIPTION_GROUP_NOT_EXIST
    );

    let direct_miss = RemotingCommand::new_request(
        request_code::CONSUME_MESSAGE_DIRECTLY,
        58,
        SerializeType::Json,
    )
    .with_ext("topic", "cov-topic")
    .with_ext("msgId", "deadbeef");
    assert_eq!(
        rpc(&mut conn, &direct_miss).await.code,
        response_code::REQUEST_CODE_NOT_SUPPORTED
    );

    let clone_err =
        RemotingCommand::new_request(request_code::CLONE_GROUP_OFFSET, 59, SerializeType::Json)
            .with_ext("srcGroup", "")
            .with_ext("destGroup", "cg2")
            .with_ext("topic", "cov-topic");
    assert_eq!(
        rpc(&mut conn, &clone_err).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let unsupported = RemotingCommand::new_request(9876, 60, SerializeType::Json);
    assert_eq!(
        rpc(&mut conn, &unsupported).await.code,
        response_code::REQUEST_CODE_NOT_SUPPORTED
    );

    // 10. UNREGISTER_CLIENT (35): first with producerGroup, then with neither (triggers unregister_client_push).
    let unreg_pg =
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 61, SerializeType::Json)
            .with_ext("clientID", "cov-client-1")
            .with_ext("producerGroup", "pg-cov");
    assert_eq!(rpc(&mut conn, &unreg_pg).await.code, response_code::SUCCESS);

    let unreg_all =
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 62, SerializeType::Json)
            .with_ext("clientID", "cov-client-1");
    assert_eq!(rpc(&mut conn, &unreg_all).await.code, response_code::SUCCESS);

    // 11. Idle false shutdown notification + malformed frame disconnect.
    let _ = shutdown_tx.send(false);
    tokio::task::yield_now().await;
    drop(conn);

    let mut bad_frame_conn = TcpStream::connect(addr).await.unwrap();
    bad_frame_conn.write_all(&[0, 0, 0, 1]).await.unwrap();
    bad_frame_conn.flush().await.unwrap();
    let mut drain = [0u8; 8];
    let _ = tokio::time::timeout(Duration::from_secs(5), bad_frame_conn.read(&mut drain))
        .await
        .expect("bad_frame_conn read timed out");

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), br_task)
        .await
        .expect("br_task shutdown timed out")
        .unwrap()
        .unwrap();

    // 12. Immediate shutdown when receiver already borrows `true` + TLS handshake failure/abort.
    let pre_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_pre_tx, pre_rx) = watch::channel(true);
    tokio::time::timeout(
        Duration::from_secs(5),
        start_broker_remoting(pre_listener, Arc::clone(&broker), pre_rx),
    )
    .await
    .expect("pre_closed start_broker_remoting timed out")
    .unwrap();

    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("br-cert.pem");
    let key_path = dir.path().join("br-key.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();
    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path,
        key_path,
        client_ca_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();
    let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let (tls_tx, tls_rx) = watch::channel(false);
    let tls_task = tokio::spawn(start_broker_remoting_tls(
        tls_listener,
        acceptor,
        Arc::clone(&broker),
        tls_rx,
    ));

    let mut bad_tls = TcpStream::connect(tls_addr).await.unwrap();
    bad_tls.write_all(b"NOT-TLS-BYTES").await.unwrap();
    let _ = bad_tls.shutdown().await;

    let _silent_tls = TcpStream::connect(tls_addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = tls_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), tls_task)
        .await
        .expect("tls_task shutdown timed out")
        .unwrap()
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), broker.shutdown())
        .await
        .expect("broker.shutdown timed out")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), storage.shutdown())
        .await
        .expect("storage.shutdown timed out")
        .unwrap();
}

#[tokio::test]
async fn broker_remoting_acl_fine_grained_and_access_config_variants() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![
        rustmq_config::RocketMqAclAccountConfig {
            access_key: "admin-ak".into(),
            secret_key: "admin-sk".into(),
            admin: true,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        },
        rustmq_config::RocketMqAclAccountConfig {
            access_key: "scoped-ak".into(),
            secret_key: "scoped-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([
                ("ok-topic".into(), "PUB|SUB".into()),
                ("%LMQ%ok-q".into(), "PUB".into()),
            ]),
            group_perms: BTreeMap::from([
                ("ok-pg".into(), "PUB".into()),
                ("ok-cg".into(), "SUB".into()),
            ]),
        },
    ];
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("ok-topic", 2, 2))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("denied-topic", 2, 2))
        .unwrap();

    // Seed a delayed message on denied-topic (stored in SCHEDULE_TOPIC_XXXX with REAL_TOPIC=denied-topic).
    let delay_res = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-admin".into(),
            topic: "denied-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: "127.0.0.1:10000".parse().unwrap(),
            reconsume_times: 0,
            body: Bytes::from_static(b"delayed-secret"),
            properties: BTreeMap::from([(PROPERTY_DELAY_TIME_LEVEL.into(), "18".into())]),
        })
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let mut conn = TcpStream::connect(addr).await.unwrap();

    // 1. GET_PRODUCER_CONNECTION_LIST ACL: allowed for ok-pg, denied for other-pg.
    let prod_ok = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(
            request_code::GET_PRODUCER_CONNECTION_LIST,
            1,
            SerializeType::Json,
        )
        .with_ext("producerGroup", "ok-pg"),
    );
    assert_eq!(rpc(&mut conn, &prod_ok).await.code, response_code::SUCCESS);

    let prod_denied = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(
            request_code::GET_PRODUCER_CONNECTION_LIST,
            2,
            SerializeType::Json,
        )
        .with_ext("producerGroup", "secret-pg"),
    );
    assert_eq!(
        rpc(&mut conn, &prod_denied).await.code,
        response_code::NO_PERMISSION
    );

    // 2. UNREGISTER_CLIENT ACL matrix:
    //    non-admin without pg/cg -> NO_PERMISSION; admin without pg/cg -> SUCCESS;
    //    non-admin with allowed/denied pg; non-admin with allowed/denied cg.
    let unreg_non_admin_empty = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 3, SerializeType::Json)
            .with_ext("clientID", "c1"),
    );
    assert_eq!(
        rpc(&mut conn, &unreg_non_admin_empty).await.code,
        response_code::NO_PERMISSION
    );

    let unreg_admin_empty = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 4, SerializeType::Json)
            .with_ext("clientID", "c1"),
    );
    assert_eq!(
        rpc(&mut conn, &unreg_admin_empty).await.code,
        response_code::SUCCESS
    );

    let unreg_pg_ok = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 5, SerializeType::Json)
            .with_ext("clientID", "c1")
            .with_ext("producerGroup", "ok-pg"),
    );
    assert_eq!(
        rpc(&mut conn, &unreg_pg_ok).await.code,
        response_code::SUCCESS
    );

    let unreg_pg_denied = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 6, SerializeType::Json)
            .with_ext("clientID", "c1")
            .with_ext("producerGroup", "secret-pg"),
    );
    assert_eq!(
        rpc(&mut conn, &unreg_pg_denied).await.code,
        response_code::NO_PERMISSION
    );

    let unreg_cg_ok = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 7, SerializeType::Json)
            .with_ext("clientID", "c1")
            .with_ext("consumerGroup", "ok-cg"),
    );
    assert_eq!(
        rpc(&mut conn, &unreg_cg_ok).await.code,
        response_code::SUCCESS
    );

    let unreg_cg_denied = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNREGISTER_CLIENT, 8, SerializeType::Json)
            .with_ext("clientID", "c1")
            .with_ext("consumerGroup", "secret-cg"),
    );
    assert_eq!(
        rpc(&mut conn, &unreg_cg_denied).await.code,
        response_code::NO_PERMISSION
    );

    // 3. SEND_MESSAGE & SEND_BATCH_MESSAGE LMQ ACL checks (allowed %LMQ%ok-q & denied %LMQ%evil-q).
    let lmq_ok_send = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 9, SerializeType::Json)
            .with_ext("a", "ok-pg")
            .with_ext("b", "ok-topic")
            .with_ext("e", "0")
            .with_ext(
                "i",
                encode_properties(&BTreeMap::from([(
                    PROPERTY_INNER_MULTI_DISPATCH.into(),
                    "%LMQ%ok-q".into(),
                )])),
            )
            .with_body(Bytes::from_static(b"lmq-ok")),
    );
    assert_eq!(
        rpc(&mut conn, &lmq_ok_send).await.code,
        response_code::SUCCESS
    );

    let batch_lmq_denied = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::SEND_BATCH_MESSAGE, 10, SerializeType::Json)
            .with_ext("a", "ok-pg")
            .with_ext("b", "ok-topic")
            .with_ext("e", "0")
            .with_body(
                encode_batch_messages(&[BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"b-evil"),
                    properties: BTreeMap::from([(
                        PROPERTY_INNER_MULTI_DISPATCH.into(),
                        "%LMQ%denied-q".into(),
                    )]),
                }])
                .unwrap(),
            ),
    );
    assert_eq!(
        rpc(&mut conn, &batch_lmq_denied).await.code,
        response_code::NO_PERMISSION
    );

    let batch_lmq_ok = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::SEND_BATCH_MESSAGE, 11, SerializeType::Json)
            .with_ext("a", "ok-pg")
            .with_ext("b", "ok-topic")
            .with_ext("e", "0")
            .with_body(
                encode_batch_messages(&[BatchMessageItem {
                    flag: 0,
                    body: Bytes::from_static(b"b-ok"),
                    properties: BTreeMap::from([(
                        PROPERTY_INNER_MULTI_DISPATCH.into(),
                        "%LMQ%ok-q".into(),
                    )]),
                }])
                .unwrap(),
            ),
    );
    assert_eq!(
        rpc(&mut conn, &batch_lmq_ok).await.code,
        response_code::SUCCESS
    );

    // 4. VIEW_MESSAGE_BY_ID on delayed message in SCHEDULE_TOPIC_XXXX resolves REAL_TOPIC -> denied for scoped-ak!
    let view_delayed = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 12, SerializeType::Json)
            .with_ext("offset", delay_res.commit_log_offset.to_string()),
    );
    assert_eq!(
        rpc(&mut conn, &view_delayed).await.code,
        response_code::NO_PERMISSION
    );

    // 5. HEART_BEAT ACL: denied consumerGroup (line 1214), denied subscription topic (line 1220), allowed.
    let hb_bad_cg = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 13, SerializeType::Json).with_body(
            Bytes::from_static(
                br#"{"clientID":"c1","producerDataSet":[],"consumerDataSet":[{"groupName":"denied-cg","subscriptionDataSet":[]}]}"#,
            ),
        ),
    );
    assert_eq!(
        rpc(&mut conn, &hb_bad_cg).await.code,
        response_code::NO_PERMISSION
    );

    let hb_bad_sub_topic = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 14, SerializeType::Json).with_body(
            Bytes::from_static(
                br#"{"clientID":"c1","producerDataSet":[],"consumerDataSet":[{"groupName":"ok-cg","subscriptionDataSet":[{"topic":"denied-topic","subString":"*"}]}]}"#,
            ),
        ),
    );
    assert_eq!(
        rpc(&mut conn, &hb_bad_sub_topic).await.code,
        response_code::NO_PERMISSION
    );

    // 6. CONSUMER_SEND_MSG_BACK with ACL + invalid commitLogOffset -> QUERY_NOT_FOUND.
    let sb_bad_off = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(
            request_code::CONSUMER_SEND_MSG_BACK,
            15,
            SerializeType::Json,
        )
        .with_ext("group", "ok-cg")
        .with_ext("offset", "99999999"),
    );
    assert_eq!(
        rpc(&mut conn, &sb_bad_off).await.code,
        response_code::QUERY_NOT_FOUND
    );

    // 7. LOCK_BATCH_MQ & UNLOCK_BATCH_MQ ACL checks (group denied, topic denied, both allowed).
    let mq_denied = MessageQueue {
        topic: "denied-topic".into(),
        broker_name: broker.broker_name().to_string(),
        queue_id: 0,
    };
    let mq_ok = MessageQueue {
        topic: "ok-topic".into(),
        broker_name: broker.broker_name().to_string(),
        queue_id: 0,
    };

    let lock_bad_topic = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::LOCK_BATCH_MQ, 16, SerializeType::Json)
            .with_body(
                serde_json::to_vec(&serde_json::json!({
                    "consumerGroup": "ok-cg",
                    "clientId": "c1",
                    "mqSet": [&mq_denied]
                }))
                .unwrap(),
            ),
    );
    assert_eq!(
        rpc(&mut conn, &lock_bad_topic).await.code,
        response_code::NO_PERMISSION
    );

    let unlock_bad_cg = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNLOCK_BATCH_MQ, 17, SerializeType::Json)
            .with_body(
                serde_json::to_vec(&serde_json::json!({
                    "consumerGroup": "denied-cg",
                    "clientId": "c1",
                    "mqSet": [&mq_ok]
                }))
                .unwrap(),
            ),
    );
    assert_eq!(
        rpc(&mut conn, &unlock_bad_cg).await.code,
        response_code::NO_PERMISSION
    );

    let unlock_bad_topic = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNLOCK_BATCH_MQ, 18, SerializeType::Json)
            .with_body(
                serde_json::to_vec(&serde_json::json!({
                    "consumerGroup": "ok-cg",
                    "clientId": "c1",
                    "mqSet": [&mq_denied]
                }))
                .unwrap(),
            ),
    );
    assert_eq!(
        rpc(&mut conn, &unlock_bad_topic).await.code,
        response_code::NO_PERMISSION
    );

    let unlock_ok = sign_as(
        "scoped-ak",
        "scoped-sk",
        RemotingCommand::new_request(request_code::UNLOCK_BATCH_MQ, 19, SerializeType::Json)
            .with_body(
                serde_json::to_vec(&serde_json::json!({
                    "consumerGroup": "ok-cg",
                    "clientId": "c1",
                    "mqSet": [&mq_ok]
                }))
                .unwrap(),
            ),
    );
    assert_eq!(rpc(&mut conn, &unlock_ok).await.code, response_code::SUCCESS);

    // 8. UPDATE_AND_CREATE_ACCESS_CONFIG & DELETE_ACCESS_CONFIG variants:
    //    - parse_acl_perm_map empty string, JSON object, JSON array
    //    - default_acl_perm() when defaultTopicPerm/defaultGroupPerm omitted
    //    - JSON body WireAclAccount, invalid JSON body, empty body + no accessKey, empty secretKey
    //    - DELETE_ACCESS_CONFIG empty accessKey
    let acl_json_maps = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            20,
            SerializeType::Json,
        )
        .with_ext("accessKey", "map-user")
        .with_ext("secretKey", "map-secret")
        .with_ext("topicPerms", r#"{"t1":"PUB","t2":"SUB"}"#)
        .with_ext("groupPerms", r#"["g1=SUB","g2=PUB|SUB"]"#),
    );
    assert_eq!(
        rpc(&mut conn, &acl_json_maps).await.code,
        response_code::SUCCESS
    );

    let acl_empty_maps = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            21,
            SerializeType::Json,
        )
        .with_ext("accessKey", "empty-map-user")
        .with_ext("secretKey", "empty-map-secret")
        .with_ext("topicPerms", "   ")
        .with_ext("groupPerms", ""),
    );
    assert_eq!(
        rpc(&mut conn, &acl_empty_maps).await.code,
        response_code::SUCCESS
    );

    let acl_body_ok = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            22,
            SerializeType::Json,
        )
        .with_body(Bytes::from_static(
            br#"{"accessKey":"body-user","secretKey":"body-secret","admin":false}"#,
        )),
    );
    assert_eq!(
        rpc(&mut conn, &acl_body_ok).await.code,
        response_code::SUCCESS
    );

    let acl_body_bad = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            23,
            SerializeType::Json,
        )
        .with_body(Bytes::from_static(b"{bad-json")),
    );
    assert_eq!(
        rpc(&mut conn, &acl_body_bad).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let acl_missing_all = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            24,
            SerializeType::Json,
        ),
    );
    assert_eq!(
        rpc(&mut conn, &acl_missing_all).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let acl_empty_secret = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            25,
            SerializeType::Json,
        )
        .with_ext("accessKey", "no-secret-user")
        .with_ext("secretKey", ""),
    );
    assert_eq!(
        rpc(&mut conn, &acl_empty_secret).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    let del_empty_ak = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(request_code::DELETE_ACCESS_CONFIG, 26, SerializeType::Json)
            .with_ext("accessKey", ""),
    );
    assert_eq!(
        rpc(&mut conn, &del_empty_ak).await.code,
        response_code::MESSAGE_ILLEGAL
    );

    // Ensure `AclCredential` imported type is exercised via dynamic check.
    let creds = broker.all_acl_accounts();
    assert!(creds.iter().any(|c: &AclCredential| c.access_key == "body-user"));

    // Authorized END_TRANSACTION (COMMIT) while ACL is enabled covers the expected_topic Ok path.
    let half_acl = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 27, SerializeType::Json)
            .with_ext("a", "pg-acl-tx")
            .with_ext("b", "ok-topic")
            .with_ext("e", "1")
            .with_ext("f", SYS_FLAG_TRANSACTION_PREPARED_TYPE.to_string())
            .with_body(Bytes::from_static(b"acl-tx-commit")),
    );
    let half_acl_resp = rpc(&mut conn, &half_acl).await;
    assert_eq!(half_acl_resp.code, response_code::SUCCESS);
    let acl_tx_id = half_acl_resp.ext_fields.get("transactionId").unwrap().clone();
    let end_acl_commit = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(request_code::END_TRANSACTION, 28, SerializeType::Json)
            .with_ext("producerGroup", "pg-acl-tx")
            .with_ext(
                "commitOrRollback",
                SYS_FLAG_TRANSACTION_COMMIT_TYPE.to_string(),
            )
            .with_ext("transactionId", acl_tx_id),
    );
    assert_eq!(
        rpc(&mut conn, &end_acl_commit).await.code,
        response_code::SUCCESS
    );

    let _ = shutdown_tx.send(true);
    br_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn remoting_blocks_cross_tenant_tx_and_reply_hijack_and_forged_reply_push() {
    use rustmq_core_rocket::constants::{
        PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS, PROPERTY_CORRELATION_ID,
        PROPERTY_MESSAGE_REPLY_TO_CLIENT, PROPERTY_MESSAGE_TYPE,
    };

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![
        rustmq_config::RocketMqAclAccountConfig {
            access_key: "victim-ak".into(),
            secret_key: "victim-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([
                ("victim-topic".into(), "PUB|SUB".into()),
                ("DefaultCluster_REPLY_TOPIC".into(), "PUB|SUB".into()),
            ]),
            group_perms: BTreeMap::from([("victim-pg".into(), "PUB|SUB".into())]),
        },
        rustmq_config::RocketMqAclAccountConfig {
            access_key: "mallory-ak".into(),
            secret_key: "mallory-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("mallory-topic".into(), "PUB".into())]),
            group_perms: BTreeMap::new(),
        },
    ];
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("victim-topic", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("mallory-topic", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("DefaultCluster_REPLY_TOPIC", 1, 1))
        .unwrap();

    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // 1. Mallory sends to mallory-topic pretending producerGroup="victim-pg" BEFORE victim connects.
    let mut mallory = TcpStream::connect(br_addr).await.unwrap();
    let hijack_send = sign_as(
        "mallory-ak",
        "mallory-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 1, SerializeType::Json)
            .with_ext("a", "victim-pg")
            .with_ext("b", "mallory-topic")
            .with_ext("e", "0")
            .with_body(Bytes::from_static(b"bait")),
    );
    assert_eq!(rpc(&mut mallory, &hijack_send).await.code, response_code::SUCCESS);

    // Victim connects, sends a 2PC half message on victim-topic under victim-pg with immunity=0.
    let mut victim = TcpStream::connect(br_addr).await.unwrap();
    let mut half_props = BTreeMap::new();
    half_props.insert(PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS.into(), "0".into());
    let victim_half = sign_as(
        "victim-ak",
        "victim-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 2, SerializeType::Json)
            .with_ext("a", "victim-pg")
            .with_ext("b", "victim-topic")
            .with_ext("e", "0")
            .with_ext("f", SYS_FLAG_TRANSACTION_PREPARED_TYPE.to_string())
            .with_ext("i", rustmq_core_rocket::encode_properties(&half_props))
            .with_body(Bytes::from_static(b"victim-secret-half-tx")),
    );
    assert_eq!(rpc(&mut victim, &victim_half).await.code, response_code::SUCCESS);

    // Victim (NOT Mallory!) MUST receive CHECK_TRANSACTION_STATE.
    let victim_check = tokio::time::timeout(Duration::from_secs(3), read_command(&mut victim))
        .await
        .expect("victim must receive CHECK_TRANSACTION_STATE instead of mallory hijacking it")
        .unwrap()
        .unwrap();
    assert_eq!(victim_check.code, request_code::CHECK_TRANSACTION_STATE);
    let mallory_got = tokio::time::timeout(Duration::from_millis(200), read_command(&mut mallory)).await;
    assert!(
        mallory_got.is_err(),
        "mallory must NEVER receive victim's CHECK_TRANSACTION_STATE"
    );

    // 2. Victim registers clientID="victim-rpc-client" via HEART_BEAT.
    let victim_hb = sign_as(
        "victim-ak",
        "victim-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 3, SerializeType::Json)
            .with_body(
                serde_json::to_vec(&serde_json::json!({
                    "clientID": "victim-rpc-client",
                    "producerDataSet": [{"groupName": "victim-pg"}],
                    "consumerDataSet": []
                }))
                .unwrap(),
            ),
    );
    assert_eq!(rpc(&mut victim, &victim_hb).await.code, response_code::SUCCESS);

    // Mallory tries to hijack "victim-rpc-client" with an empty HEART_BEAT.
    let mallory_hb = sign_as(
        "mallory-ak",
        "mallory-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 4, SerializeType::Json)
            .with_body(
                serde_json::to_vec(&serde_json::json!({
                    "clientID": "victim-rpc-client",
                    "producerDataSet": [],
                    "consumerDataSet": []
                }))
                .unwrap(),
            ),
    );
    let _ = rpc(&mut mallory, &mallory_hb).await;

    // 3. Mallory tries to forge a PUSH_REPLY_MESSAGE_TO_CLIENT via normal SEND_MESSAGE with custom MSG_TYPE.
    let mut forged_props = BTreeMap::new();
    forged_props.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "victim-rpc-client".into());
    forged_props.insert(PROPERTY_CORRELATION_ID.into(), "forged-corr".into());
    forged_props.insert(PROPERTY_MESSAGE_TYPE.into(), "custom-bypass".into());
    let forged_send = sign_as(
        "mallory-ak",
        "mallory-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 5, SerializeType::Json)
            .with_ext("a", "mallory-pg")
            .with_ext("b", "mallory-topic")
            .with_ext("e", "0")
            .with_ext("i", rustmq_core_rocket::encode_properties(&forged_props))
            .with_body(Bytes::from_static(b"forged-reply")),
    );
    assert_eq!(rpc(&mut mallory, &forged_send).await.code, response_code::SUCCESS);
    let victim_forged = tokio::time::timeout(Duration::from_millis(200), read_command(&mut victim)).await;
    assert!(
        victim_forged.is_err(),
        "normal SEND_MESSAGE with custom MSG_TYPE must NOT inject PUSH_REPLY_MESSAGE_TO_CLIENT"
    );

    // 4. Legitimate SEND_REPLY_MESSAGE must deliver to victim (NOT mallory).
    let mut reply_props = BTreeMap::new();
    reply_props.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "victim-rpc-client".into());
    reply_props.insert(PROPERTY_CORRELATION_ID.into(), "real-corr".into());
    let mut responder = TcpStream::connect(br_addr).await.unwrap();
    let real_reply = sign_as(
        "victim-ak",
        "victim-sk",
        RemotingCommand::new_request(request_code::SEND_REPLY_MESSAGE, 6, SerializeType::Json)
            .with_ext("producerGroup", "victim-pg")
            .with_ext("topic", "DefaultCluster_REPLY_TOPIC")
            .with_ext("queueId", "0")
            .with_ext("properties", rustmq_core_rocket::encode_properties(&reply_props))
            .with_body(Bytes::from_static(b"real-reply-secret")),
    );
    assert_eq!(rpc(&mut responder, &real_reply).await.code, response_code::SUCCESS);
    let victim_reply = tokio::time::timeout(Duration::from_secs(2), read_command(&mut victim))
        .await
        .expect("victim must receive legitimate reply push (not stolen by mallory)")
        .unwrap()
        .unwrap();
    assert_eq!(victim_reply.code, request_code::PUSH_REPLY_MESSAGE_TO_CLIENT);
    assert_eq!(victim_reply.body, Bytes::from_static(b"real-reply-secret"));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), read_command(&mut mallory))
            .await
            .is_err(),
        "mallory must NEVER intercept victim's reply push"
    );

    let _ = shutdown_tx.send(true);
    br_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn remoting_acl_blocks_view_half_tx_forged_retry_prop_and_unscoped_consume_stats() {
    use rustmq_config::RocketMqAclAccountConfig;
    use rustmq_core_rocket::constants::{PROPERTY_RETRY_TOPIC, PROPERTY_TRANSACTION_PREPARED};
    use rustmq_core_rocket::{PutMessageRequest, SubscriptionGroupConfig};

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![
        RocketMqAclAccountConfig {
            access_key: "admin-ak".into(),
            secret_key: "admin-sk".into(),
            admin: true,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        },
        RocketMqAclAccountConfig {
            access_key: "user-ak".into(),
            secret_key: "user-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::from([("public-topic".into(), "PUB|SUB".into())]),
            group_perms: BTreeMap::from([("shared-cg".into(), "PUB|SUB".into())]),
        },
    ];
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("public-topic", 1, 1))
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("secret-topic", 1, 1))
        .unwrap();
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("shared-cg"))
        .unwrap();
    broker
        .upsert_subscription_group(SubscriptionGroupConfig::default_for_group("victim-cg"))
        .unwrap();

    // Seed:
    // 1. Uncommitted 2PC half message for public-topic (still uncommitted in RMQ_SYS_TRANS_HALF_TOPIC).
    let half_res = broker
        .put_message(PutMessageRequest {
            producer_group: "pg".into(),
            topic: "public-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: SYS_FLAG_TRANSACTION_PREPARED_TYPE,
            flag: 0,
            born_timestamp: 0,
            born_host: "127.0.0.1:1000".parse().unwrap(),
            reconsume_times: 0,
            body: Bytes::from_static(b"uncommitted-half"),
            properties: BTreeMap::from([(PROPERTY_TRANSACTION_PREPARED.into(), "true".into())]),
        })
        .await
        .unwrap();

    // 2. Secret-topic message with forged RETRY_TOPIC=public-topic property.
    let forged_res = broker
        .put_message(PutMessageRequest {
            producer_group: "pg".into(),
            topic: "secret-topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: 0,
            born_host: "127.0.0.1:1000".parse().unwrap(),
            reconsume_times: 0,
            body: Bytes::from_static(b"secret-forged"),
            properties: BTreeMap::from([(PROPERTY_RETRY_TOPIC.into(), "public-topic".into())]),
        })
        .await
        .unwrap();

    // 3. Victim group's %RETRY%victim-cg record whose original topic is public-topic.
    let retry_victim = "%RETRY%victim-cg".to_string();
    let retry_res = broker
        .put_message(PutMessageRequest {
            producer_group: "pg".into(),
            topic: retry_victim,
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: 0,
            born_host: "127.0.0.1:1000".parse().unwrap(),
            reconsume_times: 1,
            body: Bytes::from_static(b"victim-retry-secret"),
            properties: BTreeMap::from([(PROPERTY_RETRY_TOPIC.into(), "public-topic".into())]),
        })
        .await
        .unwrap();

    // 4. Populate offsets for shared-cg on both public-topic and secret-topic.
    broker
        .update_consumer_offset("shared-cg", "public-topic", 0, 1)
        .unwrap();
    broker
        .update_consumer_offset("shared-cg", "secret-topic", 0, 5)
        .unwrap();

    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));
    let mut conn = TcpStream::connect(br_addr).await.unwrap();

    // A. Non-admin VIEW_MESSAGE_BY_ID on uncommitted half-tx offset must be DENIED.
    let view_half = sign_as(
        "user-ak",
        "user-sk",
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 1, SerializeType::Json)
            .with_ext("offset", half_res.commit_log_offset.to_string()),
    );
    assert_eq!(
        rpc(&mut conn, &view_half).await.code,
        response_code::NO_PERMISSION,
        "non-admin must not dirty-read uncommitted half-tx records via VIEW_MESSAGE_BY_ID"
    );

    // B. Non-admin VIEW_MESSAGE_BY_ID on secret-topic with forged RETRY_TOPIC=public-topic must be DENIED.
    let view_forged = sign_as(
        "user-ak",
        "user-sk",
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 2, SerializeType::Json)
            .with_ext("offset", forged_res.commit_log_offset.to_string()),
    );
    assert_eq!(
        rpc(&mut conn, &view_forged).await.code,
        response_code::NO_PERMISSION,
        "forged RETRY_TOPIC property on normal topic must not bypass msg.topic ACL"
    );

    // C. Non-admin VIEW_MESSAGE_BY_ID on %RETRY%victim-cg must check victim-cg SUB perm as well.
    let view_retry = sign_as(
        "user-ak",
        "user-sk",
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 3, SerializeType::Json)
            .with_ext("offset", retry_res.commit_log_offset.to_string()),
    );
    assert_eq!(
        rpc(&mut conn, &view_retry).await.code,
        response_code::NO_PERMISSION,
        "VIEW_MESSAGE_BY_ID on %RETRY%victim-cg must enforce SUB permission on victim-cg"
    );

    // D. GET_CONSUME_STATS with explicit denied topic must return NO_PERMISSION.
    let stats_denied = sign_as(
        "user-ak",
        "user-sk",
        RemotingCommand::new_request(request_code::GET_CONSUME_STATS, 4, SerializeType::Json)
            .with_ext("consumerGroup", "shared-cg")
            .with_ext("topic", "secret-topic"),
    );
    assert_eq!(
        rpc(&mut conn, &stats_denied).await.code,
        response_code::NO_PERMISSION,
        "GET_CONSUME_STATS must enforce topic SUB ACL when topic is provided"
    );

    // E. GET_CONSUME_STATS without topic must filter out unauthorized secret-topic entries.
    let stats_all = sign_as(
        "user-ak",
        "user-sk",
        RemotingCommand::new_request(request_code::GET_CONSUME_STATS, 5, SerializeType::Json)
            .with_ext("consumerGroup", "shared-cg"),
    );
    let stats_resp = rpc(&mut conn, &stats_all).await;
    assert_eq!(stats_resp.code, response_code::SUCCESS);
    let body_text = String::from_utf8_lossy(&stats_resp.body);
    assert!(body_text.contains("public-topic"), "expected public-topic in {body_text}");
    assert!(
        !body_text.contains("secret-topic"),
        "GET_CONSUME_STATS without topic must not leak unauthorized secret-topic: {body_text}"
    );

    let _ = shutdown_tx.send(true);
    br_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn update_topic_preserves_existing_attributes() {
    let dir = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.rabbitmq.enabled = false;
    cfg.rocketmq.acl_enabled = false;
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let mut topic_cfg = TopicConfig::new("attr-keep-t", 4, 4);
    topic_cfg
        .attributes
        .insert("message.type".into(), "FIFO".into());
    broker.upsert_topic(topic_cfg).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let mut conn = TcpStream::connect(addr).await.unwrap();
    let upd = RemotingCommand::new_request(
        request_code::UPDATE_AND_CREATE_TOPIC,
        1,
        SerializeType::Json,
    )
    .with_ext("topic", "attr-keep-t")
    .with_ext("readQueueNums", "8")
    .with_ext("writeQueueNums", "8");
    let resp = rpc(&mut conn, &upd).await;
    assert_eq!(resp.code, response_code::SUCCESS);

    let updated = broker.get_topic("attr-keep-t").unwrap();
    assert_eq!(updated.read_queue_nums, 8);
    assert_eq!(
        updated.attributes.get("message.type").map(String::as_str),
        Some("FIFO"),
        "UPDATE_AND_CREATE_TOPIC must preserve existing topic attributes"
    );

    let _ = shutdown_tx.send(true);
    br_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn remoting_official_request_codes_change_invisible_headers_and_consume_directly_unsupported() {
    // 1. Official Apache RocketMQ RequestCodes (no collision with DELETE_SUBSCRIPTIONGROUP=207 or PEEK_MESSAGE=200052).
    assert_eq!(request_code::GET_TOPICS_BY_CLUSTER, 224);
    assert_eq!(request_code::CHANGE_MESSAGE_INVISIBILITY_TIME, 200_053);

    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker
        .upsert_topic(TopicConfig::new("rc-check-t", 1, 1))
        .unwrap();
    let put = broker
        .put_message(PutMessageRequest {
            producer_group: "pg-rc".into(),
            topic: "rc-check-t".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: "127.0.0.1:10000".parse().unwrap(),
            reconsume_times: 0,
            body: Bytes::from_static(b"rc-body"),
            properties: BTreeMap::new(),
        })
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let mut conn = TcpStream::connect(addr).await.unwrap();

    // 2. CONSUME_MESSAGE_DIRECTLY must NOT return fake CR_SUCCESS; must return REQUEST_CODE_NOT_SUPPORTED.
    let direct = RemotingCommand::new_request(
        request_code::CONSUME_MESSAGE_DIRECTLY,
        1,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-rc")
    .with_ext("topic", "rc-check-t")
    .with_ext("msgId", put.msg_id.clone());
    let direct_resp = rpc(&mut conn, &direct).await;
    assert_eq!(
        direct_resp.code,
        response_code::REQUEST_CODE_NOT_SUPPORTED,
        "CONSUME_MESSAGE_DIRECTLY must fail with REQUEST_CODE_NOT_SUPPORTED instead of fake CR_SUCCESS"
    );

    // 3. INVOKE_BROKER_TO_RESET_OFFSET (222) and GET_TOPIC_NAME_LIST (23) must be supported.
    let reset_222 = RemotingCommand::new_request(222, 2, SerializeType::Json)
        .with_ext("topic", "rc-check-t")
        .with_ext("group", "cg-rc")
        .with_ext("timestamp", "0");
    assert_eq!(rpc(&mut conn, &reset_222).await.code, response_code::SUCCESS);

    let list_23 = RemotingCommand::new_request(23, 3, SerializeType::Json);
    let list_resp = rpc(&mut conn, &list_23).await;
    assert_eq!(list_resp.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&list_resp.body).contains("rc-check-t"));

    // 4. CHANGE_MESSAGE_INVISIBILITY_TIME (200053) response must include popTime and reviveQid.
    let pop = RemotingCommand::new_request(request_code::POP_MESSAGE, 4, SerializeType::Json)
        .with_ext("consumerGroup", "cg-rc")
        .with_ext("topic", "rc-check-t")
        .with_ext("queueId", "0")
        .with_ext("maxMsgNums", "1")
        .with_ext("invisibleTime", "30000")
        .with_ext("pollTime", "0");
    let pop_resp = rpc(&mut conn, &pop).await;
    assert_eq!(pop_resp.code, response_code::SUCCESS);
    let (popped_msg, _) = MessageExt::decode(&pop_resp.body).unwrap();
    let handle = popped_msg
        .properties
        .get(rustmq_core_rocket::constants::PROPERTY_POP_CK)
        .unwrap()
        .clone();

    let chg = RemotingCommand::new_request(
        request_code::CHANGE_MESSAGE_INVISIBILITY_TIME,
        5,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-rc")
    .with_ext("topic", "rc-check-t")
    .with_ext("extraInfo", handle)
    .with_ext("invisibleTime", "15000");
    let chg_resp = rpc(&mut conn, &chg).await;
    assert_eq!(chg_resp.code, response_code::SUCCESS);
    assert!(
        chg_resp.ext_fields.contains_key("popTime"),
        "CHANGE_MESSAGE_INVISIBILITY_TIME must return popTime header"
    );
    assert!(
        chg_resp.ext_fields.contains_key("reviveQid"),
        "CHANGE_MESSAGE_INVISIBILITY_TIME must return reviveQid header"
    );

    let _ = shutdown_tx.send(true);
    br_task.await.unwrap().unwrap();
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
