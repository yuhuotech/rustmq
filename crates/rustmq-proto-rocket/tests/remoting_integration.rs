use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rcgen::generate_simple_self_signed;
use rustmq_common::tls::{
    TlsClientOptions, TlsServerOptions, build_tls_acceptor, build_tls_connector,
    server_name_from_host,
};
use rustmq_common::{ByteSize, now_millis};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rocket::constants::{
    AUTO_CREATE_TOPIC_KEY_TOPIC, PROPERTY_CORRELATION_ID, PROPERTY_DELAY_TIME_LEVEL, PROPERTY_KEYS,
    PROPERTY_MESSAGE_REPLY_TO_CLIENT, PROPERTY_TAGS, PULL_SYS_FLAG_COMMIT_OFFSET,
    PULL_SYS_FLAG_SUSPEND, SYS_FLAG_TRANSACTION_COMMIT_TYPE, SYS_FLAG_TRANSACTION_PREPARED_TYPE,
    dlq_topic, retry_topic,
};
use rustmq_core_rocket::{
    ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, BatchMessageItem, ClusterBrokerEndpoint,
    MessageExt, MessageQueue, RocketMqBroker, SubscriptionGroupConfig, compute_signature,
    encode_batch_messages, encode_properties,
};
use rustmq_proto_rocket::{
    RemotingCommand, SerializeType, TopicList, TopicRouteData, read_command, request_code,
    response_code, start_broker_remoting, start_broker_remoting_tls, start_namesrv,
    start_namesrv_tls, write_command,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncRead, AsyncWrite};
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
    cfg.rocketmq.delay_levels =
        "60ms 120ms 180ms 240ms 300ms 400ms 500ms 600ms 700ms 800ms 900ms 1s 2s 3s 4s 5s 6s 7s"
            .to_string();
    cfg.validate().unwrap();
    cfg
}

async fn rpc<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    write_command(stream, cmd).await.unwrap();
    let resp = read_command(stream)
        .await
        .unwrap()
        .expect("server closed stream unexpectedly");
    assert_eq!(resp.opaque, cmd.opaque);
    assert_eq!(resp.serialize_type, cmd.serialize_type);
    resp
}

#[tokio::test]
async fn live_tcp_namesrv_and_broker_remoting_full_lifecycle() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    broker.set_transaction_timing(Duration::from_millis(80), Duration::from_millis(30));

    let namesrv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let namesrv_addr = namesrv_listener.local_addr().unwrap();
    let broker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker_addr = broker_listener.local_addr().unwrap();

    broker.update_cluster_brokers(vec![ClusterBrokerEndpoint {
        broker_name: broker.broker_name().to_string(),
        broker_id: 0,
        broker_addr: broker_addr.to_string(),
        grpc_addr: "127.0.0.1:8081".to_string(),
    }]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv(
        namesrv_listener,
        Arc::clone(&broker),
        shutdown_rx.clone(),
    ));
    let br_task = tokio::spawn(start_broker_remoting(
        broker_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // 1. NameServer: GET_ROUTEINFO_BY_TOPIC (TBW102) using ROCKETMQ compact binary header
    let mut ns_conn = TcpStream::connect(namesrv_addr).await.unwrap();
    let route_req = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        1,
        SerializeType::RocketMq,
    )
    .with_ext("topic", AUTO_CREATE_TOPIC_KEY_TOPIC);
    let route_resp = rpc(&mut ns_conn, &route_req).await;
    assert_eq!(route_resp.code, response_code::SUCCESS);
    let route: TopicRouteData = serde_json::from_slice(&route_resp.body).unwrap();
    assert_eq!(route.broker_datas.len(), 1);
    assert_eq!(
        route.broker_datas[0].broker_addrs.get(&0).map(String::as_str),
        Some(broker_addr.to_string().as_str())
    );
    assert_eq!(route.queue_datas[0].write_queue_nums, 8);

    // NameServer KV config round-trip
    let put_kv = RemotingCommand::new_request(request_code::PUT_KV_CONFIG, 2, SerializeType::Json)
        .with_ext("namespace", "ORDER_TOPIC_CONFIG")
        .with_ext("key", "orders")
        .with_ext("value", "broker-1:4");
    assert_eq!(rpc(&mut ns_conn, &put_kv).await.code, response_code::SUCCESS);
    let get_kv = RemotingCommand::new_request(request_code::GET_KV_CONFIG, 3, SerializeType::Json)
        .with_ext("namespace", "ORDER_TOPIC_CONFIG")
        .with_ext("key", "orders");
    let kv_resp = rpc(&mut ns_conn, &get_kv).await;
    assert_eq!(kv_resp.code, response_code::SUCCESS);
    assert_eq!(
        kv_resp.ext_fields.get("value").map(String::as_str),
        Some("broker-1:4")
    );

    // 2. Broker Remoting: SEND_MESSAGE_V2 (compact binary header) + SEND_BATCH_MESSAGE
    let mut prod_conn = TcpStream::connect(broker_addr).await.unwrap();
    let mut props = BTreeMap::new();
    props.insert(PROPERTY_TAGS.into(), "OrderNew".into());
    props.insert(PROPERTY_KEYS.into(), "ord-99".into());
    props.insert("price".into(), "499".into());

    let send_v2 = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        10,
        SerializeType::RocketMq,
    )
    .with_ext("a", "pg-demo")
    .with_ext("b", "orders-live")
    .with_ext("c", AUTO_CREATE_TOPIC_KEY_TOPIC)
    .with_ext("d", "4")
    .with_ext("e", "0")
    .with_ext("f", "0")
    .with_ext("g", now_millis().to_string())
    .with_ext("h", "0")
    .with_ext("i", encode_properties(&props))
    .with_ext("j", "0")
    .with_body(Bytes::from_static(b"order-body-99"));

    let send_resp = rpc(&mut prod_conn, &send_v2).await;
    assert_eq!(send_resp.code, response_code::SUCCESS);
    assert_eq!(
        send_resp.ext_fields.get("queueOffset").map(String::as_str),
        Some("0")
    );
    let msg_id_0 = send_resp.ext_fields.get("msgId").unwrap().clone();

    // SEND_BATCH_MESSAGE with 3 messages into queue 0
    let batch_items: Vec<BatchMessageItem> = (1..=3)
        .map(|i| {
            let mut bp = BTreeMap::new();
            bp.insert(PROPERTY_TAGS.into(), format!("BatchTag{i}"));
            bp.insert("price".into(), (i * 100).to_string());
            BatchMessageItem {
                flag: 0,
                body: Bytes::from(format!("batch-msg-{i}")),
                properties: bp,
            }
        })
        .collect();
    let batch_body = encode_batch_messages(&batch_items).unwrap();
    let send_batch = RemotingCommand::new_request(
        request_code::SEND_BATCH_MESSAGE,
        11,
        SerializeType::Json,
    )
    .with_ext("a", "pg-demo")
    .with_ext("b", "orders-live")
    .with_ext("e", "0")
    .with_ext("g", now_millis().to_string())
    .with_ext("m", "true")
    .with_body(batch_body);
    let batch_resp = rpc(&mut prod_conn, &send_batch).await;
    assert_eq!(batch_resp.code, response_code::SUCCESS);
    assert_eq!(
        batch_resp.ext_fields.get("queueOffset").map(String::as_str),
        Some("1")
    );

    // 3. PULL_MESSAGE with SQL92 filter & commit offset
    let mut cons_conn = TcpStream::connect(broker_addr).await.unwrap();
    let pull_sql = RemotingCommand::new_request(
        request_code::PULL_MESSAGE,
        20,
        SerializeType::RocketMq,
    )
    .with_ext("consumerGroup", "cg-live")
    .with_ext("topic", "orders-live")
    .with_ext("queueId", "0")
    .with_ext("queueOffset", "0")
    .with_ext("maxMsgNums", "16")
    .with_ext("sysFlag", PULL_SYS_FLAG_COMMIT_OFFSET.to_string())
    .with_ext("commitOffset", "0")
    .with_ext("expressionType", "SQL92")
    .with_ext("subscription", "price >= 250");
    let pull_resp = rpc(&mut cons_conn, &pull_sql).await;
    assert_eq!(pull_resp.code, response_code::SUCCESS);
    let pulled = MessageExt::decode_many(&pull_resp.body).unwrap();
    // Matches price=499 and price=300 (skips 100 and 200)
    assert_eq!(pulled.len(), 2);
    assert_eq!(pulled[0].body, Bytes::from_static(b"order-body-99"));
    assert_eq!(pulled[1].body, Bytes::from_static(b"batch-msg-3"));

    // 4. Async Long-Polling Wakeup test on queue 1!
    let lp_addr = broker_addr;
    let lp_task = tokio::spawn(async move {
        let mut c = TcpStream::connect(lp_addr).await.unwrap();
        let req = RemotingCommand::new_request(
            request_code::PULL_MESSAGE,
            21,
            SerializeType::RocketMq,
        )
        .with_ext("consumerGroup", "cg-live")
        .with_ext("topic", "orders-live")
        .with_ext("queueId", "1")
        .with_ext("queueOffset", "0")
        .with_ext("maxMsgNums", "8")
        .with_ext("sysFlag", PULL_SYS_FLAG_SUSPEND.to_string())
        .with_ext("suspendTimeoutMillis", "5000")
        .with_ext("subscription", "*");
        let started = Instant::now();
        let resp = rpc(&mut c, &req).await;
        (resp, started.elapsed())
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    let send_q1 = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        12,
        SerializeType::RocketMq,
    )
    .with_ext("a", "pg-demo")
    .with_ext("b", "orders-live")
    .with_ext("e", "1")
    .with_body(Bytes::from_static(b"wakeup-payload"));
    assert_eq!(
        rpc(&mut prod_conn, &send_q1).await.code,
        response_code::SUCCESS
    );

    let (lp_resp, lp_elapsed) = lp_task.await.unwrap();
    assert_eq!(lp_resp.code, response_code::SUCCESS);
    assert!(
        lp_elapsed < Duration::from_secs(2),
        "long polling must wake immediately on arrival, took {lp_elapsed:?}"
    );
    let lp_msgs = MessageExt::decode_many(&lp_resp.body).unwrap();
    assert_eq!(lp_msgs.len(), 1);
    assert_eq!(lp_msgs[0].body, Bytes::from_static(b"wakeup-payload"));

    // 5. HEART_BEAT + GET_CONSUMER_LIST_BY_GROUP + LOCK_BATCH_MQ / UNLOCK_BATCH_MQ
    let hb_body = serde_json::json!({
        "clientID": "client-A",
        "producerDataSet": [{"groupName": "pg-tx-live"}],
        "consumerDataSet": [{
            "groupName": "cg-live",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_FIRST_OFFSET",
            "subscriptionDataSet": [{"topic": "orders-live", "subString": "*"}]
        }]
    });
    let hb_cmd = RemotingCommand::new_request(request_code::HEART_BEAT, 30, SerializeType::Json)
        .with_body(serde_json::to_vec(&hb_body).unwrap());
    assert_eq!(rpc(&mut cons_conn, &hb_cmd).await.code, response_code::SUCCESS);

    let list_cmd = RemotingCommand::new_request(
        request_code::GET_CONSUMER_LIST_BY_GROUP,
        31,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-live");
    let list_resp = rpc(&mut cons_conn, &list_cmd).await;
    assert_eq!(list_resp.code, response_code::SUCCESS);
    let list_json: serde_json::Value = serde_json::from_slice(&list_resp.body).unwrap();
    assert_eq!(list_json["consumerIdList"][0], "client-A");

    let mq = MessageQueue {
        topic: "orders-live".into(),
        broker_name: broker.broker_name().to_string(),
        queue_id: 0,
    };
    let lock_req_a = RemotingCommand::new_request(
        request_code::LOCK_BATCH_MQ,
        32,
        SerializeType::Json,
    )
    .with_body(
        serde_json::to_vec(&serde_json::json!({
            "consumerGroup": "cg-live",
            "clientId": "client-A",
            "mqSet": [&mq]
        }))
        .unwrap(),
    );
    let lock_resp_a = rpc(&mut cons_conn, &lock_req_a).await;
    let lock_json_a: serde_json::Value = serde_json::from_slice(&lock_resp_a.body).unwrap();
    assert_eq!(lock_json_a["lockOKMQSet"].as_array().unwrap().len(), 1);

    // Client-B cannot steal lock while Client-A holds it
    let lock_req_b = RemotingCommand::new_request(
        request_code::LOCK_BATCH_MQ,
        33,
        SerializeType::Json,
    )
    .with_body(
        serde_json::to_vec(&serde_json::json!({
            "consumerGroup": "cg-live",
            "clientId": "client-B",
            "mqSet": [&mq]
        }))
        .unwrap(),
    );
    let lock_resp_b = rpc(&mut cons_conn, &lock_req_b).await;
    let lock_json_b: serde_json::Value = serde_json::from_slice(&lock_resp_b.body).unwrap();
    assert_eq!(lock_json_b["lockOKMQSet"].as_array().unwrap().len(), 0);

    // Unlock by Client-A, then Client-B succeeds
    let unlock_a = RemotingCommand::new_request(
        request_code::UNLOCK_BATCH_MQ,
        34,
        SerializeType::Json,
    )
    .with_body(
        serde_json::to_vec(&serde_json::json!({
            "consumerGroup": "cg-live",
            "clientId": "client-A",
            "mqSet": [&mq]
        }))
        .unwrap(),
    );
    assert_eq!(
        rpc(&mut cons_conn, &unlock_a).await.code,
        response_code::SUCCESS
    );
    let lock_resp_b2 = rpc(&mut cons_conn, &lock_req_b).await;
    let lock_json_b2: serde_json::Value = serde_json::from_slice(&lock_resp_b2.body).unwrap();
    assert_eq!(lock_json_b2["lockOKMQSet"].as_array().unwrap().len(), 1);

    // 6. CONSUMER_SEND_MSG_BACK -> %RETRY% -> %DLQ% + Delay delivery
    let mut sg = SubscriptionGroupConfig::default_for_group("cg-live");
    sg.retry_max_times = 1;
    broker.upsert_subscription_group(sg).unwrap();

    let send_back = RemotingCommand::new_request(
        request_code::CONSUMER_SEND_MSG_BACK,
        40,
        SerializeType::Json,
    )
    .with_ext("offset", pulled[0].physical_offset.to_string())
    .with_ext("group", "cg-live")
    .with_ext("delayLevel", "1")
    .with_ext("originMsgId", &msg_id_0)
    .with_ext("originTopic", "orders-live")
    .with_ext("maxReconsumeTimes", "1");
    assert_eq!(
        rpc(&mut cons_conn, &send_back).await.code,
        response_code::SUCCESS
    );

    let retry_pull_cmd = RemotingCommand::new_request(
        request_code::PULL_MESSAGE,
        41,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-live")
    .with_ext("topic", retry_topic("cg-live"))
    .with_ext("queueId", "0")
    .with_ext("queueOffset", "0")
    .with_ext("maxMsgNums", "4")
    .with_ext("sysFlag", PULL_SYS_FLAG_SUSPEND.to_string())
    .with_ext("suspendTimeoutMillis", "2000")
    .with_ext("subscription", "*");
    let retry_resp = rpc(&mut cons_conn, &retry_pull_cmd).await;
    assert_eq!(retry_resp.code, response_code::SUCCESS);
    let retry_msgs = MessageExt::decode_many(&retry_resp.body).unwrap();
    assert_eq!(retry_msgs.len(), 1);
    assert_eq!(retry_msgs[0].reconsume_times, 1);

    // Send back again -> enters %DLQ%cg-live
    let send_back_dlq = RemotingCommand::new_request(
        request_code::CONSUMER_SEND_MSG_BACK,
        42,
        SerializeType::Json,
    )
    .with_ext("offset", retry_msgs[0].physical_offset.to_string())
    .with_ext("group", "cg-live")
    .with_ext("delayLevel", "0")
    .with_ext("maxReconsumeTimes", "1");
    assert_eq!(
        rpc(&mut cons_conn, &send_back_dlq).await.code,
        response_code::SUCCESS
    );
    let dlq_pull_cmd = RemotingCommand::new_request(
        request_code::PULL_MESSAGE,
        43,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-live")
    .with_ext("topic", dlq_topic("cg-live"))
    .with_ext("queueId", "0")
    .with_ext("queueOffset", "0")
    .with_ext("maxMsgNums", "4")
    .with_ext("subscription", "*");
    let dlq_resp = rpc(&mut cons_conn, &dlq_pull_cmd).await;
    assert_eq!(dlq_resp.code, response_code::SUCCESS);
    assert_eq!(MessageExt::decode_many(&dlq_resp.body).unwrap().len(), 1);

    // 7. 2PC Transaction Half + Server-initiated CHECK_TRANSACTION_STATE + END_TRANSACTION Commit!
    let mut tx_conn = TcpStream::connect(broker_addr).await.unwrap();
    let half_send = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        50,
        SerializeType::RocketMq,
    )
    .with_ext("a", "pg-tx-live-check")
    .with_ext("b", "tx-live-topic")
    .with_ext("e", "0")
    .with_ext("f", SYS_FLAG_TRANSACTION_PREPARED_TYPE.to_string())
    .with_body(Bytes::from_static(b"tx-committed-via-check"));
    let half_resp = rpc(&mut tx_conn, &half_send).await;
    assert_eq!(half_resp.code, response_code::SUCCESS);
    assert_eq!(broker.get_max_offset("tx-live-topic", 0), 0);

    // Wait for broker to push CHECK_TRANSACTION_STATE (39) over tx_conn!
    let check_cmd = tokio::time::timeout(Duration::from_secs(2), read_command(&mut tx_conn))
        .await
        .expect("timed out waiting for CHECK_TRANSACTION_STATE")
        .unwrap()
        .expect("tx_conn closed before CHECK_TRANSACTION_STATE");
    assert_eq!(check_cmd.code, request_code::CHECK_TRANSACTION_STATE);
    let check_commit_offset = check_cmd
        .ext_fields
        .get("commitLogOffset")
        .unwrap()
        .clone();
    let check_state_offset = check_cmd
        .ext_fields
        .get("tranStateTableOffset")
        .unwrap()
        .clone();
    let check_tx_id = check_cmd.ext_fields.get("transactionId").unwrap().clone();

    // Producer replies with END_TRANSACTION (COMMIT)
    let end_tx = RemotingCommand::new_request(
        request_code::END_TRANSACTION,
        51,
        SerializeType::RocketMq,
    )
    .with_ext("producerGroup", "pg-tx-live-check")
    .with_ext("tranStateTableOffset", check_state_offset)
    .with_ext("commitLogOffset", check_commit_offset)
    .with_ext(
        "commitOrRollback",
        SYS_FLAG_TRANSACTION_COMMIT_TYPE.to_string(),
    )
    .with_ext("fromTransactionCheck", "true")
    .with_ext("transactionId", check_tx_id);
    assert_eq!(rpc(&mut tx_conn, &end_tx).await.code, response_code::SUCCESS);

    // Committed transaction message is now readable on tx-live-topic!
    let pull_tx = RemotingCommand::new_request(
        request_code::PULL_MESSAGE,
        52,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-tx")
    .with_ext("topic", "tx-live-topic")
    .with_ext("queueId", "0")
    .with_ext("queueOffset", "0")
    .with_ext("maxMsgNums", "4")
    .with_ext("subscription", "*");
    let pull_tx_resp = rpc(&mut cons_conn, &pull_tx).await;
    assert_eq!(pull_tx_resp.code, response_code::SUCCESS);
    let tx_msgs = MessageExt::decode_many(&pull_tx_resp.body).unwrap();
    assert_eq!(tx_msgs.len(), 1);
    assert_eq!(
        tx_msgs[0].body,
        Bytes::from_static(b"tx-committed-via-check")
    );

    // 8. Delay message via Remoting SEND_MESSAGE_V2
    let mut dprops = BTreeMap::new();
    dprops.insert(PROPERTY_DELAY_TIME_LEVEL.into(), "1".into());
    let delay_send = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        60,
        SerializeType::Json,
    )
    .with_ext("a", "pg-demo")
    .with_ext("b", "delay-live-topic")
    .with_ext("e", "0")
    .with_ext("i", encode_properties(&dprops))
    .with_body(Bytes::from_static(b"delay-live-body"));
    assert_eq!(
        rpc(&mut prod_conn, &delay_send).await.code,
        response_code::SUCCESS
    );
    assert_eq!(broker.get_max_offset("delay-live-topic", 0), 0);

    let pull_delay = RemotingCommand::new_request(
        request_code::PULL_MESSAGE,
        61,
        SerializeType::Json,
    )
    .with_ext("consumerGroup", "cg-delay")
    .with_ext("topic", "delay-live-topic")
    .with_ext("queueId", "0")
    .with_ext("queueOffset", "0")
    .with_ext("maxMsgNums", "4")
    .with_ext("sysFlag", PULL_SYS_FLAG_SUSPEND.to_string())
    .with_ext("suspendTimeoutMillis", "2000")
    .with_ext("subscription", "*");
    let pull_delay_resp = rpc(&mut cons_conn, &pull_delay).await;
    assert_eq!(pull_delay_resp.code, response_code::SUCCESS);
    let delay_msgs = MessageExt::decode_many(&pull_delay_resp.body).unwrap();
    assert_eq!(delay_msgs[0].body, Bytes::from_static(b"delay-live-body"));

    // 9. Admin runtime info & topic stats & shutdown
    let runtime_cmd = RemotingCommand::new_request(
        request_code::GET_BROKER_RUNTIME_INFO,
        70,
        SerializeType::Json,
    );
    let runtime_resp = rpc(&mut cons_conn, &runtime_cmd).await;
    assert_eq!(runtime_resp.code, response_code::SUCCESS);
    let rt_json: serde_json::Value = serde_json::from_slice(&runtime_resp.body).unwrap();
    assert!(rt_json["table"]["msgPutTotalTodayNow"].is_string());

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_tcp_acl_remoting_pop_and_admin_endpoints() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker
        .upsert_acl_credential(AclCredential {
            access_key: "admin-ak".into(),
            secret_key: "admin-sk".into(),
            admin: true,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: Default::default(),
            group_perms: Default::default(),
        })
        .unwrap();

    let ns_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns_addr = ns_listener.local_addr().unwrap();
    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv(
        ns_listener,
        Arc::clone(&broker),
        shutdown_rx.clone(),
    ));
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let sign = |mut cmd: RemotingCommand| -> RemotingCommand {
        cmd.ext_fields
            .insert(ACL_ACCESS_KEY.into(), "admin-ak".into());
        let sig = compute_signature("admin-sk", &cmd.ext_fields, &cmd.body);
        cmd.ext_fields.insert(ACL_SIGNATURE.into(), sig);
        cmd
    };

    let mut conn = TcpStream::connect(br_addr).await.unwrap();

    // 1. Unsigned request rejected with NO_PERMISSION (16)
    let unsigned = RemotingCommand::new_request(
        request_code::UPDATE_AND_CREATE_TOPIC,
        1,
        SerializeType::Json,
    )
    .with_ext("topic", "admin-topic")
    .with_ext("readQueueNums", "2")
    .with_ext("writeQueueNums", "2");
    assert_eq!(
        rpc(&mut conn, &unsigned).await.code,
        response_code::NO_PERMISSION
    );

    // 2. Signed admin topic & subscription group creation
    let create_topic = sign(unsigned);
    assert_eq!(
        rpc(&mut conn, &create_topic).await.code,
        response_code::SUCCESS
    );

    let all_topics = sign(RemotingCommand::new_request(
        request_code::GET_ALL_TOPIC_CONFIG,
        2,
        SerializeType::Json,
    ));
    let all_topics_resp = rpc(&mut conn, &all_topics).await;
    assert_eq!(all_topics_resp.code, response_code::SUCCESS);
    let topics_json: serde_json::Value = serde_json::from_slice(&all_topics_resp.body).unwrap();
    assert!(topics_json["topicConfigTable"]["admin-topic"].is_object());

    let create_sg = sign(
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_SUBSCRIPTIONGROUP,
            3,
            SerializeType::Json,
        )
        .with_body(
            serde_json::to_vec(&serde_json::json!({
                "groupName": "cg-admin",
                "retryMaxTimes": 5
            }))
            .unwrap(),
        ),
    );
    assert_eq!(rpc(&mut conn, &create_sg).await.code, response_code::SUCCESS);

    // 3. Send V1 message + QUERY_MESSAGE + VIEW_MESSAGE_BY_ID + timestamp search
    let mut props = BTreeMap::new();
    props.insert(PROPERTY_KEYS.into(), "k-admin-1".into());
    props.insert(PROPERTY_TAGS.into(), "AdminTag".into());
    let send_v1 = sign(
        RemotingCommand::new_request(request_code::SEND_MESSAGE, 4, SerializeType::Json)
            .with_ext("producerGroup", "pg-admin")
            .with_ext("topic", "admin-topic")
            .with_ext("queueId", "0")
            .with_ext("properties", encode_properties(&props))
            .with_body(Bytes::from_static(b"admin-payload")),
    );
    let send_resp = rpc(&mut conn, &send_v1).await;
    assert_eq!(send_resp.code, response_code::SUCCESS);
    let msg_id = send_resp.ext_fields.get("msgId").unwrap().clone();

    let query_msg = sign(
        RemotingCommand::new_request(request_code::QUERY_MESSAGE, 5, SerializeType::Json)
            .with_ext("topic", "admin-topic")
            .with_ext("key", "k-admin-1")
            .with_ext("maxNum", "8"),
    );
    let q_resp = rpc(&mut conn, &query_msg).await;
    assert_eq!(q_resp.code, response_code::SUCCESS);
    assert_eq!(MessageExt::decode_many(&q_resp.body).unwrap().len(), 1);

    let view_msg = sign(
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 6, SerializeType::Json)
            .with_ext("topic", "admin-topic")
            .with_ext("msgId", &msg_id),
    );
    let v_resp = rpc(&mut conn, &view_msg).await;
    assert_eq!(v_resp.code, response_code::SUCCESS);
    let (viewed, _) = MessageExt::decode(&v_resp.body).unwrap();
    assert_eq!(viewed.body, Bytes::from_static(b"admin-payload"));

    let earliest = sign(
        RemotingCommand::new_request(
            request_code::GET_EARLIEST_MSG_STORETIME,
            7,
            SerializeType::Json,
        )
        .with_ext("topic", "admin-topic")
        .with_ext("queueId", "0"),
    );
    assert_eq!(rpc(&mut conn, &earliest).await.code, response_code::SUCCESS);

    let search_ts = sign(
        RemotingCommand::new_request(
            request_code::SEARCH_OFFSET_BY_TIMESTAMP,
            8,
            SerializeType::Json,
        )
        .with_ext("topic", "admin-topic")
        .with_ext("queueId", "0")
        .with_ext("timestamp", "0"),
    );
    let st_resp = rpc(&mut conn, &search_ts).await;
    assert_eq!(st_resp.ext_fields.get("offset").map(String::as_str), Some("0"));

    // 4. 5.x Remoting Pop -> ChangeInvisibleTime -> Ack
    let pop_cmd = sign(
        RemotingCommand::new_request(request_code::POP_MESSAGE, 9, SerializeType::Json)
            .with_ext("consumerGroup", "cg-admin")
            .with_ext("topic", "admin-topic")
            .with_ext("queueId", "0")
            .with_ext("maxMsgNums", "4")
            .with_ext("invisibleTime", "15000"),
    );
    let pop_resp = rpc(&mut conn, &pop_cmd).await;
    assert_eq!(pop_resp.code, response_code::SUCCESS);
    let popped = MessageExt::decode_many(&pop_resp.body).unwrap();
    assert_eq!(popped.len(), 1);
    let ck = popped[0].properties.get("POP_CK").unwrap().clone();

    let chg_cmd = sign(
        RemotingCommand::new_request(
            request_code::CHANGE_MESSAGE_INVISIBILITY_TIME,
            10,
            SerializeType::Json,
        )
        .with_ext("consumerGroup", "cg-admin")
        .with_ext("topic", "admin-topic")
        .with_ext("extraInfo", &ck)
        .with_ext("invisibleTime", "30000"),
    );
    let chg_resp = rpc(&mut conn, &chg_cmd).await;
    assert_eq!(chg_resp.code, response_code::SUCCESS);
    let new_ck = chg_resp.ext_fields.get("extraInfo").unwrap().clone();

    let ack_cmd = sign(
        RemotingCommand::new_request(request_code::ACK_MESSAGE, 11, SerializeType::Json)
            .with_ext("consumerGroup", "cg-admin")
            .with_ext("topic", "admin-topic")
            .with_ext("extraInfo", &new_ck),
    );
    assert_eq!(rpc(&mut conn, &ack_cmd).await.code, response_code::SUCCESS);

    // 5. Offset query/reset + consume stats + topic stats + NameServer cluster info & wipe perm
    let reset_cmd = sign(
        RemotingCommand::new_request(
            request_code::RESET_CONSUMER_CLIENT_OFFSET,
            12,
            SerializeType::Json,
        )
        .with_ext("topic", "admin-topic")
        .with_ext("group", "cg-admin")
        .with_ext("timestamp", "0"),
    );
    assert_eq!(rpc(&mut conn, &reset_cmd).await.code, response_code::SUCCESS);

    let q_off = sign(
        RemotingCommand::new_request(
            request_code::QUERY_CONSUMER_OFFSET,
            13,
            SerializeType::Json,
        )
        .with_ext("consumerGroup", "cg-admin")
        .with_ext("topic", "admin-topic")
        .with_ext("queueId", "0"),
    );
    assert_eq!(
        rpc(&mut conn, &q_off)
            .await
            .ext_fields
            .get("offset")
            .map(String::as_str),
        Some("0")
    );

    let mut ns_conn = TcpStream::connect(ns_addr).await.unwrap();
    let cluster_info = sign(RemotingCommand::new_request(
        request_code::GET_BROKER_CLUSTER_INFO,
        14,
        SerializeType::Json,
    ));
    let ci_resp = rpc(&mut ns_conn, &cluster_info).await;
    assert_eq!(ci_resp.code, response_code::SUCCESS);

    let wipe = sign(
        RemotingCommand::new_request(
            request_code::WIPE_WRITE_PERM_OF_BROKER,
            15,
            SerializeType::Json,
        )
        .with_ext("brokerName", broker.broker_name()),
    );
    let w_resp = rpc(&mut ns_conn, &wipe).await;
    assert_eq!(w_resp.code, response_code::SUCCESS);

    let del_topic = sign(
        RemotingCommand::new_request(
            request_code::DELETE_TOPIC_IN_BROKER,
            16,
            SerializeType::Json,
        )
        .with_ext("topic", "admin-topic"),
    );
    assert_eq!(rpc(&mut conn, &del_topic).await.code, response_code::SUCCESS);

    let del_sg = sign(
        RemotingCommand::new_request(
            request_code::DELETE_SUBSCRIPTIONGROUP,
            17,
            SerializeType::Json,
        )
        .with_ext("groupName", "cg-admin"),
    );
    assert_eq!(rpc(&mut conn, &del_sg).await.code, response_code::SUCCESS);

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_tcp_request_reply_push_back_roundtrip() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // 1. Client A connects and registers its clientID via HEART_BEAT.
    let mut client_a = TcpStream::connect(br_addr).await.unwrap();
    let hb_a = RemotingCommand::new_request(request_code::HEART_BEAT, 1, SerializeType::Json)
        .with_body(
            serde_json::to_vec(&serde_json::json!({
                "clientID": "rpc-requester-A",
                "producerDataSet": [{"groupName": "pg-rpc"}],
                "consumerDataSet": []
            }))
            .unwrap(),
        );
    assert_eq!(rpc(&mut client_a, &hb_a).await.code, response_code::SUCCESS);

    // 2. Client A sends a request message with REPLY_TO_CLIENT & CORRELATION_ID.
    let mut req_props = BTreeMap::new();
    req_props.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "rpc-requester-A".into());
    req_props.insert(PROPERTY_CORRELATION_ID.into(), "corr-9001".into());
    let send_req = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        2,
        SerializeType::RocketMq,
    )
    .with_ext("a", "pg-rpc")
    .with_ext("b", "rpc-requests")
    .with_ext("e", "0")
    .with_ext("i", encode_properties(&req_props))
    .with_body(Bytes::from_static(b"rpc-ping"));
    assert_eq!(
        rpc(&mut client_a, &send_req).await.code,
        response_code::SUCCESS
    );

    // 3. Consumer B pulls the request and sends SEND_REPLY_MESSAGE back to Client A.
    let mut consumer_b = TcpStream::connect(br_addr).await.unwrap();
    let pull_req = RemotingCommand::new_request(request_code::PULL_MESSAGE, 10, SerializeType::Json)
        .with_ext("consumerGroup", "cg-rpc-responder")
        .with_ext("topic", "rpc-requests")
        .with_ext("queueId", "0")
        .with_ext("queueOffset", "0")
        .with_ext("maxMsgNums", "4")
        .with_ext("subscription", "*");
    let pull_resp = rpc(&mut consumer_b, &pull_req).await;
    assert_eq!(pull_resp.code, response_code::SUCCESS);
    let req_msgs = MessageExt::decode_many(&pull_resp.body).unwrap();
    assert_eq!(req_msgs.len(), 1);
    assert_eq!(req_msgs[0].body, Bytes::from_static(b"rpc-ping"));

    let mut reply_props = req_msgs[0].properties.clone();
    reply_props.insert(PROPERTY_TAGS.into(), "ReplyTag".into());
    let send_reply = RemotingCommand::new_request(
        request_code::SEND_REPLY_MESSAGE,
        11,
        SerializeType::Json,
    )
    .with_ext("producerGroup", "cg-rpc-responder")
    .with_ext("topic", "DefaultCluster_REPLY_TOPIC")
    .with_ext("queueId", "0")
    .with_ext("properties", encode_properties(&reply_props))
    .with_body(Bytes::from_static(b"rpc-pong-9001"));
    assert_eq!(
        rpc(&mut consumer_b, &send_reply).await.code,
        response_code::SUCCESS
    );

    // 4. Client A immediately receives PUSH_REPLY_MESSAGE_TO_CLIENT (326) with official
    // Apache RocketMQ 4.x ReplyMessageRequestHeader fields and raw reply body bytes!
    let pushed = tokio::time::timeout(Duration::from_secs(2), read_command(&mut client_a))
        .await
        .expect("timed out waiting for PUSH_REPLY_MESSAGE_TO_CLIENT")
        .unwrap()
        .expect("client_a stream closed before reply push");
    assert_eq!(pushed.code, request_code::PUSH_REPLY_MESSAGE_TO_CLIENT);
    assert_eq!(
        pushed.ext_fields.get("topic").map(String::as_str),
        Some("DefaultCluster_REPLY_TOPIC")
    );
    assert!(pushed.ext_fields.contains_key("producerGroup"));
    assert!(pushed.ext_fields.contains_key("defaultTopic"));
    assert!(pushed.ext_fields.contains_key("defaultTopicQueueNums"));
    assert!(pushed.ext_fields.contains_key("queueId"));
    assert!(pushed.ext_fields.contains_key("sysFlag"));
    assert!(pushed.ext_fields.contains_key("bornTimestamp"));
    assert!(pushed.ext_fields.contains_key("flag"));
    assert!(pushed.ext_fields.contains_key("bornHost"));
    assert!(pushed.ext_fields.contains_key("storeHost"));
    assert!(pushed.ext_fields.contains_key("storeTimestamp"));
    let pushed_props = rustmq_core_rocket::decode_properties(
        pushed.ext_fields.get("properties").map(String::as_str).unwrap_or(""),
    );
    assert_eq!(
        pushed_props.get("CORRELATION_ID").map(String::as_str),
        Some("corr-9001")
    );
    assert_eq!(
        pushed_props.get("CLUSTER").map(String::as_str),
        Some("DefaultCluster")
    );
    assert_eq!(pushed.body, Bytes::from_static(b"rpc-pong-9001"));

    // Client A sends a normal Remoting ACK response for the server push; connection stays usable.
    let push_ack = RemotingCommand::create_response(&pushed, response_code::SUCCESS, None);
    write_command(&mut client_a, &push_ack).await.unwrap();
    let ping_cfg = RemotingCommand::new_request(
        request_code::GET_BROKER_CONFIG,
        99,
        SerializeType::Json,
    );
    assert_eq!(
        rpc(&mut client_a, &ping_cfg).await.code,
        response_code::SUCCESS
    );

    let _ = shutdown_tx.send(true);
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_tcp_dynamic_acl_fine_grained_and_all_mqadmin_rpcs() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    cfg.rocketmq.acl_accounts = vec![rustmq_config::RocketMqAclAccountConfig {
        access_key: "root-admin".into(),
        secret_key: "root-secret".into(),
        admin: true,
        default_topic_perm: "PUB|SUB".into(),
        default_group_perm: "PUB|SUB".into(),
        topic_perms: BTreeMap::new(),
        group_perms: BTreeMap::new(),
    }];
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let ns_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns_addr = ns_listener.local_addr().unwrap();
    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv(
        ns_listener,
        Arc::clone(&broker),
        shutdown_rx.clone(),
    ));
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let sign_as = |ak: &str, sk: &str, mut cmd: RemotingCommand| -> RemotingCommand {
        cmd.ext_fields.insert(ACL_ACCESS_KEY.into(), ak.into());
        let sig = compute_signature(sk, &cmd.ext_fields, &cmd.body);
        cmd.ext_fields.insert(ACL_SIGNATURE.into(), sig);
        cmd
    };

    let mut conn = TcpStream::connect(br_addr).await.unwrap();
    let mut ns_conn = TcpStream::connect(ns_addr).await.unwrap();

    // 1. Dynamic ACL via UPDATE_AND_CREATE_ACCESS_CONFIG (50)
    let create_acl = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            1,
            SerializeType::Json,
        )
        .with_ext("accessKey", "app-user")
        .with_ext("secretKey", "app-secret")
        .with_ext("admin", "false")
        .with_ext("defaultTopicPerm", "DENY")
        .with_ext("defaultGroupPerm", "DENY")
        .with_ext("topicPerms", "pub-ok=PUB,sub-ok=SUB,denied-topic=DENY")
        .with_ext("groupPerms", "cg-allowed=SUB"),
    );
    assert_eq!(rpc(&mut conn, &create_acl).await.code, response_code::SUCCESS);

    // Verify GET_BROKER_CLUSTER_ACL_INFO (52) lists root-admin & app-user.
    let acl_info = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::GET_BROKER_CLUSTER_ACL_INFO,
            2,
            SerializeType::Json,
        ),
    );
    let acl_info_resp = rpc(&mut conn, &acl_info).await;
    assert_eq!(acl_info_resp.code, response_code::SUCCESS);
    let acl_json: serde_json::Value = serde_json::from_slice(&acl_info_resp.body).unwrap();
    assert_eq!(acl_json["accounts"].as_array().unwrap().len(), 2);

    // app-user PUB on pub-ok -> ALLOWED!
    let send_ok = sign_as(
        "app-user",
        "app-secret",
        RemotingCommand::new_request(request_code::SEND_MESSAGE, 3, SerializeType::Json)
            .with_ext("producerGroup", "pg-app")
            .with_ext("topic", "pub-ok")
            .with_ext("queueId", "0")
            .with_body(Bytes::from_static(b"allowed-msg")),
    );
    let send_ok_resp = rpc(&mut conn, &send_ok).await;
    assert_eq!(send_ok_resp.code, response_code::SUCCESS);
    let msg_id = send_ok_resp.ext_fields.get("msgId").unwrap().clone();

    // app-user PUB on denied-topic -> REJECTED (NO_PERMISSION = 16)!
    let send_denied = sign_as(
        "app-user",
        "app-secret",
        RemotingCommand::new_request(request_code::SEND_MESSAGE, 4, SerializeType::Json)
            .with_ext("producerGroup", "pg-app")
            .with_ext("topic", "denied-topic")
            .with_ext("queueId", "0")
            .with_body(Bytes::from_static(b"blocked-msg")),
    );
    assert_eq!(
        rpc(&mut conn, &send_denied).await.code,
        response_code::NO_PERMISSION
    );

    // app-user SUB on pub-ok (PUB only, not SUB) -> REJECTED!
    let pull_denied = sign_as(
        "app-user",
        "app-secret",
        RemotingCommand::new_request(request_code::PULL_MESSAGE, 5, SerializeType::Json)
            .with_ext("consumerGroup", "cg-allowed")
            .with_ext("topic", "pub-ok")
            .with_ext("queueId", "0")
            .with_ext("queueOffset", "0")
            .with_ext("maxMsgNums", "4"),
    );
    assert_eq!(
        rpc(&mut conn, &pull_denied).await.code,
        response_code::NO_PERMISSION
    );

    // app-user (non-admin) cannot call UPDATE_AND_CREATE_ACCESS_CONFIG -> REJECTED!
    let non_admin_acl = sign_as(
        "app-user",
        "app-secret",
        RemotingCommand::new_request(
            request_code::UPDATE_AND_CREATE_ACCESS_CONFIG,
            6,
            SerializeType::Json,
        )
        .with_ext("accessKey", "evil")
        .with_ext("secretKey", "evil"),
    );
    assert_eq!(
        rpc(&mut conn, &non_admin_acl).await.code,
        response_code::NO_PERMISSION
    );

    // Admin deletes app-user via DELETE_ACCESS_CONFIG (51) -> subsequent request fails!
    let del_acl = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(request_code::DELETE_ACCESS_CONFIG, 7, SerializeType::Json)
            .with_ext("accessKey", "app-user"),
    );
    assert_eq!(rpc(&mut conn, &del_acl).await.code, response_code::SUCCESS);
    assert_eq!(
        rpc(&mut conn, &send_ok).await.code,
        response_code::NO_PERMISSION
    );

    // 2. Broker config UPDATE_BROKER_CONFIG (25) & GET_BROKER_CONFIG (26)
    let upd_cfg = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(request_code::UPDATE_BROKER_CONFIG, 10, SerializeType::Json)
            .with_body(Bytes::from_static(
                b"fileReservedTime=96\ncustomAdminFlag=enabled\n",
            )),
    );
    assert_eq!(rpc(&mut conn, &upd_cfg).await.code, response_code::SUCCESS);

    let get_cfg = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(request_code::GET_BROKER_CONFIG, 11, SerializeType::Json),
    );
    let get_cfg_resp = rpc(&mut conn, &get_cfg).await;
    assert_eq!(get_cfg_resp.code, response_code::SUCCESS);
    let cfg_text = std::str::from_utf8(&get_cfg_resp.body).unwrap();
    assert!(cfg_text.contains("fileReservedTime=96"));
    assert!(cfg_text.contains("customAdminFlag=enabled"));

    // 3. Consumer heartbeat + offset + CLONE_GROUP_OFFSET (314) + GET_ALL_CONSUMER_OFFSET (43) + GET_ALL_DELAY_OFFSET (45)
    let hb = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(request_code::HEART_BEAT, 12, SerializeType::Json).with_body(
            serde_json::to_vec(&serde_json::json!({
                "clientID": "admin-consumer-1",
                "producerDataSet": [],
                "consumerDataSet": [{
                    "groupName": "cg-src",
                    "consumeType": "CONSUME_PASSIVELY",
                    "messageModel": "CLUSTERING",
                    "consumeFromWhere": "CONSUME_FROM_FIRST_OFFSET",
                    "subscriptionDataSet": [{"topic": "pub-ok", "subString": "*"}]
                }]
            }))
            .unwrap(),
        ),
    );
    assert_eq!(rpc(&mut conn, &hb).await.code, response_code::SUCCESS);

    let upd_off = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::UPDATE_CONSUMER_OFFSET,
            13,
            SerializeType::Json,
        )
        .with_ext("consumerGroup", "cg-src")
        .with_ext("topic", "pub-ok")
        .with_ext("queueId", "0")
        .with_ext("commitOffset", "1"),
    );
    assert_eq!(rpc(&mut conn, &upd_off).await.code, response_code::SUCCESS);

    let clone_off = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(request_code::CLONE_GROUP_OFFSET, 14, SerializeType::Json)
            .with_ext("srcGroup", "cg-src")
            .with_ext("destGroup", "cg-cloned")
            .with_ext("topic", "pub-ok")
            .with_ext("offline", "true"),
    );
    assert_eq!(rpc(&mut conn, &clone_off).await.code, response_code::SUCCESS);

    let all_off = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::GET_ALL_CONSUMER_OFFSET,
            15,
            SerializeType::Json,
        ),
    );
    let all_off_resp = rpc(&mut conn, &all_off).await;
    assert_eq!(all_off_resp.code, response_code::SUCCESS);
    let all_off_json: serde_json::Value = serde_json::from_slice(&all_off_resp.body).unwrap();
    assert_eq!(all_off_json["offsetTable"]["pub-ok@cg-src"]["0"], 1);
    assert_eq!(all_off_json["offsetTable"]["pub-ok@cg-cloned"]["0"], 1);

    let delay_off = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(request_code::GET_ALL_DELAY_OFFSET, 16, SerializeType::Json),
    );
    let delay_off_resp = rpc(&mut conn, &delay_off).await;
    assert_eq!(delay_off_resp.code, response_code::SUCCESS);
    let delay_json: serde_json::Value = serde_json::from_slice(&delay_off_resp.body).unwrap();
    assert!(delay_json["offsetTable"]["1"].is_number());

    // 4. QUERY_TOPIC_CONSUME_BY_WHO (300) + QUERY_CONSUME_TIME_SPAN (303) + GET_CONSUMER_RUNNING_INFO (307)
    let who = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::QUERY_TOPIC_CONSUME_BY_WHO,
            17,
            SerializeType::Json,
        )
        .with_ext("topic", "pub-ok"),
    );
    let who_resp = rpc(&mut conn, &who).await;
    assert_eq!(who_resp.code, response_code::SUCCESS);
    let who_json: serde_json::Value = serde_json::from_slice(&who_resp.body).unwrap();
    let groups: Vec<&str> = who_json["groupList"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(groups.contains(&"cg-src"));
    assert!(groups.contains(&"cg-cloned"));

    let span = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::QUERY_CONSUME_TIME_SPAN,
            18,
            SerializeType::Json,
        )
        .with_ext("topic", "pub-ok")
        .with_ext("group", "cg-src"),
    );
    let span_resp = rpc(&mut conn, &span).await;
    assert_eq!(span_resp.code, response_code::SUCCESS);
    let span_json: serde_json::Value = serde_json::from_slice(&span_resp.body).unwrap();
    let spans = span_json["consumeTimeSpanSet"].as_array().unwrap();
    assert!(!spans.is_empty());
    assert!(spans[0]["minTimeStamp"].as_i64().unwrap() > 0);
    assert_eq!(spans[0]["delayTime"].as_i64().unwrap(), 0);

    let running = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::GET_CONSUMER_RUNNING_INFO,
            19,
            SerializeType::Json,
        )
        .with_ext("consumerGroup", "cg-src")
        .with_ext("clientId", "admin-consumer-1"),
    );
    let running_resp = rpc(&mut conn, &running).await;
    assert_eq!(running_resp.code, response_code::SUCCESS);
    let running_json: serde_json::Value = serde_json::from_slice(&running_resp.body).unwrap();
    assert_eq!(running_json["properties"]["consumerGroup"], "cg-src");

    // 5. CONSUME_MESSAGE_DIRECTLY (309), GET_TOPIC_LIST_FROM_BROKER (315),
    //    GET_SYSTEM_TOPIC_LIST_FROM_BROKER (305), GET_SYSTEM_TOPIC_LIST_FROM_NS (304)
    let direct = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::CONSUME_MESSAGE_DIRECTLY,
            20,
            SerializeType::Json,
        )
        .with_ext("consumerGroup", "cg-src")
        .with_ext("topic", "pub-ok")
        .with_ext("msgId", &msg_id),
    );
    let direct_resp = rpc(&mut conn, &direct).await;
    assert_eq!(direct_resp.code, response_code::REQUEST_CODE_NOT_SUPPORTED);

    let broker_topics = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::GET_TOPIC_LIST_FROM_BROKER,
            21,
            SerializeType::Json,
        ),
    );
    let bt_resp = rpc(&mut conn, &broker_topics).await;
    assert_eq!(bt_resp.code, response_code::SUCCESS);
    let bt_list: TopicList = serde_json::from_slice(&bt_resp.body).unwrap();
    assert!(bt_list.topic_list.contains(&"pub-ok".to_string()));

    let sys_br = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::GET_SYSTEM_TOPIC_LIST_FROM_BROKER,
            22,
            SerializeType::Json,
        ),
    );
    let sys_br_resp = rpc(&mut conn, &sys_br).await;
    assert_eq!(sys_br_resp.code, response_code::SUCCESS);
    let sys_br_list: TopicList = serde_json::from_slice(&sys_br_resp.body).unwrap();
    assert!(
        sys_br_list
            .topic_list
            .contains(&AUTO_CREATE_TOPIC_KEY_TOPIC.to_string())
    );

    let sys_ns = sign_as(
        "root-admin",
        "root-secret",
        RemotingCommand::new_request(
            request_code::GET_SYSTEM_TOPIC_LIST_FROM_NS,
            23,
            SerializeType::Json,
        ),
    );
    let sys_ns_resp = rpc(&mut ns_conn, &sys_ns).await;
    assert_eq!(sys_ns_resp.code, response_code::SUCCESS);
    let sys_ns_list: TopicList = serde_json::from_slice(&sys_ns_resp.body).unwrap();
    assert!(
        sys_ns_list
            .topic_list
            .contains(&AUTO_CREATE_TOPIC_KEY_TOPIC.to_string())
    );

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_tls_namesrv_and_broker_remoting_roundtrip() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("rocket-cert.pem");
    let key_path = dir.path().join("rocket-key.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path,
        client_ca_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();
    let connector = build_tls_connector(&TlsClientOptions {
        ca_cert_path: Some(cert_path),
        client_cert_path: None,
        client_key_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();

    let ns_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns_addr = ns_listener.local_addr().unwrap();
    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv_tls(
        ns_listener,
        acceptor.clone(),
        Arc::clone(&broker),
        shutdown_rx.clone(),
    ));
    let br_task = tokio::spawn(start_broker_remoting_tls(
        br_listener,
        acceptor,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // 1. TLS NameServer round-trip.
    let ns_tcp = TcpStream::connect(ns_addr).await.unwrap();
    let mut ns_tls = connector
        .connect(server_name_from_host("localhost").unwrap(), ns_tcp)
        .await
        .unwrap();
    let route_req = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        1,
        SerializeType::RocketMq,
    )
    .with_ext("topic", AUTO_CREATE_TOPIC_KEY_TOPIC);
    let route_resp = rpc(&mut ns_tls, &route_req).await;
    assert_eq!(route_resp.code, response_code::SUCCESS);

    let sys_req = RemotingCommand::new_request(
        request_code::GET_SYSTEM_TOPIC_LIST_FROM_NS,
        2,
        SerializeType::Json,
    );
    let sys_resp = rpc(&mut ns_tls, &sys_req).await;
    assert_eq!(sys_resp.code, response_code::SUCCESS);

    // 2. TLS Broker Remoting SEND_MESSAGE_V2 + PULL_MESSAGE round-trip.
    let br_tcp = TcpStream::connect(br_addr).await.unwrap();
    let mut br_tls = connector
        .connect(server_name_from_host("localhost").unwrap(), br_tcp)
        .await
        .unwrap();

    let send_tls = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        10,
        SerializeType::RocketMq,
    )
    .with_ext("a", "pg-tls")
    .with_ext("b", "tls-topic")
    .with_ext("e", "0")
    .with_body(Bytes::from_static(b"encrypted-remoting-payload"));
    assert_eq!(
        rpc(&mut br_tls, &send_tls).await.code,
        response_code::SUCCESS
    );

    let pull_tls = RemotingCommand::new_request(
        request_code::PULL_MESSAGE,
        11,
        SerializeType::RocketMq,
    )
    .with_ext("consumerGroup", "cg-tls")
    .with_ext("topic", "tls-topic")
    .with_ext("queueId", "0")
    .with_ext("queueOffset", "0")
    .with_ext("maxMsgNums", "4")
    .with_ext("subscription", "*");
    let pull_resp = rpc(&mut br_tls, &pull_tls).await;
    assert_eq!(pull_resp.code, response_code::SUCCESS);
    let msgs = MessageExt::decode_many(&pull_resp.body).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].body, Bytes::from_static(b"encrypted-remoting-payload"));

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn oneway_end_transaction_survives_immediate_disconnect() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let broker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker_addr = broker_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        broker_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // Send prepared half message, then issue oneway END_TRANSACTION(COMMIT) and close the socket
    // immediately (mirroring Apache RocketMQ TransactionMQProducer.sendMessageInTransaction + shutdown).
    let mut prod = TcpStream::connect(broker_addr).await.unwrap();
    let send_half = RemotingCommand::new_request(
        request_code::SEND_MESSAGE_V2,
        1,
        SerializeType::RocketMq,
    )
    .with_ext("a", "pg-oneway-close")
    .with_ext("b", "TxOnewayCloseTopic")
    .with_ext("c", AUTO_CREATE_TOPIC_KEY_TOPIC)
    .with_ext("d", "1")
    .with_ext("e", "0")
    .with_ext("f", SYS_FLAG_TRANSACTION_PREPARED_TYPE.to_string())
    .with_ext("g", now_millis().to_string())
    .with_ext("h", "0")
    .with_body(Bytes::from_static(b"committed-before-close"));
    let send_resp = rpc(&mut prod, &send_half).await;
    assert_eq!(send_resp.code, response_code::SUCCESS);
    let tx_id = send_resp
        .ext_fields
        .get("transactionId")
        .expect("half send response must contain transactionId")
        .clone();
    let msg_id = send_resp
        .ext_fields
        .get("msgId")
        .expect("half send response must contain msgId")
        .clone();

    let end_tx = RemotingCommand::new_oneway_request(
        request_code::END_TRANSACTION,
        2,
        SerializeType::RocketMq,
    )
    .with_ext("producerGroup", "pg-oneway-close")
    .with_ext("commitOrRollback", SYS_FLAG_TRANSACTION_COMMIT_TYPE.to_string())
    .with_ext("transactionId", tx_id)
    .with_ext("msgId", msg_id);
    write_command(&mut prod, &end_tx).await.unwrap();
    drop(prod); // Immediate TCP FIN while broker is still fsyncing END_TRANSACTION.

    // A separate consumer connection must still observe the durably committed message.
    let mut cons = TcpStream::connect(broker_addr).await.unwrap();
    let pull = RemotingCommand::new_request(request_code::PULL_MESSAGE, 3, SerializeType::RocketMq)
        .with_ext("consumerGroup", "cg-oneway-close")
        .with_ext("topic", "TxOnewayCloseTopic")
        .with_ext("queueId", "0")
        .with_ext("queueOffset", "0")
        .with_ext("maxMsgNums", "4")
        .with_ext("sysFlag", PULL_SYS_FLAG_SUSPEND.to_string())
        .with_ext("suspendTimeoutMillis", "3000")
        .with_ext("subscription", "*");
    let pull_resp = rpc(&mut cons, &pull).await;
    assert_eq!(pull_resp.code, response_code::SUCCESS);
    let msgs = MessageExt::decode_many(&pull_resp.body).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].body, Bytes::from_static(b"committed-before-close"));

    let _ = shutdown_tx.send(true);
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn acl_blocks_non_admin_broker_and_namesrv_mutations_and_cross_topic_reads() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let mut topic_perms = BTreeMap::new();
    topic_perms.insert("allowed-topic".into(), "PUB|SUB".into());
    topic_perms.insert("secret-topic".into(), "DENY".into());
    let mut group_perms = BTreeMap::new();
    group_perms.insert("allowed-grp".into(), "SUB".into());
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
            access_key: "low-ak".into(),
            secret_key: "low-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms,
            group_perms,
        },
    ];

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    let ns_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns_addr = ns_listener.local_addr().unwrap();
    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv(
        ns_listener,
        Arc::clone(&broker),
        shutdown_rx.clone(),
    ));
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let sign_as = |ak: &str, sk: &str, mut cmd: RemotingCommand| -> RemotingCommand {
        cmd.ext_fields.insert(ACL_ACCESS_KEY.into(), ak.into());
        let sig = compute_signature(sk, &cmd.ext_fields, &cmd.body);
        cmd.ext_fields.insert(ACL_SIGNATURE.into(), sig);
        cmd
    };

    let mut br = TcpStream::connect(br_addr).await.unwrap();
    let mut ns = TcpStream::connect(ns_addr).await.unwrap();

    // Seed a secret message as admin.
    let send_secret = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 1, SerializeType::Json)
            .with_ext("a", "pg-admin")
            .with_ext("b", "secret-topic")
            .with_ext("c", AUTO_CREATE_TOPIC_KEY_TOPIC)
            .with_ext("d", "4")
            .with_ext("e", "0")
            .with_ext("f", "0")
            .with_ext("g", now_millis().to_string())
            .with_ext("h", "0")
            .with_ext("i", "KEYS\x01secret-key\x02")
            .with_body(Bytes::from_static(b"top-secret")),
    );
    let send_resp = rpc(&mut br, &send_secret).await;
    assert_eq!(send_resp.code, response_code::SUCCESS);
    let secret_msg_id = send_resp.ext_fields.get("msgId").unwrap().clone();
    let secret_phy_offset = broker
        .view_message_by_id(Some("secret-topic"), &secret_msg_id)
        .unwrap()
        .physical_offset;

    // 1) Low-priv user MUST be blocked from admin RPCs on Broker.
    for (op, cmd) in [
        (
            2,
            RemotingCommand::new_request(
                request_code::DELETE_TOPIC_IN_BROKER,
                2,
                SerializeType::Json,
            )
            .with_ext("topic", "secret-topic"),
        ),
        (
            3,
            RemotingCommand::new_request(
                request_code::GET_BROKER_CLUSTER_ACL_INFO,
                3,
                SerializeType::Json,
            ),
        ),
        (
            4,
            RemotingCommand::new_request(
                request_code::GET_BROKER_CONFIG,
                4,
                SerializeType::Json,
            ),
        ),
        (
            5,
            RemotingCommand::new_request(
                request_code::UPDATE_AND_CREATE_TOPIC,
                5,
                SerializeType::Json,
            )
            .with_ext("topic", "rogue-topic"),
        ),
    ] {
        let resp = rpc(&mut br, &sign_as("low-ak", "low-sk", cmd)).await;
        assert_eq!(
            resp.code,
            response_code::NO_PERMISSION,
            "low-priv user must be denied admin broker RPC op={op}"
        );
    }

    // 2) Low-priv user MUST be blocked from reading secret-topic via VIEW_MESSAGE_BY_ID, QUERY_MESSAGE, or CONSUMER_SEND_MSG_BACK.
    let view_cmd = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(request_code::VIEW_MESSAGE_BY_ID, 6, SerializeType::Json)
            .with_ext("offset", secret_phy_offset.to_string()),
    );
    assert_eq!(
        rpc(&mut br, &view_cmd).await.code,
        response_code::NO_PERMISSION
    );

    let query_cmd = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(request_code::QUERY_MESSAGE, 7, SerializeType::Json)
            .with_ext("topic", "secret-topic")
            .with_ext("key", "secret-key"),
    );
    assert_eq!(
        rpc(&mut br, &query_cmd).await.code,
        response_code::NO_PERMISSION
    );

    let send_back_cmd = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(
            request_code::CONSUMER_SEND_MSG_BACK,
            8,
            SerializeType::Json,
        )
        .with_ext("group", "allowed-grp")
        .with_ext("originTopic", "allowed-topic")
        .with_ext("offset", secret_phy_offset.to_string()),
    );
    assert_eq!(
        rpc(&mut br, &send_back_cmd).await.code,
        response_code::NO_PERMISSION
    );

    // 3) NameServer must enforce ACL: unsigned and non-admin mutating requests must fail.
    let unsigned_wipe = RemotingCommand::new_request(
        request_code::WIPE_WRITE_PERM_OF_BROKER,
        9,
        SerializeType::Json,
    )
    .with_ext("brokerName", broker.broker_name());
    assert_eq!(
        rpc(&mut ns, &unsigned_wipe).await.code,
        response_code::NO_PERMISSION
    );

    let non_admin_del = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(
            request_code::DELETE_TOPIC_IN_NAMESRV,
            10,
            SerializeType::Json,
        )
        .with_ext("topic", "secret-topic"),
    );
    assert_eq!(
        rpc(&mut ns, &non_admin_del).await.code,
        response_code::NO_PERMISSION
    );

    // 4) Remoting END_TRANSACTION enforces PUB ACL on resolved half-tx topic and rejects missing half-tx up front.
    let send_half = sign_as(
        "admin-ak",
        "admin-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 11, SerializeType::Json)
            .with_ext("a", "pg-admin")
            .with_ext("b", "secret-topic")
            .with_ext("c", AUTO_CREATE_TOPIC_KEY_TOPIC)
            .with_ext("d", "4")
            .with_ext("e", "0")
            .with_ext(
                "f",
                rustmq_core_rocket::constants::SYS_FLAG_TRANSACTION_PREPARED_TYPE.to_string(),
            )
            .with_ext("g", now_millis().to_string())
            .with_ext("h", "0")
            .with_ext("i", "TRAN_MSG\x01true\x02")
            .with_body(Bytes::from_static(b"secret-half")),
    );
    let half_resp = rpc(&mut br, &send_half).await;
    assert_eq!(half_resp.code, response_code::SUCCESS);
    let half_qoff = half_resp.ext_fields.get("queueOffset").unwrap().clone();
    let half_tx_id = half_resp.ext_fields.get("transactionId").cloned().unwrap_or_default();

    let low_commit = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(request_code::END_TRANSACTION, 12, SerializeType::Json)
            .with_ext("producerGroup", "pg-admin")
            .with_ext("tranStateTableOffset", half_qoff.clone())
            .with_ext("commitLogOffset", "-1")
            .with_ext(
                "commitOrRollback",
                rustmq_core_rocket::constants::SYS_FLAG_TRANSACTION_COMMIT_TYPE.to_string(),
            )
            .with_ext("transactionId", half_tx_id.clone()),
    );
    assert_eq!(
        rpc(&mut br, &low_commit).await.code,
        response_code::NO_PERMISSION,
        "non-PUB user must be denied Remoting END_TRANSACTION on secret-topic"
    );

    // Non-existent predicted offset must fail immediately with QUERY_NOT_FOUND when ACL is enabled.
    let missing_commit = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(request_code::END_TRANSACTION, 13, SerializeType::Json)
            .with_ext("producerGroup", "pg-admin")
            .with_ext("tranStateTableOffset", "999999")
            .with_ext("commitLogOffset", "-1")
            .with_ext(
                "commitOrRollback",
                rustmq_core_rocket::constants::SYS_FLAG_TRANSACTION_COMMIT_TYPE.to_string(),
            ),
    );
    assert_eq!(
        rpc(&mut br, &missing_commit).await.code,
        response_code::QUERY_NOT_FOUND
    );

    // 5) Low-privilege user must NOT hijack Heartbeat producer/consumer groups, lock queues,
    //    bypass LMQ ACL via INNER_MULTI_DISPATCH, or mutate groups via NameServer %RETRY% route query.
    let evil_hb = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 14, SerializeType::Json).with_body(
            Bytes::from_static(
                br#"{"clientID":"victim-client","producerDataSet":[{"groupName":"pg-admin"}],"consumerDataSet":[{"groupName":"cg-admin","subscriptionDataSet":[]}]}"#,
            ),
        ),
    );
    assert_eq!(
        rpc(&mut br, &evil_hb).await.code,
        response_code::NO_PERMISSION,
        "HEART_BEAT with unauthorized producer/consumer groups must be denied"
    );

    let evil_lock = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(request_code::LOCK_BATCH_MQ, 15, SerializeType::Json)
            .with_body(Bytes::from_static(
                br#"{"consumerGroup":"cg-admin","clientId":"attacker","mqSet":[{"topic":"secret-topic","brokerName":"broker-a","queueId":0}]}"#,
            )),
    );
    assert_eq!(
        rpc(&mut br, &evil_lock).await.code,
        response_code::NO_PERMISSION,
        "LOCK_BATCH_MQ without SUB permission must be denied"
    );

    let evil_ns_retry = sign_as(
        "low-ak",
        "low-sk",
        RemotingCommand::new_request(
            request_code::GET_ROUTEINFO_BY_TOPIC,
            16,
            SerializeType::Json,
        )
        .with_ext("topic", "%RETRY%forged-group"),
    );
    assert_eq!(
        rpc(&mut ns, &evil_ns_retry).await.code,
        response_code::NO_PERMISSION,
        "DENY-all user must not auto-create %RETRY% subscription groups via NameServer"
    );
    assert!(
        broker.get_subscription_group("forged-group").is_none(),
        "forged-group must not be persisted by unauthorized route query"
    );

    // 6) LMQ INNER_MULTI_DISPATCH must enforce PUB ACL on every %LMQ% target.
    broker
        .upsert_acl_account(rustmq_core_rocket::AclCredential {
            access_key: "pub-only-ak".into(),
            secret_key: "pub-only-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: std::collections::BTreeMap::from([("public-topic".into(), "PUB".into())]),
            group_perms: std::collections::BTreeMap::new(),
        })
        .unwrap();
    let evil_lmq = sign_as(
        "pub-only-ak",
        "pub-only-sk",
        RemotingCommand::new_request(request_code::SEND_MESSAGE_V2, 17, SerializeType::Json)
            .with_ext("a", "pg-pub")
            .with_ext("b", "public-topic")
            .with_ext("c", AUTO_CREATE_TOPIC_KEY_TOPIC)
            .with_ext("d", "4")
            .with_ext("e", "0")
            .with_ext("f", "0")
            .with_ext("g", now_millis().to_string())
            .with_ext("h", "0")
            .with_ext("i", "INNER_MULTI_DISPATCH\x01%LMQ%victim-queue\x02")
            .with_body(Bytes::from_static(b"lmq-inject")),
    );
    assert_eq!(
        rpc(&mut br, &evil_lmq).await.code,
        response_code::NO_PERMISSION,
        "INNER_MULTI_DISPATCH to unauthorized %LMQ% target must be denied"
    );

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn namesrv_hides_tbw102_when_auto_create_topic_disabled() {
    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.auto_create_topic = false;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let ns_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns_addr = ns_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv(ns_listener, Arc::clone(&broker), shutdown_rx));

    let mut ns = TcpStream::connect(ns_addr).await.unwrap();
    let route_cmd = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        1,
        SerializeType::Json,
    )
    .with_ext("topic", AUTO_CREATE_TOPIC_KEY_TOPIC);
    let resp = rpc(&mut ns, &route_cmd).await;
    assert_eq!(
        resp.code,
        response_code::TOPIC_NOT_EXIST,
        "NameServer must not expose TBW102 route when auto_create_topic=false"
    );

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn query_consume_time_span_enforces_group_acl_permission() {
    use rustmq_core_rocket::TopicConfig;

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker
        .upsert_acl_account(AclCredential {
            access_key: "topic-sub-only".into(),
            secret_key: "topic-sub-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms: std::collections::BTreeMap::from([(
                "shared.events".into(),
                "SUB".into(),
            )]),
            group_perms: std::collections::BTreeMap::new(),
        })
        .unwrap();
    broker
        .upsert_topic(TopicConfig::new("shared.events", 1, 1))
        .unwrap();

    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let mut br = TcpStream::connect(br_addr).await.unwrap();
    let mut cmd = RemotingCommand::new_request(
        request_code::QUERY_CONSUME_TIME_SPAN,
        1,
        SerializeType::Json,
    )
    .with_ext("topic", "shared.events")
    .with_ext("group", "billing-group");
    cmd.ext_fields
        .insert(ACL_ACCESS_KEY.into(), "topic-sub-only".into());
    let sig = compute_signature("topic-sub-sk", &cmd.ext_fields, &cmd.body);
    cmd.ext_fields.insert(ACL_SIGNATURE.into(), sig);
    let resp = rpc(&mut br, &cmd).await;
    assert_eq!(
        resp.code,
        response_code::NO_PERMISSION,
        "QUERY_CONSUME_TIME_SPAN must require SUB permission on group, not only topic"
    );

    let _ = shutdown_tx.send(true);
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn heartbeat_empty_group_name_does_not_claim_acl_client_push_route() {
    use rustmq_core_rocket::constants::{
        MESSAGE_TYPE_REPLY, PROPERTY_CORRELATION_ID, PROPERTY_MESSAGE_REPLY_TO_CLIENT,
        PROPERTY_MESSAGE_TYPE,
    };
    use rustmq_core_rocket::{PutMessageRequest, TopicConfig};

    let dir = tempdir().unwrap();
    let mut cfg = make_cfg(dir.path());
    cfg.rocketmq.acl_enabled = true;
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    broker
        .upsert_topic(TopicConfig::new("acl.push.topic", 1, 1))
        .unwrap();
    broker
        .upsert_acl_account(AclCredential {
            access_key: "victim-ak".into(),
            secret_key: "victim-sk".into(),
            admin: false,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: std::collections::BTreeMap::new(),
            group_perms: std::collections::BTreeMap::new(),
        })
        .unwrap();
    // Attacker has topic SUB permission but NO group permission at all: sending empty groupName
    // in HEART_BEAT must NOT let them register a push route for victim's client_id.
    broker
        .upsert_acl_account(AclCredential {
            access_key: "no-group-ak".into(),
            secret_key: "no-group-sk".into(),
            admin: false,
            default_topic_perm: "SUB".into(),
            default_group_perm: "DENY".into(),
            topic_perms: std::collections::BTreeMap::new(),
            group_perms: std::collections::BTreeMap::new(),
        })
        .unwrap();

    let br_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let br_addr = br_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let br_task = tokio::spawn(start_broker_remoting(
        br_listener,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    let sign = |ak: &str, sk: &str, mut cmd: RemotingCommand| -> RemotingCommand {
        cmd.ext_fields.insert(ACL_ACCESS_KEY.into(), ak.into());
        let sig = compute_signature(sk, &cmd.ext_fields, &cmd.body);
        cmd.ext_fields.insert(ACL_SIGNATURE.into(), sig);
        cmd
    };

    // 1. Authorized victim registers `shared-cid` with a real authorized group.
    let mut victim = TcpStream::connect(br_addr).await.unwrap();
    let victim_hb = sign(
        "victim-ak",
        "victim-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 1, SerializeType::Json).with_body(
            Bytes::from_static(
                br#"{"clientID":"shared-cid","producerDataSet":[{"groupName":"pg-victim"}],"consumerDataSet":[]}"#,
            ),
        ),
    );
    assert_eq!(rpc(&mut victim, &victim_hb).await.code, response_code::SUCCESS);

    // 2. Attacker sends HEART_BEAT with empty groupName: "" trying to hijack `shared-cid` push route.
    let mut attacker = TcpStream::connect(br_addr).await.unwrap();
    let attacker_hb = sign(
        "no-group-ak",
        "no-group-sk",
        RemotingCommand::new_request(request_code::HEART_BEAT, 2, SerializeType::Json).with_body(
            Bytes::from_static(
                br#"{"clientID":"shared-cid","producerDataSet":[{"groupName":""}],"consumerDataSet":[{"groupName":"","subscriptionDataSet":[]}]}"#,
            ),
        ),
    );
    assert_eq!(
        rpc(&mut attacker, &attacker_hb).await.code,
        response_code::SUCCESS
    );

    // 3. Publish a reply message targeting `shared-cid`: victim must receive PUSH_REPLY_MESSAGE_TO_CLIENT
    //    and attacker must NOT hijack it!
    let mut props = std::collections::BTreeMap::new();
    props.insert(PROPERTY_MESSAGE_TYPE.into(), MESSAGE_TYPE_REPLY.into());
    props.insert(PROPERTY_CORRELATION_ID.into(), "corr-empty-group".into());
    props.insert(PROPERTY_MESSAGE_REPLY_TO_CLIENT.into(), "shared-cid".into());
    broker
        .put_message(PutMessageRequest {
            producer_group: "pg-replier".into(),
            topic: "acl.push.topic".into(),
            default_topic: None,
            default_topic_queue_nums: None,
            queue_id: Some(0),
            sys_flag: 0,
            flag: 0,
            born_timestamp: now_millis() as i64,
            born_host: br_addr,
            reconsume_times: 0,
            body: Bytes::from_static(b"reply-secret"),
            properties: props,
        })
        .await
        .unwrap();

    let victim_push = tokio::time::timeout(Duration::from_secs(2), read_command(&mut victim))
        .await
        .expect("victim must receive reply push")
        .unwrap()
        .expect("victim stream stayed open");
    assert_eq!(victim_push.code, request_code::PUSH_REPLY_MESSAGE_TO_CLIENT);
    assert_eq!(victim_push.body.as_ref(), b"reply-secret");

    assert!(
        tokio::time::timeout(Duration::from_millis(120), read_command(&mut attacker))
            .await
            .is_err(),
        "empty-groupName HEART_BEAT must NOT hijack client push route"
    );

    let _ = shutdown_tx.send(true);
    let _ = br_task.await;
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
