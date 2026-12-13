use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rocketmq::conf::{ClientOption, ProducerOption, SimpleConsumerOption};
use rocketmq::model::common::{FilterExpression, FilterType};
use rocketmq::model::message::MessageBuilder;
use rocketmq::model::transaction::{Transaction, TransactionResolution};
use rocketmq::{Producer, SimpleConsumer};
use rustmq_compat_rust::{grpc_addr, unique_rmq_name};

fn client_option(long_poll_ms: u64) -> ClientOption {
    let mut opt = ClientOption::default();
    opt.set_access_url(grpc_addr());
    opt.set_enable_tls(false);
    opt.set_timeout(Duration::from_secs(5));
    opt.set_long_polling_timeout(Duration::from_millis(long_poll_ms));
    opt
}

async fn start_producer(topic: &str) -> Producer {
    let mut prod_opt = ProducerOption::default();
    prod_opt.set_topics(vec![topic]);
    let mut producer = Producer::new(prod_opt, client_option(2000)).expect("new Producer");
    producer.start().await.expect("start Producer");
    producer
}

async fn start_consumer(topic: &str, group: &str, long_poll_ms: u64) -> SimpleConsumer {
    let mut cons_opt = SimpleConsumerOption::default();
    cons_opt.set_topics(vec![topic]);
    cons_opt.set_consumer_group(group);
    let mut consumer =
        SimpleConsumer::new(cons_opt, client_option(long_poll_ms)).expect("new SimpleConsumer");
    consumer.start().await.expect("start SimpleConsumer");
    consumer
}

#[tokio::test]
async fn test_rmq5x_normal_send_receive_ack_metadata() {
    let topic = unique_rmq_name("Rmq5Normal");
    let group = unique_rmq_name("Grp5Normal");

    let producer = start_producer(&topic).await;
    let mut props = HashMap::new();
    props.insert("env", "compat-rust");
    props.insert("trace_id", "tr-9001");

    let msg = MessageBuilder::builder()
        .set_topic(&topic)
        .set_tag("TagNormal")
        .set_keys(vec!["key-alpha", "key-beta"])
        .set_properties(props)
        .set_body(b"hello-rocketmq-5x-normal".to_vec())
        .build()
        .expect("build normal message");

    let receipt = producer.send(msg).await.expect("send normal message");
    assert!(!receipt.message_id().is_empty(), "send receipt must have non-empty message_id");
    producer.shutdown().await.unwrap();

    let consumer = start_consumer(&topic, &group, 1000).await;
    let filter = FilterExpression::new(FilterType::Tag, "TagNormal");

    let mut received = None;
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline && received.is_none() {
        let batch = consumer.receive(&topic, &filter).await.expect("receive");
        if let Some(first) = batch.into_iter().next() {
            received = Some(first);
        }
    }

    let mv = received.expect("SimpleConsumer did not receive normal message");
    assert_eq!(mv.body(), b"hello-rocketmq-5x-normal");
    assert_eq!(mv.tag(), Some("TagNormal"));
    assert_eq!(mv.message_id(), receipt.message_id());
    assert!(
        mv.keys().contains(&"key-alpha".to_string()) && mv.keys().contains(&"key-beta".to_string()),
        "expected keys [key-alpha, key-beta], got {:?}",
        mv.keys()
    );
    assert_eq!(mv.properties().get("env").map(String::as_str), Some("compat-rust"));
    assert_eq!(mv.properties().get("trace_id").map(String::as_str), Some("tr-9001"));

    consumer.ack(&mv).await.expect("ack message");
    consumer.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_rmq5x_fifo_message_group_ordering() {
    let topic = unique_rmq_name("Rmq5Fifo");
    let group = unique_rmq_name("Grp5Fifo");
    let msg_group = "order-group-42";

    let producer = start_producer(&topic).await;
    for i in 0..6 {
        let msg = MessageBuilder::fifo_message_builder(
            &topic,
            format!("fifo-seq-{i}").into_bytes(),
            msg_group,
        )
        .set_tag("TagFifo")
        .build()
        .expect("build fifo message");
        let receipt = producer.send(msg).await.expect("send fifo message");
        assert!(!receipt.message_id().is_empty());
    }
    producer.shutdown().await.unwrap();

    let consumer = start_consumer(&topic, &group, 800).await;
    let filter = FilterExpression::new(FilterType::Tag, "TagFifo");

    let mut received = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && received.len() < 6 {
        let batch = consumer
            .receive_with(&topic, &filter, 16, Duration::from_secs(15))
            .await
            .expect("receive fifo");
        for m in batch {
            assert_eq!(m.message_group(), Some(msg_group));
            received.push(String::from_utf8(m.body().to_vec()).unwrap());
            consumer.ack(&m).await.expect("ack fifo message");
        }
    }
    consumer.shutdown().await.unwrap();

    assert_eq!(
        received,
        vec![
            "fifo-seq-0",
            "fifo-seq-1",
            "fifo-seq-2",
            "fifo-seq-3",
            "fifo-seq-4",
            "fifo-seq-5",
        ],
        "FIFO messages in the same MessageGroup MUST preserve strict ordering"
    );
}

#[tokio::test]
async fn test_rmq5x_delay_message() {
    let topic = unique_rmq_name("Rmq5Delay");
    let group = unique_rmq_name("Grp5Delay");

    let producer = start_producer(&topic).await;

    // rocketmq 5.0.0 Rust SDK encodes delivery_timestamp as whole Unix seconds (nanos = 0).
    // Align target_sec so actual delay is deterministically ~800ms..1600ms.
    let now_dur = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let subsec_ms = now_dur.subsec_millis();
    let target_sec = if subsec_ms > 300 {
        now_dur.as_secs() + 2
    } else {
        now_dur.as_secs() + 1
    };
    let expected_delay_ms = target_sec * 1000 - (now_dur.as_secs() * 1000 + u64::from(subsec_ms));

    let send_start = Instant::now();
    let msg = MessageBuilder::delay_message_builder(
        &topic,
        b"delayed-5x-payload".to_vec(),
        target_sec as i64,
    )
    .set_tag("TagDelay")
    .build()
    .expect("build delay message");

    let receipt = producer.send(msg).await.expect("send delay message");
    assert!(!receipt.message_id().is_empty());
    producer.shutdown().await.unwrap();

    let consumer = start_consumer(&topic, &group, 300).await;
    let filter = FilterExpression::new(FilterType::Tag, "TagDelay");

    let mut received = None;
    let mut arrived_after = Duration::ZERO;
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline && received.is_none() {
        let batch = consumer.receive(&topic, &filter).await.expect("receive delay");
        if let Some(m) = batch.into_iter().next() {
            arrived_after = send_start.elapsed();
            received = Some(m);
        } else {
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
    }

    let mv = received.expect("delay message was not delivered");
    assert_eq!(mv.body(), b"delayed-5x-payload");
    assert!(
        arrived_after >= Duration::from_millis(expected_delay_ms.saturating_sub(250)),
        "delay message arrived too early: elapsed={:?}, expected>={}ms",
        arrived_after,
        expected_delay_ms.saturating_sub(250)
    );
    consumer.ack(&mv).await.expect("ack delay message");
    consumer.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_rmq5x_transaction_rollback_and_commit() {
    let topic = unique_rmq_name("Rmq5Tx");
    let group = unique_rmq_name("Grp5Tx");

    let mut prod_opt = ProducerOption::default();
    prod_opt.set_topics(vec![&topic]);
    let mut tx_producer = Producer::new_transaction_producer(
        prod_opt,
        client_option(2000),
        Box::new(|_, _| TransactionResolution::COMMIT),
    )
    .expect("new transaction producer");
    tx_producer.start().await.expect("start transaction producer");

    // 1. Send half-message then rollback -> must NEVER become visible
    let rb_msg = MessageBuilder::transaction_message_builder(&topic, b"tx-rolled-back".to_vec())
        .set_tag("TagTx")
        .build()
        .unwrap();
    let rb_tx = tx_producer.send_transaction_message(rb_msg).await.expect("send half-msg for rollback");
    rb_tx.rollback().await.expect("rollback transaction");

    // 2. Send half-message then commit -> MUST become visible
    let cm_msg = MessageBuilder::transaction_message_builder(&topic, b"tx-committed".to_vec())
        .set_tag("TagTx")
        .build()
        .unwrap();
    let cm_tx = tx_producer.send_transaction_message(cm_msg).await.expect("send half-msg for commit");
    cm_tx.commit().await.expect("commit transaction");

    tx_producer.shutdown().await.unwrap();

    let consumer = start_consumer(&topic, &group, 400).await;
    let filter = FilterExpression::new(FilterType::Tag, "TagTx");

    let mut bodies = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline && bodies.is_empty() {
        let batch = consumer.receive(&topic, &filter).await.expect("receive tx");
        for m in batch {
            bodies.push(String::from_utf8(m.body().to_vec()).unwrap());
            consumer.ack(&m).await.expect("ack tx message");
        }
    }
    // Poll remaining queues briefly to confirm rolled-back message does NOT appear
    for _ in 0..4 {
        let extra = consumer.receive(&topic, &filter).await.expect("extra receive");
        for m in extra {
            bodies.push(String::from_utf8(m.body().to_vec()).unwrap());
            consumer.ack(&m).await.unwrap();
        }
    }
    consumer.shutdown().await.unwrap();

    assert_eq!(
        bodies,
        vec!["tx-committed"],
        "only committed 2PC transaction message must be delivered"
    );
}

#[tokio::test]
async fn test_rmq5x_batch_send_and_tag_filtering() {
    let topic = unique_rmq_name("Rmq5BatchTag");
    let group = unique_rmq_name("Grp5BatchTag");

    let producer = start_producer(&topic).await;

    // Batch send 4 messages with TagAlpha
    let alpha_msgs = (0..4)
        .map(|i| {
            MessageBuilder::builder()
                .set_topic(&topic)
                .set_tag("TagAlpha")
                .set_body(format!("alpha-{i}").into_bytes())
                .build()
                .unwrap()
        })
        .collect::<Vec<_>>();
    let receipts_alpha = producer.batch_send(alpha_msgs).await.expect("batch_send TagAlpha");
    assert_eq!(receipts_alpha.len(), 4);

    // Batch send 2 messages with TagBeta (must be filtered out by TagAlpha consumer)
    let beta_msgs = (0..2)
        .map(|i| {
            MessageBuilder::builder()
                .set_topic(&topic)
                .set_tag("TagBeta")
                .set_body(format!("beta-{i}").into_bytes())
                .build()
                .unwrap()
        })
        .collect::<Vec<_>>();
    let receipts_beta = producer.batch_send(beta_msgs).await.expect("batch_send TagBeta");
    assert_eq!(receipts_beta.len(), 2);

    producer.shutdown().await.unwrap();

    let consumer = start_consumer(&topic, &group, 400).await;
    let filter_alpha = FilterExpression::new(FilterType::Tag, "TagAlpha");

    let mut received = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline && received.len() < 4 {
        let batch = consumer.receive(&topic, &filter_alpha).await.expect("receive TagAlpha");
        for m in batch {
            assert_eq!(m.tag(), Some("TagAlpha"), "non-matching tag leaked through filter!");
            received.push(String::from_utf8(m.body().to_vec()).unwrap());
            consumer.ack(&m).await.expect("ack alpha message");
        }
    }

    // Drain any remaining queues briefly to guarantee zero TagBeta leaks
    for _ in 0..4 {
        let extra = consumer.receive(&topic, &filter_alpha).await.expect("extra poll");
        for m in extra {
            received.push(String::from_utf8(m.body().to_vec()).unwrap());
            consumer.ack(&m).await.unwrap();
        }
    }
    consumer.shutdown().await.unwrap();

    let expected: HashSet<String> = (0..4).map(|i| format!("alpha-{i}")).collect();
    let actual: HashSet<String> = received.iter().cloned().collect();
    assert_eq!(received.len(), 4, "expected exactly 4 TagAlpha messages, got {received:?}");
    assert_eq!(actual, expected);
}
