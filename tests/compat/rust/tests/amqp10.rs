use std::time::Duration;

use fe2o3_amqp::types::messaging::{
    ApplicationProperties, Data, Message, MessageId, Properties,
};
use fe2o3_amqp::types::primitives::{Binary, SimpleValue, Symbol};
use fe2o3_amqp::{Connection, Delivery, Receiver, Sender, Session};
use lapin::options::*;
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Connection as LapinConn, ConnectionProperties, ExchangeKind};
use rustmq_compat_rust::{amqp10_url, amqp_default_uri, unique_name};

#[tokio::test]
async fn test_amqp10_value_string_roundtrip() {
    let q = unique_name("rust.amqp10.val");
    let addr = format!("/queues/{q}");
    let url = amqp10_url("guest", "guest");

    let mut conn = Connection::open(unique_name("fe2o3-val"), url.as_str())
        .await
        .expect("open AMQP 1.0 connection");
    let mut session = Session::begin(&mut conn).await.expect("begin session");

    let mut sender = Sender::attach(&mut session, unique_name("tx"), addr.as_str())
        .await
        .expect("attach sender");
    let outcome = sender.send("hello-fe2o3-amqp-value").await.expect("send");
    outcome
        .accepted_or_else(|state| format!("expected Accepted outcome, got {state:?}"))
        .unwrap();
    sender.close().await.unwrap();

    let mut receiver = Receiver::attach(&mut session, unique_name("rx"), addr.as_str())
        .await
        .expect("attach receiver");
    let delivery: Delivery<String> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("timeout receiving AMQP 1.0 AmqpValue")
        .expect("recv error");
    assert_eq!(delivery.body(), "hello-fe2o3-amqp-value");
    receiver.accept(&delivery).await.expect("accept delivery");
    receiver.close().await.unwrap();

    session.end().await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn test_amqp10_data_binary_with_properties_and_app_properties() {
    let q = unique_name("rust.amqp10.data");
    let addr = format!("/queues/{q}");
    let url = amqp10_url("guest", "guest");

    let raw_bytes: Vec<u8> = vec![0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff, b'R', b'M', b'Q'];
    let props = Properties::builder()
        .message_id(MessageId::String("msg-10-id-1".into()))
        .correlation_id(MessageId::String("corr-10-42".into()))
        .subject("orders.created")
        .content_type(Symbol::from("application/octet-stream"))
        .reply_to("/queues/reply-box")
        .build();
    let app_props = ApplicationProperties::builder()
        .insert("tenant", "acme")
        .insert("priority_num", 7i32)
        .insert("vip", true)
        .build();

    let msg = Message::builder()
        .properties(props)
        .application_properties(app_props)
        .data(Binary::from(raw_bytes.clone()))
        .build();

    let mut conn = Connection::open(unique_name("fe2o3-data"), url.as_str())
        .await
        .expect("open AMQP 1.0 connection");
    let mut session = Session::begin(&mut conn).await.unwrap();

    let mut sender = Sender::attach(&mut session, unique_name("tx"), addr.as_str())
        .await
        .unwrap();
    let outcome = sender.send(msg).await.expect("send Data message");
    outcome
        .accepted_or_else(|state| format!("unexpected outcome: {state:?}"))
        .unwrap();
    sender.close().await.unwrap();

    let mut receiver = Receiver::attach(&mut session, unique_name("rx"), addr.as_str())
        .await
        .unwrap();
    let delivery: Delivery<Data> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("timeout receiving Data message")
        .expect("recv Data error");

    assert_eq!(delivery.body().0.as_ref(), raw_bytes.as_slice());

    let rx_props = delivery
        .message()
        .properties
        .as_ref()
        .expect("Properties section must be preserved");
    assert_eq!(
        rx_props.message_id,
        Some(MessageId::String("msg-10-id-1".into()))
    );
    assert_eq!(
        rx_props.correlation_id,
        Some(MessageId::String("corr-10-42".into()))
    );
    assert_eq!(
        rx_props.content_type.as_ref().map(|s| s.as_str()),
        Some("application/octet-stream")
    );
    assert_eq!(rx_props.reply_to.as_deref(), Some("/queues/reply-box"));

    let rx_app = delivery
        .message()
        .application_properties
        .as_ref()
        .expect("ApplicationProperties section must be preserved");
    assert_eq!(
        rx_app.get("tenant"),
        Some(&SimpleValue::String("acme".into()))
    );
    assert_eq!(rx_app.get("priority_num"), Some(&SimpleValue::Int(7)));
    assert_eq!(rx_app.get("vip"), Some(&SimpleValue::Bool(true)));

    // OASIS AMQP 1.0 §3.2.4: Properties.subject is immutable and must be preserved verbatim.
    assert_eq!(rx_props.subject.as_deref(), Some("orders.created"));

    receiver.accept(&delivery).await.unwrap();
    receiver.close().await.unwrap();
    session.end().await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn test_amqp10_exchange_target_routing() {
    let ex = unique_name("rust.amqp10.ex");
    let q = unique_name("rust.amqp10.ex.q");
    let rk = "events.shipped";

    // Declare exchange & binding via AMQP 0-9-1
    let lapin_conn = LapinConn::connect(&amqp_default_uri(), ConnectionProperties::default())
        .await
        .unwrap();
    let ch = lapin_conn.create_channel().await.unwrap();
    ch.exchange_declare(
        ex.as_str().into(),
        ExchangeKind::Topic,
        ExchangeDeclareOptions { durable: true, ..Default::default() },
        FieldTable::default(),
    )
    .await
    .unwrap();
    ch.queue_declare(
        q.as_str().into(),
        QueueDeclareOptions { durable: true, ..Default::default() },
        FieldTable::default(),
    )
    .await
    .unwrap();
    ch.queue_bind(
        q.as_str().into(),
        ex.as_str().into(),
        "events.*".into(),
        QueueBindOptions::default(),
        FieldTable::default(),
    )
    .await
    .unwrap();
    lapin_conn.close(200, "setup".into()).await.unwrap();

    // Send via AMQP 1.0 to /exchanges/<ex>/<rk> and receive from /queues/<q>
    let url = amqp10_url("guest", "guest");
    let mut conn = Connection::open(unique_name("fe2o3-ex"), url.as_str())
        .await
        .unwrap();
    let mut session = Session::begin(&mut conn).await.unwrap();

    let target = format!("/exchanges/{ex}/{rk}");
    let mut sender = Sender::attach(&mut session, unique_name("tx"), target.as_str())
        .await
        .expect("attach sender to /exchanges/<ex>/<rk>");
    let outcome = sender.send("routed-via-exchange-10").await.unwrap();
    outcome
        .accepted_or_else(|state| format!("unexpected outcome: {state:?}"))
        .unwrap();
    sender.close().await.unwrap();

    let source = format!("/queues/{q}");
    let mut receiver = Receiver::attach(&mut session, unique_name("rx"), source.as_str())
        .await
        .unwrap();
    let delivery: Delivery<String> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("timeout receiving from bound queue")
        .unwrap();
    assert_eq!(delivery.body(), "routed-via-exchange-10");
    receiver.accept(&delivery).await.unwrap();
    receiver.close().await.unwrap();

    session.end().await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn test_amqp10_settlement_accept_reject_dlx_and_release_redeliver() {
    let dlx = unique_name("rust.amqp10.dlx");
    let dlq = unique_name("rust.amqp10.dlq");
    let main_q = unique_name("rust.amqp10.settle.q");

    // Pre-declare queue with DLX via AMQP 0-9-1
    let lapin_conn = LapinConn::connect(&amqp_default_uri(), ConnectionProperties::default())
        .await
        .unwrap();
    let ch = lapin_conn.create_channel().await.unwrap();
    ch.exchange_declare(
        dlx.as_str().into(),
        ExchangeKind::Direct,
        ExchangeDeclareOptions::default(),
        FieldTable::default(),
    )
    .await
    .unwrap();
    ch.queue_declare(dlq.as_str().into(), QueueDeclareOptions::default(), FieldTable::default())
        .await
        .unwrap();
    ch.queue_bind(
        dlq.as_str().into(),
        dlx.as_str().into(),
        "rejected10".into(),
        QueueBindOptions::default(),
        FieldTable::default(),
    )
    .await
    .unwrap();

    let mut q_args = FieldTable::default();
    q_args.insert("x-dead-letter-exchange".into(), AMQPValue::LongString(dlx.as_str().into()));
    q_args.insert("x-dead-letter-routing-key".into(), AMQPValue::LongString("rejected10".into()));
    ch.queue_declare(main_q.as_str().into(), QueueDeclareOptions::default(), q_args)
        .await
        .unwrap();

    let url = amqp10_url("guest", "guest");
    let mut conn = Connection::open(unique_name("fe2o3-settle"), url.as_str())
        .await
        .unwrap();
    let mut session = Session::begin(&mut conn).await.unwrap();
    let q_addr = format!("/queues/{main_q}");

    let mut sender = Sender::attach(&mut session, unique_name("tx"), q_addr.as_str())
        .await
        .unwrap();
    for body in ["m-accept", "m-reject", "m-release"] {
        sender
            .send(body)
            .await
            .unwrap()
            .accepted_or_else(|s| format!("send failed: {s:?}"))
            .unwrap();
    }
    sender.close().await.unwrap();

    let mut receiver = Receiver::attach(&mut session, unique_name("rx1"), q_addr.as_str())
        .await
        .unwrap();

    // 1. Accept
    let d_acc: Delivery<String> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d_acc.body(), "m-accept");
    receiver.accept(&d_acc).await.unwrap();

    // 2. Reject -> dead-lettered to DLQ
    let d_rej: Delivery<String> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d_rej.body(), "m-reject");
    receiver.reject(&d_rej, None).await.unwrap();

    // 3. Release -> requeued & redelivered
    let d_rel: Delivery<String> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d_rel.body(), "m-release");
    receiver.release(&d_rel).await.unwrap();

    // Receive redelivered `m-release`
    let d_redeliv: Delivery<String> =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("released message was not redelivered")
            .unwrap();
    assert_eq!(d_redeliv.body(), "m-release");
    receiver.accept(&d_redeliv).await.unwrap();
    receiver.close().await.unwrap();

    // Verify rejected message landed in DLQ (via AMQP 1.0 receiver on /queues/<dlq>)
    let dlq_addr = format!("/queues/{dlq}");
    let mut dlq_rx = Receiver::attach(&mut session, unique_name("rx-dlq"), dlq_addr.as_str())
        .await
        .unwrap();
    let d_dead: Delivery<String> = tokio::time::timeout(Duration::from_secs(5), dlq_rx.recv())
        .await
        .expect("rejected AMQP 1.0 message did not arrive in DLQ")
        .unwrap();
    assert_eq!(d_dead.body(), "m-reject");
    dlq_rx.accept(&d_dead).await.unwrap();
    dlq_rx.close().await.unwrap();

    session.end().await.unwrap();
    conn.close().await.unwrap();
    lapin_conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_amqp10_large_multiframe_transfer() {
    let q = unique_name("rust.amqp10.large");
    let addr = format!("/queues/{q}");
    let url = amqp10_url("guest", "guest");

    // 192 KiB > 150 KiB -> forces multi-frame AMQP 1.0 Transfer (more=true)
    let large_payload: Vec<u8> = (0..(192 * 1024))
        .map(|i| ((i * 73 + 11) & 0xff) as u8)
        .collect();

    let mut conn = Connection::open(unique_name("fe2o3-large"), url.as_str())
        .await
        .unwrap();
    let mut session = Session::begin(&mut conn).await.unwrap();

    let mut sender = Sender::attach(&mut session, unique_name("tx"), addr.as_str())
        .await
        .unwrap();
    let msg = Message::builder()
        .data(Binary::from(large_payload.clone()))
        .build();
    let outcome = sender.send(msg).await.expect("send >150KiB Transfer");
    outcome
        .accepted_or_else(|state| format!("unexpected outcome: {state:?}"))
        .unwrap();
    sender.close().await.unwrap();

    let mut receiver = Receiver::attach(&mut session, unique_name("rx"), addr.as_str())
        .await
        .unwrap();
    let delivery: Delivery<Data> = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .expect("timeout receiving large multi-frame AMQP 1.0 message")
        .expect("recv large error");
    assert_eq!(delivery.body().0.len(), large_payload.len());
    assert_eq!(delivery.body().0.as_ref(), large_payload.as_slice());
    receiver.accept(&delivery).await.unwrap();
    receiver.close().await.unwrap();

    session.end().await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn test_amqp10_interop_with_amqp091_and_invalid_auth() {
    let q_10_to_091 = unique_name("rust.interop.10to091");
    let q_091_to_10 = unique_name("rust.interop.091to10");

    let lapin_conn = LapinConn::connect(&amqp_default_uri(), ConnectionProperties::default())
        .await
        .unwrap();
    let ch = lapin_conn.create_channel().await.unwrap();
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();
    ch.queue_declare(q_10_to_091.as_str().into(), QueueDeclareOptions::default(), FieldTable::default())
        .await
        .unwrap();
    ch.queue_declare(q_091_to_10.as_str().into(), QueueDeclareOptions::default(), FieldTable::default())
        .await
        .unwrap();

    let url = amqp10_url("guest", "guest");
    let mut conn = Connection::open(unique_name("fe2o3-interop"), url.as_str())
        .await
        .unwrap();
    let mut session = Session::begin(&mut conn).await.unwrap();

    // Direction A: AMQP 1.0 -> AMQP 0-9-1
    let mut sender = Sender::attach(
        &mut session,
        unique_name("tx"),
        format!("/queues/{q_10_to_091}"),
    )
    .await
    .unwrap();
    let msg_10 = Message::builder()
        .properties(
            Properties::builder()
                .correlation_id(MessageId::String("interop-corr-1".into()))
                .content_type(Symbol::from("text/plain"))
                .build(),
        )
        .data(Binary::from(b"from-amqp10-to-091".to_vec()))
        .build();
    sender
        .send(msg_10)
        .await
        .unwrap()
        .accepted_or_else(|s| format!("send failed: {s:?}"))
        .unwrap();
    sender.close().await.unwrap();

    let got_091 = ch
        .basic_get(q_10_to_091.as_str().into(), BasicGetOptions { no_ack: true })
        .await
        .unwrap()
        .expect("AMQP 0-9-1 did not receive AMQP 1.0 message");
    assert_eq!(got_091.data, b"from-amqp10-to-091");
    assert_eq!(
        got_091.properties.correlation_id().as_ref().map(|s| s.as_str()),
        Some("interop-corr-1")
    );
    assert_eq!(
        got_091.properties.content_type().as_ref().map(|s| s.as_str()),
        Some("text/plain")
    );

    // Direction B: AMQP 0-9-1 -> AMQP 1.0
    let mut hdrs = FieldTable::default();
    hdrs.insert("origin".into(), AMQPValue::LongString("lapin-091".into()));
    ch.basic_publish(
        "".into(),
        q_091_to_10.as_str().into(),
        BasicPublishOptions::default(),
        b"from-091-to-amqp10",
        BasicProperties::default()
            .with_content_type("application/json".into())
            .with_correlation_id("interop-corr-2".into())
            .with_headers(hdrs),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let mut receiver = Receiver::attach(
        &mut session,
        unique_name("rx"),
        format!("/queues/{q_091_to_10}"),
    )
    .await
    .unwrap();
    let got_10: Delivery<Data> = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("AMQP 1.0 did not receive AMQP 0-9-1 message")
        .unwrap();
    assert_eq!(got_10.body().0.as_ref(), b"from-091-to-amqp10");
    if let Some(props) = got_10.message().properties.as_ref() {
        assert_eq!(
            props.correlation_id,
            Some(MessageId::String("interop-corr-2".into()))
        );
    } else {
        panic!("expected Properties mapped from AMQP 0-9-1 BasicProperties");
    }
    receiver.accept(&got_10).await.unwrap();
    receiver.close().await.unwrap();

    session.end().await.unwrap();
    conn.close().await.unwrap();
    lapin_conn.close(200, "done".into()).await.unwrap();

    // Invalid SASL PLAIN credentials MUST be rejected
    let bad_url = amqp10_url("guest", "wrong-sasl-password");
    let bad_res = Connection::open(unique_name("fe2o3-badauth"), bad_url.as_str()).await;
    assert!(
        bad_res.is_err(),
        "AMQP 1.0 SASL PLAIN with wrong password must be rejected"
    );
}
