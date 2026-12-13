use std::time::{Duration, Instant};

use futures_util::StreamExt;
use lapin::options::*;
use lapin::types::{AMQPValue, FieldArray, FieldTable, LongString, ShortString};
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ErrorKind,
    ExchangeKind,
};
use rustmq_compat_rust::{amqp_default_uri, amqp_uri, unique_name};

async fn connect_default() -> (Connection, Channel) {
    let conn = Connection::connect(&amqp_default_uri(), ConnectionProperties::default())
        .await
        .expect("connect AMQP 0-9-1");
    let ch = conn.create_channel().await.expect("create channel");
    (conn, ch)
}

fn amqp_error_code(err: &lapin::Error) -> Option<u16> {
    match err.kind() {
        ErrorKind::ProtocolError(e) => Some(e.kind().get_id()),
        _ => None,
    }
}

fn extract_x_death_reason(props: &BasicProperties) -> Option<String> {
    let headers = props.headers().as_ref()?;
    let val = headers.inner().get(&ShortString::from("x-death"))?;
    let AMQPValue::FieldArray(arr) = val else {
        return None;
    };
    let AMQPValue::FieldTable(tbl) = arr.as_slice().first()? else {
        return None;
    };
    match tbl.inner().get(&ShortString::from("reason"))? {
        AMQPValue::LongString(s) => Some(String::from_utf8_lossy(s.as_bytes()).to_string()),
        AMQPValue::ShortString(s) => Some(s.as_str().to_string()),
        _ => None,
    }
}

#[tokio::test]
async fn test_exchange_routing_direct_fanout_topic_headers() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // 1. Direct exchange
    let ex_direct = unique_name("rust.direct");
    let q_direct_a = unique_name("rust.direct.qa");
    let q_direct_b = unique_name("rust.direct.qb");
    ch.exchange_declare(ex_direct.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_direct_a.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_direct_b.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q_direct_a.as_str().into(), ex_direct.as_str().into(), "alpha".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q_direct_b.as_str().into(), ex_direct.as_str().into(), "beta".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    ch.basic_publish(ex_direct.as_str().into(), "alpha".into(), BasicPublishOptions::default(), b"only-alpha", BasicProperties::default()).await.unwrap().await.unwrap();
    assert_eq!(ch.basic_get(q_direct_a.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"only-alpha");
    assert!(ch.basic_get(q_direct_b.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    // 2. Fanout exchange
    let ex_fanout = unique_name("rust.fanout");
    let q_fan_1 = unique_name("rust.fanout.q1");
    let q_fan_2 = unique_name("rust.fanout.q2");
    ch.exchange_declare(ex_fanout.as_str().into(), ExchangeKind::Fanout, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_fan_1.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_fan_2.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q_fan_1.as_str().into(), ex_fanout.as_str().into(), "".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q_fan_2.as_str().into(), ex_fanout.as_str().into(), "".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    ch.basic_publish(ex_fanout.as_str().into(), "ignored.rk".into(), BasicPublishOptions::default(), b"broadcast", BasicProperties::default()).await.unwrap().await.unwrap();
    assert_eq!(ch.basic_get(q_fan_1.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"broadcast");
    assert_eq!(ch.basic_get(q_fan_2.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"broadcast");

    // 3. Topic exchange (* and #)
    let ex_topic = unique_name("rust.topic");
    let q_star = unique_name("rust.topic.star");
    let q_hash = unique_name("rust.topic.hash");
    ch.exchange_declare(ex_topic.as_str().into(), ExchangeKind::Topic, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_star.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_hash.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q_star.as_str().into(), ex_topic.as_str().into(), "*.orange.*".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q_hash.as_str().into(), ex_topic.as_str().into(), "lazy.#".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    ch.basic_publish(ex_topic.as_str().into(), "quick.orange.rabbit".into(), BasicPublishOptions::default(), b"m1", BasicProperties::default()).await.unwrap().await.unwrap();
    ch.basic_publish(ex_topic.as_str().into(), "lazy.orange.elephant".into(), BasicPublishOptions::default(), b"m2", BasicProperties::default()).await.unwrap().await.unwrap();
    ch.basic_publish(ex_topic.as_str().into(), "lazy".into(), BasicPublishOptions::default(), b"m3", BasicProperties::default()).await.unwrap().await.unwrap();
    ch.basic_publish(ex_topic.as_str().into(), "quick.brown.fox".into(), BasicPublishOptions::default(), b"m4", BasicProperties::default()).await.unwrap().await.unwrap();

    assert_eq!(ch.basic_get(q_star.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"m1");
    assert_eq!(ch.basic_get(q_star.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"m2");
    assert!(ch.basic_get(q_star.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    assert_eq!(ch.basic_get(q_hash.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"m2");
    assert_eq!(ch.basic_get(q_hash.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"m3");
    assert!(ch.basic_get(q_hash.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    // 4. Headers exchange (x-match = all and any)
    let ex_hdr = unique_name("rust.headers");
    let q_all = unique_name("rust.headers.all");
    let q_any = unique_name("rust.headers.any");
    ch.exchange_declare(ex_hdr.as_str().into(), ExchangeKind::Headers, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_all.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q_any.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();

    let mut bind_all = FieldTable::default();
    bind_all.insert("x-match".into(), AMQPValue::LongString("all".into()));
    bind_all.insert("format".into(), AMQPValue::LongString("pdf".into()));
    bind_all.insert("region".into(), AMQPValue::LongString("us".into()));
    ch.queue_bind(q_all.as_str().into(), ex_hdr.as_str().into(), "".into(), QueueBindOptions::default(), bind_all).await.unwrap();

    let mut bind_any = FieldTable::default();
    bind_any.insert("x-match".into(), AMQPValue::LongString("any".into()));
    bind_any.insert("format".into(), AMQPValue::LongString("pdf".into()));
    bind_any.insert("region".into(), AMQPValue::LongString("eu".into()));
    ch.queue_bind(q_any.as_str().into(), ex_hdr.as_str().into(), "".into(), QueueBindOptions::default(), bind_any).await.unwrap();

    // Matches only `any` (region=eu, format=csv)
    let mut h1 = FieldTable::default();
    h1.insert("format".into(), AMQPValue::LongString("csv".into()));
    h1.insert("region".into(), AMQPValue::LongString("eu".into()));
    ch.basic_publish(ex_hdr.as_str().into(), "".into(), BasicPublishOptions::default(), b"hdr-any-only", BasicProperties::default().with_headers(h1)).await.unwrap().await.unwrap();

    // Matches both `all` and `any` (format=pdf, region=us)
    let mut h2 = FieldTable::default();
    h2.insert("format".into(), AMQPValue::LongString("pdf".into()));
    h2.insert("region".into(), AMQPValue::LongString("us".into()));
    ch.basic_publish(ex_hdr.as_str().into(), "".into(), BasicPublishOptions::default(), b"hdr-both", BasicProperties::default().with_headers(h2)).await.unwrap().await.unwrap();

    assert_eq!(ch.basic_get(q_all.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"hdr-both");
    assert!(ch.basic_get(q_all.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    assert_eq!(ch.basic_get(q_any.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"hdr-any-only");
    assert_eq!(ch.basic_get(q_any.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"hdr-both");
    assert!(ch.basic_get(q_any.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_publisher_confirms_and_mandatory_return() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let ex = unique_name("rust.confirm.ex");
    let q = unique_name("rust.confirm.q");
    ch.exchange_declare(ex.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(q.as_str().into(), ex.as_str().into(), "bound.key".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    // Routable mandatory publish -> Ack without return
    let confirm_ok = ch
        .basic_publish(
            ex.as_str().into(),
            "bound.key".into(),
            BasicPublishOptions { mandatory: true, ..Default::default() },
            b"routable-ok",
            BasicProperties::default().with_delivery_mode(2),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(confirm_ok.is_ack(), "expected Ack for routable publish");
    assert!(confirm_ok.take_message().is_none(), "routable publish must not return");

    // Unroutable mandatory publish -> basic.return (312 NO_ROUTE) + Ack
    let confirm_ret = ch
        .basic_publish(
            ex.as_str().into(),
            "no.such.route".into(),
            BasicPublishOptions { mandatory: true, ..Default::default() },
            b"unroutable-payload",
            BasicProperties::default(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(confirm_ret.is_ack(), "expected Ack alongside mandatory return");
    let returned = confirm_ret
        .take_message()
        .expect("mandatory unroutable message MUST be returned by broker");
    assert_eq!(returned.reply_code, 312, "expected 312 NO_ROUTE");
    assert_eq!(returned.exchange.as_str(), ex.as_str());
    assert_eq!(returned.routing_key.as_str(), "no.such.route");
    assert_eq!(returned.data, b"unroutable-payload");

    let got = ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap();
    assert_eq!(got.data, b"routable-ok");

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_e2e_binding_and_alternate_exchange() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let ae_ex = unique_name("rust.ae.ex");
    let ae_q = unique_name("rust.ae.q");
    let src_ex = unique_name("rust.e2e.src");
    let dst_ex = unique_name("rust.e2e.dst");
    let dst_q = unique_name("rust.e2e.q");

    ch.exchange_declare(ae_ex.as_str().into(), ExchangeKind::Fanout, ExchangeDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    ch.queue_declare(ae_q.as_str().into(), QueueDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    ch.queue_bind(ae_q.as_str().into(), ae_ex.as_str().into(), "".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    let mut src_args = FieldTable::default();
    src_args.insert("alternate-exchange".into(), AMQPValue::LongString(ae_ex.as_str().into()));
    ch.exchange_declare(src_ex.as_str().into(), ExchangeKind::Topic, ExchangeDeclareOptions { durable: true, ..Default::default() }, src_args).await.unwrap();
    ch.exchange_declare(dst_ex.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    ch.exchange_bind(dst_ex.as_str().into(), src_ex.as_str().into(), "order.*".into(), ExchangeBindOptions::default(), FieldTable::default()).await.unwrap();

    ch.queue_declare(dst_q.as_str().into(), QueueDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    ch.queue_bind(dst_q.as_str().into(), dst_ex.as_str().into(), "order.paid".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    ch.basic_publish(src_ex.as_str().into(), "order.paid".into(), BasicPublishOptions::default(), b"e2e-ok", BasicProperties::default()).await.unwrap().await.unwrap();
    ch.basic_publish(src_ex.as_str().into(), "unmatched.rk".into(), BasicPublishOptions::default(), b"ae-ok", BasicProperties::default()).await.unwrap().await.unwrap();

    let e2e = ch.basic_get(dst_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("expected E2E message");
    assert_eq!(e2e.data, b"e2e-ok");
    assert!(ch.basic_get(dst_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    let ae = ch.basic_get(ae_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("expected AE message");
    assert_eq!(ae.data, b"ae-ok");
    assert!(ch.basic_get(ae_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_plugin_exchanges_delayed_consistent_hash_random() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // 1. x-delayed-message
    let delayed_ex = unique_name("rust.delayed.ex");
    let delayed_q = unique_name("rust.delayed.q");
    let mut delayed_args = FieldTable::default();
    delayed_args.insert("x-delayed-type".into(), AMQPValue::LongString("direct".into()));
    ch.exchange_declare(
        delayed_ex.as_str().into(),
        ExchangeKind::Custom("x-delayed-message".into()),
        ExchangeDeclareOptions::default(),
        delayed_args,
    )
    .await
    .unwrap();
    ch.queue_declare(delayed_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(delayed_q.as_str().into(), delayed_ex.as_str().into(), "later".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    let mut consumer = ch
        .basic_consume(delayed_q.as_str().into(), unique_name("ctag").into(), BasicConsumeOptions { no_ack: true, ..Default::default() }, FieldTable::default())
        .await
        .unwrap();

    let mut hdrs = FieldTable::default();
    hdrs.insert("x-delay".into(), AMQPValue::LongInt(300));
    let start = Instant::now();
    ch.basic_publish(
        delayed_ex.as_str().into(),
        "later".into(),
        BasicPublishOptions::default(),
        b"delayed-hello",
        BasicProperties::default().with_headers(hdrs),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let delivery = tokio::time::timeout(Duration::from_secs(3), consumer.next())
        .await
        .expect("timed out waiting for x-delayed-message")
        .expect("stream ended")
        .expect("delivery error");
    let elapsed = start.elapsed();
    assert_eq!(delivery.data, b"delayed-hello");
    assert!(
        elapsed >= Duration::from_millis(220),
        "x-delayed-message arrived too early: {:?}",
        elapsed
    );

    // 2. x-consistent-hash
    let ch_ex = unique_name("rust.chash.ex");
    let ch_q1 = unique_name("rust.chash.q1");
    let ch_q2 = unique_name("rust.chash.q2");
    ch.exchange_declare(ch_ex.as_str().into(), ExchangeKind::Custom("x-consistent-hash".into()), ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(ch_q1.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(ch_q2.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(ch_q1.as_str().into(), ch_ex.as_str().into(), "10".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(ch_q2.as_str().into(), ch_ex.as_str().into(), "10".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    // Same routing key must always hash to the exact same queue
    for i in 0..5 {
        ch.basic_publish(ch_ex.as_str().into(), "sticky-user-42".into(), BasicPublishOptions::default(), format!("sticky-{i}").as_bytes(), BasicProperties::default()).await.unwrap().await.unwrap();
    }
    let mut c1 = 0usize;
    while ch.basic_get(ch_q1.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_some() {
        c1 += 1;
    }
    let mut c2 = 0usize;
    while ch.basic_get(ch_q2.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_some() {
        c2 += 1;
    }
    assert_eq!(c1 + c2, 5, "expected 5 total consistent-hash messages");
    assert!(c1 == 5 || c2 == 5, "same routing key must map deterministically to one queue (got q1={c1}, q2={c2})");

    // 20 distinct keys should route each message to exactly 1 queue
    for i in 0..20 {
        ch.basic_publish(ch_ex.as_str().into(), format!("key-{i}").into(), BasicPublishOptions::default(), b"v", BasicProperties::default()).await.unwrap().await.unwrap();
    }
    let mut d1 = 0usize;
    while ch.basic_get(ch_q1.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_some() {
        d1 += 1;
    }
    let mut d2 = 0usize;
    while ch.basic_get(ch_q2.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_some() {
        d2 += 1;
    }
    assert_eq!(d1 + d2, 20, "each message on x-consistent-hash must route to exactly one queue");

    // 3. x-random
    let rand_ex = unique_name("rust.random.ex");
    let rand_q1 = unique_name("rust.random.q1");
    let rand_q2 = unique_name("rust.random.q2");
    ch.exchange_declare(rand_ex.as_str().into(), ExchangeKind::Custom("x-random".into()), ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(rand_q1.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(rand_q2.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(rand_q1.as_str().into(), rand_ex.as_str().into(), "".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(rand_q2.as_str().into(), rand_ex.as_str().into(), "".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    for i in 0..20 {
        ch.basic_publish(rand_ex.as_str().into(), "".into(), BasicPublishOptions::default(), format!("r-{i}").as_bytes(), BasicProperties::default()).await.unwrap().await.unwrap();
    }
    let mut r1 = 0usize;
    while ch.basic_get(rand_q1.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_some() {
        r1 += 1;
    }
    let mut r2 = 0usize;
    while ch.basic_get(rand_q2.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_some() {
        r2 += 1;
    }
    assert_eq!(r1 + r2, 20, "x-random must deliver each message to exactly one queue (got r1={r1}, r2={r2})");

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_priority_queue_ordering() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let q = unique_name("rust.priority.q");
    let mut args = FieldTable::default();
    args.insert("x-max-priority".into(), AMQPValue::LongInt(10));
    ch.queue_declare(q.as_str().into(), QueueDeclareOptions::default(), args).await.unwrap();

    for (prio, body) in [(1u8, "p1"), (9, "p9"), (5, "p5"), (10, "p10"), (2, "p2")] {
        ch.basic_publish(
            "".into(),
            q.as_str().into(),
            BasicPublishOptions::default(),
            body.as_bytes(),
            BasicProperties::default().with_priority(prio),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    }

    let mut received = Vec::new();
    for _ in 0..5 {
        let m = ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("missing priority msg");
        received.push(String::from_utf8(m.data.clone()).unwrap());
    }
    assert_eq!(received, vec!["p10", "p9", "p5", "p2", "p1"]);

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_nack_reject_dlx_x_death_requeue_and_basic_recover() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // Setup DLX + DLQ
    let dlx = unique_name("rust.dlx.ex");
    let dlq = unique_name("rust.dlx.q");
    let main_q = unique_name("rust.dlx.main");

    ch.exchange_declare(dlx.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(dlq.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(dlq.as_str().into(), dlx.as_str().into(), "dead".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    let mut q_args = FieldTable::default();
    q_args.insert("x-dead-letter-exchange".into(), AMQPValue::LongString(dlx.as_str().into()));
    q_args.insert("x-dead-letter-routing-key".into(), AMQPValue::LongString("dead".into()));
    ch.queue_declare(main_q.as_str().into(), QueueDeclareOptions::default(), q_args).await.unwrap();

    // 1. basic_nack(requeue=false) -> DLX + x-death
    ch.basic_publish("".into(), main_q.as_str().into(), BasicPublishOptions::default(), b"nacked-msg", BasicProperties::default()).await.unwrap().await.unwrap();
    let m1 = ch.basic_get(main_q.as_str().into(), BasicGetOptions { no_ack: false }).await.unwrap().unwrap();
    m1.nack(BasicNackOptions { multiple: false, requeue: false }).await.unwrap();

    // 2. basic_reject(requeue=false) -> DLX + x-death
    ch.basic_publish("".into(), main_q.as_str().into(), BasicPublishOptions::default(), b"rejected-msg", BasicProperties::default()).await.unwrap().await.unwrap();
    let m2 = ch.basic_get(main_q.as_str().into(), BasicGetOptions { no_ack: false }).await.unwrap().unwrap();
    m2.reject(BasicRejectOptions { requeue: false }).await.unwrap();

    let dead1 = ch.basic_get(dlq.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("expected nacked msg in DLQ");
    assert_eq!(dead1.data, b"nacked-msg");
    assert_eq!(extract_x_death_reason(&dead1.properties).as_deref(), Some("rejected"), "expected x-death reason=rejected");

    let dead2 = ch.basic_get(dlq.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("expected rejected msg in DLQ");
    assert_eq!(dead2.data, b"rejected-msg");
    assert_eq!(extract_x_death_reason(&dead2.properties).as_deref(), Some("rejected"), "expected x-death reason=rejected");

    // 3. basic_nack(requeue=true) -> redelivered = true
    let rq = unique_name("rust.requeue.q");
    ch.queue_declare(rq.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.basic_publish("".into(), rq.as_str().into(), BasicPublishOptions::default(), b"requeue-me", BasicProperties::default()).await.unwrap().await.unwrap();

    let first = ch.basic_get(rq.as_str().into(), BasicGetOptions { no_ack: false }).await.unwrap().unwrap();
    assert!(!first.redelivered, "first delivery must have redelivered=false");
    first.nack(BasicNackOptions { multiple: false, requeue: true }).await.unwrap();

    let second = ch.basic_get(rq.as_str().into(), BasicGetOptions { no_ack: false }).await.unwrap().expect("expected requeued msg");
    assert_eq!(second.data, b"requeue-me");
    assert!(second.redelivered, "requeued delivery must have redelivered=true");
    second.ack(BasicAckOptions::default()).await.unwrap();

    // 4. basic_recover(requeue=true) -> redelivered = true
    let rec_q = unique_name("rust.recover.q");
    ch.queue_declare(rec_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    let mut consumer = ch
        .basic_consume(rec_q.as_str().into(), unique_name("rec-tag").into(), BasicConsumeOptions { no_ack: false, ..Default::default() }, FieldTable::default())
        .await
        .unwrap();

    ch.basic_publish("".into(), rec_q.as_str().into(), BasicPublishOptions::default(), b"recover-me", BasicProperties::default()).await.unwrap().await.unwrap();
    let d1 = tokio::time::timeout(Duration::from_secs(3), consumer.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(d1.data, b"recover-me");
    assert!(!d1.redelivered);

    ch.basic_recover(BasicRecoverOptions { requeue: true }).await.unwrap();
    let d2 = tokio::time::timeout(Duration::from_secs(3), consumer.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(d2.data, b"recover-me");
    assert!(d2.redelivered, "basic_recover(true) must set redelivered=true");
    d2.ack(BasicAckOptions::default()).await.unwrap();

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_queue_ttl_and_per_message_expiration_to_dlx() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let dlx = unique_name("rust.ttl.dlx");
    let dlq_q = unique_name("rust.ttl.dlq.queue");
    let dlq_m = unique_name("rust.ttl.dlq.msg");

    ch.exchange_declare(dlx.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(dlq_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_declare(dlq_m.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(dlq_q.as_str().into(), dlx.as_str().into(), "exp.q".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(dlq_m.as_str().into(), dlx.as_str().into(), "exp.m".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    // Queue-level x-message-ttl
    let q_ttl = unique_name("rust.qttl.src");
    let mut args_q = FieldTable::default();
    args_q.insert("x-message-ttl".into(), AMQPValue::LongInt(200));
    args_q.insert("x-dead-letter-exchange".into(), AMQPValue::LongString(dlx.as_str().into()));
    args_q.insert("x-dead-letter-routing-key".into(), AMQPValue::LongString("exp.q".into()));
    ch.queue_declare(q_ttl.as_str().into(), QueueDeclareOptions::default(), args_q).await.unwrap();

    // Per-message expiration
    let m_ttl = unique_name("rust.mttl.src");
    let mut args_m = FieldTable::default();
    args_m.insert("x-dead-letter-exchange".into(), AMQPValue::LongString(dlx.as_str().into()));
    args_m.insert("x-dead-letter-routing-key".into(), AMQPValue::LongString("exp.m".into()));
    ch.queue_declare(m_ttl.as_str().into(), QueueDeclareOptions::default(), args_m).await.unwrap();

    ch.basic_publish("".into(), q_ttl.as_str().into(), BasicPublishOptions::default(), b"expired-by-queue-ttl", BasicProperties::default()).await.unwrap().await.unwrap();
    ch.basic_publish("".into(), m_ttl.as_str().into(), BasicPublishOptions::default(), b"expired-by-msg-exp", BasicProperties::default().with_expiration("200".into())).await.unwrap().await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut got_q = None;
    let mut got_m = None;
    while Instant::now() < deadline && (got_q.is_none() || got_m.is_none()) {
        if got_q.is_none() {
            got_q = ch.basic_get(dlq_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap();
        }
        if got_m.is_none() {
            got_m = ch.basic_get(dlq_m.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap();
        }
        if got_q.is_none() || got_m.is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    let dq = got_q.expect("queue x-message-ttl did not dead-letter to DLX");
    assert_eq!(dq.data, b"expired-by-queue-ttl");
    assert_eq!(extract_x_death_reason(&dq.properties).as_deref(), Some("expired"));

    let dm = got_m.expect("per-message expiration did not dead-letter to DLX");
    assert_eq!(dm.data, b"expired-by-msg-exp");
    assert_eq!(extract_x_death_reason(&dm.properties).as_deref(), Some("expired"));

    assert!(ch.basic_get(q_ttl.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());
    assert!(ch.basic_get(m_ttl.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_quorum_queue_delivery_limit_to_dlx() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let dlx = unique_name("rust.quorum.dlx");
    let dlq = unique_name("rust.quorum.dlq");
    let qq = unique_name("rust.quorum.q");

    ch.exchange_declare(dlx.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    ch.queue_declare(dlq.as_str().into(), QueueDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    ch.queue_bind(dlq.as_str().into(), dlx.as_str().into(), "limit-hit".into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();

    let mut q_args = FieldTable::default();
    q_args.insert("x-queue-type".into(), AMQPValue::LongString("quorum".into()));
    q_args.insert("x-delivery-limit".into(), AMQPValue::LongInt(2));
    q_args.insert("x-dead-letter-exchange".into(), AMQPValue::LongString(dlx.as_str().into()));
    q_args.insert("x-dead-letter-routing-key".into(), AMQPValue::LongString("limit-hit".into()));
    ch.queue_declare(qq.as_str().into(), QueueDeclareOptions { durable: true, ..Default::default() }, q_args).await.unwrap();

    ch.basic_publish("".into(), qq.as_str().into(), BasicPublishOptions::default(), b"quorum-poison", BasicProperties::default().with_delivery_mode(2)).await.unwrap().await.unwrap();

    let mut deliveries = 0usize;
    for _ in 0..4 {
        if let Some(m) = ch.basic_get(qq.as_str().into(), BasicGetOptions { no_ack: false }).await.unwrap() {
            deliveries += 1;
            m.nack(BasicNackOptions { multiple: false, requeue: true }).await.unwrap();
        } else {
            break;
        }
    }
    assert!(
        deliveries == 2 || deliveries == 3,
        "expected 2 or 3 deliveries before x-delivery-limit=2 dead-letters, got {deliveries}"
    );
    assert!(ch.basic_get(qq.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    let dead = ch.basic_get(dlq.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("expected quorum poison msg in DLQ");
    assert_eq!(dead.data, b"quorum-poison");

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_stream_queue_non_destructive_dual_consumers() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let sq = unique_name("rust.stream.q");
    let mut args = FieldTable::default();
    args.insert("x-queue-type".into(), AMQPValue::LongString("stream".into()));
    ch.queue_declare(sq.as_str().into(), QueueDeclareOptions { durable: true, ..Default::default() }, args).await.unwrap();

    for i in 0..3 {
        ch.basic_publish("".into(), sq.as_str().into(), BasicPublishOptions::default(), format!("stream-item-{i}").as_bytes(), BasicProperties::default().with_delivery_mode(2))
            .await
            .unwrap()
            .await
            .unwrap();
    }

    // Consumer 1 reads from offset "first"
    let ch1 = conn.create_channel().await.unwrap();
    ch1.basic_qos(10, BasicQosOptions::default()).await.unwrap();
    let mut c1_args = FieldTable::default();
    c1_args.insert("x-stream-offset".into(), AMQPValue::LongString("first".into()));
    let mut c1 = ch1
        .basic_consume(sq.as_str().into(), unique_name("s1").into(), BasicConsumeOptions::default(), c1_args)
        .await
        .unwrap();

    let mut got1 = Vec::new();
    for _ in 0..3 {
        let d = tokio::time::timeout(Duration::from_secs(3), c1.next()).await.unwrap().unwrap().unwrap();
        got1.push(String::from_utf8(d.data.clone()).unwrap());
        d.ack(BasicAckOptions::default()).await.unwrap();
    }
    assert_eq!(got1, vec!["stream-item-0", "stream-item-1", "stream-item-2"]);

    // Consumer 2 independently reads the SAME messages from offset "first" (non-destructive)
    let ch2 = conn.create_channel().await.unwrap();
    ch2.basic_qos(10, BasicQosOptions::default()).await.unwrap();
    let mut c2_args = FieldTable::default();
    c2_args.insert("x-stream-offset".into(), AMQPValue::LongString("first".into()));
    let mut c2 = ch2
        .basic_consume(sq.as_str().into(), unique_name("s2").into(), BasicConsumeOptions::default(), c2_args)
        .await
        .unwrap();

    let mut got2 = Vec::new();
    for _ in 0..3 {
        let d = tokio::time::timeout(Duration::from_secs(3), c2.next()).await.unwrap().unwrap().unwrap();
        got2.push(String::from_utf8(d.data.clone()).unwrap());
        d.ack(BasicAckOptions::default()).await.unwrap();
    }
    assert_eq!(got2, vec!["stream-item-0", "stream-item-1", "stream-item-2"]);

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_single_active_consumer_failover_and_qos_backpressure() {
    let (conn, pub_ch) = connect_default().await;
    pub_ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // Part A: Single Active Consumer failover
    let sac_q = unique_name("rust.sac.q");
    let mut sac_args = FieldTable::default();
    sac_args.insert("x-single-active-consumer".into(), AMQPValue::Boolean(true));
    pub_ch.queue_declare(sac_q.as_str().into(), QueueDeclareOptions::default(), sac_args).await.unwrap();

    let ch1 = conn.create_channel().await.unwrap();
    let ch2 = conn.create_channel().await.unwrap();
    let tag1 = unique_name("sac-c1");
    let tag2 = unique_name("sac-c2");

    let mut c1 = ch1.basic_consume(sac_q.as_str().into(), tag1.as_str().into(), BasicConsumeOptions::default(), FieldTable::default()).await.unwrap();
    let mut c2 = ch2.basic_consume(sac_q.as_str().into(), tag2.as_str().into(), BasicConsumeOptions::default(), FieldTable::default()).await.unwrap();

    for i in 0..4 {
        pub_ch.basic_publish("".into(), sac_q.as_str().into(), BasicPublishOptions::default(), format!("sac-{i}").as_bytes(), BasicProperties::default()).await.unwrap().await.unwrap();
    }

    for i in 0..4 {
        let d = tokio::time::timeout(Duration::from_secs(3), c1.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(d.data, format!("sac-{i}").as_bytes());
        d.ack(BasicAckOptions::default()).await.unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), c2.next()).await.is_err(),
        "standby SAC consumer must NOT receive messages while active consumer is alive"
    );

    // Cancel active consumer -> C2 must take over
    ch1.basic_cancel(tag1.as_str().into(), BasicCancelOptions::default()).await.unwrap();
    ch1.close(200, "failover".into()).await.unwrap();

    for i in 0..2 {
        pub_ch.basic_publish("".into(), sac_q.as_str().into(), BasicPublishOptions::default(), format!("failover-{i}").as_bytes(), BasicProperties::default()).await.unwrap().await.unwrap();
    }
    for i in 0..2 {
        let d = tokio::time::timeout(Duration::from_secs(3), c2.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(d.data, format!("failover-{i}").as_bytes());
        d.ack(BasicAckOptions::default()).await.unwrap();
    }

    // Part B: basic_qos(1) backpressure
    let qos_q = unique_name("rust.qos.q");
    pub_ch.queue_declare(qos_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    for i in 0..3 {
        pub_ch.basic_publish("".into(), qos_q.as_str().into(), BasicPublishOptions::default(), format!("qos-{i}").as_bytes(), BasicProperties::default()).await.unwrap().await.unwrap();
    }

    let qos_ch = conn.create_channel().await.unwrap();
    qos_ch.basic_qos(1, BasicQosOptions { global: false }).await.unwrap();
    let mut qos_c = qos_ch.basic_consume(qos_q.as_str().into(), unique_name("qos-c").into(), BasicConsumeOptions { no_ack: false, ..Default::default() }, FieldTable::default()).await.unwrap();

    let d0 = tokio::time::timeout(Duration::from_secs(3), qos_c.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(d0.data, b"qos-0");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), qos_c.next()).await.is_err(),
        "basic_qos(1) must block 2nd delivery until 1st is acked"
    );
    d0.ack(BasicAckOptions::default()).await.unwrap();

    let d1 = tokio::time::timeout(Duration::from_secs(3), qos_c.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(d1.data, b"qos-1");
    d1.ack(BasicAckOptions::default()).await.unwrap();

    let d2 = tokio::time::timeout(Duration::from_secs(3), qos_c.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(d2.data, b"qos-2");
    d2.ack(BasicAckOptions::default()).await.unwrap();

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_max_length_drop_head_and_reject_publish() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // 1. drop-head
    let q_drop = unique_name("rust.maxlen.drop");
    let mut args_drop = FieldTable::default();
    args_drop.insert("x-max-length".into(), AMQPValue::LongInt(2));
    args_drop.insert("x-overflow".into(), AMQPValue::LongString("drop-head".into()));
    ch.queue_declare(q_drop.as_str().into(), QueueDeclareOptions::default(), args_drop).await.unwrap();

    for m in [b"m1", b"m2", b"m3"] {
        let c = ch.basic_publish("".into(), q_drop.as_str().into(), BasicPublishOptions::default(), m, BasicProperties::default()).await.unwrap().await.unwrap();
        assert!(c.is_ack());
    }
    assert_eq!(ch.basic_get(q_drop.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"m2");
    assert_eq!(ch.basic_get(q_drop.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"m3");
    assert!(ch.basic_get(q_drop.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    // 2. reject-publish
    let q_rej = unique_name("rust.maxlen.reject");
    let mut args_rej = FieldTable::default();
    args_rej.insert("x-max-length".into(), AMQPValue::LongInt(2));
    args_rej.insert("x-overflow".into(), AMQPValue::LongString("reject-publish".into()));
    ch.queue_declare(q_rej.as_str().into(), QueueDeclareOptions::default(), args_rej).await.unwrap();

    let c1 = ch.basic_publish("".into(), q_rej.as_str().into(), BasicPublishOptions::default(), b"r1", BasicProperties::default()).await.unwrap().await.unwrap();
    let c2 = ch.basic_publish("".into(), q_rej.as_str().into(), BasicPublishOptions::default(), b"r2", BasicProperties::default()).await.unwrap().await.unwrap();
    let c3 = ch.basic_publish("".into(), q_rej.as_str().into(), BasicPublishOptions::default(), b"r3", BasicProperties::default()).await.unwrap().await.unwrap();
    assert!(c1.is_ack(), "1st message must be Acked");
    assert!(c2.is_ack(), "2nd message must be Acked");
    assert!(matches!(c3, Confirmation::Nack(_)), "3rd message exceeding x-max-length with reject-publish MUST be Nacked, got {c3:?}");

    assert_eq!(ch.basic_get(q_rej.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"r1");
    assert_eq!(ch.basic_get(q_rej.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"r2");
    assert!(ch.basic_get(q_rej.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_direct_reply_to_rpc() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    let req_q = unique_name("rust.rpc.req");
    ch.queue_declare(req_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();

    let mut reply_consumer = ch
        .basic_consume(
            "amq.rabbitmq.reply-to".into(),
            unique_name("rpc-tag").into(),
            BasicConsumeOptions { no_ack: true, ..Default::default() },
            FieldTable::default(),
        )
        .await
        .unwrap();

    ch.basic_publish(
        "".into(),
        req_q.as_str().into(),
        BasicPublishOptions::default(),
        b"calc:21*2",
        BasicProperties::default()
            .with_reply_to("amq.rabbitmq.reply-to".into())
            .with_correlation_id("rpc-corr-99".into()),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let req = ch.basic_get(req_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("missing RPC request");
    assert_eq!(req.data, b"calc:21*2");
    let reply_to = req.properties.reply_to().as_ref().expect("missing rewritten reply_to").as_str().to_string();
    assert!(
        reply_to.starts_with("amq.rabbitmq.reply-to."),
        "expected rewritten direct reply-to address, got {reply_to}"
    );
    assert_eq!(req.properties.correlation_id().as_ref().map(|s| s.as_str()), Some("rpc-corr-99"));

    ch.basic_publish(
        "".into(),
        reply_to.as_str().into(),
        BasicPublishOptions::default(),
        b"result:42",
        BasicProperties::default().with_correlation_id("rpc-corr-99".into()),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(3), reply_consumer.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(reply.data, b"result:42");
    assert_eq!(reply.properties.correlation_id().as_ref().map(|s| s.as_str()), Some("rpc-corr-99"));

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_local_transactions_commit_and_rollback() {
    let (conn, ch) = connect_default().await;
    let q = unique_name("rust.tx.q");
    ch.queue_declare(q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();

    ch.tx_select().await.unwrap();

    // Rolled-back publish must NOT become visible
    ch.basic_publish("".into(), q.as_str().into(), BasicPublishOptions::default(), b"tx-rolled-back", BasicProperties::default()).await.unwrap();
    ch.tx_rollback().await.unwrap();

    let verify_ch = conn.create_channel().await.unwrap();
    assert!(
        verify_ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none(),
        "rolled back message must not be visible"
    );

    // Committed publishes MUST become visible in order
    ch.basic_publish("".into(), q.as_str().into(), BasicPublishOptions::default(), b"tx-commit-1", BasicProperties::default()).await.unwrap();
    ch.basic_publish("".into(), q.as_str().into(), BasicPublishOptions::default(), b"tx-commit-2", BasicProperties::default()).await.unwrap();
    ch.tx_commit().await.unwrap();

    assert_eq!(verify_ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"tx-commit-1");
    assert_eq!(verify_ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap().data, b"tx-commit-2");
    assert!(verify_ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_large_multiframe_body_and_cc_bcc_routing() {
    let (conn, ch) = connect_default().await;
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // 1. Large 200 KiB multi-frame body (> frame_max 131072)
    let large_q = unique_name("rust.large.q");
    ch.queue_declare(large_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    let payload: Vec<u8> = (0..(200 * 1024)).map(|i| ((i * 31 + 17) & 0xff) as u8).collect();
    ch.basic_publish("".into(), large_q.as_str().into(), BasicPublishOptions::default(), &payload, BasicProperties::default()).await.unwrap().await.unwrap();

    let got_large = ch.basic_get(large_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().expect("missing 200 KiB message");
    assert_eq!(got_large.data.len(), payload.len());
    assert_eq!(got_large.data, payload);

    // 2. CC / BCC Sender-Selected Distribution
    let ex = unique_name("rust.ccbcc.ex");
    let q_pri = unique_name("rust.ccbcc.pri");
    let q_cc = unique_name("rust.ccbcc.cc");
    let q_bcc = unique_name("rust.ccbcc.bcc");

    ch.exchange_declare(ex.as_str().into(), ExchangeKind::Direct, ExchangeDeclareOptions::default(), FieldTable::default()).await.unwrap();
    for (q, rk) in [(&q_pri, "rk.pri"), (&q_cc, "rk.cc"), (&q_bcc, "rk.bcc")] {
        ch.queue_declare(q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
        ch.queue_bind(q.as_str().into(), ex.as_str().into(), rk.into(), QueueBindOptions::default(), FieldTable::default()).await.unwrap();
    }

    let mut cc_arr = FieldArray::default();
    cc_arr.push(AMQPValue::LongString(LongString::from("rk.cc")));
    let mut bcc_arr = FieldArray::default();
    bcc_arr.push(AMQPValue::LongString(LongString::from("rk.bcc")));

    let mut hdrs = FieldTable::default();
    hdrs.insert("CC".into(), AMQPValue::FieldArray(cc_arr));
    hdrs.insert("BCC".into(), AMQPValue::FieldArray(bcc_arr));

    ch.basic_publish(
        ex.as_str().into(),
        "rk.pri".into(),
        BasicPublishOptions::default(),
        b"cc-bcc-body",
        BasicProperties::default().with_headers(hdrs),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    for (label, q) in [("primary", &q_pri), ("cc", &q_cc), ("bcc", &q_bcc)] {
        let m = ch.basic_get(q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().unwrap_or_else(|| panic!("missing message in {label} queue"));
        assert_eq!(m.data, b"cc-bcc-body");
        let delivered_hdrs = m.properties.headers().as_ref().expect("expected headers on delivered message");
        assert!(delivered_hdrs.contains_key("CC"), "CC header must be preserved on {label}");
        assert!(!delivered_hdrs.contains_key("BCC"), "BCC header MUST be stripped on {label}");
    }

    conn.close(200, "done".into()).await.unwrap();
}

#[tokio::test]
async fn test_error_codes_purge_delete_and_auth_failure() {
    let (conn1, ch1) = connect_default().await;
    let (conn2, ch2_excl) = connect_default().await;

    // 1. Exclusive queue lock -> 405 RESOURCE_LOCKED
    let excl_q = unique_name("rust.excl.q");
    ch1.queue_declare(excl_q.as_str().into(), QueueDeclareOptions { exclusive: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    let excl_err = ch2_excl
        .queue_declare(excl_q.as_str().into(), QueueDeclareOptions { exclusive: true, ..Default::default() }, FieldTable::default())
        .await
        .expect_err("second connection must not access exclusive queue");
    assert_eq!(amqp_error_code(&excl_err), Some(405), "expected 405 RESOURCE_LOCKED, got {excl_err:?}");

    // 2. Passive declare non-existent queue -> 404 NOT_FOUND
    let ch2_404 = conn2.create_channel().await.unwrap();
    let missing_q = unique_name("rust.missing.q");
    let err_404 = ch2_404
        .queue_declare(missing_q.as_str().into(), QueueDeclareOptions { passive: true, ..Default::default() }, FieldTable::default())
        .await
        .expect_err("passive declare on missing queue must fail");
    assert_eq!(amqp_error_code(&err_404), Some(404), "expected 404 NOT_FOUND, got {err_404:?}");

    // 3. Redeclare conflicting attributes -> 406 PRECONDITION_FAILED
    let conflict_q = unique_name("rust.conflict.q");
    ch1.queue_declare(conflict_q.as_str().into(), QueueDeclareOptions { durable: true, ..Default::default() }, FieldTable::default()).await.unwrap();
    let ch2_406 = conn2.create_channel().await.unwrap();
    let err_406 = ch2_406
        .queue_declare(conflict_q.as_str().into(), QueueDeclareOptions { durable: false, ..Default::default() }, FieldTable::default())
        .await
        .expect_err("redeclaring queue with different durable flag must fail");
    assert_eq!(amqp_error_code(&err_406), Some(406), "expected 406 PRECONDITION_FAILED, got {err_406:?}");

    // 4. queue_purge & queue_delete
    let lifecycle_q = unique_name("rust.lifecycle.q");
    ch1.confirm_select(ConfirmSelectOptions::default()).await.unwrap();
    ch1.queue_declare(lifecycle_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    for i in 0..3 {
        ch1.basic_publish("".into(), lifecycle_q.as_str().into(), BasicPublishOptions::default(), format!("p-{i}").as_bytes(), BasicProperties::default()).await.unwrap().await.unwrap();
    }
    let purged = ch1.queue_purge(lifecycle_q.as_str().into(), QueuePurgeOptions::default()).await.unwrap();
    assert_eq!(purged, 3, "expected queue_purge to remove 3 messages");
    assert!(ch1.basic_get(lifecycle_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap().is_none());

    ch1.queue_delete(lifecycle_q.as_str().into(), QueueDeleteOptions::default()).await.unwrap();
    let ch2_after_del = conn2.create_channel().await.unwrap();
    let err_deleted = ch2_after_del
        .queue_declare(lifecycle_q.as_str().into(), QueueDeclareOptions { passive: true, ..Default::default() }, FieldTable::default())
        .await
        .expect_err("deleted queue must return 404 on passive declare");
    assert_eq!(amqp_error_code(&err_deleted), Some(404));

    // 5. Wrong password rejected
    let bad_uri = amqp_uri("guest", "definitely-wrong-pass", "%2f");
    let auth_res = Connection::connect(&bad_uri, ConnectionProperties::default()).await;
    assert!(auth_res.is_err(), "AMQP 0-9-1 connection with wrong password must be rejected");

    conn1.close(200, "done".into()).await.unwrap();
    conn2.close(200, "done".into()).await.unwrap();
}
