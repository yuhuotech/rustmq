use std::time::Duration;

use futures_util::StreamExt;
use rabbitmq_stream_client::types::{Message as StreamMessage, OffsetSpecification};
use rabbitmq_stream_client::{Client, ClientOptions, Environment};
use rustmq_compat_rust::{host, stream_port, unique_name};

async fn stream_env() -> Environment {
    Environment::builder()
        .host(&host())
        .port(stream_port())
        .username("guest")
        .password("guest")
        .build()
        .await
        .expect("connect RabbitMQ Stream environment")
}

async fn raw_stream_client() -> Client {
    let opts = ClientOptions::builder()
        .host(&host())
        .port(stream_port())
        .user("guest")
        .password("guest")
        .v_host("/")
        .build();
    Client::connect(opts)
        .await
        .expect("connect raw RabbitMQ Stream client")
}

#[tokio::test]
async fn test_stream_create_publish_confirm_and_first_offset() {
    let env = stream_env().await;
    let stream = unique_name("rust-stream-basic");
    env.stream_creator().create(&stream).await.expect("create stream");

    let producer = env.producer().build(&stream).await.expect("build producer");
    for i in 0..5 {
        let status = producer
            .send_with_confirm(StreamMessage::builder().body(format!("item-{i}")).build())
            .await
            .expect("send_with_confirm");
        assert!(status.confirmed(), "message {i} must be confirmed");
    }
    producer.close().await.unwrap();

    let mut consumer = env
        .consumer()
        .offset(OffsetSpecification::First)
        .build(&stream)
        .await
        .expect("build consumer");

    let mut bodies = Vec::new();
    let mut offsets = Vec::new();
    for _ in 0..5 {
        let delivery = tokio::time::timeout(Duration::from_secs(5), consumer.next())
            .await
            .expect("timeout reading stream")
            .expect("consumer ended")
            .expect("delivery error");
        offsets.push(delivery.offset());
        let data = delivery.message().data().expect("empty body");
        bodies.push(String::from_utf8(data.to_vec()).unwrap());
    }
    assert_eq!(bodies, vec!["item-0", "item-1", "item-2", "item-3", "item-4"]);
    assert_eq!(offsets, vec![0, 1, 2, 3, 4]);

    consumer.handle().close().await.unwrap();
    env.delete_stream(&stream).await.unwrap();
}

#[tokio::test]
async fn test_stream_offset_specs_offset_last_and_next() {
    let env = stream_env().await;
    let stream = unique_name("rust-stream-offsets");
    env.stream_creator().create(&stream).await.unwrap();

    let producer = env.producer().build(&stream).await.unwrap();
    for i in 0..5 {
        let st = producer
            .send_with_confirm(StreamMessage::builder().body(format!("m-{i}")).build())
            .await
            .unwrap();
        assert!(st.confirmed());
    }

    // 1. OffsetSpecification::Offset(2) -> must start at offset 2
    let mut c_off = env
        .consumer()
        .offset(OffsetSpecification::Offset(2))
        .build(&stream)
        .await
        .unwrap();
    let mut got_off = Vec::new();
    for expected_off in 2u64..5 {
        let d = tokio::time::timeout(Duration::from_secs(5), c_off.next())
            .await
            .expect("timeout on Offset(2)")
            .unwrap()
            .unwrap();
        assert_eq!(d.offset(), expected_off);
        got_off.push(String::from_utf8(d.message().data().unwrap().to_vec()).unwrap());
    }
    assert_eq!(got_off, vec!["m-2", "m-3", "m-4"]);
    c_off.handle().close().await.unwrap();

    // 2. OffsetSpecification::Last -> starts from the last written chunk (contains m-4, not m-0)
    let mut c_last = env
        .consumer()
        .offset(OffsetSpecification::Last)
        .build(&stream)
        .await
        .unwrap();
    let first_of_last = tokio::time::timeout(Duration::from_secs(5), c_last.next())
        .await
        .expect("timeout on OffsetSpecification::Last")
        .unwrap()
        .unwrap();
    assert!(
        first_of_last.offset() > 0,
        "Last offset spec should jump to the last chunk (not offset 0)"
    );
    let mut last_body = String::from_utf8(first_of_last.message().data().unwrap().to_vec()).unwrap();
    let mut last_off = first_of_last.offset();
    while last_off < 4 {
        let d = tokio::time::timeout(Duration::from_secs(3), c_last.next())
            .await
            .expect("timeout draining Last chunk")
            .unwrap()
            .unwrap();
        last_off = d.offset();
        last_body = String::from_utf8(d.message().data().unwrap().to_vec()).unwrap();
    }
    assert_eq!(last_off, 4);
    assert_eq!(last_body, "m-4");
    c_last.handle().close().await.unwrap();

    // 3. OffsetSpecification::Next -> live tailing (receives only newly published messages)
    let mut c_next = env
        .consumer()
        .offset(OffsetSpecification::Next)
        .build(&stream)
        .await
        .unwrap();
    // Ensure nothing old arrives
    assert!(
        tokio::time::timeout(Duration::from_millis(150), c_next.next())
            .await
            .is_err(),
        "OffsetSpecification::Next must not replay historical messages"
    );

    let st5 = producer
        .send_with_confirm(StreamMessage::builder().body("live-m-5").build())
        .await
        .unwrap();
    assert!(st5.confirmed());

    let live = tokio::time::timeout(Duration::from_secs(5), c_next.next())
        .await
        .expect("timeout waiting for live message on OffsetSpecification::Next")
        .unwrap()
        .unwrap();
    assert_eq!(live.offset(), 5);
    assert_eq!(live.message().data().unwrap(), b"live-m-5");

    c_next.handle().close().await.unwrap();
    producer.close().await.unwrap();
    env.delete_stream(&stream).await.unwrap();
}

#[tokio::test]
async fn test_stream_store_offset_and_query_offset_persistence() {
    let env = stream_env().await;
    let stream = unique_name("rust-stream-storeoff");
    let sub_name = unique_name("rust-sub-ref");
    env.stream_creator().create(&stream).await.unwrap();

    let producer = env.producer().build(&stream).await.unwrap();
    for i in 0..4 {
        let st = producer
            .send_with_confirm(StreamMessage::builder().body(format!("off-{i}")).build())
            .await
            .unwrap();
        assert!(st.confirmed());
    }
    producer.close().await.unwrap();

    // Consumer 1 reads and stores offset
    let mut c1 = env
        .consumer()
        .name(&sub_name)
        .offset(OffsetSpecification::First)
        .build(&stream)
        .await
        .unwrap();
    let mut last_offset = 0u64;
    for _ in 0..4 {
        let d = tokio::time::timeout(Duration::from_secs(5), c1.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        last_offset = d.offset();
    }
    assert_eq!(last_offset, 3);
    c1.store_offset(last_offset).await.expect("store_offset");
    assert_eq!(c1.query_offset().await.expect("query_offset on c1"), 3);
    c1.handle().close().await.unwrap();

    // Reopen fresh consumer with same reference name -> stored offset MUST persist
    let c2 = env
        .consumer()
        .name(&sub_name)
        .offset(OffsetSpecification::Next)
        .build(&stream)
        .await
        .unwrap();
    let persisted = c2.query_offset().await.expect("query_offset on reopened c2");
    assert_eq!(persisted, 3, "stored stream offset must persist across consumers");
    c2.handle().close().await.unwrap();

    env.delete_stream(&stream).await.unwrap();
}

#[tokio::test]
async fn test_stream_named_producer_deduplication_and_query_sequence() {
    let env = stream_env().await;
    let stream = unique_name("rust-stream-dedup");
    let pub_name = unique_name("rust-pub-ref");
    env.stream_creator().create(&stream).await.unwrap();

    let mut producer = env.producer().name(&pub_name).build(&stream).await.unwrap();
    for id in 1u64..=3 {
        let msg = StreamMessage::builder()
            .publishing_id(id)
            .body(format!("msg-{id}"))
            .build();
        let st = producer.send_with_confirm(msg).await.unwrap();
        assert!(st.confirmed());
        assert_eq!(st.publishing_id(), id);
    }

    // Verify QueryPublisherSequence reports 3
    let raw = raw_stream_client().await;
    let seq1 = raw
        .query_publisher_sequence(&pub_name, &stream)
        .await
        .expect("query_publisher_sequence after 3 sends");
    assert_eq!(seq1, 3, "expected publisher sequence 3");

    // Send duplicate publishing_id=2 (must be deduplicated) and new publishing_id=4
    let dup2 = StreamMessage::builder()
        .publishing_id(2)
        .body("DUP-SHOULD-NOT-APPEAR")
        .build();
    let st_dup = producer.send_with_confirm(dup2).await.unwrap();
    assert!(st_dup.confirmed());

    let msg4 = StreamMessage::builder()
        .publishing_id(4)
        .body("msg-4")
        .build();
    let st4 = producer.send_with_confirm(msg4).await.unwrap();
    assert!(st4.confirmed());

    let seq2 = raw
        .query_publisher_sequence(&pub_name, &stream)
        .await
        .expect("query_publisher_sequence after dup+4");
    assert_eq!(seq2, 4, "expected publisher sequence 4");
    producer.close().await.unwrap();

    // Reopen named producer with same reference name, send duplicate id=3 and new id=5
    let mut producer2 = env.producer().name(&pub_name).build(&stream).await.unwrap();
    let dup3 = StreamMessage::builder()
        .publishing_id(3)
        .body("DUP-RECONNECT")
        .build();
    assert!(producer2.send_with_confirm(dup3).await.unwrap().confirmed());

    let msg5 = StreamMessage::builder()
        .publishing_id(5)
        .body("msg-5")
        .build();
    assert!(producer2.send_with_confirm(msg5).await.unwrap().confirmed());

    let seq3 = raw
        .query_publisher_sequence(&pub_name, &stream)
        .await
        .expect("query_publisher_sequence after reconnect");
    assert_eq!(seq3, 5, "expected publisher sequence 5");
    producer2.close().await.unwrap();
    raw.close().await.unwrap();

    // Consume entire stream -> must contain ONLY the 5 non-duplicate messages
    let mut consumer = env
        .consumer()
        .offset(OffsetSpecification::First)
        .build(&stream)
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..5 {
        let d = tokio::time::timeout(Duration::from_secs(5), consumer.next())
            .await
            .expect("timeout reading deduplicated stream")
            .unwrap()
            .unwrap();
        got.push(String::from_utf8(d.message().data().unwrap().to_vec()).unwrap());
    }
    assert_eq!(got, vec!["msg-1", "msg-2", "msg-3", "msg-4", "msg-5"]);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), consumer.next())
            .await
            .is_err(),
        "duplicate messages must NOT have been appended to stream"
    );

    consumer.handle().close().await.unwrap();
    env.delete_stream(&stream).await.unwrap();
}

#[tokio::test]
async fn test_stream_delete_and_nonexistent_error() {
    let env = stream_env().await;
    let stream = unique_name("rust-stream-del");
    let never = unique_name("rust-stream-never-existed");

    // Producer & consumer on non-existent stream MUST fail
    assert!(
        env.producer().build(&never).await.is_err(),
        "producer on non-existent stream must return error"
    );
    assert!(
        env.consumer()
            .offset(OffsetSpecification::First)
            .build(&never)
            .await
            .is_err(),
        "consumer on non-existent stream must return error"
    );
    assert!(
        env.delete_stream(&never).await.is_err(),
        "deleting non-existent stream must return error"
    );

    // Create -> write -> delete -> verify gone
    env.stream_creator().create(&stream).await.unwrap();
    let p = env.producer().build(&stream).await.unwrap();
    assert!(
        p.send_with_confirm(StreamMessage::builder().body("bye").build())
            .await
            .unwrap()
            .confirmed()
    );
    p.close().await.unwrap();

    env.delete_stream(&stream).await.expect("delete existing stream");

    assert!(
        env.consumer()
            .offset(OffsetSpecification::First)
            .build(&stream)
            .await
            .is_err(),
        "deleted stream must not be consumable"
    );
    assert!(
        env.delete_stream(&stream).await.is_err(),
        "deleting already-deleted stream must return error"
    );
}
