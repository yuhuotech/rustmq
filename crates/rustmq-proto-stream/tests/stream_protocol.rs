use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ExchangeDeclareOptions, FieldTable, PermissionMeta, QueueDeclareOptions,
    RabbitMqBroker, StreamEntry, StreamOffsetSpec,
};
use rustmq_proto_stream::{
    BrokerInfo, CommandVersion, DEFAULT_OSIRIS_EPOCH, OSIRIS_CHUNK_TYPE_USER, OSIRIS_HEADER_LEN,
    OSIRIS_MAGIC_VERSION, PROTOCOL_VERSION_1, PROTOCOL_VERSION_2, PublishErrorEntry,
    PublishMessage, ResponseCode, StreamCommand, StreamMetadata, StreamServerConfig, command_key,
    decode_command, decode_osiris_chunk, encode_command, encode_framed_command,
    encode_osiris_chunk, frame_bytes, pack_stream_entries_into_chunk, read_frame,
    start_stream_server, write_frame,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::timeout;

fn test_config(dir: &Path) -> RustMqConfig {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();
    cfg
}

async fn start_test_server(
    dir: &Path,
    frame_max: u32,
    heartbeat_secs: u32,
) -> (
    std::net::SocketAddr,
    Arc<StorageHub>,
    Arc<RabbitMqBroker>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let cfg = test_config(dir);
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let stream_cfg = StreamServerConfig {
        advertise_host: "127.0.0.1".into(),
        advertise_port: u32::from(addr.port()),
        frame_max,
        heartbeat_secs,
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let broker_clone = Arc::clone(&broker);
    let handle = tokio::spawn(async move {
        start_stream_server(listener, broker_clone, stream_cfg, shutdown_rx)
            .await
            .unwrap();
    });

    (addr, storage, broker, shutdown_tx, handle)
}

async fn send_cmd(stream: &mut TcpStream, cmd: &StreamCommand) {
    let payload = encode_command(cmd).unwrap();
    write_frame(stream, &payload).await.unwrap();
}

async fn recv_cmd(stream: &mut TcpStream) -> StreamCommand {
    let payload = timeout(Duration::from_secs(3), read_frame(stream, 4 * 1024 * 1024))
        .await
        .expect("timed out waiting for stream frame")
        .expect("frame read error")
        .expect("unexpected EOF from stream server");
    decode_command(payload).unwrap()
}

async fn handshake_and_open(
    stream: &mut TcpStream,
    user: &str,
    pass: &str,
    vhost: &str,
    client_frame_max: u32,
    client_heartbeat: u32,
) -> (HashMap<String, String>, HashMap<String, String>) {
    // 1. PeerProperties
    send_cmd(
        stream,
        &StreamCommand::PeerProperties {
            correlation_id: 1,
            properties: vec![("product".into(), "rustmq-test-client".into())],
        },
    )
    .await;
    let peer_props = match recv_cmd(stream).await {
        StreamCommand::PeerPropertiesResponse {
            correlation_id: 1,
            code: ResponseCode::Ok,
            properties,
        } => properties.into_iter().collect::<HashMap<_, _>>(),
        other => panic!("unexpected PeerPropertiesResponse: {other:?}"),
    };

    // 2. SaslHandshake
    send_cmd(stream, &StreamCommand::SaslHandshake { correlation_id: 2 }).await;
    match recv_cmd(stream).await {
        StreamCommand::SaslHandshakeResponse {
            correlation_id: 2,
            code: ResponseCode::Ok,
            mechanisms,
        } => assert_eq!(mechanisms, vec!["PLAIN".to_string()]),
        other => panic!("unexpected SaslHandshakeResponse: {other:?}"),
    }

    // 3. SaslAuthenticate PLAIN
    let mut sasl_buf = BytesMut::new();
    sasl_buf.put_u8(0);
    sasl_buf.put_slice(user.as_bytes());
    sasl_buf.put_u8(0);
    sasl_buf.put_slice(pass.as_bytes());
    send_cmd(
        stream,
        &StreamCommand::SaslAuthenticate {
            correlation_id: 3,
            mechanism: "PLAIN".into(),
            sasl_opaque_data: sasl_buf.freeze(),
        },
    )
    .await;

    match recv_cmd(stream).await {
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 3,
            code: ResponseCode::Ok,
            sasl_opaque_data: None,
        } => {}
        other => panic!("unexpected SaslAuthenticateResponse: {other:?}"),
    }

    // 4. Server immediately sends Tune; client replies TuneResponse
    match recv_cmd(stream).await {
        StreamCommand::Tune { .. } => {}
        other => panic!("expected server Tune after SaslAuthenticate OK, got: {other:?}"),
    }
    send_cmd(
        stream,
        &StreamCommand::TuneResponse {
            frame_max: client_frame_max,
            heartbeat: client_heartbeat,
        },
    )
    .await;

    // 5. Open vhost
    send_cmd(
        stream,
        &StreamCommand::Open {
            correlation_id: 4,
            virtual_host: vhost.into(),
        },
    )
    .await;
    let conn_props = match recv_cmd(stream).await {
        StreamCommand::OpenResponse {
            correlation_id: 4,
            code: ResponseCode::Ok,
            connection_properties,
        } => connection_properties.into_iter().collect::<HashMap<_, _>>(),
        other => panic!("unexpected OpenResponse: {other:?}"),
    };

    (peer_props, conn_props)
}

#[test]
fn osiris_chunk_binary_layout_and_crc32_verification() {
    let entries = vec![
        Bytes::from_static(b"hello"),
        Bytes::from_static(b"osiris-chunk"),
        Bytes::from_static(b""),
    ];
    let chunk_id = 42u64;
    let timestamp_ms = 1_700_000_000_123i64;
    let raw = encode_osiris_chunk(chunk_id, timestamp_ms, DEFAULT_OSIRIS_EPOCH, &entries).unwrap();

    // Verify exact 48-byte Osiris header byte-for-byte.
    assert_eq!(raw[0], OSIRIS_MAGIC_VERSION);
    assert_eq!(raw[0], 0x50);
    assert_eq!(raw[1], OSIRIS_CHUNK_TYPE_USER);
    assert_eq!(u16::from_be_bytes([raw[2], raw[3]]), 3); // num_entries
    assert_eq!(u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]), 3); // num_records
    assert_eq!(
        i64::from_be_bytes(raw[8..16].try_into().unwrap()),
        timestamp_ms
    );
    assert_eq!(
        u64::from_be_bytes(raw[16..24].try_into().unwrap()),
        DEFAULT_OSIRIS_EPOCH
    );
    assert_eq!(u64::from_be_bytes(raw[24..32].try_into().unwrap()), chunk_id);

    let expected_data_len = (4 + 5) + (4 + 12) + 4;
    assert_eq!(raw.len(), OSIRIS_HEADER_LEN + expected_data_len);
    assert_eq!(
        u32::from_be_bytes(raw[36..40].try_into().unwrap()) as usize,
        expected_data_len
    );
    assert_eq!(u32::from_be_bytes(raw[40..44].try_into().unwrap()), 0); // trailer_length
    assert_eq!(u32::from_be_bytes(raw[44..48].try_into().unwrap()), 0); // reserved

    let data_section = &raw[OSIRIS_HEADER_LEN..];
    let expected_crc = crc32fast::hash(data_section);
    assert_eq!(
        u32::from_be_bytes(raw[32..36].try_into().unwrap()),
        expected_crc
    );

    // Verify bit 31 is 0 for every simple entry length prefix.
    assert_eq!(u32::from_be_bytes(data_section[0..4].try_into().unwrap()), 5);
    assert_eq!(&data_section[4..9], b"hello");

    // Round-trip decode succeeds.
    let decoded = decode_osiris_chunk(&raw).unwrap();
    assert_eq!(decoded.header.chunk_id, chunk_id);
    assert_eq!(decoded.header.timestamp, timestamp_ms);
    assert_eq!(decoded.header.num_entries, 3);
    assert_eq!(decoded.header.num_records, 3);
    assert_eq!(decoded.header.crc, expected_crc);
    assert_eq!(decoded.entries, entries);

    // Corrupting a single payload bit must fail CRC verification.
    let mut corrupted = raw.to_vec();
    corrupted[OSIRIS_HEADER_LEN + 4] ^= 0x01;
    let err = decode_osiris_chunk(&corrupted).unwrap_err();
    assert!(
        err.to_string().contains("CRC32 mismatch"),
        "expected CRC32 mismatch error, got: {err}"
    );
}

#[test]
fn osiris_pack_stream_entries_respects_frame_budget_and_contiguity() {
    let make_entry = |offset: u64, payload: &'static [u8]| StreamEntry {
        offset,
        timestamp_ms: 1_700_000_000_000 + offset,
        properties: BasicProperties::default(),
        body: Bytes::from_static(payload),
    };

    let entries = vec![
        make_entry(10, b"aaaaaaaaaa"), // 4 + 10 = 14
        make_entry(11, b"bbbbbbbbbb"), // 4 + 10 = 14
        make_entry(12, b"cccccccccc"), // 4 + 10 = 14
    ];

    // Budget 48 header + 28 data = 76 fits exactly 2 entries, not 3.
    let (chunk, count, next_off) = pack_stream_entries_into_chunk(&entries, Some(76))
        .unwrap()
        .unwrap();
    assert_eq!(count, 2);
    assert_eq!(next_off, 12);
    let decoded = decode_osiris_chunk(&chunk).unwrap();
    assert_eq!(decoded.header.chunk_id, 10);
    assert_eq!(decoded.entries.len(), 2);
    assert_eq!(decoded.entries[0], Bytes::from_static(b"aaaaaaaaaa"));
    assert_eq!(decoded.entries[1], Bytes::from_static(b"bbbbbbbbbb"));
}

#[test]
fn stream_command_frame_round_trips_and_wire_invariants() {
    let cases = vec![
        StreamCommand::DeclarePublisher {
            correlation_id: 1,
            publisher_id: 7,
            publisher_reference: "pub-ref".into(),
            stream: "s1".into(),
        },
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 1,
            code: ResponseCode::Ok,
        },
        StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 7,
            messages: vec![
                PublishMessage {
                    publishing_id: 0,
                    filter_value: None,
                    data: Bytes::from_static(b"p0"),
                },
                PublishMessage {
                    publishing_id: 1,
                    filter_value: None,
                    data: Bytes::from_static(b"p1"),
                },
            ],
        },
        StreamCommand::Publish {
            version: PROTOCOL_VERSION_2,
            publisher_id: 7,
            messages: vec![
                PublishMessage {
                    publishing_id: 2,
                    filter_value: Some("us-east".into()),
                    data: Bytes::from_static(b"filtered"),
                },
                PublishMessage {
                    publishing_id: 3,
                    filter_value: None,
                    data: Bytes::from_static(b"unfiltered"),
                },
            ],
        },
        StreamCommand::PublishConfirm {
            publisher_id: 7,
            publishing_ids: vec![0, 1, 2],
        },
        StreamCommand::PublishError {
            publisher_id: 7,
            errors: vec![PublishErrorEntry {
                publishing_id: 9,
                code: ResponseCode::PublisherDoesNotExist,
            }],
        },
        StreamCommand::QueryPublisherSequence {
            correlation_id: 5,
            publisher_reference: "pub-ref".into(),
            stream: "s1".into(),
        },
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 5,
            code: ResponseCode::Ok,
            sequence: 99,
        },
        StreamCommand::DeletePublisher {
            correlation_id: 6,
            publisher_id: 7,
        },
        StreamCommand::DeletePublisherResponse {
            correlation_id: 6,
            code: ResponseCode::Ok,
        },
        StreamCommand::Subscribe {
            correlation_id: 7,
            subscription_id: 2,
            stream: "s1".into(),
            offset: StreamOffsetSpec::Offset(1234),
            credit: 10,
            properties: vec![("filter.0".into(), "us-east".into())],
        },
        StreamCommand::Subscribe {
            correlation_id: 8,
            subscription_id: 3,
            stream: "s1".into(),
            offset: StreamOffsetSpec::Timestamp(1_700_000_000_000),
            credit: 5,
            properties: vec![],
        },
        StreamCommand::SubscribeResponse {
            correlation_id: 7,
            code: ResponseCode::SubscriptionIdAlreadyExists,
        },
        StreamCommand::Deliver {
            subscription_id: 2,
            chunk: encode_osiris_chunk(0, 123, 1, &[Bytes::from_static(b"abc")]).unwrap(),
        },
        StreamCommand::Credit {
            subscription_id: 2,
            credit: 4,
        },
        StreamCommand::CreditResponse {
            code: ResponseCode::SubscriptionIdDoesNotExist,
            subscription_id: 2,
        },
        StreamCommand::StoreOffset {
            reference: "c1".into(),
            stream: "s1".into(),
            offset: 55,
        },
        StreamCommand::QueryOffset {
            correlation_id: 11,
            reference: "c1".into(),
            stream: "s1".into(),
        },
        StreamCommand::QueryOffsetResponse {
            correlation_id: 11,
            code: ResponseCode::NoOffset,
            offset: 0,
        },
        StreamCommand::Unsubscribe {
            correlation_id: 12,
            subscription_id: 2,
        },
        StreamCommand::UnsubscribeResponse {
            correlation_id: 12,
            code: ResponseCode::Ok,
        },
        StreamCommand::Create {
            correlation_id: 13,
            stream: "s1".into(),
            arguments: vec![("max-length-bytes".into(), "1048576".into())],
        },
        StreamCommand::CreateResponse {
            correlation_id: 13,
            code: ResponseCode::StreamAlreadyExists,
        },
        StreamCommand::Delete {
            correlation_id: 14,
            stream: "s1".into(),
        },
        StreamCommand::DeleteResponse {
            correlation_id: 14,
            code: ResponseCode::Ok,
        },
        StreamCommand::Metadata {
            correlation_id: 15,
            streams: vec!["s1".into(), "s2".into()],
        },
        StreamCommand::MetadataResponse {
            correlation_id: 15,
            brokers: vec![BrokerInfo {
                reference: 0,
                host: "127.0.0.1".into(),
                port: 5552,
            }],
            streams: vec![
                StreamMetadata {
                    stream: "s1".into(),
                    code: ResponseCode::Ok,
                    leader_ref: 0,
                    replica_refs: vec![],
                },
                StreamMetadata {
                    stream: "s2".into(),
                    code: ResponseCode::StreamDoesNotExist,
                    leader_ref: u16::MAX,
                    replica_refs: vec![],
                },
            ],
        },
        StreamCommand::PeerProperties {
            correlation_id: 17,
            properties: vec![("k".into(), "v".into())],
        },
        StreamCommand::PeerPropertiesResponse {
            correlation_id: 17,
            code: ResponseCode::Ok,
            properties: vec![("product".into(), "RabbitMQ".into())],
        },
        StreamCommand::SaslHandshake { correlation_id: 18 },
        StreamCommand::SaslHandshakeResponse {
            correlation_id: 18,
            code: ResponseCode::Ok,
            mechanisms: vec!["PLAIN".into()],
        },
        StreamCommand::SaslAuthenticate {
            correlation_id: 19,
            mechanism: "PLAIN".into(),
            sasl_opaque_data: Bytes::from_static(b"\0guest\0guest"),
        },
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 19,
            code: ResponseCode::Ok,
            sasl_opaque_data: None,
        },
        StreamCommand::Tune {
            frame_max: 1_048_576,
            heartbeat: 60,
        },
        StreamCommand::TuneResponse {
            frame_max: 65_536,
            heartbeat: 30,
        },
        StreamCommand::Open {
            correlation_id: 21,
            virtual_host: "/".into(),
        },
        StreamCommand::OpenResponse {
            correlation_id: 21,
            code: ResponseCode::Ok,
            connection_properties: vec![("advertised_host".into(), "127.0.0.1".into())],
        },
        StreamCommand::OpenResponse {
            correlation_id: 22,
            code: ResponseCode::VirtualHostAccessFailure,
            connection_properties: vec![],
        },
        StreamCommand::Close {
            correlation_id: 23,
            closing_code: ResponseCode::Ok,
            closing_reason: "bye".into(),
        },
        StreamCommand::CloseResponse {
            correlation_id: 23,
            code: ResponseCode::Ok,
        },
        StreamCommand::Heartbeat,
        StreamCommand::Route {
            correlation_id: 24,
            routing_key: "1".into(),
            super_stream: "orders".into(),
        },
        StreamCommand::RouteResponse {
            correlation_id: 24,
            code: ResponseCode::Ok,
            streams: vec!["orders-1".into()],
        },
        StreamCommand::Partitions {
            correlation_id: 25,
            super_stream: "orders".into(),
        },
        StreamCommand::PartitionsResponse {
            correlation_id: 25,
            code: ResponseCode::Ok,
            streams: vec!["orders-0".into(), "orders-1".into()],
        },
        StreamCommand::ExchangeCommandVersions {
            correlation_id: 27,
            commands: vec![CommandVersion {
                key: command_key::PUBLISH,
                min_version: 1,
                max_version: 2,
            }],
        },
        StreamCommand::ExchangeCommandVersionsResponse {
            correlation_id: 27,
            code: ResponseCode::Ok,
            commands: vec![CommandVersion {
                key: command_key::PUBLISH,
                min_version: 1,
                max_version: 2,
            }],
        },
        StreamCommand::StreamStats {
            correlation_id: 28,
            stream: "s1".into(),
        },
        StreamCommand::StreamStatsResponse {
            correlation_id: 28,
            code: ResponseCode::Ok,
            stats: vec![("first_chunk_id".into(), 0), ("committed_chunk_id".into(), 4)],
        },
    ];

    for cmd in cases {
        let payload = encode_command(&cmd).unwrap();
        let framed = frame_bytes(&payload).unwrap();
        // Outer size must NOT include the 4-byte length prefix itself.
        let declared_size = u32::from_be_bytes(framed[0..4].try_into().unwrap()) as usize;
        assert_eq!(declared_size, payload.len());
        assert_eq!(framed.len(), 4 + payload.len());

        let decoded = decode_command(payload).unwrap();
        assert_eq!(decoded, cmd);
    }

    // Verify exact CreditResponse wire layout: [0x80, 0x09, 0x00, 0x01, code_hi, code_lo, sub_id]
    let cr_payload = encode_command(&StreamCommand::CreditResponse {
        code: ResponseCode::SubscriptionIdDoesNotExist,
        subscription_id: 9,
    })
    .unwrap();
    assert_eq!(
        &cr_payload[..],
        &[0x80, 0x09, 0x00, 0x01, 0x00, 0x04, 0x09]
    );
}

#[tokio::test]
async fn live_tcp_full_stream_protocol_lifecycle() {
    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 60).await;

    let mut tcp = TcpStream::connect(addr).await.unwrap();
    tcp.set_nodelay(true).unwrap();

    // 1..5: PeerProperties -> SaslHandshake -> SaslAuthenticate -> Tune -> Open("/")
    let (peer_props, conn_props) = handshake_and_open(&mut tcp, "guest", "guest", "/", 0, 0).await;
    assert_eq!(peer_props.get("product").map(String::as_str), Some("RabbitMQ"));
    assert_eq!(
        peer_props.get("version").map(String::as_str),
        Some("3.13.0-rustmq")
    );
    assert_eq!(peer_props.get("platform").map(String::as_str), Some("Rust"));
    assert_eq!(
        conn_props.get("advertised_host").map(String::as_str),
        Some("127.0.0.1")
    );
    assert_eq!(
        conn_props.get("advertised_port").map(String::as_str),
        Some(addr.port().to_string().as_str())
    );

    // Optional modern client step: ExchangeCommandVersions (0x001b)
    send_cmd(
        &mut tcp,
        &StreamCommand::ExchangeCommandVersions {
            correlation_id: 5,
            commands: vec![
                CommandVersion {
                    key: command_key::PUBLISH,
                    min_version: 1,
                    max_version: 2,
                },
                CommandVersion {
                    key: command_key::DELIVER,
                    min_version: 1,
                    max_version: 2,
                },
            ],
        },
    )
    .await;
    match recv_cmd(&mut tcp).await {
        StreamCommand::ExchangeCommandVersionsResponse {
            correlation_id: 5,
            code: ResponseCode::Ok,
            commands,
        } => {
            assert_eq!(
                commands,
                vec![
                    CommandVersion {
                        key: command_key::PUBLISH,
                        min_version: 1,
                        max_version: 2,
                    },
                    CommandVersion {
                        key: command_key::DELIVER,
                        min_version: 1,
                        max_version: 1,
                    },
                ]
            );
        }
        other => panic!("unexpected ExchangeCommandVersionsResponse: {other:?}"),
    }

    // 6. Create("events.stream") + duplicate Create -> StreamAlreadyExists
    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 10,
            stream: "events.stream".into(),
            arguments: vec![("max-length-bytes".into(), "10485760".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 10,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 11,
            stream: "events.stream".into(),
            arguments: vec![("max-length-bytes".into(), "10485760".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 11,
            code: ResponseCode::StreamAlreadyExists,
        }
    );

    // 7. Metadata for existing + non-existing streams
    send_cmd(
        &mut tcp,
        &StreamCommand::Metadata {
            correlation_id: 12,
            streams: vec!["events.stream".into(), "missing.stream".into()],
        },
    )
    .await;
    match recv_cmd(&mut tcp).await {
        StreamCommand::MetadataResponse {
            correlation_id: 12,
            brokers,
            streams,
        } => {
            assert_eq!(
                brokers,
                vec![BrokerInfo {
                    reference: 0,
                    host: "127.0.0.1".into(),
                    port: u32::from(addr.port()),
                }]
            );
            assert_eq!(streams.len(), 2);
            assert_eq!(streams[0].stream, "events.stream");
            assert_eq!(streams[0].code, ResponseCode::Ok);
            assert_eq!(streams[0].leader_ref, 0);
            assert!(streams[0].replica_refs.is_empty());
            assert_eq!(streams[1].stream, "missing.stream");
            assert_eq!(streams[1].code, ResponseCode::StreamDoesNotExist);
        }
        other => panic!("unexpected MetadataResponse: {other:?}"),
    }

    // 8. DeclarePublisher
    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 13,
            publisher_id: 1,
            publisher_reference: "events-pub-1".into(),
            stream: "events.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 13,
            code: ResponseCode::Ok,
        }
    );

    // 9. Publish batch of 5 messages -> receives PublishConfirm
    let batch: Vec<PublishMessage> = (0..5u64)
        .map(|i| PublishMessage {
            publishing_id: i + 1,
            filter_value: None,
            data: Bytes::from(format!("event-payload-{i}")),
        })
        .collect();
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: batch,
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![1, 2, 3, 4, 5],
        }
    );

    // Duplicate publish with publishing_id <= 5 is confirmed without duplicating entries in log.
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![PublishMessage {
                publishing_id: 5,
                filter_value: None,
                data: Bytes::from_static(b"duplicate-must-not-append"),
            }],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![5],
        }
    );
    assert_eq!(broker.stream_info("/", "events.stream").unwrap().next_offset, 5);

    // 10. QueryPublisherSequence -> 5
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryPublisherSequence {
            correlation_id: 14,
            publisher_reference: "events-pub-1".into(),
            stream: "events.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 14,
            code: ResponseCode::Ok,
            sequence: 5,
        }
    );

    // 11. Subscribe #1 at First with credit=1 -> receives all 5 messages in valid Osiris chunk
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 15,
            subscription_id: 1,
            stream: "events.stream".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 15,
            code: ResponseCode::Ok,
        }
    );
    match recv_cmd(&mut tcp).await {
        StreamCommand::Deliver {
            subscription_id: 1,
            chunk,
        } => {
            let parsed = decode_osiris_chunk(&chunk).unwrap();
            assert_eq!(parsed.header.chunk_id, 0);
            assert_eq!(parsed.header.num_entries, 5);
            assert_eq!(parsed.header.num_records, 5);
            let payloads: Vec<String> = parsed
                .entries
                .iter()
                .map(|b| String::from_utf8(b.to_vec()).unwrap())
                .collect();
            assert_eq!(
                payloads,
                vec![
                    "event-payload-0",
                    "event-payload-1",
                    "event-payload-2",
                    "event-payload-3",
                    "event-payload-4",
                ]
            );
        }
        other => panic!("expected Deliver for sub 1, got: {other:?}"),
    }

    // 12. Subscribe #2 at Offset(2) with credit=1 -> independent cursor receives offsets 2, 3, 4
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 16,
            subscription_id: 2,
            stream: "events.stream".into(),
            offset: StreamOffsetSpec::Offset(2),
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 16,
            code: ResponseCode::Ok,
        }
    );
    match recv_cmd(&mut tcp).await {
        StreamCommand::Deliver {
            subscription_id: 2,
            chunk,
        } => {
            let parsed = decode_osiris_chunk(&chunk).unwrap();
            assert_eq!(parsed.header.chunk_id, 2);
            assert_eq!(parsed.header.num_entries, 3);
            let payloads: Vec<String> = parsed
                .entries
                .iter()
                .map(|b| String::from_utf8(b.to_vec()).unwrap())
                .collect();
            assert_eq!(
                payloads,
                vec!["event-payload-2", "event-payload-3", "event-payload-4"]
            );
        }
        other => panic!("expected Deliver for sub 2, got: {other:?}"),
    }

    // 13. Credit flow control: both subs have credit == 0 now. Publish 2 new messages.
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![
                PublishMessage {
                    publishing_id: 6,
                    filter_value: None,
                    data: Bytes::from_static(b"event-payload-5"),
                },
                PublishMessage {
                    publishing_id: 7,
                    filter_value: None,
                    data: Bytes::from_static(b"event-payload-6"),
                },
            ],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![6, 7],
        }
    );

    // No Deliver should arrive while credit == 0.
    let no_frame = timeout(Duration::from_millis(120), read_frame(&mut tcp, 1_048_576)).await;
    assert!(
        no_frame.is_err(),
        "expected no Deliver frame while credit is exhausted"
    );

    // Grant 1 credit to sub 1 -> immediately delivers chunk_id=5 with the 2 new messages!
    send_cmd(
        &mut tcp,
        &StreamCommand::Credit {
            subscription_id: 1,
            credit: 1,
        },
    )
    .await;
    match recv_cmd(&mut tcp).await {
        StreamCommand::Deliver {
            subscription_id: 1,
            chunk,
        } => {
            let parsed = decode_osiris_chunk(&chunk).unwrap();
            assert_eq!(parsed.header.chunk_id, 5);
            assert_eq!(parsed.header.num_entries, 2);
            assert_eq!(parsed.entries[0], Bytes::from_static(b"event-payload-5"));
            assert_eq!(parsed.entries[1], Bytes::from_static(b"event-payload-6"));
        }
        other => panic!("expected Deliver after Credit grant, got: {other:?}"),
    }

    // Credit on unknown subscription returns CreditResponse(SubscriptionIdDoesNotExist).
    send_cmd(
        &mut tcp,
        &StreamCommand::Credit {
            subscription_id: 99,
            credit: 1,
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreditResponse {
            code: ResponseCode::SubscriptionIdDoesNotExist,
            subscription_id: 99,
        }
    );

    // 14. QueryOffset (NoOffset) -> StoreOffset (fire-and-forget) -> QueryOffset (OK)
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryOffset {
            correlation_id: 17,
            reference: "consumer-group-a".into(),
            stream: "events.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryOffsetResponse {
            correlation_id: 17,
            code: ResponseCode::NoOffset,
            offset: 0,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::StoreOffset {
            reference: "consumer-group-a".into(),
            stream: "events.stream".into(),
            offset: 6,
        },
    )
    .await;
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryOffset {
            correlation_id: 18,
            reference: "consumer-group-a".into(),
            stream: "events.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryOffsetResponse {
            correlation_id: 18,
            code: ResponseCode::Ok,
            offset: 6,
        }
    );

    // 15. Unsubscribe both subscriptions
    for (corr_id, sub_id) in [(19u32, 1u8), (20u32, 2u8)] {
        send_cmd(
            &mut tcp,
            &StreamCommand::Unsubscribe {
                correlation_id: corr_id,
                subscription_id: sub_id,
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::UnsubscribeResponse {
                correlation_id: corr_id,
                code: ResponseCode::Ok,
            }
        );
    }

    // 16. DeletePublisher & verify publishing to deleted publisher yields PublishError
    send_cmd(
        &mut tcp,
        &StreamCommand::DeletePublisher {
            correlation_id: 21,
            publisher_id: 1,
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeletePublisherResponse {
            correlation_id: 21,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![PublishMessage {
                publishing_id: 8,
                filter_value: None,
                data: Bytes::from_static(b"after-delete"),
            }],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishError {
            publisher_id: 1,
            errors: vec![PublishErrorEntry {
                publishing_id: 8,
                code: ResponseCode::PublisherDoesNotExist,
            }],
        }
    );

    // 17. Delete stream & verify Metadata reports StreamDoesNotExist
    send_cmd(
        &mut tcp,
        &StreamCommand::Delete {
            correlation_id: 22,
            stream: "events.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeleteResponse {
            correlation_id: 22,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Metadata {
            correlation_id: 23,
            streams: vec!["events.stream".into()],
        },
    )
    .await;
    match recv_cmd(&mut tcp).await {
        StreamCommand::MetadataResponse {
            correlation_id: 23,
            streams,
            ..
        } => {
            assert_eq!(streams.len(), 1);
            assert_eq!(streams[0].code, ResponseCode::StreamDoesNotExist);
        }
        other => panic!("unexpected MetadataResponse after Delete: {other:?}"),
    }

    // 18. Heartbeat + Close
    send_cmd(&mut tcp, &StreamCommand::Heartbeat).await;
    send_cmd(
        &mut tcp,
        &StreamCommand::Close {
            correlation_id: 24,
            closing_code: ResponseCode::Ok,
            closing_reason: "Normal close".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CloseResponse {
            correlation_id: 24,
            code: ResponseCode::Ok,
        }
    );

    // Clean EOF after CloseResponse.
    let eof = timeout(Duration::from_secs(2), read_frame(&mut tcp, 1_048_576))
        .await
        .unwrap()
        .unwrap();
    assert!(eof.is_none());

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn live_tcp_auth_errors_and_vhost_access_failure() {
    let dir = tempdir().unwrap();
    let (addr, _storage, _broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 0).await;

    let mut tcp = TcpStream::connect(addr).await.unwrap();

    // Unsupported SASL mechanism
    send_cmd(
        &mut tcp,
        &StreamCommand::SaslAuthenticate {
            correlation_id: 1,
            mechanism: "EXTERNAL".into(),
            sasl_opaque_data: Bytes::new(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 1,
            code: ResponseCode::SaslMechanismNotSupported,
            sasl_opaque_data: None,
        }
    );

    // Malformed PLAIN payload
    send_cmd(
        &mut tcp,
        &StreamCommand::SaslAuthenticate {
            correlation_id: 2,
            mechanism: "PLAIN".into(),
            sasl_opaque_data: Bytes::from_static(b"no-nul-separators"),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 2,
            code: ResponseCode::SaslError,
            sasl_opaque_data: None,
        }
    );

    // Wrong password
    send_cmd(
        &mut tcp,
        &StreamCommand::SaslAuthenticate {
            correlation_id: 3,
            mechanism: "PLAIN".into(),
            sasl_opaque_data: Bytes::from_static(b"\0guest\0wrongpass"),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 3,
            code: ResponseCode::AuthenticationFailure,
            sasl_opaque_data: None,
        }
    );

    // Valid auth followed by missing vhost -> VirtualHostAccessFailure (no properties bytes)
    send_cmd(
        &mut tcp,
        &StreamCommand::SaslAuthenticate {
            correlation_id: 4,
            mechanism: "PLAIN".into(),
            sasl_opaque_data: Bytes::from_static(b"\0guest\0guest"),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 4,
            code: ResponseCode::Ok,
            sasl_opaque_data: None,
        }
    );
    assert!(matches!(recv_cmd(&mut tcp).await, StreamCommand::Tune { .. }));
    send_cmd(
        &mut tcp,
        &StreamCommand::TuneResponse {
            frame_max: 1_048_576,
            heartbeat: 0,
        },
    )
    .await;

    send_cmd(
        &mut tcp,
        &StreamCommand::Open {
            correlation_id: 5,
            virtual_host: "/missing-vhost".into(),
        },
    )
    .await;
    let raw_open_err = read_frame(&mut tcp, 1_048_576).await.unwrap().unwrap();
    // Exact 10 bytes: key(2) + ver(2) + corr_id(4) + code(2), no properties map on error.
    assert_eq!(raw_open_err.len(), 10);
    assert_eq!(
        decode_command(raw_open_err).unwrap(),
        StreamCommand::OpenResponse {
            correlation_id: 5,
            code: ResponseCode::VirtualHostAccessFailure,
            connection_properties: vec![],
        }
    );

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn live_tcp_tailing_cross_connection_and_frame_max_chunk_splitting() {
    let dir = tempdir().unwrap();
    let (addr, _storage, _broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 0).await;

    // Consumer connection negotiates a tiny 160-byte frame_max so chunks must split across Deliver frames.
    let mut sub_conn = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut sub_conn, "guest", "guest", "/", 160, 0).await;

    // Publisher connection creates stream and publishes 1 initial message before subscriber tails Next.
    let mut pub_conn = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut pub_conn, "guest", "guest", "/", 1_048_576, 0).await;

    send_cmd(
        &mut pub_conn,
        &StreamCommand::Create {
            correlation_id: 10,
            stream: "tail.stream".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut pub_conn).await,
        StreamCommand::CreateResponse {
            correlation_id: 10,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut pub_conn,
        &StreamCommand::DeclarePublisher {
            correlation_id: 11,
            publisher_id: 1,
            publisher_reference: String::new(),
            stream: "tail.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut pub_conn).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 11,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut pub_conn,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![PublishMessage {
                publishing_id: 0,
                filter_value: None,
                data: Bytes::from_static(b"historical-before-tail"),
            }],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut pub_conn).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![0],
        }
    );

    // Consumer subscribes with Offset::Next and credit=4 (skips offset 0, wakes immediately on live publish!).
    send_cmd(
        &mut sub_conn,
        &StreamCommand::Subscribe {
            correlation_id: 20,
            subscription_id: 5,
            stream: "tail.stream".into(),
            offset: StreamOffsetSpec::Next,
            credit: 4,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut sub_conn).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 20,
            code: ResponseCode::Ok,
        }
    );

    // Publish 4 messages of 40 bytes each from pub_conn; sub_conn wakes live via stream_subscribe_notify.
    let live_msgs: Vec<PublishMessage> = (1..=4u64)
        .map(|i| PublishMessage {
            publishing_id: i,
            filter_value: None,
            data: Bytes::from(format!("live-message-{i:027}")),
        })
        .collect();
    send_cmd(
        &mut pub_conn,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: live_msgs,
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut pub_conn).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![1, 2, 3, 4],
        }
    );

    let mut received: Vec<(u64, String)> = Vec::new();
    while received.len() < 4 {
        match recv_cmd(&mut sub_conn).await {
            StreamCommand::Deliver {
                subscription_id: 5,
                chunk,
            } => {
                assert!(
                    chunk.len() + 5 <= 160,
                    "Deliver payload exceeded negotiated frame_max 160: {}",
                    chunk.len() + 5
                );
                let parsed = decode_osiris_chunk(&chunk).unwrap();
                for (i, entry) in parsed.entries.iter().enumerate() {
                    received.push((
                        parsed.header.chunk_id + i as u64,
                        String::from_utf8(entry.to_vec()).unwrap(),
                    ));
                }
            }
            other => panic!("unexpected frame while tailing: {other:?}"),
        }
    }

    assert_eq!(
        received,
        vec![
            (1, format!("live-message-{:027}", 1)),
            (2, format!("live-message-{:027}", 2)),
            (3, format!("live-message-{:027}", 3)),
            (4, format!("live-message-{:027}", 4)),
        ]
    );

    // Deterministic frame_max=160 chunk splitting: all 4x40B messages are already persisted at offsets 1..=4.
    // Chunk budget = 160 - 5 = 155, header = 48 => 107 bytes for entries. Each 40B entry takes 44 bytes,
    // so exactly 2 entries fit per chunk (88 <= 107 < 132). Grant credit=1 twice and verify exact 2+2 split!
    send_cmd(
        &mut sub_conn,
        &StreamCommand::Subscribe {
            correlation_id: 21,
            subscription_id: 6,
            stream: "tail.stream".into(),
            offset: StreamOffsetSpec::Offset(1),
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut sub_conn).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 21,
            code: ResponseCode::Ok,
        }
    );

    match recv_cmd(&mut sub_conn).await {
        StreamCommand::Deliver {
            subscription_id: 6,
            chunk,
        } => {
            assert!(chunk.len() + 5 <= 160);
            let parsed = decode_osiris_chunk(&chunk).unwrap();
            assert_eq!(parsed.header.chunk_id, 1);
            assert_eq!(parsed.header.num_entries, 2);
        }
        other => panic!("expected first split chunk for sub 6, got: {other:?}"),
    }

    send_cmd(
        &mut sub_conn,
        &StreamCommand::Credit {
            subscription_id: 6,
            credit: 1,
        },
    )
    .await;
    match recv_cmd(&mut sub_conn).await {
        StreamCommand::Deliver {
            subscription_id: 6,
            chunk,
        } => {
            assert!(chunk.len() + 5 <= 160);
            let parsed = decode_osiris_chunk(&chunk).unwrap();
            assert_eq!(parsed.header.chunk_id, 3);
            assert_eq!(parsed.header.num_entries, 2);
        }
        other => panic!("expected second split chunk for sub 6, got: {other:?}"),
    }

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn live_tcp_publish_v2_stream_filtering() {
    let dir = tempdir().unwrap();
    let (addr, _storage, _broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 0).await;

    let mut tcp = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut tcp, "guest", "guest", "/", 1_048_576, 0).await;

    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 10,
            stream: "filtered.stream".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 10,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 11,
            publisher_id: 1,
            publisher_reference: "filter-pub".into(),
            stream: "filtered.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 11,
            code: ResponseCode::Ok,
        }
    );

    // Publish v2 messages with filter values "eu" and "us".
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_2,
            publisher_id: 1,
            messages: vec![
                PublishMessage {
                    publishing_id: 1,
                    filter_value: Some("eu".into()),
                    data: Bytes::from_static(b"eu-order"),
                },
                PublishMessage {
                    publishing_id: 2,
                    filter_value: Some("us".into()),
                    data: Bytes::from_static(b"us-order"),
                },
            ],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![1, 2],
        }
    );

    // Subscribe requesting only filter "apac" (non-matching): should skip chunk and deliver nothing.
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 12,
            subscription_id: 1,
            stream: "filtered.stream".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![("filter.0".into(), "apac".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 12,
            code: ResponseCode::Ok,
        }
    );
    let skipped = timeout(Duration::from_millis(100), read_frame(&mut tcp, 1_048_576)).await;
    assert!(skipped.is_err(), "non-matching filtered chunk should be skipped");

    // Subscribe requesting filter "us": chunk matches and is delivered with intact offsets.
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 13,
            subscription_id: 2,
            stream: "filtered.stream".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![("filter.0".into(), "us".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 13,
            code: ResponseCode::Ok,
        }
    );
    match recv_cmd(&mut tcp).await {
        StreamCommand::Deliver {
            subscription_id: 2,
            chunk,
        } => {
            let parsed = decode_osiris_chunk(&chunk).unwrap();
            assert_eq!(parsed.header.chunk_id, 0);
            assert_eq!(parsed.entries.len(), 2);
        }
        other => panic!("expected matching filtered chunk for sub 2, got: {other:?}"),
    }

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn live_tcp_super_stream_route_partitions_stats_and_frame_too_large() {
    let dir = tempdir().unwrap();
    let (addr, _storage, _broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 4096, 0).await;

    let mut tcp = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut tcp, "guest", "guest", "/", 4096, 0).await;

    // CreateSuperStream with 3 partitions
    send_cmd(
        &mut tcp,
        &StreamCommand::CreateSuperStream {
            correlation_id: 30,
            name: "orders".into(),
            partitions: vec!["orders-0".into(), "orders-1".into(), "orders-2".into()],
            binding_keys: vec!["0".into(), "1".into(), "2".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 30,
            code: ResponseCode::Ok,
        }
    );

    // Partitions returns ordered partitions
    send_cmd(
        &mut tcp,
        &StreamCommand::Partitions {
            correlation_id: 31,
            super_stream: "orders".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PartitionsResponse {
            correlation_id: 31,
            code: ResponseCode::Ok,
            streams: vec!["orders-0".into(), "orders-1".into(), "orders-2".into()],
        }
    );

    // Route matches binding key "1" -> ["orders-1"]
    send_cmd(
        &mut tcp,
        &StreamCommand::Route {
            correlation_id: 32,
            routing_key: "1".into(),
            super_stream: "orders".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::RouteResponse {
            correlation_id: 32,
            code: ResponseCode::Ok,
            streams: vec!["orders-1".into()],
        }
    );

    // StreamStats on empty partition returns first_chunk_id=-1, committed_chunk_id=-1
    send_cmd(
        &mut tcp,
        &StreamCommand::StreamStats {
            correlation_id: 33,
            stream: "orders-1".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::StreamStatsResponse {
            correlation_id: 33,
            code: ResponseCode::Ok,
            stats: vec![
                ("first_chunk_id".into(), -1),
                ("committed_chunk_id".into(), -1),
            ],
        }
    );

    // DeleteSuperStream removes exchange and partitions
    send_cmd(
        &mut tcp,
        &StreamCommand::DeleteSuperStream {
            correlation_id: 34,
            name: "orders".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id: 34,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Partitions {
            correlation_id: 35,
            super_stream: "orders".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PartitionsResponse {
            correlation_id: 35,
            code: ResponseCode::StreamDoesNotExist,
            streams: vec![],
        }
    );

    // Sending an oversized frame header (> 4096 bytes) must elicit Close(FrameTooLarge).
    let oversized_len = 8192u32.to_be_bytes();
    tcp.write_all(&oversized_len).await.unwrap();
    tcp.flush().await.unwrap();

    match recv_cmd(&mut tcp).await {
        StreamCommand::Close {
            closing_code: ResponseCode::FrameTooLarge,
            ..
        } => {}
        other => panic!("expected server Close(FrameTooLarge), got: {other:?}"),
    }

    // Verify encode_framed_command helper produces identical framing to frame_bytes(encode_command).
    let sample = StreamCommand::Heartbeat;
    assert_eq!(
        encode_framed_command(&sample).unwrap(),
        frame_bytes(&encode_command(&sample).unwrap()).unwrap()
    );

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn stream_per_resource_authorization_pubseq_isolation_and_delete_super_stream_safety() {
    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 0).await;

    // Create two streams as guest, plus a classic queue bound to amq.direct and a custom exchange.
    let mut admin = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut admin, "guest", "guest", "/", 1_048_576, 0).await;
    for (cid, name) in [(1, "allowed.s"), (2, "secret.s")] {
        send_cmd(
            &mut admin,
            &StreamCommand::Create {
                correlation_id: cid,
                stream: name.into(),
                arguments: vec![],
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut admin).await,
            StreamCommand::CreateResponse {
                correlation_id: cid,
                code: ResponseCode::Ok,
            }
        );
    }

    broker
        .declare_queue(None, None, "/", "victim.classic", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(
            None,
            None,
            "/",
            "victim.classic",
            "amq.direct",
            "k",
            FieldTable::new(),
        )
        .unwrap();
    broker
        .declare_exchange(
            None,
            "/",
            "custom.ex",
            ExchangeDeclareOptions {
                exchange_type: "direct".into(),
                ..Default::default()
            },
        )
        .unwrap();
    broker
        .bind_queue(
            None,
            None,
            "/",
            "victim.classic",
            "custom.ex",
            "k",
            FieldTable::new(),
        )
        .unwrap();

    // Provision a read-only user restricted to "^allowed\\..*" and a write-only user restricted to "^allowed\\..*".
    broker
        .put_user("reader", Some("rpass"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "reader".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: "^allowed\\..*".into(),
        })
        .unwrap();
    broker
        .put_user("writer", Some("wpass"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "writer".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^allowed\\..*".into(),
            read: "^$".into(),
        })
        .unwrap();

    // 1) DeleteSuperStream on built-in exchange must fail and MUST NOT delete bound classic queues.
    send_cmd(
        &mut admin,
        &StreamCommand::DeleteSuperStream {
            correlation_id: 10,
            name: "amq.direct".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut admin).await,
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id: 10,
            code: ResponseCode::AccessRefused,
        }
    );
    assert!(
        broker.get_queue_stats("/", "victim.classic").is_some(),
        "DeleteSuperStream on amq.direct must not delete bound classic queue"
    );

    // 2) Reader cannot DeclarePublisher, Subscribe to secret.s, or QueryPublisherSequence.
    let mut reader = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut reader, "reader", "rpass", "/", 1_048_576, 0).await;

    send_cmd(
        &mut reader,
        &StreamCommand::DeclarePublisher {
            correlation_id: 20,
            publisher_id: 1,
            publisher_reference: "bad-pub".into(),
            stream: "allowed.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut reader).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 20,
            code: ResponseCode::AccessRefused,
        }
    );

    send_cmd(
        &mut reader,
        &StreamCommand::Subscribe {
            correlation_id: 21,
            subscription_id: 1,
            stream: "secret.s".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut reader).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 21,
            code: ResponseCode::AccessRefused,
        }
    );

    send_cmd(
        &mut reader,
        &StreamCommand::Metadata {
            correlation_id: 22,
            streams: vec!["allowed.s".into(), "secret.s".into()],
        },
    )
    .await;
    match recv_cmd(&mut reader).await {
        StreamCommand::MetadataResponse { streams, .. } => {
            assert_eq!(streams[0].code, ResponseCode::Ok);
            assert_eq!(streams[1].code, ResponseCode::AccessRefused);
        }
        other => panic!("expected MetadataResponse, got {other:?}"),
    }

    send_cmd(
        &mut reader,
        &StreamCommand::DeleteSuperStream {
            correlation_id: 23,
            name: "custom.ex".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut reader).await,
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id: 23,
            code: ResponseCode::AccessRefused,
        }
    );
    assert!(
        broker.get_queue_stats("/", "victim.classic").is_some(),
        "unauthorized DeleteSuperStream must not delete bound queues"
    );

    // 3) Reader attempting to poison publisher deduplication sequence via StoreOffset must fail/have no effect.
    send_cmd(
        &mut reader,
        &StreamCommand::StoreOffset {
            reference: "\0__rmq_pub_seq__:legit-pub".into(),
            stream: "allowed.s".into(),
            offset: 999_999,
        },
    )
    .await;

    // 4) Writer CAN DeclarePublisher, QueryPublisherSequence (sees 0, NOT 999_999!), Publish to allowed.s,
    //    and CANNOT Subscribe to allowed.s.
    let mut writer = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut writer, "writer", "wpass", "/", 1_048_576, 0).await;

    send_cmd(
        &mut writer,
        &StreamCommand::QueryPublisherSequence {
            correlation_id: 30,
            publisher_reference: "legit-pub".into(),
            stream: "allowed.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut writer).await,
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 30,
            code: ResponseCode::Ok,
            sequence: 0,
        },
        "StoreOffset must not be able to poison publisher deduplication sequences"
    );

    send_cmd(
        &mut writer,
        &StreamCommand::Subscribe {
            correlation_id: 31,
            subscription_id: 1,
            stream: "allowed.s".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut writer).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 31,
            code: ResponseCode::AccessRefused,
        }
    );

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn heartbeat_mid_fragmented_frame_preserves_framing_and_delete_wakes_idle_subscriber() {
    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 1).await;

    let mut tcp = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut tcp, "guest", "guest", "/", 1_048_576, 1).await;

    // Send only the first 2 bytes of a Create frame, then wait >1s so the server's
    // heartbeat interval fires inside tokio::select! before the rest of the frame arrives.
    let create_bytes = encode_framed_command(&StreamCommand::Create {
        correlation_id: 90,
        stream: "frag.stream".into(),
        arguments: vec![],
    })
    .unwrap();
    tcp.write_all(&create_bytes[..2]).await.unwrap();
    tcp.flush().await.unwrap();

    // Expect the server heartbeat tick to fire while the frame is half-sent.
    let hb = recv_cmd(&mut tcp).await;
    assert_eq!(hb, StreamCommand::Heartbeat);

    // Send the remainder of the fragmented Create frame and expect an intact CreateResponse.
    tcp.write_all(&create_bytes[2..]).await.unwrap();
    tcp.flush().await.unwrap();
    let resp = loop {
        match recv_cmd(&mut tcp).await {
            StreamCommand::Heartbeat => continue,
            other => break other,
        }
    };
    assert_eq!(
        resp,
        StreamCommand::CreateResponse {
            correlation_id: 90,
            code: ResponseCode::Ok,
        },
        "heartbeat tick inside select! must not drop buffered partial frame bytes"
    );

    // Subscribe at Next on the empty stream so the subscription task parks on stream_notify.
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 91,
            subscription_id: 7,
            stream: "frag.stream".into(),
            offset: StreamOffsetSpec::Next,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    let sub_resp = loop {
        match recv_cmd(&mut tcp).await {
            StreamCommand::Heartbeat => continue,
            other => break other,
        }
    };
    assert_eq!(
        sub_resp,
        StreamCommand::SubscribeResponse {
            correlation_id: 91,
            code: ResponseCode::Ok,
        }
    );

    // Delete the stream externally: the idle subscriber must wake and emit MetadataUpdate promptly.
    broker
        .delete_queue(None, None, "/", "frag.stream", false, false, true)
        .unwrap();
    let meta_update = timeout(Duration::from_millis(800), async {
        loop {
            match recv_cmd(&mut tcp).await {
                StreamCommand::Heartbeat => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("deleting a stream must wake idle subscribers to send MetadataUpdate");
    assert_eq!(
        meta_update,
        StreamCommand::MetadataUpdate {
            code: ResponseCode::StreamNotAvailable,
            stream: "frag.stream".into(),
        }
    );

    // Recreate the stream and reuse subscription_id 7 (dead subscription must have been pruned).
    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 92,
            stream: "frag.stream".into(),
            arguments: vec![],
        },
    )
    .await;
    let recreate = loop {
        match recv_cmd(&mut tcp).await {
            StreamCommand::Heartbeat => continue,
            other => break other,
        }
    };
    assert_eq!(
        recreate,
        StreamCommand::CreateResponse {
            correlation_id: 92,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 93,
            subscription_id: 7,
            stream: "frag.stream".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    let resub = loop {
        match recv_cmd(&mut tcp).await {
            StreamCommand::Heartbeat => continue,
            other => break other,
        }
    };
    assert_eq!(
        resub,
        StreamCommand::SubscribeResponse {
            correlation_id: 93,
            code: ResponseCode::Ok,
        },
        "exited subscription_id must be reusable after stream deletion"
    );

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn stream_fixes_match_unfiltered_empty_stats_open_close_super_stream_validation_partial_eof_and_skip_tune_hb() {
    // 1) read_frame must return Err(UnexpectedEof) on truncated 2-byte length header, not Ok(None).
    let truncated: &[u8] = &[0x00, 0x00];
    let mut cursor = std::io::Cursor::new(truncated);
    assert!(
        matches!(
            read_frame(&mut cursor, 4096).await,
            Err(rustmq_proto_stream::FrameReadError::UnexpectedEof)
        ),
        "truncated length header must return UnexpectedEof, not clean EOF"
    );

    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 1).await;

    // 2) Open failure must close the TCP connection right after sending OpenResponse.
    {
        let mut bad = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut bad,
            &StreamCommand::PeerProperties {
                correlation_id: 1,
                properties: vec![],
            },
        )
        .await;
        let _ = recv_cmd(&mut bad).await;
        send_cmd(&mut bad, &StreamCommand::SaslHandshake { correlation_id: 2 }).await;
        let _ = recv_cmd(&mut bad).await;
        send_cmd(
            &mut bad,
            &StreamCommand::SaslAuthenticate {
                correlation_id: 3,
                mechanism: "PLAIN".into(),
                sasl_opaque_data: Bytes::from_static(b"\0guest\0guest"),
            },
        )
        .await;
        let _ = recv_cmd(&mut bad).await;
        // Consume server Tune.
        let _ = recv_cmd(&mut bad).await;
        send_cmd(
            &mut bad,
            &StreamCommand::Open {
                correlation_id: 4,
                virtual_host: "/nonexistent".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut bad).await,
            StreamCommand::OpenResponse {
                correlation_id: 4,
                code: ResponseCode::VirtualHostAccessFailure,
                connection_properties: vec![],
            }
        );
        let eof = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut bad, 1_048_576))
            .await
            .expect("server must close TCP connection after OpenResponse error")
            .unwrap();
        assert!(eof.is_none(), "expected clean EOF after OpenResponse error");
    }

    // 3) Skipping Tune before Open must still start server heartbeat when server heartbeat_secs=1.
    {
        let mut no_tune = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut no_tune,
            &StreamCommand::PeerProperties {
                correlation_id: 1,
                properties: vec![],
            },
        )
        .await;
        let _ = recv_cmd(&mut no_tune).await;
        send_cmd(&mut no_tune, &StreamCommand::SaslHandshake { correlation_id: 2 }).await;
        let _ = recv_cmd(&mut no_tune).await;
        send_cmd(
            &mut no_tune,
            &StreamCommand::SaslAuthenticate {
                correlation_id: 3,
                mechanism: "PLAIN".into(),
                sasl_opaque_data: Bytes::from_static(b"\0guest\0guest"),
            },
        )
        .await;
        let _ = recv_cmd(&mut no_tune).await;
        let _ = recv_cmd(&mut no_tune).await; // server Tune
        // Intentionally skip TuneResponse and go straight to Open!
        send_cmd(
            &mut no_tune,
            &StreamCommand::Open {
                correlation_id: 4,
                virtual_host: "/".into(),
            },
        )
        .await;
        assert!(matches!(
            recv_cmd(&mut no_tune).await,
            StreamCommand::OpenResponse {
                code: ResponseCode::Ok,
                ..
            }
        ));
        let hb = tokio::time::timeout(Duration::from_millis(2200), recv_cmd(&mut no_tune))
            .await
            .expect("server must send Heartbeat after Open even if client skipped Tune");
        assert_eq!(hb, StreamCommand::Heartbeat);
    }

    // 4) Empty stream stats, CreateSuperStream validation, and official "match-unfiltered" filter key.
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut tcp, "guest", "guest", "/", 1_048_576, 0).await;

    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 10,
            stream: "empty.stats.s".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 10,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::StreamStats {
            correlation_id: 11,
            stream: "empty.stats.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::StreamStatsResponse {
            correlation_id: 11,
            code: ResponseCode::Ok,
            stats: vec![
                ("first_chunk_id".into(), -1),
                ("committed_chunk_id".into(), -1),
            ],
        },
        "empty stream must return first_chunk_id=-1 and committed_chunk_id=-1"
    );

    // CreateSuperStream rejects amq. name and empty partition name without leaving an exchange behind.
    send_cmd(
        &mut tcp,
        &StreamCommand::CreateSuperStream {
            correlation_id: 12,
            name: "amq.bad".into(),
            partitions: vec!["p0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 12,
            code: ResponseCode::PreconditionFailed,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::CreateSuperStream {
            correlation_id: 13,
            name: "good.ss".into(),
            partitions: vec!["".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 13,
            code: ResponseCode::PreconditionFailed,
        }
    );
    assert!(
        broker.get_exchange("/", "good.ss").is_none(),
        "rejected CreateSuperStream must not leave partial exchange behind"
    );

    // Official "match-unfiltered"="true" property must deliver unfiltered entries alongside matching ones.
    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 14,
            publisher_id: 1,
            publisher_reference: String::new(),
            stream: "empty.stats.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 14,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: 2,
            publisher_id: 1,
            messages: vec![
                rustmq_proto_stream::PublishMessage {
                    publishing_id: 1,
                    filter_value: None,
                    data: Bytes::from_static(b"unfiltered-msg"),
                },
                rustmq_proto_stream::PublishMessage {
                    publishing_id: 2,
                    filter_value: Some("eu".into()),
                    data: Bytes::from_static(b"eu-msg"),
                },
            ],
        },
    )
    .await;
    assert!(matches!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishConfirm { .. }
    ));

    // Subscribe with official "match-unfiltered"="true" and filter.0="us" (only unfiltered-msg matches).
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 15,
            subscription_id: 1,
            stream: "empty.stats.s".into(),
            offset: StreamOffsetSpec::First,
            credit: 5,
            properties: vec![
                ("filter.0".into(), "us".into()),
                ("match-unfiltered".into(), "true".into()),
            ],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 15,
            code: ResponseCode::Ok,
        }
    );
    let delivered = tokio::time::timeout(Duration::from_secs(2), recv_cmd(&mut tcp))
        .await
        .expect("official match-unfiltered=true must deliver unfiltered chunk");
    match delivered {
        StreamCommand::Deliver { chunk, .. } => {
            let decoded = rustmq_proto_stream::decode_osiris_chunk(&chunk).unwrap();
            assert!(
                decoded
                    .entries
                    .iter()
                    .any(|e| e.as_ref() == b"unfiltered-msg")
            );
        }
        other => panic!("expected Deliver, got {other:?}"),
    }

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}
