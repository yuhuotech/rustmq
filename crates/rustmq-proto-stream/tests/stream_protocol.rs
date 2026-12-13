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
                    sub_entries: Vec::new(),
                },
                PublishMessage {
                    publishing_id: 1,
                    filter_value: None,
                    data: Bytes::from_static(b"p1"),
                    sub_entries: Vec::new(),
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
                    sub_entries: Vec::new(),
                },
                PublishMessage {
                    publishing_id: 3,
                    filter_value: None,
                    data: Bytes::from_static(b"unfiltered"),
                    sub_entries: Vec::new(),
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
            closing_code: ResponseCode::Ok.as_u16(),
            closing_reason: "bye".into(),
        },
        StreamCommand::Close {
            correlation_id: 230,
            closing_code: 0,
            closing_reason: String::new(),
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
            assert!(commands.contains(&CommandVersion {
                key: command_key::PUBLISH,
                min_version: 1,
                max_version: 2,
            }));
            assert!(commands.contains(&CommandVersion {
                key: command_key::DELIVER,
                min_version: 1,
                max_version: 1,
            }));
            assert!(commands.contains(&CommandVersion {
                key: command_key::STREAM_STATS,
                min_version: 1,
                max_version: 1,
            }));
            assert!(commands.contains(&CommandVersion {
                key: command_key::CREATE_SUPER_STREAM,
                min_version: 1,
                max_version: 1,
            }));
            assert!(commands.contains(&CommandVersion {
                key: command_key::DELETE_SUPER_STREAM,
                min_version: 1,
                max_version: 1,
            }));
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
            sub_entries: Vec::new(),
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
                sub_entries: Vec::new(),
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
                    sub_entries: Vec::new(),
                },
                PublishMessage {
                    publishing_id: 7,
                    filter_value: None,
                    data: Bytes::from_static(b"event-payload-6"),
                    sub_entries: Vec::new(),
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
                sub_entries: Vec::new(),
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
            closing_code: ResponseCode::Ok.as_u16(),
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
                sub_entries: Vec::new(),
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
            sub_entries: Vec::new(),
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
                    sub_entries: Vec::new(),
                },
                PublishMessage {
                    publishing_id: 2,
                    filter_value: Some("us".into()),
                    data: Bytes::from_static(b"us-order"),
                    sub_entries: Vec::new(),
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
            closing_code: c,
            ..
        } if c == ResponseCode::FrameTooLarge.as_u16() => {}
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
                    sub_entries: Vec::new(),
                },
                rustmq_proto_stream::PublishMessage {
                    publishing_id: 2,
                    filter_value: Some("eu".into()),
                    data: Bytes::from_static(b"eu-msg"),
                    sub_entries: Vec::new(),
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

#[test]
fn protocol_response_codes_and_version_ranges() {
    use rustmq_proto_stream::server_supported_version_range;

    let all_codes = [
        (0x01, ResponseCode::Ok),
        (0x02, ResponseCode::StreamDoesNotExist),
        (0x03, ResponseCode::SubscriptionIdAlreadyExists),
        (0x04, ResponseCode::SubscriptionIdDoesNotExist),
        (0x05, ResponseCode::StreamAlreadyExists),
        (0x06, ResponseCode::StreamNotAvailable),
        (0x07, ResponseCode::SaslMechanismNotSupported),
        (0x08, ResponseCode::AuthenticationFailure),
        (0x09, ResponseCode::SaslError),
        (0x0a, ResponseCode::SaslChallenge),
        (0x0b, ResponseCode::AuthenticationFailureLoopback),
        (0x0c, ResponseCode::VirtualHostAccessFailure),
        (0x0d, ResponseCode::UnknownFrame),
        (0x0e, ResponseCode::FrameTooLarge),
        (0x0f, ResponseCode::InternalError),
        (0x10, ResponseCode::AccessRefused),
        (0x11, ResponseCode::PreconditionFailed),
        (0x12, ResponseCode::PublisherDoesNotExist),
        (0x13, ResponseCode::NoOffset),
    ];
    for (raw, expected) in all_codes {
        assert_eq!(ResponseCode::from_u16(raw), Some(expected));
        assert_eq!(expected.as_u16(), raw);
    }
    assert_eq!(ResponseCode::from_u16(0x00), None);
    assert_eq!(ResponseCode::from_u16(0x14), None);
    assert_eq!(ResponseCode::from_u16(0xffff), None);

    assert_eq!(
        server_supported_version_range(command_key::PUBLISH),
        Some((PROTOCOL_VERSION_1, PROTOCOL_VERSION_2))
    );
    assert_eq!(
        server_supported_version_range(command_key::SUBSCRIBE),
        Some((PROTOCOL_VERSION_1, PROTOCOL_VERSION_1))
    );
    assert_eq!(server_supported_version_range(0x9999), None);
}

#[test]
fn osiris_chunk_error_paths_and_boundaries() {
    use rustmq_proto_stream::OSIRIS_SUB_BATCH_FLAG;
    use rustmq_proto_stream::chunk::select_chunk_entry_count;

    // Empty entries rejected by encode_osiris_chunk; select/pack return 0 / None.
    assert!(encode_osiris_chunk(0, 0, DEFAULT_OSIRIS_EPOCH, &[]).is_err());
    assert_eq!(select_chunk_entry_count(&[], Some(1024)), 0);
    assert!(
        pack_stream_entries_into_chunk(&[], Some(1024))
            .unwrap()
            .is_none()
    );

    // Non-contiguous offsets stop packing at the gap.
    let gapped = vec![
        StreamEntry {
            offset: 5,
            timestamp_ms: 100,
            properties: BasicProperties::default(),
            body: Bytes::from_static(b"a"),
        },
        StreamEntry {
            offset: 8,
            timestamp_ms: 101,
            properties: BasicProperties::default(),
            body: Bytes::from_static(b"b"),
        },
    ];
    assert_eq!(select_chunk_entry_count(&gapped, None), 1);

    // Entry count is capped at u16::MAX.
    let oversized_count: Vec<StreamEntry> = (0..=u64::from(u16::MAX))
        .map(|i| StreamEntry {
            offset: i,
            timestamp_ms: 1,
            properties: BasicProperties::default(),
            body: Bytes::new(),
        })
        .collect();
    assert_eq!(
        select_chunk_entry_count(&oversized_count, None),
        usize::from(u16::MAX)
    );

    // Helper to build a raw Osiris chunk with valid CRC over custom data section.
    let build_raw_chunk = |magic: u8,
                           ctype: u8,
                           num_entries: u16,
                           data_len_override: Option<u32>,
                           trailer_len: u32,
                           data_section: &[u8]| {
        let mut buf = BytesMut::with_capacity(OSIRIS_HEADER_LEN + data_section.len());
        buf.put_u8(magic);
        buf.put_u8(ctype);
        buf.put_u16(num_entries);
        buf.put_u32(u32::from(num_entries));
        buf.put_i64(1_700_000_000_000);
        buf.put_u64(DEFAULT_OSIRIS_EPOCH);
        buf.put_u64(0);
        buf.put_u32(crc32fast::hash(data_section));
        buf.put_u32(data_len_override.unwrap_or(data_section.len() as u32));
        buf.put_u32(trailer_len);
        buf.put_u32(0);
        buf.put_slice(data_section);
        buf.freeze()
    };

    // 1. Truncated header (< 48 bytes)
    assert!(
        decode_osiris_chunk(&[0u8; 10])
            .unwrap_err()
            .to_string()
            .contains("truncated Osiris chunk header")
    );

    // 2. Unsupported magic_version
    let bad_magic = build_raw_chunk(0x40, OSIRIS_CHUNK_TYPE_USER, 0, None, 0, &[]);
    assert!(
        decode_osiris_chunk(&bad_magic)
            .unwrap_err()
            .to_string()
            .contains("magic_version")
    );

    // 3. Unsupported chunk_type
    let bad_type = build_raw_chunk(OSIRIS_MAGIC_VERSION, 0x01, 0, None, 0, &[]);
    assert!(
        decode_osiris_chunk(&bad_type)
            .unwrap_err()
            .to_string()
            .contains("chunk_type")
    );

    // 4. Truncated payload (declared data_length > available bytes)
    let trunc_payload = build_raw_chunk(
        OSIRIS_MAGIC_VERSION,
        OSIRIS_CHUNK_TYPE_USER,
        1,
        Some(100),
        0,
        &[0, 0, 0, 1, b'x'],
    );
    assert!(
        decode_osiris_chunk(&trunc_payload)
            .unwrap_err()
            .to_string()
            .contains("truncated Osiris chunk payload")
    );

    // 5. Truncated trailer (total_end > raw.len())
    let trunc_trailer = build_raw_chunk(
        OSIRIS_MAGIC_VERSION,
        OSIRIS_CHUNK_TYPE_USER,
        0,
        Some(0),
        16,
        &[],
    );
    assert!(
        decode_osiris_chunk(&trunc_trailer)
            .unwrap_err()
            .to_string()
            .contains("truncated Osiris chunk payload")
    );

    // 6. Truncated entry length prefix (< 4 bytes left for entry)
    let trunc_len_prefix = build_raw_chunk(
        OSIRIS_MAGIC_VERSION,
        OSIRIS_CHUNK_TYPE_USER,
        1,
        None,
        0,
        &[0x00, 0x01],
    );
    assert!(
        decode_osiris_chunk(&trunc_len_prefix)
            .unwrap_err()
            .to_string()
            .contains("truncated Osiris entry length prefix")
    );

    // 7. Sub-batch flag set on entry length
    let mut sub_batch_data = BytesMut::new();
    sub_batch_data.put_u32(OSIRIS_SUB_BATCH_FLAG | 4);
    sub_batch_data.put_slice(b"test");
    let sub_batch = build_raw_chunk(
        OSIRIS_MAGIC_VERSION,
        OSIRIS_CHUNK_TYPE_USER,
        1,
        None,
        0,
        &sub_batch_data,
    );
    assert!(
        decode_osiris_chunk(&sub_batch)
            .unwrap_err()
            .to_string()
            .contains("sub-entry")
    );

    // 8. Truncated entry payload (entry claims 20 bytes, only 3 available)
    let mut trunc_entry_data = BytesMut::new();
    trunc_entry_data.put_u32(20);
    trunc_entry_data.put_slice(b"abc");
    let trunc_entry = build_raw_chunk(
        OSIRIS_MAGIC_VERSION,
        OSIRIS_CHUNK_TYPE_USER,
        1,
        None,
        0,
        &trunc_entry_data,
    );
    assert!(
        decode_osiris_chunk(&trunc_entry)
            .unwrap_err()
            .to_string()
            .contains("truncated Osiris entry payload")
    );

    // 9. Trailing unread bytes in data section
    let mut trailing_data = BytesMut::new();
    trailing_data.put_u32(2);
    trailing_data.put_slice(b"hi");
    trailing_data.put_u8(0xff);
    let trailing = build_raw_chunk(
        OSIRIS_MAGIC_VERSION,
        OSIRIS_CHUNK_TYPE_USER,
        1,
        None,
        0,
        &trailing_data,
    );
    assert!(
        decode_osiris_chunk(&trailing)
            .unwrap_err()
            .to_string()
            .contains("trailing bytes")
    );
}

#[tokio::test]
async fn codec_frame_readers_wire_errors_and_edge_variants() {
    use rustmq_proto_stream::codec::read_frame_buffered;
    use rustmq_proto_stream::{FrameReadError, HARD_FRAME_SIZE_CAP, WireReader, WireWriter};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, ReadBuf};

    // FrameReadError Display formatting for all 3 variants.
    assert!(
        FrameReadError::TooLarge { size: 100, max: 50 }
            .to_string()
            .contains("100")
    );
    assert!(
        FrameReadError::UnexpectedEof
            .to_string()
            .contains("unexpected EOF")
    );
    assert!(
        FrameReadError::Io(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe"))
            .to_string()
            .contains("I/O error")
    );

    // Custom AsyncRead that yields first byte then returns BrokenPipe to hit read_exact Io branch.
    struct FailAfterOneByte(bool);
    impl AsyncRead for FailAfterOneByte {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if !self.0 {
                self.0 = true;
                buf.put_slice(&[0x00]);
                Poll::Ready(Ok(()))
            } else {
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "injected io failure",
                )))
            }
        }
    }
    let mut failing = FailAfterOneByte(false);
    assert!(matches!(
        read_frame(&mut failing, 1024).await,
        Err(FrameReadError::Io(_))
    ));

    // read_frame: max_frame_size == 0 uses HARD_FRAME_SIZE_CAP, empty payload (size == 0), TooLarge, truncated payload.
    let empty_frame = frame_bytes(&[]).unwrap();
    let mut c = std::io::Cursor::new(empty_frame);
    assert_eq!(read_frame(&mut c, 0).await.unwrap(), Some(Bytes::new()));

    let mut oversized_hdr = BytesMut::new();
    oversized_hdr.put_u32(HARD_FRAME_SIZE_CAP + 1);
    let mut c = std::io::Cursor::new(oversized_hdr.freeze());
    assert!(matches!(
        read_frame(&mut c, 0).await,
        Err(FrameReadError::TooLarge { .. })
    ));

    let mut small_cap_hdr = BytesMut::new();
    small_cap_hdr.put_u32(64);
    let mut c = std::io::Cursor::new(small_cap_hdr.freeze());
    assert!(matches!(
        read_frame(&mut c, 32).await,
        Err(FrameReadError::TooLarge { size: 64, max: 32 })
    ));

    let mut trunc_payload = BytesMut::new();
    trunc_payload.put_u32(10);
    trunc_payload.put_slice(b"abc");
    let mut c = std::io::Cursor::new(trunc_payload.freeze());
    assert!(matches!(
        read_frame(&mut c, 1024).await,
        Err(FrameReadError::UnexpectedEof)
    ));

    // read_frame_buffered: max_frame_size == 0, incremental reserve on small buffer, clean EOF, and truncated EOF.
    struct ChunkedReader {
        data: Vec<u8>,
        pos: usize,
        step: usize,
    }
    impl AsyncRead for ChunkedReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if self.pos >= self.data.len() {
                return Poll::Ready(Ok(()));
            }
            let take = (self.data.len() - self.pos).min(self.step).min(buf.remaining());
            buf.put_slice(&self.data[self.pos..self.pos + take]);
            self.pos += take;
            Poll::Ready(Ok(()))
        }
    }

    let payload = vec![0xab; 512];
    let framed = frame_bytes(&payload).unwrap();
    let mut reader = ChunkedReader {
        data: framed.to_vec(),
        pos: 0,
        step: 7,
    };
    let mut buf = BytesMut::with_capacity(8);
    let got = read_frame_buffered(&mut reader, &mut buf, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(read_frame_buffered(&mut reader, &mut buf, 0).await.unwrap(), None);

    // Truncated EOF in read_frame_buffered.
    let mut trunc_reader = std::io::Cursor::new(vec![0x00, 0x00, 0x00, 0x10, 0x01, 0x02]);
    let mut buf2 = BytesMut::new();
    assert!(matches!(
        read_frame_buffered(&mut trunc_reader, &mut buf2, 1024).await,
        Err(FrameReadError::UnexpectedEof)
    ));

    // WireReader / WireWriter edge cases.
    let mut r = WireReader::new(Bytes::from_static(&[0x01]));
    assert!(r.read_u32().is_err());

    let mut w = WireWriter::with_capacity(32);
    w.write_u16((-2i16) as u16);
    let mut r = WireReader::new(w.into_bytes());
    assert!(r.read_nullable_string().is_err());

    // read_bytes: -1 (null -> empty), -2 (invalid negative), truncated.
    let mut b = BytesMut::new();
    b.put_i32(-1);
    let mut r = WireReader::new(b.freeze());
    assert_eq!(r.read_bytes().unwrap(), Bytes::new());

    let mut b = BytesMut::new();
    b.put_i32(-2);
    let mut r = WireReader::new(b.freeze());
    assert!(r.read_bytes().is_err());

    let mut b = BytesMut::new();
    b.put_i32(10);
    b.put_slice(b"short");
    let mut r = WireReader::new(b.freeze());
    assert!(r.read_bytes().is_err());

    // read_u32_bytes truncated.
    let mut b = BytesMut::new();
    b.put_u32(10);
    b.put_slice(b"xy");
    let mut r = WireReader::new(b.freeze());
    assert!(r.read_u32_bytes().is_err());

    // read_response_code unknown code.
    let mut b = BytesMut::new();
    b.put_u16(0x9999);
    let mut r = WireReader::new(b.freeze());
    assert!(r.read_response_code().is_err());

    // write_offset_spec / read_offset_spec including Last and invalid kind.
    let mut w = WireWriter::with_capacity(16);
    w.write_offset_spec(StreamOffsetSpec::Last);
    w.write_u16(0x00ff);
    let mut r = WireReader::new(w.into_bytes());
    assert_eq!(r.read_offset_spec().unwrap(), StreamOffsetSpec::Last);
    assert!(r.read_offset_spec().is_err());

    // Encode/decode edge commands: MetadataResponse with replicas, SaslAuthenticateResponse with opaque data,
    // Unknown command, and Subscribe with omitted trailing properties (Go client wire layout).
    let edge_cmds = vec![
        StreamCommand::MetadataResponse {
            correlation_id: 99,
            brokers: vec![BrokerInfo {
                reference: 0,
                host: "127.0.0.1".into(),
                port: 5552,
            }],
            streams: vec![StreamMetadata {
                stream: "rep.s".into(),
                code: ResponseCode::Ok,
                leader_ref: 0,
                replica_refs: vec![1, 2],
            }],
        },
        StreamCommand::SaslAuthenticateResponse {
            correlation_id: 100,
            code: ResponseCode::SaslChallenge,
            sasl_opaque_data: Some(Bytes::from_static(b"challenge-bytes")),
        },
        StreamCommand::Unknown {
            key: 0x00fe,
            version: 1,
        },
    ];
    for cmd in edge_cmds {
        let encoded = encode_command(&cmd).unwrap();
        let decoded = decode_command(encoded).unwrap();
        assert_eq!(decoded, cmd);
    }

    // Subscribe wire frame omitting trailing properties count (remaining() == 0).
    let mut w = WireWriter::with_capacity(32);
    w.write_header(command_key::SUBSCRIBE, PROTOCOL_VERSION_1);
    w.write_u32(77);
    w.write_u8(3);
    w.write_string("no-props.s").unwrap();
    w.write_offset_spec(StreamOffsetSpec::Last);
    w.write_u16(4);
    let sub_cmd = decode_command(w.into_bytes()).unwrap();
    assert_eq!(
        sub_cmd,
        StreamCommand::Subscribe {
            correlation_id: 77,
            subscription_id: 3,
            stream: "no-props.s".into(),
            offset: StreamOffsetSpec::Last,
            credit: 4,
            properties: vec![],
        }
    );
}

#[tokio::test]
async fn live_tcp_pre_open_access_refused_auth_lockout_and_protocol_errors() {
    // Verify StreamServerConfig::default() values.
    let default_cfg = StreamServerConfig::default();
    assert_eq!(default_cfg.advertise_host, "127.0.0.1");
    assert_eq!(default_cfg.advertise_port, 5552);

    let dir = tempdir().unwrap();
    let (addr, _storage, _broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 0, 0).await;

    // 1. Open before SaslAuthenticate returns AuthenticationFailure and closes connection.
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut tcp,
            &StreamCommand::Open {
                correlation_id: 1,
                virtual_host: "/".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::OpenResponse {
                correlation_id: 1,
                code: ResponseCode::AuthenticationFailure,
                connection_properties: vec![],
            }
        );
        let eof = timeout(Duration::from_secs(2), read_frame(&mut tcp, 1_048_576))
            .await
            .unwrap()
            .unwrap();
        assert!(eof.is_none());
    }

    // 2. SASL PLAIN edge cases (extra NUL, mismatched authzid) + 5 consecutive auth failures close connection.
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut tcp,
            &StreamCommand::SaslAuthenticate {
                correlation_id: 1,
                mechanism: "PLAIN".into(),
                sasl_opaque_data: Bytes::from_static(b"\0guest\0guest\0extra"),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::SaslAuthenticateResponse {
                correlation_id: 1,
                code: ResponseCode::SaslError,
                sasl_opaque_data: None,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::SaslAuthenticate {
                correlation_id: 2,
                mechanism: "PLAIN".into(),
                sasl_opaque_data: Bytes::from_static(b"other\0guest\0guest"),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::SaslAuthenticateResponse {
                correlation_id: 2,
                code: ResponseCode::AuthenticationFailure,
                sasl_opaque_data: None,
            }
        );

        // Preceding 2 malformed/authzid SASL failures + 3 bad-password attempts = 5 total -> lockout.
        for attempt in 1..=3u32 {
            send_cmd(
                &mut tcp,
                &StreamCommand::SaslAuthenticate {
                    correlation_id: 10 + attempt,
                    mechanism: "PLAIN".into(),
                    sasl_opaque_data: Bytes::from_static(b"\0guest\0badpass"),
                },
            )
            .await;
            assert_eq!(
                recv_cmd(&mut tcp).await,
                StreamCommand::SaslAuthenticateResponse {
                    correlation_id: 10 + attempt,
                    code: ResponseCode::AuthenticationFailure,
                    sasl_opaque_data: None,
                }
            );
        }
        let eof = timeout(Duration::from_secs(2), read_frame(&mut tcp, 1_048_576))
            .await
            .unwrap()
            .unwrap();
        assert!(eof.is_none(), "connection must close after 5 total failed auths");
    }

    // 3. Authenticated but BEFORE Open (vhost == None): all vhost-scoped commands return AccessRefused.
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut tcp,
            &StreamCommand::SaslAuthenticate {
                correlation_id: 1,
                mechanism: "PLAIN".into(),
                sasl_opaque_data: Bytes::from_static(b"\0guest\0guest"),
            },
        )
        .await;
        let _ = recv_cmd(&mut tcp).await;
        let _ = recv_cmd(&mut tcp).await; // server Tune

        // Client sending Tune command (not just TuneResponse) is accepted with server frame_max==0.
        send_cmd(
            &mut tcp,
            &StreamCommand::Tune {
                frame_max: 0,
                heartbeat: 0,
            },
        )
        .await;

        send_cmd(
            &mut tcp,
            &StreamCommand::Create {
                correlation_id: 2,
                stream: "pre.s".into(),
                arguments: vec![],
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::CreateResponse {
                correlation_id: 2,
                code: ResponseCode::AccessRefused,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::Delete {
                correlation_id: 3,
                stream: "pre.s".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::DeleteResponse {
                correlation_id: 3,
                code: ResponseCode::AccessRefused,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::Metadata {
                correlation_id: 4,
                streams: vec!["pre.s".into()],
            },
        )
        .await;
        match recv_cmd(&mut tcp).await {
            StreamCommand::MetadataResponse { streams, .. } => {
                assert_eq!(streams[0].code, ResponseCode::AccessRefused);
            }
            other => panic!("unexpected MetadataResponse: {other:?}"),
        }

        send_cmd(
            &mut tcp,
            &StreamCommand::DeclarePublisher {
                correlation_id: 5,
                publisher_id: 1,
                publisher_reference: String::new(),
                stream: "pre.s".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::DeclarePublisherResponse {
                correlation_id: 5,
                code: ResponseCode::AccessRefused,
            }
        );

        // Publish with empty messages is a no-op; non-empty returns PublishError(AccessRefused).
        send_cmd(
            &mut tcp,
            &StreamCommand::Publish {
                version: PROTOCOL_VERSION_1,
                publisher_id: 1,
                messages: vec![],
            },
        )
        .await;
        send_cmd(
            &mut tcp,
            &StreamCommand::Publish {
                version: PROTOCOL_VERSION_1,
                publisher_id: 1,
                messages: vec![PublishMessage {
                    publishing_id: 1,
                    filter_value: None,
                    data: Bytes::from_static(b"x"),
                    sub_entries: Vec::new(),
                }],
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::PublishError {
                publisher_id: 1,
                errors: vec![PublishErrorEntry {
                    publishing_id: 1,
                    code: ResponseCode::AccessRefused,
                }],
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::QueryPublisherSequence {
                correlation_id: 6,
                publisher_reference: "p".into(),
                stream: "pre.s".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::QueryPublisherSequenceResponse {
                correlation_id: 6,
                code: ResponseCode::AccessRefused,
                sequence: 0,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::DeletePublisher {
                correlation_id: 7,
                publisher_id: 1,
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::DeletePublisherResponse {
                correlation_id: 7,
                code: ResponseCode::AccessRefused,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::Subscribe {
                correlation_id: 8,
                subscription_id: 1,
                stream: "pre.s".into(),
                offset: StreamOffsetSpec::First,
                credit: 1,
                properties: vec![],
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::SubscribeResponse {
                correlation_id: 8,
                code: ResponseCode::AccessRefused,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::Unsubscribe {
                correlation_id: 9,
                subscription_id: 1,
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::UnsubscribeResponse {
                correlation_id: 9,
                code: ResponseCode::AccessRefused,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::QueryOffset {
                correlation_id: 10,
                reference: "r".into(),
                stream: "pre.s".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::QueryOffsetResponse {
                correlation_id: 10,
                code: ResponseCode::AccessRefused,
                offset: 0,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::Route {
                correlation_id: 11,
                routing_key: "0".into(),
                super_stream: "ss".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::RouteResponse {
                correlation_id: 11,
                code: ResponseCode::AccessRefused,
                streams: vec![],
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::Partitions {
                correlation_id: 12,
                super_stream: "ss".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::PartitionsResponse {
                correlation_id: 12,
                code: ResponseCode::AccessRefused,
                streams: vec![],
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::StreamStats {
                correlation_id: 13,
                stream: "pre.s".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::StreamStatsResponse {
                correlation_id: 13,
                code: ResponseCode::AccessRefused,
                stats: vec![],
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::CreateSuperStream {
                correlation_id: 14,
                name: "ss".into(),
                partitions: vec!["p0".into()],
                binding_keys: vec!["0".into()],
                arguments: vec![],
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::CreateSuperStreamResponse {
                correlation_id: 14,
                code: ResponseCode::AccessRefused,
            }
        );

        send_cmd(
            &mut tcp,
            &StreamCommand::DeleteSuperStream {
                correlation_id: 15,
                name: "ss".into(),
            },
        )
        .await;
        assert_eq!(
            recv_cmd(&mut tcp).await,
            StreamCommand::DeleteSuperStreamResponse {
                correlation_id: 15,
                code: ResponseCode::AccessRefused,
            }
        );

        // Client sending CloseResponse closes cleanly.
        send_cmd(
            &mut tcp,
            &StreamCommand::CloseResponse {
                correlation_id: 0,
                code: ResponseCode::Ok,
            },
        )
        .await;
        let eof = timeout(Duration::from_secs(2), read_frame(&mut tcp, 1_048_576))
            .await
            .unwrap()
            .unwrap();
        assert!(eof.is_none());
    }

    // 4. Unknown command -> Close(UnknownFrame).
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut tcp,
            &StreamCommand::Unknown {
                key: 0x00fe,
                version: 1,
            },
        )
        .await;
        assert!(matches!(
            recv_cmd(&mut tcp).await,
            StreamCommand::Close {
                closing_code: c,
                ..
            } if c == ResponseCode::UnknownFrame.as_u16()
        ));
    }

    // 5. Server-only command sent by client (Deliver) -> Close(UnknownFrame).
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut tcp,
            &StreamCommand::Deliver {
                subscription_id: 1,
                chunk: Bytes::from_static(b"bad"),
            },
        )
        .await;
        assert!(matches!(
            recv_cmd(&mut tcp).await,
            StreamCommand::Close {
                closing_code: c,
                ..
            } if c == ResponseCode::UnknownFrame.as_u16()
        ));
    }

    // 6. Malformed/truncated command payload -> Close(UnknownFrame).
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        write_frame(&mut tcp, &[0x00, 0x01]).await.unwrap();
        assert!(matches!(
            recv_cmd(&mut tcp).await,
            StreamCommand::Close {
                closing_code: c,
                ..
            } if c == ResponseCode::UnknownFrame.as_u16()
        ));
    }

    // 7. Client closes mid-frame -> server cleanly handles UnexpectedEof.
    {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        tcp.write_all(&[0x00, 0x00, 0x00, 0x20, 0x01]).await.unwrap();
        tcp.flush().await.unwrap();
        drop(tcp);
    }

    // 8. Graceful server shutdown notifies active connection with Close("Server shutting down").
    let mut active = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut active, "guest", "guest", "/", 0, 0).await;
    let _ = shutdown_tx.send(true);
    assert!(matches!(
        recv_cmd(&mut active).await,
        StreamCommand::Close {
            closing_code: c,
            ..
        } if c == ResponseCode::Ok.as_u16()
    ));
    server_handle.await.unwrap();
}

#[tokio::test]
async fn live_tcp_stream_edge_cases_arguments_errors_and_permissions() {
    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 0, 0).await;

    // Declare a classic queue so Metadata and DeleteSuperStream non-stream checks can be tested.
    broker
        .declare_queue(None, None, "/", "classic.q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .declare_exchange(
            None,
            "/",
            "mixed.ss",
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
            "classic.q",
            "mixed.ss",
            "0",
            FieldTable::new(),
        )
        .unwrap();

    let mut tcp = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut tcp, "guest", "guest", "/", 0, 0).await;

    // Create errors: empty name, bad x-queue-type, invalid numeric arg.
    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 1,
            stream: String::new(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 1,
            code: ResponseCode::PreconditionFailed,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 2,
            stream: "bad.type".into(),
            arguments: vec![("x-queue-type".into(), "classic".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 2,
            code: ResponseCode::PreconditionFailed,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 3,
            stream: "bad.num".into(),
            arguments: vec![("max-length-bytes".into(), "0".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 3,
            code: ResponseCode::PreconditionFailed,
        }
    );

    // Create with all recognized stream argument keys.
    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 4,
            stream: "args.s".into(),
            arguments: vec![
                ("x-queue-type".into(), "stream".into()),
                ("max-length-bytes".into(), "1048576".into()),
                ("max-age".into(), "1h".into()),
                ("stream-max-segment-size-bytes".into(), "65536".into()),
                ("initial-cluster-size".into(), "1".into()),
                ("queue-leader-locator".into(), "balanced".into()),
                ("x-custom-tag".into(), "v1".into()),
            ],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 4,
            code: ResponseCode::Ok,
        }
    );

    // Re-creating existing stream with mismatched arguments -> PreconditionFailed.
    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 5,
            stream: "args.s".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 5,
            code: ResponseCode::PreconditionFailed,
        }
    );

    // Metadata on a classic queue returns StreamNotAvailable.
    send_cmd(
        &mut tcp,
        &StreamCommand::Metadata {
            correlation_id: 6,
            streams: vec!["classic.q".into()],
        },
    )
    .await;
    match recv_cmd(&mut tcp).await {
        StreamCommand::MetadataResponse { streams, .. } => {
            assert_eq!(streams[0].code, ResponseCode::StreamNotAvailable);
        }
        other => panic!("unexpected MetadataResponse: {other:?}"),
    }

    // Delete non-existent stream -> StreamDoesNotExist.
    send_cmd(
        &mut tcp,
        &StreamCommand::Delete {
            correlation_id: 7,
            stream: "no.such.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeleteResponse {
            correlation_id: 7,
            code: ResponseCode::StreamDoesNotExist,
        }
    );

    // DeclarePublisher errors: missing stream, duplicate publisher_id.
    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 8,
            publisher_id: 1,
            publisher_reference: "p1".into(),
            stream: "no.such.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 8,
            code: ResponseCode::StreamDoesNotExist,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 9,
            publisher_id: 1,
            publisher_reference: "named-p".into(),
            stream: "args.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 9,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 10,
            publisher_id: 1,
            publisher_reference: "dup".into(),
            stream: "args.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 10,
            code: ResponseCode::PreconditionFailed,
        }
    );
    // Also declare unnamed publisher #2 on args.s.
    send_cmd(
        &mut tcp,
        &StreamCommand::DeclarePublisher {
            correlation_id: 11,
            publisher_id: 2,
            publisher_reference: String::new(),
            stream: "args.s".into(),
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

    // Publish 2 messages to verify non-empty StreamStats and Offset::Last delivery with unbounded frame_max.
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![
                PublishMessage {
                    publishing_id: 1,
                    filter_value: None,
                    data: Bytes::from_static(b"msg-0"),
                    sub_entries: Vec::new(),
                },
                PublishMessage {
                    publishing_id: 2,
                    filter_value: None,
                    data: Bytes::from_static(b"msg-1"),
                    sub_entries: Vec::new(),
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

    // Non-empty StreamStats returns first_chunk_id=0, committed_chunk_id=1.
    send_cmd(
        &mut tcp,
        &StreamCommand::StreamStats {
            correlation_id: 12,
            stream: "args.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::StreamStatsResponse {
            correlation_id: 12,
            code: ResponseCode::Ok,
            stats: vec![
                ("first_chunk_id".into(), 0),
                ("committed_chunk_id".into(), 1),
            ],
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::StreamStats {
            correlation_id: 13,
            stream: "no.such.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::StreamStatsResponse {
            correlation_id: 13,
            code: ResponseCode::StreamDoesNotExist,
            stats: vec![],
        }
    );

    // QueryPublisherSequence with empty reference (existing + missing) and named on missing stream.
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryPublisherSequence {
            correlation_id: 14,
            publisher_reference: String::new(),
            stream: "args.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 14,
            code: ResponseCode::Ok,
            sequence: 0,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryPublisherSequence {
            correlation_id: 15,
            publisher_reference: String::new(),
            stream: "no.such.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 15,
            code: ResponseCode::StreamDoesNotExist,
            sequence: 0,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryPublisherSequence {
            correlation_id: 16,
            publisher_reference: "named-p".into(),
            stream: "no.such.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 16,
            code: ResponseCode::StreamDoesNotExist,
            sequence: 0,
        }
    );

    // DeletePublisher unknown id -> PublisherDoesNotExist.
    send_cmd(
        &mut tcp,
        &StreamCommand::DeletePublisher {
            correlation_id: 17,
            publisher_id: 99,
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeletePublisherResponse {
            correlation_id: 17,
            code: ResponseCode::PublisherDoesNotExist,
        }
    );

    // Subscribe edge cases: Offset::Last (with frame_max==0), duplicate subscription_id, missing stream.
    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 18,
            subscription_id: 1,
            stream: "args.s".into(),
            offset: StreamOffsetSpec::Last,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 18,
            code: ResponseCode::Ok,
        }
    );
    assert!(matches!(
        recv_cmd(&mut tcp).await,
        StreamCommand::Deliver {
            subscription_id: 1,
            ..
        }
    ));

    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 19,
            subscription_id: 1,
            stream: "args.s".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 19,
            code: ResponseCode::SubscriptionIdAlreadyExists,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::Subscribe {
            correlation_id: 20,
            subscription_id: 2,
            stream: "no.such.stream".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 20,
            code: ResponseCode::StreamDoesNotExist,
        }
    );

    // Unsubscribe unknown subscription_id -> SubscriptionIdDoesNotExist.
    send_cmd(
        &mut tcp,
        &StreamCommand::Unsubscribe {
            correlation_id: 21,
            subscription_id: 77,
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::UnsubscribeResponse {
            correlation_id: 21,
            code: ResponseCode::SubscriptionIdDoesNotExist,
        }
    );

    // QueryOffset / StoreOffset on missing stream.
    send_cmd(
        &mut tcp,
        &StreamCommand::StoreOffset {
            reference: "ref".into(),
            stream: "no.such.stream".into(),
            offset: 1,
        },
    )
    .await;
    send_cmd(
        &mut tcp,
        &StreamCommand::QueryOffset {
            correlation_id: 22,
            reference: "ref".into(),
            stream: "no.such.stream".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::QueryOffsetResponse {
            correlation_id: 22,
            code: ResponseCode::StreamDoesNotExist,
            offset: 0,
        }
    );

    // Delete stream externally: paused subscription emits MetadataUpdate(StreamNotAvailable),
    // and publishing on both named (#1) and unnamed (#2) publishers returns PublishError.
    broker
        .delete_queue(None, None, "/", "args.s", false, false, true)
        .unwrap();
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![PublishMessage {
                publishing_id: 3,
                filter_value: None,
                data: Bytes::from_static(b"gone-named"),
                sub_entries: Vec::new(),
            }],
        },
    )
    .await;
    let first_reply = recv_cmd(&mut tcp).await;
    let pub_err_1 = match first_reply {
        StreamCommand::MetadataUpdate {
            code: ResponseCode::StreamNotAvailable,
            stream,
        } if stream == "args.s" => recv_cmd(&mut tcp).await,
        other => other,
    };
    assert_eq!(
        pub_err_1,
        StreamCommand::PublishError {
            publisher_id: 1,
            errors: vec![PublishErrorEntry {
                publishing_id: 3,
                code: ResponseCode::StreamDoesNotExist,
            }],
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 2,
            messages: vec![PublishMessage {
                publishing_id: 4,
                filter_value: None,
                data: Bytes::from_static(b"gone-unnamed"),
                sub_entries: Vec::new(),
            }],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::PublishError {
            publisher_id: 2,
            errors: vec![PublishErrorEntry {
                publishing_id: 4,
                code: ResponseCode::StreamDoesNotExist,
            }],
        }
    );

    // Route on missing super stream, CreateSuperStream bad args + duplicate, DeleteSuperStream missing + classic bound queue.
    send_cmd(
        &mut tcp,
        &StreamCommand::Route {
            correlation_id: 23,
            routing_key: "0".into(),
            super_stream: "missing.ss".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::RouteResponse {
            correlation_id: 23,
            code: ResponseCode::StreamDoesNotExist,
            streams: vec![],
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::CreateSuperStream {
            correlation_id: 24,
            name: "dup.ss".into(),
            partitions: vec!["dup-0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![("max-length-bytes".into(), "not-a-number".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 24,
            code: ResponseCode::PreconditionFailed,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::CreateSuperStream {
            correlation_id: 25,
            name: "dup.ss".into(),
            partitions: vec!["dup-0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 25,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut tcp,
        &StreamCommand::CreateSuperStream {
            correlation_id: 26,
            name: "dup.ss".into(),
            partitions: vec!["dup-0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 26,
            code: ResponseCode::StreamAlreadyExists,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::DeleteSuperStream {
            correlation_id: 27,
            name: "missing.ss".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id: 27,
            code: ResponseCode::StreamDoesNotExist,
        }
    );

    send_cmd(
        &mut tcp,
        &StreamCommand::DeleteSuperStream {
            correlation_id: 28,
            name: "mixed.ss".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id: 28,
            code: ResponseCode::PreconditionFailed,
        }
    );

    // Fine-grained permission denials on Create/Delete/QueryOffset/QueryPublisherSequence/Route/Partitions/StreamStats/StoreOffset/Publish/SuperStream.
    broker
        .put_user("limited", Some("lpass"), None, Vec::new())
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "limited".into(),
            vhost: "/".into(),
            configure: "^only-ss$".into(),
            write: "^writable\\.s$".into(),
            read: "^$".into(),
        })
        .unwrap();
    send_cmd(
        &mut tcp,
        &StreamCommand::Create {
            correlation_id: 29,
            stream: "writable.s".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut tcp).await,
        StreamCommand::CreateResponse {
            correlation_id: 29,
            code: ResponseCode::Ok,
        }
    );

    let mut lim = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut lim, "limited", "lpass", "/", 1_048_576, 0).await;

    // DeclarePublisher succeeds while write permission exists, then revoke write permission -> Publish returns AccessRefused.
    send_cmd(
        &mut lim,
        &StreamCommand::DeclarePublisher {
            correlation_id: 30,
            publisher_id: 1,
            publisher_reference: "p".into(),
            stream: "writable.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 30,
            code: ResponseCode::Ok,
        }
    );
    broker
        .set_permission(PermissionMeta {
            user: "limited".into(),
            vhost: "/".into(),
            configure: "^only-ss$".into(),
            write: "^$".into(),
            read: "^$".into(),
        })
        .unwrap();
    send_cmd(
        &mut lim,
        &StreamCommand::Publish {
            version: PROTOCOL_VERSION_1,
            publisher_id: 1,
            messages: vec![PublishMessage {
                publishing_id: 1,
                filter_value: None,
                data: Bytes::from_static(b"revoked"),
                sub_entries: Vec::new(),
            }],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::PublishError {
            publisher_id: 1,
            errors: vec![PublishErrorEntry {
                publishing_id: 1,
                code: ResponseCode::AccessRefused,
            }],
        }
    );

    // Denied Create, Delete, QueryPublisherSequence, QueryOffset, StoreOffset, Route, Partitions, StreamStats.
    send_cmd(
        &mut lim,
        &StreamCommand::Create {
            correlation_id: 31,
            stream: "denied.s".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::CreateResponse {
            correlation_id: 31,
            code: ResponseCode::AccessRefused,
        }
    );
    send_cmd(
        &mut lim,
        &StreamCommand::Delete {
            correlation_id: 32,
            stream: "writable.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::DeleteResponse {
            correlation_id: 32,
            code: ResponseCode::AccessRefused,
        }
    );
    send_cmd(
        &mut lim,
        &StreamCommand::QueryPublisherSequence {
            correlation_id: 33,
            publisher_reference: "p".into(),
            stream: "writable.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::QueryPublisherSequenceResponse {
            correlation_id: 33,
            code: ResponseCode::AccessRefused,
            sequence: 0,
        }
    );
    send_cmd(
        &mut lim,
        &StreamCommand::StoreOffset {
            reference: "r".into(),
            stream: "writable.s".into(),
            offset: 1,
        },
    )
    .await;
    send_cmd(
        &mut lim,
        &StreamCommand::QueryOffset {
            correlation_id: 34,
            reference: "r".into(),
            stream: "writable.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::QueryOffsetResponse {
            correlation_id: 34,
            code: ResponseCode::AccessRefused,
            offset: 0,
        }
    );
    send_cmd(
        &mut lim,
        &StreamCommand::Route {
            correlation_id: 35,
            routing_key: "0".into(),
            super_stream: "dup.ss".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::RouteResponse {
            correlation_id: 35,
            code: ResponseCode::AccessRefused,
            streams: vec![],
        }
    );
    send_cmd(
        &mut lim,
        &StreamCommand::Partitions {
            correlation_id: 36,
            super_stream: "dup.ss".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::PartitionsResponse {
            correlation_id: 36,
            code: ResponseCode::AccessRefused,
            streams: vec![],
        }
    );
    send_cmd(
        &mut lim,
        &StreamCommand::StreamStats {
            correlation_id: 37,
            stream: "writable.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::StreamStatsResponse {
            correlation_id: 37,
            code: ResponseCode::AccessRefused,
            stats: vec![],
        }
    );

    // CreateSuperStream permission checkpoints: no configure on name, no read on name, no configure on part, no write on part.
    send_cmd(
        &mut lim,
        &StreamCommand::CreateSuperStream {
            correlation_id: 38,
            name: "denied-ss".into(),
            partitions: vec!["p0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 38,
            code: ResponseCode::AccessRefused,
        }
    );

    // Has configure on "only-ss" but not read on "only-ss".
    send_cmd(
        &mut lim,
        &StreamCommand::CreateSuperStream {
            correlation_id: 39,
            name: "only-ss".into(),
            partitions: vec!["p0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 39,
            code: ResponseCode::AccessRefused,
        }
    );

    // Grant read on "only-ss" -> fails on partition configure.
    broker
        .set_permission(PermissionMeta {
            user: "limited".into(),
            vhost: "/".into(),
            configure: "^only-ss$".into(),
            write: "^$".into(),
            read: "^only-ss$".into(),
        })
        .unwrap();
    send_cmd(
        &mut lim,
        &StreamCommand::CreateSuperStream {
            correlation_id: 40,
            name: "only-ss".into(),
            partitions: vec!["part-0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 40,
            code: ResponseCode::AccessRefused,
        }
    );

    // Grant configure on partition -> fails on partition write.
    broker
        .set_permission(PermissionMeta {
            user: "limited".into(),
            vhost: "/".into(),
            configure: "^(only-ss|part-0|dup\\.ss)$".into(),
            write: "^$".into(),
            read: "^only-ss$".into(),
        })
        .unwrap();
    send_cmd(
        &mut lim,
        &StreamCommand::CreateSuperStream {
            correlation_id: 41,
            name: "only-ss".into(),
            partitions: vec!["part-0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 41,
            code: ResponseCode::AccessRefused,
        }
    );

    // DeleteSuperStream on dup.ss where user has configure on exchange "dup.ss" but NOT on partition "dup-0".
    send_cmd(
        &mut lim,
        &StreamCommand::DeleteSuperStream {
            correlation_id: 42,
            name: "dup.ss".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut lim).await,
        StreamCommand::DeleteSuperStreamResponse {
            correlation_id: 42,
            code: ResponseCode::AccessRefused,
        }
    );

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn stream_sub_entry_batch_publish_and_osiris_chunk_decode() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 60).await;

    let mut client = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut client, "guest", "guest", "/", 1_048_576, 60).await;

    send_cmd(
        &mut client,
        &StreamCommand::Create {
            correlation_id: 1,
            stream: "sub-batch.s".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::CreateResponse {
            correlation_id: 1,
            code: ResponseCode::Ok,
        }
    );

    send_cmd(
        &mut client,
        &StreamCommand::DeclarePublisher {
            correlation_id: 2,
            publisher_id: 1,
            publisher_reference: "sub-pub".into(),
            stream: "sub-batch.s".into(),
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::DeclarePublisherResponse {
            correlation_id: 2,
            code: ResponseCode::Ok,
        }
    );

    // Helper: build a raw RabbitMQ Stream Publish v1 frame containing one sub-entry batch.
    fn build_sub_batch_publish(
        pub_id: u8,
        publishing_id: u64,
        codec_id: u8,
        entries: &[&[u8]],
    ) -> Bytes {
        let mut inner = BytesMut::new();
        for e in entries {
            inner.put_u32(e.len() as u32);
            inner.put_slice(e);
        }
        let uncompressed_len = inner.len() as u32;
        let payload: Vec<u8> = match codec_id {
            0 => inner.to_vec(),
            1 => {
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(&inner).unwrap();
                enc.finish().unwrap()
            }
            _ => inner.to_vec(),
        };
        let mut frame = BytesMut::new();
        frame.put_u16(command_key::PUBLISH);
        frame.put_u16(PROTOCOL_VERSION_1);
        frame.put_u8(pub_id);
        frame.put_u32(1); // 1 outer publishing_id entry (sub-entry batch)
        frame.put_u64(publishing_id);
        // Bit 7 = 1 (sub-entry batch), bits 6..4 = compression codec
        frame.put_u8(0x80 | ((codec_id & 0x07) << 4));
        frame.put_u16(entries.len() as u16);
        frame.put_u32(uncompressed_len);
        frame.put_u32(payload.len() as u32);
        frame.put_slice(&payload);
        frame.freeze()
    }

    // 1. Uncompressed sub-entry batch (codec 0) with 2 messages under publishing_id=10.
    let raw_none = build_sub_batch_publish(1, 10, 0, &[b"sub-a", b"sub-b"]);
    write_frame(&mut client, &raw_none).await.unwrap();
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![10],
        }
    );

    // 2. Gzip-compressed sub-entry batch (codec 1) with 2 messages under publishing_id=11.
    let raw_gzip = build_sub_batch_publish(1, 11, 1, &[b"gz-1", b"gz-2"]);
    write_frame(&mut client, &raw_gzip).await.unwrap();
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![11],
        }
    );

    // 3. Re-sending publishing_id=11 must deduplicate without duplicating sub-entries!
    write_frame(&mut client, &raw_gzip).await.unwrap();
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::PublishConfirm {
            publisher_id: 1,
            publishing_ids: vec![11],
        }
    );

    let stored = broker.stream_read_batch("/", "sub-batch.s", 0, 16).unwrap();
    let bodies: Vec<&[u8]> = stored.iter().map(|e| e.body.as_ref()).collect();
    assert_eq!(
        bodies,
        vec![
            b"sub-a".as_slice(),
            b"sub-b".as_slice(),
            b"gz-1".as_slice(),
            b"gz-2".as_slice()
        ]
    );

    // 4. Unsupported compression codec (2 = Snappy) must decode as clean error.
    let raw_snappy = build_sub_batch_publish(1, 12, 2, &[b"nope"]);
    assert!(
        decode_command(raw_snappy).is_err(),
        "unsupported sub-entry compression codec must return protocol error"
    );

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}

#[tokio::test]
async fn stream_hardening_handshake_versions_metadata_superstream_registration_recreate_and_sac() {
    let dir = tempdir().unwrap();
    let (addr, _storage, broker, shutdown_tx, server_handle) =
        start_test_server(dir.path(), 1_048_576, 60).await;

    // 1. Unauthenticated Metadata must NOT leak advertise_host/port in brokers list.
    {
        let mut unauth = TcpStream::connect(addr).await.unwrap();
        send_cmd(
            &mut unauth,
            &StreamCommand::Metadata {
                correlation_id: 1,
                streams: vec!["any".into()],
            },
        )
        .await;
        match recv_cmd(&mut unauth).await {
            StreamCommand::MetadataResponse {
                brokers, streams, ..
            } => {
                assert!(
                    brokers.is_empty(),
                    "unauthenticated Metadata must not leak broker endpoints: {brokers:?}"
                );
                assert_eq!(streams[0].code, ResponseCode::AccessRefused);
            }
            other => panic!("expected MetadataResponse, got {other:?}"),
        }
    }

    // 2. ExchangeCommandVersions with disjoint PUBLISH range [9, 10] must NOT advertise PUBLISH.
    let mut client = TcpStream::connect(addr).await.unwrap();
    handshake_and_open(&mut client, "guest", "guest", "/", 1_048_576, 60).await;
    send_cmd(
        &mut client,
        &StreamCommand::ExchangeCommandVersions {
            correlation_id: 10,
            commands: vec![CommandVersion {
                key: command_key::PUBLISH,
                min_version: 9,
                max_version: 10,
            }],
        },
    )
    .await;
    match recv_cmd(&mut client).await {
        StreamCommand::ExchangeCommandVersionsResponse { commands, .. } => {
            assert!(
                commands.iter().all(|c| c.key != command_key::PUBLISH),
                "disjoint client PUBLISH range must NOT be overridden with server range: {commands:?}"
            );
        }
        other => panic!("expected ExchangeCommandVersionsResponse, got {other:?}"),
    }

    // 3. Stream connection must be registered in RabbitMqBroker.
    let stream_conns: Vec<_> = broker
        .list_connections()
        .into_iter()
        .filter(|c| {
            c.client_properties
                .get("protocol")
                .and_then(|v| v.as_str())
                == Some("RabbitMQ Stream")
        })
        .collect();
    assert_eq!(
        stream_conns.len(),
        1,
        "opened Stream connection must be registered in RabbitMqBroker"
    );

    // 4. Subscribe with single-active-consumer=true must be rejected explicitly (PreconditionFailed).
    send_cmd(
        &mut client,
        &StreamCommand::Create {
            correlation_id: 11,
            stream: "sac.s".into(),
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::CreateResponse {
            correlation_id: 11,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut client,
        &StreamCommand::Subscribe {
            correlation_id: 12,
            subscription_id: 1,
            stream: "sac.s".into(),
            offset: StreamOffsetSpec::First,
            credit: 1,
            properties: vec![("single-active-consumer".into(), "true".into())],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 12,
            code: ResponseCode::PreconditionFailed,
        }
    );

    // 5. CreateSuperStream rolls back already-created partitions & exchange on partial failure,
    //    and never mutates an already-existing super stream.
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "conflict-classic",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    send_cmd(
        &mut client,
        &StreamCommand::CreateSuperStream {
            correlation_id: 13,
            name: "partial-ss".into(),
            partitions: vec!["partial-ss-0".into(), "conflict-classic".into()],
            binding_keys: vec!["0".into(), "1".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 13,
            code: ResponseCode::PreconditionFailed,
        }
    );
    assert!(
        broker.get_exchange("/", "partial-ss").is_none(),
        "failed CreateSuperStream must roll back newly declared exchange"
    );
    assert!(
        broker.get_queue_stats("/", "partial-ss-0").is_none(),
        "failed CreateSuperStream must roll back already-created partition queues"
    );

    // Existing super stream must not be mutated by a second CreateSuperStream call.
    send_cmd(
        &mut client,
        &StreamCommand::CreateSuperStream {
            correlation_id: 14,
            name: "immut-ss".into(),
            partitions: vec!["immut-ss-0".into()],
            binding_keys: vec!["0".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 14,
            code: ResponseCode::Ok,
        }
    );
    send_cmd(
        &mut client,
        &StreamCommand::CreateSuperStream {
            correlation_id: 15,
            name: "immut-ss".into(),
            partitions: vec!["immut-ss-0".into(), "immut-ss-injected".into()],
            binding_keys: vec!["0".into(), "1".into()],
            arguments: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::CreateSuperStreamResponse {
            correlation_id: 15,
            code: ResponseCode::StreamAlreadyExists,
        }
    );
    assert!(
        broker.get_queue_stats("/", "immut-ss-injected").is_none(),
        "existing super stream must not be mutated by a duplicate CreateSuperStream"
    );

    // 6. Paused subscription (credit=0) must detect stream delete+recreate and emit MetadataUpdate.
    send_cmd(
        &mut client,
        &StreamCommand::Subscribe {
            correlation_id: 16,
            subscription_id: 2,
            stream: "sac.s".into(),
            offset: StreamOffsetSpec::First,
            credit: 0,
            properties: vec![],
        },
    )
    .await;
    assert_eq!(
        recv_cmd(&mut client).await,
        StreamCommand::SubscribeResponse {
            correlation_id: 16,
            code: ResponseCode::Ok,
        }
    );
    // Delete & immediately recreate "sac.s" while subscriber is paused at credit=0.
    broker
        .delete_queue(None, Some("guest"), "/", "sac.s", false, false, true)
        .unwrap();
    let mut s_args = FieldTable::new();
    s_args.insert(
        "x-queue-type".into(),
        rustmq_core_rmq::FieldValue::LongString("stream".into()),
    );
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "sac.s",
            QueueDeclareOptions {
                durable: true,
                arguments: s_args,
                ..Default::default()
            },
        )
        .unwrap();
    let update = recv_cmd(&mut client).await;
    assert_eq!(
        update,
        StreamCommand::MetadataUpdate {
            code: ResponseCode::StreamNotAvailable,
            stream: "sac.s".into(),
        },
        "paused subscription must detect stream delete+recreate via MetadataUpdate"
    );

    // 7. Force-closing the registered Stream connection via broker must send Close to client.
    assert!(broker.force_close_connection_by_name(&stream_conns[0].name));
    assert!(matches!(recv_cmd(&mut client).await, StreamCommand::Close { .. }));

    let _ = shutdown_tx.send(true);
    server_handle.await.unwrap();
}
