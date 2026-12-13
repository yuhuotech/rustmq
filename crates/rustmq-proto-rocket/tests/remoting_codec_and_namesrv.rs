use std::fs;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use rcgen::generate_simple_self_signed;
use rustmq_common::tls::{TlsServerOptions, build_tls_acceptor};
use rustmq_common::{ByteSize, RustMqError};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_core_rocket::constants::{AUTO_CREATE_TOPIC_KEY_TOPIC, RETRY_GROUP_TOPIC_PREFIX};
use rustmq_core_rocket::{
    ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, RocketMqBroker, TopicConfig, compute_signature,
};
use rustmq_proto_rocket::{
    ClusterInfo, MAX_REMOTING_FRAME_SIZE, RemotingCommand, SerializeType, TopicList,
    TopicRouteData, read_command, request_code, response_code, start_namesrv, start_namesrv_tls,
    write_command,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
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
    write_command(stream, cmd).await.unwrap();
    let resp = read_command(stream)
        .await
        .unwrap()
        .expect("server closed stream unexpectedly");
    assert_eq!(resp.opaque, cmd.opaque);
    assert_eq!(resp.serialize_type, cmd.serialize_type);
    resp
}

struct FailingReader {
    prefix: Vec<u8>,
    pos: usize,
    err_kind: io::ErrorKind,
}

impl AsyncRead for FailingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.prefix.len() {
            let remaining = &self.prefix[self.pos..];
            let to_copy = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..to_copy]);
            self.pos += to_copy;
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(io::Error::new(self.err_kind, "injected read error")))
        }
    }
}

#[test]
fn remoting_serialize_type_and_languages_roundtrip() {
    assert_eq!(SerializeType::from_byte(0).unwrap(), SerializeType::Json);
    assert_eq!(
        SerializeType::from_byte(1).unwrap(),
        SerializeType::RocketMq
    );
    assert!(SerializeType::from_byte(2).is_err());
    assert!(SerializeType::from_byte(255).is_err());

    assert_eq!(SerializeType::Json.as_str(), "JSON");
    assert_eq!(SerializeType::RocketMq.as_str(), "ROCKETMQ");

    // Round-trip every supported LanguageCode in compact binary format + unknown -> OTHER.
    let known_langs = [
        "JAVA", "CPP", "DOTNET", "PYTHON", "DELPHI", "ERLANG", "RUBY", "HTTP", "GO", "PHP", "OMS",
        "RUST",
    ];
    for lang in known_langs {
        let mut cmd = RemotingCommand::new_request(10, 1, SerializeType::RocketMq);
        cmd.language = lang.to_string();
        let frame = cmd.encode_frame().unwrap();
        let decoded = RemotingCommand::decode_frame(&frame).unwrap();
        assert_eq!(decoded.language, lang);
    }

    let mut unknown = RemotingCommand::new_request(10, 2, SerializeType::RocketMq);
    unknown.language = "SWIFT".to_string();
    let frame = unknown.encode_frame().unwrap();
    let decoded = RemotingCommand::decode_frame(&frame).unwrap();
    assert_eq!(decoded.language, "OTHER");

    // Verify flags helpers.
    let oneway = RemotingCommand::new_oneway_request(10, 3, SerializeType::Json);
    assert!(oneway.is_oneway());
    assert!(!oneway.is_response());
}

#[test]
fn remoting_json_header_edge_cases_and_malformed_frames() {
    // 1. JSON extFields with null (ignored), integer, boolean, and string values.
    let json_hdr = br#"{"code":105,"opaque":7,"extFields":{"str":"v","num":42,"flag":true,"nil":null}}"#;
    let mut payload = Vec::new();
    payload.extend_from_slice(&(json_hdr.len() as u32).to_be_bytes());
    payload.extend_from_slice(json_hdr);
    payload.extend_from_slice(b"body-bytes");
    let decoded = RemotingCommand::decode_payload(&payload).unwrap();
    assert_eq!(decoded.code, 105);
    assert_eq!(decoded.language, "JAVA");
    assert_eq!(decoded.ext_fields.get("str").map(String::as_str), Some("v"));
    assert_eq!(
        decoded.ext_fields.get("num").map(String::as_str),
        Some("42")
    );
    assert_eq!(
        decoded.ext_fields.get("flag").map(String::as_str),
        Some("true")
    );
    assert!(!decoded.ext_fields.contains_key("nil"));
    assert_eq!(decoded.body, Bytes::from_static(b"body-bytes"));

    // 2. Malformed JSON header: not JSON, JSON array (not object), missing 'code'.
    for bad_hdr in [b"not-json".as_slice(), b"[1,2,3]".as_slice(), b"{}".as_slice()] {
        let mut p = Vec::new();
        p.extend_from_slice(&(bad_hdr.len() as u32).to_be_bytes());
        p.extend_from_slice(bad_hdr);
        assert!(RemotingCommand::decode_payload(&p).is_err());
    }

    // 3. Truncated payload and frame errors.
    assert!(RemotingCommand::decode_payload(&[0, 1, 2]).is_err());
    // Header length exceeds payload size.
    assert!(RemotingCommand::decode_payload(&[0, 0, 0, 100, b'{', b'}']).is_err());
    // Frame shorter than 4-byte total_len prefix.
    assert!(RemotingCommand::decode_frame(&[0, 0, 1]).is_err());
    // Declared total_len larger than remaining bytes.
    assert!(RemotingCommand::decode_frame(&[0, 0, 0, 50, 0, 0, 0, 2]).is_err());
    // Unsupported serialize type byte in payload.
    assert!(RemotingCommand::decode_payload(&[9, 0, 0, 0]).is_err());
}

#[test]
fn remoting_rocketmq_compact_binary_encode_and_decode_errors() {
    // 1. Encode errors: code > i16::MAX, version > i16::MAX, extField key > i16::MAX.
    let bad_ver = RemotingCommand {
        version: i32::from(i16::MAX) + 1,
        ..RemotingCommand::new_request(10, 1, SerializeType::RocketMq)
    };
    assert!(bad_ver.encode_frame().is_err());

    let long_key = "k".repeat((i16::MAX as usize) + 1);
    let bad_key = RemotingCommand::new_request(10, 2, SerializeType::RocketMq)
        .with_ext(long_key, "v");
    assert!(bad_key.encode_frame().is_err());

    // 2. Header length exceeding 24-bit limit (0x00FF_FFFF) and total frame > MAX_REMOTING_FRAME_SIZE.
    let mut huge_hdr = RemotingCommand::new_request(10, 3, SerializeType::RocketMq);
    huge_hdr.remark = Some("r".repeat(0x0100_0000));
    assert!(matches!(
        huge_hdr.encode_frame(),
        Err(RustMqError::Protocol(_))
    ));

    let huge_body = RemotingCommand::new_request(10, 4, SerializeType::Json)
        .with_body(vec![0u8; MAX_REMOTING_FRAME_SIZE]);
    assert!(matches!(
        huge_body.encode_frame(),
        Err(RustMqError::RecordTooLarge { .. })
    ));

    // Helper to wrap a compact binary header slice into a decode_payload buffer.
    let wrap_rmq = |hdr: &[u8]| -> Vec<u8> {
        let mut p = Vec::with_capacity(4 + hdr.len());
        let len_and_type = (1u32 << 24) | (hdr.len() as u32);
        p.extend_from_slice(&len_and_type.to_be_bytes());
        p.extend_from_slice(hdr);
        p
    };

    // 3. Truncated compact headers triggering read_i16 / read_u8 / read_i32 EOF errors.
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&[0])).is_err()); // read_i16 EOF (code)
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&[0, 10])).is_err()); // read_u8 EOF (lang)
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&[0, 10, 0, 1])).is_err()); // read_i16 EOF (version)
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&[0, 10, 0, 0, 1, 0, 0])).is_err()); // read_i32 EOF (opaque)

    // Base prefix: code=10(i16), lang=0(u8), version=1(i16), opaque=1(i32), flag=0(i32) -> 13 bytes.
    let base_prefix = || -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&10i16.to_be_bytes());
        b.push(0u8);
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&1i32.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
        b
    };

    // 4. Negative or oversized remark_len, and invalid UTF-8 remark.
    let mut neg_remark = base_prefix();
    neg_remark.extend_from_slice(&(-1i32).to_be_bytes());
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&neg_remark)).is_err());

    let mut bad_utf8_remark = base_prefix();
    bad_utf8_remark.extend_from_slice(&2i32.to_be_bytes());
    bad_utf8_remark.extend_from_slice(&[0xFF, 0xFE]);
    bad_utf8_remark.extend_from_slice(&0i32.to_be_bytes());
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&bad_utf8_remark)).is_err());

    // 5. Negative or oversized extFieldsLen.
    let mut neg_ext = base_prefix();
    neg_ext.extend_from_slice(&0i32.to_be_bytes()); // remark_len = 0
    neg_ext.extend_from_slice(&(-5i32).to_be_bytes()); // ext_len = -5
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&neg_ext)).is_err());

    // 6. Invalid extField keyLen (negative & out-of-bounds) and invalid UTF-8 key.
    let mut neg_klen = base_prefix();
    neg_klen.extend_from_slice(&0i32.to_be_bytes());
    neg_klen.extend_from_slice(&2i32.to_be_bytes()); // ext_len = 2
    neg_klen.extend_from_slice(&(-1i16).to_be_bytes());
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&neg_klen)).is_err());

    let mut bad_utf8_key = base_prefix();
    bad_utf8_key.extend_from_slice(&0i32.to_be_bytes());
    bad_utf8_key.extend_from_slice(&8i32.to_be_bytes());
    bad_utf8_key.extend_from_slice(&2i16.to_be_bytes());
    bad_utf8_key.extend_from_slice(&[0xFF, 0xFE]);
    bad_utf8_key.extend_from_slice(&0i32.to_be_bytes());
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&bad_utf8_key)).is_err());

    // 7. Invalid extField valLen (negative & out-of-bounds) and invalid UTF-8 value.
    let mut neg_vlen = base_prefix();
    neg_vlen.extend_from_slice(&0i32.to_be_bytes());
    neg_vlen.extend_from_slice(&7i32.to_be_bytes());
    neg_vlen.extend_from_slice(&1i16.to_be_bytes());
    neg_vlen.push(b'a');
    neg_vlen.extend_from_slice(&(-1i32).to_be_bytes());
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&neg_vlen)).is_err());

    let mut bad_utf8_val = base_prefix();
    bad_utf8_val.extend_from_slice(&0i32.to_be_bytes());
    bad_utf8_val.extend_from_slice(&9i32.to_be_bytes());
    bad_utf8_val.extend_from_slice(&1i16.to_be_bytes());
    bad_utf8_val.push(b'a');
    bad_utf8_val.extend_from_slice(&2i32.to_be_bytes());
    bad_utf8_val.extend_from_slice(&[0xFF, 0xFE]);
    assert!(RemotingCommand::decode_payload(&wrap_rmq(&bad_utf8_val)).is_err());
}

#[tokio::test]
async fn remoting_read_command_eof_length_and_io_error_paths() {
    // Clean EOF at frame boundary -> Ok(None).
    let mut empty: &[u8] = &[];
    assert!(read_command(&mut empty).await.unwrap().is_none());

    // Non-EOF IO error while reading length prefix -> Err(Io).
    let mut io_err_reader = FailingReader {
        prefix: Vec::new(),
        pos: 0,
        err_kind: io::ErrorKind::ConnectionReset,
    };
    assert!(matches!(
        read_command(&mut io_err_reader).await,
        Err(RustMqError::Io(_))
    ));

    // Frame length < 4 -> Err(Protocol).
    let mut too_small: &[u8] = &[0, 0, 0, 3];
    assert!(matches!(
        read_command(&mut too_small).await,
        Err(RustMqError::Protocol(_))
    ));

    // Frame length > MAX_REMOTING_FRAME_SIZE -> Err(Protocol).
    let oversized = ((MAX_REMOTING_FRAME_SIZE as u32) + 1).to_be_bytes();
    let mut oversized_slice: &[u8] = &oversized;
    assert!(matches!(
        read_command(&mut oversized_slice).await,
        Err(RustMqError::Protocol(_))
    ));

    // Truncated payload (declared 16 bytes, only 4 available) -> Err(Io(UnexpectedEof)).
    let mut truncated: &[u8] = &[0, 0, 0, 16, 0, 0, 0, 2];
    match read_command(&mut truncated).await {
        Err(RustMqError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof),
        other => panic!("expected UnexpectedEof, got {other:?}"),
    }

    // IO error mid-payload -> Err(Io).
    let mut mid_err = FailingReader {
        prefix: vec![0, 0, 0, 12, 0, 0, 0, 2],
        pos: 0,
        err_kind: io::ErrorKind::BrokenPipe,
    };
    assert!(matches!(
        read_command(&mut mid_err).await,
        Err(RustMqError::Io(_))
    ));
}

#[tokio::test]
async fn namesrv_all_request_codes_edge_cases_and_acl_default() {
    let dir = tempdir().unwrap();
    let cfg = make_cfg(dir.path());
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RocketMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();

    // Seed an initial user topic so listing/deleting can be asserted.
    broker
        .upsert_topic(TopicConfig::new("ns-user-topic", 4, 4))
        .unwrap();

    let ns_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns_addr = ns_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ns_task = tokio::spawn(start_namesrv(
        ns_listener,
        Arc::clone(&broker),
        shutdown_rx.clone(),
    ));

    let mut conn = TcpStream::connect(ns_addr).await.unwrap();

    // 1. KV Config: invalid empty namespace -> SYSTEM_ERROR; get missing -> QUERY_NOT_FOUND; put/get/delete -> SUCCESS.
    let bad_put_kv = RemotingCommand::new_request(request_code::PUT_KV_CONFIG, 1, SerializeType::Json)
        .with_ext("namespace", "")
        .with_ext("key", "k1")
        .with_ext("value", "v1");
    assert_eq!(
        rpc(&mut conn, &bad_put_kv).await.code,
        response_code::SYSTEM_ERROR
    );

    let miss_kv = RemotingCommand::new_request(request_code::GET_KV_CONFIG, 2, SerializeType::Json)
        .with_ext("namespace", "NS1")
        .with_ext("key", "missing");
    assert_eq!(
        rpc(&mut conn, &miss_kv).await.code,
        response_code::QUERY_NOT_FOUND
    );

    let put_kv = RemotingCommand::new_request(request_code::PUT_KV_CONFIG, 3, SerializeType::Json)
        .with_ext("namespace", "NS1")
        .with_ext("key", "k1")
        .with_ext("value", "v1");
    assert_eq!(rpc(&mut conn, &put_kv).await.code, response_code::SUCCESS);

    let del_kv =
        RemotingCommand::new_request(request_code::DELETE_KV_CONFIG, 4, SerializeType::Json)
            .with_ext("namespace", "NS1")
            .with_ext("key", "k1");
    assert_eq!(rpc(&mut conn, &del_kv).await.code, response_code::SUCCESS);

    let after_del_kv =
        RemotingCommand::new_request(request_code::GET_KV_CONFIG, 5, SerializeType::Json)
            .with_ext("namespace", "NS1")
            .with_ext("key", "k1");
    assert_eq!(
        rpc(&mut conn, &after_del_kv).await.code,
        response_code::QUERY_NOT_FOUND
    );

    // 2. REGISTER_BROKER & UNREGISTER_BROKER (with & without brokerAddr/brokerName) + GET_BROKER_CLUSTER_INFO.
    let reg_empty =
        RemotingCommand::new_request(request_code::REGISTER_BROKER, 6, SerializeType::Json);
    assert_eq!(rpc(&mut conn, &reg_empty).await.code, response_code::SUCCESS);

    let reg_ext =
        RemotingCommand::new_request(request_code::REGISTER_BROKER, 7, SerializeType::Json)
            .with_ext("brokerName", "broker-b")
            .with_ext("brokerAddr", "127.0.0.1:20911")
            .with_ext("brokerId", "0")
            .with_ext("grpcAddr", "127.0.0.1:28081");
    assert_eq!(rpc(&mut conn, &reg_ext).await.code, response_code::SUCCESS);

    let ci_req =
        RemotingCommand::new_request(request_code::GET_BROKER_CLUSTER_INFO, 8, SerializeType::Json);
    let ci_resp = rpc(&mut conn, &ci_req).await;
    assert_eq!(ci_resp.code, response_code::SUCCESS);
    let ci: ClusterInfo = serde_json::from_slice(&ci_resp.body).unwrap();
    assert!(ci.broker_addr_table.contains_key("broker-b"));

    // Unregister with empty brokerName (no-op) then actual broker-b.
    let unreg_empty =
        RemotingCommand::new_request(request_code::UNREGISTER_BROKER, 9, SerializeType::Json);
    assert_eq!(
        rpc(&mut conn, &unreg_empty).await.code,
        response_code::SUCCESS
    );

    let unreg_ext =
        RemotingCommand::new_request(request_code::UNREGISTER_BROKER, 10, SerializeType::Json)
            .with_ext("brokerName", "broker-b")
            .with_ext("brokerId", "0");
    assert_eq!(
        rpc(&mut conn, &unreg_ext).await.code,
        response_code::SUCCESS
    );

    let ci_resp2 = rpc(&mut conn, &ci_req).await;
    let ci2: ClusterInfo = serde_json::from_slice(&ci_resp2.body).unwrap();
    assert!(!ci2.broker_addr_table.contains_key("broker-b"));

    // 3. GET_ROUTEINFO_BY_TOPIC: missing topic, non-existent topic, %LMQ% virtual route, %RETRY% auto-created route.
    let no_topic = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        11,
        SerializeType::Json,
    );
    assert_eq!(
        rpc(&mut conn, &no_topic).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    let missing_topic = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        12,
        SerializeType::Json,
    )
    .with_ext("topic", "never-created-topic");
    assert_eq!(
        rpc(&mut conn, &missing_topic).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    let lmq_route = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        13,
        SerializeType::Json,
    )
    .with_ext("topic", "%LMQ%virtual-q1");
    let lmq_resp = rpc(&mut conn, &lmq_route).await;
    assert_eq!(lmq_resp.code, response_code::SUCCESS);
    let lmq_data: TopicRouteData = serde_json::from_slice(&lmq_resp.body).unwrap();
    assert_eq!(lmq_data.queue_datas[0].read_queue_nums, 1);

    let retry_route = RemotingCommand::new_request(
        request_code::GET_ROUTEINFO_BY_TOPIC,
        14,
        SerializeType::Json,
    )
    .with_ext("topic", format!("{RETRY_GROUP_TOPIC_PREFIX}cg-auto-ns"));
    let retry_resp = rpc(&mut conn, &retry_route).await;
    assert_eq!(retry_resp.code, response_code::SUCCESS);
    assert!(broker.get_subscription_group("cg-auto-ns").is_some());

    // 4. WIPE_WRITE_PERM_OF_BROKER for non-matching brokerName returns wipeTopicCount = "0".
    let wipe_other = RemotingCommand::new_request(
        request_code::WIPE_WRITE_PERM_OF_BROKER,
        15,
        SerializeType::Json,
    )
    .with_ext("brokerName", "non-existent-broker");
    let wipe_other_resp = rpc(&mut conn, &wipe_other).await;
    assert_eq!(wipe_other_resp.code, response_code::SUCCESS);
    assert_eq!(
        wipe_other_resp
            .ext_fields
            .get("wipeTopicCount")
            .map(String::as_str),
        Some("0")
    );

    // 5. GET_ALL_TOPIC_LIST_FROM_NAMESERVER & GET_TOPICS_BY_CLUSTER (omitted / matching / non-matching).
    let all_topics = RemotingCommand::new_request(
        request_code::GET_ALL_TOPIC_LIST_FROM_NAMESERVER,
        16,
        SerializeType::Json,
    );
    let all_resp = rpc(&mut conn, &all_topics).await;
    assert_eq!(all_resp.code, response_code::SUCCESS);
    let all_list: TopicList = serde_json::from_slice(&all_resp.body).unwrap();
    assert!(all_list.topic_list.contains(&"ns-user-topic".to_string()));

    let by_cluster_default = RemotingCommand::new_request(
        request_code::GET_TOPICS_BY_CLUSTER,
        17,
        SerializeType::Json,
    );
    let bc_default: TopicList =
        serde_json::from_slice(&rpc(&mut conn, &by_cluster_default).await.body).unwrap();
    assert!(bc_default.topic_list.contains(&"ns-user-topic".to_string()));

    let by_cluster_match = RemotingCommand::new_request(
        request_code::GET_TOPICS_BY_CLUSTER,
        18,
        SerializeType::Json,
    )
    .with_ext("cluster", broker.cluster_name());
    let bc_match: TopicList =
        serde_json::from_slice(&rpc(&mut conn, &by_cluster_match).await.body).unwrap();
    assert!(bc_match.topic_list.contains(&"ns-user-topic".to_string()));

    let by_cluster_other = RemotingCommand::new_request(
        request_code::GET_TOPICS_BY_CLUSTER,
        19,
        SerializeType::Json,
    )
    .with_ext("cluster", "OtherCluster");
    let bc_other: TopicList =
        serde_json::from_slice(&rpc(&mut conn, &by_cluster_other).await.body).unwrap();
    assert!(bc_other.topic_list.is_empty());

    // 6. DELETE_TOPIC_IN_NAMESRV: missing extField -> TOPIC_NOT_EXIST, system topic -> NO_PERMISSION, user topic -> SUCCESS.
    let del_missing = RemotingCommand::new_request(
        request_code::DELETE_TOPIC_IN_NAMESRV,
        20,
        SerializeType::Json,
    );
    assert_eq!(
        rpc(&mut conn, &del_missing).await.code,
        response_code::TOPIC_NOT_EXIST
    );

    let del_sys = RemotingCommand::new_request(
        request_code::DELETE_TOPIC_IN_NAMESRV,
        21,
        SerializeType::Json,
    )
    .with_ext("topic", AUTO_CREATE_TOPIC_KEY_TOPIC);
    assert_eq!(
        rpc(&mut conn, &del_sys).await.code,
        response_code::NO_PERMISSION
    );

    let del_user = RemotingCommand::new_request(
        request_code::DELETE_TOPIC_IN_NAMESRV,
        22,
        SerializeType::Json,
    )
    .with_ext("topic", "ns-user-topic");
    assert_eq!(rpc(&mut conn, &del_user).await.code, response_code::SUCCESS);

    // 7. Unsupported request code -> REQUEST_CODE_NOT_SUPPORTED.
    let unknown_req = RemotingCommand::new_request(9999, 23, SerializeType::Json);
    assert_eq!(
        rpc(&mut conn, &unknown_req).await.code,
        response_code::REQUEST_CODE_NOT_SUPPORTED
    );

    // 8. Oneway command produces no response; connection remains healthy for subsequent RPC.
    let oneway_kv =
        RemotingCommand::new_oneway_request(request_code::PUT_KV_CONFIG, 24, SerializeType::Json)
            .with_ext("namespace", "OW")
            .with_ext("key", "ow-k")
            .with_ext("value", "ow-v");
    write_command(&mut conn, &oneway_kv).await.unwrap();
    let verify_ow =
        RemotingCommand::new_request(request_code::GET_KV_CONFIG, 25, SerializeType::Json)
            .with_ext("namespace", "OW")
            .with_ext("key", "ow-k");
    let verify_ow_resp = rpc(&mut conn, &verify_ow).await;
    assert_eq!(verify_ow_resp.code, response_code::SUCCESS);
    assert_eq!(
        verify_ow_resp.ext_fields.get("value").map(String::as_str),
        Some("ow-v")
    );

    // 9. Send non-shutdown false update while connection is idle (covers `continue` branch), then clean EOF.
    let _ = shutdown_tx.send(false);
    tokio::task::yield_now().await;
    drop(conn);

    // 10. Malformed Remoting frame triggers connection read error logging path.
    let mut bad_conn = TcpStream::connect(ns_addr).await.unwrap();
    bad_conn.write_all(&[0, 0, 0, 1]).await.unwrap();
    bad_conn.flush().await.unwrap();
    // Wait for server to close bad_conn on error.
    let mut drain_buf = [0u8; 8];
    let _ = tokio::io::AsyncReadExt::read(&mut bad_conn, &mut drain_buf).await;

    // 11. Enable ACL dynamically and hit default `_ => broker.verify_acl(...)` branch on NameServer.
    broker
        .upsert_acl_account(AclCredential {
            access_key: "ns-ak".into(),
            secret_key: "ns-sk".into(),
            admin: false,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: Default::default(),
            group_perms: Default::default(),
        })
        .unwrap();
    broker.update_broker_config(std::collections::BTreeMap::from([(
        "aclEnable".into(),
        "true".into(),
    )]));
    let mut acl_conn = TcpStream::connect(ns_addr).await.unwrap();
    let unsigned_ci =
        RemotingCommand::new_request(request_code::GET_BROKER_CLUSTER_INFO, 26, SerializeType::Json);
    assert_eq!(
        rpc(&mut acl_conn, &unsigned_ci).await.code,
        response_code::NO_PERMISSION
    );
    let mut signed_ci =
        RemotingCommand::new_request(request_code::GET_BROKER_CLUSTER_INFO, 27, SerializeType::Json);
    signed_ci
        .ext_fields
        .insert(ACL_ACCESS_KEY.into(), "ns-ak".into());
    let sig = compute_signature("ns-sk", &signed_ci.ext_fields, &signed_ci.body);
    signed_ci.ext_fields.insert(ACL_SIGNATURE.into(), sig);
    assert_eq!(
        rpc(&mut acl_conn, &signed_ci).await.code,
        response_code::SUCCESS
    );

    let _ = shutdown_tx.send(true);
    let _ = ns_task.await;

    // 12. Immediate shutdown when receiver already borrows `true` + TLS handshake failure & shutdown abort.
    let pre_closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_tx_pre, rx_pre) = watch::channel(true);
    start_namesrv(pre_closed_listener, Arc::clone(&broker), rx_pre)
        .await
        .unwrap();

    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("ns-cert.pem");
    let key_path = dir.path().join("ns-key.pem");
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
    let tls_task = tokio::spawn(start_namesrv_tls(
        tls_listener,
        acceptor,
        Arc::clone(&broker),
        tls_rx,
    ));

    // Plaintext garbage triggers TLS handshake error branch.
    let mut bad_tls = TcpStream::connect(tls_addr).await.unwrap();
    bad_tls.write_all(b"NOT-A-TLS-CLIENT-HELLO").await.unwrap();
    let _ = bad_tls.shutdown().await;

    // Silent TCP connection kept open while server shuts down triggers handshake shutdown cancellation.
    let _silent_tls = TcpStream::connect(tls_addr).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    let _ = tls_tx.send(true);
    tls_task.await.unwrap().unwrap();

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
