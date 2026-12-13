use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rcgen::generate_simple_self_signed;
use rustmq_common::ByteSize;
use rustmq_common::tls::{TlsServerOptions, build_tls_acceptor};
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, FieldTable, FieldValue, RabbitMqBroker, reply_code,
};
use rustmq_proto_amqp::codec::{
    BASIC_CLASS_ID, ContentHeader, WireWriter, encode_content_header,
};
use rustmq_proto_amqp::frame::{
    AMQP_PROTOCOL_HEADER, FRAME_BODY, FRAME_HEADER, FRAME_METHOD, RawFrame, read_frame,
    write_frame,
};
use rustmq_proto_amqp::method::AmqpMethod;
use rustmq_proto_amqp::{handle_amqp091_stream, start_amqps_server};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, duplex};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

fn open_test_broker(dir: &Path) -> Arc<RabbitMqBroker> {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();
    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    RabbitMqBroker::open(&cfg, storage).unwrap()
}

fn spawn_duplex_session(
    broker: Arc<RabbitMqBroker>,
    peer_cert_id: Option<String>,
) -> (
    DuplexStream,
    watch::Sender<bool>,
    tokio::task::JoinHandle<rustmq_common::Result<()>>,
) {
    let (client, server) = duplex(64 * 1024);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let peer: SocketAddr = "127.0.0.1:55555".parse().unwrap();
    let handle = tokio::spawn(async move {
        handle_amqp091_stream(server, None, peer, peer_cert_id, broker, shutdown_rx).await
    });
    (client, shutdown_tx, handle)
}

async fn send_method<W: AsyncWrite + Unpin>(w: &mut W, ch: u16, m: &AmqpMethod) {
    write_frame(w, &RawFrame::method(ch, m.encode()))
        .await
        .unwrap();
    w.flush().await.unwrap();
}

async fn recv_method<R: AsyncRead + Unpin>(r: &mut R) -> (u16, AmqpMethod) {
    let f = tokio::time::timeout(Duration::from_secs(5), read_frame(r, 131_072))
        .await
        .expect("timed out reading frame")
        .expect("expected valid frame");
    assert_eq!(f.frame_type, FRAME_METHOD);
    (f.channel, AmqpMethod::decode(&f.payload).unwrap())
}

fn caps_props(blocked: bool, cancel_notify: bool, auth_fail_close: bool) -> FieldTable {
    let mut caps = FieldTable::new();
    caps.insert("connection.blocked".into(), FieldValue::Bool(blocked));
    caps.insert(
        "consumer_cancel_notify".into(),
        FieldValue::Bool(cancel_notify),
    );
    caps.insert(
        "authentication_failure_close".into(),
        FieldValue::Bool(auth_fail_close),
    );
    let mut props = FieldTable::new();
    props.insert("capabilities".into(), FieldValue::FieldTable(caps));
    props
}

async fn do_handshake(
    c: &mut DuplexStream,
    caps: FieldTable,
    channel_max: u16,
    frame_max: u32,
    heartbeat: u16,
) {
    c.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
    c.flush().await.unwrap();
    let (_, m) = recv_method(c).await;
    assert!(matches!(m, AmqpMethod::ConnectionStart { .. }));

    send_method(
        c,
        0,
        &AmqpMethod::ConnectionStartOk {
            client_properties: caps,
            mechanism: "PLAIN".into(),
            response: b"\0guest\0guest".to_vec(),
            locale: "en_US".into(),
        },
    )
    .await;
    let (_, m) = recv_method(c).await;
    assert!(matches!(m, AmqpMethod::ConnectionTune { .. }));

    send_method(
        c,
        0,
        &AmqpMethod::ConnectionTuneOk {
            channel_max,
            frame_max,
            heartbeat,
        },
    )
    .await;
    send_method(
        c,
        0,
        &AmqpMethod::ConnectionOpen {
            virtual_host: "/".into(),
            reserved_1: String::new(),
            reserved_2: false,
        },
    )
    .await;
    let (_, m) = recv_method(c).await;
    assert!(matches!(m, AmqpMethod::ConnectionOpenOk { .. }));
}

async fn open_channel(c: &mut DuplexStream, ch: u16) {
    send_method(
        c,
        ch,
        &AmqpMethod::ChannelOpen {
            reserved_1: String::new(),
        },
    )
    .await;
    let (got_ch, m) = recv_method(c).await;
    assert_eq!(got_ch, ch);
    assert!(matches!(m, AmqpMethod::ChannelOpenOk { .. }));
}

// =========================================================================
// 1. Handshake error paths & SASL edge variants
// =========================================================================

#[tokio::test]
async fn handshake_error_paths_and_sasl_variants() {
    let dir = tempdir().unwrap();
    let broker = open_test_broker(dir.path());

    // 1a. Shutdown already true on entry returns Ok(()) immediately.
    {
        let (_client, server) = duplex(1024);
        let (_tx, rx) = watch::channel(true);
        let peer: SocketAddr = "127.0.0.1:55555".parse().unwrap();
        handle_amqp091_stream(server, None, peer, None, Arc::clone(&broker), rx)
            .await
            .unwrap();
    }

    // 1b. Immediate EOF before 8-byte header returns Ok(()).
    {
        let (client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        drop(client);
        handle.await.unwrap().unwrap();
    }

    // 1c. Shutdown while awaiting StartOk cleanly exits.
    {
        let (mut client, tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(m, AmqpMethod::ConnectionStart { .. }));
        tx.send_replace(true);
        handle.await.unwrap().unwrap();
    }

    // 1d. StartOk phase: protocol frame error (bad end byte 0xFF) -> ConnectionClose(FRAME_ERROR).
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        client
            .write_all(&[FRAME_METHOD, 0, 0, 0, 0, 0, 4, 0, 10, 0, 11, 0xFF])
            .await
            .unwrap();
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::FRAME_ERROR
        ));
        handle.await.unwrap().unwrap();
    }

    // 1e. StartOk phase: EOF -> clean exit.
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        drop(client);
        handle.await.unwrap().unwrap();
    }

    // 1f. StartOk phase: non-zero channel or non-method frame -> ConnectionClose(UNEXPECTED_FRAME).
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        write_frame(&mut client, &RawFrame::header(0, Bytes::from_static(b"x")))
            .await
            .unwrap();
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::UNEXPECTED_FRAME
        ));
        handle.await.unwrap().unwrap();
    }

    // 1g. StartOk phase: wrong AMQP method on ch0 -> ConnectionClose(UNEXPECTED_FRAME).
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(&mut client, 0, &AmqpMethod::ConnectionCloseOk).await;
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::UNEXPECTED_FRAME
        ));
        handle.await.unwrap().unwrap();
    }

    // 1h. StartOk phase: corrupt/unsupported method id on ch0 -> ConnectionClose(NOT_IMPLEMENTED).
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        write_frame(
            &mut client,
            &RawFrame::method(0, Bytes::from_static(&[0, 99, 0, 99])),
        )
        .await
        .unwrap();
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::NOT_IMPLEMENTED
        ));
        handle.await.unwrap().unwrap();
    }

    // 1i. SASL failure cases: without authentication_failure_close (silent close),
    // PLAIN 1-part, PLAIN mismatched authzid, AMQPLAIN <4 bytes, EXTERNAL mismatched authzid,
    // unsupported mechanism.
    let bad_sasl_cases: Vec<(&str, Vec<u8>, Option<String>, bool)> = vec![
        ("PLAIN", b"\0guest\0wrong".to_vec(), None, false),
        ("PLAIN", b"onlyonepart".to_vec(), None, true),
        ("PLAIN", b"other\0guest\0guest".to_vec(), None, true),
        ("AMQPLAIN", b"xx".to_vec(), None, true),
        ("AMQPLAIN", b"\x00\x00\x00\x00".to_vec(), None, true),
        ("EXTERNAL", b"wrong-id".to_vec(), Some("guest".into()), true),
        ("CRAM-MD5", b"payload".to_vec(), None, true),
    ];
    for (mech, resp, cert, want_close) in bad_sasl_cases {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), cert);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: caps_props(false, false, want_close),
                mechanism: mech.into(),
                response: resp,
                locale: "en_US".into(),
            },
        )
        .await;
        if want_close {
            let (_, m) = recv_method(&mut client).await;
            assert!(
                matches!(m, AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::ACCESS_REFUSED),
                "mechanism {mech} expected ACCESS_REFUSED, got {m:?}"
            );
        } else {
            assert!(read_frame(&mut client, 131_072).await.is_err());
        }
        handle.await.unwrap().unwrap();
    }

    // 1j. SASL success edge cases: 2-part PLAIN ("guest\0guest") AND 4-byte length-prefixed AMQPLAIN.
    {
        // 2-part PLAIN
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(m, AmqpMethod::ConnectionTune { .. }));
        drop(client);
        handle.await.unwrap().unwrap();

        // 4-byte length-prefixed AMQPLAIN
        let mut inner = WireWriter::with_capacity(64);
        inner.write_short_str("LOGIN");
        inner.write_field_value(&FieldValue::LongString("guest".into()));
        inner.write_short_str("PASSWORD");
        inner.write_field_value(&FieldValue::LongString("guest".into()));
        let entries = inner.finish();
        let mut prefixed = WireWriter::with_capacity(entries.len() + 4);
        prefixed.write_u32(entries.len() as u32);
        let mut prefixed_bytes = prefixed.finish().to_vec();
        prefixed_bytes.extend_from_slice(&entries);

        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "AMQPLAIN".into(),
                response: prefixed_bytes,
                locale: "en_US".into(),
            },
        )
        .await;
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(m, AmqpMethod::ConnectionTune { .. }));
        drop(client);
        handle.await.unwrap().unwrap();
    }

    // 1k. TuneOk phase error paths: protocol error, non-method/ch!=0, wrong method, frame_max < 4096.
    {
        // Protocol frame error during TuneOk
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let _ = recv_method(&mut client).await;
        client
            .write_all(&[FRAME_METHOD, 0, 0, 0, 0, 0, 4, 0, 10, 0, 31, 0xEE])
            .await
            .unwrap();
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::FRAME_ERROR
        ));
        handle.await.unwrap().unwrap();

        // Wrong channel during TuneOk
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            1,
            &AmqpMethod::ConnectionTuneOk {
                channel_max: 0,
                frame_max: 0,
                heartbeat: 0,
            },
        )
        .await;
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::UNEXPECTED_FRAME
        ));
        handle.await.unwrap().unwrap();

        // Wrong method during TuneOk
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let _ = recv_method(&mut client).await;
        send_method(&mut client, 0, &AmqpMethod::ConnectionCloseOk).await;
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::UNEXPECTED_FRAME
        ));
        handle.await.unwrap().unwrap();

        // frame_max below MIN_FRAME_MAX (4096)
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionTuneOk {
                channel_max: 16,
                frame_max: 1024,
                heartbeat: 0,
            },
        )
        .await;
        let (_, m) = recv_method(&mut client).await;
        assert!(matches!(
            m,
            AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::SYNTAX_ERROR
        ));
        handle.await.unwrap().unwrap();
    }

    // 1l. ConnectionOpen phase error paths: protocol error, EOF, ch!=0, wrong method, unknown vhost.
    {
        for case in ["proto_err", "eof", "bad_ch", "wrong_method", "bad_vhost"] {
            let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
            client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
            let _ = recv_method(&mut client).await;
            send_method(
                &mut client,
                0,
                &AmqpMethod::ConnectionStartOk {
                    client_properties: FieldTable::new(),
                    mechanism: "PLAIN".into(),
                    response: b"\0guest\0guest".to_vec(),
                    locale: "en_US".into(),
                },
            )
            .await;
            let _ = recv_method(&mut client).await;
            // Passing 0s also exercises negotiate_u16/negotiate_u32 client==0 branches!
            send_method(
                &mut client,
                0,
                &AmqpMethod::ConnectionTuneOk {
                    channel_max: 0,
                    frame_max: 0,
                    heartbeat: 0,
                },
            )
            .await;

            match case {
                "proto_err" => {
                    client
                        .write_all(&[FRAME_METHOD, 0, 0, 0, 0, 0, 4, 0, 10, 0, 40, 0xAA])
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut client).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::FRAME_ERROR
                    ));
                }
                "eof" => {
                    drop(client);
                }
                "bad_ch" => {
                    write_frame(&mut client, &RawFrame::header(1, Bytes::from_static(b"x")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut client).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "wrong_method" => {
                    send_method(&mut client, 0, &AmqpMethod::TxSelect).await;
                    let (_, m) = recv_method(&mut client).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: c, .. } if c == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "bad_vhost" => {
                    send_method(
                        &mut client,
                        0,
                        &AmqpMethod::ConnectionOpen {
                            virtual_host: "/does-not-exist".into(),
                            reserved_1: String::new(),
                            reserved_2: false,
                        },
                    )
                    .await;
                    let (_, m) = recv_method(&mut client).await;
                    assert!(matches!(m, AmqpMethod::ConnectionClose { .. }));
                }
                _ => unreachable!(),
            }
            handle.await.unwrap().unwrap();
        }
    }
}

// =========================================================================
// 2. Inbound frame & state machine protocol violation paths
// =========================================================================

#[tokio::test]
async fn session_frame_errors_channel_state_and_protocol_violations() {
    let dir = tempdir().unwrap();
    let broker = open_test_broker(dir.path());

    // Helper closure pattern via macro/loop for one-shot violation checks
    let run_violation = |case: &'static str| {
        let broker = Arc::clone(&broker);
        async move {
            let (mut c, _tx, handle) = spawn_duplex_session(broker, None);
            do_handshake(&mut c, FieldTable::new(), 4, 131_072, 0).await;

            // Inbound heartbeat frame on open connection is accepted cleanly.
            write_frame(&mut c, &RawFrame::heartbeat()).await.unwrap();

            match case {
                "non_method_ch0" => {
                    write_frame(&mut c, &RawFrame::header(0, Bytes::from_static(b"x")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "bad_method_ch0" => {
                    write_frame(
                        &mut c,
                        &RawFrame::method(0, Bytes::from_static(&[0, 99, 0, 1])),
                    )
                    .await
                    .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::NOT_IMPLEMENTED
                    ));
                }
                "unexpected_method_ch0" => {
                    send_method(&mut c, 0, &AmqpMethod::TxSelect).await;
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::COMMAND_INVALID
                    ));
                }
                "close_ok_ch0" => {
                    send_method(&mut c, 0, &AmqpMethod::ConnectionCloseOk).await;
                }
                "channel_exceeds_max" => {
                    send_method(
                        &mut c,
                        5,
                        &AmqpMethod::ChannelOpen {
                            reserved_1: String::new(),
                        },
                    )
                    .await;
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CHANNEL_ERROR
                    ));
                }
                "bad_method_ch1" => {
                    open_channel(&mut c, 1).await;
                    write_frame(
                        &mut c,
                        &RawFrame::method(1, Bytes::from_static(&[0, 88, 0, 88])),
                    )
                    .await
                    .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::NOT_IMPLEMENTED
                    ));
                }
                "duplicate_channel_open" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::ChannelOpen {
                            reserved_1: String::new(),
                        },
                    )
                    .await;
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CHANNEL_ERROR
                    ));
                }
                "method_on_closed_ch" => {
                    send_method(&mut c, 2, &AmqpMethod::TxSelect).await;
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CHANNEL_ERROR
                    ));
                }
                "method_during_pending_publish" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::BasicPublish {
                            reserved_1: 0,
                            exchange: String::new(),
                            routing_key: "rk".into(),
                            mandatory: false,
                            immediate: false,
                        },
                    )
                    .await;
                    send_method(&mut c, 1, &AmqpMethod::TxSelect).await;
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "header_on_closed_ch" => {
                    write_frame(&mut c, &RawFrame::header(2, Bytes::from_static(b"x")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CHANNEL_ERROR
                    ));
                }
                "header_without_publish" => {
                    open_channel(&mut c, 1).await;
                    write_frame(&mut c, &RawFrame::header(1, Bytes::from_static(b"x")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "duplicate_header" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::BasicPublish {
                            reserved_1: 0,
                            exchange: String::new(),
                            routing_key: "rk".into(),
                            mandatory: false,
                            immediate: false,
                        },
                    )
                    .await;
                    let hdr = encode_content_header(&ContentHeader {
                        class_id: BASIC_CLASS_ID,
                        weight: 0,
                        body_size: 5,
                        properties: BasicProperties::default(),
                    });
                    write_frame(&mut c, &RawFrame::header(1, hdr.clone()))
                        .await
                        .unwrap();
                    write_frame(&mut c, &RawFrame::header(1, hdr)).await.unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "malformed_header" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::BasicPublish {
                            reserved_1: 0,
                            exchange: String::new(),
                            routing_key: "rk".into(),
                            mandatory: false,
                            immediate: false,
                        },
                    )
                    .await;
                    write_frame(&mut c, &RawFrame::header(1, Bytes::from_static(b"\x00")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::FRAME_ERROR
                    ));
                }
                "wrong_header_class_id" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::BasicPublish {
                            reserved_1: 0,
                            exchange: String::new(),
                            routing_key: "rk".into(),
                            mandatory: false,
                            immediate: false,
                        },
                    )
                    .await;
                    let hdr = encode_content_header(&ContentHeader {
                        class_id: 50, // not BASIC_CLASS_ID (60)
                        weight: 0,
                        body_size: 0,
                        properties: BasicProperties::default(),
                    });
                    write_frame(&mut c, &RawFrame::header(1, hdr)).await.unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::FRAME_ERROR
                    ));
                }
                "body_on_closed_ch" => {
                    write_frame(&mut c, &RawFrame::body(2, Bytes::from_static(b"hi")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CHANNEL_ERROR
                    ));
                }
                "body_without_publish" => {
                    open_channel(&mut c, 1).await;
                    write_frame(&mut c, &RawFrame::body(1, Bytes::from_static(b"hi")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "body_before_header" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::BasicPublish {
                            reserved_1: 0,
                            exchange: String::new(),
                            routing_key: "rk".into(),
                            mandatory: false,
                            immediate: false,
                        },
                    )
                    .await;
                    write_frame(&mut c, &RawFrame::body(1, Bytes::from_static(b"hi")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::UNEXPECTED_FRAME
                    ));
                }
                "body_exceeds_header_size" => {
                    open_channel(&mut c, 1).await;
                    send_method(
                        &mut c,
                        1,
                        &AmqpMethod::BasicPublish {
                            reserved_1: 0,
                            exchange: String::new(),
                            routing_key: "rk".into(),
                            mandatory: false,
                            immediate: false,
                        },
                    )
                    .await;
                    let hdr = encode_content_header(&ContentHeader {
                        class_id: BASIC_CLASS_ID,
                        weight: 0,
                        body_size: 2,
                        properties: BasicProperties::default(),
                    });
                    write_frame(&mut c, &RawFrame::header(1, hdr)).await.unwrap();
                    write_frame(&mut c, &RawFrame::body(1, Bytes::from_static(b"12345")))
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::FRAME_ERROR
                    ));
                }
                "proto_err_in_session" => {
                    c.write_all(&[FRAME_BODY, 0, 1, 0, 0, 0, 1, b'a', 0xFF])
                        .await
                        .unwrap();
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::FRAME_ERROR
                    ));
                }
                "server_only_method_from_client" => {
                    open_channel(&mut c, 1).await;
                    send_method(&mut c, 1, &AmqpMethod::ExchangeDeclareOk).await;
                    let (_, m) = recv_method(&mut c).await;
                    assert!(matches!(
                        m,
                        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::COMMAND_INVALID
                    ));
                }
                _ => unreachable!(),
            }

            handle.await.unwrap().unwrap();
        }
    };

    for case in [
        "non_method_ch0",
        "bad_method_ch0",
        "unexpected_method_ch0",
        "close_ok_ch0",
        "channel_exceeds_max",
        "bad_method_ch1",
        "duplicate_channel_open",
        "method_on_closed_ch",
        "method_during_pending_publish",
        "header_on_closed_ch",
        "header_without_publish",
        "duplicate_header",
        "malformed_header",
        "wrong_header_class_id",
        "body_on_closed_ch",
        "body_without_publish",
        "body_before_header",
        "body_exceeds_header_size",
        "proto_err_in_session",
        "server_only_method_from_client",
    ] {
        run_violation(case).await;
    }

    // Also verify stale non-close method & non-method frames on a closing channel are ignored.
    {
        let (mut c, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        do_handshake(&mut c, FieldTable::new(), 16, 131_072, 0).await;
        open_channel(&mut c, 1).await;
        // Trigger soft channel error (passive declare non-existent queue).
        send_method(
            &mut c,
            1,
            &AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "missing.q".into(),
                passive: true,
                durable: false,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
        let (ch, m) = recv_method(&mut c).await;
        assert_eq!(ch, 1);
        assert!(matches!(m, AmqpMethod::ChannelClose { .. }));
        // Send stale non-close method and non-method frame while channel is closing -> ignored.
        send_method(&mut c, 1, &AmqpMethod::TxSelect).await;
        write_frame(&mut c, &RawFrame::header(1, Bytes::from_static(b"stale")))
            .await
            .unwrap();
        // Complete channel close handshake & reopen channel 1.
        send_method(&mut c, 1, &AmqpMethod::ChannelCloseOk).await;
        open_channel(&mut c, 1).await;
        send_method(
            &mut c,
            0,
            &AmqpMethod::ConnectionClose {
                reply_code: 200,
                reply_text: "ok".into(),
                class_id: 0,
                method_id: 0,
            },
        )
        .await;
        let (_, m) = recv_method(&mut c).await;
        assert!(matches!(m, AmqpMethod::ConnectionCloseOk));
        handle.await.unwrap().unwrap();
    }
}

// =========================================================================
// 3. Complete channel method coverage
// =========================================================================

#[tokio::test]
async fn channel_methods_complete_coverage() {
    let dir = tempdir().unwrap();
    let broker = open_test_broker(dir.path());
    let (mut c, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
    do_handshake(&mut c, caps_props(true, true, true), 16, 131_072, 0).await;
    open_channel(&mut c, 1).await;

    // Channel.Flow & inbound Channel.FlowOk
    send_method(&mut c, 1, &AmqpMethod::ChannelFlow { active: false }).await;
    assert_eq!(
        recv_method(&mut c).await,
        (1, AmqpMethod::ChannelFlowOk { active: false })
    );
    send_method(&mut c, 1, &AmqpMethod::ChannelFlow { active: true }).await;
    assert_eq!(
        recv_method(&mut c).await,
        (1, AmqpMethod::ChannelFlowOk { active: true })
    );
    send_method(&mut c, 1, &AmqpMethod::ChannelFlowOk { active: true }).await;

    // Exchange.Declare (nowait=false & true), Exchange.Bind, Exchange.Unbind, Exchange.Delete
    send_method(
        &mut c,
        1,
        &AmqpMethod::ExchangeDeclare {
            reserved_1: 0,
            exchange: "ex.src".into(),
            exchange_type: "direct".into(),
            passive: false,
            durable: false,
            auto_delete: false,
            internal: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::ExchangeDeclareOk));

    send_method(
        &mut c,
        1,
        &AmqpMethod::ExchangeDeclare {
            reserved_1: 0,
            exchange: "ex.dst".into(),
            exchange_type: "direct".into(),
            passive: false,
            durable: false,
            auto_delete: false,
            internal: false,
            nowait: true,
            arguments: FieldTable::new(),
        },
    )
    .await;

    send_method(
        &mut c,
        1,
        &AmqpMethod::ExchangeBind {
            reserved_1: 0,
            destination: "ex.dst".into(),
            source: "ex.src".into(),
            routing_key: "k1".into(),
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::ExchangeBindOk));

    send_method(
        &mut c,
        1,
        &AmqpMethod::ExchangeUnbind {
            reserved_1: 0,
            destination: "ex.dst".into(),
            source: "ex.src".into(),
            routing_key: "k1".into(),
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::ExchangeUnbindOk));

    send_method(
        &mut c,
        1,
        &AmqpMethod::ExchangeDelete {
            reserved_1: 0,
            exchange: "ex.dst".into(),
            if_unused: false,
            nowait: false,
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::ExchangeDeleteOk));

    // Passive Queue.Declare with empty name before any declaration -> soft ChannelClose(NOT_FOUND).
    send_method(
        &mut c,
        1,
        &AmqpMethod::QueueDeclare {
            reserved_1: 0,
            queue: String::new(),
            passive: true,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    let (_, m) = recv_method(&mut c).await;
    assert!(matches!(
        m,
        AmqpMethod::ChannelClose { reply_code: rc, .. } if rc == reply_code::NOT_FOUND
    ));
    send_method(&mut c, 1, &AmqpMethod::ChannelCloseOk).await;
    open_channel(&mut c, 1).await;

    // Declare queue, then passive declare with empty name resolves last_declared_queue!
    send_method(
        &mut c,
        1,
        &AmqpMethod::QueueDeclare {
            reserved_1: 0,
            queue: "q.methods".into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert!(matches!(
        recv_method(&mut c).await.1,
        AmqpMethod::QueueDeclareOk { queue, .. } if queue == "q.methods"
    ));
    send_method(
        &mut c,
        1,
        &AmqpMethod::QueueDeclare {
            reserved_1: 0,
            queue: String::new(),
            passive: true,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert!(matches!(
        recv_method(&mut c).await.1,
        AmqpMethod::QueueDeclareOk { queue, .. } if queue == "q.methods"
    ));

    // Queue.Bind & Queue.Unbind
    send_method(
        &mut c,
        1,
        &AmqpMethod::QueueBind {
            reserved_1: 0,
            queue: "q.methods".into(),
            exchange: "ex.src".into(),
            routing_key: "rk".into(),
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::QueueBindOk));

    send_method(
        &mut c,
        1,
        &AmqpMethod::QueueUnbind {
            reserved_1: 0,
            queue: "q.methods".into(),
            exchange: "ex.src".into(),
            routing_key: "rk".into(),
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::QueueUnbindOk));

    // Basic.Get on empty queue -> BasicGetEmpty
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "q.methods".into(),
            no_ack: false,
        },
    )
    .await;
    assert!(matches!(
        recv_method(&mut c).await.1,
        AmqpMethod::BasicGetEmpty { .. }
    ));

    // Zero-body BasicPublish -> succeeds immediately upon ContentHeader!
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicPublish {
            reserved_1: 0,
            exchange: String::new(),
            routing_key: "q.methods".into(),
            mandatory: false,
            immediate: false,
        },
    )
    .await;
    let empty_hdr = encode_content_header(&ContentHeader {
        class_id: BASIC_CLASS_ID,
        weight: 0,
        body_size: 0,
        properties: BasicProperties::default(),
    });
    write_frame(&mut c, &RawFrame::header(1, empty_hdr.clone()))
        .await
        .unwrap();
    c.flush().await.unwrap();

    // Basic.Get -> BasicGetOk + Header (no body frame since size==0), then BasicReject(requeue=true)
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "q.methods".into(),
            no_ack: false,
        },
    )
    .await;
    let dtag1 = match recv_method(&mut c).await.1 {
        AmqpMethod::BasicGetOk { delivery_tag, .. } => delivery_tag,
        other => panic!("expected BasicGetOk, got {other:?}"),
    };
    let h = read_frame(&mut c, 131_072).await.unwrap();
    assert_eq!(h.frame_type, FRAME_HEADER);
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicReject {
            delivery_tag: dtag1,
            requeue: true,
        },
    )
    .await;

    // Basic.Get -> BasicNack(requeue=true)
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "q.methods".into(),
            no_ack: false,
        },
    )
    .await;
    let dtag2 = match recv_method(&mut c).await.1 {
        AmqpMethod::BasicGetOk { delivery_tag, .. } => delivery_tag,
        other => panic!("expected BasicGetOk, got {other:?}"),
    };
    let _ = read_frame(&mut c, 131_072).await.unwrap();
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicNack {
            delivery_tag: dtag2,
            multiple: false,
            requeue: true,
        },
    )
    .await;

    // Basic.Get -> BasicRecoverAsync(requeue=true) -> Basic.Get -> BasicRecover(requeue=true) -> BasicRecoverOk
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "q.methods".into(),
            no_ack: false,
        },
    )
    .await;
    let _ = recv_method(&mut c).await;
    let _ = read_frame(&mut c, 131_072).await.unwrap();
    send_method(&mut c, 1, &AmqpMethod::BasicRecoverAsync { requeue: true }).await;

    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "q.methods".into(),
            no_ack: false,
        },
    )
    .await;
    let _ = recv_method(&mut c).await;
    let _ = read_frame(&mut c, 131_072).await.unwrap();
    send_method(&mut c, 1, &AmqpMethod::BasicRecover { requeue: true }).await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::BasicRecoverOk));

    // Queue.Purge
    send_method(
        &mut c,
        1,
        &AmqpMethod::QueuePurge {
            reserved_1: 0,
            queue: "q.methods".into(),
            nowait: false,
        },
    )
    .await;
    assert!(matches!(
        recv_method(&mut c).await.1,
        AmqpMethod::QueuePurgeOk { message_count: 1 }
    ));

    // Basic.Consume & Basic.Cancel
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicConsume {
            reserved_1: 0,
            queue: "q.methods".into(),
            consumer_tag: "my-ctag".into(),
            no_local: false,
            no_ack: true,
            exclusive: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert_eq!(
        recv_method(&mut c).await,
        (
            1,
            AmqpMethod::BasicConsumeOk {
                consumer_tag: "my-ctag".into()
            }
        )
    );
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicCancel {
            consumer_tag: "my-ctag".into(),
            nowait: false,
        },
    )
    .await;
    assert_eq!(
        recv_method(&mut c).await,
        (
            1,
            AmqpMethod::BasicCancelOk {
                consumer_tag: "my-ctag".into()
            }
        )
    );

    // Queue.Delete
    send_method(
        &mut c,
        1,
        &AmqpMethod::QueueDelete {
            reserved_1: 0,
            queue: "q.methods".into(),
            if_unused: false,
            if_empty: false,
            nowait: false,
        },
    )
    .await;
    assert_eq!(
        recv_method(&mut c).await,
        (1, AmqpMethod::QueueDeleteOk { message_count: 0 })
    );

    // Zero-body publish to non-existent exchange triggers apply_amqp_error (line 1023).
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicPublish {
            reserved_1: 0,
            exchange: "no.such.exchange".into(),
            routing_key: "rk".into(),
            mandatory: false,
            immediate: false,
        },
    )
    .await;
    write_frame(&mut c, &RawFrame::header(1, empty_hdr))
        .await
        .unwrap();
    c.flush().await.unwrap();
    assert!(matches!(
        recv_method(&mut c).await.1,
        AmqpMethod::ChannelClose { reply_code: rc, .. } if rc == reply_code::NOT_FOUND
    ));
    send_method(&mut c, 1, &AmqpMethod::ChannelCloseOk).await;

    // Non-empty body publish to non-existent exchange triggers apply_amqp_error (line 1067).
    open_channel(&mut c, 1).await;
    send_method(
        &mut c,
        1,
        &AmqpMethod::BasicPublish {
            reserved_1: 0,
            exchange: "no.such.exchange".into(),
            routing_key: "rk".into(),
            mandatory: false,
            immediate: false,
        },
    )
    .await;
    let body_hdr = encode_content_header(&ContentHeader {
        class_id: BASIC_CLASS_ID,
        weight: 0,
        body_size: 4,
        properties: BasicProperties::default(),
    });
    write_frame(&mut c, &RawFrame::header(1, body_hdr))
        .await
        .unwrap();
    write_frame(&mut c, &RawFrame::body(1, Bytes::from_static(b"oops")))
        .await
        .unwrap();
    c.flush().await.unwrap();
    assert!(matches!(
        recv_method(&mut c).await.1,
        AmqpMethod::ChannelClose { reply_code: rc, .. } if rc == reply_code::NOT_FOUND
    ));
    send_method(&mut c, 1, &AmqpMethod::ChannelCloseOk).await;

    // ConfirmSelect with nowait=true & nowait=false
    open_channel(&mut c, 1).await;
    send_method(&mut c, 1, &AmqpMethod::ConfirmSelect { nowait: true }).await;
    send_method(&mut c, 1, &AmqpMethod::ConfirmSelect { nowait: false }).await;
    assert_eq!(recv_method(&mut c).await, (1, AmqpMethod::ConfirmSelectOk));

    // Soft errors on ExchangeDeclare (mismatched type), ExchangeBind (missing dst),
    // QueueBind (missing queue), QueueDelete (missing queue), BasicConsume (missing queue),
    // BasicGet (missing queue) exercise each method's `?` error propagation path.
    let soft_err_methods: Vec<AmqpMethod> = vec![
        AmqpMethod::ExchangeDeclare {
            reserved_1: 0,
            exchange: "ex.src".into(),
            exchange_type: "fanout".into(),
            passive: false,
            durable: false,
            auto_delete: false,
            internal: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
        AmqpMethod::ExchangeBind {
            reserved_1: 0,
            destination: "ex.missing".into(),
            source: "ex.src".into(),
            routing_key: "k".into(),
            nowait: false,
            arguments: FieldTable::new(),
        },
        AmqpMethod::QueueBind {
            reserved_1: 0,
            queue: "q.missing".into(),
            exchange: "ex.src".into(),
            routing_key: "k".into(),
            nowait: false,
            arguments: FieldTable::new(),
        },
        AmqpMethod::BasicConsume {
            reserved_1: 0,
            queue: "q.missing".into(),
            consumer_tag: String::new(),
            no_local: false,
            no_ack: false,
            exclusive: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
        AmqpMethod::BasicGet {
            reserved_1: 0,
            queue: "q.missing".into(),
            no_ack: false,
        },
    ];
    for err_method in soft_err_methods {
        send_method(&mut c, 1, &err_method).await;
        assert!(matches!(
            recv_method(&mut c).await.1,
            AmqpMethod::ChannelClose { .. }
        ));
        send_method(&mut c, 1, &AmqpMethod::ChannelCloseOk).await;
        open_channel(&mut c, 1).await;
    }

    // Client-initiated Channel.Close -> Channel.CloseOk
    open_channel(&mut c, 2).await;
    send_method(
        &mut c,
        2,
        &AmqpMethod::ChannelClose {
            reply_code: 200,
            reply_text: "bye".into(),
            class_id: 0,
            method_id: 0,
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (2, AmqpMethod::ChannelCloseOk));

    send_method(
        &mut c,
        0,
        &AmqpMethod::ConnectionClose {
            reply_code: 200,
            reply_text: "done".into(),
            class_id: 0,
            method_id: 0,
        },
    )
    .await;
    assert_eq!(recv_method(&mut c).await, (0, AmqpMethod::ConnectionCloseOk));
    handle.await.unwrap().unwrap();
}

// =========================================================================
// 4. Initial blocked state, batch events, consumer_cancel_notify, force_close & shutdown
// =========================================================================

#[tokio::test]
async fn blocked_on_connect_cancel_notify_batch_events_force_close_and_shutdown() {
    let dir = tempdir().unwrap();
    let broker = open_test_broker(dir.path());

    // 4a. Broker already blocked before connection opens -> immediate Connection.Blocked,
    // then Connection.Unblocked when cleared.
    broker.set_blocked(true, "high memory");
    let (mut c1, _tx1, h1) = spawn_duplex_session(Arc::clone(&broker), None);
    do_handshake(&mut c1, caps_props(true, true, true), 16, 131_072, 0).await;
    assert_eq!(
        recv_method(&mut c1).await,
        (
            0,
            AmqpMethod::ConnectionBlocked {
                reason: "high memory".into()
            }
        )
    );
    broker.set_blocked(false, "");
    assert_eq!(
        recv_method(&mut c1).await,
        (0, AmqpMethod::ConnectionUnblocked)
    );

    // 4b. Batch event draining: pre-populate 8 messages, then BasicConsume.
    open_channel(&mut c1, 1).await;
    send_method(
        &mut c1,
        1,
        &AmqpMethod::QueueDeclare {
            reserved_1: 0,
            queue: "q.batch".into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    let _ = recv_method(&mut c1).await;

    for i in 0..8u32 {
        let body = format!("m-{i}");
        send_method(
            &mut c1,
            1,
            &AmqpMethod::BasicPublish {
                reserved_1: 0,
                exchange: String::new(),
                routing_key: "q.batch".into(),
                mandatory: false,
                immediate: false,
            },
        )
        .await;
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: body.len() as u64,
            properties: BasicProperties::default(),
        });
        write_frame(&mut c1, &RawFrame::header(1, hdr))
            .await
            .unwrap();
        write_frame(&mut c1, &RawFrame::body(1, Bytes::from(body)))
            .await
            .unwrap();
    }
    c1.flush().await.unwrap();

    send_method(
        &mut c1,
        1,
        &AmqpMethod::BasicConsume {
            reserved_1: 0,
            queue: "q.batch".into(),
            consumer_tag: "c-batch".into(),
            no_local: false,
            no_ack: true,
            exclusive: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    assert!(matches!(
        recv_method(&mut c1).await.1,
        AmqpMethod::BasicConsumeOk { .. }
    ));
    for _ in 0..8 {
        assert!(matches!(
            recv_method(&mut c1).await.1,
            AmqpMethod::BasicDeliver { .. }
        ));
        assert_eq!(read_frame(&mut c1, 131_072).await.unwrap().frame_type, FRAME_HEADER);
        assert_eq!(read_frame(&mut c1, 131_072).await.unwrap().frame_type, FRAME_BODY);
    }

    // 4c. consumer_cancel_notify = true receives Basic.Cancel when queue is deleted.
    broker
        .delete_queue(None, None, "/", "q.batch", false, false, true)
        .unwrap();
    assert_eq!(
        recv_method(&mut c1).await,
        (
            1,
            AmqpMethod::BasicCancel {
                consumer_tag: "c-batch".into(),
                nowait: true
            }
        )
    );

    // 4d. Force close connection via broker management API -> ConnectionClose(CONNECTION_FORCED).
    let conn_name = broker.list_connections()[0].name.clone();
    assert!(broker.force_close_connection_by_name(&conn_name));
    assert!(matches!(
        recv_method(&mut c1).await.1,
        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CONNECTION_FORCED
    ));
    h1.await.unwrap().unwrap();

    // 4e. consumer_cancel_notify = false ignores ConsumerCancelled, and shutdown sends ConnectionClose.
    let (mut c2, tx2, h2) = spawn_duplex_session(Arc::clone(&broker), None);
    do_handshake(&mut c2, caps_props(false, false, false), 16, 131_072, 0).await;
    open_channel(&mut c2, 1).await;
    send_method(
        &mut c2,
        1,
        &AmqpMethod::QueueDeclare {
            reserved_1: 0,
            queue: "q.nocancel".into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    let _ = recv_method(&mut c2).await;
    send_method(
        &mut c2,
        1,
        &AmqpMethod::BasicConsume {
            reserved_1: 0,
            queue: "q.nocancel".into(),
            consumer_tag: "c-nocancel".into(),
            no_local: false,
            no_ack: true,
            exclusive: false,
            nowait: false,
            arguments: FieldTable::new(),
        },
    )
    .await;
    let _ = recv_method(&mut c2).await;

    broker
        .delete_queue(None, None, "/", "q.nocancel", false, false, true)
        .unwrap();
    // Next RPC on channel 1 should get BasicQosOk directly (no BasicCancel emitted).
    send_method(
        &mut c2,
        1,
        &AmqpMethod::BasicQos {
            prefetch_size: 0,
            prefetch_count: 10,
            global: false,
        },
    )
    .await;
    assert_eq!(recv_method(&mut c2).await, (1, AmqpMethod::BasicQosOk));

    // Shutdown signal sends ConnectionClose(CONNECTION_FORCED).
    tx2.send_replace(true);
    assert!(matches!(
        recv_method(&mut c2).await.1,
        AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::CONNECTION_FORCED
    ));
    h2.await.unwrap().unwrap();
}

// =========================================================================
// 5. AMQPS server TLS handshake failure & shutdown while client pending
// =========================================================================

#[tokio::test]
async fn amqps_tls_handshake_failure_and_shutdown_during_pending_handshake() {
    let dir = tempdir().unwrap();
    let broker = open_test_broker(dir.path());

    let cert = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("srv.pem");
    let key_path = dir.path().join("srv.key");
    fs::write(&cert_path, cert.cert.pem()).unwrap();
    fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path,
        key_path,
        client_ca_path: None,
        alpn_protocols: vec![],
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn(start_amqps_server(
        listener,
        acceptor,
        Arc::clone(&broker),
        shutdown_rx,
    ));

    // Client 1 sends invalid plain bytes -> triggers TLS handshake failure branch cleanly.
    {
        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain.write_all(b"NOT_A_TLS_CLIENT_HELLO\r\n").await.unwrap();
        plain.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Client 2 opens TCP and stalls mid-handshake while server shuts down.
    let _stalled = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    shutdown_tx.send_replace(true);

    tokio::time::timeout(Duration::from_secs(3), srv)
        .await
        .expect("amqps server shutdown timed out")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn event_ordering_immediate_reject_tune_ok_bounds_and_unlimited_frame_split() {
    use rustmq_proto_amqp::frame::split_body_frames;

    // 1. split_body_frames with frame_max == 0 (unlimited) must not fragment into 1-byte frames.
    let body = Bytes::from(vec![b'a'; 2048]);
    let frames = split_body_frames(1, &body, 0);
    assert_eq!(
        frames.len(),
        1,
        "frame_max=0 means unlimited; must not split into 1-byte frames"
    );

    let dir = tempdir().unwrap();
    let broker = open_test_broker(dir.path());

    // 2. Connection.TuneOk exceeding server frame_max or channel_max must be rejected (NOT_ALLOWED).
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let (_, tune) = recv_method(&mut client).await;
        let (srv_ch_max, srv_frame_max) = match tune {
            AmqpMethod::ConnectionTune {
                channel_max,
                frame_max,
                ..
            } => (channel_max, frame_max),
            other => panic!("expected Connection.Tune, got {other:?}"),
        };
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionTuneOk {
                channel_max: srv_ch_max,
                frame_max: srv_frame_max + 4096,
                heartbeat: 0,
            },
        )
        .await;
        let (_, close) = recv_method(&mut client).await;
        assert!(
            matches!(
                close,
                AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::NOT_ALLOWED
            ),
            "expected NOT_ALLOWED when TuneOk frame_max exceeds server limit, got {close:?}"
        );
        handle.await.unwrap().unwrap();
    }

    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        client.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let _ = recv_method(&mut client).await;
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionStartOk {
                client_properties: FieldTable::new(),
                mechanism: "PLAIN".into(),
                response: b"\0guest\0guest".to_vec(),
                locale: "en_US".into(),
            },
        )
        .await;
        let (_, tune) = recv_method(&mut client).await;
        let (srv_ch_max, srv_frame_max) = match tune {
            AmqpMethod::ConnectionTune {
                channel_max,
                frame_max,
                ..
            } => (channel_max, frame_max),
            other => panic!("expected Connection.Tune, got {other:?}"),
        };
        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionTuneOk {
                channel_max: srv_ch_max + 1,
                frame_max: srv_frame_max,
                heartbeat: 0,
            },
        )
        .await;
        let (_, close) = recv_method(&mut client).await;
        assert!(
            matches!(
                close,
                AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::NOT_ALLOWED
            ),
            "expected NOT_ALLOWED when TuneOk channel_max exceeds server limit, got {close:?}"
        );
        handle.await.unwrap().unwrap();
    }

    // 3. Basic.Publish(immediate=true) must be rejected with 540 NOT_IMPLEMENTED.
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        do_handshake(&mut client, FieldTable::new(), 0, 0, 0).await;
        open_channel(&mut client, 1).await;
        send_method(
            &mut client,
            1,
            &AmqpMethod::BasicPublish {
                reserved_1: 0,
                exchange: String::new(),
                routing_key: "q.imm".into(),
                mandatory: false,
                immediate: true,
            },
        )
        .await;
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: 2,
            properties: BasicProperties::default(),
        });
        write_frame(&mut client, &RawFrame::header(1, hdr))
            .await
            .unwrap();
        write_frame(&mut client, &RawFrame::body(1, Bytes::from_static(b"hi")))
            .await
            .unwrap();
        client.flush().await.unwrap();
        let (_, close) = recv_method(&mut client).await;
        assert!(
            matches!(
                close,
                AmqpMethod::ConnectionClose { reply_code: rc, .. } if rc == reply_code::NOT_IMPLEMENTED
            ),
            "expected NOT_IMPLEMENTED (540) for immediate=true publish, got {close:?}"
        );
        handle.await.unwrap().unwrap();
    }

    // 4. Tx.Commit must emit Basic.Return BEFORE Tx.CommitOk for mandatory unroutable publish.
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        do_handshake(&mut client, FieldTable::new(), 0, 0, 0).await;
        open_channel(&mut client, 1).await;
        send_method(&mut client, 1, &AmqpMethod::TxSelect).await;
        assert!(matches!(recv_method(&mut client).await.1, AmqpMethod::TxSelectOk));

        send_method(
            &mut client,
            1,
            &AmqpMethod::BasicPublish {
                reserved_1: 0,
                exchange: String::new(),
                routing_key: "no.such.queue.tx".into(),
                mandatory: true,
                immediate: false,
            },
        )
        .await;
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: 3,
            properties: BasicProperties::default(),
        });
        write_frame(&mut client, &RawFrame::header(1, hdr))
            .await
            .unwrap();
        write_frame(&mut client, &RawFrame::body(1, Bytes::from_static(b"ret")))
            .await
            .unwrap();
        send_method(&mut client, 1, &AmqpMethod::TxCommit).await;

        let (ch, first) = recv_method(&mut client).await;
        assert_eq!(ch, 1);
        assert!(
            matches!(first, AmqpMethod::BasicReturn { .. }),
            "Basic.Return MUST precede Tx.CommitOk on wire, got {first:?}"
        );
        // Consume returned header + body
        let f_hdr = read_frame(&mut client, 131_072).await.unwrap();
        assert_eq!(f_hdr.frame_type, FRAME_HEADER);
        let f_body = read_frame(&mut client, 131_072).await.unwrap();
        assert_eq!(f_body.frame_type, FRAME_BODY);
        let (_, second) = recv_method(&mut client).await;
        assert!(
            matches!(second, AmqpMethod::TxCommitOk),
            "expected Tx.CommitOk after Basic.Return, got {second:?}"
        );

        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionClose {
                reply_code: 200,
                reply_text: "bye".into(),
                class_id: 0,
                method_id: 0,
            },
        )
        .await;
        let _ = recv_method(&mut client).await;
        handle.await.unwrap().unwrap();
    }

    // 5. Basic.Cancel must flush already-queued deliveries BEFORE Basic.CancelOk.
    {
        let (mut client, _tx, handle) = spawn_duplex_session(Arc::clone(&broker), None);
        do_handshake(&mut client, FieldTable::new(), 0, 0, 0).await;
        open_channel(&mut client, 1).await;
        send_method(
            &mut client,
            1,
            &AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: "q.cancel.order".into(),
                passive: false,
                durable: false,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
        assert!(matches!(
            recv_method(&mut client).await.1,
            AmqpMethod::QueueDeclareOk { .. }
        ));
        send_method(
            &mut client,
            1,
            &AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: "q.cancel.order".into(),
                consumer_tag: "ct-order".into(),
                no_local: false,
                no_ack: true,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await;
        assert!(matches!(
            recv_method(&mut client).await.1,
            AmqpMethod::BasicConsumeOk { .. }
        ));

        // Pipeline a publish to q.cancel.order immediately followed by Basic.Cancel in one TCP write.
        let mut pipelined = bytes::BytesMut::new();
        rustmq_proto_amqp::frame::encode_frame(
            &RawFrame::method(
                1,
                AmqpMethod::BasicPublish {
                    reserved_1: 0,
                    exchange: String::new(),
                    routing_key: "q.cancel.order".into(),
                    mandatory: false,
                    immediate: false,
                }
                .encode(),
            ),
            &mut pipelined,
        );
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: 4,
            properties: BasicProperties::default(),
        });
        rustmq_proto_amqp::frame::encode_frame(&RawFrame::header(1, hdr), &mut pipelined);
        rustmq_proto_amqp::frame::encode_frame(
            &RawFrame::body(1, Bytes::from_static(b"ord1")),
            &mut pipelined,
        );
        rustmq_proto_amqp::frame::encode_frame(
            &RawFrame::method(
                1,
                AmqpMethod::BasicCancel {
                    consumer_tag: "ct-order".into(),
                    nowait: false,
                }
                .encode(),
            ),
            &mut pipelined,
        );
        client.write_all(&pipelined).await.unwrap();
        client.flush().await.unwrap();

        let (_, first) = recv_method(&mut client).await;
        assert!(
            matches!(first, AmqpMethod::BasicDeliver { .. }),
            "pending Basic.Deliver MUST arrive before Basic.CancelOk, got {first:?}"
        );
        let _ = read_frame(&mut client, 131_072).await.unwrap();
        let _ = read_frame(&mut client, 131_072).await.unwrap();
        let (_, second) = recv_method(&mut client).await;
        assert!(
            matches!(second, AmqpMethod::BasicCancelOk { .. }),
            "expected Basic.CancelOk after Basic.Deliver, got {second:?}"
        );

        send_method(
            &mut client,
            0,
            &AmqpMethod::ConnectionClose {
                reply_code: 200,
                reply_text: "bye".into(),
                class_id: 0,
                method_id: 0,
            },
        )
        .await;
        let _ = recv_method(&mut client).await;
        handle.await.unwrap().unwrap();
    }
}
