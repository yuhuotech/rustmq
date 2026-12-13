use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::ByteSize;
use rustmq_config::RustMqConfig;
use rustmq_core_rmq::{
    BasicProperties, ConnectionRegistration, FieldTable, FieldValue, PermissionMeta,
    PublishRequest, QueueDeclareOptions, RabbitMqBroker,
};
use rustmq_proto_amqp10::{
    AMQP10_HEADER, AMQP10_SASL_HEADER, Amqp10Frame, Amqp10Message, Attach, Begin, Close,
    DeliveryState, Detach, Disposition, End, FRAME_TYPE_AMQP, FRAME_TYPE_SASL, Flow, MessageBody,
    MessageProperties, Open, Performative, SaslCode, SaslPerformative, Source, Target, Transfer,
    Value, error_condition, handle_amqp10_stream, read_frame, start_amqp10_server, write_frame,
};
use rustmq_storage::StorageHub;
use tempfile::tempdir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

fn open_broker(dir: &Path, heartbeat_secs: u16) -> (Arc<RabbitMqBroker>, Arc<StorageHub>) {
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir.to_path_buf();
    cfg.storage.segment_size = ByteSize(1024 * 1024);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(256 * 1024);
    cfg.rocketmq.enabled = false;
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.heartbeat_secs = heartbeat_secs;
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate().unwrap();

    let storage = Arc::new(StorageHub::open(&cfg).unwrap());
    let broker = RabbitMqBroker::open(&cfg, Arc::clone(&storage)).unwrap();
    (broker, storage)
}

fn dummy_peer() -> SocketAddr {
    "127.0.0.1:45678".parse().unwrap()
}

async fn send_perf<W: AsyncWrite + Unpin>(w: &mut W, channel: u16, perf: &Performative) {
    let frame = Amqp10Frame {
        frame_type: FRAME_TYPE_AMQP,
        channel,
        body: perf.encode().unwrap(),
    };
    write_frame(w, &frame).await.unwrap();
}

async fn send_transfer<W: AsyncWrite + Unpin>(
    w: &mut W,
    channel: u16,
    transfer: &Transfer,
    payload: &[u8],
) {
    let perf_bytes = Performative::Transfer(transfer.clone()).encode().unwrap();
    let mut body = BytesMut::with_capacity(perf_bytes.len() + payload.len());
    body.extend_from_slice(&perf_bytes);
    body.extend_from_slice(payload);
    write_frame(
        w,
        &Amqp10Frame {
            frame_type: FRAME_TYPE_AMQP,
            channel,
            body: body.freeze(),
        },
    )
    .await
    .unwrap();
}

async fn recv_perf<R: AsyncRead + Unpin>(r: &mut R) -> (u16, Performative, Bytes) {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(3), read_frame(r, 131_072))
            .await
            .expect("timed out waiting for AMQP 1.0 frame")
            .unwrap()
            .expect("unexpected EOF waiting for AMQP 1.0 frame");
        if frame.is_empty_heartbeat() {
            continue;
        }
        assert_eq!(frame.frame_type, FRAME_TYPE_AMQP);
        let (perf, payload) = Performative::decode_with_payload(&frame.body).unwrap();
        return (frame.channel, perf, payload);
    }
}

/// Perform SASL PLAIN + transport header handshake on a duplex stream whose server task is already spawned.
async fn complete_sasl_plain_to_transport(client: &mut DuplexStream, user: &str, pass: &str) {
    let mut hdr = [0u8; 8];
    client.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr, AMQP10_SASL_HEADER);

    let mechs = read_frame(client, 131_072).await.unwrap().unwrap();
    assert_eq!(mechs.frame_type, FRAME_TYPE_SASL);

    let init = SaslPerformative::Init {
        mechanism: "PLAIN".into(),
        initial_response: Some(Bytes::from(format!("\0{user}\0{pass}").into_bytes())),
        hostname: None,
    };
    write_frame(
        client,
        &Amqp10Frame {
            frame_type: FRAME_TYPE_SASL,
            channel: 0,
            body: init.encode().unwrap(),
        },
    )
    .await
    .unwrap();

    let outcome = read_frame(client, 131_072).await.unwrap().unwrap();
    assert_eq!(
        SaslPerformative::decode(&outcome.body).unwrap(),
        SaslPerformative::Outcome {
            code: SaslCode::Ok,
            additional_data: None,
        }
    );

    client.write_all(&AMQP10_HEADER).await.unwrap();
    client.flush().await.unwrap();
    client.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr, AMQP10_HEADER);
}

/// Spawn `handle_amqp10_stream` over a duplex stream and complete SASL PLAIN + Open.
async fn spawn_opened_duplex(
    broker: Arc<RabbitMqBroker>,
    open: Open,
) -> (
    DuplexStream,
    watch::Sender<bool>,
    tokio::task::JoinHandle<rustmq_common::Result<()>>,
) {
    let (mut client, server) = tokio::io::duplex(256 * 1024);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(handle_amqp10_stream(
        server,
        AMQP10_SASL_HEADER,
        dummy_peer(),
        None,
        broker,
        shutdown_rx,
    ));

    complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
    send_perf(&mut client, 0, &Performative::Open(open)).await;
    let (ch, perf, _) = recv_perf(&mut client).await;
    assert_eq!(ch, 0);
    assert!(matches!(perf, Performative::Open(_)));

    (client, shutdown_tx, task)
}

// =========================================================================
// Test 1: Listener Error Paths & Shutdown Drain Abort
// =========================================================================

#[tokio::test]
async fn server_listener_rejects_bad_headers_early_eof_and_aborts_stalled_on_shutdown() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv = tokio::spawn(start_amqp10_server(listener, Arc::clone(&broker), shutdown_rx));

    // 1) Connect and immediately drop before sending 8 bytes (early EOF)
    {
        let s = TcpStream::connect(addr).await.unwrap();
        drop(s);
    }

    // 2) Connect and send non-AMQP 1.0 header -> server replies AMQP10_HEADER and closes
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"AMQP\x00\x00\x09\x01").await.unwrap();
        let mut reply = [0u8; 8];
        s.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply, AMQP10_HEADER);
        let mut eof = [0u8; 1];
        assert_eq!(s.read(&mut eof).await.unwrap(), 0);
    }

    // 3) Connect and hold open without sending header; first send false (no-op), then true -> 500ms drain timeout -> abort_all()
    let _stalled = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = shutdown_tx.send(false);
    tokio::time::sleep(Duration::from_millis(10)).await;
    let _ = shutdown_tx.send(true);
    srv.await.unwrap().unwrap();
    drop(_stalled);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 2: Handshake & SASL Error Paths
// =========================================================================

#[tokio::test]
async fn stream_handshake_and_sasl_error_paths() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);

    // 1) Shutdown already true on entry -> returns Ok(()) immediately
    {
        let (_client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(true);
        handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        )
        .await
        .unwrap();
    }

    // 2) Unsupported initial 8-byte protocol header -> writes AMQP10_HEADER and returns Err
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            *b"JUNK1234",
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr, AMQP10_HEADER);
        assert!(task.await.unwrap().is_err());
    }

    // 3) Clean EOF during SASL (after SaslMechanisms) -> Ok(())
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        drop(client);
        task.await.unwrap().unwrap();
    }

    // 4) Malformed frame during SASL (doff = 1) -> Err
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        client.write_all(&[0, 0, 0, 8, 1, FRAME_TYPE_SASL, 0, 0]).await.unwrap();
        client.flush().await.unwrap();
        assert!(task.await.unwrap().is_err());
    }

    // 5) Wrong frame type (FRAME_TYPE_AMQP) during SASL -> Err
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        write_frame(&mut client, &Amqp10Frame::heartbeat()).await.unwrap();
        assert!(task.await.unwrap().is_err());
    }

    // 6) Non-Init SASL performative (Response) during SASL -> Err
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        let resp = SaslPerformative::Response {
            response: Bytes::from_static(b"unexpected"),
        };
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: resp.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        assert!(task.await.unwrap().is_err());
    }

    // 7) SASL PLAIN malformed credentials (missing NULs, mismatched authzid, None initial_response)
    //    and SASL EXTERNAL without peer_cert_id -> SaslCode::Auth
    for init in [
        SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from_static(b"no-null-separators")),
            hostname: None,
        },
        SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from_static(b"other\0guest\0guest")),
            hostname: None,
        },
        SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: None,
            hostname: None,
        },
        SaslPerformative::Init {
            mechanism: "EXTERNAL".into(),
            initial_response: None,
            hostname: None,
        },
    ] {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let out = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        assert_eq!(
            SaslPerformative::decode(&out.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Auth,
                additional_data: None,
            }
        );
        assert!(task.await.unwrap().is_err());
    }

    // 8) SASL EXTERNAL with peer_cert_id and empty initial_response -> SaslCode::Ok, then EOF before transport header -> Err
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            Some("guest".into()),
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        let init = SaslPerformative::Init {
            mechanism: "EXTERNAL".into(),
            initial_response: Some(Bytes::new()),
            hostname: None,
        };
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let out = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        assert_eq!(
            SaslPerformative::decode(&out.body).unwrap(),
            SaslPerformative::Outcome {
                code: SaslCode::Ok,
                additional_data: None,
            }
        );
        drop(client);
        assert!(task.await.unwrap().is_err());
    }

    // 9) Wrong transport header after SASL Ok -> writes AMQP10_HEADER and returns Err
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        let init = SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from_static(b"guest\0guest\0guest")),
            hostname: None,
        };
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: init.encode().unwrap(),
            },
        )
        .await
        .unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        client.write_all(&AMQP10_SASL_HEADER).await.unwrap();
        client.flush().await.unwrap();
        client.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr, AMQP10_HEADER);
        assert!(task.await.unwrap().is_err());
    }

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 3: Pre-Open & Open Validation Paths
// =========================================================================

#[tokio::test]
async fn stream_pre_open_and_open_validation_errors() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);

    // 1) Clean EOF before Open -> Ok(())
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        drop(client);
        task.await.unwrap().unwrap();
    }

    // 2) Excessive empty heartbeat frames before Open (> 16) -> Err
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        for _ in 0..17 {
            write_frame(&mut client, &Amqp10Frame::heartbeat())
                .await
                .unwrap();
        }
        assert!(task.await.unwrap().is_err());
    }

    // 3) Open on non-zero channel (channel 1) -> Err
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        send_perf(
            &mut client,
            1,
            &Performative::Open(Open {
                container_id: "ch1".into(),
                ..Default::default()
            }),
        )
        .await;
        assert!(task.await.unwrap().is_err());
    }

    // 4) Close received before Open -> server replies Close and exits cleanly Ok(())
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        let (_, perf, _) = recv_perf(&mut client).await;
        assert!(matches!(perf, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    // 5) Unexpected performative (Begin) before Open -> Err
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        send_perf(&mut client, 0, &Performative::Begin(Begin::default())).await;
        assert!(task.await.unwrap().is_err());
    }

    // 6) Open with max_frame_size < 512 -> replies Open + Close(FRAME_SIZE_TOO_SMALL) -> Err
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        send_perf(
            &mut client,
            0,
            &Performative::Open(Open {
                container_id: "tiny".into(),
                max_frame_size: Some(256),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Open(_)));
        let (_, close_perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            close_perf,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::FRAME_SIZE_TOO_SMALL
        ));
        assert!(task.await.unwrap().is_err());
    }

    // 7) Open requesting unauthorized/non-existent vhost -> replies Open + Close(error) -> Err
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        send_perf(
            &mut client,
            0,
            &Performative::Open(Open {
                container_id: "bad-vhost".into(),
                hostname: Some("vhost:no-such-vhost".into()),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Open(_)));
        let (_, close_perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            close_perf,
            Performative::Close(Close { error: Some(_) })
        ));
        assert!(task.await.unwrap().is_err());
    }

    // 8) Open with custom client properties populates broker connection properties
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "props-client".into(),
                properties: Some(vec![
                    (Value::Symbol("app-name".into()), Value::String("edge-suite".into())),
                    (Value::Uint(99), Value::Bool(true)), // non-string key skipped
                ]),
                ..Default::default()
            },
        )
        .await;
        let conns = broker.list_connections();
        let snap = conns
            .iter()
            .find(|c| {
                c.client_properties
                    .get("app-name")
                    .and_then(FieldValue::as_str)
                    == Some("edge-suite")
            })
            .expect("custom Open.properties must be stored on broker connection");
        assert_eq!(
            snap.client_properties
                .get("container-id")
                .and_then(FieldValue::as_str),
            Some("props-client")
        );
        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 4: Post-Open Protocol Errors & Channel Limits
// =========================================================================

#[tokio::test]
async fn stream_post_open_protocol_errors_and_channel_limits() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);

    // 1) Post-Open heartbeat ignored, End on unknown session ignored, then SASL frame -> Close(DECODE_ERROR)
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "c-sasl-post".into(),
                ..Default::default()
            },
        )
        .await;
        write_frame(&mut client, &Amqp10Frame::heartbeat())
            .await
            .unwrap();
        send_perf(&mut client, 42, &Performative::End(End::default())).await;
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_SASL,
                channel: 0,
                body: Bytes::from_static(b"\x40"),
            },
        )
        .await
        .unwrap();
        let (_, perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            perf,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::DECODE_ERROR
        ));
        assert!(task.await.unwrap().is_err());
    }

    // 2) Corrupt performative body post-Open -> Close(DECODE_ERROR)
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "c-corrupt".into(),
                ..Default::default()
            },
        )
        .await;
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_AMQP,
                channel: 0,
                body: Bytes::from_static(&[0xff, 0x00]),
            },
        )
        .await
        .unwrap();
        let (_, perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            perf,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::DECODE_ERROR
        ));
        assert!(task.await.unwrap().is_err());
    }

    // 3) Duplicate Open -> Close(ILLEGAL_STATE)
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "c-dup-open".into(),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Open(Open {
                container_id: "again".into(),
                ..Default::default()
            }),
        )
        .await;
        let (_, perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            perf,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::ILLEGAL_STATE
        ));
        task.await.unwrap().unwrap();
    }

    // 4) Duplicate Begin on same channel -> Close(ILLEGAL_STATE)
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "c-dup-begin".into(),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 10,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 10,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        let (_, perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            perf,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::ILLEGAL_STATE
        ));
        task.await.unwrap().unwrap();
    }

    // 5) Attach on unknown session channel -> Err
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "c-attach-nosess".into(),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            7,
            &Performative::Attach(Attach {
                name: "orphan".into(),
                handle: 0,
                role: false,
                ..Default::default()
            }),
        )
        .await;
        assert!(task.await.unwrap().is_err());
    }

    // 6) channel_max = 1: Begin on channels 5, 6 remap to local 0, 1; 3rd Begin exhausts limit -> Err
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "c-chan-max".into(),
                channel_max: Some(1),
                ..Default::default()
            },
        )
        .await;
        for (remote_ch, expected_local) in [(5u16, 0u16), (6u16, 1u16)] {
            send_perf(
                &mut client,
                remote_ch,
                &Performative::Begin(Begin {
                    incoming_window: 10,
                    outgoing_window: 10,
                    ..Default::default()
                }),
            )
            .await;
            let (lch, perf, _) = recv_perf(&mut client).await;
            assert_eq!(lch, expected_local);
            assert!(matches!(
                perf,
                Performative::Begin(b) if b.remote_channel == Some(remote_ch)
            ));
        }
        send_perf(
            &mut client,
            7,
            &Performative::Begin(Begin {
                incoming_window: 10,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        assert!(task.await.unwrap().is_err());
    }

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 5: Attach Variants (Dynamic, Exchange Sub, Pre-Settled, Refusals)
// =========================================================================

#[tokio::test]
async fn server_attach_variants_dynamic_exchange_presettled_and_refusals() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);
    broker
        .declare_queue(None, Some("guest"), "/", "presettled.q", QueueDeclareOptions::default())
        .unwrap();

    let (mut client, _tx, task) = spawn_opened_duplex(
        Arc::clone(&broker),
        Open {
            container_id: "attach-variants".into(),
            ..Default::default()
        },
    )
    .await;

    send_perf(
        &mut client,
        0,
        &Performative::Begin(Begin {
            incoming_window: 100,
            outgoing_window: 100,
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

    // 1) Sender Attach with invalid address "/bad/addr" -> Attach(target=None) + Detach(INVALID_FIELD)
    send_perf(
        &mut client,
        0,
        &Performative::Attach(Attach {
            name: "bad-snd".into(),
            handle: 0,
            role: false,
            target: Some(Target {
                address: Some("/bad/addr".into()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(
        recv_perf(&mut client).await.1,
        Performative::Attach(a) if a.target.is_none()
    ));
    assert!(matches!(
        recv_perf(&mut client).await.1,
        Performative::Detach(d)
            if d.error.as_ref().is_some_and(|e| e.condition == error_condition::INVALID_FIELD)
    ));

    // 2) Receiver Attach refusals: missing source, invalid address, missing exchange, default exchange
    let rcv_refusals = [
        (None, error_condition::INVALID_FIELD),
        (Some("/bad/addr"), error_condition::INVALID_FIELD),
        (Some("/exchanges/missing.ex/rk"), error_condition::NOT_FOUND),
        (Some("/exchanges/amq.default/rk"), error_condition::NOT_ALLOWED),
    ];
    for (idx, (addr_opt, expected_cond)) in rcv_refusals.into_iter().enumerate() {
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: format!("bad-rcv-{idx}"),
                handle: 10 + idx as u32,
                role: true,
                source: addr_opt.map(|a| Source {
                    address: Some(a.into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Attach(a) if a.source.is_none()
        ));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == expected_cond)
        ));
    }

    // 3) Receiver Attach with source.dynamic = true -> receives messages & deletes on Detach(closed=true)
    send_perf(
        &mut client,
        0,
        &Performative::Attach(Attach {
            name: "dyn-rcv".into(),
            handle: 20,
            role: true,
            source: Some(Source {
                dynamic: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    let dyn_rcv_q = match recv_perf(&mut client).await.1 {
        Performative::Attach(a) => a
            .source
            .and_then(|s| s.address)
            .and_then(|s| s.strip_prefix("/queues/").map(ToOwned::to_owned))
            .expect("dynamic source queue address"),
        other => panic!("expected Attach, got {other:?}"),
    };
    assert!(broker.get_queue_stats("/", &dyn_rcv_q).is_some());
    send_perf(
        &mut client,
        0,
        &Performative::Detach(Detach {
            handle: 20,
            closed: true,
            error: None,
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Detach(_)));
    assert!(broker.get_queue_stats("/", &dyn_rcv_q).is_none());

    // 4) Dynamic sender target with Detach(closed=false) keeps dynamic queue alive until connection close
    send_perf(
        &mut client,
        0,
        &Performative::Attach(Attach {
            name: "dyn-snd-noclose".into(),
            handle: 21,
            role: false,
            target: Some(Target {
                dynamic: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    let dyn_snd_q = match recv_perf(&mut client).await.1 {
        Performative::Attach(a) => a
            .target
            .and_then(|t| t.address)
            .and_then(|s| s.strip_prefix("/queues/").map(ToOwned::to_owned))
            .unwrap(),
        other => panic!("expected Attach, got {other:?}"),
    };
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));
    send_perf(
        &mut client,
        0,
        &Performative::Detach(Detach {
            handle: 21,
            closed: false,
            error: None,
        }),
    )
    .await;
    assert!(matches!(
        recv_perf(&mut client).await.1,
        Performative::Detach(d) if !d.closed
    ));
    // Link resume is unsupported, so dynamic queues are cleaned up on Detach even when closed=false
    // to prevent unbounded queue leaks on long-lived connections.
    assert!(broker.get_queue_stats("/", &dyn_snd_q).is_none());

    // 5) Receiver Attach subscribing directly to /exchanges/amq.topic/live.* -> dynamic bound queue!
    send_perf(
        &mut client,
        0,
        &Performative::Attach(Attach {
            name: "ex-sub".into(),
            handle: 22,
            role: true,
            source: Some(Source {
                address: Some("/exchanges/amq.topic/live.*".into()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 100,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(22),
            delivery_count: Some(0),
            link_credit: Some(2),
            ..Default::default()
        }),
    )
    .await;
    // Sync with echo Flow so consumer is active before publishing
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 100,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: None,
            echo: true,
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: "amq.topic".into(),
                routing_key: "live.news".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"topic-sub-msg"),
            },
        )
        .await
        .unwrap();
    let (_, tr_perf, payload) = recv_perf(&mut client).await;
    let tr = match tr_perf {
        Performative::Transfer(t) => t,
        other => panic!("expected Transfer, got {other:?}"),
    };
    assert_eq!(tr.handle, 22);
    let msg = Amqp10Message::decode(&payload).unwrap();
    assert_eq!(msg.body_bytes().unwrap().as_ref(), b"topic-sub-msg");

    // Detach(closed=true) cancels consumer and cleans up dynamic bound queue
    send_perf(
        &mut client,
        0,
        &Performative::Detach(Detach {
            handle: 22,
            closed: true,
            error: None,
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Detach(_)));

    // 6) Pre-settled Receiver (snd_settle_mode = Some(1)) auto-acks in broker immediately!
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "presettled.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"pre-settled-1"),
            },
        )
        .await
        .unwrap();
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "presettled.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"pre-settled-2"),
            },
        )
        .await
        .unwrap();
    send_perf(
        &mut client,
        0,
        &Performative::Attach(Attach {
            name: "rcv-presettled".into(),
            handle: 23,
            role: true,
            snd_settle_mode: Some(1),
            source: Some(Source {
                address: Some("/queues/presettled.q".into()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
    // Grant credit = 2 with incoming_window = 1 first so 2nd message buffers (hits pre_settled else branch)
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 1,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(23),
            delivery_count: Some(0),
            link_credit: Some(2),
            ..Default::default()
        }),
    )
    .await;
    let (_, tr_p1, _) = recv_perf(&mut client).await;
    assert!(matches!(tr_p1, Performative::Transfer(t) if t.settled == Some(true)));
    // Now reopen window to drain the 2nd pre-settled message
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(2),
            incoming_window: 10,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: None,
            ..Default::default()
        }),
    )
    .await;
    let (_, tr_p2, _) = recv_perf(&mut client).await;
    assert!(matches!(tr_p2, Performative::Transfer(t) if t.settled == Some(true)));
    // Sync to confirm both pre-settled deliveries were acked in broker
    send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
    task.await.unwrap().unwrap();

    let ps_stats = broker.get_queue_stats("/", "presettled.q").unwrap();
    assert_eq!(ps_stats.messages_ready, 0);
    assert_eq!(ps_stats.messages_unacknowledged, 0);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 6: Transfer Abort, Credit Replenish, Anonymous Errors & Corrupt Payload
// =========================================================================

#[tokio::test]
async fn server_transfer_abort_credit_replenish_anonymous_and_error_paths() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);
    broker
        .declare_queue(None, Some("guest"), "/", "credit.q", QueueDeclareOptions::default())
        .unwrap();

    // 1) Transfer on unknown session channel -> Err
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "tr-nosess".into(),
                ..Default::default()
            },
        )
        .await;
        send_transfer(
            &mut client,
            9,
            &Transfer {
                handle: 0,
                ..Default::default()
            },
            b"x",
        )
        .await;
        assert!(task.await.unwrap().is_err());
    }

    // 2) Transfer on outgoing (receiver) link handle -> Err
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "tr-wrong-dir".into(),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "rcv-only".into(),
                handle: 0,
                role: true,
                source: Some(Source {
                    address: Some("/queues/credit.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(0),
                ..Default::default()
            },
            b"illegal",
        )
        .await;
        assert!(task.await.unwrap().is_err());
    }

    // 3) Transfer changing delivery_id mid-message -> Err
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "tr-mid-change".into(),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "snd-mid".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/credit.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(10),
                more: true,
                ..Default::default()
            },
            b"part1",
        )
        .await;
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(11),
                more: false,
                ..Default::default()
            },
            b"part2",
        )
        .await;
        assert!(task.await.unwrap().is_err());
    }

    // 4) Abort mid-transfer, Detach mid-transfer, anonymous errors, corrupt payload, credit replenishment
    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "tr-full".into(),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 2000,
                outgoing_window: 2000,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

        // Anonymous sender on handle 0
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "anon".into(),
                handle: 0,
                role: false,
                target: Some(Target::default()),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        // Abort after partial multi-frame transfer
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(0),
                more: true,
                ..Default::default()
            },
            b"will-abort",
        )
        .await;
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                aborted: true,
                ..Default::default()
            },
            b"",
        )
        .await;
        // Abort with no pending transfer
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                aborted: true,
                ..Default::default()
            },
            b"",
        )
        .await;

        // Anonymous missing properties.to -> Rejected(NOT_FOUND)
        let no_to = Amqp10Message {
            body: MessageBody::Data(vec![Bytes::from_static(b"no-to")]),
            ..Default::default()
        }
        .encode()
        .unwrap();
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(1),
                settled: Some(false),
                ..Default::default()
            },
            &no_to,
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Disposition(d)
                if d.first == 1
                    && matches!(d.state, Some(DeliveryState::Rejected { error: Some(ref e) }) if e.condition == error_condition::NOT_FOUND)
        ));

        // Anonymous invalid properties.to -> Rejected(INVALID_FIELD)
        let bad_to = Amqp10Message {
            properties: Some(MessageProperties {
                to: Some("/invalid/route".into()),
                ..Default::default()
            }),
            body: MessageBody::Data(vec![Bytes::from_static(b"bad-to")]),
            ..Default::default()
        }
        .encode()
        .unwrap();
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(2),
                settled: Some(false),
                ..Default::default()
            },
            &bad_to,
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Disposition(d)
                if d.first == 2
                    && matches!(d.state, Some(DeliveryState::Rejected { error: Some(ref e) }) if e.condition == error_condition::INVALID_FIELD)
        ));

        // Corrupt message payload -> Rejected(DECODE_ERROR)
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(3),
                settled: Some(false),
                ..Default::default()
            },
            &[0xff, 0xff],
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Disposition(d)
                if d.first == 3
                    && matches!(d.state, Some(DeliveryState::Rejected { error: Some(ref e) }) if e.condition == error_condition::DECODE_ERROR)
        ));

        // Detach while in_progress_transfers has pending bytes cleans them up
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 0,
                delivery_id: Some(4),
                more: true,
                ..Default::default()
            },
            b"halfway",
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Detach(Detach {
                handle: 0,
                closed: true,
                error: None,
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Detach(_)));

        // Incoming link credit replenishment: send 500 pre-settled messages to drop credit from 1000 -> 500
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "snd-credit".into(),
                handle: 1,
                role: false,
                target: Some(Target {
                    address: Some("/queues/credit.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        let small_msg = Amqp10Message {
            body: MessageBody::Data(vec![Bytes::from_static(b"p")]),
            ..Default::default()
        }
        .encode()
        .unwrap();
        let mut batch = BytesMut::new();
        for i in 0..500u32 {
            let perf_bytes = Performative::Transfer(Transfer {
                handle: 1,
                delivery_id: Some(100 + i),
                settled: Some(true),
                ..Default::default()
            })
            .encode()
            .unwrap();
            let mut body = BytesMut::with_capacity(perf_bytes.len() + small_msg.len());
            body.extend_from_slice(&perf_bytes);
            body.extend_from_slice(&small_msg);
            let f = Amqp10Frame {
                frame_type: FRAME_TYPE_AMQP,
                channel: 0,
                body: body.freeze(),
            };
            batch.extend_from_slice(&f.to_bytes().unwrap());
        }
        client.write_all(&batch).await.unwrap();
        client.flush().await.unwrap();

        let (_, flow_perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            flow_perf,
            Performative::Flow(f)
                if f.handle == Some(1)
                    && f.delivery_count == Some(500)
                    && f.link_credit == Some(1000)
        ));

        // Echo Flow targeting incoming link handle 1
        send_perf(
            &mut client,
            0,
            &Performative::Flow(Flow {
                next_incoming_id: None, // exercises next_incoming_id = None branch
                incoming_window: 500,
                next_outgoing_id: 600,
                outgoing_window: 500,
                handle: Some(1),
                echo: true,
                ..Default::default()
            }),
        )
        .await;
        let (_, echo_in, _) = recv_perf(&mut client).await;
        assert!(matches!(
            echo_in,
            Performative::Flow(f)
                if f.handle == Some(1)
                    && f.delivery_count == Some(500)
                    && f.link_credit == Some(1000)
        ));

        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 7: Multi-Link Window Wake, ConsumerCancelled, Disposition & Detach Edges
// =========================================================================

#[tokio::test]
async fn server_multilink_wakeup_consumer_cancelled_disposition_and_detach_edges() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);
    for q in ["wake.a", "wake.b", "cancel.q", "disp.q"] {
        broker
            .declare_queue(None, Some("guest"), "/", q, QueueDeclareOptions::default())
            .unwrap();
    }
    for i in 0..3u32 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "wake.a".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("a-{i}")),
                },
            )
            .await
            .unwrap();
    }
    for i in 0..2u32 {
        broker
            .management_publish(
                "guest",
                "/",
                PublishRequest {
                    exchange: String::new(),
                    routing_key: "wake.b".into(),
                    mandatory: false,
                    immediate: false,
                    properties: BasicProperties::default(),
                    body: Bytes::from(format!("b-{i}")),
                },
            )
            .await
            .unwrap();
    }
    broker
        .management_publish(
            "guest",
            "/",
            PublishRequest {
                exchange: String::new(),
                routing_key: "disp.q".into(),
                mandatory: false,
                immediate: false,
                properties: BasicProperties::default(),
                body: Bytes::from_static(b"disp-item"),
            },
        )
        .await
        .unwrap();

    let (mut client, _tx, task) = spawn_opened_duplex(
        Arc::clone(&broker),
        Open {
            container_id: "multi-wake".into(),
            ..Default::default()
        },
    )
    .await;

    // Ignored performatives on unknown session channel 99
    send_perf(&mut client, 99, &Performative::Flow(Flow::default())).await;
    send_perf(
        &mut client,
        99,
        &Performative::Disposition(Disposition {
            role: true,
            first: 0,
            last: None,
            settled: true,
            state: Some(DeliveryState::Accepted),
            batchable: false,
        }),
    )
    .await;
    send_perf(
        &mut client,
        99,
        &Performative::Detach(Detach {
            handle: 0,
            closed: true,
            error: None,
        }),
    )
    .await;

    // Open session 0 with incoming_window = 0
    send_perf(
        &mut client,
        0,
        &Performative::Begin(Begin {
            incoming_window: 0,
            outgoing_window: 100,
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

    // Detach unknown handle on valid session -> ignored
    send_perf(
        &mut client,
        0,
        &Performative::Detach(Detach {
            handle: 777,
            closed: true,
            error: None,
        }),
    )
    .await;

    // Attach receivers for wake.a (handle 0), wake.b (handle 1), cancel.q (handle 2), disp.q (handle 3)
    for (h, q) in [
        (0u32, "/queues/wake.a"),
        (1, "/queues/wake.b"),
        (2, "/queues/cancel.q"),
        (3, "/queues/disp.q"),
    ] {
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: format!("rcv-{h}"),
                handle: h,
                role: true,
                source: Some(Source {
                    address: Some(q.into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
    }

    // Grant credit to wake.a (3) and wake.b (2) while incoming_window = 0 (both buffer/pause)
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 0,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(0),
            delivery_count: Some(0),
            link_credit: Some(3),
            echo: true, // exercises outgoing link echo
            ..Default::default()
        }),
    )
    .await;
    assert!(matches!(
        recv_perf(&mut client).await.1,
        Performative::Flow(f) if f.handle == Some(0)
    ));

    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 0,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(1),
            delivery_count: Some(0),
            link_credit: Some(2),
            ..Default::default()
        }),
    )
    .await;

    // Open incoming_window to 1 via handle 0 -> wake.a sends 1 message, remaining 2 stay buffered
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(0),
            incoming_window: 1,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(0),
            delivery_count: Some(0),
            link_credit: Some(3),
            ..Default::default()
        }),
    )
    .await;
    let (_, first_a, _) = recv_perf(&mut client).await;
    assert!(matches!(first_a, Performative::Transfer(t) if t.handle == 0));

    // Open incoming_window to 20 via handle 0 -> flushes wake.a buffer AND wakes other_outgoing_handles (wake.b)
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 20,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(0),
            delivery_count: Some(1),
            link_credit: Some(2),
            ..Default::default()
        }),
    )
    .await;
    let mut a_count = 1usize;
    let mut b_count = 0usize;
    for _ in 0..4 {
        let (_, perf, _) = recv_perf(&mut client).await;
        match perf {
            Performative::Transfer(t) if t.handle == 0 => a_count += 1,
            Performative::Transfer(t) if t.handle == 1 => b_count += 1,
            other => panic!("expected Transfer on handle 0 or 1, got {other:?}"),
        }
    }
    assert_eq!(a_count, 3);
    assert_eq!(b_count, 2);

    // Delete cancel.q while handle 2 is attached -> server emits Detach(closed=true, error=RESOURCE_DELETED)
    broker
        .delete_queue(None, Some("guest"), "/", "cancel.q", false, false, false)
        .unwrap();
    let (_, cancel_detach, _) = recv_perf(&mut client).await;
    assert!(matches!(
        cancel_detach,
        Performative::Detach(d)
            if d.handle == 2
                && d.closed
                && d.error.as_ref().is_some_and(|e| e.condition == error_condition::RESOURCE_DELETED)
    ));

    // Receive from disp.q on handle 3 and exercise Disposition edge cases:
    // role=false, reversed range, Received (non-terminal), then state=None + settled=true (requeue),
    // then Modified(undeliverable_here=false) (requeue), then Accepted.
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(5),
            incoming_window: 20,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(3),
            delivery_count: Some(0),
            link_credit: Some(1),
            ..Default::default()
        }),
    )
    .await;
    let (_, dtr1, _) = recv_perf(&mut client).await;
    let did1 = match dtr1 {
        Performative::Transfer(t) => t.delivery_id.unwrap(),
        other => panic!("expected Transfer, got {other:?}"),
    };

    // Ignored dispositions: sender role (role=false), reversed range (first > last), Received state
    for ignored in [
        Disposition {
            role: false,
            first: did1,
            last: None,
            settled: true,
            state: Some(DeliveryState::Accepted),
            batchable: false,
        },
        Disposition {
            role: true,
            first: did1 + 5,
            last: Some(did1),
            settled: true,
            state: Some(DeliveryState::Accepted),
            batchable: false,
        },
        Disposition {
            role: true,
            first: did1,
            last: None,
            settled: false,
            state: Some(DeliveryState::Received {
                section_number: 0,
                section_offset: 0,
            }),
            batchable: false,
        },
    ] {
        send_perf(&mut client, 0, &Performative::Disposition(ignored)).await;
    }

    // state=None, settled=true -> requeues message via basic_nack(requeue=true)
    send_perf(
        &mut client,
        0,
        &Performative::Disposition(Disposition {
            role: true,
            first: did1,
            last: None,
            settled: true,
            state: None,
            batchable: false,
        }),
    )
    .await;
    // Grant 1 more credit -> receive redelivered message
    send_perf(
        &mut client,
        0,
        &Performative::Flow(Flow {
            next_incoming_id: Some(6),
            incoming_window: 20,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(3),
            delivery_count: Some(1),
            link_credit: Some(1),
            ..Default::default()
        }),
    )
    .await;
    let (_, dtr2, _) = recv_perf(&mut client).await;
    let did2 = match dtr2 {
        Performative::Transfer(t) => t.delivery_id.unwrap(),
        other => panic!("expected redelivered Transfer, got {other:?}"),
    };

    // Modified(undeliverable_here=false) -> requeues message again
    send_perf(
        &mut client,
        0,
        &Performative::Disposition(Disposition {
            role: true,
            first: did2,
            last: None,
            settled: true,
            state: Some(DeliveryState::Modified {
                delivery_failed: Some(true),
                undeliverable_here: Some(false),
                message_annotations: None,
            }),
            batchable: false,
        }),
    )
    .await;

    send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
    assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
    task.await.unwrap().unwrap();

    assert_eq!(broker.get_queue_stats("/", "disp.q").unwrap().messages_ready, 1);

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

// =========================================================================
// Test 8: Heartbeat, Idle Timeout, Shutdown & Management API Force-Close
// =========================================================================

#[tokio::test]
async fn server_heartbeat_idle_timeout_shutdown_and_force_close() {
    // Part A: heartbeat_secs = 0 with client idle_time_out = 200ms -> server emits heartbeat;
    //         also exercise management force-close and broker shutdown Close(CONNECTION_FORCED).
    {
        let dir = tempdir().unwrap();
        let (broker, storage) = open_broker(dir.path(), 0);

        // A1: Client idle_time_out=200ms -> server sends empty heartbeat frame within ~200ms, then force-close
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "hb-force".into(),
                idle_time_out: Some(200),
                ..Default::default()
            },
        )
        .await;
        let hb = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut client, 65_536))
            .await
            .expect("expected server heartbeat frame")
            .unwrap()
            .unwrap();
        assert!(hb.is_empty_heartbeat());

        // Trigger force-close via broker management API
        let conn_name = broker
            .list_connections()
            .into_iter()
            .find(|c| {
                c.client_properties
                    .get("container-id")
                    .and_then(FieldValue::as_str)
                    == Some("hb-force")
            })
            .unwrap()
            .name;
        assert!(broker.force_close_connection_by_name(&conn_name));

        let (_, close_perf, _) = recv_perf(&mut client).await;
        assert!(matches!(
            close_perf,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::CONNECTION_FORCED
        ));
        task.await.unwrap().unwrap();

        // A2: Shutdown signal while connection is open -> Close(CONNECTION_FORCED, "broker shutting down")
        let (mut client2, shutdown_tx2, task2) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "shutdown-close".into(),
                ..Default::default()
            },
        )
        .await;
        let _ = shutdown_tx2.send(true);
        let (_, close_perf2, _) = recv_perf(&mut client2).await;
        assert!(matches!(
            close_perf2,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::CONNECTION_FORCED
        ));
        task2.await.unwrap().unwrap();

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }

    // Part B: heartbeat_secs = 1 -> server advertises idle_time_out = 1000ms (2x = 2000ms idle limit)
    {
        let dir = tempdir().unwrap();
        let (broker, storage) = open_broker(dir.path(), 1);

        // B1: client idle_time_out = None -> exercises (None, Some) tick_period branch
        let (mut c_none, _tx_none, t_none) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "idle-none".into(),
                idle_time_out: None,
                ..Default::default()
            },
        )
        .await;
        send_perf(&mut c_none, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut c_none).await.1, Performative::Close(_)));
        t_none.await.unwrap().unwrap();

        // B2: client idle_time_out = Some(200) -> exercises (Some, Some) tick_period (50ms),
        //     stays silent past 2000ms -> server closes with Close(CONNECTION_FORCED, "idle timeout expired")
        let (mut c_idle, _tx_idle, t_idle) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "idle-expire".into(),
                idle_time_out: Some(200),
                ..Default::default()
            },
        )
        .await;
        let (_, close_idle, _) = recv_perf(&mut c_idle).await;
        assert!(matches!(
            close_idle,
            Performative::Close(Close { error: Some(ref e) })
                if e.condition == error_condition::CONNECTION_FORCED
        ));
        t_idle.await.unwrap().unwrap();

        broker.shutdown().await.unwrap();
        storage.shutdown().await.unwrap();
    }
}

// =========================================================================
// Test 9: RBAC, Exclusive Queue, Mid-Handshake Shutdown, Batch Events &
//         Multi-Frame Window Pause + Evicted Connection open_channel Errors
// =========================================================================

#[tokio::test]
async fn server_rbac_exclusive_queue_mid_handshake_shutdown_batch_events_and_paused_multiframe() {
    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);

    // 1) Broken pipe when client drops before SaslMechanisms write flushes -> Err
    {
        let (client, server) = tokio::io::duplex(4096);
        let (_tx, rx) = watch::channel(false);
        drop(client);
        let res = handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        )
        .await;
        assert!(res.is_err());
    }

    // 2) Shutdown signal while server waits for SaslInit -> returns Ok(()) cleanly
    {
        let (mut client, server) = tokio::io::duplex(4096);
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.unwrap();
        let _ = read_frame(&mut client, 65_536).await.unwrap().unwrap();
        let _ = tx.send(true);
        task.await.unwrap().unwrap();
    }

    // 3) Shutdown signal while server waits for Open -> returns Ok(()) cleanly
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        let _ = tx.send(true);
        task.await.unwrap().unwrap();
    }

    // 4) Malformed frame (doff = 1) during Phase 2 Pre-Open -> Err
    {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "guest", "guest").await;
        client
            .write_all(&[0, 0, 0, 8, 1, FRAME_TYPE_AMQP, 0, 0])
            .await
            .unwrap();
        client.flush().await.unwrap();
        assert!(task.await.unwrap().is_err());
    }

    // 5) Exclusive queue held by another broker connection -> receiver Attach fails basic_consume (RESOURCE_LOCKED)
    let owner_conn = broker.register_connection(ConnectionRegistration {
        vhost: "/".into(),
        user: "guest".into(),
        peer_host: "127.0.0.1".into(),
        peer_port: 44444,
        client_properties: FieldTable::new(),
        frame_max: 131_072,
        heartbeat: 0,
    });
    broker
        .declare_queue(
            Some(owner_conn),
            Some("guest"),
            "/",
            "excl.locked.q",
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
        )
        .unwrap();

    // Create restricted users for RBAC failure paths
    broker
        .put_user("no_cfg", Some("pw"), None, vec![])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "no_cfg".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: ".*".into(),
            read: ".*".into(),
        })
        .unwrap();

    broker
        .put_user("no_bind", Some("pw"), None, vec![])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "no_bind".into(),
            vhost: "/".into(),
            configure: ".*".into(),
            write: "^$".into(),
            read: ".*".into(),
        })
        .unwrap();

    // User "no_cfg": sender Attach to non-existent queue & dynamic Attach both refused with UNAUTHORIZED_ACCESS
    {
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "no_cfg", "pw").await;
        send_perf(
            &mut client,
            0,
            &Performative::Open(Open {
                container_id: "no-cfg-c".into(),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Open(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 10,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

        // Non-existent queue declare denied
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "deny-q".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/cannot.create.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(a) if a.target.is_none()));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::UNAUTHORIZED_ACCESS)
        ));

        // Dynamic queue declare denied
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "deny-dyn".into(),
                handle: 1,
                role: true,
                source: Some(Source {
                    dynamic: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(a) if a.source.is_none()));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::UNAUTHORIZED_ACCESS)
        ));

        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    // User "no_bind": receiver Attach to /exchanges/amq.topic/k creates dynamic queue, fails bind_queue, cleans up
    {
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (_tx, rx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            rx,
        ));
        complete_sasl_plain_to_transport(&mut client, "no_bind", "pw").await;
        send_perf(
            &mut client,
            0,
            &Performative::Open(Open {
                container_id: "no-bind-c".into(),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Open(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 10,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "deny-bind".into(),
                handle: 0,
                role: true,
                source: Some(Source {
                    address: Some("/exchanges/amq.topic/k".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(a) if a.source.is_none()));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::UNAUTHORIZED_ACCESS)
        ));

        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    // 6) Main guest session: exclusive queue consume refusal, anonymous exchange publish via subject,
    //    multi-event batching in event_rx, and paused multi-frame delivery on window=0
    broker
        .declare_queue(None, Some("guest"), "/", "batch.q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "anon.topic.q", QueueDeclareOptions::default())
        .unwrap();
    broker
        .bind_queue(
            None,
            Some("guest"),
            "/",
            "anon.topic.q",
            "amq.topic",
            "anon.*",
            FieldTable::new(),
        )
        .unwrap();
    broker
        .declare_queue(None, Some("guest"), "/", "mf.pause.q", QueueDeclareOptions::default())
        .unwrap();

    {
        let (mut client, _tx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "batch-and-mf".into(),
                max_frame_size: Some(512),
                ..Default::default()
            },
        )
        .await;

        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

        // Exclusive queue owned by owner_conn -> basic_consume fails with RESOURCE_LOCKED
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "excl-fail".into(),
                handle: 0,
                role: true,
                source: Some(Source {
                    address: Some("/queues/excl.locked.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(a) if a.source.is_none()));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::RESOURCE_LOCKED)
        ));

        // Anonymous relay publishing to /exchanges/amq.topic using properties.subject as routing key
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "anon-ex".into(),
                handle: 1,
                role: false,
                target: Some(Target::default()),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));
        let anon_ex_msg = Amqp10Message {
            properties: Some(MessageProperties {
                to: Some("/exchanges/amq.topic".into()),
                subject: Some("anon.hit".into()),
                ..Default::default()
            }),
            body: MessageBody::Data(vec![Bytes::from_static(b"via-anon-ex")]),
            ..Default::default()
        }
        .encode()
        .unwrap();
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 1,
                delivery_id: Some(0),
                settled: Some(false),
                ..Default::default()
            },
            &anon_ex_msg,
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Disposition(d) if d.state == Some(DeliveryState::Accepted)
        ));
        assert_eq!(broker.get_queue_stats("/", "anon.topic.q").unwrap().messages_ready, 1);

        // Multi-event batching: attach receiver with credit 5, sync via echo, then publish 5 msgs together
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "batch-rcv".into(),
                handle: 2,
                role: true,
                source: Some(Source {
                    address: Some("/queues/batch.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 1,
                outgoing_window: 100,
                handle: Some(2),
                delivery_count: Some(0),
                link_credit: Some(5),
                echo: true,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        for i in 0..5u32 {
            broker
                .management_publish(
                    "guest",
                    "/",
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "batch.q".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties::default(),
                        body: Bytes::from(format!("batch-{i}")),
                    },
                )
                .await
                .unwrap();
        }
        for _ in 0..5 {
            assert!(matches!(
                recv_perf(&mut client).await.1,
                Performative::Transfer(t) if t.handle == 2
            ));
        }

        // Session 1: paused multi-frame delivery when Flow arrives with incoming_window=0 & link_credit=None
        for _ in 0..2 {
            broker
                .management_publish(
                    "guest",
                    "/",
                    PublishRequest {
                        exchange: String::new(),
                        routing_key: "mf.pause.q".into(),
                        mandatory: false,
                        immediate: false,
                        properties: BasicProperties::default(),
                        body: Bytes::from(vec![b'M'; 1200]),
                    },
                )
                .await
                .unwrap();
        }
        send_perf(
            &mut client,
            1,
            &Performative::Begin(Begin {
                incoming_window: 0,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));
        send_perf(
            &mut client,
            1,
            &Performative::Attach(Attach {
                name: "mf-pause-rcv".into(),
                handle: 0,
                role: true,
                source: Some(Source {
                    address: Some("/queues/mf.pause.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        // Grant credit=2 while window=0 -> both 1200B msgs buffer
        send_perf(
            &mut client,
            1,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 0,
                next_outgoing_id: 0,
                outgoing_window: 10,
                handle: Some(0),
                delivery_count: Some(0),
                link_credit: Some(2),
                ..Default::default()
            }),
        )
        .await;
        // Open window=1 -> pops 1st buffered 1200B msg, sends 1st frame, pauses with pending_delivery!
        send_perf(
            &mut client,
            1,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 1,
                next_outgoing_id: 0,
                outgoing_window: 10,
                handle: Some(0),
                delivery_count: None,
                link_credit: None,
                ..Default::default()
            }),
        )
        .await;
        let (_, mf1, _) = recv_perf(&mut client).await;
        assert!(matches!(mf1, Performative::Transfer(t) if t.more));
        // Send Flow keeping window=0 while pending_delivery is active -> hits flush_pending_outgoing_frames window==0!
        send_perf(
            &mut client,
            1,
            &Performative::Flow(Flow {
                next_incoming_id: Some(1),
                incoming_window: 0,
                next_outgoing_id: 0,
                outgoing_window: 10,
                handle: Some(0),
                delivery_count: None,
                link_credit: None,
                echo: true,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    broker.close_connection(owner_conn);
    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}

#[tokio::test]
async fn amqp10_fixes_heartbeat_window_aborted_credit_write_acl_coordinator_copy_released_and_detach()
{
    use rustmq_core_rmq::{ExchangeDeclareOptions, ExchangeType};
    use rustmq_proto_amqp10::encode_value;

    let dir = tempdir().unwrap();
    let (broker, storage) = open_broker(dir.path(), 0);
    broker
        .declare_queue(
            None,
            Some("guest"),
            "/",
            "ro.existing.q",
            QueueDeclareOptions::default(),
        )
        .unwrap();
    broker
        .declare_exchange(
            Some("guest"),
            "/",
            "ex.internal",
            ExchangeDeclareOptions {
                exchange_type: ExchangeType::Direct.as_str().into(),
                durable: false,
                auto_delete: false,
                internal: true,
                passive: false,
                arguments: FieldTable::new(),
            },
        )
        .unwrap();
    broker
        .put_user("readonly", Some("pass"), None, vec![])
        .unwrap();
    broker
        .set_permission(PermissionMeta {
            user: "readonly".into(),
            vhost: "/".into(),
            configure: "^$".into(),
            write: "^$".into(),
            read: ".*".into(),
        })
        .unwrap();

    // 1. Sender Attach Write ACL on existing queue & exchange (must fail at Attach, not accept link).
    {
        let (mut client, server) = tokio::io::duplex(256 * 1024);
        let (_stx, srx) = watch::channel(false);
        let task = tokio::spawn(handle_amqp10_stream(
            server,
            AMQP10_SASL_HEADER,
            dummy_peer(),
            None,
            Arc::clone(&broker),
            srx,
        ));
        complete_sasl_plain_to_transport(&mut client, "readonly", "pass").await;
        send_perf(
            &mut client,
            0,
            &Performative::Open(Open {
                container_id: "ro-cli".into(),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Open(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));

        // Sender attach to existing queue without Write permission -> refused!
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "ro-send-q".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/ro.existing.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(
            matches!(recv_perf(&mut client).await.1, Performative::Attach(a) if a.target.is_none()),
            "Sender Attach to existing queue without Write perm must refuse target"
        );
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::UNAUTHORIZED_ACCESS)
        ));

        // Sender attach to existing exchange without Write permission -> refused!
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "ro-send-ex".into(),
                handle: 1,
                role: false,
                target: Some(Target {
                    address: Some("/exchanges/amq.topic/k".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Attach(a) if a.target.is_none()
        ));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::UNAUTHORIZED_ACCESS)
        ));

        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    // 2. Internal exchange, Coordinator (0x30), Source.distribution_mode="copy",
    //    unroutable exchange Released, Detach(closed=false) dynamic queue cleanup,
    //    Transfer(aborted=true) credit accounting, and remote_channel > channel_max.
    {
        let (mut client, _stx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "hardening-cli".into(),
                channel_max: Some(10),
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        )
        .await;
        let (_, begin_reply, _) = recv_perf(&mut client).await;
        match begin_reply {
            Performative::Begin(b) => {
                assert!(
                    b.handle_max.is_some_and(|h| h <= 65_535),
                    "Begin handle_max must be bounded, got {:?}",
                    b.handle_max
                );
            }
            other => panic!("expected Begin, got {other:?}"),
        }

        // 2a. Internal exchange sender attach -> refused with NOT_ALLOWED.
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "send-internal".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/exchanges/ex.internal/rk".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Attach(a) if a.target.is_none()
        ));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::NOT_ALLOWED)
        ));

        // 2b. Coordinator (0x30) Attach must refuse at link level (NOT tear down connection with decode-error!).
        let coord_target = Value::described_ulong(0x30, Value::List(vec![]));
        let raw_coord_attach = Value::described_ulong(
            0x12,
            Value::List(vec![
                Value::String("txn-coord".into()),
                Value::Uint(1),
                Value::Bool(false),
                Value::Null,
                Value::Null,
                Value::Null,
                coord_target,
            ]),
        );
        let mut coord_buf = BytesMut::new();
        encode_value(&raw_coord_attach, &mut coord_buf).unwrap();
        write_frame(
            &mut client,
            &Amqp10Frame {
                frame_type: FRAME_TYPE_AMQP,
                channel: 0,
                body: coord_buf.freeze(),
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(recv_perf(&mut client).await.1, Performative::Attach(a) if a.target.is_none()),
            "Coordinator (0x30) must be refused at link level, not connection Close"
        );
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::NOT_IMPLEMENTED)
        ));

        // 2c. Source.distribution_mode = "copy" -> refused with NOT_IMPLEMENTED.
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "copy-recv".into(),
                handle: 2,
                role: true,
                source: Some(Source {
                    address: Some("/queues/ro.existing.q".into()),
                    distribution_mode: Some("copy".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Attach(a) if a.source.is_none()
        ));
        assert!(matches!(
            recv_perf(&mut client).await.1,
            Performative::Detach(d)
                if d.error.as_ref().is_some_and(|e| e.condition == error_condition::NOT_IMPLEMENTED)
        ));

        // 2d. Unroutable exchange publish -> Released (NOT Accepted!) + aborted Transfer updates credit.
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "unroutable-ex".into(),
                handle: 3,
                role: false,
                initial_delivery_count: Some(0),
                target: Some(Target {
                    address: Some("/exchanges/amq.direct/no.binding.rk".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        let msg_bytes = Amqp10Message {
            body: MessageBody::Data(vec![Bytes::from_static(b"unroutable")]),
            ..Default::default()
        }
        .encode()
        .unwrap();
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 3,
                delivery_id: Some(0),
                settled: Some(false),
                ..Default::default()
            },
            &msg_bytes,
        )
        .await;
        assert!(
            matches!(
                recv_perf(&mut client).await.1,
                Performative::Disposition(d) if d.state == Some(DeliveryState::Released)
            ),
            "unroutable exchange publish must settle as DeliveryState::Released"
        );

        // Send aborted Transfer and check via Flow(echo=true) that delivery_count incremented to 2.
        send_transfer(
            &mut client,
            0,
            &Transfer {
                handle: 3,
                delivery_id: Some(1),
                settled: Some(true),
                aborted: true,
                ..Default::default()
            },
            &[],
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 2,
                outgoing_window: 100,
                handle: Some(3),
                echo: true,
                ..Default::default()
            }),
        )
        .await;
        assert!(
            matches!(
                recv_perf(&mut client).await.1,
                Performative::Flow(f) if f.delivery_count == Some(2) && f.link_credit == Some(998)
            ),
            "Transfer(aborted=true) must advance delivery_count and decrement credit"
        );

        // 2e. Dynamic queue created by Attach must be cleaned up even on Detach(closed=false).
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "dyn-detach-false".into(),
                handle: 4,
                role: false,
                target: Some(Target {
                    dynamic: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        let dyn_q = match recv_perf(&mut client).await.1 {
            Performative::Attach(a) => a
                .target
                .unwrap()
                .address
                .unwrap()
                .strip_prefix("/queues/")
                .unwrap()
                .to_owned(),
            other => panic!("expected Attach, got {other:?}"),
        };
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));
        assert!(broker.get_queue_stats("/", &dyn_q).is_some());
        send_perf(
            &mut client,
            0,
            &Performative::Detach(Detach {
                handle: 4,
                closed: false,
                error: None,
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Detach(_)));
        assert!(
            broker.get_queue_stats("/", &dyn_q).is_none(),
            "Detach(closed=false) must still clean up dynamic queue since resume is unsupported"
        );

        // 2f. Begin on remote_channel > server channel_max (2047) -> Close(framing-error).
        send_perf(
            &mut client,
            2048,
            &Performative::Begin(Begin {
                incoming_window: 10,
                outgoing_window: 10,
                ..Default::default()
            }),
        )
        .await;
        assert!(
            matches!(
                recv_perf(&mut client).await.1,
                Performative::Close(c)
                    if c.error.as_ref().is_some_and(|e| e.condition == error_condition::FRAMING_ERROR)
            ),
            "Begin on remote_channel > channel_max must Close with framing-error"
        );
        task.await.unwrap().unwrap();
    }

    // 3. Heartbeat suppression fix: continuous pre-settled Transfers (no server outbound reply)
    //    must NOT suppress server heartbeat frames!
    {
        let (mut client, _stx, task) = spawn_opened_duplex(
            Arc::clone(&broker),
            Open {
                container_id: "hb-cli".into(),
                idle_time_out: Some(300), // server sends heartbeat every 150ms
                ..Default::default()
            },
        )
        .await;
        send_perf(
            &mut client,
            0,
            &Performative::Begin(Begin {
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Begin(_)));
        send_perf(
            &mut client,
            0,
            &Performative::Attach(Attach {
                name: "hb-send".into(),
                handle: 0,
                role: false,
                target: Some(Target {
                    address: Some("/queues/ro.existing.q".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Attach(_)));
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Flow(_)));

        let msg_bytes = Amqp10Message {
            body: MessageBody::Data(vec![Bytes::from_static(b"tick")]),
            ..Default::default()
        }
        .encode()
        .unwrap();
        let mut saw_heartbeat = false;
        for i in 0..8u32 {
            tokio::time::sleep(Duration::from_millis(60)).await;
            send_transfer(
                &mut client,
                0,
                &Transfer {
                    handle: 0,
                    delivery_id: Some(i),
                    settled: Some(true),
                    ..Default::default()
                },
                &msg_bytes,
            )
            .await;
            if let Ok(Ok(Some(f))) =
                tokio::time::timeout(Duration::from_millis(10), read_frame(&mut client, 131_072))
                    .await
                && f.is_empty_heartbeat()
            {
                saw_heartbeat = true;
                break;
            }
        }
        assert!(
            saw_heartbeat,
            "server must still emit heartbeat frames while receiving pre-settled Transfers that produce no server reply"
        );
        send_perf(&mut client, 0, &Performative::Close(Close::default())).await;
        assert!(matches!(recv_perf(&mut client).await.1, Performative::Close(_)));
        task.await.unwrap().unwrap();
    }

    broker.shutdown().await.unwrap();
    storage.shutdown().await.unwrap();
}
