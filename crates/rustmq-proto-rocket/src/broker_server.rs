//! Apache RocketMQ 4.x & 5.x Remoting Broker TCP Server (ports `10911` & VIP `10909`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use rustmq_common::Result;
use rustmq_core_rocket::constants::{
    AUTO_CREATE_TOPIC_KEY_TOPIC, DLQ_GROUP_TOPIC_PREFIX, MESSAGE_TYPE_REPLY, MESSAGE_TYPE_REQUEST,
    PERM_READ, PERM_WRITE, PROPERTY_CORRELATION_ID, PROPERTY_DLQ_ORIGIN_MESSAGE_ID,
    PROPERTY_DLQ_ORIGIN_TOPIC, PROPERTY_FIRST_POP_TIME, PROPERTY_INNER_MULTI_DISPATCH,
    PROPERTY_MESSAGE_REPLY_TO_CLIENT, PROPERTY_MESSAGE_TYPE, PROPERTY_POP_CK,
    PROPERTY_PRODUCER_GROUP, PROPERTY_REAL_QUEUE_ID, PROPERTY_REAL_TOPIC, PROPERTY_RETRY_TOPIC,
    RETRY_GROUP_TOPIC_PREFIX, SYS_FLAG_TRANSACTION_COMMIT_TYPE,
    SYS_FLAG_TRANSACTION_ROLLBACK_TYPE, is_lmq, is_system_topic,
};
use rustmq_core_rocket::{
    AclCredential, BrokerError, BrokerResult, ClientHeartbeat, ConsumerGroupHeartbeat,
    EndTransactionRequest, MessageExt, MessageQueue, PopMessageRequest, PullMessageRequest,
    PullStatus, PutBatchRawRequest, PutBatchRequest, PutMessageRequest, RocketMqBroker,
    SendMsgBackRequest, SubscriptionData, SubscriptionFilter, SubscriptionGroupConfig, TopicConfig,
    TransactionCommitState, decode_batch_messages_bytes, decode_properties,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

use crate::namesrv::TopicList;
use crate::remoting::{
    RemotingCommand, SerializeType, read_command_from_buf, request_code, response_code,
    write_command_buffered,
};

static SERVER_OPAQUE: AtomicI32 = AtomicI32::new(1);

/// Runs the RocketMQ Broker Remoting TCP server on `listener` until `shutdown` signals `true`.
pub async fn start_broker_remoting(
    listener: TcpListener,
    broker: Arc<RocketMqBroker>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    start_broker_remoting_inner(listener, None, broker, shutdown).await
}

/// Runs the RocketMQ Broker Remoting server over TLS (`tokio_rustls::TlsAcceptor`)
/// until `shutdown` signals `true`.
pub async fn start_broker_remoting_tls(
    listener: TcpListener,
    tls: TlsAcceptor,
    broker: Arc<RocketMqBroker>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    rustmq_common::tls::ensure_crypto_provider();
    start_broker_remoting_inner(listener, Some(tls), broker, shutdown).await
}

async fn start_broker_remoting_inner(
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    broker: Arc<RocketMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(
        addr = %local_addr,
        tls = tls.is_some(),
        "RocketMQ Broker Remoting server listening"
    );
    let mut conns = tokio::task::JoinSet::new();
    let conn_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    let tls_hs_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_TLS_HANDSHAKES));

    loop {
        while conns.try_join_next().is_some() {}
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer)) => {
                        let Ok(conn_permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                            warn!(peer = %peer, "Broker Remoting max concurrent connections reached; dropping connection");
                            drop(stream);
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let broker_ref = Arc::clone(&broker);
                        let mut conn_shutdown = shutdown.clone();
                        let tls_ref = tls.clone();
                        let hs_sem = Arc::clone(&tls_hs_sem);
                        conns.spawn(async move {
                            let _conn_permit = conn_permit;
                            let res = match tls_ref {
                                Some(acceptor) => {
                                    let hs_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                                    let hs_permit = tokio::select! {
                                        res = tokio::time::timeout_at(hs_deadline, hs_sem.acquire_owned()) => match res {
                                            Ok(Ok(p)) => p,
                                            _ => return,
                                        },
                                        _ = conn_shutdown.changed() => return,
                                    };
                                    let hs = tokio::select! {
                                        res = tokio::time::timeout_at(hs_deadline, acceptor.accept(stream)) => Some(res),
                                        _ = conn_shutdown.changed() => None,
                                    };
                                    drop(hs_permit);
                                    match hs {
                                        Some(Ok(Ok(tls_stream))) => {
                                            handle_broker_connection(tls_stream, peer, broker_ref, conn_shutdown).await
                                        }
                                        Some(Ok(Err(e))) => {
                                            debug!(peer = %peer, error = %e, "Broker Remoting TLS handshake failed");
                                            return;
                                        }
                                        Some(Err(_)) => {
                                            debug!(peer = %peer, "Broker Remoting TLS handshake timed out");
                                            return;
                                        }
                                        None => return,
                                    }
                                }
                                None => handle_broker_connection(stream, peer, broker_ref, conn_shutdown).await,
                            };
                            if let Err(e) = res {
                                debug!(peer = %peer, error = %e, "Broker Remoting connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "Broker Remoting accept error");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    let drain = async { while conns.join_next().await.is_some() {} };
    if tokio::time::timeout(std::time::Duration::from_millis(3_500), drain)
        .await
        .is_err()
    {
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }

    info!(addr = %local_addr, "RocketMQ Broker Remoting server stopped");
    Ok(())
}

const MAX_TX_LISTENERS_PER_CONN: usize = 1024;
const MAX_CLIENT_PUSH_PER_CONN: usize = 256;
const MAX_INFLIGHT_REQUESTS_PER_CONN: usize = 1024;
const OUTBOUND_CHANNEL_CAP: usize = 1024;
const WRITER_COALESCE_MAX_FRAMES: usize = 64;
const MAX_CONCURRENT_CONNECTIONS: usize = 4096;
const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 256;
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const WRITER_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(2);
/// Cap encoded Remoting response bodies at 16 MiB (strictly below the 32 MiB frame ceiling).
const MAX_REMOTING_RESPONSE_BODY_BYTES: usize = 16 * 1024 * 1024;

struct ConnectionTxContext {
    outbound: mpsc::Sender<RemotingCommand>,
    registered_groups: RwLock<HashMap<String, (u64, JoinHandle<()>)>>,
    registered_clients: Mutex<HashMap<String, (u64, JoinHandle<()>)>>,
}

impl ConnectionTxContext {
    fn new(outbound: mpsc::Sender<RemotingCommand>) -> Self {
        Self {
            outbound,
            registered_groups: RwLock::new(HashMap::new()),
            registered_clients: Mutex::new(HashMap::new()),
        }
    }

    #[inline]
    fn has_group(&self, producer_group: &str) -> bool {
        self.registered_groups.read().contains_key(producer_group)
    }

    fn ensure_tx_listener(
        &self,
        broker: &Arc<RocketMqBroker>,
        producer_group: &str,
        serialize_type: SerializeType,
        access_key: Option<String>,
    ) {
        if producer_group.is_empty() || self.has_group(producer_group) {
            return;
        }
        let mut guard = self.registered_groups.write();
        if guard.contains_key(producer_group) || guard.len() >= MAX_TX_LISTENERS_PER_CONN {
            return;
        }
        let (listener_id, mut rx) =
            broker.register_tx_check_listener_with_key(producer_group, access_key.clone());
        let outbound = self.outbound.clone();
        let broker_ref = Arc::clone(broker);
        let group_owned = producer_group.to_string();
        let handle = tokio::spawn(async move {
            while let Some(ev) = rx.recv().await {
                if broker_ref.acl_enabled()
                    && broker_ref
                        .authorize_access_key(
                            access_key.as_deref(),
                            Some(&ev.message.topic),
                            None,
                            true,
                            false,
                        )
                        .is_err()
                {
                    // Drop revoked or unauthorized listener rather than leaking transaction payload.
                    if access_key.is_none()
                        || broker_ref
                            .authorize_access_key(access_key.as_deref(), None, None, false, false)
                            .is_err()
                    {
                        broker_ref.unregister_tx_check_listener(&group_owned, listener_id);
                        break;
                    }
                    continue;
                }
                let opaque = SERVER_OPAQUE.fetch_add(1, Ordering::Relaxed);
                let body = ev.message.encode().unwrap_or_default();
                let check_cmd = RemotingCommand::new_oneway_request(
                    request_code::CHECK_TRANSACTION_STATE,
                    opaque,
                    serialize_type,
                )
                .with_ext(
                    "tranStateTableOffset",
                    ev.tran_state_table_offset.to_string(),
                )
                .with_ext("commitLogOffset", ev.commit_log_offset.to_string())
                .with_ext("msgId", ev.msg_id)
                .with_ext("transactionId", ev.transaction_id)
                .with_ext("offsetMsgId", ev.offset_msg_id)
                .with_body(body);
                if outbound.send(check_cmd).await.is_err() {
                    break;
                }
            }
        });
        guard.insert(producer_group.to_string(), (listener_id, handle));
    }

    fn unregister_tx_listener(&self, broker: &RocketMqBroker, producer_group: &str) {
        let removed = self.registered_groups.write().remove(producer_group);
        if let Some((id, handle)) = removed {
            broker.unregister_tx_check_listener(producer_group, id);
            handle.abort();
        }
    }

    fn ensure_client_push(
        &self,
        broker: &Arc<RocketMqBroker>,
        client_id: &str,
        serialize_type: SerializeType,
        access_key: Option<String>,
    ) {
        if client_id.is_empty() {
            return;
        }
        let mut guard = self.registered_clients.lock();
        if guard.contains_key(client_id) || guard.len() >= MAX_CLIENT_PUSH_PER_CONN {
            return;
        }
        let (tx, mut rx) = mpsc::unbounded_channel::<MessageExt>();
        let Some(listener_id) = broker.register_client_push_channel_with_key(
            client_id.to_string(),
            access_key.clone(),
            tx,
        ) else {
            return;
        };
        let outbound = self.outbound.clone();
        let broker_ref = Arc::clone(broker);
        let client_owned = client_id.to_string();
        let handle = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if broker_ref.acl_enabled()
                    && broker_ref
                        .authorize_access_key(
                            access_key.as_deref(),
                            Some(&msg.topic),
                            None,
                            false,
                            true,
                        )
                        .is_err()
                {
                    if access_key.is_none()
                        || broker_ref
                            .authorize_access_key(access_key.as_deref(), None, None, false, false)
                            .is_err()
                    {
                        broker_ref.unregister_client_push_channel(&client_owned, listener_id);
                        break;
                    }
                    continue;
                }
                let opaque = SERVER_OPAQUE.fetch_add(1, Ordering::Relaxed);
                let producer_group = msg
                    .properties
                    .get(PROPERTY_PRODUCER_GROUP)
                    .cloned()
                    .unwrap_or_default();
                let props_str = rustmq_core_rocket::encode_properties(&msg.properties);
                // Match Apache RocketMQ 4.x `ReplyMessageRequestHeader` (@CFNotNull fields)
                // and raw message payload body decoded by `ClientRemotingProcessor.receiveReplyMessage`.
                let push_cmd = RemotingCommand::new_request(
                    request_code::PUSH_REPLY_MESSAGE_TO_CLIENT,
                    opaque,
                    serialize_type,
                )
                .with_ext("producerGroup", producer_group)
                .with_ext("topic", msg.topic.clone())
                .with_ext("defaultTopic", AUTO_CREATE_TOPIC_KEY_TOPIC)
                .with_ext("defaultTopicQueueNums", "4")
                .with_ext("queueId", msg.queue_id.to_string())
                .with_ext("sysFlag", msg.sys_flag.to_string())
                .with_ext("bornTimestamp", msg.born_timestamp.to_string())
                .with_ext("flag", msg.flag.to_string())
                .with_ext("properties", props_str)
                .with_ext("reconsumeTimes", msg.reconsume_times.to_string())
                .with_ext("unitMode", "false")
                .with_ext("bornHost", msg.born_host.to_string())
                .with_ext("storeHost", msg.store_host.to_string())
                .with_ext("storeTimestamp", msg.store_timestamp.to_string())
                .with_body(msg.body.clone());
                if outbound.send(push_cmd).await.is_err() {
                    break;
                }
            }
        });
        guard.insert(client_id.to_string(), (listener_id, handle));
    }

    fn unregister_client_push(&self, broker: &RocketMqBroker, client_id: &str) {
        let removed = self.registered_clients.lock().remove(client_id);
        if let Some((id, handle)) = removed {
            broker.unregister_client_push_channel(client_id, id);
            handle.abort();
        }
    }

    async fn cleanup(&self, broker: &RocketMqBroker) {
        let group_entries: Vec<(String, (u64, JoinHandle<()>))> = {
            let mut guard = self.registered_groups.write();
            guard.drain().collect()
        };
        for (pg, (id, handle)) in group_entries {
            broker.unregister_tx_check_listener(&pg, id);
            handle.abort();
            let _ = handle.await;
        }

        let client_entries: Vec<(String, (u64, JoinHandle<()>))> = {
            let mut guard = self.registered_clients.lock();
            guard.drain().collect()
        };
        for (cid, (id, handle)) in client_entries {
            broker.unregister_client_push_channel(&cid, id);
            handle.abort();
            let _ = handle.await;
        }
    }
}

async fn handle_broker_connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    peer: SocketAddr,
    broker: Arc<RocketMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let (mut read_half, write_half) = tokio::io::split(stream);
    let mut read_buf = BytesMut::with_capacity(256 * 1024);
    let mut writer = BufWriter::with_capacity(256 * 1024, write_half);
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<RemotingCommand>(OUTBOUND_CHANNEL_CAP);

    let mut writer_task = tokio::spawn(async move {
        while let Some(first_cmd) = outbound_rx.recv().await {
            let write_batch = async {
                write_command_buffered(&mut writer, &first_cmd).await?;
                let mut count = 1usize;
                while count < WRITER_COALESCE_MAX_FRAMES {
                    match outbound_rx.try_recv() {
                        Ok(next_cmd) => {
                            write_command_buffered(&mut writer, &next_cmd).await?;
                            count += 1;
                        }
                        Err(_) => break,
                    }
                }
                writer.flush().await?;
                Ok::<(), rustmq_common::RustMqError>(())
            };
            match tokio::time::timeout(WRITE_TIMEOUT, write_batch).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => break,
            }
        }
    });

    let tx_ctx = Arc::new(ConnectionTxContext::new(outbound_tx.clone()));
    let inflight_sem = Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_REQUESTS_PER_CONN));
    let mut long_poll_tasks: Vec<JoinHandle<()>> = Vec::new();
    let mut work_tasks: Vec<JoinHandle<()>> = Vec::new();
    let mut req_counter: u64 = 0;

    let mut conn_err: Option<rustmq_common::RustMqError> = None;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let cmd_opt = tokio::select! {
            res = read_command_from_buf(&mut read_half, &mut read_buf) => match res {
                Ok(cmd) => cmd,
                Err(e) => {
                    conn_err = Some(e);
                    break;
                }
            },
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        };
        let Some(cmd) = cmd_opt else {
            break;
        };

        // Ignore client ACK responses to server-initiated pushes (e.g. PUSH_REPLY_MESSAGE_TO_CLIENT).
        if cmd.is_response() {
            debug!(
                peer = %peer,
                opaque = cmd.opaque,
                code = cmd.code,
                "received client response to server push command"
            );
            continue;
        }

        // Bound concurrent in-flight tasks per TCP connection to prevent OOM / task exhaustion.
        let permit = match Arc::clone(&inflight_sem).try_acquire_owned() {
            Ok(p) => p,
            Err(_) => tokio::select! {
                res = Arc::clone(&inflight_sem).acquire_owned() => match res {
                    Ok(p) => p,
                    Err(_) => break,
                },
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
            },
        };

        // Reap finished task handles periodically to avoid O(N) scans on every frame.
        req_counter += 1;
        if req_counter.is_multiple_of(64) || work_tasks.len() >= 128 {
            work_tasks.retain(|h| !h.is_finished());
        }
        if !long_poll_tasks.is_empty() && req_counter.is_multiple_of(16) {
            long_poll_tasks.retain(|h| !h.is_finished());
        }

        let broker_ref = Arc::clone(&broker);
        let outbound = outbound_tx.clone();
        let tx_ctx_ref = Arc::clone(&tx_ctx);
        let is_oneway = cmd.is_oneway();
        let is_long_poll = matches!(
            cmd.code,
            request_code::PULL_MESSAGE | request_code::POP_MESSAGE
        );

        // Spawn request handling concurrently so long-polling PULL_MESSAGE / POP_MESSAGE
        // never blocks HEART_BEAT, UPDATE_CONSUMER_OFFSET, or END_TRANSACTION on the same socket.
        let handle = tokio::spawn(async move {
            let _permit = permit;
            let resp = dispatch_broker_command(&broker_ref, peer, &tx_ctx_ref, cmd).await;
            if !is_oneway
                && let Err(mpsc::error::TrySendError::Full(resp)) = outbound.try_send(resp)
            {
                let _ = tokio::time::timeout(WRITE_TIMEOUT, outbound.send(resp)).await;
            }
        });
        if is_long_poll {
            long_poll_tasks.push(handle);
        } else {
            work_tasks.push(handle);
        }
    }

    // Abort idle long-polling waits immediately, but let already-received mutating / oneway
    // commands (e.g. END_TRANSACTION, UPDATE_CONSUMER_OFFSET, SEND_MESSAGE) finish durably
    // even when a client closes the TCP connection right after sending a oneway RPC.
    for h in long_poll_tasks {
        h.abort();
        let _ = h.await;
    }
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    for mut h in work_tasks {
        if tokio::time::timeout_at(drain_deadline, &mut h)
            .await
            .is_err()
        {
            h.abort();
            let _ = h.await;
        }
    }
    tx_ctx.cleanup(&broker).await;
    drop(tx_ctx);
    drop(outbound_tx);
    if tokio::time::timeout(WRITER_TEARDOWN_TIMEOUT, &mut writer_task)
        .await
        .is_err()
    {
        writer_task.abort();
        let _ = writer_task.await;
    }
    if let Some(e) = conn_err {
        Err(e)
    } else {
        Ok(())
    }
}

fn authorize_broker_command(broker: &RocketMqBroker, cmd: &RemotingCommand) -> BrokerResult<()> {
    if !broker.acl_enabled() {
        return Ok(());
    }
    match cmd.code {
        request_code::UPDATE_AND_CREATE_ACCESS_CONFIG
        | request_code::DELETE_ACCESS_CONFIG
        | request_code::GET_BROKER_CLUSTER_ACL_INFO
        | request_code::UPDATE_BROKER_CONFIG
        | request_code::GET_BROKER_CONFIG
        | request_code::UPDATE_AND_CREATE_TOPIC
        | request_code::DELETE_TOPIC_IN_BROKER
        | request_code::UPDATE_AND_CREATE_SUBSCRIPTIONGROUP
        | request_code::DELETE_SUBSCRIPTIONGROUP
        | request_code::RESET_CONSUMER_CLIENT_OFFSET
        | request_code::INVOKE_BROKER_TO_RESET_OFFSET
        | request_code::CLONE_GROUP_OFFSET
        | request_code::CONSUME_MESSAGE_DIRECTLY
        | request_code::GET_ALL_TOPIC_CONFIG
        | request_code::GET_TOPIC_NAME_LIST
        | request_code::GET_ALL_SUBSCRIPTIONGROUP_CONFIG
        | request_code::GET_ALL_CONSUMER_OFFSET
        | request_code::GET_ALL_DELAY_OFFSET
        | request_code::GET_BROKER_RUNTIME_INFO
        | request_code::GET_TOPIC_LIST_FROM_BROKER => {
            broker.authorize_acl_admin(&cmd.ext_fields, &cmd.body)
        }
        request_code::SEND_MESSAGE
        | request_code::SEND_MESSAGE_V2
        | request_code::SEND_BATCH_MESSAGE
        | request_code::SEND_REPLY_MESSAGE
        | request_code::SEND_REPLY_MESSAGE_V2 => {
            let cred = broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body)?;
            let hdr = parse_send_header(cmd);
            cred.check_permissions(Some(&hdr.topic), None, true, false)?;
            authorize_lmq_targets(&cred, &hdr.properties)?;
            Ok(())
        }
        request_code::PULL_MESSAGE
        | request_code::POP_MESSAGE
        | request_code::ACK_MESSAGE
        | request_code::CHANGE_MESSAGE_INVISIBILITY_TIME
        | request_code::QUERY_CONSUMER_OFFSET
        | request_code::UPDATE_CONSUMER_OFFSET => {
            let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
            let group = cmd
                .ext_fields
                .get("consumerGroup")
                .map(String::as_str)
                .unwrap_or("");
            broker.authorize_acl(
                &cmd.ext_fields,
                &cmd.body,
                Some(topic),
                Some(group),
                false,
                true,
            )
        }
        request_code::QUERY_MESSAGE
        | request_code::SEARCH_OFFSET_BY_TIMESTAMP
        | request_code::GET_MAX_OFFSET
        | request_code::GET_MIN_OFFSET
        | request_code::GET_EARLIEST_MSG_STORETIME
        | request_code::GET_TOPIC_STATS_INFO
        | request_code::QUERY_TOPIC_CONSUME_BY_WHO => {
            let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
            broker.authorize_acl(&cmd.ext_fields, &cmd.body, Some(topic), None, false, true)
        }
        request_code::QUERY_CONSUME_TIME_SPAN => {
            let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
            let group = cmd.ext_fields.get("group").map(String::as_str).unwrap_or("");
            broker.authorize_acl(
                &cmd.ext_fields,
                &cmd.body,
                Some(topic),
                Some(group),
                false,
                true,
            )
        }
        request_code::GET_CONSUME_STATS => {
            let group = cmd
                .ext_fields
                .get("consumerGroup")
                .map(String::as_str)
                .unwrap_or("");
            let topic = cmd
                .ext_fields
                .get("topic")
                .map(String::as_str)
                .filter(|t| !t.is_empty());
            broker.authorize_acl(&cmd.ext_fields, &cmd.body, topic, Some(group), false, true)
        }
        request_code::GET_CONSUMER_LIST_BY_GROUP
        | request_code::GET_CONSUMER_CONNECTION_LIST
        | request_code::GET_CONSUMER_RUNNING_INFO => {
            let group = cmd
                .ext_fields
                .get("consumerGroup")
                .map(String::as_str)
                .unwrap_or("");
            broker.authorize_acl(&cmd.ext_fields, &cmd.body, None, Some(group), false, true)
        }
        request_code::GET_PRODUCER_CONNECTION_LIST => {
            let group = cmd
                .ext_fields
                .get("producerGroup")
                .map(String::as_str)
                .unwrap_or("");
            broker.authorize_acl(&cmd.ext_fields, &cmd.body, None, Some(group), true, false)
        }
        request_code::UNREGISTER_CLIENT => {
            let cred = broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body)?;
            let pg = cmd
                .ext_fields
                .get("producerGroup")
                .map(String::as_str)
                .filter(|s| !s.is_empty());
            let cg = cmd
                .ext_fields
                .get("consumerGroup")
                .map(String::as_str)
                .filter(|s| !s.is_empty());
            if pg.is_none() && cg.is_none() && !cred.admin {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' requires producerGroup or consumerGroup on UNREGISTER_CLIENT",
                    cred.access_key
                )));
            }
            if let Some(g) = pg {
                cred.check_permissions(None, Some(g), true, false)?;
            }
            if let Some(g) = cg {
                cred.check_permissions(None, Some(g), false, true)?;
            }
            Ok(())
        }
        request_code::CONSUMER_SEND_MSG_BACK => {
            let group = cmd.ext_fields.get("group").map(String::as_str).unwrap_or("");
            // Group SUB checked up front; real CommitLog topic SUB is enforced inside handle_send_msg_back.
            broker.authorize_acl(&cmd.ext_fields, &cmd.body, None, Some(group), false, true)
        }
        _ => broker.verify_acl(&cmd.ext_fields, &cmd.body),
    }
}

fn authorize_lmq_targets(
    cred: &AclCredential,
    props: &BTreeMap<String, String>,
) -> BrokerResult<()> {
    if let Some(multi) = props.get(PROPERTY_INNER_MULTI_DISPATCH) {
        for raw_target in multi.split(',') {
            let target = raw_target.trim();
            if !target.is_empty() && is_lmq(target) {
                cred.check_permissions(Some(target), None, true, false)?;
            }
        }
    }
    Ok(())
}

fn strip_forged_remoting_properties(props: &mut BTreeMap<String, String>, is_reply_cmd: bool) {
    for key in [
        PROPERTY_REAL_TOPIC,
        PROPERTY_REAL_QUEUE_ID,
        PROPERTY_RETRY_TOPIC,
        PROPERTY_DLQ_ORIGIN_TOPIC,
        PROPERTY_DLQ_ORIGIN_MESSAGE_ID,
        PROPERTY_POP_CK,
        PROPERTY_FIRST_POP_TIME,
    ] {
        props.remove(key);
    }
    if !is_reply_cmd {
        props.remove(PROPERTY_MESSAGE_TYPE);
    }
}

async fn dispatch_broker_command(
    broker: &Arc<RocketMqBroker>,
    peer: SocketAddr,
    tx_ctx: &ConnectionTxContext,
    cmd: RemotingCommand,
) -> RemotingCommand {
    // Enforce RocketMQ ACL signature & fine-grained Topic/Group authorization when enabled.
    if let Err(err) = authorize_broker_command(broker, &cmd) {
        return error_response(&cmd, err);
    }

    match cmd.code {
        request_code::SEND_MESSAGE
        | request_code::SEND_MESSAGE_V2
        | request_code::SEND_REPLY_MESSAGE
        | request_code::SEND_REPLY_MESSAGE_V2 => {
            handle_send_message(broker, peer, tx_ctx, &cmd).await
        }
        request_code::SEND_BATCH_MESSAGE => handle_send_batch_message(broker, peer, &cmd).await,
        request_code::PULL_MESSAGE => handle_pull_message(broker, &cmd).await,
        request_code::QUERY_MESSAGE => handle_query_message(broker, &cmd),
        request_code::QUERY_CONSUMER_OFFSET => handle_query_consumer_offset(broker, &cmd),
        request_code::UPDATE_CONSUMER_OFFSET => handle_update_consumer_offset(broker, &cmd),
        request_code::SEARCH_OFFSET_BY_TIMESTAMP => handle_search_offset_by_ts(broker, &cmd),
        request_code::GET_MAX_OFFSET => handle_get_max_offset(broker, &cmd),
        request_code::GET_MIN_OFFSET => handle_get_min_offset(broker, &cmd),
        request_code::GET_EARLIEST_MSG_STORETIME => handle_get_earliest_storetime(broker, &cmd),
        request_code::VIEW_MESSAGE_BY_ID => handle_view_message_by_id(broker, &cmd),
        request_code::HEART_BEAT => handle_heartbeat(broker, peer, tx_ctx, &cmd),
        request_code::UNREGISTER_CLIENT => handle_unregister_client(broker, tx_ctx, &cmd),
        request_code::CONSUMER_SEND_MSG_BACK => handle_send_msg_back(broker, &cmd).await,
        request_code::END_TRANSACTION => handle_end_transaction(broker, &cmd).await,
        request_code::GET_CONSUMER_LIST_BY_GROUP => handle_get_consumer_list(broker, &cmd),
        request_code::LOCK_BATCH_MQ => handle_lock_batch_mq(broker, &cmd),
        request_code::UNLOCK_BATCH_MQ => handle_unlock_batch_mq(broker, &cmd),
        request_code::POP_MESSAGE => handle_pop_message(broker, &cmd).await,
        request_code::ACK_MESSAGE => handle_ack_message(broker, &cmd).await,
        request_code::CHANGE_MESSAGE_INVISIBILITY_TIME => {
            handle_change_invisible_time(broker, &cmd)
        }
        request_code::UPDATE_AND_CREATE_TOPIC => handle_update_topic(broker, &cmd),
        request_code::GET_ALL_TOPIC_CONFIG => handle_get_all_topic_config(broker, &cmd),
        request_code::UPDATE_BROKER_CONFIG => handle_update_broker_config(broker, &cmd),
        request_code::GET_BROKER_CONFIG => handle_get_broker_config(broker, &cmd),
        request_code::GET_BROKER_RUNTIME_INFO => handle_get_broker_runtime_info(broker, &cmd),
        request_code::GET_ALL_CONSUMER_OFFSET => handle_get_all_consumer_offset(broker, &cmd),
        request_code::GET_ALL_DELAY_OFFSET => handle_get_all_delay_offset(broker, &cmd),
        request_code::CHECK_CLIENT_CONFIG => handle_check_client_config(&cmd),
        request_code::UPDATE_AND_CREATE_ACCESS_CONFIG => handle_update_access_config(broker, &cmd),
        request_code::DELETE_ACCESS_CONFIG => handle_delete_access_config(broker, &cmd),
        request_code::GET_BROKER_CLUSTER_ACL_INFO => handle_get_broker_acl_info(broker, &cmd),
        request_code::UPDATE_AND_CREATE_SUBSCRIPTIONGROUP => {
            handle_update_sub_group(broker, &cmd)
        }
        request_code::GET_ALL_SUBSCRIPTIONGROUP_CONFIG => {
            handle_get_all_sub_group_config(broker, &cmd)
        }
        request_code::GET_TOPIC_STATS_INFO => handle_get_topic_stats(broker, &cmd),
        request_code::GET_CONSUMER_CONNECTION_LIST => handle_get_consumer_conn_list(broker, &cmd),
        request_code::GET_PRODUCER_CONNECTION_LIST => handle_get_producer_conn_list(broker, &cmd),
        request_code::DELETE_SUBSCRIPTIONGROUP => handle_delete_sub_group(broker, &cmd),
        request_code::GET_CONSUME_STATS => handle_get_consume_stats(broker, &cmd),
        request_code::DELETE_TOPIC_IN_BROKER => handle_delete_topic(broker, &cmd),
        request_code::RESET_CONSUMER_CLIENT_OFFSET
        | request_code::INVOKE_BROKER_TO_RESET_OFFSET => {
            handle_reset_consumer_offset(broker, &cmd)
        }
        request_code::QUERY_TOPIC_CONSUME_BY_WHO => handle_query_topic_consume_by_who(broker, &cmd),
        request_code::QUERY_CONSUME_TIME_SPAN => handle_query_consume_time_span(broker, &cmd),
        request_code::GET_SYSTEM_TOPIC_LIST_FROM_BROKER => {
            handle_get_system_topic_list(broker, &cmd)
        }
        request_code::GET_CONSUMER_RUNNING_INFO => handle_get_consumer_running_info(broker, &cmd),
        request_code::CONSUME_MESSAGE_DIRECTLY => handle_consume_message_directly(&cmd),
        request_code::CLONE_GROUP_OFFSET => handle_clone_group_offset(broker, &cmd),
        request_code::GET_TOPIC_LIST_FROM_BROKER | request_code::GET_TOPIC_NAME_LIST => {
            handle_get_topic_list_from_broker(broker, &cmd)
        }
        other => RemotingCommand::create_response(
            &cmd,
            response_code::REQUEST_CODE_NOT_SUPPORTED,
            Some(format!("Broker request code {other} not supported")),
        ),
    }
}

struct ParsedSendHeader {
    producer_group: String,
    topic: String,
    default_topic: Option<String>,
    default_topic_queue_nums: Option<u32>,
    queue_id: Option<i32>,
    sys_flag: i32,
    born_timestamp: i64,
    flag: i32,
    properties: BTreeMap<String, String>,
    reconsume_times: i32,
    batch: bool,
}

fn parse_send_header(cmd: &RemotingCommand) -> ParsedSendHeader {
    let ext = &cmd.ext_fields;
    let is_v2 = matches!(
        cmd.code,
        request_code::SEND_MESSAGE_V2
            | request_code::SEND_BATCH_MESSAGE
            | request_code::SEND_REPLY_MESSAGE_V2
    ) || ext.contains_key("b");

    let get_field = |v2_key: &str, v1_key: &str| -> Option<&str> {
        if is_v2 {
            ext.get(v2_key)
                .or_else(|| ext.get(v1_key))
                .map(String::as_str)
        } else {
            ext.get(v1_key)
                .or_else(|| ext.get(v2_key))
                .map(String::as_str)
        }
    };

    let producer_group = get_field("a", "producerGroup").unwrap_or("").to_string();
    let topic = get_field("b", "topic").unwrap_or("").to_string();
    let default_topic = get_field("c", "defaultTopic")
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let default_topic_queue_nums =
        get_field("d", "defaultTopicQueueNums").and_then(|v| v.parse::<u32>().ok());
    let queue_id = get_field("e", "queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .filter(|&q| q >= 0);
    let sys_flag = get_field("f", "sysFlag")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let born_timestamp = get_field("g", "bornTimestamp")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    let flag = get_field("h", "flag")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let properties = get_field("i", "properties")
        .map(decode_properties)
        .unwrap_or_default();
    let reconsume_times = get_field("j", "reconsumeTimes")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0)
        .max(0);
    let batch = get_field("m", "batch")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        || cmd.code == request_code::SEND_BATCH_MESSAGE;

    ParsedSendHeader {
        producer_group,
        topic,
        default_topic,
        default_topic_queue_nums,
        queue_id,
        sys_flag,
        born_timestamp,
        flag,
        properties,
        reconsume_times,
        batch,
    }
}

async fn handle_send_message(
    broker: &Arc<RocketMqBroker>,
    peer: SocketAddr,
    tx_ctx: &ConnectionTxContext,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let mut hdr = parse_send_header(cmd);
    if hdr.batch {
        return handle_send_batch_with_header(broker, peer, cmd, hdr).await;
    }

    let is_reply_cmd = matches!(
        cmd.code,
        request_code::SEND_REPLY_MESSAGE | request_code::SEND_REPLY_MESSAGE_V2
    );
    strip_forged_remoting_properties(&mut hdr.properties, is_reply_cmd);
    if is_reply_cmd {
        hdr.properties.insert(
            PROPERTY_MESSAGE_TYPE.to_string(),
            MESSAGE_TYPE_REPLY.to_string(),
        );
    } else if hdr.properties.contains_key(PROPERTY_MESSAGE_REPLY_TO_CLIENT)
        && hdr.properties.contains_key(PROPERTY_CORRELATION_ID)
        && !hdr.properties.contains_key(PROPERTY_MESSAGE_TYPE)
    {
        hdr.properties.insert(
            PROPERTY_MESSAGE_TYPE.to_string(),
            MESSAGE_TYPE_REQUEST.to_string(),
        );
    }

    let need_tx_register = !hdr.producer_group.is_empty() && !tx_ctx.has_group(&hdr.producer_group);
    let reply_to_for_push = if !is_reply_cmd {
        hdr.properties
            .get(PROPERTY_MESSAGE_REPLY_TO_CLIENT)
            .filter(|s| !s.is_empty())
            .cloned()
    } else {
        None
    };
    let access_key = if need_tx_register || reply_to_for_push.is_some() {
        cmd.ext_fields
            .get(rustmq_core_rocket::ACL_ACCESS_KEY)
            .filter(|s| !s.is_empty())
            .cloned()
    } else {
        None
    };
    let producer_group_for_tx = if need_tx_register {
        Some(hdr.producer_group.clone())
    } else {
        None
    };

    let req = PutMessageRequest {
        producer_group: hdr.producer_group,
        topic: hdr.topic,
        default_topic: hdr.default_topic,
        default_topic_queue_nums: hdr.default_topic_queue_nums,
        queue_id: hdr.queue_id,
        sys_flag: hdr.sys_flag,
        flag: hdr.flag,
        born_timestamp: hdr.born_timestamp,
        born_host: peer,
        reconsume_times: hdr.reconsume_times,
        body: cmd.body.clone(),
        properties: hdr.properties,
    };

    match broker.put_message(req).await {
        Ok(res) => {
            if let Some(ref pg) = producer_group_for_tx {
                tx_ctx.ensure_tx_listener(broker, pg, cmd.serialize_type, access_key.clone());
            }
            if let Some(reply_to_client) = reply_to_for_push {
                tx_ctx.ensure_client_push(
                    broker,
                    &reply_to_client,
                    cmd.serialize_type,
                    access_key,
                );
            }
            let mut resp = RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                .with_ext("msgId", res.offset_msg_id)
                .with_ext("queueId", res.queue_id.to_string())
                .with_ext("queueOffset", res.queue_offset.to_string())
                .with_ext("MSG_REGION", "DefaultRegion")
                .with_ext("TRACE_ON", "true");
            if let Some(tx_id) = res.transaction_id {
                resp.ext_fields.insert("transactionId".to_string(), tx_id);
            }
            resp
        }
        Err(e) => error_response(cmd, e),
    }
}

async fn handle_send_batch_message(
    broker: &Arc<RocketMqBroker>,
    peer: SocketAddr,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let hdr = parse_send_header(cmd);
    handle_send_batch_with_header(broker, peer, cmd, hdr).await
}

async fn handle_send_batch_with_header(
    broker: &Arc<RocketMqBroker>,
    peer: SocketAddr,
    cmd: &RemotingCommand,
    hdr: ParsedSendHeader,
) -> RemotingCommand {
    if !broker.acl_enabled() {
        return match broker
            .put_batch_messages_raw(PutBatchRawRequest {
                producer_group: hdr.producer_group,
                topic: hdr.topic,
                default_topic: hdr.default_topic,
                default_topic_queue_nums: hdr.default_topic_queue_nums,
                queue_id: hdr.queue_id,
                sys_flag: hdr.sys_flag,
                born_timestamp: hdr.born_timestamp,
                born_host: peer,
                raw_body: cmd.body.clone(),
            })
            .await
        {
            Ok(res) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                .with_ext("msgId", res.offset_msg_ids)
                .with_ext("queueId", res.queue_id.to_string())
                .with_ext("queueOffset", res.first_queue_offset.to_string())
                .with_ext("MSG_REGION", "DefaultRegion"),
            Err(e) => error_response(cmd, e),
        };
    }

    let mut items = match decode_batch_messages_bytes(&cmd.body) {
        Ok(list) => list,
        Err(e) => {
            return RemotingCommand::create_response(
                cmd,
                response_code::MESSAGE_ILLEGAL,
                Some(e.to_string()),
            );
        }
    };
    let cred = match broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body) {
        Ok(c) => c,
        Err(e) => return error_response(cmd, e),
    };
    for item in &items {
        if let Err(e) = authorize_lmq_targets(&cred, &item.properties) {
            return error_response(cmd, e);
        }
    }
    for item in &mut items {
        strip_forged_remoting_properties(&mut item.properties, false);
    }

    let req = PutBatchRequest {
        producer_group: hdr.producer_group,
        topic: hdr.topic,
        default_topic: hdr.default_topic,
        default_topic_queue_nums: hdr.default_topic_queue_nums,
        queue_id: hdr.queue_id,
        sys_flag: hdr.sys_flag,
        born_timestamp: hdr.born_timestamp,
        born_host: peer,
        items,
    };

    match broker.put_batch_messages(req).await {
        Ok(results) => {
            let mut msg_ids = String::with_capacity(results.len() * 33);
            for (idx, r) in results.iter().enumerate() {
                if idx > 0 {
                    msg_ids.push(',');
                }
                msg_ids.push_str(&r.offset_msg_id);
            }
            let first = &results[0];
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                .with_ext("msgId", msg_ids)
                .with_ext("queueId", first.queue_id.to_string())
                .with_ext("queueOffset", first.queue_offset.to_string())
                .with_ext("MSG_REGION", "DefaultRegion")
        }
        Err(e) => error_response(cmd, e),
    }
}

async fn handle_pull_message(broker: &Arc<RocketMqBroker>, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let consumer_group = ext
        .get("consumerGroup")
        .cloned()
        .unwrap_or_default();
    let topic = ext.get("topic").cloned().unwrap_or_default();
    let queue_id = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let queue_offset = ext
        .get("queueOffset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    let max_msg_nums = ext
        .get("maxMsgNums")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(32);
    let sys_flag = ext
        .get("sysFlag")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let commit_offset = ext
        .get("commitOffset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(-1);
    let suspend_timeout_ms = ext
        .get("suspendTimeoutMillis")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
        .min(300_000);
    let raw_sub = ext
        .get("subscription")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let filter = if let Some(sub_expr) = raw_sub {
        SubscriptionFilter::from_type_and_expr(
            ext.get("expressionType").map(String::as_str),
            Some(sub_expr),
        )
    } else if let Some(sub) = broker
        .consumer_connection(&consumer_group)
        .and_then(|st| st.subscriptions.get(&topic).cloned())
    {
        SubscriptionFilter::from_type_and_expr(
            Some(sub.expression_type.as_str()),
            Some(sub.sub_string.as_str()),
        )
    } else {
        SubscriptionFilter::Tag("*".to_string())
    };

    let req = PullMessageRequest {
        consumer_group,
        topic,
        queue_id,
        queue_offset,
        max_msg_nums,
        sys_flag,
        commit_offset,
        suspend_timeout_ms,
        filter,
    };

    match broker
        .pull_message_raw(req, MAX_REMOTING_RESPONSE_BODY_BYTES)
        .await
    {
        Ok(res) => {
            let code = match res.status {
                PullStatus::Found => response_code::SUCCESS,
                PullStatus::NoNewMsg => response_code::PULL_NOT_FOUND,
                PullStatus::NoMatchedMsg => response_code::PULL_RETRY_IMMEDIATELY,
                PullStatus::OffsetIllegal => response_code::PULL_OFFSET_MOVED,
            };
            RemotingCommand::create_response(cmd, code, None)
                .with_ext("suggestWhichBrokerId", "0")
                .with_ext("nextBeginOffset", res.next_begin_offset.to_string())
                .with_ext("minOffset", res.min_offset.to_string())
                .with_ext("maxOffset", res.max_offset.to_string())
                .with_body(res.body)
        }
        Err(e) => error_response(cmd, e),
    }
}

fn handle_query_message(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let key = ext.get("key").map(String::as_str).unwrap_or("");
    let max_num = ext
        .get("maxNum")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(32);
    let begin_ts = ext
        .get("beginTimestamp")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    let end_ts = ext
        .get("endTimestamp")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);

    match broker.query_messages_by_key(topic, key, max_num, begin_ts, end_ts) {
        Ok(msgs) if !msgs.is_empty() => {
            let mut body = BytesMut::new();
            for m in &msgs {
                if let Ok(raw) = m.encode() {
                    if !body.is_empty()
                        && body.len().saturating_add(raw.len()) > MAX_REMOTING_RESPONSE_BODY_BYTES
                    {
                        break;
                    }
                    body.extend_from_slice(&raw);
                }
            }
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                .with_ext("indexLastUpdateTimestamp", "0")
                .with_ext("indexLastUpdatePhyoffset", "0")
                .with_body(body.freeze())
        }
        Ok(_) => RemotingCommand::create_response(
            cmd,
            response_code::QUERY_NOT_FOUND,
            Some(format!("no message found for key '{key}'")),
        ),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_query_consumer_offset(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let group = ext.get("consumerGroup").map(String::as_str).unwrap_or("");
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let qid = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);

    match broker.query_consumer_offset(group, topic, qid) {
        Some(offset) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
            .with_ext("offset", offset.to_string()),
        None => RemotingCommand::create_response(
            cmd,
            response_code::QUERY_NOT_FOUND,
            Some("Not found, maybe this group consumer boot first".into()),
        ),
    }
}

fn handle_update_consumer_offset(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let group = ext.get("consumerGroup").map(String::as_str).unwrap_or("");
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let qid = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let offset = ext
        .get("commitOffset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);

    match broker.update_consumer_offset(group, topic, qid, offset) {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_search_offset_by_ts(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let qid = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let ts = ext
        .get("timestamp")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);

    let offset = broker.search_offset_by_timestamp(topic, qid, ts);
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
        .with_ext("offset", offset.to_string())
}

fn handle_get_max_offset(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let qid = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let offset = broker.get_max_offset(topic, qid);
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
        .with_ext("offset", offset.to_string())
}

fn handle_get_min_offset(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let qid = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let offset = broker.get_min_offset(topic, qid);
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
        .with_ext("offset", offset.to_string())
}

fn handle_get_earliest_storetime(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let qid = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let ts = broker.get_earliest_msg_storetime(topic, qid);
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
        .with_ext("timestamp", ts.to_string())
}

fn handle_view_message_by_id(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let result = if let Some(off_str) = ext.get("offset")
        && let Ok(off) = off_str.parse::<i64>()
    {
        broker.view_message_by_offset(off)
    } else if let Some(msg_id) = ext.get("msgId") {
        broker.view_message_by_id(ext.get("topic").map(String::as_str), msg_id)
    } else {
        Err(BrokerError::InvalidArgument(
            "VIEW_MESSAGE_BY_ID requires 'offset' or 'msgId'".into(),
        ))
    };

    match result {
        Ok(msg) => {
            if broker.acl_enabled() {
                if is_system_topic(&msg.topic) {
                    // Uncommitted 2PC Half/Op records and internal schedule staging records
                    // are strictly admin-only.
                    if let Err(err) = broker.authorize_acl_admin(&cmd.ext_fields, &cmd.body) {
                        return error_response(cmd, err);
                    }
                } else {
                    let cred = match broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body) {
                        Ok(c) => c,
                        Err(err) => return error_response(cmd, err),
                    };
                    // Always check SUB on the physical record topic (for %RETRY%/%DLQ% this
                    // enforces the owning consumer group's SUB permission; for normal topics
                    // it prevents client-forged RETRY_TOPIC properties from bypassing ACL).
                    if let Err(err) = cred.check_permissions(Some(&msg.topic), None, false, true) {
                        return error_response(cmd, err);
                    }
                    if msg.topic.starts_with(RETRY_GROUP_TOPIC_PREFIX)
                        || msg.topic.starts_with(DLQ_GROUP_TOPIC_PREFIX)
                    {
                        let orig_topic = msg
                            .properties
                            .get(PROPERTY_RETRY_TOPIC)
                            .or_else(|| msg.properties.get(PROPERTY_DLQ_ORIGIN_TOPIC))
                            .or_else(|| msg.properties.get(PROPERTY_REAL_TOPIC))
                            .map(String::as_str)
                            .filter(|s| !s.is_empty());
                        if let Some(effective) = orig_topic
                            && effective != msg.topic
                            && let Err(err) =
                                cred.check_permissions(Some(effective), None, false, true)
                        {
                            return error_response(cmd, err);
                        }
                    }
                }
            }
            match msg.encode() {
                Ok(body) => {
                    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                        .with_body(body)
                }
                Err(e) => error_response(cmd, BrokerError::from(e)),
            }
        }
        Err(e) => error_response(cmd, e),
    }
}

fn deserialize_null_vec<'de, D, T>(deserializer: D) -> std::result::Result<Vec<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireHeartbeatData {
    #[serde(rename = "clientID", default)]
    client_id: String,
    #[serde(default, deserialize_with = "deserialize_null_vec")]
    producer_data_set: Vec<WireProducerData>,
    #[serde(default, deserialize_with = "deserialize_null_vec")]
    consumer_data_set: Vec<WireConsumerData>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireProducerData {
    group_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireConsumerData {
    group_name: String,
    #[serde(default)]
    consume_type: String,
    #[serde(default)]
    message_model: String,
    #[serde(default)]
    consume_from_where: String,
    #[serde(default, deserialize_with = "deserialize_null_vec")]
    subscription_data_set: Vec<SubscriptionData>,
}

fn handle_heartbeat(
    broker: &Arc<RocketMqBroker>,
    peer: SocketAddr,
    tx_ctx: &ConnectionTxContext,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let parsed: WireHeartbeatData = match serde_json::from_slice(&cmd.body) {
        Ok(d) => d,
        Err(e) => {
            return RemotingCommand::create_response(
                cmd,
                response_code::MESSAGE_ILLEGAL,
                Some(format!("invalid HeartbeatData JSON: {e}")),
            );
        }
    };

    let mut has_authorized_group = false;
    let access_key = if broker.acl_enabled() {
        let cred = match broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body) {
            Ok(c) => c,
            Err(e) => return error_response(cmd, e),
        };
        for p in &parsed.producer_data_set {
            if !p.group_name.is_empty() {
                if let Err(e) = cred.check_permissions(None, Some(&p.group_name), true, false) {
                    return error_response(cmd, e);
                }
                has_authorized_group = true;
            }
        }
        for c in &parsed.consumer_data_set {
            if !c.group_name.is_empty() {
                if let Err(e) = cred.check_permissions(None, Some(&c.group_name), false, true) {
                    return error_response(cmd, e);
                }
                has_authorized_group = true;
            }
            for sub in &c.subscription_data_set {
                if !sub.topic.is_empty()
                    && let Err(e) = cred.check_permissions(Some(&sub.topic), None, false, true)
                {
                    return error_response(cmd, e);
                }
            }
        }
        Some(cred.access_key)
    } else {
        None
    };

    if !parsed.client_id.is_empty() && (!broker.acl_enabled() || has_authorized_group) {
        tx_ctx.ensure_client_push(
            broker,
            &parsed.client_id,
            cmd.serialize_type,
            access_key.clone(),
        );
    }

    let producer_groups: Vec<String> = parsed
        .producer_data_set
        .into_iter()
        .map(|p| p.group_name)
        .filter(|g| !g.is_empty())
        .collect();
    for pg in &producer_groups {
        tx_ctx.ensure_tx_listener(broker, pg, cmd.serialize_type, access_key.clone());
    }

    let consumer_groups: Vec<ConsumerGroupHeartbeat> = parsed
        .consumer_data_set
        .into_iter()
        .map(|c| ConsumerGroupHeartbeat {
            group_name: c.group_name,
            consume_type: c.consume_type,
            message_model: c.message_model,
            consume_from_where: c.consume_from_where,
            subscriptions: c.subscription_data_set,
        })
        .collect();

    broker.record_heartbeat(&ClientHeartbeat {
        client_id: parsed.client_id,
        client_addr: peer.to_string(),
        language: cmd.language.clone(),
        version: cmd.version,
        producer_groups,
        consumer_groups,
    });

    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

fn handle_unregister_client(
    broker: &RocketMqBroker,
    tx_ctx: &ConnectionTxContext,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let client_id = cmd
        .ext_fields
        .get("clientID")
        .map(String::as_str)
        .unwrap_or("");
    let pg = cmd.ext_fields.get("producerGroup").map(String::as_str);
    let cg = cmd.ext_fields.get("consumerGroup").map(String::as_str);
    broker.unregister_client(client_id, pg, cg);
    if let Some(group) = pg.filter(|s| !s.is_empty()) {
        tx_ctx.unregister_tx_listener(broker, group);
    }
    if pg.is_none() && cg.is_none() && !client_id.is_empty() {
        tx_ctx.unregister_client_push(broker, client_id);
    }
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

async fn handle_send_msg_back(
    broker: &Arc<RocketMqBroker>,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let commit_log_offset = ext
        .get("offset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(-1);
    let group = ext.get("group").cloned().unwrap_or_default();
    let delay_level = ext
        .get("delayLevel")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let origin_msg_id = ext.get("originMsgId").cloned();
    let origin_topic = ext.get("originTopic").cloned();
    let max_reconsume_times = ext
        .get("maxReconsumeTimes")
        .and_then(|v| v.parse::<i32>().ok());

    if broker.acl_enabled() {
        let real_topic = match broker.peek_message_topic_for_send_back(commit_log_offset, &group) {
            Ok(t) => t,
            Err(e) => return error_response(cmd, e),
        };
        if let Err(err) = broker.authorize_acl(
            &cmd.ext_fields,
            &cmd.body,
            Some(&real_topic),
            Some(&group),
            false,
            true,
        ) {
            return error_response(cmd, err);
        }
    }

    let req = SendMsgBackRequest {
        commit_log_offset,
        group,
        delay_level,
        origin_msg_id,
        origin_topic,
        max_reconsume_times,
    };

    match broker.send_msg_back(req).await {
        Ok(_) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

async fn handle_end_transaction(
    broker: &Arc<RocketMqBroker>,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let producer_group = ext.get("producerGroup").cloned().unwrap_or_default();
    let tran_state_table_offset = ext
        .get("tranStateTableOffset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(-1);
    let commit_log_offset = ext
        .get("commitLogOffset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(-1);
    let raw_state = ext
        .get("commitOrRollback")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let commit_or_rollback = match raw_state {
        SYS_FLAG_TRANSACTION_COMMIT_TYPE => TransactionCommitState::Commit,
        SYS_FLAG_TRANSACTION_ROLLBACK_TYPE => TransactionCommitState::Rollback,
        _ => TransactionCommitState::Unknown,
    };
    let from_transaction_check = ext
        .get("fromTransactionCheck")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let msg_id = ext.get("msgId").cloned();
    let transaction_id = ext.get("transactionId").cloned();

    // Enforce PUB ACL on the resolved target topic of the half-transaction without TOCTOU:
    // when ACL is enabled for Commit/Rollback, fail immediately if no half-tx exists yet and
    // bind expected_topic so broker.end_transaction cannot resolve a different newly-inserted topic.
    let expected_topic = if broker.acl_enabled()
        && commit_or_rollback != TransactionCommitState::Unknown
    {
        let Some(real_topic) = broker.resolve_half_tx_topic(
            commit_log_offset,
            tran_state_table_offset,
            transaction_id.as_deref(),
            msg_id.as_deref(),
        ) else {
            return error_response(
                cmd,
                BrokerError::QueryNotFound(format!(
                    "prepared transaction message not found (offset={commit_log_offset}, tx_id={transaction_id:?})"
                )),
            );
        };
        if let Err(e) = broker.authorize_acl(
            &cmd.ext_fields,
            &cmd.body,
            Some(&real_topic),
            None,
            true,
            false,
        ) {
            return error_response(cmd, e);
        }
        Some(real_topic)
    } else {
        None
    };

    let req = EndTransactionRequest {
        producer_group,
        tran_state_table_offset,
        commit_log_offset,
        commit_or_rollback,
        from_transaction_check,
        msg_id,
        transaction_id,
        expected_topic,
        enforce_producer_group: true,
    };

    match broker.end_transaction(req).await {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConsumerListRespBody {
    consumer_id_list: Vec<String>,
}

fn handle_get_consumer_list(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let group = cmd
        .ext_fields
        .get("consumerGroup")
        .map(String::as_str)
        .unwrap_or("");
    let ids = broker.consumer_ids_by_group(group);
    let body = Bytes::from(
        serde_json::to_vec(&ConsumerListRespBody {
            consumer_id_list: ids,
        })
        .unwrap_or_default(),
    );
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LockBatchRequestBody {
    consumer_group: String,
    client_id: String,
    mq_set: Vec<MessageQueue>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct LockBatchResponseBody {
    #[serde(rename = "lockOKMQSet")]
    lock_ok_mq_set: HashSet<MessageQueue>,
}

fn handle_lock_batch_mq(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let req: LockBatchRequestBody = match serde_json::from_slice(&cmd.body) {
        Ok(r) => r,
        Err(e) => {
            return RemotingCommand::create_response(
                cmd,
                response_code::MESSAGE_ILLEGAL,
                Some(format!("invalid LockBatchRequestBody: {e}")),
            );
        }
    };
    if broker.acl_enabled() {
        let cred = match broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body) {
            Ok(c) => c,
            Err(e) => return error_response(cmd, e),
        };
        if let Err(e) = cred.check_permissions(None, Some(&req.consumer_group), false, true) {
            return error_response(cmd, e);
        }
        for mq in &req.mq_set {
            if let Err(e) = cred.check_permissions(Some(&mq.topic), None, false, true) {
                return error_response(cmd, e);
            }
        }
    }
    let locked = broker.lock_batch_mq(&req.consumer_group, &req.client_id, &req.mq_set);
    let body = Bytes::from(
        serde_json::to_vec(&LockBatchResponseBody {
            lock_ok_mq_set: locked,
        })
        .unwrap_or_default(),
    );
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_unlock_batch_mq(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let req: LockBatchRequestBody = match serde_json::from_slice(&cmd.body) {
        Ok(r) => r,
        Err(e) => {
            return RemotingCommand::create_response(
                cmd,
                response_code::MESSAGE_ILLEGAL,
                Some(format!("invalid UnlockBatchRequestBody: {e}")),
            );
        }
    };
    if broker.acl_enabled() {
        let cred = match broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body) {
            Ok(c) => c,
            Err(e) => return error_response(cmd, e),
        };
        if let Err(e) = cred.check_permissions(None, Some(&req.consumer_group), false, true) {
            return error_response(cmd, e);
        }
        for mq in &req.mq_set {
            if let Err(e) = cred.check_permissions(Some(&mq.topic), None, false, true) {
                return error_response(cmd, e);
            }
        }
    }
    broker.unlock_batch_mq(&req.consumer_group, &req.client_id, &req.mq_set);
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

async fn handle_pop_message(broker: &Arc<RocketMqBroker>, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let consumer_group = ext.get("consumerGroup").cloned().unwrap_or_default();
    let topic = ext.get("topic").cloned().unwrap_or_default();
    let queue_id = ext
        .get("queueId")
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(-1);
    let max_msg_nums = ext
        .get("maxMsgNums")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(32);
    let invisible_time_ms = ext
        .get("invisibleTime")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(60_000);
    let poll_time_ms = ext
        .get("pollTime")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
        .min(300_000);
    let filter = SubscriptionFilter::from_type_and_expr(
        ext.get("expType").map(String::as_str),
        ext.get("exp").map(String::as_str),
    );
    let order = ext
        .get("order")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));

    let req = PopMessageRequest {
        consumer_group,
        topic,
        queue_id,
        max_msg_nums,
        invisible_time_ms,
        poll_time_ms,
        filter,
        order,
    };

    match broker.pop_message(req).await {
        Ok(res) if res.items.is_empty() => {
            RemotingCommand::create_response(cmd, response_code::PULL_NOT_FOUND, None)
                .with_ext("popTime", res.pop_time_ms.to_string())
                .with_ext("invisibleTime", res.invisible_time_ms.to_string())
                .with_ext("reviveQid", "0")
                .with_ext("restNum", res.rest_num.to_string())
        }
        Ok(res) => {
            let mut body = BytesMut::new();
            let mut overflow_start = None;
            for (idx, item) in res.items.iter().enumerate() {
                if let Ok(encoded) = item.message.encode() {
                    if !body.is_empty()
                        && body.len().saturating_add(encoded.len())
                            > MAX_REMOTING_RESPONSE_BODY_BYTES
                    {
                        overflow_start = Some(idx);
                        break;
                    }
                    body.extend_from_slice(&encoded);
                }
            }
            if let Some(start) = overflow_start {
                let grp = ext.get("consumerGroup").map(String::as_str).unwrap_or("");
                let top = ext.get("topic").map(String::as_str).unwrap_or("");
                for dropped in &res.items[start..] {
                    let _ = broker.change_invisible_duration(grp, top, &dropped.receipt_handle, 50);
                }
            }
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                .with_ext("popTime", res.pop_time_ms.to_string())
                .with_ext("invisibleTime", res.invisible_time_ms.to_string())
                .with_ext("reviveQid", "0")
                .with_ext("restNum", res.rest_num.to_string())
                .with_body(body.freeze())
        }
        Err(e) => error_response(cmd, e),
    }
}

async fn handle_ack_message(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let group = ext.get("consumerGroup").map(String::as_str).unwrap_or("");
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let receipt_handle = ext.get("extraInfo").map(String::as_str).unwrap_or("");
    match broker.ack_message_async(group, topic, receipt_handle).await {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_change_invisible_time(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let group = ext.get("consumerGroup").map(String::as_str).unwrap_or("");
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let receipt_handle = ext.get("extraInfo").map(String::as_str).unwrap_or("");
    let invisible_ms = ext
        .get("invisibleTime")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(60_000);

    match broker.change_invisible_duration(group, topic, receipt_handle, invisible_ms) {
        Ok(new_handle) => {
            let pop_time = new_handle
                .split_whitespace()
                .next()
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| rustmq_common::now_millis().to_string());
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
                .with_ext("extraInfo", new_handle)
                .with_ext("popTime", pop_time)
                .with_ext("reviveQid", "0")
                .with_ext("invisibleTime", invisible_ms.to_string())
        }
        Err(e) => error_response(cmd, e),
    }
}

fn handle_update_topic(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").cloned().unwrap_or_default();
    let read_q = ext
        .get("readQueueNums")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(4);
    let write_q = ext
        .get("writeQueueNums")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(4);
    let perm = ext
        .get("perm")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(PERM_READ | PERM_WRITE);
    let topic_filter_type = ext
        .get("topicFilterType")
        .cloned()
        .unwrap_or_else(|| "SINGLE_TAG".to_string());
    let topic_sys_flag = ext
        .get("topicSysFlag")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0);
    let order = ext
        .get("order")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));

    let mut attributes = broker
        .get_topic(&topic)
        .map(|existing| existing.attributes)
        .unwrap_or_default();
    if let Some(raw_attrs) = ext.get("attributes") {
        for pair in raw_attrs.split(',') {
            let trimmed = pair.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(del_key) = trimmed.strip_prefix('-') {
                let del_key = del_key.trim();
                if !del_key.is_empty() {
                    attributes.remove(del_key);
                }
            } else {
                let kv = trimmed.strip_prefix('+').unwrap_or(trimmed);
                if let Some((k, v)) = kv.split_once('=') {
                    let k = k.trim();
                    if !k.is_empty() {
                        attributes.insert(k.to_string(), v.trim().to_string());
                    }
                }
            }
        }
    }

    let cfg = TopicConfig {
        topic_name: topic,
        read_queue_nums: read_q,
        write_queue_nums: write_q,
        perm,
        topic_filter_type,
        topic_sys_flag,
        order,
        attributes,
    };
    match broker.upsert_topic(cfg) {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DataVersion {
    timestamp: u64,
    counter: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WireTopicConfig {
    topic_name: String,
    read_queue_nums: u32,
    write_queue_nums: u32,
    perm: u32,
    topic_filter_type: String,
    topic_sys_flag: u32,
    order: bool,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    attributes: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TopicConfigSerializeWrapper {
    topic_config_table: BTreeMap<String, WireTopicConfig>,
    data_version: DataVersion,
}

fn handle_get_all_topic_config(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let mut table = BTreeMap::new();
    for t in broker.all_topics() {
        table.insert(
            t.topic_name.clone(),
            WireTopicConfig {
                topic_name: t.topic_name,
                read_queue_nums: t.read_queue_nums,
                write_queue_nums: t.write_queue_nums,
                perm: t.perm,
                topic_filter_type: t.topic_filter_type,
                topic_sys_flag: t.topic_sys_flag,
                order: t.order,
                attributes: t.attributes,
            },
        );
    }
    let wrapper = TopicConfigSerializeWrapper {
        topic_config_table: table,
        data_version: DataVersion {
            timestamp: rustmq_common::now_millis(),
            counter: 1,
        },
    };
    let body = Bytes::from(serde_json::to_vec(&wrapper).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

#[derive(Serialize)]
struct KvTable {
    table: BTreeMap<String, String>,
}

fn handle_get_broker_runtime_info(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let stats = broker.runtime_stats();
    let mut table = BTreeMap::new();
    table.insert("brokerVersion".into(), "401".into());
    table.insert("brokerVersionDesc".into(), "V5_3_0_RUSTMQ".into());
    table.insert("brokerName".into(), stats.broker_name);
    table.insert("clusterName".into(), stats.cluster_name);
    table.insert("msgPutTotalTodayNow".into(), stats.msg_put_total.to_string());
    table.insert("msgGetTotalTodayNow".into(), stats.msg_get_total.to_string());
    table.insert(
        "commitLogMinOffset".into(),
        stats.commit_log_min_offset.to_string(),
    );
    table.insert(
        "commitLogMaxOffset".into(),
        stats.commit_log_max_offset.to_string(),
    );
    table.insert("topicCount".into(), stats.topic_count.to_string());
    table.insert("subscriptionGroupCount".into(), stats.group_count.to_string());
    table.insert(
        "bootTimestamp".into(),
        stats.boot_timestamp_ms.to_string(),
    );

    let body = Bytes::from(serde_json::to_vec(&KvTable { table }).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct WireSubGroupConfig {
    group_name: String,
    #[serde(default = "default_true")]
    consume_enable: bool,
    #[serde(default = "default_true")]
    consume_from_min_enable: bool,
    #[serde(default = "default_true")]
    consume_broadcast_enable: bool,
    #[serde(default)]
    consume_message_orderly: bool,
    #[serde(default = "default_retry_q")]
    retry_queue_nums: u32,
    #[serde(default = "default_retry_max")]
    retry_max_times: i32,
    #[serde(default)]
    broker_id: u64,
    #[serde(default = "default_slow_broker")]
    which_broker_when_consume_slowly: u64,
    #[serde(default = "default_true")]
    notify_consumer_ids_changed_enable: bool,
}

fn default_true() -> bool {
    true
}
fn default_retry_q() -> u32 {
    1
}
fn default_retry_max() -> i32 {
    16
}
fn default_slow_broker() -> u64 {
    1
}

fn handle_update_sub_group(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let parsed: WireSubGroupConfig = match serde_json::from_slice(&cmd.body) {
        Ok(v) => v,
        Err(e) => {
            return RemotingCommand::create_response(
                cmd,
                response_code::MESSAGE_ILLEGAL,
                Some(format!("invalid SubscriptionGroupConfig JSON: {e}")),
            );
        }
    };
    let cfg = SubscriptionGroupConfig {
        group_name: parsed.group_name,
        consume_enable: parsed.consume_enable,
        consume_from_min_enable: parsed.consume_from_min_enable,
        consume_broadcast_enable: parsed.consume_broadcast_enable,
        consume_message_orderly: parsed.consume_message_orderly,
        retry_queue_nums: parsed.retry_queue_nums.max(1),
        retry_max_times: parsed.retry_max_times,
        broker_id: parsed.broker_id,
        which_broker_when_consume_slowly: parsed.which_broker_when_consume_slowly,
        notify_consumer_ids_changed_enable: parsed.notify_consumer_ids_changed_enable,
    };
    match broker.upsert_subscription_group(cfg) {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SubGroupWrapper {
    subscription_group_table: BTreeMap<String, WireSubGroupConfig>,
    data_version: DataVersion,
}

fn handle_get_all_sub_group_config(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let mut table = BTreeMap::new();
    for g in broker.all_subscription_groups() {
        table.insert(
            g.group_name.clone(),
            WireSubGroupConfig {
                group_name: g.group_name,
                consume_enable: g.consume_enable,
                consume_from_min_enable: g.consume_from_min_enable,
                consume_broadcast_enable: g.consume_broadcast_enable,
                consume_message_orderly: g.consume_message_orderly,
                retry_queue_nums: g.retry_queue_nums,
                retry_max_times: g.retry_max_times,
                broker_id: g.broker_id,
                which_broker_when_consume_slowly: g.which_broker_when_consume_slowly,
                notify_consumer_ids_changed_enable: g.notify_consumer_ids_changed_enable,
            },
        );
    }
    let wrapper = SubGroupWrapper {
        subscription_group_table: table,
        data_version: DataVersion {
            timestamp: rustmq_common::now_millis(),
            counter: 1,
        },
    };
    let body = Bytes::from(serde_json::to_vec(&wrapper).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_get_topic_stats(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
    match broker.topic_stats(topic) {
        Ok(table) => {
            let mut json_map = serde_json::Map::new();
            for (mq, info) in table {
                let k = serde_json::to_string(&mq).unwrap_or_default();
                let v = serde_json::to_value(&info).unwrap_or(serde_json::Value::Null);
                json_map.insert(k, v);
            }
            let payload = serde_json::json!({ "offsetTable": json_map });
            let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
        }
        Err(e) => error_response(cmd, e),
    }
}

fn handle_get_consumer_conn_list(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let group = cmd
        .ext_fields
        .get("consumerGroup")
        .map(String::as_str)
        .unwrap_or("");
    match broker.consumer_connection(group) {
        Some(state) => {
            let connections: Vec<_> = state.clients.values().collect();
            let payload = serde_json::json!({
                "connectionSet": connections,
                "subscriptionTable": state.subscriptions,
                "consumeType": state.consume_type,
                "messageModel": state.message_model,
                "consumeFromWhere": state.consume_from_where,
            });
            let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
        }
        None => RemotingCommand::create_response(
            cmd,
            response_code::SUBSCRIPTION_GROUP_NOT_EXIST,
            Some(format!("consumer group '{group}' is not online")),
        ),
    }
}

fn handle_get_producer_conn_list(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let group = cmd
        .ext_fields
        .get("producerGroup")
        .map(String::as_str)
        .unwrap_or("");
    let connections = broker.producer_connections(group);
    let payload = serde_json::json!({ "connectionSet": connections });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_delete_sub_group(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let group = cmd
        .ext_fields
        .get("groupName")
        .map(String::as_str)
        .unwrap_or("");
    match broker.delete_subscription_group(group) {
        Ok(_) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_get_consume_stats(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let group = cmd
        .ext_fields
        .get("consumerGroup")
        .map(String::as_str)
        .unwrap_or("");
    let topic = cmd
        .ext_fields
        .get("topic")
        .map(String::as_str)
        .filter(|t| !t.is_empty());
    let caller_cred = if broker.acl_enabled() && topic.is_none() {
        match broker.authenticate_acl_cred(&cmd.ext_fields, &cmd.body) {
            Ok(c) => Some(c),
            Err(err) => return error_response(cmd, err),
        }
    } else {
        None
    };
    let stats = broker.consume_stats(group, topic);
    let mut json_map = serde_json::Map::new();
    for (mq, wrapper) in stats.offset_table {
        if let Some(ref cred) = caller_cred
            && cred
                .check_permissions(Some(&mq.topic), None, false, true)
                .is_err()
        {
            continue;
        }
        let k = serde_json::to_string(&mq).unwrap_or_default();
        let v = serde_json::to_value(&wrapper).unwrap_or(serde_json::Value::Null);
        json_map.insert(k, v);
    }
    let payload = serde_json::json!({
        "offsetTable": json_map,
        "consumeTps": stats.consume_tps,
    });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_delete_topic(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
    match broker.delete_topic(topic) {
        Ok(_) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_reset_consumer_offset(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let group = ext.get("group").map(String::as_str).unwrap_or("");
    let timestamp = ext
        .get("timestamp")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(-1);

    match broker.reset_consumer_offset(group, topic, timestamp) {
        Ok(table) => {
            let mut json_map = serde_json::Map::new();
            for (mq, off) in table {
                let k = serde_json::to_string(&mq).unwrap_or_default();
                json_map.insert(k, serde_json::Value::from(off));
            }
            let payload = serde_json::json!({ "offsetTable": json_map });
            let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
        }
        Err(e) => error_response(cmd, e),
    }
}

fn handle_update_broker_config(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let mut updates = BTreeMap::new();
    if !cmd.body.is_empty() {
        let Ok(text) = std::str::from_utf8(&cmd.body) else {
            return RemotingCommand::create_response(
                cmd,
                response_code::MESSAGE_ILLEGAL,
                Some("broker config body must be valid UTF-8".into()),
            );
        };
        let trimmed = text.trim();
        if trimmed.starts_with('{') {
            match serde_json::from_str::<BTreeMap<String, serde_json::Value>>(trimmed) {
                Ok(map) => {
                    for (k, v) in map {
                        let s = match v {
                            serde_json::Value::String(s) => s,
                            other => other.to_string(),
                        };
                        updates.insert(k, s);
                    }
                }
                Err(e) => {
                    return RemotingCommand::create_response(
                        cmd,
                        response_code::MESSAGE_ILLEGAL,
                        Some(format!("invalid JSON broker config: {e}")),
                    );
                }
            }
        } else {
            for line in trimmed.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
                    continue;
                }
                if let Some((k, v)) = line.split_once('=').or_else(|| line.split_once(':')) {
                    let key = k.trim();
                    if !key.is_empty() {
                        updates.insert(key.to_string(), v.trim().to_string());
                    }
                }
            }
        }
    }
    broker.update_broker_config(updates);
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

fn handle_get_broker_config(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let props = broker.get_broker_config_properties();
    let mut out = String::new();
    for (k, v) in props {
        out.push_str(&k);
        out.push('=');
        out.push_str(&v);
        out.push('\n');
    }
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
        .with_ext("version", "1")
        .with_body(Bytes::from(out))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckClientRequestBody {
    #[serde(default)]
    subscription_data: Option<SubscriptionData>,
}

fn handle_check_client_config(cmd: &RemotingCommand) -> RemotingCommand {
    if !cmd.body.is_empty() {
        match serde_json::from_slice::<CheckClientRequestBody>(&cmd.body) {
            Ok(req) => {
                if let Some(sub) = req.subscription_data
                    && sub.expression_type.eq_ignore_ascii_case("SQL92")
                    && let Err(e) = rustmq_core_rocket::Sql92Expr::parse(&sub.sub_string)
                {
                    return RemotingCommand::create_response(
                        cmd,
                        response_code::SYSTEM_ERROR,
                        Some(format!("invalid SQL92 filter expression: {e}")),
                    );
                }
            }
            Err(e) => {
                return RemotingCommand::create_response(
                    cmd,
                    response_code::MESSAGE_ILLEGAL,
                    Some(format!("invalid CheckClientRequestBody JSON: {e}")),
                );
            }
        }
    }
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

fn handle_get_all_consumer_offset(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let offset_table = broker.all_consumer_offsets();
    let payload = serde_json::json!({ "offsetTable": offset_table });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_get_all_delay_offset(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let offset_table = broker.all_delay_offsets();
    let payload = serde_json::json!({ "offsetTable": offset_table });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn parse_acl_perm_map(raw: &str) -> BTreeMap<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return BTreeMap::new();
    }
    if trimmed.starts_with('{')
        && let Ok(map) = serde_json::from_str::<BTreeMap<String, String>>(trimmed)
    {
        return map;
    }
    if trimmed.starts_with('[')
        && let Ok(items) = serde_json::from_str::<Vec<String>>(trimmed)
    {
        let mut map = BTreeMap::new();
        for item in items {
            if let Some((k, v)) = item.split_once('=') {
                map.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        return map;
    }
    let mut map = BTreeMap::new();
    for entry in trimmed.split([',', ';']) {
        let entry = entry.trim();
        if let Some((k, v)) = entry.split_once('=')
            && !k.trim().is_empty()
        {
            map.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    map
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireAclAccount {
    access_key: String,
    secret_key: String,
    #[serde(default)]
    admin: bool,
    #[serde(default = "default_acl_perm")]
    default_topic_perm: String,
    #[serde(default = "default_acl_perm")]
    default_group_perm: String,
    #[serde(default)]
    topic_perms: BTreeMap<String, String>,
    #[serde(default)]
    group_perms: BTreeMap<String, String>,
}

fn default_acl_perm() -> String {
    "PUB|SUB".to_string()
}

fn handle_update_access_config(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let cred = if let Some(ak) = ext.get("accessKey").filter(|s| !s.is_empty()) {
        let sk = ext.get("secretKey").cloned().unwrap_or_default();
        let admin = ext
            .get("admin")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let default_topic_perm = ext
            .get("defaultTopicPerm")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(default_acl_perm);
        let default_group_perm = ext
            .get("defaultGroupPerm")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(default_acl_perm);
        let topic_perms = ext
            .get("topicPerms")
            .map(|s| parse_acl_perm_map(s))
            .unwrap_or_default();
        let group_perms = ext
            .get("groupPerms")
            .map(|s| parse_acl_perm_map(s))
            .unwrap_or_default();
        AclCredential {
            access_key: ak.clone(),
            secret_key: sk,
            admin,
            default_topic_perm,
            default_group_perm,
            topic_perms,
            group_perms,
        }
    } else if !cmd.body.is_empty() {
        match serde_json::from_slice::<WireAclAccount>(&cmd.body) {
            Ok(w) => AclCredential {
                access_key: w.access_key,
                secret_key: w.secret_key,
                admin: w.admin,
                default_topic_perm: w.default_topic_perm,
                default_group_perm: w.default_group_perm,
                topic_perms: w.topic_perms,
                group_perms: w.group_perms,
            },
            Err(e) => {
                return RemotingCommand::create_response(
                    cmd,
                    response_code::MESSAGE_ILLEGAL,
                    Some(format!("invalid ACL account payload: {e}")),
                );
            }
        }
    } else {
        return RemotingCommand::create_response(
            cmd,
            response_code::MESSAGE_ILLEGAL,
            Some("missing 'accessKey' in extFields or JSON body".into()),
        );
    };

    match broker.upsert_acl_account(cred) {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_delete_access_config(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let access_key = cmd
        .ext_fields
        .get("accessKey")
        .map(String::as_str)
        .unwrap_or("");
    match broker.delete_acl_account(access_key) {
        Ok(_) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_get_broker_acl_info(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let accounts: Vec<serde_json::Value> = broker
        .all_acl_accounts()
        .into_iter()
        .map(|acc| {
            serde_json::json!({
                "accessKey": acc.access_key,
                "admin": acc.admin,
                "defaultTopicPerm": acc.default_topic_perm,
                "defaultGroupPerm": acc.default_group_perm,
                "topicPerms": acc.topic_perms,
                "groupPerms": acc.group_perms,
            })
        })
        .collect();
    let payload = serde_json::json!({
        "brokerName": broker.broker_name(),
        "clusterName": broker.cluster_name(),
        "aclEnabled": broker.acl_enabled(),
        "accounts": accounts,
    });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
        .with_ext("version", "1")
        .with_ext("brokerName", broker.broker_name())
        .with_ext("brokerAddr", broker.store_host().to_string())
        .with_ext("clusterName", broker.cluster_name())
        .with_body(body)
}

fn handle_query_topic_consume_by_who(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
    let group_list = broker.query_topic_consume_by_who(topic);
    let payload = serde_json::json!({ "groupList": group_list });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_query_consume_time_span(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
    let group = cmd.ext_fields.get("group").map(String::as_str).unwrap_or("");
    let spans: Vec<serde_json::Value> = broker
        .query_consume_time_span(topic, group)
        .into_iter()
        .map(|s| {
            serde_json::json!({
                "messageQueue": s.message_queue,
                "minTimeStamp": s.min_timestamp,
                "maxTimeStamp": s.max_timestamp,
                "consumeTimeStamp": s.consume_timestamp,
                "delayTime": s.delay_time,
            })
        })
        .collect();
    let payload = serde_json::json!({ "consumeTimeSpanSet": spans });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_get_system_topic_list(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let body = Bytes::from(
        serde_json::to_vec(&TopicList {
            topic_list: broker.system_topics(),
        })
        .unwrap_or_default(),
    );
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_get_consumer_running_info(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let group = cmd
        .ext_fields
        .get("consumerGroup")
        .map(String::as_str)
        .unwrap_or("");
    let client_id = cmd
        .ext_fields
        .get("clientId")
        .map(String::as_str)
        .unwrap_or("");
    let Some(state) = broker.consumer_connection(group) else {
        return RemotingCommand::create_response(
            cmd,
            response_code::SUBSCRIPTION_GROUP_NOT_EXIST,
            Some(format!("consumer group '{group}' is not online")),
        );
    };
    let stats = broker.consume_stats(group, None);
    let mut mq_table = serde_json::Map::new();
    for (mq, wrapper) in stats.offset_table {
        let k = serde_json::to_string(&mq).unwrap_or_default();
        mq_table.insert(
            k,
            serde_json::json!({
                "cachedMsgMinOffset": 0,
                "cachedMsgMaxOffset": wrapper.broker_offset,
                "cachedMsgCount": (wrapper.broker_offset - wrapper.consumer_offset).max(0),
                "commitOffset": wrapper.consumer_offset,
                "pullOffset": wrapper.consumer_offset,
                "lastPullTimestamp": wrapper.last_timestamp,
            }),
        );
    }
    let subscriptions: Vec<_> = state.subscriptions.values().collect();
    let payload = serde_json::json!({
        "properties": {
            "consumerGroup": group,
            "clientId": client_id,
            "consumeType": state.consume_type,
            "messageModel": state.message_model,
            "consumeFromWhere": state.consume_from_where,
        },
        "subscriptionSet": subscriptions,
        "mqTable": mq_table,
        "statusTable": {},
    });
    let body = Bytes::from(serde_json::to_vec(&payload).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_consume_message_directly(cmd: &RemotingCommand) -> RemotingCommand {
    RemotingCommand::create_response(
        cmd,
        response_code::REQUEST_CODE_NOT_SUPPORTED,
        Some("CONSUME_MESSAGE_DIRECTLY is not supported".into()),
    )
}

fn handle_clone_group_offset(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ext = &cmd.ext_fields;
    let src_group = ext.get("srcGroup").map(String::as_str).unwrap_or("");
    let dest_group = ext.get("destGroup").map(String::as_str).unwrap_or("");
    let topic = ext.get("topic").map(String::as_str).unwrap_or("");
    let is_offline = ext
        .get("offline")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    match broker.clone_group_offset(src_group, dest_group, topic, is_offline) {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => error_response(cmd, e),
    }
}

fn handle_get_topic_list_from_broker(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> RemotingCommand {
    let topic_list = TopicList {
        topic_list: broker
            .all_topics()
            .into_iter()
            .map(|t| t.topic_name)
            .collect(),
    };
    let body = Bytes::from(serde_json::to_vec(&topic_list).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn error_response(cmd: &RemotingCommand, err: BrokerError) -> RemotingCommand {
    let code = match &err {
        BrokerError::SystemBusy(_) => response_code::SYSTEM_BUSY,
        BrokerError::TopicNotExist(_) => response_code::TOPIC_NOT_EXIST,
        BrokerError::NoPermission(_) | BrokerError::AuthFailed(_) => response_code::NO_PERMISSION,
        BrokerError::QueryNotFound(_) => response_code::QUERY_NOT_FOUND,
        BrokerError::InvalidArgument(_)
        | BrokerError::MessageTooLarge(_)
        | BrokerError::InvalidReceiptHandle(_) => response_code::MESSAGE_ILLEGAL,
        BrokerError::Internal(_) => response_code::SYSTEM_ERROR,
    };
    RemotingCommand::create_response(cmd, code, Some(err.to_string()))
}
