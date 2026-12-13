//! Embedded Apache RocketMQ NameServer (default port `9876`).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use rustmq_common::Result;
use rustmq_core_rocket::constants::{RETRY_GROUP_TOPIC_PREFIX, is_lmq};
use rustmq_core_rocket::{ClusterBrokerEndpoint, RocketMqBroker, TopicConfig};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

use crate::remoting::{
    RemotingCommand, read_command, request_code, response_code, write_command,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueData {
    pub broker_name: String,
    pub read_queue_nums: u32,
    pub write_queue_nums: u32,
    pub perm: u32,
    pub topic_sys_flag: u32,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerData {
    pub cluster: String,
    pub broker_name: String,
    /// Numeric brokerId -> address map (e.g. `{"0": "127.0.0.1:10911"}`), matching FastJSON layout.
    pub broker_addrs: BTreeMap<u64, String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicRouteData {
    pub queue_datas: Vec<QueueData>,
    pub broker_datas: Vec<BrokerData>,
    pub filter_server_table: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterInfo {
    pub broker_addr_table: BTreeMap<String, BrokerData>,
    pub cluster_addr_table: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicList {
    pub topic_list: Vec<String>,
}

/// Runs the Embedded RocketMQ NameServer on `listener` until `shutdown` signals `true`.
pub async fn start_namesrv(
    listener: TcpListener,
    broker: Arc<RocketMqBroker>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    start_namesrv_inner(listener, None, broker, shutdown).await
}

/// Runs the Embedded RocketMQ NameServer over TLS (`tokio_rustls::TlsAcceptor`) until `shutdown` signals `true`.
pub async fn start_namesrv_tls(
    listener: TcpListener,
    tls: TlsAcceptor,
    broker: Arc<RocketMqBroker>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    rustmq_common::tls::ensure_crypto_provider();
    start_namesrv_inner(listener, Some(tls), broker, shutdown).await
}

const MAX_NAMESRV_CONNECTIONS: usize = 4096;
const MAX_NAMESRV_TLS_HANDSHAKES: usize = 256;
const NAMESRV_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

async fn start_namesrv_inner(
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    broker: Arc<RocketMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    info!(
        addr = %local_addr,
        tls = tls.is_some(),
        "RocketMQ Embedded NameServer listening"
    );
    let mut conns = tokio::task::JoinSet::new();
    let conn_sem = Arc::new(Semaphore::new(MAX_NAMESRV_CONNECTIONS));
    let tls_hs_sem = Arc::new(Semaphore::new(MAX_NAMESRV_TLS_HANDSHAKES));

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
                            warn!(peer = %peer, "NameServer max concurrent connections reached; dropping connection");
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
                                    let hs_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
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
                                            handle_namesrv_connection(tls_stream, broker_ref, conn_shutdown).await
                                        }
                                        Some(Ok(Err(e))) => {
                                            debug!(peer = %peer, error = %e, "NameServer TLS handshake failed");
                                            return;
                                        }
                                        Some(Err(_)) => {
                                            debug!(peer = %peer, "NameServer TLS handshake timed out");
                                            return;
                                        }
                                        None => return,
                                    }
                                }
                                None => handle_namesrv_connection(stream, broker_ref, conn_shutdown).await,
                            };
                            if let Err(e) = res {
                                debug!(peer = %peer, error = %e, "NameServer connection closed");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "NameServer accept error");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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
    if tokio::time::timeout(std::time::Duration::from_millis(500), drain)
        .await
        .is_err()
    {
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }

    info!(addr = %local_addr, "RocketMQ Embedded NameServer stopped");
    Ok(())
}

async fn handle_namesrv_connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    mut stream: S,
    broker: Arc<RocketMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    loop {
        let cmd_opt = tokio::select! {
            res = read_command(&mut stream) => res?,
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
        };
        let Some(cmd) = cmd_opt else {
            return Ok(());
        };
        let resp = dispatch_namesrv_command(&broker, &cmd);
        if !cmd.is_oneway() {
            tokio::time::timeout(NAMESRV_WRITE_TIMEOUT, write_command(&mut stream, &resp))
                .await
                .map_err(|_| {
                    rustmq_common::RustMqError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "NameServer response write timed out",
                    ))
                })??;
        }
    }
}

fn authorize_namesrv_command(
    broker: &RocketMqBroker,
    cmd: &RemotingCommand,
) -> Option<RemotingCommand> {
    if !broker.acl_enabled() {
        return None;
    }
    let res = match cmd.code {
        request_code::PUT_KV_CONFIG
        | request_code::DELETE_KV_CONFIG
        | request_code::GET_KV_CONFIG
        | request_code::GET_ALL_TOPIC_LIST_FROM_NAMESERVER
        | request_code::GET_TOPICS_BY_CLUSTER
        | request_code::REGISTER_BROKER
        | request_code::UNREGISTER_BROKER
        | request_code::WIPE_WRITE_PERM_OF_BROKER
        | request_code::DELETE_TOPIC_IN_NAMESRV => {
            broker.authorize_acl_admin(&cmd.ext_fields, &cmd.body)
        }
        request_code::GET_ROUTEINFO_BY_TOPIC => {
            let topic = cmd.ext_fields.get("topic").map(String::as_str).unwrap_or("");
            broker.authorize_acl_route(&cmd.ext_fields, &cmd.body, topic)
        }
        _ => broker.verify_acl(&cmd.ext_fields, &cmd.body),
    };
    res.err().map(|err| {
        RemotingCommand::create_response(
            cmd,
            response_code::NO_PERMISSION,
            Some(err.to_string()),
        )
    })
}

fn dispatch_namesrv_command(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    if let Some(resp) = authorize_namesrv_command(broker, cmd) {
        return resp;
    }
    match cmd.code {
        request_code::PUT_KV_CONFIG => handle_put_kv(broker, cmd),
        request_code::GET_KV_CONFIG => handle_get_kv(broker, cmd),
        request_code::DELETE_KV_CONFIG => handle_delete_kv(broker, cmd),
        request_code::REGISTER_BROKER => handle_register_broker(broker, cmd),
        request_code::UNREGISTER_BROKER => handle_unregister_broker(broker, cmd),
        request_code::GET_ROUTEINFO_BY_TOPIC => handle_get_route_info(broker, cmd),
        request_code::GET_BROKER_CLUSTER_INFO => handle_get_cluster_info(broker, cmd),
        request_code::WIPE_WRITE_PERM_OF_BROKER => handle_wipe_write_perm(broker, cmd),
        request_code::GET_ALL_TOPIC_LIST_FROM_NAMESERVER => handle_get_all_topics(broker, cmd),
        request_code::GET_TOPICS_BY_CLUSTER => handle_get_topics_by_cluster(broker, cmd),
        request_code::DELETE_TOPIC_IN_NAMESRV => handle_delete_topic(broker, cmd),
        request_code::GET_SYSTEM_TOPIC_LIST_FROM_NS => handle_get_system_topics(broker, cmd),
        other => RemotingCommand::create_response(
            cmd,
            response_code::REQUEST_CODE_NOT_SUPPORTED,
            Some(format!("NameServer request code {other} not supported")),
        ),
    }
}

fn handle_put_kv(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ns = cmd.ext_fields.get("namespace").map(String::as_str).unwrap_or("");
    let key = cmd.ext_fields.get("key").map(String::as_str).unwrap_or("");
    let val = cmd.ext_fields.get("value").map(String::as_str).unwrap_or("");
    match broker.put_kv_config(ns, key, val) {
        Ok(()) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => RemotingCommand::create_response(
            cmd,
            response_code::SYSTEM_ERROR,
            Some(e.to_string()),
        ),
    }
}

fn handle_get_kv(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ns = cmd.ext_fields.get("namespace").map(String::as_str).unwrap_or("");
    let key = cmd.ext_fields.get("key").map(String::as_str).unwrap_or("");
    match broker.get_kv_config(ns, key) {
        Some(val) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
            .with_ext("namespace", ns)
            .with_ext("key", key)
            .with_ext("value", val),
        None => RemotingCommand::create_response(
            cmd,
            response_code::QUERY_NOT_FOUND,
            Some(format!("KV config {ns}/{key} not found")),
        ),
    }
}

fn handle_delete_kv(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let ns = cmd.ext_fields.get("namespace").map(String::as_str).unwrap_or("");
    let key = cmd.ext_fields.get("key").map(String::as_str).unwrap_or("");
    match broker.delete_kv_config(ns, key) {
        Ok(_) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => RemotingCommand::create_response(
            cmd,
            response_code::SYSTEM_ERROR,
            Some(e.to_string()),
        ),
    }
}

fn handle_register_broker(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let broker_name = cmd
        .ext_fields
        .get("brokerName")
        .cloned()
        .unwrap_or_else(|| broker.broker_name().to_string());
    let broker_addr = cmd
        .ext_fields
        .get("brokerAddr")
        .cloned()
        .unwrap_or_default();
    let broker_id = cmd
        .ext_fields
        .get("brokerId")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let grpc_addr = cmd
        .ext_fields
        .get("grpcAddr")
        .cloned()
        .unwrap_or_default();
    if !broker_addr.is_empty() {
        broker.register_external_broker(ClusterBrokerEndpoint {
            broker_name,
            broker_id,
            broker_addr,
            grpc_addr,
        });
    }
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

fn handle_unregister_broker(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let broker_name = cmd
        .ext_fields
        .get("brokerName")
        .map(String::as_str)
        .unwrap_or("");
    let broker_id = cmd
        .ext_fields
        .get("brokerId")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if !broker_name.is_empty() {
        broker.unregister_external_broker(broker_name, broker_id);
    }
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
}

fn handle_get_route_info(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let Some(topic) = cmd.ext_fields.get("topic") else {
        return RemotingCommand::create_response(
            cmd,
            response_code::TOPIC_NOT_EXIST,
            Some("missing 'topic' extField".into()),
        );
    };

    if topic == rustmq_core_rocket::constants::AUTO_CREATE_TOPIC_KEY_TOPIC
        && !broker.auto_create_topic_enabled()
    {
        return RemotingCommand::create_response(
            cmd,
            response_code::TOPIC_NOT_EXIST,
            Some(format!(
                "No topic route info in name server for the topic: {topic}"
            )),
        );
    }

    let topic_cfg = match broker.get_topic(topic) {
        Some(cfg) => cfg,
        None => {
            if is_lmq(topic) && broker.enable_lmq() {
                TopicConfig::new(topic, 1, 1)
            } else if let Some(group) = topic.strip_prefix(RETRY_GROUP_TOPIC_PREFIX)
                && broker.ensure_subscription_group(group).is_ok()
                && let Some(cfg) = broker.get_topic(topic)
            {
                cfg
            } else {
                return RemotingCommand::create_response(
                    cmd,
                    response_code::TOPIC_NOT_EXIST,
                    Some(format!("No topic route info in name server for the topic: {topic}")),
                );
            }
        }
    };

    let broker_datas = build_broker_datas(broker);
    let queue_datas: Vec<QueueData> = broker_datas
        .iter()
        .map(|bd| QueueData {
            broker_name: bd.broker_name.clone(),
            read_queue_nums: topic_cfg.read_queue_nums,
            write_queue_nums: topic_cfg.write_queue_nums,
            perm: topic_cfg.perm,
            topic_sys_flag: topic_cfg.topic_sys_flag,
        })
        .collect();

    let route = TopicRouteData {
        queue_datas,
        broker_datas,
        filter_server_table: BTreeMap::new(),
    };
    match serde_json::to_vec(&route) {
        Ok(body) => {
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
        }
        Err(e) => RemotingCommand::create_response(
            cmd,
            response_code::SYSTEM_ERROR,
            Some(e.to_string()),
        ),
    }
}

fn handle_get_cluster_info(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let broker_datas = build_broker_datas(broker);
    let mut broker_addr_table = BTreeMap::new();
    let mut cluster_members = Vec::new();
    for bd in broker_datas {
        cluster_members.push(bd.broker_name.clone());
        broker_addr_table.insert(bd.broker_name.clone(), bd);
    }
    let mut cluster_addr_table = BTreeMap::new();
    cluster_addr_table.insert(broker.cluster_name().to_string(), cluster_members);

    let info = ClusterInfo {
        broker_addr_table,
        cluster_addr_table,
    };
    match serde_json::to_vec(&info) {
        Ok(body) => {
            RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
        }
        Err(e) => RemotingCommand::create_response(
            cmd,
            response_code::SYSTEM_ERROR,
            Some(e.to_string()),
        ),
    }
}

fn handle_wipe_write_perm(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    if let Some(target_broker) = cmd.ext_fields.get("brokerName").filter(|s| !s.is_empty())
        && target_broker != broker.broker_name()
    {
        return RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
            .with_ext("wipeTopicCount", "0");
    }
    match broker.wipe_write_perm() {
        Ok(count) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None)
            .with_ext("wipeTopicCount", count.to_string()),
        Err(e) => RemotingCommand::create_response(
            cmd,
            response_code::SYSTEM_ERROR,
            Some(e.to_string()),
        ),
    }
}

fn handle_get_all_topics(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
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

fn handle_get_topics_by_cluster(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let requested_cluster = cmd.ext_fields.get("cluster").map(String::as_str);
    let list = if requested_cluster.is_none()
        || requested_cluster == Some(broker.cluster_name())
    {
        broker
            .all_topics()
            .into_iter()
            .map(|t| t.topic_name)
            .collect()
    } else {
        Vec::new()
    };
    let body = Bytes::from(serde_json::to_vec(&TopicList { topic_list: list }).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_get_system_topics(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let topic_list = TopicList {
        topic_list: broker.system_topics(),
    };
    let body = Bytes::from(serde_json::to_vec(&topic_list).unwrap_or_default());
    RemotingCommand::create_response(cmd, response_code::SUCCESS, None).with_body(body)
}

fn handle_delete_topic(broker: &RocketMqBroker, cmd: &RemotingCommand) -> RemotingCommand {
    let Some(topic) = cmd.ext_fields.get("topic") else {
        return RemotingCommand::create_response(
            cmd,
            response_code::TOPIC_NOT_EXIST,
            Some("missing 'topic' extField".into()),
        );
    };
    match broker.delete_topic(topic) {
        Ok(_) => RemotingCommand::create_response(cmd, response_code::SUCCESS, None),
        Err(e) => RemotingCommand::create_response(
            cmd,
            response_code::NO_PERMISSION,
            Some(e.to_string()),
        ),
    }
}

fn build_broker_datas(broker: &RocketMqBroker) -> Vec<BrokerData> {
    let cluster = broker.cluster_name().to_string();
    let endpoints = broker.cluster_brokers();
    let mut grouped: BTreeMap<String, BTreeMap<u64, String>> = BTreeMap::new();
    for ep in endpoints {
        grouped
            .entry(ep.broker_name)
            .or_default()
            .insert(ep.broker_id, ep.broker_addr);
    }
    grouped
        .into_iter()
        .map(|(broker_name, broker_addrs)| BrokerData {
            cluster: cluster.clone(),
            broker_name,
            broker_addrs,
        })
        .collect()
}
