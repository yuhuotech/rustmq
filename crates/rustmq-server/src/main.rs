use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};
use rustmq_common::{ByteSize, Result, RustMqError};
use rustmq_config::{FlushPolicy, RustMqConfig};
use rustmq_server::RustMqServer;
use rustmq_server::bench::{BenchOptions, run_storage_benchmark};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "rustmq",
    version,
    about = "Single-binary RabbitMQ & RocketMQ compatible message broker in Rust"
)]
struct Cli {
    /// Path to rustmq TOML configuration file (starts broker when no subcommand is given)
    #[arg(short, long, env = "RUSTMQ_CONFIG")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Validate configuration file and environment overrides without starting the server
    CheckConfig {
        #[arg(short, long, env = "RUSTMQ_CONFIG")]
        config: PathBuf,
    },
    /// Run a real disk SegmentLog throughput and Group Commit benchmark
    BenchStorage {
        /// Optional benchmark directory; uses an auto-cleaned temporary directory if omitted
        #[arg(long)]
        dir: Option<PathBuf>,
        #[arg(long, default_value_t = 20_000)]
        records: usize,
        #[arg(long, default_value_t = 512)]
        payload_bytes: usize,
        #[arg(long, default_value_t = 32)]
        concurrency: usize,
        #[arg(long, value_enum, default_value_t = CliFlushPolicy::GroupCommit)]
        flush_policy: CliFlushPolicy,
    },
    /// Built-in cluster & node inspection and membership management utilities
    Admin {
        #[command(subcommand)]
        action: AdminCommand,
    },
}

#[derive(Subcommand, Debug)]
enum AdminCommand {
    /// Query live cluster Raft status from a running RustMQ node's Admin HTTP port
    ClusterStatus {
        #[arg(long, alias = "admin-addr", default_value = "127.0.0.1:9090")]
        endpoint: String,
    },
    /// Query full node overview (storage, cluster, RabbitMQ, RocketMQ, resources)
    NodeInfo {
        #[arg(long, alias = "admin-addr", default_value = "127.0.0.1:9090")]
        endpoint: String,
    },
    /// Dynamically add a peer node to a live Multi-Raft cluster
    AddNode {
        #[arg(long, alias = "admin-addr", default_value = "127.0.0.1:9090")]
        endpoint: String,
        #[arg(long, alias = "node-id")]
        id: u64,
        #[arg(long)]
        addr: String,
    },
    /// Dynamically remove a peer node from a live Multi-Raft cluster
    RemoveNode {
        #[arg(long, alias = "admin-addr", default_value = "127.0.0.1:9090")]
        endpoint: String,
        #[arg(long, alias = "node-id")]
        id: u64,
    },
}

#[derive(ValueEnum, Debug, Clone, Copy)]
enum CliFlushPolicy {
    Sync,
    GroupCommit,
    Async,
}

impl From<CliFlushPolicy> for FlushPolicy {
    fn from(v: CliFlushPolicy) -> Self {
        match v {
            CliFlushPolicy::Sync => FlushPolicy::Sync,
            CliFlushPolicy::GroupCommit => FlushPolicy::GroupCommit,
            CliFlushPolicy::Async => FlushPolicy::Async,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    let result = match cli.command {
        Some(Command::CheckConfig { config }) => cmd_check_config(&config),
        Some(Command::BenchStorage {
            dir,
            records,
            payload_bytes,
            concurrency,
            flush_policy,
        }) => {
            init_logging("warn");
            let temp_guard = if dir.is_none() {
                Some(tempfile::tempdir().map_err(RustMqError::Io))
            } else {
                None
            };
            let target_dir = match (dir, temp_guard.as_ref()) {
                (Some(p), _) => Ok(p),
                (None, Some(Ok(tmp))) => Ok(tmp.path().to_path_buf()),
                (None, Some(Err(e))) => Err(RustMqError::Config(e.to_string())),
                (None, None) => unreachable!(),
            };
            match target_dir {
                Ok(path) => {
                    run_storage_benchmark(
                        &path,
                        BenchOptions {
                            records,
                            payload_bytes,
                            concurrency,
                            flush_policy: flush_policy.into(),
                            segment_size: 64 * ByteSize::MIB,
                        },
                    )
                    .await
                }
                Err(e) => Err(e),
            }
        }
        Some(Command::Admin { action }) => match action {
            AdminCommand::ClusterStatus { endpoint } => {
                cmd_admin_http(&endpoint, "GET", "/api/v1/cluster/status", None).await
            }
            AdminCommand::NodeInfo { endpoint } => {
                cmd_admin_http(&endpoint, "GET", "/api/v1/node/info", None).await
            }
            AdminCommand::AddNode { endpoint, id, addr } => {
                let body = serde_json::json!({ "id": id, "addr": addr }).to_string();
                cmd_admin_http(&endpoint, "POST", "/api/v1/cluster/nodes", Some(&body)).await
            }
            AdminCommand::RemoveNode { endpoint, id } => {
                let path = format!("/api/v1/cluster/nodes/{id}");
                cmd_admin_http(&endpoint, "DELETE", &path, None).await
            }
        },
        None => match cli.config {
            Some(config_path) => run_server(&config_path).await,
            None => Err(RustMqError::Config(
                "missing --config <path>; run `rustmq --help` for usage".into(),
            )),
        },
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn cmd_check_config(path: &PathBuf) -> Result<()> {
    let cfg = RustMqConfig::from_file(path)?;
    println!("Configuration is valid: {}", path.display());
    println!(
        "  node_id={} mode={:?} tls={} data_dir={}",
        cfg.node.node_id,
        cfg.cluster.mode,
        cfg.tls.enabled,
        cfg.node.data_dir.display()
    );
    println!(
        "  rabbitmq={} (amqp={}, amqp10={}, amqps={:?}, mgmt={}, stream={}/{}, mqtt={}/{}, stomp={}/{})",
        cfg.rabbitmq.enabled,
        cfg.rabbitmq.amqp_listen_addr,
        cfg.rabbitmq.amqp10_enabled,
        cfg.rabbitmq.amqps_listen_addr,
        cfg.rabbitmq.management_listen_addr,
        cfg.rabbitmq.stream_enabled,
        cfg.rabbitmq.stream_listen_addr,
        cfg.rabbitmq.mqtt_enabled,
        cfg.rabbitmq.mqtt_listen_addr,
        cfg.rabbitmq.stomp_enabled,
        cfg.rabbitmq.stomp_listen_addr
    );
    println!(
        "  rocketmq={} (namesrv={}, broker={}, vip={}, grpc={}, acl={}, lmq={})",
        cfg.rocketmq.enabled,
        cfg.rocketmq.namesrv_listen_addr,
        cfg.rocketmq.broker_listen_addr,
        cfg.rocketmq.vip_listen_addr,
        cfg.rocketmq.grpc_proxy_listen_addr,
        cfg.rocketmq.acl_enabled,
        cfg.rocketmq.enable_lmq
    );
    println!(
        "  admin={} (web_ui={}, prometheus={})",
        cfg.observability.admin_listen_addr,
        cfg.observability.embed_web_ui,
        cfg.observability.prometheus_enabled
    );
    Ok(())
}

async fn cmd_admin_http(
    endpoint: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<()> {
    let trimmed = endpoint.trim();
    if trimmed
        .as_bytes()
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"https://"))
    {
        return Err(RustMqError::Config(
            "admin CLI does not support https:// endpoints directly; use http:// or a local TLS tunnel".into(),
        ));
    }
    let host_port = if trimmed
        .as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"http://"))
    {
        &trimmed[7..]
    } else {
        trimmed
    }
    .trim_end_matches('/');
    let mut stream = TcpStream::connect(host_port).await?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n");
    if let Some(b) = body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n\r\n", b.len()));
        req.push_str(b);
    } else {
        req.push_str("\r\n");
    }
    stream.write_all(req.as_bytes()).await?;

    let mut raw = String::new();
    stream.read_to_string(&mut raw).await?;
    let Some((header, resp_body)) = raw.split_once("\r\n\r\n") else {
        return Err(RustMqError::Protocol(format!(
            "malformed HTTP response from {host_port}"
        )));
    };
    if !header.starts_with("HTTP/1.1 200")
        && !header.starts_with("HTTP/1.0 200")
        && !header.starts_with("HTTP/1.1 201")
    {
        let first_line = header.lines().next().unwrap_or("unknown status");
        return Err(RustMqError::Protocol(format!(
            "admin endpoint returned {first_line}: {resp_body}"
        )));
    }

    if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(resp_body)
        && let Ok(pretty) = serde_json::to_string_pretty(&json_val)
    {
        println!("{pretty}");
    } else {
        println!("{resp_body}");
    }
    Ok(())
}

async fn run_server(config_path: &PathBuf) -> Result<()> {
    let cfg = RustMqConfig::from_file(config_path)?;
    init_logging(&cfg.node.log_level);

    let server = RustMqServer::start(cfg, true).await?;
    shutdown_signal().await;
    server.shutdown().await?;
    Ok(())
}

fn init_logging(default_level: &str) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .try_init();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut sig) = signal(SignalKind::terminate()) {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_readme_admin_addr_and_node_id_aliases() {
        let parsed = Cli::try_parse_from([
            "rustmq",
            "admin",
            "add-node",
            "--admin-addr",
            "http://127.0.0.1:9090",
            "--node-id",
            "4",
            "--addr",
            "10.0.0.4:19000",
        ]);
        assert!(
            parsed.is_ok(),
            "README documented --admin-addr and --node-id aliases must parse: {parsed:?}"
        );
    }

    #[tokio::test]
    async fn admin_http_rejects_https_instead_of_plaintext_downgrade() {
        let err = cmd_admin_http("https://127.0.0.1:9090", "GET", "/healthz", None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("https"),
            "https endpoint must be explicitly rejected, got: {err}"
        );
        // Non-ASCII endpoint spanning byte index 8 must return Err instead of panicking on UTF-8 boundary.
        assert!(
            cmd_admin_http("中文测试:9090", "GET", "/healthz", None)
                .await
                .is_err()
        );
    }
}
