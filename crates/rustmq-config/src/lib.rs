use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rustmq_common::{ByteSize, Result, RustMqError, parse_delay_levels};
use serde::{Deserialize, Serialize};

const MIN_SEGMENT_SIZE: u64 = 64 * ByteSize::KIB;
const MAX_SEGMENT_SIZE: u64 = 4 * ByteSize::GIB;
const AMQP_FRAME_MIN_SIZE: u32 = 4096;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RustMqConfig {
    pub node: NodeConfig,
    pub cluster: ClusterConfig,
    pub storage: StorageConfig,
    pub tls: TlsConfig,
    pub rabbitmq: RabbitMqConfig,
    pub rocketmq: RocketMqConfig,
    pub observability: ObservabilityConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct NodeConfig {
    pub node_id: u64,
    pub data_dir: PathBuf,
    pub log_level: String,
    pub max_memory_bytes: ByteSize,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            data_dir: PathBuf::from("./data/rustmq"),
            log_level: "info".into(),
            max_memory_bytes: ByteSize(4 * ByteSize::GIB),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterMode {
    Standalone,
    Cluster,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerConfig {
    pub id: u64,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ClusterConfig {
    pub mode: ClusterMode,
    pub raft_listen_addr: SocketAddr,
    pub advertise_addr: String,
    pub default_replication_factor: u16,
    pub data_shard_count: u16,
    pub peers: Vec<PeerConfig>,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            mode: ClusterMode::Standalone,
            raft_listen_addr: "0.0.0.0:19000".parse().expect("valid default socket addr"),
            advertise_addr: "127.0.0.1".into(),
            default_replication_factor: 1,
            data_shard_count: 16,
            peers: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlushPolicy {
    /// Immediate fsync per write batch.
    Sync,
    /// Dedicated IO thread coalesces concurrent writers into shared fsyncs.
    GroupCommit,
    /// Write to OS page cache immediately; flush asynchronously in background.
    Async,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct StorageConfig {
    pub segment_size: ByteSize,
    pub flush_policy: FlushPolicy,
    pub group_commit_interval_ms: u64,
    pub group_commit_max_batch_bytes: ByteSize,
    pub disk_usage_watermark: f64,
    /// Interval in seconds for background segment GC / retention cleanup.
    pub retention_check_interval_secs: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            segment_size: ByteSize(ByteSize::GIB),
            flush_policy: FlushPolicy::GroupCommit,
            group_commit_interval_ms: 0,
            group_commit_max_batch_bytes: ByteSize(4 * ByteSize::MIB),
            disk_usage_watermark: 0.85,
            retention_check_interval_secs: 60,
        }
    }
}

/// Optional TLS / mTLS configuration shared across AMQPS, Management HTTPS,
/// RocketMQ Remoting/gRPC TLS, and internal Multi-Raft cluster transport.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TlsConfig {
    pub enabled: bool,
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    /// Optional CA bundle to verify client certificates (enables mutual TLS).
    pub client_ca_path: Option<PathBuf>,
    /// Encrypt internal Multi-Raft peer connections using the configured cert/key/CA.
    pub raft_tls_enabled: bool,
    /// Optional hostname used for Raft peer TLS SNI verification (defaults to `"localhost"`).
    pub raft_server_name: Option<String>,
    /// Enable TLS on RocketMQ 4.x Remoting and 5.x gRPC Proxy listeners when `tls.enabled = true`.
    pub rocketmq_tls_enabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct JwtAuthConfig {
    pub enabled: bool,
    /// HS256 shared secret for validating OAuth2/JWT bearer tokens presented as AMQP password.
    pub hs256_secret: String,
    pub expected_issuer: Option<String>,
    pub resource_server_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShovelConfig {
    pub name: String,
    #[serde(default = "default_vhost_str")]
    pub vhost: String,
    pub src_uri: String,
    pub src_queue: String,
    pub dest_uri: String,
    #[serde(default)]
    pub dest_exchange: String,
    #[serde(default)]
    pub dest_routing_key: String,
    #[serde(default)]
    pub dest_queue: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FederationUpstreamConfig {
    pub name: String,
    #[serde(default = "default_vhost_str")]
    pub vhost: String,
    pub uri: String,
    #[serde(default)]
    pub exchange: String,
    #[serde(default)]
    pub queue: String,
    #[serde(default = "default_max_hops")]
    pub max_hops: u32,
}

fn default_vhost_str() -> String {
    "/".into()
}

fn default_max_hops() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RabbitMqConfig {
    pub enabled: bool,
    pub amqp_listen_addr: SocketAddr,
    /// Optional AMQPS (TLS) listener (standard port 5671) active when `tls.enabled = true`.
    pub amqps_listen_addr: Option<SocketAddr>,
    /// Enable ISO AMQP 1.0 (RabbitMQ 4.0 native protocol) multiplexed on `amqp_listen_addr`.
    pub amqp10_enabled: bool,
    pub management_listen_addr: SocketAddr,
    /// Optional RabbitMQ Stream binary protocol listener (standard port 5552).
    pub stream_enabled: bool,
    pub stream_listen_addr: SocketAddr,
    /// Optional MQTT 3.1.1 / 5.0 protocol listener (standard port 1883).
    pub mqtt_enabled: bool,
    pub mqtt_listen_addr: SocketAddr,
    /// Optional STOMP 1.0 / 1.1 / 1.2 protocol listener (standard port 61613).
    pub stomp_enabled: bool,
    pub stomp_listen_addr: SocketAddr,
    pub default_user: String,
    pub default_pass: String,
    pub default_vhost: String,
    pub heartbeat_secs: u16,
    pub frame_max: u32,
    pub enable_delayed_exchange: bool,
    pub enable_consistent_hash_exchange: bool,
    pub enable_random_exchange: bool,
    pub jwt_auth: JwtAuthConfig,
    pub shovels: Vec<ShovelConfig>,
    pub federation_upstreams: Vec<FederationUpstreamConfig>,
}

impl Default for RabbitMqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            amqp_listen_addr: "0.0.0.0:5672".parse().expect("valid default socket addr"),
            amqps_listen_addr: None,
            amqp10_enabled: true,
            management_listen_addr: "0.0.0.0:15672".parse().expect("valid default socket addr"),
            stream_enabled: true,
            stream_listen_addr: "0.0.0.0:5552".parse().expect("valid default socket addr"),
            mqtt_enabled: true,
            mqtt_listen_addr: "0.0.0.0:1883".parse().expect("valid default socket addr"),
            stomp_enabled: true,
            stomp_listen_addr: "0.0.0.0:61613".parse().expect("valid default socket addr"),
            default_user: "guest".into(),
            default_pass: "guest".into(),
            default_vhost: "/".into(),
            heartbeat_secs: 60,
            frame_max: 131_072,
            enable_delayed_exchange: true,
            enable_consistent_hash_exchange: true,
            enable_random_exchange: true,
            jwt_auth: JwtAuthConfig::default(),
            shovels: Vec::new(),
            federation_upstreams: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RocketMqAclAccountConfig {
    pub access_key: String,
    pub secret_key: String,
    #[serde(default)]
    pub admin: bool,
    #[serde(default = "default_perm_sub_pub")]
    pub default_topic_perm: String,
    #[serde(default = "default_perm_sub_pub")]
    pub default_group_perm: String,
    #[serde(default)]
    pub topic_perms: BTreeMap<String, String>,
    #[serde(default)]
    pub group_perms: BTreeMap<String, String>,
}

fn default_perm_sub_pub() -> String {
    "PUB|SUB".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RocketMqConfig {
    pub enabled: bool,
    pub namesrv_listen_addr: SocketAddr,
    pub broker_listen_addr: SocketAddr,
    pub vip_listen_addr: SocketAddr,
    pub grpc_proxy_listen_addr: SocketAddr,
    pub cluster_name: String,
    pub auto_create_topic: bool,
    pub auto_create_subscription_group: bool,
    pub message_retention_hours: u32,
    pub delay_levels: String,
    pub acl_enabled: bool,
    pub acl_accounts: Vec<RocketMqAclAccountConfig>,
    pub enable_lmq: bool,
    pub namespace_isolation: bool,
}

impl Default for RocketMqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            namesrv_listen_addr: "0.0.0.0:9876".parse().expect("valid default socket addr"),
            broker_listen_addr: "0.0.0.0:10911".parse().expect("valid default socket addr"),
            vip_listen_addr: "0.0.0.0:10909".parse().expect("valid default socket addr"),
            grpc_proxy_listen_addr: "0.0.0.0:8081".parse().expect("valid default socket addr"),
            cluster_name: "DefaultCluster".into(),
            auto_create_topic: true,
            auto_create_subscription_group: true,
            message_retention_hours: 72,
            delay_levels: "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h".into(),
            acl_enabled: false,
            acl_accounts: Vec::new(),
            enable_lmq: true,
            namespace_isolation: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ObservabilityConfig {
    pub admin_listen_addr: SocketAddr,
    pub prometheus_enabled: bool,
    pub embed_web_ui: bool,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            admin_listen_addr: "0.0.0.0:9090".parse().expect("valid default socket addr"),
            prometheus_enabled: true,
            embed_web_ui: true,
        }
    }
}

impl RustMqConfig {
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        let raw = std::fs::read_to_string(path_ref).map_err(|e| {
            RustMqError::Config(format!(
                "failed to read config file '{}': {e}",
                path_ref.display()
            ))
        })?;
        let mut cfg = Self::from_toml_str(&raw)?;
        cfg.apply_env_overrides()?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_toml_str(raw: &str) -> Result<Self> {
        toml::from_str(raw)
            .map_err(|e| RustMqError::Config(format!("invalid TOML configuration: {e}")))
    }

    /// Explicit environment variable overrides for containerized deployments.
    pub fn apply_env_overrides(&mut self) -> Result<()> {
        if let Ok(val) = std::env::var("RUSTMQ_NODE_ID") {
            self.node.node_id = val.parse().map_err(|e| {
                RustMqError::Config(format!("invalid RUSTMQ_NODE_ID '{val}': {e}"))
            })?;
        }
        if let Ok(val) = std::env::var("RUSTMQ_DATA_DIR") {
            self.node.data_dir = PathBuf::from(val);
        }
        if let Ok(val) = std::env::var("RUSTMQ_LOG_LEVEL") {
            self.node.log_level = val;
        }
        if let Ok(val) = std::env::var("RUSTMQ_ADVERTISE_ADDR") {
            self.cluster.advertise_addr = val;
        }
        if let Ok(val) = std::env::var("RUSTMQ_RABBITMQ_DEFAULT_PASS") {
            self.rabbitmq.default_pass = val;
        }
        Ok(())
    }

    /// Strict fail-fast validation executed before binding any socket or touching disk.
    pub fn validate(&self) -> Result<()> {
        if self.node.node_id == 0 {
            return Err(RustMqError::Config("node.node_id must be >= 1".into()));
        }
        if self.node.data_dir.as_os_str().is_empty() {
            return Err(RustMqError::Config("node.data_dir cannot be empty".into()));
        }
        if self.node.max_memory_bytes.as_u64() < 64 * ByteSize::MIB {
            return Err(RustMqError::Config(
                "node.max_memory_bytes must be at least 64MiB".into(),
            ));
        }

        if !self.rabbitmq.enabled && !self.rocketmq.enabled {
            return Err(RustMqError::Config(
                "at least one engine (rabbitmq.enabled or rocketmq.enabled) must be true".into(),
            ));
        }

        self.validate_cluster()?;
        self.validate_storage()?;
        self.validate_tls()?;
        if self.rabbitmq.enabled {
            self.validate_rabbitmq()?;
        }
        if self.rocketmq.enabled {
            self.validate_rocketmq()?;
        }
        self.validate_listen_ports()?;
        Ok(())
    }

    fn validate_tls(&self) -> Result<()> {
        if !self.tls.enabled {
            if self.tls.raft_tls_enabled {
                return Err(RustMqError::Config(
                    "tls.raft_tls_enabled = true requires tls.enabled = true (refusing silent plaintext downgrade)".into(),
                ));
            }
            if self.tls.rocketmq_tls_enabled {
                return Err(RustMqError::Config(
                    "tls.rocketmq_tls_enabled = true requires tls.enabled = true (refusing silent plaintext downgrade)".into(),
                ));
            }
            if self.rabbitmq.enabled && self.rabbitmq.amqps_listen_addr.is_some() {
                return Err(RustMqError::Config(
                    "rabbitmq.amqps_listen_addr requires tls.enabled = true".into(),
                ));
            }
            return Ok(());
        }
        if self.tls.cert_path.is_none() || self.tls.key_path.is_none() {
            return Err(RustMqError::Config(
                "tls.cert_path and tls.key_path must be set when tls.enabled = true".into(),
            ));
        }
        Ok(())
    }

    fn validate_cluster(&self) -> Result<()> {
        if self.cluster.data_shard_count == 0 {
            return Err(RustMqError::Config(
                "cluster.data_shard_count must be >= 1".into(),
            ));
        }
        if self.cluster.advertise_addr.trim().is_empty() {
            return Err(RustMqError::Config(
                "cluster.advertise_addr cannot be empty".into(),
            ));
        }

        match self.cluster.mode {
            ClusterMode::Standalone => {
                if self.cluster.default_replication_factor != 1 {
                    return Err(RustMqError::Config(
                        "cluster.default_replication_factor must be 1 in standalone mode".into(),
                    ));
                }
            }
            ClusterMode::Cluster => {
                if self.cluster.peers.is_empty() {
                    return Err(RustMqError::Config(
                        "cluster.peers cannot be empty when cluster.mode = 'cluster'".into(),
                    ));
                }
                let mut seen_ids = HashSet::new();
                let mut seen_addrs = HashSet::new();
                for peer in &self.cluster.peers {
                    if peer.id == 0 {
                        return Err(RustMqError::Config("cluster.peers[].id must be >= 1".into()));
                    }
                    if !seen_ids.insert(peer.id) {
                        return Err(RustMqError::Config(format!(
                            "duplicate peer id {} in cluster.peers",
                            peer.id
                        )));
                    }
                    if !seen_addrs.insert(peer.addr) {
                        return Err(RustMqError::Config(format!(
                            "duplicate peer addr {} in cluster.peers",
                            peer.addr
                        )));
                    }
                }
                if !seen_ids.contains(&self.node.node_id) {
                    return Err(RustMqError::Config(format!(
                        "node.node_id ({}) must be present in cluster.peers",
                        self.node.node_id
                    )));
                }
                let rf = self.cluster.default_replication_factor as usize;
                if rf == 0 || rf > self.cluster.peers.len() {
                    return Err(RustMqError::Config(format!(
                        "cluster.default_replication_factor ({rf}) must be in 1..={}",
                        self.cluster.peers.len()
                    )));
                }
            }
        }
        Ok(())
    }

    fn validate_storage(&self) -> Result<()> {
        let seg = self.storage.segment_size.as_u64();
        if !(MIN_SEGMENT_SIZE..=MAX_SEGMENT_SIZE).contains(&seg) {
            return Err(RustMqError::Config(format!(
                "storage.segment_size ({}) must be between {} and {}",
                self.storage.segment_size,
                ByteSize(MIN_SEGMENT_SIZE),
                ByteSize(MAX_SEGMENT_SIZE)
            )));
        }
        let batch = self.storage.group_commit_max_batch_bytes.as_u64();
        if batch == 0 || batch > seg {
            return Err(RustMqError::Config(
                "storage.group_commit_max_batch_bytes must be > 0 and <= storage.segment_size"
                    .into(),
            ));
        }
        let wm = self.storage.disk_usage_watermark;
        if !(wm.is_finite() && wm > 0.0 && wm < 1.0) {
            return Err(RustMqError::Config(
                "storage.disk_usage_watermark must be strictly between 0.0 and 1.0".into(),
            ));
        }
        if self.storage.retention_check_interval_secs == 0 {
            return Err(RustMqError::Config(
                "storage.retention_check_interval_secs must be >= 1".into(),
            ));
        }
        Ok(())
    }

    fn validate_rabbitmq(&self) -> Result<()> {
        if self.rabbitmq.frame_max < AMQP_FRAME_MIN_SIZE {
            return Err(RustMqError::Config(format!(
                "rabbitmq.frame_max ({}) must be >= {AMQP_FRAME_MIN_SIZE} per AMQP 0-9-1 spec",
                self.rabbitmq.frame_max
            )));
        }
        if self.rabbitmq.default_user.trim().is_empty() {
            return Err(RustMqError::Config(
                "rabbitmq.default_user cannot be empty".into(),
            ));
        }
        if self.rabbitmq.default_vhost.trim().is_empty() {
            return Err(RustMqError::Config(
                "rabbitmq.default_vhost cannot be empty".into(),
            ));
        }
        if self.rabbitmq.jwt_auth.enabled && self.rabbitmq.jwt_auth.hs256_secret.is_empty() {
            return Err(RustMqError::Config(
                "rabbitmq.jwt_auth.hs256_secret cannot be empty when jwt_auth.enabled = true"
                    .into(),
            ));
        }
        Ok(())
    }

    fn validate_rocketmq(&self) -> Result<()> {
        if self.rocketmq.cluster_name.trim().is_empty() {
            return Err(RustMqError::Config(
                "rocketmq.cluster_name cannot be empty".into(),
            ));
        }
        if self.rocketmq.message_retention_hours == 0 {
            return Err(RustMqError::Config(
                "rocketmq.message_retention_hours must be >= 1".into(),
            ));
        }
        for acc in &self.rocketmq.acl_accounts {
            if acc.access_key.trim().is_empty() || acc.secret_key.is_empty() {
                return Err(RustMqError::Config(
                    "rocketmq.acl_accounts entries must have non-empty access_key and secret_key"
                        .into(),
                ));
            }
        }
        let _ = self.rocketmq_delay_durations()?;
        Ok(())
    }

    fn validate_listen_ports(&self) -> Result<()> {
        let mut active_addrs: Vec<(&'static str, SocketAddr)> = vec![(
            "observability.admin_listen_addr",
            self.observability.admin_listen_addr,
        )];

        if self.cluster.mode == ClusterMode::Cluster {
            active_addrs.push(("cluster.raft_listen_addr", self.cluster.raft_listen_addr));
        }
        if self.rabbitmq.enabled {
            active_addrs.push(("rabbitmq.amqp_listen_addr", self.rabbitmq.amqp_listen_addr));
            if self.tls.enabled
                && let Some(amqps) = self.rabbitmq.amqps_listen_addr
            {
                active_addrs.push(("rabbitmq.amqps_listen_addr", amqps));
            }
            active_addrs.push((
                "rabbitmq.management_listen_addr",
                self.rabbitmq.management_listen_addr,
            ));
            if self.rabbitmq.stream_enabled {
                active_addrs.push((
                    "rabbitmq.stream_listen_addr",
                    self.rabbitmq.stream_listen_addr,
                ));
            }
            if self.rabbitmq.mqtt_enabled {
                active_addrs.push(("rabbitmq.mqtt_listen_addr", self.rabbitmq.mqtt_listen_addr));
            }
            if self.rabbitmq.stomp_enabled {
                active_addrs.push(("rabbitmq.stomp_listen_addr", self.rabbitmq.stomp_listen_addr));
            }
        }
        if self.rocketmq.enabled {
            active_addrs.push((
                "rocketmq.namesrv_listen_addr",
                self.rocketmq.namesrv_listen_addr,
            ));
            active_addrs.push((
                "rocketmq.broker_listen_addr",
                self.rocketmq.broker_listen_addr,
            ));
            active_addrs.push(("rocketmq.vip_listen_addr", self.rocketmq.vip_listen_addr));
            active_addrs.push((
                "rocketmq.grpc_proxy_listen_addr",
                self.rocketmq.grpc_proxy_listen_addr,
            ));
        }

        let mut by_port: HashMap<u16, Vec<(&'static str, SocketAddr)>> = HashMap::new();
        for (name, addr) in active_addrs {
            if addr.port() == 0 {
                continue;
            }
            let entries = by_port.entry(addr.port()).or_default();
            for (prev_name, prev_addr) in entries.iter() {
                if prev_addr.ip() == addr.ip()
                    || prev_addr.ip().is_unspecified()
                    || addr.ip().is_unspecified()
                {
                    return Err(RustMqError::Config(format!(
                        "listen address conflict: {name} ({addr}) conflicts with {prev_name} ({prev_addr})"
                    )));
                }
            }
            entries.push((name, addr));
        }
        Ok(())
    }

    pub fn rocketmq_delay_durations(&self) -> Result<Vec<Duration>> {
        parse_delay_levels(&self.rocketmq.delay_levels)
    }

    /// Strictly isolated storage directories per domain.
    pub fn meta_dir(&self) -> PathBuf {
        self.node.data_dir.join("meta")
    }

    pub fn raft_dir(&self) -> PathBuf {
        self.node.data_dir.join("raft")
    }

    pub fn rabbitmq_data_dir(&self) -> PathBuf {
        self.node.data_dir.join("rabbitmq")
    }

    pub fn rocketmq_data_dir(&self) -> PathBuf {
        self.node.data_dir.join("rocketmq")
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{ClusterMode, PeerConfig, RustMqConfig};

    #[test]
    fn example_toml_file_parses_and_validates() {
        let example_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/rustmq.example.toml");
        let cfg = RustMqConfig::from_file(&example_path).expect("example config must be valid");
        assert_eq!(cfg.node.node_id, 1);
        assert_eq!(cfg.cluster.mode, ClusterMode::Standalone);
        assert!(cfg.rabbitmq.enabled);
        assert!(cfg.rabbitmq.amqp10_enabled);
        assert!(cfg.rabbitmq.stream_enabled);
        assert!(cfg.rabbitmq.mqtt_enabled);
        assert!(cfg.rabbitmq.stomp_enabled);
        assert!(cfg.rocketmq.enabled);
        assert_eq!(cfg.rocketmq_delay_durations().unwrap().len(), 18);
    }

    #[test]
    fn rejects_unknown_toml_fields() {
        let raw = r#"
            [node]
            node_id = 1
            nonexistent_key = true
        "#;
        let err = RustMqConfig::from_toml_str(raw).unwrap_err();
        assert!(err.to_string().contains("invalid TOML"));
    }

    #[test]
    fn detects_conflicting_listen_ports() {
        let mut cfg = RustMqConfig::default();
        cfg.rocketmq.broker_listen_addr = "0.0.0.0:5672".parse().unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("listen address conflict"));
    }

    #[test]
    fn validates_cluster_mode_requirements() {
        let mut cfg = RustMqConfig::default();
        cfg.cluster.mode = ClusterMode::Cluster;
        assert!(cfg.validate().is_err());

        cfg.cluster.peers = vec![
            PeerConfig {
                id: 1,
                addr: "10.0.0.1:19000".parse().unwrap(),
            },
            PeerConfig {
                id: 2,
                addr: "10.0.0.2:19000".parse().unwrap(),
            },
            PeerConfig {
                id: 3,
                addr: "10.0.0.3:19000".parse().unwrap(),
            },
        ];
        cfg.cluster.default_replication_factor = 3;
        cfg.validate().expect("3-node cluster config should be valid");
    }

    #[test]
    fn enforces_isolated_domain_directories() {
        let cfg = RustMqConfig::default();
        assert_ne!(cfg.rabbitmq_data_dir(), cfg.rocketmq_data_dir());
        assert_ne!(cfg.meta_dir(), cfg.rabbitmq_data_dir());
    }

    #[test]
    fn validates_tls_requires_cert_and_key() {
        let mut cfg = RustMqConfig::default();
        cfg.tls.enabled = true;
        assert!(cfg.validate().is_err());
        cfg.tls.cert_path = Some(PathBuf::from("/tmp/cert.pem"));
        cfg.tls.key_path = Some(PathBuf::from("/tmp/key.pem"));
        cfg.validate().expect("tls with cert+key should validate");
    }

    #[test]
    fn rejects_sub_tls_options_when_master_tls_disabled() {
        let mut cfg1 = RustMqConfig::default();
        cfg1.tls.enabled = false;
        cfg1.tls.raft_tls_enabled = true;
        assert!(
            cfg1.validate().is_err(),
            "raft_tls_enabled=true with tls.enabled=false must fail instead of silent plaintext downgrade"
        );

        let mut cfg2 = RustMqConfig::default();
        cfg2.tls.enabled = false;
        cfg2.tls.rocketmq_tls_enabled = true;
        assert!(
            cfg2.validate().is_err(),
            "rocketmq_tls_enabled=true with tls.enabled=false must fail instead of silent plaintext downgrade"
        );

        let mut cfg3 = RustMqConfig::default();
        cfg3.tls.enabled = false;
        cfg3.rabbitmq.amqps_listen_addr = Some("127.0.0.1:5671".parse().unwrap());
        assert!(
            cfg3.validate().is_err(),
            "amqps_listen_addr with tls.enabled=false must fail instead of silently ignoring AMQPS"
        );
    }
}
