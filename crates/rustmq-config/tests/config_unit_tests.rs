use std::ffi::OsStr;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

use rustmq_common::ByteSize;
use rustmq_config::{
    ClusterMode, FlushPolicy, PeerConfig, RocketMqAclAccountConfig, RustMqConfig,
};

fn valid_cluster_peers() -> Vec<PeerConfig> {
    vec![
        PeerConfig {
            id: 1,
            addr: "10.0.0.1:19000".parse().unwrap(),
        },
        PeerConfig {
            id: 2,
            addr: "10.0.0.2:19000".parse().unwrap(),
        },
    ]
}

#[test]
fn toml_defaults_for_shovels_federation_acl_and_enums() {
    let raw = r#"
        [storage]
        flush_policy = "sync"

        [[rabbitmq.shovels]]
        name = "s1"
        src_uri = "amqp://guest:guest@127.0.0.1:5672"
        src_queue = "q-in"
        dest_uri = "amqp://guest:guest@127.0.0.1:5672"

        [[rabbitmq.federation_upstreams]]
        name = "fed1"
        uri = "amqp://guest:guest@127.0.0.1:5672"

        [[rocketmq.acl_accounts]]
        access_key = "ak-test"
        secret_key = "sk-test"
    "#;

    let cfg = RustMqConfig::from_toml_str(raw).expect("valid TOML with defaults");
    cfg.validate().expect("config should validate");

    assert_eq!(cfg.storage.flush_policy, FlushPolicy::Sync);

    assert_eq!(cfg.rabbitmq.shovels.len(), 1);
    assert_eq!(cfg.rabbitmq.shovels[0].vhost, "/");
    assert_eq!(cfg.rabbitmq.shovels[0].dest_exchange, "");
    assert_eq!(cfg.rabbitmq.shovels[0].dest_routing_key, "");
    assert_eq!(cfg.rabbitmq.shovels[0].dest_queue, "");

    assert_eq!(cfg.rabbitmq.federation_upstreams.len(), 1);
    assert_eq!(cfg.rabbitmq.federation_upstreams[0].vhost, "/");
    assert_eq!(cfg.rabbitmq.federation_upstreams[0].max_hops, 1);

    assert_eq!(cfg.rocketmq.acl_accounts.len(), 1);
    assert!(!cfg.rocketmq.acl_accounts[0].admin);
    assert_eq!(cfg.rocketmq.acl_accounts[0].default_topic_perm, "PUB|SUB");
    assert_eq!(cfg.rocketmq.acl_accounts[0].default_group_perm, "PUB|SUB");

    // Verify all FlushPolicy variants parse cleanly.
    let async_cfg = RustMqConfig::from_toml_str("[storage]\nflush_policy = \"async\"\n").unwrap();
    assert_eq!(async_cfg.storage.flush_policy, FlushPolicy::Async);

    // Reject unknown fields in nested arrays/structs.
    let bad_nested = r#"
        [[rocketmq.acl_accounts]]
        access_key = "ak"
        secret_key = "sk"
        unknown_perm = true
    "#;
    assert!(RustMqConfig::from_toml_str(bad_nested).is_err());
}

#[test]
fn from_file_handles_missing_file_and_valid_temp_file() {
    let missing = std::env::temp_dir().join(format!(
        "rustmq-nonexistent-config-{}.toml",
        std::process::id()
    ));
    let _ = fs::remove_file(&missing);
    let err = RustMqConfig::from_file(&missing).unwrap_err();
    assert!(err.to_string().contains("failed to read config file"));

    let valid_path = std::env::temp_dir().join(format!(
        "rustmq-valid-config-{}.toml",
        std::process::id()
    ));
    fs::write(
        &valid_path,
        "[node]\nnode_id = 3\nlog_level = \"warn\"\n",
    )
    .unwrap();
    let res = RustMqConfig::from_file(&valid_path);
    let _ = fs::remove_file(&valid_path);
    let cfg = res.expect("valid temp config file should load");
    assert_eq!(cfg.node.node_id, 3);
    assert_eq!(cfg.node.log_level, "warn");
}

#[test]
fn env_overrides_valid_and_invalid() {
    const CHILD_VAR: &str = "RUSTMQ_CONFIG_TEST_ENV_CHILD";
    if let Some(mode) = std::env::var_os(CHILD_VAR) {
        if mode == OsStr::new("valid") {
            let mut cfg = RustMqConfig::default();
            cfg.apply_env_overrides()
                .expect("valid env overrides should succeed");
            assert_eq!(cfg.node.node_id, 42);
            assert_eq!(cfg.node.data_dir, PathBuf::from("/var/lib/rustmq-env-test"));
            assert_eq!(cfg.node.log_level, "debug");
            assert_eq!(cfg.cluster.advertise_addr, "10.20.30.40");
            assert_eq!(cfg.rabbitmq.default_pass, "s3cr3t-pass");
            cfg.validate().expect("overridden config must validate");
            return;
        }
        if mode == OsStr::new("invalid_node_id") {
            let mut cfg = RustMqConfig::default();
            let err = cfg.apply_env_overrides().unwrap_err();
            assert!(
                err.to_string().contains("invalid RUSTMQ_NODE_ID"),
                "unexpected error: {err}"
            );
            return;
        }
        panic!("unknown child mode: {mode:?}");
    }

    let exe = std::env::current_exe().expect("current test executable");

    let valid_out = Command::new(&exe)
        .args(["--exact", "env_overrides_valid_and_invalid", "--nocapture"])
        .env(CHILD_VAR, "valid")
        .env("RUSTMQ_NODE_ID", "42")
        .env("RUSTMQ_DATA_DIR", "/var/lib/rustmq-env-test")
        .env("RUSTMQ_LOG_LEVEL", "debug")
        .env("RUSTMQ_ADVERTISE_ADDR", "10.20.30.40")
        .env("RUSTMQ_RABBITMQ_DEFAULT_PASS", "s3cr3t-pass")
        .output()
        .expect("spawn valid env override child");
    assert!(
        valid_out.status.success(),
        "valid env child failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&valid_out.stdout),
        String::from_utf8_lossy(&valid_out.stderr)
    );

    let invalid_out = Command::new(&exe)
        .args(["--exact", "env_overrides_valid_and_invalid", "--nocapture"])
        .env(CHILD_VAR, "invalid_node_id")
        .env("RUSTMQ_NODE_ID", "not-a-number")
        .env_remove("RUSTMQ_DATA_DIR")
        .env_remove("RUSTMQ_LOG_LEVEL")
        .env_remove("RUSTMQ_ADVERTISE_ADDR")
        .env_remove("RUSTMQ_RABBITMQ_DEFAULT_PASS")
        .output()
        .expect("spawn invalid env override child");
    assert!(
        invalid_out.status.success(),
        "invalid env child failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&invalid_out.stdout),
        String::from_utf8_lossy(&invalid_out.stderr)
    );
}

#[test]
fn validates_node_and_engine_requirements() {
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = 0;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("node.node_id must be >= 1")
    );

    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = PathBuf::new();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("node.data_dir cannot be empty")
    );

    let mut cfg = RustMqConfig::default();
    cfg.node.max_memory_bytes = ByteSize(64 * ByteSize::MIB - 1);
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("node.max_memory_bytes must be at least 64MiB")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.enabled = false;
    cfg.rocketmq.enabled = false;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("at least one engine")
    );

    // Single-engine configurations must validate cleanly.
    let mut rmq_only = RustMqConfig::default();
    rmq_only.rocketmq.enabled = false;
    rmq_only.validate().expect("rabbitmq-only should validate");

    let mut rocket_only = RustMqConfig::default();
    rocket_only.rabbitmq.enabled = false;
    rocket_only
        .validate()
        .expect("rocketmq-only should validate");

    // All four isolated domain dirs are anchored under data_dir and distinct.
    let base = RustMqConfig::default();
    assert_eq!(base.meta_dir(), base.node.data_dir.join("meta"));
    assert_eq!(base.raft_dir(), base.node.data_dir.join("raft"));
    assert_eq!(base.rabbitmq_data_dir(), base.node.data_dir.join("rabbitmq"));
    assert_eq!(base.rocketmq_data_dir(), base.node.data_dir.join("rocketmq"));
}

#[test]
fn validates_cluster_constraints_exhaustively() {
    let mut cfg = RustMqConfig::default();
    cfg.cluster.data_shard_count = 0;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("cluster.data_shard_count must be >= 1")
    );

    let mut cfg = RustMqConfig::default();
    cfg.cluster.advertise_addr = "   ".into();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("cluster.advertise_addr cannot be empty")
    );

    let mut cfg = RustMqConfig::default();
    cfg.cluster.default_replication_factor = 2;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("must be 1 in standalone mode")
    );

    // peer.id == 0
    let mut cfg = RustMqConfig::default();
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.peers = vec![PeerConfig {
        id: 0,
        addr: "10.0.0.1:19000".parse().unwrap(),
    }];
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("cluster.peers[].id must be >= 1")
    );

    // duplicate peer id
    let mut cfg = RustMqConfig::default();
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.peers = vec![
        PeerConfig {
            id: 1,
            addr: "10.0.0.1:19000".parse().unwrap(),
        },
        PeerConfig {
            id: 1,
            addr: "10.0.0.2:19000".parse().unwrap(),
        },
    ];
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("duplicate peer id 1")
    );

    // duplicate peer addr
    let mut cfg = RustMqConfig::default();
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.peers = vec![
        PeerConfig {
            id: 1,
            addr: "10.0.0.1:19000".parse().unwrap(),
        },
        PeerConfig {
            id: 2,
            addr: "10.0.0.1:19000".parse().unwrap(),
        },
    ];
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("duplicate peer addr")
    );

    // node_id missing from peers
    let mut cfg = RustMqConfig::default();
    cfg.node.node_id = 99;
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.peers = valid_cluster_peers();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("must be present in cluster.peers")
    );

    // replication_factor == 0 or > peers.len()
    let mut cfg = RustMqConfig::default();
    cfg.cluster.mode = ClusterMode::Cluster;
    cfg.cluster.peers = valid_cluster_peers();
    cfg.cluster.default_replication_factor = 0;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("cluster.default_replication_factor")
    );

    cfg.cluster.default_replication_factor = 3;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("cluster.default_replication_factor")
    );
}

#[test]
fn validates_storage_rabbitmq_and_rocketmq_constraints() {
    // Storage segment_size too small / too large.
    let mut cfg = RustMqConfig::default();
    cfg.storage.segment_size = ByteSize(64 * ByteSize::KIB - 1);
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("storage.segment_size")
    );

    let mut cfg = RustMqConfig::default();
    cfg.storage.segment_size = ByteSize(4 * ByteSize::GIB + 1);
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("storage.segment_size")
    );

    // group_commit_max_batch_bytes == 0 and > segment_size.
    let mut cfg = RustMqConfig::default();
    cfg.storage.group_commit_max_batch_bytes = ByteSize(0);
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("group_commit_max_batch_bytes")
    );

    let mut cfg = RustMqConfig::default();
    cfg.storage.segment_size = ByteSize(ByteSize::MIB);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(2 * ByteSize::MIB);
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("group_commit_max_batch_bytes")
    );

    // disk_usage_watermark invalid values.
    for bad_wm in [0.0, 1.0, -0.25, f64::NAN, f64::INFINITY] {
        let mut cfg = RustMqConfig::default();
        cfg.storage.disk_usage_watermark = bad_wm;
        assert!(
            cfg.validate()
                .unwrap_err()
                .to_string()
                .contains("disk_usage_watermark"),
            "expected watermark {bad_wm} to fail"
        );
    }

    let mut cfg = RustMqConfig::default();
    cfg.storage.retention_check_interval_secs = 0;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("retention_check_interval_secs")
    );

    // RabbitMQ constraints.
    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.frame_max = 4095;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rabbitmq.frame_max")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.default_user = "  ".into();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rabbitmq.default_user")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.default_vhost = "".into();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rabbitmq.default_vhost")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.jwt_auth.enabled = true;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("hs256_secret")
    );
    cfg.rabbitmq.jwt_auth.hs256_secret = "super-secret".into();
    cfg.validate().expect("jwt auth with secret should pass");

    // RocketMQ constraints.
    let mut cfg = RustMqConfig::default();
    cfg.rocketmq.cluster_name = " \t ".into();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rocketmq.cluster_name")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rocketmq.message_retention_hours = 0;
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("message_retention_hours")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rocketmq.acl_accounts.push(RocketMqAclAccountConfig {
        access_key: "  ".into(),
        secret_key: "sk".into(),
        admin: false,
        default_topic_perm: "PUB|SUB".into(),
        default_group_perm: "PUB|SUB".into(),
        topic_perms: Default::default(),
        group_perms: Default::default(),
    });
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rocketmq.acl_accounts")
    );

    cfg.rocketmq.acl_accounts[0].access_key = "ak".into();
    cfg.rocketmq.acl_accounts[0].secret_key = "".into();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rocketmq.acl_accounts")
    );

    let mut cfg = RustMqConfig::default();
    cfg.rocketmq.delay_levels = "0s".into();
    assert!(cfg.validate().is_err());
}

#[test]
fn validates_listen_port_conflicts_and_non_conflicts() {
    // TLS enabled + amqps_listen_addr registered and checked for conflicts.
    let mut cfg = RustMqConfig::default();
    cfg.tls.enabled = true;
    cfg.tls.cert_path = Some(PathBuf::from("/tmp/cert.pem"));
    cfg.tls.key_path = Some(PathBuf::from("/tmp/key.pem"));
    cfg.rabbitmq.amqps_listen_addr = Some("0.0.0.0:5671".parse().unwrap());
    cfg.validate().expect("distinct amqps port should pass");

    cfg.rabbitmq.amqps_listen_addr = Some("0.0.0.0:5672".parse().unwrap());
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("rabbitmq.amqps_listen_addr")
    );

    // prev_addr specific IP (127.0.0.1:5672) vs later unspecified IP (0.0.0.0:5672) -> conflict.
    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:5672".parse().unwrap();
    cfg.rocketmq.broker_listen_addr = "0.0.0.0:5672".parse().unwrap();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("listen address conflict")
    );

    // prev_addr unspecified (0.0.0.0:5672) vs later specific IP (127.0.0.1:5672) -> conflict.
    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.amqp_listen_addr = "0.0.0.0:5672".parse().unwrap();
    cfg.rocketmq.broker_listen_addr = "127.0.0.1:5672".parse().unwrap();
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("listen address conflict")
    );

    // Two distinct specific IPs on the same port do NOT conflict.
    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:5672".parse().unwrap();
    cfg.rocketmq.broker_listen_addr = "127.0.0.2:5672".parse().unwrap();
    cfg.validate()
        .expect("distinct bind IPs on same port should not conflict");

    // Ephemeral port 0 repeated across multiple listeners does NOT conflict.
    let mut cfg = RustMqConfig::default();
    cfg.observability.admin_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.amqp_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rabbitmq.management_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.rocketmq.broker_listen_addr = "127.0.0.1:0".parse().unwrap();
    cfg.validate()
        .expect("port 0 listeners should skip conflict check");

    // Disabled optional RabbitMQ listeners are excluded from conflict detection.
    let mut cfg = RustMqConfig::default();
    cfg.rabbitmq.stream_enabled = false;
    cfg.rabbitmq.stream_listen_addr = cfg.rabbitmq.amqp_listen_addr;
    cfg.rabbitmq.mqtt_enabled = false;
    cfg.rabbitmq.mqtt_listen_addr = cfg.rabbitmq.amqp_listen_addr;
    cfg.rabbitmq.stomp_enabled = false;
    cfg.rabbitmq.stomp_listen_addr = cfg.rabbitmq.amqp_listen_addr;
    cfg.validate()
        .expect("disabled optional listeners should not cause conflicts");
}
