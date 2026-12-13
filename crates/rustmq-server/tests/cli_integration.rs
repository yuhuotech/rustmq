use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn id(&self) -> u32 {
        self.0.as_ref().expect("child still running").id()
    }

    fn wait_with_timeout(mut self, timeout: Duration) -> std::process::ExitStatus {
        let mut child = self.0.take().expect("child already taken");
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait failed") {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("child process did not exit within {timeout:?}");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn rustmq_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rustmq")
}

fn reserve_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn write_ephemeral_config(
    path: &std::path::Path,
    data_dir: &std::path::Path,
    admin_port: u16,
) {
    let toml = format!(
        r#"
[node]
node_id = 1
data_dir = "{}"
log_level = "warn"

[cluster]
mode = "standalone"

[storage]
segment_size = "1MiB"
group_commit_max_batch_bytes = "256KiB"
flush_policy = "async"
disk_usage_watermark = 0.99

[rabbitmq]
enabled = true
amqp_listen_addr = "127.0.0.1:0"
management_listen_addr = "127.0.0.1:0"
stream_enabled = false
mqtt_enabled = false
stomp_enabled = false

[rocketmq]
enabled = false

[observability]
admin_listen_addr = "127.0.0.1:{}"
prometheus_enabled = false
embed_web_ui = true
"#,
        data_dir.display(),
        admin_port,
    );
    std::fs::write(path, toml).unwrap();
}

async fn wait_for_healthz(addr: SocketAddr, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(mut stream) = TcpStream::connect(addr).await {
            let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            if stream.write_all(req.as_bytes()).await.is_ok() {
                let mut raw = String::new();
                if stream.read_to_string(&mut raw).await.is_ok()
                    && raw.starts_with("HTTP/1.1 200")
                {
                    return;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "rustmq server admin endpoint {addr} did not become healthy within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

#[test]
fn cli_missing_config_and_check_config_and_bench_storage() {
    // 1) No arguments and no RUSTMQ_CONFIG -> non-zero exit with helpful error.
    let no_args = Command::new(rustmq_bin())
        .env_remove("RUSTMQ_CONFIG")
        .output()
        .unwrap();
    assert!(!no_args.status.success());
    let stderr = String::from_utf8_lossy(&no_args.stderr);
    assert!(
        stderr.contains("missing --config"),
        "expected missing --config error, got: {stderr}"
    );

    // 2) check-config on valid & missing TOML.
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("rustmq.toml");
    write_ephemeral_config(&cfg_path, &dir.path().join("data"), reserve_port());

    let ok_check = Command::new(rustmq_bin())
        .args(["check-config", "--config"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert!(
        ok_check.status.success(),
        "check-config failed: {}",
        String::from_utf8_lossy(&ok_check.stderr)
    );
    assert!(
        String::from_utf8_lossy(&ok_check.stdout).contains("Configuration is valid")
    );

    let bad_check = Command::new(rustmq_bin())
        .args(["check-config", "--config"])
        .arg(dir.path().join("missing.toml"))
        .output()
        .unwrap();
    assert!(!bad_check.status.success());

    // 3) bench-storage without --dir (auto tempdir) with async policy.
    let bench_tmp = Command::new(rustmq_bin())
        .args([
            "bench-storage",
            "--records",
            "16",
            "--payload-bytes",
            "64",
            "--concurrency",
            "2",
            "--flush-policy",
            "async",
        ])
        .output()
        .unwrap();
    assert!(
        bench_tmp.status.success(),
        "bench-storage (tempdir) failed: {}",
        String::from_utf8_lossy(&bench_tmp.stderr)
    );
    assert!(
        String::from_utf8_lossy(&bench_tmp.stdout).contains("RustMQ SegmentLog Storage Benchmark")
    );

    // 4) bench-storage with explicit --dir and group-commit policy.
    let bench_dir = dir.path().join("bench-data");
    let bench_explicit = Command::new(rustmq_bin())
        .args(["bench-storage", "--dir"])
        .arg(&bench_dir)
        .args([
            "--records",
            "12",
            "--payload-bytes",
            "32",
            "--concurrency",
            "2",
            "--flush-policy",
            "group-commit",
        ])
        .output()
        .unwrap();
    assert!(
        bench_explicit.status.success(),
        "bench-storage (--dir) failed: {}",
        String::from_utf8_lossy(&bench_explicit.stderr)
    );

    // 5) bench-storage error path when --dir points to a regular file.
    let not_a_dir = dir.path().join("plain-file");
    std::fs::write(&not_a_dir, b"x").unwrap();
    let bench_err = Command::new(rustmq_bin())
        .args(["bench-storage", "--dir"])
        .arg(&not_a_dir)
        .args(["--records", "4"])
        .output()
        .unwrap();
    assert!(!bench_err.status.success());
}

#[tokio::test]
async fn cli_server_runs_admin_subcommands_and_shuts_down_cleanly_on_sigterm() {
    let dir = tempdir().unwrap();
    let admin_port = reserve_port();
    let cfg_path = dir.path().join("server.toml");
    write_ephemeral_config(&cfg_path, &dir.path().join("server-data"), admin_port);

    let child = Command::new(rustmq_bin())
        .env_remove("RUSTMQ_CONFIG")
        .args(["--config"])
        .arg(&cfg_path)
        .spawn()
        .expect("spawn rustmq server binary");
    let guard = ChildGuard::new(child);

    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();
    wait_for_healthz(admin_addr, Duration::from_secs(6)).await;

    let endpoint_http = format!("http://{admin_addr}");

    // 1) admin cluster-status -> exits 0 with standalone status JSON.
    let st = Command::new(rustmq_bin())
        .args(["admin", "cluster-status", "--endpoint", &endpoint_http])
        .output()
        .unwrap();
    assert!(
        st.status.success(),
        "admin cluster-status failed: {}",
        String::from_utf8_lossy(&st.stderr)
    );
    assert!(String::from_utf8_lossy(&st.stdout).contains("\"standalone\""));

    // 2) admin node-info -> exits 0 with node overview JSON.
    let info = Command::new(rustmq_bin())
        .args(["admin", "node-info", "--endpoint", &admin_addr.to_string()])
        .output()
        .unwrap();
    assert!(
        info.status.success(),
        "admin node-info failed: {}",
        String::from_utf8_lossy(&info.stderr)
    );
    assert!(String::from_utf8_lossy(&info.stdout).contains("\"node_id\""));

    // 3) admin add-node on standalone node -> server rejects with 400, CLI exits non-zero.
    let add = Command::new(rustmq_bin())
        .args([
            "admin",
            "add-node",
            "--endpoint",
            &endpoint_http,
            "--id",
            "2",
            "--addr",
            "127.0.0.1:19992",
        ])
        .output()
        .unwrap();
    assert!(!add.status.success());
    assert!(String::from_utf8_lossy(&add.stderr).contains("400"));

    // 4) admin remove-node on standalone node -> server rejects with 400, CLI exits non-zero.
    let rem = Command::new(rustmq_bin())
        .args([
            "admin",
            "remove-node",
            "--endpoint",
            &endpoint_http,
            "--id",
            "2",
        ])
        .output()
        .unwrap();
    assert!(!rem.status.success());
    assert!(String::from_utf8_lossy(&rem.stderr).contains("400"));

    // 5) Graceful shutdown via SIGTERM (unix) -> exits cleanly with ExitCode::SUCCESS.
    #[cfg(unix)]
    {
        let kill_status = Command::new("kill")
            .args(["-TERM", &guard.id().to_string()])
            .status()
            .expect("send SIGTERM to rustmq");
        assert!(kill_status.success());
        let exit_status = guard.wait_with_timeout(Duration::from_secs(6));
        assert!(
            exit_status.success(),
            "rustmq should exit cleanly on SIGTERM, got: {exit_status:?}"
        );
    }
}
