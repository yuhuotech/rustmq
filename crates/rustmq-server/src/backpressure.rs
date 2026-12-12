use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use rustmq_core_rmq::RabbitMqBroker;
use rustmq_core_rocket::RocketMqBroker;
use serde::Serialize;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

const WATCHDOG_INTERVAL: Duration = Duration::from_secs(10);
const DISK_HYSTERESIS_MARGIN: f64 = 0.05;
const MEMORY_BLOCK_RATIO: f64 = 0.80;
const MEMORY_UNBLOCK_RATIO: f64 = 0.70;

#[derive(Debug, Clone, Serialize)]
pub struct ResourcePressureSnapshot {
    pub disk_usage_ratio: Option<f64>,
    pub disk_watermark: f64,
    pub process_rss_bytes: Option<u64>,
    pub max_memory_bytes: u64,
    pub backpressure_active: bool,
    pub reason: String,
}

/// Periodically checks BOTH filesystem utilization (`storage.disk_usage_watermark`) AND
/// process RSS memory (`node.max_memory_bytes` at 80%/70% hysteresis) and drives
/// AMQP `Connection.Blocked` and RocketMQ `SYSTEM_BUSY`.
pub fn spawn_resource_watchdog(
    data_dir: PathBuf,
    disk_watermark: f64,
    max_memory_bytes: u64,
    rmq: Option<Arc<RabbitMqBroker>>,
    rocket: Option<Arc<RocketMqBroker>>,
    snapshot: Arc<RwLock<ResourcePressureSnapshot>>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut currently_blocked = false;
        let disk_unblock = (disk_watermark - DISK_HYSTERESIS_MARGIN).max(0.0);

        loop {
            let dir_for_probe = data_dir.clone();
            let (disk_ratio, rss_bytes) = tokio::task::spawn_blocking(move || {
                (
                    probe_disk_usage_ratio(&dir_for_probe),
                    probe_process_rss_bytes(),
                )
            })
            .await
            .unwrap_or((None, None));

            let mem_ratio = rss_bytes.map(|rss| (rss as f64) / (max_memory_bytes.max(1) as f64));
            let disk_high = disk_ratio.is_some_and(|r| r >= disk_watermark);
            let mem_high = mem_ratio.is_some_and(|r| r >= MEMORY_BLOCK_RATIO);
            let disk_recovered = disk_ratio.is_none_or(|r| r <= disk_unblock);
            let mem_recovered = mem_ratio.is_none_or(|r| r <= MEMORY_UNBLOCK_RATIO);

            let mut active_reason = String::new();
            if !currently_blocked && (disk_high || mem_high) {
                currently_blocked = true;
                active_reason = if disk_high {
                    format!(
                        "disk watermark exceeded ({:.1}% >= {:.1}%)",
                        disk_ratio.unwrap_or(0.0) * 100.0,
                        disk_watermark * 100.0
                    )
                } else {
                    format!(
                        "memory watermark exceeded ({} / {} bytes, {:.1}% >= {:.0}%)",
                        rss_bytes.unwrap_or(0),
                        max_memory_bytes,
                        mem_ratio.unwrap_or(0.0) * 100.0,
                        MEMORY_BLOCK_RATIO * 100.0
                    )
                };
                warn!(reason = %active_reason, "activating broker backpressure");
                if let Some(b) = &rmq {
                    b.set_blocked(true, active_reason.clone());
                }
                if let Some(b) = &rocket {
                    b.set_system_busy(true);
                }
            } else if currently_blocked && disk_recovered && mem_recovered {
                currently_blocked = false;
                info!(
                    disk_ratio = ?disk_ratio,
                    rss_bytes = ?rss_bytes,
                    "resource utilization recovered, releasing broker backpressure"
                );
                if let Some(b) = &rmq {
                    b.set_blocked(false, "");
                }
                if let Some(b) = &rocket {
                    b.set_system_busy(false);
                }
            } else if currently_blocked {
                active_reason = snapshot.read().reason.clone();
            }

            {
                let mut guard = snapshot.write();
                guard.disk_usage_ratio = disk_ratio;
                guard.process_rss_bytes = rss_bytes;
                guard.backpressure_active = currently_blocked;
                guard.reason = active_reason;
            }

            tokio::select! {
                _ = tokio::time::sleep(WATCHDOG_INTERVAL) => {}
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

/// Safe, zero-`unsafe` POSIX filesystem usage probe using `df -kP <dir>`.
pub fn probe_disk_usage_ratio(path: &Path) -> Option<f64> {
    #[cfg(unix)]
    {
        let output = Command::new("df").arg("-kP").arg(path).output().ok()?;
        if !output.status.success() {
            return None;
        }
        let stdout = String::from_utf8(output.stdout).ok()?;
        let data_line = stdout.lines().nth(1)?;
        let cols: Vec<&str> = data_line.split_whitespace().collect();
        if cols.len() < 5 {
            return None;
        }
        let used: f64 = cols[2].parse().ok()?;
        let avail: f64 = cols[3].parse().ok()?;
        let total = used + avail;
        if total <= 0.0 {
            return None;
        }
        Some((used / total).clamp(0.0, 1.0))
    }

    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Safe, zero-`unsafe` cross-platform process RSS memory probe in bytes.
pub fn probe_process_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
                return kb.checked_mul(1024);
            }
        }
        None
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let pid = std::process::id().to_string();
        let output = Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let kb: u64 = String::from_utf8(output.stdout)
            .ok()?
            .trim()
            .parse()
            .ok()?;
        kb.checked_mul(1024)
    }

    #[cfg(not(unix))]
    {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{probe_disk_usage_ratio, probe_process_rss_bytes};

    #[test]
    fn probes_current_filesystem_and_process_rss() {
        let ratio = probe_disk_usage_ratio(Path::new(".")).expect("df -kP should succeed on unix");
        assert!((0.0..=1.0).contains(&ratio));
        let rss = probe_process_rss_bytes().expect("RSS probe should succeed on unix");
        assert!(rss > 0);
    }
}
