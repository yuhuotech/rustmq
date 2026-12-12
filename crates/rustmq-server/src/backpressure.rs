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

/// Pure fail-safe hysteresis state machine for disk and memory backpressure.
/// Once a dimension triggers backpressure, a failed probe (`None`) NEVER clears it —
/// recovery requires an explicit measurement at or below the unblock watermark.
#[derive(Debug, Default)]
struct BackpressureState {
    disk_blocked: bool,
    mem_blocked: bool,
    reason: String,
}

impl BackpressureState {
    fn is_blocked(&self) -> bool {
        self.disk_blocked || self.mem_blocked
    }

    fn update(
        &mut self,
        disk_ratio: Option<f64>,
        disk_watermark: f64,
        rss_bytes: Option<u64>,
        max_memory_bytes: u64,
    ) -> Option<bool> {
        let was_blocked = self.is_blocked();
        let disk_unblock = (disk_watermark - DISK_HYSTERESIS_MARGIN).max(0.0);
        let mem_ratio = rss_bytes.map(|rss| (rss as f64) / (max_memory_bytes.max(1) as f64));

        if let Some(r) = disk_ratio {
            if r >= disk_watermark {
                self.disk_blocked = true;
            } else if r <= disk_unblock {
                self.disk_blocked = false;
            }
        }
        if let Some(r) = mem_ratio {
            if r >= MEMORY_BLOCK_RATIO {
                self.mem_blocked = true;
            } else if r <= MEMORY_UNBLOCK_RATIO {
                self.mem_blocked = false;
            }
        }

        let now_blocked = self.is_blocked();
        if now_blocked {
            if !was_blocked {
                self.reason = if self.disk_blocked {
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
            }
        } else {
            self.reason.clear();
        }

        if now_blocked != was_blocked {
            Some(now_blocked)
        } else {
            None
        }
    }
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
        let mut state = BackpressureState::default();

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

            match state.update(disk_ratio, disk_watermark, rss_bytes, max_memory_bytes) {
                Some(true) => {
                    warn!(reason = %state.reason, "activating broker backpressure");
                    if let Some(b) = &rmq {
                        b.set_blocked(true, state.reason.clone());
                    }
                    if let Some(b) = &rocket {
                        b.set_system_busy(true);
                    }
                }
                Some(false) => {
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
                }
                None => {}
            }

            {
                let mut guard = snapshot.write();
                guard.disk_usage_ratio = disk_ratio;
                guard.process_rss_bytes = rss_bytes;
                guard.backpressure_active = state.is_blocked();
                guard.reason = state.reason.clone();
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

/// Safe, zero-`unsafe` POSIX filesystem usage probe using `df -kP -- <dir>`.
pub fn probe_disk_usage_ratio(path: &Path) -> Option<f64> {
    #[cfg(unix)]
    {
        let output = Command::new("df")
            .arg("-kP")
            .arg("--")
            .arg(path)
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let stdout = String::from_utf8(output.stdout).ok()?;
        parse_df_k_p_output(&stdout)
    }

    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Parses POSIX `df -kP` output robustly even when filesystem names or mountpoints contain spaces.
fn parse_df_k_p_output(stdout: &str) -> Option<f64> {
    let data_line = stdout.lines().nth(1)?;
    let cols: Vec<&str> = data_line.split_whitespace().collect();
    // Anchor on the `Capacity` column (`NN%`) so spaces in Filesystem or Mounted-on never shift indices:
    // `... <1024-blocks> <Used> <Available> <Capacity%> <Mounted on...>`
    let cap_idx = cols.iter().rposition(|c| {
        c.strip_suffix('%')
            .is_some_and(|pct| !pct.is_empty() && pct.parse::<f64>().is_ok())
    })?;
    if cap_idx < 3 {
        return None;
    }
    let used: f64 = cols[cap_idx - 2].parse().ok()?;
    let avail: f64 = cols[cap_idx - 1].parse().ok()?;
    let total = used + avail;
    if !(total.is_finite() && total > 0.0) {
        return None;
    }
    Some((used / total).clamp(0.0, 1.0))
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

    use super::{
        BackpressureState, parse_df_k_p_output, probe_disk_usage_ratio, probe_process_rss_bytes,
    };

    #[test]
    fn probes_current_filesystem_and_process_rss() {
        let ratio = probe_disk_usage_ratio(Path::new(".")).expect("df -kP should succeed on unix");
        assert!((0.0..=1.0).contains(&ratio));
        let rss = probe_process_rss_bytes().expect("RSS probe should succeed on unix");
        assert!(rss > 0);
    }

    #[test]
    fn probe_failure_never_releases_active_backpressure() {
        let mut st = BackpressureState::default();
        // Trigger memory backpressure (>= 80%).
        assert_eq!(st.update(Some(0.40), 0.85, Some(850), 1000), Some(true));
        assert!(st.is_blocked());

        // Subsequent probe failure (None due to OOM/FD exhaustion) MUST NOT unblock!
        assert_eq!(st.update(None, 0.85, None, 1000), None);
        assert!(st.is_blocked());

        // Still inside hysteresis band (75% > 70%) -> stays blocked.
        assert_eq!(st.update(Some(0.40), 0.85, Some(750), 1000), None);
        assert!(st.is_blocked());

        // Explicit drop below unblock threshold (65% <= 70%) -> releases cleanly.
        assert_eq!(st.update(Some(0.40), 0.85, Some(650), 1000), Some(false));
        assert!(!st.is_blocked());
    }

    #[test]
    fn df_parser_handles_spaces_in_filesystem_and_mountpoint() {
        let sample = "\
Filesystem     1024-blocks      Used Available Capacity Mounted on
map auto_home     1000000    750000    250000      75% /Volumes/My Data Disk
";
        let ratio = parse_df_k_p_output(sample).expect("must parse df -kP with spaces");
        assert!((ratio - 0.75).abs() < 1e-6);
    }
}
