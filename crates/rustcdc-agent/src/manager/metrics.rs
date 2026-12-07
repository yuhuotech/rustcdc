#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "linux")]
use std::time::{Duration, Instant};
use sysinfo::System;

/// Parsed aggregate (`cpu `) counters from Linux `/proc/stat`.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LinuxCpuTimes {
    pub(super) user: u64,
    pub(super) nice: u64,
    pub(super) system: u64,
    pub(super) idle: u64,
    pub(super) iowait: u64,
    pub(super) irq: u64,
    pub(super) softirq: u64,
    pub(super) steal: u64,
}

impl LinuxCpuTimes {
    #[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
    pub(super) fn parse_proc_stat(content: &str) -> Option<Self> {
        let line = content.lines().find(|l| l.starts_with("cpu "))?;
        let mut parts = line.split_whitespace().skip(1);
        Some(Self {
            user: parts.next()?.parse().ok()?,
            nice: parts.next()?.parse().ok()?,
            system: parts.next()?.parse().ok()?,
            idle: parts.next()?.parse().ok()?,
            iowait: parts.next().and_then(|v| v.parse().ok()).unwrap_or(0),
            irq: parts.next().and_then(|v| v.parse().ok()).unwrap_or(0),
            softirq: parts.next().and_then(|v| v.parse().ok()).unwrap_or(0),
            steal: parts.next().and_then(|v| v.parse().ok()).unwrap_or(0),
        })
    }

    /// Computes aggregate multi-core CPU usage in `[0.0, 100.0]` using per-field
    /// `saturating_sub` deltas (matching `top` / `psutil`). Prevents Linux `NO_HZ_IDLE`
    /// non-monotonic `iowait`/`idle` jitter from collapsing the denominator to `<= 0`
    /// and emitting bogus `100.0%` spikes.
    #[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
    pub(super) fn usage_pct_since(&self, prev: &Self, min_total_ticks: u64) -> Option<f64> {
        let d_user = self.user.saturating_sub(prev.user);
        let d_nice = self.nice.saturating_sub(prev.nice);
        let d_system = self.system.saturating_sub(prev.system);
        let d_irq = self.irq.saturating_sub(prev.irq);
        let d_softirq = self.softirq.saturating_sub(prev.softirq);
        let d_steal = self.steal.saturating_sub(prev.steal);
        let d_idle = self.idle.saturating_sub(prev.idle);
        let d_iowait = self.iowait.saturating_sub(prev.iowait);

        let d_busy = d_user
            .saturating_add(d_nice)
            .saturating_add(d_system)
            .saturating_add(d_irq)
            .saturating_add(d_softirq)
            .saturating_add(d_steal);
        let d_total = d_busy.saturating_add(d_idle).saturating_add(d_iowait);
        if d_total == 0 || d_total < min_total_ticks {
            return None;
        }
        let pct = ((d_busy as f64) / (d_total as f64) * 100.0).clamp(0.0, 100.0);
        Some((pct * 10.0).round() / 10.0)
    }
}

pub(super) struct HostCpuSampler {
    #[cfg(target_os = "linux")]
    prev_linux: Option<(LinuxCpuTimes, Instant)>,
    #[cfg(not(target_os = "linux"))]
    warmed_up: bool,
    last_valid_pct: f64,
}

impl HostCpuSampler {
    pub(super) fn new(sys: &mut System) -> Self {
        #[cfg(target_os = "linux")]
        {
            let _ = sys;
            let initial = fs::read_to_string("/proc/stat")
                .ok()
                .and_then(|s| LinuxCpuTimes::parse_proc_stat(&s))
                .map(|t| (t, Instant::now()));
            Self {
                prev_linux: initial,
                last_valid_pct: 0.0,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            sys.refresh_cpu_usage();
            Self {
                warmed_up: false,
                last_valid_pct: 0.0,
            }
        }
    }

    pub(super) fn sample(&mut self, sys: &mut System) -> f64 {
        #[cfg(target_os = "linux")]
        {
            let _ = sys;
            let now = Instant::now();
            let Some(cur) = fs::read_to_string("/proc/stat")
                .ok()
                .and_then(|s| LinuxCpuTimes::parse_proc_stat(&s))
            else {
                return self.last_valid_pct;
            };
            if let Some((prev, prev_at)) = self.prev_linux {
                let elapsed = now.saturating_duration_since(prev_at);
                if elapsed >= Duration::from_secs(1) {
                    // At USER_HZ=100, even 1 core produces ~100 ticks/sec; require >=20 ticks/sec
                    // so stalled/jittered counter reads never produce spurious 100% spikes.
                    let min_ticks = (elapsed.as_secs_f64() * 20.0).floor().max(10.0) as u64;
                    if let Some(pct) = cur.usage_pct_since(&prev, min_ticks) {
                        self.last_valid_pct = pct;
                    }
                    self.prev_linux = Some((cur, now));
                }
            } else {
                self.prev_linux = Some((cur, now));
            }
            self.last_valid_pct
        }
        #[cfg(not(target_os = "linux"))]
        {
            if !self.warmed_up {
                self.warmed_up = true;
                return 0.0;
            }
            sys.refresh_cpu_usage();
            let pct = (sys.global_cpu_usage() as f64).clamp(0.0, 100.0);
            if pct.is_finite() {
                self.last_valid_pct = (pct * 10.0).round() / 10.0;
            }
            self.last_valid_pct
        }
    }
}

pub(super) fn detect_local_ip() -> Option<String> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    Some(sock.local_addr().ok()?.ip().to_string())
}
