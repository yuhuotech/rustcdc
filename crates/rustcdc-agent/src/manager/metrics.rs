use std::collections::{HashMap, HashSet};
#[cfg(target_os = "linux")]
use std::fs;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
#[cfg(target_os = "linux")]
use std::time::{Duration, Instant};
#[cfg(not(target_os = "linux"))]
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate};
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

/// Parses `(utime + stime, starttime)` clock ticks from Linux `/proc/<pid>/stat`,
/// safely handling process `comm` names containing spaces or parentheses.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(super) fn parse_linux_proc_stat_ticks(content: &str) -> Option<(u64, u64)> {
    let after_comm = content.rfind(')')?;
    let rest = content.get(after_comm + 1..)?;
    let mut fields = rest.split_whitespace();
    // Fields after `(comm)`: 0=state(3), ..., 11=utime(14), 12=stime(15), ..., 19=starttime(22)
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    let starttime: u64 = fields.nth(6)?.parse().ok()?;
    Some((utime.saturating_add(stime), starttime))
}

/// Parses resident RSS in MiB from Linux `/proc/<pid>/statm` (`size resident ...`).
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(super) fn parse_linux_proc_statm_rss_mb(content: &str, page_size: u64) -> Option<f64> {
    let resident_pages: u64 = content.split_whitespace().nth(1)?.parse().ok()?;
    let bytes = resident_pages.saturating_mul(page_size);
    Some((bytes as f64) / (1024.0 * 1024.0))
}

/// Computes single-process CPU percentage (100% = 1 full core) from `/proc/<pid>/stat` tick deltas.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(super) fn compute_linux_proc_cpu_pct(
    prev_ticks: u64,
    prev_starttime: u64,
    cur_ticks: u64,
    cur_starttime: u64,
    elapsed_secs: f64,
    clk_tck: u64,
) -> Option<f64> {
    if cur_starttime != prev_starttime || clk_tck == 0 || !elapsed_secs.is_finite() || elapsed_secs < 0.1 {
        return None;
    }
    let delta_ticks = cur_ticks.saturating_sub(prev_ticks) as f64;
    let cpu_secs = delta_ticks / (clk_tck as f64);
    let pct = (cpu_secs / elapsed_secs) * 100.0;
    if !pct.is_finite() || pct < 0.0 {
        return None;
    }
    Some((pct * 10.0).round() / 10.0)
}

#[cfg(target_os = "linux")]
fn linux_clk_tck() -> u64 {
    const SC_CLK_TCK: i32 = 2;
    extern "C" {
        fn sysconf(name: i32) -> isize;
    }
    // SAFETY: POSIX sysconf(_SC_CLK_TCK) is thread-safe and has no pointer arguments.
    let val = unsafe { sysconf(SC_CLK_TCK) };
    if (1..=10_000).contains(&val) {
        val as u64
    } else {
        100
    }
}

#[cfg(target_os = "linux")]
fn linux_page_size() -> u64 {
    const SC_PAGESIZE: i32 = 30;
    extern "C" {
        fn sysconf(name: i32) -> isize;
    }
    // SAFETY: POSIX sysconf(_SC_PAGESIZE) is thread-safe and has no pointer arguments.
    let val = unsafe { sysconf(SC_PAGESIZE) };
    if (4096..=1_048_576).contains(&val) {
        let u = val as u64;
        if u.is_power_of_two() {
            return u;
        }
    }
    4096
}

/// Computes the PIDs to pass to `sysinfo::ProcessesToUpdate::Some` on non-Linux hosts so
/// recently exited PIDs are inspected once (and evicted by `remove_dead_processes=true`).
#[cfg_attr(target_os = "linux", allow(dead_code))]
pub(super) fn compute_sysinfo_update_pids(
    prev_tracked: &HashSet<u32>,
    active_pids: &[u32],
) -> Vec<u32> {
    let active_set: HashSet<u32> = active_pids.iter().copied().collect();
    let mut combined: Vec<u32> = active_pids.to_vec();
    for &old_pid in prev_tracked {
        if !active_set.contains(&old_pid) {
            combined.push(old_pid);
        }
    }
    combined
}

/// Samples per-worker `(rss_mb, cpu_pct)` without leaking dead PIDs in `sysinfo::System`
/// and without relying on `sysinfo`'s global CPU refresh on Linux (AGT-11).
pub(super) struct WorkerProcessSampler {
    #[cfg(target_os = "linux")]
    prev_proc_ticks: HashMap<u32, (u64, u64, Instant, f64)>,
    #[cfg(target_os = "linux")]
    clk_tck: u64,
    #[cfg(target_os = "linux")]
    page_size: u64,
    #[cfg(not(target_os = "linux"))]
    tracked_pids: HashSet<u32>,
}

impl WorkerProcessSampler {
    pub(super) fn new() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self {
                prev_proc_ticks: HashMap::new(),
                clk_tck: linux_clk_tck(),
                page_size: linux_page_size(),
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            Self {
                tracked_pids: HashSet::new(),
            }
        }
    }

    pub(super) fn sample(
        &mut self,
        sys: &mut System,
        active_pids: &[u32],
    ) -> HashMap<u32, (f64, f64)> {
        let mut out = HashMap::with_capacity(active_pids.len());
        #[cfg(target_os = "linux")]
        {
            let _ = sys;
            let active_set: HashSet<u32> = active_pids.iter().copied().collect();
            self.prev_proc_ticks.retain(|pid, _| active_set.contains(pid));
            let now = Instant::now();
            for &pid in active_pids {
                let rss_mb = fs::read_to_string(format!("/proc/{}/statm", pid))
                    .ok()
                    .and_then(|s| parse_linux_proc_statm_rss_mb(&s, self.page_size))
                    .unwrap_or(0.0);
                let cpu_pct = if let Some((cur_ticks, cur_start)) =
                    fs::read_to_string(format!("/proc/{}/stat", pid))
                        .ok()
                        .and_then(|s| parse_linux_proc_stat_ticks(&s))
                {
                    if let Some((prev_ticks, prev_start, prev_at, last_pct)) =
                        self.prev_proc_ticks.get(&pid).copied()
                    {
                        let elapsed = now.saturating_duration_since(prev_at).as_secs_f64();
                        if cur_start != prev_start {
                            self.prev_proc_ticks.insert(pid, (cur_ticks, cur_start, now, 0.0));
                            0.0
                        } else if let Some(pct) = compute_linux_proc_cpu_pct(
                            prev_ticks,
                            prev_start,
                            cur_ticks,
                            cur_start,
                            elapsed,
                            self.clk_tck,
                        ) {
                            self.prev_proc_ticks.insert(pid, (cur_ticks, cur_start, now, pct));
                            pct
                        } else {
                            last_pct
                        }
                    } else {
                        self.prev_proc_ticks.insert(pid, (cur_ticks, cur_start, now, 0.0));
                        0.0
                    }
                } else {
                    0.0
                };
                out.insert(pid, (rss_mb, cpu_pct));
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let update_u32s = compute_sysinfo_update_pids(&self.tracked_pids, active_pids);
            if !update_u32s.is_empty() {
                let pids: Vec<Pid> = update_u32s.into_iter().map(Pid::from_u32).collect();
                sys.refresh_processes_specifics(
                    ProcessesToUpdate::Some(&pids),
                    true,
                    ProcessRefreshKind::new().with_cpu().with_memory(),
                );
            }
            self.tracked_pids = active_pids.iter().copied().collect();
            for &pid in active_pids {
                let pair = sys
                    .process(Pid::from_u32(pid))
                    .map(|p| (p.memory() as f64 / (1024.0 * 1024.0), p.cpu_usage() as f64))
                    .unwrap_or((0.0, 0.0));
                out.insert(pid, pair);
            }
        }
        out
    }
}

/// Extracts `host:port` from a control-plane HTTP(S) URL for UDP route probing.
pub(super) fn extract_probe_addr(api_url: &str) -> Option<String> {
    let trimmed = api_url.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (default_port, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (443u16, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (80u16, r)
    } else {
        (80u16, trimmed)
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("").trim();
    if authority.is_empty() {
        return None;
    }
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority);
    if host_port.is_empty() {
        return None;
    }
    if host_port.starts_with('[') {
        let end = host_port.find(']')?;
        let host = &host_port[..=end];
        let after = &host_port[end + 1..];
        if after.is_empty() {
            return Some(format!("{}:{}", host, default_port));
        }
        let port_str = after.strip_prefix(':')?;
        let port: u16 = port_str.parse().ok()?;
        return Some(format!("{}:{}", host, port));
    }
    if let Some((host, port_str)) = host_port.rsplit_once(':') {
        if !host.is_empty() {
            if let Ok(port) = port_str.parse::<u16>() {
                return Some(format!("{}:{}", host, port));
            }
        }
    }
    Some(format!("{}:{}", host_port, default_port))
}

fn probe_udp_local_ip(target: &str) -> Option<String> {
    let addrs = target.to_socket_addrs().ok()?;
    for addr in addrs {
        let bind_addr = match addr {
            SocketAddr::V4(_) => "0.0.0.0:0",
            SocketAddr::V6(_) => "[::]:0",
        };
        if let Ok(sock) = UdpSocket::bind(bind_addr) {
            if sock.connect(addr).is_ok() {
                if let Ok(local) = sock.local_addr() {
                    let ip = local.ip();
                    if !ip.is_unspecified() {
                        return Some(ip.to_string());
                    }
                }
            }
        }
    }
    None
}

/// Detects local routable IP by probing the control-plane `host:port` first (so air-gapped
/// intranets with no default internet route resolve accurately), falling back to `8.8.8.8:80`.
pub(super) fn detect_local_ip(api_url: Option<&str>) -> Option<String> {
    if let Some(target) = api_url.and_then(extract_probe_addr) {
        if let Some(ip) = probe_udp_local_ip(&target) {
            return Some(ip);
        }
    }
    probe_udp_local_ip("8.8.8.8:80")
}
