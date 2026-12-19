use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bro_core::broker::sys_topics::BrokerStats;
use serde::{Deserialize, Serialize};

pub const HISTORY_LEN: usize = 60;

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct TelemetrySnapshot {
    pub clients_now: usize,
    pub clients_max: usize,
    pub clients_total: u64,
    pub msgs_in: u64,
    pub msgs_out: u64,
    pub publish_in: u64,
    pub publish_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub broker_uptime_secs: u64,
    pub process_uptime_secs: u64,
    pub os_uptime_secs: u64,
    pub in_per_sec: f64,
    pub out_per_sec: f64,
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,
    pub sys_cpu_pct: f64,
    pub proc_cpu_pct: f64,
    pub ram_used_mb: u64,
    pub ram_total_mb: u64,
    pub proc_ram_mb: u64,
    pub cpu_history: Vec<u64>,
    pub ram_history: Vec<u64>,
    pub msg_rate_history: Vec<u64>,
    pub net_rate_history: Vec<u64>,
}

pub struct MetricsCollector {
    process_start: Instant,
    last_sample: Instant,
    prev_msgs_in: u64,
    prev_msgs_out: u64,
    prev_bytes_in: u64,
    prev_bytes_out: u64,
    prev_sys_cpu: Option<(u64, u64)>,
    prev_proc_ticks: Option<u64>,
    cpu_history: VecDeque<u64>,
    ram_history: VecDeque<u64>,
    msg_rate_history: VecDeque<u64>,
    net_rate_history: VecDeque<u64>,
    pub latest: TelemetrySnapshot,
}

impl MetricsCollector {
    pub fn new() -> Self {
        let now = Instant::now();
        Self {
            process_start: now,
            last_sample: now - Duration::from_secs(2),
            prev_msgs_in: 0,
            prev_msgs_out: 0,
            prev_bytes_in: 0,
            prev_bytes_out: 0,
            prev_sys_cpu: read_sys_cpu_times(),
            prev_proc_ticks: read_proc_cpu_ticks(),
            cpu_history: VecDeque::with_capacity(HISTORY_LEN),
            ram_history: VecDeque::with_capacity(HISTORY_LEN),
            msg_rate_history: VecDeque::with_capacity(HISTORY_LEN),
            net_rate_history: VecDeque::with_capacity(HISTORY_LEN),
            latest: TelemetrySnapshot::default(),
        }
    }

    pub fn sample(&mut self, stats: Option<&BrokerStats>) -> TelemetrySnapshot {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_sample);
        if elapsed < Duration::from_millis(800) {
            return self.latest.clone();
        }
        let dt = elapsed.as_secs_f64().max(0.1);
        self.last_sample = now;

        let (
            clients_now,
            clients_max,
            clients_total,
            msgs_in,
            msgs_out,
            publish_in,
            publish_out,
            bytes_in,
            bytes_out,
            broker_uptime_secs,
        ) = if let Some(s) = stats {
            (
                s.clients_connected.load(Ordering::Relaxed),
                s.clients_maximum.load(Ordering::Relaxed),
                s.clients_total.load(Ordering::Relaxed),
                s.messages_received.load(Ordering::Relaxed),
                s.messages_sent.load(Ordering::Relaxed),
                s.publish_received.load(Ordering::Relaxed),
                s.publish_sent.load(Ordering::Relaxed),
                s.bytes_received.load(Ordering::Relaxed),
                s.bytes_sent.load(Ordering::Relaxed),
                s.uptime_seconds(),
            )
        } else {
            (0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
        };

        let (in_ps, out_ps, bin_ps, bout_ps) = if stats.is_some() {
            let in_r = msgs_in.saturating_sub(self.prev_msgs_in) as f64 / dt;
            let out_r = msgs_out.saturating_sub(self.prev_msgs_out) as f64 / dt;
            let bin_r = bytes_in.saturating_sub(self.prev_bytes_in) as f64 / dt;
            let bout_r = bytes_out.saturating_sub(self.prev_bytes_out) as f64 / dt;
            self.prev_msgs_in = msgs_in;
            self.prev_msgs_out = msgs_out;
            self.prev_bytes_in = bytes_in;
            self.prev_bytes_out = bytes_out;
            (in_r, out_r, bin_r, bout_r)
        } else {
            self.prev_msgs_in = 0;
            self.prev_msgs_out = 0;
            self.prev_bytes_in = 0;
            self.prev_bytes_out = 0;
            (0.0, 0.0, 0.0, 0.0)
        };

        let (sys_cpu_pct, proc_cpu_pct) = self.sample_cpu();
        let (ram_used_mb, ram_total_mb) = read_sys_ram_mb();
        let proc_ram_mb = read_proc_rss_mb();
        let ram_pct = if ram_total_mb > 0 {
            ((ram_used_mb as f64 / ram_total_mb as f64) * 100.0).round() as u64
        } else {
            0
        };

        push_ring(
            &mut self.cpu_history,
            sys_cpu_pct.round().clamp(0.0, 100.0) as u64,
        );
        push_ring(&mut self.ram_history, ram_pct.min(100));
        push_ring(&mut self.msg_rate_history, (in_ps + out_ps).round() as u64);
        push_ring(
            &mut self.net_rate_history,
            ((bin_ps + bout_ps) / 1024.0).round() as u64,
        );

        let snap = TelemetrySnapshot {
            clients_now,
            clients_max,
            clients_total,
            msgs_in,
            msgs_out,
            publish_in,
            publish_out,
            bytes_in,
            bytes_out,
            broker_uptime_secs,
            process_uptime_secs: self.process_start.elapsed().as_secs(),
            os_uptime_secs: read_os_uptime_secs(),
            in_per_sec: in_ps,
            out_per_sec: out_ps,
            bytes_in_per_sec: bin_ps,
            bytes_out_per_sec: bout_ps,
            sys_cpu_pct,
            proc_cpu_pct,
            ram_used_mb,
            ram_total_mb,
            proc_ram_mb,
            cpu_history: self.cpu_history.iter().copied().collect(),
            ram_history: self.ram_history.iter().copied().collect(),
            msg_rate_history: self.msg_rate_history.iter().copied().collect(),
            net_rate_history: self.net_rate_history.iter().copied().collect(),
        };
        self.latest = snap.clone();
        snap
    }

    fn sample_cpu(&mut self) -> (f64, f64) {
        let cur_sys = read_sys_cpu_times();
        let cur_proc = read_proc_cpu_ticks();
        let mut sys_pct = 0.0;
        let mut proc_pct = 0.0;

        if let (Some((prev_idle, prev_total)), Some((cur_idle, cur_total))) =
            (self.prev_sys_cpu, cur_sys)
        {
            let d_total = cur_total.saturating_sub(prev_total);
            let d_idle = cur_idle.saturating_sub(prev_idle);
            if d_total > 0 {
                sys_pct = ((d_total.saturating_sub(d_idle)) as f64 / d_total as f64) * 100.0;
                if let (Some(pt0), Some(pt1)) = (self.prev_proc_ticks, cur_proc) {
                    let d_proc = pt1.saturating_sub(pt0);
                    let cpus = std::thread::available_parallelism()
                        .map(|n| n.get() as f64)
                        .unwrap_or(1.0);
                    proc_pct =
                        ((d_proc as f64 / d_total as f64) * 100.0 * cpus).clamp(0.0, 100.0 * cpus);
                }
            }
        }
        self.prev_sys_cpu = cur_sys;
        self.prev_proc_ticks = cur_proc;
        (sys_pct, proc_pct)
    }
}

fn push_ring(ring: &mut VecDeque<u64>, val: u64) {
    if ring.len() >= HISTORY_LEN {
        ring.pop_front();
    }
    ring.push_back(val);
}

#[cfg(target_os = "linux")]
fn read_sys_cpu_times() -> Option<(u64, u64)> {
    let raw = std::fs::read_to_string("/proc/stat").ok()?;
    let line = raw.lines().next()?;
    let mut parts = line.split_whitespace();
    if parts.next()? != "cpu" {
        return None;
    }
    let vals: Vec<u64> = parts.filter_map(|p| p.parse::<u64>().ok()).collect();
    if vals.len() < 4 {
        return None;
    }
    let idle = vals[3].saturating_add(*vals.get(4).unwrap_or(&0));
    let total: u64 = vals.iter().sum();
    Some((idle, total))
}

#[cfg(not(target_os = "linux"))]
fn read_sys_cpu_times() -> Option<(u64, u64)> {
    None
}

#[cfg(target_os = "linux")]
fn read_proc_cpu_ticks() -> Option<u64> {
    let raw = std::fs::read_to_string("/proc/self/stat").ok()?;
    let rparen = raw.rfind(')')?;
    let after = raw.get(rparen + 2..)?;
    let fields: Vec<&str> = after.split_whitespace().collect();
    // utime (idx 11 after ')') + stime (idx 12 after ')')
    let utime = fields.get(11)?.parse::<u64>().ok()?;
    let stime = fields.get(12)?.parse::<u64>().ok()?;
    Some(utime.saturating_add(stime))
}

#[cfg(not(target_os = "linux"))]
fn read_proc_cpu_ticks() -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
fn read_sys_ram_mb() -> (u64, u64) {
    let Ok(raw) = std::fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
    let mut total_kb = 0u64;
    let mut avail_kb = 0u64;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total_kb = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail_kb = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
        }
    }
    let used_mb = total_kb.saturating_sub(avail_kb) / 1024;
    let total_mb = total_kb / 1024;
    (used_mb, total_mb)
}

#[cfg(not(target_os = "linux"))]
fn read_sys_ram_mb() -> (u64, u64) {
    (0, 0)
}

#[cfg(target_os = "linux")]
fn read_proc_rss_mb() -> u64 {
    let Ok(raw) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            return kb / 1024;
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
fn read_proc_rss_mb() -> u64 {
    0
}

#[cfg(target_os = "linux")]
fn read_os_uptime_secs() -> u64 {
    let Ok(raw) = std::fs::read_to_string("/proc/uptime") else {
        return 0;
    };
    raw.split_whitespace()
        .next()
        .and_then(|s| s.parse::<f64>().ok())
        .map(|v| v as u64)
        .unwrap_or(0)
}

#[cfg(not(target_os = "linux"))]
fn read_os_uptime_secs() -> u64 {
    0
}
