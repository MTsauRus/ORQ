//! `process_*` / `system_*` gauges like Micrometer's ProcessorMetrics · UptimeMetrics · FileDescriptorMetrics.
//! CPU and file counts come from `/proc` (Linux containers); elsewhere only uptime · start time · cpu count exist.

use std::sync::{Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::{gauge, Gauge};

struct State {
    cpu_usage: Gauge,
    system_cpu_usage: Gauge,
    open_files: Gauge,
    max_files: Gauge,
    last: Mutex<Option<Sample>>,
}

#[derive(Clone, Copy)]
struct Sample {
    at: Instant,
    process_ticks: u64,
    system_busy: u64,
    system_total: u64,
}

fn state() -> &'static State {
    static S: OnceLock<State> = OnceLock::new();
    S.get_or_init(|| {
        let started = Instant::now();
        let start_epoch = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0);
        gauge("process_uptime_seconds", "The uptime of the process", &[]).with_fn(&[], move || started.elapsed().as_secs_f64());
        gauge("process_start_time_seconds", "Start time of the process since unix epoch", &[]).with_fn(&[], move || start_epoch);
        gauge("system_cpu_count", "The number of processors available", &[]).with_fn(&[], || cpu_count() as f64);
        let cpu_usage = gauge("process_cpu_usage", "The recent cpu usage for the process (0..1 of all cpus)", &[]).with(&[]);
        let system_cpu_usage = gauge("system_cpu_usage", "The recent cpu usage of the whole system (0..1)", &[]).with(&[]);
        let open_files = gauge("process_files_open_files", "The open file descriptor count", &[]).with(&[]);
        let max_files = gauge("process_files_max_files", "The maximum file descriptor count", &[]).with(&[]);
        for g in [&cpu_usage, &system_cpu_usage, &open_files, &max_files] {
            g.set(f64::NAN);
        }
        State { cpu_usage, system_cpu_usage, open_files, max_files, last: Mutex::new(None) }
    })
}

/// Registers the gauges (call once at startup so the first scrape already lists them).
pub fn init() {
    state();
}

fn cpu_count() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
}

/// Clock ticks per second of /proc/self/stat (CLK_TCK); 100 on every Linux we run.
const CLK_TCK: f64 = 100.0;

fn read_proc() -> Option<Sample> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // Fields after the ")" of comm: state(3) … utime(14) stime(15).
    let rest = &stat[stat.rfind(')')? + 2..];
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    let cpu = std::fs::read_to_string("/proc/stat").ok()?;
    let first = cpu.lines().next()?;
    let nums: Vec<u64> = first.split_whitespace().skip(1).filter_map(|v| v.parse().ok()).collect();
    let total: u64 = nums.iter().sum();
    let idle = nums.get(3).copied().unwrap_or(0) + nums.get(4).copied().unwrap_or(0);
    Some(Sample { at: Instant::now(), process_ticks: utime + stime, system_busy: total - idle, system_total: total })
}

fn read_files() -> Option<(f64, f64)> {
    let open = std::fs::read_dir("/proc/self/fd").ok()?.count() as f64;
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    let max = limits
        .lines()
        .find(|l| l.starts_with("Max open files"))
        .and_then(|l| l.split_whitespace().nth(3))
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(f64::NAN);
    Some((open, max))
}

/// Called on each scrape: CPU usage is the ratio since the previous scrape (like Micrometer's "recent" usage).
pub fn sample() {
    let s = state();
    if let Some(now) = read_proc() {
        let mut last = s.last.lock().unwrap();
        if let Some(prev) = *last {
            let wall = now.at.duration_since(prev.at).as_secs_f64();
            if wall > 0.0 {
                let process = (now.process_ticks.saturating_sub(prev.process_ticks)) as f64 / CLK_TCK;
                s.cpu_usage.set((process / wall / cpu_count() as f64).clamp(0.0, 1.0));
            }
            let total = now.system_total.saturating_sub(prev.system_total);
            if total > 0 {
                s.system_cpu_usage.set(now.system_busy.saturating_sub(prev.system_busy) as f64 / total as f64);
            }
        }
        *last = Some(now);
    }
    if let Some((open, max)) = read_files() {
        s.open_files.set(open);
        s.max_files.set(max);
    }
}
