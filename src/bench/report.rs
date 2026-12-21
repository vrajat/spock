//! What every phase file carries: goals, request counts, host, commit, peak RSS, atomic writes.

use std::path::Path;

use serde_json::{Value, json};

use crate::Result;
use crate::index::cache::CacheStats;
use crate::storage::{Counts, Kind};

/// The git commit this binary was built from, or "unknown".
pub fn git_commit() -> &'static str {
    option_env!("SPOCK_GIT_COMMIT").unwrap_or("unknown")
}

/// Block-cache counters as JSON. The one place that names `CacheStats` fields; extend it when
/// the struct grows (or serialize it directly).
pub fn cache_json(s: &CacheStats) -> Value {
    serde_json::to_value(s).unwrap_or(Value::Null)
}

/// Counters accumulated between two readings of the same cache: every numeric field, at any
/// depth (the counters are grouped by cache class).
pub fn cache_delta(after: &CacheStats, before: &CacheStats) -> Value {
    fn delta(a: Value, b: &Value) -> Value {
        match a {
            Value::Object(a) => Value::Object(
                a.into_iter()
                    .map(|(k, v)| {
                        let d = delta(v, &b[&k]);
                        (k, d)
                    })
                    .collect(),
            ),
            Value::Number(n) => {
                let now = n.as_u64().unwrap_or(0);
                json!(now.saturating_sub(b.as_u64().unwrap_or(0)))
            }
            other => other,
        }
    }
    delta(cache_json(after), &cache_json(before))
}

/// The stack description written by `minio-up.sh` (`SPOCK_BENCH_STACK`, default
/// `target/bench-tools/stack.json`), or null when absent or unreadable.
pub fn stack_info() -> Value {
    let path = std::env::var("SPOCK_BENCH_STACK")
        .unwrap_or_else(|_| "target/bench-tools/stack.json".into());
    std::fs::read(&path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or(Value::Null)
}

fn kind_name(k: Kind) -> &'static str {
    match k {
        Kind::Get => "get",
        Kind::RangeGet => "range_get",
        Kind::Put => "put",
        Kind::List => "list",
        Kind::Delete => "delete",
        Kind::Head => "head",
    }
}

/// Rounds, requests, bytes by kind and retried requests of a counter delta.
pub fn io_json(c: &Counts) -> Value {
    let mut requests = serde_json::Map::new();
    let mut bytes = serde_json::Map::new();
    for k in Kind::ALL {
        requests.insert(kind_name(k).into(), json!(c.requests(k)));
        bytes.insert(kind_name(k).into(), json!(c.bytes(k)));
    }
    requests.insert("total".into(), json!(c.total_requests()));
    json!({
        "rounds": c.rounds(),
        "requests": requests,
        "bytes": bytes,
        "bytes_read": bytes_read(c),
        "bytes_written": c.bytes(Kind::Put),
        "retries": c.retries(),
    })
}

/// Requests billed like GETs (GET, ranged GET, HEAD).
pub fn gets(c: &Counts) -> u64 {
    c.requests(Kind::Get) + c.requests(Kind::RangeGet) + c.requests(Kind::Head)
}

/// Bytes moved by GETs.
pub fn bytes_read(c: &Counts) -> u64 {
    c.bytes(Kind::Get) + c.bytes(Kind::RangeGet)
}

/// A goal: `value` against `target`; `met` is null for goals that are only measured.
pub fn goal(id: &str, value: f64, target: Value, met: Option<bool>) -> Value {
    json!({"id": id, "value": value, "target": target, "met": met})
}

/// Met when `value <= target`.
pub fn goal_le(id: &str, value: f64, target: f64) -> Value {
    goal(
        id,
        value,
        json!(format!("<= {target}")),
        Some(value <= target),
    )
}

/// Met when `value < target`.
pub fn goal_lt(id: &str, value: f64, target: f64) -> Value {
    goal(
        id,
        value,
        json!(format!("< {target}")),
        Some(value < target),
    )
}

/// Met when `value >= target`.
pub fn goal_ge(id: &str, value: f64, target: f64) -> Value {
    goal(
        id,
        value,
        json!(format!(">= {target}")),
        Some(value >= target),
    )
}

/// A goal that has no pass/fail target.
pub fn goal_measured(id: &str, value: f64) -> Value {
    goal(id, value, json!("measured"), None)
}

/// Peak resident set size of this process in bytes (0 if unknown).
pub fn peak_rss_bytes() -> u64 {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a valid, writable rusage.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return 0;
    }
    let max = usage.ru_maxrss.max(0) as u64;
    // macOS reports bytes, Linux kilobytes.
    if cfg!(target_os = "macos") {
        max
    } else {
        max * 1024
    }
}

/// Memory this process really holds: macOS `phys_footprint` (what Activity Monitor and the
/// jetsam limits count: dirty and compressed pages, not clean file-backed pages), Linux
/// `RssAnon` (anonymous pages: the heap and anonymous mappings, not file-backed pages such as
/// mapped Tantivy files and the page cache). `peak_rss_bytes` also counts file-backed pages
/// the OS can drop, so it overstates what a memory limit would see.
pub fn held_bytes() -> u64 {
    held_now()
}

/// Highest `held_bytes` so far: macOS keeps the peak itself (`ri_lifetime_max_phys_footprint`);
/// on Linux `RssAnon` has no kernel peak, so a sampler thread (`start_sampler`) records it.
pub fn peak_held_bytes() -> u64 {
    peak_held()
}

/// What `held_bytes` measures, for the report.
pub fn held_measure() -> &'static str {
    if cfg!(target_os = "macos") {
        "phys_footprint"
    } else {
        "rss_anon"
    }
}

/// Starts the background sampler of `held_bytes` (Linux; a no-op on macOS). Call once, early.
pub fn start_sampler() {
    #[cfg(target_os = "linux")]
    {
        use std::sync::Once;
        static START: Once = Once::new();
        START.call_once(|| {
            let _ = std::thread::Builder::new()
                .name("held-sampler".into())
                .spawn(|| {
                    loop {
                        sampled_peak().fetch_max(held_now(), std::sync::atomic::Ordering::Relaxed);
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                });
        });
    }
}

#[cfg(target_os = "linux")]
fn sampled_peak() -> &'static std::sync::atomic::AtomicU64 {
    static PEAK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    &PEAK
}

#[cfg(target_os = "macos")]
fn rusage_v4() -> Option<libc::rusage_info_v4> {
    let mut info: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
    // SAFETY: `info` is a valid, writable rusage_info_v4; the pointer cast is the API's contract.
    let rc = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            (&mut info as *mut libc::rusage_info_v4).cast(),
        )
    };
    (rc == 0).then_some(info)
}

#[cfg(target_os = "macos")]
fn held_now() -> u64 {
    rusage_v4().map_or(0, |i| i.ri_phys_footprint)
}

#[cfg(target_os = "macos")]
fn peak_held() -> u64 {
    rusage_v4().map_or(0, |i| i.ri_lifetime_max_phys_footprint)
}

#[cfg(not(target_os = "macos"))]
fn held_now() -> u64 {
    status_kb("RssAnon:") * 1024
}

#[cfg(not(target_os = "macos"))]
fn peak_held() -> u64 {
    #[cfg(target_os = "linux")]
    {
        sampled_peak()
            .fetch_max(held_now(), std::sync::atomic::Ordering::Relaxed)
            .max(held_now())
    }
    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

/// A `kB` value of `/proc/self/status` (0 if unavailable).
#[cfg(not(target_os = "macos"))]
fn status_kb(key: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix(key))
                .and_then(|v| v.split_whitespace().next()?.parse().ok())
        })
        .unwrap_or(0)
}

/// The memory fields every phase file carries: peak RSS (includes file-backed pages), the
/// held memory now and at peak, and what "held" means on this host.
pub fn memory_json() -> Value {
    json!({
        "peak_rss_bytes": peak_rss_bytes(),
        "held_bytes": held_bytes(),
        "peak_held_bytes": peak_held_bytes(),
        "held_measure": held_measure(),
    })
}

/// Hostname, OS, architecture and CPU count.
pub fn host() -> Value {
    let hostname = std::process::Command::new("hostname")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    json!({
        "hostname": hostname,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "cpus": std::thread::available_parallelism().map_or(0, |n| n.get()),
    })
}

/// Writes `value` to `path` through a temp file and a rename, so a killed run leaves no
/// partial file.
pub fn write_atomic(path: &Path, value: &Value) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(value)?)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}
