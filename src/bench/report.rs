//! What every phase file carries: goals, request counts, host, commit, peak RSS, atomic writes.

use std::path::Path;

use serde_json::{Value, json};

use crate::Result;
use crate::storage::{Counts, Kind};

/// The git commit this binary was built from, or "unknown".
pub fn git_commit() -> &'static str {
    option_env!("SPOCK_GIT_COMMIT").unwrap_or("unknown")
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

/// Rounds, requests and bytes by kind of a counter delta.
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
