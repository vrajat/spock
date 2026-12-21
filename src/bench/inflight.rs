//! The `inflight` phase (G18): how much one reader on one machine can do. One reader process
//! opens `main` once and runs C queries at the same time (C tasks sharing the one `Reader` and
//! its cache). `--inflight auto` starts at C=1 and doubles until a limit shows: the throughput
//! stops growing, errors or throttles appear, latency grows too far, the cost guard trips or
//! the cap is reached. The phase records why it stopped and which resource looked saturated.
//! A comma list (`--inflight 1,4,16`) runs exactly those levels.

use serde_json::{Value, json};

use super::Options;
use super::report::{self, goal_measured};
use super::scale::{self, Step};
use crate::{Error, Result};

/// m6gd.xlarge network: 1.25 Gbps baseline and 10 Gbps burst, in bytes per second.
pub const NET_BASELINE_BPS: f64 = 1.25e9 / 8.0;
pub const NET_BURST_BPS: f64 = 10.0e9 / 8.0;
/// A step gains less than this over the previous one to count toward a plateau.
const PLATEAU_GAIN: f64 = 0.10;
/// Consecutive such steps that end the sweep.
const PLATEAU_STEPS: usize = 2;
/// The sweep ends when p50 passes this multiple of the p50 at C=1.
const LATENCY_FACTOR: f64 = 10.0;
/// The sweep ends when errors pass this fraction of the attempted queries.
const ERROR_FRACTION: f64 = 0.01;
/// CPU busy fraction and share of a network limit above which a resource looks saturated.
const SATURATED: f64 = 0.85;
const NET_SATURATED: f64 = 0.8;

/// Parses `--inflight`: `auto` is `None`, otherwise a comma list of counts of at least 1.
pub fn parse_levels(s: &str) -> Result<Option<Vec<usize>>> {
    if s.trim() == "auto" {
        return Ok(None);
    }
    let mut out = vec![];
    for p in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        match p.parse::<usize>() {
            Ok(n) if n >= 1 => out.push(n),
            _ => {
                return Err(Error::Invalid(format!(
                    "--inflight takes auto or a comma list of counts of at least 1, not {p:?}"
                )));
            }
        }
    }
    if out.is_empty() {
        return Err(Error::Invalid("--inflight is empty".into()));
    }
    Ok(Some(out))
}

/// The numbers of one step that decide whether the sweep goes on.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Point {
    pub c: usize,
    pub qps: f64,
    pub p50_ms: f64,
    pub queries: u64,
    pub errors: u64,
    pub gets_per_s: f64,
    pub gets_per_query: f64,
}

impl Point {
    pub fn of(c: usize, s: &Step) -> Point {
        Point {
            c,
            qps: s.qps,
            p50_ms: s.latency_ms.p50,
            queries: s.queries,
            errors: s.errors,
            gets_per_s: s.gets_per_s,
            gets_per_query: gets_per_query(s),
        }
    }
}

/// GETs per counted query of a step (0 when it counted none).
pub fn gets_per_query(s: &Step) -> f64 {
    if s.queries > 0 {
        s.gets as f64 / s.queries as f64
    } else {
        0.0
    }
}

/// Why a sweep ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// Throughput gained under 10% over the previous step, twice in a row.
    Plateau,
    /// Errors or throttles passed 1% of the queries.
    Errors,
    /// p50 passed 10x the p50 at C=1.
    Latency,
    /// C reached `--inflight-max`.
    Cap,
    /// The next step's projected GETs passed `--inflight-max-gets`.
    Cost,
    /// A fixed list ran out.
    List,
}

impl Stop {
    pub fn as_str(self) -> &'static str {
        match self {
            Stop::Plateau => "plateau",
            Stop::Errors => "errors",
            Stop::Latency => "latency",
            Stop::Cap => "cap",
            Stop::Cost => "cost",
            Stop::List => "list",
        }
    }
}

/// The stop reason after the last step of `history`, if any. Checked in the order errors,
/// latency, plateau, cap.
pub fn after_step(history: &[Point], max_c: usize) -> Option<Stop> {
    let last = history.last()?;
    let attempted = last.queries + last.errors;
    if last.errors > 0 && last.errors as f64 > ERROR_FRACTION * attempted as f64 {
        return Some(Stop::Errors);
    }
    if history.len() > 1 && last.p50_ms > LATENCY_FACTOR * history[0].p50_ms {
        return Some(Stop::Latency);
    }
    if history.len() > PLATEAU_STEPS {
        let tail = &history[history.len() - PLATEAU_STEPS - 1..];
        if tail
            .windows(2)
            .all(|w| w[1].qps < w[0].qps * (1.0 + PLATEAU_GAIN))
        {
            return Some(Stop::Plateau);
        }
    }
    if last.c >= max_c {
        return Some(Stop::Cap);
    }
    None
}

/// The next in-flight count of `auto`: double, but not past the cap.
pub fn next_level(c: usize, max_c: usize) -> usize {
    c.saturating_mul(2).min(max_c)
}

/// GETs the step after `prev` is projected to make: the same rate, doubled, over the window.
pub fn projected_gets(prev: &Point, secs: u64) -> f64 {
    prev.gets_per_s * secs as f64 * 2.0
}

/// GETs per query above this multiple of the C=1 value: the cache is too small for the queries
/// in flight and blocks are re-read.
const THRASH_RATIO: f64 = 1.5;
/// Below this multiple: concurrent queries share cached blocks, which makes each cheaper.
const REUSE_RATIO: f64 = 0.67;

/// Which resource looked saturated at a step: the box CPU, the network (m6gd.xlarge limits),
/// or S3 throttling; plus `cache_thrash` or `cache_reuse` when GETs per query moved against
/// the C=1 value `c1_gets_per_query`. Empty `looks_saturated` means none of them did.
pub fn saturation(s: &Step, cpu: Option<f64>, c1_gets_per_query: Option<f64>) -> Value {
    let mut looks = vec![];
    if let Some(base) = c1_gets_per_query.filter(|b| *b > 0.0) {
        let g = gets_per_query(s);
        if g > THRASH_RATIO * base {
            looks.push("cache_thrash");
        } else if g < REUSE_RATIO * base {
            looks.push("cache_reuse");
        }
    }
    if cpu.is_some_and(|c| c >= SATURATED) {
        looks.push("cpu");
    }
    if s.bytes_per_s >= NET_SATURATED * NET_BASELINE_BPS {
        looks.push("network_baseline");
    }
    if s.bytes_per_s >= NET_SATURATED * NET_BURST_BPS {
        looks.push("network_burst");
    }
    if s.throttles > 0 || s.retries > 0 {
        looks.push("s3_throttling");
    }
    json!({
        "cpu_busy_fraction": cpu,
        "bytes_per_s": s.bytes_per_s,
        "fraction_of_network_baseline": s.bytes_per_s / NET_BASELINE_BPS,
        "fraction_of_network_burst": s.bytes_per_s / NET_BURST_BPS,
        "throttles": s.throttles,
        "retries": s.retries,
        "gets_per_query": gets_per_query(s),
        "looks_saturated": looks,
        "note": "network limits are those of an m6gd.xlarge (1.25 Gbps baseline, 10 Gbps burst); cpu is the whole box, runner included; no resource listed means the limit is elsewhere (query workers, connections, one process's scheduling)",
    })
}

/// G18: one reader process, C queries in flight, per mode.
pub async fn run(opts: &Options) -> Result<Value> {
    for m in &opts.scale_modes {
        if m != "s3" && m != "warm" {
            return Err(Error::Invalid(format!(
                "unknown scale mode {m:?}; modes are s3, warm"
            )));
        }
    }
    if opts.scale_secs == 0 || opts.inflight_max == 0 {
        return Err(Error::Invalid(
            "inflight needs --scale-secs and --inflight-max of at least 1".into(),
        ));
    }
    if opts.inflight.as_ref().is_some_and(|l| l.contains(&0)) {
        return Err(Error::Invalid("--inflight counts start at 1".into()));
    }
    let (qfile, queries) = opts.query_list()?;
    let secs = opts.scale_secs;
    let mut goals = vec![];
    let mut modes = serde_json::Map::new();
    for mode in &opts.scale_modes {
        let base = if mode == "warm" {
            Some(scale::warm_base(opts, "inflight", &queries).await?)
        } else {
            None
        };
        let mut steps: Vec<Value> = vec![];
        let mut points: Vec<Point> = vec![];
        let mut cpus: Vec<Option<f64>> = vec![];
        let mut sat: Vec<Value> = vec![];
        let mut c = opts.inflight.as_ref().map_or(1, |l| l[0]);
        let mut at = 0usize;
        let (stop, stop_c, stop_detail) = loop {
            if opts.inflight.is_none()
                && let Some(prev) = points.last()
                && projected_gets(prev, secs) > opts.inflight_max_gets as f64
            {
                let p = projected_gets(prev, secs);
                println!(
                    "inflight {mode}: stop (cost) before c={c}: projected {p:.0} GETs > {}",
                    opts.inflight_max_gets
                );
                break (
                    Stop::Cost,
                    c,
                    json!({"projected_gets": p, "max_gets": opts.inflight_max_gets}),
                );
            }
            let (s, mut json) =
                scale::step(opts, "inflight", mode, 1, c, &qfile, base.as_ref()).await?;
            let cpu = json["box_cpu_busy_fraction"].as_f64();
            let p = Point::of(c, &s);
            let c1_gpq = points.first().map(|f| f.gets_per_query);
            if let Some(first) = points.first().filter(|f| f.gets_per_query > 0.0) {
                json["gets_per_query_vs_c1"] = json!(p.gets_per_query / first.gets_per_query);
            }
            if let Some(first) = points.first().filter(|f| f.qps > 0.0) {
                json["speedup_vs_c1"] = json!(s.qps / first.qps);
                json["efficiency_vs_c1"] = json!(s.qps / first.qps / c as f64);
            }
            let sat_here = saturation(&s, cpu, c1_gpq);
            json["saturation"] = sat_here.clone();
            let id = |k: &str| format!("G18.inflight.{mode}.c{c}.{k}");
            goals.push(goal_measured(&id("qps"), s.qps));
            goals.push(goal_measured(&id("p50_ms"), s.latency_ms.p50));
            goals.push(goal_measured(&id("p90_ms"), s.latency_ms.p90));
            goals.push(goal_measured(&id("p99_ms"), s.latency_ms.p99));
            goals.push(goal_measured(&id("gets_per_s"), s.gets_per_s));
            goals.push(goal_measured(&id("errors"), s.errors as f64));
            println!(
                "inflight {mode} c={c}: {:.1} q/s, p50 {:.2} ms, p99 {:.2} ms, {:.1} GET/s, {:.1} MB/s, cpu {}, {} errors ({} throttles), {} retries, cache hits {} mem / {} disk, {} fetched",
                s.qps,
                s.latency_ms.p50,
                s.latency_ms.p99,
                s.gets_per_s,
                s.bytes_per_s / 1e6,
                cpu.map_or("n/a".into(), |v| format!("{:.0}%", v * 100.0)),
                s.errors,
                s.throttles,
                s.retries,
                s.cache_memory_hits,
                s.cache_disk_hits,
                s.cache_fetched
            );
            steps.push(json);
            points.push(p);
            cpus.push(cpu);
            sat.push(sat_here);
            match &opts.inflight {
                Some(list) => {
                    at += 1;
                    match list.get(at) {
                        Some(&n) => c = n,
                        None => break (Stop::List, p.c, json!({})),
                    }
                }
                None => {
                    if let Some(stop) = after_step(&points, opts.inflight_max) {
                        println!("inflight {mode}: stop ({}) at c={}", stop.as_str(), p.c);
                        break (stop, p.c, json!({}));
                    }
                    c = next_level(c, opts.inflight_max);
                }
            }
        };
        let warm_info = base.as_ref().map_or(Value::Null, scale::WarmBase::json);
        if let Some(b) = base {
            super::clean(&b.dir);
        }
        let peak = points
            .iter()
            .max_by(|a, b| a.qps.total_cmp(&b.qps))
            .copied()
            .unwrap_or_default();
        let last = sat.last().cloned().unwrap_or(Value::Null);
        let note = match mode.as_str() {
            "s3" => "one reader process, no disk tier, a block cache of 16 MiB + (C - 1) x 1 MiB shared by all its concurrent queries (16 MiB at C=1, as in scale; the cache grows with C so the sync step does not thrash); warmed blocks are not pinned, so beyond that budget the sync step re-reads evicted blocks one GET at a time on the blocking pool (see gets_per_query_vs_c1 and the cache_thrash / cache_reuse labels); concurrent queries share that cache and can hit each other's blocks, so cache hits per step are reported; throughput can be bounded by the box's network, compare bytes_per_s".to_string(),
            _ => format!(
                "one reader process, {} MiB cache memory plus a {} MiB disk tier ({}), a copy of a directory pre-warmed by one unmeasured pass (copy bytes and seconds are in each step's warm_copy); the memory tier is empty at window start; whether disk-tier reads are served from the OS page cache was not verified",
                opts.warm_cache_mib,
                warm_info["disk_mib"],
                if warm_info["sized_to_working_set"] == json!(true) { "sized to the warmed working set" } else { "set by --warm-cache-disk-mib" }
            ),
        };
        modes.insert(
            mode.clone(),
            json!({
                "note": note,
                "warm_base": warm_info,
                "stop_reason": stop.as_str(),
                "stop": {"reason": stop.as_str(), "at_c": stop_c, "at_step": points.len(), "detail": stop_detail},
                "saturation_at_stop": last,
                "peak_qps": {"c": peak.c, "qps": peak.qps},
                "steps": steps,
            }),
        );
    }
    Ok(json!({
        "metrics": {
            "sweep": if opts.inflight.is_some() { "list" } else { "auto" },
            "levels": opts.inflight,
            "max_inflight": opts.inflight_max,
            "max_gets": opts.inflight_max_gets,
            "window_secs": secs,
            "queries_in_file": queries.len(),
            "cpus": report::host()["cpus"],
            "network_baseline_bytes_per_s": NET_BASELINE_BPS,
            "network_burst_bytes_per_s": NET_BURST_BPS,
            "modes": modes,
            "runtime": {
                "worker_threads": std::thread::available_parallelism().map_or(0, |n| n.get()),
                "max_blocking_threads": super::MAX_BLOCKING_THREADS,
            },
            "note": "reqwest default client, no per-host connection cap; how much one reader process on this box can do: C queries in flight in one process, sharing one Reader; a query that completes after the window end is not counted; task i starts at i * len / C in the query file",
        },
        "query_file": qfile,
        "goals": goals,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(c: usize, qps: f64, p50: f64) -> Point {
        Point {
            c,
            qps,
            p50_ms: p50,
            queries: (qps * 10.0) as u64,
            errors: 0,
            gets_per_s: 0.0,
            gets_per_query: 0.0,
        }
    }

    #[test]
    fn parses_levels() {
        assert_eq!(parse_levels("auto").unwrap(), None);
        assert_eq!(parse_levels("1, 4,16").unwrap(), Some(vec![1, 4, 16]));
        assert!(parse_levels("0").is_err());
        assert!(parse_levels("1,x").is_err());
        assert!(parse_levels("").is_err());
    }

    #[test]
    fn doubles_up_to_the_cap() {
        assert_eq!(next_level(1, 4096), 2);
        assert_eq!(next_level(2048, 4096), 4096);
        assert_eq!(next_level(3000, 4096), 4096);
    }

    #[test]
    fn keeps_going_while_throughput_grows() {
        let h = [p(1, 10.0, 80.0), p(2, 19.0, 80.0), p(4, 36.0, 85.0)];
        assert_eq!(after_step(&h, 4096), None);
    }

    #[test]
    fn plateau_needs_two_small_gains_in_a_row() {
        // +5% once, then +50%: not a plateau.
        let h = [p(1, 10.0, 80.0), p(2, 10.5, 80.0), p(4, 15.8, 80.0)];
        assert_eq!(after_step(&h, 4096), None);
        // +5%, +4%: plateau.
        let h = [p(1, 10.0, 80.0), p(2, 10.5, 80.0), p(4, 10.9, 80.0)];
        assert_eq!(after_step(&h, 4096), Some(Stop::Plateau));
        // A drop counts as under 10%.
        let h = [
            p(1, 10.0, 80.0),
            p(2, 20.0, 80.0),
            p(4, 20.5, 80.0),
            p(8, 18.0, 90.0),
        ];
        assert_eq!(after_step(&h, 4096), Some(Stop::Plateau));
        // Two points are too few to judge.
        assert_eq!(
            after_step(&[p(1, 10.0, 80.0), p(2, 10.0, 80.0)], 4096),
            None
        );
    }

    #[test]
    fn errors_latency_and_cap_stop_in_that_order() {
        let mut bad = p(4, 30.0, 900.0);
        bad.errors = 4; // 4 of 304 queries: over 1%.
        let h = [p(1, 10.0, 80.0), bad];
        assert_eq!(after_step(&h, 4096), Some(Stop::Errors));
        // 1 error in 400 is under 1%.
        let mut few = p(4, 40.0, 100.0);
        few.errors = 1;
        assert_eq!(after_step(&[p(1, 10.0, 80.0), few], 4096), None);
        // p50 over 10x the first step's.
        assert_eq!(
            after_step(&[p(1, 10.0, 80.0), p(2, 20.0, 801.0)], 4096),
            Some(Stop::Latency)
        );
        assert_eq!(
            after_step(&[p(1, 10.0, 80.0), p(2, 20.0, 800.0)], 4096),
            None
        );
        // The first step cannot trip latency; the cap stops at max.
        assert_eq!(after_step(&[p(1, 10.0, 80.0)], 4096), None);
        assert_eq!(
            after_step(&[p(1, 10.0, 80.0), p(2, 20.0, 80.0)], 2),
            Some(Stop::Cap)
        );
    }

    #[test]
    fn cost_projection_doubles_the_last_rate() {
        let mut prev = p(8, 100.0, 80.0);
        prev.gets_per_s = 1000.0;
        assert_eq!(projected_gets(&prev, 60), 120_000.0);
        assert_eq!(projected_gets(&p(1, 1.0, 1.0), 60), 0.0);
    }

    #[test]
    fn saturation_names_the_resource() {
        let s = Step {
            bytes_per_s: 0.9 * NET_BASELINE_BPS,
            throttles: 2,
            ..Step::default()
        };
        let v = saturation(&s, Some(0.95), None);
        assert_eq!(
            v["looks_saturated"],
            json!(["cpu", "network_baseline", "s3_throttling"])
        );
        let none = saturation(&Step::default(), Some(0.3), None);
        assert_eq!(none["looks_saturated"], json!([]));
        assert!(saturation(&Step::default(), None, None)["cpu_busy_fraction"].is_null());
    }

    #[test]
    fn cache_labels_follow_gets_per_query_against_c1() {
        let step = |gets: u64| Step {
            queries: 100,
            gets,
            ..Step::default()
        };
        // C=1 made 10 GETs per query.
        let labels = |gets| saturation(&step(gets), None, Some(10.0))["looks_saturated"].clone();
        assert_eq!(labels(1600), json!(["cache_thrash"]));
        assert_eq!(labels(500), json!(["cache_reuse"]));
        assert_eq!(labels(1000), json!([]));
        assert_eq!(labels(1500), json!([]));
        // No baseline GETs (warm): no label.
        assert_eq!(
            saturation(&step(5), None, Some(0.0))["looks_saturated"],
            json!([])
        );
        assert_eq!(gets_per_query(&step(250)), 2.5);
    }
}
