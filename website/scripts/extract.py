#!/usr/bin/env python3
"""Summarise the S3 bench phase files into data/w1m-s3.json.

Usage: python3 scripts/extract.py <bench-out-dir> [<out.json>]

<bench-out-dir> holds cold.json, warm.json and segments.json from one spock-bench
run, and scale.json if the scale phase ran. Only the percentiles and counts the site draws are kept.
"""
import json, sys, pathlib

def load(d, name):
    return json.loads((d / f"{name}.json").read_text())["metrics"]

def pct(m, scale=1.0):
    return {k: m[k] * scale for k in ("p50", "p90", "p99")}

def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    d = pathlib.Path(sys.argv[1])
    out = pathlib.Path(sys.argv[2]) if len(sys.argv) > 2 else pathlib.Path(__file__).resolve().parent.parent / "data" / "w1m-s3.json"
    cold, warm, seg = load(d, "cold"), load(d, "warm"), load(d, "segments")
    data = {
        "dataset": "W1M",
        "cold": {
            "samples": cold["samples"],
            "open_ms": pct(cold["open_ms"]),
            "query_ms": pct(cold["query_ms"]),
            "total_ms": pct(cold["total_ms"]),
            "open_gets": pct(cold["open_gets"]),
            "query_gets": pct(cold["query_gets"]),
            "query_kib": pct(cold["query_bytes_read"], 1 / 1024),
        },
        "warm": {
            "queries": warm["ms"]["n"],
            "ms": pct(warm["ms"]),
            "by_category": {k: dict(pct(v), n=v["n"]) for k, v in warm["by_category"].items()},
        },
        "segments": [
            {
                "n": c["segment_count"],
                "cold_total_ms": pct(c["cold"]["total_ms"]),
                "warm_ms": pct(c["warm"]["ms"]),
                "query_gets": pct(c["cold"]["query_gets"]),
                "open_gets": c["cold"]["open_gets"]["p50"],
                "gets_per_query_mean": c["cold"]["gets_per_query_mean"],
                "cost_per_1000_usd": c["cold"]["get_cost_per_1000_queries_usd"],
            }
            for c in seg["counts"]
        ],
    }
    if (d / "scale.json").exists():
        sc = load(d, "scale")
        data["scale"] = {
            "cpus": sc["cpus"],
            "window_secs": sc["window_secs"],
            "modes": {
                mode: [
                    {
                        "readers": st["readers"],
                        "qps": st["qps"],
                        "speedup": st["speedup_vs_1_reader"],
                        "ms": pct(st["latency_ms"]),
                        "gets_per_s": st["gets_per_s"],
                        "mb_per_s": st["bytes_per_s"] / 1e6,
                        "cpu_busy": st["box_cpu_busy_fraction"],
                        "errors": st["errors"],
                        "throttles": st["throttles"],
                    }
                    for st in v["steps"]
                ]
                for mode, v in sc["modes"].items()
            },
        }
    if (d / "inflight.json").exists():
        inf = load(d, "inflight")
        data["inflight"] = {
            mode: {
                "stop_reason": v.get("stop_reason"),
                "steps": [
                    {
                        "readers": st["concurrency"],
                        "qps": st["qps"],
                        "speedup": st["qps"] / v["steps"][0]["qps"],
                        "ms": pct(st["latency_ms"]),
                        "gets_per_s": st["gets_per_s"],
                        "mb_per_s": st["bytes_per_s"] / 1e6,
                        "cpu_busy": st["box_cpu_busy_fraction"],
                        "gets_per_query_vs_c1": st.get("gets_per_query_vs_c1"),
                        "errors": st["errors"],
                        "throttles": st["throttles"],
                    }
                    for st in v["steps"]
                ],
            }
            for mode, v in inf["modes"].items()
        }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(data, indent=1) + "\n")
    print("wrote", out.name)

main()
