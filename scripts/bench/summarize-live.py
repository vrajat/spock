#!/usr/bin/env python3
"""Summarize the JSON files from spock-bench livebench, one row per reader."""
import argparse
import csv
import json
import math
import statistics
import sys


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def summarize(run, ssd):
    rows = [r for r in run["rows"] if r["ssd"] == ssd]
    opened = run["opens"][int(ssd)]
    summary = {
        "initial_segments": run["start_segments"],
        "final_segments": rows[-1]["segments"],
        "queries_per_commit": run["write_every"],
        "commits": run["commits_checked"],
        "queries": len(rows),
        "ssd": int(ssd),
        "open_ms": round(opened["ms"], 2),
        "open_gets": opened["gets"],
        "open_bytes": opened["bytes"],
    }
    for metric in ("query", "refresh", "refresh_and_query"):
        phases = ["refresh", "query"] if metric == "refresh_and_query" else [metric]
        times = [sum(r[p]["ms"] for p in phases) for r in rows]
        summary.update({
            f"{metric}_ms_mean": round(statistics.mean(times), 2),
            f"{metric}_ms_p50": round(percentile(times, 0.50), 2),
            f"{metric}_ms_p95": round(percentile(times, 0.95), 2),
            f"{metric}_gets": sum(r[p]["gets"] for r in rows for p in phases),
            f"{metric}_bytes": sum(r[p]["bytes"] for r in rows for p in phases),
        })
    return summary


def summarize_qps(run):
    for rate in run["rates"]:
        for ssd in (False, True):
            waves = [w for w in run["waves"] if w["qps"] == rate and w["ssd"] == ssd]
            latencies = [ms for w in waves for ms in w["latencies_ms"]]
            yield {
                "segments": run["start_segments"],
                "offered_qps": rate,
                "reader": "ssd" if ssd else "ordinary",
                "samples": len(latencies),
                "achieved_qps": round(statistics.mean(w["achieved_qps"] for w in waves), 2),
                "p50_ms": round(percentile(latencies, .50), 2),
                "p95_ms": round(percentile(latencies, .95), 2),
                "gets": sum(w["gets"] for w in waves),
                "bytes": sum(w["bytes_read"] for w in waves),
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=argparse.FileType("r"))
    parser.add_argument("--qps", action="store_true", help="Summarize fixed-arrival runs")
    args = parser.parse_args()
    runs = sorted(map(json.load, args.files),
                  key=lambda r: (r["start_segments"], r.get("write_every", 0)))
    rows = []
    for run in runs:
        measured = summarize_qps(run) if args.qps else (
            summarize(run, ssd) for ssd in (False, True)
        )
        rows.extend({**row, **run.get("settings", {})} for row in measured)
    columns = list(dict.fromkeys(key for row in rows for key in row))
    writer = csv.DictWriter(sys.stdout, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
