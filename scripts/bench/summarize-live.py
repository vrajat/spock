#!/usr/bin/env python3
"""Summarize livebench JSON (schema 2) as CSV on stdout.

Step runs: one row per variant and phase (first pass vs steady state), with query and refresh
p50/p90/p99, GETs and bytes per query, and the mean reader open cost. QPS runs: one row per
rate and variant. Restart runs: one row per variant and cache state. Run kinds are told apart by
the file's `mode`; mixing kinds in one call prints one table per kind.
"""
import argparse
import csv
import json
import math
import statistics
import sys


def pct(values, fraction):
    if not values:
        return ""
    ordered = sorted(values)
    return round(ordered[max(0, math.ceil(len(ordered) * fraction) - 1)], 2)


def mean(values):
    return round(statistics.mean(values), 2) if values else ""


def head(run, name):
    s = run.get("settings", {})
    return {
        "file": name,
        "dataset": run.get("dataset"),
        "segments": run.get("start_segments"),
        "build": run.get("build_profile"),
        "commit": (run.get("git_commit") or "")[:10],
        "block_mib": s.get("block_cache_mib"),
        "ssd_mib": s.get("ssd_mib"),
        "repeats": run.get("repeats"),
        "latency": run.get("latency_note"),
    }


def steps(run, name):
    for variant in run["variants"]:
        opens = [o["open"] for o in run["opens"] if o["variant"] == variant]
        mine = [r for r in run["rows"] if r["variant"] == variant]
        for phase, keep in (("first_pass", lambda r: r["pass"] == 0),
                            ("steady", lambda r: r["pass"] > 0)):
            rows = [r for r in mine if keep(r)]
            if not rows:
                continue
            q = [r["query"]["ms"] for r in rows]
            f = [r["refresh"]["ms"] for r in rows]
            yield {
                **head(run, name),
                "write_every": run.get("write_every"),
                "variant": variant,
                "phase": phase,
                "n": len(rows),
                "query_p50": pct(q, .5), "query_p90": pct(q, .9), "query_p99": pct(q, .99),
                "query_gets_per_q": round(sum(r["query"]["gets"] for r in rows) / len(rows), 3),
                "query_bytes_per_q": round(sum(r["query"]["bytes"] for r in rows) / len(rows)),
                "refresh_p50": pct(f, .5), "refresh_p90": pct(f, .9), "refresh_p99": pct(f, .99),
                "refresh_gets_per_step": round(sum(r["refresh"]["gets"] for r in rows) / len(rows), 3),
                "refresh_bytes_per_step": round(sum(r["refresh"]["bytes"] for r in rows) / len(rows)),
                "commits": sum(1 for r in rows if r["committed"]),
                "open_ms": mean([o["ms"] for o in opens]),
                "open_gets": mean([o["gets"] for o in opens]),
                "open_bytes": mean([o["bytes"] for o in opens]),
            }


def qps(run, name):
    for rate in run["rates"]:
        for variant in run["variants"]:
            waves = [w for w in run["waves"] if w["qps"] == rate and w["variant"] == variant]
            lat = [ms for w in waves for ms in w["latencies_ms"]]
            if not lat:
                continue
            yield {
                **head(run, name), "variant": variant, "offered_qps": rate,
                "warmed": run.get("warmed"), "samples": len(lat),
                "achieved_qps": mean([w["achieved_qps"] for w in waves]),
                "p50": pct(lat, .5), "p90": pct(lat, .9), "p99": pct(lat, .99),
                "gets_per_q": round(sum(w["gets"] for w in waves) / len(lat), 3),
                "bytes_per_q": round(sum(w["bytes_read"] for w in waves) / len(lat)),
            }


def restart(run, name):
    for variant in run["variants"]:
        for state in ("empty", "populated"):
            rows = [r for r in run["rows"] if r["variant"] == variant and r["state"] == state]
            if not rows:
                continue
            fq = [r["first_query"] for r in rows if r["first_query"]]
            yield {
                **head(run, name), "variant": variant, "state": state, "n": len(rows),
                "open_ms": mean([r["open"]["ms"] for r in rows]),
                "open_gets": mean([r["open"]["gets"] for r in rows]),
                "open_bytes": mean([r["open"]["bytes"] for r in rows]),
                "first_query_ms": mean([q["ms"] for q in fq]),
                "first_query_gets": mean([q["gets"] for q in fq]),
                "first_query_bytes": mean([q["bytes"] for q in fq]),
            }


KINDS = {"steps": steps, "qps": qps, "restart": restart}


def emit(rows):
    columns = list(dict.fromkeys(key for row in rows for key in row))
    writer = csv.DictWriter(sys.stdout, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()
    by_kind = {}
    for path in args.files:
        with open(path) as f:
            run = json.load(f)
        if run.get("mode") not in KINDS:
            continue
        by_kind.setdefault(run["mode"], []).extend(KINDS[run["mode"]](run, path.rsplit("/", 1)[-1]))
    for i, (kind, rows) in enumerate(by_kind.items()):
        if i:
            print()
        emit(rows)
