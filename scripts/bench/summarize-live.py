#!/usr/bin/env python3
"""Summarize livebench JSON (schema 2) as CSV on stdout.

Step runs: one row per variant and phase (first pass vs steady state), with query and refresh
p50/p90/p99, GETs and bytes per query, block-cache hits and fetches per query, the spread of the
per-repeat p50 (min and max), and the mean open cost (total, cache open and reader open apart).
QPS runs: one row per rate, variant and phase (first wave of a fresh reader vs later waves).
Restart runs: one row per variant and cache state (populated = repeat of populating queries,
populated-unseen = queries the populating process had not run). Run kinds are told apart by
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


def spread(groups):
    """Min and max of the per-repeat p50 over {repeat: [values]}."""
    p50s = [pct(v, .5) for v in groups.values() if v]
    return {"rep_p50_min": min(p50s) if p50s else "", "rep_p50_max": max(p50s) if p50s else ""}


def cache_per_q(items, n):
    """Mean block-cache counters per request over items that carry a `cache` delta."""
    out = {}
    for key in ("memory_hits", "disk_hits", "ssd_hits", "fetched"):
        vals = [i["cache"][key] for i in items if i.get("cache")]
        out[f"cache_{key}_per_q"] = round(sum(vals) / n, 3) if vals else ""
    return out


def open_cols(opens):
    return {
        "open_ms": mean([o["ms"] for o in opens]),
        "cache_open_ms": mean([o["cache_open_ms"] for o in opens if "cache_open_ms" in o]),
        "reader_open_ms": mean([o["reader_open_ms"] for o in opens if "reader_open_ms" in o]),
        "open_gets": mean([o["gets"] for o in opens]),
        "open_bytes": mean([o["bytes"] for o in opens]),
    }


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
                **spread({rep: [r["query"]["ms"] for r in rows if r["rep"] == rep]
                          for rep in {r["rep"] for r in rows}}),
                **cache_per_q([{"cache": r["cache"]} for r in rows if r.get("cache")], len(rows)),
                **open_cols(opens),
            }


def qps(run, name):
    for rate in run["rates"]:
        for variant in run["variants"]:
            mine = [w for w in run["waves"] if w["qps"] == rate and w["variant"] == variant]
            opens = [o["open"] for o in run["opens"] if o["variant"] == variant and o.get("qps", rate) == rate]
            for phase, keep in (("first_wave", lambda w: w.get("first_wave", True)),
                                ("later_waves", lambda w: not w.get("first_wave", True))):
                waves = [w for w in mine if keep(w)]
                lat = [ms for w in waves for ms in w["latencies_ms"]]
                if not lat:
                    continue
                yield {
                    **head(run, name), "variant": variant, "offered_qps": rate, "phase": phase,
                    "warmed": run.get("warmed"), "samples": len(lat),
                    "distinct_queries": waves[0].get("distinct_queries", ""),
                    "reps_per_query": waves[0].get("repetitions_per_query", ""),
                    "achieved_qps": mean([w["achieved_qps"] for w in waves]),
                    "p50": pct(lat, .5), "p90": pct(lat, .9), "p99": pct(lat, .99),
                    **spread({w["rep"]: [ms for x in waves if x["rep"] == w["rep"] for ms in x["latencies_ms"]]
                              for w in waves}),
                    "gets_per_q": round(sum(w["gets"] for w in waves) / len(lat), 3),
                    "bytes_per_q": round(sum(w["bytes_read"] for w in waves) / len(lat)),
                    **cache_per_q(waves, len(lat)),
                    **open_cols(opens),
                }


def restart(run, name):
    for variant in run["variants"]:
        for state in ("empty", "populated", "populated-unseen"):
            rows = [r for r in run["rows"] if r["variant"] == variant and r["state"] == state]
            if not rows:
                continue
            fq = [r["first_query"] for r in rows if r["first_query"]]
            yield {
                **head(run, name), "variant": variant, "state": state, "n": len(rows),
                "query_kind": rows[0].get("query_kind", ""),
                **open_cols([r["open"] for r in rows]),
                "first_query_ms": mean([q["ms"] for q in fq]),
                "first_query_gets": mean([q["gets"] for q in fq]),
                "first_query_bytes": mean([q["bytes"] for q in fq]),
                **cache_per_q([q for q in fq], len(fq)),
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
