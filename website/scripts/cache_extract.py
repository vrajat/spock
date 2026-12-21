#!/usr/bin/env python3
"""Summarize one segment-cache box run into data/cache-w1m-s3.json.

Usage: python3 scripts/cache_extract.py <results-dir>

<results-dir> holds the livebench JSON files of one build (restart-1seg.json,
restart-8seg.json, steps-1seg-b32.json, steps-8seg-b32.json, qps-8seg-b32.json,
write-8seg-b32.json), as written by the box scripts. Rows come from
scripts/bench/summarize-live.py, except the per-commit refresh costs, which it
does not split out.
"""
import csv, io, json, pathlib, statistics, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SUMMARIZE = ROOT.parent / "scripts" / "bench" / "summarize-live.py"
PCT = ("p50", "p90", "p99")


def rows(path):
    out = subprocess.run([sys.executable, str(SUMMARIZE), str(path)], check=True, capture_output=True, text=True).stdout
    return list(csv.DictReader(io.StringIO(out)))


def num(r, k):
    return round(float(r[k]), 2)


def main(src):
    src = pathlib.Path(src)
    data = {"commit": None, "steps": {}, "qps": [], "restart": {}, "refresh": {}}
    for segs in (1, 8):
        for r in rows(src / f"steps-{segs}seg-b32.json"):
            data["commit"] = r["commit"][:7]
            if r["variant"] != "foyer":
                continue
            data["steps"].setdefault(str(segs), []).append({
                "variant": r["variant"], "phase": r["phase"], "n": int(r["n"]),
                **{k: num(r, f"query_{k}") for k in PCT},
                "rep_p50": [num(r, "rep_p50_min"), num(r, "rep_p50_max")],
                "gets_per_q": num(r, "query_gets_per_q"),
                "kib_per_q": round(float(r["query_bytes_per_q"]) / 1024, 1),
            })
        for r in rows(src / f"restart-{segs}seg.json"):
            data["restart"].setdefault(str(segs), []).append({
                "variant": r["variant"], "state": r["state"], "n": int(r["n"]),
                "open_ms": num(r, "open_ms"), "cache_open_ms": num(r, "cache_open_ms"),
                "open_gets": int(float(r["open_gets"])),
                "first_query_ms": num(r, "first_query_ms"),
                "first_query_gets": int(float(r["first_query_gets"])),
            })
    for r in rows(src / "qps-8seg-b32.json"):
        if r["variant"] != "foyer":
            continue
        data["qps"].append({
            "variant": r["variant"], "offered": int(float(r["offered_qps"])), "phase": r["phase"],
            "achieved": num(r, "achieved_qps"), "distinct_queries": int(float(r["distinct_queries"])),
            **{k: num(r, k) for k in PCT}, "gets_per_q": num(r, "gets_per_q"),
        })
    w = json.loads((src / "write-8seg-b32.json").read_text())
    by_variant = {}
    for row in w["rows"]:
        by_variant.setdefault(row.get("variant", "all"), []).append(row)
    for variant, rs in by_variant.items():
        if variant != "foyer":
            continue
        commit = [r["refresh"] for r in rs if r.get("committed")]
        poll = [r["refresh"] for r in rs if not r.get("committed")]
        data["refresh"][variant] = {
            "commits": len(commit),
            "commit_ms_median": round(statistics.median(x["ms"] for x in commit), 1),
            "commit_ms_range": [round(min(x["ms"] for x in commit), 1), round(max(x["ms"] for x in commit), 1)],
            "commit_gets_median": statistics.median(x["gets"] for x in commit),
            "commit_kib_median": round(statistics.median(x["bytes"] for x in commit) / 1024, 1),
            "poll_ms_median": round(statistics.median(x["ms"] for x in poll), 1),
            "poll_gets_median": statistics.median(x["gets"] for x in poll),
        }
    out = ROOT / "data" / "cache-w1m-s3.json"
    out.write_text(json.dumps(data, indent=1) + "\n")
    print("wrote", out)


main(sys.argv[1])
