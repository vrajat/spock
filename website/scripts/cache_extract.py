#!/usr/bin/env python3
"""Summarize one segment-cache box run into data/cache-w1m-s3.json.

Usage: python3 scripts/cache_extract.py <results-dir> [<nq-results-dir>]

<results-dir> holds the livebench JSON files of one build (restart-1seg.json,
restart-8seg.json, steps-1seg-b32.json, steps-8seg-b32.json, qps-8seg-b32.json,
write-8seg-b32.json), as written by the box scripts. Rows come from
scripts/bench/summarize-live.py, except the per-commit refresh costs, which it
does not split out. <nq-results-dir> holds nq-disk256.json, nq-disk1024.json and
nq-disk4096.json: one pass of Natural Questions, summarized per 1,000 queries.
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


def nq_windows(path, variant, size=1000):
    """Per window of `size` consecutive steps of a single-pass stream: nearest-rank
    p50/p90/p99, mean GETs and KiB per query, and the share of queries with no GET."""
    rs = [r for r in json.loads(path.read_text())["rows"] if r["variant"] == variant]
    rs.sort(key=lambda r: r["step"])
    out = []
    for i in range(0, len(rs), size):
        w = rs[i:i + size]
        ms = sorted(r["query"]["ms"] for r in w)
        pick = lambda p: round(ms[min(len(ms) - 1, max(0, -(-p * len(ms) // 100) - 1))], 2)
        out.append({
            "first": i + 1, "n": len(w),
            "p50": pick(50), "p90": pick(90), "p99": pick(99),
            "gets_per_q": round(sum(r["query"]["gets"] for r in w) / len(w), 2),
            "kib_per_q": round(sum(r["query"]["bytes"] for r in w) / len(w) / 1024, 1),
            "zero_get_share": round(sum(1 for r in w if r["query"]["gets"] == 0) / len(w), 3),
        })
    return out


def pcts(values):
    v = sorted(values)
    pick = lambda p: round(v[min(len(v) - 1, max(0, -(-p * len(v) // 100) - 1))], 2)
    return {"n": len(v), "p50": pick(50), "p90": pick(90), "p99": pick(99)}


def main(src, nq=None):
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
        data["refresh"][variant + "_pcts"] = {
            "commit": pcts([x["ms"] for x in commit]), "poll": pcts([x["ms"] for x in poll]),
        }
        data["refresh"][variant] = {
            "commits": len(commit),
            "commit_ms_median": round(statistics.median(x["ms"] for x in commit), 1),
            "commit_ms_range": [round(min(x["ms"] for x in commit), 1), round(max(x["ms"] for x in commit), 1)],
            "commit_gets_median": statistics.median(x["gets"] for x in commit),
            "commit_kib_median": round(statistics.median(x["bytes"] for x in commit) / 1024, 1),
            "poll_ms_median": round(statistics.median(x["ms"] for x in poll), 1),
            "poll_gets_median": statistics.median(x["gets"] for x in poll),
        }
    if nq:
        nq = pathlib.Path(nq)
        data["nq"] = {
            "none": nq_windows(nq / "nq-disk256.json", "memory"),
            "256 MiB": nq_windows(nq / "nq-disk256.json", "foyer"),
            "1 GiB": nq_windows(nq / "nq-disk1024.json", "foyer"),
            "4 GiB": nq_windows(nq / "nq-disk4096.json", "foyer"),
        }
        half = [r for r in json.loads((nq / "nq-disk1024.json").read_text())["rows"]
                if r["variant"] == "foyer" and r["step"] > 5000]
        data["nq_by_gets"] = {
            "no_get": pcts([r["query"]["ms"] for r in half if r["query"]["gets"] == 0]),
            "one_get": pcts([r["query"]["ms"] for r in half if r["query"]["gets"] == 1]),
        }
        # Questions answered with no GET, by how many documents they match (`total`).
        cached = [r for r in half if r["query"]["gets"] == 0]
        buckets = [(0, 500_000, "under 500k"), (500_000, 800_000, "500k to 800k"),
                   (800_000, 900_000, "800k to 900k"), (900_000, 10**9, "over 900k")]
        data["nq_cached_by_matches"] = [
            {"label": lab, **pcts([r["query"]["ms"] for r in cached if lo <= r["total"] < hi])}
            for lo, hi, lab in buckets]
        data["nq_cached_matches_median"] = sorted(r["total"] for r in cached)[len(cached) // 2]
    out = ROOT / "data" / "cache-w1m-s3.json"
    out.write_text(json.dumps(data, indent=1) + "\n")
    print("wrote", out)


main(*sys.argv[1:3])
