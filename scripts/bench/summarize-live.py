#!/usr/bin/env python3
"""Summarize livebench JSON (schema 2) as CSV on stdout.

Step runs: one row per variant and phase (first pass vs steady state), with query and refresh
p50/p90/p99, GETs and bytes per query, block-cache hits and fetches per query, the spread of the
per-repeat p50 (min and max), and the mean open cost (total, cache open and reader open apart).
QPS runs: one row per rate, variant and phase (first wave of a fresh reader vs later waves).
Restart runs: one row per variant and cache state (populated = repeat of populating queries,
populated-unseen = queries the populating process had not run). Run kinds are told apart by
the file's `mode`; mixing kinds in one call prints one table per kind.

Cache columns are per query (per request for qps): seg_* for the segments cache (memory hits,
disk hits, misses, gap blocks) and meta_* for the metadata cache (memory, disk, misses), plus
the dropped writes of both caches summed over the rows. Results from before the two-cache
build (cache counters flat: memory_hits, disk_hits, ssd_*, fetched) are read as segments-only:
memory = memory_hits + ssd_memory_hits, disk = disk_hits + ssd_disk_hits, misses = fetched;
gap, metadata and dropped writes are blank. Missing fields are blank, never zero.

Retries: `retries_per_q` is the mean number of requests the store retried per query; `throttled`
counts the rows (steps), waves (qps) or queries (restart) in which any request was retried,
and is blank for results written before retries were recorded. A nonzero value means the
latencies include retry backoff.

`--windows N` (step runs) adds a second table for a single-pass stream, one row per variant and
window of N consecutive queries (steps) of pass 0, in file order: query p50/p90/p99, GETs and
bytes per query, segment memory hits, disk hits and misses per query, and the segment block hit
rate hits / (hits + misses) with hits = memory + disk. A `last_half` row per variant sums the
second half of the stream (the settled hit rate). With several repeats, a window pools the
repeats. The default output is unchanged.

Results from a build that records the query phases add `warm_`, `collect_` and `fetch_` p50/p90/p99
columns (ms) to the step and `--windows` tables: warm = block reads (term dictionary, postings)
through the cache, collect = collect phase (scoring, top-k, count; see collect_io for reads),
fetch = stored docs of the top hits. `<phase>_gets_per_q` and `<phase>_misses_per_q` (mean GETs
and segment-cache misses during the phase, from the rows' `<phase>_io`) show reads that happen
inside collect. Older files have no such columns. A run with
`--no-count` has `count: false` in its meta and a null `total` in its rows.

`--compare A.json B.json` (step runs) matches rows of the two files by variant, rep and step and
prints the share with the same `topk_hash` (top-k ids and scores rounded to 1e-4), for example a
run with the count against one with `--no-count`. Rows without a hash are skipped.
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


def num(d, *keys):
    """Sum of the keys present in dict d, or None when none is."""
    vals = [d[k] for k in keys if isinstance(d, dict) and d.get(k) is not None]
    return sum(vals) if vals else None


def classes(cache):
    """(segments, metadata, dropped) from a cache counter object of either shape.

    Each class is {memory, disk, misses, gap} with None for a field the shape lacks."""
    if not cache:
        return None
    if "segments" in cache:  # two-cache shape
        def one(c):
            return {"memory": num(c, "memory_hits"), "disk": num(c, "disk_hits"),
                    "misses": num(c, "misses"), "gap": num(c, "gap_blocks")}
        seg, meta = cache["segments"], cache.get("metadata") or {}
        dropped = num(seg, "dropped_writes_channel", "dropped_writes_buffer")
        md = num(meta, "dropped_writes_channel", "dropped_writes_buffer")
        if md is not None:
            dropped = (dropped or 0) + md
        return one(seg), one(meta) if meta else None, dropped
    # flat shape of builds before the two caches
    seg = {"memory": num(cache, "memory_hits", "ssd_memory_hits"),
           "disk": num(cache, "disk_hits", "ssd_disk_hits"),
           "misses": num(cache, "fetched"), "gap": None}
    return seg, None, None


def cache_per_q(items, n):
    """Mean cache counters per request over items that carry a `cache` delta, and the dropped
    writes summed. Blank when no item has the field."""
    parsed = [c for c in (classes(i.get("cache")) for i in items) if c]
    out = {}
    for prefix, idx, fields in (("seg", 0, ("memory", "disk", "misses", "gap")),
                                ("meta", 1, ("memory", "disk", "misses"))):
        for f in fields:
            vals = [p[idx][f] for p in parsed if p[idx] and p[idx][f] is not None]
            out[f"{prefix}_{f}_per_q"] = round(sum(vals) / n, 3) if vals and n else ""
    drops = [p[2] for p in parsed if p[2] is not None]
    out["dropped_writes"] = sum(drops) if drops else ""
    return out


def retry_cols(items, n):
    """retries_per_q and the number of items with a retried request, over dicts with `retries`."""
    vals = [i["retries"] for i in items if i.get("retries") is not None]
    if not vals or not n:
        return {"retries_per_q": "", "throttled": ""}
    return {"retries_per_q": round(sum(vals) / n, 3), "throttled": sum(1 for v in vals if v > 0)}


def split_cols(queries):
    """warm/collect/fetch p50/p90/p99 over query dicts that carry `warm_ms` (and the other
    phases). Empty for results written before the split was recorded, so their output keeps its
    columns."""
    out = {}
    for phase in ("warm", "collect", "fetch"):
        vals = [q[f"{phase}_ms"] for q in queries if q.get(f"{phase}_ms") is not None]
        if vals:
            for label, fraction in (("p50", .5), ("p90", .9), ("p99", .99)):
                out[f"{phase}_{label}"] = pct(vals, fraction)
        ios = [q[f"{phase}_io"] for q in queries if isinstance(q.get(f"{phase}_io"), dict)]
        if ios:
            for field in ("gets", "misses"):
                out[f"{phase}_{field}_per_q"] = round(sum(i[field] for i in ios) / len(ios), 3)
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
        "block_mib": s.get("memory_mib"),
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
                **split_cols([r["query"] for r in rows]),
                **spread({rep: [r["query"]["ms"] for r in rows if r["rep"] == rep]
                          for rep in {r["rep"] for r in rows}}),
                **cache_per_q([{"cache": r["cache"]} for r in rows if r.get("cache")], len(rows)),
                **retry_cols([r["query"] for r in rows], len(rows)),
                "refresh_retries_per_step": retry_cols([r["refresh"] for r in rows], len(rows))["retries_per_q"],
                **open_cols(opens),
            }


def windows(run, name, size):
    """Per-window rows over pass 0 of a step run, and a last-half row per variant."""
    for variant in run["variants"]:
        mine = sorted((r for r in run["rows"] if r["variant"] == variant and r["pass"] == 0),
                      key=lambda r: r["step"])
        if not mine:
            continue
        last = max(r["step"] for r in mine)
        groups = [(f"{i}", i * size + 1, min((i + 1) * size, last)) for i in range((last + size - 1) // size)]
        groups.append(("last_half", last // 2 + 1, last))
        for label, lo, hi in groups:
            rows = [r for r in mine if lo <= r["step"] <= hi]
            if not rows:
                continue
            n = len(rows)
            q = [r["query"]["ms"] for r in rows]
            c = cache_per_q([{"cache": r["cache"]} for r in rows if r.get("cache")], n)
            seg = {k: c.get(f"seg_{k}_per_q", "") for k in ("memory", "disk", "misses")}
            hit = ""
            if all(v != "" for v in seg.values()) and sum(seg.values()):
                hit = round((seg["memory"] + seg["disk"]) / (seg["memory"] + seg["disk"] + seg["misses"]), 4)
            yield {
                "file": name, "variant": variant, "window": label, "first_step": lo, "last_step": hi,
                "n": n, "query_p50": pct(q, .5), "query_p90": pct(q, .9), "query_p99": pct(q, .99),
                **split_cols([r["query"] for r in rows]),
                "query_gets_per_q": round(sum(r["query"]["gets"] for r in rows) / n, 3),
                "query_bytes_per_q": round(sum(r["query"]["bytes"] for r in rows) / n),
                "seg_memory_per_q": seg["memory"], "seg_disk_per_q": seg["disk"],
                "seg_misses_per_q": seg["misses"], "seg_block_hit_rate": hit,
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
                    **retry_cols(waves, len(lat)),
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
                **retry_cols(fq, len(fq)),
            }


KINDS = {"steps": steps, "qps": qps, "restart": restart}


def emit(rows):
    columns = list(dict.fromkeys(key for row in rows for key in row))
    writer = csv.DictWriter(sys.stdout, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


def compare(path_a, path_b):
    rows = []
    for path in (path_a, path_b):
        with open(path) as f:
            run = json.load(f)
        rows.append({(r["variant"], r["rep"], r["step"]): r["query"].get("topk_hash")
                     for r in run.get("rows", [])})
    a, b = rows
    for variant in sorted({k[0] for k in a} & {k[0] for k in b}):
        keys = [k for k in a if k[0] == variant and k in b and a[k] and b[k]]
        same = sum(1 for k in keys if a[k] == b[k])
        yield {"variant": variant, "compared": len(keys), "identical": same,
               "share_identical": round(same / len(keys), 4) if keys else ""}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="*")
    parser.add_argument("--compare", nargs=2, metavar=("A", "B"),
                        help="share of steps with the same top-k hash in two step runs")
    parser.add_argument("--windows", type=int, default=0, metavar="N",
                        help="also print per-window rows over N consecutive queries of pass 0")
    args = parser.parse_args()
    if args.compare:
        emit(list(compare(*args.compare)))
        sys.exit(0)
    if not args.files:
        parser.error("give result files or --compare A B")
    if args.windows < 0:
        parser.error("--windows must be positive")
    by_kind = {}
    for path in args.files:
        with open(path) as f:
            run = json.load(f)
        if run.get("mode") not in KINDS:
            continue
        by_kind.setdefault(run["mode"], []).extend(KINDS[run["mode"]](run, path.rsplit("/", 1)[-1]))
        if args.windows and run["mode"] == "steps":
            by_kind.setdefault("windows", []).extend(windows(run, path.rsplit("/", 1)[-1], args.windows))
    for i, (kind, rows) in enumerate(by_kind.items()):
        if i:
            print()
        emit(rows)
