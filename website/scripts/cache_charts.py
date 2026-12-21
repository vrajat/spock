#!/usr/bin/env python3
"""Draw the segment-cache percentile charts from data/cache-w1m-s3.json
(made by scripts/cache_extract.py) into snippets/charts/cache-*.html."""
import json, pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from charts import OUT, ROOT, W, chart, nice_linear  # noqa: E402
from xml.sax.saxutils import escape  # noqa: E402


def svg_open(title, h, desc):
    t = escape(title, {'"': "&quot;"})
    return ['<div class="pct">', f'<svg viewBox="0 0 {W} {h}" role="img" aria-label="{t}" xmlns="http://www.w3.org/2000/svg">',
            f"<title>{escape(title)}</title><desc>{escape(desc)}</desc>",
            f'<text class="ctitle" x="0" y="14">{escape(title)}</text>']


def lines(name, title, series, xlabel, ylabel, unit):
    """series: list of (label, [y per x]); x is 1..n. Each line is labelled at its end."""
    L, R, T, PH = 56, 130, 40, 220
    n = len(series[0][1])
    hi, ticks = nice_linear(max(v for _, ys in series for v in ys) * 1.05)
    x = lambda i: L + (i - 1) / (n - 1) * (W - L - R)
    y = lambda v: T + PH - v / hi * PH
    H = T + PH + 52
    desc = "; ".join(f"{lab}: " + ", ".join(f"{v:g}" for v in ys) for lab, ys in series)
    o = svg_open(title, H, desc)
    for t in ticks:
        o.append(f'<line class="grid" x1="{L}" x2="{W - R}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>')
        o.append(f'<text class="tick" x="{L - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{t:g}</text>')
    o.append(f'<text class="tick unit" x="{L - 8}" y="{T - 10}" text-anchor="end">{escape(ylabel)}</text>')
    for i in range(1, n + 1):
        o.append(f'<text class="tick" x="{x(i):.1f}" y="{T + PH + 18}" text-anchor="middle">{i}</text>')
    o.append(f'<text class="tick unit" x="{L + (W - L - R) / 2:.1f}" y="{T + PH + 38}" text-anchor="middle">{escape(xlabel)}</text>')
    ends = []
    for k, (lab, ys) in enumerate(series, 1):
        pts = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in enumerate(ys, 1))
        o.append(f'<polyline class="line s{k}" points="{pts}"/>')
        for i, v in enumerate(ys, 1):
            o.append(f'<circle class="dot s{k}" cx="{x(i):.1f}" cy="{y(v):.1f}" r="4"><title>{escape(lab)} \u00b7 {i}: {v:g} {unit}</title></circle>')
        ends.append([y(ys[-1]), k, lab, ys[-1]])
    ends.sort()
    for j in range(1, len(ends)):  # keep end labels at least 14 px apart
        ends[j][0] = max(ends[j][0], ends[j - 1][0] + 14)
    for ly, k, lab, v in ends:
        o.append(f'<text class="endlabel s{k}" x="{W - R + 10}" y="{ly + 4:.1f}">{escape(lab)}: {v:g}</text>')
    o.append("</svg></div>")
    (OUT / f"{name}.html").write_text("\n".join(o) + "\n")


def bars(name, title, rows, unit, parts):
    """rows: list of (label, [value per part], note). Horizontal stacked bars."""
    L, R, T, RH = 190, 150, 40, 34
    total = max(sum(v) for _, v, _ in rows)
    hi, ticks = nice_linear(total * 1.05)
    x = lambda v: L + v / hi * (W - L - R)
    H = T + RH * len(rows) + 48
    desc = "; ".join(f"{lab}: " + ", ".join(f"{p} {v:.0f} {unit}" for p, v in zip(parts, vs)) for lab, vs, _ in rows)
    o = svg_open(title, H, desc)
    for t in ticks:
        o.append(f'<line class="grid" x1="{x(t):.1f}" x2="{x(t):.1f}" y1="{T - 6}" y2="{T + RH * len(rows)}"/>')
        o.append(f'<text class="tick" x="{x(t):.1f}" y="{T + RH * len(rows) + 16}" text-anchor="middle">{t:g}</text>')
    o.append(f'<text class="tick unit" x="{x(hi) + 22:.1f}" y="{T + RH * len(rows) + 16}" text-anchor="start">{unit}</text>')
    for r, (lab, vs, note) in enumerate(rows):
        cy = T + RH * r + RH / 2
        o.append(f'<text class="rowlabel" x="{L - 10}" y="{cy + 4:.1f}" text-anchor="end">{escape(lab)}</text>')
        start = 0
        for k, v in enumerate(vs, 1):
            if v <= 0:
                continue
            o.append(f'<rect class="bar s{k}" x="{x(start):.1f}" y="{cy - 10:.1f}" width="{x(start + v) - x(start):.1f}" height="20"><title>{escape(lab)} \u00b7 {escape(parts[k - 1])}: {v:.0f} {unit}</title></rect>')
            start += v
        o.append(f'<text class="val" x="{x(start) + 8:.1f}" y="{cy + 4:.1f}">{start:.0f} {unit}{escape(note)}</text>')
    ly, lx = H - 8, L
    for k, part in enumerate(parts, 1):
        o.append(f'<rect class="bar s{k}" x="{lx}" y="{ly - 10}" width="12" height="12"/><text class="legend" x="{lx + 18}" y="{ly}">{escape(part)}</text>')
        lx += 30 + 7 * len(part)
    o.append("</svg></div>")
    (OUT / f"{name}.html").write_text("\n".join(o) + "\n")

D = json.loads((ROOT / "data" / "cache-w1m-s3.json").read_text())


def pick(rows, **kw):
    return next(r for r in rows if all(r[k] == v for k, v in kw.items()))



rows = [(f"{q['offered']} per second", q) for q in D["qps"] if q["phase"] == "later_waves"]
chart("cache-qps", "Query latency at 12, 48 and 192 queries per second, 8 segments", rows, "ms")
nq = D.get("nq")
if nq:
    chart("cache-nq-ends", "Latency per question: the first and the last 1,000 questions",
          [("no disk tier, first 1,000", nq["none"][0]), ("1 GiB disk, first 1,000", nq["1 GiB"][0]),
           ("no disk tier, last 1,000", nq["none"][-1]), ("1 GiB disk, last 1,000", nq["1 GiB"][-1])], "ms")
    chart("cache-nq-matches", "Questions answered with no GET, by documents matched (of 1M)",
          [(f"{b['label']} ({b['n']:,} questions)", b) for b in D["nq_cached_by_matches"]], "ms")
if nq:
    lines("cache-nq-gets", "S3 requests per question, over a stream of 10,000 real questions",
          [("no disk tier", [w["gets_per_q"] for w in nq["none"]]),
           ("256 MiB disk", [w["gets_per_q"] for w in nq["256 MiB"]]),
           ("1 GiB disk", [w["gets_per_q"] for w in nq["1 GiB"]])],
          "thousands of questions into the stream (1 = the first 1,000)", "GETs per question", "GETs per question")
    chart("cache-nq-latency", "Latency per question, 8 segments",
          [("no disk tier, last 1,000", nq["none"][-1]),
           ("256 MiB disk, last 1,000", nq["256 MiB"][-1]),
           ("1 GiB disk, last 1,000", nq["1 GiB"][-1]),
           ("question with no GET", D["nq_by_gets"]["no_get"])], "ms")
rp = D["refresh"]["foyer_pcts"]
chart("cache-refresh", "Picking up a commit, 8 segments",
      [("refresh after a commit", rp["commit"]), ("check, nothing changed", rp["poll"])], "ms")
rs = {r["state"]: r for r in D["restart"]["8"] if r["variant"] == "foyer"}
nodisk = next(r for r in D["restart"]["8"] if r["variant"] == "memory" and r["state"] == "empty")
bars("cache-restart", "Opening the index in a new process, 8 segments (mean of 3)",
     [("no disk tier", [0, nodisk["open_ms"]], f", {nodisk['open_gets']} GETs"),
      ("empty disk cache", [rs["empty"]["cache_open_ms"], rs["empty"]["open_ms"] - rs["empty"]["cache_open_ms"]], f", {rs['empty']['open_gets']} GETs"),
      ("filled disk cache", [rs["populated"]["cache_open_ms"], rs["populated"]["open_ms"] - rs["populated"]["cache_open_ms"]], f", {rs['populated']['open_gets']} GET")],
     "ms", ["opening the cache", "opening the index"])
print("wrote cache charts")
