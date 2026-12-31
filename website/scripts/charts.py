#!/usr/bin/env python3
"""Draw the percentile charts as static inline SVG.

Reads data/w1m-s3.json (made by scripts/extract.py) and writes one HTML
fragment per chart into snippets/charts/. Pages include a fragment with
pymdownx.snippets, for example:  --8<-- "snippets/charts/cold-query.html"

One row per metric: a dot each for p50, p90 and p99 on a shared axis, joined by
a faint thick line from p50 to p99. p50 is labelled below its dot, p90 above,
p99 to the right. The axis is log when the values span more than 10x. Fills
and text come from CSS classes in docs/stylesheets/extra.css.
"""
import json, math, pathlib
from xml.sax.saxutils import escape

ROOT = pathlib.Path(__file__).resolve().parent.parent
DATA = json.loads((ROOT / "data" / "w1m-s3.json").read_text())
OUT = ROOT / "snippets" / "charts"

# The drawing is as wide as the reading column, so 1 unit is about 1 px there.
W, RIGHT, TOP, ROW, BOTTOM = 620, 56, 36, 56, 34
CHAR = 7.2  # advance of one 12 px JetBrains Mono character
KEYS = ("p50", "p90", "p99")


def nice_linear(hi):
    raw = hi / 5
    mag = 10 ** math.floor(math.log10(raw))
    for m in (1, 2, 2.5, 5, 10):
        if raw <= m * mag:
            step = m * mag
            break
    top = math.ceil(hi / step) * step
    return top, [i * step for i in range(int(round(top / step)) + 1)]


def log_ticks(lo, hi):
    ticks = []
    k = math.floor(math.log10(lo))
    while 10 ** k <= hi * 1.0001:
        for m in (1, 2, 5):
            v = m * 10 ** k
            if lo <= v <= hi:
                ticks.append(v)
        k += 1
    return ticks


def fmt(v, dec):
    if dec == "int":
        return f"{v:,.0f}"
    if v >= 100:
        return f"{v:,.0f}"
    if v >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def svg_open(title, h, desc):
    t = escape(title, {'"': "&quot;"})
    return ['<div class="pct">', f'<div class="ctitle">{escape(title)}</div>',
            f'<svg viewBox="0 0 {W} {h}" role="img" aria-label="{t}" xmlns="http://www.w3.org/2000/svg">',
            f"<title>{escape(title)}</title><desc>{escape(desc)}</desc>"]


def chart(name, title, rows, unit, dec="auto"):
    """rows: list of (label, {p50,p90,p99})."""
    vals = [r[1][k] for r in rows for k in KEYS]
    lo_v, hi_v = min(vals), max(vals)
    log = hi_v / lo_v > 10
    left = 22 + CHAR * max(len(r[0]) for r in rows)
    left = max(left, 22 + CHAR * len(f"{unit} (log scale)"))
    plot_w = W - left - RIGHT
    if log:
        lo = 10 ** math.floor(math.log10(lo_v * 0.8))
        hi = 10 ** math.ceil(math.log10(hi_v * 1.15))
        ticks = log_ticks(lo, hi)
        if plot_w / len(ticks) < 34:  # keep powers of ten when labels would touch
            ticks = [t for t in ticks if abs(math.log10(t) - round(math.log10(t))) < 1e-9]
        f = lambda v: left + (math.log10(v) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * plot_w
    else:
        hi, ticks = nice_linear(hi_v * 1.05)
        lo = 0
        f = lambda v: left + (v - lo) / (hi - lo) * plot_w
    H = TOP + ROW * len(rows) + BOTTOM
    desc = "; ".join(
        f"{lab}: p50 {fmt(v['p50'], dec)}, p90 {fmt(v['p90'], dec)}, p99 {fmt(v['p99'], dec)} {unit}" for lab, v in rows
    )
    o = svg_open(title, H, f"{desc}. Axis is {'logarithmic' if log else 'linear'}.")
    for t in ticks:
        x = f(t)
        o.append(f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{TOP - 8}" y2="{TOP + ROW * len(rows)}"/>')
        o.append(f'<text class="tick" x="{x:.1f}" y="{TOP - 14}" text-anchor="middle">{fmt(t, "int" if t >= 1 or dec == "int" else "auto") if t >= 1 else (f"{t:g}")}</text>')
    o.append(f'<text class="tick unit" x="{left - 14}" y="{TOP - 14}" text-anchor="end">{escape(unit)}{" (log scale)" if log else ""}</text>')
    for i, (lab, v) in enumerate(rows):
        cy = TOP + ROW * i + ROW / 2
        if i:
            o.append(f'<line class="sep" x1="8" x2="{W - 8}" y1="{TOP + ROW * i}" y2="{TOP + ROW * i}"/>')
        o.append(f'<text class="rowlabel" x="{left - 14}" y="{cy + 4:.1f}" text-anchor="end">{escape(lab)}</text>')
        x50, x90, x99 = f(v["p50"]), f(v["p90"]), f(v["p99"])
        o.append(f'<line class="span" x1="{x50:.1f}" x2="{x99:.1f}" y1="{cy:.1f}" y2="{cy:.1f}"/>')
        for k, x in (("p50", x50), ("p90", x90), ("p99", x99)):
            tip = f"{lab} \u00b7 {k}: {fmt(v[k], dec)} {unit}"
            o.append(f'<circle class="dot {k}" cx="{x:.1f}" cy="{cy:.1f}" r="5.5"><title>{escape(tip)}</title></circle>')
        val = lambda k: fmt(v[k], dec)
        o.append(f'<text class="val" x="{x50:.1f}" y="{cy + 21:.1f}" text-anchor="middle">{val("p50")}</text>')
        o.append(f'<text class="val" x="{x90:.1f}" y="{cy - 12:.1f}" text-anchor="middle">{val("p90")}</text>')
        o.append(f'<text class="val" x="{x99 + 11:.1f}" y="{cy + 4:.1f}" text-anchor="start">{val("p99")}</text>')
    ly = TOP + ROW * len(rows) + 20
    lx = left
    for k in KEYS:
        o.append(f'<circle class="dot {k}" cx="{lx}" cy="{ly}" r="5"/><text class="legend" x="{lx + 11}" y="{ly + 4}">{k}</text>')
        lx += 62
    o.append("</svg></div>")
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.html").write_text("\n".join(o) + "\n")


def throughput(name, title, steps, xlog=False, xlabel="reader processes", what="readers"):
    """Queries/s against reader count (linear x axis from 0), with the ideal line N x qps(1)."""
    L = 70
    plot_w = W - L - RIGHT
    ns = [st["readers"] for st in steps]
    q1 = steps[0]["qps"] / steps[0]["readers"]
    ideal = [q1 * n for n in ns]
    top = max(ideal + [st["qps"] for st in steps])
    if xlog:
        lo_y = 10 ** math.floor(math.log10(min(st["qps"] for st in steps) * 0.8))
        hi = 10 ** math.ceil(math.log10(top * 1.1))
        ticks = log_ticks(lo_y, hi)
    else:
        hi, ticks = nice_linear(top * 1.05)
    PH = 260
    if xlog:
        x = lambda n: L + 12 + math.log2(n / ns[0]) / math.log2(ns[-1] / ns[0]) * (plot_w - 12)
    else:
        x = lambda n: L + n / ns[-1] * plot_w
    if xlog:
        y = lambda v: TOP + PH - (math.log10(v) - math.log10(lo_y)) / (math.log10(hi) - math.log10(lo_y)) * PH
    else:
        y = lambda v: TOP + PH - v / hi * PH
    H = TOP + PH + 64
    desc = "; ".join(f"{st['readers']} readers: {st['qps']:,.1f} queries/s" for st in steps)
    o = svg_open(title, H, f"{desc}. Dashed line: perfect scaling from one reader.")
    for t in ticks:
        o.append(f'<line class="grid" x1="{L}" x2="{W - RIGHT}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>')
        o.append(f'<text class="tick" x="{L - 10}" y="{y(t) + 4:.1f}" text-anchor="end">{t:,.0f}</text>')
    o.append(f'<text class="tick unit" x="{L - 30}" y="{TOP - 14}" text-anchor="start">queries/s{" (log)" if xlog else ""}</text>')
    for n in (ns if xlog else [0] + ns):
        o.append(f'<text class="tick" x="{x(n):.1f}" y="{TOP + PH + 18}" text-anchor="middle">{n}</text>')
    o.append(f'<text class="tick unit" x="{L + plot_w / 2:.1f}" y="{TOP + PH + 36}" text-anchor="middle">{xlabel}{" (log)" if xlog else ""}</text>')
    pts = " ".join(f"{x(n):.1f},{y(v):.1f}" for n, v in zip(ns, ideal) if v <= hi)
    o.append(f'<polyline class="ideal" points="{pts}"/>')
    pts = " ".join(f"{x(st['readers']):.1f},{y(st['qps']):.1f}" for st in steps)
    o.append(f'<polyline class="measured" points="{pts}"/>')
    for st in steps:
        cx, cy = x(st["readers"]), y(st["qps"])
        tip = f"{st['readers']} {what} · {st['qps']:,.1f} queries/s ({st['speedup']:.2f}x), p50 {fmt(st['ms']['p50'], 'auto')} ms, CPU {st['cpu_busy'] * 100:.0f}%"
        o.append(f'<circle class="dot p50" cx="{cx:.1f}" cy="{cy:.1f}" r="5.5"><title>{escape(tip)}</title></circle>')
        o.append(f'<text class="val" x="{cx:.1f}" y="{cy - 12:.1f}" text-anchor="middle">{st["qps"]:,.0f}</text>')
    lx, ly = L, H - 6
    o.append(f'<circle class="dot p50" cx="{lx}" cy="{ly - 4}" r="5"/><text class="legend" x="{lx + 11}" y="{ly}">measured</text>')
    o.append(f'<line class="ideal" x1="{lx + 100}" x2="{lx + 128}" y1="{ly - 4}" y2="{ly - 4}"/><text class="legend" x="{lx + 134}" y="{ly}">perfect scaling ({what} x the rate at 1)</text>')
    o.append("</svg></div>")
    (OUT / f"{name}.html").write_text("\n".join(o) + "\n")


def main():
    c, w, segs = DATA["cold"], DATA["warm"], DATA["segments"]
    chart("cold-query", "Cold query on S3: open, query and total time",
          [("open (5 rounds)", c["open_ms"]), ("query (3 rounds)", c["query_ms"]), ("open + query", c["total_ms"])], "ms")
    chart("cold-gets", "GET requests in the query phase of a cold query", [("GETs per query", c["query_gets"])], "GETs", "int")
    chart("cold-bytes", "Bytes read by the query phase of a cold query", [("KiB read per query", c["query_kib"])], "KiB", "int")
    chart("cold-vs-warm", "Time to answer on S3: cold process vs warm reader",
          [("cold process, open + query", c["total_ms"]), ("warm reader", w["ms"])], "ms")
    cats = sorted(w["by_category"].items(), key=lambda kv: kv[1]["p50"])
    chart("warm-categories", "Warm query latency on S3 by query category", [(k, v) for k, v in cats], "ms")
    rows = []
    for s in segs:
        rows.append((f"{s['n']} segment{'s' if s['n'] > 1 else ''}, cold", s["cold_total_ms"]))
    for s in segs:
        rows.append((f"{s['n']} segment{'s' if s['n'] > 1 else ''}, warm", s["warm_ms"]))
    chart("segments-latency", "Query latency on S3 by segment count, cold and warm", rows, "ms")
    chart("segments-gets", "GET requests in the query phase of a cold query, by segment count",
          [(f"{s['n']} segment{'s' if s['n'] > 1 else ''}", s["query_gets"]) for s in segs], "GETs", "int")
    sc = DATA.get("scale")
    if sc:
        for mode, label in (("s3", "every query reads from S3"), ("warm", "warm disk cache")):
            steps = sc["modes"][mode]
            throughput(f"scale-{mode}-qps", f"Queries per second by number of reader processes, {label}", steps)
            chart(f"scale-{mode}-latency", f"Query latency by number of reader processes, {label}",
                  [(f"{st['readers']} reader{'s' if st['readers'] > 1 else ''}", st["ms"]) for st in steps], "ms")
    inf = DATA.get("inflight")
    if inf:
        s3 = [st for st in inf["s3"]["steps"] if st["readers"] <= 64]
        throughput("inflight-s3-qps", "One reader process: queries per second by queries in flight, every query reading from S3",
                   s3, xlog=True, xlabel="queries in flight (one process)", what="in flight")
        chart("inflight-s3-latency", "One reader process: latency by queries in flight, reading from S3",
              [(f"{st['readers']} in flight", st["ms"]) for st in s3], "ms")
        w = inf["warm"]["steps"]
        throughput("inflight-warm-qps", "One reader process: queries per second by queries in flight, warm disk cache",
                   w, xlog=True, xlabel="queries in flight (one process)", what="in flight")
    print("wrote", len(list(OUT.glob("*.html"))), "charts")


if __name__ == "__main__":
    main()
