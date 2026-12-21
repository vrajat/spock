#!/usr/bin/env python3
"""Draw the segment-cache percentile charts from data/cache-w1m-s3.json
(made by scripts/cache_extract.py) into snippets/charts/cache-*.html."""
import json, pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from charts import ROOT, chart  # noqa: E402

D = json.loads((ROOT / "data" / "cache-w1m-s3.json").read_text())


def pick(rows, **kw):
    return next(r for r in rows if all(r[k] == v for k, v in kw.items()))


rows = []
for segs in ("1", "8"):
    s = D["steps"][segs]
    label = f"{segs} segment{'s' if segs != '1' else ''}"
    rows.append((f"{label}, first pass", pick(s, variant="foyer", phase="first_pass")))
    rows.append((f"{label}, after", pick(s, variant="foyer", phase="steady")))
chart("cache-fill", "Query latency on S3 with the disk cache: first pass vs later passes", rows, "ms")

rows = [(f"{q['offered']} per second", q) for q in D["qps"] if q["phase"] == "later_waves"]
chart("cache-qps", "Query latency at 12, 48 and 192 queries per second, 8 segments", rows, "ms")
nq = D.get("nq")
if nq:
    rows = [(f"queries {w['first']:,}\u2013{w['first'] + w['n'] - 1:,}", w) for w in nq["1 GiB"]]
    chart("cache-nq-curve", "Natural Questions, 1 GiB disk tier: latency per 1,000 queries", rows, "ms")
    rows = [(f"{k} disk tier" if k != "none" else "no disk tier", nq[k][-1]) for k in ("none", "256 MiB", "1 GiB")]
    chart("cache-nq-last", "Natural Questions: the last 1,000 of 10,000 queries", rows, "ms")
print("wrote cache charts")
