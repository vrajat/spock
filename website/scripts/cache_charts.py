#!/usr/bin/env python3
"""Draw the segment-cache percentile charts from data/cache-w1m-s3.json
(made by scripts/cache_extract.py) into snippets/charts/cache-*.html."""
import json, pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from charts import ROOT, chart  # noqa: E402

D = json.loads((ROOT / "data" / "cache-w1m-s3.json").read_text())
NAME = {"foyer": "cache", "memory": "32 MiB RAM only"}


def pick(rows, **kw):
    return next(r for r in rows if all(r[k] == v for k, v in kw.items()))


rows = []
for segs in ("1", "8"):
    s = D["steps"][segs]
    label = f"{segs} segment{'s' if segs != '1' else ''}"
    rows.append((f"{label}, cache", pick(s, variant="foyer", phase="steady")))
    rows.append((f"{label}, RAM only", pick(s, variant="memory", phase="steady")))
chart("cache-steady", "Warm query latency on S3: disk cache vs 32 MiB RAM only", rows, "ms")

rows = []
for segs in ("1", "8"):
    s = D["steps"][segs]
    label = f"{segs} segment{'s' if segs != '1' else ''}"
    rows.append((f"{label}, first pass", pick(s, variant="foyer", phase="first_pass")))
    rows.append((f"{label}, after", pick(s, variant="foyer", phase="steady")))
chart("cache-fill", "Query latency with the disk cache: first pass vs later passes", rows, "ms")

rows = [(f"{q['offered']}/s, {'cache' if q['variant'] == 'foyer' else 'RAM only'}", q)
        for q in D["qps"] if q["phase"] == "later_waves"]
rows.sort(key=lambda r: (r[0].endswith("RAM only"), int(r[0].split("/")[0])))
chart("cache-qps", "Query latency at 12, 48 and 192 queries per second, 8 segments", rows, "ms")
print("wrote cache charts")
