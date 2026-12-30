#!/usr/bin/env python3
"""Drive the Explore-logs and count-panel flows through Grafana's own
/api/ds/query and assert the acceptance numbers from #26.

Stock Grafana's backend plugin builds the OpenSearch requests, so what the
capture proxy records here is what Explore and a dashboard emit. With
--marker-prefix the same flows are labeled for the URL-prefix probe.

Exit code 0 only if every assert passes.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request

GRAFANA = "http://localhost:3300"
PROXY = "http://localhost:19200"
DS_UID = "spock-checkout"

FROM_MS = 1797768000000  # 2026-12-20T12:00:00.000Z
TO_MS = 1797768179999    # 2026-12-20T12:02:59.999Z

BUCKET_STARTS = [1797768000000, 1797768060000, 1797768120000]

LOGS_BODIES_DESC = [
    "timeout writing confirmation",  # at-end   12:02:59.999
    "timeout retrying inventory",    # retry    12:00:42.000
    "timeout contacting inventory",  # at-start 12:00:00.000
]
COUNT_CHECKOUT_TIMEOUT = [2, 0, 1]
COUNT_BODY_TIMEOUT = [2, 1, 1]


def post(url: str, payload: dict | list | str, content_type: str) -> dict:
    data = payload.encode() if isinstance(payload, str) else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, method="POST")
    req.add_header("Content-Type", content_type)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def mark(label: str) -> None:
    req = urllib.request.Request(f"{PROXY}/_spockcapture/mark/{label}", data=b"", method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        resp.read()


def ds_query(query: str, extras: dict, uid: str) -> dict:
    target = {
        "refId": "A",
        "datasource": {"type": "grafana-opensearch-datasource", "uid": uid},
        "query": query,
        "queryType": "lucene",
        "intervalMs": 60000,
        "maxDataPoints": 1000,
    }
    target.update(extras)
    return post(
        GRAFANA + "/api/ds/query",
        {"queries": [target], "from": str(FROM_MS), "to": str(TO_MS)},
        "application/json",
    )


def frames(result: dict) -> list[dict]:
    return result["results"]["A"]["frames"]


def field_values(frame: dict, predicate) -> tuple[str, list] | None:
    schema = frame.get("schema", {}).get("fields", [])
    for i, f in enumerate(schema):
        if predicate(f):
            return f.get("name", f.get("type")), frame["data"]["values"][i]
    return None


def is_time(f: dict) -> bool:
    return f.get("type") == "time"


def logs_extras() -> dict:
    return {
        "luceneQueryType": "",
        "format": "logs",
        "timeField": "@timestamp",
        "metrics": [{"id": "1", "type": "logs", "settings": {"size": "500"}}],
        "bucketAggs": [],
    }


def count_extras() -> dict:
    return {
        "luceneQueryType": "Metric",
        "format": "time_series",
        "timeField": "@timestamp",
        "metrics": [{"id": "1", "type": "count"}],
        "bucketAggs": [
            {
                "id": "2",
                "type": "date_histogram",
                "field": "@timestamp",
                "settings": {"interval": "60s", "min_doc_count": "0", "trimEdges": "0"},
            }
        ],
    }


def assert_logs(query: str, label: str, uid: str, dump) -> None:
    result = ds_query(query, logs_extras(), uid)
    if dump:
        dump.write(f"=== {label} logs response\n{json.dumps(result, indent=2)}\n")
    assert not result["results"]["A"].get("error"), result["results"]["A"].get("error")
    # The message column: the string field with the most non-empty values.
    best = None
    for frame in frames(result):
        for i, f in enumerate(frame.get("schema", {}).get("fields", [])):
            vals = frame["data"]["values"][i]
            if vals and all(isinstance(v, str) for v in vals if v is not None):
                score = sum(1 for v in vals if v)
                if best is None or score > best[1]:
                    best = (vals, score)
    assert best is not None, f"{label}: no message column in response frames"
    got = [v for v in best[0] if v]
    assert got == LOGS_BODIES_DESC, f"{label}: log order\n  got      {got}\n  expected {LOGS_BODIES_DESC}"
    print(f"   {label}: logs newest-first OK ({len(got)} rows)")


def assert_counts(query: str, expected: list[int], label: str, uid: str, dump) -> None:
    result = ds_query(query, count_extras(), uid)
    if dump:
        dump.write(f"=== {label} counts response\n{json.dumps(result, indent=2)}\n")
    assert not result["results"]["A"].get("error"), result["results"]["A"].get("error")
    got_times = None
    got_counts = None
    for frame in frames(result):
        t = field_values(frame, is_time)
        nums = [
            (i, f)
            for i, f in enumerate(frame.get("schema", {}).get("fields", []))
            if f.get("type") == "number"
        ]
        if t and nums:
            got_times = t[1]
            got_counts = frame["data"]["values"][nums[0][0]]
            break
    assert got_times is not None, f"{label}: no time series frame in response"
    got = list(zip(got_times, got_counts))
    want = list(zip(BUCKET_STARTS, expected))
    assert got == want, f"{label}: per-minute counts\n  got      {got}\n  expected {want}"
    print(f"   {label}: counts {expected} OK (including empty bucket)")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--marker-prefix", default="", help="label prefix, e.g. 'prefix-' for the URL-prefix probe")
    ap.add_argument("--ds-uid", default=DS_UID, help="data source uid to query through")
    ap.add_argument("--dump", help="file to append raw /api/ds/query responses to")
    args = ap.parse_args()
    p = args.marker_prefix
    dump = open(args.dump, "a") if args.dump else None
    try:
        mark(f"{p}explore-logs")
        assert_logs("title:checkout AND body:timeout", f"{p}explore-logs", args.ds_uid, dump)
        mark(f"{p}count-panel")
        assert_counts("title:checkout AND body:timeout", COUNT_CHECKOUT_TIMEOUT, f"{p}count-panel", args.ds_uid, dump)
        mark(f"{p}count-panel-body-timeout")
        assert_counts("body:timeout", COUNT_BODY_TIMEOUT, f"{p}count-panel-body-timeout", args.ds_uid, dump)
    finally:
        if dump:
            dump.close()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"ASSERT FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
    except urllib.error.HTTPError as exc:
        print(f"HTTP {exc.code}: {exc.read().decode()[:400]}", file=sys.stderr)
        sys.exit(1)
