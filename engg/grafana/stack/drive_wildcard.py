#!/usr/bin/env python3
"""Capture stock Grafana's wildcard/regex requests (#31 item / #43).

Drives Grafana's own POST /api/ds/query with the seeded `wildcard-logs` corpus
(seed/wildcard-seed.ndjson) and target models in seed/wildcard-*-target.json:
the reported `Http*` wildcard query and `/Http.*/` regex query, both entered
as the stock Lucene logs query. The stock OpenSearch data source builds the
OpenSearch request, so the recording proxy captures the exact query_string
clause, analyze_wildcard flag, range/sort/fields envelope and response hits.

The script asserts both the Grafana frames and the exact captured request and
response bytes against the 12-document corpus before the capture is sanitized.

Exit code 0 only if every assert passes.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
GRAFANA = "http://localhost:3300"
PROXY = "http://localhost:19200"
CAPTURE = HERE / ".state" / "captures" / "capture.jsonl"
SEED = HERE / "seed"

FROM_MS = 1797768000000  # 2026-12-20T12:00:00.000Z
TO_MS = 1797768179999    # 2026-12-20T12:02:59.999Z

# Both `Http*` and `/Http.*/` hit the same eight docs on the pinned OpenSearch
# reference stack, newest first: body text matches case-insensitively after
# the field analyzer lowercases the wildcard/regex, while the keyword `title`
# matches only `HttpOnly` (case-sensitive `Http*`/`/Http.*/` on the keyword).
EXPECTED_IDS = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-camel",
    "http-title-only",
    "http-lower",
]
EXPECTED_TIMES = [
    1797768179999,
    1797768170000,
    1797768120000,
    1797768090000,
    1797768060000,
    1797768030000,
    1797768020000,
    1797768000000,
]
EXPECTED_SORTS = [[ts] for ts in EXPECTED_TIMES]
EXPECTED_AGG_BUCKETS = [
    (1797768000000, 3),
    (1797768060000, 2),
    (1797768120000, 3),
]


def post_json(url: str, payload: dict) -> dict:
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(), method="POST"
    )
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def mark(label: str) -> None:
    req = urllib.request.Request(
        f"{PROXY}/_spockcapture/mark/{label}", data=b"", method="POST"
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        resp.read()


def ds_query(target_file: str) -> dict:
    target = json.loads((SEED / target_file).read_text())
    payload = {"queries": [target], "from": str(FROM_MS), "to": str(TO_MS)}
    return post_json(f"{GRAFANA}/api/ds/query", payload)


def frame_fields(frame: dict) -> dict:
    rows = {}
    for i, field in enumerate(frame.get("schema", {}).get("fields", [])):
        rows[field.get("name", field.get("type"))] = frame["data"]["values"][i]
    return rows


def assert_logs_frames(label: str, result: dict) -> None:
    query = result["results"]["A"]
    assert query.get("status") == 200, query.get("status")
    assert not query.get("error"), query.get("error")
    frames = query["frames"]
    assert len(frames) == 1, len(frames)
    frame = frames[0]
    fields = frame_fields(frame)
    assert fields["_id"] == EXPECTED_IDS, fields["_id"]
    assert fields["@timestamp"] == EXPECTED_TIMES, fields["@timestamp"]
    assert frame["schema"]["meta"]["custom"]["total"] == len(EXPECTED_IDS), frame["schema"]
    print(f"   {label}: Grafana logs frame {len(EXPECTED_IDS)} hits OK")


def capture_entries() -> list[dict]:
    try:
        lines = CAPTURE.read_text().splitlines()
    except FileNotFoundError:
        return []
    return [json.loads(line) for line in lines if line.strip()]


def flow_entries(label: str, timeout: float = 10.0) -> list[dict]:
    deadline = time.time() + timeout
    while True:
        lines = capture_entries()
        found = None
        for i, rec in enumerate(lines):
            if rec.get("marker") == label:
                found = i
                break
        if found is not None:
            rest = lines[found + 1:]
            stop = next((i for i, r in enumerate(rest) if "marker" in r), len(rest))
            entries = rest[:stop]
            if entries:
                return entries
        if time.time() >= deadline:
            raise AssertionError(f"no proxy capture recorded for flow {label}")
        time.sleep(0.1)


def parse_msearch(entry: dict) -> tuple[dict, dict]:
    assert entry["method"] == "POST" and entry["path"] == "/_msearch", (
        entry["method"],
        entry["path"],
    )
    assert entry["query"] == {"max_concurrent_shard_requests": ["5"]}, entry["query"]
    assert entry["request_headers"].get("content-type") == "application/x-ndjson", (
        entry["request_headers"]
    )
    assert entry["request_headers"].get("user-agent") == "Grafana", entry["request_headers"]
    body = entry["request_body"]["text"]
    lines = [line for line in body.splitlines() if line]
    assert len(lines) == 2, f"expected one NDJSON pair, got {len(lines)} lines"
    return json.loads(lines[0]), json.loads(lines[1])


def expected_body(query: str) -> dict:
    return {
        "aggs": {
            "1": {
                "date_histogram": {
                    "field": "@timestamp",
                    "interval": "1m",
                    "min_doc_count": 0,
                    "extended_bounds": {"min": FROM_MS, "max": TO_MS},
                    "format": "epoch_millis",
                }
            }
        },
        "docvalue_fields": ["@timestamp"],
        "fields": [
            {"field": "@timestamp", "format": "strict_date_optional_time_nanos"}
        ],
        "query": {
            "bool": {
                "filter": [
                    {
                        "range": {
                            "@timestamp": {
                                "format": "epoch_millis",
                                "gte": FROM_MS,
                                "lte": TO_MS,
                            }
                        }
                    },
                    {
                        "query_string": {
                            "analyze_wildcard": True,
                            "query": query,
                        }
                    },
                ]
            }
        },
        "size": 500,
        "sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}
        ],
    }


def assert_flow_capture(label: str, query: str) -> None:
    entries = flow_entries(label)
    assert len(entries) == 1, [(e["method"], e["path"]) for e in entries]

    header, body = parse_msearch(entries[0])
    assert header == {
        "ignore_unavailable": True,
        "index": "wildcard-logs",
        "search_type": "query_then_fetch",
    }, header
    assert body == expected_body(query), body

    response = json.loads(entries[0]["response_body"]["text"])
    assert list(response) == ["took", "responses"], list(response)
    assert len(response["responses"]) == 1, response
    item = response["responses"][0]
    assert item["status"] == 200, item.get("status")
    assert item["hits"]["total"] == {"value": len(EXPECTED_IDS), "relation": "eq"}, (
        item["hits"]["total"]
    )
    assert item["hits"]["max_score"] is None, item["hits"]["max_score"]
    hits = item["hits"]["hits"]
    assert [h["_id"] for h in hits] == EXPECTED_IDS, [h["_id"] for h in hits]
    assert [h["sort"] for h in hits] == EXPECTED_SORTS, [h["sort"] for h in hits]
    assert all(h["_index"] == "wildcard-logs" for h in hits), hits
    assert all(h["_score"] is None for h in hits), hits
    assert [h["fields"]["@timestamp"][0] for h in hits] == [
        "2026-12-20T12:02:59.999Z",
        "2026-12-20T12:02:50.000Z",
        "2026-12-20T12:02:00.000Z",
        "2026-12-20T12:01:30.000Z",
        "2026-12-20T12:01:00.000Z",
        "2026-12-20T12:00:30.000Z",
        "2026-12-20T12:00:20.000Z",
        "2026-12-20T12:00:00.000Z",
    ], [h["fields"] for h in hits]
    buckets = item["aggregations"]["1"]["buckets"]
    got = [(b["key"], b["doc_count"]) for b in buckets]
    assert got == EXPECTED_AGG_BUCKETS, got
    assert [b["key_as_string"] for b in buckets] == [
        str(key) for key, _ in EXPECTED_AGG_BUCKETS
    ], buckets
    counts = [count for _, count in EXPECTED_AGG_BUCKETS]
    print(
        f"   {label}: POST _msearch query_string analyze_wildcard=true "
        f"query={query!r}; response {len(EXPECTED_IDS)} hits, buckets "
        f"{counts} OK"
    )


def main() -> int:
    flows = [
        ("wildcard-http-star", "wildcard-http-star-target.json", "Http*"),
        (
            "wildcard-regex-http-dot-star",
            "wildcard-regex-http-dot-star-target.json",
            "/Http.*/",
        ),
    ]
    for label, target, query in flows:
        mark(label)
        result = ds_query(target)
        assert_logs_frames(label, result)
        assert_flow_capture(label, query)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"ASSERT FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
    except urllib.error.HTTPError as exc:
        print(f"HTTP {exc.code}: {exc.read().decode()[:1000]}", file=sys.stderr)
        sys.exit(1)
