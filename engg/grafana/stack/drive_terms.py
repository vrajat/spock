#!/usr/bin/env python3
"""Capture stock Grafana's terms-by-attribute panel and Raw Data requests
(#31 item 3 / #37, and GitHub #2 item 5).

Drives Grafana's own POST /api/ds/query with the dashboard panel target models
in seed/terms-*-target.json (a Count metric grouped by the `container` attribute
through the stock Terms bucket aggregation, with the default Date Histogram
nested inside it, plus the terms-only shape) and seed/raw-data-target.json (the
stock Explore/Metric panel query type switched to `Raw Data`: luceneQueryType
RawData, metric raw_data with default settings). The stock OpenSearch data
source builds every OpenSearch request, so the recording proxy captures what a
dashboard panel emits.

The script asserts the exact request blocks and stock OpenSearch responses
against the seven-event attribute corpus (attribute-logs, five events inside
the fixed range). Raw Data's default `@timestamp` + `_doc` sort is captured as
the request behind the GitHub #2 item 5 `[sort] supports a single field` report.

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

BUCKET_STARTS = [1797768000000, 1797768060000, 1797768120000]

# The 2026-12-20 12:00-12:02 range over attribute-logs: worker at 12:00 (2)
# and 12:01 (1), db at 12:01 (1), api at 12:02 (1).
SERVICE_BUCKETS = [
    ("worker", 3, [2, 1, 0]),
    ("db", 1, [0, 1, 0]),
    ("api", 1, [0, 0, 1]),
]
TERMS_BUCKETS = [("worker", 3), ("db", 1), ("api", 1)]

RAW_DATA_IDS = ["at-end", "success", "other-service", "retry", "at-start"]
RAW_DATA_SORTS = [
    [1797768179999, 5],
    [1797768105000, 4],
    [1797768065000, 3],
    [1797768042000, 2],
    [1797768000000, 1],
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


def frames(result: dict) -> list[dict]:
    query = result["results"]["A"]
    assert not query.get("error"), query.get("error")
    return query["frames"]


def frame_fields(frame: dict) -> dict:
    rows = {}
    for i, field in enumerate(frame.get("schema", {}).get("fields", [])):
        rows[field.get("name", field.get("type"))] = frame["data"]["values"][i]
    return rows


def assert_service_frames(result: dict) -> None:
    got = {}
    for frame in frames(result):
        fields = frame_fields(frame)
        labels = None
        for field in frame["schema"]["fields"]:
            if field.get("type") == "number":
                labels = field.get("labels")
        assert labels and set(labels) == {"container"}, labels
        got[labels["container"]] = (fields["Time"], fields["Value"])
    assert list(got) == ["worker", "db", "api"], list(got)
    for key, _total, expected in SERVICE_BUCKETS:
        times, values = got[key]
        assert times == BUCKET_STARTS, (key, times)
        assert values == expected, (key, values, expected)
    print("   terms-service-breakdown: per-container series worker=[2,1,0] db=[0,1,0] api=[0,0,1] OK")


def assert_terms_frames(result: dict) -> None:
    fs = frames(result)
    assert len(fs) == 1, len(fs)
    fields = frame_fields(fs[0])
    got = list(zip(fields["container"], fields["Count"]))
    want = [(key, count) for key, count in TERMS_BUCKETS]
    assert got == want, f"terms-only frame\n  got      {got}\n  expected {want}"
    print("   terms-only: bucket table worker=3 db=1 api=1 OK")


def assert_raw_data_frames(result: dict) -> None:
    fs = frames(result)
    assert len(fs) == 1, len(fs)
    fields = frame_fields(fs[0])
    assert fields["_id"] == RAW_DATA_IDS, fields["_id"]
    assert fields["@timestamp"] == [row[0] for row in RAW_DATA_SORTS], fields["@timestamp"]
    print("   raw-data-sort: hits at-end, success, other-service, retry, at-start OK")


def capture_entries() -> list[dict]:
    try:
        lines = CAPTURE.read_text().splitlines()
    except FileNotFoundError:
        return []
    entries = []
    for line in lines:
        if not line.strip():
            continue
        rec = json.loads(line)
        entries.append(rec)
    return entries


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
    assert entry["method"] == "POST" and entry["path"] == "/_msearch", (entry["method"], entry["path"])
    assert entry["query"] == {"max_concurrent_shard_requests": ["5"]}, entry["query"]
    assert entry["request_headers"].get("content-type") == "application/x-ndjson", entry["request_headers"]
    body = entry["request_body"]["text"]
    lines = [line for line in body.splitlines() if line]
    assert len(lines) == 2, f"expected one NDJSON pair, got {len(lines)} lines"
    return json.loads(lines[0]), json.loads(lines[1])


def assert_range_filter(query: dict) -> None:
    filters = query["bool"]["filter"]
    assert isinstance(filters, list) and len(filters) == 2, filters
    assert filters[0] == {
        "range": {
            "@timestamp": {
                "format": "epoch_millis",
                "gte": FROM_MS,
                "lte": TO_MS,
            }
        }
    }, filters[0]
    assert filters[1] == {
        "query_string": {"analyze_wildcard": True, "query": "*"}
    }, filters[1]


def assert_service_capture() -> None:
    entries = flow_entries("terms-service-breakdown")
    assert len(entries) == 2, [(e["method"], e["path"]) for e in entries]

    settings, search = entries
    assert settings["method"] == "GET", settings["method"]
    assert settings["path"] == "/attribute-logs/_settings/index.number_of_shards", settings["path"]
    assert settings["query"] == {"flat_settings": ["true"]}, settings["query"]
    assert settings["response_status"] == 200, settings["response_status"]
    settings_body = json.loads(settings["response_body"]["text"])
    assert settings_body == {
        "attribute-logs": {"settings": {"index.number_of_shards": "1"}}
    }, settings_body

    header, body = parse_msearch(search)
    assert header == {
        "ignore_unavailable": True,
        "index": "attribute-logs",
        "search_type": "query_then_fetch",
    }, header
    assert body["size"] == 0, body["size"]
    assert_range_filter(body["query"])
    assert list(body["aggs"]) == ["3"], list(body["aggs"])
    terms_agg = body["aggs"]["3"]
    assert terms_agg == {
        "terms": {
            "field": "container",
            "size": 10,
            "order": {"_key": "desc"},
            "min_doc_count": 1,
        },
        "aggs": {
            "2": {
                "date_histogram": {
                    "field": "@timestamp",
                    "interval": "1m",
                    "min_doc_count": 0,
                    "extended_bounds": {"min": FROM_MS, "max": TO_MS},
                    "format": "epoch_millis",
                }
            }
        },
    }, terms_agg

    response = json.loads(search["response_body"]["text"])
    item = response["responses"][0]
    assert item["status"] == 200, item.get("status")
    assert item["hits"]["total"] == {"value": 5, "relation": "eq"}, item["hits"]["total"]
    assert item["hits"]["max_score"] is None and item["hits"]["hits"] == [], item["hits"]
    agg = item["aggregations"]["3"]
    assert agg["doc_count_error_upper_bound"] == 0, agg
    assert agg["sum_other_doc_count"] == 0, agg
    assert list(agg["buckets"][i]["key"] for i in range(len(agg["buckets"]))) == [
        "worker", "db", "api"
    ], agg["buckets"]
    for bucket, (key, total, counts) in zip(agg["buckets"], SERVICE_BUCKETS):
        assert bucket["doc_count"] == total, bucket
        assert "key_as_string" not in bucket, bucket
        inner = bucket["2"]["buckets"]
        assert [b["key"] for b in inner] == BUCKET_STARTS, inner
        assert [b["key_as_string"] for b in inner] == [str(k) for k in BUCKET_STARTS], inner
        assert [b["doc_count"] for b in inner] == counts, inner
    print("   captured: GET _settings/index.number_of_shards before POST _msearch; terms 3 over date_histogram 2 (1m)")
    print("   response: outer worker=3 db=1 api=1, inner buckets 1797768000000/1797768060000/1797768120000")


def assert_terms_capture() -> None:
    entries = flow_entries("terms-only")
    assert len(entries) == 1, [(e["method"], e["path"]) for e in entries]

    header, body = parse_msearch(entries[0])
    assert header == {
        "ignore_unavailable": True,
        "index": "attribute-logs",
        "search_type": "query_then_fetch",
    }, header
    assert body["size"] == 0, body["size"]
    assert_range_filter(body["query"])
    assert list(body["aggs"]) == ["3"], list(body["aggs"])
    assert body["aggs"]["3"] == {
        "terms": {
            "field": "container",
            "size": 10,
            "order": {"_key": "desc"},
            "min_doc_count": 1,
        }
    }, body["aggs"]["3"]

    response = json.loads(entries[0]["response_body"]["text"])
    item = response["responses"][0]
    assert item["status"] == 200, item.get("status")
    assert item["hits"]["total"] == {"value": 5, "relation": "eq"}, item["hits"]["total"]
    assert item["hits"]["max_score"] is None and item["hits"]["hits"] == [], item["hits"]
    agg = item["aggregations"]["3"]
    assert agg["doc_count_error_upper_bound"] == 0, agg
    assert agg["sum_other_doc_count"] == 0, agg
    got = [(b["key"], b["doc_count"]) for b in agg["buckets"]]
    assert got == TERMS_BUCKETS, got
    assert all("key_as_string" not in b for b in agg["buckets"]), agg["buckets"]
    print("   captured: terms-only POST _msearch (no _settings); buckets worker=3 db=1 api=1, no date_histogram")


def assert_raw_data_capture() -> None:
    entries = flow_entries("raw-data-sort")
    assert len(entries) == 1, [(e["method"], e["path"]) for e in entries]

    header, body = parse_msearch(entries[0])
    assert header == {
        "ignore_unavailable": True,
        "index": "attribute-logs",
        "search_type": "query_then_fetch",
    }, header
    assert body == {
        "fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}],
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
                    {"query_string": {"analyze_wildcard": True, "query": "*"}},
                ]
            }
        },
        "size": 500,
        "sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
        ],
    }, body

    response = json.loads(entries[0]["response_body"]["text"])
    item = response["responses"][0]
    assert item["status"] == 200, item.get("status")
    assert item["hits"]["total"] == {"value": 5, "relation": "eq"}, item["hits"]["total"]
    assert item["hits"]["max_score"] is None, item["hits"]["max_score"]
    hits = item["hits"]["hits"]
    assert [h["_id"] for h in hits] == RAW_DATA_IDS, [h["_id"] for h in hits]
    assert [h["sort"] for h in hits] == RAW_DATA_SORTS, [h["sort"] for h in hits]
    assert all(h["_score"] is None for h in hits), hits
    assert all("_source" in h and "fields" in h for h in hits), hits
    print("   captured: Raw Data POST _msearch; sort @timestamp desc + _doc desc; fields @timestamp; size 500")
    print("   response: hits at-end, success, other-service, retry, at-start with [ts, _doc] sort values")


def main() -> int:
    mark("terms-service-breakdown")
    result = ds_query("terms-service-breakdown-target.json")
    assert_service_frames(result)
    assert_service_capture()

    mark("terms-only")
    result = ds_query("terms-only-target.json")
    assert_terms_frames(result)
    assert_terms_capture()

    mark("raw-data-sort")
    result = ds_query("raw-data-target.json")
    assert_raw_data_frames(result)
    assert_raw_data_capture()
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
