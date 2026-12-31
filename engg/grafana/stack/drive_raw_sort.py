#!/usr/bin/env python3
"""Capture stock Grafana's Raw Data sort request on equal timestamps (#42).

Drives Grafana's own POST /api/ds/query with the two target models in seed/:
raw-sort-ties-target.json (Raw Data, order desc) and
raw-sort-ties-asc-target.json (Raw Data, order asc). The stock OpenSearch data
source appends `_doc` to its `@timestamp` sort, so both directions capture the
two-entry `@timestamp` + `_doc` request shape and OpenSearch's tie-break order
over the raw-sort-ties corpus (eight docs in one shard, with a three-document
tie at 1797768060000 and a two-document tie at 1797768120000).

The script asserts the exact requests, statuses, hit ids, and per-hit
`[timestamp_ms, _doc]` sort arrays both from the Grafana frames and from the
proxy capture before any fixture is written. `--verify-fixture PATH` re-runs
the same assertions on a sanitized fixture so the shell script can sanitize to
a temporary directory and only install the fixture after it validates.

Exit code 0 only if every assert passes.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
GRAFANA = "http://localhost:3300"
PROXY = "http://localhost:19200"
CAPTURE = HERE / ".state" / "captures" / "capture.jsonl"
SEED = HERE / "seed"

FROM_MS = 1797768000000  # 2026-12-20T12:00:00.000Z
TO_MS = 1797768179999    # 2026-12-20T12:02:59.999Z
INDEX = "raw-sort-ties"
FLOW = "raw-data-sort-ties"

# The corpus is inserted at_start (doc 0) .. at_end (doc 7) in one shard:
#   ts 1797768000000: at-start (doc 0)
#   ts 1797768060000: tie-first (doc 1), tie-second (doc 3), tie-third (doc 5)
#   ts 1797768090000: unique-mid (doc 2)
#   ts 1797768120000: pair-alpha (doc 4), pair-beta (doc 6)
#   ts 1797768179999: at-end (doc 7)
# OpenSearch sorts by @timestamp in the requested direction and breaks equal
# timestamps by the requested `_doc` direction (both entries match in Grafana's
# Raw Data request).
EXPECTED = {
    "desc": {
        "ids": [
            "at-end",
            "pair-beta",
            "pair-alpha",
            "unique-mid",
            "tie-third",
            "tie-second",
            "tie-first",
            "at-start",
        ],
        "sorts": [
            [1797768179999, 7],
            [1797768120000, 6],
            [1797768120000, 4],
            [1797768090000, 2],
            [1797768060000, 5],
            [1797768060000, 3],
            [1797768060000, 1],
            [1797768000000, 0],
        ],
    },
    "asc": {
        "ids": [
            "at-start",
            "tie-first",
            "tie-second",
            "tie-third",
            "unique-mid",
            "pair-alpha",
            "pair-beta",
            "at-end",
        ],
        "sorts": [
            [1797768000000, 0],
            [1797768060000, 1],
            [1797768060000, 3],
            [1797768060000, 5],
            [1797768090000, 2],
            [1797768120000, 4],
            [1797768120000, 6],
            [1797768179999, 7],
        ],
    },
}

ORDERS = [
    ("raw-sort-ties-target.json", "desc"),
    ("raw-sort-ties-asc-target.json", "asc"),
]


def rfc3339_ms(ms: int) -> str:
    seconds, millis = divmod(ms, 1000)
    stamp = datetime.fromtimestamp(seconds, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S"
    )
    return f"{stamp}.{millis:03d}Z"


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


def assert_frames(result: dict, order: str) -> None:
    fs = frames(result)
    assert len(fs) == 1, len(fs)
    fields = frame_fields(fs[0])
    expected = EXPECTED[order]
    assert fields["_id"] == expected["ids"], (order, fields["_id"])
    assert fields["@timestamp"] == [
        row[0] for row in expected["sorts"]
    ], (order, fields["@timestamp"])
    print(
        f"   raw-data-sort-ties {order}: hits "
        + ", ".join(expected["ids"])
        + " OK"
    )


def expected_sort_body(order: str) -> dict:
    return {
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
                    {"query_string": {"analyze_wildcard": True, "query": "*"}},
                ]
            }
        },
        "size": 500,
        "sort": [
            {"@timestamp": {"order": order, "unmapped_type": "boolean"}},
            {"_doc": {"order": order}},
        ],
    }


def expected_header() -> dict:
    return {
        "ignore_unavailable": True,
        "index": INDEX,
        "search_type": "query_then_fetch",
    }


def assert_response_body(body: dict, order: str, source: str) -> None:
    responses = body["responses"]
    assert len(responses) == 1, responses
    item = responses[0]
    assert item["status"] == 200, (source, order, item.get("status"))
    assert item["_shards"] == {
        "total": 1,
        "successful": 1,
        "skipped": 0,
        "failed": 0,
    }, (source, order, item["_shards"])
    assert item["timed_out"] is False, (source, order, item["timed_out"])
    hits = item["hits"]
    assert hits["total"] == {"value": 8, "relation": "eq"}, (
        source,
        order,
        hits["total"],
    )
    assert hits["max_score"] is None, (source, order, hits["max_score"])
    expected = EXPECTED[order]
    got_ids = [h["_id"] for h in hits["hits"]]
    got_sorts = [h["sort"] for h in hits["hits"]]
    assert got_ids == expected["ids"], (source, order, "hit ids", got_ids)
    assert got_sorts == expected["sorts"], (source, order, "sort", got_sorts)
    for hit, hit_id, sort in zip(hits["hits"], expected["ids"], expected["sorts"]):
        assert hit["_index"] == INDEX, (source, order, hit["_index"])
        assert hit["_score"] is None, (source, order, hit["_score"])
        assert hit["_source"]["id"] == hit_id, (source, order, hit["_source"])
        assert hit["_source"]["@timestamp"] == sort[0], (
            source,
            order,
            hit["_source"],
        )
        assert hit["fields"] == {
            "@timestamp": [rfc3339_ms(sort[0])]
        }, (source, order, hit["fields"])


def assert_capture_order(entry: dict, order: str) -> None:
    assert entry["method"] == "POST" and entry["path"] == "/_msearch", (
        order,
        entry["method"],
        entry["path"],
    )
    assert entry["query"] == {"max_concurrent_shard_requests": ["5"]}, (
        order,
        entry["query"],
    )
    assert entry["request_headers"].get("content-type") == "application/x-ndjson", (
        order,
        entry["request_headers"],
    )
    assert entry["request_headers"].get("user-agent") == "Grafana", (
        order,
        entry["request_headers"],
    )
    lines = [
        line for line in entry["request_body"]["text"].splitlines() if line
    ]
    assert len(lines) == 2, f"expected one NDJSON pair, got {len(lines)} lines"
    header, body = (json.loads(line) for line in lines)
    assert header == expected_header(), (order, header)
    assert body == expected_sort_body(order), (order, body)
    assert entry["response_status"] == 200, (order, entry["response_status"])
    response = json.loads(entry["response_body"]["text"])
    assert_response_body(response, order, "capture")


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
            rest = lines[found + 1 :]
            stop = next((i for i, r in enumerate(rest) if "marker" in r), len(rest))
            entries = rest[:stop]
            if entries:
                return entries
        if time.time() >= deadline:
            raise AssertionError(f"no proxy capture recorded for flow {label}")
        time.sleep(0.1)


def assert_capture() -> None:
    entries = flow_entries(FLOW)
    assert len(entries) == 2, [
        (e["method"], e["path"]) for e in entries
    ]
    for entry, (_, order) in zip(entries, ORDERS):
        assert_capture_order(entry, order)
    for order in ("desc", "asc"):
        print(
            f"   captured: Raw Data {order} @timestamp + _doc {order}; "
            "sort arrays "
            + " ".join(
                f"{hit_id}={sort}"
                for hit_id, sort in zip(
                    EXPECTED[order]["ids"], EXPECTED[order]["sorts"]
                )
            )
        )
    print("   ties: desc tie-third(5), tie-second(3), tie-first(1); "
          "asc tie-first(1), tie-second(3), tie-third(5)")


def verify_fixture(path: Path) -> None:
    fixture = json.loads(path.read_text())
    assert fixture.get("label") == FLOW, fixture.get("label")
    assert isinstance(fixture.get("source"), str) and fixture["source"], (
        fixture.get("source")
    )
    exchanges = fixture.get("exchanges")
    assert isinstance(exchanges, list) and len(exchanges) == 2, len(exchanges)
    for exchange, (_, order) in zip(exchanges, ORDERS):
        request = exchange["request"]
        assert request["method"] == "POST", (order, request["method"])
        assert request["path"] == "/_msearch", (order, request["path"])
        assert request["query"] == {"max_concurrent_shard_requests": ["5"]}, (
            order,
            request["query"],
        )
        assert request["headers"].get("content-type") == "application/x-ndjson", (
            order,
            request["headers"],
        )
        ndjson = request["body"]["ndjson"]
        assert len(ndjson) == 2, (order, ndjson)
        assert ndjson[0] == expected_header(), (order, ndjson[0])
        assert ndjson[1] == expected_sort_body(order), (order, ndjson[1])
        response = exchange["response"]
        assert response["status"] == 200, (order, response["status"])
        assert response["content_type"] == "application/json; charset=UTF-8", (
            order,
            response["content_type"],
        )
        assert_response_body(response["body"], order, "fixture")
    print(f"   fixture verified: {path} (2 exchanges, desc then asc)")
    for order in ("desc", "asc"):
        print(f"   {order} ids: {', '.join(EXPECTED[order]['ids'])}")
        print(f"   {order} sort: {EXPECTED[order]['sorts']}")


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[1] == "--verify-fixture":
        verify_fixture(Path(argv[2]))
        return 0
    if len(argv) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    mark(FLOW)
    for target_file, order in ORDERS:
        result = ds_query(target_file)
        assert_frames(result, order)
    assert_capture()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv))
    except AssertionError as exc:
        print(f"ASSERT FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
    except urllib.error.HTTPError as exc:
        print(
            f"HTTP {exc.code}: {exc.read().decode()[:1000]}", file=sys.stderr
        )
        sys.exit(1)
