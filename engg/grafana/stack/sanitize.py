#!/usr/bin/env python3
"""Turn a raw capture log from capture_proxy.py into per-flow fixture files.

Usage:
    python3 engg/grafana/stack/sanitize.py <capture.jsonl> [--out DIR]
    python3 engg/grafana/stack/sanitize.py --selftest

Stdlib only (Python 3.11+). The input file is only read, never modified.
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import subprocess
import sys
import tempfile

DROP_HEADERS = {"host", "connection", "content-length"}


class BodyValidationError(Exception):
    """A capture body that cannot be turned into a truthful fixture."""


def filter_headers(headers) -> dict:
    """Keep headers a Spock plugin would care about, dropping hop-by-hop noise."""
    if headers is None:
        return {}
    if not isinstance(headers, dict):
        raise BodyValidationError("request_headers is not an object")
    out = {}
    for name, value in headers.items():
        lowered = name.lower() if isinstance(name, str) else name
        if lowered in DROP_HEADERS:
            continue
        if lowered == "accept-encoding" and value == "identity":
            continue
        if lowered in ("x-grafana-id", "x-forwarded-for"):
            # Per-session JWT or Docker network gateway address; presence is
            # part of the contract, value is environment churn.
            out[name] = "<redacted>"
            continue
        out[name] = value
    return out


def normalize_took(obj):
    """Set every integer-valued ``took`` key in a parsed response body to 0."""
    if isinstance(obj, dict):
        out = {}
        for key, value in obj.items():
            if key == "took" and isinstance(value, int) and not isinstance(value, bool):
                out[key] = 0
            else:
                out[key] = normalize_took(value)
        return out
    if isinstance(obj, list):
        return [normalize_took(value) for value in obj]
    return obj


def normalize_cluster_info(body):
    """Pin node name and cluster UUID in the top-level cluster-info response.

    Scoped narrowly to a parsed body that has a top-level ``version`` object,
    so document and cat-indices ``name`` fields stay untouched.
    """
    if isinstance(body, dict) and isinstance(body.get("version"), dict):
        if "name" in body:
            body["name"] = "<node>"
        if "cluster_uuid" in body:
            body["cluster_uuid"] = "<uuid>"
    return body


def parse_body_text(text: str):
    """Represent a decoded text body losslessly.

    A single JSON document becomes the parsed value; NDJSON becomes
    {"ndjson": [...]}; anything else stays as the raw string. An NDJSON body
    that fails line-by-line parsing falls back to the raw string as well.
    """
    if text == "":
        return None

    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    lines = text.splitlines()
    if len(lines) >= 2:
        values = []
        valid = True
        for line in lines:
            if line.strip() == "":
                valid = False
                break
            try:
                values.append(json.loads(line))
            except json.JSONDecodeError:
                valid = False
                break
        if valid:
            return {"ndjson": values}

    return text


def encode_body(entry, kind: str):
    """Convert one proxy body record into its fixture representation."""
    if entry is None:
        return None
    if not isinstance(entry, dict):
        raise BodyValidationError(f"{kind} body is not an encoded object")
    if entry.get("truncated") is True:
        raise BodyValidationError(f"truncated {kind} body")

    if "b64" in entry:
        value = entry["b64"]
        if not isinstance(value, str):
            raise BodyValidationError(f"{kind} body b64 is not a string")
        return {"b64": value}

    text = entry.get("text", "")
    if text is None:
        text = ""
    if not isinstance(text, str):
        raise BodyValidationError(f"{kind} body text is not a string")
    return parse_body_text(text)


def build_exchange(rec: dict, flow_label: str, line_no: int, warnings: list) -> dict:
    request_body = encode_body(rec.get("request_body"), "request")
    response_body = normalize_cluster_info(
        normalize_took(encode_body(rec.get("response_body"), "response"))
    )

    query = rec.get("query")
    if query is None:
        query = {}

    request = {
        "method": rec.get("method"),
        "path": rec.get("path"),
        "query": query,
        "headers": filter_headers(rec.get("request_headers")),
        "body": request_body,
    }
    response = {
        "status": rec.get("response_status"),
        "content_type": rec.get("response_content_type"),
        "body": response_body,
    }
    if "upstream_error" in rec:
        response["upstream_error"] = rec["upstream_error"]
        warnings.append(
            f"warning: flow '{flow_label}' line {line_no}: "
            f"upstream_error recorded: {rec['upstream_error']}"
        )

    return {
        "request": request,
        "response": response,
    }


def process_capture(capture_path: str):
    """Parse a raw capture log into fixture dictionaries plus warnings/errors."""
    with open(capture_path, "r", encoding="utf-8") as f:
        lines = f.readlines()

    flows = []
    current = {"label": "prelude", "start_line": 1, "entries": []}
    flows.append(current)
    errors = []
    warnings = []

    for line_no, raw_line in enumerate(lines, 1):
        try:
            rec = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            errors.append(
                f"error: flow '{current['label']}' line {line_no}: "
                f"invalid JSON: {exc.msg}"
            )
            continue

        if not isinstance(rec, dict):
            errors.append(
                f"error: flow '{current['label']}' line {line_no}: "
                "record is not a JSON object"
            )
            continue

        if "marker" in rec:
            label = rec["marker"]
            if not isinstance(label, str) or label == "":
                errors.append(
                    f"error: flow '{current['label']}' line {line_no}: "
                    "marker label is not a non-empty string"
                )
                continue
            current = {"label": label, "start_line": line_no, "entries": []}
            flows.append(current)
            continue

        current["entries"].append((line_no, rec))

    fixtures = []
    for flow in flows:
        if not flow["entries"]:
            continue
        exchanges = []
        for line_no, rec in flow["entries"]:
            try:
                exchanges.append(build_exchange(rec, flow["label"], line_no, warnings))
            except BodyValidationError as exc:
                errors.append(
                    f"error: flow '{flow['label']}' line {line_no}: {exc}"
                )
        end_line = flow["entries"][-1][0]
        fixture = {
            "label": flow["label"],
            "source": f"{capture_path}: lines {flow['start_line']}-{end_line}",
            "exchanges": exchanges,
        }
        fixtures.append((flow["label"], fixture))

    return fixtures, errors, warnings


def sanitize(capture_path: str, out_dir: str, emit: bool = True) -> int:
    """Sanitize one capture log into out_dir; return a process exit code."""
    fixtures, errors, warnings = process_capture(capture_path)

    if emit:
        for warning in warnings:
            print(warning, file=sys.stderr)

    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        if emit:
            print(
                f"sanitize: {len(errors)} validation error(s); no fixtures written",
                file=sys.stderr,
            )
        return 1

    os.makedirs(out_dir, exist_ok=True)
    for label, fixture in fixtures:
        path = os.path.join(out_dir, f"{label}.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write(json.dumps(fixture, indent=2))
            f.write("\n")
        if emit:
            print(f"wrote {path}: {len(fixture['exchanges'])} exchange(s)")
    return 0


def compare_fixtures(produced_dir: str, expected_dir: str) -> list:
    """Compare produced fixtures with expected ones; source is checked for presence only."""
    diffs = []
    if not os.path.isdir(produced_dir):
        return [f"produced fixture directory missing: {produced_dir}"]

    produced_names = sorted(os.listdir(produced_dir))
    expected_names = sorted(os.listdir(expected_dir))
    for name in sorted(set(expected_names) - set(produced_names)):
        diffs.append(f"missing fixture: {name}")
    for name in sorted(set(produced_names) - set(expected_names)):
        diffs.append(f"unexpected fixture: {name}")

    for name in sorted(set(produced_names) & set(expected_names)):
        if not name.endswith(".json"):
            continue
        produced_path = os.path.join(produced_dir, name)
        expected_path = os.path.join(expected_dir, name)

        with open(produced_path, "rb") as f:
            if not f.read().endswith(b"\n"):
                diffs.append(f"{name}: missing trailing newline")

        with open(produced_path, "r", encoding="utf-8") as f:
            produced = json.load(f)
        with open(expected_path, "r", encoding="utf-8") as f:
            expected = json.load(f)

        if "source" not in produced:
            diffs.append(f"{name}: produced fixture missing source field")
            continue
        if "source" not in expected:
            diffs.append(f"{name}: expected fixture missing source field")
            continue
        if not isinstance(produced["source"], str) or not produced["source"]:
            diffs.append(f"{name}: source field is not a non-empty string")
            continue

        produced_norm = dict(produced)
        produced_norm["source"] = "<source>"
        expected_norm = dict(expected)
        expected_norm["source"] = "<source>"
        produced_text = json.dumps(produced_norm, indent=2)
        expected_text = json.dumps(expected_norm, indent=2)
        if produced_text != expected_text:
            diffs.extend(
                line.rstrip("\n")
                for line in difflib.unified_diff(
                    expected_text.splitlines(keepends=True),
                    produced_text.splitlines(keepends=True),
                    fromfile=f"expected/{name}",
                    tofile=f"produced/{name}",
                )
            )

    return diffs


def run_selftest() -> int:
    here = os.path.dirname(os.path.abspath(__file__))
    sample = os.path.join(here, "samples", "capture.sample.jsonl")
    expected_dir = os.path.join(here, "samples", "expected")
    failures = []

    with tempfile.TemporaryDirectory(prefix="spock-sanitize-selftest-") as tmp:
        written_dir = os.path.join(tmp, "fixtures")
        rc = sanitize(sample, written_dir, emit=False)
        if rc != 0:
            failures.append(f"sample sanitization exited {rc}, expected 0")
        else:
            failures.extend(compare_fixtures(written_dir, expected_dir))

        # Prove a truncated body in a sample flow fails loudly with flow label
        # and line number. This scratch input is deliberately not checked in.
        scratch_capture = os.path.join(tmp, "truncated.jsonl")
        scratch_out = os.path.join(tmp, "truncated-out")
        scratch_lines = [
            {"ts": 1.0, "marker": "truncated-flow"},
            {
                "ts": 2.0,
                "method": "GET",
                "path": "/_search",
                "query": {},
                "request_headers": {},
                "request_body": {"truncated": False, "bytes": 0, "text": ""},
                "response_status": 200,
                "response_content_type": "application/json",
                "response_body": {
                    "truncated": True,
                    "bytes": 1024,
                    "text": '{"partial":',
                },
                "duration_ms": 1.0,
            },
        ]
        with open(scratch_capture, "w", encoding="utf-8") as f:
            for rec in scratch_lines:
                f.write(json.dumps(rec) + "\n")

        proc = subprocess.run(
            [
                sys.executable,
                os.path.abspath(__file__),
                scratch_capture,
                "--out",
                scratch_out,
            ],
            capture_output=True,
            text=True,
        )
        combined = proc.stdout + proc.stderr
        if proc.returncode == 0:
            failures.append("truncated-body capture exited 0, expected nonzero")
        if "truncated-flow" not in combined:
            failures.append("truncated-body error did not name flow 'truncated-flow'")
        if "line 2" not in combined:
            failures.append("truncated-body error did not name line 2")
        if os.path.isdir(scratch_out) and os.listdir(scratch_out):
            failures.append("fixtures were written despite a truncated body")

        bad_json_capture = os.path.join(tmp, "badjson.jsonl")
        bad_json_out = os.path.join(tmp, "badjson-out")
        with open(bad_json_capture, "w", encoding="utf-8") as f:
            f.write(json.dumps({"ts": 1.0, "marker": "json-check"}) + "\n")
            f.write("{not valid json\n")

        proc_j = subprocess.run(
            [
                sys.executable,
                os.path.abspath(__file__),
                bad_json_capture,
                "--out",
                bad_json_out,
            ],
            capture_output=True,
            text=True,
        )
        combined_j = proc_j.stdout + proc_j.stderr
        if proc_j.returncode == 0:
            failures.append("invalid-JSON capture exited 0, expected nonzero")
        if "json-check" not in combined_j:
            failures.append("invalid-JSON error did not name flow 'json-check'")
        if "line 2" not in combined_j:
            failures.append("invalid-JSON error did not name line 2")

    if failures:
        for failure in failures:
            print(failure, file=sys.stderr)
        print("selftest: FAILED", file=sys.stderr)
        return 1
    print("selftest: ok")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Turn a Spock Grafana capture log into per-flow fixtures."
    )
    parser.add_argument("capture", nargs="?", help="path to capture.jsonl")
    parser.add_argument(
        "--out",
        default=os.path.join("fixtures", "grafana"),
        help="fixture output directory (default: fixtures/grafana)",
    )
    parser.add_argument(
        "--selftest",
        action="store_true",
        help="check the bundled sample against the bundled expected fixtures",
    )
    args = parser.parse_args(argv)

    if args.selftest:
        if args.capture is not None:
            parser.error("--selftest takes no capture path")
        return run_selftest()

    if args.capture is None:
        parser.error("a capture.jsonl path is required (or use --selftest)")

    try:
        return sanitize(args.capture, args.out, emit=True)
    except OSError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
