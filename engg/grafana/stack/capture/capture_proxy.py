"""Recording reverse proxy in front of OpenSearch for the Grafana capture rig.

Every exchange between Grafana and OpenSearch passes through here and is
appended to /captures/capture.jsonl as one JSON line:

    {ts, method, path, query, marker?, request_headers, request_body,
     response_status, response_content_type, response_body, duration_ms}

Marker requests (/_spockcapture/mark/<label>) are intercepted, recorded as
{"marker": label} and never forwarded, so drive.sh can segment the log into
labeled flows without polluting the upstream with 404s.

Two deliberate deviations from a transparent proxy, both recorded:
- Accept-Encoding is forced to identity upstream, so recorded response bodies
  stay readable; the client's original header is kept in request_headers.
- With STRIP_PREFIX set, requests under the prefix are recorded as sent and
  forwarded with the prefix stripped — this emulates a REST-prefix plugin, so
  stock Grafana can be driven end-to-end through a prefixed base URL while the
  log keeps the paths the client actually emitted.

Two more:
- Response bodies are read fully before forwarding. Grafana's data source sends
  small, bounded requests, so nothing here streams. Requests sent with chunked
  transfer-encoding are not supported (Go's client sends Content-Length for
  byte-buffer bodies); a request without Content-Length is treated as having
  an empty body.

Stdlib only: the point is a proxy whose whole behavior is auditable in one
file, runnable in a plain python image.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

UPSTREAM = os.environ.get("UPSTREAM", "http://opensearch:9200")
CAPTURE_DIR = os.environ.get("CAPTURE_DIR", "/captures")
CAPTURE_FILE = os.path.join(CAPTURE_DIR, "capture.jsonl")
BODY_CAP = int(os.environ.get("BODY_CAP", str(512 * 1024)))
# Emulates a REST-prefix plugin: requests under this prefix are recorded as
# sent (prefixed path) and forwarded with the prefix stripped, so a stock
# upstream can answer them. Empty means no stripping.
STRIP_PREFIX = os.environ.get("STRIP_PREFIX", "")

MARKER_RE = re.compile(r"^/_spockcapture/mark/([A-Za-z0-9_.-]+)$")
# Headers whose values never belong in a checked-in fixture.
REDACT = {"authorization", "cookie", "x-api-key", "proxy-authorization"}

_upstream_host, _upstream_port = urlsplit(UPSTREAM).hostname, urlsplit(UPSTREAM).port or 80
_write_lock = threading.Lock()


def record(entry: dict) -> None:
    line = json.dumps(entry, sort_keys=True)
    with _write_lock:
        with open(CAPTURE_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
            f.flush()


def text_or_b64(body: bytes) -> dict:
    if len(body) > BODY_CAP:
        entry = {"truncated": True, "bytes": len(body)}
        body = body[:BODY_CAP]
    else:
        entry = {"truncated": False, "bytes": len(body)}
    try:
        entry["text"] = body.decode("utf-8")
    except UnicodeDecodeError:
        import base64

        entry["b64"] = base64.b64encode(body).decode("ascii")
    return entry


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # silence per-request stderr noise
        pass

    def _headers(self) -> dict:
        out = {}
        for k, v in self.headers.items():
            k = k.lower()
            out[k] = "<redacted>" if k in REDACT else v
        return out

    def _read_request_body(self):
        length = self.headers.get("Content-Length")
        # A request without Content-Length has an empty body (GET/HEAD).
        # Transfer-encoding chunked is not supported: Go's client sends
        # Content-Length for the byte-buffer bodies Grafana emits.
        if length is None:
            return b""
        return self.rfile.read(int(length))

    def _mark(self, label: str) -> None:
        record({"ts": time.time(), "marker": label})
        body = b'{"ok":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _proxy(self) -> None:
        parts = urlsplit(self.path)
        marker = MARKER_RE.match(parts.path)
        if marker:
            self._mark(marker.group(1))
            return

        body = self._read_request_body()

        headers = self._headers()
        started = time.time()

        # Record the path as the client sent it; forward with the prefix
        # stripped so a stock upstream can answer (STRIP_PREFIX).
        target = self.path
        if STRIP_PREFIX and (parts.path == STRIP_PREFIX or parts.path.startswith(STRIP_PREFIX + "/")):
            stripped = parts.path[len(STRIP_PREFIX):] or "/"
            target = stripped + (f"?{parts.query}" if parts.query else "")

        conn = http.client.HTTPConnection(_upstream_host, _upstream_port, timeout=30)
        fwd = {"Accept-Encoding": "identity", "Content-Length": str(len(body))}
        for k, v in self.headers.items():
            if k.lower() in ("host", "accept-encoding", "connection", "content-length"):
                continue
            fwd[k] = v
        try:
            conn.request(self.command, target, body=body if body else None, headers=fwd)
            resp = conn.getresponse()
            resp_body = resp.read()
        except (OSError, http.client.HTTPException) as exc:
            record({
                "ts": time.time(),
                "method": self.command,
                "path": parts.path,
                "query": parse_qs(parts.query),
                "request_headers": headers,
                "request_body": text_or_b64(body),
                "upstream_error": f"{type(exc).__name__}: {exc}",
                "duration_ms": round((time.time() - started) * 1000, 2),
            })
            payload = json.dumps({"error": "capture proxy could not reach upstream"}).encode()
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        record({
            "ts": time.time(),
            "method": self.command,
            "path": parts.path,
            "query": parse_qs(parts.query),
            "request_headers": headers,
            "request_body": text_or_b64(body),
            "response_status": resp.status,
            "response_content_type": resp.getheader("Content-Type"),
            "response_body": text_or_b64(resp_body),
            "duration_ms": round((time.time() - started) * 1000, 2),
        })
        conn.close()

        self.send_response(resp.status)
        for k, v in resp.getheaders():
            if k.lower() in ("content-length", "connection", "transfer-encoding", "content-encoding"):
                continue
            self.send_header(k, v)
        if self.command == "HEAD":
            # No body on the wire; the upstream's announced length is the truth.
            self.send_header("Content-Length", resp.getheader("Content-Length", "0"))
            self.end_headers()
            return
        # Bodies reach us identity-decoded; re-announce their true length.
        self.send_header("Content-Length", str(len(resp_body)))
        self.end_headers()
        self.wfile.write(resp_body)

    do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = do_OPTIONS = _proxy


def main() -> None:
    os.makedirs(CAPTURE_DIR, exist_ok=True)
    if not _upstream_host:
        sys.exit("UPSTREAM must be an http URL")
    server = ThreadingHTTPServer(("0.0.0.0", 9200), Handler)
    print(f"capture proxy on :9200 -> {UPSTREAM}, log {CAPTURE_FILE}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
