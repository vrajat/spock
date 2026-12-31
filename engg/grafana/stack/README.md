# Grafana capture rig

Runs the pinned stack and records every HTTP exchange Grafana's OpenSearch
data source emits, against real OpenSearch. The sanitized captures become
`fixtures/grafana/` in the repository root, which pin the exact bytes
`spock serve` (#23) and the query surface (#24, #25) must answer.

This is the capture rig, not the shipped stack of #26; it differs on purpose:
a recording proxy sits between Grafana and OpenSearch, security is disabled so
captures stay clean, and everything runs from this directory.

## Pinned versions

| Component | Version |
|---|---|
| Grafana (OSS) | 13.4.1 |
| Grafana OpenSearch data source | 2.34.9 |
| OpenSearch | 3.10.1 |

The data source plugin zip is downloaded into `.state/plugins/` (scratch,
git-ignored). If grafana.com is unreachable, any zip of the same version
unpacked as `.state/plugins/grafana-opensearch-datasource/` works.

## Run

    ./run.sh && ./drive.sh

`run.sh` starts the three services:

```
grafana:13.4.1 → capture proxy → opensearch:3.10.1
                   └→ .state/captures/capture.jsonl
```

- Grafana: http://localhost:3300 — anonymous Admin; the data source
  `spock-checkout` is provisioned with index `checkout-logs`, time field
  `@timestamp`, message field `body`, version 3.10.1. The additive data source
  `spock-attributes` (same URL/settings, index `attribute-logs`) serves the
  attribute-filter capture below; the prefixed twin `spock-checkout-prefix`
  serves the URL-prefix probe.
- The data source URL points at the proxy (http://capture:9200 in-network,
  http://localhost:19200 from the host), so nothing bypasses the recording.
- The proxy forces `Accept-Encoding: identity` upstream (the client's original
  header is recorded), caps recorded bodies at 512 KiB, and strips the
  `/spock` prefix before forwarding (recording the path as sent), so the
  prefix probe drives stock Grafana end-to-end while the log keeps what the
  client actually emitted.
- `run.sh` disables OpenSearch 3.10.1's query-insights top-queries recorders
  (`search.insights.top_queries.{cpu,latency,memory}.enabled: false`) and
  drops any `top_queries-*` index an earlier stack made: the telemetry
  index's name embeds the date and its row count grows with query history,
  so it would drift through the `_cat/indices` fixtures on every
  regeneration. A stock cluster you compare against may show that extra
  index.
- Published ports are loopback-only (`127.0.0.1`): the stack runs
  anonymous-admin Grafana and an OpenSearch with security disabled behind
  the proxy.

`drive.sh` seeds the seven-event checkout corpus from #26, then drives each
flow through Grafana's own surfaces — the health endpoint (Save & test), the
backend resource calls (version detect, `_field_caps`, `_mapping`,
`_cat/indices`, a per-item-error `_msearch`), and `POST /api/ds/query` for the
Explore logs and count panels — asserting #26's numbers as it goes:

- logs `title:checkout AND body:timeout` → `at-end`, `retry`, `at-start`
  newest first;
- count per minute → `2, 0, 1` (empty bucket included);
- `body:timeout` → `2, 1, 1`;
- the bad-index data source reports Save & test Error.

Every flow is bracketed by a marker request (`/_spockcapture/mark/<label>`)
the proxy records but never forwards. Finally the script runs the #23
URL-prefix probe against a second, provisioned data source
(`spock-checkout-prefix`) whose base URL carries the `/spock` prefix:
it re-drives every flow and checks the capture log — every request under a
`prefix-*` marker must arrive with the `/spock` prefix intact, or the script
fails with the offending paths. The routing answer this produces is recorded
in `../DESIGN.md`. (A file-provisioned data source is read-only in Grafana,
so the probe gets its own twin instead of an API URL update.)

### Attribute-filter capture (#31/#34)

    ./run.sh
    TMPDIR=/roomy/scratch NODE_PATH=/path/to/node_modules ./drive_attributes.sh
    python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana

`drive_attributes.sh` seeds its own index, `attribute-logs`, from
`seed/attribute-mapping.json` and `seed/attribute-seed.ndjson`: seven events
whose `container` attribute is `api` on one row (id/body `at-end` /
`attribute row written by the api container`) and `worker` or `db` on the
others. It waits for the additive file-provisioned data source
`spock-attributes` (same cluster, index `attribute-logs`, message field
`body`), then drives stock Grafana's Explore UI with a headless Chromium
through Node Playwright (`drive_filter_for_value.js`):

1. Open Explore on `spock-attributes` at the fixed absolute range
   `2026-12-20T12:00:00.000Z`–`12:02:59.999Z` (epoch
   `1797768000000`–`1797768179999`) in a pinned 640x1200 viewport.
2. Collapse the Logs volume panel. With it expanded, each query change sends
   a second `/api/ds/query` (the volume histogram) concurrently with the logs
   query, and the two recording-proxy entries can land in either order; the
   collapsed panel leaves one deterministic logs request per click.
3. Expand the `at-end` log row and click the stock field button
   `aria-label="Filter for value in query A"` whose field row is `container`
   (value `api`; `container:"api"` is the pane query Grafana writes).
4. Repeat in a fresh page for the built-in field `title` (value `checkout`;
   `title:"checkout"`), the collision reference. Stock OpenSearch's flat
   mapping cannot hold an attribute named `title` beside the built-in, so the
   rig captures the built-in click; the Spock collision contract is recorded
   in `fixtures/grafana/README.md`.

Each flow gets a clean capture segment: the script waits for page-load traffic
to settle, then removes the capture log immediately before its marker, so the
recorded exchange is only the click's request, and it asserts the exact
`query_string` clause and response hit ids before continuing. The two segments
are combined into `.state/captures/capture.jsonl`. Seeding traffic happens
before the reset and is never written to a fixture.

Playwright must be resolvable by Node (`NODE_PATH` or a local `node_modules`)
and have Chromium installed (`npx playwright install chromium`). On a machine
with a small `/tmp`, set `TMPDIR` to a larger scratch directory for the
browser profile. The script resets the capture log like `drive.sh`, so run the
checkout flows and attribute flows separately. To regenerate every fixture
byte-identically from one stack, run `./run.sh`, then `./drive.sh`, sanitize,
then `./drive_attributes.sh` and sanitize again; rerunning `./drive.sh` after
`drive_attributes.sh` needs `attribute-logs` deleted first (or a fresh stack),
because the checkout `_cat/indices` capture lists every index in the cluster.

## Sanitizing

    python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana

Turns labeled raw exchanges into fixture files, one per flow label:
pretty-printed request/response pairs with hop-by-off headers dropped and
lossless body encodings (parsed JSON, NDJSON as an item list, `b64` for
binary). Truncated bodies abort with the flow label and line — a fixture must
never show a partial body. `--selftest` runs the bundled sample
(`samples/`) through the code path.

`drive.sh` resets the capture log at its start (run.sh's readiness probes
pass through the proxy and must not reach the fixtures), so the documented
sequence is simply `./run.sh && ./drive.sh` followed by sanitizing.

## Files

    compose.yaml                     the pinned services
    capture/capture_proxy.py         the recording proxy (stdlib Python)
    capture/Dockerfile               its image
    grafana/provisioning/…           the provisioned data source
    seed/mapping.json, seed/seed.ndjson  the seven-event corpus and mapping
    seed/attribute-mapping.json, seed/attribute-seed.ndjson  attribute corpus (#31/#34)
    run.sh, drive.sh, drive_flows.py bring-up, checkout flow driving, assertions
    drive_attributes.sh, drive_filter_for_value.js  attribute click capture (Playwright)
    sanitize.py, samples/           capture → fixtures, with a selftest
    .state/                          scratch (git-ignored): plugins, captures
