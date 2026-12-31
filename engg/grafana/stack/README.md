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
then `./drive_attributes.sh` and sanitize again, then `./drive_terms.sh` and
sanitize again; rerunning `./drive.sh` after `drive_attributes.sh` or
`drive_terms.sh` needs `attribute-logs` deleted first (or a fresh stack),
because the checkout `_cat/indices` capture lists every index in the cluster.

### Terms-by-attribute panel and Raw Data capture (#31 item 3 / #37)

    ./run.sh
    ./drive_terms.sh
    python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana

`drive_terms.sh` seeds its own `attribute-logs` index from the same
`seed/attribute-mapping.json` and `seed/attribute-seed.ndjson` corpus (seven
events; five in the fixed 2026-12-20T12:00:00.000Z–12:02:59.999Z range), then
restarts Grafana and resets the capture log. The restart and fixed flow order
are load-bearing for deterministic fixtures: in these captures stock Grafana
issues `GET /attribute-logs/_settings/index.number_of_shards?flat_settings=true`
for the first (terms + date-histogram) query and does not repeat it for the
later terms-only query in the same process, so the plugin backend appears to
cache the shard count per Grafana process. The capture cannot distinguish
whether any terms group-by or only a terms + date-histogram query triggers the
lookup. `drive_terms.sh` therefore restarts Grafana and runs
`terms-service-breakdown` before `terms-only` so the lookup is always captured
before the service-breakdown `_msearch` (and the reset keeps restart and seam
traffic out of the fixtures). `drive_terms.py` then drives stock Grafana's
own `POST /api/ds/query` with three panel target models from `seed/` and
asserts the exact captured OpenSearch exchanges:

1. `terms-service-breakdown` (`seed/terms-service-breakdown-target.json`) is
   the stock Explore Metric query model for a Count (`id: 1`) grouped by the
   `container` attribute with both bucket aggregations: Terms (`id: 3`,
   field `container`, default settings `min_doc_count: 1`, `size: 10`,
   `order: desc`, `orderBy: _term`) first and Date Histogram (`id: 2`,
   field `@timestamp`, default settings `interval: auto`,
   `min_doc_count: 0`, `trimEdges: 0`) second. With the fixed `intervalMs:
   60000` / `maxDataPoints: 1000` panel request parameters, the stock backend
   resolves `auto` to `1m`. It emits
   `GET /attribute-logs/_settings/index.number_of_shards?flat_settings=true`
   first, then `POST /_msearch?max_concurrent_shard_requests=5` with terms
   `3` as the outer aggregation and date histogram `2` nested inside it (the
   "terms over date_histogram" shape the service-breakdown panel needs).
   Terms order is `{"_key": "desc"}` (term value descending, the stock UI
   default), so outer buckets come back `worker, db, api`, not count order;
   the field emitted is `container` (not `attrs.container`).
2. `terms-only` (`seed/terms-only-target.json`) is the same panel with the
   Date Histogram removed: only the Terms bucket aggregation (`id: 3`) remains.
   In this fixed flow order (after the service-breakdown query in the same
   Grafana process), stock Grafana emits one `POST /_msearch` and does not
   repeat the `_settings` request; buckets are `worker` 3, `db` 1, `api` 1.
3. `raw-data-sort` (`seed/raw-data-target.json`) is the stock panel/Explore
   query type `Raw Data` (`luceneQueryType: RawData`, metric `raw_data` with
   defaults `size: 500`, `order: desc`, `useTimeRange: true`; the hidden Date
   Histogram retained in the target model is ignored by the backend). It emits
   one `POST /_msearch` with `fields: [{"field": "@timestamp", "format":
   "strict_date_optional_time_nanos"}]`, `size: 500`, and a two-entry
   `sort`: `[{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
   {"_doc": {"order": "desc"}}]`. That second `_doc` sort entry is the exact
   request behind GitHub #2 item 5's `[sort] supports a single field` report.
   The stock OpenSearch response returns the five in-range hits newest first
   (`at-end, success, other-service, retry, at-start`) with `sort` values
   `[timestamp_ms, _doc]`.

`drive_terms.py` asserts the complete request bodies, `_settings` ordering,
aggregation JSON and response buckets/hits before the capture is sanitized.
Regenerating writes only the three new fixtures (`terms-service-breakdown`,
`terms-only`, `raw-data-sort`); every existing fixture file remains
byte-unchanged.

### Raw Data equal-timestamp tie capture (#42)

    ./run.sh && ./drive_raw_sort.sh

`drive_raw_sort.sh` seeds the separate `raw-sort-ties` index from
`seed/raw-sort-ties-mapping.json` and `seed/raw-sort-ties-seed.ndjson`
(eight docs in one shard/segment: a three-document tie at `1797768060000`
and a two-document tie at `1797768120000`), registers the additive
`spock-raw-sort` data source through Grafana's API before resetting the
capture log, and drives stock Grafana's `POST /api/ds/query` twice with
`seed/raw-sort-ties-target.json` (`order: desc`) and
`seed/raw-sort-ties-asc-target.json` (`order: asc`). `drive_raw_sort.py`
asserts the exact two-entry `@timestamp` + `_doc` requests, hit ids,
`_source`, `fields`, and `[timestamp_ms, _doc]` sort arrays before the
sanitized exchange is installed as `fixtures/grafana/raw-data-sort-ties.json`;
existing fixtures are untouched. Both flows are recorded under the single
marker `raw-data-sort-ties`.

### Wildcard/regex capture (#31 item / #43)

    flock /tmp/spock-grafana-stack.lock bash -lc './run.sh && ./drive_wildcard.sh'
    python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana

`drive_wildcard.sh` seeds the separate `wildcard-logs` index from
`seed/wildcard-mapping.json` and `seed/wildcard-seed.ndjson` (twelve events
with mixed-case, camelCase and lowercase `Http` tokens), registers the
transient API data source `spock-wildcard` (file-provisioned data sources are
read-only), resets the capture log, and drives stock Grafana's
`POST /api/ds/query` with the Lucene logs target models
`seed/wildcard-http-star-target.json` (`Http*`) and
`seed/wildcard-regex-http-dot-star-target.json` (`/Http.*/`).
`drive_wildcard.py` asserts the stock Grafana logs frames, the exact captured
requests and the stock OpenSearch responses before sanitizing them into
`fixtures/grafana/wildcard-http-star.json` and
`fixtures/grafana/wildcard-regex-http-dot-star.json`. Both fixtures are
additive and existing fixtures are untouched. They pin stock OpenSearch's
case-sensitive keyword `title` behavior (eight hits for both forms); Spock's
analyzed `title`/`body` fields answer the wildcard with different expected
hit sets and reject the regex in the #43 first slice, as recorded in
`fixtures/grafana/README.md` and `engg/grafana/wildcard-regex.md`. The stack
is shared across capture work, so serialize stack commands under the shared
flock.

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
    drive_terms.sh, drive_terms.py  terms-by-attribute panel + Raw Data capture
    drive_raw_sort.sh, drive_raw_sort.py  Raw Data equal-timestamp tie capture (#42)
    drive_wildcard.sh, drive_wildcard.py  wildcard/regex logs capture (#43)
    seed/terms-*-target.json, seed/raw-data-target.json  panel target models
    seed/raw-sort-ties-mapping.json, seed/raw-sort-ties-seed.ndjson  tie corpus (#42)
    seed/raw-sort-ties-target.json, seed/raw-sort-ties-asc-target.json  tie targets (#42)
    seed/wildcard-mapping.json, seed/wildcard-seed.ndjson  wildcard corpus (#43)
    seed/wildcard-*-target.json  wildcard/regex targets (#43)
    sanitize.py, samples/           capture → fixtures, with a selftest
    .state/                          scratch (git-ignored): plugins, captures
