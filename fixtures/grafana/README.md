# Grafana traffic fixtures

Sanitized HTTP exchanges between stock Grafana and stock OpenSearch, captured
through the recording rig in [engg/grafana/stack](../../engg/grafana/stack).
Stock OpenSearch 3.10.1 is the compatibility reference: the deployed
integration is Grafana's stock OpenSearch data source connecting directly to
`spock serve`, with no plugin and no path prefix. These captures pin the exact
request bytes `spock serve` (#23) and the Spock query surface (#24, #25) must
accept and answer, and the response shapes stock Grafana's parser consumes.

## Pinned capture (compatibility reference)

| Component | Version |
|---|---|
| Grafana (OSS) | 13.4.1 |
| Grafana OpenSearch data source | 2.34.9 |
| OpenSearch | 3.10.1 |

Index `checkout-logs` holds the seven-event checkout corpus from #26
(`@timestamp` date, `id`/`title` keyword, `body` text; message field `body`).
The absolute range 2026-12-20T12:00:00.000Z–12:02:59.999Z is epoch
1797768000000–1797768179999.

Regenerate (needs Docker; `.state/` scratch is git-ignored):

```sh
cd engg/grafana/stack
./run.sh && ./drive.sh
python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
```

`run.sh` first (its readiness probes pass through the recording proxy), then
`drive.sh`, which resets the capture log at its start — so startup traffic
never reaches the fixtures and the order cannot be gotten wrong. The
documented sequence was verified on a from-scratch project (wiped `.state`,
fresh containers, fresh plugin download): it reproduces the checked-in
fixtures byte-identically. Two rig deviations keep that true: `run.sh`
disables OpenSearch's query-insights recorders (the date-named telemetry
index would otherwise drift through `_cat/indices`), and the idempotent
seed `DELETE` happens before the capture reset (its 404-on-fresh vs
200-on-warmed response is state-dependent).

`drive.sh` asserts the #26 acceptance numbers as it goes (log order
`at-end, retry, at-start`; counts `2, 0, 1` then `2, 1, 1`), so a regeneration
that does not match these fixtures fails before writing them; with the three
normalized fields above, a passing regeneration is byte-identical to what is
checked in.

The attribute-filter fixtures (`filter-for-value`, `filter-for-value-title`)
are captured separately with the same stack and a headless browser:

```sh
cd engg/grafana/stack
./run.sh
TMPDIR=/roomy/scratch NODE_PATH=/path/to/node_modules ./drive_attributes.sh
python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
```

`drive_attributes.sh` seeds its own index `attribute-logs` (the seven-event
attribute corpus in `seed/attribute-mapping.json` and
`seed/attribute-seed.ndjson`) and adds the data source `spock-attributes`.
Node must resolve `playwright` and have Chromium installed; set `TMPDIR` if
`/tmp` is too small for the browser profile. Both flows assert the exact
`query_string` clause and response hit ids, and each flow's capture segment
starts at its marker so page-load traffic never reaches a fixture. Regenerate
the checkout fixtures with `./drive.sh` (and sanitize) on a fresh stack or
after deleting `attribute-logs`, because the `_cat/indices` capture lists
every index in the cluster.

## The flows

Each file is one labeled flow: a request exactly as sent (method, path, query
parameters, headers, body) and the response OpenSearch actually returned.
Bodies are lossless: parsed JSON, NDJSON as `{"ndjson": [...]}`, base64 for
binary. `Accept-Encoding` was forced to `identity` upstream so response bodies
are readable; the client's original header is recorded. Auth headers appear
as `<redacted>` (none in this capture: security was disabled).

Five run-varying fields are normalized so the fixtures regenerate
byte-identically from any passing run: `duration_ms` (rig telemetry) is
dropped; the `x-grafana-id` request header (Grafana's per-session identity
JWT on resource calls) and the `x-forwarded-for` request header (the rig's
network gateway address) are kept as keys with their values `<redacted>`;
every `took` integer in response bodies is written as `0`; and the
cluster-info response's node `name` and `cluster_uuid` (container ID and
bootstrap-minted UUID — `cluster_name: docker-cluster` is image-fixed and
kept verbatim) become `<node>` and `<uuid>`. Everything else is verbatim.

| Fixture | What it pins |
|---|---|
| `save-test` | Save & test: `GET /{index}/_field_caps?fields=*`, the time field must report type `date` |
| `save-test-bad-index` | Save & test against an unknown index: the 404 body Grafana surfaces as the health error |
| `version-detect` | "Get Version": `GET /` — the root cluster-info with `version.distribution: opensearch` |
| `field-discovery` | The query editor's field list: index-scoped `_field_caps` |
| `mapping` | `_mapping`, kept by the server for older frontends |
| `cat-indices` | The index picker: `GET /_cat/indices?format=json&h=index,status,health,docs.count` |
| `explore-logs` | Explore Lucene logs: `_msearch` NDJSON — `query_string` (`analyze_wildcard: true`), epoch-millisecond `range` on `@timestamp`, `sort` desc with `unmapped_type`, `docvalue_fields`/`fields` echo, a log-volume `date_histogram` (interval auto), `size: 500` |
| `filter-for-value` | Explore log row "Filter for value" on the `container` attribute: one `_msearch` pair with `query_string.query: container:"api"`, the same range/sort/`docvalue_fields`/`fields` and date-histogram envelope (`size: 500`, `interval: 500ms`); response hit `at-end` with flattened `_source` carrying top-level `container: api` |
| `filter-for-value-title` | Collision reference: the same click on built-in field `title` emits `query_string.query: title:"checkout"`; response hits `at-end, success, retry, at-start` |
| `count-panel` | Count metric, one-minute `date_histogram`: same filter, `size: 0`, buckets `2, 0, 1` including the empty minute |
| `count-panel-body-timeout` | Same with query `body:timeout`: buckets `2, 1, 1` |
| `msearch-item-error` | Two `_msearch` items: a success beside a 404 `index_not_found_exception` item — the per-item error shape the server reproduces |
| `prefix-*` | Historical capture evidence from the wave-0 prefix probe: the prefixed twins of every flow above, with the data source base URL `http://…/spock`; six distinct paths, all with the prefix intact (`GET /spock/`, `/spock/_cat/indices`, `/spock/checkout-logs/_field_caps`, `/spock/checkout-logs/_mapping`, `/spock/checkout-missing/_field_caps`, `POST /spock/_msearch`). This is evidence about the API paths, not a deployed route: the deployed data source URL is `http://<spock-host>:<port>` with no prefix |
| `prelude` | The rig's own seeding (mapping, bulk, refresh) — not Grafana traffic, included for reproduction |

## Filter for value (#31, #34)

In stock Grafana 13.4.1 Explore logs, clicking a field row's stock
`aria-label="Filter for value in query A"` button writes a bare field-scoped
quoted literal into the pane's Lucene query:

- `container` = `api` -> `container:"api"` (`filter-for-value`);
- built-in `title` = `checkout` -> `title:"checkout"` (`filter-for-value-title`).

The captured request is otherwise the same log query shape as `explore-logs`:
`POST /_msearch?max_concurrent_shard_requests=5`, one NDJSON pair for index
`attribute-logs`, `bool.filter` with the epoch-millisecond `@timestamp` range
plus `query_string { analyze_wildcard: true, query }`, `size: 500`, descending
sort with `unmapped_type`, `docvalue_fields`/`fields` echo, and a
`date_histogram` aggregation. The 500ms interval comes from the pinned
640x1200 Explore viewport; the rig collapses the Logs volume panel before
clicking so the click emits one deterministic logs request instead of a
concurrent logs-volume request. `_source` stays flattened: the `container`
attribute is a top-level key beside `title`, `body`, `id` and `@timestamp`.

### Built-in collision contract

Stock OpenSearch's flat mapping cannot represent an attribute whose name
collides with a built-in Spock field (`title`, `body`, `_id`, `attrs`, or the
configured timestamp), so the rig captures the built-in `title` click and the
collision requirement is recorded here for the implementation tests:

- Bare field queries resolve to the built-in field first: `title:"..."`,
  `body:"..."`, `_id:"..."`, `attrs:"..."`, and the configured timestamp field
  must never fall through to an attribute with the same name.
- Attributes are addressed explicitly with `attrs.<key>`:
  `attrs.title:"..."` must query the attribute even when the field name
  collides.
- Implementation test fixture: a Spock document with top-level
  `"title": "builtin-title"` and nested `"fields": {"title": "attr-title"}`
  (plus the configured timestamp). Expected results:
  - `title:"builtin-title"` matches the document (built-in wins);
  - `title:"attr-title"` matches nothing (no fallback to the attribute);
  - `attrs.title:"attr-title"` matches the document;
  - `attrs.title:"builtin-title"` matches nothing.
- Flattened `_source` stays unchanged; the captured `filter-for-value`
  response pins the top-level attribute shape.

## What the capture proves

Stock Grafana 13.4.1 with data source 2.34.9 pointed directly at a server
(base URL without a path prefix) sends the unprefixed requests recorded in
the unprefixed fixtures; that is the deployed integration, with `spock serve`
as the server and stock OpenSearch 3.10.1 as the compatibility reference for
the response shapes.

The historical prefix probe pointed the same data source at
`http://…/spock` and showed that every path arrived with the prefix intact —
six distinct paths across the prefixed twins of every flow, including the two
error flows: `GET /spock/`, `GET /spock/_cat/indices`,
`GET /spock/checkout-logs/_field_caps`, `GET /spock/checkout-logs/_mapping`,
`GET /spock/checkout-missing/_field_caps`, `POST /spock/_msearch` — with the
flows passing end-to-end through a prefix-aware proxy. That was recorded as
historical capture evidence for the API paths (the source-level reason is
`path.Join` on every URL the data source builds,
[opensearch.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/opensearch.go)),
not as a deployed route: #22 comment 777 chose the direct-server integration
with no OpenSearch plugin and no path prefix.

`_settings` shard-count lookups (only metric queries with a terms group-by
issue them) are covered by server tests
(`tests/grafana.rs::settings_serves_the_shard_count_only_with_flat_settings`)
rather than a capture fixture. PPL, SigV4, and OpenSearch Security-enabled
traffic are not captured here (follow-up scope per the issues).
