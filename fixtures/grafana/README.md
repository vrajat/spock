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
| `terms-service-breakdown` | The stock service-breakdown panel shape: `GET /attribute-logs/_settings/index.number_of_shards?flat_settings=true` then `_msearch` with Terms `3` over Date Histogram `2`, field `container`, interval `1m`, buckets `worker/db/api` each with inner `worker=[2,1,0]`, `db=[0,1,0]`, `api=[0,0,1]` |
| `terms-only` | The same Count grouped by `container` with only the Terms bucket (`3`): one `_msearch`, no `_settings`; buckets `worker=3, db=1, api=1` |
| `raw-data-sort` | The stock `Raw Data` query type: one `_msearch` with `sort: [@timestamp desc, _doc desc]` (the two-entry sort behind GitHub #2 item 5's `[sort] supports a single field` report), `fields` echo, `size: 500`; hits `at-end, success, other-service, retry, at-start`; the corpus has no equal timestamps |
| `raw-data-sort-ties` | The Raw Data equal-timestamp tie reference (#42): two `_msearch` exchanges, desc then asc, over `raw-sort-ties` (eight docs with a three-doc tie at 1797768060000 and a two-doc tie at 1797768120000); pins `sort: [@timestamp order, _doc order]`, exact hit order and `[timestamp_ms, _doc]` arrays (`[1797768060000, 5/3/1]` desc, `[1797768060000, 1/3/5]` asc) |
| `wildcard-http-star` | Stock Grafana Lucene logs wildcard `Http*` over `wildcard-logs`: one `_msearch` with `query_string {analyze_wildcard: true, query: "Http*"}`, the range/sort/fields envelope and a `1m` `date_histogram`; the stock response is 8 hits and buckets `[3, 2, 3]`. Spock's analyzed fields answer with 10 hits and buckets `[5, 2, 3]` (see [Wildcard/regex](#wildcardregex-43)) |
| `wildcard-regex-http-dot-star` | The same stock Grafana logs request with `query_string.query: "/Http.*/"`; stock answers the same 8 hits as `Http*`. Spock answers the prefix-equivalent regex with its analyzed-field 10 hits and buckets `[5, 2, 3]`, matching `Http*` (see [Wildcard/regex](#wildcardregex-43-47)) |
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

## Terms-by-attribute panel and Raw Data (#31 item 3, #37)

Regenerate with the same stack and the attribute corpus:

```sh
cd engg/grafana/stack
./run.sh
./drive_terms.sh
python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
```

`drive_terms.sh` seeds `attribute-logs` (seven events; five inside the fixed
2026-12-20T12:00:00.000Z–12:02:59.999Z range), restarts Grafana to clear the
data source backend's cached shard count, resets the capture log, and drives
stock Grafana's own `POST /api/ds/query` with the panel target models in
`seed/terms-service-breakdown-target.json`, `seed/terms-only-target.json` and
`seed/raw-data-target.json`. The capture is asserted before sanitizing; the
three files added here are additive and existing fixtures stay byte-identical.
The restart and fixed flow order matter: in these captures stock Grafana
issues `GET /attribute-logs/_settings/index.number_of_shards?flat_settings=true`
for the first (terms + date-histogram) query and does not repeat it for the
later terms-only query in the same process, so the plugin backend appears to
cache the shard count per Grafana process. The capture cannot distinguish
whether any terms group-by or only a terms + date-histogram query triggers
the lookup. `drive_terms.sh` therefore restarts Grafana and drives
`terms-service-breakdown` before `terms-only` so the lookup is always present
before the service-breakdown `_msearch` and the fixtures stay deterministic.
The target models use a Count metric (`id: 1`) grouped by a Terms bucket
aggregation on field `container`, the stock UI's default Terms settings and
`interval: auto` with fixed `intervalMs: 60000` / `maxDataPoints: 1000`,
which the stock backend resolves to `1m`.

The three captured shapes:

- **`terms-service-breakdown` is the service-breakdown panel** (`terms` over
  `date_histogram`): one `GET` followed by one `_msearch`.
  - `GET /attribute-logs/_settings/index.number_of_shards?flat_settings=true`
    is emitted **before** `_msearch`; stock OpenSearch answers 200
    `{"attribute-logs":{"settings":{"index.number_of_shards":"1"}}}`.
  - The `_msearch` header is
    `{"ignore_unavailable":true,"index":"attribute-logs","search_type":"query_then_fetch"}`.
    The body has `size: 0`, the `@timestamp` range filter with
    `format: "epoch_millis"` plus `query_string {analyze_wildcard: true,
    query: "*"}`, and this aggregation JSON:
    ```json
    {"aggs":{"3":{
      "terms":{"field":"container","size":10,"order":{"_key":"desc"},"min_doc_count":1},
      "aggs":{"2":{"date_histogram":{
        "field":"@timestamp","interval":"1m","min_doc_count":0,
        "extended_bounds":{"min":1797768000000,"max":1797768179999},
        "format":"epoch_millis"}}}}}}
    ```
    The attribute field is emitted as `container` (not `attrs.container`);
    terms `3` is outer, date histogram `2` is inner; terms options are
    `size: 10`, `min_doc_count: 1`, `order: {"_key": "desc"}` (the stock UI
    default, term value descending); the date histogram has interval `1m`,
    `min_doc_count: 0`, `extended_bounds` for the fixed range and
    `format: "epoch_millis"`. There is no `sort`, `docvalue_fields` or
    `fields` block on this size-0 metric request.
  - The response has `status: 200`, `hits.total.value: 5` with no hits, and
    outer terms buckets in `_key` order `worker` (`doc_count: 3`), `db` (`1`),
    `api` (`1`). Each outer bucket has no `key_as_string` and carries inner
    key `"2"` buckets for `1797768000000`, `1797768060000`, `1797768120000`
    (keys and `key_as_string` both ascending, three buckets always emitted):
    `worker` has `2, 1, 0`; `db` has `0, 1, 0`; `api` has `0, 0, 1`. Empty
    inner buckets are present because `min_doc_count: 0` and
    `extended_bounds` cover the full fixed range.
- **`terms-only`** is the same Count grouped by `container` without the Date
  Histogram (`seed/terms-only-target.json`). In this fixed flow order (after
  the service-breakdown query in the same Grafana process), stock Grafana
  emits one `POST /_msearch` and no `_settings` request. The body has the same range
  and `query_string` filter, `size: 0`, and
  `{"aggs":{"3":{"terms":{"field":"container","size":10,"order":{"_key":"desc"},"min_doc_count":1}}}}`
  with no nested `aggs`. The response buckets are `worker=3, db=1, api=1`
  (again `_key` descending, no `key_as_string`).
- **`raw-data-sort`** is the stock panel/Explore `Raw Data` query type
  (`seed/raw-data-target.json`: `luceneQueryType: "RawData"`, metric
  `raw_data` with default settings `size: "500"`, `order: "desc"`,
  `useTimeRange: true`; the retained hidden Date Histogram bucket agg in the
  target model is ignored by the backend). It emits one `POST /_msearch` with
  `size: 500`, no `aggs`, `fields: [{"field": "@timestamp", "format":
  "strict_date_optional_time_nanos"}]` (no `docvalue_fields`), the same range
  and `query_string` filter, and a **two-entry sort**:
  ```json
  {"sort":[{"@timestamp":{"order":"desc","unmapped_type":"boolean"}},
           {"_doc":{"order":"desc"}}]}
  ```
  This is the request behind GitHub #2 item 5's `[sort] supports a single
  field`: stock Raw Data appends `_doc` as a second sort key. Stock
  OpenSearch answers 200 with `hits.total.value: 5` and hits ordered
  `at-end, success, other-service, retry, at-start`; each hit has
  `_score: null`, flattened `_source` (e.g. `container: api`), `fields`
  `@timestamp` as `"2026-12-20T12:02:59.999Z"`, and `sort` as
  `[timestamp_ms, _doc]` (`[1797768179999, 5]` down to
  `[1797768000000, 1]`). The attribute corpus has no two documents sharing a
  timestamp, so this fixture pins the two-entry `@timestamp desc, _doc desc`
  request but does not include a same-timestamp tie; tie semantics are pinned
  by `raw-data-sort-ties` below. The Raw Data sort two-entry shape is
  implemented in the server under #42; this fixture remains the compatibility
  reference for the seven-event attribute corpus.

### Raw Data equal-timestamp ties (#42)

`raw-data-sort-ties` uses the separate `raw-sort-ties` index seeded by
`engg/grafana/stack/drive_raw_sort.sh` from
`seed/raw-sort-ties-{mapping.json,seed.ndjson}`: one shard, eight docs in one
segment, with a three-document tie at `1797768060000` (`tie-first` doc 1,
`tie-second` doc 3, `tie-third` doc 5, deliberately non-contiguous) and a
two-document tie at `1797768120000` (`pair-alpha` doc 4, `pair-beta` doc 6).
The same fixture holds two exchanges, desc then asc, with only the requested
`@timestamp` and `_doc` orders changing:

- Desc returns `at-end, pair-beta, pair-alpha, unique-mid, tie-third,
  tie-second, tie-first, at-start` with sort arrays `[1797768179999, 7]`,
  `[1797768120000, 6]`, `[1797768120000, 4]`, ..., `[1797768060000, 5]`,
  `[1797768060000, 3]`, `[1797768060000, 1]`, `[1797768000000, 0]`.
- Asc returns `at-start, tie-first, tie-second, tie-third, unique-mid,
  pair-alpha, pair-beta, at-end` with sort arrays `[1797768000000, 0]`,
  `[1797768060000, 1]`, `[1797768060000, 3]`, `[1797768060000, 5]`, ...,
  `[1797768179999, 7]`.

OpenSearch honors the requested `_doc` direction in both directions. In
Spock `_doc` is a snapshot-local composite ordinal
`sum(max_doc of preceding view-ordered segments) + doc_id`, not a global
document number or stable identity: it can change after refresh, merge, or a
new snapshot. The single-segment `raw-sort-ties` fixture yields the same 0..7
values; multi-segment tests compute expected ordinals from each segment's
`max_doc` rather than hardcoding OpenSearch's numbers. Regenerate with:

```sh
cd engg/grafana/stack
flock /tmp/spock-grafana-stack.lock bash -c './run.sh && ./drive_raw_sort.sh'
```

## Wildcard/regex (#43, #47)

`wildcard-http-star` and `wildcard-regex-http-dot-star` capture stock Grafana
13.4.1's unquoted trailing-star wildcard and slash-delimited regex from the
Lucene logs pane over the twelve-document `wildcard-logs` corpus
(`engg/grafana/stack/seed/wildcard-seed.ndjson`). Both are one
`POST /_msearch?max_concurrent_shard_requests=5` with
`query_string {analyze_wildcard: true, query}` inside the same bool filter,
range, timestamp sort, `fields` echo and `1m` histogram envelope as the other
Explore logs captures. Stock OpenSearch's keyword `title` is case-sensitive
and its `body` standard analyzer lowercases and splits punctuation, so the
stock reference returns the same eight hits for both queries:
`httpclient-lower, http-split, https-lower, http-standalone, http-upper,
http-camel, http-title-only, http-lower`, with buckets `[3, 2, 3]`.

**Spock analyzer caveat:** Spock's built-in `title` and `body` are both
analyzed text fields using the configured analyzer (`SimpleTokenizer` +
lowercase by default), not a keyword `title`; the Spock prefix wildcard and
the #47 prefix-equivalent regex analyze the prefix/literal with each searched
field's analyzer and match the resulting dictionary terms. The stock fixture
bytes remain the compatibility reference; Spock behavior is pinned by the
implementation tests and `engg/grafana/verify/verify.sh`:

| Query | Spock hit IDs (timestamp desc) | 1m buckets |
|---|---|---|
| `Http*` / `/Http.*/` (default `title`+`body`) | `httpclient-lower, http-split, https-lower, http-standalone, http-upper, http-title-upper-only, http-camel, http-title-lower-only, http-title-only, http-lower` (10) | `[5, 2, 3]` |
| `body:Http*` / `body:/Http.*/` | `httpclient-lower, http-split, https-lower, http-standalone, http-upper, http-camel, http-lower` (7) | `[2, 2, 3]` |
| `title:Http*` / `title:/Http.*/` | `http-upper, http-title-upper-only, http-title-lower-only, http-title-only, http-lower` (5) | `[4, 1, 0]` |

The lowercased Spock analyzer therefore includes the title-only controls
`http-title-only`, `http-title-lower-only` and `http-title-upper-only` that
the stock keyword-title mapping excluded; `body:Http*`/`body:/Http.*/`
exclude all three. CamelCase is not split by either analyzer, so `Http*` and
`/Http.*/` exclude `myhttp-camel` (`MyHttpClient` tokenizes to `myhttpclient`),
while `other` does not match. The #47 regex slice accepts only the single
prefix-equivalent term `/LITERAL.*/`, `body:/LITERAL.*/` or
`title:/LITERAL.*/` as the entire `query_string` with
`analyze_wildcard: true` (literal at most 256 UTF-8 bytes, analyzing to one
token per searched field, capped at 1,000 dictionary terms summed across
fields and segments). General regex syntax such as `/Http.+/`, composition,
other fields and `analyze_wildcard: false` return explicit 400
`illegal_argument_exception` before any storage read, on both `_search` and
`_msearch`.

Regenerate with the same stack (serialize stack commands under the shared
flock):

```sh
cd engg/grafana/stack
flock /tmp/spock-grafana-stack.lock bash -lc './run.sh && ./drive_wildcard.sh'
python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
```

`drive_wildcard.sh` seeds `wildcard-logs` from
`seed/wildcard-seed.ndjson`, creates the transient API data source
`spock-wildcard`, resets the capture log and runs `drive_wildcard.py` with
the target models `seed/wildcard-http-star-target.json` and
`seed/wildcard-regex-http-dot-star-target.json`. The two fixtures are
additive; the tree then has 29 JSON fixtures plus this README.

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

In the captured flow order, `terms-service-breakdown` issues the `_settings`
shard-count lookup before `_msearch`, while `terms-only` does not repeat it in
the same Grafana process; the capture does not distinguish whether any terms
group-by or only a terms + date-histogram query triggers the lookup. The stock
server tests still cover its behavior
(`tests/grafana.rs::settings_serves_the_shard_count_only_with_flat_settings`).
PPL, SigV4, and OpenSearch Security-enabled traffic are not captured here
(follow-up scope per the issues).
