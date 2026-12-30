# Grafana directly over the Spock OpenSearch API

Grafana shows checkout logs containing `timeout` within the dashboard's selected time range and charts the matching event count per minute. Grafana's stock OpenSearch data source is configured with the URL of `spock serve` and talks to it directly; Spock serves reads from its Tantivy segments and Iceberg snapshots. The deployed integration has no OpenSearch plugin, no path prefix, and no OpenSearch upstream. Stock OpenSearch 3.10.1 remains the compatibility reference used by the capture rig to pin the exact request and response bytes.

The problem statements, scope, and acceptance criteria are canonical on the forge; this file records the pinned stack, the architecture, the traffic model, the routing decision, the connection settings, and the coordination setup:

- [Parent #22: Support Grafana directly through the Spock OpenSearch API](https://git.alum.rkvv.in/RKVV/spock/issues/22) — work order, cross-PR decisions, blockers.
- [#23 Serve Grafana OpenSearch discovery and multi-search from Spock](https://git.alum.rkvv.in/RKVV/spock/issues/23)
- [#24 Add typed timestamps and Grafana log queries to Spock](https://git.alum.rkvv.in/RKVV/spock/issues/24)
- [#25 Return date histogram counts for Grafana](https://git.alum.rkvv.in/RKVV/spock/issues/25)
- [#26 Ship and verify a reproducible Grafana and Spock stack](https://git.alum.rkvv.in/RKVV/spock/issues/26)

Repository-wide architecture stays in [docs/TRD.md](../../docs/TRD.md); this project adds the Grafana-facing read surface served directly by `spock serve`.

## Target revision (issue #22 comment 777)

Issue [#22 comment 777](https://git.alum.rkvv.in/RKVV/spock/issues/22#issuecomment-777) clarified the target deployment and superseded the earlier plugin/prefix handoff (comment 763). The deployed integration is Grafana's stock OpenSearch data source configured with the URL of `spock serve`; there is no OpenSearch plugin, no `/spock` prefix, and no OpenSearch security or upstream proxy. Stock OpenSearch remains the capture and compatibility reference only. The earlier OpenSearch plugin ZIP task was cancelled before producing repository files; #23's scope is now the server-side version/field discovery, NDJSON `_msearch`, request bounds, and direct stock-Grafana verification, while #26 owns the full reproducible stack, dashboard provisioning, UI smoke check, and second-snapshot refresh. The `prefix-*` fixtures from the wave-0 capture remain historical evidence that the data source base URL survives on every path, not a deployed route.

## Pinned stack

| Component | Version | Role |
|---|---|---|
| Grafana (OSS) | 13.4.1 | Deployed client; pinned in `engg/grafana/stack/compose.yaml` and `engg/grafana/verify/` |
| Grafana OpenSearch data source | 2.34.9 | Stock `grafana-opensearch-datasource` used by Grafana; pinned in `stack/run.sh` and the verify script |
| OpenSearch | 3.10.1 | Compatibility reference only; capture rig in `engg/grafana/stack/compose.yaml` |
| Spock `spock serve` | `CARGO_PKG_VERSION` (currently `0.1.0`) | Direct OpenSearch API server over one namespace |

The data source version fixes the request shapes; the pinned OpenSearch capture answers them with stock behavior and is the compatibility reference. Both are recorded in the fixtures README, and the captures are regenerated whenever either moves.

## Deployment architecture

```
Deployed integration (read-only):

  Grafana 13.4.1
  stock grafana-opensearch-datasource 2.34.9
  URL: http://<spock-host>:<port>          (no path prefix)
        │
        │  OpenSearch API subset:
        │    GET /                                  version / cluster info
        │    GET /{index}/_field_caps?fields=...    Save & test, field discovery
        │    GET /{index}/_mapping                  field discovery
        │    GET /_cat/indices?format=json&h=...    index picker
        │    GET /{index}/_settings/{name}?flat_settings=true
        │    POST /_msearch                         Explore logs, count panels
        ▼
  spock serve  (binds one namespace; indexes open lazily; refreshes on --refresh-ms)
        │  reader over Tantivy segments and Iceberg snapshots
        ▼
  object storage (s3://... or file://...): Tantivy segments, Iceberg metadata
        ▲
        │  spock create / spock load (CLI or library; the HTTP server never writes)
  ingest path

Compatibility reference and test-only capture (not deployed):

  Grafana 13.4.1 ──► recording proxy ──► OpenSearch 3.10.1
  (engg/grafana/stack)                     │
        │ capture log                      └─ stock answers
        ▼
  fixtures/grafana/*.json (compatibility reference bytes)
```

The capture rig records the stock OpenSearch exchanges that the Spock server must accept and answer; Grafana never talks to OpenSearch or to a proxy in the deployed integration. The `prefix-*` fixtures from the wave-0 prefix probe are historical capture evidence only.

## The traffic model, from the data source source

Read v2.34.9 of `grafana/opensearch-datasource` ([opensearch.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/opensearch.go), [client.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/client/client.go), [resource_allowlist.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/resource_allowlist.go)). Every URL the backend emits is built by `path.Join(datasourceURLPath, requestPath)` — resource calls through `createOpensearchURL`, query and PPL calls through `executeRequest`. That is source-level evidence that the data source base URL is the origin prepended to every route; the deployed base URL points directly at `spock serve` and carries no path prefix.

What stock Grafana sends, and what Spock must therefore serve:

| Flow | Request | Notes |
|---|---|---|
| Save & test | `GET <url>/<index>/_field_caps?fields=*` | one per generated index; the health check requires the time field to be `date` or `date_nanos` in the caps |
| Version detect ("Get Version" / flavor detect) | `GET <url>/` | root; trailing slash forced by `createOpensearchURL` |
| Field discovery | `GET <url>/<index>/_field_caps?fields=*` | frontend resource call, allowlisted with `GET [index/]_mapping` (older) and `GET _cat/indices?format=json&h=index,status,health,docs.count` (index picker) |
| Explore logs and count panels | `POST <url>/_msearch?max_concurrent_shard_requests=5` | NDJSON; one item per query; `Content-Type: application/x-ndjson`, `User-Agent: Grafana` |
| Terms-bucket budget | `GET <url>/<index>/_settings/index.number_of_shards?flat_settings=true` | only for metric queries with a terms group-by; not on the first-release path |
| PPL | `POST <url>/_plugins/_ppl` | follow-up scope per #22 |

Each `_msearch` item is a header line plus a body line:

```json
{"ignore_unavailable":true,"index":"checkout-logs","search_type":"query_then_fetch"}
```

The Explore logs body (from the plugin's own `lucene_logs_test.go`, on the checkout fixture):

```json
{"aggs":{"1":{"date_histogram":{"field":"@timestamp","interval":"60s","min_doc_count":0,"extended_bounds":{"min":<from-ms>,"max":<to-ms>},"format":"epoch_millis"}}},"docvalue_fields":["@timestamp"],"fields":[{"field":"@timestamp","format":"strict_date_optional_time_nanos"}],"query":{"bool":{"filter":[{"range":{"@timestamp":{"format":"epoch_millis","gte":<from-ms>,"lte":<to-ms>}}},{"query_string":{"analyze_wildcard":true,"query":"title:checkout AND body:timeout"}}]}},"size":500,"sort":[{"@timestamp":{"order":"desc","unmapped_type":"boolean"}}]}
```

A count panel sends the same filter block with `"size":0` and the panel's `date_histogram` aggregation instead of hits. The request-side decomposition is #24 (epoch-millisecond `range` bounds, bounded Lucene `query_string` subset, timestamp `sort` with a deterministic tie rule, `docvalue_fields`/`fields` echo) and #25 (per-minute `date_histogram` buckets independent of `size`); #23 supplies the NDJSON `_msearch` envelope with per-item `status` and the discovery/version routes.

The per-item response shape the parser consumes (from `lucene_logs.response_from_opensearch.json`): `took`, `timed_out`, `_shards.{total,successful,skipped,failed}`, `hits.total.{value,relation}`, `hits.max_score`, `hits.hits[]._index/_id/_score/_source/fields`, `aggregations.<id>.buckets[].{key_as_string,key,doc_count}`, `status`.

## Compatibility capture rig (reference, not deployed)

`engg/grafana/stack/` runs the pinned stock stack directly with Docker Compose as the compatibility reference and test-only capture rig:

```
grafana:13.4.1  →  capture (stdlib Python recording proxy)  →  opensearch:3.10.1
                    └─ JSONL exchange log → engg/grafana/stack/.state/captures/
```

- The data source URL in the rig points at the proxy, so every stock request is recorded with method, path, query, headers, body, response status, content-type and body. `Accept-Encoding` is forced to `identity` upstream so bodies stay readable; the client's original header is recorded.
- A marker path (`_spockcapture/mark/<label>`) segments the log into labeled flows; the proxy intercepts it and does not forward it.
- `drive.sh` seeds the #26 seven-event checkout corpus, then drives each flow through Grafana's own surfaces: the health endpoint for Save & test, the resource endpoints for version detect, `_field_caps`, `_mapping` and `_cat/indices`, and `POST /api/ds/query` for the Explore logs and count panel models. A bad-index data source captures Save & test's error path, and a direct `_msearch` resource call captures a per-item error next to a success.
- The historical prefix probe re-ran the same flows with the data source URL set to `http://capture:9200/spock` and recorded that every path arrived prefixed. That result is capture evidence for the API paths, not the deployed route.
- `sanitize.py` turns labeled raw exchanges into the fixtures checked into `fixtures/grafana/`: pretty-printed JSON, auth headers dropped, `id` field only where it matters.

What the rig deliberately does not do: drive a browser UI. Save & test, discovery and `ds/query` all go through the Grafana backend, which is the component that talks to `spock serve` in the deployed integration; the requests the browser sees are the same bytes. The #26 UI smoke check can add Playwright later without changing these fixtures.

## Direct-server decision

Issue #22 comment 777 records the routing decision: Grafana's stock OpenSearch data source points directly at `spock serve`, with no plugin and no path prefix. Spock serves the OpenSearch API subset the data source uses on its normal routes:

- `GET /` returns the OpenSearch-compatible version block (`name`, `cluster_name`, `cluster_uuid`, `version.distribution: "opensearch"`, `version.number` from `CARGO_PKG_VERSION`, `build_type: "spock"`, `build_snapshot: false`, `tagline`), so Grafana's Get Version detects OpenSearch.
- `GET /{index}/_mapping` returns the fixed `title`/`body` text properties plus the configured timestamp field as `date` (absent when the index has no `spock.timestamp-field` contract).
- `GET /{index}/_field_caps?fields=...` returns `title`/`body` as `text` (searchable, not aggregatable), `_id` as `keyword`, and the configured timestamp as `date` (searchable and aggregatable); `fields` is required and non-empty (`*` or a comma list); missing or empty is 400 `illegal_argument_exception`.
- `GET /_cat/indices?format=json&h=...` returns rows sorted by index name. Only strictly `h=index` (the `index` column alone) comes from the namespace listing without opening readers or reading index metadata, emitting just index names. Any projection with `status`, `health`, or `docs.count` resolves each index independently with the same availability rule: healthy rows report `status: "open"`, `health: "green"` (and the live `View::num_docs()` decimal string when `docs.count` is requested); an index whose reader/metadata cannot be opened or whose metadata refresh fails reports `status: "unavailable"`, `health: "red"` (and `docs.count: null` when requested), with only requested columns emitted; healthy indexes still appear and keep serving their routes. An unavailable row reflects the most recent root check and can persist until the next successful refresh check, never a wrong count.
- `GET /{index}/_settings/index.number_of_shards?flat_settings=true` returns `{"index.number_of_shards": "1"}` (the only setting served).
- `POST /_msearch` executes NDJSON header/body pairs through the existing search path, pinning one view per successfully opened index for the whole batch regardless of `--refresh-ms` (a warm same-index batch at `--refresh-ms 0` performs one root check per index); parse, open and search errors stay item-local (per-item status), and failed opens are not cached so a later item or request can retry.

The wave-0 prefix probe remains historical evidence for those API paths: with the data source base URL `http://…/spock`, every stock Grafana path arrived with the prefix intact (`GET /spock/`, `GET /spock/_cat/indices`, `GET /spock/checkout-logs/_field_caps`, `GET /spock/checkout-logs/_mapping`, `GET /spock/checkout-missing/_field_caps`, `POST /spock/_msearch?max_concurrent_shard_requests=5`), recorded in the `prefix-*` fixtures. It established that a base URL path is preserved on every request; the direct-server decision uses that fact to address Spock at the root instead of routing through an OpenSearch plugin. The unprefixed stock fixtures remain the compatibility reference for the response shapes.

## Grafana connection settings

| Setting | Value |
|---|---|
| Data source | Stock OpenSearch data source `grafana-opensearch-datasource` (2.34.9 pinned in the verify stack), with Grafana 13.4.1 |
| Base URL | `http://<spock-host>:<port>` — no path prefix; `spock serve` listens on `127.0.0.1:9200` by default |
| Index / database | `checkout-logs` (one named Spock index in the namespace `spock serve` is bound to) |
| Time field | `@timestamp` (configured with `spock create --timestamp-field @timestamp`; reported as type `date` in `_field_caps`) |
| Flavor | `opensearch` |
| Version | The value from Get Version / the Spock root response's `version.number` (currently `0.1.0`, from `CARGO_PKG_VERSION`), not an OpenSearch release number |
| Log message field | `body` (optional data source UI setting for log context) |

Provisioning example (the data source is read-only when file-provisioned):

```yaml
apiVersion: 1
datasources:
  - name: Spock checkout logs
    uid: spock-checkout
    type: grafana-opensearch-datasource
    access: proxy
    url: http://spock:9200          # http://<spock-host>:<port>, no path prefix
    jsonData:
      database: checkout-logs
      flavor: opensearch
      version: "0.1.0"              # from GET / version.number
      timeField: "@timestamp"
      logMessageField: body
```

Save & test flow:

1. **Get Version**: Grafana calls `GET <url>/`; the root response's `version.distribution: "opensearch"` keeps flavor detection on OpenSearch, and `version.number` is the Spock version.
2. **Save & test**: Grafana calls `GET <url>/<index>/_field_caps?fields=*` for the configured index; it passes when the time field `@timestamp` appears under `fields` with type `date`. An unknown, wildcard, mixed, or invalid index name is refused with the OpenSearch-shaped 404 `index_not_found_exception`, which Save & test reports as a health error.
3. **Field discovery**: the query editor reads `_field_caps` (and `_mapping` for older frontends); the index picker reads `_cat/indices?format=json&h=index,status,health,docs.count`.
4. **Queries**: Explore logs and count panels use `POST <url>/_msearch?max_concurrent_shard_requests=5`; the query parameter is ignored, and each item is answered in order.

Namespace scope: `spock serve --root <url> --namespace <ns>` binds one namespace and exposes only the indexes in it. Unknown, wildcard (`checkout-*`), mixed (`a,b`), or invalid names are refused — 404 `index_not_found_exception` on index routes (`_mapping`, `_field_caps`, `_settings`, `_search`, `_count`, `_doc`) and a per-item error in `_msearch` — and `_cat/indices` lists only the namespace's indexes. The server never writes; indexes are created and loaded with `spock create` and `spock load`.

`_msearch` envelope rules and per-item status:

- The body is NDJSON header/body pairs; a single trailing newline is allowed. An empty body, blank line, odd line count, or a header/body line that is not a JSON object is a whole-request 400 `parsing_exception` before any item runs.
- Header keys are only `index` (required, a single valid Spock index name), optional `ignore_unavailable` (boolean), and optional `search_type` (`"query_then_fetch"` only). Anything else is a per-item error.
- A successful item is the existing search `Response` plus `"status": 200`; a failed item is the `OsError` JSON with its own `status` (for example a missing index is per-item 404 `index_not_found_exception`, and a wildcard/comma/invalid index name or malformed header/body is per-item 400 `parsing_exception`). Items are executed and returned in request order.
- The outer response is `{"took": <sum of successful item took>, "responses": [...]}` with HTTP 200 even when individual items fail.
- A batch pins one view per successfully opened index for the whole request: every item naming that index searches the same snapshot regardless of the refresh interval (one root check per index in the batch). Header/envelope/body parse, open, and search errors remain item-local (per-item status); a failed open is not cached, so a later item or request can retry it, and item order and statuses are unchanged.
- Query-string body parameters (`q`, `size`, `from`, `sort`, `_source`, `_source_includes`, `_source_excludes`, `track_total_hits`, `default_operator`) are still rejected with 400 `illegal_argument_exception`; other query parameters such as `max_concurrent_shard_requests` are ignored.
- Per-item errors do not abort later items; an allowed query after a malformed, oversized, or over-cap request still succeeds.

Request limits:

- `--max-request-bytes` (default `1,048,576`, i.e. 1 MiB; `ServerConfig::max_request_bytes`) caps every request body. A larger body returns 413 `content_too_large_exception` in the OpenSearch error shape before any index or storage read.
- `--max-msearch-items` (default `64`; `ServerConfig::max_msearch_items`) caps `_msearch` header/body pairs. A request with more pairs returns 400 `illegal_argument_exception` naming the count and the limit before any item is parsed or executed.

## Waves

| Wave | Issues | Status | Content |
|---|---|---|---|
| 0 | #23 first half | done (merged `83cb42d`) | pinned capture rig, sanitized compatibility fixtures, historical prefix probe |
| 1 | #24 | done (merged `7131aab`) | `@timestamp` contract in the schema and `range`/`query_string`/sort/fields in the request parser |
| 2 | #25 | done (merged `1f81b60`) | `date_histogram` aggregation over the same filtered set |
| 3 | #23 second half | current | `spock serve` version detection, field discovery (`_field_caps`, `_mapping`, `_cat/indices`, `_settings`), `_msearch`, request bounds, and direct stock-Grafana verification |
| 4 | #26 | next | reproducible Grafana + Spock stack: one-command stack, data source provisioning, count dashboard, UI smoke check, second-snapshot refresh, accepted version/query subset |

#24 and #25 were built offline against the fixture bytes captured in wave 0. #23 serves the same discovery and `_msearch` API directly from `spock serve` and verifies it with stock Grafana pointed at the server. #26 wraps the same pieces into the shipped reproducible stack. The first release is read-only Lucene logs and count panels for a named Spock index; PPL, alerting, ingestion, wildcard or mixed-index queries and managed-service packaging stay follow-up scope per #22.

## Validation

- `make check` is the repository gate: `cargo fmt --all --check`, `cargo test`, `cargo test --features server`, and `cargo clippy --all-targets -- -D warnings` for the default, `server`, and `bench` feature sets.
- The Rust tests for this work are `tests/grafana.rs` and `tests/server.rs`. `tests/grafana.rs` drives the pinned fixture request bytes through the HTTP server: `explore-logs`, `count-panel`, and `count-panel-body-timeout` as both `_search` and `_msearch`, discovery shapes (`_mapping`, `_field_caps`, `_cat/indices` including the `h=index` metadata-free listing and unavailable rows, `_settings`), missing/invalid/wildcard indexes, malformed/whitespace/oversized/over-cap requests, per-item errors preserving order, `_msearch` batch view pinning and failed-open retry, the second snapshot, and the allowed query succeeding afterwards. `tests/server.rs` pins the root version block (`fixtures/opensearch/info.json`), the broader `fixtures/opensearch/` shape set, namespace isolation, lazy open, refresh, no writes, concurrency, and the shared cache.
- `bash engg/grafana/verify/verify.sh` is the wave-3 integration verification: one command that builds `spock` with `--features server`, seeds `checkout-logs` with the seven-event `_bulk` corpus, starts `spock serve`, starts pinned Grafana 13.4.1 with the stock data source 2.34.9 pointing directly at `http://<spock>:<port>`, and checks Save & test, version detect, the date field discovery, `_mapping`, `_cat/indices`, Explore logs (`at-end, retry, at-start`), count panels (`2,0,1` and `2,1,1`), ordered `_msearch` per-item 200/404, the OpenSearch-shaped error for an unknown, wildcard, or mixed index name, the bounded 413 and over-item-cap 400, and that an allowed query still succeeds. It exits 0 only when every check passes.
- `fixtures/grafana/` carries its own README with the pinned versions, the compatibility reference flows, and the exact command to regenerate them from `engg/grafana/stack`.
- #26 owns the full reusable acceptance stack and UI smoke check: one documented command that provisions Grafana and Spock, dashboard provisioning, the second-snapshot refresh, and the allowed/denied index and bounded request failure acceptance in the documented deployment.
