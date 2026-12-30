# Grafana over a Spock OpenSearch plugin

Grafana shows checkout logs containing `timeout` within the dashboard's selected time range and charts the matching event count per minute. Users install a Spock plugin into a self-managed OpenSearch cluster and configure Grafana's stock OpenSearch data source; Spock serves reads from its Tantivy segments and Iceberg snapshots.

The problem statements, scope, and acceptance criteria are canonical on the forge; this file records the pinned stack, the traffic model, the routing decision, and the coordination setup:

- [Parent #22: Support Grafana through a Spock plugin for OpenSearch](https://git.alum.rkvv.in/RKVV/spock/issues/22) — work order, cross-PR decisions, blockers.
- [#23 Prove Grafana routing and build the Spock OpenSearch plugin](https://git.alum.rkvv.in/RKVV/spock/issues/23)
- [#24 Add typed timestamps and Grafana log queries to Spock](https://git.alum.rkvv.in/RKVV/spock/issues/24)
- [#25 Return date histogram counts for Grafana](https://git.alum.rkvv.in/RKVV/spock/issues/25)
- [#26 Ship and verify the reproducible Grafana and OpenSearch stack](https://git.alum.rkvv.in/RKVV/spock/issues/26)

Repository-wide architecture stays in [docs/TRD.md](../../docs/TRD.md); this project adds the Grafana-facing read surface and the OpenSearch plugin that routes to it.

## Pinned stack

| Component | Version | Where pinned |
|---|---|---|
| Grafana (OSS) | 13.4.1 | `engg/grafana/stack/compose.yaml` |
| Grafana OpenSearch data source | 2.34.9 | `stack/run.sh` plugin download, `stack/README.md` |
| OpenSearch | 3.10.1 | `engg/grafana/stack/compose.yaml` |

The data source version is what fixes the request shapes; a pinned OpenSearch answers them with today's behavior. Both are recorded in the capture fixtures' README, and the captures are regenerated whenever either moves.

## The traffic model, from the data source source

Read v2.34.9 of `grafana/opensearch-datasource` ([opensearch.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/opensearch.go), [client.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/client/client.go), [resource_allowlist.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/resource_allowlist.go)). Every URL the backend emits is built by `path.Join(datasourceURLPath, requestPath)` — resource calls through `createOpensearchURL`, query and PPL calls through `executeRequest`. That is source-level evidence that a REST prefix in the data source base URL survives on every path; the capture rig verifies it behaviorally (below).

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

A count panel sends the same filter block with `"size":0` and the panel's `date_histogram` aggregation instead of hits. So #24 and #25 decompose into: epoch-millisecond `range` bounds, a bounded Lucene `query_string` subset, timestamp `sort` with a deterministic tie rule, `docvalue_fields`/`fields` echo, per-minute `date_histogram` buckets independent of `size`, and the NDJSON `_msearch` envelope with per-item `status` on errors.

The per-item response shape the parser consumes (from `lucene_logs.response_from_opensearch.json`): `took`, `timed_out`, `_shards.{total,successful,skipped,failed}`, `hits.total.{value,relation}`, `hits.max_score`, `hits.hits[]._index/_id/_score/_source/fields`, `aggregations.<id>.buckets[].{key_as_string,key,doc_count}`, `status`.

## The capture rig

`engg/grafana/stack/` runs the pinned stack directly with Docker Compose (no Docker here would mean tarballs; the rig is what #26 later ships):

```
grafana:13.4.1  →  capture (stdlib Python recording proxy)  →  opensearch:3.10.1
                    └─ JSONL exchange log → engg/grafana/stack/.state/captures/
```

- The data source URL always points at the proxy, so every request Grafana emits is recorded with method, path, query, headers, body, response status, content-type and body. `Accept-Encoding` is forced to `identity` upstream so bodies stay readable; the client's original header is recorded.
- A marker path (`_spockcapture/mark/<label>`) segments the log into labeled flows; the proxy intercepts it and does not forward it.
- `drive.sh` seeds the #26 seven-event checkout corpus, then drives each flow through Grafana's own surfaces: the health endpoint for Save & test, the resource endpoints for version detect, `_field_caps`, `_mapping` and `_cat/indices`, and `POST /api/ds/query` for the Explore logs and count panel models. A bad-index data source captures Save & test's error path, and a direct `_msearch` resource call captures a per-item error next to a success.
- The prefix probe re-runs the same flows with the data source URL set to `http://capture:9200/spock` and records whether every path arrives prefixed.
- `sanitize.py` turns labeled raw exchanges into the fixtures checked into `fixtures/grafana/`: pretty-printed JSON, auth headers dropped, `id` field only where it matters.

What the rig deliberately does not do: drive a browser UI. Save & test, discovery and `ds/query` all go through the plugin backend, which is the component the Spock plugin replaces at the OpenSearch boundary; the requests the browser sees are therefore the same bytes. The #26 UI smoke check can add Playwright later without changing these fixtures.

## Routing decision

#23 tries the dedicated REST prefix first: the Spock plugin registers its routes under a fixed prefix and the Grafana data source URL is `http://<opensearch>:9200/<prefix>`. The source reading above said this works (`path.Join` on every call site). The capture rig proved it behaviorally on the pinned stack: with the data source URL `http://…/spock`, every path arrived prefixed across the prefixed twins of every flow, including the two error flows — `GET /spock/` (version detect, trailing slash forced), `GET /spock/_cat/indices`, `GET /spock/checkout-logs/_field_caps`, `GET /spock/checkout-logs/_mapping`, `GET /spock/checkout-missing/_field_caps`, `POST /spock/_msearch?max_concurrent_shard_requests=5` — and every flow passed end-to-end through a prefix-stripping proxy: Save & test OK, logs newest-first, counts `2, 0, 1` and `2, 1, 1`, the per-item error and the unknown-index health error included. The unprefixed fixtures and their `prefix-*` twins in `fixtures/grafana/` are the evidence.

So the plugin ships its routes under a REST prefix, and the data source URL points the user at that prefix. A custom route alone does not establish compatibility; the capture against stock OpenSearch does, because the fixtures pin the exact bytes a stock cluster answers with and the Spock plugin must reproduce those response shapes.

## Waves

| Wave | Issues | Content |
|---|---|---|
| 0 (this PR) | #23 first half | pinned rig, sanitized capture fixtures, prefix answer |
| 1 | #24 | `@timestamp` contract in the schema and `range`/`query_string`/sort/fields in the request parser |
| 2 | #25 | `date_histogram` aggregation over the same filtered set |
| 3 | #23 second half | versioned plugin ZIP routing `_msearch`, `_field_caps`, `_settings`, health to Spock `serve` |
| 4 | #26 | one-command stack, dashboard provisioning, acceptance matrix |

#24 and #25 run against the fixture bytes captured here, so the Spock side can be built and tested offline against `fixtures/grafana/` before any plugin exists. #23's plugin work depends on the prefix answer and the per-item error fixtures; #26 wraps the same rig into the shipped form. The first release is read-only Lucene logs and count panels for a named Spock index; PPL, alerting, ingestion, wildcard or mixed-index queries and managed-service packaging stay follow-up scope per #22.

## Validation

- The rig's checks are shell-level: `stack/run.sh` exits nonzero if the stack does not come up, seeding fails, or Save & test does not report OK; `drive.sh` asserts each flow's expected response (the #26 acceptance numbers) before sanitizing.
- `fixtures/grafana/` carries its own README: pinned versions, what each fixture shows, and the exact command to regenerate it.
- The Spock query work (#24, #25) is validated by the repo's usual gate (`make check`) against these fixtures as HTTP-shaped contracts, cold and warm.
- No repo Rust code changes in wave 0, so `make check` is unchanged; it still gates the PR to keep the diff honest.
