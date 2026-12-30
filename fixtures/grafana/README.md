# Grafana traffic fixtures

Sanitized HTTP exchanges between stock Grafana and stock OpenSearch, captured
through the recording rig in [engg/grafana/stack](../../engg/grafana/stack).
They pin the exact bytes the Spock plugin (#23) and the Spock query surface
(#24, #25) must accept and answer, and the response shapes stock Grafana's
parser consumes.

## Pinned capture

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
| `mapping` | `_mapping`, kept by the plugin for older frontends |
| `cat-indices` | The index picker: `GET /_cat/indices?format=json&h=index,status,health,docs.count` |
| `explore-logs` | Explore Lucene logs: `_msearch` NDJSON — `query_string` (`analyze_wildcard: true`), epoch-millisecond `range` on `@timestamp`, `sort` desc with `unmapped_type`, `docvalue_fields`/`fields` echo, a log-volume `date_histogram` (interval auto), `size: 500` |
| `count-panel` | Count metric, one-minute `date_histogram`: same filter, `size: 0`, buckets `2, 0, 1` including the empty minute |
| `count-panel-body-timeout` | Same with query `body:timeout`: buckets `2, 1, 1` |
| `msearch-item-error` | Two `_msearch` items: a success beside a 404 `index_not_found_exception` item — the per-item error shape the plugin must reproduce |
| `prefix-*` | The prefixed twins of every flow above, with the data source base URL `http://…/spock`: six distinct paths, all with the prefix intact (`GET /spock/`, `/spock/_cat/indices`, `/spock/checkout-logs/_field_caps`, `/spock/checkout-logs/_mapping`, `/spock/checkout-missing/_field_caps`, `POST /spock/_msearch`) — the #23 routing answer |
| `prelude` | The rig's own seeding (mapping, bulk, refresh) — not Grafana traffic, included for reproduction |

## What the capture proves

Stock Grafana 13.4.1 with data source 2.34.9, pointed at a REST prefix,
sends every request under that prefix — six distinct paths across the
prefixed twins of every flow, including the two error flows: `GET /spock/`,
`GET /spock/_cat/indices`, `GET /spock/checkout-logs/_field_caps`, `GET
/spock/checkout-logs/_mapping`, `GET /spock/checkout-missing/_field_caps`,
`POST /spock/_msearch` — with the flows passing end-to-end through a
prefix-aware proxy. So the Spock OpenSearch plugin can register its routes
under a fixed prefix and have users set that prefix as the data source base
URL; the source-level reason is `path.Join` on every URL the data source
builds
([opensearch.go](https://github.com/grafana/opensearch-datasource/blob/v2.34.9/pkg/opensearch/opensearch.go)),
and this capture is the behavioral proof on the pinned versions.

Not captured here (follow-up scope per the issues): `_settings` shard-count
lookups (only metric queries with a terms group-by issue them), PPL, SigV4,
and OpenSearch Security-enabled traffic.
