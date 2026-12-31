# Raw Data sort: equal-timestamp ties and the smallest production slice

Grafana's stock OpenSearch data source `Raw Data` query sends a two-entry
sort: `@timestamp` followed by `_doc`. The earlier capture
(`fixtures/grafana/raw-data-sort.json`) pinned that request over a corpus with
no repeated timestamps, so it did not show how OpenSearch breaks ties. This
note pins equal-timestamp behavior on the stock OpenSearch 3.10.1 reference
stack, records the exact captured requests and `[timestamp_ms, _doc]` sort
arrays, and scopes the smallest production slice for Spock. Production code
is intentionally not part of this capture-only task; it hands off after #41
(terms) lands or on an agreed disjoint patch.

## Reproduction

The additive data source `spock-raw-sort` is created through Grafana's API by
the drive script before the capture reset, so the shared file-provisioned data
source YAML is not edited. Seed files are
`engg/grafana/stack/seed/raw-sort-ties-{mapping.json,seed.ndjson}` and the two
Raw Data target models are `raw-sort-ties-target.json` (desc) and
`raw-sort-ties-asc-target.json` (asc).

With the shared stack serialized under the lock:

```sh
cd engg/grafana/stack
flock /tmp/spock-grafana-stack.lock bash -c './run.sh && ./drive_raw_sort.sh'
```

`drive_raw_sort.sh`:

1. Seeds `raw-sort-ties` from `seed/raw-sort-ties-mapping.json` and
   `seed/raw-sort-ties-seed.ndjson`, refreshes, and asserts `_count == 8`.
2. Registers (replacing any prior) `spock-raw-sort` through
   `POST /api/datasources` pointing at `http://capture:9200`, database
   `raw-sort-ties`, time field `@timestamp`.
3. Resets `.state/captures/capture.jsonl` after the seed and data-source
   setup.
4. Drives stock Grafana `POST /api/ds/query` twice under the single marker
   `raw-data-sort-ties`: desc then asc. `drive_raw_sort.py` asserts the
   Grafana frames and the captured `_msearch` exchanges (exact headers,
   requests, status, shard totals, hit ids, `_source`, `fields`, and
   `[timestamp_ms, _doc]` sort arrays).
5. Sanitizes into a temporary directory with `sanitize.py`, re-asserts the
   generated fixture via `drive_raw_sort.py --verify-fixture`, and only then
   installs `fixtures/grafana/raw-data-sort-ties.json`. Existing fixture files
   are never written.

Regeneration was run twice back to back on the same stack; the installed
fixture was byte-identical (`sha256
4e22c4d027d445b41af311aeff79227fd199e1e27c3591770dc54c5092d7c299`), and all
26 pre-existing JSON fixtures were byte-unchanged. `python3 sanitize.py
--selftest` passed, as did `bash -n` and `python3 -m py_compile`.

## Seed corpus

`seed/raw-sort-ties-mapping.json` fixes `number_of_shards: 1`,
`number_of_replicas: 0`, with `@timestamp` date, `id`/`title` keyword and
`body` text. The fixed range is the same
`2026-12-20T12:00:00.000Z`–`12:02:59.999Z` (epoch
`1797768000000`–`1797768179999`). All eight docs are indexed by one `_bulk`
request and refreshed once, producing one segment in one shard, so the
OpenSearch `_doc` values are 0..7 in insertion order:

| `_id` | `@timestamp` (ms) | `_doc` | group |
|---|---:|---:|---|
| `at-start` | 1797768000000 | 0 | start witness |
| `tie-first` | 1797768060000 | 1 | three-way tie |
| `unique-mid` | 1797768090000 | 2 | unique middle |
| `tie-second` | 1797768060000 | 3 | three-way tie |
| `pair-alpha` | 1797768120000 | 4 | two-way tie |
| `tie-third` | 1797768060000 | 5 | three-way tie |
| `pair-beta` | 1797768120000 | 6 | two-way tie |
| `at-end` | 1797768179999 | 7 | end witness |

The docs are deliberately interleaved so a tie group's `_doc` values are not
contiguous (`1, 3, 5` and `4, 6`), distinguishing a real doc-id tie-break from
input order within a group.

## Captured evidence

`fixtures/grafana/raw-data-sort-ties.json` contains two exchanges under the
label `raw-data-sort-ties`: desc first, asc second. Both are one
`POST /_msearch?max_concurrent_shard_requests=5` with one NDJSON pair for
`raw-sort-ties`, the fixed `@timestamp` range plus `query_string "*"`, `size:
500`, `fields: [{"field":"@timestamp","format":"strict_date_optional_time_nanos"}]`,
no `aggs`, and the two-entry sort. The only request difference is the order:

```json
{"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
          {"_doc": {"order": "desc"}}]}
```

```json
{"sort": [{"@timestamp": {"order": "asc", "unmapped_type": "boolean"}},
          {"_doc": {"order": "asc"}}]}
```

Both responses are HTTP 200, per-item `status: 200`, `_shards` `{total:1,
successful:1, skipped:0, failed:0}`, `hits.total: {value:8, relation:"eq"}`,
`hits.max_score: null`, every hit `_score: null`, with flattened `_source`,
RFC3339 millisecond `fields.@timestamp`, and a two-element `sort` array
`[timestamp_ms, _doc]`.

Descending (`@timestamp desc`, `_doc desc`):

| hit order | `_id` | `sort` |
|---:|---|---|
| 1 | `at-end` | `[1797768179999, 7]` |
| 2 | `pair-beta` | `[1797768120000, 6]` |
| 3 | `pair-alpha` | `[1797768120000, 4]` |
| 4 | `unique-mid` | `[1797768090000, 2]` |
| 5 | `tie-third` | `[1797768060000, 5]` |
| 6 | `tie-second` | `[1797768060000, 3]` |
| 7 | `tie-first` | `[1797768060000, 1]` |
| 8 | `at-start` | `[1797768000000, 0]` |

Ascending (`@timestamp asc`, `_doc asc`):

| hit order | `_id` | `sort` |
|---:|---|---|
| 1 | `at-start` | `[1797768000000, 0]` |
| 2 | `tie-first` | `[1797768060000, 1]` |
| 3 | `tie-second` | `[1797768060000, 3]` |
| 4 | `tie-third` | `[1797768060000, 5]` |
| 5 | `unique-mid` | `[1797768090000, 2]` |
| 6 | `pair-alpha` | `[1797768120000, 4]` |
| 7 | `pair-beta` | `[1797768120000, 6]` |
| 8 | `at-end` | `[1797768179999, 7]` |

Tie findings:

- The three-doc tie at `1797768060000` returns
  `tie-third (5), tie-second (3), tie-first (1)` for desc and
  `tie-first (1), tie-second (3), tie-third (5)` for asc. OpenSearch honors the
  requested `_doc` direction, not a fixed tie order.
- The two-doc tie at `1797768120000` returns `pair-beta (6), pair-alpha (4)`
  for desc and `pair-alpha (4), pair-beta (6)` for asc, the same rule.
- The `_doc` values 0..7 are **single-shard local Lucene doc ids** in one
  segment, not a global document number. `raw-sort-ties` is explicitly one
  shard and one replica zero; in a multi-shard index `_doc` is local to each
  shard (values can repeat across shards), and in general it changes with
  segment merges, refresh/segment layout, and replicas. It is an internal
  tie-breaker, not `_id` and not stable identity. This capture therefore does
  not establish cross-shard `_doc` behavior; it establishes single-shard
  behavior and the response shape.

## Smallest production slice

Grafana Raw Data needs exactly the request shape captured here. Keep the
rest of sort out of scope.

### Accepted request shape

Preserve the existing single-field timestamp sort
(`[{"@timestamp": {"order": "desc"|"asc", ...}}]`, as in `explore-logs.json`):
its response remains `[timestamp_ms]` with ties by ascending `DocAddress`. Add
only the captured two-entry shape:

```json
"sort": [
  {"@timestamp": {"order": "asc"|"desc", "unmapped_type": "boolean"}},
  {"_doc": {"order": "asc"|"desc"}}
]
```

Validation is exact and happens in request resolution **before** any storage
read, warm round, or open:

- The first entry must name the index's configured timestamp field and carry
  only `order` (`asc` or `desc`) and `unmapped_type` as captured (`"boolean"`);
  the second must be `_doc` with only `order` equal to the first entry's
  `order`. Both asc/asc and desc/desc are accepted; Grafana emits the matching
  pair.
- An index without the timestamp contract is still rejected with the existing
  400 timestamp-contract error.
- Every other sort shape is an explicit 400 `parsing_exception` before reads:
  empty or more than two entries, `_doc` first or `_doc` alone, a non-timestamp
  primary field, a repeated timestamp, a second field other than `_doc`, a
  differing `_doc` direction, unexpected options, or non-string/unsupported
  option values. General multi-field sort remains a separate future feature,
  not an accidental extension of this slice.
- `unmapped_type` is accepted as captured (Grafana sends `"boolean"`) but has
  no mapping effect for a configured timestamp field; do not add a general
  unmapped-field rule in this slice.

### Ordering and response mapping

For the accepted two-entry shape:

- Primary ordering is the existing timestamp date fast field
  (`DateTime` -> epoch milliseconds via `DateTime::into_timestamp_millis`), in
  the requested asc/desc direction. `max_score` and `_score` stay `null`.
- Equal timestamps break by the requested `_doc` direction. This differs from
  the existing single-field tie rule, which keeps ascending `DocAddress`
  (matching Lucene's implicit internal-doc-id tie for a single-field sort).
  Raw Data explicitly requests `_doc desc`, and the capture shows descending
  doc id (`tie-third 5` before `tie-second 3` before `tie-first 1`), so the new
  shape must honor `_doc order`. Asc/asc matches today's ascending tie rule;
  desc/desc needs descending `_doc`.
- Define Spock's `_doc` ordinal from the pinned view's `DocAddress
  (segment_ord, doc_id)`: order segments as the searcher does (the view sorts
  segments by segment URL) and compute
  `ordinal = sum(max_doc of preceding segments) + doc_id`, using each
  segment's `max_doc` (not live `num_docs`) so deleting a doc does not
  renumber another doc's `_doc` in the same view. This mirrors a Lucene shard's
  `docBase + local docId`; with one segment it is simply the local `doc_id`.
  The ordinal is stable for one pinned view/snapshot but is not a global id
  across snapshots and can change when segments merge or are rebuilt.
- Each hit's response `sort` is `[timestamp_ms, _doc_ordinal]` for the new
  shape. The existing `Vec<Option<i64>>` wire field can carry both values
  without changing JSON shape; single-field sort stays length one. A doc
  without a timestamp keeps the existing missing-last behavior; with the new
  shape emit `[null, _doc_ordinal]` and order missing docs by the requested
  `_doc` direction.
- Tie ordering must be implemented in the collector/top-k stage, not by
  sorting a page afterwards: `from`/`size` boundaries or a tie group larger
  than `k` would otherwise select the wrong subset. Tantivy's existing
  `TopDocs::order_by_fast_field` breaks equal keys by ascending `DocAddress`
  regardless of order, so desc `_doc` (and correct cutoff on ties) needs a
  tie-aware collector/key over `(timestamp, doc ordinal in requested
  direction)`. Count, histogram, `size: 0`, paging, cold/warm zero-sync-read
  behavior, and `fields`/`_source` echo remain unchanged.

### OpenSearch `_doc` vs Spock doc/segment ids

| | OpenSearch | Spock (proposed) |
|---|---|---|
| Unit | per-shard Lucene doc id (`docBase + local docId`) | pinned-view composite ordinal over Tantivy `DocAddress` |
| Shards | local per shard; not global or unique across shards | single index/search space; no shard layer |
| Stability | changes with merges, refresh segment layout, replicas | stable for one pinned view; changes with merges/segment URL order/new snapshot |
| Meaning | internal tie-breaker, not `_id` | internal tie-breaker, not `_id` |
| Captured value | 0..7 from one shard/one bulk segment | same 0..7 only if the Spock fixture is one segment in insertion order |

Test implications:

- Add fixture replay tests for `raw-data-sort-ties.json` (both desc and asc)
  pinning exact request acceptance, HTTP 200, hit id order, and
  `[timestamp_ms, _doc]` sort arrays; assert cold/warm behavior and zero
  storage reads for unsupported sort errors before reads.
- The OpenSearch 0..7 numeric values are a compatibility reference for that
  one-shard/one-segment corpus; for a Spock fixture with a different segment
  layout, compute expected ordinals from the test segments' `max_doc` sum plus
  local doc ids rather than hardcoding OpenSearch's numbers. Single-segment
  Spock fixtures can match 0..7 if docs are inserted in the same order.
- Existing tests that expect any two-entry sort to fail with "single field"
  need their case split: duplicate timestamp/non-`_doc` second fields remain
  400, while the captured timestamp+`_doc` pair is accepted. Keep the existing
  single-field tie test (`timestamp_sort_ties_follow_doc_address_ascending`)
  and the `[null]` missing-timestamp test as-is.
- Add tie tests across segments for asc/asc and desc/desc, with `from`/`size`
  cutoffs through a tie group, a missing-timestamp case `[null, _doc]`, and
  explicit 400 cases (other field, `_doc` first, >2 entries, differing orders,
  unexpected options) with storage counters showing no reads.

## Scope and limitations

- No source, test, verify, or shared fixture/README/PROGRESS edits were made;
  production implementation is handed off after #41 terms lands or on an
  agreed disjoint patch (`src/query/search.rs`/`src/query/opensearch.rs` and
  corresponding tests overlap that work).
- Captured: stock Grafana 13.4.1 + data source 2.34.9 Raw Data desc and asc on
  OpenSearch 3.10.1, single shard, one segment, eight docs, one fixed range.
- Not captured/not in scope: multi-shard `_doc` ordering, multi-segment or
  merged layouts, ties with missing timestamps, other sort fields, general
  multi-field sort, and other Grafana query types. `_doc` sort in OpenSearch
  is single-shard internal detail and should not be treated as portable
  document identity.
