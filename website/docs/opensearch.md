# OpenSearch API

spock answers a small, read-only subset of the OpenSearch REST API so that familiar examples work. It is not a compatible implementation.

!!! warning "Proof of concept"
    The query translation is in the library (`query --dsl` on the CLI, `Reader::search_dsl` in Rust). The HTTP server is `spock serve`, built with the `server` feature. Anything outside the subset is refused rather than approximated.

## Namespace binding

A server is bound to one namespace, and one spock index in it is one OpenSearch index.

```sh
spock serve --root s3://my-bucket/indexes --namespace docs
```

Flags: `--listen` (default `127.0.0.1:9200`), `--refresh-ms`, `--cache-mib` (memory of the segments cache that every index shares, default 256), `--cache-dir <dir>` (disk tier; without it the caches are memory-only; its `segments/` and `metadata/` subdirectories are wiped at startup if they were written with another block size or capacity, so changing `--cache-disk-mib` or `--cache-metadata-disk-mib` restarts that cache cold) with `--cache-disk-mib` (segments disk, default 1024), `--cache-metadata-mib` (metadata cache memory, default 32) and `--cache-metadata-disk-mib` (default 256), `--first-read <bytes>`, `--max-request-bytes <n>` (largest accepted request body, default 1048576), `--max-msearch-items <n>` (largest accepted `_msearch` header/body pair count, default 64).

- `/{index}` resolves inside the namespace. An index outside it, or a wildcard/comma/mixed/invalid name, is 404 `index_not_found_exception`; the server exposes only the bound namespace's indexes.
- Indexes open lazily on first use. The first request after `--refresh-ms` (default 1000; 0 checks on every request) re-reads `root.json` and moves the index to the new head, so a server sees new batches without a restart. A request in flight finishes on the snapshot it started on, and a `_msearch` batch pins one view per index it opens for the whole batch regardless of `--refresh-ms`.
- The server never writes. Create indexes with `spock create` and load batches with `spock load`.
- It is built only with the `server` feature. Without it, the build pulls in no HTTP server.

The examples below assume the server listens on `localhost:9200` and the namespace has an index named `articles`.

## Routes

| Route | Does |
|---|---|
| `GET /` | Cluster-info response with the OpenSearch-compatible version block |
| `GET`, `POST /{index}/_search` | Run a query |
| `GET`, `POST /{index}/_count` | Count the matching documents |
| `GET /{index}/_doc/{id}` | Get a document by id |
| `POST /_msearch` | Multi-search: NDJSON header/body pairs in order, one response or error per item (see [Multi-search](#multi-search)) |
| `GET /{index}/_mapping` | Field mapping properties: `title`/`body` as `text`, configured timestamp as `date` |
| `GET /{index}/_field_caps?fields=...` | Field capabilities for Save & test and field discovery (see [Field discovery and mapping](#field-discovery-and-mapping)) |
| `GET /_cat/indices?format=json&h=...` | JSON rows for the namespace's indexes (index picker) |
| `GET /{index}/_settings/{name}?flat_settings=true` | Only `index.number_of_shards` (the shard-count budget lookup) |
| anything else | 404 no_handler_found_exception; a known route with the wrong method is 405 method_not_allowed_exception with an Allow header |

=== "Search"

    ```sh
    curl -s localhost:9200/articles/_search -H 'content-type: application/json' -d '{
      "query": {"bool": {
        "must":   {"match": {"body": "iceberg tantivy"}},
        "filter": {"term": {"attrs.lang": "en"}}}},
      "size": 3
    }'
    ```

=== "Count"

    ```sh
    curl -s localhost:9200/articles/_count -H 'content-type: application/json' -d '{
      "query": {"match_phrase": {"title": "object storage"}}
    }'
    ```

=== "Get by id"

    ```sh
    curl -s localhost:9200/articles/_doc/a1
    ```

=== "Cluster info"

    ```sh
    curl -s localhost:9200/
    ```

The root response carries an OpenSearch-compatible version block so Grafana's
Get Version detects the OpenSearch flavor and reads the Spock version
(`version.number` is `CARGO_PKG_VERSION`, currently `0.1.0`):

```json
{
  "name": "spock",
  "cluster_name": "spock",
  "cluster_uuid": "spock",
  "version": {
    "distribution": "opensearch",
    "number": "0.1.0",
    "build_type": "spock",
    "build_snapshot": false
  },
  "tagline": "Tantivy search on object storage"
}
```

## Request

```json
{"query": {...}, "from": 0, "size": 10, "_source": true}
```

| Key | Meaning |
|---|---|
| `query` | One of the clauses below. No `query` means `match_all` |
| `from`, `size` | Page. `size` defaults to 10. `from + size` must be at most 1,000; a larger or negative value is 400 `illegal_argument_exception` |
| `_source` | `false` leaves the document out of each hit |
| `sort` | Timestamp sort: single entry `[{"<configured field>": {"order": "asc"\|"desc", "unmapped_type": "boolean"}}]`, or the Raw Data two-entry same-direction shape `[{"<configured field>": {"order": "asc"\|"desc", "unmapped_type": "boolean"}}, {"_doc": {"order": "asc"\|"desc"}}]`. A sorted search has `_score: null` and `max_score: null` and echoes `sort: [<epoch_ms>]` or `[<epoch_ms>, <_doc_ordinal>]` per hit |
| `docvalue_fields`, `fields` | Echo the configured timestamp as `fields: {"@timestamp": ["2026-12-20T12:02:59.999Z"]}`. `fields` takes `{"field", "format"}` with `strict_date_optional_time_nanos` or `strict_date_optional_time` |
| `aggs`, `aggregations` | One named aggregation: a `date_histogram` on the configured timestamp field or a `terms` group-by over one string attribute (see [Aggregations](#aggregations)) |

### Query clauses

`title` and `body` are analyzed with the snapshot's configured analyzer for each field (the same analyzer native queries use). `_id` and `attrs.<key>` are exact, raw values and are never analyzed.

| Clause | Behavior |
|---|---|
| `match` | One field, `title` or `body`. A string or `{query, operator, boost, zero_terms_query}`. Analyzed terms are ORed; `operator: and` requires all of them; repeated terms count once. With a synonym dictionary each analyzed slot expands to a disjunction of the original and its alternatives (multi-token paths are phrase queries); under `operator: and` each slot stays required while its alternatives stay optional inside the slot. Default `zero_terms_query: none` matches nothing when analysis yields no tokens; `all` matches every document |
| `match_phrase` | One field, `title` or `body`. A string or `{query, slop, boost}`. Analyzed terms must appear in order within `slop` extra positions (default 0), preserving position gaps from stop-word filtering. With synonyms the query is the disjunction (max score) of the original phrase and expanded phrase paths, preserving offsets so an intervening word is rejected |
| `match_phrase_prefix` | One field, `title` or `body`. A string or `{query, max_expansions, boost}`. The last analyzed token is a prefix expanded to at most `max_expansions` terms (default 50); a single token is a bounded prefix query. With synonyms each expanded phrase-prefix path is a disjunct and its last-token prefix is warmed separately |
| `multi_match` | `{query, fields, operator, type, tie_breaker, boost, zero_terms_query}` with fields `title` and/or `body`, each optionally `name^boost`. `type: best_fields` (default) takes the best field score plus `tie_breaker` (a number in 0..=1; anything else is a 400 `illegal_argument_exception`); `most_fields` sums field scores. Each field uses the same synonym expansion as `match` |
| `prefix` | On `title`, `body` or `_id`. A string or `{value, boost}`. On `title`/`body` the value is analyzed and must yield one token; on `_id` it is raw. Score is 1 times `boost` |
| `terms` | `{field: [values], boost?}` on `title`/`body` (each value analyzed to one token), `_id` (raw strings) or `attrs.<key>` (strings, numbers or bools typed like the stored value). Any value matches, score 1 times `boost`; an empty list matches nothing |
| `range` | `{field: {gt|gte|lt|lte, boost?}, boost?}` on `title`/`body` or `_id`. At least one bound; `"*"` is open; a bound on text is analyzed to one token. Score 1 times `boost`. An all-open range matches nothing |
| `range` on the timestamp field | `{gt|gte|lt|lte, format?, boost?}` with integer epoch-millisecond bounds; `format` may be `epoch_millis` or omitted. A string bound, a non-integer number or another format is 400 `parsing_exception`; an index without the timestamp contract is 501 `unsupported_operation_exception` naming `spock.timestamp-field` |
| `query_string` | `{query, analyze_wildcard?}` through the native query parser: field-scoped terms (`title:`, `body:`, `_id:`, `attrs.<key>:`), default fields `title` and `body`, boolean operators, parentheses, phrases and slop, phrase prefixes, boosts, `IN [...]` term sets, text ranges, `*` and query-time synonyms. A bare field that is not a schema field resolves to `attrs.<field>` when valid (non-empty, no `.`); schema fields and the configured timestamp win on collisions, explicit `attrs.<key>` addresses the attribute even on a collision, and a missing attribute matches nothing. OpenSearch-only: with `analyze_wildcard: true`, a whole query that is one unquoted trailing-prefix wildcard (`PREFIX*`, `body:PREFIX*`, `title:PREFIX*`) or prefix-equivalent regex (`/LITERAL.*/`, `body:/LITERAL.*/`, `title:/LITERAL.*/`; literal/prefix <=256 UTF-8 bytes, no regex metacharacters/`.` in literal, one analyzed token per searched field) expands over at most 1,000 matching dictionary entries across searched fields/segments, with exact totals/histograms and zero synchronous store reads; overflow rejects with 400 `illegal_argument_exception` naming limit/field/prefix before postings warm. Other wildcard/general regex/composed forms, `analyze_wildcard: false` with wildcard/regex, and wrong fields return 400 `illegal_argument_exception` before reads; `default_field` and `fields` are 400 `parsing_exception` |
| `term` | On `attrs.<key>` (a string, number or bool, typed like the stored value) or on `_id` (a string). Bare or as `{value, boost}` |
| `match_all` | Every document, score 1 |
| `bool` | `must`, `should`, `must_not` and `filter`, each an object or an array; optional `boost` and `minimum_should_match` |
| `exists`, `regexp`, `wildcard` | Parse, but always return 501 `unsupported_operation_exception` (see below) |
| `fuzzy` | Not part of the subset: returns 400 `parsing_exception` as an unknown query; use `fuzziness` on `match`/`multi_match` for the explicit fuzzy unsupported error |

In `query_string`, an all-negative clause (`error AND NOT timeout`, a leading negation under
`OR`, or pure `NOT timeout`) matches every document except the excluded matches by adding a
match-all arm that scores 1.0; a clause with a positive sibling (`error NOT timeout`,
`error -timeout`) keeps its normal score.

`match` and `multi_match` accept `fuzziness` and its related fuzzy options only to reject them with 501; see the errors below.

`bool` details:

- `filter` children never change a score: each is wrapped as a constant score of 0.
- A `bool` with only `must_not` clauses matches every other document with score 0.
- An empty `bool` matches every document with score 1.
- `minimum_should_match` accepts an integer or a percentage string. Default: 1 when only `should` clauses decide (no `must` or `filter`), else 0. Positive integers require that many `should` clauses; negative integers are offsets from the clause count; positive percentages are `floor(optional * percent / 100)`; negative percentages allow `floor(optional * abs(percent) / 100)` to be omitted. A resolved minimum above the number of `should` clauses matches nothing; a minimum of 0 with only `should` clauses still requires one, like the default. Conditional forms such as `"2<75%"` are rejected with 400 `parsing_exception`.
- `boost` multiplies the query score.

No per-request analyzer override is accepted: an `analyzer` key (like any other unknown option) is a 400 `parsing_exception`. The snapshot's resolved per-field analyzer is always used.

Attributes are the document's `url` and the keys of its `fields` (or, in a `_bulk` batch, every key other than `title`, `body` and `url`).

## Query-time synonyms

An index may record a query-time synonym dictionary in its Iceberg `spock.synonyms` property
(`synonyms-v1:<json>` with directional `rules` and symmetric `groups`). It is created with
library `Writer::create_index_with_synonyms` or CLI `spock create --synonyms <file>`, validated
against the index analyzers, and can be replaced with library `Writer::set_synonyms` without
reindexing; the HTTP server never writes, and readers pick a new dictionary up on refresh.
Creating an existing index with a different dictionary (including a plain `spock create`
without `--synonyms` when the index has one) is an error directing to `set_synonyms`, not
`AlreadyExists`.

- `match`, `match_phrase`, `match_phrase_prefix` and `multi_match` use the same rules and
  per-field analyzer normalization as native queries. Rules are matched against the analyzed
  token sequence (longest match, single pass, no recursive expansion), and multi-token
  alternatives preserve their analyzer offsets, including stop-word position gaps.
- A phrase expands into a disjunction (`DisjunctionMaxQuery`, tie-breaker 0) of its original
  path and paths where one matched span is replaced by an alternative: the highest-scoring
  path scores, and an intervening word is still rejected by a phrase path. A `match` expands
  slot by slot: the slot's alternatives are a `DisjunctionMaxQuery` and slots are `Should` for
  `operator: or` or `Must` for `operator: and`, so alternatives stay optional within a
  required slot.
- Expansion is bounded to 8 alternative paths per matched span and 16 paths per phrase, with
  deterministic truncation in rule order. Duplicate alternatives are deduplicated. An
  alternative that analyzes to no tokens on a field (for example a stop word removed there) is
  skipped on that field.
- `prefix`, `terms`, `range`, `term` and `attrs.<key>` stay exact single-token/raw lookups and
  are not synonym-expanded. Expanded terms are reported through `Query::query_terms` (with
  positions for phrase paths), so warming covers every expanded posting and position and the
  synchronous collect step makes no store request.

## Timestamps and Grafana queries

An index may name one timestamp field in its `spock.timestamp-field` property, set when it is created:

```sh
spock create --index checkout-logs --timestamp-field @timestamp
```

The field stores epoch milliseconds with millisecond precision in a fast column (not indexed or stored). Batch loading accepts the configured name as a top-level integer epoch-millisecond key in JSONL upserts and `_bulk` sources; the accepted range is `0..=9_223_372_036_854` (the value must fit a Tantivy `DateTime` in nanoseconds, the same bound the range parser and document construction enforce). On a contracted index the configured key is reserved in nested attributes (JSONL `fields` and a nested `fields` object in `_bulk`), with or without a top-level value, so it cannot impersonate the timestamp in `_source`; that and any out-of-range value fail the batch with the field name and line number, while direct library construction through `SpockSchema::document`/`build_segment` fails with `Error::Invalid` naming the field. A document without the key has no timestamp value. `spock info` reports the configured field.

An index created without the property keeps the old five-field schema and behavior unchanged: there is no migration, an existing index cannot gain the property in place, and a new index must be created to use it (the contract is immutable once set).

With the contract set, the Grafana request shape works:

```sh
curl -s localhost:9200/checkout-logs/_search -H 'content-type: application/json' -d '{
  "query": {"bool": {"filter": [
    {"range": {"@timestamp": {"format": "epoch_millis", "gte": 1797768000000, "lte": 1797768179999}}},
    {"query_string": {"analyze_wildcard": true, "query": "title:checkout AND body:timeout"}}
  ]}},
  "sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}],
  "docvalue_fields": ["@timestamp"],
  "fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}],
  "size": 500
}'
```

The range takes integer epoch-millisecond `gte`/`gt`/`lte`/`lt` bounds on the configured field; `format` may be `"epoch_millis"` or omitted. Bounds outside the representable epoch-millisecond range are rejected (400 `illegal_argument_exception`) at every conversion boundary, including direct library `Request` construction. `sort` accepts one entry on the configured field with `order: asc|desc` and an optional `unmapped_type` string, or the captured Grafana Raw Data two-entry shape `[{"@timestamp": {"order": "asc"|"desc", "unmapped_type": "boolean"}}, {"_doc": {"order": "asc"|"desc"}}]` with matching directions (`order` required on both, no `unmapped_type` on `_doc`). An empty array or any other sort combination is a 400 `parsing_exception` before any read; general multi-field sorting remains out of scope. A sorted search has `_score: null` and `max_score: null`. Single-field sort orders equal timestamps by ascending `DocAddress` (segment order, then doc id) in both directions and returns `sort: [<epoch_ms>]`. The two-entry shape breaks equal timestamps by the requested `_doc` direction using Spock's snapshot-local composite `_doc` ordinal (`sum(max_doc of preceding view-ordered segments) + doc_id`, using `max_doc` not live counts) and returns `sort: [<epoch_ms>, <_doc_ordinal>]`; the ordinal is meaningful only within one pinned snapshot and can change after refresh, merge, or segment reordering. Missing timestamps sort last in both directions (with `[null]` or `[null, <_doc_ordinal>]`), and two-entry missing-timestamp ties follow the requested `_doc` direction. Tie ordering for the two-entry shape happens in the top-k collector so `from`/`size` cutoffs stay correct through a tie group. `docvalue_fields` or `fields` adds `fields: {"@timestamp": ["2026-12-20T12:02:59.999Z"]}`, formatted as RFC3339 UTC with milliseconds. Validation against the contract is also applied to an empty index with no snapshot: wrong fields, uncontracted indexes and malformed requests get the same errors before and after the first load, while valid requests return 200 with empty hits.

`query_string` runs the native query parser and supports its syntax: field-scoped terms, default fields `title` and `body`, boolean operators (`AND`, `OR`, `NOT`, `+`, `-`), parentheses, phrases with slop, phrase prefixes, boosts, `IN [...]` term sets, text ranges, `*`, and query-time synonyms. OpenSearch adds a bounded trailing-prefix wildcard slice: with `analyze_wildcard: true`, the entire query may be one unquoted `PREFIX*`, `body:PREFIX*`, or `title:PREFIX*`. The prefix is at most 256 UTF-8 bytes, contains no other wildcard/regex/quote/boolean/group/boost syntax, and must analyze to one token per searched field under Spock's configured analyzers (`title` and `body` are analyzed text and lowercase; camelCase is not split). Warming enumerates each field/segment prefix dictionary asynchronously up to 1,000 matching entries across all searched fields and segments for the clause; exactly 1,000 is accepted and 1,001 rejects with 400 `illegal_argument_exception` naming the limit/field/prefix before any postings or range warm. Accepted requests return the full match set within the requested hit limit, exact totals/histogram counts, zero synchronous store reads, and zero requests/rounds on warm repeats. Existing grammar nodes stay on the native path: quoted phrase-prefixes anywhere in Boolean/grouped strings (`body:"running sh"* AND NOT body:shuttle`), ordinary quoted phrases containing literal punctuation (`?`, `*`), and stars inside `IN` sets or range bounds (`title:IN [w1 w2*]`, `title:[w* TO w9]`) are preserved. Only unquoted wildcard literal leaves are wildcard candidates. The same bounded pipeline accepts only the prefix-equivalent regex form `/LITERAL.*/`, `body:/LITERAL.*/`, or `title:/LITERAL.*/` with `analyze_wildcard: true`: `LITERAL` is <=256 UTF-8 bytes with no regex metacharacter or `.`, analyzes to one token per searched field, and maps to the identical contiguous prefix range/cap/overflow/zero-sync-read behavior; general regex forms and compositions return 400 `illegal_argument_exception` before reads. Other wildcard/general regex/composed forms, `analyze_wildcard: false` with wildcard/regex, and wrong fields return 400 `illegal_argument_exception` before reads; `default_field` and `fields` are rejected with 400 `parsing_exception`. General regex execution, camelCase subtoken splitting, and the `wildcard` query clause remain separate unsupported scopes. On Spock's analyzed corpus captured `/Http.*/` expects 10 hits/buckets `[5,2,3]` (body 7 `[2,2,3]`, title 5 `[4,1,0]`); the stock fixture's 8 hits reflect its keyword `title` mapping. Captured wildcard/regex fixtures and analyzer caveat are in `fixtures/grafana/README.md`.

In `query_string` only, a bare field name that is not a schema field resolves to the attribute `attrs.<field>` when `<field>` is non-empty and contains no `.`. Stock Grafana's Filter for value click on an attribute writes exactly this form: clicking `container` = `api` sends `query_string.query = container:"api"`, which matches the document's `attrs.container` value; the response `_source` remains flattened with top-level `"container": "api"`. Schema fields (`title`, `body`, `_id`, `attrs`, `_source`) and the configured timestamp win on collisions: a bare name always queries the schema field, and explicit `attrs.<key>` addresses the attribute even when `<key>` collides. A valid bare field naming an absent attribute matches nothing, and unknown dotted bare names keep the parser's field error. Explicit `attrs.<key>` keys must be non-empty and contain no `.`: `attrs.` and `attrs.a.b` return 400 `illegal_argument_exception` instead of running as raw JSON paths (the native parser is unchanged). Native queries and the CLI are unchanged, and the captured request and collision contract are pinned in `fixtures/grafana/README.md`.

## Aggregations

`aggs` and `aggregations` are aliases and answer one named top-level aggregation: a `date_histogram` on the configured timestamp field, or a `terms` group-by over one string attribute (see [Terms by attribute](#terms-by-attribute)). The count-panel request for the checkout corpus:

```sh
curl -s localhost:9200/checkout-logs/_search -H 'content-type: application/json' -d '{
  "query": {"bool": {"filter": [
    {"range": {"@timestamp": {"format": "epoch_millis", "gte": 1797768000000, "lte": 1797768179999}}},
    {"query_string": {"analyze_wildcard": true, "query": "title:checkout AND body:timeout"}}
  ]}},
  "aggs": {"2": {"date_histogram": {
    "field": "@timestamp",
    "interval": "60s",
    "min_doc_count": 0,
    "extended_bounds": {"min": 1797768000000, "max": 1797768179999},
    "format": "epoch_millis"
  }}},
  "size": 0
}'
```

returns:

```json
{
  "hits": {"total": {"value": 3, "relation": "eq"}, "max_score": null, "hits": []},
  "aggregations": {
    "2": {"buckets": [
      {"key_as_string": "1797768000000", "key": 1797768000000, "doc_count": 2},
      {"key_as_string": "1797768060000", "key": 1797768060000, "doc_count": 0},
      {"key_as_string": "1797768120000", "key": 1797768120000, "doc_count": 1}
    ]}
  }
}
```

The full response also carries `took`, `timed_out` and `_shards`.

| Option | Meaning |
|---|---|
| `field` | Required; must name the configured timestamp field, validated against the contract before any read (including on an empty index) |
| `interval` | Required; positive integer `N` plus `ms`, `s`, `m`, `h` or `d` (`500ms` is 500 ms, `1m` is `60s`; timestamp precision is milliseconds). Calendar intervals (`calendar_interval`, `w`/`M`/`quarter`/`y` units), sub-millisecond units (`us`, `ns`, `micros`, `nanos`), and long-form `millis`/`milliseconds` spellings are 400; a directly constructed `Request` with `interval_ms <= 0` is also a 400 `illegal_argument_exception` before grid arithmetic, on loaded and empty indexes |
| `min_doc_count` | Optional non-negative integer, default 0. With 0 every grid bucket of the expanded span is emitted, empty ones included; above 0 buckets with fewer matches are omitted |
| `extended_bounds` | Optional `{min, max}` integer epoch-millisecond values within the date bound (`min <= max`). Sets the requested bucket span; documents outside it are still counted in their own bucket and the final grid expands contiguously to cover them |
| `format` | Required, and only `"epoch_millis"`; each bucket's `key_as_string` is the integer millisecond string |

Buckets are grid-aligned epochs: a document with timestamp `ts` counts in bucket `floor(ts / interval) * interval`, so an event exactly on a minute boundary belongs to the later bucket and one exactly at the inclusive `max` lands in the last bucket. Without `extended_bounds`, the span is the tightest lower and upper timestamp range filter in guaranteed `must`/`filter` clauses (exclusive bounds narrowed by 1 ms; optional `should` clauses and `must_not` exclusions never narrow); if either side is missing the request is a 400 asking for `extended_bounds` or a bounded range. A request-derived span of more than 10,000 grid buckets is 400 `illegal_argument_exception` before any read; exactly 10,000 is accepted. The final grid is contiguous from the smaller of the requested and observed minimum keys through the larger of the requested and observed maximum keys: when `min_doc_count` is 0 every bucket in that expanded span is emitted (gaps zero-filled), observed counts are merged in, and `min_doc_count` filtering is applied last. The expanded span is cap-checked before expansion: if actual matches push it past 10,000 buckets, the request fails during execution with the same 400 `illegal_argument_exception`, and the collector's per-segment and merged key maps are bounded to 10,000 keys with an overflow flag.

The aggregation counts every matching live document (deletes applied) in the existing sync pass, reading the warmed timestamp fast column, so it adds no store request. It is independent of `size`: `size: 0` returns empty hits with `max_score: null` and the buckets, while `size > 0` returns the hit page and the same buckets even when more documents match than the page holds.

Unsupported date-histogram shapes are explicit 400s before any read: more than one named aggregation, nested aggregations, any other aggregation type, `calendar_interval`/`fixed_interval`, unknown options (including `time_zone`), duplicate `aggs`/`aggregations`, a non-configured or missing `field`, a missing or non-`epoch_millis` `format`, malformed `min_doc_count`/`extended_bounds`, and a `date_histogram` on an index without `spock.timestamp-field`.

### Terms by attribute

A top-level `terms` aggregation groups exact string attribute values for one attribute field. A bare name resolves like the OpenSearch bare-field path (schema fields and the configured timestamp win collisions; explicit `attrs.<key>` addresses the attribute even on collision); numeric/boolean attributes and built-in/non-attribute fields are rejected. Accepted keys are `field`, `size` (default 10), `min_doc_count` (default 1), and `order` (required, only `{"_key":"desc"}`), plus an optional single nested `date_histogram` using the same options and interval rules above.

Counts are exact over every matching live document and independent of hit `size` (`size: 0` returns empty hits plus buckets): buckets are ordered `_key` descending, carry `doc_count`, and the response includes `doc_count_error_upper_bound: 0` and exact `sum_other_doc_count` for eligible buckets beyond `size` (no truncation). With a nested histogram, each outer bucket carries the inner aggregation under its name (`2` in the captured service-breakdown): `worker` has `[2,1,0]`, `db` has `[0,1,0]`, and `api` has `[0,0,1]` over the three one-minute buckets. A terms-only capture is:

```json
{
  "aggregations": {
    "3": {
      "doc_count_error_upper_bound": 0,
      "sum_other_doc_count": 0,
      "buckets": [
        {"key": "worker", "doc_count": 3},
        {"key": "db", "doc_count": 1},
        {"key": "api", "doc_count": 1}
      ]
    }
  }
}
```

The terms aggregation uses the existing `attrs` JSON term dictionary and postings: dictionary enumeration, contiguous postings warming, the base query and the timestamp fast column are warmed asynchronously; blocking collection intersects the warmed postings with the live matching documents with zero synchronous store reads/rounds. Warm repeats make zero requests. Deterministic caps reject explicitly with 400 before reads or postings fetch: 10,000 distinct candidate string terms across segments (checked after dictionary enumeration, before postings warm), 10,000 requested/returned outer buckets, 10,000 total nested histogram buckets (planned pre-check before reads and expanded-grid recheck), and a request-wide 8 MiB cap on the actual attribute postings byte ranges summed across segments (checked before fetching any range, no partial fetch); accepted counts are never truncated. Unsupported shapes, options, orders, fields or nested/multiple combinations are 400 `parsing_exception`; over-cap or over-budget requests are 400 `illegal_argument_exception`. Existing `date_histogram` responses and the public Rust `Response.aggregations` type are unchanged.

## Field discovery and mapping

Discovery routes read the index schema and the `spock.timestamp-field` contract from table metadata, so they answer the same before and after an index has a snapshot. The server is bound to one namespace: `/{index}` resolves only the namespace's indexes, and `_cat/indices` lists only them. An unknown, wildcard, comma-separated, mixed or invalid index name is 404 `index_not_found_exception` (`no such index [<name>]`).

`GET /{index}/_mapping` returns the fixed text fields and the configured timestamp as a date; the timestamp property is absent on an index without the contract:

```sh
curl -s localhost:9200/checkout-logs/_mapping
```

```json
{
  "checkout-logs": {
    "mappings": {
      "properties": {
        "title": {"type": "text"},
        "body": {"type": "text"},
        "@timestamp": {"type": "date"}
      }
    }
  }
}
```

`GET /{index}/_field_caps?fields=...` returns the field capabilities that Save & test and the query editor consume. `fields` is required and non-empty: `*` returns every field, and a comma-separated list filters to the requested names (unknown names are omitted). A missing or empty `fields` is 400 `illegal_argument_exception` with reason `specified fields can't be null or empty`.

```sh
curl -s 'localhost:9200/checkout-logs/_field_caps?fields=*'
```

```json
{
  "indices": ["checkout-logs"],
  "fields": {
    "title": {"text": {"type": "text", "searchable": true, "aggregatable": false}},
    "body": {"text": {"type": "text", "searchable": true, "aggregatable": false}},
    "_id": {"keyword": {"type": "keyword", "searchable": true, "aggregatable": true}},
    "@timestamp": {"date": {"type": "date", "searchable": true, "aggregatable": true}}
  }
}
```

On an index without `spock.timestamp-field` the timestamp entry is absent; `title`, `body` and `_id` are always reported, including on an empty index.

`GET /_cat/indices` requires `format=json`. The optional `h` parameter is a comma-separated subset of `index,status,health,docs.count` (the default is all four, duplicates are collapsed; an unknown column is 400 `illegal_argument_exception` naming it and the supported columns). Rows are sorted by index name over the bound namespace. An empty namespace returns `[]`.

Only the strictly `h=index` projection (the `index` column alone) lists rows from the namespace listing without opening readers or reading index metadata:

```sh
curl -s 'localhost:9200/_cat/indices?format=json&h=index'
```

```json
[
  {"index": "broken-logs"},
  {"index": "checkout-logs"}
]
```

Any projection that includes `status`, `health`, or `docs.count` resolves each index independently with the same availability rule as the full row, so a status or health value never claims health without checking. Healthy rows report `status: "open"`, `health: "green"` (and `docs.count` as the live `View::num_docs()` decimal string when requested; deleted documents do not count). An index whose reader or metadata cannot be opened, or whose metadata refresh fails, reports `status: "unavailable"`, `health: "red"` (and `docs.count: null` when requested). Only requested columns are emitted, so `h=index,docs.count` yields `{"index": "broken-logs", "docs.count": null}`, and `h=index,status,health` reports the broken index as `unavailable`/`red`. Healthy indexes still appear and keep serving their routes; an unavailable row reflects the most recent root check and can persist until the next successful refresh check (it never reports a wrong count).

```sh
curl -s 'localhost:9200/_cat/indices?format=json&h=index,status,health,docs.count'
```

```json
[
  {"index": "broken-logs", "status": "unavailable", "health": "red", "docs.count": null},
  {"index": "checkout-logs", "status": "open", "health": "green", "docs.count": "7"}
]
```

`GET /{index}/_settings/{name}?flat_settings=true` serves the shard-count lookup for metric queries with a terms group-by. Only `index.number_of_shards` is available, and `flat_settings=true` is required:

```sh
curl -s 'localhost:9200/checkout-logs/_settings/index.number_of_shards?flat_settings=true'
```

```json
{
  "checkout-logs": {
    "settings": {
      "index.number_of_shards": "1"
    }
  }
}
```

Another setting name or a missing/non-true `flat_settings` is 400 `illegal_argument_exception`; a missing index is 404 `index_not_found_exception`.

## Multi-search

`POST /_msearch` runs NDJSON header/body pairs through the same search path as `_search` and returns one result per item in request order. A single trailing newline is allowed. A header accepts only `index` (required, one valid Spock index name), optional `ignore_unavailable` (boolean), and optional `search_type` (`"query_then_fetch"` only). A success and a missing-index item:

```sh
curl -s localhost:9200/_msearch -H 'content-type: application/x-ndjson' --data-binary $'{"index":"checkout-logs","ignore_unavailable":true,"search_type":"query_then_fetch"}\n{"query":{"match_all":{}},"size":0}\n{"index":"checkout-missing"}\n{}\n'
```

returns:

```json
{
  "took": 2,
  "responses": [
    {
      "took": 2,
      "timed_out": false,
      "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
      "hits": {"total": {"value": 7, "relation": "eq"}, "max_score": null, "hits": []},
      "status": 200
    },
    {
      "error": {
        "root_cause": [{"type": "index_not_found_exception", "reason": "no such index [checkout-missing]"}],
        "type": "index_not_found_exception",
        "reason": "no such index [checkout-missing]"
      },
      "status": 404
    }
  ]
}
```

- **Envelope**: an empty body, blank line, odd line count, non-UTF-8 body, or a header/body line that is not a JSON object is a whole-request 400 `parsing_exception` before any item runs.
- **Headers**: an unknown key, a non-string or empty `index`, a wildcard/comma/invalid index name, a non-boolean `ignore_unavailable`, or a `search_type` other than `query_then_fetch` is a per-item 400 `parsing_exception`. A valid header naming an index outside the namespace or an index with no root is a per-item 404 `index_not_found_exception`. A malformed item body is a per-item error with its own status (for example 400 `parsing_exception`); later items still run.
- **Items**: a success is the existing search `Response` plus `"status": 200`; a failure is the OpenSearch error JSON with its own `"status"`. Order is preserved. The outer response is HTTP 200 `{"took": <sum of successful items' took>, "responses": [...]}` even when some items failed. A batch pins one `View` per successfully opened index for the whole request: the first item that opens an index resolves its current snapshot, every later item naming that index searches the same snapshot regardless of `--refresh-ms`, and a warm same-index batch at `--refresh-ms 0` performs one root check for that index. Header, envelope and body parse, open, and search errors remain item-local (per-item status); a failed open is not cached, so a later item or request can retry it.
- **Query parameters**: the body parameters (`q`, `size`, `from`, `sort`, `_source`, `_source_includes`, `_source_excludes`, `track_total_hits`, `default_operator`) are 400 `illegal_argument_exception`; other query parameters such as `max_concurrent_shard_requests=5` are ignored.
- **Limits**: a request body larger than `--max-request-bytes` (default 1,048,576, 1 MiB) returns 413 `content_too_large_exception` before any index or storage read; more than `--max-msearch-items` (default 64) header/body pairs returns a whole-request 400 `illegal_argument_exception` naming the count and the limit before any item is parsed or executed. These whole-request rejections do not affect a later allowed query or batch.

## Grafana data source connection

Point Grafana's stock OpenSearch data source directly at `spock serve`; there is no plugin and no path prefix. With the pinned Grafana 13.4.1 and `grafana-opensearch-datasource` 2.34.9:

| Setting | Value |
|---|---|
| URL | `http://<spock-host>:<port>` — the `spock serve` base URL with no path prefix (default listen `127.0.0.1:9200`) |
| Index / database | `checkout-logs` — the named Spock index created with `spock create --index checkout-logs --timestamp-field @timestamp` |
| Time field | `@timestamp` (reported as type `date` by `_field_caps`) |
| Flavor | `opensearch` |
| Version | The value from Get Version / the root `version.number` (currently `0.1.0`, from `CARGO_PKG_VERSION`) |
| Log message field | `body` (optional) |

Provisioning example:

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

Save & test flow: Grafana calls `GET <url>/<index>/_field_caps?fields=*` for the configured index and passes when `@timestamp` appears with type `date`. Get Version calls `GET <url>/` and detects OpenSearch from `version.distribution`; field discovery reads `_field_caps` and `_mapping`, and the index picker reads `_cat/indices?format=json&h=index,status,health,docs.count`. Queries use `POST <url>/_msearch?max_concurrent_shard_requests=5` (the query parameter is ignored). An unknown, wildcard, mixed, or invalid index gets the OpenSearch-shaped 404 `index_not_found_exception`, which Save & test surfaces as a health error. The server exposes only its bound namespace, so indexes in other namespaces are not reachable through this data source. `bash engg/grafana/verify/verify.sh` exercises this direct connection with the pinned Grafana and data source versions.

## Response

```json
{
  "took": 12,
  "timed_out": false,
  "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
  "hits": {
    "total": {"value": 42, "relation": "eq"},
    "max_score": 7.31,
    "hits": [
      {"_index": "articles", "_id": "a1", "_score": 7.31,
       "_source": {"title": "Iceberg on S3", "body": "Tables without a catalog.", "url": "https://example.com/a1", "lang": "en"}}
    ]
  }
}
```

- `hits.total` is exact (`relation` is always `eq`): the search counts every match while it collects the top hits.
- `max_score` is the best score of the whole ranking, not of the page. It is `null` with `size: 0` and for a sorted search, where every hit's `_score` is also `null` and each hit carries `sort: [<epoch_ms>]`.
- `_source` is flattened to `{title, body, url?, ...fields, <timestamp>?}`, which is what a `_bulk` batch accepts. A search result can be loaded back as it is. A timestamp-less hit has `sort: [null]` and no timestamp in `_source`; a contracted index never accepts the configured key as a nested attribute.
- `_count` returns `{"count": N, "_shards": {...}}`. Its body may hold only `query`. `_doc/{id}` returns `_index`, `_id`, `found: true` and `_source`, or 404 `{"_index", "_id", "found": false}` when there is no such document.

## Errors

Errors have the OpenSearch shape:

```json
{
  "error": {
    "root_cause": [{"type": "parsing_exception", "reason": "unknown query [nonsense]; supported: match, match_phrase, match_phrase_prefix, multi_match, match_all, term, terms, range, prefix, bool, exists, regexp, wildcard"}],
    "type": "parsing_exception",
    "reason": "unknown query [nonsense]; supported: match, match_phrase, match_phrase_prefix, multi_match, match_all, term, terms, range, prefix, bool, exists, regexp, wildcard"
  },
  "status": 400
}
```

| Status | Type | When |
|---|---|---|
| 400 | `parsing_exception` | An unknown clause or key (top level or inside a clause), an unsupported field, a wrong type, an empty or multi-bound range, or a malformed `minimum_should_match` |
| 400 | `parsing_exception` | An aggregation shape outside one supported aggregation (one `date_histogram`, or one string-attribute `terms` with optional one nested `date_histogram`; multiple or other nested aggregations, another type/option/order, numeric or boolean terms, built-in/non-attribute terms, calendar or sub-millisecond or long-form millisecond or malformed interval, missing or non-`epoch_millis` `format`, another field, malformed `extended_bounds`/`min_doc_count`, unknown option), a `date_histogram` without `extended_bounds` on a query lacking both sides of a timestamp range in guaranteed `must`/`filter` clauses, `query_string` with `default_field` or `fields`, a `sort`/`docvalue_fields`/`fields` entry naming another field or using another format, a non-epoch timestamp `range` format or string bound, or any timestamp-contract key (including `aggs`) on an index without `spock.timestamp-field` |
| 400 | `parsing_exception` | A malformed `_msearch` envelope (empty body, blank line, odd line count, non-UTF-8 body, or a non-object line) for the whole request; a per-item bad header (unknown key, non-string index, wildcard/comma/invalid index name, non-boolean `ignore_unavailable`, or a `search_type` other than `query_then_fetch`) or a malformed item body |
| 400 | `illegal_argument_exception` | `from + size` over 1,000, a negative `from` or `size`, a negative boost or slop, `max_expansions: 0`, a text clause value that analyzes to the wrong number of tokens (more than one, or none for a range/terms bound), a wildcard or general/unsupported regex in `query_string` text outside the bounded whole-query trailing-prefix/prefix-equivalent-regex slices (or `analyze_wildcard: false` with either, invalid/over-256-byte/multi-token prefix/literal, or >1,000 matching dictionary entries across fields/segments), an empty or dotted attribute key in `query_string` `attrs.<key>`, a negative `min_doc_count`, an out-of-range or misordered `extended_bounds`, a non-positive direct-construction `interval_ms`, an aggregation whose requested or match-expanded grid spans more than 10,000 buckets, more than 10,000 distinct candidate terms or 10,000 outer/nested terms buckets, a terms request whose summed attribute postings byte ranges exceed 8 MiB, a timestamp range bound outside the representable epoch-millisecond range, `_field_caps` with missing or empty `fields`, `_cat/indices` without `format=json` or with an unknown `h` column, or `_settings` with another setting name or without `flat_settings=true` |
| 400 | `illegal_argument_exception` | A query-string parameter the body carries (`q`, `size`, `from`, `sort`, `_source`, `_source_includes`, `_source_excludes`, `track_total_hits`, `default_operator`) on `_search`, `_count` or `_msearch`; put it in the body. Also `_msearch` with more header/body pairs than `--max-msearch-items` (default 64), rejected before any item is parsed or executed |
| 404 | `index_not_found_exception` | No such index in the server's namespace, or a missing, wildcard, comma-separated, mixed or invalid index name (on index routes, and per item in `_msearch` for a valid missing index) |
| 413 | `content_too_large_exception` | A request body larger than `--max-request-bytes` (default 1,048,576), rejected before any index or storage read |
| 404 | `no_handler_found_exception` | Any route outside the table above |
| 405 | `method_not_allowed_exception` | A known route with the wrong method; the `Allow` header lists the right ones |

On the CLI, `spock query --dsl <file>` (`-` reads stdin) prints the `_search` response, and exits with code 2 when the file is not a valid request.

## What is not supported

No writes over HTTP (use `spock load`), no `update`, and only one supported aggregation: a single `date_histogram` or the string-attribute `terms` slice with `_key: desc` and an optional single nested `date_histogram` (numeric/boolean terms, other orders, general multi-field aggregations, multiple/nested beyond that, and other aggregation types are refused). Sorting is limited to one timestamp field or the captured Raw Data timestamp + `_doc` same-direction shape; general multi-field sorting is not supported. No highlighting or snippets. The server exposes only its bound namespace, and only the routes in the table above: PPL (`_plugins/_ppl`), alerting, ingestion over the HTTP API, and wildcard or mixed-index queries (including wildcard, comma-separated or mixed index names in `_msearch` headers) are follow-up or unsupported scope and are refused with the errors above rather than approximated. `exists`, fuzzy matching (`fuzziness` on `match`/`multi_match`; the standalone `fuzzy` query is an unknown query), `regexp`, the `wildcard` query clause (the bounded `query_string` trailing-prefix wildcard and prefix-equivalent `/LITERAL.*/` slices are the exceptions), general regex `/.../` in `query_string`, ranges or prefixes on `attrs`, and conditional `minimum_should_match` expressions (`"2<75%"`) are refused with the errors above rather than approximated. Two OpenSearch options are narrower on purpose: `match_phrase_prefix` accepts only `{query, max_expansions, boost}` (OpenSearch also allows `slop` and `zero_terms_query` there; both are a 400 here), and per-request `analyzer` overrides are not supported — analysis always comes from the index's configured analyzer. The stock OpenSearch 3.10.1 capture in `fixtures/grafana/` remains the compatibility reference; the deployed integration is Grafana connecting directly to `spock serve` with no plugin or path prefix.
