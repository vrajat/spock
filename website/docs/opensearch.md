# OpenSearch API

spock answers a small, read-only subset of the OpenSearch REST API so that familiar examples work. It is not a compatible implementation.

!!! warning "Proof of concept"
    The query translation is in the library (`query --dsl` on the CLI, `Reader::search_dsl` in Rust). The HTTP server is `spock serve`, built with the `server` feature. Anything outside the subset is refused rather than approximated.

## Namespace binding

A server is bound to one namespace, and one spock index in it is one OpenSearch index.

```sh
spock serve --root s3://my-bucket/indexes --namespace docs
```

Flags: `--listen` (default `127.0.0.1:9200`), `--refresh-ms`, `--cache-mib` (memory of the segments cache that every index shares, default 256), `--cache-dir <dir>` (disk tier; without it the caches are memory-only; its `segments/` and `metadata/` subdirectories are wiped at startup if they were written with another block size or capacity, so changing `--cache-disk-mib` or `--cache-metadata-disk-mib` restarts that cache cold) with `--cache-disk-mib` (segments disk, default 1024), `--cache-metadata-mib` (metadata cache memory, default 32) and `--cache-metadata-disk-mib` (default 256), `--first-read <bytes>`.

- `/{index}` resolves inside the namespace. An index outside it is 404.
- Indexes open lazily on first use. The first request after `--refresh-ms` (default 1000; 0 checks on every request) re-reads `root.json` and moves the index to the new head, so a server sees new batches without a restart. A request in flight finishes on the snapshot it started on.
- The server never writes. Load batches with `spock load`.
- It is built only with the `server` feature. Without it, the build pulls in no HTTP server.

The examples below assume the server listens on `localhost:9200` and the namespace has an index named `articles`.

## Routes

| Route | Does |
|---|---|
| `GET /` | Cluster-info response with a version block |
| `GET`, `POST /{index}/_search` | Run a query |
| `GET`, `POST /{index}/_count` | Count the matching documents |
| `GET /{index}/_doc/{id}` | Get a document by id |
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

## Request

```json
{"query": {...}, "from": 0, "size": 10, "_source": true}
```

| Key | Meaning |
|---|---|
| `query` | One of the clauses below. No `query` means `match_all` |
| `from`, `size` | Page. `size` defaults to 10. `from + size` must be at most 1,000; a larger or negative value is 400 `illegal_argument_exception` |
| `_source` | `false` leaves the document out of each hit |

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
| `term` | On `attrs.<key>` (a string, number or bool, typed like the stored value) or on `_id` (a string). Bare or as `{value, boost}` |
| `match_all` | Every document, score 1 |
| `bool` | `must`, `should`, `must_not` and `filter`, each an object or an array; optional `boost` and `minimum_should_match` |
| `exists`, `regexp`, `wildcard` | Parse, but always return 501 `unsupported_operation_exception` (see below) |
| `fuzzy` | Not part of the subset: returns 400 `parsing_exception` as an unknown query; use `fuzziness` on `match`/`multi_match` for the explicit fuzzy unsupported error |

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
- `max_score` is the best score of the whole ranking, not of the page. It is `null` with `size: 0`.
- `_source` is flattened to `{title, body, url?, ...fields}`, which is what a `_bulk` batch accepts. A search result can be loaded back as it is.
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
| 400 | `illegal_argument_exception` | `from + size` over 1,000, a negative `from` or `size`, a negative boost or slop, `max_expansions: 0`, or a text clause value that analyzes to the wrong number of tokens (more than one, or none for a range/terms bound) |
| 501 | `unsupported_operation_exception` | A clause that parses but cannot be executed on cold object storage: `exists`, `fuzziness` on `match`/`multi_match`, `regexp`, `wildcard`, `range` on `attrs.<key>`, and `prefix` on `attrs.<key>` |
| 400 | `illegal_argument_exception` | A query-string parameter the body carries (`q`, `size`, `from`, `sort`, `_source`, `_source_includes`, `_source_excludes`, `track_total_hits`, `default_operator`); put it in the body |
| 404 | `index_not_found_exception` | No such index in the server's namespace, or a name that is not a valid index name |
| 404 | `no_handler_found_exception` | Any route outside the table above |
| 405 | `method_not_allowed_exception` | A known route with the wrong method; the `Allow` header lists the right ones |

On the CLI, `spock query --dsl <file>` (`-` reads stdin) prints the `_search` response, and exits with code 2 when the file is not a valid request.

## What is not supported

No writes over HTTP (use `spock load`), no `update`, no aggregations, highlighting or snippets. `exists`, fuzzy matching (`fuzziness` on `match`/`multi_match`; the standalone `fuzzy` query is an unknown query), `regexp`, `wildcard`, ranges or prefixes on `attrs`, and conditional `minimum_should_match` expressions (`"2<75%"`) are refused with the errors above rather than approximated. Two OpenSearch options are narrower on purpose: `match_phrase_prefix` accepts only `{query, max_expansions, boost}` (OpenSearch also allows `slop` and `zero_terms_query` there; both are a 400 here), and per-request `analyzer` overrides are not supported — analysis always comes from the index's configured analyzer.
