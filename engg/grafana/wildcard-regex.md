# Grafana wildcard and regex capture and first-slice scope (#31 item, #43)

Grafana's Lucene logs pane accepts an unquoted trailing-star wildcard (`Http*`)
and a slash-delimited regex (`/Http.*/`). Stock Grafana 13.4.1 with
`grafana-opensearch-datasource` 2.34.9 sends both to OpenSearch as the same
`query_string` clause with `analyze_wildcard: true`; the stock OpenSearch
3.10.1 reference answers both with the same eight hits on a mixed-case,
camelCase and lowercase corpus. Before #43 Spock rejected both forms (wildcard
text as a 400 `illegal_argument_exception` from the native parser's
single-word-wildcard guard, regex as a 400 from the default-disabled regex
parser). This note pins the captured request/response bytes and the bounded
trailing-prefix wildcard first slice that reuses the existing async term-range
warm path, and the #47 prefix-equivalent regex slice (`/LITERAL.*/`) that
reuses the same plan and warm path; general regex and camelCase analysis stay
separate.

The product lead approved this first slice on #31 (comment 984) and directed
rebase/integration after PR #44 (terms aggregation and the
`Request`/`HttpSearchRequest` split) merged (#31 comment 1011). The disjoint
production module and its inline unit tests landed in `src/query/wildcard.rs`
for #43; shared query wiring, tests, verify checks and doc/status updates are
integrated on `wildcard-regex` after #42/#45. See
[Integration status](#integration-status) for the implemented wiring,
Spock-specific expected outputs and verification evidence.

## Reproduction

The stack is shared across capture work, so serialize every Docker stack
command under the same flock:

```sh
flock /tmp/spock-grafana-stack.lock bash -lc '
cd engg/grafana/stack
./run.sh
./drive_wildcard.sh
python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
docker compose down
'
```

`drive_wildcard.sh` seeds its own index `wildcard-logs` (idempotent delete,
PUT mapping, `_bulk`, refresh, count check), creates the transient API data
source `spock-wildcard` (file-provisioned data sources are read-only), resets
the capture log, and drives two fixed `POST /api/ds/query` flows with the
target models in `engg/grafana/stack/seed/wildcard-http-star-target.json` and
`wildcard-regex-http-dot-star-target.json`. `drive_wildcard.py` asserts the
Grafana logs frames and the exact captured request and response before
sanitizing. The two new fixtures are additive; all 27 existing JSON fixtures
(28 tracked files including the fixture README) were verified byte-identical
after regeneration.

On this host the very first cold Grafana start after `compose down` spent
about five minutes in SQLite migrations and exceeded `./run.sh`'s 300 s health
wait; the already-migrated stack became healthy and both driven runs above
then passed and regenerated identical fixtures.

## Corpus (`wildcard-logs`)

`seed/wildcard-mapping.json` maps `@timestamp` as `date`; `id`, `title`,
`service` as `keyword`; and `body` as `text` (stock OpenSearch's standard
analyzer, lowercase at index time). `seed/wildcard-seed.ndjson` indexes twelve
documents inside the fixed range
`2026-12-20T12:00:00.000Z`–`2026-12-20T12:02:59.999Z` (epoch
`1797768000000`–`1797768179999`):

| id | timestamp | title | body | `Http*` / `/Http.*/` |
|---|---:|---|---|---|
| `http-lower` | `1797768000000` | `HttpService` | `http request handled` | match (body lowercase `http`; title keyword starts `Http`) |
| `other` | `1797768005000` | `Other` | `database connection timeout` | no |
| `http-title-only` | `1797768020000` | `HttpOnly` | `control record starting here` | match (keyword title starts `Http`) |
| `http-title-lower-only` | `1797768025000` | `httpOnly` | `control record lower title` | no (keyword title starts lowercase `http`) |
| `http-camel` | `1797768030000` | `Service` | `HttpClient opened a connection` | match (`httpclient`) |
| `http-title-upper-only` | `1797768050000` | `HTTP` | `control record upper title` | no (`HTTP` does not start `Http` on the keyword field) |
| `http-upper` | `1797768060000` | `HTTP` | `HTTP request retried` | match (body `http`) |
| `http-standalone` | `1797768090000` | `Service` | `Http response completed` | match (`http`) |
| `https-lower` | `1797768120000` | `Service` | `https endpoint exposed` | match (`https` starts with `http`) |
| `myhttp-camel` | `1797768150000` | `Service` | `MyHttpClient wrapper in use` | no (`myhttpclient`) |
| `http-split` | `1797768170000` | `Service` | `Http.Client and Http-Server names` | match (`http.client`, `http`) |
| `httpclient-lower` | `1797768179999` | `Service` | `httpclient raw token` | match (`httpclient`) |

## Captured flows

Fixtures: `fixtures/grafana/wildcard-http-star.json` (`Http*`) and
`fixtures/grafana/wildcard-regex-http-dot-star.json` (`/Http.*/`). Each is one
exchange.

Both flows are a single `POST /_msearch?max_concurrent_shard_requests=5` with
`content-type: application/x-ndjson` and `user-agent: Grafana`. The NDJSON
header is:

```json
{"ignore_unavailable":true,"index":"wildcard-logs","search_type":"query_then_fetch"}
```

The body is identical between the two flows except for the `query_string`
value:

```json
{
  "aggs": {"1": {"date_histogram": {
    "field": "@timestamp", "interval": "1m", "min_doc_count": 0,
    "extended_bounds": {"min": 1797768000000, "max": 1797768179999},
    "format": "epoch_millis"
  }}},
  "docvalue_fields": ["@timestamp"],
  "fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}],
  "query": {"bool": {"filter": [
    {"range": {"@timestamp": {
      "format": "epoch_millis", "gte": 1797768000000, "lte": 1797768179999
    }}},
    {"query_string": {"analyze_wildcard": true, "query": "Http*"}}
  ]}},
  "size": 500,
  "sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}]
}
```

`query` is `"Http*"` in `wildcard-http-star` and `"/Http.*/"` in
`wildcard-regex-http-dot-star`. Stock Grafana emitted both verbatim as Lucene
pane text (`queryType: "lucene"`, `luceneQueryType: ""`, logs metric size
500); it rejected neither client-side. The histogram interval is Grafana's
resolved `1m` (target `intervalMs: 60000`, `maxDataPoints: 1000`), not an
explicit request interval.

Both stock responses are `200` and identical:

- `hits.total`: `{"value": 8, "relation": "eq"}`, `max_score: null`.
- Hit `_id`s, newest first:
  `httpclient-lower`, `http-split`, `https-lower`, `http-standalone`,
  `http-upper`, `http-camel`, `http-title-only`, `http-lower`.
- Each hit is a flattened `_source` document with `_score: null`,
  `fields.@timestamp` as an RFC3339 string (`2026-12-20T12:02:59.999Z` down to
  `2026-12-20T12:00:00.000Z`) and `sort: [epoch_ms]`.
- `aggregations.1.buckets`: `1797768000000` count `3`, `1797768060000` count
  `2`, `1797768120000` count `3` (keys and `key_as_string` ascending).

The four excluded corpus docs are `other`, `http-title-lower-only`,
`http-title-upper-only` and `myhttp-camel`.

## Analyzer and tokenization observations

Measured against the pinned stock reference (`_analyze` and direct
`query_string` probes on `wildcard-logs`):

- `body` uses the stock standard analyzer: tokens are lowercased and split on
  hyphens, but camelCase and dots are not split. `_analyze body` yields
  `httpclient` for `HttpClient`, `myhttpclient` for `MyHttpClient`, `http.client`
  for `Http.Client`, and `http` / `server` for `Http-Server`.
- With `analyze_wildcard: true`, a wildcard or regex term is analyzed per
  field before matching: `body:Http*` matches the seven body tokens starting
  `http` (`http`, `httpclient`, `http.client`, `https`, ...). `Http*` is a
  token-prefix match, not a word match: `https` matches because it starts with
  `http`; `HttpClient` matches because its lowercased token is `httpclient`;
  `MyHttpClient` does not match because its token is `myhttpclient`.
- The keyword field `title` preserves case: `title:Http*` matches the two
  titles starting exactly `Http` (`HttpService`, `HttpOnly`); `title:http*`
  matches only `httpOnly` (`http-title-lower-only`). The control titles
  `httpOnly` and `HTTP` therefore do not match `Http*`, while `HttpOnly` does.
- The unfielded query searches all mapped fields in stock OpenSearch, so the
  eight hits are the union of the seven `body` matches and the two `title`
  keyword matches (`http-lower` is in both).
- `/Http.*/` and `body:/Http.*/` produced the same eight/two/seven counts as
  `Http*` on this corpus; the stock reference matched the regex against the
  same lowercased text tokens and case-sensitive keyword prefix. This capture
  does not establish general regex semantics beyond the pinned request.
- **Spock schema caveat:** Spock's built-in `title` and `body` are analyzed
  text fields (default simple tokenizer + lowercase), not keyword fields. On
  Spock, an unfielded or `title:` wildcard would lowercase `HttpOnly`/`HTTP`
  as well and can therefore match the title-only control docs that stock's
  keyword `title` excludes. The fixture is the stock reference bytes; future
  production tests must assert Spock's behavior on Spock's own schema (or
  document the mapping difference) rather than assume the stock field
  analyzers.

## First-slice design: bounded trailing-prefix wildcard (`Http*`)

### Accepted input

The first production slice accepts only a single trailing-prefix wildcard term
as the entire `query_string.query` (case preserved as written, analyzed by the
target field's configured analyzer):

- query text is `PREFIX*` (unfielded, applying to Spock's default text fields
  `title` and `body`), `body:PREFIX*`, or `title:PREFIX*`;
- `PREFIX` is non-empty, at most **256 UTF-8 bytes**, and contains no `*`,
  `?`, `/`, quotes, backslash, whitespace, `:`, parentheses or range/set
  punctuation;
- `analyze_wildcard` must be `true` when a wildcard term is present (`false`
  with a wildcard is rejected; `false` on queries without wildcards remains
  accepted as today);
- the prefix analyzes to exactly one token under every searched field's
  configured analyzer (the field analyzer lowercases it, matching stock
  `analyze_wildcard: true`);
- matches every term in that field's term dictionary whose token starts with
  the analyzed prefix, across all segments, with no 50-term phrase-prefix
  truncation. Unfielded is the disjunction of `title` and `body`.

Existing grammar nodes stay unchanged: `*` match-all and its compositions,
`field:*` exists, quoted phrase-prefix literals (`"two words"*`, including
inside boolean/grouped query strings), ordinary quoted phrases containing
literal punctuation (`?`, `*`, punctuation), and wildcard characters inside
`IN [...]`/`[...]`/`{...}` set/range bounds. This slice adds only the unquoted
single trailing-star literal; unquoted wildcard literals combined with boolean
operators, boosts, parentheses, negation or other clauses remain rejected.

### Rejected input (explicit and before storage reads)

All rejections use the existing OpenSearch 400 `illegal_argument_exception`
error shape (except existing `field:*` exists/501 and enabled-regex/501 paths,
which stay as today) and happen before any store read:

- non-trailing, leading, middle or multiple wildcards: `*Http`, `H*ttp`,
  `Http*Service`, `Http**`, `H?ttp`;
- unquoted wildcard with multiple words or composed clauses (`Http* Service`,
  `Http* AND error`); quoted phrases (`"Http*"`, `body:"what?"`) and quoted
  phrase prefixes (`"two words"*`; `"Http"*` stays on the native parser path)
  keep their existing unchanged behavior;
- regex forms `/Http.*/`, `body:/Http.*/` — the #43 first slice rejected regex
  execution; the #47 prefix-equivalent slice now accepts only the single
  `/LITERAL.*/` form (see [Prefix-equivalent regex](#prefix-equivalent-regex-47)),
  while general regex forms stay rejected as 400;
- wildcard on `_id`, `attrs.<key>`, the configured timestamp or any unknown
  field; `attrs.<key>` remains raw/exact and is not expanded; `field:*` exists
  stays rejected as today;
- `analyze_wildcard: false` with a wildcard;
- prefix longer than the byte cap, empty prefix, or a prefix that analyzes to
  not-exactly-one token on a searched field;
- any boolean/negation/boost/group composition containing an unquoted wildcard
  in this slice; quoted phrase-prefix compositions stay on the existing native
  path; wildcards are not synonym-expanded.

### Bounded expansion and deterministic overflow

Syntax, field, length, `analyze_wildcard` and token-count rejections happen
before any storage read. The dictionary cardinality cap is enforced after
asynchronous dictionary enumeration and before any postings are warmed:

- **`MAX_WILDCARD_PREFIX_TERMS = 1_000`** matching dictionary term entries,
  summed over all searched fields and segments for the clause. This is the
  product-approved value (#31 comment 984), chosen in the same order of
  magnitude as `MAX_K = 1_000`. No separate wildcard benchmark measurement was
  added in this slice; the existing terms benchmark
  (`engg/grafana/terms-bench.md`) measures the attribute-terms postings cap,
  not this prefix-term cap, so a dedicated MinIO/latency-proxy run can refine
  the value later if needed.
- The warm phase enumerates the `prefix_bounds` range from each field's term
  dictionary asynchronously, stopping at cap + 1. If more than the cap match,
  the request fails with an explicit 400 `illegal_argument_exception` naming
  the limit, field and prefix; no postings are read, no partial hits are
  returned, and the outcome is deterministic for the snapshot. No silent
  truncation: unlike `PHRASE_PREFIX_MAX_EXPANSIONS` (50, matching Tantivy's
  `PhrasePrefixQuery` scorer cap), all wildcard matches must be counted or the
  request refused.
- If within the cap, warm only the admitted postings (and no positions; these
  are term matches, not phrases) in the async warm phase. An overflow after a
  dictionary read is allowed to have read dictionaries, but never postings;
  validation failures read nothing.

### Reusing the existing async term-range warm path

No new index format, schema field, analyzer, or synchronous read path is
introduced. The slice composes with the existing pieces in
`src/query/search.rs` and `src/query/opensearch.rs`:

- `SnapshotSearcher::parse_query_string_opensearch` is the `query_string`
  entry point; it parses the Lucene AST and returns `(Box<dyn Query>,
  Vec<RangeWarm>)` through `parse_query_string_with_resolution` and
  `collect_warm_ranges`. The new wildcard parse/validation (single literal,
  field checks, prefix analysis, bounds, `MAX_WILDCARD_PREFIX_TERMS`) runs
  there before translation returns a query.
- `prefix_bounds(field, &prefix_term)` computes the exact half-open term range
  `[prefix, prefix_end)` already used by `Clause::Prefix` and phrase prefixes.
  The query is a range/term-set over those bounds, wrapped with
  `planned_query(query, ranges, fast_fields)` into `SpockQuery`, whose
  `ranges: Vec<RangeWarm>` carries the expansion plan.
- `SnapshotSearcher::warm_with` (called by `warm` and the OpenSearch search
  path) reads the `RangeWarm` list from `SpockQuery`, opens inverted slices
  asynchronously, and warms terms/ranges under `Counters::count_rounds`.
  Expansion must be extended into two explicit async steps: (1) bounded
  dictionary enumeration and overflow check, (2) postings warm
  (`warm_postings_range` / `warm_postings`, positions false). `warm_postings_range`
  alone is not the overflow check: its `limit` only bounds the dictionary
  stream and silently stops enumerating, while the scorer's range expansion
  can still match all terms.
- The warm/collect invariant is preserved: `Warmed::collect`/`collect_top`
  remain synchronous and perform zero store reads and zero read rounds; cold
  execution reads only in the counted async warm rounds, and warm repeat
  queries read nothing. Expansion queries keep the existing expansion round
  accounting (dictionary enumeration plus postings warm) rather than adding a
  sync-step read.
- `Clause::Prefix` and existing phrase-prefix/range warming stay unchanged;
  this slice adds the query-string wildcard form on top of the same bounds and
  `RangeWarm`/`SpockQuery` mechanism.

### Separate scopes

- **Regex (`/Http.*/`):** stock accepts it, and the capture pins its exact
  request and response. The #43 slice rejected all regex on the `query_string`
  path; the #47 prefix-equivalent slice now accepts the captured
  `/LITERAL.*/` form through the same prefix bounds and bounded enumeration.
  General regexes need automaton expansion and a separate bounded design; do
  not approximate arbitrary regexes with prefix matching.
- **CamelCase analysis:** no tokenizer or analyzer change is part of this
  slice. Stock's analyzer matches `HttpClient` because the lowercased token
  starts with `http`, and does not match `MyHttpClient` because its token is
  `myhttpclient`; the prefix design reproduces that with existing analyzers.
  Splitting camelCase words, searching subtokens (`Http` inside `MyHttpClient`),
  or adding keyword/case-sensitive fields would require analyzer/index-format
  changes and a reindex, and remains a separate design.
- **Title mapping difference:** Spock's analyzed `title` is kept as-is; no
  keyword `title` migration is proposed here. Tests should pin Spock's schema
  behavior and keep the stock fixture as the compatibility reference.

### Production API mapping and shared wiring

The production module is `src/query/wildcard.rs` (exported from
`src/query/mod.rs` and wired into `query_string` translation and the snapshot
warm path):

- **Parser/validation entry points:** `classify_query_string(query,
  analyze_wildcard) -> Result<WildcardQueryOutcome, OsError>` classifies
  without storage reads by parsing `query_grammar::parse_query` and walking
  `UserInputAst`/`UserInputLeaf` nodes: quoted phrase-prefix literals
  (including inside boolean/grouped strings), ordinary quoted phrases with
  literal punctuation, `Set`/`Range` leaves, and `All`/`Exists` forms route
  unchanged; only unquoted `Literal` leaves containing `*`/`?` are wildcard
  candidates. `parse_query_string_wildcard(index, fields, query,
  analyze_wildcard) -> Result<Option<WildcardPlan>, OsError>` accepts only the
  single allowed trailing-prefix form `PREFIX*`, `body:PREFIX*` or
  `title:PREFIX*` as the whole query with `analyze_wildcard: true`, otherwise
  returns `None` for the existing parser path or a 400
  `illegal_argument_exception`.
- **Plan/query:** `WildcardPlan` holds the raw prefix and `PrefixTarget`
  analyzed token plus exact `prefix_bounds` ranges; `build_query()` emits a
  `RangeQuery` per target (unfielded is the `title` + `body` `BooleanQuery`
  `Should` union) and `into_query()` wraps it in `WildcardQuery` while the
  plan is carried alongside the translated query.
- **Warm path:** `prepare_wildcard_expansion(searcher, plan)` opens inverted
  readers and enumerates the exact dictionary ranges asynchronously up to
  `MAX_WILDCARD_PREFIX_TERMS + 1`, returning `WildcardWarmError::Overflow`
  (400 `illegal_argument_exception` naming limit, field and prefix) before any
  postings read; `warm_wildcard_postings(&expansion)` warms only admitted
  ranges with positions off, and `warm_wildcard_prefix` combines both.
  `WildcardWarmError::into_os_error` preserves the 400 shape while storage
  errors convert through the existing crate mapping; `into_library_error`
  maps overflow to `Error::Invalid` (which `OsError::from` maps to 400
  `illegal_argument_exception` for both `_search` and `_msearch`).
- **Constants preserved:** `MAX_WILDCARD_PREFIX_TERMS = 1_000`,
  `MAX_WILDCARD_PREFIX_BYTES = 256`.
- **Dependencies:** the module uses existing `prefix_bounds`
  (`src/query/search.rs`), `analyzed_tokens` (`src/query/synonyms.rs`),
  `SpockSchema`, `OsError` and `storage::spawn_blocking`; its 8 inline unit
  tests pass.
- **`HttpSearchRequest`/`Request` split:** no wildcard API change is required.
  The wildcard module is parser/translation-level and consumes only the raw
  `query_string` string plus `analyze_wildcard` and the snapshot index/fields;
  it does not depend on `Request` or `HttpSearchRequest`. The additive HTTP
  wrapper in `src/query/opensearch.rs` leaves `Clause::QueryString` intact.

Shared wiring implemented on `wildcard-regex` after #42/#45:

1. **Module export:** `pub mod wildcard;` in `src/query/mod.rs`.
2. **`query_string` translation:** in `src/query/opensearch.rs`,
   `Clause::QueryString { query, analyze_wildcard }` calls
   `parse_query_string_wildcard(s.index(), s.fields(), query, *analyze_wildcard)`
   before the existing parser, uses `plan.into_query()` on `Some`, and leaves
   `None` on the existing `parse_query_string_opensearch` path. Translation
   carries `Vec<WildcardPlan>` through nested `bool`/`filter` clauses via
   `planned_query_with_wildcards`; existing `planned_query` calls and rounds
   are preserved.
3. **Search warm integration:** `SpockQuery` carries `wildcards`;
   `SnapshotSearcher::warm_with` runs `prepare_wildcard_expansion` in an
   explicit `Counters::count_rounds` dictionary round before exact-term,
   range or wildcard postings warming. Overflow returns a 400 before any
   postings/range fetch (no partial fetch). Within the cap,
   `warm_wildcard_postings` (positions false) joins the final counted warm
   round alongside existing exact/range/fast-field warming. The synchronous
   collect step reads nothing and warm repeats make zero requests/rounds.
   `RangeWarm`/`warm_postings_range` is not used as the overflow check.
4. **Preserved paths:** existing `*` match-all (including standalone `*`
   compositions such as `* AND NOT timeout`), `field:*` exists, quoted
   phrase-prefix (including composed/grouped forms such as
   `body:"running sh"* AND NOT body:shuttle`), ordinary quoted phrases with
   literal punctuation (`body:"what?"`, `body:"Http*"`), and existing syntax
   with wildcard characters inside `IN [...]` sets or `[...]`/`{...}` range
   bounds (`title:IN [w1 w2*]`, `title:[w* TO w9]`, where stars tokenize away
   and bounds match exactly per Tantivy parity) stay on the existing parser
   path; unquoted wildcard literals outside those scopes still reject.
   Ordinary `query_string` syntax, synonyms, bare-attribute resolution, regex
   rejection, native/CLI behavior, the `wildcard` clause's separate 501
   rejection, `HttpSearchRequest` terms path, Raw Data sort/tie behavior,
   histogram path, public `Request` shape/parser and index format are
   unchanged.

### Integration status

Implemented on `wildcard-regex` after rebasing onto merged main `f8197c3`
(PR #45):

- **Accepted:** one unquoted trailing-prefix wildcard as the entire
  `query_string.query`, with `analyze_wildcard: true` and case-preserving
  input analyzed by each searched field's configured analyzer: `PREFIX*`
  (`title` + `body` union), `body:PREFIX*`, `title:PREFIX*`. On Spock's
  default legacy analyzer both fields use `SimpleTokenizer` + lowercase, so
  camelCase is not split (`HttpClient` matches via `httpclient`,
  `MyHttpClient` does not match `Http*`; `Http.Client*` is rejected as a
  multi-token prefix).
- **Rejected before any store read:** empty prefix (`validate_prefix`),
  prefixes over 256 UTF-8 bytes (counting bytes, not characters), invalid or
  unsupported characters, `?`, leading/middle/multiple wildcards,
  regex/quotes/boolean/negation/boost/group composition,
  `analyze_wildcard: false` with a wildcard, `_id`/`attrs`/timestamp/unknown
  fields, and multi-token or zero-token prefix analysis. All return an
  explicit 400 `illegal_argument_exception` (the native parser, CLI and
  unrelated query syntax stay unchanged).
- **Bounded expansion:** `MAX_WILDCARD_PREFIX_TERMS = 1_000` matching
  dictionary term entries per clause, summed over all searched fields and
  segments. Exactly 1,000 is accepted; 1,001 is rejected with a 400
  `illegal_argument_exception` naming the limit, field and prefix during the
  dictionary round, before any postings are warmed. No silent truncation.
- **Spock expected corpus outputs** (from `seed/wildcard-seed.ndjson`,
  pinned in `tests/opensearch.rs`, `tests/grafana.rs` and
  `engg/grafana/verify/verify.sh`, and documented in
  `fixtures/grafana/README.md`):
  - `Http*` (default `title`+`body`): 10 hits newest first
    `httpclient-lower, http-split, https-lower, http-standalone, http-upper,
    http-title-upper-only, http-camel, http-title-lower-only,
    http-title-only, http-lower`; 1m buckets `[5, 2, 3]`. The lowercased
    Spock analyzer includes the title-only control docs
    `http-title-only`, `http-title-lower-only` and
    `http-title-upper-only` that stock's keyword `title` excluded;
    `myhttp-camel` and `other` do not match.
  - `body:Http*`: 7 hits (excludes all three title-only controls); 1m
    buckets `[2, 2, 3]`.
  - `title:Http*`: 5 hits (includes all three title-only controls); 1m
    buckets `[4, 1, 0]`.
- **Captured regex:** the #43 first slice rejected `/Http.*/` and
  `body:/Http.*/` as 400 `illegal_argument_exception`; the #47
  prefix-equivalent slice now accepts `/Http.*/`, `body:/Http.*/` and
  `title:/Http.*/` with Spock's expected IDs/buckets above, including the
  captured `wildcard-regex-http-dot-star` request through `_search` and
  `_msearch`, while general regex forms stay explicit 400. See
  [Prefix-equivalent regex](#prefix-equivalent-regex-47) and
  [`regex-design.md`](regex-design.md).
- **Existing set/range stars preserved:** wildcard characters inside
  `IN [...]` sets or `[...]`/`{...}` range bounds route to the existing parser
  path unchanged: `title:IN [w1 w2*]` matches exact `w2`, and
  `title:[w* TO w9]` treats the lower bound as `w` (Tantivy parity). A
  wildcard outside those brackets in the same query is still rejected.
- **Tests added:** `tests/opensearch.rs`
  (`wildcard_prefix_forms_match_spock_corpus_and_buckets`,
  `wildcard_rejects_bad_shapes_before_any_store_read`,
  `wildcard_prefix_cap_is_exact_across_fields_and_segments`,
  `query_string_in_sets_and_ranges_keep_wildcard_chars_on_existing_path`) and
  `tests/grafana.rs`
  (`wildcard_fixtures_replay_spock_expected_hits_and_buckets`,
  `wildcard_overflow_is_explicit_400_through_search_and_msearch`), covering
  accepted forms, all rejected shapes with zero reads, exact cap boundary
  across fields/segments with no postings warm, explicit 400 on HTTP `_search`
  and `_msearch`, zero sync reads, warm-repeat zero requests/rounds, nested
  bool/filter plans, and histogram/terms/Raw Data/query-string regressions.
  `engg/grafana/verify/verify.sh` adds `d.wildcard-direct-fixtures` (direct
  captured-request replay asserting the Spock expected IDs/buckets and regex
  400) and `g.wildcard-grafana` (stock Grafana `/api/ds/query` logs and
  histogram checks) alongside the existing 24 checks.

Integration verification is recorded [below](#integration-verification).

### Handoff and verification

Capture artifacts are unchanged and ready to consume:

- fixtures: `fixtures/grafana/wildcard-http-star.json`,
  `fixtures/grafana/wildcard-regex-http-dot-star.json`;
- rig: `engg/grafana/stack/drive_wildcard.sh`, `drive_wildcard.py`,
  `seed/wildcard-mapping.json`, `seed/wildcard-seed.ndjson`,
  `seed/wildcard-http-star-target.json`,
  `seed/wildcard-regex-http-dot-star-target.json`.

Capture verification: `drive_wildcard.sh` passed twice end-to-end and both
sanitizations were byte-identical; `python3 sanitize.py --selftest` passed;
`bash -n` on `drive_wildcard.sh` and `py_compile` on `drive_wildcard.py`
passed; all pre-existing JSON fixtures were byte-identical after regenerating
the two new ones; the shared stack was shut down with `docker compose down`.

Disjoint production verification on `wildcard-regex` (`7bb5337` + the module
commit): `rustfmt --edition 2024 src/query/wildcard.rs` applied; isolated
copy verification (`/home/rajat/wildcard-verify`, only `pub mod wildcard;`
added, `CARGO_TARGET_DIR=/home/rajat/code/spock/target cargo test --lib
query::wildcard`) passed 8/8 tests; logs in
`/home/rajat/.local/state/spock-wildcard-disjoint/unit-test.log`. No shared
files were edited to wire or test integration. Lead-review nits addressed in
this pass: cap wording records the product-approved value with no separate
wildcard benchmark measurement; bucket-success printing derives from
`EXPECTED_AGG_BUCKETS`; fixture-count wording distinguishes 27 existing JSON
fixtures from the 28 tracked files including README; the shared-stack flock
note does not name a particular worktree owner.

### Integration verification

Final verification on `wildcard-regex` after rebasing onto `f8197c3` (merged
main with PR #45) and integrating the shared wiring/tests/verify/docs (logs
under `/home/rajat/.local/state/spock-wildcard-verify/`, with
`TMPDIR=/home/rajat/tmp-spock-wildcard-verify`,
`CARGO_TARGET_DIR=/home/rajat/code/spock/target`,
`NODE_PATH=/home/rajat/code/pmgmt/node_modules` and
`VERIFY_STATE_DIR=/home/rajat/.local/state/spock-wildcard-verify/grafana`):

- `cargo fmt --all --check` — exit 0 (`fmt.log`).
- `cargo clippy --all-targets -- -D warnings` — exit 0
  (`clippy-default.log`).
- `cargo clippy --all-targets --features server -- -D warnings` — exit 0
  (`clippy-server.log`).
- `cargo test --test opensearch --test query_parser --test synonyms --test cli`
  — exit 0: cli 8, opensearch 68, query_parser 8, synonyms 15
  (`tests-default.log`).
- `cargo test --lib` — exit 0: 41 passed, 1 ignored (including the 8
  `query::wildcard` unit tests; `tests-lib.log`).
- `cargo test --features server --test grafana --test server` — exit 0:
  grafana 33, server 12 (`tests-server.log`).
- `bash engg/grafana/verify/verify.sh` with Playwright — exit 0,
  `SUMMARY: 26/26 checks passed` (`verify-grafana.log`); the added
  `d.wildcard-direct-fixtures` and `g.wildcard-grafana` checks pass, all 24
  existing checks pass, and `ui.filter-for-value-click` passes through stock
  Grafana. The run directory status is `passed`, and no verify containers or
  spock serve processes were left running.

Remaining scopes and limitations are unchanged from [Separate
scopes](#separate-scopes): regex execution (`/Http.*/`) stays rejected as 400
`illegal_argument_exception`; camelCase subtoken splitting and case-sensitive
`title` keyword fields would require analyzer/index-format changes; the
`wildcard` query clause remains separately unsupported (501); prefix wildcard
composition with boolean/negation/boost/groups is rejected in this slice
(standalone `*` match-all compositions, quoted phrase-prefix, `field:*`
exists behavior, synonyms, bare-attribute resolution and ordinary
`query_string` syntax stay on the existing paths); `MAX_WILDCARD_PREFIX_TERMS`
is the product-approved 1,000 per clause with no separate wildcard benchmark
measurement; and no public `Request` or index-format change was made.

### Lead-review classifier fix verification

After lead review found that existing stars inside `IN [...]`/range bounds were
routed into the new wildcard clause parser, `classify_query_string` now sends
queries whose wildcard characters all occur inside `[...]`/`{...}` set/range
scopes to the existing parser path unchanged; wildcard characters outside
those scopes still follow the rejected wildcard rules. Pinned by
`query_string_in_sets_and_ranges_keep_wildcard_chars_on_existing_path`
(`title:IN [w1 w2*]` matches exact `w2`; `title:[w* TO w9]` treats the bound
as `w`; brace range parity with the native parser) and wildcard unit/rejection
cases, with `warm_wildcard_postings` deduplicating segment/field pairs through
a set instead of a linear `Vec::contains` scan.

Targeted verification logs are under
`/home/rajat/.local/state/spock-wildcard-verify/`:

- `cargo fmt --all --check` — exit 0 (`fix-fmt.log`).
- `cargo clippy --all-targets -- -D warnings` — exit 0
  (`fix-clippy-default.log`).
- `cargo clippy --all-targets --features server -- -D warnings` — exit 0
  (`fix-clippy-server.log`).
- `cargo test --test opensearch` — exit 0, 69 passed (`fix-opensearch.log`).
- `cargo test --lib query::wildcard` — exit 0, 8 passed
  (`fix-lib-wildcard.log`).
- `cargo test --features server --test grafana wildcard` — exit 0, 2 passed
  (`fix-grafana-wildcard.log`).

Stock-Grafana verify was not rerun because only classifier preservation and
tests/docs changed; the prior full verify remains valid.

### Product-review classifier fix verification

Product review #31 comment 1063 found that the string-exception classifier only
recognized a quoted phrase prefix as the entire query string, so valid existing
OpenSearch `query_string` such as `body:"running sh"* AND NOT body:shuttle` and
ordinary quoted phrases with literal punctuation (`body:"what?"`,
`body:"Http*"`) fell into wildcard quote rejection. `classify_query_string` now
parses `query_grammar::parse_query` into `UserInputAst`/`UserInputLeaf` and
distinguishes grammar nodes instead of adding string exceptions:

- quoted `Literal` leaves (both quoted phrase prefixes and ordinary phrases
  containing punctuation/`*`/`?`), `Set`, `Range`, `All` and `Exists` leaves
  route unchanged to the existing native parser and warmed phrase-prefix path;
- only unquoted `Literal` leaves containing `*` or `?` are wildcard candidates;
  a candidate is accepted only when the whole query is the single allowed
  `PREFIX*`/`body:PREFIX*`/`title:PREFIX*` form with `analyze_wildcard: true`,
  and all other candidates (including `Http* AND error`) and regex leaves keep
  explicit 400 `illegal_argument_exception` rejection before any store read.

Regression tests added in `tests/opensearch.rs`:
`composed_quoted_phrase_prefix_matches_native_and_warms_phrase_ranges` (the
native `body:"running sh"* AND NOT body:shuttle` query and a grouped/composed
variant, both `analyze_wildcard` values, exact IDs against the native parser
and phrase-range warm with zero sync reads),
`quoted_punctuation_phrases_match_native_without_wildcard_handling`
(`body:"what?"`, `body:"star*token"`, `body:"hello, world!"`, `body:"Http*"`
and a `NOT` composition, exact IDs against the native parser for both
`analyze_wildcard` values), and added `Http* AND error`,
`error AND body:Http*` and `body:"running sh"* AND Http*` cases to
`wildcard_rejects_bad_shapes_before_any_store_read` with zero requests/rounds.
Unit classifier cases in `src/query/wildcard.rs` were updated to pin the
grammar-node routing, including quoted punctuation and quoted phrase prefixes.

Targeted verification logs are under
`/home/rajat/.local/state/spock-wildcard-verify/`:

- `cargo fmt --all --check` — exit 0 (`fix2-fmt.log`).
- `cargo clippy --all-targets -- -D warnings` — exit 0
  (`fix2-clippy-default.log`).
- `cargo clippy --all-targets --features server -- -D warnings` — exit 0
  (`fix2-clippy-server.log`).
- `cargo test --test opensearch` — exit 0, 71 passed (`fix2-opensearch.log`).
- `cargo test --lib query::wildcard` — exit 0, 8 passed
  (`fix2-lib-wildcard.log`).
- `cargo test --features server --test grafana wildcard` — exit 0, 2 passed
  (`fix2-grafana-wildcard.log`).

Prior full stock-Grafana 26/26 verify and server/lib evidence remain valid for
unchanged paths; this fix changes only the query_string classifier, its tests
and this note.

## Prefix-equivalent regex (#47)

The #47 first slice implements the bounded prefix-equivalent regex designed in
[`regex-design.md`](regex-design.md): OpenSearch `query_string` with
`analyze_wildcard: true` accepts only a single `/LITERAL.*/` term as the
entire query (`/LITERAL.*/`, `body:/LITERAL.*/` or `title:/LITERAL.*/`),
reusing `WildcardPlan`, `PrefixTarget`, `prefix_bounds`, `analyze_prefix_wildcard`,
`prepare_wildcard_expansion` and `warm_wildcard_postings`. `LITERAL` is
non-empty, at most 256 UTF-8 bytes, passes `validate_prefix`, rejects regex
metacharacters (including `.`), and analyzes to exactly one token per searched
field with case preserved into each field's configured analyzer. General regex
syntax, patterns, wrong fields, composition, malformed regex and
`analyze_wildcard: false` return explicit 400 `illegal_argument_exception`
before any storage read; `regexp` and `wildcard` query clauses remain 501.

On Spock's analyzed `title`/`body` fields the expected outputs match the
wildcard table above: `/Http.*/` gives 10 hits and buckets `[5, 2, 3]`,
`body:/Http.*/` 7 hits `[2, 2, 3]`, and `title:/Http.*/` 5 hits `[4, 1, 0]`.
The captured stock fixture bytes remain the compatibility reference (8 hits,
`[3, 2, 3]`). The dictionary cap stays `MAX_WILDCARD_PREFIX_TERMS = 1_000`
(summed across fields/segments; exactly 1,000 accepted, 1,001 rejected in the
dictionary round before postings), with zero sync collect reads and zero
warm-repeat requests/rounds.

Implementation/tests/verify status and final logs are recorded in
[`regex-design.md`](regex-design.md#implementation-status): `tests/opensearch.rs`
adds four regex tests (captured replay/analyzers/rejections/cap),
`tests/grafana.rs` replays the captured regex fixture through `_search` and
`_msearch` and pins explicit 400s, and `engg/grafana/verify/verify.sh` adds
`d.regex-direct-fixtures` and `g.regex-grafana` (28/28 checks plus the
Playwright UI check passed). The fixture README regex row and expected Spock
outputs were updated; fixture JSONs were not changed.
