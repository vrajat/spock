# Bounded Grafana regex `query_string` design (#47, parent #31)

This note designs a bounded regex slice for the captured Grafana request
`query_string { analyze_wildcard: true, query: "/Http.*/" }` after #43 shipped
the trailing-prefix wildcard `Http*`. The baseline design was main `7380133`;
the capture, corpus and existing wildcard wiring are described in
[`wildcard-regex.md`](wildcard-regex.md). The product lead approved the #47
prefix-equivalent first slice (#31 comment 1092); [Implementation
status](#implementation-status) records the implemented production path,
mapping, expected outputs, tests and verification on branch `regex-design`.

## 1. What the capture actually asks

### Request shape

`fixtures/grafana/wildcard-regex-http-dot-star.json` is one stock Grafana
13.4.1 exchange:

- `POST /_msearch?max_concurrent_shard_requests=5`, `content-type:
  application/x-ndjson`, target model
  `engg/grafana/stack/seed/wildcard-regex-http-dot-star-target.json`;
- the NDJSON body is one `_search` item over `wildcard-logs` with
  `search_type: query_then_fetch`, `size: 500`, timestamp descending sort,
  `docvalue_fields`/`fields` for `@timestamp`, and a `1m` `date_histogram`
  with `extended_bounds` `1797768000000..1797768179999`;
- the query is a `bool.filter` of the timestamp range plus:

```json
{"query_string": {"analyze_wildcard": true, "query": "/Http.*/"}}
```

The fixture is the stock OpenSearch reference response. It is not a
Spock-specific expected response.

### What stock matched, and what Spock must match

Stock's mapping (`seed/wildcard-mapping.json`) has a case-sensitive keyword
`title` and a `text` `body` using the standard analyzer. Stock
answers `/Http.*/` exactly like `Http*`: 8 hits
`httpclient-lower, http-split, https-lower, http-standalone, http-upper,
http-camel, http-title-only, http-lower`, buckets `[3, 2, 3]`. The important
reason is that the regex is matched against **indexed terms**, not against raw
`_source` text:

- On `body`, the standard analyzer lowercases and splits punctuation, but does
  not split camelCase or dots. `HttpClient` is indexed as `httpclient`,
  `Http.Client` as `http.client`/`http`/`server` tokens, and `MyHttpClient` as
  `myhttpclient`. With `analyze_wildcard: true`, the regex term is analyzed
  per field before matching: `/Http.*/` behaves on the captured corpus as the
  equivalent of `http.*`, matching tokens beginning `http` (`http`,
  `httpclient`, `http.client`, `https`, ...). `MyHttpClient` does not match
  because its token is `myhttpclient`.
- On stock's keyword `title`, the keyword value is not lowercased. `/Http.*/`
  matches the whole keyword values beginning exactly `Http` (`HttpService`,
  `HttpOnly`) and does not match `httpOnly` or `HTTP`. That case sensitivity is
  why stock's two title-only controls are excluded even though the body
  analyzer is case-insensitive.
- The unfielded query searches both fields in stock, so the 8 hits are the
  union of 7 body matches and 2 title matches (`http-lower` is in both).
  The raw `_source` strings are never the regex target; for example
  `Http-Client` or `Http.Client` would only match through the tokens the
  analyzer produced.

Spock's schema differs: both `title` and `body` are analyzed text fields tagged
`default-v1` (`SimpleTokenizer`, `RemoveLongFilter::limit(41)` and
`LowerCaser`, see `src/format/analysis.rs`). Spock does not have stock's
keyword `title`; no camelCase splitter exists in either analyzer. Therefore a
Spock regex implementation must analyze the pattern's literal prefix with each
searched field's configured analyzer, just as #43 does for a wildcard prefix.
On Spock's legacy analyzer `/Http.*/` produces the lowercase token prefix
`http` on both `title` and `body`, so the title controls `HttpOnly`,
`httpOnly` and `HTTP` are all included. The expected Spock outputs for a
prefix-equivalent `/Http.*/` are the same as the existing wildcard expected
outputs, not the stock 8-hit fixture:

| Query | Spock hit IDs, timestamp desc | 1m buckets |
|---|---|---|
| `/Http.*/` (default `title`+`body`) | `httpclient-lower, http-split, https-lower, http-standalone, http-upper, http-title-upper-only, http-camel, http-title-lower-only, http-title-only, http-lower` (10) | `[5, 2, 3]` |
| `body:/Http.*/` | `httpclient-lower, http-split, https-lower, http-standalone, http-upper, http-camel, http-lower` (7) | `[2, 2, 3]` |
| `title:/Http.*/` | `http-upper, http-title-upper-only, http-title-lower-only, http-title-only, http-lower` (5) | `[4, 1, 0]` |

`other` is excluded because it has no `http*` token. `myhttp-camel` is
excluded because `MyHttpClient` indexes as `myhttpclient`, not because the
regex is substring-matched. `http-split` is included through `http`/`http.client`
tokens. The stock 8-hit fixture remains the capture reference; Spock tests and
verification must assert Spock's expected IDs/buckets and record the mapping
difference rather than changing the fixture bytes.

## 2. Smallest first production slice: prefix-equivalent regex

### Accepted form and exact grammar

The smallest slice that serves the captured request is an anchored
prefix-equivalent regex with no regex engine work at all:

- the entire `query_string.query` is one slash-delimited regex term:
  `/LITERAL.*/`, `body:/LITERAL.*/` or `title:/LITERAL.*/`;
- the pattern is exactly `LITERAL.*`; `LITERAL` is non-empty, at most
  **256 UTF-8 bytes**, and contains no whitespace, control characters, regex
  metacharacters or query punctuation. Concretely it must pass
  `validate_prefix` (`src/query/wildcard.rs`) and additionally contain no
  `.`, `*`, `+`, `?`, `(`, `)`, `[`, `]`, `{`, `}`, `|`, `^`, `$`, `\` or
  `/`. The existing `validate_prefix` rejects most of these already; the
  explicit `.` rejection is required because `.` is literal in a wildcard
  prefix but a regex metacharacter. A literal drawn from letters, digits,
  `_`, `@`, etc. is accepted when the field analyzer keeps it as one token.
- `analyze_wildcard` must be `true`. `false` with this regex form is rejected
  with an explicit 400, matching the #43 wildcard rule; queries with no
  regex/wildcard remain unaffected.
- The accepted default field union is `title` + `body`, exactly as the
  existing unfielded wildcard; `body:` and `title:` select one field. No other
  field (`_id`, `attrs.<key>`, configured timestamp or an unknown field) is
  accepted.

The regex is deliberately **prefix-equivalent**: in Tantivy/SSTable terms
`LITERAL.*` matches every dictionary key whose token starts with the analyzed
literal, including the literal itself, because dictionary automaton matching
is full-key anchored (`^(...)$`) and `.*` permits any suffix. That is exactly
the half-open lexicographic range produced by `prefix_bounds`. No regex
automaton is compiled, no general regex syntax is handed to a regex engine,
and no new dictionary operation is introduced.

Accepted examples: `/Http.*/`, `/http.*/`, `body:/Http.*/`, `title:/Http.*/`,
`/Http_Client.*/` (if the field analyzer yields one token). Rejected examples
(all 400 `illegal_argument_exception` before any storage read):

- empty or bare forms: `/.*/`, `/Http/`, `//`;
- other regex operators or grammar: `/Http.+/`, `/Http[0-9].*/`,
  `/Http(Client|Server).*/`, `/H.*p.*/`, `/.*Http.*/`, `/^Http.*$/`,
  `/Http.*/i`, `/(?i)Http.*/`, escaped `\\`/`\/`, a pattern containing `.`
  in `LITERAL`;
- composition: `/Http.*/ AND error`, `body:/Http.*/ OR body:other`,
  `(body:/Http.*/)`, `body:/Http.*/^2`, `-body:/Http.*/`, `/Http.*/ error`;
- wrong field: `_id:/Http.*/`, `attrs.key:/Http.*/`,
  `@timestamp:/Http.*/`, `unknown:/Http.*/`;
- `analyze_wildcard: false` with the regex form;
- a literal that exceeds 256 UTF-8 bytes (counting bytes, not characters),
  an empty literal, a literal that analyzes to zero or multiple tokens on a
  searched field after literal validation (for example a literal dropped by a
  custom analyzer's token-length/stop filters; `/Http.Client.*/` is rejected
  earlier at classification because `.` is a regex metacharacter and is not
  allowed in `LITERAL`), or a literal whose analysis yields zero tokens;
- every other regex syntax not listed above. Existing regex rejection stays
  explicit 400 on the `query_string` path; `regexp` and `wildcard` query
  clauses remain separate 501/unsupported forms.

Quoted text is not regex syntax: `body:"/Http.*/"` remains a quoted phrase
literal and keeps the existing native parser behavior; quoted phrase prefixes
(`"two words"*`, `"Http"*`) and quote punctuation rules stay unchanged.

### Analyzer handling

Only `LITERAL` is analyzed, never the `/.../` delimiters or the `.*` suffix.
For each searched field, the literal is passed through that field's configured
analyzer with the existing `analyzed_tokens` helper and must produce exactly
one non-empty token. The token is used to build the existing `PrefixTarget`
(`Term::from_field_text(field_id, &token)`) and `prefix_bounds`.

- On the default `default-v1` analyzer both fields lowercase, so `/Http.*/`
  and `/http.*/` both analyze to `http`; matching is against indexed lowercase
  tokens, not `_source` text. No camelCase split occurs: `HttpClient` indexes
  as `httpclient`, `MyHttpClient` as `myhttpclient`.
- On a mixed schema (for example `AnalyzerConfig::new("raw", "default-v1")`),
  `title` is raw and keeps `Http` while `body` lowercases to `http`; matching
  follows each field's token exactly, as the wildcard tests already pin.
  Analyzer changes alter which tokens exist and can require a reindex; this
  design adds no analyzer or schema change.
- Pattern case is thus normalized by the field analyzer in this slice. Spock
  `/Http.*/` therefore matches the lowercased title controls that stock's
  keyword `title` excluded. This is an intentional Spock-schema behavior, not
  a claim of stock regex compatibility.

### Grammar-AST integration and preservation

`classify_query_string` in `src/query/wildcard.rs` currently rejects a
regex-looking raw string first (`is_regex_query`) and also sets `saw_regex`
when walking parsed grammar leaves. The new slice should classify from the
parsed `UserInputAst` instead of raw prefix matching:

1. Parse `query_grammar::parse_query`.
2. Accept only when the AST is a single top-level
   `UserInputLeaf::Regex { field, pattern }` leaf (not inside
   `UserInputAst::Clause`, `Boost`, parentheses or boolean composition), with
   `field` `None`, `Some("title")` or `Some("body")`, and `pattern` exactly
   `LITERAL.*` with `LITERAL` satisfying the rules above.
3. Any other `Regex` leaf, malformed regex-like input, unsupported pattern,
   unsupported field, composition or disabled `analyze_wildcard` returns the
   existing OpenSearch-shaped 400 `illegal_argument_exception` before any
   store read. Keep a pre-parse fallback that rejects a malformed regex-like
   slash form (slash-delimited or carrying unquoted regex/wildcard punctuation)
   explicitly when parsing fails, while ordinary slash-bearing literals such as
   `body:/api/v1`, bare `/api/v1` and boolean/grouped compositions stay on the
   existing parser/warm path.
4. Leave all existing grammar routes unchanged: quoted literal/phrase leaves,
   quoted phrase prefixes, `Set`/`Range` leaves (including stars inside
   `[...]`/`{...}`), `All`/`Exists` and unquoted wildcard handling keep their
   current paths.

The parsed pattern has no escape processing beyond the grammar's slash
handling; because the restricted literal rejects `\` and `/` anyway, an
escaped slash never enters this slice. The classifier must not inspect raw
substrings in a way that turns `body:"/Http.*/"` into a regex.

### Reusing the existing bounded prefix pipeline

For the accepted form there is **no different dictionary work**: `LITERAL.*`
is the same contiguous half-open range as `PREFIX*`. The implementation can
reuse the existing plan and warm path with only classification/acceptance
changes:

- A regex plan can share `PrefixTarget`/`WildcardPlan` (or a small
  `RegexPlan` that wraps the same `PrefixTarget`s); `build_query()` emits the
  same `RangeQuery` per target and `BooleanQuery(Should)` union for the
  unfielded `title` + `body` case; `into_query()`/`planned_query_with_wildcards`
  carries the plan through nested `bool`/`filter` clauses exactly as #43 does.
- Analysis/validation is pure in-memory work and happens before storage reads.
  `prefix_bounds` gives `[prefix_token, prefix_end)`. The existing
  `prepare_wildcard_expansion` opens inverted readers asynchronously, enumerates
  the exact dictionary range up to `MAX_WILDCARD_PREFIX_TERMS + 1`, and counts
  matching entries summed over all searched fields and segments. It uses the
  same `MAX_WILDCARD_PREFIX_TERMS = 1_000` cap (exactly 1,000 accepted; 1,001
  rejected with 400 naming limit, field and prefix) and the same 256-byte
  literal/prefix byte cap, `validate_prefix` validation, `analyze_prefix_wildcard`
  token-count rule, and `warm_wildcard_postings` (positions disabled).
- `warm_postings_range` is not the overflow check: its `limit` only bounds
  dictionary streaming and silently stops enumeration while the scorer can
  still match all terms. The explicit dictionary enumeration in
  `prepare_wildcard_expansion` remains the check; overflow returns before any
  postings are warmed.
- Regression preservation: `*` match-all compositions, `field:*` exists,
  quoted phrase prefixes (including composed/grouped forms), ordinary quoted
  punctuation phrases, `IN [...]`/range stars, native/CLI query syntax,
  synonyms, bare-attribute resolution, `regexp` clause 501, `wildcard` clause
  501, `HttpSearchRequest`/`Request` shape and index format stay unchanged.

### Round, read and overflow accounting

The existing accounting invariants carry over without a new read path:

- Validation, field checks, literal analysis and syntax rejection: zero store
  reads, zero read rounds; rejected regex forms never touch storage.
- Successful query: one counted async dictionary-enumeration round
  (`Counters::count_rounds`) per request for the regex plan(s), then the final
  counted postings round warms admitted postings (positions false) alongside
  other exact/range/fast-field warming as in `SnapshotSearcher::warm_with`.
- Overflow discovered after dictionary enumeration returns the deterministic
  400 `illegal_argument_exception` without warming any postings; dictionary
  reads may have occurred, but no partial hits are returned and no postings
  are read.
- `Warmed::collect`/`collect_top` stay synchronous with zero store reads and
  zero counted rounds; a warm repeat query reads nothing. No synchronous
  term-dictionary stream or postings read is added.

## 3. Regex beyond the captured prefix-like form

If product later needs regexes that are not prefix-equivalent, the term set is
in general **non-contiguous** in the term dictionary. Then simple range bounds
and `RangeWarm`/`warm_postings_range` cannot express the match: warming a
range from the first to the last matched term would read postings for
unrelated terms in the gaps, and `warm_postings_range`'s `limit` is a
dictionary-streaming optimization rather than a scorer match limit (the Rust
v0.27 and vendored source both document that the stream may still return more
than the limit). Using it as a regex postings warm would silently truncate or
over-read; neither is acceptable.

### What genuinely different dictionary work requires

Tantivy 0.27 with Spock's `quickwit` feature uses an SSTable term dictionary.
`TermDictionary::search(automaton)` supports an automaton that prunes SSTable
blocks, and its streamer supports `into_stream_async()` /
`into_stream_async_merging_holes()`; terms can be enumerated asynchronously
and counted explicitly. `tantivy_fst::Regex` (re-exported through
`tantivy::query::RegexQuery` internals) compiles the Rust `regex` crate syntax
to a byte DFA (with a 10 MiB compiled-size limit), and matches keys only as a
full-key anchored match `^(re)$`; anchors, word boundaries and lazy
quantifiers are not available in that automaton, and Lucene/RE2 syntax and
flags are not identical. `RegexQuery`/`AutomatonWeight` itself builds a doc
bitset synchronously during collection, so it cannot be used on cold storage;
`InvertedIndexReader::warm_postings_automaton` can warm dictionary blocks and
coalesced posting ranges asynchronously but has no candidate cap or overflow
result and re-enumerates the dictionary in a CPU closure;
`warm_postings_automaton_with_bitset` is a query-execution helper that decodes
postings, not a pre-warm-only primitive. None of these needs an index-format
or schema change.

### Options compared

| Option | Scope | Dictionary work | Bounds and failure | Assessment |
|---|---|---|---|---|
| A. Restricted prefix-equivalent `/LITERAL.*/` (recommended first) | Captured `/Http.*/` and its `body:`/`title:` forms; all other regexes explicit 400 | Reuses `prefix_bounds` + exact range enumeration (`prepare_wildcard_expansion`); no automaton | `MAX_WILDCARD_PREFIX_TERMS = 1_000`, overflow before postings; 256-byte literal; no silent truncation | Smallest safe slice; completes Grafana request; no new dictionary/security surface. |
| B. Literal-prefix prefilter + in-memory regex candidate matching | Regexes with a mandatory literal start (no leading `.*`/root alternation), e.g. `/Http(Client\|Server).*/`, `/Http[0-9]+/` | Extract literal start, enumerate that prefix range asynchronously with the same candidate cap; compile one `tantivy_fst::Regex` and test each candidate dictionary key in memory (CPU/`spawn_blocking`), then warm only matched postings individually/asynchronously (not a gap-spanning range) | Cap candidates summed across fields/segments at 1,000 before postings; if prefix candidates exceed cap, fail 400 even if final regex matches fewer; pattern byte/compile-size caps; requires a documented analyzer-normalization rule for pattern literals | Useful bounded follow-up; still rejects regexes without safe literal prefix; adds candidate matching and pattern-analysis work. |
| C. Full automaton async expansion | Arbitrary supported regex syntax | Compile automaton with pattern/compile caps; enumerate `terms().search(automaton)` async with explicit cap+1 count across fields/segments; then warm matched postings asynchronously | Same explicit 400 overflow before postings; cap matching terms; leading `.*` may scan most dictionary blocks; `.*`-only patterns scan all terms; Lucene/RE2/Unicode edge cases; reject invalid/no-safe-prefix patterns at policy level | Largest surface and cost/DoS risk; needs dedicated security and semantic work; not recommended before A/B evidence. |

**Recommendation:** adopt option A now. It brings the captured `/Http.*/`
request to 200 with the same zero-sync-read, counted-async-round, bounded-cap
and explicit-overflow invariants as #43, without adding a regex engine or
changing dictionary work. If product wants regexes beyond the capture, add
option B as a separate bounded increment with a literal-prefix extractor and
an explicit candidate cap; do not jump to full automaton expansion without a
concrete product need and benchmark/security review. For B and C, unsupported
syntax, missing safe literal prefixes, compile failure, analyzer-token
failure and over-cap candidates all reject before postings (syntax/compile
rejections before reads; cap overflow after dictionary enumeration, before
postings). Warm accounting remains two counted async stages (dictionary
candidate enumeration/matching, then matched-postings warm), with zero sync
collect reads and zero warm-repeat reads/rounds. Candidate/term memory is
bounded by the cap (1,000 per clause summed over fields/segments) and term
length; #43's term-count cap does not bound total posting bytes/doc
frequency, which is a shared limitation to keep in mind if a postings-byte
cap is added later. No index-format change is required for any option.

## 4. Risks, limitations, security and remaining scope

- **Dictionary/object-store cost:** enumeration is per searched field and
  per segment; the cap is summed across all of them. SSTable automaton block
  pruning helps option C only for selective patterns; leading `.*` or broad
  character classes can touch many blocks before the cap fires. Opening
  inverted slices uses `spawn_blocking` because the footer read can fetch
  from the disk tier; keep all such work inside counted async rounds. Option B
  regex matching over candidates should run off the async reactor
  (`spawn_blocking`) and still be part of the counted round, never a
  synchronous collect read.
- **Pathological patterns and DoS:** option A rejects every metacharacter and
  composition before reads, so no automaton can be supplied. Option B/C must
  bound pattern length (a conservative 256-byte cap matching this slice is a
  reasonable default), rely on the vendored regex compile size limit, reject
  missing safe literal prefixes for B, cap candidates/matched terms at 1,000,
  return deterministic 400 overflow, and never silently truncate or return
  partial hits. Compile invalid patterns before storage; do not compile per
  segment/field more than once per request.
- **Case/analyzer and Unicode:** matching is against analyzed dictionary
  terms. `default-v1` lowercases and splits punctuation; camelCase stays
  unsplit; `RemoveLongFilter::limit(41)` can drop long tokens. Custom
  analyzers (ngram, stemming, ASCII folding, stop words, compound splitting)
  change the dictionary and therefore regex results. Unicode literals are
  byte-capped and analyzed by the field analyzer; `tantivy_fst::Regex`'
  byte-DFA/Unicode behavior is not Lucene's and no cross-engine regex
  equivalence is implied beyond the captured shape. Precision differs from
  stock's keyword `title`, so Spock expected IDs (10) intentionally differ
  from the stock fixture (8); keep the fixture and pin Spock expectations.
- **Term-dictionary blocking:** `TermDictionary::stream`/`into_stream` are
  synchronous and may read blocks; only async streamers are safe in the warm
  path. The existing `Warmed` synchronous collect step must remain free of
  dictionary/postings reads. Do not use `AutomatonWeight` or
  `RegexQuery::weight` on cold storage because they read postings during
  collection. `warm_postings_range` limit behavior is documented as a hint,
  not a safe overflow check, for any non-prefix regex.
- **Separate scopes, untouched here:** camelCase subtoken analysis,
  case-sensitive/keyword `title`, analyzer or index-format changes; Grafana
  field-picker/mapping discovery; full Lucene/RE2/OpenSearch regex
  compatibility (anchors, flags, boolean regex sets, complement/intersection,
  lookaround/backreferences, lazy quantifiers); the `regexp` query clause and
  `wildcard` query clause (remain 501/unsupported); regex composition with
  boolean operators, negation, boosts, grouping, `default_field`/`fields`,
  synonyms, `_id`/`attrs`/timestamp fields; changes to HTTP/request/response
  shapes, captured fixtures or the stack. Option A also leaves all existing
  wildcard/query grammar paths as #43 defined them.

## 5. Future implementation test, fixture and verification plan

No production work was done in this design task. A future implementation
should prove the following:

### Unit tests (`src/query/wildcard.rs` or a small regex module)

- Classifier accepts `/Http.*/`, `/http.*/`, `body:/Http.*/`,
  `title:/Http.*/` with `analyze_wildcard: true`, and rejects every shape in
  section 2 before any store read, including `.`/other regex metacharacters,
  missing/extra `.*`, empty literal, 257-byte literal (and multibyte byte-vs-
  character boundary at 256/258), wrong fields, quoted/parenthesized/boosted/
  negated/boolean compositions, `analyze_wildcard: false`, and other regex
  syntaxes. Pin that `body:"/Http.*/"` remains a quoted phrase.
- Analyzer tests cover `default-v1` lowercasing (including `/Http.*/` vs
  `/http.*/`, punctuation splitting rejecting `/Http.Client.*/`, zero-token
  rejection) and a mixed `raw`/`default-v1` schema preserving case per field.
- Warm/expansion tests mirror existing wildcard cap tests: exactly 1,000
  matching dictionary entries across two fields and two segments accepted;
  1,001 rejected with deterministic 400 naming limit, field and literal,
  with no postings warm; overflow before postings in `warm_wildcard_prefix`
  and through the library-error conversion.

### Integration tests (`tests/opensearch.rs`, `tests/grafana.rs`)

- Replay the exact captured `wildcard-regex-http-dot-star.json` request body
  through `_search` and `_msearch`; assert Spock expected 10 hits and buckets
  `[5, 2, 3]` for `/Http.*/`, plus 7 hits `[2, 2, 3]` for
  `body:/Http.*/` and 5 hits `[4, 1, 0]` for `title:/Http.*/`, with
  `_score: null`, timestamp fields/sort and aggregation bucket keys matching
  the existing wildcard fixture tests. Do not expect the stock 8-hit/`[3,2,3]`
  fixture payload as Spock output; document the title-mapping difference.
- Assert `/Http.*/` and `/http.*/` agree on Spock's lowercased default
  analyzer, `myhttp-camel` and `other` stay excluded, and the title controls
  are included in the default/title forms and excluded from `body:` forms.
- Assert rejected general regex forms (`/Http.+/`, `/Http[0-9]+/`,
  `/^Http.*$/`, `/Http.*/i`, compositions, wrong fields) return 400
  `illegal_argument_exception` on both `_search` and `_msearch` with zero
  storage requests/rounds; existing `regexp`/`wildcard` clauses stay 501;
  composed quoted phrase prefixes, ordinary quoted punctuation and
  set/range-star tests stay unchanged.
- Assert zero synchronous collect reads, counted async dictionary and postings
  rounds, zero requests/rounds on a warm repeat, and no postings read on
  overflow (use the existing storage counters/read-round test helpers as in
  the #43 wildcard tests).

### Fixture, Grafana and verification updates

- Keep `fixtures/grafana/wildcard-regex-http-dot-star.json` byte-identical as
  the stock capture reference; no regeneration is required for option A.
  Add Spock expected constants only in tests/verify, analogous to
  `WILDCARD_FULL_IDS`/`WILDCARD_BODY_IDS`/`WILDCARD_TITLE_IDS`.
- Update `engg/grafana/verify/verify.sh`'s `d.wildcard-direct-fixtures` regex
  assertion from expected 400 to expected 200 with the Spock 10-hit/bucket
  `[5,2,3]` response, retaining zero-leak/hit assertions; add the rejected
  general-regex 400 check and a Grafana `/api/ds/query` logs + histogram
  check (for example in `g.wildcard-grafana` or a new `g.regex-grafana`)
  using the existing target model and fixture replay. Update the fixture
  README and `wildcard-regex.md` integration status for the new behavior
  (manager/shared-file work, not this design doc).
- Implementation verification command set follows #43:
  `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`,
  `cargo clippy --all-targets --features server -- -D warnings`,
  `cargo test --test opensearch --test query_parser --test synonyms --test cli`,
  `cargo test --lib`, `cargo test --features server --test grafana --test server`,
  and `bash engg/grafana/verify/verify.sh` with the existing stack/Playwright
  environment. Targeted assertions should include the captured replay check,
  rejected-shape zero-read check, exact 1,000/1,001 cap boundary and
  overflow-before-postings check, warm-repeat zero requests/rounds, and the
  Grafana logs/histogram flow. For this design-only task the verification is
  `git diff --check` (and inspection of the cited code/source/refs); no cargo
  or fixture run is needed.

## Implementation status

Implemented #47 option A (prefix-equivalent regex) on `regex-design` as a small
production slice over the existing #43 wildcard path. No new dictionary
operation, index format, analyzer, dependency, or public `Request` /
`HttpSearchRequest` shape was added; no fixture JSON was changed.

### Accepted form and classifier mapping

OpenSearch `query_string` now accepts exactly one prefix-equivalent regex as
the entire `query_string.query`:

- `/LITERAL.*/` searches the default `title` + `body` union;
- `body:/LITERAL.*/` searches `body`;
- `title:/LITERAL.*/` searches `title`.

`classify_query_string` in `src/query/wildcard.rs` returns the existing
`WildcardQueryOutcome::Prefix(ParsedPrefixWildcard)` for a valid regex leaf;
the public enum keeps exactly its pre-change `Unchanged` and `Prefix`
variants so downstream exhaustive matches keep compiling. The regex-vs-
wildcard distinction is private to `parse_query_string_wildcard`, which uses
it only to wrap analyzer failures with regex wording.
The classifier parses `query_grammar::parse_query` first and recognizes a
regex only as a single top-level `UserInputLeaf::Regex { field, pattern }`
with an allowed field; `pattern` must be exactly `LITERAL.*`. Because the
grammar AST collapses parentheses and a leading `+`, a raw-shape guard
requires the trimmed query to be exactly `[/LITERAL.*/]`, `[body:/LITERAL.*/]`
or `[title:/LITERAL.*/]` with no trailing flags, whitespace, boost, negation,
composition or slash in the pattern. `regex_prefix_literal` strips `.*`,
requires a non-empty literal of at most 256 UTF-8 bytes, reuses
`validate_prefix`, and additionally rejects the regex metacharacters `.`,
`*`, `+`, `?`, `(`, `)`, `[`, `]`, `{`, `}`, `|`, `^`, `$`, `\` and `/`.
`analyze_wildcard: false` with this form returns an explicit 400
`illegal_argument_exception`.

All other regex forms return an explicit regex-related 400
`illegal_argument_exception` before any store read: malformed slash forms,
general regex syntax (`/Http.+/`, classes, alternation, `.*` middle, anchors,
flags, escapes, wildcard/dot in the literal), wrong fields, parentheses,
boost, negation, boolean composition and a malformed regex-like token parsed
as an ordinary literal (for example `/Http.*/i` or `/Http.*`). The regex-like
test requires a leading slash plus slash-delimited form or unquoted `*`/`?`,
so ordinary slash-bearing literals (`body:/api/v1`, bare `/api/v1`, and
boolean/grouped compositions with them) are not regex handling and route
unchanged to the existing parser and warm path. Quoted text remains a quoted
phrase (`body:"/Http.*/"`, `body:"what?"`, `body:"star*token"`); quoted phrase
prefixes, `IN`/range-bound stars, `*`/`field:*` compositions, ordinary query
syntax, synonyms, bare-attribute resolution, native/CLI parsing, `regexp` and
`wildcard` clauses (still 501) and terms/histogram/Raw Data behavior stay on
their existing paths.

### Plan, analyzer and warm path mapping

`parse_query_string_wildcard` maps an accepted regex outcome through
`analyze_regex_prefix`, which calls the existing `analyze_prefix_wildcard` and
only rewraps failures with regex wording. Only `LITERAL` (without `/.../` or
`.*`) is passed to each searched field's configured analyzer, preserving case
into the analyzer and requiring exactly one non-empty token per field. The
resulting `WildcardPlan` / `PrefixTarget` list is identical to #43: the same
`prefix_bounds` half-open range, `RangeQuery` per target, `BooleanQuery`
`Should` union for the unfielded form, and `Clause::QueryString` collection
into `planned_query_with_wildcards` through nested bool/filter clauses. If
the field analyzer yields a different token set (for example raw `title` and
lowercased `body` in a mixed schema), matching follows each field's token.

Warm stays the existing async path: `prepare_wildcard_expansion` opens
inverted readers and enumerates the exact dictionary range asynchronously
before any postings/range warm, with the shared `MAX_WILDCARD_PREFIX_TERMS =
1_000` cap summed across searched fields and segments; exactly 1,000 entries
are accepted and 1,001 return the deterministic 400 naming limit, field and
prefix before postings. `warm_wildcard_postings` warms admitted postings
(positions disabled) in the counted postings round; `warm_postings_range` is
not used as the overflow check. Rejected syntax/fields/patterns perform zero
store reads and zero rounds; the sync collect step performs zero reads/rounds
and a warm repeat performs zero requests/rounds.

### Expected Spock outputs (mapping difference retained)

Spock's analyzed `title` still differs from stock's keyword `title`; the
stock fixture remains the compatibility reference (8 hits, buckets `[3, 2, 3]`)
and key `title`/`body` differences are recorded in the fixture README. The
#47 tests and verify replay assert Spock's expected outputs:

| Query | Spock hit IDs, timestamp desc | 1m buckets |
|---|---|---|
| `/Http.*/` (default `title`+`body`) | `httpclient-lower, http-split, https-lower, http-standalone, http-upper, http-title-upper-only, http-camel, http-title-lower-only, http-title-only, http-lower` (10) | `[5, 2, 3]` |
| `body:/Http.*/` | `httpclient-lower, http-split, https-lower, http-standalone, http-upper, http-camel, http-lower` (7) | `[2, 2, 3]` |
| `title:/Http.*/` | `http-upper, http-title-upper-only, http-title-lower-only, http-title-only, http-lower` (5) | `[4, 1, 0]` |

The title-only controls `http-title-only`, `http-title-lower-only` and
`http-title-upper-only` are included by the default and `title:` forms and
excluded by `body:/Http.*/`; `myhttp-camel` (`MyHttpClient` indexes as
`myhttpclient`, no camelCase split) and `other` are excluded. `/HTTP.*/`,
`/http.*/` and field-scoped variants agree on Spock's lowercased default
analyzer; `HttpClient` matches through `httpclient`, and `body:/MyHttp.*/`
finds only `myhttp-camel`.

### Tests and verification

Code and test changes on `regex-design`:

- `src/query/wildcard.rs`: regex outcome/classifier/validation/analyzer
  mapping and unit tests for accepted/rejected forms, literal byte cap and
  metacharacters, ordinary slash-bearing literal classification, default and
  mixed raw/default analyzers, match parity with prefix wildcard, exact
  1,000/1,001 cap and overflow-before-postings.
- `src/query/opensearch.rs`: `QueryString` contract documentation updated;
  translation code reuses the wildcard path unchanged.
- `tests/opensearch.rs`: `regex_prefix_equivalent_forms_match_spock_corpus_and_buckets`
  (captured replay, IDs/order/buckets/fields/sort/source, title controls and
  exclusions, scoped forms, case/camelCase, warm-repeat and sync-collect zero
  reads), `regex_prefix_uses_each_field_configured_analyzer`,
  `regex_rejects_unsupported_forms_before_any_store_read` (large unsupported
  matrix with zero requests/rounds and nested bool/filter),
  `regex_prefix_cap_is_exact_across_fields_and_segments` (1,000 accepted /
  1,001 overflow before postings, nested and HTTP additive paths),
  `slash_bearing_literals_match_native_without_regex_handling` (ordinary
  `body:/api/v1`, bare `/api/v1` and boolean/grouped compositions match the
  native parser and in-memory reference with cold/sync zero-read checks for
  both `analyze_wildcard` values), and
  `wildcard_query_outcome_has_only_pre_change_variants_exhaustively` (a
  complete exhaustive public `WildcardQueryOutcome` match with only
  `Unchanged` and `Prefix` arms compiling and exercising wildcard/regex
  outcomes), plus retained wildcard/quote/set-range/composition regressions.
- `tests/grafana.rs`: `wildcard_fixtures_replay_spock_expected_hits_and_buckets`
  now replays the captured regex fixture through HTTP `_search` and `_msearch`
  with Spock IDs/buckets/fields/source and warm-repeat zero reads, scoped
  forms, and explicit 400 on both routes for unsupported regex and disabled
  analysis before any storage read; `wildcard_overflow_is_explicit_400_through_search_and_msearch`
  also pins regex overflow through both routes.
- `engg/grafana/verify/verify.sh`: `d.wildcard-direct-fixtures` keeps the
  wildcard replay; new `d.regex-direct-fixtures` replays the captured regex
  fixture and scoped forms against Spock's expected outputs, `_msearch`, and
  general-regex/disabled-analysis 400; new `g.regex-grafana` drives stock
  Grafana `/api/ds/query` logs and 1m histogram for `/Http.*/`, `body:/Http.*/`
  and `title:/Http.*/` (stock Grafana sent the query unchanged, so no verify
  adjustment beyond the new checks was needed). Total checks increased from
  the existing 26 to 28.
- `fixtures/grafana/README.md` updated the regex fixture row and Wildcard/regex
  (#43, #47) section with the Spock expected IDs/buckets and accepted/rejected
  regex summary; fixture JSONs untouched.

Final verification on `regex-design` (logs under
`/home/rajat/.local/state/spock-regex-verify/`, with
`TMPDIR=/home/rajat/tmp-spock-regex-verify`,
`CARGO_TARGET_DIR=/home/rajat/code/spock/target`,
`NODE_PATH=/home/rajat/code/pmgmt/node_modules`,
`VERIFY_STATE_DIR=/home/rajat/.local/state/spock-regex-verify/grafana`):

- `cargo fmt --all --check` — exit 0 (`fmt.log`).
- `cargo clippy --all-targets -- -D warnings` — exit 0
  (`clippy-default.log`).
- `cargo clippy --all-targets --features server -- -D warnings` — exit 0
  (`clippy-server.log`).
- `cargo test --test opensearch --test query_parser --test synonyms --test cli`
  — exit 0: cli 8, opensearch 75, query_parser 8, synonyms 15
  (`tests-default.log`).
- `cargo test --lib` — exit 0: 44 passed, 1 ignored, including 11
  `query::wildcard` unit tests (`tests-lib.log`).
- `cargo test --features server --test grafana --test server` — exit 0:
  grafana 33, server 12 (`tests-server.log`).
- `bash engg/grafana/verify/verify.sh` with Playwright — exit 0,
  `SUMMARY: 28/28 checks passed` plus `PASS ui.filter-for-value-click`
  (`verify-grafana.log`). Both new checks pass; all 26 existing checks pass;
  no verify containers or `spock serve` processes remain.

Limitations and remaining scope are unchanged: only the prefix-equivalent
single-literal form is accepted (general regex, composition and other fields
remain explicit 400); no camelCase subtoken analysis or case-sensitive keyword
`title` migration; `MAX_WILDCARD_PREFIX_TERMS = 1_000` per clause with no
separate wildcard/regex benchmark; `wildcard`/`regexp` clauses remain 501; no
public request or index-format change. Option B/C remain future options only.

## 6. Open decisions for the product lead

Status: decisions 1-3 were accepted for the #47 first slice (#31 comment 1092)
and implemented as above; decision 4 remains future scope.

1. **Is the restricted prefix-equivalent grammar acceptable as the first
   regex slice?** Accepting only `/LITERAL.*/` (with Spock field analyzer
   handling) covers the captured Grafana `/Http.*/` request and its `body:`/
   `title:` forms while rejecting `/Http.+/`, `/Http[0-9]+/`, alternation,
   anchors/flags, compositions and broad leading patterns with explicit 400.
2. **Should `analyze_wildcard: true` be required for the accepted regex form**
   (recommended, matching the wildcard slice and the capture) or should regex
   be accepted without it? If accepted without it, its analyzer semantics
   need a separate decision.
3. **Spock's analyzed `title` difference is accepted (10 hits vs stock 8)** and
   the fixture remains the stock reference, with Spock expected outputs pinned
   in tests/verify. Confirm no keyword `title` migration is in scope.
4. **If general regexes are needed later**, choose option B (bounded
   literal-prefix prefilter plus in-memory candidate regex matching) versus
   option C (full automaton expansion), and confirm the candidate cap
   (`1,000` per clause), pattern-length cap, analyzer-normalization rules and
   explicit rejection policy for patterns with no safe literal prefix. Full
   Lucene/RE2 compatibility and regex composition remain out of scope until
   separately approved.
