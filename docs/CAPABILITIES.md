# Tantivy capability matrix

What Spock supports over its searchable fields (`title` and `body` with per-field analysis; `_id` and `attrs.<key>` exact; `_source` stored only), against Tantivy 0.27. Every row states the supported behavior and, where a form is refused, the explicit error. Details live in [docs/TRD.md](TRD.md) (§ Analysis configuration, § Query semantics, § Synonym dictionary), [docs/QUERY-SYNTAX.md](QUERY-SYNTAX.md) (native syntax) and the [website DSL reference](../website/docs/opensearch.md).

The example that motivates the matrix: index `Running-shoes` in `body`. With the `en_stem` analyzer, `run` matches through native syntax, the DSL, and a synonym rule (`sneakers` → `running shoes`) — and `spock analyze` explains exactly why.

## Analysis configuration

Table property `spock.analyzer`: `default-v1` or `analyzers-v1:<json>`; unknown values or malformed JSON are `Invalid` at create and at open. Index-time analysis is immutable per index: a change requires a new index (create with a different analyzer on an existing index is `Invalid`), so no snapshot mixes postings from two analyzers. `default-v1` is bit-exact with the previous profile — SimpleTokenizer, `RemoveLongFilter::limit(41)` keeping tokens up to 40 bytes inclusive, LowerCaser — proven by an old-binary comparison across append, merge and `view_at`.

| Capability | Behavior | Limits and errors |
|---|---|---|
| Preset analyzers | `default-v1`, `default`, `raw`, `whitespace`, `en_stem`, selectable per `title`/`body` at create via library or `spock create --title-analyzer/--body-analyzer` | Unknown preset names are `Invalid` at create |
| Custom pipelines | Ordered filters over `simple`/`whitespace`/`raw`/`regex`/`ngram` tokenizers: `lowercase`, `remove_long`, `ascii_folding`, `stop_words` (language or explicit list), `stem` (language), `alpha_num_only`, `split_compound_words` | Invalid regexes, n-gram bounds, empty stop-word lists, names shadowing presets: `Invalid` at create |
| Durability | The config reconstructs deterministically at segment build, reader open/refresh/`view_at`, maintenance merge, and deleted-doc token accounting (each field's build-time analyzer) | A reader that does not know the version rejects the index with the standard property error |
| Inspection | `spock analyze --field|--analyzer` and the library API report terms, UTF-8 byte offsets, positions, position lengths, resolved analyzer and source; index-time and query-time coincide today (`stage: index_and_query`) | Unknown field/analyzer: exit-1 error naming the valid fields; resolves from metadata on an empty index (no segment opened) |

## Native query syntax and parser settings

`QueryParser::for_index` over `title`/`body` with per-field registered analyzers. Parser settings are exposed through `SnapshotSearcher::query_with`/`search_with` and the CLI (`--default-and`, `--boost FIELD=SCORE`, `--allow-regex`, `--fuzzy FIELD=DISTANCE[,prefix][,transpose]`). Unsupported executions fail with `Error::Unsupported` naming the syntax **before any store read**.

| Form | Behavior | Limits and errors |
|---|---|---|
| Field scoping, Boolean defaults/operators/groups | `title:…`, `body:…`, defaults `title`+`body`; `AND`/`OR`/`NOT`, `+`/`-`, grouping | Clauses OR by default; `--default-and` composes with AND |
| Boosts | Query `^n` and per-field boosts via parser settings | — |
| Phrases and slop | `"a b"` exact, `"a b"~n` slop; positions warmed | — |
| Phrase prefixes | `"a b"*` expands per segment, positions warmed | At most 50 expansions per segment (Tantivy's own `PhrasePrefixQuery` cap) |
| Single-token prefixes | Quoted `"run"*`: `Error::Invalid` (`PhrasePrefixRequiresAtLeastTwoTerms`) | Unquoted `run*`: `Error::Invalid` naming wildcard syntax — otherwise the star would silently tokenize away and match `run` |
| Term sets | `field:IN [a b]` | Elements are exact terms (a trailing `*` tokenizes away) |
| Text ranges | `title:[a TO b]`, inclusive/exclusive/unbounded bounds | `[* TO *]` matches nothing (trims to `EmptyQuery`) |
| Regex, field fuzziness | Exposed as opt-in parser settings, parse only | Execution: `Error::Unsupported` — dictionary/automaton expansion is not pre-warmable |
| Exists `field:*`, JSON phrases/ranges | — | `Error::Unsupported` (no fast fields; JSON indexes `Basic` without positions) |

## OpenSearch DSL

Translation builds the same Tantivy query forms as the native path, so analysis, expansion warming and the sync-no-reads contract are shared. Unsupported forms fail with 501 `unsupported_operation_exception` before any read; validation failures are 400 `parsing_exception` (or `illegal_argument_exception` for range violations).

| Clause | Behavior | Limits and errors |
|---|---|---|
| `match` | Analyzed terms, `Should`/`Must` per `operator`; `boost`; `zero_terms_query` (nothing, or `all` → score 1) | Repeated terms count once |
| `match_phrase` | Analyzed phrase with position gaps, `slop`, `boost` | — |
| `match_phrase_prefix` | Phrase prefix, `max_expansions` (default 50) matched by the warm limit, `boost` | `slop`/`zero_terms_query` are not accepted here (OpenSearch allows both) — 400 |
| `multi_match` | `fields` `title`/`body` with `^boost`; `best_fields` (DisMax + `tie_breaker` in 0..=1) or `most_fields` | `fuzziness`: 501; `type: phrase`: 400 |
| `prefix` | `title`/`body` analyzed one-token, `_id` raw; constant score 1 × `boost` | `attrs.<key>`: 501 |
| `terms` | Exact set on `title`/`body`/`_id`/`attrs.<key>`, score 1 × `boost` | — |
| `range` | `gt/gte/lt/lte`, `*` unbounded, `boost`; all-unbounded matches nothing | `attrs.<key>`: 501 (JSON ranges need a fast field) |
| `bool` | `must`/`should`/`must_not`/`filter`, `boost`, `minimum_should_match` (integers and percentages, negative allowed) | Conditional expressions (`"2<75%"`): 400 |
| `exists`, `regexp`, `wildcard` | — | 501 before any read |
| Per-request `analyzer` override | — | 400: analysis always comes from the index's configured analyzer |

## Query-time synonyms

Table property `spock.synonyms`: absent (empty) or `synonyms-v1:<json>` — directional `rules` (phrase → phrase list) and symmetric `groups`, validated structurally and under the index's analyzers. `Writer::set_synonyms` rewrites only metadata (plus the root CAS), so an existing index changes query behavior without reindexing; readers re-validate on open and refresh. Expansion happens at query construction, per field, through the field's analyzer (match sides and alternatives normalized the same way), so every expanded posting and position warms through the normal `query_terms` path.

| Rule form | Behavior | Limits and errors |
|---|---|---|
| One-way (`sneakers → running shoes`) | Same-position DisMax (tie-breaker 0): best alternative score, not a sum; under `match` AND each slot stays required with alternatives optional inside it | — |
| Equivalence groups | Every member expands to every other | Groups under 2 members, duplicate/overlapping/self-referential members: `Invalid` |
| Phrases | Union of paths with preserved offsets: `"red sneakers"` matches `red running shoes`, rejects an intervening word; every expanded path keeps the requested slop | — |
| Bounds | 8 alternative paths per matched span, 16 per literal, truncated deterministically in declaration order | Longest match first, one pass, no recursive expansion |
| Coverage | Native queries, `match`, `match_phrase`, `match_phrase_prefix` (prefix applies to each path's last token), `multi_match` | Exact clauses (`term`, `terms`, `range`, `prefix` on `_id`, attribute filters, native `IN`) stay unexpanded — documented |
| Validation | — | Unknown versions, malformed JSON, empty phrases/rules, rules that expand only to themselves or analyze to nothing: `Invalid` naming `spock.synonyms` |

## The contract under all of it

Synchronous collection performs no remote reads: a query's exact terms, expanded terms, dictionary ranges and positions are warmed asynchronously, and every behavior above is pinned by cold tests asserting `sync.total_requests() == 0` on fresh readers — a warm cache cannot mask missing query I/O. Anything that parses but cannot be warmed is rejected with an error naming the syntax instead.
