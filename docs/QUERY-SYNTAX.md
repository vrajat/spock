# Native query syntax and parser settings

Spock runs native queries through Tantivy 0.27's `QueryParser` over the spock schema.
`title` and `body` are the default fields; `_id` (raw tokenizer, basic postings) and
JSON attributes (`attrs.<key>:value`) can be named explicitly. `_source` is stored only and is
not queryable. A query runs as two warm-up rounds (term dictionary, then postings/positions),
one synchronous collect step that makes no store request, and one stored-document round.

## Library and CLI settings

`spock::query::search::ParserOptions` carries the parser settings. `SnapshotSearcher::query` and
`SnapshotSearcher::search` use `ParserOptions::default()`; `query_with` and `search_with` take
explicit options. The CLI `spock query <q>` exposes the same settings.

| `ParserOptions` field | Default | CLI flag | Meaning |
|---|---|---|---|
| `conjunction_by_default: bool` | `false` (OR) | `--default-and` | Unnamed clauses combine with AND instead of OR |
| `field_boosts: BTreeMap<String, Score>` | empty | `--boost FIELD=SCORE` (repeatable) | Multiplier applied to every clause on the field |
| `allow_regexes: bool` | `false` | `--allow-regex` | Let `/pattern/` parse (execution remains unsupported; see below) |
| `fuzzy: BTreeMap<String, FuzzySetting>` | empty | `--fuzzy FIELD=DISTANCE[,prefix][,transpose]` (repeatable) | Make single-token literals on the field fuzzy (execution unsupported) |

Boost scores must be finite and non-negative. `ParserOptions` field names (`--boost`/`--fuzzy`)
name a schema field (`title`, `body`, `attrs`, `_id`), not a JSON path.

## OpenSearch `query_string` field resolution

The OpenSearch `query_string` clause uses the same grammar, parser options, warm-range plan and
synonym expansion, with one field-resolution difference: a bare field name that is not a schema
field resolves to the attribute `attrs.<field>` when `<field>` is a valid attribute key
(non-empty and without `.`). This is what makes stock Grafana's “Filter for value” clause
`container:"api"` match an attribute carried in the flattened `_source`; the response shape stays
flattened and unchanged.

Resolution follows the schema first: `title`, `body`, `_id`, `attrs`, `_source` and the configured
timestamp field (plus structured schema paths) win on collisions, so a bare field never falls
through to an attribute with the same name. Explicit `attrs.<key>` always addresses the attribute,
including on a collision; for example, with a document whose top-level `title` is `builtin-title`
and whose `fields` contains `"title": "attr-title"`, bare `title:"builtin-title"` matches,
`title:"attr-title"` matches nothing, `attrs.title:"attr-title"` matches, and
`attrs.title:"builtin-title"` matches nothing. A valid bare field naming an attribute no document
carries matches nothing rather than returning a field error. Unknown dotted bare names never
become nested attribute paths and keep the parser's field error. In the OpenSearch path an
explicit `attrs.<key>` key follows the DSL's attribute-key rule (non-empty and no `.`), so
`attrs.` and `attrs.a.b` are rejected with 400 `illegal_argument_exception` instead of executing
as raw JSON paths; the native parser's own behavior for such names is unchanged.

This resolution is OpenSearch-only: the native parser, library and CLI are unchanged — unknown
bare field names still fail and no implicit `attrs.` prefix is added. Field-name rewriting happens
before warm-range collection, all-negative repair and synonym expansion, so cold queries keep the
same zero-store-read sync step. The captured stock Grafana request and collision contract are pinned in
[`fixtures/grafana/README.md`](../fixtures/grafana/README.md).

## OpenSearch `query_string` trailing-prefix wildcard

In the OpenSearch `query_string` clause only, the first wildcard slice accepts one unquoted
trailing-prefix wildcard as the **entire** query text when `analyze_wildcard: true` is set:
`PREFIX*` (default fields `title` and `body`), `body:PREFIX*`, or `title:PREFIX*`. The prefix
case is preserved and analyzed by each searched field's configured analyzer (so Spock's legacy
analyzer lowercases both fields and does not split camelCase). A prefix must be non-empty, at
most 256 UTF-8 bytes, contain no other wildcard/regex/quote/boolean/group/boost characters, and
analyze to exactly one token per searched field; `analyze_wildcard: false` with a wildcard is a
400 `illegal_argument_exception`. `PREFIX*`/`body:`/`title:` are the only accepted fields;
`_id`, `attrs`, the configured timestamp, unknown fields, regex `/.../` outside the
prefix-equivalent regex slice below, quoted phrases, composition with
boolean/negation/boost/group syntax, and other wildcard shapes are explicit 400
`illegal_argument_exception` before any store read. Existing `*` match-all (including its
boolean compositions), quoted phrase-prefixes, ordinary `query_string` syntax, synonyms and
bare-attribute resolution are unchanged. The classifier inspects the parsed grammar AST leaves rather than raw text, so existing grammar nodes stay on the native path: quoted phrase-prefix nodes anywhere in Boolean/grouped strings (`body:"running sh"* AND NOT body:shuttle`), ordinary quoted phrases containing literal punctuation (`?`, `*`, punctuation), stars inside existing `IN` sets or range bounds (`title:IN [w1 w2*]`, `title:[w* TO w9]`, brace ranges), match-all `*`, and `field:*` all keep their existing behavior and warmed paths. Only unquoted wildcard literal leaves are candidates for this slice; a query mixing an unquoted wildcard with other Boolean clauses or an existing grammar node still follows the bounded wildcard rejection rules.

Warming enumerates the exact prefix dictionary ranges asynchronously across all searched fields
and segments up to **`MAX_WILDCARD_PREFIX_TERMS = 1_000` entries** for the clause, rejecting with
a 400 `illegal_argument_exception` naming the limit, field and prefix on overflow **before**
warming any postings or range; accepted requests warm the admitted postings (positions off) in
the following counted async round. Totals and histogram counts are exact, synchronous
collection makes zero store reads, and a warm repeat makes zero requests/rounds. There is no
index-format or analyzer change; general regex execution, camelCase subtoken splitting and the
`wildcard` query clause remain separate scopes. The native parser/library/CLI behavior in the
rejected table below is unchanged: an unquoted `run*` is still rejected there. The captured
Grafana requests and Spock-vs-stock analyzer differences are in
[`fixtures/grafana/README.md`](../fixtures/grafana/README.md).

## OpenSearch `query_string` prefix-equivalent regex

The first bounded regex slice accepts only a prefix-equivalent regex as the **entire**
`query_string.query` when `analyze_wildcard: true`: `/LITERAL.*/`, `body:/LITERAL.*/`, or
`title:/LITERAL.*/`. `LITERAL` is non-empty, at most 256 UTF-8 bytes, satisfies the same
wildcard prefix rules, and contains no regex metacharacter or `.` (`*`, `+`, `?`, `(`, `)`,
`[`, `]`, `{`, `}`, `|`, `^`, `$`, `\`, `/`), whitespace, control or query punctuation. Only
`LITERAL` (not the slashes or `.*`) is analyzed by each searched field's configured analyzer
and must yield exactly one non-empty token per field; Spock's configured `title`/`body`
lowercase and do not split camelCase. Default searches `title`+`body`; `body:`/`title:` select
one field. `analyze_wildcard: false` with this regex form is 400 `illegal_argument_exception`.

This form is semantically identical to `/LITERAL.*/` over full-key anchored term-dictionary
keys: the resulting term set is the same contiguous half-open prefix range as `LITERAL*`, so it
reuses the wildcard analysis, `prefix_bounds`, async dictionary enumeration, `MAX_WILDCARD_PREFIX_TERMS
= 1_000` entry cap across searched fields/segments, explicit 400 overflow before any postings
warm, counted warm rounds, exact totals/histogram counts, zero synchronous store reads and
warm-repeat zero requests/rounds. Grammar-AST classification accepts only a single top-level
`Regex` leaf with `None`/`title`/`body` field and the exact `LITERAL.*` pattern; quoted
punctuation phrases, quoted phrase-prefixes, `IN`/range-bound stars, match-all `*`/`field:*`,
ordinary query syntax, synonyms and bare-attribute resolution retain their existing paths.

Everything else regex is explicit 400 `illegal_argument_exception` before any store read:
`/Http.+/`, character classes, alternation, `.*` in the middle, anchors, flags, escapes,
composition with Boolean/group/boost/quotes, regex on `_id`/`attrs`/timestamp/unknown fields,
or `analyze_wildcard: false`. General regex expansion (non-contiguous dictionary matching) is
follow-up scope; the `regexp`/`wildcard` query clauses remain separate 501 unsupported forms;
camelCase analysis and field-picker discovery stay separate. On Spock's analyzed corpus the
captured `/Http.*/` yields the same expected hits/buckets as `Http*` (10 hits `[5,2,3]`;
`body:` 7 `[2,2,3]`; `title:` 5 `[4,1,0]`), not stock's 8-hit keyword-`title` reference.

## Supported syntax

| Family | Syntax | Warming on cold storage |
|---|---|---|
| Field scoping | `title:term`, `body:("a" OR "b")`, `attrs.<key>:value`, `_id:value` | Exact terms from `Query::query_terms` (`get_async` dictionary lookup, then `warm_postings`) |
| Default fields | bare terms search `title` and `body` | Same |
| Boolean | `AND`, `OR`, `NOT`, `+`, `-`, parentheses; OR by default | Same (recursive `query_terms`) |
| Query boost | `term^2`, `(a OR b)^0.5` | Same, no extra reads |
| Field boost | `--boost title=2` / `ParserOptions::field_boosts` | Multiplies scores; no extra reads |
| Exact phrase and slop | `"one two"`, `"one two"~2` | Exact terms with positions (`warm_postings(term, true)`); synonym-expanded paths keep the same slop |
| Phrase prefix | `"one tw"*`, `title:"one tw"*` | Prefix term expanded per segment with `warm_postings_range` on `[prefix, prefix_end)`, positions included and limit 50 |
| Term set | `title:IN [a b c]`, `attrs.group:IN [g1 g2]` | Exact terms from `Query::query_terms`; basic postings |
| Text range | `title:[a TO c]`, `body:{a TO c}`, `title:[a TO *]`, `title:[* TO c]`, `_id:[x TO y]` | Range expanded per segment with `warm_postings_range` (dictionary range plus postings range, no positions) |
| Match all | `*` | No reads; `AllQuery` |
| Attribute filter | `--filter key=value` | Exact term, `ConstScoreQuery(TermQuery, 0)` under `Must` |

`field:*` is an exists query in Tantivy and requires a fast field. None of the spock schema
fields is fast, so it is rejected with `Error::Unsupported`.

An all-negative clause (a leading `NOT` or `-` with no positive sibling, including one nested
under `AND` or `OR` such as `error AND NOT timeout`, and a pure `NOT timeout`) matches every
document except those the excluded clauses match. Spock repairs such a clause with a match-all
arm, the same repair Tantivy applies leniently; the arm scores 1.0, so a positive conjunction's
score includes it. A clause with a positive sibling (`error NOT timeout`, `error -timeout`) is
unchanged.

## Query-time synonyms

When the snapshot's `spock.synonyms` dictionary is not empty, plain text literals and phrases
in the native query syntax expand it:

- A match is a single text literal (or a multi-token literal such as a quoted phrase or a
  hyphenated word) on `title`/`body`, whether named or reached through the default fields.
  The literal is analyzed by the field's analyzer and its rule phrases are normalized by that
  same analyzer at query construction: lowercasing, stop-word removal and stemming are the same
  as indexing, so `sneakers -> running shoes` works on an `en_stem` field and matches
  `Running-shoes`. Directional `rules` expand one way; `groups` are symmetric equivalence
  groups. Duplicate alternatives are deduplicated.
- Rules match the analyzed token sequence left to right with the longest matching phrase and
  are applied once (alternatives are not recursively expanded). A phrase becomes the union of
  the original path and paths with one matched span replaced by an alternative. Each path is a
  `PhraseQuery` with the analyzer's offsets (a stop-word gap stays a gap), so
  `"red sneakers"` matches `red running shoes` but not `red running big shoes`, and replacing a
  multi-token input to `sneakers` still matches the expanded phrase in order. A single-token
  title/body literal is a `TermQuery`. Different paths combine in a `DisjunctionMaxQuery`
  (tie-breaker 0): a document scores the best matching path, not the sum of paths. Each
  expanded path keeps the query's requested slop (`~N`) applied independently: slop 0 requires
  exact adjacency on every path, while `"red sneakers"~1` lets one intervening word sit in the
  expanded path (`red running big shoes`) or in the original path (`red big sneakers`) and
  still rejects two intervening words. Under boolean operators, a synonym-expanded literal
  keeps its slot semantics (for example `sneakers AND light` requires the expanded `sneakers`
  clause and `light`).
- Expansion is bounded: at most 8 alternative paths per matched span and 16 paths per
  literal/phrase, dropping excess alternatives/paths deterministically in rule declaration order
  (directional rules in `BTreeMap` key order, then groups and alternatives in listed order).
- If a rule's alternative analyzes to no tokens on that field (for example a stop word removed
  by the field analyzer), that alternative is skipped; the original query path remains. A rule
  whose match or every alternative analyzes to nothing under both index analyzers is rejected
  when the dictionary is created or loaded.
- Expansion happens at query construction. Every original and alternative term is reported by
  `Query::query_terms` (with positions for phrase terms), so the normal warm-up loads every
  expanded posting and position before the synchronous step; no additional range warm plan is
  needed. Cold tests assert zero store requests in the sync step for expanded queries.

Not synonym-expanded: phrase prefixes (`"a b"*`), `IN [...]` term sets, ranges, attribute
literals/filters, and fields configured fuzzy (`--fuzzy`). These remain exact or prefix
lookups. When no literal matches a rule, native queries use Tantivy's `QueryParser` output
unchanged. Invalid or unknown-version dictionaries are rejected at open/refresh with
`Error::Invalid` naming `spock.synonyms`.

## Rejected syntax and settings

The parser may accept these forms, but cold-storage execution returns `Error::Unsupported` with
a message naming the syntax, before any store read:

| Form | Why rejected |
|---|---|
| `field:*` exists query | Tantivy `ExistsQuery` needs a fast field; spock's fields are not fast |
| `field:/pattern/` regex | `allow_regexes` is off by default (parse error from Tantivy). When enabled, the query parses into `RegexQuery`, whose term-dictionary automaton expansion cannot be warmed through the public async API; execution is rejected. Native/CLI regex remains rejected; the OpenSearch `query_string` prefix-equivalent `/LITERAL.*/` slice above is the only supported regex form |
| Fuzzed field terms (`--fuzzy FIELD=DISTANCE`) | `QueryParser` turns matching literals into `FuzzyTermQuery`; its Levenshtein automaton expansion is not pre-warmable with the public async API, so execution is rejected |
| Range on `attrs` (JSON) | `RangeQuery` on JSON requires a fast field; `attrs` is not fast |
| Phrase or phrase-prefix on a JSON field (`attrs.<key>:"a b"`, `attrs.<key>:"a b"*`) | Fail-closed rejection with `Error::Unsupported` before warming: phrase semantics on JSON fields are unsupported — with a splitting tokenizer the phrase would only fail at collection (`Basic` postings, no positions), and the prefix form is a parser error even with today's `raw` tokenizer. A quoted multi-word value previously matched exactly under `raw` (one term); for an exact multi-word attribute lookup use `--filter <key>="a b"` or the DSL `term` clause |
| Single-word wildcard strings (`run*`) | Tantivy's grammar keeps `*` in the unquoted phrase and the analyzer drops it, so left alone `run*` silently matches `run`. Spock rejects unquoted trailing-`*` wildcards with `Error::Invalid`; a quoted single-token phrase prefix such as `"run"*` is parsed as a prefix literal and `QueryParser` rejects it with `PhrasePrefixRequiresAtLeastTwoTerms` (`Error::Invalid`). Only `"two words"*` phrase prefixes expand |

Adjacent policy for sets and ranges: inside an `IN` set or a range bound a trailing star
tokenizes away and the element matches exactly — `title:IN [w1 w2*]` matches `w2`, and
`title:[w* TO w9]` treats the bound as `w` (Tantivy parity). Set elements and range bounds
become fully warmed exact terms, so there is no unwarmed-expansion trap there and no
rejection applies.

## Cold-storage warming and resource limits

- Phrase prefixes expand at most **50 terms per segment** (`QueryParser` builds
  `PhrasePrefixQuery` with Tantivy's default `max_expansions = 50`, which the parser does not
  expose). Warming uses the same limit, so a broad prefix does not warm terms the scorer will
  not read. Terms beyond the 50th lexicographic expansion are not matched, as in Tantivy.
- Text ranges have **no expansion cap**: warming reads the term dictionary range and the
  contiguous postings span from the first to the last matching term in each segment (positions
  are not read for ranges). A broad range therefore warms most of that field's postings in every
  matching segment; narrow ranges stay proportional to the terms and postings they cover.
- Plain exact-term and phrase queries keep the original **two** warm rounds (dictionary lookups,
  then postings/positions). Queries with phrase-prefix or range expansions count the expansion
  phase as two rounds (term dictionary, then postings/positions); with exact terms also present
  (phrase prefix) the query uses three warm rounds and four query rounds including stored docs,
  while an expansion-only query such as a bare range uses two warm rounds and three query
  rounds.
- The synchronous `collect` step performs no store reads; tests assert zero requests and zero
  rounds after `warm` for every supported family, including nested combinations.

## Verification

`tests/query_parser.rs` exercises every supported family and nested combinations on a cold
`file://` index with the sync zero-request assertion, compares counts, hits and scores against an
in-memory Tantivy reference (`ParserReference`), runs phrase-prefix fixtures over two segments
with separate deletes so expansion and positional reads are exercised in both segments, tests
the 50-term broad-prefix cap and a broad range, and checks the CLI flags and unsupported-query
errors.
