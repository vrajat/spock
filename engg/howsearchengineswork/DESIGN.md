# Learning site revisions

## Analyze and build the query

Under Query execution, group an overview and three short lessons as **Analyze and build the query**. Retain the overview URL. Follow the same footwear corpus through each lesson so the reader can predict the terms for D1, explain how a phrase resolves, and see why the synonym matches D3.

- **Overview.** A workflow shows the document and query paths through Tantivy's field analyzer and the positions used to match a phrase.
- **Analyze text.** A token trace makes tokenizer, filters, byte offsets, and positions visible. Compare Tantivy's per-field pipeline with OpenSearch's separate search analyzer and SQLite FTS5's stemming and substring choices.
- **Build a query.** Show the input syntax, query tree, and resulting reads. Use Tantivy for the worked example and compare text parsing, structured requests, and direct query construction.
- **Expand synonyms.** Use the two-path figure and results table to explain phrase alternatives. Compare Spock's query rewrite, OpenSearch's search-time token graph, and index-time expansion.

Use [Spock's capability matrix](../../docs/CAPABILITIES.md) and [native syntax documentation](../../docs/QUERY-SYNTAX.md) for product behavior. Validate the examples with the local CLI fixture. Regenerate the figures, run `make learn-build`, and inspect navigation, text, and figures at desktop and phone widths.

## Terminal-style theme

The site follows the look of [OpenData's Log announcement](https://www.opendata.dev/blog/announcing-opendata-log): a white page, monospace headings, one blue accent, and black-and-white figures drawn on a character grid. [UI-DESIGN.md](../../howsearchengineswork/UI-DESIGN.md) is the spec.

Lesson wording, URLs, anchors, search, and navigation stay as they were. Each figure keeps its facts, and each animation keeps its stages. Accept the theme under the same conditions as the research paper theme below, which it replaces.

## Research paper theme (superseded)

Readers should be able to follow an inverted-index walkthrough with the same visual cues they would find in a computer science proceedings paper. Use LaTeX-like serif typography, a ruled masthead, numbered figure captions, restrained rules around tables, and diagrams that use the same paper and ink palette as the lessons. Keep one reading column at web widths, with site and section navigation available beside it or in a mobile drawer.

The theme covers the learning site’s eight pages and its existing figures. Keep lesson wording, URLs, anchors, search, and navigation. Redraw diagrams from editable generators with a shared palette. Animated figures keep their existing stages and provide a matching still for reduced motion. [AGENTS.md](../../AGENTS.md) records the maintenance workflow.

Accept the theme when the site builds, all local links and images resolve, figures regenerate deterministically, and desktop and mobile checks cover navigation, typography, caption layout, dark mode, and reduced motion. Leave a live Zensical preview running on a dedicated port.

## Earlier lesson revisions

The lead review found that a beginner has to learn storage terms before seeing what a search engine does, and that the storage and query pages omit details needed to connect the examples to Spock. This revision addresses the seven improvements in [PROGRESS.md](PROGRESS.md). The candidate topics stay in the backlog for separate lessons.

## Page plan

- **Home and inverted indexes.** Introduce filtering and ranking, leave the postings walkthrough to the inverted-index lesson, and connect the language-filter example to query execution.
- **Segments.** Explain segment-local document IDs, `_source` retrieval, the single suffix GET used to open a segment, and how segment count affects cold requests. Update the layout figure to show what the footer indexes and what the suffix GET covers.
- **Query execution.** Follow the eligibility filter and the `_source` fetch through the search. Defer the discussion of request rounds and cold and warm query costs to a storage lesson.
- **BM25.** Define and link the first mention of a snapshot, then explain the one-byte field-length encoding alongside the scoring example.
- **Build and navigation.** Add dedicated build and serve targets, align shared Zensical settings with the Spock site, and point implementation references to the rendered site.

## Validation

Check technical statements against the reader and schema code and the [published benchmark inputs](../../website/docs/cost.md). Build with Zensical, check rendered internal links and images, and review the layout figure at desktop and mobile widths.

## Deletes in immutable segments

The lesson explains how a search index changes visible documents without changing an existing segment. Its scope is deletes and replacement during upsert, deletion companions, snapshot visibility, query-time filtering, and the live-only segment written by merge. Snapshot expiration and garbage collection remain out of scope except for explaining that they later remove objects no kept snapshot needs.

At preview direction, the lesson assumes a storage design in which Iceberg stores Tantivy's `.del` file directly as the deletion-vector payload. One Tantivy serialization implementation handles the payload on both write and read; Iceberg manages the related files rather than defining a second bitmap encoding. This is the lesson's assumed design, not a claim about the current Roaring-based implementation in `src/format/dv.rs`.

The explanation has two idea-led sections: **Deletes and Updates in Tantivy** establishes the companion-file model with one segment and then an update across segments; **Deletes and Updates in Spock** explains how Iceberg manages segments and their delete vectors. It uses the existing A/B/C corpus, a query diagram, compact tables and bullets instead of long explanatory paragraphs. Acceptance criteria:

- The single-segment example shows that Tantivy writes a companion `.del` alive bitset instead of editing postings or stored documents.
- The many-segment example shows both a delete and the old version hidden by an upsert, with independent segment-local delete state.
- Iceberg is presented as the container that relates segment and `.del` files through snapshots; the same Tantivy serializer processes the DV payload on both sides.
- Spock appears only in the final implementation section.
- The query example removes deleted matches before collection and source fetching, while noting that collection statistics retain deleted documents until merge.
- Navigation and contextual links make the lesson discoverable, and the static diagram remains legible at desktop and mobile widths.

Validate Tantivy format statements against Tantivy 0.27's alive-bitset, segment metadata, and delete-advance code. Keep the assumed storage direction distinct from the current implementation in project records. Run `make learn-build`, check rendered links and assets, and inspect the lesson and diagram in a browser.

## Merging segments

The lesson explains what a merge does and what it buys back. Scope: Tantivy's live-only merge (alive bitsets applied, deleted documents dropped, local IDs renumbered, no delete companion in the output), what merging buys back (fewer segment readers, reclaimed bytes, corrected BM25 statistics) and its price (write-path rewrite, a new cold object for a warm reader, old files retained until expire), plus Spock's maintainer operation: the pick policy, fan-in rounds with Tantivy's own policy disabled, the atomic Replace snapshot with stale retries, the exact token-total patch, and the measured W1M costs. Out of scope: automatic background policies, since Spock merges only on request, and how expiration and garbage collection pick files, which stay with the deletes lesson's pointers.

Acceptance criteria:

- Two idea-led sections: **Merging in Tantivy** explains the mechanism generically, continuing the A/B/C corpus from the deletes lesson; **Merging in Spock** is the implementation example and appears last.
- The example shows S1, S2 and S3 becoming one live-only segment with renumbered local IDs and no delete file.
- The buys-back cites the measured cold GET counts per segment count, and the price cites the measured merge cost and the storage drop after expire, labeled as the W1M S3 run.
- The statistics claim links back to the BM25 and deletes lessons, and navigation and cross-links make the lesson discoverable.
- The diagram regenerates from a script under `howsearchengineswork/scripts/` and stays legible at desktop and mobile widths.

Validate every statement against `src/maintainer/merge.rs`, `src/table/snapshot.rs`, `src/maintainer/tokens.rs`, `src/bin/spock.rs` and Tantivy 0.27's merger code. Run `make learn-build`, check rendered links and assets, and inspect the lesson in a browser.

## Ingestion in search engines

The lesson follows B′ and C through a choice about when to publish. Tantivy shows the trade-off between making B′ searchable sooner and publishing both documents in one segment. Its background merge policy can reduce the number of segments later. Turbopuffer lets queries scan fresh rows in a durable WAL while its indexer builds a larger batch in the background. Spock builds one segment before publishing each load with upserts. An operator merges across loads.

The [lesson](../../howsearchengineswork/docs/ingestion.md) uses one static graph in the Spock section. It shows mean S3 GETs per cold query, including open, for the same W1M corpus loaded in 1, 2, 5 and 10 batches. The [generator](../../howsearchengineswork/scripts/ingestion.py) reads the same [benchmark summary](../../website/data/w1m-s3.json) as the public site. G15 measures the cost of the finished layouts. The lesson explains the freshness trade-off through the example and leaves time to first visibility unmeasured.

Verify Tantivy's flush, commit, and background merges against its 0.27 writer, turbopuffer's log reads against its architecture documentation, and Spock's one-segment build and publication against `src/format/segment.rs` and `src/writer.rs`. Regenerate the graph through `render-figures.py`, run `make learn-build`, and inspect the lesson, figure, and navigation at desktop and mobile widths.

## The background merger

The chapter under Ingestion, after the overview, follows the machinery that keeps the live segment count under control while a writer keeps publishing: the policy that picks merge candidates, the background execution that runs rewrites alongside indexing, and the published replacement that readers pick up on reload. Scope: candidate selection by size class, an illustrative four-to-one policy beside Tantivy 0.27's actual log-merge defaults (the 8-segment level threshold, the 10,000-document floor, the 1.7x level width, the 10,000,000-document cap); the selection-to-execution boundary in the segment updater; in-merge exclusion; reader visibility through the `meta.json` swap and reload lag; mid-merge deletes applied to the fresh output; the falling-behind arithmetic with its two waits, waiting for enough eligible segments versus eligible work waiting for execution; the window before larger outputs need merging; and the scheduling contrast, where Tantivy selects and runs merges automatically while Spock consolidates within a load and leaves cross-load merges to the operator. The falling-behind section closes with what an operator can observe, mapped to what exists (`spock info`, benchmark phases) and what does not (in-flight merge state).

Out of scope: what happens inside a merge (postings, delete state, renumbering, the measured merge request cost) stays with the [Merging segments](../../howsearchengineswork/docs/merging.md) lesson, which remains under Index storage; the freshness trade-off between batch schedules stays with the [ingestion overview](../../howsearchengineswork/docs/ingestion.md); benchmark methodology stays on the public site. The timeline's publish cadence, merge durations, and counts are illustrative arithmetic, labeled as such in the prose, the caption, and the figure subtitle; the only measured claims are the layout request costs (the overview's benchmark) and G14's merge throughput (81.9 s on S3, 16.1 s local, 1.02 GiB read, 0.93 GiB written).

Acceptance criteria:

- A reader can explain what triggers the example merge, when it reduces the published segment count, and why a steady stream of commits can outpace consolidation, distinguishing the wait for enough eligible segments from the wait for execution capacity.
- Every Tantivy statement matches 0.27's `log_merge_policy.rs` and `segment_updater.rs`; every Spock statement matches the per-load builder in `src/format/segment.rs` and the maintainer merge in `src/maintainer/merge.rs`.
- The figure regenerates deterministically from the [generator](../../howsearchengineswork/scripts/background-merger.py), registered in `render-figures.py`, and the page links from the overview and from the merging lesson.

Verify the Tantivy claims against the vendored 0.27 sources, the Spock comparison against `src/format/segment.rs` and `src/maintainer/merge.rs`, regenerate the figure through `render-figures.py`, run `make learn-build`, and inspect the chapter, figure, and navigation at desktop and mobile widths.

## Partitioning a search index

The chapter under Index storage, after Metadata, follows the editor's complete draft (PR comment 420). It opens with the two decisions at different points in the read path: Quickwit ruling out a split by its timestamp bounds before opening it, and Tantivy ruling out a required term by looking it up after opening a segment. One survey section carries the three systems for the shared search (the `checkout` logs for `timeout` on December 20): OpenSearch's routing value choosing a shard at indexing and narrowing the request at search while each selected shard still runs the date filter and text query; Quickwit's split time bounds and tag metadata consulted before a split opens, with ingestion partitioning by service making the tag useful; Loki's label-index stream selector, the time window limiting chunks, and the `|= "timeout"` literal-substring filter checked when the chunk is read, plus one separate sentence on Bloom acceleration skipping chunks that lack a requested structured-metadata value. The Tantivy section traces the term lookup (`TermWeight`, the `EmptyScorer` on an absent term, postings identifying matching documents without scanning stored log lines) and the fast-field date check inside the open segment. A short section on selecting shards by predicted relevance carries the Kulkarni and Callan GOV2 result with the average-results caveat. The Spock close states what a load writes, what the manifests record, that the reader opens or reuses every live segment, that there is no configurable search partitioning and no query-predicate narrowing of manifest entries, and that the schema has no date fast field.

Out of scope: score skipping (the How search engines skip scoring chapter, which links here one-way); the fast-field storage mechanics stay with the Metadata lesson; the six-segment date inventory is gone. The chapter carries four small figures, one beside each engine passage, in the shared palette with editable generators and numbered captions: OpenSearch drawn as routing (the routing value through a hash to one selected shard, the other shards crossed with no request, the selected shard still running the full query); Quickwit drawn in the shape of an Iceberg pruning diagram (split metadata separate from the split objects, time ranges and a tag in the metadata, one split struck out, an open arrow only to the candidate, with the Iceberg scan planning link on the manifest comparison); Loki drawn with the label index outside the chunks (the service mapping to a stream, the window ruling out one chunk, the line filter on the chunk that is read); and Tantivy drawn in the shape of a Parquet pruning diagram (the opened segment as a container holding the term dictionary and postings, the absent-term branch ending at the dictionary, the present-term branch following the entry to postings, with the Parquet page index link on the boundary analogy). Each figure names the structure consulted and the read or request avoided. The chapter carries no roadmap sentences, repeated work-avoided summaries, or the phrases "structure beside the documents", "takes the second moment", "the softer question", or "a distinction Metadata owns".

Acceptance criteria:

- Each section states what the system reads and which work that saves, at the draft's level of detail and tone.
- Each figure names the structure consulted and the read or request avoided, makes the read boundary visible, regenerates deterministically through `render-figures.py`, and stays legible at mobile widths.
- The Tantivy statements match the vendored 0.27 term query sources, and every source link sits with the claim it supports.
- The published result carries its collection, baseline, and metric with the average-results caveat.
- The Spock close states the facts and ends there.

Run `make learn-build` and inspect the chapter at desktop and mobile widths.

## How search engines skip scoring

The chapter under Query execution, after BM25, at `/pruning/` (the file name stays `pruning.md`), follows the editor's complete copy (PR comment 432) as the basis, with the plain-WAND section added per PR comment 441. One job: how block-max WAND skips scoring while the top k stays exact. Scope: the opening reframe (the bound tells the collector which scores it can skip, and a block can still contain matching documents); the cutoff section (the 1.2 and 0.9 example, displacement, and the tie rule settling whether a range that can tie needs consideration); the plain-WAND section (Weak AND or Weighted AND expanded, the original operator checking whether matching terms contribute enough weight, the weights as upper bounds on term scores with the collector's cutoff as the threshold, and the three-step trace at cutoff 1.2 with its three-panel figure: the cursors and bounds before the pivot, the cumulative bound reaching 1.4 making document 5 the pivot with the seek skipping document 2, and the score replacing the second hit to raise the cutoff, with a note introducing block-max WAND's check at the pivot); the block-max section (the postings blocks covering the pivot, skipping past a block boundary when their sum is below the cutoff, and the verified GOV2 result from Table 1); how Tantivy computes the bound (the skip entry's fieldnorm ID and encoded term frequency, the query's BM25 weight applied to them, per-term bounds added at query time, and each term's own postings list and block boundaries, with the skip.rs link); the `TopDocs` mechanics (the k-th score as cutoff, the live check before raising it, ties favoring the lower document ID, and the block-max union's document ID order settling ties, with the score collector link); the dispatch distinction in one paragraph with the boolean weight link; and the Spock close (`Count` plus `TopDocs` together means Tantivy visits every matching document to collect both, the benchmark's `--no-count` path requests only `TopDocs` so an eligible term query can skip scoring, and the constant-score attribute filters leave the specialized path). The counting story is corrected throughout: no separate-pass framing, and a block may contain matches that cannot enter the top k.

Out of scope: narrowing before reading (the Partitioning chapter owns it); the date range trace and eligibility survey are gone; the implementation details of the block-max check stay in the Tantivy section. The chapter carries one figure, the three-panel WAND trace with its block-max note, regenerating deterministically through `render-figures.py`. Counts and scores are illustrative where used.

Acceptance criteria:

- The chapter follows the dictated copy, with the existing source links on their claims.
- The dispatch distinction is explained in prose and linked to the source.
- The counting claims match `Warmed::collect` and `Warmed::collect_top` in `src/query/search.rs`: `Count` plus `TopDocs` uses the per-document collection path, and only the top-hits-only collector keeps the threshold.
- The title signals the scope, and the nav label and sibling links use it.

Run `make learn-build` and inspect the chapter at desktop and mobile widths.
