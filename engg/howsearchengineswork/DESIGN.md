# Learning site revisions

## Research paper theme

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
