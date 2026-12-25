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

**Restructured per PR #3 comment 236 (2026-12-25).** The page opens with the two questions that sort ingestion designs — when does new data become searchable (turbopuffer: at acknowledgment; Tantivy: at commit; Spock: at publication), and who consolidates the segments frequent publication leaves behind (Tantivy: the background merge policy; Spock: the operator). Tantivy is taught through the metadata lesson's B′/C batch as flush vs commit, under the guard that segment count is not commit count. Spock is the clean measurement — one segment per upsert load, operator merges across loads — making one-versus-ten a direct comparison of two resulting layouts: mean 16.9 vs 68.9 cold GETs including open (W1M on S3), cold p50 flat in one 30-query run per layout, warm p50 1.99 → 4.49 ms, $0.0067 → $0.0276 per 1,000 cold queries. Acceptance (the reviewer's): a reader can explain why a Tantivy commit can publish several segments, why Spock deliberately publishes one new segment per load with upserts, and which cost the benchmark actually measured (G15 the finished layouts; time-to-visibility per schedule labeled unmeasured).

The lesson explains how documents become segments and snapshots. Scope: Tantivy's writer — each worker thread builds a segment in its own memory arena and flushes at the budget; documents and deletes take monotonic opstamps; deletes queue as stamped operations; the commit applies queued deletes (a full replacement `.del` per touched segment), updates the segment inventory, and atomically replaces `meta.json`, which is the publish point. Then Spock's write path: no resident writer, a short-lived writer per batch with the merge policy off, one Puffin object per segment, and the Iceberg Append or Overwrite snapshot that makes the batch visible, with the measured request cost. The running example is the batch that adds C and updates B, carried from the deletes and metadata lessons. Out of scope: the `.del` format (deletes lesson), merge behavior (merging lesson), and read-side costs (query lessons).

Acceptance criteria:

- Two idea-led sections: **Writing in Tantivy** explains the mechanism with the A/B/C corpus; **Writing in Spock** is the implementation example and appears last.
- The lesson separates what exists before the commit (in memory, on disk, referenced by nothing) from what the commit publishes, and states the atomic `meta.json` replacement.
- The Spock section names the short-lived writer and the Iceberg snapshot as the publish point, and cites the measured batch cost with its workload.
- The figure uses the shared paper palette, a numbered caption, the GIF plus reduced-motion PNG, and regenerates deterministically through `render-figures.py`.
- Navigation adds the lesson to Index storage after Metadata for large search indexes, with one cross-link from the metadata lesson; no other wording changes.
- Length follows the author’s direction that mechanism belongs in the figure and the Spock section explains a variation, not a design: the Tantivy section’s prose carries only the opstamp rules and the publish point, and the Spock section carries each difference with its reason. At 857 words the lesson runs just past the family range (418–729) because it covers two systems.

Validate every statement against vendored Tantivy 0.27 (`index_writer.rs`, `segment_writer.rs`, `delete_queue.rs`, `segment_updater.rs`) and Spock's `src/format/segment.rs`, `src/table/snapshot.rs`, `src/bin/spock.rs`. Run `make learn-build`, check rendered links and assets, and inspect the lesson in a browser.
