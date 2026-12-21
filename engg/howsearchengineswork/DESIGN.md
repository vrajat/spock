# Learning site revisions

The lead review found that a beginner has to learn storage terms before seeing what a search engine does, and that the storage and query pages omit details needed to connect the examples to Spock. This revision addresses the seven improvements in [PROGRESS.md](PROGRESS.md). The candidate topics stay in the backlog for separate lessons.

## Page plan

- **Home and inverted indexes.** Introduce filtering and ranking, leave the postings walkthrough to the inverted-index lesson, and connect the language-filter example to query execution.
- **Segments.** Explain segment-local document IDs, `_source` retrieval, the single suffix GET used to open a segment, and how segment count affects cold requests. Update the layout figure to show what the footer indexes and what the suffix GET covers.
- **Query execution.** Follow the eligibility filter and the `_source` fetch through the search. Defer the discussion of request rounds and cold and warm query costs to a storage lesson.
- **BM25.** Define and link the first mention of a snapshot, then explain the one-byte field-length encoding alongside the scoring example.
- **Build and navigation.** Add dedicated build and serve targets, align shared Zensical settings with the Spock site, and point implementation references to the rendered site.

## Validation

Check technical statements against the reader and schema code and the [published benchmark inputs](../../website/docs/cost.md). Build with Zensical, check rendered internal links and images, and review the layout figure at desktop and mobile widths.
