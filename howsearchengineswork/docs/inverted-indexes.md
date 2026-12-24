# Inverted indexes and phrase queries

An inverted index gives the engine the documents that contain a term. A phrase query also needs to know where each term occurs.

## Find documents with postings

Use the three bodies from [What is a search engine?](index.md). A **term dictionary** maps each analyzed term to its **postings list**. Each posting names a document and, in a positional index, the positions where the term occurs in that field. Positions below start at 1.

| Term | Document postings: positions |
| --- | --- |
| `iceberg` | A [1], B [1, 2] |
| `storage` | A [2], B [3], C [1] |
| `on` | B [4], C [2] |
| `object` | B [5] |
| `stores` | B [6] |

For `iceberg AND storage`, intersect the document IDs in the two postings lists. A and B contain both terms and satisfy the AND query.

In a sorted intersection, advance the cursor with the smaller document ID. When the two IDs agree, emit the match and advance both cursors. The search can stop as soon as one list runs out. Spock’s first segment gives a small example.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/postings-intersection.png">
    <img src="assets/postings-intersection.gif" width="800" height="540" alt="In Spock’s first segment, the iceberg list contains A and the storage list contains A and C. Both cursors start at A, so the AND query emits A. The iceberg list then runs out, so the intersection ends.">
  </picture>
  <figcaption><strong>Figure 1.</strong> A sorted postings intersection emits A and stops when the first list is exhausted.</figcaption>
</figure>

## Check a phrase with positions

For the exact phrase `"iceberg storage"`, the engine also checks positions. In A, `iceberg` at position 1 is followed by `storage` at position 2. In B, `iceberg` at position 2 is followed by `storage` at position 3, so both documents match.

The positional check generalizes to longer phrases. For `"iceberg storage on"`, align the lists so `storage` is one position after `iceberg`, and `on` is two positions after it. B has the sequence at positions 2, 3, and 4. A hypothetical body `Iceberg on storage` would pass the AND check and fail the phrase check because the terms appear in a different order.

Repeated terms make positions especially useful. In B, `iceberg` occurs at both 1 and 2. The phrase `"iceberg iceberg"` matches because the second occurrence is immediately after the first. A document-level intersection alone cannot distinguish this from two occurrences separated by other words.

Positions depend on the analyzer and field. The indexer and query parser need compatible tokenization, normalization, and position rules. A phrase over a title field uses that field's positions; occurrences in a title and body cannot be joined as if the fields were one continuous string. Some analyzers remove stop words or emit tokens at adjusted positions, so phrase behavior follows those analyzer choices. For positional postings and phrase processing, see Stanford's [Introduction to Information Retrieval](https://www-nlp.stanford.edu/IR-book/html/htmledition/positional-indexes-1.html).

## Trace a phrase query in Spock

Spock indexes positions for `title` and `body`. For a `match_phrase` query over `body`, it analyzes the query text and passes the terms and their offsets to Tantivy. Tantivy checks positions for candidate documents within each segment. [Spock’s query clauses](https://spock.vrajat.com/opensearch/#query-clauses)

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/phrase-positions.png">
    <img src="assets/phrase-positions.gif" width="800" height="540" alt="Spock reads the postings for iceberg and storage in each segment. Both terms occur in A and B. The phrase matches A at positions 1 and 2, and B at positions 2 and 3.">
  </picture>
  <figcaption><strong>Figure 2.</strong> Position checks find the phrase in A and B across two segments.</figcaption>
</figure>
