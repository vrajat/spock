# Query Execution

Search execution turns a request into ranked documents. Each step works with a different representation, starting with query text, then postings and document IDs, and finally the source documents returned to the caller.

Use the [three-document collection](index.md) and ask for the top two results in the `body` field for `iceberg OR storage`.

| Step | What passes to the next step |
| --- | --- |
| **[Analyze and build the query](analyze-query.md)** | Two fielded terms, `body:iceberg` and `body:storage`, joined by OR. The field analyzer normalizes the text so the terms can be looked up in the index. |
| **Find matches** | Document IDs from the union of the two postings lists within each segment. A and C match in the first segment, and B matches in the second. [Deletion vectors](deletes.md) hide deleted documents, and a filter such as `lang = 'en'` can further restrict eligible matches. |
| **Score and collect** | Scored document references. As Tantivy scores matches, the collector keeps up to two hits from each segment. It merges those lists and keeps the best two across the index. |
| **Fetch** | Spock fetches `_source` for A and B from the doc store. `title` and `body` are indexed but not stored. Each winning reference names a segment and a document ID within that segment. |

## Follow the request through Spock

Spock passes the query to Tantivy, whose searcher scores and collects hits across the open segments. A and B have the highest scores. Spock uses their document references to fetch `_source` from the doc store after collection. [Spock’s search path](https://spock.vrajat.com/how-it-works/reads/#reader-rounds)

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/query-execution.png">
    <img src="assets/query-execution.gif" width="720" height="352" alt="Spock analyzes iceberg OR storage for the body field. Tantivy reads postings, matches A and C in segment 1 and B in segment 2, and collects the highest-scoring references by segment and local document ID. A at 0.759 and B at 0.677 are the global top two. Spock fetches their stored source documents.">
  </picture>
  <figcaption><strong>Figure 1.</strong> Spock fetches stored source after Tantivy combines the highest-scoring references across segments.</figcaption>
</figure>

The scores decide which documents survive collection. [BM25](bm25.md) works out those scores from the same three documents. [How search engines skip scoring](pruning.md) is the next step, showing how a reader collects the exact top hits while skipping most scoring.

If the caller also adds `lang = 'en'`, Spock requires an exact match on the language attribute alongside the text match. If C has no `lang` attribute, the filter excludes it even though its body contains `storage`. The filter leaves the scores of A and B unchanged. [Spock’s filter clauses](https://spock.vrajat.com/opensearch/#query-clauses)
