# How a query runs

Search execution turns a request into ranked documents. Each step works with a different representation, starting with query text, then postings and document IDs, and finally the stored fields returned to the caller.

Use the [three-document collection](index.md) and ask for the top two results in the `body` field for `iceberg OR storage`.

| Step | What passes to the next step |
| --- | --- |
| **Analyze and build the query** | Two fielded terms, `body:iceberg` and `body:storage`, joined by OR. The field analyzer normalizes the text so the terms can be looked up in the index. |
| **Find matches** | Document IDs from the union of the two postings lists within each segment. A and C match in the first segment, and B matches in the second. |
| **Score and collect** | Scored document references. As Tantivy scores matches, the collector keeps up to two hits from each segment. It merges those lists and keeps the best two across the index. |
| **Fetch** | The stored fields for A and B. Each winning reference names a segment and a document ID within that segment. |

## Follow the request through Spock

Spock passes the query to Tantivy, whose searcher scores and collects hits across the open segments. A and B have the highest scores. Spock uses their document references to fetch the stored text after collection. [Spock’s search path](https://github.com/vrajat/spock/blob/main/src/query/search.rs)

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="assets/query-execution.png">
  <img src="assets/query-execution.gif" width="800" height="540" alt="Spock analyzes iceberg OR storage for the body field. Tantivy reads postings, matches A and C in segment 1 and B in segment 2, and collects the highest-scoring document references. A at 0.759 and B at 0.677 are the global top two. Spock fetches their stored text.">
</picture>

The scores decide which documents survive collection. [BM25](bm25.md) works out those scores from the same three documents.
