# What is a search engine?

A search engine retrieves documents from a collection and returns the best matches first. A document can be a web page, a product, or a record with fields such as a title, body, and language. In full-text search, words in the query and words in those fields provide evidence about which documents to return.

Think of two operations in a query plan. A filter like `lang = 'en'` decides whether a document is eligible. An ordering like `ORDER BY score DESC LIMIT 10` decides which eligible documents make the first page. The search engine supplies that score from the query, the document, and statistics about the collection.

## Build an inverted index

Suppose the collection has three documents, each with a single searchable `body` field.

| Document | Body |
| --- | --- |
| A | Iceberg storage |
| B | Iceberg Iceberg storage on object stores |
| C | Storage on local disks |

At indexing time, an **analyzer** turns text into tokens. For this example, split into words and lowercase them. The analyzed terms are what the index looks up, so `Iceberg` and `iceberg` both produce `iceberg`. Analyzing query text with compatible rules lets it find those same terms.

An **inverted index** maps each term to a **postings list**. A posting identifies a document and can carry the positions of the term within its field. Here are two entries, with positions starting at 1.

| Term | Postings as document and positions |
| --- | --- |
| `iceberg` | A [1], B [1, 2] |
| `storage` | A [2], B [3], C [1] |

From the `iceberg` list we can see that two documents contain the term and that B contains it twice. With positions, the engine can check that `storage` immediately follows `iceberg` in both A and B. An index that stores positions typically also records term frequencies so scoring can read counts directly. See [Introduction to Information Retrieval on inverted indexes](https://www-nlp.stanford.edu/IR-book/html/htmledition/an-example-information-retrieval-problem-1.html).

## Execute a query

For `iceberg OR storage`, the engine looks up both postings lists. Their union is A, B, and C. For `iceberg AND storage`, their intersection is A and B. With lists sorted by document ID, both operations can advance through the lists in ID order. A phrase query such as `"iceberg storage"` additionally checks the positions in each document that contains both terms.

For ranked search, the scorer assigns each match a number. A bounded top-`k` heap is one way to keep the best results while processing matches. Once the heap is full, a hit replaces the lowest-scoring entry only when it ranks higher. The engine can then fetch the stored fields for those winners. This keeps retrieval of the original text off the scoring path.

## How Spock finds matches

Spock stores each Tantivy segment in a Puffin file. A search looks up query terms in each segment’s dictionary, then reads the relevant postings from cache or by fetching byte ranges from object storage. In the example, brackets show token positions. The OR query matches A and C in the first segment and B in the second. [Spock’s read path](https://github.com/vrajat/spock/blob/main/website/docs/how-it-works.md)

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="assets/segment-postings.png">
  <img src="assets/segment-postings.gif" width="800" height="540" alt="The Spock reader sends the iceberg OR storage query to both segments. It looks up the terms in each dictionary, reads their postings, and takes the union of live matches. Segment 1 yields A and C. Segment 2 yields B.">
</picture>

**Index storage** asks what the engine builds ahead of time. Start with [Inverted indexes and phrase queries](inverted-indexes.md) to see how postings and positions represent the text. **Query execution** asks how the engine uses those structures to answer one request. Start with [How a query runs](query-execution.md) to follow that request from text to results.
