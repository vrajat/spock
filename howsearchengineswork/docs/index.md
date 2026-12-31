# What is a search engine?

A search engine finds the documents that match a query and returns the best ones first. Suppose a collection holds three documents, each with one searchable `body` field.

| Document | Body |
| --- | --- |
| A | `Iceberg storage` |
| B | `Iceberg Iceberg storage on object stores` |
| C | `Storage on local disks` |

The query `iceberg OR storage` matches all three. Ask for two results and the engine returns A, then B. A comes first even though B mentions `iceberg` twice.

These lessons explain how the engine gets that answer without reading every document, and why A beats B.

## From query to results

1. **Match.** Look up `iceberg` and `storage` in an index that lists the documents containing each term. A and B contain `iceberg`. All three contain `storage`.
2. **Score.** Give each match a number that estimates how relevant it is. The score uses how often a term occurs in the document, how rare the term is in the collection, and how long the document is. A is short, so its one mention of `iceberg` counts for more.
3. **Fetch.** Read the original text of the two winners. C matched, but nobody asked for a third result, so its text stays on disk.

## Matching and ranking are separate decisions

If you know SQL, a filter such as `WHERE lang = 'en'` decides whether a document is eligible. `ORDER BY score DESC LIMIT 2` decides which eligible documents make the page. A search engine does both. The words in the query do two jobs, because they select the matches and also supply the evidence for the score.

| Change to the query | What happens |
| --- | --- |
| `iceberg AND storage` | C stops matching. A still ranks above B. |
| Add the filter `lang = 'en'` | Documents without that value stop matching. The scores of the rest stay the same. |
| Ask for one result | The same three documents match. Only A is fetched. |

## Where to go next

- **Index storage** starts with [Inverted indexes and phrase queries](inverted-indexes.md) and covers what the engine writes to disk and how it handles deletes and merges.
- **Ingestion** starts with [when to publish a batch](ingestion.md) and explains what that choice costs readers.
- **Query execution** follows [this same query](query-execution.md) from text to ranked results.

Most lessons use A, B, and C, so you can check each step by hand. A lesson that needs dates or log lines introduces its own. The examples run on Tantivy, a search library, and on Spock, which stores Tantivy indexes on object storage.
