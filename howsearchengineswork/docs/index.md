# What is a search engine?

A search engine retrieves documents from a collection and returns the best matches first. A document can be a web page, a product, or a record with fields such as a title, body, and language. In full-text search, words in the query and words in those fields provide evidence about which documents to return.

Think of two operations in a query plan. A filter like `lang = 'en'` decides whether a document is eligible. An ordering like `ORDER BY score DESC LIMIT 10` decides which eligible documents make the first page. The search engine supplies that score from the query, the document, and statistics about the collection.

## A three-document example

Suppose the collection has three documents, each with a single searchable `body` field.

| Document | Body |
| --- | --- |
| A | Iceberg storage |
| B | Iceberg Iceberg storage on object stores |
| C | Storage on local disks |

The query `iceberg OR storage` matches all three documents. If the caller asks for two results, the engine scores the matches and returns the two highest-ranked documents.

[Inverted indexes and phrase queries](inverted-indexes.md) shows how the engine finds these matches. [How a query runs](query-execution.md) follows the request from query text to ranked results and shows where `lang = 'en'` fits.
