# What’s inside a segment?

A **segment** is a self-contained index for a subset of the documents. A searcher can query several segments and combine their results. Each segment has its own document IDs, so the searcher identifies a hit by its segment and its local ID. Two segments can each have a document numbered 0. [Tantivy’s document address](https://docs.rs/tantivy/latest/tantivy/struct.DocAddress.html)

## The segment on disk

Tantivy gives each segment several component files. Spock packs them into one Puffin object. The footer records each blob’s byte offset and length, so the reader can find a component and read just the byte ranges it needs. [Spock’s segment format](https://github.com/vrajat/spock/blob/main/website/docs/how-it-works.md#segment-files)

![Cutaway of a Spock segment object. Tantivy’s component files hold fast fields, field lengths, postings, positions, stored documents, and the term dictionary. The object ends with segment metadata, cached open-time bytes, and a Puffin footer that points back to the blobs.](assets/segment-layout.png)

## Different reads, different structures

Suppose a segment contains A, `Iceberg storage`, and C, `Storage on local disks`, from [the example corpus](index.md). Follow a search through three kinds of reads.

| What the query needs | Where the segment gets it |
| --- | --- |
| Find matches | The term dictionary locates the postings for `iceberg` and `storage`. For a phrase query, positions tell us that the words are adjacent in A. See [Inverted indexes and phrase queries](inverted-indexes.md). |
| Score matches | Postings provide term counts. Field norms store encoded field lengths, such as A’s two body tokens. See [BM25](bm25.md). |
| Fetch a hit | The document store retrieves A’s original text by its local document ID when the field has been configured for storage. |

Tantivy also supports fast fields, which store a field such as publication date in a column for operations like sorting or aggregation. [Tantivy’s segment components](https://docs.rs/tantivy/latest/tantivy/index/enum.SegmentComponent.html)

## Follow a Spock hit through one segment

In Spock, Tantivy reads the dictionary, postings, and positions to find the phrase in A. Scoring uses field length and collection statistics. Once Tantivy selects A, Spock uses the hit’s segment and local ID to fetch its stored fields. [Spock’s search path](https://github.com/vrajat/spock/blob/main/src/query/search.rs)

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="assets/segment-components.png">
  <img src="assets/segment-components.gif" width="800" height="540" alt="Spock uses the term dictionary, postings, and positions to find the phrase in A. BM25 uses field norms and collection statistics when scoring. Fetching A reads its stored fields by segment-local document ID.">
</picture>

## Why keep multiple segments?

The writer can build another segment when documents arrive. A reader can search the existing segments and the new one as parts of the same index once the new segment is visible. Later, a merge can combine several small segments. This trades work on the write path for fewer segment readers on the search path. [Tantivy’s index writer](https://docs.rs/tantivy/latest/tantivy/indexer/struct.IndexWriter.html)

The query execution section starts with [How a query runs](query-execution.md), which follows a request across both segments from query text to returned documents.
