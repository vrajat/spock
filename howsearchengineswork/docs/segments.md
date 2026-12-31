# What’s inside a segment?

A **segment** is a self-contained index for a subset of the documents. A searcher can query several segments and combine their results. Each segment has its own document IDs, so the searcher identifies a hit by its segment and its local ID. Two segments can each have a document numbered 0. [Tantivy’s document address](https://docs.rs/tantivy/latest/tantivy/struct.DocAddress.html)

## Snapshots

An Iceberg **snapshot** is a committed version of a table. A reader pins one snapshot and sees the files recorded by that version, even if a later write publishes another. [Spock’s snapshot read path](https://spock.vrajat.com/how-it-works/reads/#reader-rounds)

[Metadata for large search indexes](metadata.md) explains how readers find the files in a snapshot and how writers publish the next one.

## The segment on disk

Tantivy gives each segment several component files. Spock packs them into one Puffin object. Its footer records each blob’s byte offset and length, so the reader can find a component and read just the byte ranges it needs. When opening a segment, Spock makes one suffix GET that returns the footer, segment metadata and hotcache together. That hotcache contains bytes Tantivy needs to open the segment, so opening it takes one object-store request. [Spock’s segment format](https://spock.vrajat.com/how-it-works/layout/#segment-files)

<figure>
  <img src="assets/segment-layout.png" width="720" height="572" alt="A Puffin segment in byte order. The footer points to the Tantivy component files, segment metadata and hotcache. A single suffix GET covers segment metadata, hotcache and the footer.">
  <figcaption><strong>Figure 1.</strong> The Puffin footer locates each blob. One suffix GET reads the footer, metadata, and hotcache together.</figcaption>
</figure>

## Different reads, different structures

Suppose a segment contains A, `Iceberg storage`, and C, `Storage on local disks`, from [the example corpus](index.md). Follow a search through three kinds of reads.

| What the query needs | Where the segment gets it |
| --- | --- |
| Find matches | The term dictionary locates the postings for `iceberg` and `storage`. For a phrase query, positions tell us that the words are adjacent in A. See [Inverted indexes and phrase queries](inverted-indexes.md). |
| Score matches | Postings provide term counts. Field norms store encoded field lengths, such as A’s two body tokens. The postings also carry per-block skip metadata, from which [How search engines skip scoring](pruning.md) computes a block’s score bound. See [BM25](bm25.md). |
| Fetch a hit | Spock retrieves `_source` from the document store using A’s segment-local document ID. The indexed `title` and `body` fields are not stored. |

Tantivy also supports fast fields, which store a field such as publication date in a column for operations like sorting or aggregation. [Tantivy’s segment components](https://docs.rs/tantivy/latest/tantivy/index/enum.SegmentComponent.html)

## Follow a Spock hit through one segment

In Spock, Tantivy reads the dictionary, postings, and positions to find the phrase in A. Scoring uses field length and collection statistics. [Spock’s search path](https://spock.vrajat.com/how-it-works/reads/#reader-rounds)

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/segment-components.png">
    <img src="assets/segment-components.gif" width="720" height="330" alt="Spock uses the term dictionary, postings, and positions to find the phrase in A. BM25 uses field norms and collection statistics when scoring. Fetching A reads its source by segment-local document ID.">
  </picture>
  <figcaption><strong>Figure 2.</strong> A phrase hit uses different segment structures to match, score, and fetch document A.</figcaption>
</figure>

The document labels in the figure stand in for segment-local IDs. For example, A can have ID `0` in the first segment while B has ID `0` in the second.

## Why keep multiple segments?

The writer can build another segment when documents arrive. A reader can search the existing segments and the new one as parts of the same index once the new segment is visible. Later, [a merge](merging.md) can combine several small segments. This trades work on the write path for fewer segment readers on the search path. In the measured Spock run, cold queries averaged 16.9 GETs with one segment, 22.8 with two, 40.1 with five and 68.9 with ten. [Spock’s measured request counts](https://spock.vrajat.com/cost/#more-segments-more-gets)

Segments are immutable, so a delete cannot cross out a posting or remove a stored document in place. [Deletes in immutable segments](deletes.md) shows how a separate deletion vector hides the document until a merge reclaims its space.

The query execution section starts with [Query Execution](query-execution.md), which follows a request across both segments from query text to returned documents.
