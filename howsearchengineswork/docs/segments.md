# What's inside a segment?

Spock loads A and C in one batch and B in the next. Each batch becomes a segment, and each segment numbers its own documents from 0.

| Segment | Local ID 0 | Local ID 1 |
| --- | --- | --- |
| 1 | A: `Iceberg storage` | C: `Storage on local disks` |
| 2 | B: `Iceberg Iceberg storage on object stores` | |

A and B both have ID 0. To name a hit, the searcher needs the segment and the local ID together. Tantivy calls the pair a [`DocAddress`](https://docs.rs/tantivy/latest/tantivy/struct.DocAddress.html).

A **segment** is a complete small index over some of the documents. It has its own dictionary, postings, and stored text, so a searcher can query it alone and combine the results with those of other segments.

## Follow one hit through a segment

Search for the phrase `"iceberg storage"` in segment 1. The query moves through three kinds of reads, and each uses different files.

1. **Match.** The term dictionary gives the location of the postings for `iceberg` and `storage`. The postings find A in both lists. The positions, 0 and 1, confirm that the words are adjacent.
2. **Score.** The postings hold the term counts. The field norms hold the length of A's body, two tokens. [BM25](bm25.md) combines them with statistics about the collection.
3. **Fetch.** If A makes the final results, local ID 0 locates its original text in the document store.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/segment-components.png">
    <img src="assets/segment-components.gif" width="720" height="330" alt="Spock uses the term dictionary, postings, and positions to find the phrase in A. BM25 uses field norms and collection statistics when scoring. Fetching A reads its source by segment-local document ID.">
  </picture>
  <figcaption><strong>Figure 1.</strong> The same hit reads different structures to match, score, and fetch.</figcaption>
</figure>

| Tantivy file | Holds | Read when the query needs to |
| --- | --- | --- |
| `.term` | Term dictionary | Look up a term |
| `.idx` | Postings, with term counts and per-block skip data | Find matching documents, and [skip some of the scoring](pruning.md) |
| `.pos` | Positions | Check a phrase |
| `.fieldnorm` | Encoded field lengths | Score a match |
| `.store` | Stored fields | Return a document |
| `.fast` | One column per fast field, such as a date | Filter, sort, or aggregate by value |

A term query reads no positions. A query that returns only a count reads no stored text. Keeping these structures apart lets each query read only what it uses. [Tantivy's segment components](https://docs.rs/tantivy/latest/tantivy/index/enum.SegmentComponent.html)

## Pack the files into one object

On a local disk, opening six small files is cheap. On object storage each open is a request that can take tens of milliseconds. Spock packs a segment's files into one Puffin object, with a footer that records the offset and length of each.

<figure>
  <img src="assets/segment-layout.png" width="720" height="572" alt="A Puffin segment in byte order. The footer points to the Tantivy component files, segment metadata and hotcache. A single suffix GET covers segment metadata, hotcache and the footer.">
  <figcaption><strong>Figure 2.</strong> The footer locates every blob. One GET for the end of the object returns the footer, the segment metadata, and the hotcache.</figcaption>
</figure>

To open a segment, a reader asks for the last part of the object. One suffix GET returns the footer, the segment metadata, and the hotcache, which holds the bytes Tantivy reads while opening. Later reads use the offsets to fetch only the ranges a query needs. [Spock's segment format](https://spock.vrajat.com/how-it-works/layout/#segment-files)

## Snapshots

A reader needs to know which segments make up the index right now. In Spock that list is an Iceberg **snapshot**, a committed version of the table. A reader that opens a snapshot with segment 1 keeps seeing one segment, even after the next batch publishes segment 2. It sees both when it opens the newer snapshot. [Metadata for large search indexes](metadata.md) explains how a snapshot is published and read.

## Why keep more than one segment?

Segment files never change after they are written. Adding B means writing a new small segment, and segment 1 stays as it is. The writer does little work, and readers of segment 1 are not disturbed.

The effect shows up in queries. Each one looks up its terms once per segment, and each segment adds requests. In a Spock run over the same million documents on S3, the mean number of GETs per cold query rose with the segment count.

| Segments | 1 | 2 | 5 | 10 |
| --- | ---: | ---: | ---: | ---: |
| GETs per cold query, including open | 16.9 | 22.8 | 40.1 | 68.9 |

That is about six more GETs for each extra segment. The requests in a round run in parallel, so the median cold query barely slowed down, from 370 ms with one segment to 381 ms with ten. The request bill grew fourfold. [Spock's measured request counts](https://spock.vrajat.com/cost/#more-segments-more-gets)

A [merge](merging.md) brings the number back down by combining segments.

Files that never change raise another question. If C is deleted, its postings and text are still in segment 1. [Deletes in immutable segments](deletes.md) shows how the engine hides it.
