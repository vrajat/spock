# Ingestion in search engines

An update to B arrives at 10:01. A new document C arrives at 10:06. A writer that publishes every five minutes can put B′ in the 10:05 batch and C in the 10:10 batch. A ten-minute schedule puts both in the 10:10 batch. B′ waits five minutes longer for indexing to start.

The boundary matters even if very little changes. An update just after the 10:05 cutoff waits almost five minutes for the next batch. Publishing it on its own gets it into search sooner, but can leave readers with another small segment to search. The Spock benchmark below shows the cost of searching more segments when the documents stay the same. [Benchmark results](https://spock.vrajat.com/cost/#more-segments-more-gets)

<figure>
  <img src="assets/ingestion.png" width="720" height="440" alt="Mean S3 GETs per cold query including open increase with segment count. At 1, 2, 5 and 10 segments, the means are 16.9, 22.8, 40.1 and 68.9 GETs.">
  <figcaption><strong>Figure 1.</strong> In this Spock benchmark, the writer loaded the same million Wikipedia documents on S3 in 1, 2, 5 and 10 batches. Each layout served 30 cold queries before any merge.</figcaption>
</figure>

## Ingestion in Tantivy

A Tantivy worker can write B′ and C into one segment if they arrive in the same small batch. Before the commit, the worker writes the segment’s postings and their per-block skip metadata, as [What’s inside a segment?](segments.md) shows. A commit publishes that segment and the delete for old B.

If the writer commits each change separately, the first commit publishes B′ and the second publishes C in another segment. A reader that reloads between commits can find B′. C is still absent. [Metadata for large search indexes](metadata.md)

A Tantivy reader can search new documents after the writer commits them and the reader reloads. If updates need to appear quickly, the writer commits smaller batches.

A commit can publish several segments if more than one worker flushes or a worker reaches its memory budget. Tantivy’s background merge policy combines small segments so readers have fewer to search. [The background merger](background-merger.md) asks when a merge triggers and which segments it picks, and [Merging segments](merging.md) covers the internals and the worker timeline.

## Searching the log in turbopuffer

Turbopuffer appends incoming rows to a write-ahead log (WAL) and acknowledges the write when the log commit is durable. A query searches the index and scans recent rows in the log that the indexer has yet to process. [Turbopuffer architecture](https://turbopuffer.com/docs/architecture)

A query can find B′ in the log before the indexer has built a new index. The indexer can wait for C and process both in one batch. Searches do extra work while those rows are still in the log. [Turbopuffer ingestion](https://turbopuffer.com/docs/ingestion)

## Ingestion in Spock

Spock is designed for collections whose updates can wait for a scheduled load. The writer builds the searchable segment before it publishes the batch. A large load can produce several segments on local disk. The writer combines them into one before upload.

Each load with new or updated documents adds one segment. The segments from separate loads stay live until an operator [merges them](merging.md). A cold reader makes a separate S3 request to open each segment, then searches them all. That is why the same collection costs more requests to search when it was loaded in ten batches instead of one. [Segment layout](segments.md)

If B′ can wait for C, Spock can publish both in one segment. The schedule sets when the build starts. Readers see the batch after the build and commit finish and they open or [refresh](https://spock.vrajat.com/how-it-works/reads/#following-the-root) their view.
