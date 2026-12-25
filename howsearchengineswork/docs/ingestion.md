# Ingestion in search engines

An update to B arrives before a new document C. The writer can publish B′ now or wait and publish B′ and C together. Publishing now makes B′ searchable sooner. Waiting lets the writer put both documents in one segment.

## Ingestion in Tantivy

A Tantivy worker can write B′ and C into one segment if they arrive in the same small batch. A commit publishes that segment and the delete for old B.

If the writer commits each change separately, the first commit publishes B′ and the second publishes C in another segment. A reader that reloads between commits can find B′. C is still absent. [Metadata for large search indexes](metadata.md)

A commit can publish several segments. Each worker writes its own segment and can start another when it reaches its memory budget. Frequent commits can leave more small segments for readers to search. Tantivy's background merge policy combines segments over time. [Merging segments](merging.md)

## Searching the log in turbopuffer

Turbopuffer appends incoming rows to a write-ahead log (WAL) and acknowledges the write when the log commit is durable. A query searches the index and scans recent rows in the log that the indexer has yet to process. [Turbopuffer architecture](https://turbopuffer.com/docs/architecture)

A query can find B′ in the log while the indexer waits for more work. The indexer can then build the optimized index from a larger batch that includes C. Searches do extra work while those rows are still in the log. [Turbopuffer ingestion](https://turbopuffer.com/docs/ingestion)

## Ingestion in Spock

Spock builds the searchable segment before it publishes a batch. A large load can produce several segments on local disk. The writer combines them into one before upload.

Each load with new or updated documents adds one segment to the index. The segments from separate loads stay live until an operator [merges them](merging.md).

A cold reader makes a separate S3 request to open each segment. The query then searches each segment. The benchmark held the documents fixed and changed how many batches loaded them. [Segment layout](segments.md) · [Benchmark results](https://spock.vrajat.com/cost/#more-segments-more-gets)

<figure>
  <img src="assets/ingestion.png" width="720" height="460" alt="Mean S3 GETs per cold query including open increase with segment count. At 1, 2, 5 and 10 segments, the means are 16.9, 22.8, 40.1 and 68.9 GETs.">
  <figcaption><strong>Figure 1.</strong> Spock loaded the same million Wikipedia documents on S3 in 1, 2, 5 and 10 batches. Each layout served 30 cold queries before any merge.</figcaption>
</figure>

If C arrives an hour after the update to B, loading them together adds that hour to B′’s wait before indexing even starts. Loading B′ first gives readers an earlier view of the update once the load commits and they [refresh](https://spock.vrajat.com/how-it-works/reads/#following-the-root). The benchmark measures requests after loading finishes. The time from arrival to search also depends on the build, commit, and reader refresh.
