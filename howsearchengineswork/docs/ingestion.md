# Ingestion in search engines

One batch adds C and updates B. The update deletes old B and adds B′. B′ and C can arrive in that one batch or in separate writes. The difference decides when they become searchable and how many segments their readers search.

## Ingestion in Tantivy

Submitted together, B′ and C fit in one worker’s flush. One commit publishes the new segment and old B’s delete at the same time. A reader that reloads after that commit sees A, B′ and C, and never old B. [Metadata for large search indexes](metadata.md) has what a commit publishes.

Committed separately, B′ becomes searchable first. The first commit publishes B′ and old B’s delete. The second publishes C in another segment. In between, a reader that reloads finds B′ and not C. After both commits, readers search two new segments.

Turbopuffer reverses the order: its durable, queryable WAL lets optimized indexing follow acknowledgment, and new data is searchable before the optimized index exists.

One commit can publish several segments. With several workers, each flushes its own segment. A worker that reaches its memory budget flushes early and adds another. Ten commits do not necessarily leave ten segments, because the background merge policy consolidates small segments over time. [Merging segments](merging.md) explains how the policy picks and schedules its merges.

## Ingestion in Spock

A load with upserts, new or replaced documents, builds several local segments while it indexes. The writer combines them into one before the upload. One commit publishes that single segment, so the layout is final when the data becomes searchable. A delete-only load publishes no segment, only the replacement `.del` companions that [Deletes in immutable segments](deletes.md) covers.

Every batch of documents ends as one live segment. Nothing merges the live segments automatically during writes. The operator runs the separate merge across loads. An index’s segment count is the number of document-carrying batches minus what merges have retired. [Merging segments](merging.md) has the command.

The W1M benchmark on S3 loaded one million Wikipedia documents as 1, 2, 5 and 10 batches. Each batch published its own segment. It then ran cold queries against each finished index (goal G15: 30 cold queries per layout).

A cold query, open included, cost a mean of 16.9 GETs against one segment and 68.9 against ten. A reader opens every live segment, one suffix GET apiece ([What’s inside a segment?](segments.md)). The search visits each one, so requests per query grow with the segment count.

The ten-segment index costs about four times the GETs per cold query. The dollars follow the requests: $0.0067 versus $0.0276 per 1,000 cold queries. [Spock’s measured request counts](https://spock.vrajat.com/cost/#more-segments-more-gets)

Latency did not follow the requests. Cold p50 stayed close: 370.0 ms against one segment and 380.6 ms against ten. The GETs of one round run in parallel, so more segments bring more requests and not more waiting. Thirty cold queries per layout is one run, not a latency law. [Spock’s measured latencies](https://spock.vrajat.com/scale/#one-reader-more-segments)

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/ingestion.png">
    <img src="assets/ingestion.gif" width="800" height="540" alt="An input band of 1,000,000 documents (W1M on S3) splits into two schedules: one batch of the whole corpus, or ten batches of 100,000 documents each. One publish leaves a single segment holding all the documents. Ten publishes leave ten numbered segments of 100,000 each. Below the segments, one cold query fans out to every segment above it, labeled with a mean of 16.9 GETs, open included, against the single segment and 68.9 against the ten. A closing note records that cold p50 stayed close in this run because the GETs of one round run in parallel.">
  </picture>
  <figcaption><strong>Figure 1.</strong> The batch schedule sets the segment count, and the segment count sets a cold query’s read fan-out (W1M on S3).</figcaption>
</figure>

## Freshness is a workload decision

Freshness comes from the batch schedule, not a server knob, because indexing sits on the path to publication. A smaller batch spends less time waiting to be submitted. A larger, rarer batch keeps the layout tight. Either way, the document still passes through the build, the commit, and a reader’s open or refresh.

The benchmark measured the query cost of the finished layouts. It did not measure time to first visibility under a schedule: how long a document waits, at one batch a minute versus one an hour, until a reader can find it. That side is a design decision, not a measured result.

Visibility has a reader half. A fresh reader sees a batch when it opens. A long-lived reader picks up the new snapshot at its next [refresh](https://spock.vrajat.com/how-it-works/reads/#following-the-root), and the server re-reads the root at most once per second by default.

A batch a minute can leave dozens of live segments by the end of the hour if those loads succeed. The operator’s merge is what brings the count back down ([Merging segments](merging.md)). The trade is publishing sooner against keeping fewer segments live. The batch schedule is where the client makes it.
