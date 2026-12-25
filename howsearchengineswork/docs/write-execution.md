# How a write runs

In Spock the write path builds the segment that readers will search. A short-lived writer takes one batch, builds its real segment synchronously, and publishes that segment in the same commit; no background job reshapes the index afterward. That premise turns the client’s batching decision into an index-layout decision: the same million documents loaded in one batch serve readers from one segment, and loaded in ten batches they serve from ten.

Take the batch from [Metadata for large search indexes](metadata.md): delete old B, add B′, add C. Sent as one batch, it publishes one segment, S2, holding B′ and C, with old B’s delete in the same snapshot. Sent as two batches — update B first, insert C after — the same work publishes two new segments instead of one, and every reader opens one more segment from then on. The writer followed the schedule both times; the schedule set the layout.

Spock and turbopuffer both accept batches, but turbopuffer acknowledges a durable, queryable WAL append before optimized indexing finishes, while Spock puts index construction on the path to publication — the useful distinction is where indexing sits relative to acknowledgment and visibility.

## Every batch of documents ends as one live segment

`spock load` builds the batch’s documents into one segment and publishes it with the commit; a large batch flushes several local segments while it indexes and merges those down to one before uploading a single object. What survives the commit is that segment, plus, for updates and deletes, the replacement `.del` companions that [Deletes in immutable segments](deletes.md) covers; a delete-only batch publishes no segment, only the companions. So an index’s segment count is the number of batches that carried documents, minus whatever a merge has retired ([Merging segments](merging.md)).

## Readers pay for the layout

The W1M benchmark on S3 — one million Wikipedia documents, the load split into 1, 2, 5 and 10 parts, each part loaded as its own batch — measured cold and warm queries against the four finished layouts (goal G15: 30 cold queries per layout). A cold query, open included, cost 16.9 GETs against the one-segment index and 68.9 against the ten-segment index, about four times the request fan-out, and the dollars follow the requests: $0.0067 versus $0.0276 per 1,000 cold queries. [Spock’s measured request counts](https://spock.vrajat.com/cost/#more-segments-more-gets)

A reader opens every live segment — one suffix GET apiece ([What’s inside a segment?](segments.md)) — and the searcher visits each one, so requests per query grow with the segment count. Elapsed time did not grow the same way in this run: cold p50 stayed close, 370.0 ms against one segment and 380.6 ms against ten, because the GETs of one reader round run in parallel — request count and elapsed time can move differently. Thirty cold queries per layout is one run, not a latency law; what scales with the layout is the request count. [Spock’s measured latencies](https://spock.vrajat.com/scale/#one-reader-more-segments)

Warm p50 separates cache state from layout cost. A long-lived reader’s cache covers the requests, and its p50 still grew from 1.99 to 4.49 ms from one segment to ten, because the warmed search itself visits every segment.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/write-execution.png">
    <img src="assets/write-execution.gif" width="800" height="540" alt="The same 1,000,000-document corpus (W1M on S3) loads as one batch of 1,000,000 documents or as ten batches of 100,000. One publish leaves one segment holding all the documents; ten publishes leave ten segments of 100,000 each. One cold query, open included, sends 16.9 GETs against the single segment and 68.9 against the ten. Cold p50 stayed close in this run, 370.0 versus 380.6 ms, because the GETs of one round run in parallel. Warm p50 grew from 1.99 to 4.49 ms, and cost per 1,000 cold queries grew from $0.0067 to $0.0276.">
  </picture>
  <figcaption><strong>Figure 1.</strong> The schedule sets the segment count, and the segment count sets the read fan-out: one cold query costs 16.9 GETs against one segment and 68.9 against ten (W1M on S3), while cold p50 stayed close across 30 cold queries per layout — 370.0 vs 380.6 ms — because one round’s GETs run in parallel. A merge pays the layout down.</figcaption>
</figure>

## Freshness is a workload decision

Freshness comes from the batch schedule, not from a knob on the server, because indexing sits on the path to publication. Smaller, more frequent batches make each batch’s documents searchable sooner; larger, rarer batches keep the layout tight. The benchmark measured the query cost of the finished layouts, above. It did not measure time to first visibility under a schedule — how long a document waits, from arrival until a reader can find it, when the client publishes every minute versus every hour. That side of the trade-off is a design decision, not a measured result.

Visibility also has a reader half: a fresh reader sees a batch when it opens, and a long-lived reader picks up the new snapshot at its next [refresh](https://spock.vrajat.com/how-it-works/reads/#following-the-root) — the server re-reads the root at most once per second by default.

A schedule that publishes every minute makes documents searchable within minutes, and it can leave dozens of live segments by the end of an hour if nothing merges — readers pay the fan-out above on every query until an operator pays the layout down with a merge ([Merging segments](merging.md)). The write path itself stays cheap at either schedule, which is why the stakes sit on the read side: a batch’s requests grow with its size, not with the index — 25 requests for a 1% batch of W1M (10,001 changes), 69 for a 10% batch, 130 for the whole initial load. [Spock’s measured write costs](https://spock.vrajat.com/cost/#writing-batches)

The batch that published B′ and C chose where they live. Scaled up, the W1M load chose one segment for a million documents, and ten loads would have chosen ten. The client makes that decision once, with the batch size; readers pay it back on every query until a merge retires it.
