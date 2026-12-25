# Ingestion in search engines

Ingestion turns incoming documents into the segment files a search engine serves, and two questions sort the designs. When does new data become searchable: at acknowledgment, at a commit, or at the publication of a finished index? Who consolidates the segments that frequent publication leaves behind: a background process, or an operator? Turbopuffer takes the first position: its durable, queryable WAL lets optimized indexing follow acknowledgment.

## A Tantivy commit makes data searchable

A Tantivy writer buffers documents in worker threads and publishes them at commit. Each worker builds its own segment in a memory arena and flushes it to disk when the arena reaches its budget; a flushed segment stays unsearchable until a commit publishes it. A commit cuts the indexing queue — every worker flushes whatever it holds — and publishes the prepared segment set by atomically replacing `meta.json`; [Metadata for large search indexes](metadata.md) has what a commit publishes.

Run the metadata lesson’s batch through it: delete old B, add B′, add C. Submitted together, B′ and C fit in one worker’s arena, so one flush writes one segment, and one commit publishes it with old B’s delete. Committed separately, B′ can become visible before C: in between, a reloading reader finds B′ and not C; after both commits, readers have two new segments to search.

Segment count is not commit count, in either direction. One commit can publish several segments: several workers each flush their own, and a worker that reaches its memory budget mid-batch flushes early. And ten commits do not necessarily leave ten: Tantivy’s background merge policy consolidates segments over time — its answer to the second question ([Merging segments](merging.md) has the mechanics).

## Spock publishes one segment per load

Spock fixes both answers. A load with upserts — new or replaced documents — builds its segment on the way to publication: the writer consolidates its own local flushes into one segment before uploading a single object, and the commit publishes that one segment — the layout is final when the data becomes searchable. A delete-only load publishes no segment, only the replacement `.del` companions that [Deletes in immutable segments](deletes.md) covers. Every batch of documents ends as one live segment.

Consolidation is the operator’s: nothing merges the live segments automatically during writes — only the separate, operator-invoked merge does ([Merging segments](merging.md)) — and an index’s segment count is the number of batches that carried documents, minus whatever an operator has retired. That design makes one-versus-ten a direct comparison of two resulting layouts.

Fixed answers, clean measurement: the client’s batching decision is an index-layout decision. The W1M benchmark on S3 — one million Wikipedia documents, the load split into 1, 2, 5 and 10 parts, each loaded as its own batch — measured cold and warm queries against the finished layouts (goal G15: 30 cold queries per layout). A cold query, open included, cost a mean of 16.9 GETs against one segment and 68.9 against ten, about four times the fan-out, and the dollars follow the requests: $0.0067 versus $0.0276 per 1,000 cold queries. [Spock’s measured request counts](https://spock.vrajat.com/cost/#more-segments-more-gets)

A reader opens every live segment — one suffix GET apiece ([What’s inside a segment?](segments.md)) — and the searcher visits each, so requests per query grow with the segment count. Elapsed time did not follow the requests in this run: cold p50 stayed close, 370.0 ms against one segment and 380.6 ms against ten, because the GETs of one reader round run in parallel — request count and elapsed time can move differently. Thirty cold queries per layout is one run, not a latency law; the request count is what scales. [Spock’s measured latencies](https://spock.vrajat.com/scale/#one-reader-more-segments)

Warm p50 separates cache state from layout cost. A long-lived reader’s cache covers the requests, and its p50 still grew from 1.99 to 4.49 ms from one segment to ten, because the warmed search visits every segment.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/ingestion.png">
    <img src="assets/ingestion.gif" width="800" height="540" alt="The same 1,000,000-document corpus (W1M on S3) loads as one batch of 1,000,000 documents or as ten batches of 100,000. One publish leaves one segment holding all the documents; ten publishes leave ten segments of 100,000 each. One cold query, open included, sends a mean of 16.9 GETs against the single segment and a mean of 68.9 against the ten. Cold p50 stayed close in this run, 370.0 versus 380.6 ms, because the GETs of one round run in parallel. Warm p50 grew from 1.99 to 4.49 ms, and cost per 1,000 cold queries grew from $0.0067 to $0.0276.">
  </picture>
  <figcaption><strong>Figure 1.</strong> The schedule sets the segment count, and the segment count sets the read fan-out: one cold query costs a mean of 16.9 GETs against one segment and 68.9 against ten (W1M on S3), while cold p50 stayed close across 30 cold queries per layout — 370.0 vs 380.6 ms — because one round’s GETs run in parallel. A merge pays the layout down.</figcaption>
</figure>

## Freshness is a workload decision

Freshness comes from the batch schedule, not a server knob. A smaller batch spends less time waiting to be submitted, and a larger, rarer one keeps the layout tight; either way, the document still has to make it through the build, the commit, and a reader’s open or refresh. The benchmark measured the query cost of the finished layouts, above; it did not measure time to first visibility under a schedule — how long a document waits until a reader can find it. That side is a design decision, not a measured result.

Visibility has a reader half too: a fresh reader sees a batch when it opens, and a long-lived reader picks up the new snapshot at its next [refresh](https://spock.vrajat.com/how-it-works/reads/#following-the-root) — the server re-reads the root at most once per second by default.

Publishing every minute rather than every hour is a choice with a condition: those loads, if they succeed, can leave dozens of live segments by the end of the hour — readers pay the fan-out above on every query until an operator pays it down with a merge ([Merging segments](merging.md)).

The batch that published B′ and C chose where they live. Scaled up, the W1M load chose one segment for a million documents; ten loads would choose ten. The client makes that decision once, with the batch size; readers pay it back on every query until a merge retires it.
