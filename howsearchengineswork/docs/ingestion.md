# Ingestion in search engines

An update to B arrives at 10:01. A new document, C, arrives at 10:06. The writer collects changes and publishes them as a batch, and a reader cannot find a change until its batch is published.

| Schedule | B' is in the batch of | C is in the batch of | New segments |
| --- | --- | --- | ---: |
| Every 5 minutes | 10:05 | 10:10 | 2 |
| Every 10 minutes | 10:10 | 10:10 | 1 |

These waits leave out the time to build and commit a batch, which adds to every row. With the shorter schedule, B' waits 4 minutes instead of 9. With the longer one, readers get one new [segment](segments.md) instead of two. Every ingestion design makes some version of this trade.

## What an extra segment costs a reader

Each segment is a small index of its own, so a query repeats its lookups in every one. To measure the cost, I loaded the same million Wikipedia documents into Spock on S3 four times, in 1, 2, 5, and 10 batches, and ran 30 cold queries on each before any merge.

<figure>
  <img src="assets/ingestion.png" width="720" height="440" alt="Mean S3 GETs per cold query including open increase with segment count. At 1, 2, 5 and 10 segments, the means are 16.9, 22.8, 40.1 and 68.9 GETs.">
  <figcaption><strong>Figure 1.</strong> The documents are the same in every bar. Only the number of batches changes.</figcaption>
</figure>

Each extra segment adds about six GETs to a cold query. A five-minute schedule can add 288 segments a day, so something has to combine them. [Benchmark results](https://spock.vrajat.com/cost/#more-segments-more-gets)

The next three systems handle the trade differently.

## Tantivy commits small and merges later

1. **Buffer.** Indexing workers collect documents in memory and write a segment when their buffer fills or the application commits.
2. **Commit.** The new segments and any deletes become visible together. If one worker handles both changes, a single commit after 10:06 publishes B' and C in one segment. With several workers, one commit can publish several.
3. **Reload.** A reader finds the new documents after it reloads the index.
4. **Merge.** A background policy combines small segments.

An application that needs B' quickly commits often, and depends on merges to keep the segment count down. The writer pays for this, because the same documents are rewritten as they move into larger segments. [The background merger](background-merger.md) explains how the policy chooses.

## Turbopuffer searches the log

Turbopuffer appends each write to a write-ahead log and acknowledges it once the log is durable. A separate indexer turns log entries into index files later. Until then, a query searches the index and also scans the recent entries in the log. [Turbopuffer architecture](https://turbopuffer.com/docs/architecture)

B' can be found soon after 10:01, before it is in the index. The indexer can wait for C and process both together. The cost lands on queries, which scan whatever the indexer has not reached yet. If writes arrive faster than the indexer runs, that scan grows, up to a limit. Once the indexer is more than 2 GB behind, turbopuffer rejects writes by default until it catches up. [Turbopuffer ingestion](https://turbopuffer.com/docs/ingestion)

## Spock waits for the batch

Spock is built for collections that change slowly, where an update can wait for a scheduled load. The writer builds one segment per load and publishes it with the deletes in a single commit. B' and C share a segment if they are in the same load.

There is no log to scan and no background merger. That keeps readers and writers simple, and it means nothing reduces the segment count until an operator runs [a merge](merging.md). Readers see the batch when they open or refresh the index after the commit. [How Spock readers refresh](https://spock.vrajat.com/how-it-works/reads/#following-the-root)

## Choose by how long an update can wait

| Approach | B' can be found | Who pays for it |
| --- | --- | --- |
| Commit often, merge in the background | After a commit and a reload | The writer, which rewrites documents during merges |
| Search the log | Once the log write is durable | Queries, which scan recent entries |
| Publish larger batches | After the next load | Whoever is waiting for the update |

If updates can wait for an hour, larger batches are the simplest choice. If a user has to see their own change right away, one of the first two is worth the extra work.
