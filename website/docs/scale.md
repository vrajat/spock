# Do reads scale?

> Readers share nothing but immutable files and one small pointer, so I expect more readers to add capacity. What I have measured so far: one reader's latency does not grow with the number of segments (cold p50 370 to 381 ms from 1 to 10 segments), and four readers ran 1,494 queries during 20 loads and 10 merges with no errors and no mixed-version results. I have not run the test with many concurrent readers, so I cannot say yet that reads scale.

## The design argument

```mermaid
flowchart LR
    r1["Reader 1<br/>own cache"] --> S3
    r2["Reader 2<br/>own cache"] --> S3
    r3["Reader N<br/>own cache"] --> S3
    S3[("Object storage<br/>root.json: one small pointer<br/>metadata, segment and DV files:<br/>immutable, never rewritten")]
```

* There is nothing between the readers and storage. Readers do not talk to each other, to a cluster or to a catalog service.
* A segment or deletion-vector file is never changed after it is written. A cache entry never goes stale, and any reader can cache any block.
* A reader reads `root.json` once when it opens. A long-lived reader reads it again on a timer (the server: at most once per refresh interval, 1 s by default).
* A reader works on a pinned snapshot while a batch commits or a merge runs.
* S3 serves each reader as an independent client.

What can still go wrong is S3 request-rate limits and throttling on `root.json` and on hot segment files. I do not know where those limits are for this layout. That is what the experiment below is for.

## One reader, more segments

This is goal G15 on S3: the index split into 1, 2, 5 and 10 segments, 30 cold queries each and a warm reader over the query set.

--8<-- "snippets/charts/segments-latency.html"

Cold p50 is 370.0, 379.7, 373.3 and 380.6 ms, so it stays flat. The GETs of one round run in parallel, so more segments means more requests and not more waiting. Warm p50 grows slowly, from 1.99 to 4.49 ms, probably because the search visits more segments. The axis is logarithmic.

What does grow is the request count. GETs per cold query go 16.9, 22.8, 40.1 and 68.9, and the cost per 1,000 queries goes $0.0067, $0.0091, $0.0160 and $0.0276. Merging keeps that down. See [What it costs to serve](cost.md#more-segments-more-gets).

## Readers during writes

This is goal G17: readers running while 20 loads and 10 merges commit.

```mermaid
flowchart LR
    W["Writer: 20 loads,<br/>10 merges"] --> S[("One index on S3")]
    S --> R["4 reader tasks<br/>1,494 queries"]
    R --> O(["0 errors<br/>0 mixed-version results"])
```

Four reader tasks ran 1,494 queries while the writer committed, over 21 s. There were 0 search errors, 0 load or merge errors, 0 results that mixed two versions and 0 generation regressions, meaning no reader saw an older version after a newer one. The last generation was the expected one (20). This checks correctness with four readers on one machine. It does not measure throughput.

## Experiment not run: N concurrent readers

I plan to run 1, 2, 4, 8 and 16 reader processes at the same time against one index on S3. Each runs the same query set, once cold and once warm.

```mermaid
flowchart LR
    A["1, 2, 4, 8, 16<br/>reader processes"] --> B["Same index on S3<br/>same query set"] --> C["Aggregate queries/s<br/>p50, p99<br/>S3 requests, throttles"]
```

I will record:

* Aggregate queries per second, to see whether throughput rises with the number of readers.
* p50 and p99 latency per reader, to see whether latency stays flat.
* The S3 request rate and any throttling (503 SlowDown), to see where the limit is.

The result will be a chart of queries per second against reader count, with a straight line for ideal scaling. There are no numbers here yet.
