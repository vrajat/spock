# Do reads scale?

Readers share nothing but immutable files on S3, so more readers should add capacity. To check, 1, 2, 4, 8 and 16 reader processes queried one W1M index on S3 at the same time, for 60 s per step.

<div class="grid cards" markdown>

-   <span class="stat">15.7×</span>

    the queries per second with 16 readers as with one, reading from S3.

-   <span class="stat">83 ms</span>

    p50 latency at 16 readers, against 78 ms for one reader.

-   <span class="stat">0</span>

    errors or S3 throttles at 2,200 GETs per second.

-   <span class="stat">640</span>

    queries per second from one reader process reading from S3, with 64 queries in flight, until the 4 CPUs run out.

</div>

All readers ran on one machine (m6gd.xlarge, 4 vCPU). More machines were not tested.

## Readers that read from S3

Each reader has a 16 MiB cache, so nearly every query goes to S3. Throughput follows the perfect-scaling line up to 16 readers.

--8<-- "snippets/charts/scale-s3-qps.html"

Latency does not move as readers are added. p99 drops a little, from 182 ms to 113 ms.

--8<-- "snippets/charts/scale-s3-latency.html"

At 16 readers nothing was close to a limit:

| Resource | At 16 readers | Limit |
|---|---:|---:|
| Box CPU | 39% | 100% |
| Network | 93 MB/s (0.74 Gbps) | 1.25 Gbps baseline |
| S3 GET requests | 2,200 per second | about 5,500 per second per prefix |

## Readers with a warm cache

Each reader has its own disk cache, already filled, and makes no S3 requests. Throughput rises until the box's 4 CPUs are busy, at about 1,300 queries per second, then stays flat.

--8<-- "snippets/charts/scale-warm-qps.html"

Past 4 readers the extra queries wait for a CPU, so latency grows: p99 goes from 16 ms at 4 readers to 74 ms at 16.

--8<-- "snippets/charts/scale-warm-latency.html"

## How much one reader can do

The runs above give each reader one query at a time, so one reader's rate there is just 1 ÷ latency. A separate run gave one reader process more and more queries in flight, doubling from 1, until a limit.

Reading from S3, one process scales with queries in flight up to 32, then the box's 4 CPUs run out. At 64 in flight it answers about 640 queries per second, with CPU at 87% and p50 at 101 ms.

--8<-- "snippets/charts/inflight-s3-qps.html"

--8<-- "snippets/charts/inflight-s3-latency.html"

| In flight | Queries/s | p50 | p99 | S3 GETs/s | Network | Box CPU |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 13 | 78 ms | 113 ms | 117 | 4 MB/s | 1% |
| 8 | 100 | 82 ms | 111 ms | 1,111 | 48 MB/s | 18% |
| 32 | 429 | 79 ms | 109 ms | 4,382 | 176 MB/s | 65% |
| 64 | 641 | 101 ms | 170 ms | 5,930 | 248 MB/s | 87% |

There were no errors and no S3 throttles, including at 5,930 GETs per second. At 64 in flight the network ran at about 2 Gbps, above the box's 1.25 Gbps baseline, on burst credits.

Past 64 in flight, the reader's cache (sized with the number in flight) starts to hold the working set, so queries stop reading from S3 and the run turns into a warm-cache test. It peaked at about 1,420 queries per second at 1,024 in flight, CPU bound, with p50 near 600 ms. Those steps are left out of the charts.

With a warm disk cache, one process reaches about 1,400 queries per second at 16 to 32 in flight, with the CPUs at 97 to 98%. About the same ceiling 8 to 16 separate warm readers reached (1,320 to 1,350).

--8<-- "snippets/charts/inflight-warm-qps.html"

So one reader process can use the whole box. On this 4-vCPU box the limit is CPU in both cases: about 640 queries per second when every query reads from S3, and about 1,400 with a warm cache.

## The design argument

<figure>
  <img src="assets/diagrams/reader-scaling.png" width="720" height="330" alt="Readers 1, 2, and N each have their own cache and read the same object storage. It holds root.json, one small pointer, and metadata, segment, and delete files that are immutable and never rewritten.">
</figure>

* There is nothing between the readers and storage. Readers do not talk to each other, to a cluster or to a catalog service.
* A segment or native Tantivy delete file is never changed after it is written. A cache entry never goes stale, and any reader can cache any block.
* A reader reads `root.json` once when it opens. A long-lived reader reads it again on a timer (the server: at most once per refresh interval, 1 s by default).
* A reader works on a pinned snapshot while a batch commits or a merge runs.
* S3 serves each reader as an independent client.

The limit left is S3's request rate: about 5,500 GETs per second per prefix. At about 11 GETs per cold query that is roughly 500 cold queries per second on one index before throttling. The runs below did not reach it.

## One reader, more segments

This is goal G15 on S3: the index split into 1, 2, 5 and 10 segments, 30 cold queries each and a warm reader over the query set.

--8<-- "snippets/charts/segments-latency.html"

Cold p50 is 370.0, 379.7, 373.3 and 380.6 ms, so it stays flat. The GETs of one round run in parallel, so more segments means more requests and not more waiting. Warm p50 grows slowly, from 1.99 to 4.49 ms. The search visits more segments. The axis is logarithmic.

What does grow is the request count. GETs per cold query go 16.9, 22.8, 40.1 and 68.9, and the cost per 1,000 queries goes $0.0067, $0.0091, $0.0160 and $0.0276. Merging keeps that down. See [What it costs to serve](cost.md#more-segments-more-gets).

## Readers during writes

This is goal G17: readers running while 20 loads and 10 merges commit.

<figure>
  <img src="assets/diagrams/readers-during-writes.png" width="720" height="198" alt="A writer runs 20 loads and 10 merges against one index on S3 while 4 reader tasks run 1,494 queries. The result is 0 errors and 0 mixed-version results.">
</figure>

Four reader tasks ran 1,494 queries while the writer committed, over 21 s. There were 0 search errors, 0 load or merge errors, 0 results that mixed two versions and 0 generation regressions, meaning no reader saw an older version after a newer one. The last generation was the expected one (20). This checks correctness with four readers on one machine. It does not measure throughput.
