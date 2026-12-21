# What it costs to serve

Nothing runs between queries, so the bill is S3 storage plus S3 requests. Compute for the reader and writer machines is not priced here.

Prices are S3 Standard list prices:

* $0.0004 per 1,000 GET requests (GET, ranged GET and HEAD).
* $0.005 per 1,000 PUT requests.
* $0.023 per GB-month of storage.

On the POC index (1M documents, W1M, on S3):

<div class="grid cards" markdown>

-   <span class="stat">$0.0069</span>

    per 1,000 cold queries, from a fresh process with empty caches.

-   <span class="stat">$0</span>

    per query once a reader has a warm disk cache. It makes no S3 requests.

-   <span class="stat">$0.0001</span>

    to write a batch that changes 10% of the index.

-   <span class="stat">$0.023</span>

    a month to store the index (1.0 GB after a merge).

</div>

## Estimate a larger index

The numbers above are for 1M documents. The calculator scales them in a straight line to the index and traffic you set. It adds the one cost the numbers above leave out, the reader machines, because at any real query rate they cost more than S3.

--8<-- "snippets/cost-calculator.html"

What the calculator assumes:

* Storage is 1.0 GB per 1M documents, as W1M stores after a merge. Your documents may be larger or smaller.
* A query makes 0.75 GETs when the reader's disk tier holds the blocks the queries touch. That is the last 1,000 of 10,000 [Natural Questions](benchmarks/segment-cache.md#real-questions) on 8 segments. With memory only it makes about 1 GET per segment, and a cold query makes 16.9 GETs plus 5.8 per extra segment.
* The working set is about 0.71 GiB per 1M documents, the 725 MiB those 10,000 questions touched. Past about 300M documents it no longer fits on one reader's 220 GiB disk, and the calculator says so.
* Each reader checks for a new snapshot at most once a second, one GET each time.
* Writes are one batch a day. A batch costs about 9 PUTs plus 1 per 10,000 documents, and 11 GETs plus 0.39 per 1,000, fitted to the 1% and 10% W1M batches. A merge costs 125 PUTs and 1,085 GETs per 1M documents.
* Readers run all month. How many queries one reader serves is a guess: a cached question took about 27 ms on W1M and the box has 4 vCPUs, so about 100 a second leaves headroom. It has not been measured with real questions. The default price is an m6gd.xlarge on demand.
* The writer, which runs only while a batch or merge runs, is not counted.

## Where the cost comes from

```mermaid
flowchart LR
    ST["Data at rest<br/>(segments, metadata)"] --> SC["Storage<br/>per GB-month"]
    BA["A batch is written<br/>or merged"] --> PU["PUT requests"]
    QU["A query misses<br/>the cache"] --> GE["GET requests"]
    SC --> BILL(["S3 bill"])
    PU --> BILL
    GE --> BILL
    ID["Idle time"] -.-> NO(["Nothing to pay:<br/>nothing runs between queries"])
```

* Storage is the segments and metadata. They are the only durable state.
* PUTs happen when a batch is written or merged.
* GETs happen when a reader's cache misses. A cold process misses everything; a warm reader misses almost nothing.

## Cold queries

A cold query makes about 17 GETs: 5 to open the index and about 13 to answer. It reads about 0.5 MiB.

--8<-- "snippets/charts/cold-gets.html"
--8<-- "snippets/charts/cold-bytes.html"

A warm reader made no S3 requests over 10,000 queries. Its memory and disk caches served every block.

## More segments, more GETs

Each query makes at least one GET per segment per round, so cost grows with the segment count. Latency does not, because the GETs of a round run in parallel (see [Do reads scale?](scale.md)).

--8<-- "snippets/charts/segments-gets.html"

| Segments | GETs per cold query | Cost per 1,000 queries |
|---:|---:|---:|
| 1 | 16.9 | $0.0067 |
| 2 | 22.8 | $0.0091 |
| 5 | 40.1 | $0.0160 |
| 10 | 68.9 | $0.0276 |

Past 2 segments the cost is over the $0.01 target. `spock merge` brings it back to one segment.

## Writing batches

A batch is one segment uploaded in a few large parts, so it needs few requests.

| Write | Requests | Cost |
|---|---:|---:|
| Initial load, 1M documents | 130 | $0.0006 |
| 1% batch (10,001 changes) | 25 | $0.00006 |
| 10% batch (100,001 changes) | 69 | $0.0001 |
| Merge of 3 segments into 1 | 1,210 | $0.0011 |

## Storage

| State | Stored | Per month |
|---|---:|---:|
| After the 10% batch (2 segments) | 1.09 GB | $0.025 |
| After merge, expire and gc (1 segment) | 1.00 GB | $0.023 |
| After merge, before expire | 2.08 GB | $0.048 |

A merge keeps the old segments until `expire` runs, so run `expire` after `merge`.

## Not measured

* Compute for the reader and writer machines.
* The same numbers on a second, larger dataset (PMC). It was not run in this POC.

??? note "Arithmetic"
    Prices are S3 Standard list prices from the PRD: $0.0004 per 1,000 GETs and $0.005 per 1,000 PUTs. A GET here means GET, ranged GET and HEAD requests.

    * Cold: 17.3 GETs x $0.0004 / 1,000 = $0.00000692 per query, so $0.00692 per 1,000 queries (`cold.json`, `get_cost_per_1000_queries_usd`).
    * Warm: 0 requests x $0.0004 / 1,000 = $0 (`warm.json`, `io.requests.total` = 0).
    * Initial load: 126 PUT x $0.005 / 1,000 + 4 GET x $0.0004 / 1,000 = $0.00063 + $0.0000016 = $0.00063.
    * 1% batch: 10 PUT x $0.000005 + 15 GET x $0.0000004 = $0.000056.
    * 10% batch: 19 PUT x $0.000005 + 50 GET x $0.0000004 = $0.000115.
    * Merge: 125 PUT x $0.000005 + 1,085 GET x $0.0000004 = $0.00106.
    * GETs by segment count: S3 `segments.json`, `cold.gets_per_query_mean` at 1, 2, 5 and 10 segments (16.9, 22.8, 40.1, 68.9). Cost per 1,000 queries is the mean x $0.0004 (0.0067, 0.0091, 0.0160, 0.0276).
    * Storage (`storage.json`, G13): 1,086,277,924 B / 10^9 x $0.023 = $0.02498 a month. 996,135,741 B / 10^9 x $0.023 = $0.02291 a month. 2,082,406,316 B (after merge, before expire) = $0.04790 a month.

    The percentile charts are drawn from `data/w1m-s3.json`, which `scripts/extract.py` makes from the `cold`, `warm` and `segments` phase files. The other figures come from the `load`, `change-1`, `change-10`, `merge` and `storage` phase files.
