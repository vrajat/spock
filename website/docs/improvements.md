# What could be better

The POC stops at the benchmarks. The measurements point to a few changes that would make serving cheaper and keep it cheap as batches pile up. None of them are built. Each one is a common practice in search engines or in Iceberg, and each estimate below comes from the W1M numbers on S3.

| Change | Problem it addresses | Who does this today | Expected effect |
|---|---|---|---|
| [Merge automatically](#merge-automatically) | GETs grow with every segment | Lucene, Quickwit | Segment count stays near 5 instead of growing by 96 a day |
| [Read small segments whole](#read-small-segments-whole) | Each small segment costs about 6 GETs | Common on object stores, where requests cost more than bytes | About 1 GET per small segment |
| [Partition and prune](#partition-and-prune) | Every query visits every segment | Elasticsearch, Quickwit, Iceberg | Filtered queries skip segments for free |
| [Keep open data in the table metadata](#keep-open-data-in-the-table-metadata) | Opening grows from 5 to 23 GETs at 10 segments | Iceberg manifests, Quickwit metastore | Open stays at 5 GETs |
| [Term filters per segment](#term-filters-per-segment) | Lookups by id visit every segment | Lucene, Cassandra | Id lookups read one segment |
| [Spread keys across S3 prefixes](#spread-keys-across-s3-prefixes) | About 500 cold queries per second per index before S3 throttles | Standard S3 practice | Request limit grows with the number of prefixes |
| [Size upload parts by segment](#size-upload-parts-by-segment) | Segments over about 78 GiB cannot be uploaded | S3 multipart guidance | Up to S3's 5 TB object limit |
| [Time out and retry requests](#time-out-and-retry-requests) | One stuck GET stalls a query | Every S3 client | Bounded tail latency |

## Where the cost goes

A cold query on one segment makes about 17 GETs: 5 to open the index and 12 to answer. Every extra segment adds about 6 more, because each segment is a complete small index with its own term dictionary, postings and stored documents, and a query has to visit each one.

```mermaid
flowchart LR
    B["One batch<br/>every 15 min"] --> S["+1 segment"] --> G["+6 GETs<br/>per cold query"]
    S --> D["96 segments<br/>a day"] --> C["about 570 GETs per cold query<br/>about $0.23 per 1,000"]
```

Most of the changes below either keep the segment count small or let a query skip segments.

## Merge automatically

**Problem.** One batch makes one segment. With a batch every 15 minutes and no merging, the index gains 96 segments a day, and a cold query costs more than 20 times the $0.01 target. `spock merge` exists, but someone has to run it.

**Change.** After each batch, merge small segments into larger ones in tiers: many small recent segments merge often, and the large segment is rewritten rarely.

**Prior art.** Lucene's TieredMergePolicy keeps the segment count roughly logarithmic in the index size. Quickwit's StableLogMergePolicy was designed for splits on object storage: small splits merge until they reach a target size, then are never touched again.

**Why it fits.** Merging is cheap in requests. Merging all of W1M (1 GB) made 1,210 requests, about $0.001. Its real cost is the writer's time, about 82 s for 1 GB, which a tiered policy spends mostly on small segments.

**Expected effect.** About 5 segments instead of hundreds. At 5 segments the measured cost is $0.016 per 1,000 cold queries, and the next change brings it lower.

## Read small segments whole

**Problem.** Each segment costs about 6 GETs per cold query, however small it is. A segment from one 15-minute batch may be only a few megabytes.

**Change.** Fetch segments below a size threshold in one GET, then answer from memory.

**Why it fits.** Inside one region S3 charges per request, not per byte. One GET of a 5 MB file costs the same as one ranged GET of 16 KiB. The trade is latency: a few megabytes take tens of milliseconds to download, about the same as the 3 query rounds they replace.

**Expected effect.** With one large segment and 4 small ones: about 17 + 4 = 21 GETs per cold query, about $0.008 per 1,000 queries, back under the target.

## Partition and prune

**Problem.** Every query visits every segment, even when it filters on a field such as a date or a tenant.

**Change.** Give the Iceberg table a partition spec on an attribute (for example, the day or the tenant), and record each segment's lower and upper bounds for attribute fields in its data-file entry. Planning then drops segments that cannot match a query's filter.

**Prior art.**

* Elasticsearch writes time-series data to one index per time window (rollover and data streams). Its `can_match` phase drops shards whose min/max for a field do not overlap a range filter.
* Quickwit stores each split's time range and its "tag field" values in a metastore, and skips splits that cannot match.
* Iceberg prunes data files by partition values and column bounds during planning. This is its main way to skip data.

**Why it fits.** A spock segment is already an Iceberg data file, and a reader already fetches the manifests when it opens. Pruning would happen in planning, with no extra GETs. Batches arrive in time order, so time bounds would separate segments well.

**Expected effect.** A query filtered to one day or one tenant visits only that partition's segments. Free-text queries with no filter do not benefit, which is why merging is still needed.

```mermaid
flowchart LR
    Q["Query<br/>day = 2026-12-18"] --> P["Planning reads<br/>manifests"]
    P -->|"partition matches"| S1["Segments for<br/>2026-12-18"]
    P -.->|"skipped, no GETs"| S2["Segments for<br/>other days"]
```

## Keep open data in the table metadata

**Problem.** Opening the index reads a footer from every segment. Open GETs grow from 5 at 1 segment to 23 at 10.

**Change.** Write each segment's footer (the small part a reader needs before it can search) into the table metadata, or into one sidecar file per snapshot, when the segment is committed.

**Prior art.** Iceberg already keeps per-file statistics in its manifests so that planning needs no reads of data files. Quickwit keeps each split's metadata in its metastore for the same reason.

**Expected effect.** Opening stays at about 5 GETs whatever the segment count, saving about 2 GETs per extra segment on every cold query.

## Term filters per segment

**Problem.** `GET /{index}/_doc/{id}` and term filters on rare values visit every segment.

**Change.** Store a bloom filter of each segment's document ids, and optionally of rare attribute values, as a blob in the segment's Puffin file or in the table metadata.

**Prior art.** Lucene ships a bloom-filter postings format for primary-key lookups. Cassandra keeps a bloom filter per SSTable for the same reason.

**Expected effect.** An id lookup reads one segment instead of all of them. Common words appear in every segment, so this does not help ordinary text queries.

## Spread keys across S3 prefixes

**Problem.** S3 documents about 5,500 GET requests per second per prefix partition. At about 11 GETs per cold query that is about 500 cold queries per second on one index. The runs here reached 5,930 GETs per second from one process with no throttling, so the limit was not hit, but a busy index would reach it.

**Change.** Put segment files under several prefixes, for example a short hash of the segment id at the start of the key.

**Prior art.** AWS's S3 performance guidance recommends spreading hot keys across prefixes, since the request limit applies per prefix.

**Expected effect.** The request limit grows with the number of prefixes. Warm readers make almost no requests and are not affected.

## Size upload parts by segment

**Problem.** Segments are uploaded in 8 MiB parts, and S3 allows at most 10,000 parts per object, so a segment over about 78 GiB fails to upload.

**Change.** Choose the part size from the segment's size, so every upload stays under 10,000 parts.

**Expected effect.** Segments up to S3's 5 TB object limit. In practice merge time limits segment size first: at the measured rate, a 50 GB segment takes about an hour to rewrite.

## Time out and retry requests

**Problem.** The S3 client has no request timeout and no retry. One stuck GET stalls the query that made it.

**Change.** Add a per-request timeout and retries with backoff to the store layer.

**Expected effect.** Bounded tail latency, and transient errors (including S3 throttling) retried instead of failing the query.
