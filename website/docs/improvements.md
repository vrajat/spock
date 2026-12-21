# What could be better

The POC stops at the benchmarks. The measurements point to a few changes that would make serving cheaper and keep it cheap as batches pile up. Retries are built. The rest are not. Each one is a common practice in search engines or in Iceberg, and each estimate below comes from the W1M numbers on S3.

| Change | Problem it addresses | Who does this today | Expected effect |
|---|---|---|---|
| [Merge automatically](#merge-automatically) | GETs grow with every segment | Lucene, Quickwit | Segment count stays near 5 instead of growing by 96 a day |
| [Fetch new small segments whole](#fetch-new-small-segments-whole) | A new segment costs GETs on the first queries that touch it, and about 6 GETs per cold query on an empty cache | Common on object stores, where requests cost more than bytes | 1 GET per new small segment |
| [Partition and prune](#partition-and-prune) | Every query visits every segment | Elasticsearch, Quickwit, Iceberg | Filtered queries skip segments for free |
| [Compact manifests](#compact-manifests) | Each batch adds a manifest, so opening on an empty cache reads more of them | Iceberg `rewrite_manifests` | Fewer manifest GETs when a reader opens |
| [Term filters per segment](#term-filters-per-segment) | Lookups by id visit every segment | Lucene, Cassandra | Id lookups read one segment |
| [Spread keys across S3 prefixes](#spread-keys-across-s3-prefixes) | About 500 cold queries per second per index before S3 throttles | Standard S3 practice | Request limit grows with the number of prefixes |
| [Size upload parts by segment](#size-upload-parts-by-segment) | Segments over about 78 GiB cannot be uploaded | S3 multipart guidance | Up to S3's 5 TB object limit |
| [Time out requests](#time-out-requests) | One stuck GET stalls a query. Retries are built | Every S3 client | Bounded tail latency |

## Where the cost goes

These are the costs of a cold query, from a reader whose cache is empty. A warm reader with a disk cache makes no GETs per query at any segment count, and a reader restarted on a populated disk cache opens the index with 1 GET. The costs below are paid by new readers, and by any reader the first time it touches a new segment.

In the segments run (W1M split into 1, 2, 5 and 10 segments), a cold query on one segment made about 17 GETs: 5 to open the index and 12 to answer. Every extra segment added about 6 more, because each segment is a complete small index with its own term dictionary, postings and stored documents, and a query has to visit each one.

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

## Fetch new small segments whole

**Problem.** A warm reader fetches a new segment's blocks lazily. After each commit, the first queries that touch the new segment miss the cache and make a few GETs per round. With a batch every 15 minutes, this happens all day. A reader on an empty cache pays about 6 GETs per segment on its first query, however small the segment is.

**Change.** When a refresh finds a new segment below a size threshold, fetch it in one GET and put all of its blocks in the cache. Do the same for small segments when a reader opens on an empty cache.

**Why it fits.** Inside one region S3 charges per request, not per byte. One GET of a 5 MB file costs the same as one ranged GET of 16 KiB. The refresh happens off the query path, so the first query after a commit no longer pays the misses. The trade is cache space: a whole segment enters the cache at once and can push out hotter blocks from a small memory tier. The disk tier absorbs that.

**Expected effect.** 1 GET per new small segment, and first queries after a commit served from the cache. On an empty cache with one large segment and 4 small ones: about 17 + 4 = 21 GETs per cold query, about $0.008 per 1,000 queries, back under the target.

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

## Compact manifests

**Problem.** A reader on an empty cache reads the root, the table metadata, the manifest list and then every manifest of the snapshot. Each batch adds a manifest, so the manifest reads grow with the number of commits. The segments' own open data is not the problem: the manifest records where each segment's open data starts, so it is read with one GET of the right size per segment, all in one parallel round. Open latency stays about flat, 193 ms at 1 segment and about 200 ms at 8.

**Change.** Rewrite small manifests into one when their count passes a threshold, as part of merge or expire.

**Prior art.** Iceberg's `rewrite_manifests` action does this, for the same reason: planning cost grows with the number of manifests.

**Why not put the open data in the table metadata.** A segment's open data is mostly its hotcache, about 330 KB on W1M. Inlined in manifests, it would make every manifest read heavier. In one sidecar file per snapshot, every commit would rewrite every segment's hotcache, and a cached reader would fetch it all again for each new snapshot. A reader with a disk cache already opens with 1 GET at any segment count.

**Expected effect.** Fewer GETs when a reader opens on an empty cache. A small saving: about $0.0004 per 1,000 cold queries for each manifest removed.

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

## Time out requests

**Problem.** The S3 client has no request timeout. One stuck GET stalls the query that made it.

**Done so far.** The store layer retries throttling (429, 503), other 5xx errors and connection errors, with backoff: 5 attempts, starting at 20 ms and capped at 1 s.

**Change.** Add a per-request timeout, and retry a timed-out GET like any other transient error.

**Expected effect.** Bounded tail latency.
