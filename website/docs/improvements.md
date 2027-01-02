# What could be better

The W1M benchmarks pointed to a set of improvements that keep serving cheap as batches pile up. Retries, hour/day timestamp partitioning, timestamp-range pruning, and per-partition logarithmic compaction (`spock merge`) are now built; the remaining items are listed below with estimates from the W1M numbers on S3.

| Change | Problem it addresses | Who does this today | Expected effect |
|---|---|---|---|
| [Merge automatically](#merge-automatically) | Cold GETs and warm CPU grow with every segment | Lucene, Quickwit | Segment count stays near 5 instead of growing by 96 a day |
| [Fetch new small segments whole](#fetch-new-small-segments-whole) | Each commit costs a warm reader about 13 extra GETs on the queries after it | Common on object stores, where requests cost more than bytes | 1 GET per new small segment |
| [Partition and prune](#partition-and-prune) | Every query visits every segment | Elasticsearch, Quickwit, Iceberg | Filtered queries skip segments for free |
| [Compact manifests](#compact-manifests) | Each batch adds a manifest, so opening on an empty cache reads more of them | Iceberg `rewrite_manifests` | Fewer manifest GETs when a reader opens |
| [Term filters per segment](#term-filters-per-segment) | Lookups by id visit every segment | Lucene, Cassandra | Id lookups read one segment |
| [Spread keys across S3 prefixes](#spread-keys-across-s3-prefixes) | About 500 cold queries per second per index before S3 throttles | Standard S3 practice | Request limit grows with the number of prefixes |
| [Size upload parts by segment](#size-upload-parts-by-segment) | Segments over about 78 GiB cannot be uploaded | S3 multipart guidance | Up to S3's 5 TB object limit |
| [Open the disk cache faster](#open-the-disk-cache-faster) | Opening the disk cache takes about 200 ms in a new process, so a restart is slower with it than without | | A restart that is faster, not only cheaper |
| [Count matches only when asked](#count-matches-only-when-asked) | Every query scores every matching document to return an exact count | Lucene and OpenSearch (`track_total_hits`) | Questions of common words skip most of their matches |
| [Time out requests](#time-out-requests) | One stuck GET stalls a query. Retries are built | Every S3 client | Bounded tail latency |

## Where the cost goes

These are the costs of a cold query, from a reader whose cache is empty. On W1M a warm reader whose disk cache holds its working set made no GETs per query at 1 and at 8 segments, and a reader restarted on a filled disk cache opened the index with 1 GET. The costs below are paid by new readers, and by any reader the first time it touches a new segment.

In the segments run (W1M split into 1, 2, 5 and 10 segments), a cold query on one segment made about 17 GETs: 5 to open the index and 12 to answer. Every extra segment added about 6 more, because each segment is a complete small index with its own term dictionary, postings and stored documents, and a query has to visit each one. The [segment cache runs](benchmarks/segment-cache.md), with another query set, measured about 4 more per segment: 2 to open and 2 for the first query.

Segments cost a warm reader too, in CPU rather than GETs. Its p50 went from 2.6 ms at 1 segment to 4.7 ms at 8, with no GETs at either, because Tantivy does every term lookup once per segment.

<figure>
  <img src="assets/diagrams/segment-growth.png" width="720" height="264" alt="One batch every 15 minutes adds one segment, which adds 6 GETs to a cold query. One day of 96 batches adds 96 segments, which takes a cold query to about 570 GETs, or about $0.23 per 1,000 queries.">
</figure>

Most of the changes below either keep the segment count small or let a query skip segments.

## Merge automatically

**Problem.** One batch makes one segment. With a batch every 15 minutes and no merging, the index gains 96 segments a day, and a cold query costs more than 20 times the $0.01 target. `spock merge` exists, but someone has to run it.

**Change.** `spock merge` now defaults to per-partition `LogMergePolicy` compaction on partitioned tables: small recent segments merge in logarithmic tiers while large segments stay untouched. What remains is automatic background or post-commit triggering so an operator does not have to schedule `spock merge` separately.

**Prior art.** Lucene's TieredMergePolicy keeps the segment count roughly logarithmic in the index size. Quickwit's StableLogMergePolicy was designed for splits on object storage: small splits merge until they reach a target size, then are never touched again.

**Why it fits.** Merging is cheap in requests. Merging all of W1M (1 GB) made 1,210 requests, about $0.001. Its real cost is the writer's time, about 82 s for 1 GB, which a tiered policy spends mostly on small segments.

**Expected effect.** About 5 segments instead of hundreds. At 5 segments the measured cost is $0.016 per 1,000 cold queries, and the next change brings it lower. Warm queries get faster too: the warm p50 at 1 segment is about half of that at 8.

## Fetch new small segments whole

**Problem.** A warm reader fetches a new segment's blocks lazily. In the commit run, a refresh took about 135 ms and 8 GETs, and the queries after each commit then made about 13 more GETs than the same queries with no commits, all of them on the new segment. With a batch every 15 minutes, this happens all day. A reader on an empty cache pays the same per segment on its first query, however small the segment is.

**Change.** When a refresh finds a new segment below a size threshold, fetch it in one GET and put all of its blocks in the cache. Do the same for small segments when a reader opens on an empty cache.

**Why it fits.** Inside one region S3 charges per request, not per byte. One GET of a 5 MB file costs the same as one ranged GET of 16 KiB. The refresh happens off the query path, so the first query after a commit no longer pays the misses. The trade is cache space: a whole segment enters the cache at once and can push out hotter blocks from a small memory tier. The disk tier absorbs that.

**Expected effect.** 1 GET per new small segment, and first queries after a commit served from the cache. On an empty cache with one large segment and 4 small ones: about 17 + 4 = 21 GETs per cold query, about $0.008 per 1,000 queries, back under the target.

## Partition and prune

**Problem.** Every query visits every segment, even when it filters on a field such as a date or a tenant.

**Change.** Iceberg hour/day timestamp partitioning and timestamp-range pruning (`plan_files()` for timestamp-sorted DSL queries) are now built. What remains is extending partitioning and bounds pruning to non-timestamp attributes (such as tenant or service) and stats-preserving pruning for BM25-scored queries.

**Prior art.**

* Elasticsearch writes time-series data to one index per time window (rollover and data streams). Its `can_match` phase drops shards whose min/max for a field do not overlap a range filter.
* Quickwit stores each split's time range and its "tag field" values in a metastore, and skips splits that cannot match.
* Iceberg prunes data files by partition values and column bounds during planning. This is its main way to skip data.

**Why it fits.** A spock segment is already an Iceberg data file, and a reader already fetches the manifests when it opens. Pruning would happen in planning, with no extra GETs. Batches arrive in time order, so time bounds would separate segments well.

**Expected effect.** A query filtered to one day or one tenant visits only that partition's segments. Free-text queries with no filter do not benefit, which is why merging is still needed.

<figure>
  <img src="assets/diagrams/partition-pruning.png" width="720" height="286" alt="A query for day 2026-12-18 goes to planning, which reads the manifests. The segments for 2026-12-18 match and are selected. The segments for other days are skipped with no GETs.">
</figure>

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

## Open the disk cache faster

**Problem.** A reader restarted on a filled 4 GiB disk cache opened the index with 1 GET instead of 19, but took 284 ms against 205 ms with no disk tier. Opening the cache itself took 170 to 280 ms in a new process, whether the cache was empty or full. The same open, run as a test, took 70 ms empty and 9 to 16 ms populated at 1 GiB and 4 GiB, so the size of the disk is not the cause. Most of the cost looks like work a new process does once.

**Change.** First time each part of opening the cache in a new process. Then move that work out of the way, for example by opening the cache in the background and serving the first queries from S3 until it is ready.

**Expected effect.** A restart on a filled cache that is both cheaper and faster than a cold one. Until it is measured, this is the one place where the disk tier costs latency.

## Count matches only when asked

**Problem.** spock returns an exact count of matching documents with every result, so it scores every match. Real questions are ORs of common words: on W1M the median Natural Questions question answered from the cache matches 915,000 of the 1M documents, and takes 27 ms even when nothing comes from S3. The time grows with the number of matches, from 15 ms under 500,000 to 29 ms over 900,000.

**Change.** Count exactly only up to a limit, or when the request asks for it, and otherwise collect only the top results. Then the search can skip blocks of documents whose best possible score cannot reach the top 10.

**Prior art.** Lucene's block-max WAND skips documents that cannot make the top k when the total is not needed. OpenSearch counts exactly only up to 10,000 by default (`track_total_hits`).

**Expected effect.** Cached questions of common words get much faster. How much is not measured: the first step is to time scoring separately from reading blocks.

## Time out requests

**Problem.** The S3 client has no request timeout. One stuck GET stalls the query that made it.

**Done so far.** The store layer retries throttling (429, 503), other 5xx errors and connection errors, with backoff: 5 attempts, starting at 20 ms and capped at 1 s.

**Change.** Add a per-request timeout, and retry a timed-out GET like any other transient error.

**Expected effect.** Bounded tail latency.
