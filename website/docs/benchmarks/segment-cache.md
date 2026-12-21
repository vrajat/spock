# Segment cache

How the cache works is on [How it works: Cache](../how-it-works/cache.md). This page is what it does on W1M on S3.

The reader runs 10,000 real questions in order, once, on 8 segments. With a disk tier that can hold the index, the S3 requests per question keep falling for the whole stream, from 12.5 to 0.75. With no disk tier or a small one they stop falling after the first 1,000 questions.

--8<-- "snippets/charts/cache-nq-gets.html"

Fewer GETs means lower latency, down to a floor. A question that needs nothing from S3 still takes about 27 ms, because spock scores every matching document.

--8<-- "snippets/charts/cache-nq-latency.html"

A commit costs a reader one refresh: about 135 ms and 8 GETs. Checking when nothing changed costs 23 ms and 1 GET.

--8<-- "snippets/charts/cache-refresh.html"

A filled disk cache lets a new process open the index with 1 GET instead of 19, but opening the cache itself takes about 200 ms, so the restart is slower. I have not explained that yet.

--8<-- "snippets/charts/cache-restart.html"

All runs are on real S3 from one m6gd.xlarge box (arm64, 4 vCPU, 16 GiB) in the bucket's region, release build `f1dc8fa`. The index is W1M: 1M Wikipedia articles, 971 MiB of segment files, split into 1 or 8 segments. The disk tier is a file on the box's local NVMe, written through the OS page cache, so many disk hits were served from RAM by the OS.

## Real questions

The questions are the first 10,000 of [Natural Questions](https://ai.google.com/research/NaturalQuestions) (NQ-open), real questions people typed into Google. Each becomes an OR of its words on the body text, what an OpenSearch `match` query does by default. They are 9,996 distinct questions with a median of 8 words, mostly common ones: "the" is in 69% of them. The reader runs them once, in order, with a 256 MiB memory tier, on 8 segments. Nothing is replayed, so every cache hit comes from words that earlier questions shared.

--8<-- "snippets/charts/cache-nq-ends.html"

| Questions | GETs per question, no disk tier | GETs per question, 1 GiB disk | No GET, no disk tier | No GET, 1 GiB disk |
|---|---|---|---|---|
| 1 to 1,000 | 13.1 | 12.5 | 1% | 1% |
| 1,001 to 2,000 | 7.9 | 4.3 | 1% | 6% |
| 3,001 to 4,000 | 7.9 | 2.3 | 1% | 22% |
| 5,001 to 6,000 | 8.0 | 1.5 | 2% | 35% |
| 7,001 to 8,000 | 8.1 | 1.1 | 1% | 45% |
| 9,001 to 10,000 | 8.0 | 0.75 | 1% | 56% |

Without a disk tier the reader stops improving after the first 1,000 questions. The blocks it needs do not fit in 256 MiB of memory, so it keeps fetching blocks it has already fetched. With 1 GiB, nothing is evicted, so every miss is a block the stream reads for the first time. Over the 10,000 questions it read 725 MiB of distinct blocks, three quarters of the index. A 4 GiB disk tier gave exactly the same counts, because W1M fits in 1 GiB, so W1M cannot show how big a disk tier needs to be.

A question's latency depends on whether it misses at all, more than on how many GETs it makes. In the second half of the 1 GiB run, a question with no GET took 27 ms at p50 and one with a single GET took 51 ms. Each miss costs a round trip to S3.

## What a cached question costs

A question answered entirely from the cache takes longer the more documents it matches. spock returns an exact count of matches, so it scores every matching document, and these questions are ORs of common words: the median one matched 915,000 of the 1M documents.

--8<-- "snippets/charts/cache-nq-matches.html"

These are the 2,253 questions in the second half of the 1 GiB run that made no GET. Scoring only what could reach the top 10 would skip most of those documents; see [What could be better](../improvements.md#count-matches-only-when-asked).

## Under load

The reader is offered 12, 48 and 192 replayed queries per second for 30 s, at 8 segments, and kept up at every rate. The chart is the second wave, which replays the queries of the first, so it shows a fully cached reader under load. S3 did not throttle and no request was retried.

--8<-- "snippets/charts/cache-qps.html"

## Commits

A writer commits every 50 queries, 10 times, while the reader runs. The reader checks `root.json` before each query.

| | p50 | range | GETs | KiB |
|---|---|---|---|---|
| Refresh after a commit | 135 ms | 125 to 219 ms | 8 | 53 |
| Check with no change | 23 ms | | 1 | |

A refresh reads the new metadata, manifest list and manifest, and opens the new segment. All of those objects are new, so the metadata cache does not help here. It helps a reader that opens a snapshot it has already seen.

All the runs on this page check `root.json` before every query. That is 1 GET per query on top of the GETs in the tables, as many as the queries themselves made in the second half of the 1 GiB run. A server checks once per refresh interval instead (`--refresh-ms`, default 1 s).

## Restarts

A new process on 8 segments, 3 times each. The first query is one query, so these numbers are indicative.

| | Open | of which, opening the cache | GETs to open | First query | GETs in it |
|---|---|---|---|---|---|
| No disk tier | 205 ms | | 19 | 95 ms | 22 |
| Empty disk cache | 425 ms | 226 ms | 19 | 99 ms | 22 |
| Filled disk cache, query it has seen | 284 ms | 182 ms | 1 | 7 ms | 0 |
| Filled disk cache, new query | 305 ms | 204 ms | 1 | 69 ms | 15 |

A filled cache saves the GETs: 1 instead of 19 to open, and none for a query it has seen. It does not save time. Opening the cache took 170 to 280 ms in a new process, whether the cache was empty or filled.

It is not the size of the disk. The same open, run as a test on the same box, took 70 ms empty and 9 to 16 ms populated at 1 GiB and 4 GiB, and its first open in the process took 127 ms. The reader's own open shows the same pattern: about 210 ms first in a process, 114 ms second. So most of the cost looks like work a new process does once. I have not timed its parts yet.

## Not measured yet

- Where the time goes when a new process opens the cache.
- Whether the 27 ms of a cached question is all scoring. The match counts point that way, but nothing times scoring separately.
- How big a disk tier needs to be for an index larger than RAM. W1M fits in the smallest tier that helps.
- The disk tier on the disk itself rather than through the OS page cache.
- That a new snapshot evicts nothing. The design says so (every cached object is immutable), but the commit run reads each query once, so it cannot show how much of the cache survives a commit.
- How the reader behaves when S3 throttles. No request needed a retry in these runs.

The numbers come from `data/cache-w1m-s3.json`. To regenerate it from a box run, run `python3 scripts/cache_extract.py <results-dir> <nq-results-dir>` and then `python3 scripts/cache_charts.py`.
