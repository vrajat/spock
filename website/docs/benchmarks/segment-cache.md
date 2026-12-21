# Segment cache

How the cache works is on [How it works: Cache](../how-it-works/cache.md). This page is what it does on W1M on S3.

- On a stream of 10,000 real questions, a disk tier that can hold the index cut GETs from 12.5 per query in the first 1,000 questions to 0.75 in the last 1,000, and the p50 from 78 to 35 ms. It was still falling when the stream ended.
- With no disk tier, the reader settled at 8 GETs and 71 ms per question. A 256 MiB disk tier, a quarter of the index, settled at 6.7 GETs and 65 ms.
- A question the cache could answer without S3 still took about 27 ms, because spock counts every matching document and these questions match most of the index. Replayed benchmark queries took 4.7 ms.
- A commit costs a reader about 135 ms and 8 GETs to pick up.
- A reader restarted on a filled cache opens with 1 GET, but opening the cache took about 200 ms in a new process, so the restart was slower than one with no disk cache. I have not explained that yet.

All runs are on real S3 from one m6gd.xlarge box (arm64, 4 vCPU, 16 GiB) in the bucket's region, release build `f1dc8fa`. The index is W1M: 1M Wikipedia articles, 971 MiB of segment files, split into 1 or 8 segments. The disk tier is a file on the box's local NVMe, written through the OS page cache, so many disk hits were served from RAM by the OS.

## Real questions

The questions are the first 10,000 of [Natural Questions](https://ai.google.com/research/NaturalQuestions) (NQ-open), real questions people typed into Google. Each becomes an OR of its words on the body text, what an OpenSearch `match` query does by default. They are 9,996 distinct questions with a median of 8 words, mostly common ones: "the" is in 69% of them. The reader runs them once, in order, with a 256 MiB memory tier, on 8 segments. Nothing is replayed, so every cache hit comes from words that earlier questions shared.

--8<-- "snippets/charts/cache-nq-curve.html"

| GETs per question | 1st 1,000 | 2nd | 4th | 6th | 8th | 10th |
|---|---|---|---|---|---|---|
| No disk tier | 13.1 | 7.9 | 7.9 | 8.0 | 8.1 | 8.0 |
| 256 MiB disk tier | 12.8 | 6.5 | 6.6 | 6.5 | 6.7 | 6.7 |
| 1 GiB disk tier | 12.5 | 4.3 | 2.3 | 1.5 | 1.1 | 0.75 |
| Questions with no GET, 1 GiB | 1% | 6% | 22% | 35% | 45% | 56% |

Without a disk tier, or with a small one, the reader stops improving after the first 1,000 questions: the blocks it needs do not fit, so it keeps fetching blocks it has already fetched. With 1 GiB, nothing is evicted, so every miss is a block the stream reads for the first time. Over the 10,000 questions it read 725 MiB of distinct blocks, three quarters of the index. A 4 GiB disk tier gave exactly the same counts, because W1M fits in 1 GiB. W1M is too small to show how big a disk tier needs to be.

--8<-- "snippets/charts/cache-nq-last.html"

A question's latency depends on whether it misses at all, more than on how many GETs it makes. In the second half of the 1 GiB run, a question with no GET took 27 ms at p50, and one with a single GET took 51 ms. Each miss costs a round trip to S3.

## What a cached question costs

A question answered entirely from the cache took 27 ms at p50, and the time grows with the number of documents it matches: 15 ms under 500,000 matches, 29 ms over 900,000. These questions are ORs of common words, so the median one matches 870,000 of the 1M documents. spock returns an exact count of matches, so it scores every one, and cannot skip documents that could not make the top 10.

The replayed queries of the [other benchmarks](index.md) are different: 500 luceneutil queries, run for 3 passes, repeated 3 times. They are mostly one or two words. After the first pass everything they read is cached, and they take 2.6 ms at p50 on 1 segment and 4.7 ms on 8, with no GETs. Across the 3 repeats the p50 moved by less than 2%.

--8<-- "snippets/charts/cache-fill.html"

| Replayed queries | 1 segment | 8 segments |
|---|---|---|
| GETs per query, first pass | 9.4 | 18.9 |
| KiB per query, first pass | 337 | 479 |
| GETs per query, after | 0 | 0 |

Going from 1 to 8 segments almost doubles the cached p50. Tantivy searches each segment separately, so a query does every term lookup once per segment. That cost is CPU, and merging removes it.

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
