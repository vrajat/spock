# When does a segment cache pay off?

**Keep whole-segment caching opt-in.** Its clearest win was a reader restarting with a small segment already on its SSD. With 35 ms added to each object-store request, median time to open the index and return the first results fell from **291 ms to 226 ms** (23%). A reader filling an empty cache took **292 ms** and transferred **4.6× as many bytes** as ordinary range reads.

## What happens on a read?

A Spock segment is an immutable Puffin object containing Tantivy files. A query may need only part of a term dictionary, a postings list and a few stored documents. Ordinarily Spock reads the segment suffix to open it, then fetches missing byte ranges as the query needs them. A later fetch can depend on an offset learned from an earlier one. Those successive network waits are what caching can save.

With the experiment enabled, Spock can fetch an eligible segment in one GET while opening the index. Foyer stores it on local SSD in 64 KiB chunks. Tantivy still asks for byte ranges. A new reader on the same machine can serve those ranges from the chunks already on disk. Segments above the configured limit (4 MiB here) follow the ordinary range path.

Iceberg determines which bytes a reader may use. On refresh, Spock checks the current root pointer. The chosen snapshot’s manifests identify its live segments and delete vectors. Two snapshots can reuse the same immutable segment bytes while exposing different live documents.

## What did fewer GETs buy?

The small index contained 16,000 documents in one 3.02 MB segment. These figures cover opening the index **and** running the first query. Each column represents a fresh process.

| Object-store work | Ordinary range reads | Empty SSD, fill on open | Populated SSD, reopen |
|---|---:|---:|---:|
| Mean GETs per sample | 11.1 | 5 | 4 |
| Median bytes read | 653 KB | 3,030 KB | 7 KB |

The fill eliminated about six GETs by downloading the rest of the segment up front. Reopening eliminated the segment GET too. The remaining four requests read metadata so the new process could establish its snapshot.

| Added delay per HTTP request | Range reads, p50 | Fill, p50 | Reopen, p50 |
|---|---:|---:|---:|
| 0 ms | 23 ms | 90 ms | 72 ms |
| 15 ms | 139 ms | 177 ms | 141 ms |
| 35 ms | 291 ms | 292 ms | **226 ms** |

On direct MinIO, even a populated SSD added about 50 ms to the first result. At 15 ms the populated cache was roughly tied with range reads. Only the 35 ms setting showed a clear latency win for reuse, including at p90 (272 ms versus 312 ms). Three delay settings leave the exact crossover unresolved.

## What if the index has larger segments?

A second index had 100,000 documents in one 18.9 MB segment. It exceeded the admission limit. At 35 ms added delay, both paths averaged 15.8 GETs and read a median 813 KB. Enabling the cache still raised median time from **300 ms to 362 ms**. A fresh process paid to open the cache even though the segment could never enter it.

## Where the result applies

The existing Spock benchmark ran 24 fresh processes per configuration against local MinIO using a development build. Each process opened the same index and ran one query. The reuse runs started with a cache populated by an earlier process. A proxy added a fixed delay independently to each request, allowing concurrent requests to overlap.

This makes a case for retaining an SSD across reader restarts when remote reads are slow and small segments recur. A long-lived server pays cache startup once and can also reuse ordinary blocks in RAM. Its steady-state advantage, and performance on real S3 with variable latency and bandwidth, remain open questions.
