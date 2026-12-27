# Merging segments

A merge is write-path work that buys back what [many segments](segments.md) and [accumulated deletes](deletes.md) cost: it rewrites the survivors into fewer, live-only segments.

## Merging in Tantivy

Continue the deletes lesson: S1 holds A at local ID 0 and a deleted C at 1 (`[1, 0]`); S2 a deleted old B (`[0]`); S3 B′ at local ID 0.

A merge reads all three with their alive bitsets, drops the deleted documents, renumbers the survivors, and writes one live-only segment M: local ID 0 holds A, local ID 1 holds B′, fully alive with contiguous IDs, no `.del`. Only alive documents enter the doc-ID mapping (`StackedWithDeletes` when any input has deletes); field norms merge first, for alive documents only; postings are filtered by that bitset and remapped.

<figure>
  <img src="assets/merging.png" width="800" height="600" alt="Segments S1, S2 and S3 merge into one live-only segment. S1 keeps A at local ID 0 and hides C at local ID 1 with alive bits 1 and 0. S2 hides old B with alive bit 0. S3 holds B′ at local ID 0. The merged segment holds live documents only, A at local ID 0 and B′ at 1, with no delete file.">
  <figcaption><strong>Figure 1.</strong> Merging S1, S2, and S3 writes only A and B′, with contiguous local document IDs.</figcaption>
</figure>

C and old B stop existing in M:

- **Postings:** `local` and `disks` are gone from the dictionary; `storage` keeps only A and B′.
- **Stored bytes:** their `_source` rows are never copied.
- **Statistics:** `N` and the token totals count A and B′ only.

What it buys back: fewer segment readers on every query. In the measured W1M run on Amazon S3, cold queries averaged 16.9 GETs with one segment, 22.8 with two, 40.1 with five and 68.9 with ten, so a merge returns the index to the one-segment cost. [Spock’s measured request counts](https://spock.vrajat.com/cost/#more-segments-more-gets) Deleted documents' bytes leave the index, and [BM25](bm25.md) statistics stop counting [documents that can no longer match](deletes.md). The price: every input segment's bytes are rewritten; M is a new object, so a warm reader pays cold reads again until its cache covers M; old files remain until [expiration and garbage collection](deletes.md).

## Merging in Spock

`spock merge` is a maintainer command the operator runs. Nothing merges the live segments automatically during writes. The [background merger](background-merger.md) chapter covers the two policy questions, when a merge triggers and which segments it picks.

- **Picking:** two or more live segments: merge all. A single segment: merge only when more than a tenth of its documents are deleted (default `0.10`, configurable). Every picked document deleted: reclaim, dropping the segments and adding none.
- **Rounds:** at most ten segments per round (`MERGE_FANIN`), Tantivy’s own merge policy disabled so Spock decides.
- **The merge:** each picked segment is downloaded with its native `.del`; Tantivy drops the deleted documents and renumbers IDs; the merged document count must equal the sum of the alive documents.
- **Commit:** one Iceberg Replace snapshot swaps the picked segments for M atomically; an old reader keeps its snapshot while its files are retained. If a delete changed underneath, the merge is stale: it starts over, up to five attempts, deleting the orphaned upload.
- **BM25 exactness:** after deletes, Tantivy estimates M’s token totals from quantized field norms. Spock recomputes the exact live totals (stored total minus the deleted documents’ tokens, counted from stored `_source`) and patches the 8-byte total that opens each field’s section of M’s `.idx`. A parity benchmark asserts a merged index matches a never-deleted one.
- **The same run:** the merge cost 1,210 requests ($0.0011): 125 PUT plus 1,085 GET. Storage held 2.08 GB before `expire` and 1.00 GB after expire and gc, so run `expire` after `merge`. [Spock’s measured costs](https://spock.vrajat.com/cost/)

## Merging while indexing continues

A small segment arrives every five minutes. Groups hold eight segments, and one merge worker runs the merges.

A group of eight arrives every forty minutes. One worker with a thirty-minute merge keeps up. A sixty-minute merge falls behind, and at 11:20 the next group is already queued. Even the thirty-minute case leaves one output per group, so keeping the total segment count bounded also takes work at larger levels.

<figure>
  <img src="assets/background-merger.png" width="720" height="640" alt="Two timelines under five-minute arrivals with eight segments per group and one merge worker. Fast panel: a thirty-minute merge starts at 10:40 and finishes before 11:20, so the free worker starts the second group at 11:20. The segment count, including the largest segment, drops when the replacement publishes. Slow panel: a sixty-minute merge runs from 10:40 past 11:20, so the second group waits eligible and unmerged. The count drops only when that replacement publishes.">
  <figcaption><strong>Figure 2.</strong> The second group becomes eligible at 11:20. A fast merge finishes before then, so the worker is free to start it. A slow merge is still on the first group. Counts include the largest segment and drop where replacements publish.</figcaption>
</figure>

The replacement reaches readers when the index’s metadata names it, so a searcher opened earlier keeps its earlier view ([Metadata for large search indexes](metadata.md)).

The merger marks its inputs so no second merge picks them, and the writer’s commits do not wait. A delete that lands during the rewrite is applied to the fresh output ([Deletes in immutable segments](deletes.md)).

A merge shares the machine’s CPU and IO with indexing and queries, so a merger that runs constantly leaves less of both for the writer and the readers. No published benchmark measures that contention.
