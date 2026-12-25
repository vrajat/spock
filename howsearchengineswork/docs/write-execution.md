# How a write runs

A write turns a batch of changes into index files and publishes them with an atomic swap of a metadata file. Readers use the metadata file to find segment files. Files written by the writer are not visible to a reader until the metadata file naming the new files is swapped in. The batch lives in three places before that swap: documents buffered in a worker’s memory, unreferenced segment files on disk, and stamped deletes waiting in a queue.

The example is the batch from [Metadata for large search indexes](metadata.md). Segment S1 holds A and old B. The batch adds C and updates B. The update deletes old B and adds B′. The three operations reach the writer in this order:

| Operation | Opstamp | Where it waits |
| --- | ---: | --- |
| Delete old B | k | The delete queue |
| Add B′ | k + 1 | A worker’s memory arena |
| Add C | k + 2 | A worker’s memory arena |

## Writing in Tantivy

Every operation takes a monotonic `u64` opstamp from the writer’s stamper. In an update operation, a delete is stamped before the add. A delete only affects documents inserted before it, so the delete reaches old B and never B′.

The writer buffers B′ and C in a worker’s memory arena, and old B’s delete waits in a shared queue. A flush writes S2’s files to disk, and no `meta.json` lists them.

The commit is the publish point. It applies the queued delete to S1 as one full replacement alive bitset, `[1, 0]` with old B’s bit cleared; [Deletes in immutable segments](deletes.md) has the `.del` companion. It moves S2 into the committed inventory and replaces `meta.json` atomically. The new `meta.json` lists S1 with its delete state and S2.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/write-execution.png">
    <img src="assets/write-execution.gif" width="800" height="540" alt="The delete, add B′ and add C take opstamps k, k+1 and k+2. B′ and C buffer in a worker’s arena while the delete waits in the queue. The flush writes S2’s unreferenced files; the commit applies the delete as S1’s .del bitset [1, 0] and swaps in a meta.json listing S1 and S2. A reader that reloads sees A, B′ and C.">
  </picture>
  <figcaption><strong>Figure 1.</strong> The commit applies the queued delete and swaps <code>meta.json</code>; a reader that reloads sees B′ and C.</figcaption>
</figure>

## Writing in Spock

Spock stores the same index on object storage, and the writer is a short-lived process instead of a resident one: `spock load` opens a Tantivy writer for one batch and exits. The batch still runs as above; what changes is the publish point. A lone writer can swap a local `meta.json`, but writers that share remote storage need a point they can all see, and an Iceberg snapshot is that point. [Spock’s write path](https://spock.vrajat.com/how-it-works/writes/#write-path)

Tantivy’s automatic merge policy is switched off: a background merge is nearly free on local disk, but on object storage it rewrites bytes billed per request. Spock merges only when it decides to ([Merging segments](merging.md)). A batch still ends as one segment: a small batch builds it directly, and a large batch builds several that Spock merges down to one.

The writer resolves old B’s id against the base snapshot to its segment-local doc id in S1: the delete has to name where the old document lives now. It builds one segment from the batch’s inserts and updates, packs it into one Puffin object, and uploads it with one streaming PUT. A segment is one object, so a reader opens it with one suffix GET ([What’s inside a segment?](segments.md)).

The publish point is the snapshot. A batch of pure inserts commits an Append. A batch that deletes or updates, like this one, commits an Overwrite: the commit writes one replacement `.del` blob for S1 with old B’s bit cleared, and the new segment and the delete publish in the same snapshot. There is no `meta.json` in storage: the snapshot lists the segments, and a reader builds the `meta.json` it hands Tantivy from the segments it opens. The uploaded objects are orphans until the `If-Match` update of the metadata pointer succeeds; if another writer committed first, Spock resolves the changes against the new snapshot and retries. [Spock’s commit protocol](https://spock.vrajat.com/how-it-works/writes/#commit-protocol)

The W1M run on Amazon S3 uses one million Wikipedia documents and change batches of 80% updates, 10% deletes and 10% inserts. A 1% batch of 10,001 changes cost 25 requests (10 PUT, 15 GET, $0.00006). A 10% batch of 100,001 changes cost 69 requests (19 PUT, 50 GET, $0.0001). A batch is one segment uploaded in a few large parts, so its requests grow with the batch, not with the index. [Spock’s measured write costs](https://spock.vrajat.com/cost/#writing-batches)

A reader that reloads after the batch finds A, B′ and C, and old B cannot match. The buffered documents, the unreferenced files and the queued delete stayed invisible until one publish point. B′ crossed that point together with the delete of old B. That is why a reader sees the update or the old document, never both and never neither.
