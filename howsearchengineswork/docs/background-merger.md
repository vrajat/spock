# The background merger

At 10:35, the index holds one 2 GB segment and seven 50 MB segments. A new segment arrives every five minutes. The merge worker is idle.

- **Merge Trigger** asks what makes a merge worth doing now.
- **Merge Selection** asks which segments are worth rewriting together.

We’ll follow the eighth arrival, compare what other policies would weigh, and see what Spock does with the same inventory.

<figure>
  <img src="assets/background-merger-inventory.png" width="720" height="594" alt="Three inventory rows. Top, 10:35: one 2 GB segment and seven 50 MB segments. Middle, 10:40 with a fifty-thousand-document arrival: the eight small segments are filled solid black as the chosen inputs; a check mark labels merging the eight at 400 MB of inputs for two segments and a cross marks the rejected alternative, merging all nine at 2.4 GB for one. Bottom, 10:40 with a ninety-thousand-document arrival: nothing is chosen, and the larger arrival is textured; labels 90K starts a group and below 54K starts another, groups labeled seven of eight and one of eight, and no eligible merge.">
  <figcaption><strong>Figure 1.</strong> The same inventory at 10:35, and at 10:40 under a 50K and a 90K eighth arrival. Sizes are illustrative.</figcaption>
</figure>

## Merge Trigger

Tantivy’s default [log merge policy](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/indexer/log_merge_policy.rs) picks its merges with three rules.

1. **Start with the biggest segment.** Put the segments in order by document count. The biggest starts the first group.
2. **Compare with the segment that started the group.** A segment joins if it has at least about 60% as many live documents as that first segment. A smaller segment starts the next group. Tantivy calls each group a level.
3. **Merge when a group reaches eight.** Pick the segments in that group. The other groups wait.

The rows of Figure 1 walk through the rules. The first 50K segment is far smaller than the original 2M segment and starts a new group. The eighth 50K segment joins the seven that were waiting. Tantivy picks all eight for a merge. With a 90K arrival, it comes before the 50Ks in sorted order and starts its own group. The cutoff for that group is about 54K documents, so the seven 50Ks form a group of their own and no group reaches eight. The worker can be idle even as the total segment count rises.

Two details matter for other inventories. The sort uses total document count, including deletes. The comparison uses live counts, and each live count is clipped up to a 10,000-document floor.

With no deletes, eight 50K segments form a 400K segment, and the same grouping can form a 3.2M segment. Tantivy’s default policy excludes inputs above 10M live documents, a ceiling that applies to inputs and not to what they produce.

In the all-50K stream, seven 3.2M outputs can form a level with the original 2M segment. 2M is 62.5% of 3.2M, above the cutoff. Tantivy merges the original 2M segment with the seven 3.2M segments. The result holds 24.4M live documents. Tantivy’s default policy leaves it alone because it exceeds the 10M limit for merge inputs.

## Merge Selection

Including the 2 GB segment adds 2 GB of input reads and more bytes to write. It saves readers one segment. The [Ingestion benchmark](ingestion.md) prices what each extra segment adds to a cold query.

- **Deletes:** a rewrite can be worth it even when the segment count stays the same. Segments are immutable, and a delete is the only change an old segment takes, so the rewrite reclaims its dead bytes and postings. Lucene scores deletes reclaimed as a cost term, and Spock’s pick rule rewrites a single segment once enough of its documents are deleted ([Merging segments](merging.md)).

- **Time range:** two same-size segments far apart in time pair poorly. One holds January’s documents and one March’s, so a February query skips both. When the reader has file-level date bounds in its metadata, it skips both originals before opening a file. Plain Tantivy reads its date bounds through an already-open segment reader, as [Metadata for large search indexes](metadata.md) explains.

<figure>
  <img src="assets/background-merger-bounds.png" width="720" height="352" alt="A month axis with a January segment bar and a March segment bar, both lightly dotted and skipped, on either side of a dashed February filter band; below them, a merged January to March segment bar crosses the band and is opened.">
  <figcaption><strong>Figure 2.</strong> The merged January to March range overlaps February even though it contains no February rows.</figcaption>
</figure>

Merging that pair widens recorded bounds, so the merged range passes a bounds check the originals failed. The point transfers even when another mechanism still avoids opening the file. The wider range is a cost to weigh, not always a hard veto, so a policy can prefer a different pair. A merge that broadens an output’s bounds can undo useful locality. One defense is Quickwit’s ingestion partition key, which keeps services in separate splits that its merges do not mix, as [Partitioning a search index](partitioning.md) introduces.

## Comparing merge policies

- **Whole-index re-merge:** triggers on every flush and selects the whole index. Lester, Moffat, and Zobel’s [geometric partitioning](https://people.eng.unimelb.edu.au/jzobel/fulltext/cikm05lmz.pdf#page=7) grows segment capacities by a fixed ratio. It can still rewrite the whole index when merges carry into a larger partition, but does so less often.
- **Tantivy:** triggers when a size group holds eight segments. It selects that group by the level rule above.
- **Lucene’s [tiered policy](https://lucene.apache.org/core/8_10_0/core/org/apache/lucene/index/TieredMergePolicy.html):** triggers when the index exceeds its segment budget. It selects by scoring eligible merges on size skew, total size, and deletes reclaimed, and runs the least costly.
- **Quickwit’s [stable log policy](https://quickwit.io/docs/configuration/index-config#stable-log-merge-policy):** triggers when a new split publishes, then checks its immature splits for enough eligible inputs ([indexing docs](https://quickwit.io/docs/overview/concepts/indexing)). It favors similar sizes and nearby times.

Lester, Moffat, and Zobel compared two ways to build a searchable index for a 100 GB web collection. Re-merging rewrote the whole index for each batch. Geometric partitioning kept parts of the index separate and merged them as they grew. It built the index in about a quarter of the time. [Figure 4](https://people.eng.unimelb.edu.au/jzobel/fulltext/cikm05lmz.pdf#page=7)

The authors also ran 10,000 queries from the Excite search log against the partially built index. Compared with searching a single partition, queries took up to about 40% longer with four partitions. When the policy limited the index to two partitions, query time stayed within 20% of the single-partition baseline. [Figure 5](https://people.eng.unimelb.edu.au/jzobel/fulltext/cikm05lmz.pdf#page=7)

An eligible merge can wait for a worker. [Merging segments](merging.md) carries the worker timeline and the publication mechanics.

## The operator schedules Spock’s merges

Tantivy makes the merge decision inside the engine while writing. Spock turns that off and leaves merges across loads to the operator. The per-load builder consolidates a load’s flushed segments before upload, so a load with new or updated documents adds one segment.

Under the same five-minute workload, the operator watches the segment list grow one per load in `spock info`, each entry with its bytes, documents and deleted documents.

Spock’s decision has the same two parts. The operator decides when, judging that searching that many segments costs more than merging them and running the merge while traffic is low. The current command decides which by picking all live segments when there are several.

At the opening inventory with the 50K arrival, `spock merge` takes the 2.4 GB branch if the operator runs it at 10:40. It merges all nine at once, the concrete reason to watch the byte count as well as the segment count. `expire` reclaims the replaced files once no retained snapshot references them. [Merging segments](merging.md) covers the operation.
