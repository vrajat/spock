# The background merger

At 10:35 an index holds one 2 GB segment with 2 million documents, and seven 50 MB segments with 50,000 documents each. At 10:40 another 50 MB segment arrives, and a merge starts. If that segment had held 90,000 documents, nothing would have happened.

A background merger makes two decisions. The **trigger** decides whether a merge is worth doing now. The **selection** decides which segments to rewrite together.

<figure>
  <img src="assets/background-merger-inventory.png" width="720" height="594" alt="Three inventory rows. Top, 10:35: one 2 GB segment and seven 50 MB segments. Middle, 10:40 with a fifty-thousand-document arrival: the eight small segments are filled solid black as the chosen inputs; a check mark labels merging the eight at 400 MB of inputs for two segments and a cross marks the rejected alternative, merging all nine at 2.4 GB for one. Bottom, 10:40 with a ninety-thousand-document arrival: nothing is chosen, and the larger arrival is textured; labels 90K starts a group and below 54K starts another, groups labeled seven of eight and one of eight, and no eligible merge.">
  <figcaption><strong>Figure 1.</strong> The eighth 50K segment completes a group of eight. A 90K segment starts a group of its own instead. Sizes are illustrative.</figcaption>
</figure>

## Group segments by size

Tantivy's default [log merge policy](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/indexer/log_merge_policy.rs) looks for eight segments of similar size.

1. **Sort the segments by document count, largest first.** The largest starts the first group.
2. **Compare each segment with the one that started the current group.** It joins if it has at least about 60% as many documents. Otherwise it starts a new group.
3. **Merge any group that has at least eight segments.** The others wait.

Here are both arrivals at 10:40.

| Arrival | Group starts with | Smallest that can join | Members | Merge? |
| --- | ---: | ---: | ---: | --- |
| 50K | 2M | 1.19M | 1 | No |
| | 50K | 30K | 8 | Yes |
| 90K | 2M | 1.19M | 1 | No |
| | 90K | 54K | 1 | No |
| | 50K | 30K | 7 | No |

With the 90K arrival the index has nine segments and the worker is idle, because the trigger depends on how many segments are similar in size and not on the total.

Three limits affect other inventories. Segments under 10,000 documents are treated as if they had 10,000, so tiny ones group together. Segments above 10 million live documents are left out. With the default settings, a group is not merged just because many of its documents are deleted.

## Why similar sizes?

The policy could have merged all nine segments at 10:40. That leaves one segment instead of two and saves readers about [six GETs per cold query](ingestion.md), but the merge reads 2.4 GB instead of 400 MB. Repeated every forty minutes, it would rewrite the same 2 GB 36 times a day.

With groups of similar size, a document is rewritten far less often. Eight 50K segments make a 400K segment, and eight of those make a 3.2M segment. A document in the 3.2M segment has been rewritten twice, while 64 batches arrived.

The large segment gets its turn too. Once seven 3.2M segments exist, the original 2M segment is big enough to join their group, because the cutoff is 1.9M. The merge produces 24.4 million documents. That is over the 10 million limit, so the default policy leaves it alone unless deletes bring it back under 10 million live documents.

## Other reasons to pick a segment

**Deletes.** A large segment with many deleted documents wastes space and slows queries, and a new merge partner may not arrive for weeks. A policy can rewrite it alone to drop the deleted documents. Lucene counts reclaimed deletes in a merge's favor. [Lucene's tiered policy](https://lucene.apache.org/core/8_10_0/core/org/apache/lucene/index/TieredMergePolicy.html)

**Time range.** Suppose one segment holds January and another holds March. A search for February skips both if the reader can see their [date bounds in metadata](metadata.md). Merge them and the new segment runs from January to March, so the same search has to open it and finds nothing.

<figure>
  <img src="assets/background-merger-bounds.png" width="720" height="352" alt="A month axis with a January segment bar and a March segment bar, both lightly dotted and skipped, on either side of a dashed February filter band; below them, a merged January to March segment bar crosses the band and is opened.">
  <figcaption><strong>Figure 2.</strong> The merged range covers February, though no document in it is from February.</figcaption>
</figure>

For data that is usually filtered by time, merging neighbors keeps the ranges narrow. A partition key has a similar effect. Quickwit does not merge splits from different partitions, so [a split for one service](partitioning.md) stays that way.

## How engines differ

| Policy | Merges when | Picks |
| --- | --- | --- |
| Merge everything | Every new batch | The whole index |
| Tantivy, log | A size group reaches eight | That group |
| Lucene, tiered | The index has more segments than its budget | The best-scoring set by size balance, total size, and deletes |
| Quickwit, [stable log](https://quickwit.io/docs/configuration/index-config#stable-log-merge-policy) | A new split is published and enough similar ones are waiting | Splits of similar size and nearby time |

Lester, Moffat, and Zobel measured both ends of this trade on a 100 GB web collection. Their geometric partitioning keeps segments in a series of increasing sizes. It built the index in about a quarter of the time that rewriting the whole index for each batch took. Queries got slower, because they had more partitions to search: up to about 40% slower with as many as four partitions, and within 20% with at most two. [Geometric partitioning, Figures 4 and 5](https://people.eng.unimelb.edu.au/jzobel/fulltext/cikm05lmz.pdf#page=7)

## In Spock, the operator is the policy

Spock turns off Tantivy's merge policy across loads. Each load adds one segment, and `spock info` lists the segments with their bytes, documents, and deleted documents. The operator decides when the count is worth a merge.

`spock merge` makes the selection, and it is simple: with two or more segments, it takes them all. At 10:40 that is the 2.4 GB merge that Tantivy avoided. It works for an index that loads a few batches a day and merges at night. For a batch every five minutes, a size-based policy would rewrite far less.

[Merging segments](merging.md) covers what happens once the inputs are chosen, and what happens when merges take longer than the time between them.
