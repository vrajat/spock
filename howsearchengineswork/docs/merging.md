# Merging segments

After the batch in [Deletes in immutable segments](deletes.md), a Spock index has three segments and four documents. Only A and B' are alive. A query for `storage` opens all three segments to return two hits.

A merge rewrites the live documents into one new segment, M. The same query then opens one segment and returns the same two documents.

## From three segments to one

1. **Read each segment with its alive bits.** S1 contributes A, S3 contributes B', and S2 contributes nothing.
2. **Assign new local IDs.** A becomes 0 and B' becomes 1. The deleted documents get no ID.
3. **Rewrite the index structures.** Combine the postings for each term, drop deleted documents, and replace the old IDs with the new ones. Copy the stored text of A and B'.
4. **Publish M in place of its inputs.** Readers that open the index after this see M and no `.del` file.

<figure>
  <img src="assets/merging.png" width="720" height="374" alt="Segments S1, S2 and S3 merge into one live-only segment. S1 keeps A at local ID 0 and hides C at local ID 1 with alive bits 1 and 0. S2 hides old B with alive bit 0. S3 holds B′ at local ID 0. The merged segment holds live documents only, A at local ID 0 and B′ at 1, with no delete file.">
  <figcaption><strong>Figure 1.</strong> The merge drops C and old B, and numbers the survivors from 0.</figcaption>
</figure>

The postings show the effect. Numbers are local document IDs, and S2 is left out because its only document is deleted.

| Term | S1 | S3 | M |
| --- | --- | --- | --- |
| `iceberg` | 0 | 0 | 0, 1 |
| `storage` | 0, 1 | 0 | 0, 1 |
| `local` | 1 | | Gone from the dictionary |

Only C contained `local`, so the term disappears with it. Document counts and average field length now cover A and B' only, which corrects the [BM25](bm25.md) statistics.

## What a merge buys and what it costs

The numbers come from Spock runs over a million documents on S3. [Spock's measured costs](https://spock.vrajat.com/cost/)

| Buys | Costs |
| --- | --- |
| Fewer requests per cold query. The mean was 68.9 GETs with ten segments and 16.9 with one. | Every live byte is read and written again. Merging that 1 GB index took 82 seconds and 1,210 requests, about $0.001. |
| Less work per query, because each term is looked up in fewer segments. | M is a new file, so a reader with a warm cache has to fetch its blocks again. |
| Space back from deleted documents. | More space until the old files are removed. Storage went to 2.08 GB after the merge and 1.00 GB after cleanup. |

The same document can be rewritten many times. If every new batch triggered a merge of the whole index, a 1 GB index would be rewritten to add a few megabytes. Merging segments of similar size avoids most of that. [The background merger](background-merger.md) explains how a policy picks them.

## Merge while new segments arrive

An engine that merges in the background has to finish each merge before the next one is due. Suppose a small segment arrives every five minutes, a merge combines eight of them, and one worker runs the merges. Eight segments arrive every forty minutes.

<figure>
  <img src="assets/background-merger.png" width="720" height="660" alt="Two timelines under five-minute arrivals with eight segments per group and one merge worker. Fast panel: a thirty-minute merge starts at 10:40 and finishes before 11:20, so the free worker starts the second group at 11:20. The segment count, including the largest segment, drops when the replacement publishes. Slow panel: a sixty-minute merge runs from 10:40 past 11:20, so the second group waits eligible and unmerged. The count drops only when that replacement publishes.">
  <figcaption><strong>Figure 2.</strong> The counts include one large existing segment. A 30-minute merge finishes before the next eight segments are ready at 11:20. A 60-minute merge does not, so the second group waits and each drop starts from a higher count.</figcaption>
</figure>

With a 30-minute merge, the worker is free when the second group is ready. Each round still leaves one merged segment behind, so those outputs need merging too, and that work has to fit in the gaps. With a 60-minute merge, the worker is still busy with the first group when the second is ready. New work arrives every 40 minutes, so the backlog grows for as long as the stream lasts. More workers, larger batches, or fewer rewrites can close the gap. Merges also use the CPU and IO that indexing and queries need.

New deletes can arrive while a merge runs. If A is deleted halfway through, M would bring it back. An engine has to apply that delete to M before publishing it, or start the merge again.

## Merging in Spock

Spock does not merge in the background. An operator runs `spock merge`, usually when query traffic is low.

1. **Pick.** With two or more live segments, take all of them. With one, rewrite it only if more than 10% of its documents are deleted. That threshold is configurable.
2. **Merge.** Download the segments with their `.del` files and let Tantivy merge them, at most ten at a time. Check that the output has as many documents as the inputs had alive.
3. **Fix the statistics.** Tantivy estimates token totals after deletes from rounded field lengths. Spock counts the deleted tokens and writes the exact total, so scores match an index that never held those documents.
4. **Commit.** One Iceberg snapshot swaps the inputs for M. If a load deleted something from an input in the meantime, the merge starts over, up to five attempts.

The old files stay until no kept snapshot needs them. Run `spock expire` after a merge to get the space back. [Spock's maintenance commands](https://spock.vrajat.com/how-it-works/maintenance/)

The swap in the last step depends on the index's metadata. [Metadata for large search indexes](metadata.md) shows how a reader moves from the old list of segments to the new one.
