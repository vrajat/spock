# How search engines skip scoring

Block-max WAND skips scoring when an upper bound shows that no document in a range can reach the current top k. The bound tells the collector which scores it can skip. A block can still contain matching documents.

## The cutoff rises as better hits arrive

In a top-two search for `iceberg OR storage`, suppose the second hit scores 1.2. If the highest possible score in the next range is 0.9, none of its documents can displace either hit. The collector can skip scoring them. A range that can tie the cutoff needs to be considered unless the collector’s tie rule already settles the order.

## Plain WAND finds the next document worth scoring

WAND expands to Weak AND, also written Weighted AND. The original operator checks whether the terms matching a document contribute enough weight to be worth scoring.

In top-k execution, the weights are upper bounds on term scores, and the threshold is the collector’s cutoff. The query stays `iceberg OR storage`; the bound decides which matches need a BM25 score. [WAND paper](https://research.google/pubs/efficient-query-evaluation-using-a-two-level-retrieval-process/)

WAND considers the current postings cursors in document ID order and adds their score bounds. The pivot is the first cursor’s document ID where that sum is high enough to challenge the cutoff.

<figure>
  <img src="assets/wand-trace.png" width="720" height="814" alt="Three panels show WAND at cutoff 1.2, with columns aligned by document ID. Panel one: two sorted postings lists, iceberg with documents 2, 5, and 9 and storage with documents 5 and 11. The iceberg cursor sits at document 2 with bound 0.8 and the storage cursor at document 5 with bound 0.6; before document 5 only iceberg can match, and 0.8 is below the cutoff. Panel two: the cumulative bound 0.8 plus 0.6 equals 1.4 reaches the cutoff, so document 5 is the pivot; the iceberg iterator seeks from 2 to 5, and document 2 is crossed out as skipped without scoring. Panel three: both cursors sit at document 5, filled solid black as scored; document 5 scores 1.3, replaces the second hit, and the cutoff rises to 1.3. A note adds that block-max WAND checks the bounds of the postings blocks covering the pivot and, below the cutoff, skips past a block boundary.">
  <figcaption><strong>Figure 1.</strong> WAND at cutoff 1.2: the iceberg bound alone cannot reach it, document 5 becomes the pivot, the seek skips document 2, and scoring 5 raises the cutoff to 1.3. Scores are illustrative.</figcaption>
</figure>

Before document 5, only `iceberg` can match. Its bound of 0.8 is below the 1.2 cutoff, so WAND seeks to 5, where the two term bounds add to 1.4. Both cursors reach that document. A BM25 score of 1.3 puts it in the top two and raises the cutoff.

## Block-max WAND adds a check at the pivot

Block-max WAND uses the bounds for the postings blocks covering the pivot. If their sum is below the cutoff, the engine skips the candidate and advances past a block boundary without scoring it. [Block-max WAND paper](https://research.engineering.nyu.edu/~suel/papers/bmw.pdf)

The sum can be low even if one term scores much higher elsewhere. Ding and Suel measured this on an in-memory GOV2 index using the TREC 2006 efficiency queries. For multi-term disjunctions returning the top ten by BM25, mean query time fell from 77.6 ms with WAND to 27.9 ms with block-max WAND. [Table 1](https://research.engineering.nyu.edu/~suel/papers/bmw.pdf#page=7)

## How Tantivy computes the bound

The bound is available before scoring a document because the writer records its pieces. Tantivy stores term frequencies in postings and encodes field lengths as field norms. For a postings block, the writer also records a fieldnorm ID and an encoded term frequency in the skip metadata.

[What’s inside a segment?](segments.md) covers the segment layout, and [Ingestion in search engines](ingestion.md) covers when the segment is written and published.

At query time, Tantivy applies the query’s BM25 weight to those values to bound the term’s contribution for that block. It adds the relevant term bounds, and each term has its own postings list and block boundaries. [Postings skip source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/postings/skip.rs)

`TopDocs` keeps the best hits in each segment. Once it has k hits, the lowest score in that set gives the cutoff. Tantivy checks that a hit is live before letting it raise the cutoff. Within a segment, equal scores favor the lower document ID. The block-max union visits candidates in document ID order, so a later hit that ties the cutoff cannot displace the hit already collected. [Score collector source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/collector/sort_key/sort_by_score.rs)

The union path needs every scorer to be a term scorer that reads frequencies, under the combiner that adds term scores. An intersection of term scorers qualifies whatever the combiner, because an intersection always adds its term scores. A range clause or a constant-score filter returns a different scorer kind, so such a query falls back to the generic visitor. [Boolean weight source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/query/boolean_query/boolean_weight.rs)

## What Spock collects

Spock’s search endpoint asks Tantivy for `Count` and `TopDocs` together. Tantivy visits every matching document to collect both. The benchmark’s `--no-count` path requests only `TopDocs`, so an eligible term query can skip scoring with block-max WAND. Spock’s constant-score attribute filters can take the query off that specialized path.
