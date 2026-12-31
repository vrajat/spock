# How search engines skip scoring

A search for `iceberg OR storage` wants the best two documents. It already has two, and the second scores 1.2. If no document in the next stretch of postings can score more than 0.9, none of them can change the result. They match the query, and the engine can still skip scoring them.

This works because [BM25](bm25.md) limits how much one term can add. The engine needs two numbers: the score to beat, and an upper bound on what comes next.

## The score to beat rises

The collector keeps the best `k` hits so far. The lowest of them is the cutoff. Every better hit replaces the lowest one and raises the cutoff, so the search skips more as it goes on. Asking for more results has the opposite effect. The hundredth-best score is lower than the second-best, so fewer documents can be ruled out.

## WAND picks the next document worth scoring

WAND stands for Weak AND. It uses one bound per term, the most that term can add to any document. Here the bound is 0.8 for `iceberg` and 0.6 for `storage`. The best hit so far scores 1.35 and the second scores 1.2, so the cutoff is 1.2. [WAND paper](https://research.google/pubs/efficient-query-evaluation-using-a-two-level-retrieval-process/)

1. **Line up the cursors.** `iceberg` is at document 2 and `storage` is at document 5. The lists are sorted, so no document before 5 contains `storage`.
2. **Add bounds until they pass the cutoff.** For documents before 5, the most possible is 0.8. At document 5 both terms can contribute, for a total of 1.4. Document 5 is the **pivot**.
3. **Move to the pivot.** The `iceberg` cursor jumps from 2 to 5. Document 2 is skipped without a score.
4. **Score the pivot.** Document 5 scores 1.3 and replaces the second hit. The cutoff is now 1.3.

<figure>
  <img src="assets/wand-trace.png" width="720" height="814" alt="Three panels show WAND at cutoff 1.2, with columns aligned by document ID. Panel one: two sorted postings lists, iceberg with documents 2, 5, and 9 and storage with documents 5 and 11. The iceberg cursor sits at document 2 with bound 0.8 and the storage cursor at document 5 with bound 0.6; before document 5 only iceberg can match, and 0.8 is below the cutoff. Panel two: the cumulative bound 0.8 plus 0.6 equals 1.4 reaches the cutoff, so document 5 is the pivot; the iceberg iterator seeks from 2 to 5, and document 2 is crossed out as skipped without scoring. Panel three: both cursors sit at document 5, filled solid black as scored; document 5 scores 1.3, replaces the second hit, and the cutoff rises to 1.3. A note adds that block-max WAND checks the bounds of the postings blocks covering the pivot and, below the cutoff, skips past a block boundary.">
  <figcaption><strong>Figure 1.</strong> Document 2 contains <code>iceberg</code>, but 0.8 cannot beat 1.2, so WAND goes straight to document 5. Scores are illustrative.</figcaption>
</figure>

With a cutoff of 0.7, `iceberg` alone could have been enough. Document 2 would have been the pivot, and the engine would have scored it.

## Block-max WAND uses tighter bounds

One bound for a whole list is loose. If a single short document gives `iceberg` its 0.8, every other document is treated as if it might score that much too.

Postings are stored in blocks, and block-max WAND keeps a bound for each one. After it finds a pivot, it adds the bounds of the blocks that cover it. Suppose the two blocks around document 5 can contribute at most 0.5 and 0.4. The total is 0.9, so the engine skips document 5 and moves past the end of a block. [Block-max WAND paper](https://research.engineering.nyu.edu/~suel/papers/bmw.pdf)

Ding and Suel measured the difference on GOV2, a web collection, with an index in memory. For OR queries with several terms returning the top ten, the mean time fell from 77.6 ms with WAND to 27.9 ms with block-max WAND. [Table 1](https://research.engineering.nyu.edu/~suel/papers/bmw.pdf#page=7)

## Where the bounds come from

The bounds have to be ready before the search. When Tantivy writes a postings block, it also records the term frequency and field length of the entry that scores highest under the segment's own average length. At query time it puts those two values into the BM25 formula with the collection's current statistics, so new documents do not force old blocks to be rewritten. [Tantivy skip data source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/postings/skip.rs)

That bound is close but not strict. If the collection's average length is far from the segment's, another entry in the block could score slightly higher than the recorded one.

Apart from that approximation, skipping leaves the results as they were. Two details in the collector help. A deleted document never raises the cutoff. And when a later document ties the cutoff, the earlier one keeps its place, so a block whose bound only equals the cutoff can be skipped too. [Tantivy score collector source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/collector/sort_key/sort_by_score.rs)

## When the engine has to visit every match

| The search asks for | Can it skip? |
| --- | --- |
| Top `k` by BM25 for one or more terms | Yes |
| Top `k` and an exact count of matches | Not when Tantivy collects both in one pass, as Spock does. It visits every match. |
| Results sorted by date | No. A bound on the score says nothing about the date. |
| Terms combined with a range or constant-score filter | Not in Tantivy's fast path, which expects every clause to be a scored term. [Boolean weight source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/query/boolean_query/boolean_weight.rs) |

The second row is easy to miss. A results page that says "2,431,870 matches" can make the engine visit every one of them, even though it shows ten.

Spock's search endpoint returns an exact total, so it takes that path today. Its benchmark has a `--no-count` option that asks only for the top hits and lets Tantivy skip blocks. If you need speed on common terms more than an exact count, that is the setting to compare.
