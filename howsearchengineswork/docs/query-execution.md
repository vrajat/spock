# Query Execution

Search the [three-document collection](index.md) for `iceberg OR storage` and ask for two results. All three documents match. The engine returns A and B, and never reads the text of C.

It can do that because each stage passes on something smaller than the documents: terms, then document IDs, then scores.

## Follow the query

A and C are in segment 1, and B is in segment 2.

1. **[Analyze and build the query](analyze-query.md).** Turn the text into two terms, `body:iceberg` and `body:storage`, joined by OR.
2. **Find matches.** Look up both terms in each segment and take the union of their postings. Skip any document that has been [deleted](deletes.md).
3. **Score and collect.** Compute a [BM25 score](bm25.md) for each match, and keep the best two in each segment.
4. **Merge.** Combine the lists from the segments and keep the best two overall.
5. **Fetch.** Read the stored text of those two documents.

| Stage | Segment 1 | Segment 2 |
| --- | --- | --- |
| Postings for `iceberg` | A | B |
| Postings for `storage` | A, C | B |
| Matches | A, C | B |
| Best two in the segment | A 0.759, C 0.134 | B 0.677 |
| Best two overall | A 0.759 | B 0.677 |
| Text fetched | A | B |

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/query-execution.png">
    <img src="assets/query-execution.gif" width="720" height="352" alt="Spock analyzes iceberg OR storage for the body field. Tantivy reads postings, matches A and C in segment 1 and B in segment 2, and collects the highest-scoring references by segment and local document ID. A at 0.759 and B at 0.677 are the global top two. Spock fetches their stored source documents.">
  </picture>
  <figcaption><strong>Figure 1.</strong> C leaves the search when the segment results are merged, before any text is read.</figcaption>
</figure>

Segment 1 has to report C. It cannot know that segment 2 holds something better. With ten segments and `k = 2`, the merge step sees up to twenty candidates and the fetch still reads two.

## Add a filter

Add `lang = 'en'` and suppose A and B have that value while C has no language set. C still contains `storage`, but it no longer matches. The filter is another list of documents to intersect with, so it takes effect in step 2.

A filter decides who is eligible and adds nothing to the score. A and B keep 0.759 and 0.677.

## Where the time goes

| Change | Stage that does more work |
| --- | --- |
| A common term, such as `storage` | Matching and scoring, because the postings list is longer |
| A larger `k` | Collecting and fetching |
| More segments | Lookups, which repeat in each segment |
| Larger documents | Fetching |

Scoring is often the part worth avoiding. A common term can match millions of documents when only ten are wanted. [How search engines skip scoring](pruning.md) shows how the engine returns the same top ten without scoring all of them.

## In Spock

Tantivy does steps 2 to 4 across the open segments. Spock then uses the segment and local ID of each winner to fetch its `_source`, the original JSON. On object storage a query takes three rounds of requests: dictionary blocks, then postings, then stored documents. Scoring and merging run on bytes already fetched. Reading text only for the winners keeps the last round small. [Spock's search path](https://spock.vrajat.com/how-it-works/reads/#reader-rounds)
