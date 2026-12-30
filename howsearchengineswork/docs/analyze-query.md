# Analyze and build the query

A search for `"running shoes"` matches the catalog description `Red Running-shoes`. Tantivy's English analyzer produces `run` and `shoe` from both texts. The quotes tell the query builder to require those terms next to each other in that order.

The analyzer decides which terms the engine can look up. The query builder decides how those terms must match. The two steps meet at the index, where postings record which documents contain each term and can also record where it occurs.

<figure>
  <img src="assets/query-workflow.png" width="520" height="492" alt="Indexing sends Red Running-shoes through the body analyzer and writes postings for red at position 0, run at 1, and shoe at 2. Searching parses a phrase on body, runs its words through the same analyzer, and builds a phrase query with run at relative position 0 and shoe at 1. The document matches because its run and shoe positions differ by one.">
  <figcaption><strong>Figure 1.</strong> With positions indexed, Tantivy checks whether the document's term positions line up with the phrase.</figcaption>
</figure>

## Follow a catalog search

| Document | Indexed body text |
| --- | --- |
| D1 | `Red Running-shoes` |
| D2 | `Red trail running shoes` |
| D3 | `Red sneakers` |

1. **[Analyze text](analyze-text.md).** Pick a tokenizer and filters. Inspect the terms, byte offsets, and positions that come out.
2. **[Build a query](build-query.md).** Turn syntax or structured JSON into fielded terms, Boolean clauses, and phrases. Work out which postings and positions the searcher needs.
3. **[Expand synonyms](query-synonyms.md).** Add an alternative path for `sneakers` and see how a phrase treats the extra word in D2.

The examples use Tantivy to analyze text and build queries. The synonym lesson shows how Spock combines Tantivy query objects to add alternative matches.

The [Query Execution chapter](query-execution.md) follows the built query through matching, scoring, and fetching.
