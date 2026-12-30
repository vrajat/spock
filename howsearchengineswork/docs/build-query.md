# Build a query

In the footwear catalog, `Red Running-shoes` and `Red trail running shoes` both contain the terms `red`, `run`, and `shoe` after English analysis. A search that requires all three terms can match both documents. The exact phrase `"red running shoes"` matches only the first because `trail` changes the distance between `red` and `run`.

The query builder turns that distinction into a tree the searcher can execute. The tree records which fields and terms to look up, how to combine matches, and which clauses affect the score.

## From input to a query tree

1. **Parse the input.** Recognize field names, quotes, operators, and grouping. A structured request can supply this structure directly.
2. **Resolve fields and analyze text.** Look up fields in the schema and apply each field's search analyzer to its text. A literal can produce one term, several terms, or no terms.
3. **Build the tree.** Turn the analyzed terms into term or phrase queries, then combine them with Boolean clauses. A phrase carries both the terms and their relative positions.

In Tantivy, `QueryParser` takes a text query through these steps. For example, it parses `body:red AND body:"running shoes"^2` as two required clauses, analyzes the literals on `body`, and builds the following tree. [Tantivy QueryParser](https://docs.rs/tantivy/latest/tantivy/query/struct.QueryParser.html)

```text
BooleanQuery
├─ Must: TermQuery(body, red)
└─ Must: BoostQuery(2)
         └─ PhraseQuery(body, run@0, shoe@1)
```

Both `Red Running-shoes` and `Red trail running shoes` match. The `red` clause can match anywhere in the field. Only the phrase clause needs adjacent positions, and `run` and `shoe` are adjacent in both documents. The boost changes how much the phrase contributes to the score.

## What each clause asks the index for

| Clause | Match rule | What the searcher reads |
| --- | --- | --- |
| Term | A field contains an indexed term | The term's postings list |
| Boolean AND or OR | AND requires every child clause. OR requires at least one. | Matches from the child clauses, combined by intersection or union |
| Phrase | Terms occur at the requested relative positions | Postings and term positions |
| Prefix | A term starts with the given text | Matching entries in the term dictionary and their postings |

For `body:"red running shoes"`, the phrase asks for `red@0`, `run@1`, and `shoe@2`. In the first document those positions line up. In the second, `run` and `shoe` sit at positions 2 and 3. In Tantivy, adding `~1` to this phrase allows the single gap introduced by `trail`, so the second document matches too.

A query builder can check requirements against the schema before searching. Tantivy's text parser, for example, reports an error for a multi-term phrase on a field indexed without positions. A prefix query has a different cost: the number of postings lists it reads depends on how many dictionary terms share that prefix.

## Other ways to build the same query

A structured API can say explicitly which operation to build. In OpenSearch, a `match_phrase` clause supplies the field and phrase text as JSON, and the engine analyzes that text before building the phrase query. Code using Tantivy directly can construct `TermQuery`, `PhraseQuery`, and `BooleanQuery` objects from terms it has already analyzed. [OpenSearch match phrase query](https://docs.opensearch.org/latest/query-dsl/full-text/match-phrase/) · [Tantivy query objects](https://docs.rs/tantivy/latest/tantivy/query/index.html)

The query tree gives the searcher a match rule for every clause. [Expand synonyms](query-synonyms.md) shows how adding alternative terms or phrases changes that tree.
