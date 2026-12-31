# Expand synonyms

A shopper searches for `sneakers`, but the catalog also has products described as `running shoes`. English stemming gives us `sneaker` and `run shoe`. A synonym rule connects those terms so a single search can find both kinds of descriptions.

A directional rule from `sneakers` to `running shoes` expands a search for `sneakers`. The reverse search keeps its original terms. A symmetric rule expands both ways.

## From one phrase to two paths

For the exact phrase `body:"red sneakers"`, the query builder must carry `red` into both alternatives and preserve the phrase constraint on each.

1. **Analyze the query and the rule.** Use the field analyzer to turn `red sneakers` into `red sneaker` and `running shoes` into `run shoe`.
2. **Keep the original and add the alternative.** Substituting `run shoe` for `sneaker` yields a second path, `red run shoe`.
3. **Match each path as a phrase.** A document qualifies when either sequence matches at the required positions.

<figure>
  <img src="assets/query-analysis.png" width="720" height="396" alt="The phrase red sneakers expands into two paths. One requires red at relative position 0 and sneaker at 1. The other requires red at 0, run at 1, and shoe at 2. The document uses the score of its best matching path.">
  <figcaption><strong>Figure 1.</strong> The alternative adds a term and a position to the phrase. Both paths still require adjacent terms.</figcaption>
</figure>

Spock builds both paths as Tantivy `PhraseQuery` objects and combines them with a `DisjunctionMaxQuery` with a tie-breaker of zero. A document that matches both paths gets the higher of the two scores.

| Query on `body` | Catalog matches | What decides the match |
| --- | --- | --- |
| `body:sneakers` | D1, D2, D3 | The term `sneaker` or the phrase `run shoe` |
| `body:"red sneakers"` | D1, D3 | `red run shoe` matches D1 and `red sneaker` matches D3 |
| `body:"red sneakers"~1` | D1, D2, D3 | Slop also allows the gap left by `trail` in D2 |
| `body:"running shoes"` | D1, D2 | The rule expands only from `sneakers` |

## Where to apply the rule

| Approach | Where the extra terms go | What changes |
| --- | --- | --- |
| Rewrite the query | Spock builds additional term or phrase queries from a dictionary. | Rule changes can take effect without rewriting segments. More paths can mean more postings and positions to read. |
| Expand in the search analyzer | OpenSearch's `synonym_graph` filter emits a token graph that represents paths of different lengths. | The query builder can follow separate paths for `red sneaker` and `red run shoe`. [OpenSearch synonym graph filter](https://docs.opensearch.org/latest/analyzers/token-filters/synonym-graph/) |
| Expand during indexing | Write the alternatives into the index. | Searches can read the expanded terms directly. The extra postings take space, and changes to the indexed rules require reindexing. |

Query-time expansion can multiply the number of paths when several spans have alternatives. Spock limits both alternatives per span and total paths per phrase. It also avoids applying new rules to terms produced by a substitution.

The [Query Execution chapter](query-execution.md) follows the completed query through matching, scoring, and fetching.
