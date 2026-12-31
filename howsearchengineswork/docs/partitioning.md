# Partitioning a search index

Search systems narrow a request at different points in the read path. This chapter compares shard routing, split metadata, stream indexes, and term dictionaries.

## How OpenSearch, Quickwit, and Loki narrow a query

Search the `checkout` logs for `timeout` on December 20.

**OpenSearch.** If the writer uses the service name as the routing value, OpenSearch hashes that value to choose a shard. Supply the same routing value at search time and OpenSearch sends the request only to the shards for that value. Each selected shard still runs the date filter and text query. [OpenSearch shard routing](https://docs.opensearch.org/latest/search-plugins/searching-data/search-shard-routing/)

<figure>
  <img src="assets/partitioning-opensearch.png" width="720" height="308" alt="A box labeled routing value: checkout at left points through a small hash box to the middle of three stacked shard boxes on the right. The middle shard is solid black, titled selected shard, with a check mark and the label full query runs. The two outer shards have dashed outlines and crosses, each labeled no request, with no arrows reaching them.">
  <figcaption><strong>Figure 1.</strong> OpenSearch consults the routing value and hashes it to one selected shard, avoiding requests to the other shards.</figcaption>
</figure>

**Quickwit.** The searcher checks the time bounds in split metadata before opening a split. If `service` is configured as a tag and the split has tag metadata, it can rule out splits without `checkout` too. When most splits contain every service, the tag eliminates few splits. Partitioning at ingestion by service makes the tag useful by keeping services in separate splits. [Quickwit querying](https://quickwit.io/docs/main-branch/overview/concepts/querying)

Iceberg reads file bounds from a manifest. Quickwit reads split metadata from its metastore. [Iceberg scan planning](https://iceberg.apache.org/spec/#scan-planning)

<figure>
  <img src="assets/partitioning-quickwit.png" width="720" height="352" alt="A split metadata panel at top lists split A: Dec 19 00:00 to 23:59, split B: Dec 20 00:00 to 23:59, and tags: service. Below, split A is lightly dotted with a cross and the label outside Dec 20, while split B is solid black with a check mark and labeled open + read. An arrow runs from the metadata panel only to split B. A note says the searcher reads the metadata before a split opens.">
  <figcaption><strong>Figure 2.</strong> Quickwit consults split metadata before opening a split, avoiding reads of splits whose time range cannot match the query.</figcaption>
</figure>

**Loki.** The selector `{service="checkout"}` finds streams in the label index. [Loki labels](https://grafana.com/docs/loki/latest/get-started/labels/) The time window limits which chunks Loki reads from those streams. Then `|= "timeout"` searches the candidate log lines for a literal substring. Loki indexes the labels on the stream. The word in the line is checked when the chunk is read. [Loki log queries](https://grafana.com/docs/loki/latest/query/log_queries/)

With Bloom acceleration enabled, Loki can also skip chunks that lack a requested structured-metadata value. [Loki query acceleration](https://grafana.com/docs/loki/latest/query/query_acceleration/)

<figure>
  <img src="assets/partitioning-loki.png" width="720" height="352" alt="A Loki's index panel at left, outside the chunk area, contains one mapping: service=checkout → stream. An arrow points to a separate stream chunks area enclosing three stacked chunk boxes. The top and bottom chunks are solid black with check marks and labeled in window: read; the bottom chunk also carries the line filter |= &quot;timeout&quot;. The middle chunk is lightly dotted with a cross and labeled outside the window.">
  <figcaption><strong>Figure 3.</strong> Loki consults its label index outside the chunk area to find the checkout stream, avoiding reads of chunks outside the time window.</figcaption>
</figure>

## Tantivy checks the term dictionary inside a segment

For a required term such as `timeout`, Tantivy’s `TermWeight` looks up the analyzed term in the field’s dictionary. If the term is absent, it returns an `EmptyScorer` for the segment without reading postings for that term. If the term is present, the dictionary entry points to postings that identify the matching documents. The query can find them without scanning stored log lines. [Tantivy term query source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/query/term_query/term_weight.rs)

A date filter uses a different structure. When the date is stored as a fast field, Tantivy checks the column’s minimum and maximum inside the open segment. A disjoint range saves the date-column scan. [Metadata for large search indexes](metadata.md)

The analogy is the read boundary: an opened Parquet file can use its internal page index to skip pages, while Tantivy uses an exact term lookup to avoid a postings read. [Parquet page index](https://parquet.apache.org/docs/file-format/pageindex/)

<figure>
  <img src="assets/partitioning-tantivy.png" width="720" height="308" alt="An opened segment container encloses a term dictionary box and a solid black postings box. From the left, an absent term arrow enters the dictionary and reaches a cross labeled no entry. A timeout arrow enters the dictionary and reaches a check mark labeled entry found, and an arrow continues from there to postings. A note says that with no entry for the absent term, no postings are read.">
  <figcaption><strong>Figure 4.</strong> Tantivy consults the term dictionary inside the opened segment, avoiding any postings read for an absent term.</figcaption>
</figure>

## Selecting shards by predicted relevance

On GOV2, Kulkarni and Callan ranked shards by how likely they were to contain relevant documents, and searched only the highest-ranked one.

| Shard searched | Collection covered | Mean precision at 10 |
| --- | --- | --- |
| Highest-ranked topical | 1.24% | 0.491 |
| Exhaustive, all shards | 100% | 0.530 |
| Highest-ranked random | 1.00% | 0.169 |

The paper reports the topical result as statistically indistinguishable from exhaustive search. These are average retrieval results. A predicted ranking can leave relevant documents out of an individual search. [Kulkarni and Callan, Table 3](https://www.cs.cmu.edu/~callan/Papers/sigir10-LSDSIR-akulkarni.pdf#page=4)

## How Spock opens its index

A Spock load writes a Tantivy segment. Iceberg manifests record which segment objects belong to the snapshot. When a reader opens or refreshes a snapshot, it reads those manifests and opens or reuses every live segment.

Spock has no configurable search partitioning. The batches determine which documents land together, and the reader does not use query predicates to narrow the manifest entries. The current schema has no date fast field.
