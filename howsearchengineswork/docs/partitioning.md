# Partitioning a search index

An online store runs many services, and each one writes logs. Customers report that payments failed on December 20, so an engineer wants the log lines from the `checkout` service on that day that contain `timeout`. Here are five lines from the store's logs.

| Line | Time | Service | Message |
| --- | --- | --- | --- |
| 1 | Dec 19 23:50 | checkout | payment timeout after 30s |
| 2 | Dec 20 09:14 | checkout | order placed |
| 3 | Dec 20 09:15 | checkout | payment timeout after 30s |
| 4 | Dec 20 09:15 | catalog | image fetch timeout |
| 5 | Dec 20 09:16 | catalog | product updated |

Only line 3 matches. Line 1 is from the wrong day, lines 4 and 5 are from the wrong service, and line 2 has no `timeout`. With five lines, the engine can check them all. A real store may write billions, so it helps to rule out most of them without reading them.

**Partitioning** groups documents so that whole groups can be ruled out together. Systems group by different things and check at different points, so each one narrows the five lines differently.

| System | Checks | Lines left |
| --- | --- | --- |
| OpenSearch, routed by service | A hash of the service name | 1, 2, 3 |
| Quickwit, split by time | The time range of each file | 2, 3, 4, 5 |
| Loki | The service label, then the time range of each chunk | 2, 3 |
| Tantivy, inside one segment | The term dictionary | 1, 3, 4 |

The rest of the query then runs on the lines that are left.

## Send the request to fewer shards

OpenSearch divides an index into **shards**, each a separate index that can live on its own machine. It can place documents by a routing value. If the writer uses the service name, every `checkout` line goes to the shard its hash selects. A search that supplies the same value goes only to that shard. Lines 1, 2, and 3 are there. If `catalog` hashes to a different shard, lines 4 and 5 are never considered. [OpenSearch shard routing](https://docs.opensearch.org/latest/search-plugins/searching-data/search-shard-routing/)

<figure>
  <img src="assets/partitioning-opensearch.png" width="720" height="308" alt="A box labeled routing value: checkout at left points through a small hash box to the middle of three stacked shard boxes on the right. The middle shard is solid black, titled selected shard, with a check mark and the label full query runs. The two outer shards have dashed outlines and crosses, each labeled no request, with no arrows reaching them.">
  <figcaption><strong>Figure 1.</strong> The hash selects one shard, and the other shards get no request.</figcaption>
</figure>

The selected shard still runs the whole query, including the date filter that removes line 1. Routing also ties shard size to the data: if `checkout` writes half the logs, its shard holds at least half the documents.

## Skip a file by its metadata

Quickwit stores documents in index files called **splits** and records the time range of each one in a metastore. The searcher compares December 20 with those ranges and opens only the splits that overlap. Suppose split A holds line 1 and split B holds the other four. The searcher opens only split B. [Quickwit querying](https://quickwit.io/docs/main-branch/overview/concepts/querying)

<figure>
  <img src="assets/partitioning-quickwit.png" width="720" height="352" alt="A split metadata panel at top lists split A: Dec 19 00:00 to 23:59, split B: Dec 20 00:00 to 23:59, and tags: service. Below, split A is lightly dotted with a cross and the label outside Dec 20, while split B is solid black with a check mark and labeled open + read. An arrow runs from the metadata panel only to split B. A note says the searcher reads the metadata before a split opens.">
  <figcaption><strong>Figure 2.</strong> Split A covers December 19, so the searcher rules it out from the metadata alone.</figcaption>
</figure>

Split B still contains the `catalog` lines, because time says nothing about the service. Time bounds work well for logs because documents arrive roughly in time order, so each split covers a short period. A split can also carry **tags**, the values of a field that occur in it. If `service` is a tag, a split without `checkout` can be skipped. But when every split contains every service the tag rules out nothing. Partitioning by service at ingestion puts services in separate splits, which makes the tag useful and also produces more, smaller splits.

This is the check that [Iceberg manifests](metadata.md) make possible for table files, with the bounds kept in a metastore instead.

## Index the labels and scan the text

Loki indexes labels instead of words. Log lines that share one set of labels form a **stream**, and each stream is stored in **chunks** that cover a period of time. The query `{service="checkout"} |= "timeout"` runs in three steps.

1. **Find the streams.** The label index maps `service="checkout"` to its streams, which hold lines 1, 2, and 3. [Loki labels](https://grafana.com/docs/loki/latest/get-started/labels/)
2. **Pick the chunks.** The time window rules out chunks from other days. If line 1 is in the December 19 chunk, that chunk is skipped.
3. **Read and filter.** Loki reads the remaining chunks and checks each line for the text `timeout`. It reads lines 2 and 3, and keeps line 3. [Loki log queries](https://grafana.com/docs/loki/latest/query/log_queries/)

<figure>
  <img src="assets/partitioning-loki.png" width="720" height="352" alt="A Loki's index panel at left, outside the chunk area, contains one mapping: service=checkout → stream. An arrow points to a separate stream chunks area enclosing three stacked chunk boxes. The top and bottom chunks are solid black with check marks and labeled in window: read; the bottom chunk also carries the line filter |= &quot;timeout&quot;. The middle chunk is lightly dotted with a cross and labeled outside the window.">
  <figcaption><strong>Figure 3.</strong> The label index and the time window pick the chunks. The word is checked only when a chunk is read.</figcaption>
</figure>

The index stays small because no word goes into it. The cost moves to the third step, which depends on how much `checkout` logged that day and not on how often `timeout` appears. Loki can also use Bloom filters to skip chunks that lack a value in structured metadata. [Loki query acceleration](https://grafana.com/docs/loki/latest/query/query_acceleration/)

## Look up the term inside a segment

A full-text index can make one more check. Once a Tantivy segment is open, a term query looks up `timeout` in the [term dictionary](inverted-indexes.md). If the term is absent, no document in the segment contains it, and Tantivy reads no postings. If it is present, the entry points to the matching documents, so there is no text to scan. If one segment held all five lines, the entry for `timeout` would point to lines 1, 3, and 4. The service and date filters then leave line 3. [Tantivy term query source](https://github.com/quickwit-oss/tantivy/blob/0.27.0/src/query/term_query/term_weight.rs)

<figure>
  <img src="assets/partitioning-tantivy.png" width="720" height="308" alt="An opened segment container encloses a term dictionary box and a solid black postings box. From the left, an absent term arrow enters the dictionary and reaches a cross labeled no entry. A timeout arrow enters the dictionary and reaches a check mark labeled entry found, and an arrow continues from there to postings. A note says that with no entry for the absent term, no postings are read.">
  <figcaption><strong>Figure 4.</strong> An absent term stops at the dictionary. A term that is present leads to its postings.</figcaption>
</figure>

The dictionary lookup is exact, but the reader must open the segment first. The earlier checks are coarser, but each file they rule out is never opened. A system can use both: skip files by date, then look up the term in the rest.

## Pick shards by predicted relevance

Every check so far is safe, because it skips only documents that cannot match. A system can also skip documents that probably do not matter. Kulkarni and Callan grouped the GOV2 web collection into shards by topic, ranked the shards for each query, and searched only the first.

| Shards searched | Share of collection | Mean precision at 10 |
| --- | ---: | ---: |
| Best topical shard | 1.24% | 0.491 |
| All shards | 100% | 0.530 |
| Best random shard | 1.00% | 0.169 |

Searching about 1% of the collection gave results that the paper could not distinguish statistically from searching all of it. The random shards show that the grouping did the work. These are averages, and a single query can still miss relevant documents, so this suits web search better than a log search that has to find every `timeout`. [Kulkarni and Callan, Table 3](https://www.cs.cmu.edu/~callan/Papers/sigir10-LSDSIR-akulkarni.pdf#page=4)

## What Spock can skip

Spock has no partitioning yet. Documents that arrive in one load share a segment, and a reader opens every segment in the snapshot whatever the query asks for.

Inside an open segment it gets Tantivy's checks. An absent term reads no postings. An index created with a timestamp field stores it as a fast column, so a range filter can skip the scan of a segment whose dates do not overlap. For the December 20 search, that saves the scans, though the reader still opens every segment. [Spock's timestamp field](https://spock.vrajat.com/opensearch/#timestamps-and-grafana-queries)
