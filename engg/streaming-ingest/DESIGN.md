# Streaming ingest

A log writer can commit every few minutes, leaving many small segments across the hours or days retained by the index. Partitioning each segment by its event timestamp gives the reader a time range it can prune and gives the maintainer a boundary it can compact within.

[Parent issue #48](https://git.alum.rkvv.in/RKVV/spock/issues/48) defines the scope and acceptance criteria. The earlier tiered-merge investigation is preserved at `tiered-merge-design@8615bc7`.

## Timestamp partitioning

[#68](https://git.alum.rkvv.in/RKVV/spock/issues/68) adds an immutable Iceberg hour or day transform over the configured timestamp field. The timestamp contract accepts optional epoch milliseconds. A missing timestamp belongs to the null partition. Existing index creation defaults to an unpartitioned table.

One batch can contain documents from several partitions. The writer builds a segment for each represented partition and publishes all of them in one snapshot. If an upsert moves a document to a new partition, the replacement segment uses the new partition and the position delete uses the old segment's partition. The focused integration cases inspect the manifests and reopen the snapshot through the reader.

The existing merge command rejects partitioned indexes until [#70](https://git.alum.rkvv.in/RKVV/spock/issues/70) can pick and rewrite one partition at a time. [#69](https://git.alum.rkvv.in/RKVV/spock/issues/69) adds bounds and pruning, [#71](https://git.alum.rkvv.in/RKVV/spock/issues/71) adds append-only writes, and [#72](https://git.alum.rkvv.in/RKVV/spock/issues/72) verifies expiry and garbage collection across those paths.

## Timestamp pruning

[#69](https://git.alum.rkvv.in/RKVV/spock/issues/69) uses the Iceberg timestamp column to plan a cold DSL query. An hour or day can contain several segments. Their inclusive minimum and maximum timestamps let Iceberg skip a segment within the requested partition if none of its documents can match. The planner retains files whose bounds are unknown. The reader uses the selected paths with Spock's manifest entries to preserve suffix offsets and native deletes, and applies the original query inside each selected segment.

The cold reader entry point and CLI enable pruning for a single timestamp sort with a bounded timestamp range under mandatory clauses. Requests with a secondary `_doc` sort use the full snapshot to preserve the original document ordinals. A segment can contribute to global BM25 even when every document in it falls outside the time window, so scored searches still use the full snapshot. Existing reader views and the server retain their eager lifecycle. The [approved scope](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1380) leaves stats-preserving scored pruning for separate work.
