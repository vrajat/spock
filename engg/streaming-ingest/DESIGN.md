# Streaming ingest

A log writer can commit every few minutes, leaving many small segments across the hours or days retained by the index. Partitioning each segment by its event timestamp gives the reader a time range it can prune and gives the maintainer a boundary it can compact within.

[#78](https://git.alum.rkvv.in/RKVV/spock/issues/78) adds the optional streaming ingest path. Its [#79](https://git.alum.rkvv.in/RKVV/spock/issues/79) phase keeps `opendata-buffer` behind the `ingest` Cargo feature and pins `opendata-common` to `0.1.16` so it matches SlateDB 0.13; default and `server` builds do not include either crate. `src/ingest/` defines feature-independent `BufferedBatch { seq, payload }`, `BatchSource` (`next_batch`, `ack`) and `BatchSink` (`put`) traits. The adapter maps each `put` to one durably flushed buffer batch and resumes a source from the next sequence after the last committed batch, so a consumer's sequence maps directly to Spock's batch id. Opening a source fences any earlier consumer through `opendata-buffer`'s manifest epoch; `next_batch` and `ack` surface that as `Error::Fenced`, and the adapter flushes after an ack so fencing is detected rather than deferred. Buffer-side failures map to `Error::Buffer` or `Error::Invalid`, and no `opendata-buffer` type leaves the gated module. The focused in-memory test covers the two-batch roundtrip, resume, and fencing on read and ack.

[#82](https://git.alum.rkvv.in/RKVV/spock/issues/82) adds the reusable consumer loop in `src/writer/ingest.rs` (`IngestRunner`) above `Writer` and `BatchSource`, keeping `src/ingest/` below the writer layer. It reads `spock.last-batch-id` to resume (`None` starts at sequence 0, `Some(last)` resumes at sequence `last`, since batch id is `seq + 1`), commits each payload with `Writer::load_reader`, and acknowledges the sequence only after the commit succeeds. Because the resume point is derived from the index's last batch id, `spock ingest` must be the only writer advancing batch ids on that index; another writer advancing `spock.last-batch-id` makes a restarted ingestion skip buffered sequences. A fencing error from either read or ack propagates as `Error::Fenced`; idle polls wait `poll_interval`, and shutdown is taken between batches. `spock ingest` is gated on `ingest`, accepts a local buffer directory or an S3 bucket/region plus prefix/manifest, `--append-only`, `--heap-mib`, and `--poll-ms`, stops cleanly on Ctrl-C/SIGTERM, and closes the buffer source on exit. `BufferStore::S3` uses `opendata-common` 0.1.16's `AmazonS3Builder::from_env()` for endpoint and credentials: MinIO needs `AWS_ENDPOINT_URL` (or `AWS_ENDPOINT`), `AWS_ALLOW_HTTP=true`, and AWS credentials, while `SPOCK_S3_ENDPOINT` applies only to Spock's index store. `BufferStore::Local` wraps object_store's local filesystem with a per-open-instance conditional-put check for development and tests; S3 keeps native conditional updates. The single gated integration fixture covers commit-before-ack crash recovery, a concurrent log-policy merge rebasing through the root CAS, and fencing propagation.

[Parent issue #48](https://git.alum.rkvv.in/RKVV/spock/issues/48) defines the scope and acceptance criteria. The earlier tiered-merge investigation is preserved at `tiered-merge-design@8615bc7`.

## Timestamp partitioning

[#68](https://git.alum.rkvv.in/RKVV/spock/issues/68) adds an immutable Iceberg hour or day transform over the configured timestamp field. The timestamp contract accepts optional epoch milliseconds. A missing timestamp belongs to the null partition. Existing index creation defaults to an unpartitioned table.

One batch can contain documents from several partitions. The writer builds a segment for each represented partition and publishes all of them in one snapshot. If an upsert moves a document to a new partition, the replacement segment uses the new partition and the position delete uses the old segment's partition. The focused integration cases inspect the manifests and reopen the snapshot through the reader.

The initial partitioned writer shipped before [#70](https://git.alum.rkvv.in/RKVV/spock/issues/70) added partition-aware compaction. [#69](https://git.alum.rkvv.in/RKVV/spock/issues/69) adds bounds and pruning, [#71](https://git.alum.rkvv.in/RKVV/spock/issues/71) adds append-only writes, and [#72](https://git.alum.rkvv.in/RKVV/spock/issues/72) verifies expiry and garbage collection across those paths.

## Timestamp pruning

[#69](https://git.alum.rkvv.in/RKVV/spock/issues/69) uses the Iceberg timestamp column to plan a cold DSL query. An hour or day can contain several segments. Their inclusive minimum and maximum timestamps let Iceberg skip a segment within the requested partition if none of its documents can match. The planner retains files whose bounds are unknown. The reader uses the selected paths with Spock's manifest entries to preserve suffix offsets and native deletes, and applies the original query inside each selected segment.

The cold reader entry point and CLI enable pruning for a single timestamp sort with a bounded timestamp range under mandatory clauses. Requests with a secondary `_doc` sort use the full snapshot to preserve the original document ordinals. A segment can contribute to global BM25 even when every document in it falls outside the time window, so scored searches still use the full snapshot. Existing reader views and the server retain their eager lifecycle. The [approved scope](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1380) leaves stats-preserving scored pruning for separate work.

## Per-partition compaction

[#70](https://git.alum.rkvv.in/RKVV/spock/issues/70) makes the default merge on a partitioned table choose one partition and one eligible logarithmic level. Eight small hourly segments can be candidates while a larger segment in the same partition and a small segment from another hour stay live. Iceberg's data and delete counts provide `max_doc` and the live-doc estimate used for level selection. The maintainer opens only the selected segments and caps a policy batch at `MERGE_FANIN`.

The default on unpartitioned tables retains full compaction. The CLI can select log policy explicitly or force compaction within a partition. Each policy call publishes one Replace snapshot, retains the selected partition value and spec, and recomputes timestamp bounds from the resulting live docs. A concurrent append can rebase that Replace onto a newer head. A change to a selected segment's deletes triggers a fresh pick.

## Append-only writes

[#71](https://git.alum.rkvv.in/RKVV/spock/issues/71) adds `spock load --append-only` for immutable streams. A repeated ID inside one batch keeps its last upsert. Across batches the caller supplies unique IDs, since the writer skips existing segment lookups. A delete operation or empty append-only batch fails validation before the writer uploads anything.

The writer still groups documents by timestamp partition and checks batch IDs and the root compare-and-swap. If a concurrent append wins the first commit attempt, a newer batch can rebase and retry with its already-uploaded segments. It publishes an Iceberg Append without adding position deletes.

## Expiry and garbage collection

[#72](https://git.alum.rkvv.in/RKVV/spock/issues/72) verifies the partitioned lifecycle. After a hot partition compacts, a retained pre-merge snapshot can still reference the original segments and native delete Puffin. Expiry removes those files only after the last snapshot referencing them expires. GC walks retained manifests and applies the grace period to unreachable objects. Partition metadata affects merge selection and query pruning, while the reachability check follows file paths from retained snapshots.

The lifecycle fixture keeps a cold segment and an unrelated append across Replace, expires the retired files in two steps, collects a deliberately aged orphan, and queries the hot timestamp window with the cold Puffin temporarily unavailable.
