# How it works

An index is an Iceberg v3 table whose data files are Tantivy segments. A batch is published by one conditional write of a small pointer file, `root.json`. Java Iceberg's file-based (Hadoop) tables cannot read this layout, and other engines cannot read the documents, because segments are Puffin files and not Parquet. I accepted that for the proof of concept.

```mermaid
flowchart LR
    root["root.json<br/>names the current metadata.<br/>Winning its swap is the commit"] --> meta["table metadata<br/>one per commit attempt"]
    meta --> snap["Snapshot<br/>one batch, merge or expire.<br/>Readers pin one"]
    snap --> seg["Segment *.seg.puffin<br/>one Tantivy segment as one<br/>Iceberg data file"]
    snap --> del["Delete file *.del.puffin<br/>complete native Tantivy .del<br/>payload per touched segment"]
```

The highlights:

- A segment is one Puffin file. One suffix GET of its tail gets everything needed to open it. [Storage layout](layout.md)
- Updates and deletes write native Tantivy `.del` files, so a segment is never rewritten until a merge. [Storage layout](layout.md#native-tantivy-delete-files)
- A batch becomes one segment and one snapshot. Nothing is visible until the swap of `root.json` wins, and a writer that loses the swap retries. [Writes and commits](writes.md)
- A fresh reader opens a snapshot in 5 rounds of parallel range GETs and answers a query in 3 more. [Reads](reads.md)
- Readers cache blocks in two Foyer caches, one for segments and one for Iceberg metadata. A new snapshot evicts nothing, because every cached file is immutable. [Cache](cache.md)
- `merge`, `expire` and `gc` keep the segment count and the stored bytes down. [Maintenance](maintenance.md)
