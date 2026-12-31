# How it works

An index is an Iceberg v3 table whose data files are Tantivy segments. A batch is published by one conditional write of a small pointer file, `root.json`. Java Iceberg's file-based (Hadoop) tables cannot read this layout, and other engines cannot read the documents, because segments are Puffin files and not Parquet. I accepted that for the proof of concept.

<figure>
  <img src="../assets/diagrams/table-files.png" width="720" height="528" alt="root.json names the current table metadata, and winning its swap is the commit. There is one table metadata file per commit attempt. It leads to a snapshot, which is one batch, merge, or expire, and which readers pin. The snapshot leads to segment files, each one Tantivy segment stored as one Iceberg data file, and delete files, each a complete native .del payload per touched segment.">
</figure>

The highlights:

- A segment is one Puffin file. One suffix GET of its tail gets everything needed to open it. [Storage layout](layout.md)
- Updates and deletes write native Tantivy `.del` files, so a segment is never rewritten until a merge. [Storage layout](layout.md#native-tantivy-delete-files)
- A batch becomes one segment and one snapshot. Nothing is visible until the swap of `root.json` wins, and a writer that loses the swap retries. [Writes and commits](writes.md)
- A fresh reader opens a snapshot in 5 rounds of parallel range GETs and answers a query in 3 more. [Reads](reads.md)
- Readers cache blocks in two Foyer caches, one for segments and one for Iceberg metadata. A new snapshot evicts nothing, because every cached file is immutable. [Cache](cache.md)
- `merge`, `expire` and `gc` keep the segment count and the stored bytes down. [Maintenance](maintenance.md)
