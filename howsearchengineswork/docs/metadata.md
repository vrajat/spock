# What a commit writes

A commit names the files that make up the current version of the index. In Iceberg, the writer puts the new data file in storage. The commit adds a manifest entry for it, writes a new manifest list and a new `metadata.json`, and swaps the catalog's pointer to that file. Nothing is overwritten. A reader that pinned v1 keeps reading the v1 files. [Iceberg snapshots](https://iceberg.apache.org/spec/#snapshots)

In Tantivy, the commit writes the new segment's component files and rewrites `meta.json`, the one file that lists the searchable segments. The previous `meta.json` is not archived. It is replaced. The old component files stay on disk, unreferenced, until garbage collection deletes them.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="assets/metadata-files.png">
  <img src="assets/metadata-files.gif" width="800" height="540" alt="Iceberg and Tantivy after one commit. Iceberg: the catalog points to metadata.json v2, which leads through a new manifest list and manifest to data file 2; the v1 chain, ending at data file 1, is retained and still readable until expire_snapshots removes it. Tantivy: the rewritten meta.json points at merged segment M only; the previous meta.json is gone; S1 and S2 sit unreferenced until garbage collection deletes them.">
</picture>

## Three levels in Iceberg, one file in Tantivy

Iceberg puts three metadata levels between a reader and the data. The table's `metadata.json` holds the schema, properties, the `snapshots` list and `current-snapshot-id`. Each snapshot points to a manifest list, and each manifest carries one entry per data file, with column statistics for planning. Tantivy collapses the three into one file: `meta.json` lists the segments directly, next to the schema and the last commit's opstamp, a counter that orders operations. A segment entry is three facts:

```text
{"segment_id": "<uuid>", "max_doc": 3,
 "deletes": {"num_deleted_docs": 1, "opstamp": 42}}
```

`deletes` is `null` when the segment has none. That entry is the whole per-file record. There are no column statistics, nothing like a manifest entry's value counts, null counts and lower and upper bounds, so Tantivy's metadata cannot prune a segment by the values inside it. `max_doc` and the delete count are all a reader gets. [Tantivy's IndexMeta source](https://docs.rs/tantivy/latest/src/tantivy/index/index_meta.rs.html)

The delete entry is also a filename: the `.del` companion is `<segment-id>.<opstamp>.del`. An entry references exactly one generation. A commit with new deletes starts from the segment's current alive bitset, applies the new operations, and writes the full result as a new `.del` under the new opstamp. The next `meta.json` names that generation; the old `.del` joins the unreferenced files. [Tantivy's advance_deletes](https://docs.rs/tantivy/latest/tantivy/indexer/fn.advance_deletes.html)

There is no snapshot chain. `meta.json` has no parent ids, no snapshot list, no timestamped log, nothing an earlier version could be rebuilt from. The atomic write that replaces it guarantees a reader sees the old file or the new one, never a half-written one. There is no history to roll back to.

## How each engine cleans up

Both engines leak files on purpose. A commit that stops referencing a file does not delete it, because a reader may still need the old version. The cleanup is where they diverge.

Iceberg deletes a data file only when no retained snapshot references it. `expire_snapshots` removes snapshots older than a timestamp from the metadata, which is what eventually makes those files deletable. [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/#expire-snapshots)

Tantivy's directory keeps `.managed.json`, a registry of files Tantivy has created and not deleted. Garbage collection lists the files of the segments the index still tracks, each segment's components plus exactly one `.del` at its current opstamp, and deletes every managed file outside that set. Superseded `.del` generations and replaced segments go here. It is `expire_snapshots` with no timestamps and no snapshot list, because the referenced set is exactly one version big. [Tantivy's ManagedDirectory](https://docs.rs/tantivy/latest/tantivy/directory/struct.ManagedDirectory.html)

## What plays the role of delete files

Iceberg hides rows with companion delete files applied at read time: positional deletes (data file path and row position) and equality deletes (column values, like `id = 5`). Tantivy hides documents with one alive bitset per segment, the `.del` file above, also applied at read time. The bitset leaves when a merge writes the live documents into a new segment. The mechanism is in [Deletes in immutable segments](deletes.md); the cleanup is in [Merging segments](merging.md).

## The two systems in one table

| | Iceberg | Tantivy |
| --- | --- | --- |
| Current version | A catalog pointer to the newest `metadata.json` | `meta.json` itself, atomically replaced |
| Version history | Snapshot list with parent ids; time travel | None: the replaced file is gone |
| Per-file statistics | Manifest entries: value counts, null counts, bounds | None: `max_doc` and delete counts |
| Delete companions | Positional and equality delete files, applied at read | Per-segment alive bitsets, applied at read, dropped by merges |
| Unreferenced files | `expire_snapshots`, then delete what no snapshot references | `.managed.json` GC deletes files outside the live set |

## Where Spock draws the boundary

Spock keeps Tantivy's segment format and Iceberg's metadata tree, and drops Tantivy's own metadata files. Every Puffin segment object is an Iceberg data file, so a snapshot's manifest entries are the segment list. The Iceberg snapshot does `meta.json`'s job. When a reader needs real `meta.json` bytes, Spock builds them from each segment's `spock-segment-meta-v1` blob and serves them from memory; a merge writes the same bytes into its working directory. No `meta.json` object exists in storage. Tantivy never offered a choice of version; in Spock, the version is the snapshot a reader pins. [Snapshots](segments.md#snapshots)
