# Storage layout

An index lives at `<root>/<namespace>/<index>/`. A namespace is only a prefix. It has no metadata of its own, but it gives per-tenant IAM policies, listing, cost reports and bulk delete.

```text
<root>/                              s3://bucket/prefix or file:///path
  <namespace>/
    <index>/
      metadata/
        root.json                    {version, metadata_location}; the CAS target
        root.json.lock               local disk only
        <uuid>.metadata.json         table metadata, one per commit attempt
        snap-<id>-<uuid>.avro        manifest lists
        <uuid>-m<n>.avro             data and delete manifests
      data/
        <uuid>.seg.puffin            one Tantivy segment
        <uuid>.del.puffin            native delete files of one Overwrite
```

Table properties are `spock.format=1`, `spock.analyzer=default-v1` and `spock.last-batch-id`. This POC uses the native delete representation without a migration or dual-format reader.

## Segment files

I use a Puffin file because an Iceberg data file must be one object in an Iceberg file format, and Puffin is the only one that holds arbitrary blobs with a range-readable footer.

<figure>
  <img src="../assets/diagrams/segment-file.png" width="720" height="264" alt="A segment Puffin file in byte order: the Tantivy files .term, .idx, .pos, .store, .fast, and .fieldnorm, then the segment meta, the hotcache, and the Puffin footer. One suffix GET at open reads the last three.">
</figure>

- Segment meta: enough to write Tantivy's `meta.json` in memory.
- Hotcache: every byte range that opening the segment reads, plus the term-dictionary index of each field and all fieldnorms. One suffix GET of the file's tail gets the footer, the meta and the hotcache, so opening a segment costs one request.
- Documents are in Tantivy's doc store (`_source`). There is no Parquet.

## Native Tantivy delete files

- An upsert or delete of an existing id clears the old document's bit in its segment's Tantivy alive bitset; the bit position is the Tantivy doc id.
- Each `spock-tantivy-delete-v1` blob contains the complete bytes of one native `.del` file, including Tantivy's footer. A `PositionDeletes` manifest entry retains the referenced data file, blob range and deleted-document cardinality for Spock planning, but the payload is not an Iceberg-standard `deletion-vector-v1`. External engines must not interpret it as one.
- Each touched segment has one current delete blob per snapshot. An Overwrite unions new deletes with the old alive set, writes a replacement `.del` file and removes the old entry in the same snapshot.
- At query time the reader serves the stored `.del` bytes directly, without building an alive bitset or converting another format, so deleted documents never appear.
