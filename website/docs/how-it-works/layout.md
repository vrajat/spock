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
        <uuid>.dv.puffin             deletion vectors of one commit
```

Table properties are `spock.format=1`, `spock.analyzer=default-v1` and `spock.last-batch-id`. A reader refuses a format it does not know.

## Segment files

I use a Puffin file because an Iceberg data file must be one object in an Iceberg file format, and Puffin is the only one that holds arbitrary blobs with a range-readable footer.

```mermaid
flowchart LR
    subgraph seg["*.seg.puffin"]
        direction LR
        f1["Tantivy files:<br/>.term .idx .pos<br/>.store .fast .fieldnorm"] --> m["segment meta"] --> h["hotcache"] --> ft["Puffin footer"]
    end
```

- Segment meta: enough to write Tantivy's `meta.json` in memory.
- Hotcache: every byte range that opening the segment reads, plus the term-dictionary index of each field and all fieldnorms. One suffix GET of the file's tail gets the footer, the meta and the hotcache, so opening a segment costs one request.
- Documents are in Tantivy's doc store (`_source`). There is no Parquet.

## Deletion vectors

- An upsert or delete of an existing id marks the old document deleted in its segment. The marker is a position in an Iceberg v3 deletion vector, and the position is the Tantivy doc id.
- Each touched segment has one DV blob per snapshot. A new DV is the union with the old one, which is removed in the same snapshot.
- At query time the reader builds Tantivy's `.del` file from the DV in memory, so deleted documents never appear.
