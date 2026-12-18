# How it works

**An index is an Iceberg v3 table whose data files are Tantivy segments, published by one conditional write of a small pointer file.**

!!! warning "Proof of concept"
    Java Iceberg's file-based (Hadoop) tables cannot read this layout, and other engines cannot read the documents: segments are Puffin files, not Parquet. That is accepted.

## Layout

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

| Piece | What it is |
|---|---|
| `root.json` | The index's root: names the current metadata file. Winning the swap of this file is the commit |
| Segment (`*.seg.puffin`) | One Tantivy segment as one Iceberg data file, in the Puffin format |
| Deletion vector (`*.dv.puffin`) | Iceberg v3 deletion vectors: a bitmap of deleted rows per segment |
| Snapshot | One batch, one merge, or one expire. Readers pin a snapshot |

Table properties are `spock.format=1`, `spock.analyzer=default-v1` and `spock.last-batch-id`. A reader refuses a format it does not know.

### Segment files

A Puffin file is used because an Iceberg data file must be one object in an Iceberg file format, and Puffin is the only one that holds arbitrary blobs with a range-readable footer.

```mermaid
flowchart LR
    subgraph seg["*.seg.puffin"]
        direction LR
        f1["Tantivy files:<br/>.term .idx .pos<br/>.store .fast .fieldnorm"] --> m["segment meta"] --> h["hotcache"] --> ft["Puffin footer"]
    end
```

- **Segment meta:** enough to write Tantivy's `meta.json` in memory.
- **Hotcache:** every byte range that opening the segment reads, plus the term-dictionary index of each field and all fieldnorms. One suffix GET of the file's tail gets the footer, the meta and the hotcache, so opening a segment costs one request.
- **Documents** are in Tantivy's doc store (`_source`). There is no Parquet.

### Deletion vectors

- An upsert or delete of an existing id marks the old document deleted in its segment. The marker is a position in an Iceberg v3 deletion vector, and the position is the Tantivy doc id.
- Each touched segment has one DV blob per snapshot. A new DV is the union with the old one, which is removed in the same snapshot.
- At query time the reader builds Tantivy's `.del` file from the DV in memory, so deleted documents never appear.

## Commit protocol

```mermaid
sequenceDiagram
    participant W as Writer
    participant S as Storage
    W->>S: GET root.json (version N, ETag)
    W->>S: PUT segment and DV files (unique names)
    W->>S: PUT metadata/uuid.metadata.json (unique name)
    W->>S: PUT root.json {N+1, new location} If-Match: ETag
    alt condition holds
        S-->>W: 200: committed
    else another writer moved the root
        S-->>W: 412: conflict, re-read and retry
    end
```

| Step | S3 | Local disk |
|---|---|---|
| Write files | Unique names, so no write collides | Same |
| Create an index | `PUT root.json` with `If-None-Match: *` | The CAS with no base; fails if the file exists |
| Swap the root | `PUT root.json` with `If-Match: <ETag>`. 412 (or 409) is a conflict | Take an exclusive lock on `root.json.lock`, compare `version`, write a temp file, fsync, rename over `root.json`, fsync the directory |
| Readers | GET `root.json` | Read `root.json`; rename is atomic, so no locking |

- A losing writer's metadata file is never referenced, and `gc` removes it.
- If a commit fails with an unclear error, the writer reads the root again: if it names its snapshot, the commit won. If the root did not move, it waits one second and reads once more, because a timed-out conditional PUT can land late.
- The local CAS is correct across processes on one host. It is not for network file systems.

| Race | Outcome |
|---|---|
| Writer vs writer | The loser re-resolves its ids and rewrites its DVs, or exits "lost race" (exit code 3) if its batch id is no longer greater |
| Writer vs merge | The one that loses the swap rebases. A merge redoes its work if a merged segment got a new DV |
| Reader vs anyone | Readers never write. A view's files are immutable until `expire` and `gc` run |

## Reader rounds

A reader opens a snapshot (the head, or a given snapshot id) in five rounds, then answers a query in three.

| Phase | Round | Reads |
|---|---|---|
| Open | 1 | `root.json` |
| | 2 | The metadata file it names |
| | 3 | The manifest list |
| | 4 | The manifests, in parallel |
| | 5 | One range GET per segment suffix (footer, meta, hotcache) and one per DV blob, in parallel |
| Query | 1 | Term-dictionary blocks of each query term, in each segment |
| | 2 | Postings (with positions, for phrases) |
| | 3 | Stored documents of the top k |

- After round 5 the search step runs on cached blocks and makes no request.
- One Tantivy searcher spans all segments, so BM25 statistics cover the whole snapshot.
- Statistics count documents a DV deletes until a merge drops them. After a merge they equal an index of the live documents only.
- A cold start is 5 + 3 = 8 rounds. A get by id uses the same three query rounds.

### Block cache

- Segment and DV objects are immutable, so cache entries never go stale.
- Reads go through a block cache keyed by (object, 16 KiB block): a memory LRU with a byte budget, and optionally a disk directory.
- **Coalescing:** reads of one round for one object are planned together. Adjacent blocks share one GET, and runs are joined across gaps, smallest gap first, while the wasted bytes stay within a per-round budget.
- **In-flight dedupe:** a block another read is already fetching is waited for, not fetched again. Concurrent identical cold queries make the requests of one.
- A GET per segment per round is the floor, so GETs per query grow with the segment count. Merging keeps it small.

### Following the root

A long-lived library reader reads `root.json` every `reload_secs` (default 10); the server instead re-reads it on the first request after `--refresh-ms` (default 1000 ms). If the metadata moved, it opens a new view that reuses the open segments, and swaps it in. A request in flight finishes on its own view. Queries never read the root, apart from the server's one check per refresh interval.

## Writer

1. **Plan:** stream the batch once, validate every line, keep the last line per id. Memory holds ids only.
2. **Head and check:** read the root, refuse a batch id not greater than `spock.last-batch-id` (unless forced).
3. **Resolve:** look each id up in every segment, to learn which documents the batch replaces or deletes.
4. **Build:** stream the batch again into one Tantivy segment, within a memory budget (`heap_mib`, default 256 MiB) that does not grow with document sizes or index size.
5. **Upload and commit:** upload the segment and the DV file, then swap the root. On a lost swap, go back to step 2.

A failed or lost run leaves orphan files, which `gc` removes.

## Maintenance

| Command | Does |
|---|---|
| `spock merge` | Merges segments into fewer, dropping deleted documents, as one Replace snapshot. A load that commits meanwhile is never lost. Merged token totals are made exact, so BM25 matches an index of the live documents |
| `spock expire` | Expires snapshots older than an age (default 1 h) keeping the newest `n` (default 3), then deletes the files no kept snapshot references |
| `spock gc` | Lists the index prefix and deletes unreachable objects older than a grace period (default 1 h). Never deletes `root.json` or the metadata file the root names |
| `spock info` | Snapshots, segments, deleted ratio, bytes by kind |

- `grace` must exceed the longest time from a writer's upload to its commit: a segment uploaded but not yet committed looks unreachable.
- A view older than the `expire` age may lose files, so a server's views live at most its refresh interval plus its longest request.
- Segment counts matter: a query makes at least one GET per segment per round, so merge keeps them low.
