# How it works

> An index is an Iceberg v3 table whose data files are Tantivy segments. A batch is published by one conditional write of a small pointer file, `root.json`. Java Iceberg's file-based (Hadoop) tables cannot read this layout, and other engines cannot read the documents, because segments are Puffin files and not Parquet. I accepted that for the proof of concept.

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

```mermaid
flowchart LR
    root["root.json<br/>names the current metadata.<br/>Winning its swap is the commit"] --> meta["table metadata<br/>one per commit attempt"]
    meta --> snap["Snapshot<br/>one batch, merge or expire.<br/>Readers pin one"]
    snap --> seg["Segment *.seg.puffin<br/>one Tantivy segment as one<br/>Iceberg data file"]
    snap --> dv["Deletion vector *.dv.puffin<br/>bitmap of deleted rows<br/>per segment"]
```

Table properties are `spock.format=1`, `spock.analyzer=default-v1` and `spock.last-batch-id`. A reader refuses a format it does not know.

### Segment files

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

### Deletion vectors

- An upsert or delete of an existing id marks the old document deleted in its segment. The marker is a position in an Iceberg v3 deletion vector, and the position is the Tantivy doc id.
- Each touched segment has one DV blob per snapshot. A new DV is the union with the old one, which is removed in the same snapshot.
- At query time the reader builds Tantivy's `.del` file from the DV in memory, so deleted documents never appear.

## Write path

```mermaid
flowchart LR
    B[/"Batch file"/] --> P["Plan: validate,<br/>last line wins"]
    P --> R["Resolve ids<br/>in current segments"]
    R --> S["Build one segment<br/>(Puffin file)"]
    R --> D["Write deletion vectors<br/>for replaced and deleted docs"]
    S --> M["Write metadata:<br/>manifests, snapshot"]
    D --> M
    M --> C{"Swap root.json"}
    C -->|"won"| OK(["Published"])
    C -->|"lost"| R
```

Nothing is visible until the swap of `root.json` wins. A writer that dies earlier leaves files nobody references, and `gc` removes them. Memory holds ids only while planning, and the segment build stays within a budget (`heap_mib`, default 256 MiB) that does not grow with document sizes or index size.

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

```mermaid
flowchart TB
    subgraph s3["S3"]
        direction LR
        a1["Create: PUT root.json<br/>If-None-Match: *"] ~~~ a2["Swap: PUT root.json<br/>If-Match: ETag<br/>412 or 409 means conflict"] ~~~ a3["Readers: GET root.json"]
    end
    subgraph loc["Local disk"]
        direction LR
        b1["Create: swap with no base,<br/>fails if the file exists"] ~~~ b2["Swap: lock root.json.lock,<br/>compare version, write temp,<br/>fsync, rename, fsync dir"] ~~~ b3["Readers: read root.json<br/>rename is atomic, no lock"]
    end
```

All data and metadata files have unique names, so no write collides.

- A losing writer's metadata file is never referenced, and `gc` removes it.
- If a commit fails with an unclear error, the writer reads the root again: if it names its snapshot, the commit won. If the root did not move, it waits one second and reads once more, because a timed-out conditional PUT can land late.
- The local CAS is correct across processes on one host. It is not for network file systems.

```mermaid
flowchart LR
    ww["Writer vs writer"] --> o1["Loser re-resolves ids and rewrites DVs,<br/>or exits lost race (code 3)<br/>if its batch id is no longer greater"]
    wm["Writer vs merge"] --> o2["Loser of the swap rebases.<br/>A merge redoes its work if a<br/>merged segment got a new DV"]
    rd["Reader vs anyone"] --> o3["Readers never write.<br/>A view's files are immutable<br/>until expire and gc run"]
```

## Reader rounds

A reader opens a snapshot (the head, or a given snapshot id) in five rounds, then answers a query in three.

```mermaid
sequenceDiagram
    participant R as Fresh reader
    participant S as Object storage
    Note over R,S: Open: 5 rounds
    R->>S: 1. root.json
    R->>S: 2. metadata file it names
    R->>S: 3. manifest list
    R->>S: 4. manifests (parallel)
    R->>S: 5. segment suffix (footer, meta, hotcache) and DV blobs, one range GET each (parallel)
    Note over R,S: Query: 3 rounds
    R->>S: 1. term-dictionary blocks of each term, each segment
    R->>S: 2. postings (with positions for phrases)
    R->>S: 3. stored documents of the top k
    Note over R: Search itself runs on cached blocks, no requests
```

- After round 5 the search step runs on cached blocks and makes no request.
- One Tantivy searcher spans all segments, so BM25 statistics cover the whole snapshot.
- Statistics count documents a DV deletes until a merge drops them. After a merge they equal an index of the live documents only.
- A cold start is 5 + 3 = 8 rounds. A get by id uses the same three query rounds.

### Block cache

```mermaid
flowchart LR
    Q["Read of one<br/>16 KiB block"] --> M{"Foyer memory tier"}
    M -->|"hit"| Done(["Served"])
    M -->|"miss"| Dk{"Foyer disk tier<br/>(optional)"}
    Dk -->|"hit"| Done
    Dk -->|"miss"| C["Coalesce with the<br/>round's other reads"] --> G["Range GET on S3"] --> Done
```

- Segment and DV objects are immutable, so cache entries never go stale. The cache is keyed by (object, 16 KiB block), with a byte budget.
- Two Foyer caches, each with a memory tier and an optional disk tier: `segments` (segment blocks and deletion vectors) and `metadata` (Iceberg metadata files, manifest lists and manifests). Each has its own budget, so a burst of metadata cannot evict a segment block. `root.json` is mutable and never cached.
- Coalescing: reads of one round for one object are planned together. Adjacent blocks share one GET, and runs are joined across gaps, smallest gap first, while the wasted bytes stay within a per-round budget.
- In-flight dedupe: a block another read is already fetching is waited for, not fetched again. Concurrent identical cold queries on one reader make the requests of one; the dedupe lives in each reader's block fetcher, so separate readers still fetch the same block once each.
- A GET per segment per round is the floor, so GETs per query grow with the segment count. Merging keeps it small.

### Following the root

A long-lived library reader reads `root.json` every `reload_secs` (default 10); the server instead re-reads it on the first request after `--refresh-ms` (default 1000 ms). If the metadata moved, it opens a new view that reuses the open segments, and swaps it in. A request in flight finishes on its own view. Queries never read the root, apart from the server's one check per refresh interval.

## Writer steps

The [write path](#write-path) in order: plan (stream the batch once, validate every line, keep the last line per id), head and check (read the root, refuse a batch id not greater than `spock.last-batch-id` unless forced), resolve (look each id up in every segment), build (stream the batch again into one segment), upload and commit (upload the segment and DV file, then swap the root; on a lost swap, go back to the head check).

## Maintenance

```mermaid
flowchart LR
    m["spock merge<br/>fewer segments, drops deleted docs,<br/>one Replace snapshot.<br/>A load that commits meanwhile is never lost.<br/>Token totals made exact, so BM25 matches<br/>an index of live documents"]
    e["spock expire<br/>expire snapshots older than an age<br/>(default 1 h), keep newest n (default 3),<br/>delete files no kept snapshot references"]
    g["spock gc<br/>list the prefix, delete unreachable objects<br/>older than a grace period (default 1 h).<br/>Never deletes root.json or the metadata it names"]
    i["spock info<br/>snapshots, segments,<br/>deleted ratio, bytes by kind"]
    m --> e --> g
```

- `grace` must exceed the longest time from a writer's upload to its commit: a segment uploaded but not yet committed looks unreachable.
- A view older than the `expire` age may lose files, so a server's views live at most its refresh interval plus its longest request.
- Segment counts matter: a query makes at least one GET per segment per round, so merge keeps them low.
