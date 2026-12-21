# Writes and commits

A batch becomes one segment and one snapshot. Nothing is visible to readers until one conditional write of `root.json` wins.

## Write path

```mermaid
flowchart LR
    B[/"Batch file"/] --> P["Plan: validate,<br/>last line wins"]
    P --> R["Resolve ids<br/>in current segments"]
    R --> S["Build one segment<br/>(Puffin file)"]
    R --> D["Write native .del files<br/>for replaced and deleted docs"]
    S --> M["Write metadata:<br/>manifests, snapshot"]
    D --> M
    M --> C{"Swap root.json"}
    C -->|"won"| OK(["Published"])
    C -->|"lost"| R
```

Nothing is visible until the swap of `root.json` wins. A writer that dies earlier leaves files nobody references, and `gc` removes them. Memory holds ids only while planning, and the segment build stays within a budget (`heap_mib`, default 256 MiB) that does not grow with document sizes or index size.

## Writer steps

The write path in order: plan (stream the batch once, validate every line, keep the last line per id), head and check (read the root, refuse a batch id not greater than `spock.last-batch-id` unless forced), resolve (look each id up in every segment), build (stream the batch again into one segment), upload and commit (upload the segment and native delete file, then swap the root; on a lost swap, go back to the head check).

## Commit protocol

```mermaid
sequenceDiagram
    participant W as Writer
    participant S as Storage
    W->>S: GET root.json (version N, ETag)
    W->>S: PUT segment and native delete files (unique names)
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
    ww["Writer vs writer"] --> o1["Loser re-resolves ids and rewrites delete files,<br/>or exits lost race (code 3)<br/>if its batch id is no longer greater"]
    wm["Writer vs merge"] --> o2["Loser of the swap rebases.<br/>A merge redoes its work if a<br/>merged segment got a new delete file"]
    rd["Reader vs anyone"] --> o3["Readers never write.<br/>A view's files are immutable<br/>until expire and gc run"]
```

## Batch format

A batch is one file: `.jsonl`, `.jsonl.gz`, or standard input. The first line decides the format.

=== "JSONL"

    ```json
    {"op":"upsert","id":"a1","title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","fields":{"lang":"en","year":2026}}
    {"op":"delete","id":"a0"}
    ```

    - `id`, `title`, `body` and `url` are strings. `id` is not empty.
    - `fields` is an object of flat values (string, number or bool). They become exact-match attributes.
    - Unknown keys and blank lines are errors.

=== "_bulk"

    ```json
    {"index":{"_id":"a1"}}
    {"title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","lang":"en","year":2026}
    {"delete":{"_id":"a0"}}
    ```

    - A file whose first line is an OpenSearch bulk action (`index`, `create`, `delete`) is read as `_bulk` NDJSON.
    - `title`, `body` and `url` are document fields. Every other key becomes an attribute.
    - `update` is rejected.

The whole batch is validated before anything is written, and the first bad line is reported by number. For one `id`, the last line wins. An upsert replaces the whole document, and deleting a missing `id` is not an error.
