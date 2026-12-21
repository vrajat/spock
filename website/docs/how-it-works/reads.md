# Reads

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
    R->>S: 5. segment suffix (footer, meta, hotcache) and native .del blobs, one range GET each (parallel)
    Note over R,S: Query: 3 rounds
    R->>S: 1. term-dictionary blocks of each term, each segment
    R->>S: 2. postings (with positions for phrases)
    R->>S: 3. stored documents of the top k
    Note over R: Search itself runs on cached blocks, no requests
```

- After round 5 the search step runs on cached blocks and makes no request.
- One Tantivy searcher spans all segments, so BM25 statistics cover the whole snapshot.
- Statistics count documents a native delete file hides until a merge drops them. After a merge they equal an index of the live documents only.
- A cold start is 5 + 3 = 8 rounds. A get by id uses the same three query rounds.

The blocks a reader fetches are kept by the [cache](cache.md).

## Following the root

A long-lived library reader reads `root.json` every `reload_secs` (default 10); the server instead re-reads it on the first request after `--refresh-ms` (default 1000 ms). If the metadata moved, it opens a new view that reuses the open segments, and swaps it in. A request in flight finishes on its own view. Queries never read the root, apart from the server's one check per refresh interval.
