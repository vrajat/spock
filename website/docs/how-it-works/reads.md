# Reads

## Reader rounds

A reader opens a snapshot (the head, or a given snapshot id) in five rounds, then answers a query in three.

<figure>
  <img src="../assets/diagrams/reader-rounds.png" width="720" height="704" alt="Requests from a fresh reader to storage. Opening takes 5 rounds: root.json, the metadata file it names, the manifest list, the manifests in parallel, then each segment's suffix and .del blobs in parallel. A query takes 3 rounds: term-dictionary blocks for each term and segment, postings with positions for phrases, and the stored documents of the top k. The search itself makes no requests.">
</figure>

- After round 5 the search step runs on cached blocks and makes no request.
- One Tantivy searcher spans all segments, so BM25 statistics cover the whole snapshot.
- Statistics count documents a native delete file hides until a merge drops them. After a merge they equal an index of the live documents only.
- A cold start is 5 + 3 = 8 rounds. A get by id uses the same three query rounds.

The blocks a reader fetches are kept by the [cache](cache.md).

## Following the root

A long-lived library reader reads `root.json` every `reload_secs` (default 10); the server instead re-reads it on the first request after `--refresh-ms` (default 1000 ms). If the metadata moved, it opens a new view that reuses the open segments, and swaps it in. A request in flight finishes on its own view. Queries never read the root, apart from the server's one check per refresh interval.
