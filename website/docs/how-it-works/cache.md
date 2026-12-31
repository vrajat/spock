# Cache

A reader caches what it fetches from object storage in two [Foyer](https://github.com/foyer-rs/foyer) caches. Each has a memory tier and an optional disk tier.

- `segments` holds blocks of segment files and native delete files.
- `metadata` holds Iceberg metadata files, manifest lists and manifests.

Each cache has its own budget, so a burst of metadata cannot evict a segment block. `root.json` changes on every commit and is never cached.

<figure>
  <img src="../assets/diagrams/cache-paths.png" width="720" height="462" alt="A reader has three paths to S3. Segment blocks and .del files go through the segments cache, and metadata and manifests go through the metadata cache. Each cache has a memory tier and an optional disk tier, and a miss goes to S3. root.json is read from S3 at every refresh and is not cached.">
</figure>

The animation follows one block through a cold read, a warm read, a restart and a commit.

--8<-- "snippets/diagrams/cache-anim.html"

## A new snapshot keeps the cache

Every cached object is immutable and keyed by its path, so a cache entry never goes stale. When a commit moves the root, the reader fetches only the metadata it has not seen and the segments the new snapshot added. Everything else stays cached. Nothing is evicted because the snapshot changed. Old entries leave only when the budget needs the space.

<figure>
  <img src="../assets/diagrams/cache-refresh.png" width="720" height="726" alt="On open or refresh the reader gets root.json. If the snapshot matches the open view, it keeps that view. If not, it reads the new metadata, manifest list, and manifests from the metadata cache first, reuses the segments already open, opens only the new ones, and swaps in the new view. Queries in flight finish on their own view.">
</figure>

## Reading a block

<figure>
  <img src="../assets/diagrams/block-read.png" width="720" height="616" alt="A read of one 16 KiB block tries the memory tier, then the optional disk tier. A hit in either is served at once. After two misses the read is coalesced with the round's other reads into a range GET on S3, and then served.">
</figure>

- Segment reads are cached in 16 KiB blocks of an object, under one byte budget.
- Coalescing: reads of one round for one object are planned together. Adjacent blocks share one GET, and runs are joined across gaps, smallest gap first, while the wasted bytes stay within a per-round budget.
- In-flight dedupe: a block another read is already fetching is waited for, not fetched again. Concurrent identical cold queries on one reader make the requests of one. Readers in one process share the cache, so a block one reader has fetched is a hit for the others, but the in-flight dedupe is per reader: two readers that miss the same block at the same moment both fetch it. Concurrent reads of one metadata file also share one fetch.
- A GET per segment per round is the floor on a miss, so a cold query's GETs grow with the segment count. Merging keeps it small. A warm reader whose disk tier holds its working set made no GETs per query at 1 and at 8 segments on W1M. Real questions keep touching new blocks for a long time: over 10,000 Natural Questions, the share of questions with no GET was still rising, from 6% to 56%.

## Disk tier and restarts

With a cache directory, both caches keep a disk tier in `segments/` and `metadata/` under it, and a restarted reader finds its blocks still there.

```text
<cache-dir>/
  spock-cache.json        layout, block size and capacity; a change wipes the directory
  LOCK                    held by the one process that owns the directory
  segments/               Foyer disk tier: 16 KiB blocks of segment files and delete files
  metadata/               Foyer disk tier: metadata files, manifest lists, manifests
```

A block is keyed by its object's path and its block number. Paths never repeat, because every data and metadata file has a unique name, so a key always means the same bytes.

- One process owns a cache directory. A second process fails to start on it.
- A file in the directory records the layout, block size and capacity. If any of them changes, the directory is wiped at startup and the reader starts cold.

`spock serve` sets the budgets with `--cache-mib` (segments memory, default 256), `--cache-dir`, `--cache-disk-mib` (default 1024), `--cache-metadata-mib` (default 32) and `--cache-metadata-disk-mib` (default 256, 0 keeps metadata in memory only).

What the cache does on W1M is on [Segment cache](../benchmarks/segment-cache.md).
