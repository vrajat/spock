# Cache

A reader caches what it fetches from object storage in two [Foyer](https://github.com/foyer-rs/foyer) caches. Each has a memory tier and an optional disk tier.

- `segments` holds blocks of segment files and native delete files.
- `metadata` holds Iceberg metadata files, manifest lists and manifests.

Each cache has its own budget, so a burst of metadata cannot evict a segment block. `root.json` changes on every commit and is never cached.

```mermaid
flowchart LR
    R["Reader"] -->|"segment blocks<br/>and delete files"| SC
    R -->|"metadata files,<br/>manifest lists, manifests"| MC
    R -->|"root.json,<br/>every refresh"| S3[("S3")]
    subgraph SC["segments cache"]
        direction TB
        sm["memory tier"] --> sd["disk tier<br/>(optional)"]
    end
    subgraph MC["metadata cache"]
        direction TB
        mm["memory tier"] --> md["disk tier<br/>(optional)"]
    end
    SC -->|"miss: range GET"| S3
    MC -->|"miss: GET"| S3
```

The animation follows one block through a cold read, a warm read, a restart and a commit.

--8<-- "snippets/diagrams/cache-anim.html"

## A new snapshot keeps the cache

Every cached object is immutable and keyed by its path, so a cache entry never goes stale. When a commit moves the root, the reader fetches only the metadata it has not seen and the segments the new snapshot added. Everything else stays cached. Nothing is evicted because the snapshot changed. Old entries leave only when the budget needs the space.

```mermaid
flowchart TD
    A["Open or refresh: GET root.json"] --> B{"Same snapshot<br/>as the open view?"}
    B -->|"yes"| C["Keep the open view"]
    B -->|"no"| D["Read the new metadata, manifest list<br/>and manifests: metadata cache first"]
    D --> E["Reuse segments already open.<br/>Open only the new ones"]
    E --> F["Swap in the new view.<br/>Queries in flight finish on their own view"]
```

## Reading a block

```mermaid
flowchart LR
    Q["Read of one<br/>16 KiB block"] --> M{"Memory tier"}
    M -->|"hit"| Done(["Served"])
    M -->|"miss"| Dk{"Disk tier<br/>(optional)"}
    Dk -->|"hit"| Done
    Dk -->|"miss"| C["Coalesce with the<br/>round's other reads"] --> G["Range GET on S3"] --> Done
```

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
