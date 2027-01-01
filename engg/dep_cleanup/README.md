# `dep_cleanup`: Spock `src/` Component Diagram & Dependency Notes

Module-level map of `src/` and the unclean dependencies to untangle.

```mermaid
flowchart TB
    subgraph Entrypoints["Entrypoints"]
        CLI["bin/spock.rs<br/>CLI"]
        BENCH["bin/spock-bench.rs<br/>bench/"]
        SRV["server/<br/>handlers · msearch · discovery · index"]
    end

    subgraph Orchestration["Orchestration"]
        WR["writer.rs<br/>Writer"]
        RD["reader.rs<br/>Reader · View"]
        MNT["maintainer/<br/>merge · expire · gc · info · tokens"]
    end

    subgraph Execution["Ingest, Query & Index"]
        ING["ingest/<br/>batch · plan"]
        QRY["query/<br/>search · opensearch · get · sort · terms · wildcard · synonyms"]
        IDX["index/<br/>directory · cache · segment_cache"]
    end

    subgraph MetadataFormat["Format, Table & Catalog"]
        FMT["format/<br/>schema · analysis · synonyms · segment · puffin · deletes"]
        TBL["table/<br/>snapshot · settle"]
        CAT["catalog/<br/>catalog · root · namespace"]
    end

    subgraph Storage["Storage"]
        STG["storage/<br/>store · local_cas · iceberg_io"]
    end

    CLI --> WR & RD & MNT & SRV
    BENCH --> WR & RD & MNT
    SRV --> RD & QRY & CAT

    WR --> ING & RD & FMT & TBL & CAT
    RD --> QRY & IDX & FMT & TBL & CAT & STG
    MNT --> WR & IDX & FMT & TBL & CAT

    QRY --> IDX & FMT & STG
    IDX --> STG
    TBL --> CAT & FMT & STG
    FMT --> CAT & STG
    CAT --> STG
```

## Unclean dependencies to clean up

1. **Cycle: `storage` ↔ `index`**
   - `index/cache.rs` and `index/directory.rs` depend on `storage` (`Store`, `Counters`).
   - `storage/iceberg_io.rs` imports `crate::index::SegmentCache` so Iceberg `FileIO` reads go through the Foyer metadata cache.
   - **Fix:** Move `iceberg_io.rs` into `catalog/` (where `SpockCatalog` is the caller of Iceberg `FileIO`), or move `SegmentCache` down into `storage/`.

2. **Layer inversion: `format` → `catalog`**
   - `format` is otherwise a pure codec/schema layer below `table`, `ingest`, `query`, and `index`, but `format/analysis.rs` imports `crate::catalog::{IndexRef, Root, SpockCatalog}` for `index_config()` and `inspect_index()`.
   - **Fix:** Move `index_config()` and `inspect_index()` out of `format/analysis.rs` (e.g., into `maintainer/info.rs` or `catalog/`).

3. **Test-hook coupling: `maintainer` → `writer`**
   - `maintainer/merge.rs` imports `crate::writer::{Failpoint, Step}` solely for test failpoint hooks.
   - **Fix:** Move `Failpoint` / `Step` (or give `Merger` its own hook) out of `writer.rs`.

4. **Heavy orchestration dependency: `writer` → `reader`**
   - `writer.rs` imports `Reader`, `ReaderConfig`, and `View` to resolve existing document IDs into native `.del` files, pulling the entire read/query stack under `writer`.

## Module summary

| Module | Files | Role |
|---|---|---|
| `bin/` | `spock.rs`, `spock-bench.rs` | CLI commands (`create`, `load`, `query`, `get`, `merge`, `expire`, `gc`, `info`, `serve`) and benchmark runner |
| `server/` | `mod.rs`, `handlers.rs`, `msearch.rs`, `discovery.rs`, `index.rs` | Stateless read-only HTTP server (`--features server`) exposing the Grafana/OpenSearch subset |
| `writer.rs` | `writer.rs` | `Writer`: two-pass batch load, id resolution via `Reader`, segment + `.del` upload, `root.json` CAS with rebase |
| `reader.rs` | `reader.rs` | `Reader` and `View` (`ArcSwap<View>`): 5-round open, 3-round query, `refresh()` / `follow()` |
| `maintainer/` | `merge.rs`, `expire.rs`, `gc.rs`, `info.rs`, `tokens.rs` | Segment compaction (`Merger`), snapshot expiration, orphan object cleanup, index stats, BM25 token totals |
| `ingest/` | `batch.rs`, `plan.rs` | Streaming JSONL / `_bulk` NDJSON parser and last-operation-per-id `Plan` |
| `query/` | `search.rs`, `opensearch.rs`, `get.rs`, `sort.rs`, `terms.rs`, `wildcard.rs`, `synonyms.rs` | `SnapshotSearcher`, BM25 scoring, OpenSearch DSL translation, aggregations, sorting, wildcard/regex expansion |
| `index/` | `directory.rs`, `cache.rs`, `segment_cache.rs` | Tantivy `SnapshotDirectory` / `OpenSegment`, `BlockCache` (round coalescing + in-flight dedupe), Foyer `SegmentCache` |
| `format/` | `schema.rs`, `analysis.rs`, `synonyms.rs`, `segment.rs`, `puffin.rs`, `deletes.rs` | `SpockSchema`, analyzers/synonyms, `build_segment` + hotcache, `PuffinWriter`/`Tail`, native `.del` encoding |
| `table/` | `snapshot.rs`, `settle.rs` | `SnapshotBuilder`, `live_segments_at`, Iceberg `Overwrite`/`Replace` transactions, ambiguous-commit settlement |
| `catalog/` | `catalog.rs`, `root.rs`, `namespace.rs` | `SpockCatalog` (Iceberg catalog over `RootFile`), `root.json` CAS, `Root` / `Namespace` / `IndexRef` addressing |
| `storage/` | `store.rs`, `local_cas.rs`, `iceberg_io.rs` | OpenDAL `Store` (S3 / local fs), `Counters`/`Counts`, atomic local `root.json` swap, Iceberg `FileIO` |
