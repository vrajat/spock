# Spock Architecture

Spock is a full-text search engine built on object storage, with Apache Iceberg v3 as its metadata layer and Tantivy as its segment format. It has three main components: **writers** (batch loaders), **readers** (CLI, Rust library, and `spock serve`), and **maintenance jobs** (`merge`, `expire`, `gc`). They communicate exclusively through immutable files and a single compare-and-set (CAS) pointer in object storage — there is no direct network path between them and no stateful coordinator, cluster, or catalog service to operate.

<figure>
  <img src="assets/diagrams/architecture.png" width="720" height="528" alt="A batch writer, a short-lived job, PUTs segment, delete, and metadata files and then swaps root.json. Object storage holds one Iceberg table per index: the root.json pointer, metadata and manifests, and immutable segment and delete files. Three kinds of reader, the CLI, the library, and spock serve, read it with GETs.">
</figure>

Each index lives under `<root>/<namespace>/<index>/` as one Iceberg v3 table. A namespace is a key prefix with no metadata of its own.

## Writers

Writers are short-lived batch jobs that ingest `.jsonl`, `.jsonl.gz`, or standard input into an index. Each `Writer` exposes a minimal async API:

```rust
pub async fn create_index(index: &IndexRef) -> Result<()>
pub async fn load(&self, path: &Path, batch_id: u64) -> Result<LoadReport>
pub async fn load_reader<R: Read + Send + 'static>(
    &self,
    input: R,
    batch_id: u64,
) -> Result<LoadReport>
```

A batch becomes one Tantivy segment and one Iceberg snapshot, staying within a fixed indexing memory budget (`heap_mib`, default `256` MiB) regardless of index size:

1. **Plan:** `load()` streams the batch once, validates every line, and keeps the last operation per document `id` in memory.
2. **Head check:** The writer reads `metadata/root.json` and checks `spock.last-batch-id`. Unless `force` is set, any `batch_id` not greater than the last committed batch is rejected with `Error::LostRace` (CLI exit code `3`).
3. **Resolve:** The writer opens the current snapshot's segments and looks up every `id` in the batch to find existing documents that are being replaced or deleted.
4. **Build and upload:** The writer streams the batch a second time to build one Tantivy segment, packages it as a Puffin file (`data/<uuid>.seg.puffin`), and uploads it. For any older segment with replaced or deleted documents, it unions the new deletes with that segment's existing alive bitset and writes a replacement native `.del` blob into `data/<uuid>.del.puffin`.
5. **Commit:** The writer writes new Iceberg manifests, manifest list, and table metadata (`metadata/<uuid>.metadata.json`), then atomically swaps `metadata/root.json` to point to the new metadata file.

Nothing is visible to readers until the `root.json` swap succeeds. If a concurrent writer moves `root.json` first, the losing writer's conditional write fails (`Error::Conflict`). It re-reads `root.json`, re-checks `spock.last-batch-id`, re-resolves `id`s against the new head, rewrites only the delete files and metadata (reusing the already-uploaded segment Puffin), and retries up to `max_attempts` (default `32`). A writer that crashes before swapping `root.json` leaves only unreferenced objects, which `gc` removes later. See [Writes and commits](how-it-works/writes.md) for the commit protocol, race handling, and batch formats.

## Readers

Readers are stateless and never write to object storage. Multiple reader processes — the CLI, the Rust library, or `spock serve` — scale horizontally by reading the same object-storage prefix with no coordination or rebalancing:

```rust
pub async fn open(index: &IndexRef, config: ReaderConfig) -> Result<Reader>
pub fn view(&self) -> Arc<View>
pub async fn search(&self, req: &SearchRequest) -> Result<SearchResult>
pub async fn get(&self, id: &str) -> Result<Option<Hit>>
pub async fn refresh(&self) -> Result<bool>
pub fn follow(self: &Arc<Self>)
```

Opening a fresh `Reader` takes **5 rounds** of parallel range GETs:

1. `metadata/root.json` (1 GET) to discover the current metadata location.
2. `metadata/<uuid>.metadata.json` to read table properties and the current snapshot.
3. The snapshot's manifest list (`snap-<id>-<uuid>.avro`).
4. The data and delete manifests (`<uuid>-m<n>.avro`) in parallel.
5. Each live segment's Puffin tail (footer, segment meta, and hotcache) and referenced `.del` blobs in parallel.

Answering a query on a cold cache takes **3 additional rounds**: term-dictionary blocks for each query term and segment, postings (with positions for phrase queries), and the stored documents (`_source`) for the top `k` hits. Scoring runs in memory across all live segments inside one `SnapshotSearcher`, so BM25 statistics cover the entire snapshot.

### Snapshot pinning and refresh

A `Reader` holds its active state in an `ArcSwap<View>`. Calling `view()` returns an `Arc<View>` pinned to a single immutable snapshot, so in-flight queries finish on a consistent index even while a background refresh swaps in a newer snapshot.

Calling `refresh()` (or running `follow()`, which polls every `reload_secs`, default `10`; `spock serve` checks on the first request after `--refresh-ms`, default `1000` ms) issues one GET for `metadata/root.json`. If `metadata_location` is unchanged, `refresh()` returns `false` without touching anything else. If it moved, the reader fetches only the new metadata and any segments added by the new snapshot, reuses already-open segments and cached blocks, and swaps the new `View` into place. See [Reads](how-it-works/reads.md) for the round-by-round breakdown.

## Storage layout and caching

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

### Puffin segments and native deletes

Iceberg data files must be single objects in an Iceberg-supported format. Spock uses Puffin because it holds arbitrary blobs with a range-readable footer. Each `data/<uuid>.seg.puffin` packs the Tantivy segment files (`.term`, `.idx`, `.pos`, `.store`, `.fast`, `.fieldnorm`), a small segment meta, a Tantivy hotcache (containing the byte ranges needed to open the segment, term-dictionary indexes, and fieldnorms), and the Puffin footer. One suffix GET of the tail opens the segment.

Updates and deletes do not rewrite segments. Instead, `data/<uuid>.del.puffin` stores complete native Tantivy `.del` payloads (`spock-tantivy-delete-v1` blobs) referenced by `PositionDeletes` manifest entries. Readers serve the `.del` bytes directly without format conversion. Because documents live in Tantivy's doc store (`_source`) and deletes use native `.del` payloads rather than Parquet or Iceberg deletion vectors, external Iceberg engines cannot read Spock's documents. See [Storage layout](how-it-works/layout.md) for byte-level details.

### Root CAS and Iceberg metadata

`SpockCatalog` implements Iceberg's table commits over `RootFile` (`metadata/root.json`), which stores `{version, metadata_location}`:

* **Object storage (S3):** Creation uses `PUT` with `If-None-Match: *`. Commits use `PUT` with `If-Match: <etag>`, where `412` or `409` maps to `Error::Conflict`.
* **Local disk:** Creation fails if `root.json` exists. Commits acquire `root.json.lock`, verify `version`, write and `fsync` a temporary file, atomically rename it over `root.json`, and `fsync` the directory.

### Hybrid Foyer caches and request coalescing

Every `Reader` routes storage reads through two [Foyer](https://github.com/foyer-rs/foyer) hybrid caches (each with an in-memory tier and an optional local disk tier):

* **`segments`** caches 16 KiB blocks of `.seg.puffin` and `.del.puffin` files.
* **`metadata`** caches Iceberg metadata files, manifest lists, and manifests.

`metadata/root.json` is never cached. Because every data and metadata file has a unique UUID name and is never mutated, cached entries never go stale and a snapshot commit evicts nothing.

Within a single query round, `BlockCache` plans reads together: adjacent missed blocks are coalesced into one range GET, nearby runs are joined across small gaps within a per-round wasted-bytes budget, and concurrent misses for the same block within a reader share one in-flight fetch. See [Cache](how-it-works/cache.md) for disk-tier layout and configuration.

## Maintenance

Three maintenance operations keep segment counts, snapshot history, and storage usage bounded:

* **`merge` (`Merger::merge`):** Compacts multiple live segments — or a single segment whose deleted ratio exceeds `deleted_ratio` (default `0.10`) — into one new segment, dropping deleted documents and restoring exact BM25 token totals. Like `Writer`, `Merger` commits via `root.json` CAS: it retries on `Conflict` and restarts if a merged segment received a new delete file (`Error::Stale`).
* **`expire`:** Drops snapshots older than `older_than` beyond the newest `retain_last` (at least `1`) using Iceberg's `expire_snapshots`, then deletes files that are no longer reachable from any kept snapshot.
* **`gc`:** Lists `<namespace>/<index>/` and deletes unreachable objects older than `grace` (default `1` hour), removing orphans left by crashed or losing writers without racing in-flight uploads.

See [Maintenance](how-it-works/maintenance.md) for ordering and retention details.

## Tradeoffs

* **Batch latency vs. simplicity:** Commits contend on a single `root.json` CAS pointer and each batch creates a new segment, making Spock suited for batch ingestion (every 15 minutes or less often) rather than high-frequency single-document streaming.
* **Cold-query GETs scale with segment count:** Because a cold query issues at least one GET per live segment per round, keeping segment counts low with `merge` directly bounds tail latency.
* **Tantivy-native format:** Packing Tantivy segments and `.del` blobs into Puffin gives single-GET segment opens and zero-conversion querying, at the cost of interoperability with SQL/Parquet Iceberg engines.

## Usage example

```rust
use std::path::Path;
use spock::catalog::Root;
use spock::query::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::writer::{Writer, WriterConfig};

#[tokio::main]
async fn main() -> spock::Result<()> {
    let root = Root::open("s3://my-bucket/indexes")?;
    let index = root.namespace("docs")?.index("articles")?;

    // Create the index and load a batch.
    Writer::create_index(&index).await?;
    let writer = Writer::new(&index, WriterConfig::default());
    writer.load(Path::new("day1.jsonl"), 1).await?;

    // Open a stateless reader and run a query.
    let reader = Reader::open(&index, ReaderConfig::default()).await?;
    let hits = reader
        .search(&SearchRequest {
            q: Some("iceberg".into()),
            k: 10,
            ..Default::default()
        })
        .await?;
    println!("total hits: {}", hits.total);

    // Poll root.json for newer snapshots without restarting.
    if reader.refresh().await? {
        println!("updated to snapshot {:?}", reader.view().snapshot_id());
    }
    Ok(())
}
```
