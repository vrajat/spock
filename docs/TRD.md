# TRD: spock

Design for PRD.md. Ids (G#, FR#, AC#) refer to it.

## Summary

| Decision | Choice |
|---|---|
| Index | One Iceberg v3 table under `<root-url>/<namespace>/<index>/`. No catalog service: `metadata/root.json` names the current metadata file, so the index is just an S3 prefix |
| Namespace | A prefix that groups indexes (a tenant, an app). It has no metadata of its own |
| Segment | One Tantivy segment = one Iceberg data file: a Puffin file whose blobs are the segment's files, a segment meta and a hotcache. Puffin because a data file must be one object in an Iceberg file format, and Puffin is the only one that holds arbitrary blobs with a range-readable footer |
| Deletes | Complete native Tantivy `.del` bytes, footer included, in `spock-tantivy-delete-v1` blobs in `*.del.puffin`; Iceberg `PositionDeletes` entries associate each blob with its segment's data file |
| Documents | Stored in the segment's doc store (`_source`); no Parquet |
| Commit | Write `metadata/<uuid>.metadata.json`, then CAS `root.json` (S3 `If-Match`; on local fs, a lock file plus compare and rename). Winning the CAS is the commit |
| Reader | A read-only Tantivy `Directory` over the snapshot: segment files map to Puffin blob ranges; `meta.json` is built from Iceberg metadata and `.del` files expose the stored bytes directly. One `Searcher` spans all segments, so BM25 statistics cover the snapshot |
| Cold reads | Open in 5 rounds: root → metadata → manifest list → manifests → segment suffixes (footer + hotcache) and native delete blobs. Query: three async rounds (term blocks, postings, docs) |
| Writer | Two passes over the batch; resolve ids against the head; one new segment per batch; native delete files for replaced and deleted docs |
| Maintainer | Tantivy merge of chosen segments, committed as a Replace snapshot; expire through the crate; gc by reachability plus grace |
| IO | One counted opendal store per root (fs, S3); iceberg's `FileIO` runs on it through a spock `StorageFactory` |

Java Iceberg's file-based (Hadoop) tables cannot read this layout. That is accepted, since Puffin segments already rule out reading the documents with other engines.

## Crates

| Crate | Version | Use |
|---|---|---|
| `iceberg` | 0.11.0 (latest release) | Metadata, manifests, manifest lists, scan planning with deletes, Puffin, expire snapshots |
| `tantivy` | 0.27.0, feature `quickwit` | Index, sstable term dictionary, async warm-up (`get_async`, `warm_postings`, `doc_async`) |
| `tantivy-common` | 0.27.0 | `BitSet` for `.del` files |
| `foyer` | =0.22.6 | The one cache: a hybrid cache with a memory tier and an optional disk tier |
| `mixtrics` | 0.2 | Metrics registry that Foyer reports its counters to |
| `opendal` | 0.58 (`services-fs`, `services-s3`) | Range reads, conditional PUT (`if_match`, `if_not_exists`), delimited list, delete |
| `roaring`, `crc32fast` | 0.11, 1 | Roaring bitmaps for resolved in-memory deletes where needed; `crc32fast` validates Tantivy `.del` footers where used |
| `tokio`, `futures`, `serde_json`, `uuid`, `clap`, `flate2`, `arc-swap` | current | Runtime, CLI, input |
| `axum` | current, feature `server` only | OpenSearch HTTP |

Rust 1.95 or newer (iceberg's MSRV). The local CAS uses `std::fs::File::lock` (stable since 1.89).

## What the spikes proved

Two spikes ran against local warehouses; the code is outside the repo. Each line is an observed result.

| # | Check | Result | API |
|---|---|---|---|
| 1 | Rewrite/replace action in the crate | **Absent** in 0.11.0 and on `main` (open PRs only); `TableCommit`'s builder is crate-private | — |
| 2 | Hand-built snapshot | Works for v2 (Replace) and v3 (Append, Overwrite with row lineage: `next_row_id` advanced to the doc count) | `ManifestWriterBuilder::build_v3_data` / `build_v3_deletes`, `add_file` / `add_existing_file` / `add_delete_file`; `ManifestListWriter::v3(.., first_row_id)`; `Snapshot::builder().with_row_range(..)`; `TableMetadataBuilder::new_from_metadata().add_snapshot().set_ref()`; `TableMetadata::write_to` |
| 3 | Optimistic commit | Two committers on one base: one wins, one gets a conflict and can rebase | CAS on the metadata pointer |
| 4 | Expire snapshots | Metadata only (15 → 2 snapshots); files stay | `Transaction::expire_snapshots()` |
| 5 | Puffin data files | A Puffin file with `content = Data`, `file_format = Puffin` is planned like any data file | `DataFileBuilder`, `scan().plan_files()` |
| 6 | Previous design: deletion vectors | A spec-framed `deletion-vector-v1` blob in a Puffin file was attached to its data file by planning, with `content_offset` and `content_size_in_bytes` | `FileScanTask::deletes()` |
| 7 | Tantivy over Puffin blobs | Two segments from two Puffin files open as one index through a read-only `Directory` with an in-memory `meta.json`; `num_docs` = 9,450 as expected | `Index::open(dir)`, `ReloadPolicy::Manual` |
| 8 | Previous design: DV → Tantivy deletes | A `.del` file built from the DV (`write_alive_bitset` through `ManagedDirectory` over `RamDirectory`, for Tantivy's footer) hid deleted docs: 50 deleted ids found 0 times; 50 upserted ids found exactly once. Native `.del` payloads now replace this conversion | `SegmentMeta.deletes` in `meta.json` |
| 9 | Global BM25 | One `Searcher` over all segments; per-file indexes with summed statistics also matched a single index exactly | `Searcher`, `Bm25StatisticsProvider` |
| 10 | Cold reads, W1M sample, 2 segments, no hotcache | Open: 55 range reads, 138 KB. First query: term blocks 20 reads, postings 1, sync search 1, docs 4. Warm repeat: 0 | counted range reads |
| 11 | Hotcache, previous design | The open-time ranges were 50 ranges, 4 KB. Seeding them, a reopen made only 5 reads (2 footers, 2 segment metas, 1 DV) | — |
| 12 | Merge order | Merging a batch's flushed segments does not keep insertion order (7 flushes → 1 segment, ids out of order) | — |

Consequences:
- No external row mapping may rely on doc order (#12). spock maps nothing outside the segment: positions in the native Tantivy alive bitset come from Tantivy doc ids directly.
- The previous spike's DV framing and conversion (#6, #8) are not part of the storage format. `format::deletes` builds, reads and validates complete native Tantivy `.del` files instead.
- `FileIO` has no `list`, so gc and namespace listing go through opendal.
- **Conditional writes in opendal 0.58** (checked in source and against MinIO; the run on real S3 waits for the P2.5 EC2 box):
  - The `s3` service supports `write_with_if_match` (it sends `If-Match` on PUT) and `write_with_if_not_exists`.
  - The PUT's `Metadata` carries the new ETag, and a GET through `op.reader` carries the object's ETag in `Reader::metadata()`: root reads and swaps need no HEAD.
  - A failed condition is `ConditionNotMatch` for 412 and 409 (S3 answers 409 while another write to the key is in flight); spock maps both to `Conflict` on a CAS and `AlreadyExists` on a create.
  - `Store::writer` sets a chunk size of 8 MiB (`MULTIPART_CHUNK_BYTES`) on S3, so a segment goes up as a multipart upload; an object of one part or less is one PUT. The counters count a multipart upload as it is on the wire: initiate, each part and complete are one PUT each (20 MiB is 5 PUTs, the bytes on the parts); a chunked write to the local file system stays one PUT.
  - With `default-features = false` opendal installs no HTTP client: `Store::open` calls `opendal::install_default()` for `s3://` roots. Region and credentials come from the standard AWS chain; `SPOCK_S3_ENDPOINT` overrides the endpoint (MinIO), and buckets are addressed path-style. Each S3 `Store` has its own reqwest client, so its connection pool is not shared across runtimes; a single `Store` used across runtimes would still be exposed, so use a `Store` on one runtime.
  - The `fs` service supports only `if_not_exists`, so spock adds its own local CAS (below).

## Repo layout (root of vrajat/spock)

Layers at the bottom, roles on top. Roles depend on layers, never the reverse.

```
Cargo.toml            features: server (axum), bench
src/
  lib.rs
  storage/
    store.rs          opendal operator, request counting, range/suffix reads, conditional PUT, list, delete
    local_cas.rs      lock file + compare + rename, for fs roots
    iceberg_io.rs     StorageFactory/Storage for iceberg FileIO over Store
  catalog/
    root.rs           root.json read and CAS
    namespace.rs      root URL / namespace / index addressing, delimited listing
    catalog.rs        SpockCatalog: iceberg Catalog impl over root.rs
  format/
    schema.rs         Tantivy schema, legacy analyzer, document type
    analysis.rs       Durable per-field analyzer configuration and custom pipelines
    segment.rs        build a segment; Puffin file with segment meta and hotcache
    puffin.rs         Puffin writer (streaming) and footer reader, shared by segment and delete files
    deletes.rs        native Tantivy .del files, *.del.puffin blobs and their delete-file entries
  table/
    snapshot.rs       append / overwrite / replace snapshot builders
  index/
    directory.rs      SnapshotDirectory: Tantivy Directory over one snapshot
    cache.rs          hotcache, block fetcher in front of the cache
    segment_cache.rs  the Foyer cache (memory tier, optional disk tier)
  query/
    search.rs         query rounds, filters, top k
    get.rs            get by id
    opensearch.rs     OpenSearch query DSL → Tantivy query; request and response types
  ingest/
    batch.rs          JSONL and _bulk parsing, validation
    plan.rs           last-wins plan (pass 1)
  writer.rs
  reader.rs           Reader, View, follow root
  maintainer/
    merge.rs  expire.rs  gc.rs
  server/             feature "server": axum, OpenSearch HTTP
  bench/              feature "bench": phases, reports
  bin/
    spock.rs          CLI
    spock-bench.rs    required-features = ["bench"]
tests/
fixtures/             batches, _bulk twins, OpenSearch requests and responses
docs/
```

## Addressing and object layout

```
<root-url>/                          file:///… or s3://bucket/prefix
  <namespace>/                       [a-z0-9_-]{1,64}
    <index>/                         [a-z0-9_-]{1,64}
      metadata/
        root.json                    {version, metadata_location}; CAS target
        root.json.lock               local fs only
        <uuid>.metadata.json         table metadata, one per commit attempt
        snap-<id>-<uuid>.avro        manifest lists
        <uuid>-m{0,1}.avro           data and delete manifests
      data/
        <uuid>.seg.puffin            one Tantivy segment
        <uuid>.del.puffin            native delete files of one Overwrite
```

- **Namespace:** only a prefix.
  - It gives per-tenant IAM policies, listing, cost reports and bulk delete.
  - List namespaces = delimited LIST of `<root-url>/`. List indexes = delimited LIST of `<root-url>/<ns>/`, keeping entries whose `metadata/root.json` exists (one HEAD each).
- **Addressing:**
  - CLI: `--root <url> --namespace <ns> --index <name>` (env `SPOCK_ROOT`, `SPOCK_NAMESPACE`), or `--index-url <url>` for one index.
  - Library: `Root::open(url)?.namespace(ns)?.index(name)?` → `IndexRef`, which the roles take.
- **Table:** format v3, unpartitioned. Schema `id`, `title`, `body`, `url` (strings) describes the documents; nothing reads segments through it.
- **Table properties:** `spock.format=1`, `spock.analyzer`, `spock.synonyms`, `spock.timestamp-field`, `spock.last-batch-id`. `spock.analyzer` is `default-v1` for the legacy profile or `analyzers-v1:<json>` for a versioned analyzer configuration (see Analysis configuration). `spock.synonyms` is absent for no dictionary or `synonyms-v1:<json>` for a versioned query-time synonym dictionary (see Synonym dictionary). `spock.timestamp-field` is absent for no timestamp contract or the name of the optional document timestamp field (see Timestamp contract).
- A reader refuses a `spock.format` other than `1` (`Unsupported`); a missing one means 1. This POC replaces the delete representation without a migration or dual-format compatibility layer.
- **Snapshot summary:** `spock.batch-id`, `spock.upserts`, `spock.deletes`, `spock.segments`, and the standard totals `added-data-files` (segments this snapshot adds), `total-records` (docs in the live data files, deleted ones included) and `total-delete-files` (live native delete entries).
- **Manifest lists carry no dead manifests:** a snapshot's list leaves out a manifest with no live (Added or Existing) entry. A Replace or reclaim that would rewrite a manifest into all-Deleted entries writes none, and a delete manifest that loses its last native delete entry is dropped the same way. Old snapshots keep their own lists, so expire and gc reachability are unchanged.

### Analysis configuration (`format/analysis.rs`)

`spock.analyzer` records the index's analysis durably:

- `default-v1` is the legacy profile on both fields: `SimpleTokenizer`, `RemoveLongFilter::limit(41)` (keeps tokens up to 40 bytes inclusive) and `LowerCaser`, registered as `spock_default`. Existing indexes keep this exact value and behaviour, including BM25 scores.
- `analyzers-v1:<json>` is the canonical JSON of `AnalyzerConfig`: a `BTreeMap` of named custom definitions and the analyzer name selected for `title` and for `body`. Deterministic map ordering makes the encoding canonical; unknown versions and malformed or invalid configurations are rejected early with `Invalid` naming `spock.analyzer`.
- Built-in analyzer names available without definitions: `default-v1`, and Tantivy's registered `default`, `raw`, `whitespace` and `en_stem`. `default` and `en_stem` match Tantivy exactly (their `RemoveLongFilter::limit(40)` drops a 40-byte token, unlike `default-v1`).
- A custom analyzer is `{"tokenizer": ..., "filters": [...]}`. Tokenizers: `simple` (`SimpleTokenizer`), `whitespace` (`WhitespaceTokenizer`), `raw` (`RawTokenizer`), `regex` (`RegexTokenizer` with a `pattern`), and `ngram` (`NgramTokenizer` with `min_gram`, `max_gram`, `prefix_only`). Ordered filters: `lowercase` (`LowerCaser`), `remove_long` (`RemoveLongFilter::limit(limit)`), `ascii_folding` (`AsciiFoldingFilter`), `stop_words` (a language list from `StopWordFilter::new`), `stop_words_list` (explicit words), `stem` (`Stemmer` for a language), `alpha_num_only` (`AlphaNumOnlyFilter`) and `split_compound_words` (`SplitCompoundWords` with a dictionary). JSON example: `{"title":"default-v1","body":"english","analyzers":{"english":{"tokenizer":{"type":"simple"},"filters":[{"type":"lowercase"},{"type":"stop_words","language":"english"},{"type":"stem","language":"english"}]}}}`.
- Feature gates: stemming and `en_stem` need Tantivy's `stemmer` feature; language stop-word lists need Tantivy's `stopwords` feature. `Cargo.toml` depends on Tantivy with default features enabled (both included). Languages without a Tantivy stop-word list are rejected by validation.
- Construction validates before anything is written or opened: unknown analyzer names, custom names shadowing a preset, names outside `[a-z0-9_-]{1,64}`, invalid regexes, n-gram bounds (`min_gram >= 1`, `min_gram <= max_gram`), `remove_long` limit 0, empty stop-word lists or dictionaries and unsupported stop-word languages fail with `Invalid`. Custom definition names and presets are registered under `spock:<name>` (the legacy profile stays `spock_default`); every open and build site registers all configured analyzers before parsing, writing or token counting.
- `_id` and `attrs` keep tokenizer `raw` and `Basic` indexing with no fieldnorms, so exact ids and attribute filters never use a text analyzer. The schema check also verifies those tokenizers.
- **Immutability and reindexing:** index-time analysis is fixed per index. Changing it requires creating a new index with the desired `--title-analyzer`/`--body-analyzer`/`--analyzer-config` (or library `AnalyzerConfig`) and loading/replaying the corpus into it, then switching readers; a snapshot never mixes postings from two configurations. `Writer::create_index_with` returns `AlreadyExists` for the same configuration and rejects a different one on an existing index. Reading and merging validate every segment meta's schema tokenizers against the persisted configuration, and merge validates all picked heads before downloading, so an altered property or a segment built with another analyzer is refused instead of silently combined. Snapshots of one index all share its immutable analysis.

#### Analysis inspection

`spock::format::analysis::inspect_index(&IndexRef, field, analyzer, input)` and `AnalyzerConfig::inspect` / `AnalyzerConfig::analyze` run the same pipeline that indexing and query construction use (`AnalyzerConfig::analyzer`). The configuration is read from the `spock.analyzer` table property through the catalog head, so an empty index (no snapshots or segments) resolves it as well and no segment is opened. `index_config(&IndexRef)` exposes that metadata read, `AnalyzerConfig::field_analyzer` resolves `title` or `body`, and `AnalyzerConfig::analyze(name, input)` tokenizes with a named preset or custom definition.

The report records what was resolved and the tokens:

- `field`: the field named (`title` or `body`) when resolved from a field; `null` for an explicit analyzer override.
- `analyzer`: the analyzer name used; `tokenizer`: its Tantivy registration name (`spock_default` for `default-v1`, `spock:<name>` for others).
- `source`: `index` when the field's persisted analyzer was used, `override` when an analyzer was named explicitly.
- `stage`: `index_and_query` while the persisted per-field pipeline drives both index-time and query-time analysis; the field is kept so a stage that diverges can be named separately.
- `tokens`: in stream order, each with `text`, `offset_from` and `offset_to` as UTF-8 byte offsets into the input, `position`, and `position_length` (from Tantivy's `Token`). Removed stop words leave gaps in `position`; input with no tokens (or all stop words removed) returns an empty list.

An explicit analyzer override is validated against the index configuration: any built-in preset (`default-v1`, `default`, `raw`, `whitespace`, `en_stem`) or any custom definition declared in the configured `analyzers` map is accepted, even if not assigned to a field; unknown names fail with `Invalid` listing the known names. A field other than `title` or `body` fails with `Invalid` naming the valid fields. Exactly one of field or analyzer must be given.

CLI: `spock analyze <text> --field <title|body>` or `spock analyze <text> --analyzer <name>`; `--json` prints the report above, and the text form prints each token's byte range, position and length. Reproducible example on an empty index (the configuration comes from its metadata, so no load is needed):

```sh
spock --root file:///tmp/spock-analyze --namespace ns --index docs create \
  --title-analyzer default-v1 --body-analyzer en_stem
spock --root file:///tmp/spock-analyze --namespace ns --index docs --json \
  analyze --field title "Running-shoes"
spock --root file:///tmp/spock-analyze --namespace ns --index docs --json \
  analyze --field body "Running-shoes"
```

`title` uses `default-v1` and yields `running` (bytes 0..7) and `shoes` (8..13); `body` uses `en_stem` and yields `run` (0..7) and `shoe` (8..13). Both report positions 0 and 1 with `position_length` 1. The same address flags with `analyze --analyzer en_stem "Running-shoes"` report the same body tokens with `"source":"override"` and `"field":null`. `spock analyze` resolves only the `spock.analyzer` property and, unlike opening a reader, does not check `spock.format`: intended for a metadata-only tool, it can explain an index whose format version this spock refuses to open, and it never opens a segment.

### Synonym dictionary (`format/synonyms.rs`, `query/synonyms.rs`)

`spock.synonyms` records query-time synonym rules durably:

- A missing property is the empty dictionary. `synonyms-v1:<json>` is the canonical JSON of `SynonymConfig`: `rules`, a `BTreeMap` of directional match phrase -> list of alternative phrases, and `groups`, a list of symmetric equivalence groups. `BTreeMap` key order and listed alternative/group order make the encoding deterministic. Unknown versions (`synonyms-v2:...`), malformed JSON, unknown fields and invalid rules are rejected early with `Invalid` naming `spock.synonyms`; a reader that does not know the version refuses the index.
- Rules are stored as text and normalized at query construction by each field's own analyzer (the same tokenization, lowercasing, stop-word filtering and stemming as the postings). Index-time analysis is untouched: no segment or posting changes, and changing the dictionary changes query behaviour without reindexing. On a stemmed field `sneakers -> running shoes` matches a query token `sneaker` and expands to `run` + `shoe`; the match side does not need to be pre-stemmed.
- Validation rejects empty phrases, rules with no alternatives, groups with fewer than two members, repeated members or a member in more than one group (self-referencing or cyclic groups), a rule whose match side or every alternative analyzes to no tokens under the index analyzers, a rule that only expands to itself after analysis, and group members that normalize to the same tokens under an analyzer. An alternative that analyzes to nothing on one field (for example a stop word removed by that field's analyzer) is skipped on that field; it remains usable on a field where it produces tokens.
- `Writer::create_index_with_synonyms(&IndexRef, &AnalyzerConfig, &SynonymConfig)` persists the dictionary at creation; `create_index_with` creates an empty dictionary. `Writer::set_synonyms(&SynonymConfig)` commits a new metadata version with the new property (or removes it for the empty dictionary), leaving segments untouched; an existing reader sees the new rules after `refresh` and a reopened reader sees them at open. Readers validate the property at open and refresh, compile per-field rules in `SnapshotSearcher::with_synonyms`, and expose the resolved configuration through `View::synonyms()`. Creating an existing index with a different synonym dictionary — including a plain `spock create` without `--synonyms` against an index that already has a dictionary — returns `Invalid` naming `spock.synonyms` and directing to `set_synonyms`, mirroring the analyzer-immutability precedent, rather than `AlreadyExists`; only an identical analyzer and dictionary configuration is `AlreadyExists`.
- Native plain text literals on `title`/`body` and DSL `match`, `match_phrase`, `match_phrase_prefix` and `multi_match` share the rules. Rules match the analyzed token sequence with a longest-match, single-pass scan (alternatives are not re-expanded). A matched span is replaced by one alternative path at a time; multi-token alternatives keep their analyzer offsets, and replacing a span shifts following tokens by the span-length difference so phrase adjacency is preserved. Duplicate alternatives are deduplicated against the original and each other.
- Phrase semantics (native text literals/phrases and DSL `match_phrase`/`match_phrase_prefix`) build the union of the original and expanded token paths as `DisjunctionMaxQuery` (tie-breaker 0) over `PhraseQuery`/`TermQuery` paths. Each path uses the analyzer positions (so a stop-word gap stays a gap) and a phrase rejects an intervening word. Each expanded path keeps the query's requested slop (native `~N`, DSL `match_phrase` `slop`) applied independently: slop 0 requires exact adjacency on every path, while slop 1 lets one intervening word appear in the expanded path or the original path and rejects two. A `match` expands slot by slot: each slot's original path and alternatives form a `DisjunctionMaxQuery`; slots are `Should` under `operator: or` and `Must` under `operator: and`, so under AND every slot is required while a slot's alternatives stay optional. Multi-token paths in `match` are `PhraseQuery` units. Scores use the existing primitives: a document matching several alternatives in one slot scores the best alternative (not their sum); across required `match` slots scores sum, and across `or` slots matching multiple slots sums their best slot scores.
- Bounds: at most `MAX_SYNONYM_ALTERNATIVES = 8` alternative paths per matched span and `MAX_SYNONYM_PATHS = 16` paths per phrase/literal; excess paths are dropped deterministically in rule declaration order (directional rules in `BTreeMap` key order, then groups and alternatives in listed order). `prefix`, `terms`, `range`, `term`, native `IN` sets and filters are exact single-term lookups and are not expanded.
- Warming composes: expansion happens during query construction, and the built query reports every original and alternative term through `Query::query_terms`, with positions for every `PhraseQuery` term (single-term paths report no positions). The existing warm plan therefore reads every expanded posting and position before the sync step; no new range-expansion path is added. Native query AST building keeps `QueryParser` for non-literal leaves and non-text fields and mirrors its boolean/boost simplification for expanded text literals.

### Segment file (`*.seg.puffin`)

| Order | Blob type | Content |
|---|---|---|
| 1..n | `spock-tantivy-file-v1`, property `file` | One Tantivy segment file each (`<seg>.term`, `.idx`, `.pos`, `.store`, `.fast`, `.fieldnorm`), Tantivy footer included |
| n+1 | `spock-segment-meta-v1` | JSON `{segment_id, max_doc, schema, index_settings}`; enough to write `meta.json` |
| n+2 | `spock-hotcache-v1` | u32 LE header length, JSON header `[{file, offset, length}]` sorted by file and offset, then the bytes in that order |
| — | Puffin footer | Uncompressed |

- Every blob has `fields: []` and `snapshot-id` / `sequence-number` -1. Footer property `created-by: spock`. spock writes the file itself, as one streaming PUT with segment files copied in 1 MiB chunks; iceberg's `PuffinWriter` needs whole blobs in memory. Iceberg's `PuffinReader` reads the result.

- **Hotcache:** every range that `Index::open`, `reader()` and `searcher()` read, plus `get_async(b"a")` per indexed field, plus all `.fieldnorm` bytes. Opening a field's inverted index reads its whole term-dictionary index; the probe forces that open. Fieldnorms are 1 byte per doc per text field.
- **Data file entry:** `content = Data`, `file_format = Puffin`, `record_count = max_doc`; `split_offsets = [offset of the spock-segment-meta-v1 blob]`, so the first read is exactly the suffix.
- **First read:** one suffix GET of `first_read` bytes (default 1 MiB) gets the footer, meta and hotcache. If they are larger, a second GET reads the rest.

### Native Tantivy delete files (`*.del.puffin`)

- One blob per touched segment, type `spock-tantivy-delete-v1`, properties `referenced-data-file` and `cardinality` (the deleted-document count). The payload is the complete bytes of Tantivy's `<segment>.<opstamp>.del` file, including its footer; there is no Iceberg DV framing or second bitmap encoding.
- **Entry:** `content = PositionDeletes`, `file_format = Puffin`, `referenced_data_file`, `content_offset`, `content_size_in_bytes`, `record_count` = cardinality. These fields retain Iceberg's immutable addressing and Spock's planning information.
- **Not an Iceberg deletion vector:** the custom blob is not `deletion-vector-v1`, despite the `PositionDeletes` entry and Puffin container. External engines must not interpret it as an Iceberg-standard deletion vector; other engines already cannot query Spock's custom Tantivy segment blobs.
- **One delete file per segment per snapshot:** an Overwrite unions new deletes with the current alive set, writes a replacement native `.del` blob for each touched segment, and removes each old entry in the same snapshot. Untouched segments keep their entries, which point into older `*.del.puffin` files.
- One `*.del.puffin` per Overwrite holds the native delete blobs of every segment that Overwrite touches. `format::deletes` builds, reads and validates the payloads; `DeleteRef` records a segment's current delete reference and is exposed as `LiveSegment.delete`.
- Old `deletion-vector-v1` snapshots are not migrated or read; this POC has no backward-compatibility requirement.

## Commit protocol (`catalog/`)

**Root file:** `metadata/root.json` = `{"version": N, "metadata_location": "…/metadata/<uuid>.metadata.json"}`. It is the root of the current snapshot.

**Read root:** GET `root.json` → `Head { pointer, tag }`. The tag is the S3 ETag, or `version` on fs. A new root has `version` 0.

**Commit(base tag, new metadata):**
1. Write the metadata to `metadata/<uuid>.metadata.json`. The name is unique, so no write can collide.
2. CAS `root.json` to `{N+1, new location}`:
   - S3: PUT with `If-Match: <base ETag>`. 412 → `Conflict`.
   - fs: the local CAS below.
3. Winning the CAS is the commit. A loser's metadata file is never referenced, and `gc` removes it.

**Create an index:** write the first metadata, then PUT `root.json` with `If-None-Match: *` (fs: the local CAS with no base, which fails if `root.json` exists). If it exists, the index already exists.

**Local CAS (`storage/local_cas.rs`), for fs roots:**
1. Open `root.json.lock` (create if missing) and take an exclusive `std::fs::File::lock()`. This is `flock(2)` on macOS and Linux; it blocks, and the OS releases it if the process dies.
2. Read `root.json`. If its `version` differs from the base tag → `Conflict`.
3. Write `root.json.tmp-<uuid>`, fsync it, `rename` it over `root.json`, then fsync the directory.
4. Unlock.

- Readers do not lock: `rename` is atomic, so a reader sees either the old or the new root.
- This is correct across processes on one host. It is not for network file systems.

**`SpockCatalog`** implements iceberg's `Catalog` (`load_table`, `create_table`, `update_table`, `table_exists`, `list_tables` via the namespace listing; the rest return `FeatureUnsupported`).
- `update_table` reloads the root and the metadata, checks the commit's requirements against them, applies its updates to a builder from that metadata (not `TableCommit::apply`, which needs `<version>-<uuid>` names), then runs Commit against the root it read.
- So the crate's `Transaction` actions (expire snapshots, set properties) commit through the same CAS, and their built-in retry handles `Conflict` (returned as a retryable `CatalogCommitConflicts`).

**spock snapshots (`table/snapshot.rs`)** are built by hand (spike #2) and committed with Commit:
- Append: keep the base's manifests; add one data manifest (`metadata/<uuid>-m<n>.avro`) with the new segments as `Added`.
- Overwrite(segments, new deletes per segment): for each touched segment, union the new deletes with the current alive set and write a replacement native `.del` file. Write one `*.del.puffin` and one rewritten delete manifest: untouched delete entries `Existing`, replaced entries `Deleted`, union replacements `Added`. Data manifests are reused. A P1.6 rebase calls it again on a new head.
- Replace(merged → the `DeleteRef` each was merged with, segment): refuse with `Stale` if a merged segment is gone or its current `LiveSegment.delete` differs from the reference given. Otherwise rewrite each touched data manifest (kept segments `Existing` with their original sequence numbers and first row ids; merged segments `Deleted`), drop the merged segments' delete entries the same way, and add the merged segment as `Added`.
- Each sets `first_row_id = next_row_id` and `added_rows` = new segment docs. A Replace gives the merged segment's docs fresh row ids: a Tantivy segment cannot hold a `_row_id` column, so lineage is not kept across merges. Nothing in spock reads `_row_id` (identity is `_id`); `next_row_id` grows by the merged doc count per merge.
- `spock.segments` = live data files after the snapshot.

## Writer (`writer.rs`)

1. **Plan (pass 1):** stream the batch, validate every line (FR5), keep `id → (last line, op kind)`; for `_bulk` the line is the action line. Memory: ids only. A batch from stdin is first copied to a temp file, because pass 2 reads it again. Lines longer than `max_line_bytes` (default 16 MiB) fail the batch without being buffered. A `_bulk` `_index` must be a string equal to the target index.
2. **Head:** read root and metadata, then open a view and check that it names the same metadata location (re-read if not); resolve and commit both use this base. Refuse `batch_id ≤ spock.last-batch-id` unless forced (FR8): `Invalid` on the first attempt, `LostRace` (exit 3) after a conflict.
3. **Resolve:** open the head as a view. For each id in the plan, look up `_id` in every segment (`get_async` rounds, ids sorted) → per segment, the doc ids to delete. Skipped when the index is empty.
4. **Build (pass 2):** stream the batch again and add only each id's last upsert to a Tantivy `IndexWriter` in a temp dir (`heap_mib`, default 256, minimum 46, one thread). 16 MiB is reserved for fixed overhead. Half of the rest is Tantivy's indexing arena; the other half caps the estimated bytes of queued docs (2 × text), because Tantivy's queue of up to 10,000 pending docs is outside its own budget, so the build commits when that cap is reached. Indexing uses `NoMergePolicy`; the flushed segments are then merged in rounds of at most 10 until one remains, so merge memory does not grow with the segment count. Finally the build records the hotcache by opening the segment through a recording directory.
5. **Upload:** `data/<uuid>.seg.puffin` (multipart). Write `data/<uuid>.del.puffin` with replacement native `.del` blobs containing the union of old and new deletes.
6. **Commit** an Append (segment, no deletes) or an Overwrite (any deletes, or no segment). A delete-only or empty batch commits an empty Overwrite, which advances `spock.last-batch-id`.
7. **On `Conflict` or `Stale`** (a merge removed a resolved segment): go back to step 2, at most `max_attempts` (32) times, then `Conflict`.
   - If its last batch id is now ≥ ours unless forced, exit with code 3 ("lost race").
   - Otherwise repeat steps 3, 5 (native delete files only) and 6; the new segment is reused.
8. **On any other commit error:** read the root again. If the head's metadata holds this attempt's snapshot id, the commit won (success). If the root did not move, wait `RECHECK_DELAY` (1 s) and read it once more, because a timed-out conditional PUT can land late; if it still has not moved, the error stands. Otherwise go to the conflict step. The merge's Replace commit settles the same way (`table/settle.rs`). Residual case: a PUT that lands after the second read. The writer then reports an error for an applied batch, and a rerun is refused as `Invalid` by the batch id (`--force` skips the check).
9. Files of a failed or lost run are orphans for `gc`.

Memory (FR10, G12): the id map, the index heap, and merge buffers, plus the resolve view's block cache (`resolve_cache_mib`, default 32) and one line of at most `max_line_bytes`. It grows with the batch's distinct ids, not with document sizes or the index size. Test: a whole load peaks at ≤ `heap_mib` + 25% (G12).

## Reader (`reader.rs`, `index/`, `query/`)

**Open a view** of the head or of a snapshot id. Each operation pins one view for its whole run: a CLI run, a library `Reader::open`, or one server refresh.
1. Round 1: GET `root.json`. Round 2: GET the metadata it names. The table's `spock.analyzer` must be `default-v1` or a valid `analyzers-v1:<json>` configuration; another value or none is `Invalid` (see Analysis configuration). `spock.synonyms`, when present, must be a valid `synonyms-v1:<json>` dictionary validated against those analyzers, or `Invalid` naming the property (see Synonym dictionary). `spock.timestamp-field`, when present, must be a valid field name or it is `Invalid` naming the property (see Timestamp contract); an absent property is no contract.
2. Round 3: the manifest list. Round 4: the manifests, in parallel. Read the manifest entries directly, not through `plan_files`, because `FileScanTask` drops `split_offsets` → segment path, size, suffix start, native delete range.
3. Round 5: a range GET per segment from `split_offsets[0]` to the end (`first_read` bytes when absent), and a range GET per native `.del` blob, all in parallel. Cache the immutable delete bytes; do not construct an alive set while opening the reader.
4. `SnapshotDirectory`:
   - `meta.json` lists every segment, with `deletes = {num_deleted_docs, opstamp}` where `LiveSegment.delete` contains a `DeleteRef`;
   - `<seg>.<opstamp>.del` serves the referenced stored bytes directly, without conversion;
   - every other path is a blob range in its segment file.
   - Writes are errors; the lock is a no-op; `watch` is empty.
5. `Index::open(dir)` → reader (`ReloadPolicy::Manual`) → searcher. `Index::open` runs on `spawn_blocking`.
- BM25 statistics (doc count, doc freq, token totals) count docs a native delete file hides until a merge drops them, as in a Tantivy index with deletes. Scores equal one Tantivy index of the same docs with the same deletes. After a merge they equal an index of the live docs only, including when the merged segments had deletes: the merge makes the token totals exact (see Maintainer, merge). One residue: the per-block maximum scores in the postings skip data of such a merged segment use Tantivy's estimated average field length, so a block's bound can be slightly low and block-WAND could in principle skip a doc that belongs in the top k; scores and the matching docs are unaffected, and W1M parity after a merge with delete files is 100% up to ties.

A fresh process's cold start is therefore 5 open rounds + 3 query rounds = 8 rounds (G1, G2). A native query that expands terms against the term dictionary alongside exact terms (a phrase prefix) adds the expansion's dictionary round: 4 query rounds and 9 rounds total; a range without exact terms uses 3 query rounds.

**Query (`query/search.rs`):** `QueryParser` over `title` and `body`, or an OpenSearch DSL query. Filters become `ConstScore(Term(attrs.k = v))` under `Must`. Parser settings and the syntax inventory are in [QUERY-SYNTAX.md](QUERY-SYNTAX.md).
1. Collect the terms. Round 1: `get_async` for each term in each segment.
2. Round 2: `warm_postings` (positions only for phrases). Phrase-prefix and text-range expansions found from the parsed AST stream their matching terms from each segment's term dictionary with `warm_postings_range` and warm the postings (positions for phrase prefixes, up to Tantivy's 50-term cap); this phase is counted as two rounds (dictionary, then postings/positions).
3. Sync `search` with `TopDocs` on `spawn_blocking`, served from cache; a read no warm-up covered blocks on the runtime handle (tests assert the sync step makes no request).
4. Round 3: `doc_async` for the top k.

`SnapshotSearcher::query_with` / `search_with` take `ParserOptions` (conjunction default, field boosts, opt-in regex, field fuzziness); `query` / `search` use the defaults. Exists (`field:*`), regex, fuzzy and JSON range queries are rejected with `Error::Unsupported` naming the syntax because their execution paths cannot be warmed under the no-read contract.

The reader counts rounds with `Counters::count_rounds(n, step)`; a step served wholly from cache counts 0 rounds.

**Get by id (`query/get.rs`):** the same three rounds with `_id`.

**Caches (`index/cache.rs`):**
- Segment and native delete objects are immutable, so cache entries never go stale.
- Hotcache entries stay in memory while their segment is open.
- There are two classes of cached data with independent budgets, each a Foyer hybrid cache (`index/segment_cache.rs`): `segments` (segment blocks and deletion vectors, which live until a merge deletes the segment) and `metadata` (metadata files, manifest lists and manifests, which a later snapshot supersedes). Metadata churn must never evict a segment block, so they do not share a budget. In each, the memory tier is the RAM cache and the optional disk tier is the SSD cache; with no cache directory they run memory-only through the same code. With a directory they use its `segments/` and `metadata/` subdirectories, each with its own marker and block size. The config sizes are the segments cache's; the metadata cache has its own (default 32 MiB memory, 256 MiB disk). Keys are immutable object identities (path plus block, or DV offset and length), and nothing is thrown away because a new snapshot appeared: refresh, prune and dropping a `View` never remove entries, since a snapshot does not rewrite segments. `root.json` is mutable and never cached. `ReaderConfig::cache` holds the memory bytes and the optional directory and disk bytes; clones of a config share one opened cache, so a server with several indexes opens Foyer once. Every other cache was removed: the block cache's own LRU, the file-per-block disk tier and the Moka metadata cache.
- Other reads go through `BlockCache` (`index/cache.rs`), the fetcher in front of Foyer. It keys 16 KiB blocks by (object URL, object size, block). A read looks in Foyer (memory, then disk; a disk hit is promoted to memory), fetches what is missing with coalesced range GETs, and inserts the fetched blocks into Foyer. Deletion vectors are stored in the segments cache and Iceberg metadata (metadata files, manifest lists, manifests) in the metadata cache, both as 64 KiB chunks behind a length record (`root.json` is never cached), and a segment's head is read through the block cache, so after a restart an unchanged snapshot opens with the root GET alone.
- **Disk tier.** Following SlateDB's guide to Foyer: the block size is the disk size over 256 clamped to 1 to 16 MiB (opening scans every disk block, about 80 ms per GiB at 1 MiB), four flushers, a buffer pool of at least 64 MiB and twice a block, a submit queue of four buffer pools, and write on insertion (what a crash loses is untested until a crash test exists). A marker file `spock-cache.json` in each cache directory records the layout version, block size and capacity; a directory written with other values, or with no marker, has Foyer's files wiped on open and starts empty (it is logged). A directory belongs to one process. Changing the block size or capacity therefore wipes the directory: the next start is cold. Foyer numbers inserts and, on restart, stops reading a disk block at the first entry whose number goes down, so inserts are serialized by a mutex (test `concurrent_block_writes_survive_a_restart`); Foyer is pinned to an exact version.
- **Memory beyond `--cache-mib`.** Each disk-backed class allocates its Foyer buffer pool and its submit queue may hold up to four pools more, so a process uses up to `5 x pool` per class on top of the memory tiers: segments 64 MiB pool (320 MiB), metadata `max(2 x block, 16 MiB)` (80 MiB at the default 256 MiB disk). The metadata memory tier (`--cache-metadata-mib`, default 32) is also outside `--cache-mib`. A memory-only cache has no pool or queue. A host sized by `--cache-mib` alone will use more.
- **Counters.** Foyer is built with an in-process mixtrics registry. `CacheStats` has one `ClassStats` per class, `segments` and `metadata`, each with memory hits, disk hits, misses (for segments, blocks read from the store; the segments hits and misses are the reader's own, the metadata ones count whole objects for the shared cache) and the writes Foyer dropped because its queue was full (`storage_queue_channel_overflow`, `storage_queue_buffer_overflow`; counted for the whole shared cache). Dropped writes mean blocks that will be fetched again once they leave memory; they should stay at zero.
- **Coalescing:** a read that misses registers its blocks with the cache and yields once, so the other reads of the same round (the `try_join_all` of a round) register too; then the first to wake takes everything pending for that object and counter scope and plans its GETs (`plan_runs`): adjacent blocks always share a GET, and runs are joined across gaps, smallest gap first, while the gap bytes joined stay within a per-round budget of `max(COALESCE_EXTRA, bytes wanted)` (`COALESCE_EXTRA` = 256 KiB). That is the same as splitting at the largest gaps until the waste fits. Gap blocks are fetched and cached. The budget is a price per GET: a GET costs about as much as 1 MiB of transfer at object-store speeds, so 256 KiB of waste per saved GET is cheap, and tying the budget to the bytes asked for keeps the waste within 2x of what the round needed. A round makes one GET per segment when its runs lie within the budget of each other, and more when they are further apart (term-dictionary blocks of different terms in a large segment, stored docs far apart); then the GETs per round are bounded by the distinct places read, not by the budget. A query makes at least one GET per segment per round (rounds are 3), so G2's 20 GETs holds up to about 3 segments of W1M size (measured p50 GETs 12, 17, 28, 47 at 1, 2, 5, 10 segments; the top-10 stored docs alone take up to 10 GETs, as they lie hundreds of MiB apart), and maintenance keeps segment counts there. On W1M the budget saves little (about 3% of GETs, 15% more bytes) because the runs of a round are MiB apart; it pays on small segments, where a whole file is within the budget. A cancelled read still flushes what it registered.
- **In-flight dedupe:** a block that another read is fetching (same object, same block) is waited for, not fetched again, so concurrent identical cold queries on one reader make the requests of one. The dedupe lives in each `Reader`'s `BlockCache`: readers that share a Foyer cache share its blocks once inserted, but not requests in flight. Fetches run as spawned tasks, so a cancelled reader does not strand the waiters.
- **Parked reads:** a read that registered blocks and is then neither polled nor dropped would leave its blocks unfetched and stall the reads that wait on them. Each pending registration arms a timer (`FLUSH_AFTER`, 50 ms) that flushes it if the normal flush has not; the server also never parks request futures (hyper polls them on the connection task; a disconnect drops them).
- **No blocking I/O on async workers:** the disk lookup happens in an async task after the round has registered, and Foyer writes in the background; `SegmentReader::inverted_index` and posting reads run on `spawn_blocking` (`SnapshotSearcher::open_inverted`, `read_docs`). A synchronous read that a warm-up did not cover looks only in Foyer's memory tier before it blocks on a fetch.
- **Block size.** G2 asks for at most 2 MiB, 20 GETs and 3 rounds per cold query. Before the native-delete replacement, this was measured on a fresh reader per query, 19 queries over the previous-design test fixtures (a 3 x 4,000 wide-vocabulary index with DVs, and 3 x 3,000 docs with deletes), gap 64 KiB:

  | BLOCK | mean GETs | worst GETs | mean bytes | worst bytes | worst rounds |
  |-------|-----------|------------|------------|-------------|--------------|
  | 64 KiB | 6.9 | 12 | 966 KB | 1.79 MB | 3 |
  | 16 KiB | 8.3 | 15 | 551 KB | 885 KB | 3 |
  | 4 KiB | 9.2 | 15 | 380 KB | 643 KB | 3 |

  All three meet G2 on these fixtures. 64 KiB is within 11% of the byte limit, so a larger index would break it. 4 KiB saves little over 16 KiB (the gap merge already joins nearby blocks) and makes four times as many blocks to cache. The choice is 16 KiB: about half the bytes of 64 KiB and 15 GETs at worst. `spock-bench` re-checks it on real data (P2.4b); cache keys include the object size and block number, so changing `BLOCK` leaves old entries unread.

**Per-request counters (`Counters::scope`):** store-wide counters stay (`Store::counters().snapshot()`). For one call's own rounds, requests and bytes (by `Kind`), `Counters::scope(fut)` runs `fut` with its own `Counts` and returns `(output, Counts)`. The scope is a tokio task-local that `Store::record` and `count_rounds` also write to, carried into `spawn_blocking` (`storage::spawn_blocking`) and into the block fetches a request starts. The reader wraps it: `Reader::open_with_counts`, `Reader::search_with_counts`, `Reader::get_with_counts`, and the same two on `View`. Concurrent calls on one reader each see only their own requests, and their counts sum to the store-wide change. Two calls that want the same cold block share one fetch, and it counts for the call that started it. A round counts for a scope when the scope itself made a request in the step. Scopes nest (the inner counts its own requests only).

**Follow root (server, long-lived library use):**
- Every `reload_secs` (default 10), GET `root.json`. If the metadata location changed, open a new view.
- A new view reuses open segments by path; `ArcSwap` swaps views.
- Requests in flight keep their view.
- Queries never read root themselves, so a warm query does no metadata GETs (G3).

## Maintainer (`maintainer/`)

**Merge (`merge.rs`):**
1. Pick segments: default all, when there is more than one segment or more than 10% of docs are deleted. If every picked doc is deleted, the Replace adds no segment (reclaim); its checks and retries are the same.
2. Download the segments into a temp dir, copy each referenced stored `.del` payload unchanged to its Tantivy path, and write a `meta.json`. Deleted counts come from delete metadata or the native alive set; no DV conversion or delete re-encoding occurs.
3. `IndexWriter::merge(ids)` gives one segment without deleted docs. Write it as a Puffin file and upload it.
4. Commit a Replace snapshot.
5. On `Conflict`, re-read the root. Rebuild the Replace on the new head with the same `merged → DeleteRef` map. `Stale` (a merged segment got a new native delete file or is gone) means: discard and start over (bounded retries).

**Expire (`expire.rs`):** `expire_snapshots().expire_older_than_ms(now − older_than).retain_last(n)` through `SpockCatalog` (default 1 h, keep 3). Then delete `reach(before) − reach(after)`.
- `reach` = metadata files in the log, manifest lists, manifests, segment files and `*.del.puffin` files referenced by the snapshots.
- A native delete Puffin file goes only when none of its blobs is referenced.

**gc (`gc.rs`):**
- LIST the index prefix.
- Delete objects not in `reach(kept snapshots)` whose last-modified time is older than `grace` (default 1 h). This covers losers' metadata files and failed writers' segments.
- Never delete `root.json`, `root.json.lock`, or the metadata file the root names. `root.json.tmp-*` files are leftovers and follow the grace rule.

**Reader safety:** a view older than `older_than` may lose files. A server's views live at most `reload_secs` plus its longest request.


**Implementation notes:**
- Merge: rounds of at most 10 within `heap_mib`; the merged doc count must equal the sum of `max_doc` minus deleted docs; with deletes, the token totals are made exact (below). `Stale` deletes the uploaded merged segment first; at most 5 attempts and 32 commits per attempt; any other error leaves the upload to gc.
- Merge token totals (`maintainer::tokens`): when Tantivy merges segments with deleted docs it estimates each field's token total from quantized fieldnorms, which biases BM25's average field length. spock replaces the estimate: before the first round, for each input segment, the exact live total of `title` and `body` is the segment's stored total (exact when the segment itself was built without estimation) minus the tokens of its deleted docs, counted by running the analyzer over the stored `_source` of each deleted doc (work proportional to the deletes, not the segment). Each field is re-analyzed with the analyzer the persisted configuration assigns to it, not one shared analyzer. After a merge that dropped deleted docs, the 8-byte total that opens each field's section of the merged `.idx` file is overwritten with the sum over the merged inputs, and the file's footer checksum is rewritten (temp file and rename). Later rounds, which have no deletes, then sum exact stored totals. A segment merged by an older version keeps its estimate (it is stored in the segment), and no format change is needed: the totals are where Tantivy always put them. Merges without deletes are untouched.
- Expire: when nothing expires the commit has no updates; `SpockCatalog::update` checks the requirements and returns the base table without writing a metadata file or moving the root. The crate caps the metadata log at `write.metadata.previous-versions-max` (default 100); files that drop off the log leave `reach` and are deleted.
- Gc: last-modified comes from the LIST entry (`Store::list`) when the store returns it, else from a HEAD on the unreachable key; a key with neither is kept. On S3, Last-Modified of a multipart object is the time the upload completes, not when it started, and has one-second resolution. `grace` must exceed the longest time from any writer's or merge's upload to its commit: a segment uploaded but not yet committed looks unreachable.

## Concurrency

| Race | Detected by | Outcome |
|---|---|---|
| Writer vs writer | Root CAS | Loser re-reads the root; it re-resolves ids and rewrites native delete files, or exits "lost race" if its batch id is no longer greater |
| Writer vs maintainer, writer loses | Root CAS | Writer re-resolves ids against the merged segment and recommits |
| Maintainer vs writer, maintainer loses | Root CAS | Rebase if only new segments arrived; otherwise redo the merge |
| Expire vs anyone | Root CAS, crate retry in `Transaction::commit` | Re-applied on the new head |
| Reader vs anyone | — | Readers never write; a view's files are immutable until `expire` + `gc` after `older_than` / `grace` |

## Query semantics and OpenSearch subset

**Tantivy schema** (`format/schema.rs`):

| Field | Options | Filled from |
|---|---|---|
| `_id` | `STRING \| STORED` | `id` |
| `title` | `TEXT`, configured analyzer (default legacy `spock_default`: simple, lower case, ≤ 40-byte tokens; not Tantivy's built-in `default`, which drops 40-byte tokens), positions on | `title` |
| `body` | `TEXT`, configured analyzer (may differ from `title`) | `body` |
| `attrs` | JSON, tokenizer `raw`, `Basic`, no fieldnorms (exact) | `url` and every `fields` key |
| `_source` | `STORED` | The document as JSON |
| `<timestamp field>` (optional; field id 5, after `_source`) | `DATE`, fast, not indexed, not stored, `DateTimePrecision::Milliseconds` | The key named by `spock.timestamp-field`, as epoch-millisecond integer; absent when the property is absent |

**Timestamp contract (`spock.timestamp-field`, issue #24):**

- **Property:** `spock.timestamp-field` names one optional document timestamp field. A valid name is non-empty, at most 64 bytes, contains no `.`, and is not reserved by the document or schema (`_id`, `_source`, `attrs`, `body`, `fields`, `id`, `op`, `title`, `url`). Create validates and persists it (`TimestampConfig`; CLI `spock create --timestamp-field <name>`); reader open/refresh and merge validate the persisted value and an invalid one is `Invalid` naming `spock.timestamp-field`. The contract is immutable per index like the analyzers: creating an existing index with a different timestamp field is `Invalid` directing to a new index.
- **Schema:** with the property present, the schema is the five legacy fields plus a sixth, named by the property: a Tantivy `DATE` field added after `_source` (field id 5) with `DateOptions::default().set_fast().set_precision(DateTimePrecision::Milliseconds)` — fast, not indexed and not stored. Existing field ids and searchable fields are unchanged; the field adds no stored bytes, postings or fieldnorms, so BM25 is untouched. Precision is milliseconds: `DateTime::from_timestamp_millis(ms)` stores `ms × 1_000_000` nanoseconds internally and the fast-field writer truncates to the configured precision (the default `Seconds` would drop the millisecond part). `spock info` reports the configured field (or `none`).
- **Ingest:** JSONL upserts and `_bulk` `index`/`create` sources accept the configured name as a top-level key whose value is a non-negative epoch-millisecond integer whose nanosecond value fits a Tantivy `DateTime`: `0..=9_223_372_036_854` (`ms <= MAX_TIMESTAMP_MS = i64::MAX / 1_000_000`), enforced by the shared checked conversion `date_time_from_millis`. The same bound is enforced at every conversion boundary — the range parser and translation and `SpockSchema::document` (so a directly constructed `Request`, `Doc`, or `build_segment` rejects an overflow instead of panicking or wrapping). The key is lifted out of the document: it is never stored in `fields`/`attrs`, and stored `_source` carries it at the top level under the configured name. On a contracted index the configured key is reserved in nested attributes too (JSONL `fields` and a nested `fields` object in a `_bulk` source), with or without a top-level value, so an attribute cannot impersonate the timestamp in `_source`; ingest rejects it with a line-numbered `Error::Batch` naming the field, and the document conversion boundary rejects direct library construction (`SpockSchema::document`, including through `build_segment`) with `Error::Invalid` naming the field. A missing key is accepted and leaves the document with no timestamp value (`_source` omits it; a sorted hit's `sort` is `null`). An invalid value (string, float, bool, negative, above the `9_223_372_036_854` DateTime bound, or an integer above `i64::MAX`) fails the batch with `Error::Batch` naming the field, the reason and the 1-based line number (the JSONL line, or the `_bulk` source line). Without the property the behavior is unchanged: JSONL rejects the extra key as unknown, `_bulk` makes it an ordinary attribute (a nested key stays an ordinary attribute), and no date field exists.
- **Old indexes, no migration:** an index without `spock.timestamp-field` keeps exactly the old five-field schema and all prior behavior; nothing is migrated, no segment is rewritten and an existing index cannot gain the contract in place. A new index created with `spock create --timestamp-field` / `Writer::create_index_with_timestamp` gets the contract and is loaded (or replayed) into that.

**Native query syntax (`QueryParser`, see [QUERY-SYNTAX.md](QUERY-SYNTAX.md)):** default fields `title`/`body`, field scoping, Boolean defaults (OR; `conjunction_by_default` turns them to AND), boosts (`^` and `field_boosts`), exact phrases with slop, phrase prefixes (`"a b"*`, at most 50 expanded terms per segment), term sets (`field:IN [...]`), and text ranges incl. unbounded bounds. Attribute equality literals (`attrs.key:value`), attribute filters and `*` work. Plain text literals and phrases on `title`/`body` also expand the snapshot's query-time synonym dictionary (see Synonym dictionary): the parsed AST is built with synonym-expanded text leaves when any literal matches a rule, mirroring `QueryParser` for everything else. Phrase prefixes, ranges, `IN` sets, attribute literals and fuzzed fields are not synonym-expanded. Exists `field:*`, regex (`allow_regexes`), fuzzy field settings and JSON ranges return `Error::Unsupported`; regex is off by default and fails parsing when not enabled.

**`query/opensearch.rs`:** OpenSearch request → Tantivy `Query`. Used by the server, the CLI (`query --dsl`) and the library. Analysis resolves each field's configured analyzer through the snapshot's tokenizer manager (`tokenizer_for_field`), the same resolution native `QueryParser` queries use; `title` and `body` therefore match with the snapshot's resolved per-field analysis. No per-request analyzer override exists: an `analyzer` key (or any unknown option) is 400 `parsing_exception`. Literal text keeps its case and punctuation into the field analyzer; `_id` and `attrs.<key>` stay raw exact values.

| Clause | Tantivy query |
|---|---|
| `match` on `title`/`body` | Analyzed terms, `Should`; with `operator: and`, `Must`; repeated terms count once. With the snapshot's synonym dictionary each slot is a `DisjunctionMaxQuery` of the original term/path and its alternatives (multi-token paths are `PhraseQuery`); slots stay `Should`/`Must` by operator, so alternatives are optional within a required slot. Zero analyzed terms is `EmptyQuery` (match nothing) unless `zero_terms_query: all` (`AllQuery`). Optional `boost` wraps `BoostQuery` |
| `match_phrase` on `title`/`body` | `PhraseQuery::new_with_offset_and_slop` using analyzed token positions (so stop-word position gaps are preserved); one term is a `TermQuery`; with synonyms a `DisjunctionMaxQuery` of the original and expanded phrase paths, preserving offsets; each expanded path keeps the requested `slop` independently (slop 0 requires exact adjacency on every path, slop 1 allows one intervening word in the expanded or original path); zero terms is `EmptyQuery`; optional `slop`, `boost` |
| `match_phrase_prefix` on `title`/`body` | `PhrasePrefixQuery` over analyzed terms and their positions; the last term expands at most `max_expansions` (default 50, same warm cap) and a single analyzed term is a bounded prefix range query; with synonyms a `DisjunctionMaxQuery` over expanded phrase-prefix paths, each with its own warmed last-term prefix range; zero terms is `EmptyQuery`; optional `boost` |
| `multi_match` | `DisjunctionMaxQuery` (`best_fields`, with `tie_breaker`) or `BooleanQuery` (`most_fields`) over per-field `match` queries for `title`/`body`; uses the same per-field synonym expansion as `match`; `fields` accepts `name^boost`; `operator`, `boost`, `zero_terms_query` as for `match` |
| `prefix` on `title`/`body`/`_id` | `RangeQuery` over `[token, token_end)`; on `title`/`body` the value is analyzed to one token (zero matches nothing, more than one is 400 `illegal_argument_exception`), on `_id` raw; constant score 1 times `boost` |
| `terms` on `title`/`body`/`_id`/`attrs.<key>` | Exact `TermQuery` set (constant score 1 times `boost`; `DisjunctionMaxQuery` of `ConstScoreQuery(1)` so postings are warmed as exact terms with no term-dictionary expansion in the sync step); text/id values analyze to one token each (multiple is 400 `illegal_argument_exception`), `attrs` values are typed like `term`; empty list is `EmptyQuery`; optional sibling `boost` |
| `range` on `title`/`body`/`_id` | `RangeQuery` over `gt`/`gte`/`lt`/`lte` bounds, `"*"` open, text bounds analyzed to one token; `_id` raw; all-unbounded is `EmptyQuery`; constant score 1 times `boost`; `boost` may sit beside or inside the field options |
| `range` on `attrs.<key>` | Rejected with `Error::Unsupported` (501) before any read: JSON ranges need a fast field and `attrs` is not fast |
| `range` on the configured timestamp field | `FastFieldRangeQuery` over the date fast column (never a term dictionary), `gt`/`gte`/`lt`/`lte` bounds as integer epoch milliseconds; `format` optional, and if present must be `"epoch_millis"`; string bounds, other formats and non-integer numbers are 400 `parsing_exception`, values outside `i64` or whose milliseconds cannot be represented as a Tantivy `DateTime` are 400 `illegal_argument_exception`; all-open is `EmptyQuery`; optional `boost`; the field is added to the warm plan's fast fields. On an index without the contract: `Error::Unsupported` (501) naming `spock.timestamp-field`; on a contracted index any other name is 400 `parsing_exception` naming the configured field |
| `prefix` on `attrs.<key>` | Rejected with `Error::Unsupported` (501) before any read: JSON prefix expansion cannot be warmed |
| `query_string` | `SnapshotSearcher::parse_query_string` with default parser options: the native syntax subset of [QUERY-SYNTAX.md](QUERY-SYNTAX.md) — field-scoped `title:`/`body:`/`_id:`/`attrs.<key>:` terms, default fields `title`/`body`, boolean `AND`/`OR`/`NOT`/`+`/`-`, parentheses, phrases with slop, phrase prefixes, boosts, `IN` term sets, text ranges, match-all `*` and query-time synonyms. It shares the native parser's errors and warm-range plan (`RangeWarm`). `analyze_wildcard` is accepted as a bool and is a no-op (the supported subset has no wildcard terms); `default_field` and `fields` are 400 `parsing_exception` |
| `match_all` | `AllQuery` (score 1) |
| `term` on an attribute | `TermQuery` on `attrs.<key>`; inside `filter` wrapped in `ConstScoreQuery`; optional `boost` |
| `term` on `_id` | `TermQuery` on `_id`; optional `boost` |
| `bool` | `BooleanQuery::with_minimum_required_clauses`: `must` → `Must`, `should` → `Should`, `must_not` → `MustNot`, `filter` → `Must(ConstScore(…, 0))`; optional `boost` |
| `exists` | Rejected with `Error::Unsupported` (501): spock's schema has no fast fields; a bare `*` matches every document |
| `fuzziness`/fuzzy options on `match`/`multi_match` (standalone `fuzzy` query is an unknown query, 400 `parsing_exception`) | Rejected with `Error::Unsupported` (501) before any read: term-dictionary expansion cannot be pre-warmed |
| `regexp`, `wildcard` | Rejected with `Error::Unsupported` (501) before any read: expansion cannot be pre-warmed |

- Request: `{"query", "from", "size" (default 10), "_source" (bool), "sort", "docvalue_fields", "fields"}`; no `query` is `match_all`; unknown keys are 400 `parsing_exception`. `from + size` ≤ 1,000 (else 400 `illegal_argument_exception`, as for a negative value). Validation against `spock.timestamp-field` uses the contract carried on `View` from table metadata, so it runs before the empty-hits early return for an index with no snapshot: the same request gets the same 400/501 errors before and after the first load, and valid requests return 200 with empty hits.
  - `sort`: an array of `{"<field>": {"order": "asc"|"desc" (default `asc`, case-insensitive), "unmapped_type": "<string>"}}`. Only the field named by the index's timestamp contract is accepted, and at most one entry (`[]` behaves as no sort; a second entry or another field is 400 `parsing_exception`); `unmapped_type` must be a string and is accepted without effect. On an index without the timestamp contract `sort` is rejected (even `[]`) with 400 `parsing_exception` naming the contract.
  - `docvalue_fields`: an array of field-name strings. `fields`: an array of `{"field": "<field>", "format": "<format>"}` with only those two keys; the format must be `strict_date_optional_time_nanos` or `strict_date_optional_time` (both echo the same RFC3339 UTC millisecond string). Every name must be the configured timestamp field; another field, key, format or type is 400 `parsing_exception`. Both keys require the timestamp contract (an uncontracted index rejects them even when empty).
  - `aggs` / `aggregations`: 400 `parsing_exception` naming issue #25 ("date histograms arrive with issue #25"), before any store read.
  - Clause options: `match` takes a string or `{query, operator, boost, zero_terms_query, fuzziness…}`; `match_phrase` a string or `{query, slop, boost}`; `match_phrase_prefix` a string or `{query, max_expansions, boost}`; `prefix` a string or `{value, boost}`; `terms` a value list with optional sibling `boost`; `range` bounds plus optional `boost`; `term` a bare value or `{value, boost}`. Boosts must be finite and non-negative.
  - `bool` `minimum_should_match`: default is 1 when only `should` clauses decide (no `must` or `filter`), else 0. Accepts an integer or a percentage string: positive integer is a count; negative integer offsets from the clause count; positive percentage is `floor(optional * p / 100)`; negative percentage allows `floor(optional * abs(p) / 100)` to be omitted. A minimum above the number of `should` clauses matches nothing; a minimum of 0 with only `should` clauses still requires one (Tantivy promotes should to required when there is no `must` or `filter`), matching the default. Conditional forms (`"2<75%"`) are 400 `parsing_exception`. A `bool` with only `must_not` clauses matches every other doc with score 0; an empty `bool` matches all with score 1; every `filter` child is wrapped in `ConstScoreQuery(…, 0)`.
  - Zero-token behavior: `match`, `match_phrase`, `match_phrase_prefix` and `prefix` whose analysis yields no tokens match nothing (`EmptyQuery`; native `QueryParser` rejects an all-empty clause with `AllButQueryForbidden`, while the DSL defines the empty query as no match); `match`/`multi_match` can opt into `zero_terms_query: "all"` (`AllQuery`). A text `prefix`/`range`/`terms` value that analyzes to more than one token is 400 `illegal_argument_exception`.
  - Unknown clauses, unknown keys (top level or inside a clause), unsupported fields and wrong types → 400 `parsing_exception`; unparseable values (negative boost/slop, `max_expansions: 0`, multi-token prefix/range/terms value) → 400 `illegal_argument_exception`; parseable but unwarmable forms above → 501 `unsupported_operation_exception` before any store read. The standalone `fuzzy` query clause is not in the subset and remains 400 `parsing_exception` (unknown query); `fuzziness` on `match`/`multi_match` is the explicit 501 fuzzy error. Errors serialize as `{"error": {"root_cause": [{type, reason}], "type", "reason"}, "status"}` (`OsError`, which also maps library errors to a status).
- Response (`Response`, `CountResponse`): `took`, `timed_out`, `_shards`, `hits {total {value, relation: "eq"}, max_score, hits[{_index, _id, _score, _source, fields?, sort?}]}`. `_source` is flattened to `{title, body, url?, ...fields, <timestamp>?}`, which `_bulk` accepts, and left out with `_source: false`. `max_score` is the best score of the whole ranking, not of the page, and is `null` with `size: 0` and for a sorted search. A sorted hit has `_score: null`, `sort: [<epoch_ms>]` (the fast-column value, or `null` when the document has no timestamp), and `max_score` is `null`. Documents without a timestamp sort last in both `asc` and `desc`, matching OpenSearch's default `missing: _last`. `docvalue_fields` or `fields` adds `fields: {"<configured field>": ["YYYY-MM-DDTHH:MM:SS.mmmZ"]}` (RFC3339 UTC with milliseconds, formatted from the fast column; present as `{}` when a hit has no timestamp; absent when neither key was requested). Tie rule: equal timestamps break by ascending `DocAddress` — segment ordinal, then segment-local doc id — for both `asc` and `desc`.
- `hits.total` is exact. The sync step counts every match while it collects the top `from + size` (`Count` next to `TopDocs`, one pass), so a full top needs no second pass; a sorted request collects with `TopDocs::with_limit(k).order_by_fast_field::<DateTime>(field, order)` next to `Count`, so a sorted `size: 0` count stays exact. Only the `size` docs after `from` are loaded (round 3). `_count` parses `{}` or `{"query": …}` and reuses the same translation and execution.
- `Reader::search_dsl(&Request)` and `search_dsl_with_counts` (also on `View`) run the three rounds of any search. Exact terms (including `terms`) and phrase positions are warmed from `Query::query_terms`; text ranges, prefixes and phrase-prefix expansions are carried in the translation's warm plan (the shared `RangeWarm`/`planned_query` helpers in `query/search.rs`) and expanded per segment before the sync step, whose collect makes no store request. Fast fields (a timestamp range's date column, the sort field and the docvalue echo column) are in the same warm plan: the warm phase reads the whole `.fast` file of every segment asynchronously (`SegmentComponent::FastFields`), the same whole-region policy as fieldnorms in the hotcache, so the sync `FastFieldRangeQuery`/`FastFieldReaders` calls make no store request. Rounds keep the existing discipline: a range-only timestamp request warms in 1 round (fast files only); the full Grafana filter takes at most the 3 search rounds (term lookups, postings plus fast file, stored docs; some coalesce); a fully cached step and a warm repeat count 0 requests and 0 rounds. `tests/cold.rs` (`timestamp_fast_column_warms_before_sync_and_repeats_read_nothing`) pins the zero-request sync step and counts on fresh readers. Every unsupported timestamp shape fails in parse or translation before any store read.
- **`server/`** (feature `server`):
  - `spock serve --root <url> --namespace <ns>` binds the server to one namespace, and `/{index}` resolves inside it. Indexes open lazily on first use (concurrent first requests share one open; a name that fails to open is not kept).
  - Routes: `GET /` (name, version number, tagline), `GET|POST /{index}/_search` (empty body is `match_all`), `GET|POST /{index}/_count`, `GET /{index}/_doc/{id}` (`{_index,_id,found,_source}`, or 404 `{_index,_id,found:false}`; `_source` is flattened like `_search`, so it is valid `_bulk` source). Request parameters that the body carries (`q`, `size`, `from`, `sort`, ...) are a 400; others are ignored. The timestamp request keys and clauses go through `POST /{index}/_search` with the same errors; the route set is otherwise unchanged (`_msearch` and `_field_caps` are not served yet — later issues' scope).
  - Errors have the OpenSearch shape and `application/json`: 400 `parsing_exception` / `illegal_argument_exception`, 404 `index_not_found_exception` (unknown index, or a name that is not a valid index name: `..`, `/`, upper case), 404 `no_handler_found_exception`, 405 `method_not_allowed_exception`, others by `OsError`'s mapping.
  - Following: each request pins the view that is current when it starts. The first request after `--refresh-ms` (default 1000, 0 = every request) re-reads `root.json` and moves the index to the new head if it changed; other requests use the current view meanwhile, and a failed check keeps the old view. No lock is held across an await.
  - One pair of Foyer caches serves every index (`--cache-mib` segments memory, `--cache-dir`, `--cache-disk-mib` segments disk, `--cache-metadata-mib` and `--cache-metadata-disk-mib` for the metadata cache; without `--cache-dir` they are memory-only).
  - It never writes.
- **`ingest/batch.rs`** (FR4–FR6): the first line chooses the format. It is `_bulk` if that line is a single `index`, `create`, `delete` or `update` action with an object.
  - **JSONL:** each line is `{"op":"upsert","id","title","body","url"?,"fields"?,"<timestamp>"?}` or `{"op":"delete","id"}`.
    - `id`, `title`, `body` and `url` are strings; `id` is not empty.
    - `fields` is an object of flat values (string, number or bool). Its keys are non-empty, contain no `.`, and are not `url`; on a contracted index the configured timestamp key is reserved there and fails with `Error::Batch` naming the field and line.
    - When the index has `spock.timestamp-field`, the configured top-level key is the timestamp value: a non-negative epoch-millisecond integer in `0..=9_223_372_036_854` (the range parser's DateTime bound). It is not stored in `fields`; `_source` carries it at the top level. A missing key is accepted (no timestamp value); an invalid value fails the batch with `Error::Batch` naming the field, the reason and the line. Without the contract a top-level key stays an unknown-key error.
    - Unknown keys, blank lines and non-object lines are errors.
  - **`_bulk`:** an action line holds `_id` (required, non-empty string) and an optional `_index` (must match the target index; see P1.6); any other key is an error.
    - `index` and `create` take a source line and become `upsert`. In the source, `title`, `body` and `url` are document fields; with a timestamp contract the configured top-level key is the epoch-millisecond timestamp value with the same missing/invalid rule as JSONL (an invalid value reports the source line number); every other key becomes an attribute under the same rules (without a contract the key is an ordinary attribute). On a contracted index the configured key is also rejected inside a nested `fields` object, so the top-level key is the only timestamp representation.
    - `delete` becomes `delete`. `update` is rejected.
  - **Errors:** the first bad line fails the batch with its 1-based number. An op's line is its action line; a missing source line reports action line + 1.
  - An empty batch is valid. Both formats are read through gzip when the name ends in `.gz`.

## CLI and library

| CLI (`spock`) | Library |
|---|---|
| `ls [--namespace <ns>]` | `Root::namespaces()`, `Namespace::indexes()` |
| `create [--title-analyzer <name>] [--body-analyzer <name>] [--analyzer-config <file>] [--synonyms <file>] [--timestamp-field <name>]` | `Writer::create_index(&IndexRef)` (legacy), `Writer::create_index_with(&IndexRef, &AnalyzerConfig)`, `Writer::create_index_with_synonyms(&IndexRef, &AnalyzerConfig, &SynonymConfig)`, or `Writer::create_index_with_timestamp(&IndexRef, &AnalyzerConfig, &SynonymConfig, &TimestampConfig)`; `Writer::set_synonyms(&SynonymConfig)` changes the dictionary on an existing index without reindexing |
| `load --batch <file> --batch-id <n> [--force]` | `Writer::new(&IndexRef, WriterConfig).load(batch)`; the report includes the persisted analyzer configuration |
| `query (<q> [--filter k=v]… [--k n] \| --dsl <file>) [--snapshot <id>]` | `Reader::open(&IndexRef, ReaderConfig)?.search(req)`, or `.search_dsl(&Request)` |
| `get <id>` | `Reader::get(id)` |
| `merge`, `expire`, `gc` | `Merger::new(&IndexRef, MergeConfig).merge()`, `maintainer::expire(&IndexRef, &ExpireConfig)`, `maintainer::gc(&IndexRef, &GcConfig)` |
| `info` | `maintainer::info(&IndexRef)`: snapshots, segments, deleted ratio, bytes by kind over `reach`, the analyzer configuration and `timestamp_field` (`none` when no contract) |
| `serve [--listen <addr>] [--refresh-ms n] [--cache-mib n] [--cache-dir <dir>] [--cache-disk-mib n] [--cache-metadata-mib n] [--cache-metadata-disk-mib n] [--first-read n]` (feature `server`) | `server::router_with(Namespace, ServerConfig)`; listens on 127.0.0.1:9200 by default; needs `--root` and `--namespace`, no index |

Every command takes `--root`, `--namespace` and `--index`, or `--index-url`. `--index` and `--index-url` exclude each other. `ls` lists the namespaces when no namespace is given, else the namespace's indexes. Exit codes: 0 success, 1 error, 2 bad arguments, 3 lost race. `query --dsl` (`-` is stdin) excludes the positional query, `--filter` and `--k`, prints the `_search` response JSON, and exits 2 when the file is not a valid request (`parsing_exception`, or a bad `from`/`size`).

## IO and bench

- **`Store`:**
  - wraps one opendal `Operator` (`fs` or `s3`) for the root URL, counting requests and bytes per operation kind inside its own methods; iceberg's `FileIO` goes through `Store` (`storage/iceberg_io.rs`), so its requests are counted too;
  - offers range reads, suffix reads, conditional PUT, multipart write, delimited list and delete.
  - retries reads (GET, range GET, HEAD, LIST) that fail with a temporary error (429, 503 SlowDown, other 5xx, timeouts) with full-jitter exponential backoff: 5 attempts, base 20 ms, cap 1 s (`RetryPolicy`; env `SPOCK_RETRY_ATTEMPTS`, `SPOCK_RETRY_BASE_MS`, `SPOCK_RETRY_MAX_MS`, or `Store::open_with`). The loop is in `Store`, not opendal's `RetryLayer`, so each attempt counts as a request and `Counts::retries()` counts the repeats. `Retry-After` is not read (opendal does not expose it; the cap bounds waits anyway). Writes, conditional puts (the root CAS), deletes and streaming uploads are not retried: a timed-out conditional put may have succeeded, and repeating it would report `AlreadyExists` or `Conflict` for its own success. `NotFound` is not temporary and passes through unchanged.
- **iceberg I/O:** iceberg's `FileIO` uses a spock `StorageFactory` over the same `Store`, so metadata reads are counted too.
- **`spock-bench`** (feature `bench`; code in `src/bench/`, binary `src/bin/spock-bench.rs`):
  - CLI: `spock-bench --root <url> --namespace <ns> --data <dir> --dataset <name> --phases <list|all> --out <dir> --run <id>`, plus `--queries <file>` and sizing knobs with defaults (`--cold-samples 100`, `--warm-iterations 5`, `--warm-queries 2000`, `--get-samples 50`, `--segment-counts 1,2,5,10`, `--segment-samples 30`, `--parity-queries 200`, `--race-loads 20`, `--race-merge-every 2`, `--race-readers 4`, `--race-seed-docs 1000`, `--heap-mib 256`, `--scale-readers 1,2,4,8,16`, `--scale-secs 60`, `--scale-modes s3,warm`, `--inflight auto`, `--inflight-max 4096`, `--inflight-max-gets 3000000`, `--warm-cache-mib 256`, `--warm-cache-dir <dir>` (none by default) with `--warm-cache-disk-mib` (2048 for the `warm` phase; auto-sized to the warmed working set in scale and inflight warm mode), `--cold-cache-dir <dir>` with `--cold-cache-disk-mib 1024`). `--namespace` defaults to `bench`; `--root`, `--data` and `--out` may come from `SPOCK_ROOT` and `SPOCK_DATA`.
  - Data layout: `<data>/batches/<dataset>/{load,change-1,change-10,tail}.jsonl.gz` (batch lines are what `spock load` accepts; the last line of a change batch is the freshness probe) and `<data>/queries/*.jsonl` with lines `{"category": "...", "q": "...", "top_k": N}`. The query file is `--queries`, else `queries/<dataset>.jsonl`, else the only `.jsonl` file there.
  - Phases, in this order: `load`, `change-1`, `change-10`, `merge`, `cold`, `warm`, `get`, `segments`, `parity`, `race`, `storage`, `scale`, `inflight`. `change-1` needs `load`, `change-10` needs `change-1`, `merge` needs `change-10`, and `cold`, `warm`, `get`, `scale` and `inflight` need `load`; a missing prerequisite file is an error that names it.
  - Indexes in the namespace: `main` (load, change-1 as batch 2, change-10 as batch 3, merge, then `cold`, `warm`, `get`, `scale` and `inflight` on whatever state it is in), `storage`, `parity`, `race` and `seg-<N>`. A phase that owns its index deletes and recreates it, so an interrupted phase starts over; `change-*` and `merge` rebuild `main` (unmeasured) up to the batch before theirs when it is not exactly there, or when a merge has run since.
  - The runner executes each phase as a child process of itself (hidden `--only <phase>`), so peak RSS is per phase. Each phase writes `<out>/<run>/<phase>.json` through a temp file and a rename, only on success. A phase whose file exists prints `skip <phase>: <file> exists`, so a rerun with the same run id resumes.
  - JSON of a phase: `phase`, `run`, `dataset`, `options` (every CLI value), `host` (hostname, os, arch, cpus), `git_commit` (`git rev-parse HEAD` at build time, or `unknown`), `started_at_unix`, `wall_ms`, `peak_rss_bytes` (`getrusage`; includes file-backed pages such as mapped Tantivy files, which the OS can drop), `held_bytes`, `peak_held_bytes` and `held_measure` (memory the process really holds: macOS `phys_footprint` and its lifetime peak from `proc_pid_rusage`; Linux `RssAnon`, peaked by a sampler thread every 20 ms), `metrics` (phase specific, with `n/mean/p50/p90/p99/max` summaries), `io` where the phase has one (`rounds`, `requests` and `bytes` by kind, `bytes_read`, `bytes_written`, from store-wide `Counters::snapshot()` deltas) and `goals`: a list of `{id, value, target, met}` where `met` is `null` for goals that are only measured.
  - `load` measures G7, G10 and G12 (G12 is `peak_held_bytes` against the writer's budget plus 25%; peak RSS is reported beside it); `change-1` and `change-10` G8, G9, G10 and G11 (batch start until a fresh reader sees the probe op: an upsert with the probe's title, or no doc for a delete); `merge` G14 (merge rounds until nothing merges; bytes read and written); `storage` G13 (stored bytes after the 10% batch, after merge, after expire and after gc with grace 0, on its own index).
  - `cold` (G1, G2, G4, and G5 on `file://`) and `get` (G6) run one fresh child process per sample (hidden `spock-bench probe`): it opens the index with empty caches, runs one query or get and prints one JSON line with open and query milliseconds, rounds, and requests and bytes by kind. The open and the query or get each report their own counters (`Reader::open_with_counts`, `search_with_counts`, `get_with_counts`). GET cost is the mean GET, ranged GET and HEAD requests per query (open included) at $0.0004 per 1,000. Queries that the parser rejects are skipped and counted by category.
  - `warm` (G3, and G5 on `file://`) runs one long-lived reader over the queries one at a time, after one unmeasured pass. Its cache is `--warm-cache-mib` of Foyer memory plus a disk tier of `--warm-cache-disk-mib` in `--warm-cache-dir` when given; on S3 the queries' working set is larger than the 256 MiB default (W1M: about 2 GB of blocks for 2,000 queries), so a run for G3 gives a disk tier on local disk, as a long-lived reader on such a box would have. `segments` (G15) loads the corpus split into N batches without merging, and measures cold and warm latency per count.
  - `scale` (G18) asks whether more independent reader processes scale against the same index. It owns no index and never writes `main`. For each mode in `--scale-modes` and each N in `--scale-readers` it spawns N hidden `spock-bench scale-reader` processes, each opening its own `Reader` on `main`; a reader reports ready through a file, the runner then writes an absolute start time (unix ms, a few seconds ahead), and each reader runs queries one at a time in a closed loop from the query file (reader i starts at `i * len / N`) for `--scale-secs`. Mode `s3`: 16 MiB block cache, no disk tier, so nearly every query reads storage. Mode `warm`: `--warm-cache-mib` plus the reader's own disk tier of `--warm-cache-disk-mib`, made by one unmeasured pass of one reader over the queries (its cache is then closed, so the writes are flushed) and copied per reader before each step. A Foyer directory may be open in one process only (it holds one file per partition), so a hard link per reader is unsafe. Without `--warm-cache-disk-mib`, a first pass with 2048 MiB measures the bytes the warmed segments directory occupies on disk (allocated blocks, so holes do not count), and a second pass warms a base whose disk budget is that working set plus 25%, at least 16 MiB; each reader opens its copy with that budget, because Foyer wipes a directory opened with another capacity. With the flag, the budget and the copies are that size. Each step records `warm_copy` (bytes and seconds spent copying the base per reader) and the mode records `warm_base` (budget, bytes used after the pass, whether it was sized to the working set). The memory tier is empty at window start and the disk tier is warm; whether disk-tier reads are served from the OS page cache is not verified. On `s3`, throughput can be bounded by the box's network (m6gd.xlarge: 1.25 Gbps baseline, bursts up to 10 Gbps on credits that 10 x 60 s steps can use up), so compare `bytes_per_s`. Each reader writes its latencies (microseconds, every query), errors (a throttled read is retried by the store and counted as a retry; a query that still fails with HTTP 503 SlowDown after its retries is an error and counted in `throttles`), and its GETs, bytes and retries from the store counters over the window. A step with any retry or throttle has `throttled: true`; its latencies include backoff. The runner merges them per step: queries/s total and per reader (mean, min), latency p50/p90/p99/max over all queries, GETs/s and bytes/s, errors, retries, peak RSS per reader, and box CPU busy fraction over the window (Linux `/proc/stat`, else null); goals `G18.<mode>.n<N>.{qps,p50_ms,p90_ms,p99_ms,gets_per_s,errors}` are all measured, with no target. A reader that exits non-zero or misses the window fails the phase with its stderr; an interrupted phase reruns whole. Readers are processes on one host, so warm throughput is bounded by its CPUs (`host.cpus`).
  - `inflight` (G18) asks how much one reader on one machine can do. It owns no index and never writes `main`. Per mode in `--scale-modes` (same `s3` and `warm` cache settings as `scale`; warm copies one pre-warmed base dir for its one reader) it runs one hidden `scale-reader` process with `--concurrency C`: one `Reader`, C tasks sharing it and its cache, task i walking the query file in a closed loop from `i * len / C`, behind the same start barrier, counters and CPU sampling as `scale`. A query still running at the window end is dropped, not waited for, and the child exits as soon as its result file is written. `--inflight auto` (default) starts at C=1 and doubles until the first of: throughput gained under 10% for 2 steps in a row (`plateau`); errors over 1% of queries (`errors`); p50 over 10x the p50 at C=1 (`latency`); C reaches `--inflight-max` (`cap`, 4096); or, checked before each step, the previous step's GETs/s x `--scale-secs` x 2 exceeds `--inflight-max-gets` (`cost`, 3,000,000: about $1.20 per step at $0.0004 per 1,000; the worst case for a whole s3 sweep is about $2.40, a likely one about $0.45). A comma list (`--inflight 1,4,16`) runs exactly those levels (`list`). Per mode the file records `stop_reason`, the step it was hit at, the peak qps, and at the last step which resource looked saturated (box CPU busy over 85%, bytes/s over 80% of the m6gd.xlarge network baseline or burst, throttles or retries); one progress line per step is printed. Per step: qps, latency percentiles, GETs/s, GETs per query, bytes/s, errors, throttles, retries, peak RSS, CPU busy, cache hits (memory, disk) and fetches, and speedup and efficiency against C=1. In `s3` mode the reader's block cache is 16 MiB + (C - 1) x 1 MiB (16 MiB at C=1, as in `scale`), shared by its concurrent queries, which can hit each other's blocks. Warmed blocks are not pinned, so beyond that budget the sync step re-reads evicted blocks one GET at a time on the blocking pool. Each step records GETs per query and `gets_per_query_vs_c1`; the saturation labels add `cache_thrash` (over 1.5x the C=1 value) and `cache_reuse` (under 0.67x), and the cache counts are reported either way. The bench binary builds its tokio runtime by hand (multi-thread, default workers, `max_blocking_threads` 4160, recorded in the metrics); the HTTP client is reqwest's default, with no per-host connection cap. Goals `G18.inflight.<mode>.c<C>.{qps,p50_ms,p90_ms,p99_ms,gets_per_s,errors}` are measured, with no target. Output is `inflight.json`, separate from `scale.json`. The child raises its open-file limit above 64 in flight.
  - `parity` (G16) loads `load`, then the two change batches, then merges, on its own index; after each stage it compares the top 10 of the 200 queries with an in-memory Tantivy index built with spock's schema and analyzer: all upserts at first, then only the live docs. It reports mean overlap, mean overlap up to ties (a miss that ties the reference's last score), and match-count mismatches; the merge target is 100% up to ties, whether or not the merged segments had deleted docs (their token totals are exact); strict mean overlap is reported beside it, since score ties break by doc id and differ between indexes.
  - `race` (G17) seeds an index with probe docs `race-probe-0..19` (body `spockprobe racegen<g>`), then runs the loads (each rewrites all probes with the next generation) and a merge every few loads while reader tasks query the probes continuously, half on one refreshed reader and half on a fresh reader per query. A result must hold all 20 probes in one generation; errors, incomplete results, generations going backwards and mixed generations are counted, and a final fresh reader must see the last generation.

### EC2 runner

Scripts in `scripts/bench/` run a bench on one spot box and survive its loss. The laptop never touches S3: only the box does, with its instance role, and the laptop AWS profile is used for `ec2` and `ssm get-parameter` calls only.

- **`ec2-run.sh`** (laptop; `--dry-run` prints every aws, ssh and scp command and runs nothing): launches one spot instance (`--instance-market-options MarketType=spot`, never on-demand; Graviton `m6gd.xlarge` and arm64 AMIs by default, `SPOCK_ARCH=x86_64` for x86), or reuses the live one recorded in `~/personal/spock-bench/<run>/state.env`, or, with `SPOCK_HOST`, runs against a box you started (no launch, no relaunch, no ec2 call); waits for SSH; ships `git archive HEAD` by scp and nothing else (the laptop never sends a dataset); starts `box-run.sh` detached on the box (`setsid nohup`, pid and exit-code files), so a laptop disconnect does not stop it; polls; copies the phase files back by scp into `~/personal/spock-bench/<run>/`. If the instance is terminated or SSH stays dead, it launches a new box and resumes the same run id.
- **`box-run.sh`** (box, or local with `SPOCK_BENCH_SYNC=dir:/path`): installs the aws cli, gcc, pkg-config and rustup when missing, builds `spock-bench --release --features bench`, stages the dataset (pulls it from S3; if it is not staged, fetches and converts it on the box, see below), pulls the run's phase files, then runs the phases one at a time (`--phases <one>`), and after each one fsyncs the phase file and copies it to the results prefix. With `SPOCK_RUN_S3_TESTS=1` it also runs `tests/s3.rs` once per run (marker `s3-tests.done`) against `p2-1-test/<run>/`. Local mode uses a `file://` bench root and a directory as the sync target, with no installs and no aws.
- **Dataset fetch (box side):** `scripts/bench/datasets.tsv` records, per dataset, each raw download (URL, size, sha256), the exact `spock-data` commands, the sha256 of every output file, and the bench's query file. When `data/<dataset>/_STAGED` is missing, `box-run.sh` builds `tools/datasets` (release, its own target dir), downloads each raw file under `$SPOCK_WORK/downloads` with `curl -C -` (resumable), checks size and sha256, runs the converter commands into `$SPOCK_WORK/convert/<dataset>`, checks the sha256 of every output (it stops on any mismatch), copies the outputs to `data/<dataset>/` in the sync target, writes `_STAGED` last, and deletes the downloads. Later boxes pull the staged copy. `SPOCK_DOWNLOADS` points at a dir that already holds the raw files (no curl, files kept); the local test uses it. `queries/` is shared by name, so the bench gets `--queries <data>/queries/<bench-queries file>` (W1M `lq-w1m.jsonl`, PMC `pq.jsonl`) unless `SPOCK_BENCH_ARGS` has its own `--queries`. In S3 mode it also passes `--warm-cache-dir $SPOCK_WORK/warm-cache` (instance store) and deletes that dir before each `warm` and `segments` phase, so a measured reader never starts pre-warmed from an earlier attempt; a `--warm-cache-dir` in `SPOCK_BENCH_ARGS` replaces it.
- **`ec2-cleanup.sh`** terminates the run's instance and cancels its spot request from the state file (`--dry-run` supported); it deletes nothing in S3.
- **Resume model:** the unit of progress is a phase file in the results prefix; the bench root (`bench/<run>/` under the S3 base, so the indexes) also lives in S3. A restart on any box pulls the phase files, skips those phases, and runs the rest; an interrupted phase starts over, and an interrupted `change-*` or `merge` rebuilds `main` unmeasured (see `spock-bench`). Spot interruption costs at most the phase in flight.
- **S3 layout under `SPOCK_S3_BASE`** (default: the bench bucket prefix, an IAM path): `data/<dataset>/{batches,queries}/` plus `_STAGED`, `results/<run>/<phase>.json`, `bench/<run>/` (the root), `p2-1-test/<run>/` (S3 tests). With several datasets the run id of each is `<run>-<dataset>`.
- **Work dir:** in S3 mode the work dir is the instance store NVMe (formatted ext4 and mounted by `box-run.sh`) when the box has one, else the root volume. A `file://` bench root in S3 mode (a test setup) is local to the box, so on a new box every phase is rerun instead of pulled.
- **Laptop variables:** `SPOCK_EC2_PROFILE` (required unless `SPOCK_HOST`), `SPOCK_RUN`, `SPOCK_DATASET`, `SPOCK_HOST` (an existing box), `SPOCK_REGION` (`ap-south-1`), `SPOCK_ARCH` (`arm64`, or `x86_64`), `SPOCK_INSTANCE_TYPE` (`m6gd.xlarge`; `m6id.xlarge` for x86_64), `SPOCK_AMI` (default: latest Ubuntu 24.04 of the arch through the SSM public parameter; `SPOCK_AMI_OS=al2023` for Amazon Linux 2023), `SPOCK_INSTANCE_PROFILE` (`iceberg-slate`), `SPOCK_KEY_NAME` and `SPOCK_SSH_KEY`, `SPOCK_SUBNET_ID`, `SPOCK_SG_ID`, `SPOCK_USE_PRIVATE_IP`, `SPOCK_VOLUME_GB`, `SPOCK_STATE_ROOT`, `SPOCK_MAX_LAUNCHES`, `SPOCK_POLL_SECS`. Forwarded to the box: `SPOCK_PHASES`, `SPOCK_S3_BASE`, `SPOCK_BENCH_ARGS`, `SPOCK_RUN_S3_TESTS`, `SPOCK_NAMESPACE`. Box-only: `SPOCK_BENCH_SYNC` (`s3` or `dir:/path`), `SPOCK_BENCH_ROOT`, `SPOCK_WORK`, `SPOCK_SRC`, `SPOCK_SOURCES`, `SPOCK_DOWNLOADS`, `SPOCK_DATA_BIN`, `SPOCK_DATA_TARGET`, `SPOCK_BENCH_BIN`, `SPOCK_INSTALL_DEPS`. Each script lists its variables at the top.
- **Test:** `scripts/bench/test-resume-local.sh` runs `box-run.sh` in local mode on a 2,000-doc dataset that it fetches and converts itself (a generated raw lines file in `SPOCK_DOWNLOADS`, a test sources file with the hashes of a reference converter run; a wrong output or download hash must fail the run), kills it with `kill -9` of the process group inside a phase, restarts it with the same run id and a fresh work dir (as on a new box, whose local disk is lost; the bench root is a `file://` dir), and checks the file set, the skips, byte-identical earlier files, and that the interrupted phase completed.
