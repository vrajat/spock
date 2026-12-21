# Native Tantivy delete files

## Problem and scope

Spock currently stores Iceberg `deletion-vector-v1` blobs and converts every deletion vector into a Tantivy alive-bitset `.del` file when opening a reader or merging. Replace that stored representation with the native Tantivy `.del` bytes so readers and merges can consume the delete file directly.

The canonical snapshot, writer, reader and maintenance requirements remain in [the PRD](../../docs/PRD.md), [the TRD](../../docs/TRD.md), and [the task list](../../docs/TASKS.md). This change covers the delete-file format and its call sites; it does not change batch resolution, snapshot atomicity, BM25 behavior, merge policy, or object-storage caching.

## Format choice

Each touched segment still has one immutable delete blob in one valid Puffin file per Overwrite. The container is named `data/<uuid>.del.puffin` and each blob contains the complete bytes of a Tantivy `<segment>.<opstamp>.del` file, including Tantivy's file footer.

- Blob type: `spock-tantivy-delete-v1`.
- Blob properties: `referenced-data-file` and `cardinality` (the deleted-document count); `fields` is empty because this is not an Iceberg DV.
- Delete manifest entry: `PositionDeletes`, `Puffin`, `referenced_data_file`, `content_offset`, `content_size_in_bytes`, and `record_count = cardinality`, as before.

The blob is deliberately **not** `deletion-vector-v1`: its payload is Spock/Tantivy-specific and must not be presented as an Iceberg-standard deletion vector. Iceberg's Puffin container and manifest model still provide immutable addressing, snapshot reachability and planning. Other engines already cannot query Spock's custom Tantivy segment blobs; they must not assume these custom delete blobs are standard DVs either.

A raw `.del` object was not chosen because Iceberg has no Tantivy delete-file format enum. Wrapping the exact `.del` bytes keeps the container self-describing and range-addressable without mislabelling a raw bitset as Parquet or Puffin.

The trade-off is density: a Tantivy alive set occupies roughly one bit per segment document plus its footer, whereas a Roaring DV can be much smaller for sparse deletes. This change intentionally buys a simpler, direct Tantivy read/merge path with that extra storage and open traffic. The existing range-read and five-round open structure is unchanged.

## Implementation

1. Replace DV framing/encoding with helpers that build, read and validate native Tantivy `.del` files. Keep Roaring bitmaps only as the writer's in-memory representation of newly resolved deletes.
2. On Overwrite, union new deletes with the existing alive set, write one replacement native delete blob per touched segment, and remove the old delete entry in the same snapshot.
3. Cache immutable `.del` bytes in `Reader` and expose them directly through `SnapshotDirectory`; do not construct alive sets during reader open.
4. During merge, copy the stored `.del` bytes to the local Tantivy directory. Deleted counts come from delete metadata or the native alive set.
5. Replace DV terminology and `.dv.puffin` accounting/reachability with native delete-file terminology. Preserve stale-delete checks for Replace and rebase behavior.
6. Update canonical docs and tests in the same change. This is a POC with no backward-compatibility requirement: old tables are neither migrated nor supported by a dual-format reader, and the existing `spock.format=1` convention is left unchanged.

## Acceptance criteria

- Native `.del` bytes round-trip through the Puffin container and open through Tantivy without conversion.
- Append → Overwrite → Overwrite → Replace preserves one current delete file per touched segment and rejects stale replacements.
- Repeated deletes and upserts preserve the union of deleted doc ids; deleted and replaced documents never appear.
- Reader results and scores match the existing Tantivy reference, and cold-open round counts do not increase.
- Merge materializes stored `.del` files unchanged and drops deleted docs.
- Expire/gc retains every referenced `.del.puffin` and removes unreachable ones; `info` classifies their bytes as deletes.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` pass; feature checks follow the repository `Makefile` where practical.

## Validation notes

Use temporary `file://` indexes and existing fixtures. No cloud benchmark is needed for this format refactor. Record exact commands and any unrun feature suites in `PROGRESS.md`.
