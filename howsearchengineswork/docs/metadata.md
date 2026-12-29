# Metadata for large search indexes

A writer uses metadata to publish changes to a dataset. A reader uses it to find the current version and decide what to read. Start with one Tantivy segment containing events A and B.

## Writers publish changes

One batch adds C and updates B. Tantivy writes B′ and C into a new segment and marks old B deleted in a separate `.del` file. A delete on its own needs only the delete state. Replacing `meta.json` publishes the new segment list and delete state together. [Deletes in immutable segments](deletes.md)

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/metadata-files.png">
    <img src="assets/metadata-files.gif" width="750" height="360" alt="Tantivy starts with segment S1 containing A and B. The writer prepares a .del file for S1 to hide B and writes segment S2 with B′ and C. Replacing meta.json publishes both changes together.">
  </picture>
  <figcaption><strong>Figure 1.</strong> Replacing <code>meta.json</code> publishes the new segment and the companion delete file together.</figcaption>
</figure>

[Ingestion in search engines](ingestion.md) follows this batch to the layout its batch size leaves behind for readers.

## Readers open the current version

On reload, Tantivy reads `meta.json` and opens a reader for each listed segment. The new searcher sees S1, its delete bitset, and S2. A searcher obtained before the reload keeps its earlier view.

## Filters narrow the search

Take a filter for December 15–31. Store `event_date` as a [fast field](segments.md), so Tantivy can look for dates in a column within each segment. The dates for old B and B′ both match. S1’s live-document bitset excludes old B, so the query returns B′. [Query Execution](query-execution.md)

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/metadata-reader.png">
    <img src="assets/metadata-reader.gif" width="750" height="360" alt="For December 15–31, both old B on December 18 and B′ on December 20 match the date. S1’s delete bitset hides old B. A and C fall outside the date range, leaving B′. Starting the filter on December 19 rules out S1 from its date bounds.">
  </picture>
  <figcaption><strong>Figure 2.</strong> The alive bitset excludes old B. A narrower date range lets Tantivy rule out S1.</figcaption>
</figure>

Move the start date to December 19. Tantivy checks both segment readers. S1’s date column ends on December 18, so Tantivy skips its date scan and finds B′ in S2. `meta.json` lists the segments and their delete state. The date bounds are in the segment’s fast field, which Tantivy accesses through the open segment reader. Whether anything can rule a segment out before it is opened depends on what the system records beside its documents, which [Partitioning a search index](partitioning.md) compares.

## How Iceberg manages files

Iceberg describes a version of a table with a **snapshot**. The snapshot points to **manifests** that list its data and delete files. A commit publishes the new snapshot with an atomic change to the table’s metadata pointer. A reader can keep using the snapshot it opened. [Iceberg snapshots](https://iceberg.apache.org/spec/#snapshots)

- **Independent writers.** Writers can prepare files in parallel. If two writers append from the same snapshot, one publishes first and the other can retry its append against the new snapshot. [Iceberg commit retries](https://iceberg.apache.org/spec/#commit-conflict-resolution-and-retry)
- **Pruning before files are opened.** Manifests can record per-file bounds. If a manifest records the date bounds for S1 and S2, a query for December 19–31 can skip opening S1 because its latest date is December 18. [Iceberg scan planning](https://iceberg.apache.org/spec/#scan-planning) The structures a system consults to decide such skips are compared in [Partitioning a search index](partitioning.md).

<figure>
  <img src="assets/metadata-pruning.png" width="750" height="360" alt="The manifest records that S1 spans November 20 through December 18 and S2 spans December 3 through December 20. For a query starting December 19, the storage system skips S1 and opens only S2. Tantivy finds B′ in S2.">
  <figcaption><strong>Figure 3.</strong> Manifest bounds let the storage system skip opening S1 for December 19–31.</figcaption>
</figure>

## Spock uses Iceberg to manage Tantivy segments

Spock stores Tantivy segments in object storage as Iceberg data files. In the example above, a Spock writer would publish S2 and the delete file for old B in the same snapshot. On S3, Spock uses `If-Match` to update the metadata pointer. If another writer commits first, Spock resolves the changes against the new snapshot before retrying. [Spock’s commit protocol](https://spock.vrajat.com/how-it-works/writes/#commit-protocol)

A Spock reader opens the segments and delete files listed in its snapshot and builds the `meta.json` that Tantivy needs. For the date query above, Spock opens S1 and S2 and runs the filter in Tantivy. [Spock’s read path](https://spock.vrajat.com/how-it-works/reads/#reader-rounds)
