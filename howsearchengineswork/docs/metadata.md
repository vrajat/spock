# Metadata for large search indexes

This lesson uses its own A, B, and C, a set of dated events. The index has one segment, S1, with A and B. One batch adds C and replaces B with B'. The writer prepares a new segment, S2, and a `.del` file that hides old B in S1.

| Segment | Event | Date | State after the batch |
| --- | --- | --- | --- |
| S1 | A | Nov 20 | Alive |
| S1 | old B | Dec 18 | Deleted |
| S2 | C | Dec 3 | Alive |
| S2 | B' | Dec 20 | Alive |

If a reader saw S2 without the `.del` file, a search could return both versions of B. The files are ready at different times, but readers have to see them at the same moment. Metadata makes that possible. It also tells a reader which files to open, and sometimes which ones it can skip.

## Publish with one replacement

1. **Write the new files.** S2 and the `.del` file go to storage under new names. No reader looks at them yet.
2. **Write a new list.** In Tantivy the list is `meta.json`. It names every segment and its delete state.
3. **Replace the old list.** This is the commit. A reader that loads `meta.json` gets the old version or the new one.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/metadata-files.png">
    <img src="assets/metadata-files.gif" width="720" height="352" alt="Tantivy starts with segment S1 containing A and B. The writer prepares a .del file for S1 to hide B and writes segment S2 with B′ and C. Replacing meta.json publishes both changes together.">
  </picture>
  <figcaption><strong>Figure 1.</strong> Until <code>meta.json</code> is replaced, readers see A and old B. Afterwards they see A, B', and C.</figcaption>
</figure>

A crash before step 3 leaves unused files behind and the index unchanged.

A reader picks up the change when it reloads. It reads `meta.json`, opens S1 with its delete bits, and opens S2. A searcher created before the reload keeps using the version it started with, so one search never mixes the two.

## Filter by date inside a segment

Search for events from December 15 to 31. If the date is a [fast field](segments.md), each segment stores the dates in a column. Tantivy scans the column and finds old B and B'. The delete bits remove old B, so the search returns B'.

Now start the range on December 19. S1's column runs from November 20 to December 18, so nothing in it can match. Tantivy compares the range with the column's minimum and maximum, and skips the scan.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/metadata-reader.png">
    <img src="assets/metadata-reader.gif" width="720" height="308" alt="For December 15–31, both old B on December 18 and B′ on December 20 match the date. S1’s delete bitset hides old B. A and C fall outside the date range, leaving B′. Starting the filter on December 19 rules out S1 from its date bounds.">
  </picture>
  <figcaption><strong>Figure 2.</strong> For December 15–31, the delete bits hide old B and the search returns B'. If the range starts on December 19, S1's date bounds rule out its scan.</figcaption>
</figure>

Tantivy skipped the scan of S1, but it had already opened S1 to read the bounds. With two segments that hardly matters. With thousands on object storage, that is at least one request per segment to learn that it is not needed.

## Skip a segment before opening it

The reader can avoid opening S1 if the bounds are kept outside S1. Table formats such as Iceberg do this. A commit creates a **snapshot**, which points to **manifests**. A manifest lists data files and can record the minimum and maximum of a column for each one. [Iceberg scan planning](https://iceberg.apache.org/spec/#scan-planning)

<figure>
  <img src="assets/metadata-pruning.png" width="720" height="330" alt="The manifest records that S1 spans November 20 through December 18 and S2 spans December 3 through December 20. For a query starting December 19, the storage system skips S1 and opens only S2. Tantivy finds B′ in S2.">
  <figcaption><strong>Figure 3.</strong> The manifest shows that S1 ends on December 18, so the reader opens only S2.</figcaption>
</figure>

| Where the date bounds are | To rule out S1, the reader | Work saved |
| --- | --- | --- |
| In S1's fast field | Opens S1 and checks the column's bounds | The scan of S1's dates |
| In a manifest | Reads the manifest | Opening S1 at all |

The bounds help only when a segment covers a narrow range. If each segment held events from the whole year, neither check would rule anything out. [Partitioning a search index](partitioning.md) looks at how systems arrange documents so that these checks rule out more.

## When two writers commit

Two writers can start from the same snapshot and prepare their files in parallel. Only one can replace the metadata pointer first. The other finds that the pointer has moved, checks its changes against the new snapshot, and tries again. The segment it built can often be reused, so the retry is cheaper than the original work. [Iceberg commit retries](https://iceberg.apache.org/spec/#commit-conflict-resolution-and-retry)

## Metadata in Spock

Spock stores each Tantivy segment as an Iceberg data file. For the batch above, one snapshot publishes S2 and the `.del` file for S1. On S3 the commit is a conditional write that succeeds only if the pointer has not changed since the writer read it. If another writer got there first, Spock looks up the batch's document IDs again in the new snapshot before retrying, because a document it meant to replace may have moved. [Spock's commit protocol](https://spock.vrajat.com/how-it-works/writes/#commit-protocol)

A reader goes the other way. It reads the snapshot, opens every segment it lists, and builds the `meta.json` that Tantivy expects. Spock does not record date bounds in its manifests, so the December 19 search opens both S1 and S2 and applies the filter inside Tantivy. [Spock's read path](https://spock.vrajat.com/how-it-works/reads/#reader-rounds)
