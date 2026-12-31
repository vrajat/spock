# Deletes in immutable segments

Segment 1, or S1, holds A, `Iceberg storage`, and C, `Storage on local disks`. A query for `storage` matches both. Delete C, and the same query should return only A. But segment files never change, so the postings list for `storage` still contains C.

The engine leaves C where it is and writes a small file that says to ignore it.

## Hide a document with a bitset

1. **Find the document.** Look up C's ID in the index. It is local ID 1 in S1.
2. **Write the delete state.** Tantivy writes a new `.del` file next to the segment. It holds one bit per document, `1` for alive and `0` for deleted. For S1 that is `[1, 0]`.
3. **Check the bit during search.** The postings still produce A and C. The searcher drops C because its bit is `0`.

<figure>
  <img src="assets/deletion-vector.png" width="720" height="396" alt="Segment 1 keeps A at local ID 0 and C at local ID 1. Its Tantivy .del companion has alive bits 1 and 0, so C is hidden without changing the segment. For the query storage, postings produce A and C, the alive bitset removes C, and only A remains.">
  <figcaption><strong>Figure 1.</strong> The postings still list C. The alive bitset removes it before the results are collected.</figcaption>
</figure>

Deleting C wrote a few bytes. The dictionary, postings, positions, and stored text of S1 are the same files as before. If A is deleted next, the writer reads the current bits, clears one more, and writes a new `.del` file with `[0, 0]`.

## An update is a delete and an add

Now suppose B is in segment S2, and one batch deletes C and replaces B with a new version, B'. The old version cannot be edited in place either. The batch hides old B and writes B' to a new segment, S3.

| Segment | Documents by local ID | Alive bits | A search can return |
| --- | --- | --- | --- |
| S1 | 0: A, 1: C | `[1, 0]` | A |
| S2 | 0: old B | `[0]` | Nothing |
| S3 | 0: B' | No `.del` file | B' |

The new bits and the new segment have to become visible together. If S3 appeared first, a search could return both versions of B. If the delete appeared first, a search could return neither. [Metadata for large search indexes](metadata.md) shows how one metadata change publishes both.

## What a hidden document still costs

| | After the delete | After a merge |
| --- | --- | --- |
| Search results | C is gone | C is gone |
| Postings and stored text | Still in S1, and queries still read past them | Removed |
| [BM25](bm25.md) statistics | C can still count toward document totals and average length | Counts live documents only |

S2 now has nothing to return. Tantivy leaves a segment like that out of the list when it commits the delete. Spock keeps it until a merge, which is why the table shows it.

A few deletes cost little. If half the documents in a segment are deleted, queries walk postings for documents they will throw away, and scores use counts that are out of date. [Merging segments](merging.md) rewrites the live documents and drops the rest.

## Deletes and updates in Spock

Spock keeps Tantivy's `.del` file as it is and uses Iceberg to connect it to the right segment.

```text
Iceberg snapshot
├── S1 ── S1.<opstamp>.del, bits [1, 0]
├── S2 ── S2.<opstamp>.del, bits [0]
└── S3 ── no deletes
```

Each `.del` file is stored as a blob inside a `*.del.puffin` object. The Iceberg manifest records which segment the blob belongs to, where it starts, and how many documents it deletes. A commit publishes S3 and both `.del` files in one snapshot. A reader on the old snapshot still sees C and old B until it refreshes.

When a later batch deletes more of S1, Spock combines the new deletes with the existing ones and replaces the `.del` entry in the same commit, so a segment has at most one. Other Iceberg engines cannot apply these deletes, because the payload is Tantivy's format and not a standard Iceberg deletion vector. [Spock's write path](https://spock.vrajat.com/how-it-works/writes/)
