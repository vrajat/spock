# Deletes in immutable segments

Deleting or updating a document should not require rewriting its segment. Tantivy illustrates the mechanism: immutable segment files plus a companion delete file.

## Deletes and Updates in Tantivy

Start with A and C in one segment. Document IDs are local to the segment.

| Local ID | Document | Body |
| ---: | --- | --- |
| 0 | A | Iceberg storage |
| 1 | C | Storage on local disks |

Deleting C changes the delete state, not the postings or stored source:

- The original `.idx`, `.pos`, and `.store` files stay unchanged.
- Tantivy writes `<segment-id>.<delete-opstamp>.del` as a new companion.
- Its alive bitset uses `1` for alive and `0` for deleted: `[1, 0]`.

<figure>
  <img src="assets/deletion-vector.png" width="800" height="600" alt="Segment 1 keeps A at local ID 0 and C at local ID 1. Its Tantivy .del companion has alive bits 1 and 0, so C is hidden without changing the segment. For the query storage, postings produce A and C, the alive bitset removes C, and only A remains.">
  <figcaption><strong>Figure 1.</strong> The alive bitset filters C from the query results while its postings remain in the segment.</figcaption>
</figure>

An update combines the same delete with an add. Suppose one batch deletes C and replaces B in S2 with B′ in S3:

| Segment | Documents by local ID | Alive bitset | Visible documents |
| --- | --- | --- | --- |
| S1 | 0: A, 1: C | `[1, 0]` | A |
| S2 | 0: old B | `[0]` | None |
| S3 | 0: B′ | No `.del` | B′ |

The query `iceberg OR storage` can return A and B′, but neither C nor old B. A later delete reads the current `.del`, clears more bits, and writes the next generation with the **same Tantivy serializer**.

## Deletes and Updates in Spock

Spock uses Iceberg to manage segments and their native Tantivy delete files as one consistent unit. Each `spock-tantivy-delete-v1` blob in a `*.del.puffin` object contains one complete `<segment-id>.<delete-opstamp>.del` file, including Tantivy's footer.

```text
Iceberg snapshot
├── segment S1 ── S1.<opstamp>.del in a *.del.puffin blob
├── segment S2 ── S2.<opstamp>.del in a *.del.puffin blob
└── segment S3 ── no delete companion
```

| Layer | Responsibility |
| --- | --- |
| **Tantivy** | Serializes and reads the `.del` payload; excludes deleted documents during search. |
| **Iceberg** | Associates each segment with its delete file through Puffin `PositionDeletes` entries and publishes them through snapshots. |
| **Spock** | Resolves updates and deletes to segment-local IDs, writes companions, and connects Iceberg snapshots to Tantivy readers. |

- **Spock-specific payload:** manifest entries retain the referenced data file, blob range, and deleted-document cardinality for planning. The blobs are not Iceberg-standard `deletion-vector-v1` payloads, and external engines must not interpret them as standard deletion vectors.
- **Atomic visibility:** a new snapshot publishes the deletes and B′ together. An old reader keeps its view while its files are retained.
- **One format:** writer and reader use the same Tantivy `.del` serialization. Readers serve the stored bytes directly; Iceberg does not introduce another bitmap encoding.
- **Replacement:** an Overwrite unions new deletes with the current deleted set, writes replacement per-segment `.del` blobs, and removes the old entries in the same snapshot.
- **[BM25 statistics](bm25.md):** deleted documents can remain in counts and token totals until [merge](merging.md), even though they cannot appear in results.
- **[Merge](merging.md):** copies stored `.del` bytes unchanged into the local Tantivy directory, then writes live-only replacement segments. The next snapshot drops the old segments and delete companions.
- **Expiration and garbage collection:** remove old files later; neither is needed to hide a deleted document.
