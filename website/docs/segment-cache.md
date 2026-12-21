# Segment cache experiment

Cache performance on W1M is pending. The earlier synthetic fixture covered about 3 MB of segments and its query working set fit in RAM. Those runs exercised cache behavior and snapshot correctness. The performance comparison will use the same W1M corpus and query set as the [Spock benchmarks](benchmarks.md).

## How the cache works

```mermaid
flowchart TD
    A["Reader opens or refreshes: GET root.json"] --> B{"Does the root point to the snapshot already open?"}
    B -->|"Same pointer"| C["Keep the open snapshot"]
    B -->|"Changed after a write"| D["Resolve the new snapshot from its metadata, manifests, and deletes"]
    B -->|"No open snapshot"| D
    D --> E["Reuse cached immutable files by identity and fetch misses from MinIO"]
    E --> J["Open new segments and install the snapshot. In-flight queries keep their pinned view"]
    C --> F{"Segment bytes available locally?"}
    J --> F
    F -->|"Yes"| H["Read only the chunks the query needs"]
    F -->|"No"| I["Fetch needed ranges"]
```

When opening a new eligible segment, Spock fetches it once and stores it in 64 KiB chunks. A 2 KiB postings read at offset 70 KiB uses the local chunk covering 64–128 KiB.

## What the W1M run will measure

- On a static index, hold the corpus and query mix fixed while varying segment count and offered QPS. Compare latency, requests, and bytes after warm-up, and report the initial fill separately.
- With writes, compare the time spent on queries and snapshot refreshes at each commit cadence. Track segment growth and verify that new readers see updates and deletes while pinned readers retain their snapshot.
