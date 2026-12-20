# When does a segment cache pay off?

**Keep it opt-in.** With 35 ms added per MinIO request, reusing a cached 3 MB segment made the first result **23% faster**. Filling the cache took as long as range reads and transferred **4.6× more data**.

## How Spock reads a segment

```mermaid
flowchart TD
    A["New reader: 4 MinIO GETs in this run"] --> B["Root pointer → table metadata → manifest list → one manifest"]
    B --> C{"Eligible for SSD cache?"}
    C -->|"No"| D["Read suffix to open segment"]
    D --> E["Fetch postings and documents by range"]
    C -->|"Yes, empty cache"| F["Fetch whole segment in one GET"]
    F --> G["Split the downloaded file into 64 KiB entries on SSD"]
    G --> H["Read only the local chunks covering the requested bytes"]
    C -->|"Yes, already on SSD"| H
```

For example, a postings read at offsets 70–72 KiB fits in the local 64–128 KiB chunk. With the segment cached, the new reader spent four GETs opening the snapshot and zero fetching segment bytes. A subsequent query on that open snapshot skips the metadata walk.

## Time to first result

<table style="width:100%;table-layout:fixed"><caption>Median index open + first query (ms)</caption><thead><tr><th>Delay per GET</th><th>Range reads</th><th>Empty SSD</th><th>Populated SSD</th></tr></thead><tbody>
<tr><th>0 ms</th><td>23 ms<div aria-hidden="true" style="height:.45rem;width:7.7%;background:#64748b"></div></td><td>90 ms<div aria-hidden="true" style="height:.45rem;width:30.0%;background:#cc7930"></div></td><td>72 ms<div aria-hidden="true" style="height:.45rem;width:24.0%;background:#268575"></div></td></tr>
<tr><th>15 ms</th><td>139 ms<div aria-hidden="true" style="height:.45rem;width:46.3%;background:#64748b"></div></td><td>177 ms<div aria-hidden="true" style="height:.45rem;width:59.0%;background:#cc7930"></div></td><td>141 ms<div aria-hidden="true" style="height:.45rem;width:47.0%;background:#268575"></div></td></tr>
<tr><th>35 ms</th><td>291 ms<div aria-hidden="true" style="height:.45rem;width:97.0%;background:#64748b"></div></td><td>292 ms<div aria-hidden="true" style="height:.45rem;width:97.3%;background:#cc7930"></div></td><td>226 ms<div aria-hidden="true" style="height:.45rem;width:75.3%;background:#268575"></div></td></tr>
</tbody></table>

| For one 3 MB segment | Range reads | Empty SSD | Populated SSD |
|---|---:|---:|---:|
| Mean MinIO GETs (open + query) | 11.1 | 5 | 4 |
| Median transfer | 653 KB | 3,030 KB | 7 KB |

**Size limit matters.** An 18.9 MB segment exceeded the 4 MiB cutoff. Opening the cache added **62 ms** and saved **zero GETs**.

*Local MinIO, development build, 24 fresh processes per configuration. Each opened the index and ran one query. Delays were simulated per HTTP request.*
