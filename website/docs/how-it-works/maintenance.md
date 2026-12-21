# Maintenance

```mermaid
flowchart LR
    m["spock merge<br/>fewer segments, drops deleted docs,<br/>one Replace snapshot.<br/>A load that commits meanwhile is never lost.<br/>Token totals made exact, so BM25 matches<br/>an index of live documents"]
    e["spock expire<br/>expire snapshots older than an age<br/>(default 1 h), keep newest n (default 3),<br/>delete files no kept snapshot references"]
    g["spock gc<br/>list the prefix, delete unreachable objects<br/>older than a grace period (default 1 h).<br/>Never deletes root.json or the metadata it names"]
    i["spock info<br/>snapshots, segments,<br/>deleted ratio, bytes by kind"]
    m --> e --> g
```

- `grace` must exceed the longest time from a writer's upload to its commit: a segment uploaded but not yet committed looks unreachable.
- A view older than the `expire` age may lose files, so a server's views live at most its refresh interval plus its longest request.
- Segment counts matter: a query makes at least one GET per segment per round, so merge keeps them low.

Merge copies each input's stored `.del` bytes unchanged into its local Tantivy directory before merging; it does not decode and re-encode another delete format.
