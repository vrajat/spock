# Maintenance

<figure>
  <img src="../assets/diagrams/maintenance.png" width="720" height="660" alt="Three commands run in order. spock merge leaves fewer segments without deleted documents and makes token totals exact. spock expire removes old snapshots and the files no kept snapshot references. spock gc deletes unreachable objects older than a grace period. spock info stands apart and shows snapshots, segments, deleted ratio, and bytes by kind.">
</figure>

- `grace` must exceed the longest time from a writer's upload to its commit: a segment uploaded but not yet committed looks unreachable.
- A view older than the `expire` age may lose files, so a server's views live at most its refresh interval plus its longest request.
- Segment counts matter: a query makes at least one GET per segment per round, so merge keeps them low.

Merge copies each input's stored `.del` bytes unchanged into its local Tantivy directory before merging; it does not decode and re-encode another delete format.
