"""Draw the site's diagrams on the character grid shared with the learning site.

howsearchengineswork/UI-DESIGN.md explains the grid and the fill patterns.
Run it with `make docs-diagrams`. Each function writes docs/assets/diagrams/<name>.png.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "howsearchengineswork" / "scripts"))
import grid as grid_module  # noqa: E402
from grid import MUTED, Grid  # noqa: E402

grid_module.ASSETS = ROOT / "website" / "docs" / "assets" / "diagrams"


def chain(grid, y, items, x=2):
    """Draw boxes left to right with arrows between. Items: (width, lines, title, state)."""
    for index, (w, lines, title, state) in enumerate(items):
        grid.panel(x, y, w, lines, title, state=state)
        x += w
        if index < len(items) - 1:
            mid = y + (len(lines) + 1) / 2
            grid.arrow((x, mid), (x + 1.7, mid))
            x += 3


def down(grid, x, y):
    """Arrow from a box whose bottom edge is at y to one that starts at y + 3."""
    grid.arrow((x, y + 0.9), (x, y + 2))


def lanes(grid, left, right, bottom):
    """Draw the two participants of a message exchange."""
    grid.panel(2, 2, 13, (left,))
    grid.panel(43, 2, 15, (right,))
    for x in (8, 50):
        grid.line(((x, 5), (x, bottom)), dash=True, color=MUTED)


def message(grid, y, label, *, reply=False):
    grid.text(29.5, y, label, align="c")
    ends = ((49, y + 1), (9.5, y + 1)) if reply else ((9, y + 1), (48.5, y + 1))
    grid.arrow(*ends, dash=reply)


def architecture():
    grid = Grid(24, "one index: collectors, writer, storage, and readers")
    grid.panel(2, 2, 23, ("POST /_bulk -> buffer",), "collectors")
    grid.arrow((25, 3.5), (27.7, 3.5))
    grid.panel(29, 2, 29, ("spock ingest / spock load",), "writer")
    grid.arrow((43, 5), (43, 7))
    grid.text(41, 5, "PUT segment, delete, and metadata,", align="r")
    grid.text(41, 6, "then swap root.json", align="r")
    grid.box(2, 9, 56, 6, "object storage: one Iceberg table per index")
    grid.panel(4, 11, 13, ("pointer",), "root.json", state="active")
    grid.panel(19, 11, 17, ("and manifests",), "metadata")
    grid.panel(38, 11, 18, ("and delete files",), "segments")
    for x, name in ((2, "CLI"), (21, "library"), (40, "spock serve")):
        grid.arrow((x + 8.5, 15), (x + 8.5, 17))
        grid.text(x + 10, 16, "GETs")
        grid.panel(x, 18, 18, (name,), "reader")
    grid.caption("Segment and delete files are immutable.")
    grid.save("architecture")


def ingestion():
    grid = Grid(9, "from log stream to searchable")
    chain(grid, 2, (
        (11, ("_bulk ->", "buffer"), "stream", "plain"),
        (14, ("builds a", "segment"), "spock ingest", "plain"),
        (13, ("swap", "root.json"), "commit", "active"),
        (9, ("see", "logs"), "readers", "plain"),
    ))
    grid.text(24, 6, "seconds", align="c")
    grid.text(58, 6, "about 0.2 s later", align="r")
    grid.save("ingestion")


def cost_sources():
    grid = Grid(19, "what S3 charges for")
    rows = (
        (2, "data at rest", "segments, metadata", "storage", "per GB-month"),
        (6, "a batch", "written or merged", "writes", "PUT requests"),
        (10, "a query", "misses the cache", "reads", "GET requests"),
    )
    for y, cause, detail, meter, unit in rows:
        grid.panel(2, y, 22, (detail,), cause)
        grid.arrow((24, y + 1), (25.7, y + 1))
        grid.panel(27, y, 17, (unit,), meter)
        grid.arrow((44, y + 1), (46.7, y + 1))
    grid.panel(48, 2, 10, ("S3", "bill"), h=11, state="active")
    grid.panel(2, 14, 22, ("no queries",), "idle time", state="dashed")
    grid.arrow((24, 15), (25.7, 15), dash=True)
    grid.text(28, 15, "nothing to pay, nothing runs")
    grid.save("cost-sources")


def reader_scaling():
    grid = Grid(15, "readers share only storage")
    for y, name in ((2, "reader 1"), (6, "reader 2"), (10, "reader N")):
        grid.panel(2, y, 17, ("own cache",), name)
        grid.arrow((19, y + 1), (24, y + 1))
    grid.box(26, 2, 32, 11, "object storage")
    grid.panel(28, 4, 28, ("one small pointer",), "root.json", state="active")
    grid.panel(28, 8, 28, ("immutable, never rewritten",), "metadata, segments, .del")
    grid.save("reader-scaling")


def readers_during_writes():
    grid = Grid(9, "readers during writes")
    chain(grid, 2, (
        (11, ("20 loads", "10 merges"), "writer", "plain"),
        (11, ("one index", "on S3"), "storage", "plain"),
        (15, ("4 tasks", "1,494 queries"), "readers", "plain"),
        (10, ("0 errors", "0 mixed"), "result", "active"),
    ))
    grid.caption("No query returned a mix of two versions.")
    grid.save("readers-during-writes")


def segment_growth():
    grid = Grid(12, "what each batch adds to a cold query")
    chain(grid, 2, (
        (15, ("every 15 min",), "one batch", "plain"),
        (15, ("+1 segment",), "index", "plain"),
        (20, ("+6 GETs",), "cold query", "plain"),
    ))
    chain(grid, 6, (
        (15, ("96 batches",), "one day", "plain"),
        (15, ("+96 segments",), "index", "plain"),
        (20, ("about 570 GETs",), "cold query", "active"),
    ))
    grid.caption("570 GETs cost about $0.23 per 1,000 cold queries.")
    grid.save("segment-growth")


def partition_pruning():
    grid = Grid(13, "pruning by partition")
    grid.panel(2, 4, 18, ("day=2026-12-18",), "query")
    grid.arrow((20, 5), (21.7, 5))
    grid.panel(23, 4, 17, ("reads manifests",), "planning")
    grid.arrow((40, 5), (41, 5), (41, 3), (42.7, 3))
    grid.arrow((40, 5), (41, 5), (41, 8), (42.7, 8))
    grid.panel(44, 2, 14, ("✓ 2026-12-18",), "segments", state="active")
    grid.panel(44, 7, 14, ("× others",), "segments", state="light")
    grid.caption("Segments for other days are skipped with no GETs.")
    grid.save("partition-pruning")


def write_path():
    grid = Grid(25, "write path")
    chain(grid, 2, (
        (12, ("batch file",), "input", "plain"),
        (16, ("last line wins",), "plan: validate", "plain"),
        (21, ("in current segments",), "resolve ids", "plain"),
    ))
    grid.line(((44, 5), (44, 6), (13, 6)))
    for x in (13, 38):
        grid.arrow((x, 6), (x, 7.7))
        grid.line(((x, 12), (x, 13)))
    grid.panel(2, 9, 23, ("one Puffin segment",), "build")
    grid.panel(28, 9, 21, ("replaced + deleted",), "native .del files")
    grid.line(((13, 13), (38, 13)))
    grid.arrow((32.5, 13), (32.5, 14.7))
    grid.panel(19, 16, 28, ("manifests, then a snapshot",), "write metadata")
    down(grid, 32.5, 18)
    grid.panel(24, 21, 18, ("swap root.json",), "commit", state="active")
    grid.arrow((23, 22), (18.3, 22))
    grid.text(19, 21, "won")
    grid.panel(2, 21, 15, ("✓ published",))
    grid.arrow((42, 22), (54, 22), (54, 5.3))
    grid.text(43, 21, "lost: retry")
    grid.save("write-path")


def commit_protocol():
    grid = Grid(29, "commit protocol")
    lanes(grid, "writer", "storage", 27)
    message(grid, 6, "GET root.json (version N, ETag)")
    message(grid, 9, "PUT segment and native .del files")
    message(grid, 12, "PUT metadata/uuid.metadata.json")
    message(grid, 15, "PUT root.json, N+1, If-Match: ETag")
    grid.box(4, 18, 52, 4, "if the condition holds")
    message(grid, 19, "✓ 200: committed", reply=True)
    grid.box(4, 23, 52, 4, "if another writer moved the root")
    message(grid, 24, "× 412: conflict, re-read and retry", reply=True)
    grid.save("commit-protocol")


def root_swap():
    grid = Grid(21, "root.json on each store")
    columns = (
        (2, "S3", (
            ("PUT root.json", "If-None-Match: *"),
            ("PUT root.json", "If-Match: ETag", "412 or 409 is a conflict"),
            ("GET root.json",),
        )),
        (31, "local disk", (
            ("swap with no base,", "fails if the file exists"),
            ("lock root.json.lock,", "compare version,", "write temp, fsync,", "rename, fsync dir"),
            ("read root.json;", "rename is atomic, no lock"),
        )),
    )
    for x, store, cells in columns:
        grid.text(x + 1, 2, store, bold=True)
        for y, h, title, lines in zip((4, 9, 16), (4, 6, 4), ("create", "swap", "read"), cells):
            grid.panel(x, y - 1, 27, lines, title, h=h)
    grid.save("root-swap")


def write_races():
    grid = Grid(22, "who wins a race")
    rows = (
        (2, "writer vs writer", ("Loser re-resolves ids and", "rewrites delete files, or exits",
                                 "lost race (code 3) if its batch", "id is no longer greater.")),
        (9, "writer vs merge", ("Loser of the swap rebases.", "A merge redoes its work if a",
                                "merged segment got a new .del.")),
        (15, "reader vs anyone", ("Readers never write. A view's", "files are immutable until expire",
                                  "and gc run.")),
    )
    for y, race, lines in rows:
        mid = y + (len(lines) + 1) / 2
        grid.panel(2, mid - 1, 19, (race,))
        grid.arrow((21, mid), (22.7, mid))
        grid.panel(24, y, 34, lines, align="l")
    grid.save("write-races")


def reader_rounds():
    grid = Grid(32, "requests of a fresh reader")
    lanes(grid, "reader", "storage", 28)
    grid.box(4, 6, 52, 14, "open: 5 rounds")
    message(grid, 7, "1 root.json")
    message(grid, 9, "2 metadata file it names")
    message(grid, 11, "3 manifest list")
    message(grid, 13, "4 manifests, in parallel")
    grid.text(29.5, 15, "5 per segment, one range GET each:", align="c")
    grid.text(29.5, 16, "suffix (footer, meta, hotcache)", align="c")
    message(grid, 17, "and .del blobs, in parallel")
    grid.box(4, 21, 52, 8, "query: 3 rounds")
    message(grid, 22, "1 term blocks, each term and segment")
    message(grid, 24, "2 postings, positions for phrases")
    message(grid, 26, "3 stored documents of the top k")
    grid.caption("The search itself runs on cached blocks, no requests.")
    grid.save("reader-rounds")


def table_files():
    grid = Grid(24, "how a reader finds the files")
    rows = (
        (2, "root.json", "active", ("names the current metadata;", "winning its swap is the commit")),
        (7, "table metadata", "plain", ("one per commit attempt",)),
        (12, "snapshot", "plain", ("one batch, merge, or expire;", "readers pin one")),
    )
    for y, name, state, notes in rows:
        grid.panel(2, y, 22, (name,), state=state)
        for index, note in enumerate(notes):
            grid.text(26, y + 1 + index - (len(notes) - 1) / 2, note)
        if y < 12:
            down(grid, 12.5, y + 2)
    grid.arrow((12.5, 14.9), (12.5, 16.7))
    grid.arrow((12.5, 15.5), (44.5, 15.5), (44.5, 16.7))
    grid.panel(2, 18, 27, ("one Tantivy segment as", "one Iceberg data file"), "*.seg.puffin")
    grid.panel(31, 18, 27, ("complete native .del", "per touched segment"), "*.del.puffin")
    grid.save("table-files")


def segment_file():
    grid = Grid(12, "*.seg.puffin, in byte order")
    parts = (
        (2, 20, (".term .idx .pos", ".store .fast", ".fieldnorm")),
        (21, 13, ("segment", "meta")),
        (33, 13, ("hotcache",)),
        (45, 13, ("Puffin", "footer")),
    )
    for x, w, lines in parts:
        grid.panel(x, 2, w, lines, h=5)
    for x0, x1, label in ((2, 20, "Tantivy files"), (22, 57, "read by one suffix GET at open")):
        grid.line(((x0, 7.5), (x0, 8), (x1, 8), (x1, 7.5)))
        grid.text((x0 + x1 + 1) / 2, 9, label, align="c")
    grid.save("segment-file")


def cache_paths():
    grid = Grid(21, "what each cache holds")
    grid.panel(2, 2, 12, ("reader",), h=16)
    grid.panel(48, 2, 10, ("S3",), h=16)
    caches = (
        (2, "segments cache", ("blocks and .del files", "memory tier", "disk tier (optional)")),
        (8, "metadata cache", ("metadata, manifests", "memory tier", "disk tier (optional)")),
    )
    for y, name, lines in caches:
        grid.arrow((14, y + 2), (17.7, y + 2))
        grid.panel(19, y, 24, lines, name)
        grid.arrow((43, y + 2), (46.7, y + 2))
        grid.text(43, y + 1, "miss")
    grid.text(30.5, 14, "root.json, every refresh", align="c")
    grid.arrow((14, 15), (46.7, 15))
    grid.caption("Segment misses are range GETs. root.json is not cached.")
    grid.save("cache-paths")


def cache_refresh():
    grid = Grid(33, "refreshing a view")
    grid.panel(15, 2, 30, ("GET root.json",), "open or refresh")
    down(grid, 29.5, 4)
    grid.panel(15, 7, 30, ("same snapshot as open view?",))
    for x in (11.5, 41.5):
        grid.arrow((29.5, 10), (29.5, 11), (x, 11), (x, 12))
    grid.text(13, 10, "yes")
    grid.text(38, 10, "no")
    grid.panel(2, 13, 20, ("keep the", "open view"))
    grid.panel(26, 13, 32, ("read the new metadata,", "manifest list, and manifests:", "metadata cache first"))
    down(grid, 41.5, 17)
    grid.panel(26, 20, 32, ("reuse segments already open,", "open only the new ones"))
    down(grid, 41.5, 23)
    grid.panel(26, 26, 32, ("swap in the new view;", "queries in flight finish", "on their own view"), state="active")
    grid.save("cache-refresh")


def block_read():
    grid = Grid(28, "reading a 16 KiB block")
    grid.panel(2, 2, 25, ("read of one block",), "query")
    grid.panel(2, 7, 25, ("memory tier",))
    grid.panel(2, 12, 25, ("disk tier (optional)",))
    grid.panel(2, 17, 25, ("coalesce with the", "round's other reads"))
    grid.panel(2, 23, 25, ("range GET on S3",))
    for y in (4, 9, 14, 20):
        down(grid, 14, y)
    grid.text(16, 10.5, "miss")
    grid.text(16, 15.5, "miss")
    grid.panel(46, 7, 12, ("✓ served",), h=19, state="active")
    for y, label in ((8, "hit"), (13, "hit"), (24, "")):
        grid.arrow((27, y), (44.7, y))
        grid.text(29, y - 1, label)
    grid.save("block-read")


def maintenance():
    grid = Grid(30, "maintenance commands")
    grid.panel(2, 2, 56, (
        "Fewer segments, without deleted docs. One Replace",
        "snapshot. A load that commits meanwhile is never lost.",
        "Token totals become exact, so BM25 matches an index",
        "of live documents."), "spock merge", align="l")
    down(grid, 29.5, 7)
    grid.panel(2, 10, 56, (
        "Expire snapshots older than an age (default 1 h), keep",
        "the newest n (default 3), and delete files that no",
        "kept snapshot references."), "spock expire", align="l")
    down(grid, 29.5, 14)
    grid.panel(2, 17, 56, (
        "List the prefix and delete unreachable objects older",
        "than a grace period (default 1 h). Never deletes",
        "root.json or the metadata it names."), "spock gc", align="l")
    grid.panel(2, 24, 56, (
        "Show snapshots, segments, deleted ratio, and bytes",
        "by kind."), "spock info", align="l")
    grid.save("maintenance")


def write_targets():
    """Wall times and limits of goals G7 to G9, from docs/benchmarks/index.md."""
    grid = Grid(13, "wall time on S3 as % of the goal's limit")
    left, full = 16, 35
    grid.text(left + full, 2, "limit", align="c")
    for y, label, seconds, limit in ((4, "load 1M docs", 95.2, 300), (6, "1% batch", 2.1, 120), (8, "10% batch", 19.0, 300)):
        share = seconds / limit
        grid.text(left - 1, y, label, align="r")
        grid.fill(left, y + 0.1, full * share, 0.8)
        grid.text(left + full * share + 1, y, f"{share:.1%}")
    grid.line(((left - 0.5, 3), (left - 0.5, 9)))
    grid.line(((left + full - 0.5, 3), (left + full - 0.5, 9)), dash=True)
    grid.caption("Every batch finished in under a third of its limit.")
    grid.save("write-targets")


if __name__ == "__main__":
    for draw in (
        architecture, ingestion, cost_sources, reader_scaling, readers_during_writes,
        segment_growth, partition_pruning, write_path, commit_protocol, root_swap,
        write_races, reader_rounds, table_files, segment_file, cache_paths,
        cache_refresh, block_read, maintenance, write_targets,
    ):
        draw()
