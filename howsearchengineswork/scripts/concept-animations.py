"""Animate phrase positions and the Tantivy components read by a query."""

from grid import Grid, save_animation


def diagram(name, title, headings, columns, rows, stages):
    """Highlight a set of rows per stage. Rows after the last active one can wait."""
    frames = []
    for active, visible, caption in stages:
        grid = Grid(15, title)
        for column, heading in zip(columns, headings):
            grid.text(2 + column, 2, heading, bold=True)
        table = []
        for index, values in enumerate(rows):
            shown = values if index < visible else (values[0], "·", "·")
            table.append((shown, "active" if index in active else "plain"))
        grid.table(3, columns, table)
        grid.caption(caption)
        frames.append(grid)
    save_animation(name, frames, [2600] * (len(frames) - 1) + [4200])


diagram(
    "phrase-positions", 'phrase match · body:"iceberg storage"',
    ("read or check", "segment 1", "segment 2"), (2, 24, 42),
    (
        ("iceberg", "A [0]", "B [0, 1]"),
        ("storage", "A [1], C [0]", "B [2]"),
        ("shared docs", "A", "B"),
        ("adjacent in order", "A: 0 → 1", "B: 1 → 2"),
    ),
    (
        ((0, 1), 2, "Read postings and positions for the two terms."),
        ((2,), 3, "Intersect the lists by document in each segment."),
        ((3,), 4, "Keep A and B: storage follows iceberg by one position."),
    ),
)

diagram(
    "segment-components", "inside a segment · documents A and C",
    ("component", "purpose", "example"), (2, 22, 38),
    (
        ("dictionary", "look up terms", "iceberg, storage"),
        ("postings+positions", "match phrase", "A: 0 → 1"),
        ("field norms", "score (BM25)", "A: 2 body tokens"),
        ("stored fields", "fetch the hit", "Iceberg storage"),
    ),
    (
        ((0, 1), 4, "Read the inverted index to find the phrase in A."),
        ((2,), 4, "Score with field length and collection statistics."),
        ((3,), 4, "Use the hit's local ID to read its stored text."),
    ),
)
