"""Draw the three-step WAND trace for the skip-scoring lesson.

The columns line up by document ID across both postings lists, so a cursor
that moves right is visibly passing the documents it skips.
"""

from grid import Grid


DOCS = (2, 5, 9, 11)
LISTS = (("iceberg", (2, 5, 9)), ("storage", (5, 11)))

# Each panel: title, cursor per list, note per list, skipped doc, annotation.
PANELS = (
    ("1. before the pivot", (2, 5), ("cursor 2, bound 0.8", "cursor 5, bound 0.6"), None,
     ("Before 5, only iceberg can match.", "Its bound, 0.8, is below the cutoff, 1.2.")),
    ("2. document 5 becomes the pivot", (5, 5), ("seeks from 2 to 5", "cursor 5"), 2,
     ("0.8 + 0.6 = 1.4 reaches the cutoff at 5.", "Document 2 is skipped without scoring.")),
    ("3. score the pivot", (5, 5), ("cursor 5", "cursor 5"), None,
     ("Document 5 scores 1.3 and replaces the second hit.", "The cutoff rises to 1.3.")),
)


def draw_panel(grid, top, number, panel):
    title, cursors, notes, skipped, annotation = panel
    grid.text(2, top, title, bold=True)
    for index, ((term, docs), cursor, note) in enumerate(zip(LISTS, cursors, notes)):
        y = top + 1 + 3 * index
        grid.text(2, y + 1, term)
        for column, doc in enumerate(DOCS):
            if doc not in docs:
                continue
            state, label = "plain", str(doc)
            if doc == cursor:
                state = "active" if number == 2 else "dark"
            elif doc == skipped:
                state, label = "light", f"×{doc}"
            grid.panel(11 + 6 * column, y, 6, (label,), state=state)
        grid.text(37, y + 1, note)
    for index, value in enumerate(annotation):
        grid.text(2, top + 7 + index, value)


grid = Grid(37, "WAND at cutoff 1.2 · scores are illustrative")
for number, panel in enumerate(PANELS):
    draw_panel(grid, 2 + 10 * number, number, panel)
    grid.rule(11 + 10 * number)
grid.text(2, 32, "Block-max WAND adds a check at the pivot, using the")
grid.text(2, 33, "bounds of the postings blocks that cover it. Below the")
grid.text(2, 34, "cutoff, it skips past a block boundary.")
grid.save("wand-trace")
