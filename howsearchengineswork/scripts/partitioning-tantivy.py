"""Draw how a term dictionary rules out a postings read."""

from grid import Grid


grid = Grid(14, "tantivy")
grid.box(17, 2, 41, 9, "opened segment")
grid.panel(22, 4, 18, ("× no entry", "", "✓ entry found"), "term dictionary")
grid.panel(45, 6, 11, ("postings",), state="active")
grid.text(2, 5, "absent term")
grid.arrow((13, 5), (21, 5))
grid.text(2, 7, "timeout", bold=True)
grid.arrow((9, 7), (21, 7))
grid.arrow((40, 7), (44, 7))
grid.caption("No entry for the absent term, so no postings read.")
grid.save("partitioning-tantivy")
