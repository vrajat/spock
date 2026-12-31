"""Show how the same Tantivy field analyzer serves indexing and search."""

from grid import Grid


LEFT, RIGHT = 14, 44

grid = Grid(23, "one analyzer for indexing and search")
grid.panel(2, 2, 26, ("Red Running-shoes",), "index document")
grid.panel(32, 2, 26, ('"running shoes"',), "parse phrase")
for x in (LEFT, RIGHT):
    grid.arrow((x, 5), (x, 6.2))
grid.panel(2, 7, 56, ("body analyzer",), state="active")
for x in (LEFT, RIGHT):
    grid.arrow((x, 10), (x, 11.2))
grid.panel(2, 12, 26, ("red@0 run@1 shoe@2",), "write postings")
grid.panel(32, 12, 26, ("run@0 shoe@1",), "build phrase")
for x in (LEFT, RIGHT):
    grid.line(((x, 15), (x, 16), (29, 16)))
grid.arrow((29, 16), (29, 17.2))
grid.panel(2, 18, 56, ("run and shoe are one position apart",),
           "match relative positions", state="active")
grid.save("query-workflow")
