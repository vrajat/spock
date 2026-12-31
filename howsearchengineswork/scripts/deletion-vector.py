"""Draw how an alive bitset hides a document without rewriting its segment."""

from grid import Grid


grid = Grid(18, "delete C without rewriting the segment")

grid.box(2, 2, 30, 5, "segment 1 · immutable")
grid.text(3, 3, "id doc")
grid.row(3, 4, 28, "0 A Iceberg storage")
grid.row(3, 5, 28, "1 C Storage on local disks ×", state="light")
grid.text(2, 7, "C's bytes and postings stay in segment 1")

grid.box(35, 2, 10, 5, ".del")
grid.text(36, 3, "id alive")
grid.row(36, 4, 8, " 0   1", state="active")
grid.row(36, 5, 8, " 1   0", state="light")

grid.box(48, 2, 10, 5, "visible")
grid.row(49, 4, 8, "A", state="active", align="c")
grid.row(49, 5, 8, "× C", state="light", align="c")
for x in (32, 45):
    grid.arrow((x, 4), (x + 2, 4))

grid.box(2, 9, 56, 7, "query: storage")
grid.panel(4, 11, 14, ("A, C",), "postings")
grid.arrow((18, 12), (21, 12))
grid.panel(22, 11, 16, ("drop C",), "alive bitset", state="light")
grid.arrow((38, 12), (41, 12))
grid.panel(42, 11, 14, ("A",), "result", state="active")

grid.save("deletion-vector")
