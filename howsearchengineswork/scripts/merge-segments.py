"""Draw the segment-merge lesson figure."""

from grid import Grid


grid = Grid(17, "merge three segments into one live-only segment")

# Each input keeps its own local IDs. The title shows its alive bits.
grid.box(2, 2, 30, 4, "S1 · .del [1, 0]")
grid.row(3, 3, 28, "0 A Iceberg storage")
grid.row(3, 4, 28, "1 C Storage on local disks ×", state="light")

grid.box(2, 7, 30, 3, "S2 · .del [0]")
grid.row(3, 8, 28, "0 old B    replaced by B′  ×", state="light")

grid.box(2, 11, 30, 4, "S3 · no .del")
grid.row(3, 12, 28, "0 B′ Iceberg Iceberg storage")
grid.row(3, 13, 28, "     on object stores")

for y in (3.5, 8, 12.5):
    grid.line(((32, y), (35, y)))
grid.line(((35, 3.5), (35, 12.5)))
grid.arrow((35, 8), (38, 8))

# The merge keeps live documents only and numbers them from zero.
grid.box(39, 4, 19, 10, "M · live-only")
grid.row(40, 5, 17, "0 A", state="active")
grid.row(40, 6, 17, "1 B′", state="active")
grid.text(40, 8, "C, old B dropped")
grid.text(40, 9, "space and stats")
grid.text(40, 10, "reclaimed")
grid.text(40, 11, "IDs renumbered")
grid.text(40, 12, "no .del file")

grid.save("merging")
