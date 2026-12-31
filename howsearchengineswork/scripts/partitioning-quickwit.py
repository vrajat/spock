"""Draw how Quickwit's split metadata rules out a split."""

from grid import Grid


grid = Grid(16, "quickwit · query Dec 20")
grid.box(2, 2, 56, 5, "split metadata")
grid.text(4, 3, "split A   Dec 19 00:00 to 23:59")
grid.text(4, 4, "split B   Dec 20 00:00 to 23:59")
grid.text(4, 5, "tags      service")
grid.arrow((43.5, 7), (43.5, 8.2))
grid.panel(2, 9, 27, ("× outside Dec 20",), "split A", state="light")
grid.panel(31, 9, 27, ("✓ open + read",), "split B", state="active")
grid.caption("The searcher reads the metadata before a split opens.")
grid.save("partitioning-quickwit")
