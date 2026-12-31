"""Draw how Loki's label index and time window select chunks."""

from grid import Grid


grid = Grid(16, "loki")
grid.panel(2, 6, 22, ("service=checkout", "→ stream"), "Loki's index")
grid.arrow((24, 7.5), (27, 7.5))
grid.box(28, 2, 30, 12, "stream chunks")
grid.panel(30, 3, 27, ("✓ in window: read",), state="active")
grid.panel(30, 6, 27, ("× outside the window",), state="light")
grid.panel(30, 9, 27, ("✓ in window: read", 'line filter |= "timeout"'), state="active")
grid.save("partitioning-loki")
