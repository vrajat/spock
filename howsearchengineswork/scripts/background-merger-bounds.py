"""Draw the segment-bounds pruning strip for the background-merger lesson."""

from grid import Grid


grid = Grid(16, "date bounds before and after a merge")
for x, month in ((11.5, "January"), (30, "February"), (48.5, "March")):
    grid.text(x, 2, month, align="c", bold=True)

# The query's date filter covers the middle column.
for x in (20.5, 38.5):
    grid.line(((x, 3), (x, 14)), dash=True)
grid.text(30, 5, "February filter", align="c")

grid.panel(2, 4, 18, ("January segment", "× skipped"), state="light")
grid.panel(40, 4, 18, ("March segment", "× skipped"), state="light")
grid.panel(2, 10, 56, ("merged segment, January to March", "✓ opened"), state="active")

grid.save("background-merger-bounds")
