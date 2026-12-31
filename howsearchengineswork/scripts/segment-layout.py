"""Draw the segment layout."""

from grid import Grid


ROWS = (
    (".fast", "fast field columns"),
    (".fieldnorm", "encoded lengths"),
    (".idx", "local postings"),
    (".pos", "term positions"),
    (".store", "stored documents"),
    (".term", "term dictionary"),
    ("segment metadata", ""),
    ("hotcache", ""),
    ("puffin footer", ""),
)

grid = Grid(26, "one Puffin segment, in byte order")
rows = [(values, "active" if values[0] == "puffin footer" else "plain") for values in ROWS]
grid.table(2, (2, 16), rows, x=7, w=43)

# The footer row points back to every blob before it.
footer = 3 + 2 * 8
grid.line(((50, footer), (54, footer), (54, 3)))
for index in range(8):
    grid.arrow((54, 3 + 2 * index), (50.6, 3 + 2 * index))

# One suffix GET covers the last three rows.
grid.fill(3, 14.5, 2, 6, "dark")

grid.fill(7, 22, 3, 1, "dark")
grid.text(12, 22, "one suffix GET")
grid.arrow((9.5, 23.5), (7.3, 23.5))
grid.text(12, 23.5, "footer locates every blob")
grid.save("segment-layout")
