"""Compile an exact phrase into two complete alternative query paths."""

from grid import Grid


def path(grid, y, title, terms):
    grid.box(2, y, 56, 6, title)
    x = 5
    for position, term in enumerate(terms):
        label = f"{term}({position})"
        if position:
            grid.arrow((x, y + 2.5), (x + 3, y + 2.5))
            x += 4
        grid.panel(x, y + 1, len(label) + 4, (label,), h=4)
        x += len(label) + 4


grid = Grid(18, 'body:"red sneakers"')
path(grid, 2, "path 1 · stemmed phrase", ("red", "sneaker"))
grid.line(((2, 8.5), (57, 8.5)), dash=True)
grid.text(30, 8.5, " OR ", align="c", bold=True, plate=True)
path(grid, 10, "path 2 · expanded phrase", ("red", "run", "shoe"))
grid.save("query-analysis")
