"""Draw the background-merger segment inventory figure."""

from grid import PAPER, Grid


SMALL_X = (15, 20, 25, 30, 35, 40, 45, 50)


def inventory(grid, y, small, state="plain"):
    grid.panel(2, y, 12, ("2 GB", "2M docs"))
    for x in SMALL_X[:small]:
        grid.panel(x, y, 5, ("50K",), h=4)
        if state == "active":  # fill to the border, since the label fills the box
            grid.fill(x + 0.5, y + 0.5, 4, 3)
            grid.text(x + 1, y + 1.5, "50K", bold=True, color=PAPER)


def bracket(grid, left, right, y, label):
    grid.line(((left, y - 0.4), (left, y), (right, y), (right, y - 0.4)))
    grid.text((left + right + 1) / 2, y + 1, label, align="c", bold=True)


grid = Grid(27, "choosing merge inputs")

grid.text(2, 2, "10:35", bold=True)
grid.text(15, 2, "each small segment: 50 MB, 50K docs")
inventory(grid, 3, 7)
grid.rule(8)

grid.text(2, 9, "10:40, 50K arrival", bold=True)
grid.fill(43, 9, 2, 1)
grid.text(46, 9, "merge inputs")
inventory(grid, 10, 8, "active")
grid.text(2, 14, "✓ merge the eight: 400 MB of inputs, 2 segments", bold=True)
grid.text(2, 15, "× merge all nine: 2.4 GB of inputs, 1 segment")
grid.rule(16)

grid.text(2, 17, "10:40, 90K arrival", bold=True)
grid.text(58, 17, "× no eligible merge", align="r")
inventory(grid, 18, 7)
grid.panel(51, 18, 7, ("90K",), h=4, state="dark")
bracket(grid, 15, 49, 22, "7 of 8")
bracket(grid, 51, 57, 22, "1 of 8")
grid.text(2, 24.5, "90K starts a group. Below 54K starts another.")

grid.save("background-merger-inventory")
