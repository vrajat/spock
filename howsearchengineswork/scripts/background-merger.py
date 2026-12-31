"""Draw the background-merger timeline figure."""

from grid import INK, MUTED, RULE, Grid


LEFT, RIGHT = 6, 55
START, END = 35, 120  # minutes after 10:00
DIVERGENCE = 80  # 11:20
COUNT_MAX, PLOT_ROWS = 24, 6


def count_steps(publishes):
    """Add one arrival every five minutes and drop seven at each publish."""
    count, steps = 8, [(START, 8)]
    for minute in range(START + 5, END + 1, 5):
        count += 1
        steps.append((minute, count))
        if minute in publishes:
            count -= 7
            steps.append((minute, count))
    return steps


def x_at(minute):
    return LEFT + (minute - START) * (RIGHT - LEFT) / (END - START)


def diamond(grid, x, y):
    px, py = grid._center(x, y)
    grid.draw.polygon(((px, py - 9), (px + 9, py), (px, py + 9), (px - 9, py)), fill=INK)


def panel(grid, top, heading, takeaway, merges, publishes, divergence):
    grid.text(2, top, heading, bold=True)
    grid.text(58, top, takeaway, align="r")
    base = top + 2 + PLOT_ROWS

    def y_at(count):
        return base - count * PLOT_ROWS / COUNT_MAX

    grid.line(((LEFT, top + 1), (RIGHT, top + 1)), color=RULE)
    for minute in range(START, END + 1, 5):
        diamond(grid, x_at(minute), top + 1)

    for tick in (0, 8, 16, 24):
        grid.line(((LEFT, y_at(tick)), (RIGHT, y_at(tick))), color=RULE)
        grid.text(LEFT - 0.5, y_at(tick), str(tick), align="r", color=MUTED)

    steps = count_steps(publishes)
    path = [(x_at(START), y_at(steps[0][1]))]
    for minute, count in steps[1:]:
        path += [(x_at(minute), path[-1][1]), (x_at(minute), y_at(count))]
    grid.line(path, width=7)
    for (minute, before), (_, after) in zip(steps, steps[1:]):
        if after < before:
            grid.text(x_at(minute), y_at(3.5), f"{before} to {after}", align="r", plate=True)

    for start, end in merges:
        stop = x_at(min(end, END)) + (1.5 if end > END else 0)
        grid.fill(x_at(start) + 0.5, base + 0.9, stop - x_at(start) - 0.15, 0.7)

    grid.line(((x_at(DIVERGENCE), top + 1.5), (x_at(DIVERGENCE), base + 1.6)), dash=True)
    grid.text(x_at(DIVERGENCE) - 0.5, y_at(21.5), divergence, align="r", plate=True)
    return base


grid = Grid(30, "live segments under two merge rates")
grid.text(2, 2, "Eight arrivals per merge group; durations illustrative.")

panel(grid, 4, "fast merges · 30 min each", "two land by 11:50",
      ((40, 70), (80, 110)), (70, 110), "worker starts group 2")
base = panel(grid, 15, "slow merges · 60 min each", "one lands by 11:40",
             ((40, 100), (100, 160)), (100,), "group 2 waits")

axis = base + 2.2
grid.line(((LEFT, axis), (RIGHT, axis)))
for minute in (35, 60, 70, 80, 100, 110, 120):
    grid.line(((x_at(minute), axis), (x_at(minute), axis + 0.25)))
    label = f"{10 + minute // 60}:{minute % 60:02d}"
    grid.text(x_at(minute) + 0.5, axis + 0.9, label, align="c", color=MUTED)

legend = axis + 2.3
diamond(grid, 2.5, legend)
grid.text(4, legend, "publish")
grid.line(((14, legend + 0.2), (15, legend + 0.2), (15, legend - 0.2), (16, legend - 0.2)), width=7)
grid.text(18, legend, "live segments")
grid.fill(34, legend + 0.15, 3, 0.7)
grid.text(38, legend, "merge")
grid.line(((46, legend), (49, legend)), dash=True)
grid.text(51, legend, "11:20")

grid.save("background-merger")
