"""Plot cold query requests by segment count for the W1M S3 run."""

import json
from pathlib import Path

from grid import MUTED, RULE, Grid


RESULTS = Path(__file__).resolve().parents[2] / "website" / "data" / "w1m-s3.json"
TOP, BASE, CEILING = 4, 14, 80


def draw_requests(layouts):
    grid = Grid(20, "mean S3 GETs per cold query")
    grid.text(2, 2, "Includes opening the index")

    def y_at(gets):
        return BASE - gets * (BASE - TOP) / CEILING

    for tick in range(20, CEILING + 1, 20):
        grid.line(((6, y_at(tick)), (56, y_at(tick))), color=RULE)
    for tick in range(0, CEILING + 1, 20):
        grid.text(5, y_at(tick), str(tick), align="r", color=MUTED)

    step = 50 / len(layouts)
    for index, layout in enumerate(layouts):
        x = 6.5 + (index + 0.5) * step
        mean = layout["gets_per_query_mean"]
        height = BASE - y_at(mean)
        grid.fill(x - 4, y_at(mean) + 0.5, 8, height)
        grid.text(x, y_at(mean) - 0.6, f"{mean:.1f}", align="c", bold=True, plate=True)
        grid.text(x, BASE + 1.2, str(layout["n"]), align="c")

    grid.line(((6, TOP), (6, BASE), (56, BASE)))
    grid.text(31.5, BASE + 3, "segments before merge", align="c")
    return grid


if __name__ == "__main__":
    layouts = json.loads(RESULTS.read_text())["segments"]
    draw_requests(layouts).save("ingestion")
