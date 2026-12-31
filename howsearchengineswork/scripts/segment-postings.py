"""Animate the term dictionary and postings read in each segment."""

from grid import Grid, save_animation


LABELS = ("analyze", "find", "read", "match")
CAPTIONS = (
    "Analyze the query into two terms and an OR.",
    "Look up both terms in each segment's dictionary.",
    "Dictionary entries point to postings in the same file.",
    "OR takes the union of live matches within each segment.",
)
SEGMENTS = (
    (2, "segment 1", ("iceberg  A [0]", "storage  A [1], C [0]"), "A, C"),
    (31, "segment 2", ("iceberg  B [0, 1]", "storage  B [2]"), "B"),
)


def render(stage):
    grid = Grid(25, "read postings · iceberg OR storage")
    grid.steps(2, LABELS, stage)

    def state(step):
        return "active" if stage == step else "plain"

    for x, title, postings, docs in SEGMENTS:
        middle = x + 13
        grid.box(x, 4, 27, 12, title)
        grid.panel(x + 1, 6, 25, ("iceberg, storage",), "dictionary", state=state(1))
        if stage >= 2:
            grid.arrow((middle, 9), (middle, 10.2))
        grid.panel(x + 1, 11, 25, postings, "postings", state=state(2), align="l")
        if stage == 3:
            grid.arrow((middle, 16), (middle, 17.2))
        grid.panel(x, 18, 27, (docs if stage == 3 else "",), "live matches", state=state(3))
    grid.caption(CAPTIONS[stage])
    return grid


if __name__ == "__main__":
    save_animation("segment-postings", [render(i) for i in range(4)], [2100, 2100, 2400, 3300])
