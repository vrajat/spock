"""Animate the cursors of a two-term postings intersection."""

from grid import Grid, save_animation


STAGES = (
    ("Start at the first ID in both lists.", (0, 0), False),
    ("A = A, so emit document A.", (0, 0), True),
    ("Move both cursors forward.", (1, 1), True),
    ("The iceberg list ends, so C is not checked.", (1, 1), True),
)


def postings(grid, y, term, docs, cursor, matched, ended):
    grid.box(2, y, 40, 6, term)
    for index, doc in enumerate((*docs, "end")):
        x = 6 + 11 * index
        state = "light" if index < cursor else "plain"
        if index == cursor:
            state = "light" if ended else "active" if matched else "dark"
            grid.arrow((x + 3, y + 0.9), (x + 3, y + 1.2))
        if doc == "end":
            grid.panel(x, y + 2, 7, ("end",), state="dashed")
        else:
            grid.panel(x, y + 2, 7, (doc,), state=state)


def render(stage):
    caption, (iceberg, storage), emitted = STAGES[stage]
    grid = Grid(20, "sorted postings · iceberg AND storage")
    postings(grid, 2, "iceberg · segment 1", "A", iceberg, stage == 1, stage == 3)
    postings(grid, 9, "storage · segment 1", "AC", storage, stage == 1, stage == 3)
    grid.panel(45, 6, 13, ("A" if emitted else "",), "result", h=5,
               state="active" if emitted else "plain")
    grid.text(2, 15, "Advance the cursor with the smaller document ID.")
    grid.text(2, 16, "segment 2: [B] ∩ [B] → B")
    grid.caption(caption)
    return grid


if __name__ == "__main__":
    save_animation("postings-intersection", [render(i) for i in range(4)],
                   [1800, 1900, 1900, 2600])
