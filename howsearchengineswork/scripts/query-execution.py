"""Animate query analysis, postings, scoring, merging, and fetch."""

from grid import Grid, save_animation


LABELS = ("analyze", "read", "score", "merge", "fetch")


def segments(grid, title, left, right, state="plain"):
    grid.text(2, 8, title)
    for x, name, lines in ((2, "segment 1", left), (31, "segment 2", right)):
        grid.box(x, 9, 27, 4, name)
        for index, value in enumerate(lines):
            grid.row(x + 1, 10 + index, 25, f" {value}", state=state)


def analyze(grid):
    grid.text(2, 8, "Build two OR clauses from the analyzed terms.")
    grid.panel(2, 9, 25, ("body:iceberg",), h=4)
    grid.text(30, 10.5, "OR", align="c", bold=True)
    grid.panel(33, 9, 25, ("body:storage",), h=4)
    return "Each clause names a field and a term."


def read(grid):
    segments(grid, "Read postings and combine matches.",
             ("iceberg → A", "storage → A, C"), ("iceberg → B", "storage → B"))
    return "Matches: A, C in segment 1 and B in segment 2."


def score(grid):
    segments(grid, "Score and collect up to two hits per segment.",
             ("A  0.759", "C  0.134"), ("B  0.677",), "active")
    return "Scores and document references arrive in the same pass."


def merge(grid):
    grid.text(2, 8, "Merge the winners from both segments.")
    grid.box(2, 9, 56, 4, "global top 2")
    grid.row(3, 10, 54, " A  0.759  segment 1", state="active")
    grid.row(3, 11, 54, " B  0.677  segment 2", state="active")
    return "The merged top 2 references are A and B."


def fetch(grid):
    grid.text(2, 8, "Fetch stored text only for the final references.")
    grid.box(2, 9, 56, 4, "stored documents")
    grid.row(3, 10, 54, "A 0.759 Iceberg storage", state="active")
    grid.row(3, 11, 54, "B 0.677 Iceberg Iceberg storage on object stores", state="active")
    return "Postings guided the ranking. Text came after top-k."


STAGES = (analyze, read, score, merge, fetch)


def render(stage):
    grid = Grid(16, "from query text to ranked results")
    grid.steps(2, LABELS, stage)
    grid.panel(2, 4, 56, ("body: iceberg OR storage    k = 2",), "query")
    grid.caption(STAGES[stage](grid))
    return grid


if __name__ == "__main__":
    save_animation("query-execution", [render(i) for i in range(len(STAGES))],
                   [2000, 2200, 2200, 2000, 3000])
