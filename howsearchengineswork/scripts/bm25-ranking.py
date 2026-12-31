"""Animate scoring, segment-local collection, and final top-k fetches."""

from grid import Grid, save_animation


LABELS = ("score", "top k", "merge", "fetch")
SCORES = {"A": 0.759, "B": 0.677, "C": 0.134}
STAGES = (
    ("Term frequency and field length shape each score.",
     (("segment 1", "AC", "dark"), ("segment 2", "B", "dark"))),
    ("Each segment keeps its top k (k = 2).",
     (("segment 1", "AC", "solid"), ("segment 2", "B", "solid"))),
    ("Tantivy merges segment winners by score.",
     (("global top k", "AB", "solid"), ("next", "C", "light"))),
    ("Spock fetches only the winning stored documents.",
     (("fetched", "AB", "solid"), ("not fetched", "C", "light"))),
)


def render(stage):
    caption, groups = STAGES[stage]
    grid = Grid(20, "BM25 ranking · iceberg OR storage")
    grid.steps(2, LABELS, stage)
    grid.panel(2, 4, 56, ("N=3  df(iceberg)=2  df(storage)=3  avg length=4",),
               "snapshot statistics")
    for index, (title, docs, shade) in enumerate(groups):
        y = 8 + 4 * index
        grid.box(2, y, 56, 4, title)
        for row, doc in enumerate(docs):
            grid.text(4, y + 1 + row, f"{doc}  {SCORES[doc]:.3f}", bold=shade == "solid")
            grid.fill(14, y + 1.1 + row, round(SCORES[doc] * 54), 0.8, shade)
    grid.text(2, 16, "Scores are illustrative and use exact counts.")
    grid.caption(caption)
    return grid


if __name__ == "__main__":
    save_animation("bm25-ranking", [render(i) for i in range(4)], [1800, 1800, 1800, 2600])
