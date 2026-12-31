"""Draw the metadata lesson animations and stills."""

from grid import Grid, save_animation


def writer(stage, caption):
    """0 starts with S1, 1 prepares the new files, 2 publishes them together."""
    grid = Grid(16, "publish a batch by replacing meta.json")
    grid.steps(2, ("start", "prepare", "publish"), stage)
    listed = "S1 + .del, S2" if stage == 2 else "S1"
    grid.panel(2, 4, 56, (listed,), "current meta.json", state="active")

    pending = "dashed" if stage == 1 else "plain"
    files = [(2, "segment S1", ("A, old B",), "plain", True)]
    if stage:
        hides = "hides old B" if stage == 2 else "marks old B"
        files += [
            (21, "S1 .del", (hides,), pending, stage == 2),
            (40, "segment S2", ("B′, C",), pending, stage == 2),
        ]
    for x, title, lines, state, linked in files:
        grid.panel(x, 9, 18, lines, title, state=state)
        if linked:
            grid.arrow((x + 8.5, 7), (x + 8.5, 8.2))
    grid.caption(caption)
    return grid


def reader(query, caption, states, *, skip_s1=False):
    grid = Grid(14, f"query {query}")
    for x, title in ((2, "segment S1"), (31, "segment S2")):
        grid.box(x, 2, 27, 9, title)
    cards = ((4, 3, "A", "Nov 20"), (4, 7, "old B", "Dec 18"),
             (33, 3, "B′", "Dec 20"), (33, 7, "C", "Dec 3"))
    for (x, y, doc, date), state in zip(cards, states):
        if skip_s1 and x == 4:
            continue
        if state == "hidden":
            grid.panel(x, y, 23, (f"× {date}, hidden",), doc, state="light")
        else:
            grid.panel(x, y, 23, (date,), doc, state=state)
    if skip_s1:
        grid.fill(3, 3, 25, 7, "light")
        grid.text(15.5, 5.5, "Nov 20–Dec 18", align="c", plate=True)
        grid.text(15.5, 6.5, "× skip date scan", align="c", plate=True)
    grid.caption(caption)
    return grid


def pruning():
    grid = Grid(15, "query Dec 19–31")
    grid.box(2, 2, 56, 4, "date bounds from the manifest")
    grid.text(16, 3, "S1", align="c", bold=True)
    grid.text(16, 4, "Nov 20–Dec 18", align="c")
    grid.text(44, 3, "S2", align="c", bold=True)
    grid.text(44, 4, "Dec 3–Dec 20", align="c")
    grid.arrow((43.5, 6), (43.5, 7.2))
    grid.panel(2, 8, 27, ("× skip",), "segment S1", state="light")
    grid.panel(31, 8, 27, ("✓ open",), "segment S2", state="active")
    grid.caption("Open only S2. Tantivy finds B′.")
    grid.save("metadata-pruning")


def main():
    save_animation(
        "metadata-files",
        [
            writer(0, "A and old B are visible."),
            writer(1, "Current readers still see A and old B."),
            writer(2, "The segment and delete bitset become visible together."),
        ],
        [2100, 3300, 4800],
    )
    save_animation(
        "metadata-reader",
        [
            reader("Dec 15–31", "Check both segment readers.", ("plain",) * 4),
            reader("Dec 15–31", "Two documents match the date filter.",
                   ("light", "dark", "dark", "light")),
            reader("Dec 15–31", "Return B′. The bitset hides the matching old B.",
                   ("light", "hidden", "active", "light")),
            reader("Dec 19–31", "S1's date bounds rule it out. S2 returns B′.",
                   ("light", "light", "active", "light"), skip_s1=True),
        ],
        [2100, 2900, 4500, 4800],
        still=2,
    )
    pruning()


if __name__ == "__main__":
    main()
