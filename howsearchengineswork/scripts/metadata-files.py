"""Draw the metadata lesson animations and stills."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL,
    PAPER, RED, RED_FILL, RULE, WHITE, font, save_animation,
)

SIZE = (750, 360)
REGULAR = font(23)
BOLD = font(23, True)
TITLE = font(30, True, "serif")

READ_STATE = (NAVY_FILL, NAVY)
LIVE_STATE = (GREEN_FILL, GREEN)
DELETED_STATE = (RED_FILL, RED)
SKIPPED_STATE = (GRAY_FILL, RULE)
INITIAL_STATE = (WHITE, RULE)


def frame(title, footer):
    canvas = Image.new("RGB", SIZE, PAPER)
    draw = ImageDraw.Draw(canvas)
    draw.text((28, 20), title, font=TITLE, fill=INK, anchor="lt")
    draw.line((28, 57, 722, 57), fill=RULE, width=2)
    draw.line((28, 305, 722, 305), fill=RULE, width=2)
    draw.text((28, 323), footer, font=REGULAR, fill=INK, anchor="lt")
    return canvas, draw


def card(draw, rect, label, detail, colors):
    fill, outline = colors
    draw.rectangle(rect, fill=fill, outline=outline, width=2)
    x, y = rect[:2]
    draw.text((x + 15, y + 13), label, font=BOLD, fill=INK, anchor="lt")
    if detail:
        draw.text((x + 15, y + 43), detail, font=REGULAR, fill=MUTED, anchor="lt")


def writer(view, footer, prepared=False, published=False):
    canvas, draw = frame(view, footer)
    listed = "S1 + delete bitset, S2" if published else "S1"
    card(draw, (28, 69, 722, 150), "Current meta.json", listed, READ_STATE)
    card(draw, (28, 173, 248, 269), "Segment S1", "A, old B", INITIAL_STATE)
    if prepared:
        color = LIVE_STATE if published else READ_STATE
        detail = "Old B hidden" if published else "Mark old B"
        card(draw, (265, 173, 485, 269), "S1 .del", detail, color)
        card(draw, (502, 173, 722, 269), "Segment S2", "B′, C", color)
    return canvas


def reader(title, footer, colors):
    canvas, draw = frame(title, footer)
    draw.text((30, 74), "Segment S1", font=BOLD, fill=INK, anchor="lt")
    draw.text((383, 74), "Segment S2", font=BOLD, fill=INK, anchor="lt")
    cards = (
        ((28, 106, 367, 188), "A", "Nov 20"),
        ((28, 200, 367, 282), "Old B", "Dec 18"),
        ((383, 106, 722, 188), "B′", "Dec 20"),
        ((383, 200, 722, 282), "C", "Dec 3"),
    )
    for (rect, label, date), color in zip(cards, colors):
        card(draw, rect, label, date, color)
    return canvas


def range_check():
    canvas, draw = frame("Query Dec 19–31", "S1’s date bounds rule it out. S2 returns B′.")
    draw.text((30, 74), "Segment S1", font=BOLD, fill=INK, anchor="lt")
    draw.text((383, 74), "Segment S2", font=BOLD, fill=INK, anchor="lt")
    card(draw, (28, 106, 367, 282), "Nov 20–Dec 18", "Skip date scan", SKIPPED_STATE)
    card(draw, (383, 106, 722, 188), "B′", "Dec 20", LIVE_STATE)
    card(draw, (383, 200, 722, 282), "C", "Dec 3", SKIPPED_STATE)
    return canvas


def pruning():
    canvas, draw = frame("Query Dec 19–31", "Open only S2. Tantivy finds B′.")
    draw.text((28, 74), "Date bounds from the manifest", font=BOLD, fill=INK, anchor="lt")
    card(draw, (28, 109, 367, 204), "Segment S1", "Nov 20–Dec 18", SKIPPED_STATE)
    card(draw, (383, 109, 722, 204), "Segment S2", "Dec 3–Dec 20", READ_STATE)
    draw.text((43, 224), "Skip", font=BOLD, fill=INK, anchor="lt")
    draw.text((398, 224), "Open", font=BOLD, fill=INK, anchor="lt")
    canvas.save(ASSETS / "metadata-pruning.png", optimize=True)


def main():
    committed = writer(
        "Publish the batch", "The segment and delete bitset become visible together.",
        prepared=True, published=True,
    )
    save_animation(
        "metadata-files",
        [
            writer("Start with one segment", "A and B are visible."),
            writer(
                "Prepare the changes", "Current readers still see A and B.",
                prepared=True,
            ),
            committed,
        ],
        [2100, 3300, 4800],
    )

    result = reader(
        "Query Dec 15–31", "Return B′. The bitset hides the matching old B.",
        (SKIPPED_STATE, DELETED_STATE, LIVE_STATE, SKIPPED_STATE),
    )
    save_animation(
        "metadata-reader",
        [
            reader("Query Dec 15–31", "Check both segment readers.", (INITIAL_STATE,) * 4),
            reader(
                "Query Dec 15–31", "Two documents match the date filter.",
                (SKIPPED_STATE, READ_STATE, READ_STATE, SKIPPED_STATE),
            ),
            result,
            range_check(),
        ],
        [2100, 2900, 4500, 4800],
        still=result,
    )
    pruning()


if __name__ == "__main__":
    main()
