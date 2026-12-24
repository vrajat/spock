"""Draw the metadata lesson animations and stills using Pillow and DejaVu Sans."""

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ASSETS = Path(__file__).resolve().parents[1] / "docs/assets"
FONT_DIR = Path("/usr/share/fonts/truetype/dejavu")
SIZE = (750, 360)
REGULAR = ImageFont.truetype(FONT_DIR / "DejaVuSans.ttf", 23)
BOLD = ImageFont.truetype(FONT_DIR / "DejaVuSans-Bold.ttf", 23)
TITLE = ImageFont.truetype(FONT_DIR / "DejaVuSans-Bold.ttf", 30)

INK = "#173149"
MUTED = "#4e6376"
BLUE = ("#e5f0fb", "#466686")
GREEN = ("#e6f3eb", "#397353")
RED = ("#faedea", "#965549")
GRAY = ("#edf1f4", "#8091a0")
WHITE = ("#ffffff", "#b2c0cc")


def frame(title, footer):
    canvas = Image.new("RGB", SIZE, "#f4f7fa")
    draw = ImageDraw.Draw(canvas)
    draw.text((28, 20), title, font=TITLE, fill=INK, anchor="lt")
    draw.line((28, 305, 722, 305), fill=WHITE[1], width=2)
    draw.text((28, 323), footer, font=REGULAR, fill=INK, anchor="lt")
    return canvas, draw


def card(draw, rect, label, detail, colors):
    fill, outline = colors
    draw.rounded_rectangle(rect, radius=12, fill=fill, outline=outline, width=2)
    x, y = rect[:2]
    draw.text((x + 15, y + 13), label, font=BOLD, fill=INK, anchor="lt")
    if detail:
        draw.text((x + 15, y + 43), detail, font=REGULAR, fill=MUTED, anchor="lt")


def writer(view, footer, prepared=False, published=False):
    canvas, draw = frame(view, footer)
    listed = "S1 + delete bitset, S2" if published else "S1"
    card(draw, (28, 69, 722, 150), "Current meta.json", listed, BLUE)
    card(draw, (28, 173, 248, 269), "Segment S1", "A, old B", WHITE)
    if prepared:
        color = GREEN if published else BLUE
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
    card(draw, (28, 106, 367, 282), "Nov 20–Dec 18", "Skip date scan", GRAY)
    card(draw, (383, 106, 722, 188), "B′", "Dec 20", GREEN)
    card(draw, (383, 200, 722, 282), "C", "Dec 3", GRAY)
    return canvas


def save(name, frames, durations, still):
    first, *rest = frames
    first.save(
        ASSETS / f"{name}.gif",
        save_all=True,
        append_images=rest,
        duration=durations,
        loop=0,
        optimize=True,
    )
    still.save(ASSETS / f"{name}.png", optimize=True)


def pruning():
    canvas, draw = frame("Query Dec 19–31", "Open only S2. Tantivy finds B′.")
    draw.text((28, 74), "Date bounds from the manifest", font=BOLD, fill=INK, anchor="lt")
    card(draw, (28, 109, 367, 204), "Segment S1", "Nov 20–Dec 18", GRAY)
    card(draw, (383, 109, 722, 204), "Segment S2", "Dec 3–Dec 20", BLUE)
    draw.text((43, 224), "Skip", font=BOLD, fill=INK, anchor="lt")
    draw.text((398, 224), "Open", font=BOLD, fill=INK, anchor="lt")
    canvas.save(ASSETS / "metadata-pruning.png", optimize=True)


def main():
    committed = writer(
        "Publish the batch", "The segment and delete bitset become visible together.",
        prepared=True, published=True,
    )
    save(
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
        committed,
    )

    result = reader(
        "Query Dec 15–31", "Return B′. The bitset hides the matching old B.",
        (GRAY, RED, GREEN, GRAY),
    )
    save(
        "metadata-reader",
        [
            reader("Query Dec 15–31", "Check both segment readers.", (WHITE,) * 4),
            reader("Query Dec 15–31", "Two documents match the date filter.", (GRAY, BLUE, BLUE, GRAY)),
            result,
            range_check(),
        ],
        [2100, 2900, 4500, 4800],
        result,
    )
    pruning()


if __name__ == "__main__":
    main()
