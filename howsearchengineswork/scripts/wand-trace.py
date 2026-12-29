"""Draw the three-step WAND trace for the skip-scoring lesson.

Three stacked panels teach the cursor movement, the pivot, and the score
decision at cutoff 1.2, with a bottom note for the block-max check at
the pivot. Navy cells mark the cursors, green marks the scored pivot,
and a crossed white cell marks the posting skipped without scoring.
"""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED,
    WHITE, font,
)


WIDTH, HEIGHT = 720, 530
CELL_W, CELL_H, CELL_GAP = 44, 30, 6
ROW_X = 100
PANEL_TOPS = (24, 168, 312)
NOTE_LINES = (
    "Block-max WAND adds a check at the pivot.",
    "It uses the bounds of the postings blocks covering it.",
    "Below the cutoff, skip past a block boundary.",
)
NOTE_Y = 462


def font16():
    return font(16)


def font16b():
    return font(16, True)


def font18b():
    return font(18, True)


# Each panel: title, iceberg row, storage row, annotation. A row is
# (cells, cursor_doc, note) where cells map doc id to a marker kind.
PANELS = (
    {
        "title": "1. Before the pivot",
        "iceberg": ((2, 5, 9), 2, "cursor at 2, bound 0.8"),
        "storage": ((5, 11), 5, "cursor at 5, bound 0.6"),
        "annotation": "before document 5, only iceberg can match: 0.8 is below the cutoff 1.2",
    },
    {
        "title": "2. Document 5 becomes the pivot",
        "iceberg": ((2, 5, 9), 5, "0.8 + 0.6 = 1.4 reaches the cutoff, so 5 is the pivot"),
        "storage": ((5, 11), 5, "cursor at 5"),
        "annotation": "the iceberg iterator seeks from 2 to 5, skipping document 2 without scoring it",
        "seek": True,
    },
    {
        "title": "3. Score the pivot",
        "iceberg": ((2, 5, 9), 5, "both cursors at 5"),
        "storage": ((5, 11), 5, "both cursors at 5"),
        "annotation": "document 5 scores 1.3, replaces the second hit, and the cutoff rises to 1.3",
        "scored": 5,
    },
)


def check_fit(draw, text, fnt, available, pad=8):
    width = draw.textlength(text, font=fnt)
    assert width <= available - 2 * pad, f"{text!r} ({width:.0f}px) does not fit {available}px"


def cross(draw, cx, cy, color, width=3):
    r = 6
    draw.line((cx - r, cy - r, cx + r, cy + r), fill=color, width=width)
    draw.line((cx - r, cy + r, cx + r, cy - r), fill=color, width=width)


def arrow(draw, x0, y0, x1, y1, color):
    draw.line((x0, y0, x1, y1), fill=color, width=2)
    import math
    angle = math.atan2(y1 - y0, x1 - x0)
    for da in (2.6, -2.6):
        ax = x1 - 10 * math.cos(angle + da)
        ay = y1 - 10 * math.sin(angle + da)
        draw.line((x1, y1, ax, ay), fill=color, width=2)


def cell_x(index):
    return ROW_X + index * (CELL_W + CELL_GAP)


def draw_row(draw, y, row, skipped_doc=None, scored_doc=None):
    label, cells, cursor, note = row
    draw.text((10, y + CELL_H // 2), label, font=font16b(), fill=INK, anchor="lm")
    for index, doc in enumerate(cells):
        x0 = cell_x(index)
        cx, cy = x0 + CELL_W // 2, y + CELL_H // 2
        if doc == cursor:
            fill, outline = (GREEN_FILL, GREEN) if doc == scored_doc else (NAVY_FILL, NAVY)
            draw.rectangle((x0, y, x0 + CELL_W, y + CELL_H), fill=fill, outline=outline, width=3)
            # The cursor marker: a small triangle above the cell.
            draw.polygon(
                ((cx - 6, y - 12), (cx + 6, y - 12), (cx, y - 3)),
                fill=outline,
            )
        elif doc == skipped_doc:
            draw.rectangle((x0, y, x0 + CELL_W, y + CELL_H), fill=WHITE, outline=RED, width=2)
            cross(draw, cx, cy, RED)
        else:
            draw.rectangle((x0, y, x0 + CELL_W, y + CELL_H), fill=WHITE, outline=MUTED, width=2)
        draw.text((cx, cy), str(doc), font=font16(), fill=INK, anchor="mm")
    note_x = cell_x(len(cells)) + 14
    check_fit(draw, note, font16(), WIDTH - note_x)
    draw.text((note_x, y + CELL_H // 2), note, font=font16(), fill=MUTED, anchor="lm")


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    for panel_index, panel in enumerate(PANELS):
        top = PANEL_TOPS[panel_index]
        draw.text((10, top), panel["title"], font=font18b(), fill=INK, anchor="lm")
        iceberg_y = top + 26
        storage_y = iceberg_y + CELL_H + 22

        skipped = 2 if panel.get("seek") else None
        draw_row(
            draw, iceberg_y,
            ("iceberg", panel["iceberg"][0], panel["iceberg"][1], panel["iceberg"][2]),
            skipped_doc=skipped,
            scored_doc=panel.get("scored"),
        )
        draw_row(
            draw, storage_y,
            ("storage", panel["storage"][0], panel["storage"][1], panel["storage"][2]),
            scored_doc=panel.get("scored"),
        )

        if panel.get("seek"):
            # The seek arrow from document 2 to document 5, above the row.
            x0 = cell_x(0) + CELL_W // 2
            x1 = cell_x(1) + CELL_W // 2
            arrow(draw, x0, iceberg_y - 18, x1, iceberg_y - 18, NAVY)

        annotation_y = storage_y + CELL_H + 16
        check_fit(draw, panel["annotation"], font16(), WIDTH - 20)
        draw.text((10, annotation_y), panel["annotation"], font=font16(), fill=INK, anchor="lm")

    for line_index, line in enumerate(NOTE_LINES):
        check_fit(draw, line, font16(), WIDTH - 20)
        draw.text((10, NOTE_Y + line_index * 22), line, font=font16(), fill=MUTED, anchor="lm")

    image.save(ASSETS / "wand-trace.png", optimize=True)


if __name__ == "__main__":
    main()
