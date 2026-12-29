"""Draw how Quickwit consults split metadata before opening a split.

The metadata panel lists split time ranges and tags. Only the split whose
range can match the query window is opened and read.
"""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED,
    RULE, WHITE, font,
)


WIDTH, HEIGHT = 720, 300
PANEL = (130, 16, 590, 160)
ROWS = (
    "split A: Dec 19 00:00 to 23:59",
    "split B: Dec 20 00:00 to 23:59",
    "tags: service",
)


def check_fit(draw, text, fnt, x0, x1, pad=8):
    width = draw.textlength(text, font=fnt)
    assert width <= (x1 - x0) - 2 * pad, (
        f"{text!r} ({width:.1f}px) does not fit {x1 - x0}px box"
    )


def cross(draw, cx, cy, color, width=3, radius=6):
    draw.line(
        (cx - radius, cy - radius, cx + radius, cy + radius),
        fill=color, width=width,
    )
    draw.line(
        (cx - radius, cy + radius, cx + radius, cy - radius),
        fill=color, width=width,
    )


def open_arrow_down(draw, x, y0, y1, color):
    draw.line((x, y0, x, y1 - 10), fill=color, width=2)
    draw.line((x - 5, y1 - 10, x, y1), fill=color, width=2)
    draw.line((x + 5, y1 - 10, x, y1), fill=color, width=2)


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    # The metadata panel stands apart from the split objects below.
    px0, py0, px1, py1 = PANEL
    draw.rectangle((px0, py0, px1, py1), fill=NAVY_FILL, outline=NAVY, width=2)

    panel_title = "split metadata"
    title_font = font(18, True)
    check_fit(draw, panel_title, title_font, px0, px1, pad=14)
    draw.text((px0 + 16, py0 + 20), panel_title, font=title_font, fill=INK, anchor="lm")

    row_x0, row_x1 = 146, 574
    row_top = 54
    row_h = 28
    row_gap = 5
    row_font = font(16)
    for index, text in enumerate(ROWS):
        top = row_top + index * (row_h + row_gap)
        draw.rectangle(
            (row_x0, top, row_x1, top + row_h),
            fill=WHITE, outline=RULE, width=2,
        )
        check_fit(draw, text, row_font, row_x0, row_x1, pad=12)
        draw.text(
            (row_x0 + 12, top + row_h / 2),
            text, font=row_font, fill=INK, anchor="lm",
        )

    note = "read before a split opens"
    note_font = font(16)
    check_fit(draw, note, note_font, px0, 500, pad=0)
    draw.text((px0, 179), note, font=note_font, fill=MUTED, anchor="lm")

    # Split objects below the metadata panel.
    split_y0, split_y1 = 206, 268
    a_x0, a_x1 = 44, 344
    b_x0, b_x1 = 376, 676

    # Split A is ruled out by its range and receives no open arrow.
    draw.rectangle((a_x0, split_y0, a_x1, split_y1), fill=WHITE, outline=RED, width=2)
    cross(draw, a_x0 + 24, (split_y0 + split_y1) // 2, RED)
    split_a = "split A"
    split_a_font = font(18, True)
    outside = "outside Dec 20"
    outside_font = font(16)
    check_fit(draw, split_a, split_a_font, a_x0 + 48, a_x1, pad=6)
    check_fit(draw, outside, outside_font, a_x0 + 48, a_x1, pad=6)
    draw.text((a_x0 + 48, split_y0 + 20), split_a, font=split_a_font, fill=INK, anchor="lm")
    draw.text((a_x0 + 48, split_y0 + 42), outside, font=outside_font, fill=MUTED, anchor="lm")

    # Split B is opened and read; the open arrow points only here.
    draw.rectangle((b_x0, split_y0, b_x1, split_y1), fill=GREEN_FILL, outline=GREEN, width=2)
    split_b = "split B"
    split_b_font = font(18, True)
    open_text = "open + read"
    open_font = font(16)
    b_center = (b_x0 + b_x1) / 2
    check_fit(draw, split_b, split_b_font, b_x0, b_x1, pad=20)
    check_fit(draw, open_text, open_font, b_x0, b_x1, pad=20)
    draw.text((b_center, split_y0 + 20), split_b, font=split_b_font, fill=INK, anchor="mm")
    draw.text((b_center, split_y0 + 42), open_text, font=open_font, fill=INK, anchor="mm")

    open_arrow_down(draw, b_center, py1, split_y0 - 3, MUTED)

    image.save(ASSETS / "partitioning-quickwit.png", optimize=True)


if __name__ == "__main__":
    main()
