"""Draw the segment-bounds pruning strip for the background-merger lesson."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RULE, WHITE,
    font,
)


WIDTH, HEIGHT = 720, 280
LEFT, RIGHT = 60, 660
COLUMN = (RIGHT - LEFT) // 3
BAND_LEFT = LEFT + COLUMN
BAND_RIGHT = LEFT + 2 * COLUMN

MONTH_FONT = font(18, True)
BAR_FONT = font(17, True)
STATUS_FONT = font(16, True)
BAND_FONT = font(16, True)


def dashed_vertical(draw, x, top, bottom, fill, width=2, dash=8, gap=5):
    y = top
    while y < bottom:
        end = min(y + dash, bottom)
        draw.line((x, y, x, end), fill=fill, width=width)
        y += dash + gap


def status(draw, cx, y, text, kind, color):
    """Center a status word with a non-color symbol: x for skipped, check for opened."""
    text_width = draw.textlength(text, font=STATUS_FONT)
    symbol_width = 12
    gap = 6
    total = symbol_width + gap + text_width
    start = cx - total / 2
    sx = start + symbol_width / 2
    if kind == "skipped":
        r = 4
        draw.line((sx - r, y - r, sx + r, y + r), fill=color, width=2)
        draw.line((sx - r, y + r, sx + r, y - r), fill=color, width=2)
    else:
        draw.line(
            ((sx - 5, y), (sx - 1, y + 4), (sx + 6, y - 5)),
            fill=color,
            width=2,
            joint="curve",
        )
    draw.text((start + symbol_width + gap, y), text, font=STATUS_FONT, fill=color, anchor="lm")


def bar(draw, x0, x1, top, bottom, label, state, state_kind, fill, outline, width, state_color):
    draw.rectangle((x0, top, x1, bottom), fill=fill, outline=outline, width=width)
    cx = (x0 + x1) / 2
    draw.text((cx, top + 14), label, font=BAR_FONT, fill=INK, anchor="mm")
    status(draw, cx, top + 33, state, state_kind, state_color)


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    # Month headings.
    for index, name in enumerate(("January", "February", "March")):
        cx = LEFT + COLUMN * index + COLUMN / 2
        draw.text((cx, 28), name, font=MONTH_FONT, fill=INK, anchor="mm")

    # Shaded February filter band across both lanes.
    band_top, band_bottom = 52, 252
    draw.rectangle((BAND_LEFT, band_top, BAND_RIGHT, band_bottom), fill=GRAY_FILL)
    dashed_vertical(draw, BAND_LEFT, band_top, band_bottom, fill=MUTED)
    dashed_vertical(draw, BAND_RIGHT, band_top, band_bottom, fill=MUTED)
    draw.line((LEFT, band_top, LEFT, band_bottom), fill=RULE, width=2)
    draw.line((RIGHT, band_top, RIGHT, band_bottom), fill=RULE, width=2)
    draw.text(
        ((BAND_LEFT + BAND_RIGHT) / 2, 68),
        "February filter",
        font=BAND_FONT,
        fill=INK,
        anchor="mm",
    )

    # Upper lane: the two separate segment bounds end outside the band.
    bar(
        draw,
        LEFT + 4,
        BAND_LEFT - 4,
        84,
        128,
        "January segment",
        "skipped",
        "skipped",
        WHITE,
        RULE,
        2,
        MUTED,
    )
    bar(
        draw,
        BAND_RIGHT + 4,
        RIGHT - 4,
        84,
        128,
        "March segment",
        "skipped",
        "skipped",
        WHITE,
        RULE,
        2,
        MUTED,
    )

    # Lower lane: the merged bound spans January to March, so it crosses February.
    bar(
        draw,
        LEFT + 4,
        RIGHT - 4,
        182,
        226,
        "merged segment",
        "opened",
        "opened",
        NAVY_FILL,
        NAVY,
        3,
        NAVY,
    )

    image.save(ASSETS / "background-merger-bounds.png", optimize=True)


if __name__ == "__main__":
    main()
