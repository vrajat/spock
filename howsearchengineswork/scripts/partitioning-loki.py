"""Draw how Loki's label index finds a stream, then reads its chunks.

The label index sits outside the chunk area. The selected stream contributes
chunks in the time window; the substring line filter runs on the chunks read.
"""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED,
    RULE, WHITE, font,
)


WIDTH, HEIGHT = 720, 300
PANEL = (16, 102, 308, 214)
AREA = (398, 28, 704, 272)
CHUNK_X0, CHUNK_X1 = 414, 688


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


def arrow(draw, x0, x1, cy, color):
    draw.line((x0, cy, x1 - 8, cy), fill=color, width=2)
    draw.polygon(
        ((x1 - 9, cy - 5), (x1, cy), (x1 - 9, cy + 5)),
        fill=color,
    )


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    # The label index, outside the chunk area.
    px0, py0, px1, py1 = PANEL
    draw.rectangle((px0, py0, px1, py1), fill=NAVY_FILL, outline=NAVY, width=2)
    index_label = "Loki's index"
    index_font = font(18, True)
    check_fit(draw, index_label, index_font, px0, px1, pad=14)
    draw.text((px0 + 18, py0 + 22), index_label, font=index_font, fill=INK, anchor="lm")

    row_x0, row_x1 = 32, 292
    row_y0, row_y1 = 140, 190
    draw.rectangle((row_x0, row_y0, row_x1, row_y1), fill=WHITE, outline=RULE, width=2)
    mapping = "service=checkout -> stream"
    mapping_font = font(16)
    check_fit(draw, mapping, mapping_font, row_x0, row_x1, pad=8)
    draw.text(
        ((row_x0 + row_x1) / 2, (row_y0 + row_y1) / 2),
        mapping, font=mapping_font, fill=INK, anchor="mm",
    )

    # The stream's chunk stack, enclosed apart from the index.
    ax0, ay0, ax1, ay1 = AREA
    draw.rectangle((ax0, ay0, ax1, ay1), fill=WHITE, outline=RULE, width=2)
    area_label = "stream chunks"
    label_font = font(16)
    check_fit(draw, area_label, label_font, ax0, ax1, pad=12)
    draw.text((ax0 + 16, ay0 + 22), area_label, font=label_font, fill=MUTED, anchor="lm")

    arrow(draw, px1 + 4, ax0, (row_y0 + row_y1) / 2, MUTED)

    chunk_h = 58
    chunk_gap = 10
    chunk_top = 68
    centers = [chunk_top + i * (chunk_h + chunk_gap) + chunk_h // 2 for i in range(3)]

    inside = "in window: read"
    inside_font = font(18)
    outside = "outside the window"
    outside_font = font(18)
    line_filter = 'line filter: |= "timeout"'
    filter_font = font(16)

    for index, cy in enumerate(centers):
        y0 = cy - chunk_h // 2
        if index == 1:
            draw.rectangle(
                (CHUNK_X0, y0, CHUNK_X1, y0 + chunk_h),
                fill=WHITE, outline=RED, width=2,
            )
            cross(draw, CHUNK_X0 + 24, cy, RED)
            check_fit(draw, outside, outside_font, CHUNK_X0 + 46, CHUNK_X1, pad=6)
            draw.text(
                (CHUNK_X0 + 46, cy),
                outside, font=outside_font, fill=INK, anchor="lm",
            )
        else:
            draw.rectangle(
                (CHUNK_X0, y0, CHUNK_X1, y0 + chunk_h),
                fill=GREEN_FILL, outline=GREEN, width=2,
            )
            center_x = (CHUNK_X0 + CHUNK_X1) / 2
            check_fit(draw, inside, inside_font, CHUNK_X0, CHUNK_X1)
            if index == 2:
                draw.text(
                    (center_x, cy - 11),
                    inside, font=inside_font, fill=INK, anchor="mm",
                )
                check_fit(draw, line_filter, filter_font, CHUNK_X0, CHUNK_X1)
                draw.text(
                    (center_x, cy + 12),
                    line_filter, font=filter_font, fill=INK, anchor="mm",
                )
            else:
                draw.text(
                    (center_x, cy),
                    inside, font=inside_font, fill=INK, anchor="mm",
                )

    image.save(ASSETS / "partitioning-loki.png", optimize=True)


if __name__ == "__main__":
    main()
