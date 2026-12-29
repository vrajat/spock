"""Draw how OpenSearch routes a query with a routing value.

The routing value is hashed to choose one shard. Only the selected shard
runs the query; the other shards receive no request.
"""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL,
    PAPER, RED, RULE, WHITE, font,
)


WIDTH, HEIGHT = 720, 290
CY = 145
SHARD_X0, SHARD_X1 = 400, 696
SHARD_H = 56
SHARD_GAP = 14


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

    # The routing value, consulted before any shard is contacted.
    rx0, rx1 = 16, 246
    draw.rectangle(
        (rx0, CY - 27, rx1, CY + 27),
        fill=NAVY_FILL, outline=NAVY, width=2,
    )
    routing = "routing value: checkout"
    routing_font = font(18)
    check_fit(draw, routing, routing_font, rx0, rx1)
    draw.text(((rx0 + rx1) / 2, CY), routing, font=routing_font, fill=INK, anchor="mm")

    # The hash step on the path from the routing value to one shard.
    hx0, hx1 = 280, 342
    draw.rectangle(
        (hx0, CY - 17, hx1, CY + 17),
        fill=GRAY_FILL, outline=RULE, width=2,
    )
    hash_text = "hash"
    hash_font = font(16)
    check_fit(draw, hash_text, hash_font, hx0, hx1)
    draw.text(((hx0 + hx1) / 2, CY), hash_text, font=hash_font, fill=INK, anchor="mm")

    arrow(draw, rx1 + 4, hx0 - 4, CY, MUTED)
    arrow(draw, hx1 + 4, SHARD_X0 - 4, CY, MUTED)

    # Three shards stacked to the right. Only the middle one is selected.
    stack_h = 3 * SHARD_H + 2 * SHARD_GAP
    top = (HEIGHT - stack_h) // 2
    centers = [top + i * (SHARD_H + SHARD_GAP) + SHARD_H // 2 for i in range(3)]

    label = "shards"
    label_font = font(16)
    check_fit(draw, label, label_font, SHARD_X0, SHARD_X1, pad=0)
    draw.text(
        ((SHARD_X0 + SHARD_X1) / 2, top - 23),
        label, font=label_font, fill=MUTED, anchor="mm",
    )

    selected = "selected shard, full query runs"
    selected_font = font(18)
    no_request = "no request"
    no_request_font = font(16)

    for index, cy in enumerate(centers):
        if index == 1:
            draw.rectangle(
                (SHARD_X0, cy - SHARD_H // 2, SHARD_X1, cy + SHARD_H // 2),
                fill=GREEN_FILL, outline=GREEN, width=2,
            )
            check_fit(draw, selected, selected_font, SHARD_X0, SHARD_X1)
            draw.text(
                ((SHARD_X0 + SHARD_X1) / 2, cy),
                selected, font=selected_font, fill=INK, anchor="mm",
            )
        else:
            draw.rectangle(
                (SHARD_X0, cy - SHARD_H // 2, SHARD_X1, cy + SHARD_H // 2),
                fill=WHITE, outline=RED, width=2,
            )
            cross(draw, SHARD_X0 + 22, cy, RED)
            check_fit(draw, no_request, no_request_font, SHARD_X0 + 40, SHARD_X1, pad=6)
            draw.text(
                (SHARD_X0 + 40, cy),
                no_request, font=no_request_font, fill=INK, anchor="lm",
            )

    image.save(ASSETS / "partitioning-opensearch.png", optimize=True)


if __name__ == "__main__":
    main()
