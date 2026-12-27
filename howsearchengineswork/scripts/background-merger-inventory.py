"""Draw the background-merger segment inventory figure."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED,
    RED_FILL, RULE, WHITE, font,
)


WIDTH, HEIGHT = 720, 560

LEFT = 8
LARGE_WIDTH = 124
SMALL_START = LEFT + LARGE_WIDTH + 10  # 142
SMALL_WIDTH = 68
SMALL_GAP = 2
LARGE_BLOCK = (LEFT, LEFT + LARGE_WIDTH)

ROW_FONT = font(18, True)
BLOCK_FONT = font(16, True)
LARGE_FONT = font(16)
BIG_FONT = font(20, True)
OUTCOME_FONT = font(18, True)
OUTCOME_REJECT_FONT = font(18)
TAG_FONT = font(16, True)
GROUP_FONT = font(18, True)
NOTE_FONT = font(16)
ANNOTATION_FONT = font(16)

CHOSEN_FILL = NAVY_FILL
CHOSEN_OUTLINE = NAVY
BASE_FILL = WHITE
BASE_OUTLINE = RULE


def centered_lines(draw, cx, cy, lines, spacing=16):
    total = (len(lines) - 1) * spacing
    y = cy - total / 2
    for text, text_font, color in lines:
        draw.text((cx, y), text, font=text_font, fill=color, anchor="mm")
        y += spacing


def block(draw, x0, x1, top, bottom, lines, fill, outline, width=2, spacing=16):
    draw.rectangle((x0, top, x1, bottom), fill=fill, outline=outline, width=width)
    centered_lines(draw, (x0 + x1) / 2, (top + bottom) / 2, lines, spacing)


def large_block(draw, top, bottom):
    block(
        draw,
        LARGE_BLOCK[0],
        LARGE_BLOCK[1],
        top,
        bottom,
        (
            ("2 GB,", LARGE_FONT, INK),
            ("2M documents", LARGE_FONT, INK),
        ),
        GRAY_FILL,
        RULE,
        spacing=20,
    )


def small_block(draw, index, top, bottom, fill=BASE_FILL, outline=BASE_OUTLINE, width=2):
    x0 = SMALL_START + index * (SMALL_WIDTH + SMALL_GAP)
    x1 = x0 + SMALL_WIDTH
    block(
        draw,
        x0,
        x1,
        top,
        bottom,
        (("50K", BLOCK_FONT, INK),),
        fill,
        outline,
        width=width,
    )
    return x0, x1


def check(draw, cx, cy, color, width=3):
    draw.line(
        ((cx - 7, cy), (cx - 2, cy + 6), (cx + 8, cy - 7)),
        fill=color,
        width=width,
        joint="curve",
    )


def cross(draw, cx, cy, color, width=3):
    r = 6
    draw.line((cx - r, cy - r, cx + r, cy + r), fill=color, width=width)
    draw.line((cx - r, cy + r, cx + r, cy - r), fill=color, width=width)


def bracket(draw, x0, x1, y, tick=8):
    draw.line((x0, y, x1, y), fill=MUTED, width=2)
    draw.line((x0, y, x0, y + tick), fill=MUTED, width=2)
    draw.line((x1, y, x1, y + tick), fill=MUTED, width=2)


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    # Row 1: the inventory at 10:35.
    draw.text((12, 30), "10:35", font=ROW_FONT, fill=INK, anchor="lm")
    draw.text(
        (SMALL_START, 30),
        "each: 50 MB, 50K documents",
        font=ANNOTATION_FONT,
        fill=MUTED,
        anchor="lm",
    )
    large_block(draw, 58, 122)
    for index in range(7):
        small_block(draw, index, 58, 122)
    draw.line((12, 150, 708, 150), fill=RULE, width=2)

    # Row 2: 10:40, an eighth 50K arrival completes the merge group.
    draw.text((12, 174), "10:40, 50K arrival", font=ROW_FONT, fill=INK, anchor="lm")
    draw.text((700, 190), "merge inputs", font=TAG_FONT, fill=NAVY, anchor="rm")
    large_block(draw, 208, 272)
    row2_x = []
    for index in range(8):
        row2_x.append(
            small_block(
                draw,
                index,
                208,
                272,
                fill=CHOSEN_FILL,
                outline=CHOSEN_OUTLINE,
            )
        )
    x0 = row2_x[0][0] - 6
    x1 = row2_x[-1][1] + 6
    draw.rectangle((x0, 202, x1, 278), outline=NAVY, width=3)

    check(draw, 24, 306, GREEN)
    draw.text(
        (42, 306),
        "merge the eight: 400 MB of inputs, 2 segments",
        font=OUTCOME_FONT,
        fill=GREEN,
        anchor="lm",
    )
    cross(draw, 24, 336, RED)
    draw.text(
        (42, 336),
        "merge all nine: 2.4 GB of inputs, 1 segment",
        font=OUTCOME_REJECT_FONT,
        fill=MUTED,
        anchor="lm",
    )
    draw.line((12, 360, 708, 360), fill=RULE, width=2)

    # Row 3: 10:40, the eighth arrival is 90K and lands in its own level.
    draw.text((12, 384), "10:40, 90K arrival", font=ROW_FONT, fill=INK, anchor="lm")
    draw.text((202, 384), "no eligible merge", font=OUTCOME_FONT, fill=RED, anchor="lm")
    draw.text(
        (386, 376),
        "90K starts a group",
        font=NOTE_FONT,
        fill=MUTED,
        anchor="lm",
    )
    draw.text(
        (386, 398),
        "Below 54K starts another",
        font=NOTE_FONT,
        fill=MUTED,
        anchor="lm",
    )
    large_block(draw, 420, 484)
    row3_x = []
    for index in range(7):
        x0, x1 = small_block(draw, index, 420, 484)
        row3_x.append((x0, x1))

    # The 90K arrival is wider and taller than the 50K segments.
    big_x0 = row3_x[-1][1] + 6  # clearance past the seventh small
    big_x1 = 712
    block(
        draw,
        big_x0,
        big_x1,
        414,
        488,
        (("90K", BIG_FONT, INK),),
        RED_FILL,
        RED,
        spacing=16,
    )

    bracket(draw, row3_x[0][0], row3_x[-1][1], 496)
    draw.text(
        ((row3_x[0][0] + row3_x[-1][1]) / 2, 518),
        "7 of 8",
        font=GROUP_FONT,
        fill=INK,
        anchor="mm",
    )
    bracket(draw, big_x0, big_x1, 496)
    draw.text(
        ((big_x0 + big_x1) / 2, 518),
        "1 of 8",
        font=GROUP_FONT,
        fill=INK,
        anchor="mm",
    )

    image.save(ASSETS / "background-merger-inventory.png", optimize=True)


if __name__ == "__main__":
    main()
