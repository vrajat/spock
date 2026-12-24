"""Draw the segment-merge lesson figure."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, GREEN_FILL, INK, MUTED, NAVY, PAPER, RED,
    RED_FILL, RULE, WHITE, font,
)


small = font(17)
bold = font(20, True)
title = font(26, True, "serif")
image = Image.new("RGB", (800, 600), PAPER)
draw = ImageDraw.Draw(image)


def arrow(points, color=NAVY):
    draw.line(points, fill=color, width=4)
    x, y = points[-1]
    draw.polygon([(x, y), (x - 12, y - 7), (x - 12, y + 7)], fill=color)


def chip(text, y, fill, outline, color, right=None, center=None):
    width = draw.textlength(text, font=small) + 16
    cx = center if center is not None else right - width / 2
    draw.rectangle((cx - width / 2, y - 13, cx + width / 2, y + 13), fill=fill, outline=outline, width=2)
    draw.text((cx, y), text, anchor="mm", font=small, fill=color)


def segment_card(top, bottom, name, del_text, del_colors):
    draw.rectangle((30, top, 360, bottom), fill=WHITE, outline=RULE, width=2)
    draw.text((48, top + 26), name, anchor="lm", font=bold, fill=INK)
    chip(del_text, top + 26, *del_colors, right=348)
    draw.line((46, top + 46, 344, top + 46), fill=RULE, width=2)


def doc_row(top, doc_id, name, body_lines, state=None, body_color=INK, x0=44, x1=346):
    height = 54 if len(body_lines) == 1 else 70
    draw.rectangle((x0, top, x1, top + height), fill=GRAY_FILL)
    draw.text((x0 + 16, top + height / 2), doc_id, anchor="lm", font=bold, fill=INK)
    draw.text((x0 + 54, top + 18), name, anchor="lm", font=bold, fill=INK)
    for number, line in enumerate(body_lines):
        draw.text((x0 + 54, top + 40 + 19 * number), line, anchor="lm", font=small, fill=body_color)
    if state:
        word, color = state
        draw.text((x1 - 12, top + 18), word, anchor="rm", font=small, fill=color)


draw.text((400, 36), "Merge three segments into one live-only segment", anchor="mm", font=title, fill=INK)
draw.line((30, 63, 770, 63), fill=RULE, width=2)

# Three input segments, each with its delete state: the .del companion carries
# one alive bit per segment-local ID, and every card keeps its own numbering.
segment_card(82, 264, "Segment S1", ".del [1, 0]", (RED_FILL, RED, RED))
doc_row(138, "0", "A", ["Iceberg storage"], state=("alive", GREEN))
doc_row(200, "1", "C", ["Storage on local disks"], state=("deleted", RED))

segment_card(280, 400, "Segment S2", ".del [0]", (RED_FILL, RED, RED))
doc_row(336, "0", "old B", ["replaced by B\u2032"], state=("deleted", RED), body_color=MUTED)

segment_card(416, 552, "Segment S3", "no .del", (GREEN_FILL, GREEN, GREEN))
doc_row(472, "0", "B\u2032", ["Iceberg Iceberg storage", "on object stores"], state=("alive", GREEN))

# The three streams join one merge that reads every alive bitset.
draw.line([(410, 173), (410, 484)], fill=NAVY, width=3)
for y in (173, 340, 484):
    arrow([(362, y), (410, y)])
arrow([(410, 318), (464, 318)])
draw.text((437, 296), "merge", anchor="mm", font=small, fill=NAVY)

# The merged segment keeps live documents only: no delete file, deleted
# documents dropped, and their space and statistics reclaimed.
draw.rectangle((468, 140, 770, 496), fill=WHITE, outline=RULE, width=2)
header_left, header_right = "Segment M \u00b7 ", "live-only"
left_width = draw.textlength(header_left, font=bold)
start = 619 - (left_width + draw.textlength(header_right, font=bold)) / 2
draw.text((start, 166), header_left, anchor="lm", font=bold, fill=INK)
draw.text((start + left_width, 166), header_right, anchor="lm", font=bold, fill=GREEN)
chip("no delete file", 194, GREEN_FILL, GREEN, GREEN, center=619)
draw.line((484, 218, 754, 218), fill=RULE, width=2)
doc_row(226, "0", "A", ["Iceberg storage"], x0=480, x1=758)
doc_row(288, "1", "B\u2032", ["Iceberg Iceberg storage", "on object stores"], x0=480, x1=758)
draw.line((484, 374, 754, 374), fill=RULE, width=2)
draw.text((619, 400), "C and old B dropped", anchor="mm", font=bold, fill=RED)
draw.text((619, 429), "space and statistics reclaimed", anchor="mm", font=small, fill=MUTED)
draw.text((619, 458), "IDs renumbered contiguously", anchor="mm", font=small, fill=MUTED)

image.save(ASSETS / "merging.png", optimize=True)
