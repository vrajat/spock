"""Draw the segment-merge lesson figure with Pillow and DejaVu Sans."""

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


output = Path(__file__).resolve().parents[1] / "docs/assets/merging.png"
font_dir = Path("/usr/share/fonts/truetype/dejavu")
regular = ImageFont.truetype(font_dir / "DejaVuSans.ttf", 20)
small = ImageFont.truetype(font_dir / "DejaVuSans.ttf", 17)
bold = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 20)
title = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 27)

ink = "#173149"
muted = "#526879"
blue = "#24578a"
red = "#a33b3b"
green = "#28654c"
image = Image.new("RGB", (800, 600), "#f4f7fa")
draw = ImageDraw.Draw(image)


def arrow(points, color=blue):
    draw.line(points, fill=color, width=4)
    x, y = points[-1]
    draw.polygon([(x, y), (x - 12, y - 7), (x - 12, y + 7)], fill=color)


def chip(text, y, fill, outline, color, right=None, center=None):
    width = draw.textlength(text, font=small) + 16
    cx = center if center is not None else right - width / 2
    draw.rounded_rectangle((cx - width / 2, y - 13, cx + width / 2, y + 13), radius=8, fill=fill, outline=outline, width=2)
    draw.text((cx, y), text, anchor="mm", font=small, fill=color)


def segment_card(top, bottom, name, del_text, del_colors):
    draw.rounded_rectangle((30, top, 360, bottom), radius=16, fill="white", outline=ink, width=3)
    draw.text((48, top + 26), name, anchor="lm", font=bold, fill=ink)
    chip(del_text, top + 26, *del_colors, right=348)
    draw.line((46, top + 46, 344, top + 46), fill="#c7d2dc", width=2)


def doc_row(top, doc_id, name, body_lines, state=None, body_color=ink, x0=44, x1=346):
    height = 54 if len(body_lines) == 1 else 70
    draw.rounded_rectangle((x0, top, x1, top + height), radius=8, fill="#eef3f7")
    draw.text((x0 + 16, top + height / 2), doc_id, anchor="lm", font=bold, fill=ink)
    draw.text((x0 + 54, top + 18), name, anchor="lm", font=bold, fill=ink)
    for number, line in enumerate(body_lines):
        draw.text((x0 + 54, top + 40 + 19 * number), line, anchor="lm", font=small, fill=body_color)
    if state:
        word, color = state
        draw.text((x1 - 12, top + 18), word, anchor="rm", font=small, fill=color)


draw.text((400, 36), "Merge three segments into one live-only segment", anchor="mm", font=title, fill=ink)

# Three input segments, each with its delete state: the .del companion carries
# one alive bit per segment-local ID, and every card keeps its own numbering.
segment_card(82, 264, "Segment S1", ".del [1, 0]", ("#fff4f1", red, red))
doc_row(138, "0", "A", ["Iceberg storage"], state=("alive", green))
doc_row(200, "1", "C", ["Storage on local disks"], state=("deleted", red))

segment_card(280, 400, "Segment S2", ".del [0]", ("#fff4f1", red, red))
doc_row(336, "0", "old B", ["replaced by B\u2032"], state=("deleted", red), body_color=muted)

segment_card(416, 552, "Segment S3", "no .del", ("#edf7f1", green, green))
doc_row(472, "0", "B\u2032", ["Iceberg Iceberg storage", "on object stores"], state=("alive", green))

# The three streams join one merge that reads every alive bitset.
for y in (173, 340, 484):
    arrow([(362, y), (398, y)])
draw.line([(410, 173), (410, 484)], fill=blue, width=4)
arrow([(410, 318), (464, 318)])
draw.text((437, 296), "merge", anchor="mm", font=small, fill=blue)

# The merged segment keeps live documents only: no delete file, deleted
# documents dropped, and their space and statistics reclaimed.
draw.rounded_rectangle((468, 140, 770, 496), radius=16, fill="white", outline=ink, width=3)
header_left, header_right = "Segment M \u00b7 ", "live-only"
left_width = draw.textlength(header_left, font=bold)
start = 619 - (left_width + draw.textlength(header_right, font=bold)) / 2
draw.text((start, 166), header_left, anchor="lm", font=bold, fill=ink)
draw.text((start + left_width, 166), header_right, anchor="lm", font=bold, fill=green)
chip("no delete file", 194, "#edf7f1", green, green, center=619)
draw.line((484, 218, 754, 218), fill="#c7d2dc", width=2)
doc_row(226, "0", "A", ["Iceberg storage"], x0=480, x1=758)
doc_row(288, "1", "B\u2032", ["Iceberg Iceberg storage", "on object stores"], x0=480, x1=758)
draw.line((484, 374, 754, 374), fill="#c7d2dc", width=2)
draw.text((619, 400), "C and old B dropped", anchor="mm", font=bold, fill=red)
draw.text((619, 429), "space and statistics reclaimed", anchor="mm", font=small, fill=muted)
draw.text((619, 458), "IDs renumbered contiguously", anchor="mm", font=small, fill=muted)

image.save(output, optimize=True)
