"""Draw the metadata lesson figure with Pillow and DejaVu Sans."""

import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


assets = Path(__file__).resolve().parents[1] / "docs/assets"
font_dir = Path("/usr/share/fonts/truetype/dejavu")
small = ImageFont.truetype(font_dir / "DejaVuSans.ttf", 17)
bold = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 20)
title = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 27)

ink = "#173149"
muted = "#526879"
blue = "#24578a"
green = "#28654c"
red = "#a33b3b"
bg = "#f4f7fa"
chip = "#eef3f7"
chip_blue = "#eaf1f8"
line = "#c7d2dc"
DOT = " \u00b7 "

# Left pane: one Iceberg append commit. The v2 chain is new, the v1 chain stays.
CHAIN = [
    ("metadata.json v1", "metadata.json v2"),
    ("manifest list v1", "manifest list v2"),
    ("manifest v1", "manifest v2"),
    ("data file 1", "data file 2"),
]
ROW_TOPS = [148, 212, 276, 340]
BOX_H = 38
COL_X = [(40, 200), (215, 375)]

# Right pane: one Tantivy merge commit. meta.json is rewritten to list M only.
SEGMENTS = [("S1", 418, 526), ("S2", 538, 646), ("M", 658, 766)]
SEG_TOP = 160
SEG_H = 70


def dashed_rect(draw, box, outline, dash=7, gap=5, width=2):
    x0, y0, x1, y1 = box
    x = x0
    while x < x1:
        draw.line([(x, y0), (min(x + dash, x1), y0)], fill=outline, width=width)
        draw.line([(x, y1), (min(x + dash, x1), y1)], fill=outline, width=width)
        x += dash + gap
    y = y0
    while y < y1:
        draw.line([(x0, y), (x0, min(y + dash, y1))], fill=outline, width=width)
        draw.line([(x1, y), (x1, min(y + dash, y1))], fill=outline, width=width)
        y += dash + gap


def arrow(draw, start, end, color=blue, width=4):
    (x0, y0), (x1, y1) = start, end
    dx, dy = x1 - x0, y1 - y0
    length = math.hypot(dx, dy)
    ux, uy = dx / length, dy / length
    px, py = -uy, ux
    head = 12
    wx, wy = x1 - ux * head, y1 - uy * head
    draw.line([(x0, y0), (wx, wy)], fill=color, width=width)
    draw.polygon(
        [(x1, y1), (wx + px * 7, wy + py * 7), (wx - px * 7, wy - py * 7)], fill=color
    )


def box(draw, rect, text, font=small, fill=chip, outline=ink, width=2, color=ink):
    draw.rounded_rectangle(rect, radius=10, fill=fill, outline=outline, width=width)
    draw.text(
        ((rect[0] + rect[2]) / 2, (rect[1] + rect[3]) / 2),
        text,
        anchor="mm",
        font=font,
        fill=color,
    )


def base():
    image = Image.new("RGB", (800, 540), bg)
    draw = ImageDraw.Draw(image)
    draw.text(
        (400, 30),
        "One commit: Iceberg appends, Tantivy replaces",
        anchor="mm",
        font=title,
        fill=ink,
    )
    draw.text((207, 64), "Iceberg" + DOT + "appends a version", anchor="mm", font=bold, fill=ink)
    draw.text((592, 64), "Tantivy" + DOT + "replaces a file", anchor="mm", font=bold, fill=ink)
    draw.line((400, 52, 400, 478), fill=line, width=2)
    return image, draw


def iceberg(draw, step):
    # step 1: v1 current. 2: v2 written. 3: pointer flipped. 4: settled.
    box(draw, (137, 90, 278, 124), "catalog", font=bold)
    for row, (old, new) in enumerate(CHAIN):
        top = ROW_TOPS[row]
        for col, label in enumerate((old, new)):
            rect = (COL_X[col][0], top, COL_X[col][1], top + BOX_H)
            if step == 1 and col == 1:
                dashed_rect(draw, rect, muted)
            elif step in (2, 3) and col == 1:
                box(draw, rect, label, fill=chip_blue, outline=blue, width=3)
            else:
                box(draw, rect, label)
            if row < len(CHAIN) - 1:
                cx = (COL_X[col][0] + COL_X[col][1]) / 2
                arrow(draw, (cx, top + BOX_H + 2), (cx, ROW_TOPS[row + 1] - 2))
    # The catalog pointer moves to the new metadata.json when the commit lands.
    target = 120 if step < 3 else 295
    arrow(draw, (207, 126), (target, 146))
    # Column status.
    if step < 3:
        draw.text((120, 396), "current", anchor="mm", font=small, fill=blue)
    else:
        draw.text((120, 396), "retained", anchor="mm", font=small, fill=muted)
        draw.text((120, 418), "still readable", anchor="mm", font=small, fill=green)
    if step == 2:
        draw.text((295, 396), "new files", anchor="mm", font=small, fill=blue)
    elif step >= 3:
        draw.text((295, 396), "current", anchor="mm", font=small, fill=blue)
    if step == 4:
        draw.text(
            (207, 446),
            "expire_snapshots removes v1 later",
            anchor="mm",
            font=small,
            fill=muted,
        )


def tantivy(draw, step):
    # The one meta.json is rewritten in place at the commit (step 3 highlights it).
    if step == 3:
        box(draw, (505, 90, 680, 124), "meta.json", font=bold, fill=chip_blue, outline=blue, width=3)
    else:
        box(draw, (505, 90, 680, 124), "meta.json", font=bold)
    for name, x0, x1 in SEGMENTS:
        cx = (x0 + x1) / 2
        rect = (x0, SEG_TOP, x1, SEG_TOP + SEG_H)
        if name == "M":
            if step == 1:
                dashed_rect(draw, rect, muted)
            elif step in (2, 3):
                box(draw, rect, name, font=bold, fill=chip_blue, outline=blue, width=3)
            else:
                box(draw, rect, name, font=bold)
            if step == 2:
                draw.text((cx, 252), "new files", anchor="mm", font=small, fill=blue)
            elif step >= 3:
                draw.text((cx, 252), "current", anchor="mm", font=small, fill=green)
        elif step >= 3:
            # Replaced by the merge: no entry in the new meta.json points here.
            draw.rounded_rectangle(rect, radius=10, fill="white")
            dashed_rect(draw, rect, muted)
            draw.text((cx, SEG_TOP + SEG_H / 2), name, anchor="mm", font=bold, fill=muted)
            draw.text((cx, 252), "unreferenced", anchor="mm", font=small, fill=red)
        else:
            box(draw, rect, name, font=bold)
            draw.text((cx, 252), "live", anchor="mm", font=small, fill=green)
    # meta.json points at the segments its current bytes list.
    if step < 3:
        arrow(draw, (592, 126), (472, 158))
        arrow(draw, (592, 126), (592, 158))
    else:
        arrow(draw, (592, 126), (712, 158))
    draw.text(
        (592, 282),
        "one box = one segment's component files",
        anchor="mm",
        font=small,
        fill=muted,
    )
    if step >= 3:
        # The replaced file: same name, new bytes, no older version anywhere.
        dashed_rect(draw, (505, 310, 680, 344), muted)
        draw.text((592, 327), "previous meta.json", anchor="mm", font=small, fill=muted)
        draw.line((513, 327, 671, 327), fill=red, width=3)
        draw.text(
            (592, 372),
            "replaced in place" + DOT + "no history",
            anchor="mm",
            font=small,
            fill=muted,
        )
    if step == 4:
        draw.text((592, 446), "GC deletes S1 and S2 later", anchor="mm", font=small, fill=muted)


def render(step, text):
    image, draw = base()
    iceberg(draw, step)
    tantivy(draw, step)
    draw.text((400, 514), text, anchor="mm", font=small, fill=muted)
    return image


frames = [
    render(1, "before the commit: v1 is current; meta.json lists S1 and S2"),
    render(2, "the commit writes new files first; neither is visible yet"),
    render(3, "one atomic swap: the catalog pointer moves; meta.json is replaced"),
    render(4, "Iceberg keeps v1 readable; Tantivy's old files wait for GC"),
]

frames[0].save(
    assets / "metadata-files.gif",
    save_all=True,
    append_images=frames[1:],
    duration=[1700, 1500, 1800, 2400],
    loop=0,
    optimize=True,
)

# Static fallback for prefers-reduced-motion: the end state, in one frame.
summary = render(4, "Iceberg keeps v1 readable; Tantivy's old files wait for GC")
summary.save(assets / "metadata-files.png", optimize=True)
