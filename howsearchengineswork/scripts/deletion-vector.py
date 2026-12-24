"""Draw the deletion-vector lesson figure."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL,
    PAPER, RED, RED_FILL, RULE, WHITE, font,
)


small = font(17)
bold = font(20, True)
title = font(30, True, "serif")
image = Image.new("RGB", (800, 600), PAPER)
draw = ImageDraw.Draw(image)


def arrow(points, color=NAVY):
    draw.line(points, fill=color, width=4)
    x, y = points[-1]
    draw.polygon([(x, y), (x - 12, y - 7), (x - 12, y + 7)], fill=color)


draw.text((400, 36), "Delete C without rewriting the segment", anchor="mm", font=title, fill=INK)
draw.line((30, 63, 774, 63), fill=RULE, width=2)

# The original segment remains byte-for-byte unchanged.
draw.rectangle((30, 82, 330, 350), fill=WHITE, outline=RULE, width=2)
draw.text((180, 111), "Segment 1 · immutable", anchor="mm", font=bold, fill=INK)
draw.text((52, 146), "local ID", font=small, fill=MUTED)
draw.text((132, 146), "document", font=small, fill=MUTED)
draw.line((48, 171, 312, 171), fill=RULE, width=2)
for top, doc_id, name, body in [
    (188, "0", "A", "Iceberg storage"),
    (254, "1", "C", "Storage on local disks"),
]:
    draw.rectangle((48, top, 312, top + 52), fill=GRAY_FILL)
    draw.text((66, top + 26), doc_id, anchor="lm", font=bold, fill=INK)
    draw.text((132, top + 18), name, anchor="lm", font=bold, fill=INK)
    draw.text((132, top + 39), body, anchor="lm", font=small, fill=INK)
draw.text((180, 330), "C's bytes and postings stay here", anchor="mm", font=small, fill=MUTED)

arrow([(332, 216), (374, 216)])

# The companion .del file stores one alive bit per segment-local ID.
draw.rectangle((378, 111, 566, 322), fill=RED_FILL, outline=RED, width=3)
draw.text((472, 139), "Tantivy .del", anchor="mm", font=bold, fill=RED)
draw.text((472, 166), "companion file", anchor="mm", font=small, fill=MUTED)
draw.text((404, 202), "position", font=small, fill=MUTED)
draw.text((507, 202), "alive", font=small, fill=MUTED)
draw.text((414, 239), "0", font=bold, fill=INK)
draw.text((514, 239), "1", font=bold, fill=GREEN)
draw.text((414, 278), "1", font=bold, fill=INK)
draw.text((514, 278), "0", font=bold, fill=RED)
draw.text((472, 306), "1 alive, 0 deleted", anchor="mm", font=small, fill=RED)

arrow([(568, 216), (610, 216)])

# The reader applies the alive bitset to candidates; it does not modify the index.
draw.rectangle((614, 111, 774, 322), fill=GREEN_FILL, outline=GREEN, width=3)
draw.text((694, 139), "Visible docs", anchor="mm", font=bold, fill=GREEN)
draw.text((694, 180), "A · ID 0", anchor="mm", font=bold, fill=INK)
draw.text((694, 211), "live", anchor="mm", font=small, fill=GREEN)
draw.line((640, 241, 748, 241), fill=RULE, width=2)
draw.text((694, 269), "C · ID 1", anchor="mm", font=bold, fill=MUTED)
draw.text((694, 299), "hidden", anchor="mm", font=small, fill=RED)

# A compact query trace ties the bitmap back to postings.
draw.rectangle((30, 390, 774, 554), fill=WHITE, outline=RULE, width=2)
draw.text((52, 420), "Query: storage", font=bold, fill=INK)
draw.rectangle((52, 452, 250, 510), fill=NAVY_FILL)
draw.text((151, 474), "Postings in segment 1", anchor="mm", font=small, fill=INK)
draw.text((151, 497), "A, C", anchor="mm", font=bold, fill=INK)
arrow([(254, 481), (302, 481)])
draw.rectangle((306, 452, 492, 510), fill=RED_FILL)
draw.text((399, 474), "Apply alive bitset", anchor="mm", font=small, fill=INK)
draw.text((399, 497), "remove C", anchor="mm", font=bold, fill=RED)
arrow([(496, 481), (544, 481)])
draw.rectangle((548, 452, 748, 510), fill=GREEN_FILL)
draw.text((648, 474), "Visible candidates", anchor="mm", font=small, fill=INK)
draw.text((648, 497), "A only", anchor="mm", font=bold, fill=GREEN)

image.save(ASSETS / "deletion-vector.png", optimize=True)
