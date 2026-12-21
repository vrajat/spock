"""Draw the deletion-vector lesson figure with Pillow and DejaVu Sans."""

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


output = Path(__file__).resolve().parents[1] / "docs/assets/deletion-vector.png"
font_dir = Path("/usr/share/fonts/truetype/dejavu")
regular = ImageFont.truetype(font_dir / "DejaVuSans.ttf", 20)
small = ImageFont.truetype(font_dir / "DejaVuSans.ttf", 17)
bold = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 20)
title = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 30)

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


draw.text((400, 36), "Delete C without rewriting the segment", anchor="mm", font=title, fill=ink)

# The original segment remains byte-for-byte unchanged.
draw.rounded_rectangle((30, 82, 330, 350), radius=16, fill="white", outline=ink, width=3)
draw.text((180, 111), "Segment 1 · immutable", anchor="mm", font=bold, fill=ink)
draw.text((52, 146), "local ID", font=small, fill=muted)
draw.text((132, 146), "document", font=small, fill=muted)
draw.line((48, 171, 312, 171), fill="#c7d2dc", width=2)
for top, doc_id, name, body in [
    (188, "0", "A", "Iceberg storage"),
    (254, "1", "C", "Storage on local disks"),
]:
    draw.rounded_rectangle((48, top, 312, top + 52), radius=8, fill="#eef3f7")
    draw.text((66, top + 26), doc_id, anchor="lm", font=bold, fill=ink)
    draw.text((132, top + 18), name, anchor="lm", font=bold, fill=ink)
    draw.text((132, top + 39), body, anchor="lm", font=small, fill=ink)
draw.text((180, 330), "C's bytes and postings stay here", anchor="mm", font=small, fill=muted)

arrow([(332, 216), (374, 216)])

# The companion .del file stores one alive bit per segment-local ID.
draw.rounded_rectangle((378, 111, 566, 322), radius=16, fill="#fff4f1", outline=red, width=3)
draw.text((472, 139), "Tantivy .del", anchor="mm", font=bold, fill=red)
draw.text((472, 166), "companion file", anchor="mm", font=small, fill=muted)
draw.text((404, 202), "position", font=small, fill=muted)
draw.text((507, 202), "alive", font=small, fill=muted)
draw.text((414, 239), "0", font=bold, fill=ink)
draw.text((514, 239), "1", font=bold, fill=green)
draw.text((414, 278), "1", font=bold, fill=ink)
draw.text((514, 278), "0", font=bold, fill=red)
draw.text((472, 306), "1 alive, 0 deleted", anchor="mm", font=small, fill=red)

arrow([(568, 216), (610, 216)])

# The reader applies the alive bitset to candidates; it does not modify the index.
draw.rounded_rectangle((614, 111, 774, 322), radius=16, fill="#edf7f1", outline=green, width=3)
draw.text((694, 139), "Visible docs", anchor="mm", font=bold, fill=green)
draw.text((694, 180), "A · ID 0", anchor="mm", font=bold, fill=ink)
draw.text((694, 211), "live", anchor="mm", font=small, fill=green)
draw.line((640, 241, 748, 241), fill="#bfd5c7", width=2)
draw.text((694, 269), "C · ID 1", anchor="mm", font=bold, fill=muted)
draw.text((694, 299), "hidden", anchor="mm", font=small, fill=red)

# A compact query trace ties the bitmap back to postings.
draw.rounded_rectangle((30, 390, 774, 554), radius=16, fill="white", outline="#c7d2dc", width=2)
draw.text((52, 420), "Query: storage", font=bold, fill=ink)
draw.rounded_rectangle((52, 452, 250, 510), radius=10, fill="#dce9f5")
draw.text((151, 474), "Postings in segment 1", anchor="mm", font=small, fill=ink)
draw.text((151, 497), "A, C", anchor="mm", font=bold, fill=ink)
arrow([(254, 481), (302, 481)])
draw.rounded_rectangle((306, 452, 492, 510), radius=10, fill="#fff4f1")
draw.text((399, 474), "Apply alive bitset", anchor="mm", font=small, fill=ink)
draw.text((399, 497), "remove C", anchor="mm", font=bold, fill=red)
arrow([(496, 481), (544, 481)])
draw.rounded_rectangle((548, 452, 748, 510), radius=10, fill="#ddede5")
draw.text((648, 474), "Visible candidates", anchor="mm", font=small, fill=ink)
draw.text((648, 497), "A only", anchor="mm", font=bold, fill=green)

image.save(output, optimize=True)
