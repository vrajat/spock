"""Draw the segment layout with Pillow and DejaVu Sans."""

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


output = Path(__file__).resolve().parents[1] / "docs/assets/segment-layout.png"
font_dir = Path("/usr/share/fonts/truetype/dejavu")
regular = ImageFont.truetype(font_dir / "DejaVuSans.ttf", 27)
bold = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 27)
title = ImageFont.truetype(font_dir / "DejaVuSans-Bold.ttf", 34)

ink = "#173149"
green = "#28654c"
blue = "#24578a"
image = Image.new("RGB", (720, 870), "#f4f7fa")
draw = ImageDraw.Draw(image)

draw.text((360, 42), "One Puffin segment", anchor="mm", font=title, fill=ink)
draw.rounded_rectangle((66, 86, 615, 751), radius=20, fill="white", outline=ink, width=3)

components = [
    (".fast", "Fast field columns"),
    (".fieldnorm", "Encoded lengths"),
    (".idx", "Local postings"),
    (".pos", "Term positions"),
    (".store", "Stored documents"),
    (".term", "Term dictionary"),
]
suffix = ["Segment metadata", "Hotcache", "Puffin footer"]
rows = [*components, *((name, "") for name in suffix)]

for number, (label, description) in enumerate(rows):
    top = 105 + 70 * number
    is_footer = label == "Puffin footer"
    fill = "#ddede5" if is_footer else "#dce9f5"
    draw.rounded_rectangle((90, top, 566, top + 54), radius=10, fill=fill)
    draw.text((106, top + 27), label, anchor="lm", font=bold, fill=ink)
    if description:
        draw.text((280, top + 27), description, anchor="lm", font=regular, fill=ink)

first_row, last_blob, footer = 132, 622, 692
draw.line([(566, footer), (595, footer), (595, first_row)], fill=green, width=4)
for center in range(first_row, last_blob + 1, 70):
    draw.line([(575, center), (595, center)], fill=green, width=4)
    draw.polygon([(567, center), (577, center - 6), (577, center + 6)], fill=green)

draw.line([(66, 527), (38, 527), (38, 722), (66, 722)], fill=blue, width=5)
draw.line([(68, 777), (114, 777)], fill=blue, width=5)
draw.text((130, 777), "One suffix GET", anchor="lm", font=bold, fill=blue)
draw.line([(77, 822), (114, 822)], fill=green, width=4)
draw.polygon([(68, 822), (78, 816), (78, 828)], fill=green)
draw.text((130, 822), "Footer locates every blob", anchor="lm", font=regular, fill=green)

image.save(output, optimize=True)
