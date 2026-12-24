"""Draw the segment layout."""

from PIL import Image, ImageDraw

from paper import ASSETS, GREEN, GREEN_FILL, INK, NAVY, NAVY_FILL, PAPER, RULE, WHITE, font


regular = font(26)
bold = font(26, True)
component_font = font(24, family="mono")
title = font(34, True, "serif")
image = Image.new("RGB", (720, 870), PAPER)
draw = ImageDraw.Draw(image)

draw.text((360, 42), "One Puffin segment", anchor="mm", font=title, fill=INK)
draw.line((38, 71, 682, 71), fill=RULE, width=2)
draw.rectangle((66, 86, 615, 751), fill=WHITE, outline=RULE, width=2)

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
    fill = GREEN_FILL if is_footer else NAVY_FILL
    draw.rectangle((90, top, 566, top + 54), fill=fill)
    draw.text((106, top + 27), label, anchor="lm", font=component_font if description else bold, fill=INK)
    if description:
        draw.text((280, top + 27), description, anchor="lm", font=regular, fill=INK)

first_row, last_blob, footer = 132, 622, 692
draw.line([(566, footer), (595, footer), (595, first_row)], fill=GREEN, width=4)
for center in range(first_row, last_blob + 1, 70):
    draw.line([(575, center), (595, center)], fill=GREEN, width=4)
    draw.polygon([(567, center), (577, center - 6), (577, center + 6)], fill=GREEN)

draw.line([(66, 527), (38, 527), (38, 722), (66, 722)], fill=NAVY, width=5)
draw.line([(68, 777), (114, 777)], fill=NAVY, width=5)
draw.text((130, 777), "One suffix GET", anchor="lm", font=bold, fill=NAVY)
draw.line([(77, 822), (114, 822)], fill=GREEN, width=4)
draw.polygon([(68, 822), (78, 816), (78, 828)], fill=GREEN)
draw.text((130, 822), "Footer locates every blob", anchor="lm", font=regular, fill=GREEN)

image.save(ASSETS / "segment-layout.png", optimize=True)
