"""Plot cold query requests by segment count for the W1M S3 run."""

import json
from pathlib import Path

from PIL import Image, ImageDraw

from paper import ASSETS, INK, MUTED, NAVY, PAPER, RULE, font


RESULTS = Path(__file__).resolve().parents[2] / "website" / "data" / "w1m-s3.json"


def draw_requests(layouts):
    image = Image.new("RGB", (720, 460), PAPER)
    draw = ImageDraw.Draw(image)
    left, top, right, bottom = 78, 113, 688, 370
    ceiling = 80
    tick_font = font(24)

    draw.text((28, 27), "Mean S3 GETs per cold query", INK, font=font(29, True))
    draw.text((28, 61), "Includes opening the index", MUTED, font=tick_font)

    for tick in range(0, ceiling + 1, 20):
        y = bottom - round(tick * (bottom - top) / ceiling)
        draw.line((left, y, right, y), fill=RULE, width=2)
        draw.text((left - 12, y), str(tick), MUTED, font=tick_font, anchor="rm")

    step = (right - left) / len(layouts)
    for index, layout in enumerate(layouts):
        x = round(left + (index + 0.5) * step)
        mean = layout["gets_per_query_mean"]
        y = bottom - round(mean * (bottom - top) / ceiling)
        draw.rectangle((x - 44, y, x + 44, bottom), fill=NAVY)
        draw.text((x, y - 8), f"{mean:.1f}", INK, font=font(30, True), anchor="mb")
        draw.text((x, bottom + 11), str(layout["n"]), INK, font=tick_font, anchor="mt")

    draw.text(((left + right) // 2, 419), "Segments before merge", INK, font=tick_font, anchor="mt")
    return image


if __name__ == "__main__":
    layouts = json.loads(RESULTS.read_text())["segments"]
    draw_requests(layouts).save(ASSETS / "ingestion.png", optimize=True)
