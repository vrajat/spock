"""Animate the cursors of a two-term postings intersection."""

from PIL import Image, ImageDraw

from paper import (
    GRAY_FILL, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED, RULE, WHITE,
    font, save_animation,
)


CAPTIONS = (
    "Start at the first ID in both lists.",
    "A = A → match document A.",
    "A matches. Move both cursors forward.",
    "The iceberg list ends. Segment 1 returns A.",
)


def render(stage):
    image = Image.new("RGB", (800, 540), PAPER)
    draw = ImageDraw.Draw(image)
    draw.text((38, 31), "SORTED POSTINGS · SEGMENT 1", font=font(17, True), fill=RED)
    draw.text((38, 58), "AND query: iceberg AND storage", font=font(30, True, "serif"), fill=INK)
    draw.text((38, 107), "Advance the cursor with the smaller document ID.",
              font=font(21), fill=MUTED)
    draw.line((38, 143, 762, 143), fill=RULE, width=2)

    for y, term, docs, color in ((184, "iceberg", "A", NAVY), (288, "storage", "AC", GREEN)):
        draw.text((38, y - 25), term, font=font(19, True, "mono"), fill=INK)
        draw.rectangle((38, y, 762, y + 64), fill=GRAY_FILL, outline=RULE, width=1)
        for x, doc in zip((128, 337), docs):
            active = (stage < 3 and doc == "A") or (stage == 3 and doc == "C")
            fill = WHITE
            if active:
                fill = GREEN_FILL if stage == 2 else NAVY_FILL
            draw.rectangle((x, y + 10, x + 72, y + 54), fill=fill, outline=color, width=2)
            draw.text((x + 36, y + 32), doc, font=font(23, True, "mono"), fill=color, anchor="mm")
            if active:
                draw.polygon(((x - 20, y + 24), (x - 20, y + 40), (x - 9, y + 32)), fill=color)

    draw.line((38, 381, 762, 381), fill=RULE, width=2)
    draw.text((38, 400), CAPTIONS[stage], font=font(23, True, "serif"), fill=GREEN if stage == 2 else INK)
    draw.text((38, 461), "Segment 2: [B] ∩ [B] → B", font=font(20, True), fill=NAVY)
    draw.text((762, 464), "Spock · Tantivy", font=font(16), fill=MUTED, anchor="ra")
    return image


if __name__ == "__main__":
    frames = [render(stage) for stage in range(len(CAPTIONS))]
    save_animation("postings-intersection", frames, [1400, 1500, 1700, 2300], disposal=2)
