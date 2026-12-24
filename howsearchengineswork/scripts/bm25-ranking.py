"""Animate scoring, segment-local collection, and final top-k fetches."""

from PIL import Image, ImageDraw

from paper import (
    GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED, RULE, font,
    save_animation,
)


LABELS = ("Score matches", "Segment top k", "Merge winners", "Fetch documents")
SEGMENT_SCORES = (("Segment 1", "A   0.759", "C   0.134"), ("Segment 2", "B   0.677", ""))
STAGES = (
    ("Term frequency + field length shape each score", SEGMENT_SCORES),
    ("Each segment keeps its top k (k = 2)", SEGMENT_SCORES),
    ("Tantivy merges segment winners by score",
     (("Global top k", "A   0.759", "B   0.677"), ("Next", "C   0.134", ""))),
    ("Spock fetches only winning stored documents",
     (("Fetched", "A   0.759", "B   0.677"), ("Not fetched", "C   0.134", ""))),
)


def render(stage):
    image = Image.new("RGB", (800, 540), PAPER)
    draw = ImageDraw.Draw(image)
    draw.text((38, 33), "BM25 ranking across segments", font=font(31, True, "serif"), fill=INK)
    draw.text((38, 82), "Query: iceberg OR storage  ·  body field", font=font(21), fill=MUTED)
    draw.line((38, 118, 762, 118), fill=RULE, width=2)
    draw.rectangle((38, 134, 762, 199), fill=NAVY_FILL)
    draw.text((54, 142), "Snapshot statistics", font=font(17, True), fill=NAVY)
    draw.text((54, 170), "N=3   df(iceberg)=2   df(storage)=3   avg length=4",
              font=font(18, family="mono"), fill=INK)

    for index, label in enumerate(LABELS):
        x = 38 + index * 183
        state = RED if index == stage else INK if index < stage else MUTED
        draw.text((x, 227), f"{index + 1}. {label}", font=font(17, index == stage), fill=state)
        draw.line((x, 255, x + 168, 255), fill=RED if index == stage else RULE, width=2)

    title, rows = STAGES[stage]
    draw.text((38, 281), title, font=font(23, True, "serif"), fill=INK)
    for index, (label, first, second) in enumerate(rows):
        y = 326 + 59 * index
        color, fill = (GREEN, GREEN_FILL) if stage >= 2 and index == 0 else (NAVY, NAVY_FILL)
        draw.rectangle((38, y, 762, y + 50), fill=fill)
        draw.text((54, y + 12), label, font=font(20, True), fill=color)
        draw.text((347, y + 12), first, font=font(22, True, "mono"), fill=INK)
        draw.text((550, y + 12), second, font=font(22, True, "mono"), fill=INK)

    draw.line((38, 476, 762, 476), fill=RULE, width=2)
    draw.text((38, 488), "Scores shown for this exact-count illustrative path.", font=font(19), fill=MUTED)
    return image


if __name__ == "__main__":
    frames = [render(stage) for stage in range(len(STAGES))]
    save_animation("bm25-ranking", frames, [900, 900, 900, 1200], disposal=2)
