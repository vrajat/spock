"""Animate phrase positions and the Tantivy components read by a query."""

from PIL import Image, ImageDraw

from paper import (
    GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED, RULE, WHITE,
    font, save_animation,
)


def diagram(name, title, query, headings, stages):
    frames = []
    for step, (rows, caption) in enumerate(stages):
        image = Image.new("RGB", (800, 540), PAPER)
        draw = ImageDraw.Draw(image)

        def box(bounds, fill=WHITE, border=RULE):
            draw.rectangle(bounds, fill=fill, outline=border, width=2)

        def text(x, y, value, size, color=INK, bold=False, family="sans"):
            draw.text((x, y), value, fill=color, font=font(size, bold, family))

        text(30, 29, title, 29, INK, True, "serif")
        text(30, 83, query, 22)
        draw.line((30, 120, 770, 120), fill=RULE, width=2)
        for x, heading in zip((52, 310, 544), headings):
            text(x, 139, heading, 18, MUTED, True)

        for i, (label, left, right, active) in enumerate(rows):
            y = 172 + i * 72
            fill, border = (NAVY_FILL, NAVY) if active else (WHITE, RULE)
            if active and step == len(stages) - 1:
                fill, border = GREEN_FILL, GREEN
            box((30, y, 770, y + 61), fill, border)
            for x, value in zip((52, 310, 544), (label, left, right)):
                text(x, y + 17, value, 21, border if active else INK, x == 52)

        text(30, 485, caption, 20)
        for i in range(len(stages)):
            x = 30 + 23 * i
            draw.line((x, 522, x + 15, 522), fill=RED if i == step else RULE, width=3)
        frames.append(image)

    save_animation(name, frames, [2600] * (len(frames) - 1) + [4200])


phrase_rows = (
    ("iceberg", "A [1]", "B [1, 2]"),
    ("storage", "A [2], C [1]", "B [3]"),
    ("Shared docs", "A", "B"),
    ("Adjacent in order", "A: 1 → 2", "B: 2 → 3"),
)
diagram(
    "phrase-positions", "Phrase matching in Spock", 'body: "iceberg storage"',
    ("Read or check", "Segment 1", "Segment 2"),
    [
        ([(*row, i < 2) for i, row in enumerate(phrase_rows[:2])],
         "Read postings and positions for the two analyzed terms."),
        ([(*row, i == 2) for i, row in enumerate(phrase_rows[:3])],
         "Intersect the lists by document within each segment."),
        ([(*row, i == 3) for i, row in enumerate(phrase_rows)],
         "Keep A and B because storage follows iceberg by one position."),
    ],
)

segment_rows = (
    ("Dictionary", "Look up the terms", "iceberg, storage"),
    ("Postings + positions", "Find phrase matches", "A: 1 → 2"),
    ("Field norms", "Score with BM25", "A: 2 body tokens"),
    ("Stored fields", "Fetch selected hit", "Iceberg storage"),
)
diagram(
    "segment-components", "Inside a Tantivy segment in Spock",
    "Segment 1 contains A and C",
    ("Segment component", "Read purpose", "Example"),
    [
        ([(*row, i < 2) for i, row in enumerate(segment_rows)],
         "Read the inverted index to find the phrase in document A."),
        ([(*row, i == 2) for i, row in enumerate(segment_rows)],
         "Score the match using field length and collection statistics."),
        ([(*row, i == 3) for i, row in enumerate(segment_rows)],
         "Use the selected hit’s local ID to read its stored text."),
    ],
)
