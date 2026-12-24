"""Animate the term dictionary and postings read in each segment."""

from PIL import Image, ImageDraw

from paper import (
    GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RULE, WHITE, font,
    save_animation,
)


STEPS = (
    ("Analyze query", "The reader analyzes the query into two terms and an OR."),
    ("Find terms", "The reader looks up both terms in each segment’s dictionary."),
    ("Read postings", "Dictionary entries point to postings inside each segment file."),
    ("Match docs", "OR takes the union of live matches within each segment."),
)


def render(stage, progress=None):
    image = Image.new("RGB", (800, 540), PAPER)
    draw = ImageDraw.Draw(image)

    def label(x, y, value, size=22, color=INK, bold=False, anchor="la", family="sans"):
        draw.text((x, y), value, font=font(size, bold, family), fill=color, anchor=anchor)

    def card(bounds, fill=WHITE, outline=RULE):
        draw.rectangle(bounds, fill=fill, outline=outline, width=2)

    def arrow(x, top, bottom, step):
        color = NAVY if stage >= step else RULE
        draw.line((x, top, x, bottom - 6), fill=color, width=3)
        draw.polygon([(x - 6, bottom - 8), (x + 6, bottom - 8), (x, bottom)], fill=color)
        if stage == step and progress is not None:
            y = top + progress * (bottom - top - 6)
            draw.ellipse((x - 5, y - 5, x + 5, y + 5), fill=NAVY)

    draw.line((30, 98, 770, 98), fill=RULE, width=2)
    label(30, 31, "Spock reader", 27, INK, True, family="serif")
    label(30, 65, "body: iceberg OR storage", 22, NAVY, family="mono")
    label(746, 56, "QUERY", 18, NAVY, True, "ra")
    draw.line((400, 98, 400, 113), fill=NAVY if stage else RULE, width=3)
    draw.line((209, 113, 591, 113), fill=NAVY if stage else RULE, width=3)

    for x, title, docs, postings in (
        (30, "Segment 1", "A, C", ("A [1]", "A [2], C [1]")),
        (412, "Segment 2", "B", ("B [1, 2]", "B [3]")),
    ):
        midpoint = x + 179
        arrow(midpoint, 113, 133, 1)
        card((x, 136, x + 358, 391))
        label(x + 18, 147, title, 24, INK, True)
        label(x + 18, 180, "Puffin file · object storage", 19, MUTED)
        card((x + 13, 216, x + 345, 258), NAVY_FILL if stage >= 1 else PAPER,
             NAVY if stage >= 1 else RULE)
        label(x + 25, 226, "Dictionary", 20, NAVY, True)
        label(x + 331, 226, "iceberg, storage", 18, INK, False, "ra")
        arrow(midpoint, 258, 279, 2)
        card((x + 13, 281, x + 345, 376), NAVY_FILL if stage >= 2 else PAPER,
             NAVY if stage >= 2 else RULE)
        label(x + 25, 288, "Postings", 20, NAVY, True)
        for y, term, data in zip((317, 343), ("iceberg", "storage"), postings):
            label(x + 25, y, term, 19, MUTED)
            label(x + 145, y, data, 19)
        arrow(midpoint, 391, 412, 3)
        card((x, 413, x + 358, 453), GREEN_FILL if stage == 3 else WHITE,
             GREEN if stage == 3 else RULE)
        label(x + 17, 422, "Live matches", 20, GREEN if stage == 3 else MUTED, True)
        label(x + 337, 422, docs if stage == 3 else "—", 20, GREEN, True, "ra")

    label(30, 469, STEPS[stage][1], 21, INK)
    for i, (step, _) in enumerate(STEPS):
        x = 30 + 189 * i
        card((x, 503, x + 173, 530), NAVY_FILL if i == stage else WHITE,
             NAVY if i == stage else RULE)
        label(x + 86, 507, step, 16, NAVY if i == stage else MUTED, i == stage, "ma")

    return image


if __name__ == "__main__":
    frames, durations = [], []
    for stage, hold in enumerate((2100, 2100, 2400, 3300)):
        if stage > 0:
            for frame in range(7):
                frames.append(render(stage, frame / 6))
                durations.append(70)
        frames.append(render(stage))
        durations.append(hold)

    save_animation("segment-postings", frames, durations)
