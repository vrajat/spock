"""Animate query analysis, postings, scoring, merging, and fetch."""

from PIL import Image, ImageDraw

from paper import (
    GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED, RULE, WHITE,
    font, save_animation,
)


LABELS = ("Analyze", "Read postings", "Score + top k", "Merge winners", "Fetch documents")
POSTINGS = (
    ("Segment 1", "iceberg → A", "storage → A, C"),
    ("Segment 2", "iceberg → B", "storage → B"),
)
SCORES = (("Segment 1", (("A", "0.759"), ("C", "0.134"))), ("Segment 2", (("B", "0.677"),)))
HITS = (("A", "0.759", "“Iceberg storage”"), ("B", "0.677", "“Iceberg Iceberg storage on object stores”"))


def render(stage):
    image = Image.new("RGB", (800, 540), PAPER)
    draw = ImageDraw.Draw(image)

    def label(x, y, text, size=20, color=INK, *, bold=False, family="sans"):
        draw.text((x, y), text, font=font(size, bold, family), fill=color)

    def section(x, title, subtitle):
        draw.rectangle((x, 220, x + 348, 399), fill=WHITE, outline=RULE, width=2)
        label(x + 16, 231, title, 22, bold=True, family="serif")
        label(x + 16, 264, subtitle, 16, MUTED)

    label(34, 25, "HOW A QUERY RUNS", 16, RED, bold=True)
    label(34, 50, "From query text to ranked results", 31, bold=True, family="serif")
    draw.rectangle((34, 104, 766, 151), fill=NAVY_FILL)
    label(49, 115, "body: iceberg OR storage", 21, NAVY, family="mono")
    label(671, 115, "k = 2", 21, NAVY, family="mono")
    for index, step in enumerate(LABELS):
        x = 34 + 146 * index
        color = RED if index == stage else INK if index < stage else MUTED
        label(x, 171, f"{index + 1}. {step}", 14, color, bold=index == stage)
        draw.line((x, 198, x + 138, 198), fill=RED if index == stage else RULE, width=2)

    if stage == 0:
        label(34, 230, "The parser builds two OR clauses from the analyzed terms.", 23)
        for x, term in ((34, "iceberg"), (450, "storage")):
            draw.rectangle((x, 290, x + 316, 375), fill=WHITE, outline=NAVY, width=2)
            label(x + 22, 314, f"body: {term}", 23, NAVY, family="mono")
        label(381, 320, "OR", 22, GREEN, bold=True)
    elif stage == 1:
        for x, (title, first, second) in zip((34, 418), POSTINGS):
            section(x, title, "Read postings and combine matches")
            label(x + 16, 301, first, 21, NAVY, family="mono")
            label(x + 16, 341, second, 21, GREEN, family="mono")
        label(34, 422, "Matched documents: A, C in Segment 1 · B in Segment 2", 21)
    elif stage == 2:
        for x, (title, rows) in zip((34, 418), SCORES):
            section(x, title, "Score and collect up to two hits")
            for index, (doc, score) in enumerate(rows):
                label(x + 16, 297 + index * 29, f"{doc}   score {score}", 21, family="mono")
            top_docs = ", ".join(doc for doc, _ in rows)
            label(x + 16, 365, f"Local top 2: {top_docs}", 19, NAVY, bold=True)
        label(34, 422, "Scores and document references are ready in the same pass.", 21)
    elif stage == 3:
        label(34, 230, "Merge the winners from both segments.", 23)
        for x, (doc, score, _) in zip((34, 418), HITS):
            draw.rectangle((x, 286, x + 348, 390), fill=GREEN_FILL, outline=GREEN, width=2)
            label(x + 16, 299, f"Doc {doc}", 23, GREEN, bold=True, family="serif")
            label(x + 16, 340, f"score {score}", 21, family="mono")
        label(34, 422, "The merged top 2 references are A and B.", 21)
    else:
        label(34, 230, "Fetch stored text only for the final references.", 23)
        for index, (doc, score, source) in enumerate(HITS):
            y = 278 + index * 66
            draw.rectangle((34, y, 766, y + 52), fill=GREEN_FILL)
            label(49, y + 12, f"{doc}  ·  {score}", 21, GREEN, bold=True, family="mono")
            label(232, y + 12, source, 21, family="serif")
        label(34, 433, "Postings guided matching and ranking. Text was fetched after top-k.", 19, NAVY)

    draw.line((34, 486, 766, 486), fill=RULE, width=2)
    label(34, 502, "Spock · Tantivy", 16, MUTED)
    return image


if __name__ == "__main__":
    frames = [render(stage) for stage in range(len(LABELS))]
    save_animation("query-execution", frames, [1600, 1800, 1900, 1500, 2200], disposal=2)
