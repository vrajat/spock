"""Animate the write path: buffer, unreferenced files, the commit, the reader."""

from PIL import Image, ImageDraw

from paper import (
    GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED, RED_FILL,
    RULE, WHITE, font, save_animation,
)

SIZE = (800, 540)
STEPS = ("Buffer", "Flush + queue", "Commit", "Read")
OPS = (("delete old B", "k"), ("add B′", "k+1"), ("add C", "k+2"))

KICKER = font(16, True)
TITLE = font(31, True, "serif")
STEP = font(15, True)
BATCH = font(20, family="mono")
CARD = font(21, True)
ROW = font(19, family="mono")
SMALL = font(16)
BOLD16 = font(16, True)
CHIP = font(15, True)
MONO18 = font(18, family="mono")
TAKEAWAY = font(19)

READ = (NAVY_FILL, NAVY)
LIVE = (GREEN_FILL, GREEN)
DELETED = (RED_FILL, RED)
PLAIN = (WHITE, RULE)


def label(draw, x, y, text, f, color, anchor="la", limit=None):
    """Draw `text` and assert it fits: `limit` is the max right edge for `la`
    anchors and the min left edge for `ra` anchors."""
    if limit is not None:
        width = draw.textlength(text, font=f)
        end = x + width if anchor == "la" else x - width
        assert end <= limit if anchor == "la" else end >= limit, (text, end, limit)
    draw.text((x, y), text, font=f, fill=color, anchor=anchor)


def card(draw, rect, title, colors, cards):
    x0, y0, x1, y1 = rect
    assert 28 <= x0 < x1 <= 772 and 210 <= y0 < y1 <= 470, rect
    for other in cards:
        assert rect[0] >= other[2] or rect[2] <= other[0] or \
            rect[1] >= other[3] or rect[3] <= other[1], (rect, other)
    cards.append(rect)
    draw.rectangle(rect, fill=colors[0], outline=colors[1], width=2)
    label(draw, x0 + 16, y0 + 12, title, CARD, INK, limit=x1 - 16)
    return x0 + 16, x1 - 16


def chip(draw, x, y, text, fill, outline, color, limit):
    width = draw.textlength(text, font=CHIP) + 18
    assert x + width <= limit, (text, x + width, limit)
    draw.rectangle((x, y, x + width, y + 26), fill=fill, outline=outline, width=2)
    draw.text((x + 9, y + 5), text, font=CHIP, fill=color)


def arrow(draw, points, color=NAVY):
    draw.line(points, fill=color, width=3)
    x, y = points[-1]
    draw.polygon([(x, y), (x - 10, y - 6), (x - 10, y + 6)], fill=color)


def scaffold(stage, takeaway):
    image = Image.new("RGB", SIZE, PAPER)
    draw = ImageDraw.Draw(image)
    label(draw, 34, 22, "HOW A WRITE RUNS", KICKER, RED)
    label(draw, 34, 46, "One batch, one publish point", TITLE, INK, limit=732)
    draw.rectangle((34, 100, 766, 148), fill=NAVY_FILL)
    label(draw, 49, 113, "delete old B → add B′ → add C", BATCH, NAVY, limit=508)
    label(draw, 751, 113, "opstamps k, k+1, k+2", BATCH, NAVY, anchor="ra", limit=498)
    for index, step in enumerate(STEPS):
        x = 34 + 191 * index
        color = RED if index == stage else INK if index < stage else MUTED
        label(draw, x, 166, f"{index + 1}. {step}", STEP, color, limit=x + 173)
        draw.line((x, 193, x + 173, 193), fill=RED if index == stage else RULE, width=2)
    draw.line((34, 486, 766, 486), fill=RULE, width=2)
    label(draw, 34, 500, "Spock · Tantivy", font(16), MUTED)
    label(draw, 34, 442, takeaway, TAKEAWAY, INK, limit=766)
    return image, draw


def buffer():
    image, draw = scaffold(0, "Adds buffer in one arena; the delete only gets a stamp.")
    cards = []
    for index, (op, stamp) in enumerate(OPS):
        x = 34 + 233 * index
        colors = DELETED if index == 0 else PLAIN
        draw.rectangle((x, 214, x + 232, 256), fill=colors[0], outline=colors[1], width=2)
        label(draw, x + 14, 223, op, MONO18, INK, limit=x + 218)
        label(draw, x + 218, 223, stamp, MONO18, MUTED, anchor="ra", limit=x + 148)
    arrow(draw, [(150, 256), (150, 292)])
    arrow(draw, [(400, 256), (466, 292)])
    arrow(draw, [(650, 256), (622, 292)])
    left, right = card(draw, (34, 294, 376, 430), "Delete queue", PLAIN, cards)
    label(draw, left, 342, "delete old B · k", ROW, RED, limit=right)
    label(draw, left, 370, "stamped, not applied", SMALL, MUTED, limit=right)
    label(draw, left, 396, "each segment keeps a cursor", SMALL, MUTED, limit=right)
    left, right = card(draw, (414, 294, 766, 430), "Worker arena", PLAIN, cards)
    label(draw, left, 342, "B′ · k+1", ROW, INK, limit=right)
    label(draw, left, 370, "C · k+2", ROW, INK, limit=right)
    label(draw, left, 396, "not searchable yet", SMALL, MUTED, limit=right)
    return image


def flushed():
    image, draw = scaffold(
        1, "S2’s files exist, referenced by nothing; the delete is only queued."
    )
    cards = []
    left, right = card(draw, (34, 214, 376, 344), "Current meta.json", READ, cards)
    label(draw, left, 264, "segments: S1", ROW, NAVY, limit=right)
    label(draw, left, 296, "readers still open this list", SMALL, MUTED, limit=right)
    left, right = card(draw, (414, 214, 766, 344), "Segment S2 · on disk", PLAIN, cards)
    label(draw, left, 264, "files: .idx · .pos · .store", MONO18, MUTED, limit=right)
    label(draw, left, 292, "holds B′ (k+1) and C (k+2)", MONO18, INK, limit=right)
    chip(draw, left, 312, "referenced by nothing", RED_FILL, RED, RED, right)
    left, right = card(draw, (34, 358, 376, 434), "Segment S1", PLAIN, cards)
    label(draw, left, 398, "A · old B · unchanged", MONO18, INK, limit=right)
    left, right = card(draw, (414, 358, 766, 434), "Delete queue", PLAIN, cards)
    label(draw, left, 398, "delete old B · k · queued", MONO18, RED, limit=right)
    return image


def committed():
    image, draw = scaffold(
        2, "Old B is hidden in S1, and one atomic swap publishes both segments."
    )
    cards = []
    left, right = card(draw, (34, 214, 376, 344), "New meta.json", READ, cards)
    label(draw, left, 264, "S1 with its .del", ROW, NAVY, limit=right)
    label(draw, left, 292, "S2 (B′, C)", ROW, NAVY, limit=right)
    chip(draw, left, 314, "atomic replace", GREEN_FILL, GREEN, GREEN, right)
    left, right = card(draw, (414, 214, 766, 344), "Segment S1", PLAIN, cards)
    label(draw, left, 264, "A", ROW, INK, limit=right - 80)
    label(draw, right, 264, "alive", BOLD16, GREEN, anchor="ra", limit=left + 60)
    label(draw, left, 292, "old B", ROW, INK, limit=right - 80)
    label(draw, right, 292, "hidden", BOLD16, RED, anchor="ra", limit=left + 60)
    chip(draw, left, 314, ".del [1, 0]", RED_FILL, RED, RED, right)
    left, right = card(draw, (34, 358, 376, 434), "The commit", PLAIN, cards)
    label(draw, left, 394, "applies the queued delete", SMALL, INK, limit=right)
    label(draw, left, 412, "updates the segment list", SMALL, INK, limit=right)
    left, right = card(draw, (414, 358, 766, 434), "Segment S2", LIVE, cards)
    label(draw, left, 394, "B′ · C", ROW, GREEN, limit=right)
    label(draw, left, 412, "listed and searchable", BOLD16, GREEN, limit=right)
    return image


def reader():
    image, draw = scaffold(
        3, "A reader that reloads finds A, B′ and C; old B cannot match."
    )
    cards = []
    left, right = card(draw, (34, 214, 420, 434), "Segment S1", PLAIN, cards)
    label(draw, left, 266, "A", ROW, INK, limit=right - 80)
    label(draw, right, 266, "alive", BOLD16, GREEN, anchor="ra", limit=left + 60)
    label(draw, left, 296, "old B", ROW, INK, limit=right - 80)
    label(draw, right, 296, "hidden", BOLD16, RED, anchor="ra", limit=left + 60)
    chip(draw, left, 326, ".del [1, 0]", RED_FILL, RED, RED, right)
    label(draw, left, 374, "postings remain; the bitset filters", SMALL, MUTED, limit=right)
    left, right = card(draw, (456, 214, 766, 434), "Segment S2", LIVE, cards)
    label(draw, left, 266, "B′", ROW, GREEN, limit=right - 80)
    label(draw, right, 266, "visible", BOLD16, GREEN, anchor="ra", limit=left + 60)
    label(draw, left, 296, "C", ROW, GREEN, limit=right - 80)
    label(draw, right, 296, "visible", BOLD16, GREEN, anchor="ra", limit=left + 60)
    chip(draw, left, 326, "no .del", GREEN_FILL, GREEN, GREEN, right)
    label(draw, left, 374, "inserted after the delete", SMALL, GREEN, limit=right)
    return image


if __name__ == "__main__":
    frames = [buffer(), flushed(), committed(), reader()]
    save_animation(
        "write-execution",
        frames,
        [2400, 2600, 2800, 3200],
        still=frames[-1],
        disposal=2,
    )
