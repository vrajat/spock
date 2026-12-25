"""Animate the batching choice: one publish or ten, and the read fan-out each leaves."""

from PIL import Image, ImageDraw

from paper import (
    GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL, PAPER, RED, RULE, WHITE,
    font, save_animation,
)

SIZE = (800, 540)
STEPS = ("Same input", "Publish", "Read fan-out", "Pay")
FLAT = "Cold p50 stayed close: 370.0 vs 380.6 ms — one round’s GETs run in parallel."
TEN_X = [423 + 34 * index for index in range(10)]  # left edges of the ten segment boxes
TEN_CX = [x + 14 for x in TEN_X]  # their centers

KICKER = font(16, True)
TITLE = font(31, True, "serif")
STEP = font(16, True)
BAND = font(20, family="mono")
CARD = font(19, True)
SUB = font(16, family="mono")
BOX = font(18, True)
DIGIT = font(16, True, "mono")
QUERY = font(17, True)
COUNT = font(16, family="mono")
NOTE = font(16)
SUBNOTE = font(16)
FOOT = font(16)

READ = (NAVY_FILL, NAVY)
LIVE = (GREEN_FILL, GREEN)
PLAIN = (WHITE, RULE)


def label(draw, x, y, text, f, color, anchor="la", limit=None):
    """Draw `text` and assert it fits: `limit` is the max right edge for `la`
    anchors and the min left edge for `ra` anchors."""
    if limit is not None:
        width = draw.textlength(text, font=f)
        end = x + width if anchor == "la" else x - width
        assert end <= limit if anchor == "la" else end >= limit, (text, end, limit)
    draw.text((x, y), text, font=f, fill=color, anchor=anchor)


def center(draw, cx, y, text, f, color, span, anchor="ma"):
    """Draw `text` centered on `cx` and assert it fits in `span`."""
    width = draw.textlength(text, font=f)
    assert width <= span, (text, width, span)
    draw.text((cx, y), text, font=f, fill=color, anchor=anchor)


def arrow(draw, start, end, color=NAVY, width=3):
    """A shaft whose arrowhead points along the shaft, for fans and straights."""
    draw.line([start, end], fill=color, width=width)
    (x0, y0), (x1, y1) = start, end
    dx, dy = x1 - x0, y1 - y0
    norm = (dx * dx + dy * dy) ** 0.5
    ux, uy = dx / norm, dy / norm
    bx, by = x1 - ux * 13, y1 - uy * 13
    draw.polygon(
        [(x1, y1), (bx - uy * 7, by + ux * 7), (bx + uy * 7, by - ux * 7)],
        fill=color,
    )


def scaffold(stage, note, subnote=None):
    image = Image.new("RGB", SIZE, PAPER)
    draw = ImageDraw.Draw(image)
    label(draw, 34, 22, "INGESTION IN SEARCH ENGINES", KICKER, RED)
    label(draw, 34, 46, "Batch size chooses the layout", TITLE, INK, limit=732)
    draw.rectangle((34, 100, 766, 148), fill=NAVY_FILL)
    label(draw, 49, 113, "input: 1,000,000 documents", BAND, NAVY, limit=520)
    label(draw, 751, 113, "W1M on S3", BAND, NAVY, anchor="ra", limit=640)
    for index, step in enumerate(STEPS):
        x = 34 + 191 * index
        color = RED if index == stage else INK if index < stage else MUTED
        label(draw, x, 166, f"{index + 1}. {step}", STEP, color, limit=x + 173)
        draw.line(
            (x, 193, min(x + 173, 766), 193),
            fill=RED if index == stage else RULE,
            width=2,
        )
    label(draw, 34, 442, note, NOTE, INK, limit=766)
    if subnote is not None:
        label(draw, 34, 463, subnote, SUBNOTE, MUTED, limit=766)
    draw.line((34, 486, 766, 486), fill=RULE, width=2)
    label(draw, 34, 500, "Spock · Tantivy", FOOT, MUTED)
    return image, draw


def input_arrows(draw):
    """The one input reaches both schedules; the client picks one."""
    arrow(draw, (210, 148), (210, 222), MUTED, 2)
    arrow(draw, (596, 148), (596, 222), MUTED, 2)


def schedule(draw):
    for x0, title, sub in (
        (34, "One publish", "1 batch × 1,000,000 docs"),
        (414, "Ten publishes", "10 batches × 100,000 docs"),
    ):
        draw.rectangle((x0, 222, x0 + 352, 276), fill=PLAIN[0], outline=PLAIN[1], width=2)
        label(draw, x0 + 16, 228, title, CARD, INK, limit=x0 + 336)
        label(draw, x0 + 16, 250, sub, SUB, MUTED, limit=x0 + 336)


def publishes(draw):
    """Each batch publishes one segment: one arrow on the left, ten on the right."""
    arrow(draw, (210, 276), (210, 306), GREEN)
    for cx in TEN_CX:
        arrow(draw, (590, 276), (cx, 306), GREEN)


def segments(draw):
    draw.rectangle((34, 306, 386, 354), fill=LIVE[0], outline=LIVE[1], width=2)
    center(draw, 210, 320, "1 segment", BOX, GREEN, 336)
    for index, x in enumerate(TEN_X):
        draw.rectangle((x, 306, x + 28, 354), fill=LIVE[0], outline=LIVE[1], width=2)
        center(draw, x + 14, 330, str(index + 1), DIGIT, GREEN, 24, anchor="mm")


def queries(draw):
    """One cold query opens every live segment: the read fan-out mirrors the publish fan."""
    for x0, count in ((34, "mean 16.9 GETs · open included"), (414, "mean 68.9 GETs · open included")):
        draw.rectangle((x0, 388, x0 + 352, 436), fill=READ[0], outline=READ[1], width=2)
        center(draw, x0 + 176, 397, "one cold query", QUERY, NAVY, 336)
        center(draw, x0 + 176, 418, count, COUNT, NAVY, 336)
    arrow(draw, (210, 388), (210, 354), NAVY)
    for cx in TEN_CX:
        arrow(draw, (590, 388), (cx, 354), NAVY)


def layout(stage, note, subnote=None):
    image, draw = scaffold(stage, note, subnote)
    input_arrows(draw)
    schedule(draw)
    if stage >= 1:
        publishes(draw)
        segments(draw)
    if stage >= 2:
        queries(draw)
    return image


if __name__ == "__main__":
    frames = [
        layout(0, "The corpus is fixed; the client picks the schedule."),
        layout(1, "Every batch of documents ends as one published segment — ten batches leave ten."),
        layout(2, FLAT),
        layout(3, FLAT, "$0.0067 vs $0.0276 per 1,000 cold queries · warm p50 1.99 → 4.49 ms"),
    ]
    save_animation(
        "ingestion",
        frames,
        [2400, 2600, 2800, 3600],
        still=frames[-1],
        disposal=2,
    )
