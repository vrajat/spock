"""Draw how Tantivy checks the term dictionary inside an opened segment.

The opened segment is the read boundary. The dictionary is consulted inside
it; an absent term ends there with no postings read, while a present entry
points to postings.
"""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, GREEN_FILL, INK, MUTED, NAVY, NAVY_FILL,
    PAPER, RED, font,
)


WIDTH, HEIGHT = 720, 300
SEGMENT = (266, 32, 698, 264)


def check_fit(draw, text, fnt, x0, x1, pad=8):
    width = draw.textlength(text, font=fnt)
    assert width <= (x1 - x0) - 2 * pad, (
        f"{text!r} ({width:.1f}px) does not fit {x1 - x0}px box"
    )


def cross(draw, cx, cy, color, width=3, radius=6):
    draw.line(
        (cx - radius, cy - radius, cx + radius, cy + radius),
        fill=color, width=width,
    )
    draw.line(
        (cx - radius, cy + radius, cx + radius, cy - radius),
        fill=color, width=width,
    )


def arrow(draw, x0, x1, cy, color):
    draw.line((x0, cy, x1 - 8, cy), fill=color, width=2)
    draw.polygon(
        ((x1 - 9, cy - 5), (x1, cy), (x1 - 9, cy + 5)),
        fill=color,
    )


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    # The opened segment: a bold container marking the read boundary.
    sx0, sy0, sx1, sy1 = SEGMENT
    draw.rectangle((sx0, sy0, sx1, sy1), fill=GRAY_FILL, outline=MUTED, width=3)

    edge_label = "opened segment"
    edge_font = font(18, True)
    check_fit(draw, edge_label, edge_font, sx0, sx1, pad=16)
    edge_w = draw.textlength(edge_label, font=edge_font)
    edge_x = sx0 + 22
    draw.rectangle(
        (edge_x - 8, sy0 - 13, edge_x + edge_w + 8, sy0 + 13),
        fill=GRAY_FILL,
    )
    draw.text((edge_x, sy0), edge_label, font=edge_font, fill=INK, anchor="lm")

    # The term dictionary and postings, both inside the opened segment.
    dict_x0, dict_x1 = 310, 500
    dict_y0, dict_y1 = 108, 188
    draw.rectangle(
        (dict_x0, dict_y0, dict_x1, dict_y1),
        fill=NAVY_FILL, outline=NAVY, width=2,
    )
    dict_text = "term dictionary"
    dict_font = font(18)
    check_fit(draw, dict_text, dict_font, dict_x0, dict_x1)
    draw.text(
        ((dict_x0 + dict_x1) / 2, (dict_y0 + dict_y1) / 2),
        dict_text, font=dict_font, fill=INK, anchor="mm",
    )

    post_x0, post_x1 = 572, 684
    post_y0, post_y1 = 120, 176
    draw.rectangle(
        (post_x0, post_y0, post_x1, post_y1),
        fill=GREEN_FILL, outline=GREEN, width=2,
    )
    post_text = "postings"
    post_font = font(18)
    check_fit(draw, post_text, post_font, post_x0, post_x1)
    draw.text(
        ((post_x0 + post_x1) / 2, (post_y0 + post_y1) / 2),
        post_text, font=post_font, fill=INK, anchor="mm",
    )

    # The absent-term branch arrives from the left and ends at the dictionary.
    absent_y = 120
    absent_label = "absent term"
    absent_label_font = font(16)
    absent_note = "absent: no postings read"
    absent_note_font = font(16)
    check_fit(draw, absent_label, absent_label_font, 30, 134, pad=0)
    check_fit(draw, absent_note, absent_note_font, 30, sx0 - 16, pad=0)
    draw.text((30, absent_y), absent_label, font=absent_label_font, fill=INK, anchor="lm")
    label_w = draw.textlength(absent_label, font=absent_label_font)
    draw.text((30, 90), absent_note, font=absent_note_font, fill=INK, anchor="lm")
    arrow(draw, 30 + label_w + 8, dict_x0, absent_y, MUTED)
    cross(draw, dict_x0 - 16, absent_y, RED)

    # The present-term branch arrives at the dictionary and continues to postings.
    present_y = 148
    present_label = "timeout"
    present_label_font = font(18, True)
    check_fit(draw, present_label, present_label_font, 30, 116, pad=0)
    draw.text((30, present_y), present_label, font=present_label_font, fill=INK, anchor="lm")
    present_w = draw.textlength(present_label, font=present_label_font)
    arrow(draw, 30 + present_w + 8, dict_x0, present_y, MUTED)

    arrow(draw, dict_x1 + 4, post_x0 - 4, present_y, MUTED)

    entry_note = "entry points to postings"
    entry_note_font = font(16)
    check_fit(draw, entry_note, entry_note_font, sx0, sx1, pad=30)
    draw.text(
        ((dict_x1 + post_x0) / 2, 202),
        entry_note, font=entry_note_font, fill=INK, anchor="mm",
    )

    image.save(ASSETS / "partitioning-tantivy.png", optimize=True)


if __name__ == "__main__":
    main()
