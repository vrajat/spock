"""Compile an exact phrase into two complete alternative query paths."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, INK, NAVY, NAVY_FILL, PAPER, RED, RED_FILL, RULE, WHITE, font,
)


QUERY = 'body:"red sneakers"'
PATHS = (
    (
        "PATH 1 · STEMMED PHRASE",
        (("red", 0), ("sneaker", 1)),
        NAVY,
        NAVY_FILL,
    ),
    (
        "PATH 2 · EXPANDED PHRASE",
        (("red", 0), ("run", 1), ("shoe", 2)),
        RED,
        RED_FILL,
    ),
)


def render():
    width, height = 520, 428
    image = Image.new("RGB", (width, height), PAPER)
    draw = ImageDraw.Draw(image)

    def text(x, y, value, size, color=INK, *, bold=False, family="sans", anchor=None):
        draw.text((x, y), value, font=font(size, bold, family), fill=color, anchor=anchor)

    def chip(x, y, term, index, color, fill):
        term_font = font(24, True, "mono")
        index_font = font(23, False, "mono")
        term_width = draw.textlength(term, font=term_font)
        index_text = f"({index})"
        index_width = draw.textlength(index_text, font=index_font)
        chip_width = int(term_width + index_width + 25)
        draw.rounded_rectangle(
            (x, y, x + chip_width, y + 52), radius=10, fill=fill, outline=color, width=2
        )
        center_y = y + 26
        text(x + 12, center_y, term, 24, INK, bold=True, family="mono", anchor="lm")
        text(x + 12 + term_width, center_y, index_text, 23, color, family="mono", anchor="lm")
        return x + chip_width

    def arrow(start, end, y, color):
        draw.line((start, y, end - 10, y), fill=color, width=3)
        draw.polygon(((end - 10, y - 7), (end - 10, y + 7), (end, y)), fill=color)

    def path_card(y, tag, terms, color, fill):
        draw.rounded_rectangle((24, y, 496, y + 130), radius=12, fill=WHITE, outline=RULE, width=2)
        draw.rectangle((24, y + 2, 32, y + 128), fill=color)
        text(48, y + 14, tag, 23, color, bold=True)

        chip_y = y + 58
        cursor_x = 48
        for position, (term, index) in enumerate(terms):
            end_x = chip(cursor_x, chip_y, term, index, color, fill)
            if position < len(terms) - 1:
                arrow(end_x + 10, end_x + 34, chip_y + 26, color)
                cursor_x = end_x + 44
            else:
                cursor_x = end_x

    draw.rounded_rectangle((24, 24, 496, 82), radius=10, fill=NAVY_FILL)
    text(42, 53, QUERY, 24, NAVY, family="mono", anchor="lm")

    path_card(100, *PATHS[0])

    draw.line((24, 250, 228, 250), fill=RULE, width=2)
    text(260, 250, "OR", 23, INK, bold=True, anchor="mm")
    draw.line((292, 250, 496, 250), fill=RULE, width=2)

    path_card(270, *PATHS[1])
    return image


if __name__ == "__main__":
    image = render()
    image.save(ASSETS / "query-analysis.png", optimize=True)
    print(image.size)
