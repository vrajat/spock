"""Show how the same Tantivy field analyzer serves indexing and search."""

from PIL import Image, ImageDraw

from paper import ASSETS, INK, NAVY, NAVY_FILL, PAPER, RULE, WHITE, font


WIDTH, HEIGHT = 520, 492


def render():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    def label(x, y, text, *, size=24, bold=False, mono=False, color=INK):
        face = font(size, bold, "mono" if mono else "sans")
        draw.text((x, y), text, font=face, fill=color, anchor="mm")

    def panel(x, y, title, detail, *, detail_size=19):
        draw.rounded_rectangle(
            (x, y, x + 230, y + 88), radius=9, fill=WHITE, outline=RULE, width=2
        )
        label(x + 115, y + 25, title, bold=True)
        label(x + 115, y + 61, detail, size=detail_size, mono=True)

    def arrow(x, start, end):
        draw.line((x, start, x, end - 8), fill=NAVY, width=3)
        draw.polygon(((x - 7, end - 10), (x + 7, end - 10), (x, end)), fill=NAVY)

    panel(20, 20, "Index document", "Red Running-shoes")
    panel(270, 20, "Parse phrase", '"running shoes"')
    for x in (135, 385):
        arrow(x, 111, 140)

    draw.rounded_rectangle((20, 143, 500, 209), radius=9, fill=NAVY_FILL)
    label(260, 176, "Use the body analyzer", bold=True, color=NAVY)
    for x in (135, 385):
        arrow(x, 212, 241)

    panel(20, 244, "Write postings", "red@0 run@1 shoe@2")
    panel(270, 244, "Build phrase", "run@0 shoe@1")

    for x in (135, 385):
        draw.line((x, 335, x, 369), fill=NAVY, width=3)
    draw.line((135, 369, 385, 369), fill=NAVY, width=3)
    arrow(260, 369, 395)

    draw.rounded_rectangle((20, 398, 500, 472), radius=9, fill=NAVY_FILL)
    label(260, 421, "Match on relative positions", bold=True, color=NAVY)
    label(260, 451, "run and shoe are one position apart", size=22)
    return image


if __name__ == "__main__":
    render().save(ASSETS / "query-workflow.png", optimize=True)
