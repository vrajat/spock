"""Draw figures for both sites on a character grid.

Every figure is 60 columns wide, so text renders at the same size in each one.
Coordinates are in cells: (0, 0) is the top-left cell, borders and arrows run
through cell centers, and fractional cells are allowed. State is shown by fill
density, line pattern, and symbols. UI-DESIGN.md explains the vocabulary.
"""

import re
from functools import cache
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


ASSETS = Path(__file__).resolve().parents[1] / "docs" / "assets"
FONT_DIR = Path(__file__).resolve().parent / "fonts"

COLS = 60
CELL_W, CELL_H = 24, 52  # drawn at 2x; pages display a cell at 12 x 26
FONT_SIZE = 40
CAP_HEIGHT = 29
LINE = 3

INK = "#111111"
PAPER = "#ffffff"
MUTED = "#555555"
RULE = "#cccccc"


@cache
def _font(bold):
    weight = "Bold" if bold else "Regular"
    # Basic layout skips the font's code ligatures, which would break the grid.
    return ImageFont.truetype(
        FONT_DIR / f"JetBrainsMono-{weight}.ttf", FONT_SIZE,
        layout_engine=ImageFont.Layout.BASIC,
    )


@cache
def _texture(shade):
    """Return a cell-sized tile, so adjacent fills join without a seam."""
    ink, paper = (INK, PAPER) if shade == "light" else (PAPER, INK)
    tile = Image.new("RGB", (CELL_W, CELL_H), paper)
    draw = ImageDraw.Draw(tile)
    for row in range(4):
        for col in range(2):
            x = col * 12 + (6 if row % 2 else 0) + 1
            y = row * (CELL_H // 4) + 4
            draw.rectangle((x, y, x + 3, y + 3), fill=ink)
    return tile


class Grid:
    def __init__(self, rows, title):
        self.rows = rows
        self.image = Image.new("RGB", (COLS * CELL_W, rows * CELL_H), PAPER)
        self.draw = ImageDraw.Draw(self.image)
        self.box(0, 0, COLS, rows, title)

    @staticmethod
    def _center(x, y):
        return round((x + 0.5) * CELL_W), round((y + 0.5) * CELL_H)

    def text(self, x, y, value, *, align="l", bold=False, color=INK, plate=False):
        """Write one line. x is its first cell, middle, or last cell plus one."""
        left = x - {"l": 0, "c": len(value) / 2, "r": len(value)}[align]
        if left < 0 or left + len(value) > COLS or not 0 <= y <= self.rows - 1:
            raise ValueError(f"text leaves the grid: {value!r}")
        px, py = round(left * CELL_W), round((y + 0.5) * CELL_H)
        if plate:
            self.draw.rectangle(
                (px - 6, py - 20, px + len(value) * CELL_W + 5, py + 20), fill=PAPER
            )
        self.draw.text(
            (px, py + CAP_HEIGHT // 2), value, font=_font(bold), fill=color, anchor="ls",
        )

    def fill(self, x, y, w, h, shade="solid"):
        """Fill whole cells with a solid, dark, or light texture."""
        x0, y0 = round(x * CELL_W), round(y * CELL_H)
        x1, y1 = round((x + w) * CELL_W), round((y + h) * CELL_H)
        if shade == "solid":
            self.draw.rectangle((x0, y0, x1 - 1, y1 - 1), fill=INK)
            return
        tile = _texture(shade)
        patch = Image.new("RGB", (x1 - x0, y1 - y0))
        for ty in range(-(y0 % CELL_H), y1 - y0, CELL_H):
            for tx in range(-(x0 % CELL_W), x1 - x0, CELL_W):
                patch.paste(tile, (tx, ty))
        self.image.paste(patch, (x0, y0))

    def line(self, points, *, dash=False, width=LINE, color=INK):
        """Draw horizontal and vertical runs between cell centers."""
        pixels = [self._center(*point) for point in points]
        for (ax, ay), (bx, by) in zip(pixels, pixels[1:]):
            if ax != bx and ay != by:
                raise ValueError(f"diagonal line: {points}")
            (ax, ay), (bx, by) = sorted(((ax, ay), (bx, by)))
            half = width // 2
            if not dash:
                self.draw.rectangle((ax - half, ay - half, bx + half, by + half), fill=color)
                continue
            length = max(bx - ax, by - ay)
            for start in range(0, length, 20):
                end = min(start + 11, length)
                if ay == by:
                    self.draw.rectangle((ax + start, ay - half, ax + end, ay + half), fill=color)
                else:
                    self.draw.rectangle((ax - half, ay + start, ax + half, ay + end), fill=color)

    def arrow(self, *points, dash=False):
        """Draw a line whose filled head ends at the last point."""
        self.line(points, dash=dash)
        (px, py), (x, y) = (self._center(*point) for point in points[-2:])
        dx, dy = (x > px) - (x < px), (y > py) - (y < py)
        self.draw.polygon(
            (
                (x + 11 * dx, y + 11 * dy),
                (x - 11 * dx + 10 * dy, y - 11 * dy + 10 * dx),
                (x - 11 * dx - 10 * dy, y - 11 * dy - 10 * dx),
            ),
            fill=INK,
        )

    def box(self, x, y, w, h, title=None, *, dash=False, bold=False):
        """Draw a border with its title set into the top edge."""
        right, bottom = x + w - 1, y + h - 1
        self.line(((x, y), (right, y), (right, bottom), (x, bottom), (x, y)), dash=dash)
        if title:
            if len(title) > w - 2:
                raise ValueError(f"title is wider than its box: {title!r}")
            self.text(x + 1, y, title, plate=True, bold=bold)

    def panel(self, x, y, w, lines, title=None, *, state="plain", align="c", h=None):
        """Draw a box of text. state is plain, active, dark, light, or dashed."""
        h = h or len(lines) + 2
        self.box(x, y, w, h, title, dash=state == "dashed")
        if state in ("active", "dark", "light"):
            shade = "solid" if state == "active" else state
            self.fill(x + 1, y + 1, w - 2, h - 2, shade)
            if title:  # keep descenders clear of the fill
                self.text(x + 1, y, title, plate=True)
        top = y + (h - len(lines)) / 2
        for index, value in enumerate(lines):
            if len(value) > w - 2:
                raise ValueError(f"text is wider than its panel: {value!r}")
            self.row_text(x + 1, top + index, w - 2, value, state=state, align=align)

    def row_text(self, x, y, w, value, *, state="plain", align="l"):
        """Write inside an already filled run of cells, keeping text legible."""
        if not value:
            return
        left = {"l": x, "c": x + (w - len(value)) / 2, "r": x + w - len(value)}[align]
        if state not in ("dark", "light"):
            active = state == "active"
            self.text(left, y, value, bold=active, color=PAPER if active else INK)
            return
        # Plate each run of words, so the texture shows through wider gaps.
        for run in re.finditer(r"\S+(?: \S+)*", value):
            self.text(left + run.start(), y, run[0], plate=True)

    def row(self, x, y, w, value, *, state="plain", align="l"):
        """Fill one line of cells and write over it."""
        if len(value) > w:
            raise ValueError(f"text is wider than its row: {value!r}")
        if state in ("active", "dark", "light"):
            self.fill(x, y, w, 1, "solid" if state == "active" else state)
        self.row_text(x, y, w, value, state=state, align=align)

    def table(self, y, columns, rows, *, x=2, w=56):
        """Draw ruled rows. Each row is (values, state); columns are x offsets."""
        bottom = y + 2 * len(rows)
        for index, (values, state) in enumerate(rows):
            top = y + 2 * index
            if state in ("active", "dark", "light"):
                self.fill(x + 0.5, top + 0.5, w - 1, 2, "solid" if state == "active" else state)
            cells = [cell for cell in zip(columns, values) if cell[1]]
            ends = [column for column, _ in cells[1:]] + [w - 1]  # span empty cells
            for (column, value), end in zip(cells, ends):
                if column + len(value) > end:
                    raise ValueError(f"text is wider than its column: {value!r}")
                self.row_text(x + column, top + 1, 0, value, state=state)
        for index in range(len(rows) + 1):
            self.line(((x, y + 2 * index), (x + w - 1, y + 2 * index)))
        self.line(((x, y), (x, bottom)))
        self.line(((x + w - 1, y), (x + w - 1, bottom)))

    def steps(self, y, labels, active):
        """Draw the numbered progress strip of an animation."""
        width = 56 // len(labels)
        for index, label in enumerate(labels):
            x = 2 + index * width
            state = "active" if index == active else "plain"
            self.row(x, y, width - 1, f"{index + 1} {label}", state=state, align="c")
            self.line(((x - 0.5, y + 0.55), (x + width - 1.5, y + 0.55)))

    def rule(self, y):
        self.line(((2, y), (57, y)), color=RULE)

    def caption(self, value):
        """Write the takeaway on the last line inside the frame."""
        self.text(2, self.rows - 2, value)

    def save(self, name):
        _reduce(self.image).save(ASSETS / f"{name}.png", optimize=True)


def _reduce(image):
    return image.convert("L").quantize(16, dither=Image.Dither.NONE)


def save_animation(name, grids, durations, *, still=-1):
    """Write a looping GIF and a same-sized still for reduced motion."""
    frames = [_reduce(grid.image) for grid in grids]
    frames[0].save(
        ASSETS / f"{name}.gif", save_all=True, append_images=frames[1:],
        duration=durations, loop=0, optimize=True, disposal=2,
    )
    grids[still].save(name)
