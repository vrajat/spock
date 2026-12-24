"""Shared typography, colors, and output paths for learning-site figures."""

from functools import cache
from pathlib import Path

from PIL import ImageFont


ASSETS = Path(__file__).resolve().parents[1] / "docs" / "assets"
FONT_DIR = Path("/usr/share/fonts/truetype/dejavu")

PAPER = "#fbf9f4"
WHITE = "#ffffff"
INK = "#22201d"
MUTED = "#5e5851"
RULE = "#bcb3a7"
GRAY_FILL = "#efebe3"
NAVY = "#243d63"
NAVY_FILL = "#e8edf4"
RED = "#842f2b"
RED_FILL = "#f4e6e3"
GREEN = "#315541"
GREEN_FILL = "#e5ede5"


@cache
def font(size, bold=False, family="sans"):
    name = {"sans": "DejaVuSans", "serif": "DejaVuSerif", "mono": "DejaVuSansMono"}[family]
    suffix = "-Bold" if bold else ""
    return ImageFont.truetype(FONT_DIR / f"{name}{suffix}.ttf", size)


def save_animation(name, frames, durations, *, still=None, disposal=None):
    """Write a looping GIF and a same-sized still for reduced motion."""
    gif_options = {} if disposal is None else {"disposal": disposal}
    frames[0].save(
        ASSETS / f"{name}.gif",
        save_all=True,
        append_images=frames[1:],
        duration=durations,
        loop=0,
        optimize=True,
        **gif_options,
    )
    if still is None:
        still = frames[-1]
    still.save(ASSETS / f"{name}.png", optimize=True)
