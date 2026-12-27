"""Draw the background-merger timeline figure."""

from PIL import Image, ImageDraw

from paper import (
    ASSETS, GRAY_FILL, GREEN, INK, MUTED, NAVY, PAPER, RED, RULE, WHITE,
    font,
)


WIDTH, HEIGHT = 720, 640
LEFT, RIGHT, EDGE = 64, 672, 696
START_MINUTE, END_MINUTE = 35, 120
MINUTE_PX = (RIGHT - LEFT) / (END_MINUTE - START_MINUTE)
COUNT_MAX = 24
Y_TICKS = (0, 8, 16, 24)
TIME_TICKS = (35, 45, 60, 75, 90, 105, 120)

TITLE = "Live segments under two merge rates"
SUBTITLE = "Eight arrivals per merge group; durations illustrative."

SMALL = font(17)
HEAD = font(22, True)
TAKEAWAY = font(18, True)
NOTE = font(16, True)
TITLE_FONT = font(29, True, "serif")
AXIS_FONT = font(16)

ARRIVALS = list(range(START_MINUTE, END_MINUTE + 1, 5))
DIVERGENCE_MINUTE = 80  # 11:20


def fast_steps():
    steps = [(35, 8)]
    count = 8
    for minute in range(40, END_MINUTE + 1, 5):
        count += 1
        steps.append((minute, count))
        if minute == 70:  # 11:10, first replacement published
            count -= 7
            steps.append((minute, count))
        if minute == 110:  # 11:50, second replacement published
            count -= 7
            steps.append((minute, count))
    return tuple(steps)


def slow_steps():
    steps = [(35, 8)]
    count = 8
    for minute in range(40, END_MINUTE + 1, 5):
        count += 1
        steps.append((minute, count))
        if minute == 100:  # 11:40, first replacement published
            count -= 7
            steps.append((minute, count))
    return tuple(steps)


PANELS = (
    {
        "heading": "Fast merges \u00b7 30 min each",
        "takeaway": "Two merges land by 11:50",
        "takeaway_color": GREEN,
        "heading_y": 114,
        "takeaway_y": 142,
        "rail_y": 168,
        "count_top": 178,
        "count_bottom": 276,
        "lane_top": 288,
        "lane_bottom": 314,
        "merges": ((40, 70), (80, 110)),
        "steps": fast_steps(),
        "drops": ((70, "11:10 publish: 15 to 8"), (110, "11:50 publish: 16 to 9")),
        "divergence": "11:20 worker starts second merge",
    },
    {
        "heading": "Slow merges \u00b7 60 min each",
        "takeaway": "One merge lands by 11:40",
        "takeaway_color": RED,
        "heading_y": 358,
        "takeaway_y": 386,
        "rail_y": 412,
        "count_top": 422,
        "count_bottom": 520,
        "lane_top": 532,
        "lane_bottom": 558,
        "merges": ((40, 100), (100, 160)),
        "steps": slow_steps(),
        "drops": ((100, "11:40 publish: 21 to 14"),),
        "divergence": "11:20 group waits for worker",
    },
)


def x_at(minute):
    return round(LEFT + (minute - START_MINUTE) * MINUTE_PX)


def y_at(panel, value):
    span = panel["count_bottom"] - panel["count_top"]
    return round(panel["count_bottom"] - value * span / COUNT_MAX)


def step_path(panel, steps):
    """Turn (minute, count) states into a stair-step polyline."""
    path = [(x_at(steps[0][0]), y_at(panel, steps[0][1]))]
    for minute, value in steps[1:]:
        px, py = path[-1]
        nx, ny = x_at(minute), y_at(panel, value)
        if nx != px:
            path.append((nx, py))
        path.append((nx, ny))
    return path


def diamond(draw, cx, cy, radius, fill):
    draw.polygon(
        (
            (cx, cy - radius),
            (cx + radius, cy),
            (cx, cy + radius),
            (cx - radius, cy),
        ),
        fill=fill,
    )


def dashed_vertical(draw, x, top, bottom, fill, width=3, dash=10, gap=6):
    """Draw a dashed vertical line so it differs from solid lines by pattern."""
    y = top
    while y < bottom:
        end = min(y + dash, bottom)
        draw.line((x, y, x, end), fill=fill, width=width)
        y += dash + gap


def label_box(draw, xy, text, anchor, fill=INK, pad=3):
    bbox = draw.textbbox(xy, text, font=NOTE, anchor=anchor)
    draw.rectangle(
        (bbox[0] - pad, bbox[1] - pad, bbox[2] + pad, bbox[3] + pad),
        fill=WHITE,
    )
    draw.text(xy, text, font=NOTE, fill=fill, anchor=anchor)


def draw_legend(draw, y):
    x = 24
    draw.line((x, y, x + 24, y), fill=RULE, width=2)
    diamond(draw, x + 12, y, 5, MUTED)
    label = "Publish"
    draw.text((x + 32, y), label, font=SMALL, fill=INK, anchor="lm")
    x += round(32 + draw.textlength(label, font=SMALL) + 20)

    draw.rectangle((x, y - 5, x + 24, y + 5), fill=NAVY)
    label = "Merge"
    draw.text((x + 32, y), label, font=SMALL, fill=INK, anchor="lm")
    x += round(32 + draw.textlength(label, font=SMALL) + 20)

    draw.line(
        ((x, y + 5), (x + 10, y + 5), (x + 10, y - 5), (x + 24, y - 5)),
        fill=INK,
        width=3,
        joint="curve",
    )
    label = "Live segments"
    draw.text((x + 32, y), label, font=SMALL, fill=INK, anchor="lm")
    x += round(32 + draw.textlength(label, font=SMALL) + 20)

    dashed_vertical(draw, x + 3, y - 9, y + 9, fill=RED, width=3, dash=6, gap=4)
    label = "11:20 divergence"
    draw.text((x + 14, y), label, font=SMALL, fill=INK, anchor="lm")
    return x + 14 + draw.textlength(label, font=SMALL)


def draw_panel(draw, panel):
    draw.text(
        (24, panel["heading_y"]),
        panel["heading"],
        font=HEAD,
        fill=INK,
        anchor="lm",
    )
    draw.text(
        (24, panel["takeaway_y"]),
        panel["takeaway"],
        font=TAKEAWAY,
        fill=panel["takeaway_color"],
        anchor="lm",
    )

    top, bottom = panel["count_top"], panel["count_bottom"]
    lane_top, lane_bottom = panel["lane_top"], panel["lane_bottom"]
    lane_center = (lane_top + lane_bottom) // 2

    draw.rectangle((LEFT, top, RIGHT, bottom), fill=WHITE)
    draw.rectangle((LEFT, lane_top, EDGE, lane_bottom), fill=GRAY_FILL)

    # Sparse horizontal grid: four integer count ticks.
    for tick in Y_TICKS:
        y = y_at(panel, tick)
        draw.line((LEFT, y, RIGHT, y), fill=RULE, width=2)
        draw.text((LEFT - 10, y), str(tick), font=AXIS_FONT, fill=MUTED, anchor="rm")

    # A light clock reference at 11:00.
    x_1100 = x_at(60)
    draw.line((x_1100, top, x_1100, lane_bottom), fill=RULE, width=2)

    # Merge lane with its bars and a border that clips open bars.
    for start, end in panel["merges"]:
        x0 = x_at(start)
        x1 = EDGE if end > END_MINUTE else x_at(end)
        draw.rectangle(
            (x0, lane_center - 5, x1, lane_center + 5),
            fill=NAVY,
        )
    draw.rectangle(
        (LEFT, lane_top, EDGE, lane_bottom),
        outline=RULE,
        width=2,
    )

    # Publish rail and the five-minute arrival marks.
    rail_y = panel["rail_y"]
    draw.line((LEFT, rail_y, RIGHT, rail_y), fill=RULE, width=2)
    for minute in ARRIVALS:
        diamond(draw, x_at(minute), rail_y, 5, MUTED)

    # Live-segment count step line.
    draw.line(
        step_path(panel, panel["steps"]),
        fill=INK,
        width=3,
        joint="curve",
    )

    # 11:20 divergence marker, dashed across the plot and merge lane.
    marker_x = x_at(DIVERGENCE_MINUTE)
    dashed_vertical(draw, marker_x, top, lane_bottom, fill=RED, width=3, dash=10, gap=6)

    # Label the 11:20 divergence to the left of the dashed marker.
    label_y = top + 14
    label_box(
        draw,
        (marker_x - 8, label_y),
        panel["divergence"],
        anchor="rm",
    )

    # Annotate each reader-visible drop where a replacement is published.
    for minute, label in panel["drops"]:
        drop_x = x_at(minute)
        label_box(
            draw,
            (drop_x - 8, bottom - 10),
            label,
            anchor="rm",
        )


def draw_time_axis(draw):
    axis_y = 570
    draw.line((LEFT, axis_y, RIGHT, axis_y), fill=MUTED, width=2)
    for minute in TIME_TICKS:
        x = x_at(minute)
        draw.line((x, axis_y, x, axis_y + 6), fill=MUTED, width=2)
        label = f"{10 + minute // 60}:{minute % 60:02d}"
        draw.text((x, axis_y + 11), label, font=AXIS_FONT, fill=MUTED, anchor="mt")
    draw.text(
        ((LEFT + RIGHT) // 2, axis_y + 38),
        "Time of day",
        font=AXIS_FONT,
        fill=MUTED,
        anchor="mt",
    )


def main():
    image = Image.new("RGB", (WIDTH, HEIGHT), PAPER)
    draw = ImageDraw.Draw(image)

    draw.text((24, 6), TITLE, font=TITLE_FONT, fill=INK, anchor="la")
    draw.text((24, 42), SUBTITLE, font=font(20), fill=MUTED, anchor="la")
    draw_legend(draw, 78)
    draw.line((24, 96, EDGE, 96), fill=RULE, width=2)

    for panel in PANELS:
        draw_panel(draw, panel)

    draw_time_axis(draw)

    image.save(ASSETS / "background-merger.png", optimize=True)


if __name__ == "__main__":
    main()
