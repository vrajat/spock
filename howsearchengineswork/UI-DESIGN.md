# UI design

This is the visual spec for the learning site under `howsearchengineswork/` and the project site under `website/`. Read it before changing either theme, adding a figure, or editing a figure generator.

The look follows [OpenData's Log announcement](https://www.opendata.dev/blog/announcing-opendata-log): a white page, monospace headings, one blue accent, and black-and-white diagrams that look drawn in a terminal. Borrow the style. Do not copy OpenData's logo, images, or text.

| To change | Edit |
| --- | --- |
| Page theme | [docs/stylesheets/site.css](docs/stylesheets/site.css) |
| Figure primitives and textures | [scripts/grid.py](scripts/grid.py) |
| One figure | Its generator in [scripts/](scripts/) |
| The list of figures to render | [scripts/render-figures.py](scripts/render-figures.py) |

## Page

Sizes are for viewports up to about 1600 px. Zensical scales everything up together on wider screens.

| Element | Rule |
| --- | --- |
| Headings, navigation, captions, code | JetBrains Mono, 400 or 700 |
| Body text and tables | Inter, 16 px on a 28 px line. Tables use 14 px |
| Reading column | 620 px. Figures fill it and never exceed it |
| H1 | 28 px bold with a thin rule below |
| H2 | 24 px bold with a 3 px accent bar in the left margin |
| H3 | 20 px bold |
| Navigation section labels | Uppercase accent text with wide letter spacing |
| Links | Heading color with a thin underline, accent on hover |
| Tables | Horizontal rules only |
| Corners and shadows | Square corners, no shadows |

| Token | Light | Dark | Use |
| --- | --- | --- | --- |
| `--md-default-bg-color` | `#ffffff` | `#121212` | Page |
| `--md-default-fg-color` | `#314158` | `#cbd5e1` | Body text |
| `--site-heading` | `#0f172a` | `#f1f5f9` | Headings and links |
| `--site-ink` | `#111111` | `#ededed` | Figure frames |
| `--site-accent` | `#4971ab` | `#8fb0e0` | H2 bar, section labels, active page |
| `--site-rule` | `#e2e8f0` | `#2c2f36` | Hairlines |

Use the accent for page structure only. Figures have no color.

OpenData sets body text in Switzer. Both sites use Inter because its Open Font License allows the font files to live in the repository.

## Figures

Every figure is drawn on a grid of 60 columns. A cell is 24 x 44 px in the file, so the image is 1440 px wide. The page declares half that size and scales it to the column. Labels render at about 16 px in the desktop column and 9 px on a 390 px phone, which is why a figure cannot have more columns. The fixed width also keeps text the same size in every figure. Make a figure taller when it needs more room.

Start from `Grid(rows, title)`, which draws the outer frame and sets the title into its top edge. Positions are in cells, and lines run through cell centers. Leave column 1 and column 58 empty inside the frame, and keep one blank row above the caption.

### State

Show state with fill, line pattern, and a symbol. Keep each meaning the same in every figure.

| `state` | Looks like | Means |
| --- | --- | --- |
| `plain` | White box | Present, no emphasis |
| `active` | Solid black, white bold text | Selected, read, or returned |
| `dark` | Dense dots | Candidate or in progress, such as a cursor |
| `light` | Sparse dots | Skipped, deleted, or ruled out by a filter |
| `dashed` | Dashed border | Not requested or not yet published |

Add `✓` or `×` when a box records an outcome. Text over a texture gets a white plate, which `panel` and `row` add for you. Dashed vertical lines mark a moment or a range on a time axis.

### Drawing rules

- Write titles and labels in lowercase, except names such as `S1`, `BM25`, and `January`. Write captions as sentences.
- Route arrows horizontally and vertically. Leave a cell between an arrow and the box it leaves.
- Use `INK` lines of one weight. A data line in a chart is heavier than its axes, and gridlines are light gray.
- Keep labels short enough for the grid. `Grid` raises an error when text leaves the canvas, or its own panel, row, or table column. Shorten the label or widen the box, and leave the font size alone.
- For an animation, build one `Grid` per stage with the same row count and call `save_animation`. Use `steps` when the stages have names. The last frame is the still unless you pass `still`.

A small figure:

```python
from grid import Grid

grid = Grid(9, "routing")
grid.panel(2, 2, 17, ("checkout",), "routing value")
grid.arrow((19, 3), (22, 3))
grid.panel(23, 2, 23, ("✓ full query runs",), "selected shard", state="active")
grid.caption("The hash picks one shard.")
grid.save("routing")
```

### Page markup

```html
<figure>
  <img src="assets/routing.png" width="720" height="198" alt="What the figure shows.">
  <figcaption><strong>Figure 1.</strong> What the reader should take from it.</figcaption>
</figure>
```

- Set `width` to 720 and `height` to 22 times the row count.
- Number captions in lesson order. The stylesheet sets the number as a small label above the caption.
- Describe the mechanism or result in the alt text. If it mentions appearance, use the terms in the state table.
- For an animation, wrap the GIF in `<picture>` with `<source media="(prefers-reduced-motion: reduce)" srcset="assets/<name>.png">`.
- Dark mode inverts figure images in CSS. Keep figures black on white, and do not make a second set.

## Project site

`website/` uses the same theme and grid, with these differences:

| To change | Edit |
| --- | --- |
| Theme | [docs/stylesheets/site.css](docs/stylesheets/site.css), then run `make site-theme` to copy it to `website/` |
| Cards, badges, charts, and the calculator | [website/docs/stylesheets/extra.css](../website/docs/stylesheets/extra.css) |
| Diagrams | [website/scripts/diagrams.py](../website/scripts/diagrams.py), then run `make docs-diagrams` |
| Benchmark charts | [website/scripts/charts.py](../website/scripts/charts.py) and [cache_charts.py](../website/scripts/cache_charts.py) |

- Draw diagrams on the grid. Do not use Mermaid, whose text shrinks when a wide chart meets the 620 px column.
- Benchmark charts are inline SVG, so they keep their hover values. They are 620 units wide, which makes a unit about a pixel on desktop. On a phone they scroll sideways inside their frame.
- Series are told apart by fill and dash, in this order: solid, mid gray, hollow. For percentiles that is p50, p90, p99. Label the marks as well.
- A `MET` badge is solid, `PENDING` is dashed, and `MEASURED` is plain.

## Render and check

```bash
make learn-figures   # redraw every PNG and GIF
make learn-build
make learn-serve LEARN_PORT=8005
```

The generators need only Pillow, which the make target pins so output stays reproducible. The fonts are in [scripts/fonts/](scripts/fonts/).

Before handoff, view each changed figure at 1440 and 390 px in light and dark mode. Check that its labels, caption, alt text, and declared size match the image, and that the reduced-motion still loads.
