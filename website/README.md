# spock website

The project site, built with [Zensical](https://zensical.org). Pages are in `docs/`, the configuration is `zensical.toml`.

From the repository root, preview with live reload at http://localhost:8000:

```sh
make docs-serve
```

Build the static site into `website/site/`:

```sh
make docs-build
```

Both run Zensical through `uv run --with zensical`; `mise install` provides Python and uv. On Cloudflare Pages the build command is `make docs-build` and the output directory is `website/site`.

The build must finish with no warnings. `site/` and `.cache/` are ignored by git.

## Look and diagrams

The site shares its look with the learning site. [UI-DESIGN.md](../howsearchengineswork/UI-DESIGN.md) is the spec. `docs/stylesheets/site.css` is a copy of the learning site's theme: edit the original, then run `make site-theme`. Styles used only here are in `docs/stylesheets/extra.css`.

The diagrams are drawn by `scripts/diagrams.py`, one function per image. Run `make docs-diagrams` to redraw them into `docs/assets/diagrams/`.

## Numbers and charts

The numbers on `docs/benchmarks.md` come from the `spock-bench` phase JSON files. Update the goal checklist and the "All numbers" table by hand, one row per goal.

The percentile charts (p50, p90, p99 per row) are static inline SVG, drawn at build time from a small summary:

```sh
make docs-charts OUT=<bench-out-dir>         # or, in website/:
python3 scripts/extract.py <bench-out-dir>   # reads cold, warm, segments and scale phase files, writes data/w1m-s3.json
python3 scripts/charts.py                    # reads data/w1m-s3.json, writes snippets/charts/*.html
```

`<bench-out-dir>` is the directory of one S3 run. Rerun both scripts after a new bench run, then rebuild. Pages include a chart with `--8<-- "snippets/charts/<name>.html"` (pymdownx.snippets, enabled in `zensical.toml`). The chart styles are the `.pct` rules in `docs/stylesheets/extra.css`.
