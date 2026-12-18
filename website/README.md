# spock website

The project site, built with [Zensical](https://zensical.org). Pages are in `docs/`, the configuration is `zensical.toml`.

Preview with live reload at http://localhost:8000:

```sh
cd website
uvx zensical serve
```

Build the static site into `website/site/`:

```sh
cd website
uvx zensical build
```

The build must finish with no warnings. `site/` and `.cache/` are ignored by git.

## Numbers and charts

The numbers on `docs/benchmarks.md` come from the `spock-bench` phase JSON files. Update the goal checklist and the "All numbers" table by hand, one row per goal.

The percentile charts (p50, p90, p99 per row) are static inline SVG, drawn at build time from a small summary:

```sh
cd website
python3 scripts/extract.py <bench-out-dir>   # reads cold, warm and segments phase files, writes data/w1m-s3.json
python3 scripts/charts.py                    # reads data/w1m-s3.json, writes snippets/charts/*.html
```

`<bench-out-dir>` is the directory of one S3 run. Rerun both scripts after a new bench run, then rebuild. Pages include a chart with `--8<-- "snippets/charts/<name>.html"` (pymdownx.snippets, enabled in `zensical.toml`). The chart styles are the `.pct` rules in `docs/stylesheets/extra.css`.
