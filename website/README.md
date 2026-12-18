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

The numbers on `docs/benchmarks.md` come from the `spock-bench` phase JSON files. Update the one table in "Goals at a glance", one row per goal.
