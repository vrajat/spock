.PHONY: fmt fmt-check test ci-test clippy check docs-build docs-serve docs docs-charts docs-diagrams site-theme learn-figures learn-build learn-serve

UV ?= uv
ZENSICAL ?= zensical
SITE := website
LEARN_SITE := howsearchengineswork
LEARN_HOST ?= 127.0.0.1
LEARN_PORT ?= 8001

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all --check

test:
	cargo test
	cargo test --features server

ci-test:
	cargo nextest run
	cargo test --doc
	cargo nextest run --features server
	cargo test --doc --features server
	cargo nextest run --features server,ingest
	cargo test --doc --features server,ingest

clippy:
	cargo clippy --all-targets -- -D warnings
	cargo clippy --all-targets --features server -- -D warnings
	cargo clippy --all-targets --features bench -- -D warnings
	cargo clippy --all-targets --features server,ingest -- -D warnings

check: fmt-check test clippy

# The site is in website/ (docs/ holds the PRD, TRD and task list). Output: website/site/.
docs-build:
	cd $(SITE) && $(UV) run --with zensical $(ZENSICAL) build --clean

docs-serve:
	cd $(SITE) && $(UV) run --with zensical $(ZENSICAL) serve

docs: docs-serve

learn-figures:
	$(UV) run --no-project --with pillow==13.0.0 python $(LEARN_SITE)/scripts/render-figures.py

learn-build:
	cd $(LEARN_SITE) && $(UV) run --no-project --with zensical $(ZENSICAL) build --clean

# Give each preview its own output so clean builds cannot remove its assets.
learn-serve:
	cd $(LEARN_SITE) && sed 's/^site_dir = .*/site_dir = ".preview-site-$(LEARN_PORT)"/' zensical.toml > .preview-$(LEARN_PORT).toml
	cd $(LEARN_SITE) && $(UV) run --no-project --with zensical $(ZENSICAL) serve --config-file .preview-$(LEARN_PORT).toml --dev-addr $(LEARN_HOST):$(LEARN_PORT)

# Redraw the site's diagrams on the learning site's character grid.
docs-diagrams:
	$(UV) run --no-project --with pillow==13.0.0 python $(SITE)/scripts/diagrams.py

# Both sites share one theme. Edit the learning site's copy, then run this.
site-theme:
	cp $(LEARN_SITE)/docs/stylesheets/site.css $(SITE)/docs/stylesheets/site.css

# Redraw the percentile charts from a bench run's phase files: make docs-charts OUT=<bench-out-dir>
docs-charts:
	cd $(SITE) && python3 scripts/extract.py $(abspath $(OUT)) && python3 scripts/charts.py
