.PHONY: fmt fmt-check test clippy check docs-build docs-serve docs docs-charts

UV ?= uv
ZENSICAL ?= zensical
SITE := website

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all --check

test:
	cargo test
	cargo test --features server

clippy:
	cargo clippy --all-targets -- -D warnings
	cargo clippy --all-targets --features server -- -D warnings
	cargo clippy --all-targets --features bench -- -D warnings

check: fmt-check test clippy

# The site is in website/ (docs/ holds the PRD, TRD and task list). Output: website/site/.
docs-build:
	cd $(SITE) && $(UV) run --with zensical $(ZENSICAL) build --clean

docs-serve:
	cd $(SITE) && $(UV) run --with zensical $(ZENSICAL) serve

docs: docs-serve

# Redraw the percentile charts from a bench run's phase files: make docs-charts OUT=<bench-out-dir>
docs-charts:
	cd $(SITE) && python3 scripts/extract.py $(abspath $(OUT)) && python3 scripts/charts.py
