#!/usr/bin/env bash
set -euo pipefail

if ! command -v mise >/dev/null 2>&1; then
  echo "mise is required on the Buildkite agent" >&2
  exit 1
fi

: "${CARGO_TARGET_DIR:?CARGO_TARGET_DIR must name a shared target directory outside the checkout}"
mkdir -p "$CARGO_TARGET_DIR"

mise install
