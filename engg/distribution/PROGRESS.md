# Distribution progress

## 2027-01-02 — #87 second lead confirmation — distribution/release@ea2cbf0 + uncommitted

- Lead round 2 confirmed all Critical/Major findings and prior nits resolved, with no Critical or Major remaining. It noted `macos-26-intel` is already available (and `macos-15-intel` retires in August 2027), so the workflow's x86_64 macOS runner was switched to `macos-26-intel` and the stale switch comment removed; `DESIGN.md` updated. Nit B (no Docker dependency-layer caching before copying `src/`) is left as a known efficiency nit: the release image builds once per tag, and splitting the build for cache would add Dockerfile complexity. Workflow YAML parse check passed after the label edit and `git diff --check` is clean.
- Remaining unverified: live GitHub Actions tag run, GHCR multi-arch push, full Docker build/run, and real-release installer download; all require the first GitHub tag/site deployment.

## 2027-01-02 — #87 lead review fixes — distribution/release@ea2cbf0 + uncommitted

- Superseded on the x86_64 macOS runner label by the second lead confirmation entry above; kept for review history.

- Lead review found one critical, one major, and nits. Critical: `macos-14` runners were retired on 2026-11-02, so the `aarch64-apple-darwin` build could not start and the required release job would never publish assets. Switched that matrix entry to `macos-15` in `.github/workflows/release.yml` and updated `DESIGN.md`; `macos-15-intel` stays with a comment to switch when `macos-26-intel` is available. Also updated workflow action pins to current majors (`actions/checkout@v7`, `actions/upload-artifact@v7`, `actions/download-artifact@v8`, `docker/setup-buildx-action@v4`, `docker/login-action@v4`, `docker/build-push-action@v7`), verifying the used inputs exist in each `action.yml`; added a root `.dockerignore` excluding repo docs/build artifacts while keeping `Cargo.toml`, `Cargo.lock`, `build.rs`, and `src`.
- Major: `website/docs/installation.md` implied plain source builds do not need a C toolchain; unconditional `opendal`/rustls/aws-lc dependencies require a C compiler, CMake, and `make` for all source builds. Fixed the wording. Docs nits fixed in `quickstart.md`: `--ingest-index` writes only to the configured buffer (not the index), and `--append-only` rejecting a `_bulk` delete makes `spock ingest` exit without acking that batch (a restart fails on it again) rather than stalling.
- Engineer re-verification after fixes:
  - Workflow: `uv run --with pyyaml python ...` parse + structural checks + `bash -n` on all run blocks — `YAML parse + structural checks + bash -n on all run blocks: OK`; `docker build --check .` — `Check complete, no warnings found.` (exit 0, context 143B with `.dockerignore`); `git diff --check` clean, no trailing whitespace/tabs, files end with newline.
  - Docs: `make docs-build` — exit 0, `No issues found`; site pages contain updated text and `website/site/install.sh` is present; `git diff --check` clean.
- Remaining unverified: no live GitHub Actions run, tag-triggered release, GHCR push, full Docker build/run, or real-release installer download. Second lead confirmation pending.

## 2027-01-02 — #87 implementation — distribution/release@ea2cbf0 + uncommitted

- Superseded in runner labels and action pins by the review-fixes entry above; implementation record kept below.

- Release packaging task added `.github/workflows/release.yml` and `Dockerfile` (engineer, owned files only). The workflow triggers on `v*` tags, builds `spock --release --locked --features server,ingest` on the four native runners (`ubuntu-24.04`, `ubuntu-24.04-arm`, `macos-14`, `macos-15-intel`), packages `spock-<target>.tar.gz`, publishes all four tarballs plus `SHA256SUMS` to the GitHub Release via `gh`, and builds/pushes `ghcr.io/<repo>` per-architecture by digest before merging the amd64+arm64 manifest tagged with the tag and `latest`. The Dockerfile uses `rust:1.95-slim-bookworm` with `cmake make`, then `debian:bookworm-slim` with `ca-certificates` and a non-root `spock` user, `ENTRYPOINT ["spock"]`, and `EXPOSE 9200`.
- Website task added `website/docs/install.sh` (POSIX `sh`, platform detection, `--version`/`SPOCK_VERSION`, SHA-256 verification against `SHA256SUMS`, atomic install to `SPOCK_INSTALL_DIR` or `$HOME/.local/bin`, PATH warning), added `website/docs/installation.md`, updated `website/docs/quickstart.md` for both `spock load` and `_bulk` + `spock ingest`, and added the Installation nav entry in `website/zensical.toml`.
- Engineer verification:
  - Workflow/document task: YAML parse + structural checks + `bash -n` on all `run:` blocks via `uv run --with pyyaml python - <<'PY' ...` — `YAML parse + structural checks + bash -n on all run blocks: OK`; `docker build --check .` — `Check complete, no warnings found.` (exit 0); `git diff --check` — exit 0; no trailing whitespace/tabs, newline at EOF. `actionlint` was not installed; no live GitHub Actions run, release publish, GHCR push, or full Docker build was performed (remains for the first tag run on GitHub).
  - Website/installer task: `sh -n website/docs/install.sh` and `shellcheck website/docs/install.sh` — ok (exit 0). Local stubbed `curl`/`uname` installer smoke test passed latest Linux x86_64 install (mode 0755, content, PATH warning, `/latest/download/` URLs), `--version 0.1.0` / `SPOCK_VERSION=v0.1.0` / `--version=v0.1.0` tag normalization, checksum mismatch rejection without installing, unsupported platform error, Darwin arm64 target mapping, missing HOME/`SPOCK_INSTALL_DIR` error, unknown flag usage, and `--help`. `make docs-build` exited 0 with `No issues found`; `website/site/install.sh` and `website/site/installation/index.html` exist and relative links resolved; `git diff --check` passed.
- Live GitHub release URLs, real macOS/Linux binaries, Docker examples, and GHCR multi-arch publishing are unverified. Lead review pending.
- Next: lead review, then integrate findings and report.

## 2027-01-02 — #87 kickoff — distribution/release@ea2cbf0 + uncommitted

- Created `.worktree-87` from merged main `ea2cbf0` for issue [#87](https://git.alum.rkvv.in/RKVV/spock/issues/87). Scope is confirmed by the issue and its comment: no Rust tests for this issue; verify with lint/workflow/site-build checks.
- [Design](DESIGN.md) records the release asset naming, native-runner build matrix, GHCR manifest merge, Dockerfile stages, install script behavior, and docs update.

1. Own `.github/workflows/release.yml` and `Dockerfile`. Add the `v*` tag workflow building all four native targets with `--features server,ingest`, publishing tarballs plus `SHA256SUMS` to GitHub Releases, and pushing the multi-arch `ghcr.io/vrajat/spock:<tag>` plus `latest` image. Verify workflow YAML parsing/structure and `docker build --check .` (or report why unavailable).
2. Own `website/docs/install.sh`, `website/docs/installation.md`, `website/docs/quickstart.md`, and `website/zensical.toml`. Implement the POSIX installer with platform detection, version override, checksum verification, and `SPOCK_INSTALL_DIR`; add the Installation page and nav entry; add Docker, install-script, and Cargo feature guidance; update Quickstart for `_bulk` + `spock ingest` alongside `spock load`. Verify with `sh -n`, `shellcheck`, a stubbed-`curl` installer smoke test, `make docs-build`, and `git diff --check`.
3. Manager owns `engg/distribution/*`, runs the lead review, and records verification. Pending: launch engineers, lead review, final checks.
