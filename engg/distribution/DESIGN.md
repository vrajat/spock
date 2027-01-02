# Distribution

[#87](https://git.alum.rkvv.in/RKVV/spock/issues/87) adds prebuilt binary releases, an install script, a container image, and installation docs. The release workflow runs on GitHub Actions in `vrajat/spock` because it has native Linux and macOS runners, the built-in `GITHUB_TOKEN` for GitHub Releases, and GHCR for images. The maintainer pushes `v*` tags to GitHub.

## Scope and decisions

### Release workflow

`.github/workflows/release.yml` triggers on `push.tags: ["v*"]` and has three jobs:

1. **Build releases** on native runners for the four supported targets. The build enables `--features server,ingest` so the binary contains both the HTTP server (`serve`, including `_bulk`) and the ingest consumer (`ingest`). Each target stages the `spock` binary in a tarball whose asset name is stable across tags:

   | Target | Runner | Asset |
   |---|---|---|
   | `x86_64-unknown-linux-gnu` | `ubuntu-24.04` | `spock-x86_64-unknown-linux-gnu.tar.gz` |
   | `aarch64-unknown-linux-gnu` | `ubuntu-24.04-arm` | `spock-aarch64-unknown-linux-gnu.tar.gz` |
   | `aarch64-apple-darwin` | `macos-15` | `spock-aarch64-apple-darwin.tar.gz` |
   | `x86_64-apple-darwin` | `macos-26-intel` | `spock-x86_64-apple-darwin.tar.gz` |

   Each tarball contains one executable named `spock` at its root. Stable asset names let `install.sh` use GitHub's `/releases/latest/download/` and `/releases/download/<tag>/` URLs without an API call.

2. **Publish the GitHub release** after all builds succeed. It downloads the four tarballs, writes `SHA256SUMS` with `sha256sum spock-*.tar.gz`, creates the release for the pushed tag if it does not exist, and uploads every asset with `--clobber` so a rerun is safe.

3. **Publish the multi-arch container image** to `ghcr.io/vrajat/spock:<tag>` and `ghcr.io/vrajat/spock:latest`. Each architecture builds on its native runner and pushes by digest (`linux/amd64` on `ubuntu-24.04`, `linux/arm64` on `ubuntu-24.04-arm`). A merge job downloads both digests and creates the multi-arch manifest with `docker buildx imagetools create`. The workflow requests `contents: write` only for the release job and `packages: write` for the image jobs.

Workflow actions are pinned to current major versions (`actions/checkout@v7`, `actions/upload-artifact@v7`, `actions/download-artifact@v8`, `dtolnay/rust-toolchain@stable`, `Swatinem/rust-cache@v2`, `docker/setup-buildx-action@v4`, `docker/login-action@v4`, `docker/build-push-action@v7`). `macos-15` replaces the retired `macos-14` arm64 image; `macos-26-intel` replaces `macos-15-intel`, which retires in August 2027. The release job uses the preinstalled `gh` CLI rather than a third-party release action. A root `.dockerignore` keeps repository docs, tests, and build artifacts out of the image build context.

### Dockerfile

`Dockerfile` is a multi-stage build:

- Builder: `rust:1.95-slim-bookworm` with `cmake` and `make` (the builder needs CMake for `aws-lc-sys` and `make` for its default CMake generator). Copies `Cargo.toml`, `Cargo.lock`, `build.rs`, and `src/`, then runs `cargo build --release --locked --features server,ingest`.
- Runtime: `debian:bookworm-slim` with `ca-certificates` (the TLS trust store for S3/object-store HTTPS) and a non-root `spock` user. Copies the release binary to `/usr/local/bin/spock`, declares `EXPOSE 9200`, and sets `ENTRYPOINT ["spock"]`.

The binary is compiled statically with respect to Rust TLS crates; runtime OpenSSL is not needed. The image can be built for either architecture natively.

### Install script

`website/docs/install.sh` is a POSIX `sh` script served by the site at `https://spock.vrajat.com/install.sh`. It:

- Detects `uname -s` and `uname -m` and maps Linux `x86_64`/`aarch64` and macOS `x86_64`/`arm64` to the release target triples. Unsupported platforms fail with a clear list of supported targets.
- Uses the latest release by default, or a pinned release from `SPOCK_VERSION` or `--version <tag>`. Versions are normalized so both `0.1.0` and `v0.1.0` resolve to the `v0.1.0` tag; `latest` is accepted.
- Downloads the target tarball and `SHA256SUMS` from `github.com/vrajat/spock/releases/latest/download/` or `/releases/download/<tag>/` with `curl -fsSL`.
- Verifies the tarball's SHA-256 against the matching `SHA256SUMS` entry using `sha256sum`, `shasum -a 256`, or `openssl dgst -sha256`. A missing entry or a mismatch exits nonzero before extracting.
- Extracts `spock` into a temporary directory and installs it with mode `0755` to `SPOCK_INSTALL_DIR` (default `$HOME/.local/bin`).
- Prints the installed path, and warns if the install directory is not on `PATH`.

### Documentation

`website/docs/installation.md` is a top-level page added to the `website/zensical.toml` nav. It covers the install script (including `--version` and `SPOCK_INSTALL_DIR`), the GHCR image (entrypoint `spock`, port 9200, `server,ingest` features), and source/Cargo builds explaining `--features server,ingest` versus `--features server` versus no features.

`website/docs/quickstart.md` is updated so the installation section points to the Installation page and the write path shows both:

- Batch loading with `spock load`.
- Streaming with `spock serve --ingest-index ... --buffer-dir ...` (or S3 buffer options), `POST /{index}/_bulk`, and `spock ingest` consuming the buffer into the index. The streaming command does not use `--append-only` because `_bulk` accepts deletes.

## Verification

Issue #87 notes that no Rust tests are required. Verification is limited to script/lint/workflow checks and the site build:

- `sh -n website/docs/install.sh` and `shellcheck website/docs/install.sh`.
- A local installer smoke test with a stubbed `curl` (and `uname` for each supported target) covering checksum success, checksum mismatch rejection, version normalization, and `SPOCK_INSTALL_DIR`.
- YAML syntax and structural checks for `.github/workflows/release.yml`; `docker build --check .` if the local BuildKit supports it.
- `make docs-build` with no warnings, checking that `website/site/install.sh` and the Installation page are produced.
- `git diff --check`.

The workflow's live GitHub release and GHCR publish paths, and the arm64/macOS binary builds, cannot be exercised locally and remain for the first tag run on GitHub. Local Docker build/push is also out of scope for this environment unless cheap to smoke-test.
