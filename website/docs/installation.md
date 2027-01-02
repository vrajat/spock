# Installation

Spock is available as a prebuilt binary for Linux and macOS, a multi-architecture container image, and source. The prebuilt binary and the container image are built with the `server` and `ingest` features, so they include the CLI, `spock serve` (including the `_bulk` ingest endpoints), and the `spock ingest` consumer. See [Quickstart](quickstart.md) for creating an index and serving it.

## Install script

Install the latest release to `~/.local/bin` with one command:

```sh
curl -fsSL https://spock.vrajat.com/install.sh | sh
```

The script detects Linux or macOS on `x86_64` or `aarch64` and downloads the matching release tarball and `SHA256SUMS` from GitHub Releases. It verifies the tarball's SHA-256 checksum before extracting the `spock` binary, installs it with mode `0755`, and warns if the install directory is not on `PATH`.

| Platform | Release target |
|---|---|
| Linux x86_64 | `x86_64-unknown-linux-gnu` |
| Linux aarch64 | `aarch64-unknown-linux-gnu` |
| macOS arm64 | `aarch64-apple-darwin` |
| macOS x86_64 | `x86_64-apple-darwin` |

Any other platform fails with a list of the supported platforms and targets.

By default, the script installs the latest release. Pin a version with `--version` or the `SPOCK_VERSION` environment variable, and change the install directory with `SPOCK_INSTALL_DIR` (default `$HOME/.local/bin`). Versions are normalized, so `0.1.0` and `v0.1.0` both select the `v0.1.0` tag; `latest` is also accepted.

```sh
# Pin a release.
curl -fsSL https://spock.vrajat.com/install.sh | sh -s -- --version 0.1.0

# Or set options in the environment of the shell that runs the script.
curl -fsSL https://spock.vrajat.com/install.sh | SPOCK_VERSION=v0.1.0 SPOCK_INSTALL_DIR="$HOME/bin" sh
```

Run `sh install.sh --help` for the full usage.

## Docker

The container image is published to GitHub Container Registry as `ghcr.io/vrajat/spock:<tag>` and `ghcr.io/vrajat/spock:latest`. Its entrypoint is `spock`, it exposes port `9200`, and it is built with the `server` and `ingest` features. It runs as a non-root `spock` user.

```sh
docker run --rm -p 9200:9200 \
  -e SPOCK_ROOT=s3://my-bucket/indexes \
  -e SPOCK_NAMESPACE=prod \
  ghcr.io/vrajat/spock:latest \
  serve --listen 0.0.0.0:9200 --cache-dir /tmp/spock-cache
```

To accept `_bulk` writes on the same server, add `--ingest-index` and a buffer location: `--buffer-dir <dir>` for a local directory or `--buffer-bucket` plus `--buffer-region` for S3. A local buffer is a directory inside the container, so mount a host directory into both `spock serve` and `spock ingest` at the same path so both processes see the same queue, and make it writable by the container's non-root `spock` user.

```sh
docker run --rm -p 9200:9200 \
  -e SPOCK_ROOT=s3://my-bucket/indexes \
  -e SPOCK_NAMESPACE=prod \
  -v "$PWD/spock-buffer:/var/lib/spock/buffer" \
  ghcr.io/vrajat/spock:latest \
  serve --listen 0.0.0.0:9200 --cache-dir /tmp/spock-cache \
  --ingest-index k8s-logs --buffer-dir /var/lib/spock/buffer
```

Run `spock ingest` with the same buffer options as a long-running consumer to commit buffered `_bulk` batches into the index:

```sh
docker run --rm \
  -e SPOCK_ROOT=s3://my-bucket/indexes \
  -e SPOCK_NAMESPACE=prod \
  -v "$PWD/spock-buffer:/var/lib/spock/buffer" \
  ghcr.io/vrajat/spock:latest \
  ingest --index k8s-logs --buffer-dir /var/lib/spock/buffer
```

An S3 buffer avoids sharing a local directory between containers.

## Build from source

All source builds need Rust 1.95 or newer, a C compiler, CMake, and `make`: the Rust TLS dependency builds with CMake and a C compiler.

```sh
git clone https://github.com/vrajat/spock.git
cd spock
```

Choose the features for what you need:

| Command | Includes |
|---|---|
| `cargo build --release --features server,ingest` | CLI, `spock serve` with `_bulk` ingest endpoints, and `spock ingest` |
| `cargo build --release --features server` | CLI and the read-only `spock serve`; no `_bulk` ingest endpoints or `ingest` command, and no `ingest` dependencies |
| `cargo build --release` | CLI only (`create`, `load`, `query`, `merge`, `expire`, `gc`, and so on) |

The binaries are written to `target/release/`. The `server,ingest` build is the one used for the release tarballs and container image, and is required for the streaming write path in [Quickstart](quickstart.md#3-running-the-streaming-pipeline-from-the-cli).

For how batches commit and become visible to readers, see [Writes and commits](how-it-works/writes.md) and [Reads](how-it-works/reads.md).
