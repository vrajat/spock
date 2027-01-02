#!/bin/sh
# Install the spock binary from GitHub Releases.
set -eu

REPO="vrajat/spock"
RELEASES_URL="https://github.com/${REPO}/releases"

usage() {
  cat <<'USAGE'
Install the spock binary from GitHub Releases.

Usage:
  install.sh [--version <tag>]

Options:
  --version <tag>    Release version to install (for example 0.1.0 or v0.1.0;
                     default: latest)
  -h, --help         Show this help

Environment:
  SPOCK_VERSION      Release version to install (overridden by --version)
  SPOCK_INSTALL_DIR  Install directory (default: $HOME/.local/bin)
USAGE
}

fail() {
  printf 'spock-install: %s\n' "$*" >&2
  exit 1
}

version="${SPOCK_VERSION:-latest}"

while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --version)
      [ $# -ge 2 ] || fail "--version requires a value; use --help for usage"
      version="$2"
      shift 2
      ;;
    --version=*)
      version="${1#--version=}"
      shift
      ;;
    *)
      usage >&2
      fail "unknown argument: $1"
      ;;
  esac
done

if [ -n "${SPOCK_INSTALL_DIR:-}" ]; then
  install_dir="$SPOCK_INSTALL_DIR"
elif [ -n "${HOME:-}" ]; then
  install_dir="${HOME}/.local/bin"
else
  fail "HOME is unset; set SPOCK_INSTALL_DIR to choose an install directory"
fi
while [ "$install_dir" != "/" ] && [ "${install_dir%/}" != "$install_dir" ]; do
  install_dir="${install_dir%/}"
done
[ -n "$install_dir" ] || fail "install directory is empty"

case "$version" in
  ""|*[!0-9A-Za-z._-]*)
    fail "invalid version: $version"
    ;;
esac

if [ "$version" = "latest" ]; then
  base_url="${RELEASES_URL}/latest/download"
else
  case "$version" in
    v*) tag="$version" ;;
    *) tag="v${version}" ;;
  esac
  base_url="${RELEASES_URL}/download/${tag}"
fi

os="$(uname -s)"
arch="$(uname -m)"
case "${os}:${arch}" in
  Linux:x86_64)
    target="x86_64-unknown-linux-gnu"
    ;;
  Linux:aarch64|Linux:arm64)
    target="aarch64-unknown-linux-gnu"
    ;;
  Darwin:arm64)
    target="aarch64-apple-darwin"
    ;;
  Darwin:x86_64)
    target="x86_64-apple-darwin"
    ;;
  *)
    fail "unsupported platform ${os} ${arch}; supported platforms and targets: Linux x86_64 (x86_64-unknown-linux-gnu), Linux aarch64 (aarch64-unknown-linux-gnu), macOS arm64 (aarch64-apple-darwin), macOS x86_64 (x86_64-apple-darwin)"
    ;;
esac

filename="spock-${target}.tar.gz"

tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/spock-install.XXXXXX")"
trap 'rm -rf "$tmpdir"' EXIT
trap 'exit 1' HUP INT TERM

curl -fsSL -o "${tmpdir}/${filename}" "${base_url}/${filename}"
curl -fsSL -o "${tmpdir}/SHA256SUMS" "${base_url}/SHA256SUMS"

expected="$(awk -v name="$filename" '$2 == name { print $1; exit }' "${tmpdir}/SHA256SUMS")"
[ -n "$expected" ] || fail "no SHA-256 entry for ${filename} in SHA256SUMS"

if command -v sha256sum >/dev/null 2>&1; then
  actual="$(sha256sum "${tmpdir}/${filename}" | awk '{ print $1 }')"
elif command -v shasum >/dev/null 2>&1; then
  actual="$(shasum -a 256 "${tmpdir}/${filename}" | awk '{ print $1 }')"
elif command -v openssl >/dev/null 2>&1; then
  actual="$(openssl dgst -sha256 "${tmpdir}/${filename}" | awk '{ print $NF }')"
else
  fail "no SHA-256 tool found; install sha256sum, shasum, or openssl"
fi

expected_lc="$(printf '%s' "$expected" | tr '[:upper:]' '[:lower:]')"
actual_lc="$(printf '%s' "$actual" | tr '[:upper:]' '[:lower:]')"
if [ "$actual_lc" != "$expected_lc" ]; then
  fail "SHA-256 mismatch for ${filename}: expected ${expected_lc}, got ${actual_lc}"
fi

tar -xzf "${tmpdir}/${filename}" -C "$tmpdir" spock
[ -f "${tmpdir}/spock" ] || fail "archive did not contain spock"

mkdir -p "$install_dir"
staged="${install_dir}/.spock.tmp.$$"
if ! { cp "${tmpdir}/spock" "$staged" && chmod 0755 "$staged" && mv -f "$staged" "${install_dir}/spock"; }; then
  rm -f "$staged"
  fail "could not install spock to ${install_dir}"
fi

printf 'Installed spock to %s\n' "${install_dir}/spock"

case ":${PATH:-}:" in
  *":${install_dir}:"*) ;;
  *)
    printf 'Warning: %s is not on PATH; add it to PATH to run spock.\n' "$install_dir" >&2
    ;;
esac
