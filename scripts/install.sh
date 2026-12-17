#!/usr/bin/env bash
set -euo pipefail

# Download and install the latest mssgs-bridge release binary for Linux or macOS.
REPO="DeviaVir/mssgs-bridge"
INSTALL_DIR="${INSTALL_DIR:-$HOME/.local/bin}"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"
case "$OS" in
  linux|darwin) ;;
  *) echo "Unsupported OS: $OS" >&2; exit 1 ;;
esac
case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *) echo "Unsupported architecture: $ARCH" >&2; exit 1 ;;
esac

ASSET="mssgs-bridge-${OS}-${ARCH}"
URL="https://github.com/${REPO}/releases/latest/download/${ASSET}"
SUMS_URL="https://github.com/${REPO}/releases/latest/download/SHA256SUMS.txt"

TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

echo "Downloading ${ASSET} from ${REPO}..."
curl -fL --progress-bar -o "${TMPDIR}/${ASSET}" "${URL}"

curl -fsSL -o "${TMPDIR}/SHA256SUMS.txt" "${SUMS_URL}"
EXPECTED="$(awk -v f="${ASSET}" '$2 == f {print $1}' "${TMPDIR}/SHA256SUMS.txt")"
if [ -z "${EXPECTED}" ]; then
  echo "Checksum entry for ${ASSET} not found in SHA256SUMS.txt" >&2
  exit 1
fi
if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL="$(sha256sum "${TMPDIR}/${ASSET}" | awk '{print $1}')"
else
  ACTUAL="$(shasum -a 256 "${TMPDIR}/${ASSET}" | awk '{print $1}')"
fi
if [ "${EXPECTED}" != "${ACTUAL}" ]; then
  echo "Checksum mismatch for ${ASSET}: expected ${EXPECTED}, got ${ACTUAL}" >&2
  exit 1
fi
echo "Verified SHA256 checksum."

mkdir -p "${INSTALL_DIR}"
chmod +x "${TMPDIR}/${ASSET}"
mv "${TMPDIR}/${ASSET}" "${INSTALL_DIR}/mssgs-bridge"

echo "Installed to ${INSTALL_DIR}/mssgs-bridge"
"${INSTALL_DIR}/mssgs-bridge" --version || true
