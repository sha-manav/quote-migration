#!/usr/bin/env bash
# Start the Go port of the quote service in the foreground.
#
# Port contract (parity/README.md, "Port contract", D7):
#   * Go module and main package live at go/ and build with "go build ."
#   * the binary is written outside the git tree (${QUOTE_PARITY_CACHE:-/var/cache/quote-parity}/go/quote)
#   * the service reads QUOTE_PORT, IPV6_ENABLED and OTEL_* exactly as given; no new options
#   * stdout belongs to the service; build output goes to stderr
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE_DIR="${QUOTE_PARITY_CACHE:-/var/cache/quote-parity}"
OUT_DIR="$CACHE_DIR/go"
BIN="$OUT_DIR/quote"

if [ ! -f "$REPO_ROOT/go/go.mod" ]; then
  echo "[start-go] $REPO_ROOT/go/go.mod not found: the Go port does not exist yet" >&2
  exit 1
fi

mkdir -p "$OUT_DIR"
(
  flock 9
  cd "$REPO_ROOT/go"
  go build -o "$BIN.tmp" .
  mv "$BIN.tmp" "$BIN"
) 9>"$OUT_DIR/build.lock" >&2

exec "$BIN"
