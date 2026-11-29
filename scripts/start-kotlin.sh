#!/usr/bin/env bash
# Start the Kotlin port of the quote service in the foreground.
#
# Port contract (parity/README.md, "Port contract", D7):
#   * Gradle project at kotlin/ with rootProject.name "quote"
#   * "gradle -p kotlin installDist" builds kotlin/build/install/quote/bin/quote
#     (kotlin/build/ must be gitignored by the port)
#   * the service reads QUOTE_PORT, IPV6_ENABLED and OTEL_* exactly as given; no new options
#   * stdout belongs to the service; build output goes to stderr
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT="$REPO_ROOT/kotlin"
BIN="$PROJECT/build/install/quote/bin/quote"
CACHE_DIR="${QUOTE_PARITY_CACHE:-/var/cache/quote-parity}"

if [ ! -f "$PROJECT/settings.gradle.kts" ] && [ ! -f "$PROJECT/settings.gradle" ]; then
  echo "[start-kotlin] no Gradle settings file in $PROJECT: the Kotlin port does not exist yet" >&2
  exit 1
fi

mkdir -p "$CACHE_DIR"
(
  flock 9
  gradle -p "$PROJECT" --quiet installDist
) 9>"$CACHE_DIR/kotlin-build.lock" >&2

if [ ! -x "$BIN" ]; then
  echo "[start-kotlin] $BIN was not built (is rootProject.name \"quote\"?)" >&2
  exit 1
fi

exec "$BIN"
