#!/usr/bin/env bash
# Start the PHP quote service (the parity oracle) in the foreground.
#
# Port contract (parity/README.md, "Port contract"):
#   * reads QUOTE_PORT, IPV6_ENABLED and OTEL_* exactly as given; adds no options
#   * stdout belongs to the service only; every setup message goes to stderr
#
# Setup (idempotent, serialized with flock so two instances can start at once):
#   1. copy php/ (unchanged) to /var/www, the production Dockerfile layout (D3)
#   2. composer install --ignore-platform-reqs from the pinned composer.lock
#   3. build ext-opentelemetry with phpize (PECL tarball, GitHub tag as fallback)
# Then exec php public/index.php with OTEL_PHP_AUTOLOAD_ENABLED=true (D1).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="$REPO_ROOT/php"
APP_DIR="${QUOTE_PHP_APP_DIR:-/var/www}"
CACHE_DIR="${QUOTE_PARITY_CACHE:-/var/cache/quote-parity}"
OTEL_EXT_VERSION="1.5.0"
EXT_DIR="$CACHE_DIR/ext-opentelemetry-$OTEL_EXT_VERSION-php$(php-config --phpapi)"
EXT_SO="$EXT_DIR/opentelemetry.so"

# Extensions of the official php:8.5-cli image plus pcntl (built in here) and
# opentelemetry. php -n keeps Ubuntu's php.ini out, so error display and
# zend.exception_ignore_args use PHP's built-in defaults like production.
PHP_EXTS=(xml dom simplexml xmlreader xmlwriter ctype curl fileinfo iconv mbstring
          pdo pdo_sqlite sqlite3 phar posix tokenizer)

log() { echo "[start-php] $*" >&2; }

build_ext() {
  local work
  work="$(mktemp -d)"
  log "building ext-opentelemetry $OTEL_EXT_VERSION in $work"
  if curl -fsSL --max-time 60 -o "$work/ext.tgz" "https://pecl.php.net/get/opentelemetry-$OTEL_EXT_VERSION.tgz"; then
    tar -xzf "$work/ext.tgz" -C "$work"
    src="$(find "$work" -maxdepth 2 -name config.m4 -printf '%h\n' | head -n1)"
  else
    log "PECL unreachable, using the GitHub tag $OTEL_EXT_VERSION of opentelemetry-php-instrumentation"
    curl -fsSL --max-time 120 -o "$work/ext.tgz" \
      "https://github.com/open-telemetry/opentelemetry-php-instrumentation/archive/refs/tags/$OTEL_EXT_VERSION.tar.gz"
    tar -xzf "$work/ext.tgz" -C "$work"
    src="$(find "$work" -maxdepth 3 -name config.m4 -printf '%h\n' | head -n1)"
  fi
  [ -n "$src" ] || { log "ext-opentelemetry source not found"; exit 1; }
  (cd "$src" && phpize && ./configure && make -j"$(nproc)") >&2
  mkdir -p "$EXT_DIR"
  cp "$src/modules/opentelemetry.so" "$EXT_SO.tmp"
  mv "$EXT_SO.tmp" "$EXT_SO"
  rm -rf "$work"
}

setup() {
  mkdir -p "$CACHE_DIR" "$APP_DIR"
  exec 9>"$CACHE_DIR/setup.lock"
  flock 9

  local src_stamp
  src_stamp="$(cd "$SRC_DIR" && find . -path ./vendor -prune -o -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1)"
  if [ "$(cat "$APP_DIR/.parity-src-stamp" 2>/dev/null || true)" != "$src_stamp" ]; then
    log "installing php/ into $APP_DIR"
    find "$APP_DIR" -mindepth 1 -maxdepth 1 ! -name vendor ! -name .parity-vendor-stamp -exec rm -rf {} +
    (cd "$SRC_DIR" && tar --exclude=./vendor -cf - .) | (cd "$APP_DIR" && tar -xf -)
    echo "$src_stamp" > "$APP_DIR/.parity-src-stamp"
  fi

  local lock_stamp
  lock_stamp="$(sha256sum "$SRC_DIR/composer.lock" | cut -d' ' -f1)"
  if [ ! -f "$APP_DIR/vendor/autoload.php" ] || [ "$(cat "$APP_DIR/.parity-vendor-stamp" 2>/dev/null || true)" != "$lock_stamp" ]; then
    log "composer install (pinned composer.lock)"
    (cd "$APP_DIR" && COMPOSER_ALLOW_SUPERUSER=1 composer install --ignore-platform-reqs \
      --no-interaction --no-plugins --no-scripts --no-dev --prefer-dist --no-progress) >&2
    echo "$lock_stamp" > "$APP_DIR/.parity-vendor-stamp"
  fi

  [ -f "$EXT_SO" ] || build_ext

  flock -u 9
  exec 9>&-
}

setup

PHP_ARGS=(-n)
for e in "${PHP_EXTS[@]}"; do PHP_ARGS+=(-d "extension=$e"); done
PHP_ARGS+=(-d "extension=$EXT_SO")

if ! php "${PHP_ARGS[@]}" -r 'exit(extension_loaded("opentelemetry") ? 0 : 1);' >&2; then
  log "ext-opentelemetry failed to load; refusing to start without PHP telemetry"
  exit 1
fi

export OTEL_PHP_AUTOLOAD_ENABLED=true
cd "$APP_DIR"
exec php "${PHP_ARGS[@]}" public/index.php
