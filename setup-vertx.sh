#!/usr/bin/env bash
set -euo pipefail

REV="d802cd90fc120348d034c95a1c7bc49331619879"
TMP_DIR="${1:-/tmp/vertx-pr6462-src}"

if [ ! -d "$TMP_DIR/.git" ]; then
  mkdir -p "$TMP_DIR"
  git -C "$TMP_DIR" init -q
  git -C "$TMP_DIR" remote add origin https://github.com/eclipse-vertx/vert.x.git
fi

git -C "$TMP_DIR" fetch --depth 1 origin "$REV"
git -C "$TMP_DIR" checkout -q FETCH_HEAD

echo "Building and installing io.vertx:vertx-core:5.3.0-SNAPSHOT at $REV..."
(cd "$TMP_DIR" && mvn -q -pl vertx-core -am install -DskipTests -Dmaven.javadoc.skip=true -DskipEnforcer=true)
echo "Done."
