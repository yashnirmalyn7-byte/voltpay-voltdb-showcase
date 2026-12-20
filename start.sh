#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT_DIR"

# Prefer Homebrew OpenJDK 21 if available on macOS
if [ -d "/opt/homebrew/opt/openjdk@21" ]; then
  export JAVA_HOME="/opt/homebrew/opt/openjdk@21"
  export PATH="$JAVA_HOME/bin:$PATH"
fi

# Prefer Homebrew Maven if not already in PATH
if ! command -v mvn >/dev/null 2>&1 && [ -x "/opt/homebrew/bin/mvn" ]; then
  export PATH="/opt/homebrew/bin:$PATH"
fi

JAR="$ROOT_DIR/target/voltpay-showcase.jar"
if [ ! -f "$JAR" ] || [ "${1:-}" = "--rebuild" ]; then
  echo "▶ Building VoltPay executable JAR with Maven..."
  mvn -q clean package -DskipTests
fi

echo "▶ Launching VoltPay Showcase on http://localhost:${APP_PORT:-8090} ..."
exec java \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  -jar "$JAR"
