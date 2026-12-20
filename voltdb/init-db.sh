#!/usr/bin/env bash
set -euo pipefail

# Compiles the native VoltDB Java stored procedures against the exact VoltDB
# server JARs inside the running container (works with both slim JRE images
# like VoltDB 15.2.0 Developer Edition and JDK images like 9.2.1), loads them
# via LOAD CLASSES, applies schema.sql, and seeds initial reference data.

CONTAINER="${VOLTDB_CONTAINER:-voltpay-voltdb}"
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

# Prefer Homebrew OpenJDK 21 on macOS when compiling on the host
if [ -d "/opt/homebrew/opt/openjdk@21" ]; then
  export JAVA_HOME="/opt/homebrew/opt/openjdk@21"
  export PATH="$JAVA_HOME/bin:$PATH"
fi

echo "▶ Waiting for VoltDB container '$CONTAINER' to become healthy..."
until docker exec "$CONTAINER" sqlcmd --query="exec @Ping;" >/dev/null 2>&1; do
  sleep 2
done
echo "✔ VoltDB is reachable."

echo "▶ Extracting VoltDB procedure API JARs from container..."
mkdir -p "$BUILD_DIR/libs" "$BUILD_DIR/classes"
# Copy the exact JARs from the container so compiled classes match the running version
docker exec "$CONTAINER" bash -c 'ls /opt/voltdb/lib/volt-procedure-api-*.jar /opt/voltdb/voltdb/voltdb-*.jar /opt/voltdb/voltdb/voltdbclient-*.jar 2>/dev/null || true' \
  | while read -r jarpath; do
      [ -n "$jarpath" ] && docker cp "$CONTAINER:$jarpath" "$BUILD_DIR/libs/"
    done

CP="$(echo "$BUILD_DIR"/libs/*.jar | tr ' ' ':')"

echo "▶ Compiling Java stored procedures..."
javac --release 11 -encoding UTF-8 -cp "$CP" -d "$BUILD_DIR/classes" \
  "$ROOT_DIR"/voltdb/procedures/src/main/java/com/voltpay/procs/*.java
jar cf "$BUILD_DIR/voltpay-procs.jar" -C "$BUILD_DIR/classes" .
docker cp "$BUILD_DIR/voltpay-procs.jar" "$CONTAINER:/tmp/voltpay-procs.jar"
echo "✔ Built and uploaded /tmp/voltpay-procs.jar"

echo "▶ Loading procedure classes & applying schema.sql..."
docker exec -i "$CONTAINER" sqlcmd --query="LOAD CLASSES /tmp/voltpay-procs.jar;"
docker exec -i "$CONTAINER" sqlcmd < "$ROOT_DIR/voltdb/schema.sql"

echo "▶ Seeding merchant categories, fraud rules, and demo accounts..."
docker exec -i "$CONTAINER" sqlcmd < "$ROOT_DIR/voltdb/seed.sql"

echo "✔ VoltPay VoltDB database is initialized and ready!"
