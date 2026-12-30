#!/usr/bin/env bash
# Usage: ./run.sh 00   or   ./run.sh 01
# Runs every script of one post against the database from compose.yaml.
set -euo pipefail
cd "$(dirname "$0")"
folder=$(ls -d "${1:?give a post number, for example 01}"-*/ | head -1)
JDBC_VERSION=42.7.8
jar="${JDBC_JAR:-.cache/postgresql-$JDBC_VERSION.jar}"
if [ ! -f "$jar" ]; then
  mkdir -p .cache
  curl -fsSL -o "$jar" "https://repo1.maven.org/maven2/org/postgresql/postgresql/$JDBC_VERSION/postgresql-$JDBC_VERSION.jar"
fi
run_sql() {
  if [ -n "${PSQL:-}" ]; then $PSQL -v ON_ERROR_STOP=1 -f "$1"
  else docker compose exec -T db psql -U lab -d lab -v ON_ERROR_STOP=1 -f "/work/$1"; fi
}
for f in "$folder"*.sql;  do [ -e "$f" ] || continue; echo "== $f"; run_sql "$f"; done
for f in "$folder"*.java; do [ -e "$f" ] || continue; echo "== $f"; java -cp "$jar" "$f"; done
