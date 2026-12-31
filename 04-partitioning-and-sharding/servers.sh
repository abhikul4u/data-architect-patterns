#!/usr/bin/env bash
# Four PostgreSQL servers that know nothing about each other: the shards of post 4. Ports 5461 to 5464.
set -euo pipefail
LAB=${LAB_DIR:-/tmp/shards}
export PATH="$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1):$PATH"
down() {
  for n in 1 2 3 4; do [ -f "$LAB/s$n/postmaster.pid" ] && pg_ctl -D "$LAB/s$n" -m immediate stop >/dev/null || true; done
  rm -rf "${LAB:?}"
}
up() {
  down; mkdir -p "$LAB"; echo lab > "$LAB/pw"
  for n in 1 2 3 4; do
    initdb -D "$LAB/s$n" -U lab --pwfile="$LAB/pw" --auth=scram-sha-256 >/dev/null
    cat >> "$LAB/s$n/postgresql.conf" <<C
listen_addresses = '*'
unix_socket_directories = '$LAB'
wal_level = logical               # lets a bucket move while it is in use
max_prepared_transactions = 10    # allows two-phase commit
C
    echo "host all all 0.0.0.0/0 scram-sha-256" >> "$LAB/s$n/pg_hba.conf"
    pg_ctl -D "$LAB/s$n" -l "$LAB/s$n.log" -w -o "-p 546$n" start >/dev/null
  done
}
case "$1" in up|down) "$1" ;; *) echo "up or down" >&2; exit 2 ;; esac
