#!/usr/bin/env bash
# Three real PostgreSQL servers in one place, for post 3. Called by ReplicationLab.java, never by hand.
#   n1 (port 5441) is the primary. n2 (5442) and n3 (5443) are standbys that copy it.
#   Each standby reaches n1 through delay.pl, which adds distance: write milliseconds into $LAB/delay.n2 or .n3.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
LAB=${LAB_DIR:-/tmp/ha}
export PATH="$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1):$PATH" PGPASSWORD=lab PGUSER=lab
port() { echo $((5440 + ${1#n})); }
start() { pg_ctl -D "$LAB/$1" -l "$LAB/$1.log" -w -t 60 -o "-p $(port "$1")" start >/dev/null; }

up() {
  down
  mkdir -p "$LAB"; echo lab > "$LAB/pw"; echo 0 > "$LAB/delay.n2"; echo 0 > "$LAB/delay.n3"
  initdb -D "$LAB/n1" -U lab --pwfile="$LAB/pw" --auth=scram-sha-256 --data-checksums >/dev/null   # checksums also allow pg_rewind
  cat >> "$LAB/n1/postgresql.conf" <<C
listen_addresses = '*'
unix_socket_directories = '$LAB'
wal_level = logical              # also allows the two-primaries experiment
hot_standby_feedback = off       # the default, written down because one experiment depends on it
C
  echo "host all all 0.0.0.0/0 scram-sha-256" >> "$LAB/n1/pg_hba.conf"
  start n1
  psql -qX -h 127.0.0.1 -p 5441 -d postgres -c 'CREATE DATABASE lab'
  for n in n2 n3; do
    perl "$here/delay.pl" $((5450 + ${n#n})) 5441 "$LAB/delay.$n" >"$LAB/proxy.$n.log" 2>&1 & echo $! > "$LAB/proxy.$n.pid"
    sleep 0.3
    pg_basebackup -D "$LAB/$n" -R -C -S "$n" -c fast \
      -d "host=127.0.0.1 port=$((5450 + ${n#n})) user=lab password=lab application_name=$n"
    start "$n"
  done
}
down() {
  for n in n1 n2 n3; do [ -f "$LAB/$n/postmaster.pid" ] && pg_ctl -D "$LAB/$n" -m immediate stop >/dev/null || true; done
  for f in "$LAB"/proxy.*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -rf "${LAB:?}"/n1 "$LAB"/n2 "$LAB"/n3 "$LAB"/proxy.*
}
# The old primary comes back as a copy of the new one. Whatever only it knew is thrown away.
rejoin() {
  start n1; pg_ctl -D "$LAB/n1" -m fast stop >/dev/null      # pg_rewind needs a clean stop
  pg_rewind -D "$LAB/n1" -R --source-server="host=127.0.0.1 port=5442 user=lab password=lab dbname=postgres"
  psql -qX -h 127.0.0.1 -p 5442 -d postgres -c "ALTER SYSTEM RESET synchronous_standby_names" -c "SELECT pg_reload_conf()" >/dev/null
  start n1
}
case "$1" in
  up|down|rejoin) "$1" ;;
  start)   start "$2" ;;
  stop)    pg_ctl -D "$LAB/$2" -m fast stop >/dev/null ;;
  crash)   pg_ctl -D "$LAB/$2" -m immediate stop >/dev/null ;;   # no goodbye, nothing more is sent
  promote) pg_ctl -D "$LAB/$2" -w promote >/dev/null ;;
  delay)   echo "$3" > "$LAB/delay.$2" ;;
  *) echo "unknown command $1" >&2; exit 2 ;;
esac
