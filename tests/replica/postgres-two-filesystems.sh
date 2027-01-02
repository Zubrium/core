#!/usr/bin/env bash
# Native PostgreSQL controlled failover across two host filesystems.
# Both the binary directory and external root must be explicitly supplied.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
: "${CORE_TEST_PG_BIN:?set the PostgreSQL 16 binary directory}"
: "${CORE_TEST_EXTERNAL_ROOT:?set an existing external filesystem root}"
bin=$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$CORE_TEST_PG_BIN")
external_root=$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$CORE_TEST_EXTERNAL_ROOT")
internal_root=$(python3 -c 'import os; print(os.path.realpath("/tmp"))')
python3 - "$internal_root" "$external_root" "$bin" <<'PY'
import os, sys
a, b, bin = sys.argv[1:]
if not os.path.isdir(b) or os.stat(a).st_dev == os.stat(b).st_dev:
    raise SystemExit("two distinct host filesystems are required")
if not all(os.access(os.path.join(bin, name), os.X_OK) for name in ("postgres", "initdb", "pg_ctl")):
    raise SystemExit("PostgreSQL binaries are missing")
print("host device IDs:", os.stat(a).st_dev, os.stat(b).st_dev)
PY
"$bin/postgres" --version | grep -E '^postgres .* 16\.' >/dev/null
: "${CORE_TEST_RUN_ID:?set a unique 16-character lowercase hexadecimal run ID}"
: "${CORE_TEST_PRIMARY_PORT:?set the unused primary loopback port}"
: "${CORE_TEST_STANDBY_PORT:?set the unused standby loopback port}"
id=$CORE_TEST_RUN_ID
[[ "$id" =~ ^[a-f0-9]{16}$ ]]
for port in "$CORE_TEST_PRIMARY_PORT" "$CORE_TEST_STANDBY_PORT"; do
  [[ "$port" =~ ^[0-9]{4,5}$ ]] && (( 10#$port >= 1024 && 10#$port <= 65535 ))
done
[[ "$CORE_TEST_PRIMARY_PORT" != "$CORE_TEST_STANDBY_PORT" ]]
base="core-pg-disks-$id"
work="$internal_root/$base"; external="$external_root/$base"
primary="$external/data"; standby="$work/data"
db="core_qa_replica_$id"
pp=$CORE_TEST_PRIMARY_PORT; sp=$CORE_TEST_STANDBY_PORT
python3 - "$pp" "$sp" <<'PYPORTS'
import socket, sys
sockets = []
for port in map(int, sys.argv[1:]):
    sock = socket.socket(); sock.bind(("127.0.0.1", port)); sockets.append(sock)
PYPORTS
printf 'run=%s\nports=127.0.0.1:%s,127.0.0.1:%s\ndatabase=%s\npaths=%s,%s\nprocesses=native PostgreSQL primary,standby,probe\n' \
  "$id" "$pp" "$sp" "$db" "$work" "$external"
if [[ -e "$work" || -L "$work" || -e "$external" || -L "$external" ]]; then exit 2; fi
mkdir -m 700 "$work"
printf '%s\n' "$id" > "$work/owner"
test_pid=
stop_cluster() {
  local data=$1 pid command
  [[ -f "$data/postmaster.pid" ]] || return 0
  read -r pid < "$data/postmaster.pid"
  [[ "$pid" =~ ^[0-9]+$ ]] || return 1
  if ! kill -0 "$pid" 2>/dev/null; then
    rm -f -- "$data/postmaster.pid"
    return 0
  fi
  command=$(ps -p "$pid" -o command= 2>/dev/null || true)
  [[ "$command" == *"$data"* && "$command" == *postgres* ]] || return 1
  "$bin/pg_ctl" -D "$data" -m immediate -w -t 30 stop >/dev/null
}
cleanup() {
  local result=$?
  trap - EXIT
  set +e
  if [[ "$result" != 0 ]]; then
    python3 - "$work" "$external" <<'PYLOG'
import os, pathlib, sys
password_file = pathlib.Path(sys.argv[1]) / "password"
password = password_file.read_text().strip() if password_file.exists() else ""
for p in (pathlib.Path(sys.argv[1]) / "init.log", pathlib.Path(sys.argv[2]) / "postgres.log",
          pathlib.Path(sys.argv[1]) / "standby.log", pathlib.Path(sys.argv[1]) / "test.log"):
    if p.is_file():
        print(str(p) + ":")
        for line in p.read_text(errors="replace").splitlines()[-25:]:
            print(line.replace(password, "[redacted]") if password else line)
PYLOG
  fi
  if [[ -n "$test_pid" ]]; then
    kill -- "-$test_pid" 2>/dev/null
    wait "$test_pid" 2>/dev/null
  fi
  stop_cluster "$standby" || result=1
  stop_cluster "$primary" || result=1
  if [[ -f "$work/owner" && -f "$external/owner" &&
        "$(cat "$work/owner")" == "$id" && "$(cat "$external/owner")" == "$id" &&
        ! -e "$standby/postmaster.pid" && ! -e "$primary/postmaster.pid" ]]; then
    rm -rf -- "$work" "$external" || result=1
  elif [[ ! -e "$external" && -f "$work/owner" && "$(cat "$work/owner")" == "$id" ]]; then
    rm -rf -- "$work" || result=1
  else
    echo 'Ownership or shutdown not confirmed; inspect named paths' >&2
    result=1
  fi
  if [[ -e "$work" || -e "$external" ]]; then result=1; fi
  echo "cleanup exit=$result run=$id"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
mkdir -m 700 "$external"
printf '%s\n' "$id" > "$external/owner"
password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
printf '%s\n' "$password" > "$work/password"
"$bin/initdb" -D "$primary" --username=postgres --auth-host=scram-sha-256 --auth-local=trust --pwfile="$work/password" >"$work/init.log" 2>&1
# A cold copy is consistent and needs no additional PostgreSQL utilities.
cp -R "$primary" "$standby"
touch "$standby/standby.signal"
printf "primary_conninfo = 'host=127.0.0.1 port=%s user=postgres password=%s application_name=core_qa_%s'\n" \
  "$pp" "$password" "$id" >> "$standby/postgresql.auto.conf"
printf "wal_level = replica\nmax_wal_senders = 10\nhot_standby = on\nsynchronous_standby_names = '*'\nsynchronous_commit = 'remote_apply'\n" >> "$primary/postgresql.conf"
"$bin/pg_ctl" -D "$primary" -l "$external/postgres.log" -w -t 30 \
  -o "-h 127.0.0.1 -p $pp -k $work -c shared_buffers=16MB -c max_connections=100" start >/dev/null
"$bin/pg_ctl" -D "$standby" -l "$work/standby.log" -w -t 30 \
  -o "-h 127.0.0.1 -p $sp -k $work -c shared_buffers=16MB -c max_connections=100" start >/dev/null
cat > "$work/probe.go" <<'GO'
package main
import (
	"context"
	"fmt"
	"os"
	"time"
	"github.com/jackc/pgx/v5"
)
func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, os.Getenv("CORE_PROBE_URL"))
	if err != nil { fmt.Fprintln(os.Stderr, "probe connection failed"); os.Exit(1) }
	defer conn.Close(ctx)
	if os.Getenv("CORE_PROBE_EXEC") == "1" {
		if _, err := conn.Exec(ctx, os.Args[1]); err != nil { fmt.Fprintln(os.Stderr, "probe execution failed"); os.Exit(1) }
		return
	}
	var result string
	if err := conn.QueryRow(ctx, os.Args[1]).Scan(&result); err != nil { fmt.Fprintln(os.Stderr, "probe query failed"); os.Exit(1) }
	fmt.Println(result)
}
GO
go build -o "$work/probe" "$work/probe.go"
export CORE_PROBE_URL="postgres://postgres:$password@127.0.0.1:$pp/postgres?sslmode=disable"
for _ in {1..60}; do
  [[ "$("$work/probe" "SELECT count(*)::text FROM pg_stat_replication WHERE sync_state='sync'")" == 1 ]] && break
  sleep 1
done
[[ "$("$work/probe" "SELECT count(*)::text FROM pg_stat_replication WHERE sync_state='sync'")" == 1 ]]
[[ "$("$work/probe" "SELECT current_setting('synchronous_commit')")" == remote_apply ]]
CORE_PROBE_EXEC=1 "$work/probe" "CREATE DATABASE $db"
export CORE_TEST_REPLICA_PRIMARY="postgres://postgres:$password@127.0.0.1:$pp/$db?sslmode=disable"
export CORE_TEST_REPLICA_STANDBY="postgres://postgres:$password@127.0.0.1:$sp/$db?sslmode=disable"
export CORE_TEST_FAILOVER_DIR="$work" CORE_TEST_TWO_FILESYSTEMS=1
python3 -c 'import os; os.setsid(); os.execvp("python3", ["python3","tests/run.py","e2e","--package","./infrastructure/db/repositories","--run","^TestSQLPrimaryTwoFilesystemsLoadRecovery$","--verbose"])' >"$work/test.log" 2>&1 &
test_pid=$!
for _ in {1..480}; do
  [[ -f "$work/ready" ]] && break
  if ! kill -0 "$test_pid" 2>/dev/null; then wait "$test_pid"; exit 1; fi
  sleep 1
done
[[ -f "$work/ready" ]]
stop_cluster "$primary"
# Keep the controlled outage open long enough to exercise client retries.
sleep 1
"$bin/pg_ctl" -D "$standby" -w -t 30 promote >/dev/null
touch "$work/promoted"
if wait "$test_pid"; then
  test_pid=
  grep -E '^--- PASS: TestSQLPrimaryTwoFilesystemsLoadRecovery|acknowledged=|^e2e:' "$work/test.log"
  grep -q '^--- PASS: TestSQLPrimaryTwoFilesystemsLoadRecovery ' "$work/test.log"
else
  test_pid=
  grep -E 'FAIL|^e2e:' "$work/test.log" || true
  exit 1
fi
echo 'Synchronous replication and controlled primary stop verified across host filesystems'
