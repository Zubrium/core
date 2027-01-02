#!/usr/bin/env bash
# Controlled PostgreSQL failover between a Docker host and a local native
# standby. Requires an already authenticated SSH control socket. Never manages
# pre-existing containers, volumes, networks or database instances.
# Supply a unique run ID, explicit free loopback ports and the existing image ID
# after recording a preflight manifest. No shared image is pulled or removed.
set -euo pipefail
trap 'echo "failure line=$LINENO status=$?" >&2' ERR
umask 077
cd "$(dirname "$0")/../.."
: "${CORE_TEST_SSH_SOCKET:?set the authenticated SSH control socket}"
: "${CORE_TEST_SSH_HOST:?set the SSH host, including user}"
: "${CORE_TEST_PG_BIN:?set PostgreSQL 16 binary directory}"
: "${CORE_TEST_PG_CLIENT_BIN:?set PostgreSQL client binary directory}"
: "${CORE_TEST_EXTERNAL_ROOT:?set the existing private test parent directory}"
sock=$CORE_TEST_SSH_SOCKET
host=$CORE_TEST_SSH_HOST
bin=$(cd "$CORE_TEST_PG_BIN" && pwd -P)
client=$(cd "$CORE_TEST_PG_CLIENT_BIN" && pwd -P)
parent=$(cd "$CORE_TEST_EXTERNAL_ROOT" && pwd -P)
[[ "$host" =~ ^[a-zA-Z0-9._-]+@[a-zA-Z0-9._-]+$ && -S "$sock" ]]
[[ -x "$client/pg_basebackup" && -x "$bin/pg_ctl" && -x "$client/psql" ]]
"$bin/postgres" --version | grep -E '^postgres .* 16\.' >/dev/null
sshcmd=(ssh -S "$sock" -o BatchMode=yes -o ControlMaster=no "$host")
ssh -S "$sock" -O check "$host" >/dev/null
: "${CORE_TEST_RUN_ID:?set a unique 16-character lowercase hexadecimal run ID}"
: "${CORE_TEST_LOCAL_PORT:?set the unused local tunnel port}"
: "${CORE_TEST_STANDBY_PORT:?set the unused local standby port}"
: "${CORE_TEST_REMOTE_PORT:?set the unused remote loopback port}"
: "${CORE_TEST_PG_IMAGE:?set the pre-existing PostgreSQL 16 image ID}"
[[ "$CORE_TEST_PG_IMAGE" =~ ^sha256:[a-f0-9]{64}$ ]]
id=$CORE_TEST_RUN_ID
[[ "$id" =~ ^[a-f0-9]{16}$ ]]
for port in "$CORE_TEST_LOCAL_PORT" "$CORE_TEST_STANDBY_PORT" "$CORE_TEST_REMOTE_PORT"; do
  [[ "$port" =~ ^[0-9]{4,5}$ ]] && (( 10#$port >= 1024 && 10#$port <= 65535 ))
done
[[ "$CORE_TEST_LOCAL_PORT" != "$CORE_TEST_STANDBY_PORT" ]]
container="core-pg-$id-primary"
volume="core-pg-$id-data"
network="core-pg-$id-net"
remote="/tmp/core-pg-$id"
work="$parent/core-pg-$id"
database="core_qa_replica_$id"
local_port=$CORE_TEST_LOCAL_PORT
standby_port=$CORE_TEST_STANDBY_PORT
remote_port=$CORE_TEST_REMOTE_PORT
python3 - "$local_port" "$standby_port" <<'PYPORTS'
import socket, sys
sockets = []
for port in map(int, sys.argv[1:]):
    sock = socket.socket(); sock.bind(("127.0.0.1", port)); sockets.append(sock)
PYPORTS
"${sshcmd[@]}" "python3 -c 'import socket; s=socket.socket(); s.bind((\"127.0.0.1\",$remote_port))'"
printf 'run=%s\nremote=%s\ncontainer=%s\nvolume=%s\nnetwork=%s\nlocal=%s\nports=remote:127.0.0.1:%s,tunnel:127.0.0.1:%s,standby:127.0.0.1:%s\ndatabase=%s\nimage=%s (pre-existing)\n' \
  "$id" "$remote" "$container" "$volume" "$network" "$work" "$remote_port" "$local_port" "$standby_port" "$database" "$CORE_TEST_PG_IMAGE"
echo 'controlled recovery budget_ms=20000'
[[ ! -e "$work" && ! -L "$work" ]]
"${sshcmd[@]}" "set -eu; test ! -e '$remote'; test ! -L '$remote'; docker image inspect '$CORE_TEST_PG_IMAGE' >/dev/null; ! docker container inspect '$container' >/dev/null 2>&1; ! docker volume inspect '$volume' >/dev/null 2>&1; ! docker network inspect '$network' >/dev/null 2>&1"
mkdir -m 700 "$work"
printf '%s\n' "$id" > "$work/owner"
test_pid=
forwarded=0
remote_created=0
stop_standby() {
  local pid command
  [[ -f "$work/standby/postmaster.pid" ]] || return 0
  read -r pid < "$work/standby/postmaster.pid"
  [[ "$pid" =~ ^[0-9]+$ ]] || return 1
  command=$(ps -p "$pid" -o command= 2>/dev/null || true)
  [[ "$command" == *postgres* && "$command" == *"$work/standby"* ]] || return 1
  "$bin/pg_ctl" -D "$work/standby" -m immediate -w -t 30 stop >/dev/null
}
cleanup() {
  local result=$?
  trap - EXIT ERR
  set +e
  if [[ "$result" != 0 ]]; then
    python3 - "$work" <<'PYLOG'
from pathlib import Path
import sys
work = Path(sys.argv[1])
password = work / "password"
secret = password.read_text().strip() if password.is_file() else ""
for log in (work / "standby.log", work / "test.log"):
    if log.is_file():
        print(log.name + ":")
        for line in log.read_text(errors="replace").splitlines()[-40:]:
            print(line.replace(secret, "[redacted]") if secret else line)
PYLOG
  fi
  if [[ -n "$test_pid" ]]; then kill -- "-$test_pid" 2>/dev/null; wait "$test_pid" 2>/dev/null; fi
  stop_standby || result=1
  if [[ "$forwarded" == 1 ]]; then
    ssh -S "$sock" -O cancel -L "127.0.0.1:$local_port:127.0.0.1:$remote_port" "$host" >/dev/null 2>&1 || result=1
  fi
  if [[ "$remote_created" == 1 ]]; then
    "${sshcmd[@]}" "bash -s -- '$id'" <<'REMOTE_CLEAN' || result=1
set -eu
id=$1; [[ "$id" =~ ^[a-f0-9]{16}$ ]]
dir="/tmp/core-pg-$id"; container="core-pg-$id-primary"; volume="core-pg-$id-data"; network="core-pg-$id-net"
[[ -d "$dir" && ! -L "$dir" && "$(cat "$dir/owner")" == "$id" ]]
for kind in container network volume; do
  case "$kind" in container) name=$container;; network) name=$network;; volume) name=$volume;; esac
  if docker "$kind" inspect "$name" >/dev/null 2>&1; then
    label=$(docker "$kind" inspect --format '{{ index .Labels "core.qa.run" }}' "$name" 2>/dev/null || true)
    if [[ "$kind" == container ]]; then
      label=$(docker container inspect --format '{{ index .Config.Labels "core.qa.run" }}' "$name")
    fi
    [[ "$label" == "$id" ]] || { echo "ownership mismatch $kind $name" >&2; exit 1; }
    if [[ "$kind" == container ]]; then docker container rm -f "$name" >/dev/null
    else docker "$kind" rm "$name" >/dev/null; fi
  fi
  ! docker "$kind" inspect "$name" >/dev/null 2>&1
done
rm -rf -- "$dir"
[[ ! -e "$dir" && ! -L "$dir" ]]
REMOTE_CLEAN
  fi
  if [[ -f "$work/owner" && "$(cat "$work/owner")" == "$id" && ! -e "$work/standby/postmaster.pid" ]]; then
    rm -rf -- "$work" || result=1
  else result=1; fi
  [[ ! -e "$work" ]] || result=1
  echo "cleanup run=$id exit=$result"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
printf '%s\n' "$password" > "$work/password"
# Mark ownership before any Docker resource is created. The password travels
# through SSH stdin and stays in the private, run-owned remote directory.
"${sshcmd[@]}" "set -eu; umask 077; mkdir -m 700 '$remote'; printf '%s\\n' '$id' > '$remote/owner'"
remote_created=1
printf '%s\n' "$password" | "${sshcmd[@]}" "set -eu; umask 077; read -r pw; printf 'POSTGRES_PASSWORD=%s\\nPOSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8\\n' \"\$pw\" > '$remote/env'"
"${sshcmd[@]}" "set -eu
docker network create --label core.qa.run=$id '$network' >/dev/null
docker volume create --label core.qa.run=$id '$volume' >/dev/null
docker create --name '$container' --label core.qa.run=$id --network '$network' \
  --publish '127.0.0.1:$remote_port:5432' --mount 'type=volume,source=$volume,target=/var/lib/postgresql/data' \
  --env-file '$remote/env' '$CORE_TEST_PG_IMAGE' -c wal_level=replica -c max_wal_senders=8 \
  -c shared_buffers=16MB -c max_connections=100 >/dev/null
docker start '$container' >/dev/null"
ssh -S "$sock" -O forward -L "127.0.0.1:$local_port:127.0.0.1:$remote_port" "$host" >/dev/null
forwarded=1
export PGPASSWORD="$password"
export PGCONNECT_TIMEOUT=3
primary_url="postgres://postgres:$password@127.0.0.1:$local_port/postgres?sslmode=disable"
for _ in {1..60}; do
  if "$client/psql" "$primary_url" -XAtqc 'SELECT 1' 2>/dev/null | grep -qx 1; then break; fi
  sleep 1
done
"$client/psql" "$primary_url" -XAtqc 'SELECT 1' | grep -qx 1
"${sshcmd[@]}" "docker exec '$container' sh -c 'df -P /var/lib/postgresql/data | tail -1; postgres --version'"
gateway=$("${sshcmd[@]}" "docker network inspect --format '{{(index .IPAM.Config 0).Gateway}}' '$network'")
[[ "$gateway" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]
# Replication has a separate pg_hba rule. Authorize only the gateway of this
# run's isolated network, using the password generated for this database.
"${sshcmd[@]}" "docker exec -u postgres '$container' sh -c 'printf \"host replication postgres $gateway/32 scram-sha-256\\n\" >> \"\$PGDATA/pg_hba.conf\"; pg_ctl -D \"\$PGDATA\" reload >/dev/null'"
"$client/pg_basebackup" -h 127.0.0.1 -p "$local_port" -U postgres -D "$work/standby" \
  --wal-method=stream --checkpoint=fast --no-password >/dev/null
# The Linux image's generated locale names are unavailable on macOS.
python3 - "$work/standby/postgresql.conf" <<'PYCONF'
from pathlib import Path
import re, sys
path = Path(sys.argv[1])
text = path.read_text()
pattern = r"(?m)^lc_(?:messages|monetary|numeric|time)\s*=\s*'[^']*'.*$"
text = re.sub(pattern, "", text)
path.write_text(text + "\nlc_messages = 'C'\nlc_monetary = 'C'\nlc_numeric = 'C'\nlc_time = 'C'\n")
PYCONF
touch "$work/standby/standby.signal"
printf "primary_conninfo = 'host=127.0.0.1 port=%s user=postgres password=%s application_name=core_qa_%s'\n" \
  "$local_port" "$password" "$id" >> "$work/standby/postgresql.auto.conf"
"$bin/pg_ctl" -D "$work/standby" -l "$work/standby.log" -w -t 30 \
  -o "-h 127.0.0.1 -p $standby_port -k $work -c shared_buffers=16MB -c max_connections=100 -c lc_messages=C -c lc_monetary=C -c lc_numeric=C -c lc_time=C" start >/dev/null
echo 'standby started'
"$client/psql" "$primary_url" -Xv ON_ERROR_STOP=1 -qc "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (core_qa_$id)'"
"$client/psql" "$primary_url" -Xv ON_ERROR_STOP=1 -qc "ALTER SYSTEM SET synchronous_commit = 'remote_apply'"
"$client/psql" "$primary_url" -XAtqc 'SELECT pg_reload_conf()' >/dev/null
for _ in {1..60}; do
  if "$client/psql" "$primary_url" -XAtqc "SELECT count(*) FROM pg_stat_replication WHERE application_name='core_qa_$id' AND sync_state='sync'" | grep -qx 1; then break; fi
  sleep 1
done
"$client/psql" "$primary_url" -XAtqc "SELECT count(*) FROM pg_stat_replication WHERE application_name='core_qa_$id' AND sync_state='sync'" | grep -qx 1
"$client/psql" "$primary_url" -XAtqc "SHOW synchronous_commit" | grep -qx remote_apply
echo 'synchronous replication confirmed'
"$client/psql" "$primary_url" -Xv ON_ERROR_STOP=1 -qc "CREATE DATABASE $database"
export CORE_TEST_REPLICA_PRIMARY="postgres://postgres:$password@127.0.0.1:$local_port/$database?sslmode=disable"
export CORE_TEST_REPLICA_STANDBY="postgres://postgres:$password@127.0.0.1:$standby_port/$database?sslmode=disable"
export CORE_TEST_FAILOVER_DIR="$work" CORE_TEST_TWO_FILESYSTEMS=1 CORE_TEST_CROSS_NODE=1
export CORE_TEST_RECOVERY_BUDGET_MS=20000
python3 -c 'import os; os.setsid(); os.execvp("python3", ["python3","tests/run.py","e2e","--package","./infrastructure/db/repositories","--run","^TestSQLPrimaryTwoFilesystemsLoadRecovery$","--verbose"])' > "$work/test.log" 2>&1 &
test_pid=$!
for _ in {1..480}; do
  [[ -f "$work/ready" ]] && break
  if ! kill -0 "$test_pid" 2>/dev/null; then wait "$test_pid"; exit 1; fi
  sleep 1
done
[[ -f "$work/ready" ]]
# This is the write fence for this disposable test only. Verify the label
# immediately before stopping the exact test container.
python3 -c 'import time; print(time.time_ns(), end="")' > "$work/fence-start"
"${sshcmd[@]}" "set -eu; test \"\$(docker container inspect --format '{{ index .Config.Labels \"core.qa.run\" }}' '$container')\" = '$id'; docker stop -t 10 '$container' >/dev/null; test \"\$(docker container inspect --format '{{.State.Running}}' '$container')\" = false"
sleep 1
"$bin/pg_ctl" -D "$work/standby" -w -t 30 promote >/dev/null
touch "$work/promoted"
if wait "$test_pid"; then
  test_pid=
  grep -E '^--- PASS: TestSQLPrimaryTwoFilesystemsLoadRecovery|acknowledged=|controlled fence to first|^e2e:' "$work/test.log"
  grep -q '^--- PASS: TestSQLPrimaryTwoFilesystemsLoadRecovery ' "$work/test.log"
else
  test_pid=
  grep -E 'FAIL|^e2e:' "$work/test.log" || true
  exit 1
fi
echo 'Controlled cross-node synchronous PostgreSQL failover verified'
