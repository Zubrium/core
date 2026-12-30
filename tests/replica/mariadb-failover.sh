#!/usr/bin/env bash
# Controlled crash and promotion on one disposable Linux CI runner.
# Pre-pull mariadb:11.4. No existing databases or volumes are used.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
image=$(docker image inspect -f '{{.Id}}' mariadb:11.4)
id=$(python3 -c 'import secrets; print(secrets.token_hex(8))')
base="core-ma-failover-$id"
work="/tmp/$base"
primary="$base-primary"
standby="$base-standby"
network="$base-net"
pv="$base-pv"
sv="$base-sv"
db="qa$id"
read -r pp sp < <(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    a.bind(("127.0.0.1", 0))
    b.bind(("127.0.0.1", 0))
    print(a.getsockname()[1], b.getsockname()[1])
PY
)
printf 'run=%s\nimage=mariadb:11.4 %s\ncontainers=%s,%s\nnetwork=%s\nvolumes=%s,%s\ndatabase=%s\nports=127.0.0.1:%s,127.0.0.1:%s\npaths=%s/{ready,promoted,test.log}\n' \
  "$id" "$image" "$primary" "$standby" "$network" "$pv" "$sv" "$db" "$pp" "$sp" "$work"
check_absent() {
  docker info >/dev/null || return 1
  for c in "$primary" "$standby"; do
    if docker container inspect "$c" >/dev/null 2>&1; then return 1; fi
  done
  for v in "$pv" "$sv"; do
    if docker volume inspect "$v" >/dev/null 2>&1; then return 1; fi
  done
  if docker network inspect "$network" >/dev/null 2>&1; then return 1; fi
  [[ ! -e "$work" && ! -L "$work" ]]
}
check_absent
mkdir -m 700 "$work"
controller=
cleanup() {
  local result=$?
  trap - EXIT
  set +e
  if [[ -n "$controller" ]]; then
    kill "$controller" 2>/dev/null
    wait "$controller" 2>/dev/null
  fi
  for c in "$standby" "$primary"; do
    if [[ "$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$c" 2>/dev/null)" == "$id" ]]; then
      docker rm -f "$c" >/dev/null || result=1
    fi
  done
  for v in "$sv" "$pv"; do
    if [[ "$(docker volume inspect -f '{{index .Labels "core.qa.run"}}' "$v" 2>/dev/null)" == "$id" ]]; then
      docker volume rm "$v" >/dev/null || result=1
    fi
  done
  if [[ "$(docker network inspect -f '{{index .Labels "core.qa.run"}}' "$network" 2>/dev/null)" == "$id" ]]; then
    docker network rm "$network" >/dev/null || result=1
  fi
  rm -f "$work/ready" "$work/promoted" "$work/test.log"
  rmdir "$work" || result=1
  if ! check_absent; then echo "cleanup failed for $base" >&2; exit 1; fi
  echo "cleanup verified for $base"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
secret() { python3 -c 'import secrets; print(secrets.token_hex(24))'; }
MARIADB_ROOT_PASSWORD=$(secret)
probe_password=$(secret)
repl_password=$(secret)
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
  printf '::add-mask::%s\n' "$MARIADB_ROOT_PASSWORD" "$probe_password" "$repl_password"
fi
docker network create --label "core.qa.run=$id" "$network" >/dev/null
for volume in "$pv" "$sv"; do
  docker volume create --label "core.qa.run=$id" "$volume" >/dev/null
  [[ "$(docker volume inspect -f '{{index .Labels "core.qa.run"}}' "$volume")" == "$id" ]]
done
sql() {
  docker exec -i "$1" sh -ec 'MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb --protocol=socket -uroot --batch --skip-column-names'
}
start_server() {
  local name=$1 volume=$2 port=$3 number=$4
  MARIADB_ROOT_PASSWORD="$MARIADB_ROOT_PASSWORD" docker run -d --pull=never --label "core.qa.run=$id" \
    --name "$name" --network "$network" --memory 384m --cpus 0.5 --pids-limit 96 \
    -e MARIADB_ROOT_PASSWORD -e MARIADB_ROOT_HOST=localhost \
    -v "$volume:/var/lib/mysql" -p "127.0.0.1:$port:3306" "$image" \
    --server-id="$number" --log-bin=qa-bin --relay-log=qa-relay --binlog-format=ROW \
    --sync-binlog=1 --innodb-flush-log-at-trx-commit=1 >/dev/null
  for _ in {1..90}; do
    if docker exec "$name" healthcheck.sh --connect --innodb_initialized >/dev/null 2>&1; then
      sql "$name" <<SQL
CREATE DATABASE $db;
CREATE TABLE $db.failover_probe (id INT PRIMARY KEY) ENGINE=InnoDB;
CREATE USER 'probe$id'@'%' IDENTIFIED BY '$probe_password';
GRANT SELECT, INSERT ON $db.* TO 'probe$id'@'%';
SQL
      return 0
    fi
    sleep 1
  done
  echo "MariaDB startup timed out: $name" >&2
  return 1
}
start_server "$primary" "$pv" "$pp" 1
start_server "$standby" "$sv" "$sp" 2
sql "$primary" <<SQL
CREATE USER 'repl$id'@'%' IDENTIFIED BY '$repl_password';
GRANT REPLICATION SLAVE ON *.* TO 'repl$id'@'%';
SQL
read -r file position _ < <(sql "$primary" <<< 'SHOW MASTER STATUS;')
[[ "$file" =~ ^qa-bin\.[0-9]+$ && "$position" =~ ^[0-9]+$ ]]
sql "$standby" <<SQL
SET GLOBAL read_only=ON;
CHANGE MASTER TO MASTER_HOST='$primary', MASTER_PORT=3306, MASTER_USER='repl$id',
 MASTER_PASSWORD='$repl_password', MASTER_LOG_FILE='$file', MASTER_LOG_POS=$position,
 MASTER_USE_GTID=no, MASTER_CONNECT_RETRY=1;
START SLAVE;
SQL

promote() {
  for _ in {1..480}; do
    [[ -f "$work/ready" ]] && break
    sleep 1
  done
  [[ -f "$work/ready" ]] || { echo "probe readiness timed out" >&2; exit 1; }
  for _ in {1..45}; do
    if [[ "$(sql "$standby" <<< "SELECT COUNT(*) FROM $db.failover_probe WHERE id=1;")" == 1 ]]; then
      # The old writer must be down before the replica becomes writable.
      [[ "$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$primary")" == "$id" ]]
      docker stop -t 0 "$primary" >/dev/null
      [[ "$(docker container inspect -f '{{.State.Running}}' "$primary")" == false ]]
      sql "$standby" <<< 'STOP SLAVE; RESET SLAVE ALL; SET GLOBAL read_only=OFF;'
      [[ "$(sql "$standby" <<< 'SELECT @@global.read_only;')" == 0 ]]
      touch "$work/promoted"
      echo "committed row replayed, former primary stopped, standby promoted"
      return 0
    fi
    sleep 1
  done
  echo "replication catch-up timed out" >&2
  exit 1
}
promote &
controller=$!
export CORE_TEST_MARIA_FAILOVER_ID="$id" CORE_TEST_MARIA_FAILOVER_PASSWORD="$probe_password"
export CORE_TEST_MARIA_PRIMARY_PORT="$pp" CORE_TEST_MARIA_STANDBY_PORT="$sp"
if ! python3 tests/run.py e2e --run '^TestMariaDBPrimaryFencedFailover$' --verbose >"$work/test.log" 2>&1; then
  cat "$work/test.log"
  exit 1
fi
grep -E 'MariaDB failover:|^--- PASS: TestMariaDBPrimaryFencedFailover ' "$work/test.log"
grep -q '^--- PASS: TestMariaDBPrimaryFencedFailover ' "$work/test.log"
wait "$controller"
controller=
[[ "$(sql "$standby" <<< "SELECT GROUP_CONCAT(id ORDER BY id) FROM $db.failover_probe;")" == 1,3 ]]
echo "MariaDB controlled failover verified"
