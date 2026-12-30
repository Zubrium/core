#!/usr/bin/env bash
# Controlled cross-node asynchronous MariaDB failover. Requires an authenticated
# SSH socket and a pre-existing local mariadb:11.4 image. All resources are
# labelled with a unique run ID. No production service is stopped.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
: "${CORE_TEST_SSH_SOCKET:?}"
: "${CORE_TEST_SSH_HOST:?}"
: "${CORE_TEST_EXTERNAL_ROOT:?}"
sock=$CORE_TEST_SSH_SOCKET
host=$CORE_TEST_SSH_HOST
parent=$(cd "$CORE_TEST_EXTERNAL_ROOT" && pwd -P)
[[ "$host" =~ ^[a-zA-Z0-9._-]+@[a-zA-Z0-9._-]+$ && -S "$sock" ]]
sshcmd=(ssh -S "$sock" -o BatchMode=yes -o ControlMaster=no "$host")
ssh -S "$sock" -O check "$host" >/dev/null
local_image=$(docker image inspect -f '{{.Id}}' mariadb:11.4)
id=$(python3 -c 'import secrets; print(secrets.token_hex(8))')
remote="/tmp/core-ma-$id"
work="$parent/core-ma-$id"
primary="core-ma-$id-primary"; standby="core-ma-$id-standby"
network="core-ma-$id-net"; volume="core-ma-$id-data"
tag="core-qa-mariadb:$id"
database="qa$id"
read -r tunnel_port standby_port < <(python3 - <<'PY'
import socket
s = [socket.socket() for _ in range(2)]
try:
    for x in s: x.bind(("127.0.0.1", 0))
    print(*(x.getsockname()[1] for x in s))
finally:
    for x in s: x.close()
PY
)
# The primary port is selected on the remote host.
remote_port=$("${sshcmd[@]}" 'python3 -c "import socket; s=socket.socket(); s.bind((\"127.0.0.1\",0)); print(s.getsockname()[1])"')
[[ "$remote_port" =~ ^[0-9]+$ ]]
printf 'run=%s\nremote=%s\nlocal=%s\nremote_container=%s\nlocal_container=%s\nnetwork_each_host=%s\nvolume_each_host=%s\ndatabase=%s\nports=remote:127.0.0.1:%s,tunnel:127.0.0.1:%s,standby:127.0.0.1:%s\nlocal_image=%s\nremote_image_tag=%s (pull mariadb:11.4 only if absent)\n' \
  "$id" "$remote" "$work" "$primary" "$standby" "$network" "$volume" "$database" \
  "$remote_port" "$tunnel_port" "$standby_port" "$local_image" "$tag"
[[ ! -e "$work" && ! -L "$work" ]]
for kind in container network volume; do
  case "$kind" in container) name=$standby;; network) name=$network;; volume) name=$volume;; esac
  ! docker "$kind" inspect "$name" >/dev/null 2>&1 || exit 1
done
"${sshcmd[@]}" "set -eu; test ! -e '$remote'; test ! -L '$remote'; ! docker container inspect '$primary' >/dev/null 2>&1; ! docker network inspect '$network' >/dev/null 2>&1; ! docker volume inspect '$volume' >/dev/null 2>&1; ! docker image inspect '$tag' >/dev/null 2>&1"
mkdir -m 700 "$work"
printf '%s\n' "$id" > "$work/owner"
remote_created=0; forwarded=0; remote_image=; pulled=0; controller=
cleanup() {
  local result=$?
  trap - EXIT ERR
  set +e
  if [[ -n "$controller" ]]; then kill "$controller" 2>/dev/null; wait "$controller" 2>/dev/null; fi
  if [[ "$forwarded" == 1 ]]; then
    ssh -S "$sock" -O cancel -L "127.0.0.1:$tunnel_port:127.0.0.1:$remote_port" "$host" >/dev/null 2>&1 || result=1
  fi
  for kind in container network volume; do
    case "$kind" in container) name=$standby;; network) name=$network;; volume) name=$volume;; esac
    if docker "$kind" inspect "$name" >/dev/null 2>&1; then
      if [[ "$kind" == container ]]; then
        label=$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$name")
      else label=$(docker "$kind" inspect -f '{{index .Labels "core.qa.run"}}' "$name"); fi
      if [[ "$label" != "$id" ]]; then result=1; continue; fi
      if [[ "$kind" == container ]]; then docker container rm -f "$name" >/dev/null || result=1
      else docker "$kind" rm "$name" >/dev/null || result=1; fi
    fi
    ! docker "$kind" inspect "$name" >/dev/null 2>&1 || result=1
  done
  if [[ "$remote_created" == 1 ]]; then
    "${sshcmd[@]}" "bash -s -- '$id' '$remote_image' '$pulled'" <<'REMOTE_CLEAN' || result=1
set -eu
id=$1; image=$2; pulled=$3
[[ "$id" =~ ^[a-f0-9]{16}$ ]]
dir="/tmp/core-ma-$id"; container="core-ma-$id-primary"; network="core-ma-$id-net"; volume="core-ma-$id-data"; tag="core-qa-mariadb:$id"
[[ -d "$dir" && ! -L "$dir" && "$(cat "$dir/owner")" == "$id" ]]
for kind in container network volume; do
  case "$kind" in container) name=$container;; network) name=$network;; volume) name=$volume;; esac
  if docker "$kind" inspect "$name" >/dev/null 2>&1; then
    if [[ "$kind" == container ]]; then label=$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$name")
    else label=$(docker "$kind" inspect -f '{{index .Labels "core.qa.run"}}' "$name"); fi
    [[ "$label" == "$id" ]]
    if [[ "$kind" == container ]]; then docker container rm -f "$name" >/dev/null
    else docker "$kind" rm "$name" >/dev/null; fi
  fi
  ! docker "$kind" inspect "$name" >/dev/null 2>&1
done
if docker image inspect "$tag" >/dev/null 2>&1; then
  [[ -n "$image" && "$(docker image inspect -f '{{.Id}}' "$tag")" == "$image" ]]
  docker image rm "$tag" >/dev/null
fi
# Only remove the temporary public tag when this run created it and its ID
# still matches. Docker retains layers referenced by other images.
if [[ "$pulled" == 1 && -n "$image" ]] && docker image inspect mariadb:11.4 >/dev/null 2>&1; then
  [[ "$(docker image inspect -f '{{.Id}}' mariadb:11.4)" == "$image" ]]
  docker image rm mariadb:11.4 >/dev/null
fi
rm -rf -- "$dir"
[[ ! -e "$dir" && ! -L "$dir" ]]
REMOTE_CLEAN
  fi
  if [[ -f "$work/owner" && "$(cat "$work/owner")" == "$id" ]]; then
    rm -rf -- "$work" || result=1
  else result=1; fi
  [[ ! -e "$work" ]] || result=1
  echo "cleanup run=$id exit=$result"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
"${sshcmd[@]}" "set -eu; umask 077; mkdir -m 700 '$remote'; printf '%s\\n' '$id' > '$remote/owner'"
remote_created=1
if ! "${sshcmd[@]}" 'docker image inspect mariadb:11.4 >/dev/null 2>&1'; then
  pulled=1
  "${sshcmd[@]}" 'docker pull mariadb:11.4' >/dev/null
fi
remote_image=$("${sshcmd[@]}" "docker image inspect -f '{{.Id}}' mariadb:11.4")
[[ "$remote_image" =~ ^sha256:[a-f0-9]{64}$ ]]
"${sshcmd[@]}" "docker tag '$remote_image' '$tag'"
echo "remote_image_id=$remote_image pulled=$pulled"
root=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
probe=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
repl=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
printf 'MARIADB_ROOT_PASSWORD=%s\nMARIADB_ROOT_HOST=localhost\n' "$root" > "$work/env"
printf '%s\n' "$root" | "${sshcmd[@]}" "set -eu; umask 077; read -r pw; printf 'MARIADB_ROOT_PASSWORD=%s\\nMARIADB_ROOT_HOST=localhost\\n' \"\$pw\" > '$remote/env'"
"${sshcmd[@]}" "set -eu
docker network create --label core.qa.run=$id '$network' >/dev/null
docker volume create --label core.qa.run=$id '$volume' >/dev/null
docker run -d --pull=never --name '$primary' --label core.qa.run=$id --network '$network' --memory 384m --cpus 0.5 --pids-limit 96 --env-file '$remote/env' --mount 'type=volume,source=$volume,target=/var/lib/mysql' --publish '127.0.0.1:$remote_port:3306' '$tag' --server-id=1 --log-bin=qa-bin --relay-log=qa-relay --binlog-format=ROW --sync-binlog=1 --innodb-flush-log-at-trx-commit=1 >/dev/null"
docker network create --label "core.qa.run=$id" "$network" >/dev/null
docker volume create --label "core.qa.run=$id" "$volume" >/dev/null
docker run -d --pull=never --name "$standby" --label "core.qa.run=$id" --network "$network" --memory 384m --cpus 0.5 --pids-limit 96 --env-file "$work/env" --mount "type=volume,source=$volume,target=/var/lib/mysql" --publish "127.0.0.1:$standby_port:3306" "$local_image" --server-id=2 --log-bin=qa-bin --relay-log=qa-relay --binlog-format=ROW --sync-binlog=1 --innodb-flush-log-at-trx-commit=1 >/dev/null
sql_remote() {
  "${sshcmd[@]}" "docker exec -i '$primary' sh -ec 'MYSQL_PWD=\"\$MARIADB_ROOT_PASSWORD\" exec mariadb --protocol=socket -uroot --batch --skip-column-names'"
}
sql_local() {
  docker exec -i "$standby" sh -ec 'MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb --protocol=socket -uroot --batch --skip-column-names'
}
for _ in {1..180}; do
  if "${sshcmd[@]}" "docker exec '$primary' healthcheck.sh --connect --innodb_initialized" >/dev/null 2>&1 && docker exec "$standby" healthcheck.sh --connect --innodb_initialized >/dev/null 2>&1; then break; fi
  sleep 1
done
"${sshcmd[@]}" "docker exec '$primary' healthcheck.sh --connect --innodb_initialized" >/dev/null
docker exec "$standby" healthcheck.sh --connect --innodb_initialized >/dev/null
for side in sql_remote sql_local; do
  "$side" <<SQL
CREATE DATABASE $database;
CREATE TABLE $database.failover_probe (id INT PRIMARY KEY) ENGINE=InnoDB;
CREATE USER 'probe$id'@'%' IDENTIFIED BY '$probe';
GRANT SELECT, INSERT ON $database.* TO 'probe$id'@'%';
SQL
done
sql_remote <<SQL
CREATE USER 'repl$id'@'%' IDENTIFIED BY '$repl';
GRANT REPLICATION SLAVE ON *.* TO 'repl$id'@'%';
SQL
read -r file position _ < <(sql_remote <<< 'SHOW MASTER STATUS;')
[[ "$file" =~ ^qa-bin\.[0-9]+$ && "$position" =~ ^[0-9]+$ ]]
ssh -S "$sock" -O forward -L "127.0.0.1:$tunnel_port:127.0.0.1:$remote_port" "$host" >/dev/null
forwarded=1
sql_local <<SQL
SET GLOBAL read_only=ON;
CHANGE MASTER TO MASTER_HOST='host.docker.internal', MASTER_PORT=$tunnel_port, MASTER_USER='repl$id',
 MASTER_PASSWORD='$repl', MASTER_LOG_FILE='$file', MASTER_LOG_POS=$position,
 MASTER_USE_GTID=no, MASTER_CONNECT_RETRY=1;
START SLAVE;
SQL
# Only promote after the acknowledged row has actually been replayed.
(
  for _ in {1..480}; do [[ -f "$work/ready" ]] && break; sleep 1; done
  [[ -f "$work/ready" ]]
  for _ in {1..45}; do
    if [[ "$(sql_local <<< "SELECT COUNT(*) FROM $database.failover_probe WHERE id=1;" 2>/dev/null || true)" == 1 ]]; then break; fi
    sleep 1
  done
  [[ "$(sql_local <<< "SELECT COUNT(*) FROM $database.failover_probe WHERE id=1;")" == 1 ]]
  python3 -c 'import time; print(time.time_ns(), end="")' > "$work/fence-start"
  "${sshcmd[@]}" "set -eu; test \"\$(docker container inspect -f '{{index .Config.Labels \"core.qa.run\"}}' '$primary')\" = '$id'; docker stop -t 0 '$primary' >/dev/null; test \"\$(docker container inspect -f '{{.State.Running}}' '$primary')\" = false"
  sql_local <<< 'STOP SLAVE; RESET SLAVE ALL; SET GLOBAL read_only=OFF;'
  [[ "$(sql_local <<< 'SELECT @@global.read_only;')" == 0 ]]
  touch "$work/promoted"
) &
controller=$!
export CORE_TEST_MARIA_FAILOVER_ID="$id" CORE_TEST_MARIA_FAILOVER_PASSWORD="$probe"
export CORE_TEST_MARIA_PRIMARY_PORT="$tunnel_port" CORE_TEST_MARIA_STANDBY_PORT="$standby_port"
export CORE_TEST_MARIA_CROSS_NODE=1 CORE_TEST_MARIA_FAILOVER_DIR="$work"
if ! python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestMariaDBPrimaryFencedFailover$' --verbose > "$work/test.log" 2>&1; then
  kill "$controller" 2>/dev/null || true
  wait "$controller" 2>/dev/null || true
  echo 'MariaDB cross-node test failed' >&2
  grep -E '^--- FAIL:|^    .*_test.go:|^e2e:' "$work/test.log" || true
  exit 1
fi
wait "$controller"
controller=
grep -E 'MariaDB failover:|cross-node fence|^--- PASS: TestMariaDBPrimaryFencedFailover ' "$work/test.log"
grep -q '^--- PASS: TestMariaDBPrimaryFencedFailover ' "$work/test.log"
[[ "$(sql_local <<< "SELECT GROUP_CONCAT(id ORDER BY id) FROM $database.failover_probe;")" == 1,3 ]]
echo 'Controlled cross-node MariaDB failover verified'
