#!/usr/bin/env bash
# Disposable, local-only checks. Images must already exist. No host volumes.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
id=$(python3 -c 'import secrets; print(secrets.token_hex(8))')
base="core-durability-$id"
pg="$base-pg"; maria="$base-maria"; net="$base-net"
db="core_qa_durability_$id"
work="/tmp/$base"
read -r pp mp < <(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    a.bind(("127.0.0.1", 0)); b.bind(("127.0.0.1", 0))
    print(a.getsockname()[1], b.getsockname()[1])
PY
)
pgimage=$(docker image inspect -f '{{.Id}}' postgres:16-alpine)
maimage=$(docker image inspect -f '{{.Id}}' mariadb:11.4)
printf 'run=%s\ncontainers=%s,%s\nnetwork=%s\ndatabases=%s (one per server)\nports=127.0.0.1:%s,127.0.0.1:%s\npaths=%s (test temporary files only)\nvolumes=none; data=tmpfs\nimages=%s,%s (existing)\n' \
  "$id" "$pg" "$maria" "$net" "$db" "$pp" "$mp" "$work" "$pgimage" "$maimage"
for c in "$pg" "$maria"; do
  if docker container inspect "$c" >/dev/null 2>&1; then exit 2; fi
done
if docker network inspect "$net" >/dev/null 2>&1 || [[ -e "$work" || -L "$work" ]]; then exit 2; fi
mkdir -m 700 "$work"
cleanup() {
  local result=$?
  trap - EXIT
  set +e
  for c in "$pg" "$maria"; do
    if [[ "$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$c" 2>/dev/null)" == "$id" ]]; then
      docker rm -f "$c" >/dev/null || result=1
    fi
  done
  if [[ "$(docker network inspect -f '{{index .Labels "core.qa.run"}}' "$net" 2>/dev/null)" == "$id" ]]; then
    docker network rm "$net" >/dev/null || result=1
  fi
  # Only this newly created, unique directory holds Go test temporary files.
  rm -rf -- "$work" || result=1
  for c in "$pg" "$maria"; do
    if docker container inspect "$c" >/dev/null 2>&1; then result=1; fi
  done
  if docker network inspect "$net" >/dev/null 2>&1 || [[ -e "$work" ]]; then result=1; fi
  echo "cleanup exit=$result run=$id"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
if [[ ${GITHUB_ACTIONS:-} == true ]]; then printf '::add-mask::%s\n' "$password"; fi
docker network create --label "core.qa.run=$id" "$net" >/dev/null
docker run -d --pull=never --label "core.qa.run=$id" --name "$pg" --network "$net" \
  --mount type=tmpfs,destination=/var/lib/postgresql/data,tmpfs-size=268435456 \
  --memory 512m --cpus 1 -p "127.0.0.1:$pp:5432" -e POSTGRES_PASSWORD="$password" -e POSTGRES_DB="$db" "$pgimage" >/dev/null
for _ in {1..90}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -d "$db" >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -d "$db" >/dev/null
docker run -d --pull=never --label "core.qa.run=$id" --name "$maria" --network "$net" \
  --mount type=tmpfs,destination=/var/lib/mysql,tmpfs-size=402653184 \
  --memory 640m --cpus 1 -p "127.0.0.1:$mp:3306" -e MARIADB_ROOT_PASSWORD="$password" \
  -e MARIADB_ROOT_HOST=% -e MARIADB_DATABASE="$db" "$maimage" \
  --innodb-flush-log-at-trx-commit=1 --sync-binlog=1 --log-bin=qa-bin >/dev/null
for _ in {1..90}; do
  if docker exec "$maria" healthcheck.sh --connect --innodb_initialized >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec "$maria" healthcheck.sh --connect --innodb_initialized >/dev/null
for c in "$pg" "$maria"; do
  if [[ -n "$(docker container inspect -f '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}}{{end}}{{end}}' "$c")" ]]; then
    echo "unexpected persistent volume on $c" >&2; exit 1
  fi
done
mkdir "$work/tmp"
export TMPDIR="$work/tmp" CORE_TEST_DURABILITY_RUN="$id"
export CORE_TEST_DURABILITY_POSTGRES="postgres://postgres:$password@127.0.0.1:$pp/$db?sslmode=disable"
export CORE_TEST_DURABILITY_MARIADB="mariadb://root:$password@127.0.0.1:$mp/$db"
run_test() {
  python3 tests/run.py e2e --package "$1" --run "$2" --verbose
}
sql_maria() {
  docker exec -i "$maria" sh -ec 'MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb --protocol=socket -uroot --batch --skip-column-names'
}
run_test ./infrastructure/db/adapters/postgres '^TestPostgreSQLDurabilityOnDisposableServer$'
run_test ./infrastructure/db/adapters/mariadb '^TestMariaDBDurabilityOnDisposableServer$'
sql_maria <<< 'SET GLOBAL innodb_flush_log_at_trx_commit=2;' >/dev/null
CORE_TEST_DURABILITY_UNSAFE=1 run_test ./infrastructure/db/adapters/mariadb '^TestMariaDBDurabilityOnDisposableServer$'
sql_maria <<< 'SET GLOBAL innodb_flush_log_at_trx_commit=1; SET GLOBAL sync_binlog=0;' >/dev/null
CORE_TEST_DURABILITY_UNSAFE=1 run_test ./infrastructure/db/adapters/mariadb '^TestMariaDBDurabilityOnDisposableServer$'
sql_maria <<< 'SET GLOBAL sync_binlog=1;' >/dev/null
echo 'PostgreSQL safe/unsafe and MariaDB safe/redo/binlog checks passed'
