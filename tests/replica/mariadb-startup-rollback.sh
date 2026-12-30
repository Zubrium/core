#!/usr/bin/env bash
# Disposable MariaDB startup rollback. Requires an existing mariadb:11.4 image.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
: "${CORE_TEST_STARTUP_ATLAS:?set the pinned Atlas binary path}"
[[ -x "$CORE_TEST_STARTUP_ATLAS" ]] || exit 2
id=$(python3 -c 'import secrets; print(secrets.token_hex(8))')
base="core-startup-$id"; container="$base-maria"; network="$base-net"; work="/private/tmp/$base"
prefix="zubrium_core_qa_startup_$id"
image=$(docker image inspect -f '{{.Id}}' mariadb:11.4)
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
printf 'run=%s\ncontainer=%s\nnetwork=%s\ndatabases=%s_system,%s_first,%s_second (second created during test)\nport=127.0.0.1:%s\npath=%s\nimage=%s (existing)\nvolumes=none; data=tmpfs\n' \
 "$id" "$container" "$network" "$prefix" "$prefix" "$prefix" "$port" "$work" "$image"
if docker container inspect "$container" >/dev/null 2>&1 || docker network inspect "$network" >/dev/null 2>&1 || [[ -e "$work" || -L "$work" ]]; then exit 2; fi
mkdir -m 700 "$work"; printf '%s\n' "$id" > "$work/owner"
cleanup() {
  local result=$?; trap - EXIT; set +e
  if [[ "$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$container" 2>/dev/null)" == "$id" ]]; then
    docker rm -f "$container" >/dev/null || result=1
  fi
  if [[ "$(docker network inspect -f '{{index .Labels "core.qa.run"}}' "$network" 2>/dev/null)" == "$id" ]]; then
    docker network rm "$network" >/dev/null || result=1
  fi
  if [[ ! -L "$work" && -f "$work/owner" && "$(cat "$work/owner")" == "$id" ]]; then rm -rf -- "$work" || result=1; else result=1; fi
  if docker container inspect "$container" >/dev/null 2>&1 || docker network inspect "$network" >/dev/null 2>&1 || [[ -e "$work" ]]; then result=1; fi
  echo "cleanup exit=$result run=$id"; exit "$result"
}
trap cleanup EXIT; trap 'exit 130' INT TERM
password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
runtime_system=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
runtime_first=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
runtime_second=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
docker network create --label "core.qa.run=$id" "$network" >/dev/null
docker run -d --pull=never --label "core.qa.run=$id" --name "$container" --network "$network" \
 --mount type=tmpfs,destination=/var/lib/mysql,tmpfs-size=536870912 --memory 768m --cpus 1 \
 -p "127.0.0.1:$port:3306" -e MARIADB_ROOT_PASSWORD="$password" -e MARIADB_ROOT_HOST=% "$image" >/dev/null
for _ in {1..90}; do
 if docker exec "$container" healthcheck.sh --connect --innodb_initialized >/dev/null 2>&1; then break; fi
 sleep 1
done
docker exec "$container" healthcheck.sh --connect --innodb_initialized >/dev/null
if [[ -n "$(docker container inspect -f '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}}{{end}}{{end}}' "$container")" ]]; then exit 2; fi
{
 for suffix in system first second; do
  case "$suffix" in
   system) password_for_runtime=$runtime_system;;
   first) password_for_runtime=$runtime_first;;
   second) password_for_runtime=$runtime_second;;
  esac
  printf "CREATE USER 'core_runtime_%s'@'%%' IDENTIFIED BY '%s';\n" "$suffix" "$password_for_runtime"
 done
 for suffix in system first; do
  printf 'CREATE DATABASE `%s_%s` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;\n' "$prefix" "$suffix"
 done
} | docker exec -i "$container" sh -ec 'MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb --protocol=socket -uroot --batch' >/dev/null
for pair in SYSTEM:system FIRST:first SECOND:second; do
 key=${pair%:*}; suffix=${pair#*:}
 case "$suffix" in
  system) password_for_runtime=$runtime_system;;
  first) password_for_runtime=$runtime_first;;
  second) password_for_runtime=$runtime_second;;
 esac
 export "CORE_TEST_STARTUP_${key}_RUNTIME=mariadb://core_runtime_${suffix}:${password_for_runtime}@127.0.0.1:$port/${prefix}_$suffix"
 export "CORE_TEST_STARTUP_${key}_MIGRATION=mariadb://root:$password@127.0.0.1:$port/${prefix}_$suffix"
done
mkdir "$work/tmp"; export TMPDIR="$work/tmp"
python3 tests/run.py e2e --package ./presentation/handlers --run '^TestMariaDBShardStartupFailureReleasesPools$' --verbose
