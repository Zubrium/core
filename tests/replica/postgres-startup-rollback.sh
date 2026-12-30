#!/usr/bin/env bash
# Disposable PostgreSQL startup rollback. Requires an existing postgres:16-alpine image.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
: "${CORE_TEST_STARTUP_ATLAS:?set the pinned Atlas binary path}"
[[ -x "$CORE_TEST_STARTUP_ATLAS" ]] || exit 2
id=$(python3 -c 'import secrets; print(secrets.token_hex(8))')
base="core-startup-$id"; container="$base-pg"; network="$base-net"; work="/private/tmp/$base"
prefix="zubrium_core_qa_startup_$id"
image=$(docker image inspect -f '{{.Id}}' postgres:16-alpine)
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
runtime_password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
docker network create --label "core.qa.run=$id" "$network" >/dev/null
docker run -d --pull=never --label "core.qa.run=$id" --name "$container" --network "$network" \
 --mount type=tmpfs,destination=/var/lib/postgresql/data,tmpfs-size=268435456 --memory 512m --cpus 1 \
 -p "127.0.0.1:$port:5432" -e POSTGRES_USER=qa -e POSTGRES_PASSWORD="$password" "$image" >/dev/null
for _ in {1..90}; do
 if docker exec "$container" pg_isready -h 127.0.0.1 -U qa >/dev/null 2>&1; then break; fi
 sleep 1
done
docker exec "$container" pg_isready -h 127.0.0.1 -U qa >/dev/null
if [[ -n "$(docker container inspect -f '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}}{{end}}{{end}}' "$container")" ]]; then exit 2; fi
printf 'CREATE ROLE zubrium_core_runtime NOLOGIN;\nCREATE ROLE core_runtime LOGIN PASSWORD '\''%s'\'';\nGRANT zubrium_core_runtime TO core_runtime;\nCREATE DATABASE %s_system;\nCREATE DATABASE %s_first;\n' \
 "$runtime_password" "$prefix" "$prefix" | docker exec -i "$container" psql -U qa -d postgres -v ON_ERROR_STOP=1 >/dev/null
export CORE_TEST_STARTUP_ATLAS="$CORE_TEST_STARTUP_ATLAS"
for pair in SYSTEM:system FIRST:first SECOND:second; do
 key=${pair%:*}; suffix=${pair#*:}
 export "CORE_TEST_STARTUP_${key}_RUNTIME=postgres://core_runtime:$runtime_password@127.0.0.1:$port/${prefix}_$suffix?sslmode=disable"
 export "CORE_TEST_STARTUP_${key}_MIGRATION=postgres://qa:$password@127.0.0.1:$port/${prefix}_$suffix?sslmode=disable"
done
mkdir "$work/tmp"; export TMPDIR="$work/tmp"
python3 tests/run.py e2e --package ./presentation/handlers --run '^TestPostgresShardStartupFailureReleasesPools$' --verbose
