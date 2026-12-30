#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
id=$(python3 -c 'import secrets;print(secrets.token_hex(6))')
base="core-v3-read-$id"
primary="$base-primary"; standby="$base-standby"; net="$base-net"; pv="$base-pv"; sv="$base-sv"
db="core_qa_replica_$id"
work="/tmp/$base"
read -r pp sp < <(python3 - <<'PY'
import socket
a=socket.socket();b=socket.socket()
a.bind(('127.0.0.1',0));b.bind(('127.0.0.1',0))
print(a.getsockname()[1],b.getsockname()[1])
PY
)
printf 'run=%s\ncontainers=%s,%s\nnetwork=%s\nvolumes=%s,%s\ndatabase=%s\nports=127.0.0.1:%s,127.0.0.1:%s\npath=%s\nimage=postgres:16-alpine (existing)\n' "$id" "$primary" "$standby" "$net" "$pv" "$sv" "$db" "$pp" "$sp" "$work"
for n in "$primary" "$standby"; do if docker container inspect "$n" >/dev/null 2>&1; then exit 2; fi; done
if docker network inspect "$net" >/dev/null 2>&1 || docker volume inspect "$pv" >/dev/null 2>&1 || docker volume inspect "$sv" >/dev/null 2>&1 || test -e "$work"; then exit 2; fi
mkdir -m 700 "$work"
cleanup() {
 local result=$?
 trap - EXIT
 set +e
 for n in "$standby" "$primary"; do
  if test "$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$n" 2>/dev/null)" = "$id"; then docker rm -f "$n" >/dev/null; fi
 done
 for n in "$sv" "$pv"; do
  if test "$(docker volume inspect -f '{{index .Labels "core.qa.run"}}' "$n" 2>/dev/null)" = "$id"; then docker volume rm "$n" >/dev/null; fi
 done
 if test "$(docker network inspect -f '{{index .Labels "core.qa.run"}}' "$net" 2>/dev/null)" = "$id"; then docker network rm "$net" >/dev/null; fi
 rm -f "$work/overlay.json" "$work/test.log"
 rmdir "$work" || result=1
 for n in "$primary" "$standby"; do if docker container inspect "$n" >/dev/null 2>&1; then echo "CLEANUP FAILED $n"; result=1; fi; done
 for n in "$pv" "$sv"; do if docker volume inspect "$n" >/dev/null 2>&1; then echo "CLEANUP FAILED $n"; result=1; fi; done
 if docker network inspect "$net" >/dev/null 2>&1 || test -e "$work"; then echo 'CLEANUP FAILED network/path'; result=1; else echo 'cleanup verified'; fi
 exit "$result"
}
trap cleanup EXIT
password=$(python3 -c 'import secrets;print(secrets.token_hex(24))')
docker network create --label "core.qa.run=$id" "$net" >/dev/null
docker volume create --label "core.qa.run=$id" "$pv" >/dev/null
docker volume create --label "core.qa.run=$id" "$sv" >/dev/null
docker run -d --label "core.qa.run=$id" --pull=never --name "$primary" --network "$net" --network-alias primary -p "127.0.0.1:$pp:5432" -v "$pv:/var/lib/postgresql/data" -e POSTGRES_PASSWORD="$password" -e POSTGRES_DB="$db" postgres:16-alpine >/dev/null
for i in $(seq 1 60); do if docker exec "$primary" pg_isready -h 127.0.0.1 -U postgres -d "$db" >/dev/null 2>&1; then break; fi; sleep 1; done
docker exec "$primary" sh -c 'echo "host replication postgres 0.0.0.0/0 scram-sha-256" >> "$PGDATA/pg_hba.conf"; su-exec postgres pg_ctl reload -D "$PGDATA" >/dev/null'
docker run -d --label "core.qa.run=$id" --pull=never --name "$standby" --network "$net" -p "127.0.0.1:$sp:5432" -v "$sv:/var/lib/postgresql/data" -e PGPASSWORD="$password" --entrypoint sh postgres:16-alpine -c 'chown postgres:postgres /var/lib/postgresql/data; chmod 700 /var/lib/postgresql/data; su-exec postgres pg_basebackup -h primary -U postgres -D /var/lib/postgresql/data -R -X stream; exec su-exec postgres postgres -D /var/lib/postgresql/data' >/dev/null
for i in $(seq 1 60); do if docker exec "$standby" pg_isready -h 127.0.0.1 -U postgres -d "$db" >/dev/null 2>&1; then break; fi; sleep 1; done
export CORE_TEST_REPLICA_PRIMARY="postgres://postgres:$password@127.0.0.1:$pp/$db?sslmode=disable"
export CORE_TEST_REPLICA_STANDBY="postgres://postgres:$password@127.0.0.1:$sp/$db?sslmode=disable"
if ! python3 tests/run.py e2e --run '^TestSQLReplicaStreamingConsistency$' --verbose >"$work/test.log" 2>&1; then
 grep -E 'SQLReplicaStreamingConsistency|FAIL|e2e:|repositories' "$work/test.log" || true
 exit 1
fi
grep -E 'SQLReplicaStreamingConsistency|FAIL|e2e:|repositories' "$work/test.log"
grep -q '^--- PASS: TestSQLReplicaStreamingConsistency ' "$work/test.log"
