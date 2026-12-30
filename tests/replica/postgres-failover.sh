#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
id=$(python3 -c 'import secrets;print(secrets.token_hex(6))')
base="core-v3-failover-$id"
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
test_pid=
cleanup() {
 local result=$?
 trap - EXIT
 set +e
 if test -n "$test_pid"; then
  kill -- "-$test_pid" 2>/dev/null
  wait "$test_pid" 2>/dev/null
 fi
 for n in "$standby" "$primary"; do
  if test "$(docker container inspect -f '{{index .Config.Labels "core.qa.run"}}' "$n" 2>/dev/null)" = "$id"; then docker rm -f "$n" >/dev/null; fi
 done
 for n in "$sv" "$pv"; do
  if test "$(docker volume inspect -f '{{index .Labels "core.qa.run"}}' "$n" 2>/dev/null)" = "$id"; then docker volume rm "$n" >/dev/null; fi
 done
 if test "$(docker network inspect -f '{{index .Labels "core.qa.run"}}' "$net" 2>/dev/null)" = "$id"; then docker network rm "$net" >/dev/null; fi
 rm -f "$work/ready" "$work/promoted" "$work/test.log" "$work/overlay.json"
 rmdir "$work"
 for n in "$primary" "$standby"; do if docker container inspect "$n" >/dev/null 2>&1; then echo "CLEANUP FAILED $n"; result=1; fi; done
 for n in "$pv" "$sv"; do if docker volume inspect "$n" >/dev/null 2>&1; then echo "CLEANUP FAILED $n"; result=1; fi; done
 if docker network inspect "$net" >/dev/null 2>&1 || test -e "$work"; then echo 'CLEANUP FAILED network/path'; result=1; else echo 'cleanup verified'; fi
 exit "$result"
}
trap cleanup EXIT
password=$(python3 -c 'import secrets;print(secrets.token_hex(24))')
if test "${GITHUB_ACTIONS:-}" = true; then printf '::add-mask::%s\n' "$password"; fi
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
export CORE_TEST_FAILOVER_DIR="$work"
setsid python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLPrimaryFencedFailover$' --verbose >"$work/test.log" 2>&1 &
test_pid=$!
for i in $(seq 1 480); do
 test -f "$work/ready" && break
 if ! kill -0 "$test_pid" 2>/dev/null; then cat "$work/test.log"; wait "$test_pid"; exit 1; fi
 sleep 1
done
if ! test -f "$work/ready"; then
 echo 'PostgreSQL failover probe readiness timed out' >&2
 cat "$work/test.log" >&2
 exit 1
fi
# Ensure the committed row is replayed before fencing the old primary.
for i in $(seq 1 60); do
 if docker exec "$standby" psql -U postgres -d "$db" -Atc 'SELECT count(*) FROM public.failover_test WHERE id=1' 2>/dev/null | grep -qx 1; then break; fi
 sleep 1
done
docker exec "$standby" psql -U postgres -d "$db" -Atc 'SELECT count(*) FROM public.failover_test WHERE id=1' | grep -qx 1
docker stop -t 0 "$primary" >/dev/null
docker exec "$standby" su-exec postgres pg_ctl promote -D /var/lib/postgresql/data -w >/dev/null
touch "$work/promoted"
if wait "$test_pid"; then
 test_pid=
 grep -E 'SQLPrimaryFencedFailover|e2e:' "$work/test.log"
else
 test_pid=
 cat "$work/test.log"; exit 1
fi
