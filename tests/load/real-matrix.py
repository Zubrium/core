#!/usr/bin/env python3
"""Run one real-storage profile using exclusively run-owned Docker resources."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
REDACTIONS = set()
BACKENDS = ("sqlite-fs", "sqlite-minio", "postgres-fs", "postgres-minio", "mariadb-fs", "mariadb-minio")
TABLES = """access_users access_bootstrap access_credentials access_sessions access_groups access_grants
files_objects files_memberships files_block_manifests files_replica_targets uploads_requests uploads_staged file_index_sets file_index_members
data_records data_revision_seq coordination_runtime coordination_instances coordination_workflows
coordination_tasks coordination_dependencies coordination_admission_locks coordination_shards coordination_shard_audit coordination_shard_identity coordination_placements coordination_partition_streams coordination_partition_journal coordination_partition_fences coordination_partition_migrations coordination_partition_claims core_schema_state coordination_transfer_state""".split()
# Exact MariaDB inventory of the sealed v2.0.1 baseline.
V2_TABLES = """access_users access_bootstrap access_credentials access_sessions access_groups access_grants
files_objects files_memberships uploads_requests uploads_staged file_index_sets file_index_members
data_records data_revision_seq coordination_runtime coordination_instances coordination_workflows
coordination_tasks coordination_dependencies core_schema_state coordination_transfer_state""".split()
IMAGES = {"postgres": "postgres:16-alpine", "mariadb": "mariadb:11.4",
          "minio": "RELEASE.2025-09-07T16-13-09Z"}


def comparison_violations(measurements, target):
    return [name for name, failed in (
        ("errors", measurements["errors"] != 0),
        ("missed", measurements["missed"] != 0),
        ("throughput", measurements["rps"] < target * .95),
    ) if failed]


def command(args, *, env=None, data=None, check=True):
    result = subprocess.run(args, input=data, text=True, capture_output=True, env=env, cwd=ROOT, check=False)
    if check and result.returncode:
        # Never include arguments or SQL, which may contain disposable credentials.
        message = result.stderr[-1500:]
        for secret in REDACTIONS: message = message.replace(secret, "[redacted]")
        raise RuntimeError(f"{Path(args[0]).name} failed ({result.returncode}): {message}")
    return result


def docker(*args, **kwargs):
    return command(["docker", *args], **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=BACKENDS, required=True)
    parser.add_argument("--profile", choices=("smoke", "recovery", "capacity", "release-peak", "release-endurance", "compare"), required=True)
    parser.add_argument("--workload", choices=("balanced", "read-heavy", "write-heavy", "cdn"), default="balanced")
    parser.add_argument("--atlas", default="", help="Pinned Atlas executable for server databases")
    parser.add_argument("--jmeter", required=True)
    parser.add_argument("--report-root", type=Path, required=True)
    parser.add_argument("--storage-timing", action="store_true")
    parser.add_argument("--runtime-profiles", action="store_true")
    parser.add_argument("--target-rps", type=int)
    parser.add_argument("--resource-slots", type=int, default=3)
    parser.add_argument("--db-connections", type=int, default=12)
    parser.add_argument("--pinned-connections", type=int, default=2)
    parser.add_argument("--sqlite-shards", type=int, choices=(1, 2, 4, 8, 16, 32), default=1)
    parser.add_argument("--sqlite-shard-budget", choices=("total", "per-shard"))
    parser.add_argument("--minio-binary", type=Path)
    parser.add_argument("--compare-binary", type=Path)
    parser.add_argument("--compare-v2", action="store_true")
    parser.add_argument("--compare-init", type=Path)
    parser.add_argument("--compare-rps", type=int)
    parser.add_argument("--compare-seconds", type=int)
    parser.add_argument("--compare-observe", action="store_true", help="Retain a failed comparison gate for diagnosis")
    args = parser.parse_args()
    if not args.backend.startswith("sqlite-") and not (args.atlas and Path(args.atlas).is_file() and os.access(args.atlas, os.X_OK)):
        parser.error("server databases require an executable Atlas binary")
    if not (3 <= args.resource_slots and 1 <= args.pinned_connections <= args.resource_slots and
            args.resource_slots + args.pinned_connections + 1 <= args.db_connections <= 256):
        parser.error("database connections must cover resource slots, pinned connections and one listener (max 256)")
    if args.sqlite_shards > 1:
        if not args.backend.startswith("sqlite-") or args.sqlite_shard_budget is None or args.compare_v2:
            parser.error("multiple SQLite shards require a SQLite backend, explicit budget and a v3 candidate")
        per_shard = args.db_connections if args.sqlite_shard_budget == "per-shard" else args.db_connections // args.sqlite_shards
        if per_shard < args.resource_slots + args.pinned_connections:
            parser.error("each SQLite shard pool must cover resource slots and pinned connections")
    elif args.sqlite_shard_budget is not None:
        parser.error("--sqlite-shard-budget requires more than one shard")
    if args.compare_v2 and args.pinned_connections != 2:
        parser.error("v2 has no configurable pinned lane")
    if args.storage_timing and args.profile == "compare":
        parser.error("timing is not supported on baseline comparison")
    if args.profile.startswith("release-") != bool(args.target_rps and args.target_rps > 0):
        parser.error("release profiles require a positive confirmed --target-rps")
    if args.profile == "compare":
        if not (args.compare_binary and args.compare_binary.is_file() and args.compare_init and args.compare_init.is_file()
                and args.compare_rps and 1 <= args.compare_rps <= 10000 and args.compare_seconds and 1 <= args.compare_seconds <= 3600):
            parser.error("compare requires explicit binaries, RPS and duration")
    elif any((args.compare_v2, args.compare_binary, args.compare_init, args.compare_rps, args.compare_seconds, args.compare_observe)):
        parser.error("comparison options require compare profile")
    run = secrets.token_hex(8)
    dbtype, storage = args.backend.split("-", 1)
    ports = {"postgres": 15432, "mariadb": 13306, "minio": 19000}
    names = {kind: f"zubrium-core-qa-{run}-{kind}" for kind in (dbtype, storage) if kind in ports and kind != "minio"}
    network = f"zubrium-core-qa-{run}"
    report = args.report_root.resolve() / run
    report.mkdir(parents=True, mode=0o700, exist_ok=False)
    manifest = {"run_id": run, "checkout": str(ROOT), "sha": command(["git", "rev-parse", "HEAD"]).stdout.strip(),
                "backend": args.backend, "profile": args.profile, "network": network, "containers": names,
                "ports": {**{k: ports[k] for k in (dbtype, storage) if k in ports}, **({"minio_console": 19001} if storage == "minio" else {})},
                "images": {k: IMAGES[k] for k in names},
                "minio_binary": str(args.minio_binary) if storage == "minio" else None,
                "minio_data": str(report / "minio-data") if storage == "minio" else None,
                "database": f"zubrium_core_load_{run}" if dbtype != "sqlite" else "fixture SQLite",
                "bucket": f"zubrium-core-load-{run}" if storage == "minio" else None,
                "volumes": [], "storage": "container tmpfs and private fixture temporary directory",
                "report": str(report), "target_rps": args.target_rps,
                "resource_slots": args.resource_slots, "db_connections": args.db_connections,
                "pinned_connections": args.pinned_connections,
                "sqlite_shards": args.sqlite_shards, "sqlite_shard_budget": args.sqlite_shard_budget}
    (report / "preflight.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest), flush=True)
    # Refuse to take over any listener, container or network.
    for name in [network, *names.values()]:
        if docker("inspect", name, check=False).returncode == 0:
            raise RuntimeError("resource name already exists")
    for port in [*(ports[kind] for kind in (dbtype, storage) if kind in ports), *([19001] if storage == "minio" else [])]:
        with socket.socket() as sock:
            # Permit TIME_WAIT from the preceding owned sample. A listening
            # socket still prevents the bind.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    created, net_id, minio = [], None, None
    password = secrets.token_hex(24)
    runtime_password = secrets.token_hex(24)
    REDACTIONS.update((password, runtime_password))
    env = {**os.environ, "CORE_LOAD_RUN_ID": run, "CORE_LOAD_CONFIRM": run,
           "CORE_LOAD_RESOURCE_SLOTS": str(args.resource_slots),
           "CORE_LOAD_PINNED_CONNECTIONS": str(args.pinned_connections),
           "CORE_LOAD_DB_CONNECTIONS": str(args.db_connections)}
    env.pop("CORE_LOAD_SQLITE_SHARDS", None)
    env.pop("CORE_LOAD_SQLITE_SHARD_BUDGET", None)
    if args.sqlite_shards > 1:
        env["CORE_LOAD_SQLITE_SHARDS"] = str(args.sqlite_shards)
        env["CORE_LOAD_SQLITE_SHARD_BUDGET"] = args.sqlite_shard_budget
    try:
        if names:
            net_id = docker("network", "create", "--label", "zubrium.qa.run=" + run, network).stdout.strip()
        for kind, name in names.items():
            port = ports[kind]
            options = ["create", "--name", name, "--label", "zubrium.qa.run=" + run,
                       "--network", network, "--publish", f"127.0.0.1:{port}:" + {"postgres": "5432", "mariadb": "3306", "minio": "9000"}[kind],
                       "--cpus", "2"]
            if kind == "postgres":
                options += ["--tmpfs", "/var/lib/postgresql/data:rw", "-e", "POSTGRES_USER=qa",
                            "-e", "POSTGRES_DB=postgres", "-e", "POSTGRES_PASSWORD=" + password]
            elif kind == "mariadb":
                options += ["--tmpfs", "/var/lib/mysql:rw", "-e", "MARIADB_ROOT_PASSWORD=" + password]
            else:
                options += ["--tmpfs", "/data:rw", "-e", "MINIO_ROOT_USER=qa" + run,
                            "-e", "MINIO_ROOT_PASSWORD=" + password]
            # Pull only the named version when it is absent.
            if docker("image", "inspect", IMAGES[kind], check=False).returncode != 0:
                docker("pull", IMAGES[kind])
            tail = [IMAGES[kind]] + (["server", "/data"] if kind == "minio" else [])
            cid = docker(*options, *tail).stdout.strip()
            created.append((name, cid))
            docker("start", cid)
        if storage == "minio":
            if args.minio_binary is None or not args.minio_binary.is_file():
                raise RuntimeError("verified --minio-binary is required")
            data_dir = report / "minio-data"
            data_dir.mkdir(mode=0o700)
            minio_env = {**env, "MINIO_ROOT_USER": "qa" + run, "MINIO_ROOT_PASSWORD": password, "MINIO_BROWSER": "off"}
            with (report / "minio.log").open("w") as log:
                minio = subprocess.Popen([str(args.minio_binary.resolve()), "server", str(data_dir),
                    "--address", "127.0.0.1:19000", "--console-address", "127.0.0.1:19001"],
                    env=minio_env, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 120
        for kind in [*names, *(["minio"] if storage == "minio" else [])]:
            while True:
                if kind == "postgres":
                    # The image's initialization server accepts Unix sockets
                    # before it starts the final TCP listener.
                    ready = docker("exec", names[kind], "pg_isready", "-h", "127.0.0.1", "-p", "5432", "-U", "qa", check=False).returncode == 0
                elif kind == "mariadb":
                    ready = docker("exec", names[kind], "healthcheck.sh", "--connect", "--innodb_initialized", check=False).returncode == 0
                else:
                    try:
                        with urllib.request.urlopen(f"http://127.0.0.1:{ports[kind]}/minio/health/ready", timeout=2) as response:
                            ready = response.status == 200
                    except OSError:
                        ready = False
                if ready:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(kind + " readiness timed out")
                time.sleep(1)
        db = "zubrium_core_load_" + run
        if dbtype == "postgres":
            sql = f"CREATE ROLE zubrium_core_runtime NOLOGIN; CREATE ROLE core_runtime LOGIN PASSWORD '{runtime_password}'; GRANT zubrium_core_runtime TO core_runtime; CREATE DATABASE {db} OWNER qa;"
            docker("exec", "-i", names[dbtype], "psql", "-U", "qa", "-d", "postgres", "-v", "ON_ERROR_STOP=1", data=sql)
            env["CORE_LOAD_DATABASE_URL"] = f"postgres://core_runtime:{runtime_password}@127.0.0.1:{ports[dbtype]}/{db}?sslmode=disable"
            env["CORE_LOAD_MIGRATION_URL"] = f"postgres://qa:{password}@127.0.0.1:{ports[dbtype]}/{db}?sslmode=disable"
        elif dbtype == "mariadb":
            sql = f"CREATE DATABASE {db} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin; CREATE USER 'core_runtime'@'%' IDENTIFIED BY '{runtime_password}';"
            migration_url = f"mariadb://root:{password}@127.0.0.1:{ports[dbtype]}/{db}"
            docker("exec", "-i", "-e", "MYSQL_PWD=" + password, names[dbtype], "mariadb", "-uroot", data=sql)
            init_env = {**env, "CORE_QA_INIT": json.dumps({"type": "mariadb", "url": migration_url})}
            init_command = [str(args.compare_init.resolve())] if args.profile == "compare" else ["go", "run", "./cmd/core-db-init"]
            command([*init_command, "--destination-env", "CORE_QA_INIT", "--atlas", args.atlas,
                     "--timeout", "60s", "--confirm-new-offline"], env=init_env)
            sql = ""
            for table in [*(V2_TABLES if args.compare_v2 else TABLES), "atlas_schema_revisions"]:
                privileges = "SELECT" if table in ("core_schema_state", "coordination_transfer_state", "atlas_schema_revisions") else "SELECT, INSERT, UPDATE, DELETE"
                sql += f" GRANT {privileges} ON {db}.{table} TO 'core_runtime'@'%';"
            docker("exec", "-i", "-e", "MYSQL_PWD=" + password, names[dbtype], "mariadb", "-uroot", data=sql)
            env["CORE_LOAD_DATABASE_URL"] = f"mariadb://core_runtime:{runtime_password}@127.0.0.1:{ports[dbtype]}/{db}"
            env["CORE_LOAD_MIGRATION_URL"] = migration_url
            env["CORE_LOAD_MARIA_INITIALIZED"] = "1"
            # Exercise the actual driver path with quotes, binary data and a transaction.
            command([sys.executable, str(ROOT / "tests/run.py"), "e2e", "--package",
                     "./infrastructure/db/adapters/mariadb", "--run", "^TestMariaDBBoundParameterRoundTrip$"],
                    env={**env, "TEST_MARIA_PARAMETER_URL": env["CORE_LOAD_DATABASE_URL"]})
        if storage == "minio":
            bucket = "zubrium-core-load-" + run
            endpoint = f"http://127.0.0.1:{ports['minio']}"
            env.update(AWS_ACCESS_KEY_ID="qa" + run, AWS_SECRET_ACCESS_KEY=password,
                       AWS_DEFAULT_REGION="us-east-1", AWS_EC2_METADATA_DISABLED="true",
                       CORE_LOAD_S3_ENDPOINT=endpoint, CORE_LOAD_S3_BUCKET=bucket,
                       CORE_LOAD_S3_KEY="qa" + run, CORE_LOAD_S3_SECRET=password, CORE_LOAD_S3_REGION="us-east-1")
            command(["aws", "--endpoint-url", endpoint, "s3api", "create-bucket", "--bucket", bucket], env=env)
        if args.profile == "compare":
            workspace = report / "workspace"
            workspace.mkdir(mode=0o700)
            env.update(CORE_LOAD_ATLAS=args.atlas, CORE_COMPARE_INSTRUMENTED="1",
                       CORE_COMPARE_RPS=str(args.compare_rps), CORE_COMPARE_SECONDS=str(args.compare_seconds))
            result = command([str(args.compare_binary.resolve()), str(workspace), args.backend, run], env=env)
            measurements = json.loads(result.stdout)
            (report / "comparison.json").write_text(json.dumps(measurements, indent=2) + "\n")
            workspace.rmdir()  # The fixture must remove its own run directory.
            if dbtype in ("sqlite", "postgres") and measurements["sql"]["sql_reads"] < 1:
                raise RuntimeError("SQL instrumentation produced no reads")
            violations = comparison_violations(measurements, args.compare_rps)
            (report / "comparison-gate.json").write_text(json.dumps(
                {"passed": not violations, "violations": violations, "observation_only": args.compare_observe}, indent=2) + "\n")
            if violations and not args.compare_observe:
                raise RuntimeError("comparison failed to sustain the requested rate")
            return
        cmd = [sys.executable, str(ROOT / "tests/load/run.py"), "--profile", "smoke" if args.profile == "recovery" else args.profile, "--backend", args.backend,
               "--atlas", args.atlas, "--jmeter", args.jmeter, "--no-html", "--report-root", str(report / "results"),
               "--max-requests", "20000000", "--workload", args.workload,
               "--resource-slots", str(args.resource_slots), "--db-connections", str(args.db_connections)]
        cmd += ["--pinned-connections", str(args.pinned_connections)]
        if args.storage_timing:
            cmd.append("--storage-timing")
        if args.runtime_profiles:
            cmd.append("--runtime-profiles")
        if args.profile == "recovery":
            cmd.append("--faults")
        if args.target_rps:
            cmd += ["--target-rps", str(args.target_rps)]
        if args.sqlite_shards > 1:
            cmd += ["--sqlite-shards", str(args.sqlite_shards), "--sqlite-shard-budget", args.sqlite_shard_budget]
        subprocess.run(cmd, cwd=ROOT, env=env, check=True)
    finally:
        cleaned = []
        if minio is not None:
            minio.terminate()
            try: minio.wait(timeout=20)
            except subprocess.TimeoutExpired:
                minio.kill()
                minio.wait(timeout=10)
            cleaned.append("minio-process")
            data_dir = report / "minio-data"
            if data_dir.is_dir() and not data_dir.is_symlink():
                shutil.rmtree(data_dir)
                cleaned.append("minio-data")
        for name, cid in reversed(created):
            label = docker("inspect", "--format", '{{ index .Config.Labels "zubrium.qa.run" }}', cid, check=False)
            if label.returncode == 0 and label.stdout.strip() == run:
                docker("rm", "-f", cid)
                cleaned.append(name)
        if net_id:
            label = docker("network", "inspect", "--format", '{{ index .Labels "zubrium.qa.run" }}', net_id, check=False)
            if label.returncode == 0 and label.stdout.strip() == run:
                docker("network", "rm", net_id)
                cleaned.append(network)
        (report / "cleanup.json").write_text(json.dumps({"removed": cleaned, "expected": len(created) + bool(net_id) + 2 * bool(minio)}, indent=2) + "\n")
        if len(cleaned) != len(created) + bool(net_id) + 2 * bool(minio):
            raise RuntimeError("run-owned resources were not fully cleaned")


if __name__ == "__main__":
    main()
