#!/usr/bin/env python3
"""Compare a published baseline and this checkout using temporary Go overlays.

The workspace must be an existing private directory. PostgreSQL runs additionally
require two fresh, distinct databases and explicit CORE_COMPARE_{OLD,NEW}_{ID,
DATABASE_URL,MIGRATION_URL} and CORE_LOAD_ATLAS. No database is created or dropped.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import stat
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def replace_once(text, old, new, path):
    if text.count(old) != 1:
        raise ValueError(f"{path}: expected one instrumentation anchor")
    return text.replace(old, new, 1)


def overlay(source, destination):
    # Go resolves symlinks in its working directory before matching overlays.
    source = source.resolve()
    destination = destination.resolve()
    destination.mkdir()
    mapping = {}
    choices = [
        (["infrastructure/db/adapters/sqlite/sqlite_database.go", "infrastructure/db/sqlite_database.go", "infrastructure/sqlite/database.go"], "sqlite"),
        (["infrastructure/db/adapters/postgres/pool.go", "infrastructure/db/pool.go", "infrastructure/postgres/pool.go"], "postgres"),
    ]
    edited = {}
    for candidates, kind in choices:
        paths = [source / name for name in candidates if (source / name).is_file()]
        if len(paths) != 1:
            raise ValueError(f"expected exactly one {kind} implementation")
        path = paths[0]
        text = path.read_text()
        module = (source / "go.mod").read_text().splitlines()[0].split()[1]
        text = replace_once(text, '"context"', '"context"\n "' + module + '/tests/load/telemetry"', path)
        if kind == "sqlite":
            text = replace_once(text, 'sql.Open("sqlite", dsn)', 'telemetry.OpenSQLite(dsn)', path)
        else:
            anchor = 'parsed.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"'
            text = replace_once(text, anchor, anchor + '\n parsed.ConnConfig.Tracer = telemetry.PGTracer{}', path)
        edited[path] = text
    anchor = 'func (d *SQLiteDatabase) acquireWriter(ctx context.Context) (func(), error) {'
    paths = [p for p in (source / "infrastructure/db").rglob("*.go") if anchor in edited.get(p, p.read_text())]
    if len(paths) != 1:
        raise ValueError("expected exactly one SQLite writer implementation")
    path = paths[0]
    text = edited.get(path, path.read_text())
    if path not in edited:
        text = replace_once(text, '"context"', '"context"\n "' + module + '/tests/load/telemetry"', path)
    # The writer adapter no longer needs a clock in production.
    if not any(line.strip() == '"time"' for line in text.splitlines()):
        text = replace_once(text, '"context"', '"context"\n "time"', path)
    text = replace_once(text, anchor, anchor.replace("acquireWriter(", "acquireWriterMeasured("), path)
    text += """
func (d *SQLiteDatabase) acquireWriter(ctx context.Context) (func(), error) {
 start := time.Now()
 release, err := d.acquireWriterMeasured(ctx)
 telemetry.WriterAcquire(start)
 return release, err
}
"""
    edited[path] = text
    for index, (path, text) in enumerate(edited.items()):
        target = destination / (str(index) + ".go")
        target.write_text(text)
        mapping[str(path)] = str(target)
    result = destination / "overlay.json"
    result.write_text(json.dumps({"Replace": mapping}))
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--backend", choices=["sqlite-fs", "postgres-fs"], required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--baseline", default="v1.4.0-rc.6")
    args = parser.parse_args()
    workspace = args.workspace.resolve()
    if not workspace.is_dir() or stat.S_IMODE(workspace.stat().st_mode) & 0o077:
        parser.error("workspace must be an existing private directory")
    if not 1 <= args.seconds <= 3600:
        parser.error("seconds must be in 1..3600")
    if args.backend == "postgres-fs":
        for key in ("CORE_LOAD_ATLAS", *(f"CORE_COMPARE_{v}_{k}" for v in ("OLD", "NEW")
                for k in ("ID", "DATABASE_URL", "MIGRATION_URL"))):
            if not os.environ.get(key):
                parser.error(f"missing {key}")
        if os.environ["CORE_COMPARE_OLD_ID"] == os.environ["CORE_COMPARE_NEW_ID"]:
            parser.error("PostgreSQL run IDs must differ")
    with tempfile.TemporaryDirectory(prefix="core-compare-", dir=workspace) as temp:
        temp = Path(temp)
        baseline = temp / "baseline"
        baseline.mkdir(mode=0o700)
        archive = temp / "baseline.tar"
        with archive.open("wb") as out:
            subprocess.run(["git", "archive", args.baseline], cwd=ROOT, stdout=out, check=True)
        subprocess.run(["tar", "-xf", str(archive), "-C", str(baseline)], check=True)
        shutil.copytree(ROOT / "tests/load/telemetry", baseline / "tests/load/telemetry", dirs_exist_ok=True)
        (baseline / "tests/load/compare").mkdir(exist_ok=True)
        harness = (ROOT / "tests/load/compare/main.go").read_text()
        baseline_module = (baseline / "go.mod").read_text().splitlines()[0].split()[1]
        current_module = (ROOT / "go.mod").read_text().splitlines()[0].split()[1]
        (baseline / "tests/load/compare/main.go").write_text(harness.replace(current_module + "/", baseline_module + "/"))
        for label, source in (("old", baseline), ("new", ROOT)):
            ov = overlay(source, temp / (label + "-overlay"))
            binary = temp / (label + "-compare")
            subprocess.run(["go", "build", "-tags=core_load_harness,core_test_sources",
                            "-overlay", str(ov), "-o", str(binary), "./tests/load/compare"],
                           cwd=source, check=True)
            env = {**os.environ, "GOWORK": "off", "CORE_COMPARE_SECONDS": str(args.seconds),
                   "CORE_COMPARE_INSTRUMENTED": "1"}
            run_id = secrets.token_hex(8)
            if args.backend == "postgres-fs":
                prefix = "CORE_COMPARE_" + label.upper() + "_"
                run_id = env[prefix + "ID"]
                env["CORE_LOAD_DATABASE_URL"] = env[prefix + "DATABASE_URL"]
                env["CORE_LOAD_MIGRATION_URL"] = env[prefix + "MIGRATION_URL"]
            print(json.dumps({"phase": label, "source": args.baseline if label == "old" else "checkout",
                              "workspace": str(temp), "backend": args.backend, "run_id": run_id}), flush=True)
            subprocess.run([str(binary), str(temp), args.backend, run_id], env=env, check=True)


if __name__ == "__main__":
    main()
