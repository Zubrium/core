#!/usr/bin/env python3
"""Collect paired CPU profiles on disposable real storage, outside release gates."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "tests/load" / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build(source, temp, label, contention=False):
    overlay = load("compare-instrumented").overlay(source, temp / (label + "-overlay"))
    mapping = json.loads(overlay.read_text())
    main = source / "tests/load/compare-fixed/main.go"
    text = main.read_text()
    profile_end = "defer pprof.StopCPUProfile()"
    if contention:
        profile_end = """oldMutexRate := runtime.SetMutexProfileFraction(1)
    runtime.SetBlockProfileRate(1)
    defer func() {
        pprof.StopCPUProfile()
        runtime.SetMutexProfileFraction(oldMutexRate)
        runtime.SetBlockProfileRate(0)
        for _, kind := range []string{"mutex", "block"} {
            file, err := os.Create(os.Getenv("CORE_DIAGNOSTIC_" + strings.ToUpper(kind) + "_PROFILE"))
            if err != nil { panic(err) }
            if err = pprof.Lookup(kind).WriteTo(file, 0); err != nil { panic(err) }
            if err = file.Close(); err != nil { panic(err) }
        }
    }()"""
    anchors = {
        '"runtime"': '"runtime"\n "runtime/pprof"',
        "telemetry.Reset()": """profileFile, profileErr := os.Create(os.Getenv("CORE_DIAGNOSTIC_CPU_PROFILE"))
    if profileErr != nil { panic(profileErr) }
    defer profileFile.Close()
    if profileErr = pprof.StartCPUProfile(profileFile); profileErr != nil { panic(profileErr) }
    """ + profile_end + """
    telemetry.Reset()""",
    }
    if contention:
        # compare-fixed already imports strings for backend handling.
        if '"strings"' not in text:
            raise ValueError("missing strings import")
    for old, new in anchors.items():
        if text.count(old) != 1:
            raise ValueError(f"unexpected profile anchor {old}")
        text = text.replace(old, new, 1)
    replacement = temp / (label + "-main.go")
    replacement.write_text(text)
    mapping["Replace"][str(main)] = str(replacement)
    overlay.write_text(json.dumps(mapping))
    binary, init = temp / (label + "-bench"), temp / (label + "-init")
    env = {**os.environ, "GOWORK": "off"}
    subprocess.run(["go", "build", "-tags=core_load_harness,core_test_sources",
                    "-overlay", str(overlay), "-o", str(binary), "./tests/load/compare-fixed"],
                   cwd=source, env=env, check=True)
    subprocess.run(["go", "build", "-o", str(init), "./cmd/core-db-init"],
                   cwd=source, env=env, check=True)
    return binary, init


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("postgres-fs", "postgres-minio", "mariadb-fs", "mariadb-minio", "sqlite-fs", "sqlite-minio"), required=True)
    parser.add_argument("--rps", type=int, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--atlas", type=Path, required=True)
    parser.add_argument("--minio-binary", type=Path, required=True)
    parser.add_argument("--report-root", type=Path, required=True)
    parser.add_argument("--query-stacks", action="store_true", help="Collect SQL caller symbols; adds diagnostic overhead")
    parser.add_argument("--windows", action="store_true", help="Sample runtime, admission and SQL counters every second")
    parser.add_argument("--contention-profiles", action="store_true", help="Collect mutex and block profiles; adds overhead")
    parser.add_argument("--resource-slots", type=int, default=3)
    parser.add_argument("--db-connections", type=int, default=12)
    parser.add_argument("--pinned-connections", type=int, default=2)
    parser.add_argument("--candidate-only", action="store_true")
    parser.add_argument("--sqlite-shards", type=int, choices=(1, 2, 4, 8, 16, 32), default=1)
    parser.add_argument("--sqlite-shard-budget", choices=("total", "per-shard"))
    args = parser.parse_args()
    if not 1 <= args.rps <= 10000 or not 1 <= args.seconds <= 3600:
        parser.error("invalid rate or duration")
    if not (3 <= args.resource_slots and 1 <= args.pinned_connections <= args.resource_slots and
            args.resource_slots + args.pinned_connections + 1 <= args.db_connections <= 256):
        parser.error("invalid resource or database connection budget")
    if args.sqlite_shards > 1:
        if not args.candidate_only or not args.backend.startswith("sqlite-") or args.sqlite_shard_budget is None:
            parser.error("SQLite sharding requires candidate-only mode and an explicit budget")
        per_shard = args.db_connections if args.sqlite_shard_budget == "per-shard" else args.db_connections // args.sqlite_shards
        if per_shard < args.resource_slots + args.pinned_connections:
            parser.error("each SQLite shard pool must cover resource slots and pinned connections")
    elif args.sqlite_shard_budget is not None:
        parser.error("--sqlite-shard-budget requires more than one shard")
    if not args.candidate_only and args.pinned_connections != 2:
        parser.error("v2 has no configurable pinned lane")
    report = args.report_root.resolve()
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    compare = load("compare-real")
    with tempfile.TemporaryDirectory(prefix="core-profile-build-") as directory:
        temp = Path(directory)
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        base = subprocess.check_output(["git", "rev-parse", "v2.0.1^{commit}"], cwd=ROOT, text=True).strip()
        (report / "manifest.json").write_text(json.dumps(
            {"sha": sha, "baseline": base, "backend": args.backend,
             "rps": args.rps, "seconds": args.seconds, "windows": args.windows,
             "resource_slots": args.resource_slots, "db_connections": args.db_connections,
             "pinned_connections": args.pinned_connections,
             "sqlite_shards": args.sqlite_shards, "sqlite_shard_budget": args.sqlite_shard_budget,
             "candidate_only": args.candidate_only,
             "contention_profiles": args.contention_profiles, "query_stacks": args.query_stacks,
             "purpose": "diagnosis only; instrumentation adds overhead"}, indent=2) + "\n")
        sources = [("new", ROOT)]
        if not args.candidate_only:
            baseline = compare.prepare_baseline(temp, base)
            compare.configure_baseline(baseline)
            sources.insert(0, ("old", baseline))
        for label, source in sources:
            binary, init = build(source, temp, label, args.contention_profiles)
            env = {**os.environ, "CORE_DIAGNOSTIC_CPU_PROFILE": str(report / (label + ".pprof")),
                   "CORE_COMPARE_TIMINGS": "1"}
            if args.windows:
                env["CORE_DIAGNOSTIC_WINDOWS"] = str(report / (label + "-windows.jsonl"))
                env["CORE_SQL_TIMINGS"] = "1"
            if args.contention_profiles:
                for kind in ("mutex", "block"):
                    env["CORE_DIAGNOSTIC_" + kind.upper() + "_PROFILE"] = str(report / (label + "-" + kind + ".pprof"))
            if args.query_stacks:
                env["CORE_SQL_TRACE_STACKS"] = "1"
            cmd = ["python3", str(ROOT / "tests/load/real-matrix.py"), "--profile", "compare",
                   "--backend", args.backend, "--atlas", str(args.atlas.resolve()), "--jmeter", "/usr/bin/true",
                   "--minio-binary", str(args.minio_binary.resolve()), "--report-root", str(report / label),
                   "--compare-binary", str(binary), "--compare-init", str(init),
                   "--compare-rps", str(args.rps), "--compare-seconds", str(args.seconds),
                   "--compare-observe",
                   "--pinned-connections", str(args.pinned_connections),
                   "--resource-slots", str(args.resource_slots), "--db-connections", str(args.db_connections)]
            if label == "old":
                cmd.append("--compare-v2")
            if args.sqlite_shards > 1:
                cmd += ["--sqlite-shards", str(args.sqlite_shards), "--sqlite-shard-budget", args.sqlite_shard_budget]
            subprocess.run(cmd, cwd=ROOT, env=env, check=True)
            with (report / (label + "-top.txt")).open("w") as out:
                subprocess.run(["go", "tool", "pprof", "-top", "-nodecount=60", str(binary),
                                str(report / (label + ".pprof"))], cwd=ROOT, stdout=out, check=True)
            if args.contention_profiles:
                for kind in ("mutex", "block"):
                    with (report / (label + "-" + kind + "-top.txt")).open("w") as out:
                        subprocess.run(["go", "tool", "pprof", "-top", "-nodecount=60", str(binary),
                                        str(report / (label + "-" + kind + ".pprof"))], cwd=ROOT, stdout=out, check=True)


if __name__ == "__main__":
    main()
