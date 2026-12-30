#!/usr/bin/env python3
"""Collect paired CPU profiles on disposable real storage, outside release gates."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "tests/load" / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build(source, temp, label):
    overlay = load("compare-instrumented").overlay(source, temp / (label + "-overlay"))
    mapping = json.loads(overlay.read_text())
    main = source / "tests/load/compare-fixed/main.go"
    text = main.read_text()
    anchors = {
        '"runtime"': '"runtime"\n "runtime/pprof"',
        "telemetry.Reset()": """profileFile, profileErr := os.Create(os.Getenv("CORE_DIAGNOSTIC_CPU_PROFILE"))
    if profileErr != nil { panic(profileErr) }
    defer profileFile.Close()
    if profileErr = pprof.StartCPUProfile(profileFile); profileErr != nil { panic(profileErr) }
    defer pprof.StopCPUProfile()
    telemetry.Reset()""",
    }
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
    args = parser.parse_args()
    if not 1 <= args.rps <= 10000 or not 1 <= args.seconds <= 3600:
        parser.error("invalid rate or duration")
    report = args.report_root.resolve()
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    compare = load("compare-real")
    with tempfile.TemporaryDirectory(prefix="core-profile-build-") as directory:
        temp = Path(directory)
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        base = subprocess.check_output(["git", "rev-parse", "v2.0.1^{commit}"], cwd=ROOT, text=True).strip()
        (report / "manifest.json").write_text(json.dumps(
            {"sha": sha, "baseline": base, "backend": args.backend,
             "rps": args.rps, "seconds": args.seconds, "purpose": "CPU and scheduling diagnosis only"}, indent=2) + "\n")
        baseline = compare.prepare_baseline(temp, base)
        shutil.copytree(ROOT / "tests/load/telemetry", baseline / "tests/load/telemetry", dirs_exist_ok=True)
        for label, source in (("old", baseline), ("new", ROOT)):
            binary, init = build(source, temp, label)
            env = {**os.environ, "CORE_DIAGNOSTIC_CPU_PROFILE": str(report / (label + ".pprof")),
                   "CORE_COMPARE_TIMINGS": "1"}
            if args.query_stacks:
                env["CORE_SQL_TRACE_STACKS"] = "1"
            cmd = ["python3", str(ROOT / "tests/load/real-matrix.py"), "--profile", "compare",
                   "--backend", args.backend, "--atlas", str(args.atlas.resolve()), "--jmeter", "/usr/bin/true",
                   "--minio-binary", str(args.minio_binary.resolve()), "--report-root", str(report / label),
                   "--compare-binary", str(binary), "--compare-init", str(init),
                   "--compare-rps", str(args.rps), "--compare-seconds", str(args.seconds)]
            if label == "old":
                cmd.append("--compare-v2")
            subprocess.run(cmd, cwd=ROOT, env=env, check=True)
            with (report / (label + "-top.txt")).open("w") as out:
                subprocess.run(["go", "tool", "pprof", "-top", "-nodecount=60", str(binary),
                                str(report / (label + ".pprof"))], cwd=ROOT, stdout=out, check=True)


if __name__ == "__main__":
    main()
