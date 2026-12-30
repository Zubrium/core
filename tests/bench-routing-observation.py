#!/usr/bin/env python3
"""Run the routing observation microbenchmarks using the test overlay."""
import json
from pathlib import Path
import subprocess
import runpy
import tempfile

root = Path(__file__).resolve().parents[1]
# Use the same overlay as the test runner so package-private helpers and
# cross-file test dependencies stay available as the suites evolve.
overlay_sources, _ = runpy.run_path(str(root / "tests/run.py"))["sources"]()
with tempfile.TemporaryDirectory(prefix="core-v3-bench-") as temporary:
    overlay = Path(temporary) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": overlay_sources}))
    subprocess.run([
        "go", "test", f"-overlay={overlay}", "-tags=core_test_sources", "-run=^$",
        "-bench=Benchmark(SnapshotAttemptObservation|AttemptRecorderParallel)$",
        "-benchtime=500ms", "-count=3", "-cpu=1,4",
        "./application/routing", "./application/measurements",
    ], cwd=root, check=True)
