#!/usr/bin/env python3
"""Run the routing observation microbenchmarks using the test overlay."""
import json
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
sources = [
    "tests/unit/application/routing/attempt_observer_test.go",
    "tests/unit/application/measurements/attempts_test.go",
]
with tempfile.TemporaryDirectory(prefix="core-v3-bench-") as temporary:
    overlay = Path(temporary) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(root / source.removeprefix("tests/unit/")): str(root / source)
        for source in sources
    }}))
    subprocess.run([
        "go", "test", f"-overlay={overlay}", "-tags=core_test_sources", "-run=^$",
        "-bench=Benchmark(SnapshotAttemptObservation|AttemptRecorderParallel)$",
        "-benchtime=500ms", "-count=3", "-cpu=1,4",
        "./application/routing", "./application/measurements",
    ], cwd=root, check=True)
