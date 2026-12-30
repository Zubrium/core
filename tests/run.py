#!/usr/bin/env python3
"""Run the mirrored Go tests in their owning packages with a Go build overlay."""
import argparse
import sys
import json
import re
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUITES = ("unit", "e2e")
ENTRY = re.compile(r"^func ((?:Test|Example|Fuzz)\w*)\(", re.MULTILINE)


def run(*args, capture=False):
    return subprocess.run(args, cwd=ROOT, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def sources():
    overlay, entries = {}, {suite: set() for suite in SUITES}
    for suite in SUITES:
        base = ROOT / "tests" / suite
        for source in sorted(base.rglob("*_test.go")):
            target = ROOT / source.relative_to(base)
            if target.exists() or str(target) in overlay:
                raise ValueError(f"duplicate test target {target}")
            overlay[str(target)] = str(source)
            entries[suite].update(name for name in ENTRY.findall(source.read_text())
                                  if name != "TestMain")
    # Package-private probes exist only inside the test overlay.
    probes = ROOT / "tests/testsupport/overlay"
    for source in sorted(probes.rglob("*.go")):
        target = ROOT / source.relative_to(probes)
        if target.exists() or str(target) in overlay or not target.parent.is_dir():
            raise ValueError(f"invalid probe target {target}")
        overlay[str(target)] = str(source)
    overlap = entries["unit"] & entries["e2e"]
    if overlap:
        raise ValueError(f"test names occur in both suites: {sorted(overlap)}")
    if not overlay or not all(entries.values()):
        raise ValueError("empty test suite")
    return overlay, entries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=(*SUITES, "lint"))
    parser.add_argument("--run", help="Run entries matching this regular expression")
    parser.add_argument("--package", help="Limit a selected test run to one Go package")
    parser.add_argument("--verbose", action="store_true", help="Print individual test results and preflight logs")
    args = parser.parse_args()
    overlay, entries = sources()
    # List ordinary packages before enabling the test-source build constraint.
    packages = run("go", "list", "./...", capture=True).splitlines()
    packages = [p for p in packages if not p.startswith("github.com/Zubrium/core/v3/tests/")]
    if args.package:
        if args.suite == "lint" or not args.run:
            parser.error("--package requires a test suite and --run")
        selected_packages = run("go", "list", args.package, capture=True).splitlines()
        if len(selected_packages) != 1 or selected_packages[0] not in packages:
            parser.error("--package must identify one package in this module")
        packages = selected_packages
    with tempfile.TemporaryDirectory(prefix="zubrium-core-tests-") as temp:
        path = Path(temp) / "overlay.json"
        path.write_text(json.dumps({"Replace": overlay}))
        flags = [f"-overlay={path}", "-tags=core_test_sources"]
        if args.suite == "lint":
            from lint.check import check
            check(ROOT, flags, packages)
        else:
            selected = sorted(entries[args.suite])
            if args.run:
                selected = [name for name in selected if re.search(args.run, name)]
            if not selected:
                raise SystemExit("No matching test entries")
            pattern = "^(" + "|".join(selected) + ")$"
            print(f"{args.suite}: {len(selected)} test entries", flush=True)
            run("go", "test", "-count=1", *(["-v"] if args.verbose else []), *flags, "-run", pattern, *packages)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
