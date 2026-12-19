"""Check formatting and vet production packages with the mirrored tests."""
import subprocess


def check(root, flags, packages):
    files = [str(path.relative_to(root))
             for base in ("domain", "application", "infrastructure", "presentation", "migrations", "tests")
             for path in (root / base).rglob("*.go")]
    result = subprocess.run(["gofmt", "-l", *files], cwd=root, check=True, text=True, capture_output=True)
    if result.stdout:
        raise SystemExit("Unformatted Go files:\n" + result.stdout)
    subprocess.run(["go", "vet", *flags, *packages], cwd=root, check=True)
