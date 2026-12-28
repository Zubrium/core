#!/usr/bin/env python3
"""Run the offline object-copy contract against a private, run-owned MinIO."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minio", required=True, type=Path)
    parser.add_argument("--report-root", required=True, type=Path)
    args = parser.parse_args()
    run = secrets.token_hex(8)
    root = args.report_root.resolve() / ("object-transfer-" + run)
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    data = root / "minio-data"
    # Reserve distinct loopback ports together so parallel CI jobs do not
    # collide with the host's ephemeral connections or each other.
    with ExitStack() as reservations:
        sockets = [reservations.enter_context(socket.socket()) for _ in range(2)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        port, console = (sock.getsockname()[1] for sock in sockets)
    manifest = {"run_id": run, "checkout": str(ROOT),
                "sha": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                "bucket": "zubrium-core-qa-" + run, "ports": [port, console],
                "data": str(data), "process": str(args.minio.resolve()), "containers": [], "volumes": []}
    (root / "preflight.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest), flush=True)
    data.mkdir(mode=0o700)
    access, secret = "qa" + run, secrets.token_hex(24)
    env = {**os.environ, "MINIO_ROOT_USER": access, "MINIO_ROOT_PASSWORD": secret,
           "MINIO_BROWSER": "off", "AWS_ACCESS_KEY_ID": access, "AWS_SECRET_ACCESS_KEY": secret,
           "AWS_DEFAULT_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
           "TEST_CORE_TRANSFER_REQUIRED": "1", "TEST_CORE_S3_ENDPOINT": f"http://127.0.0.1:{port}",
           "TEST_CORE_S3_BUCKET": manifest["bucket"], "TEST_CORE_S3_ACCESS_KEY": access,
           "TEST_CORE_S3_SECRET_KEY": secret}
    process = None
    try:
        with (root / "minio.log").open("w") as log:
            process = subprocess.Popen([str(args.minio.resolve()), "server", str(data), "--address",
                                        f"127.0.0.1:{port}", "--console-address", f"127.0.0.1:{console}"],
                                       env=env, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 90
        while True:
            if process.poll() is not None:
                raise RuntimeError("MinIO exited before readiness")
            try:
                with urllib.request.urlopen(env["TEST_CORE_S3_ENDPOINT"] + "/minio/health/ready", timeout=2):
                    break
            except OSError:
                if time.monotonic() > deadline:
                    raise RuntimeError("MinIO readiness timed out")
                time.sleep(1)
        subprocess.run(["aws", "--endpoint-url", env["TEST_CORE_S3_ENDPOINT"], "s3api",
                        "create-bucket", "--bucket", manifest["bucket"]], env=env, check=True,
                       stdout=subprocess.DEVNULL)
        result = subprocess.run(["python3", "tests/run.py", "e2e", "--verbose", "--run",
                                 "^TestOfflineObjectTransferRealS3$"], cwd=ROOT, env=env,
                                text=True, capture_output=True)
        output = (result.stdout + result.stderr).replace(secret, "[redacted]").replace(access, "[redacted]")
        (root / "test.log").write_text(output)
        if result.returncode:
            raise RuntimeError("offline object transfer failed; see test.log")
    finally:
        if process is not None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        if data.is_dir() and not data.is_symlink():
            shutil.rmtree(data)
        verified = not data.exists() and (process is None or process.poll() is not None)
        (root / "cleanup.json").write_text(json.dumps({"verified": verified}) + "\n")
        if not verified:
            raise RuntimeError("owned MinIO cleanup failed")


if __name__ == "__main__":
    main()
