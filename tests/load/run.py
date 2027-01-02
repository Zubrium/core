#!/usr/bin/env python3
"""Run the isolated Core load harness and JMeter CLI."""
import argparse
import contextlib
import collections
import csv
import json
import math
import os
import platform
from pathlib import Path
import secrets
import signal
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

import capacity
import storage_timing

ROOT = Path(__file__).resolve().parents[2]
LOAD = ROOT / "tests/load"
OPERATIONS = {"identity", "session", "authorization", "authorization-denied", "file-read",
              "file-write", "upload", "module-read", "module-cas", "cache-read", "workflow", "atomic-counter", "hot-counter"}
BACKENDS = ("sqlite-fs", "sqlite-s3mock", "postgres-fs", "postgres-s3mock", "postgres-s3", "sqlite-minio", "postgres-minio", "mariadb-fs", "mariadb-minio")


WORKLOADS = ("balanced", "read-heavy", "write-heavy", "cdn")
GATED_PROFILES = ("capacity", "capacity-extended", "calibration", "release-peak", "release-endurance")

def calibration_stages(raw):
    try:
        rates = [int(value) for value in raw.split(",")]
    except ValueError as error:
        raise ValueError("calibration rates must be comma-separated integers") from error
    if not 1 <= len(rates) <= 20 or rates != sorted(set(rates)) or not all(1 <= r <= 1200 for r in rates):
        raise ValueError("calibration rates must be 1–1200, strictly increasing, with at most 20 stages")
    return [{"users": max(32, math.ceil(rate / 4)), "ramp_seconds": 10, "seconds": 60, "rps": rate}
            for rate in rates]

def workload_operations(name):
    weights = json.loads((LOAD / "datasets/workloads.json").read_text())[name]
    if len(weights) != 7 or any(type(n) is not int or n < 0 for n in weights) or sum(weights) != 100:
        raise ValueError("invalid workload weights")
    groups = (
        ("module-read",), ("module-cas",), ("session", "authorization"),
        ("workflow",), ("cache-read",), ("file-read", "file-write", "upload"), ("atomic-counter",),
    )
    operations = []
    for weight, group in zip(weights, groups):
        operations.extend(group[i % len(group)] for i in range(weight))
    if any(op not in OPERATIONS for op in operations):
        raise ValueError("invalid workload operation")
    return operations


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def request(info, path, method="GET", timeout=5):
    req = urllib.request.Request("http://" + info["address"] + path, method=method,
                                 headers={"Authorization": "Bearer " + info["token"]},
                                 data=b"" if method == "POST" else None)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.load(response)


def recovery_checks(info):
    checks = {}
    for operation in ("module-read", "file-read", "file-write", "workflow"):
        try:
            checks[operation] = request(info, "/run/" + operation, "POST", timeout=35) == {"ok": True}
        except (OSError, ValueError):
            checks[operation] = False
    return checks


def stop_load(process, force=False):
    # JMeter's shell launcher starts Java as a child. Stop the entire session.
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGKILL if force else signal.SIGTERM)
        except ProcessLookupError:
            pass


class Distribution:
    def __init__(self):
        self.bins = collections.Counter()
        self.count = self.errors = 0

    def add(self, elapsed, success):
        self.bins[elapsed] += 1
        self.count += 1
        self.errors += not success

    def percentile(self, fraction):
        target = math.ceil(self.count * fraction)
        total = 0
        for elapsed, count in sorted(self.bins.items()):
            total += count
            if total >= target:
                return elapsed
        return None


def summarize(path, window=None):
    total = Distribution()
    operations = collections.defaultdict(Distribution)
    failure_codes = collections.Counter()
    first, last = None, None
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            elapsed, stamp = int(row["elapsed"]), int(row["timeStamp"])
            success = row["success"].lower() == "true"
            if elapsed < 0:
                raise ValueError("negative sample duration")
            if window is not None and not window[0] <= stamp < window[1]:
                continue
            total.add(elapsed, success)
            operations[row["label"]].add(elapsed, success)
            if not success:
                code = row.get("responseCode", "")
                # Never retain arbitrary response messages or unbounded labels.
                failure_codes[code if isinstance(code, str) and len(code) == 3 and code.isascii() and code.isdigit()
                              and 100 <= int(code) <= 599 else "non_http"] += 1
            first = stamp if first is None else min(first, stamp)
            last = stamp + elapsed if last is None else max(last, stamp + elapsed)
    if not total.count:
        raise ValueError("JMeter produced no samples")
    seconds = (window[1] - window[0]) / 1000 if window else max((last - first) / 1000, 0.001)

    def result(dist):
        return {"samples": dist.count, "errors": dist.errors, "error_rate": dist.errors / dist.count,
                "p50_ms": dist.percentile(.50), "p95_ms": dist.percentile(.95), "p99_ms": dist.percentile(.99)}
    return {**result(total), "seconds": seconds, "rps": total.count / seconds,
            "successful_rps": (total.count - total.errors) / seconds,
            "failure_codes": dict(sorted(failure_codes.items())),
            "operations": {name: result(dist) for name, dist in sorted(operations.items())}}


def summarize_steady(path, ramp_seconds, steady_seconds):
    """Measure a fixed window after the ramp, using sample start timestamps."""
    if ramp_seconds < 0 or steady_seconds <= 0:
        raise ValueError("invalid steady measurement duration")
    first = last = None
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            stamp, elapsed = int(row["timeStamp"]), int(row["elapsed"])
            if elapsed < 0:
                raise ValueError("negative sample duration")
            first = stamp if first is None else min(first, stamp)
            last = stamp + elapsed if last is None else max(last, stamp + elapsed)
    if first is None:
        raise ValueError("JMeter produced no samples")
    start = first + ramp_seconds * 1000
    end = start + steady_seconds * 1000
    result = summarize(path, (start, end))
    result["measurement_window"] = {"start_ms": start, "end_ms": end,
                                    "observed_end_ms": last, "complete": last >= end}
    return result


def check_slo(stage, slo):
    required = {"p95_ms", "p99_ms", "max_error_rate", "min_rps"}
    if not isinstance(slo, dict) or set(slo) != required or any(
        type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in slo.values()
    ):
        raise ValueError("SLO must specify nonnegative p95_ms, p99_ms, max_error_rate, min_rps")
    if slo["max_error_rate"] > 1:
        raise ValueError("max_error_rate must be between 0 and 1")
    return [name for name, bad in (
        ("p95_ms", stage["p95_ms"] > slo["p95_ms"]),
        ("p99_ms", stage["p99_ms"] > slo["p99_ms"]),
        ("error_rate", stage["error_rate"] > slo["max_error_rate"]),
        ("rps", stage["rps"] < slo["min_rps"])) if bad]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("smoke", "baseline", "stress", "spike", "soak", *GATED_PROFILES), required=True)
    parser.add_argument("--workload", choices=WORKLOADS, default="balanced", help="Operation mix")
    parser.add_argument("--operation", choices=sorted(OPERATIONS), help="Isolate one operation instead of the workload mix")
    parser.add_argument("--backend", choices=BACKENDS, required=True)
    parser.add_argument("--jmeter", required=True, help="JMeter executable path")
    parser.add_argument("--atlas", default="", help="Atlas binary for PostgreSQL")
    parser.add_argument("--target-rps", type=int, help="Confirmed sustainable RPS for release profiles")
    parser.add_argument("--calibration-rates", help="Ascending comma-separated calibration rates, at most 20")
    parser.add_argument("--hours", type=int, help="Explicit 4–24 hour soak")
    parser.add_argument("--users", type=int, help="Override all stages with one user count")
    parser.add_argument("--seconds", type=int, help="Override stage duration in seconds")
    parser.add_argument("--slo", type=Path, help="Explicit SLO JSON to enforce")
    parser.add_argument("--require-slo", action="store_true")
    parser.add_argument("--baseline", type=Path, help="Previous baseline summary JSON")
    parser.add_argument("--storage-timing", action="store_true")
    parser.add_argument("--runtime-profiles", action="store_true", help="Capture test harness CPU, heap and lock profiles")
    parser.add_argument("--faults", action="store_true", help="Run separate fault phase under load")
    parser.add_argument("--max-requests", type=int, default=1_000_000)
    parser.add_argument("--resource-slots", type=int, default=3, help="Core resource-manager slots in the test fixture")
    parser.add_argument("--db-connections", type=int, default=12, help="Server database pool size in the test fixture")
    parser.add_argument("--pinned-connections", type=int, default=2, help="Pinned connection budget in the test fixture")
    parser.add_argument("--interactive-queue", type=int, default=64, help="Interactive SQL and writer admission queue bound")
    parser.add_argument("--sqlite-shards", type=int, choices=(1, 2, 4, 8, 16, 32), default=1)
    parser.add_argument("--sqlite-shard-root", type=Path, help="Private disposable parent on a second filesystem")
    parser.add_argument("--sqlite-shard-budget", choices=("total", "per-shard"))
    parser.add_argument("--max-inflight", type=int, default=1024)
    parser.add_argument("--request-timeout", type=int, default=30)
    parser.add_argument("--pace-ms", type=int, default=100, help="Think time between requests per virtual user")
    parser.add_argument("--no-html", action="store_true", help="Skip JMeter HTML generation for large runs")
    parser.add_argument("--min-free-mib", type=int, default=1024, help="Minimum free space on scratch and report filesystems")
    parser.add_argument("--report-root", type=Path, default=LOAD / "reports")
    args = parser.parse_args()
    if not (3 <= args.resource_slots and 1 <= args.pinned_connections <= args.resource_slots and
            args.resource_slots + args.pinned_connections + 1 <= args.db_connections <= 256):
        parser.error("database connections must cover resource slots, pinned connections and one listener (max 256)")
    if not 1 <= args.interactive_queue <= 512:
        parser.error("interactive queue must be between 1 and 512")
    if args.sqlite_shards > 1:
        if not args.backend.startswith("sqlite-") or args.sqlite_shard_budget is None:
            parser.error("multiple SQLite shards require a SQLite backend and explicit shard budget")
        per_shard = args.db_connections if args.sqlite_shard_budget == "per-shard" else args.db_connections // args.sqlite_shards
        if per_shard < args.resource_slots + args.pinned_connections:
            parser.error("each SQLite shard pool must cover resource slots and pinned connections")
    elif args.sqlite_shard_budget is not None:
        parser.error("--sqlite-shard-budget requires more than one shard")
    if args.sqlite_shard_root is not None:
        root = args.sqlite_shard_root
        if args.sqlite_shards < 2 or not root.is_absolute() or not root.is_dir():
            parser.error("--sqlite-shard-root requires an existing absolute private directory and multiple SQLite shards")
        stat = root.stat()
        if stat.st_uid != os.getuid() or stat.st_mode & 0o077:
            parser.error("--sqlite-shard-root must be owned by this user with mode 0700")

    if args.profile in ("release-peak", "release-endurance"):
        if args.target_rps is None or args.target_rps < 1:
            parser.error("release profiles require a positive --target-rps")
    elif args.target_rps is not None:
        parser.error("--target-rps requires a release profile")
    if args.calibration_rates is not None and args.profile != "calibration":
        parser.error("--calibration-rates requires the calibration profile")
    if args.require_slo and not args.slo:
        parser.error("--require-slo needs --slo")
    if args.hours is not None and (args.profile != "soak" or not 4 <= args.hours <= 24):
        parser.error("--hours requires soak and a value from 4 to 24")
    if args.hours is not None and args.seconds is not None:
        parser.error("--hours and --seconds cannot be combined")
    if any(v is not None and v < 1 for v in (args.users, args.seconds, args.max_requests, args.max_inflight, args.request_timeout, args.min_free_mib)):
        parser.error("limits must be positive")
    if args.profile in GATED_PROFILES and (args.users or args.seconds or args.hours or args.baseline or args.slo):
        parser.error("gated profiles use their explicit stages and SLO")
    if args.pace_ms < 0:
        parser.error("--pace-ms must be nonnegative")
    if args.backend.startswith(("postgres", "mariadb")) and not args.atlas:
        parser.error("Server databases require --atlas and run-scoped environment credentials")
    ops = [args.operation] if args.operation else workload_operations(args.workload)
    if not ops or any(op not in OPERATIONS for op in ops):
        parser.error("invalid operation dataset")
    stages = json.loads((LOAD / "profiles/defaults.json").read_text())[args.profile]
    if args.calibration_rates is not None:
        try:
            stages = calibration_stages(args.calibration_rates)
        except ValueError as error:
            parser.error(str(error))
    if args.target_rps:
        target = args.target_rps if args.profile == "release-peak" else args.target_rps * .8
        stages = [{**stage, "rps": target, "users": max(32, math.ceil(target / 4))} for stage in stages]
    if args.users:
        stages = [{**stage, "users": args.users} for stage in stages]
    if args.seconds or args.hours:
        seconds = args.seconds or args.hours * 3600
        stages = [{**stage, "seconds": seconds, "ramp_seconds": min(stage["ramp_seconds"], seconds)} for stage in stages]
    if args.profile in GATED_PROFILES:
        args.slo = LOAD / "profiles/capacity-slo.json"
    slo = json.loads(args.slo.read_text()) if args.slo else None
    baseline = json.loads(args.baseline.read_text()) if args.baseline else None
    if slo is not None:
        try:
            check_slo({"p95_ms": 0, "p99_ms": 0, "error_rate": 0, "rps": 0}, slo)
        except ValueError as error:
            parser.error(str(error))
    if baseline is not None:
        if (not isinstance(baseline, dict) or baseline.get("profile") != "baseline"
                or baseline.get("backend") != args.backend or baseline.get("pace_ms") != args.pace_ms
                or not isinstance(baseline.get("stages"), list) or not baseline["stages"]):
            parser.error("baseline must match the backend and pacing and contain baseline stages")
        reference = baseline["stages"][0]
        if not isinstance(reference, dict) or any(
            type(reference.get(key)) not in (int, float) or not math.isfinite(reference[key]) or reference[key] <= 0
            for key in ("p95_ms", "p99_ms", "rps")
        ):
            parser.error("baseline must contain positive latency and throughput measurements")
    run_id = secrets.token_hex(8)
    # External resources must have been provisioned for this exact run ID.
    # An explicit ID is needed when using PostgreSQL or real S3.
    if args.backend.startswith(("postgres", "mariadb")) or args.backend.endswith("-minio"):
        supplied = os.environ.get("CORE_LOAD_RUN_ID", "")
        if not (8 <= len(supplied) <= 24 and supplied.isascii() and supplied.isalnum() and supplied == supplied.lower()):
            parser.error("External resources require a lowercase alphanumeric CORE_LOAD_RUN_ID")
        if os.environ.get("CORE_LOAD_CONFIRM") != supplied:
            parser.error("external resources require CORE_LOAD_CONFIRM equal to CORE_LOAD_RUN_ID")
        run_id = supplied
    report = args.report_root.resolve() / run_id
    report_parent = report.parent
    while not report_parent.exists():
        report_parent = report_parent.parent
    def enough_space(*paths):
        return all(shutil.disk_usage(path).free >= args.min_free_mib * 1024 * 1024 for path in paths)
    space_paths = [report_parent, tempfile.gettempdir()]
    if args.sqlite_shard_root is not None:
        space_paths.append(args.sqlite_shard_root)
    if not enough_space(*space_paths):
        parser.error("insufficient free disk space for the configured reserve")
    report.mkdir(parents=True, mode=0o700, exist_ok=False)
    env = {**os.environ, "CORE_LOAD_CONFIRM": run_id,
           "CORE_LOAD_RESOURCE_SLOTS": str(args.resource_slots),
           "CORE_LOAD_INTERACTIVE_QUEUE": str(args.interactive_queue),
           "CORE_LOAD_PINNED_CONNECTIONS": str(args.pinned_connections),
           "CORE_LOAD_DB_CONNECTIONS": str(args.db_connections)}
    env.pop("CORE_LOAD_SQLITE_SHARDS", None)
    env.pop("CORE_LOAD_SQLITE_SHARD_BUDGET", None)
    if not 1 <= args.interactive_queue <= 512:
        parser.error("interactive queue must be between 1 and 512")
    if args.sqlite_shards > 1:
        env["CORE_LOAD_SQLITE_SHARDS"] = str(args.sqlite_shards)
        env["CORE_LOAD_SQLITE_SHARD_BUDGET"] = args.sqlite_shard_budget

    with tempfile.TemporaryDirectory(prefix="zubrium-core-load-") as scratch, contextlib.ExitStack() as cleanup:
        shard_root = None
        if args.sqlite_shard_root is not None:
            shard_root = cleanup.enter_context(tempfile.TemporaryDirectory(
                prefix="core-load-shards-" + run_id + "-", dir=args.sqlite_shard_root))
            env["CORE_LOAD_SQLITE_SHARD_ROOT"] = shard_root
        else:
            env.pop("CORE_LOAD_SQLITE_SHARD_ROOT", None)
        scratch = Path(scratch)
        binary, info_path = scratch / "harness", scratch / "info.json"
        manifest = {"run_id": run_id, "backend": args.backend, "profile": args.profile, "workload": args.operation or args.workload,
                    "scratch": str(scratch), "fixture": str(scratch / ("core-load-" + run_id)),
                    "listener": "127.0.0.1:ephemeral", "database": "zubrium_core_load_" + run_id if args.backend.startswith(("postgres", "mariadb")) else "SQLite in fixture",
                    "bucket": "zubrium-core-load-" + run_id if args.backend.endswith(("-s3", "-minio")) else None,
                    "object_store": "in-process S3 mock" if args.backend.endswith("s3mock") else args.backend.split("-")[-1],
                    "stages": stages, "pace_ms": args.pace_ms, "faults": args.faults,
                    "resource_slots": args.resource_slots, "db_connections": args.db_connections,
                    "pinned_connections": args.pinned_connections, "interactive_queue": args.interactive_queue,
                    "sqlite_shards": args.sqlite_shards, "sqlite_shard_budget": args.sqlite_shard_budget,
                    "sqlite_shard_root": shard_root}
        manifest["host"] = {"platform": platform.platform(), "logical_cpus": os.cpu_count(),
                            "runner_os": os.environ.get("RUNNER_OS"),
                            "runner_arch": os.environ.get("RUNNER_ARCH")}
        manifest["storage_timing"] = args.storage_timing
        manifest["runtime_profiles"] = args.runtime_profiles
        manifest["html"] = not args.no_html
        manifest["min_free_mib"] = args.min_free_mib
        write_json(report / "manifest.json", manifest)
        print(json.dumps(manifest), flush=True)
        extra = ["-overlay=" + str(storage_timing.overlay(ROOT, scratch))] if args.storage_timing else []
        subprocess.run(["go", "build", *extra, "-tags=core_load_harness,core_test_sources", "-o", str(binary),
                        "./tests/load/harness"], cwd=ROOT, check=True)
        command = [str(binary), "--id", run_id, "--workspace", str(scratch), "--info", str(info_path),
                   "--backend", args.backend, "--max-inflight", str(args.max_inflight),
                   "--max-requests", str(args.max_requests), "--request-timeout", str(args.request_timeout) + "s"]
        if args.atlas:
            command += ["--atlas", args.atlas]
        if args.faults:
            command += ["--faults"]
        if args.runtime_profiles:
            command += ["--runtime-profiles", str(report / "runtime-profiles")]
        with (report / "harness.log").open("w") as log:
            server = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 120
                while not info_path.exists():
                    if server.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("harness startup failed; inspect harness.log")
                    time.sleep(.1)
                # The file is created before it is written.
                for _ in range(50):
                    try:
                        info = json.loads(info_path.read_text())
                        break
                    except json.JSONDecodeError:
                        time.sleep(.1)
                else:
                    raise RuntimeError("invalid harness info")
                if not info["address"].startswith("127.0.0.1:") or info["run_id"] != run_id:
                    raise RuntimeError("unexpected harness listener")
                manifest["listener"] = info["address"]
                write_json(report / "manifest.json", manifest)
                sample_stop = threading.Event()
                budget_exceeded = threading.Event()
                observer_failed = threading.Event()
                capacity_abort = threading.Event()
                processes = []
                def sample_metrics():
                    try:
                        with (report / "metrics.jsonl").open("w") as output:
                            while not sample_stop.is_set():
                                if not enough_space(scratch, report, *([shard_root] if shard_root else [])):
                                    raise OSError("free disk reserve reached")
                                try:
                                    data = request(info, "/metrics", timeout=3)
                                except Exception as error:
                                    data = {"observer_error": type(error).__name__, "time": time.time()}
                                if args.profile in GATED_PROFILES and data.get("runtime_errors", 0):
                                    capacity_abort.set()
                                if data.get("harness_requests", 0) > args.max_requests:
                                    budget_exceeded.set()
                                    for process in processes:
                                        stop_load(process)
                                if args.profile in GATED_PROFILES:
                                    try:
                                        data["runner_load_1m"] = os.getloadavg()[0]
                                        meminfo = Path("/proc/meminfo").read_text().splitlines()
                                        data["runner_mem_available_bytes"] = int(next(
                                            line.split()[1] for line in meminfo if line.startswith("MemAvailable:"))) * 1024
                                    except (OSError, ValueError, StopIteration):
                                        pass
                                usage = capacity.single_process_usage(server.pid)
                                if usage is not None:
                                    data["harness_cpu_seconds"] = usage[0]
                                    data["harness_rss_bytes"] = usage[1]
                                output.write(json.dumps(data, sort_keys=True) + "\n")
                                output.flush()
                                sample_stop.wait(2)
                    except OSError:
                        observer_failed.set()
                        for process in processes:
                            stop_load(process)
                sampler = threading.Thread(target=sample_metrics, daemon=True)
                sampler.start()
                results = []
                faults = []
                try:
                    def start_jmeter(stage, name):
                        if observer_failed.is_set():
                            raise RuntimeError("disk reserve or metrics output failed")
                        if budget_exceeded.is_set():
                            raise RuntimeError("request budget exceeded")
                        folder = report / name
                        folder.mkdir()
                        jenv = {**os.environ, "CORE_LOAD_TOKEN": info["token"]}
                        if "rps" in stage:
                            jenv["HEAP"] = "-Xms256m -Xmx1g -Xss256k"
                        plan = "capacity.jmx" if "rps" in stage else "core.jmx"
                        # The release duration is steady time, excluding ramp and a short
                        # observation tail. The tail lets us verify the window completed.
                        release = args.profile in ("release-peak", "release-endurance") and "rps" in stage
                        duration = stage["seconds"] + stage["ramp_seconds"] + 2 if release else stage["seconds"]
                        cmd = [args.jmeter, "-n", "-t", str(LOAD / "jmeter" / plan),
                               "-l", str(folder / "samples.jtl"), "-j", str(folder / "jmeter.log"),
                               "-Jport=" + info["address"].rsplit(":", 1)[1],
                               "-Jusers=" + str(stage["users"]), "-Jramp=" + str(stage["ramp_seconds"]),
                               "-Jseconds=" + str(duration), "-Joperations=" + ",".join(ops),
                               "-Jpace_ms=" + str(args.pace_ms),
                               "-Jtimeout_ms=" + str(args.request_timeout * 1000),
                               "-Jjmeter.save.saveservice.autoflush=true"]
                        if "rps" in stage:
                            cmd += ["-Jrps=" + str(stage["rps"])]
                        if not args.no_html:
                            cmd += ["-e", "-o", str(folder / "html")]
                        process = subprocess.Popen(cmd, env=jenv, stdout=subprocess.DEVNULL,
                                                   stderr=subprocess.STDOUT, start_new_session=True)
                        processes.append(process)
                        if observer_failed.is_set() or budget_exceeded.is_set():
                            stop_load(process)
                        return process, folder

                    for index, stage in enumerate(stages, 1):
                        process, folder = start_jmeter(stage, f"stage-{index}")
                        generator = None
                        if "rps" in stage:
                            generator = capacity.monitor(process, folder / "samples.jtl", stop_load,
                                                         (stage["seconds"] + stage["ramp_seconds"] + 2
                                                          if args.profile in ("release-peak", "release-endurance")
                                                          else stage["seconds"]), capacity_abort)
                        exit_code = process.wait()
                        aborted = generator and generator["abort_reason"]
                        if observer_failed.is_set() or budget_exceeded.is_set() or (exit_code != 0 and not aborted):
                            if observer_failed.is_set():
                                raise RuntimeError("disk reserve or metrics output failed")
                            if budget_exceeded.is_set():
                                raise RuntimeError("request budget exceeded")
                            raise RuntimeError("JMeter failed: " + str(folder))
                        if aborted:
                            try:
                                result = summarize(folder / "samples.jtl")
                            except (OSError, ValueError):
                                result = {"samples": 0, "errors": 0, "rps": 0, "p50_ms": None,
                                          "p95_ms": 0, "p99_ms": 0, "error_rate": 0}
                        elif args.profile in ("release-peak", "release-endurance"):
                            result = summarize_steady(folder / "samples.jtl", stage["ramp_seconds"], stage["seconds"])
                        else:
                            result = summarize(folder / "samples.jtl")
                        if generator:
                            result["generator"] = generator
                        result["stage"] = stage
                        result["runtime_errors"] = request(info, "/metrics")["runtime_errors"]
                        result["slo_violations"] = check_slo(result, slo) if slo else []
                        if result.get("measurement_window", {}).get("complete") is False:
                            result["slo_violations"].append("incomplete_steady_window")
                        if "rps" in stage:
                            result["target_rps"] = stage["rps"]
                            result["target_fraction"] = result["successful_rps"] / stage["rps"]
                            if result["target_fraction"] < .95:
                                result["slo_violations"].append("target_rps")
                            if result["target_fraction"] > 1.05:
                                result["slo_violations"].append("target_overshoot")
                        if baseline:
                            reference = baseline["stages"][0]
                            result["baseline_ratio"] = {key: result[key] / reference[key] if reference[key] else None
                                                        for key in ("p95_ms", "p99_ms", "rps")}
                        results.append(result)
                        if aborted or (args.profile == "calibration" and (result["slo_violations"] or result["runtime_errors"])):
                            break
                    if args.profile in ("capacity", "capacity-extended"):
                        time.sleep(5)
                        checks = recovery_checks(info)
                        results[-1]["recovery"] = checks
                        results[-1]["runtime_errors"] = request(info, "/metrics")["runtime_errors"]
                        if not all(checks.values()):
                            results[-1]["slo_violations"].append("recovery")
                    if args.faults and not any(s.get("generator", {}).get("abort_reason") for s in results):
                        fault_stage = {"users": 10, "ramp_seconds": 2, "seconds": 90}
                        process, folder = start_jmeter(fault_stage, "faults")
                        deadline = time.monotonic() + 60
                        jtl = folder / "samples.jtl"
                        while process.poll() is None and (not jtl.exists() or jtl.stat().st_size < 200):
                            if time.monotonic() > deadline:
                                stop_load(process)
                                raise RuntimeError("fault load did not start")
                            time.sleep(.2)
                        kinds = ["restart"]
                        if args.backend.startswith("sqlite"):
                            kinds.append("sqlite-lock")
                        if args.backend.startswith("postgres"):
                            kinds.append("postgres-outage")
                        if args.backend.startswith("mariadb"):
                            kinds.append("mariadb-outage")
                        if args.backend.endswith(("-s3mock", "-minio")):
                            kinds.append("s3-outage")
                        if args.backend.endswith("-minio"):
                            kinds.append("s3-delay")
                        for kind in kinds:
                            request(info, "/fault/" + kind, "POST", timeout=70)
                            for operation in ("module-read", "file-read", "file-write", "workflow"):
                                request(info, "/run/" + operation, "POST", timeout=35)
                            faults.append({"fault": kind, "result": "pass", "seed_and_replay": "pass"})
                        if process.wait() != 0 or observer_failed.is_set() or budget_exceeded.is_set():
                            raise RuntimeError("fault-phase JMeter or resource limit failed")
                        health = request(info, "/metrics")
                        faults.append({"coordinator_fatal": health["coordinator_fatal"],
                                       "runtime_errors": health["runtime_errors"],
                                       "recent_errors": health["recent_errors"]})
                        if health["coordinator_fatal"]:
                            raise RuntimeError("Coordinator fatal event during fault recovery")
                        request(info, "/run/workflow", "POST", timeout=35)
                        faults.append({"traffic": summarize(jtl), "note": "fault-phase errors are observational"})
                finally:
                    for process in processes:
                        if process.poll() is None:
                            stop_load(process)
                            try:
                                process.wait(timeout=10)
                            except subprocess.TimeoutExpired:
                                stop_load(process, force=True)
                                process.wait()
                    sample_stop.set()
                    sampler.join(timeout=5)
                summary = {"run_id": run_id, "backend": args.backend, "profile": args.profile, "workload": args.operation or args.workload,
                           "stages": results, "faults": faults, "pace_ms": args.pace_ms,
                           "slo": slo, "evaluation": "gated" if slo else "observational"}
                if args.profile in GATED_PROFILES:
                    passing = [s["target_rps"] for s in results if not s["slo_violations"]
                               and not s["runtime_errors"] and not s["generator"]["abort_reason"]]
                    summary["highest_passing_target_rps"] = max(passing, default=None)
                    summary["interpretation"] = ("Highest passing tested target on this shared runner; "
                                                  "generator or host saturation may limit results.")
                if args.storage_timing:
                    sample = request(info, "/metrics")
                    summary["storage_timing"] = sample["storage_timing"]
                    summary["db_pool_stats"] = sample["db_pool_stats"]
                    if not summary["db_pool_stats"] or "workflow_ready_age_ms" not in sample:
                        raise ValueError("missing runtime pool or queue observation")
                    storage_timing.verify(summary["storage_timing"], args.backend)
                write_json(report / "summary.json", summary)
                print("Report:", report, flush=True)
                if any(stage["runtime_errors"] or stage["slo_violations"] or
                       stage.get("generator", {}).get("abort_reason") or (not slo and stage["errors"]) for stage in results):
                    raise SystemExit("Load checks failed; inspect summary.json")
            finally:
                if server.poll() is None:
                    server.send_signal(signal.SIGTERM)
                try:
                    server.wait(timeout=35)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
                if server.returncode != 0 and sys.exc_info()[0] is None:
                    raise RuntimeError("harness shutdown failed; inspect harness.log")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
