"""Capacity-run monitoring for the isolated JMeter process."""
import csv
from collections import deque
import os
import subprocess
import sys
import threading
from pathlib import Path
import time


class ErrorWindow:
    """Track completed samples over a rolling 30-second window."""

    def __init__(self):
        self.buckets = deque()
        self.first = None

    def add(self, second, success):
        if self.first is None:
            self.first = second
        if not self.buckets or self.buckets[-1][0] != second:
            self.buckets.append([second, 0, 0])
        self.buckets[-1][1] += 1
        self.buckets[-1][2] += not success

    def overloaded(self, now):
        while self.buckets and self.buckets[0][0] <= now - 30:
            self.buckets.popleft()
        if self.first is None or now - self.first < 30:
            return False
        count = sum(b[1] for b in self.buckets)
        errors = sum(b[2] for b in self.buckets)
        return bool(count and errors / count > .01)


def process_children(pid):
    try:
        return [int(value) for value in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()]
    except (OSError, ValueError):
        return []


# macOS has no /proc. Snapshot the process table once per second so the
# observer can include the JMeter JVM and its launcher without per-PID calls.
_snapshot_lock = threading.Lock()
_snapshot_time = float("-inf")
_snapshot = {}


def parse_ps_time(value):
    """Parse the elapsed CPU time printed by macOS ps (including days)."""
    days, separator, clock = value.partition("-")
    if not separator:
        days, clock = "0", days
    parts = clock.split(":")
    if len(parts) not in (2, 3):
        raise ValueError("invalid ps CPU time")
    seconds = float(parts[-1]) + int(parts[-2]) * 60
    if len(parts) == 3:
        seconds += int(parts[0]) * 3600
    return int(days) * 86400 + seconds


def mac_process_snapshot():
    global _snapshot_time, _snapshot
    with _snapshot_lock:
        now = time.monotonic()
        if now - _snapshot_time < 1:
            return _snapshot
        try:
            output = subprocess.run(["ps", "-axo", "pid=,ppid=,time=,rss="],
                                    check=True, capture_output=True, text=True, timeout=3).stdout
            rows = {}
            for line in output.splitlines():
                pid, parent, cpu, rss = line.split()
                rows[int(pid)] = (int(parent), parse_ps_time(cpu), int(rss) * 1024)
            _snapshot = rows
        except (OSError, ValueError, subprocess.SubprocessError):
            _snapshot = {}
        _snapshot_time = now
        return _snapshot


def single_process_usage(pid):
    if sys.platform == "darwin":
        row = mac_process_snapshot().get(pid)
        return (row[1], row[2]) if row else None
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return ((int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
                int(fields[21]) * os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError):
        return None


def process_usage(pid):
    """Include the Java child when the JMeter launcher remains a shell."""
    if sys.platform == "darwin":
        rows = mac_process_snapshot()
        if pid not in rows:
            return None
        pending, seen, cpu, rss = [pid], set(), 0, 0
        children = {}
        for child, (parent, _, _) in rows.items():
            children.setdefault(parent, []).append(child)
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            _, seconds, memory = rows[current]
            cpu += seconds
            rss += memory
            pending.extend(children.get(current, []))
        return cpu, rss
    pending, seen, cpu, rss = [pid], set(), 0, 0
    found = False
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        usage = single_process_usage(current)
        if usage is not None:
            found = True
            cpu += usage[0]
            rss += usage[1]
        pending.extend(process_children(current))
    return (cpu, rss) if found else None


def monitor(process, path, stop, seconds, abort_event):
    """Read flushed JTL records incrementally, stopping on sustained errors."""
    start = time.monotonic()
    stream = None
    header = None
    pending = ""
    window = ErrorWindow()
    completed = errors = reported = 0
    last_sample = start
    next_report = start + 60
    peak_rss = 0
    cpu_seconds = None
    reason = None
    try:
        while process.poll() is None:
            usage = process_usage(process.pid)
            if usage:
                cpu_seconds, rss = usage
                peak_rss = max(peak_rss, rss)
            if stream is None and path.exists():
                stream = path.open(newline="")
            if stream:
                pending += stream.read()
                lines = pending.split("\n")
                pending = lines.pop()
                for line in lines:
                    values = next(csv.reader([line.rstrip("\r")]))
                    if not values:
                        continue
                    if header is None:
                        header = values
                        continue
                    row = dict(zip(header, values))
                    if not {"timeStamp", "elapsed", "success"} <= row.keys():
                        raise ValueError("invalid JMeter sample columns")
                    second = (int(row["timeStamp"]) + int(row["elapsed"])) // 1000
                    success = row["success"].lower() == "true"
                    window.add(second, success)
                    completed += 1
                    errors += not success
                    last_sample = time.monotonic()
                if window.overloaded(int(time.time())):
                    reason = "error rate exceeded 1% in a 30-second window"
            if abort_event.is_set():
                reason = "Core runtime error"
            now = time.monotonic()
            if now >= next_report:
                print(f"JMeter elapsed={int(now-start)}/{seconds}s samples={completed} "
                      f"new={completed-reported} errors={errors} idle={int(now-last_sample)}s",
                      flush=True)
                reported = completed
                next_report = now + 60
            if now - start > seconds + 120:
                reason = "JMeter stage exceeded its deadline"
            if reason:
                print(f"JMeter abort: {reason}", flush=True)
                stop(process)
                break
            time.sleep(.5)
        if reason:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                stop(process, force=True)
                process.wait()
    finally:
        if stream:
            stream.close()
    return {"cpu_seconds": cpu_seconds, "peak_rss_bytes": peak_rss or None,
            "wall_seconds": time.monotonic() - start, "abort_reason": reason}
