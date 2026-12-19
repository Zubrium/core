#!/usr/bin/env python3
"""Render a capacity summary for GitHub Actions and the report artifact."""
import json
from pathlib import Path
import sys


def render(folder):
    summary = json.loads((folder / "summary.json").read_text())
    lines = [f"### Core capacity · {summary['backend']}", "",
             "| Target RPS | Actual RPS | p50 ms | p95 ms | p99 ms | Errors | SLO | JMeter CPU s | Peak RSS MiB |",
             "|---:|---:|---:|---:|---:|---:|---|---:|---:|"]
    for stage in summary["stages"]:
        gen = stage["generator"]
        cpu = gen["cpu_seconds"]
        rss = gen["peak_rss_bytes"]
        status = gen["abort_reason"] or (", ".join(stage["slo_violations"]) if stage["slo_violations"] else "pass")
        lines.append(f"| {stage['target_rps']} | {stage['rps']:.1f} | {stage.get('p50_ms')} | "
                     f"{stage['p95_ms']} | {stage['p99_ms']} | {stage['error_rate']:.3%} | {status} | "
                     f"{cpu if cpu is not None else 'n/a'} | {round(rss / 1048576) if rss else 'n/a'} |")
    metrics = []
    path = folder / "metrics.jsonl"
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                metrics.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    cpu = [m["process_cpu_seconds"] for m in metrics
           if isinstance(m.get("process_cpu_seconds"), (int, float))]
    if len(cpu) > 1:
        lines.append(f"\nCore CPU seconds during sampling: {cpu[-1] - cpu[0]:.2f}")
    backlog = [max(0, m["workflow_submitted"] - m["workflow_completed"]) for m in metrics
               if "workflow_submitted" in m and "workflow_completed" in m]
    if backlog:
        lines.append(f"\nPeak outstanding workflows: {max(backlog)}")
    for key in ("heap_bytes", "goroutines", "workflow_running", "runner_load_1m"):
        values = [m[key] for m in metrics if isinstance(m.get(key), (int, float))]
        if values:
            lines.append(f"\nPeak {key}: {max(values)}")
    lines += ["", f"Highest passing target: {summary['highest_passing_target_rps']} RPS.",
              "Shared runner results include generator and host constraints. Fault phase is reported separately.",
              f"Fault results: {json.dumps(summary['faults'])}", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    report = render(folder)
    (folder / "capacity-summary.md").write_text(report)
    print(report)
