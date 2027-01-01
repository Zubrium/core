import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import xml.etree.ElementTree as ET

import run
import capacity
import storage_timing


class RunnerTests(unittest.TestCase):
    def test_recovery_keeps_each_result_and_probes_after_failure(self):
        with patch.object(run, "request", side_effect=[{"ok": True}, TimeoutError(), {}, {"ok": True}]) as probe:
            self.assertEqual(run.recovery_checks({}), {
                "module-read": True, "file-read": False, "file-write": False, "workflow": True})
            self.assertEqual([call.args[1] for call in probe.call_args_list],
                             ["/run/module-read", "/run/file-read", "/run/file-write", "/run/workflow"])

    def test_sqlite_probe_coverage(self):
        with tempfile.TemporaryDirectory() as root:
            overlay = storage_timing.overlay(run.ROOT, Path(root))
            replacements = json.loads(overlay.read_text())["Replace"]
            self.assertEqual(len(replacements), 7)
            self.assertTrue(all(Path(target).parent == Path(root) for target in replacements.values()))
        keys = ("writer", "begin", "exec", "row", "commit", "put", "file_sync", "dir_sync")
        for missing in keys:
            sample = {key: {"count": int(key != missing), "total_ns": 10} for key in keys}
            with self.assertRaisesRegex(ValueError, missing):
                storage_timing.verify(sample, "sqlite-fs")
            if missing.endswith("_sync"):
                storage_timing.verify(sample, "sqlite-minio")

    def test_summary_and_percentiles(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "samples.jtl"
            path.write_text("timeStamp,elapsed,label,success\n"
                            "1000,10,read,true\n1100,20,read,true\n1200,100,write,false\n")
            result = run.summarize(path)
        self.assertEqual(result["samples"], 3)
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["p95_ms"], 100)
        self.assertEqual(result["operations"]["read"]["p99_ms"], 20)
        self.assertAlmostEqual(result["rps"], 10)
        self.assertAlmostEqual(result["successful_rps"], 20 / 3)

    def test_steady_window_excludes_ramp_and_tail_and_bounds_error_labels(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "samples.jtl"
            path.write_text("timeStamp,elapsed,label,success,responseCode\n"
                            "1000,10,read,false,private-message\n"
                            "2000,20,read,true,200\n"
                            "2500,30,write,false,503\n"
                            "3000,10,read,false,secret\n")
            result = run.summarize_steady(path, 1, 1)
            self.assertEqual(result["samples"], 2)
            self.assertEqual(result["successful_rps"], 1)
            self.assertEqual(result["failure_codes"], {"503": 1})
            self.assertTrue(result["measurement_window"]["complete"])
            incomplete = run.summarize_steady(path, 1, 2)
            self.assertFalse(incomplete["measurement_window"]["complete"])
            self.assertEqual(incomplete["failure_codes"], {"503": 1, "non_http": 1})
            with self.assertRaises(ValueError):
                run.summarize_steady(path, -1, 1)

    def test_empty_and_invalid_samples_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "samples.jtl"
            for data in ("timeStamp,elapsed,label,success\n",
                         "timeStamp,elapsed,label,success\n1000,-1,read,true\n"):
                path.write_text(data)
                with self.assertRaises(ValueError):
                    run.summarize(path)

    def test_slo_requires_finite_explicit_limits(self):
        stage = {"p95_ms": 10, "p99_ms": 20, "error_rate": 0.1, "rps": 50}
        slo = {"p95_ms": 9, "p99_ms": 20, "max_error_rate": 0.05, "min_rps": 60}
        self.assertEqual(run.check_slo(stage, slo), ["p95_ms", "error_rate", "rps"])
        for bad in ({}, {**slo, "p95_ms": float("nan")}, {**slo, "min_rps": True},
                    {**slo, "max_error_rate": 2}, {**slo, "p99_ms": -1}):
            with self.assertRaises(ValueError):
                run.check_slo(stage, bad)

    def test_live_progress_distinguishes_stalled_samples(self):
        process = Mock()
        process.poll.side_effect = [None, None, 0]
        event = Mock()
        event.is_set.return_value = False
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "samples.jtl"
            path.write_text("timeStamp,elapsed,success,label\n1000,1,false,private\n")
            with patch.object(capacity, "process_usage", return_value=None), \
                    patch.object(capacity.time, "sleep"), \
                    patch.object(capacity.time, "monotonic", side_effect=[0, 59, 60, 120, 121]), \
                    patch("builtins.print") as output:
                capacity.monitor(process, path, Mock(), 7200, event)
            self.assertEqual(output.call_count, 2)
            output.assert_any_call("JMeter elapsed=60/7200s samples=1 new=1 errors=1 idle=1s", flush=True)
            output.assert_any_call("JMeter elapsed=120/7200s samples=1 new=0 errors=1 idle=61s", flush=True)

    def test_capacity_process_tree_includes_java_child(self):
        with patch.object(capacity.sys, "platform", "linux"), \
             patch.object(capacity, "process_children", side_effect=lambda pid: [2] if pid == 1 else []), \
             patch.object(capacity, "single_process_usage", side_effect=lambda pid: (pid, pid * 10)):
            self.assertEqual(capacity.process_usage(1), (3, 30))

    def test_macos_process_tree_and_cpu_time(self):
        self.assertEqual(capacity.parse_ps_time("1-02:03:04.25"), 93784.25)
        self.assertEqual(capacity.parse_ps_time("0:12.50"), 12.5)
        with self.assertRaises(ValueError):
            capacity.parse_ps_time("invalid")
        rows = {10: (1, 2.0, 100), 11: (10, 3.0, 200), 12: (11, 1.0, 50), 99: (1, 8.0, 999)}
        with patch.object(capacity.sys, "platform", "darwin"), patch.object(capacity, "mac_process_snapshot", return_value=rows):
            self.assertEqual(capacity.process_usage(10), (6.0, 350))
            self.assertIsNone(capacity.process_usage(100))
            self.assertEqual(capacity.single_process_usage(11), (3.0, 200))

    def test_capacity_window_and_plan(self):
        window = capacity.ErrorWindow()
        window.add(100, False)
        self.assertFalse(window.overloaded(129))
        window.add(129, False)
        window.add(129, True)
        self.assertTrue(window.overloaded(130))
        self.assertFalse(window.overloaded(160))
        profile = json.loads((run.LOAD / "profiles/defaults.json").read_text())["capacity"]
        self.assertEqual(sum(stage["seconds"] for stage in profile), 960)
        self.assertEqual([stage["rps"] for stage in profile], [100, 300, 450, 600, 900, 1200, 1500, 2000])
        extended = json.loads((run.LOAD / "profiles/defaults.json").read_text())["capacity-extended"]
        self.assertEqual(sum(stage["seconds"] for stage in extended), 900)
        self.assertEqual([stage["rps"] for stage in extended], [100, 300, 600, 900, 1200])
        calibration = json.loads((run.LOAD / "profiles/defaults.json").read_text())["calibration"]
        self.assertEqual([stage["rps"] for stage in calibration], [25, 50, 100, 150, 200, 300, 450, 600, 900, 1200])
        self.assertTrue(all(stage["seconds"] == 60 and stage["users"] <= 300 for stage in calibration))
        self.assertIn("calibration", run.GATED_PROFILES)
        self.assertEqual(json.loads((run.LOAD / "profiles/defaults.json").read_text())["release-endurance"][0]["seconds"], 7200)
        self.assertEqual(json.loads((run.LOAD / "profiles/defaults.json").read_text())["release-peak"][0]["seconds"], 900)
        tree = ET.parse(run.LOAD / "jmeter/capacity.jmx")
        timer = tree.find(".//JSR223Timer")
        self.assertIsNotNone(timer)
        self.assertIn("compareAndSet", timer.find('stringProp[@name="script"]').text)

    def test_profiles_and_plan_are_valid(self):
        profiles = json.loads((run.LOAD / "profiles/defaults.json").read_text())
        self.assertEqual(set(profiles), {"smoke", "baseline", "stress", "spike", "soak", *run.GATED_PROFILES})
        for stages in profiles.values():
            self.assertTrue(stages)
            for stage in stages:
                self.assertGreater(stage["users"], 0)
                self.assertGreater(stage["seconds"], 0)
                self.assertLessEqual(stage["ramp_seconds"], stage["seconds"])
        operations = json.loads((run.LOAD / "datasets/mixed.json").read_text())
        self.assertTrue(set(operations) <= run.OPERATIONS)
        self.assertEqual(ET.parse(run.LOAD / "jmeter/core.jmx").getroot().tag, "jmeterTestPlan")

    def test_explicit_calibration_rates(self):
        stages = run.calibration_stages("300,325,400")
        self.assertEqual([s["rps"] for s in stages], [300, 325, 400])
        self.assertEqual([s["users"] for s in stages], [75, 82, 100])
        for invalid in ("", "0", "1201", "300,300", "400,300", "1,no", ",".join(map(str, range(1, 22)))):
            with self.assertRaises(ValueError):
                run.calibration_stages(invalid)

    def test_workload_mix(self):
        groups = (
            {"module-read"}, {"module-cas"}, {"session", "authorization"},
            {"workflow"}, {"cache-read"}, {"file-read", "file-write", "upload"}, {"atomic-counter"},
        )
        expected = {
            "balanced": [30, 20, 15, 10, 10, 10, 5],
            "read-heavy": [65, 5, 10, 5, 10, 5, 0],
            "write-heavy": [10, 40, 10, 15, 5, 10, 10],
            "cdn": [20, 10, 20, 10, 20, 15, 5],
        }
        for name, weights in expected.items():
            operations = run.workload_operations(name)
            self.assertEqual(len(operations), 100)
            self.assertEqual([sum(op in group for op in operations) for group in groups], weights)
            self.assertTrue(set(operations) <= run.OPERATIONS)


if __name__ == "__main__":
    unittest.main()
