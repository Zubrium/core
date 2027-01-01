import importlib.util
from pathlib import Path
import unittest
import tempfile
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('compare', Path(__file__).with_name('compare-real.py'))
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)


class ComparisonTests(unittest.TestCase):
    def test_baseline_uses_current_workload(self):
        def extract(cmd, **kwargs):
            if cmd[0] == 'tar':
                target = Path(cmd[-1]) / 'tests/load/compare-fixed/main.go'
                target.parent.mkdir(parents=True)
                target.write_text('older baseline workload')

        harness = (compare.ROOT / 'tests/load/compare-fixed/main.go').read_text()
        expected = harness.replace('github.com/Zubrium/core/v3/', 'github.com/Zubrium/core/v2/')
        with patch.object(compare.subprocess, 'run', side_effect=extract):
            with tempfile.TemporaryDirectory() as tmp:
                source = compare.prepare_baseline(Path(tmp), 'v2.0.1')
                self.assertEqual((source / 'tests/load/compare-fixed/main.go').read_text(), expected)

    def test_v3_baseline_keeps_v3_workload(self):
        def extract(cmd, **kwargs):
            if cmd[0] == 'tar':
                target = Path(cmd[-1]) / 'tests/load/compare-fixed/main.go'
                target.parent.mkdir(parents=True)
                target.write_text('older workload')

        with patch.object(compare.subprocess, 'run', side_effect=extract):
            with tempfile.TemporaryDirectory() as tmp:
                source = compare.prepare_baseline(Path(tmp), 'immutable', baseline_v3=True)
                self.assertEqual((source / 'tests/load/compare-fixed/main.go').read_text(),
                                 (compare.ROOT / 'tests/load/compare-fixed/main.go').read_text())

    def test_baseline_without_harness_is_rejected(self):
        with patch.object(compare.subprocess, 'run'):
            with tempfile.TemporaryDirectory() as tmp, self.assertRaises(ValueError):
                compare.prepare_baseline(Path(tmp), 'v2.0.1')

    def test_baseline_uses_explicit_resource_budgets(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'tests/load/fixture/fixture.go'
            path.parent.mkdir(parents=True)
            path.write_text('"os"\n\tcfg := core.RuntimeConfig{\n'
                            'Resources: core.ResourceConfig{Total: 3, MaxConcurrent: 3, MaxConcurrent: 2}\n'
                            'MaxConnections: 8}\nMaxConnections: 12,\nMaxConnections: 12,\n')
            compare.configure_baseline(Path(tmp))
            result = path.read_text()
            self.assertIn('Total: slots, MaxConcurrent: slots, MaxConcurrent: slots - 1', result)
            self.assertEqual(result.count('MaxConnections: int32(connections)'), 3)
            self.assertIn('CORE_LOAD_RESOURCE_SLOTS', result)
            self.assertIn('CORE_LOAD_DB_CONNECTIONS', result)

    def test_medians_ignore_one_outlier(self):
        rows = lambda r, p: {'rps': r, 'p95_ms': p, 'p99_ms': p}
        result = compare.evaluate({'old': [rows(100, 10)] * 3,
                                   'new': [rows(100, 10), rows(100, 10), rows(10, 100)]})
        self.assertEqual(result['regressions'], [])

    def test_regression_thresholds(self):
        old = [{'rps': 100, 'p95_ms': 100, 'p99_ms': 100}] * 3
        new = [{'rps': 94, 'p95_ms': 106, 'p99_ms': 106}] * 3
        self.assertEqual(set(compare.evaluate({'old': old, 'new': new})['regressions']),
                         {'rps', 'p95_ms', 'p99_ms'})

    def test_saturated_samples_are_retained_but_cannot_pass(self):
        rows = [{'rps': 100, 'p95_ms': 10, 'p99_ms': 20}] * 3
        good = {'passed': True, 'violations': []}
        bad = {'passed': False, 'violations': ['missed']}
        result = compare.classify_round({'old': rows, 'new': rows},
                                        {'old': [bad, good, good], 'new': [good] * 3})
        self.assertFalse(result['valid'])
        self.assertEqual(compare.decision([result]), 'repeat')
        self.assertEqual(compare.decision([result, result]), 'inconclusive')

    def test_only_repeated_valid_metric_regressions_are_confirmed(self):
        regression = {'valid': True, 'regressions': ['p95_ms']}
        other = {'valid': True, 'regressions': ['p99_ms']}
        invalid = {'valid': False, 'regressions': ['p95_ms']}
        passing = {'valid': True, 'regressions': []}
        self.assertEqual(compare.decision([regression, regression]), 'confirmed_regression')
        self.assertEqual(compare.decision([regression, other]), 'inconclusive')
        self.assertEqual(compare.decision([invalid, regression]), 'inconclusive')
        self.assertEqual(compare.decision([regression, passing]), 'pass')

    def test_exact_tolerance_passes(self):
        old = [{'rps': 100, 'p95_ms': 100, 'p99_ms': 100}] * 3
        new = [{'rps': 95, 'p95_ms': 105, 'p99_ms': 105}] * 3
        self.assertEqual(compare.evaluate({'old': old, 'new': new})['regressions'], [])


if __name__ == '__main__':
    unittest.main()
