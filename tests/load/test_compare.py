import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('compare', Path(__file__).with_name('compare-real.py'))
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)


class ComparisonTests(unittest.TestCase):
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

    def test_exact_tolerance_passes(self):
        old = [{'rps': 100, 'p95_ms': 100, 'p99_ms': 100}] * 3
        new = [{'rps': 95, 'p95_ms': 105, 'p99_ms': 105}] * 3
        self.assertEqual(compare.evaluate({'old': old, 'new': new})['regressions'], [])


if __name__ == '__main__':
    unittest.main()
