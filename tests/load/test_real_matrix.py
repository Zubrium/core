import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("real_matrix", Path(__file__).with_name("real-matrix.py"))
matrix = importlib.util.module_from_spec(spec)
spec.loader.exec_module(matrix)


class ComparisonGateTests(unittest.TestCase):
    def test_saturated_observations_keep_all_failures(self):
        self.assertEqual(matrix.comparison_violations(
            {"errors": 1, "missed": 2, "rps": 90}, 100),
            ["errors", "missed", "throughput"])

    def test_exact_throughput_boundary(self):
        self.assertEqual(matrix.comparison_violations(
            {"errors": 0, "missed": 0, "rps": 95}, 100), [])


if __name__ == "__main__":
    unittest.main()
