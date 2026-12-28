"""Keep disposable runtime grants aligned with the Atlas MariaDB inventory."""
import importlib.util
import pathlib
import re
import subprocess
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]


class MariaInventoryTest(unittest.TestCase):
    def test_grants_cover_exact_migration_inventory(self):
        spec = importlib.util.spec_from_file_location("real_matrix", ROOT / "tests/load/real-matrix.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        tables = set()
        for migration in (ROOT / "migrations/history/mariadb").glob("*.sql"):
            tables.update(re.findall(r"CREATE\s+TABLE\s+`?([a-z0-9_]+)", migration.read_text(), re.I))
        self.assertEqual(len(module.TABLES), len(set(module.TABLES)))
        self.assertEqual(set(module.TABLES), tables)


class LegacyMariaInventoryTest(unittest.TestCase):
    def test_v2_grants_match_sealed_baseline(self):
        spec = importlib.util.spec_from_file_location("real_matrix_v2", ROOT / "tests/load/real-matrix.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        sql = subprocess.check_output(["git", "show", "v2.0.1:migrations/history/mariadb/001_init.sql"], cwd=ROOT, text=True)
        tables = set(re.findall(r"CREATE\s+TABLE\s+`?([a-z0-9_]+)", sql, re.I))
        self.assertEqual(len(module.V2_TABLES), len(set(module.V2_TABLES)))
        self.assertEqual(set(module.V2_TABLES), tables)
