"""Keep disposable runtime grants aligned with the Atlas MariaDB inventory."""
import importlib.util
import pathlib
import re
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
