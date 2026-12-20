import csv
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

class PackageTests(unittest.TestCase):
    def test_sample_counts(self):
        for batch, expected_files, expected_rows, expected_unique in [
                (1001, 10, 50, 42), (1002, 1, 3, 3)]:
            files = sorted((ROOT / f"adls/raw/pos/customer/id={batch}").glob("*.csv"))
            rows = []
            for file in files:
                with file.open(newline="", encoding="utf-8-sig") as stream:
                    rows.extend(tuple(v.strip() for v in r.values())
                                for r in csv.DictReader(stream))
            self.assertEqual((len(files), len(rows), len(set(rows))),
                             (expected_files, expected_rows, expected_unique))

    def test_no_staging(self):
        self.assertFalse((ROOT / "src/parquet_normalizer.py").exists())
        self.assertNotIn("stage_root", (ROOT / "sql/01_setup.sql").read_text())
        self.assertNotIn("MERGE INTO", (ROOT / "sql/01_setup.sql").read_text())
        self.assertIn("MEMORY_AND_DISK", (ROOT / "src/task/task.py").read_text())

    def test_single_notebook(self):
        self.assertEqual([p.name for p in ROOT.glob("*.ipynb")], ["notebook_load.ipynb"])
        self.assertTrue((ROOT / "src/control_cleanup.py").exists())

    def test_notebook_syntax(self):
        for file in ROOT.glob("*.ipynb"):
            for cell in json.loads(file.read_text())["cells"]:
                if cell["cell_type"] == "code":
                    compile("".join(cell["source"]), str(file), "exec")
