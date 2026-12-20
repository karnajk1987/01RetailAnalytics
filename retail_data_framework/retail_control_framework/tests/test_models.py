import unittest
from src.models import Batch, LoadType, choose_load

class BatchTests(unittest.TestCase):
    def test_run_id(self):
        self.assertEqual(Batch.from_widgets("01001","2026-12-19"," POS ").run_id,
                         "1001|2026-12-19|pos")
    def test_bad_id(self):
        with self.assertRaises(ValueError):
            Batch.from_widgets("0","2026-12-19","pos")
    def test_bad_date(self):
        with self.assertRaises(ValueError):
            Batch.from_widgets("1001","2026-02-31","pos")
    def test_append(self):
        self.assertEqual(choose_load(False, False), LoadType.APPEND)
    def test_reload(self):
        self.assertEqual(choose_load(True, True), LoadType.RELOAD)
        self.assertEqual(choose_load(True, False), LoadType.RELOAD)
    def test_commit_without_metadata(self):
        self.assertEqual(choose_load(False, True), LoadType.RELOAD)

if __name__ == "__main__":
    unittest.main()
